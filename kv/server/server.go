package server

import (
	"context"
	"fmt"

	"github.com/pingcap-incubator/tinykv/kv/coprocessor"
	"github.com/pingcap-incubator/tinykv/kv/storage"
	"github.com/pingcap-incubator/tinykv/kv/storage/raft_storage"
	"github.com/pingcap-incubator/tinykv/kv/transaction/latches"
	"github.com/pingcap-incubator/tinykv/kv/transaction/mvcc"
	coppb "github.com/pingcap-incubator/tinykv/proto/pkg/coprocessor"
	"github.com/pingcap-incubator/tinykv/proto/pkg/errorpb"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
	"github.com/pingcap-incubator/tinykv/proto/pkg/tinykvpb"
	"github.com/pingcap/tidb/kv"
)

var _ tinykvpb.TinyKvServer = new(Server)

// Server is a TinyKV server, it 'faces outwards', sending and receiving messages from clients such as TinySQL.
type Server struct {
	storage storage.Storage

	// (Used in 4B)
	Latches *latches.Latches

	// coprocessor API handler, out of course scope
	copHandler *coprocessor.CopHandler
}

func NewServer(storage storage.Storage) *Server {
	return &Server{
		storage: storage,
		Latches: latches.NewLatches(),
	}
}

// The below functions are Server's gRPC API (implements TinyKvServer).

// Raft commands (tinykv <-> tinykv)
// Only used for RaftStorage, so trivially forward it.
func (server *Server) Raft(stream tinykvpb.TinyKv_RaftServer) error {
	return server.storage.(*raft_storage.RaftStorage).Raft(stream)
}

// Snapshot stream (tinykv <-> tinykv)
// Only used for RaftStorage, so trivially forward it.
func (server *Server) Snapshot(stream tinykvpb.TinyKv_SnapshotServer) error {
	return server.storage.(*raft_storage.RaftStorage).Snapshot(stream)
}

// Transactional API.
func regionErrorFromStorage(err error) *errorpb.Error {
	if regionErr, ok := err.(*raft_storage.RegionError); ok {
		return regionErr.RequestErr
	}
	return nil
}

func (server *Server) KvGet(_ context.Context, req *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, error) {
	resp := new(kvrpcpb.GetResponse)
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		if regionErr := regionErrorFromStorage(err); regionErr != nil {
			resp.RegionError = regionErr
			return resp, nil
		}
		return nil, err
	}
	defer reader.Close()

	txn := mvcc.NewMvccTxn(reader, req.Version)
	lock, err := txn.GetLock(req.Key)
	if err != nil {
		return nil, err
	}
	if lock.IsLockedFor(req.Key, req.Version, resp) {
		return resp, nil
	}
	value, err := txn.GetValue(req.Key)
	if err != nil {
		return nil, err
	}
	if value == nil {
		resp.NotFound = true
	} else {
		resp.Value = value
	}
	return resp, nil
}

func (server *Server) KvPrewrite(_ context.Context, req *kvrpcpb.PrewriteRequest) (*kvrpcpb.PrewriteResponse, error) {
	resp := new(kvrpcpb.PrewriteResponse)
	keys := make([][]byte, 0, len(req.Mutations))
	for _, mutation := range req.Mutations {
		keys = append(keys, mutation.Key)
	}
	server.Latches.WaitForLatches(keys)
	defer server.Latches.ReleaseLatches(keys)

	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		if regionErr := regionErrorFromStorage(err); regionErr != nil {
			resp.RegionError = regionErr
			return resp, nil
		}
		return nil, err
	}
	defer reader.Close()

	txn := mvcc.NewMvccTxn(reader, req.StartVersion)
	for _, mutation := range req.Mutations {
		key := mutation.Key
		lock, err := txn.GetLock(key)
		if err != nil {
			return nil, err
		}
		if lock != nil && lock.Ts != req.StartVersion {
			resp.Errors = append(resp.Errors, &kvrpcpb.KeyError{Locked: lock.Info(key)})
			continue
		}

		write, commitTS, err := txn.MostRecentWrite(key)
		if err != nil {
			return nil, err
		}
		if write != nil && commitTS > req.StartVersion {
			resp.Errors = append(resp.Errors, &kvrpcpb.KeyError{Conflict: &kvrpcpb.WriteConflict{
				StartTs:    req.StartVersion,
				ConflictTs: commitTS,
				Key:        key,
				Primary:    req.PrimaryLock,
			}})
			continue
		}

		switch mutation.Op {
		case kvrpcpb.Op_Put:
			txn.PutValue(key, mutation.Value)
		case kvrpcpb.Op_Del:
			txn.DeleteValue(key)
		default:
			return nil, fmt.Errorf("unsupported prewrite mutation op %v", mutation.Op)
		}
		txn.PutLock(key, &mvcc.Lock{
			Primary: req.PrimaryLock,
			Ts:      req.StartVersion,
			Ttl:     req.LockTtl,
			Kind:    mvcc.WriteKindFromProto(mutation.Op),
		})
	}
	if len(resp.Errors) > 0 {
		return resp, nil
	}

	server.Latches.Validate(txn, keys)
	if err := server.storage.Write(req.Context, txn.Writes()); err != nil {
		if regionErr := regionErrorFromStorage(err); regionErr != nil {
			resp.RegionError = regionErr
			return resp, nil
		}
		return nil, err
	}
	return resp, nil
}

func commitTxnKeys(txn *mvcc.MvccTxn, keys [][]byte, startTS, commitTS uint64) *kvrpcpb.KeyError {
	for _, key := range keys {
		currentWrite, _, err := txn.CurrentWrite(key)
		if err != nil {
			return &kvrpcpb.KeyError{Abort: err.Error()}
		}
		if currentWrite != nil {
			if currentWrite.Kind == mvcc.WriteKindRollback {
				return &kvrpcpb.KeyError{Abort: "transaction has already been rolled back"}
			}
			// Repeated commit: the write is already durable and the lock gone.
			continue
		}

		lock, err := txn.GetLock(key)
		if err != nil {
			return &kvrpcpb.KeyError{Abort: err.Error()}
		}
		if lock == nil {
			// A missing prewrite is a no-op in this test protocol.
			continue
		}
		if lock.Ts != startTS {
			return &kvrpcpb.KeyError{Retryable: "key is locked by another transaction"}
		}
		kind := lock.Kind
		if kind == 0 {
			// Some legacy fixtures omit kind for a put lock.
			kind = mvcc.WriteKindPut
		}
		txn.PutWrite(key, commitTS, &mvcc.Write{StartTS: startTS, Kind: kind})
		txn.DeleteLock(key)
	}
	return nil
}

func (server *Server) KvCommit(_ context.Context, req *kvrpcpb.CommitRequest) (*kvrpcpb.CommitResponse, error) {
	resp := new(kvrpcpb.CommitResponse)
	server.Latches.WaitForLatches(req.Keys)
	defer server.Latches.ReleaseLatches(req.Keys)

	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		if regionErr := regionErrorFromStorage(err); regionErr != nil {
			resp.RegionError = regionErr
			return resp, nil
		}
		return nil, err
	}
	defer reader.Close()

	txn := mvcc.NewMvccTxn(reader, req.StartVersion)
	if keyErr := commitTxnKeys(txn, req.Keys, req.StartVersion, req.CommitVersion); keyErr != nil {
		resp.Error = keyErr
		return resp, nil
	}
	server.Latches.Validate(txn, req.Keys)
	if err := server.storage.Write(req.Context, txn.Writes()); err != nil {
		if regionErr := regionErrorFromStorage(err); regionErr != nil {
			resp.RegionError = regionErr
			return resp, nil
		}
		return nil, err
	}
	return resp, nil
}

func (server *Server) KvScan(_ context.Context, req *kvrpcpb.ScanRequest) (*kvrpcpb.ScanResponse, error) {
	resp := new(kvrpcpb.ScanResponse)
	if req.Limit == 0 {
		return resp, nil
	}
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		if regionErr := regionErrorFromStorage(err); regionErr != nil {
			resp.RegionError = regionErr
			return resp, nil
		}
		return nil, err
	}
	defer reader.Close()

	txn := mvcc.NewMvccTxn(reader, req.Version)
	scanner := mvcc.NewScanner(req.StartKey, txn)
	defer scanner.Close()
	for i := uint32(0); i < req.Limit; i++ {
		key, value, err := scanner.Next()
		if key == nil {
			break
		}
		pair := &kvrpcpb.KvPair{Key: key}
		if err != nil {
			if keyErr, ok := err.(*mvcc.KeyError); ok {
				pair.Error = &keyErr.KeyError
				resp.Pairs = append(resp.Pairs, pair)
				continue
			}
			return nil, err
		}
		pair.Value = value
		resp.Pairs = append(resp.Pairs, pair)
	}
	return resp, nil
}

func rollbackTxnKeys(txn *mvcc.MvccTxn, keys [][]byte, startTS uint64) *kvrpcpb.KeyError {
	for _, key := range keys {
		currentWrite, _, err := txn.CurrentWrite(key)
		if err != nil {
			return &kvrpcpb.KeyError{Abort: err.Error()}
		}
		if currentWrite != nil {
			if currentWrite.Kind == mvcc.WriteKindRollback {
				continue
			}
			return &kvrpcpb.KeyError{Abort: "transaction has already been committed"}
		}

		lock, err := txn.GetLock(key)
		if err != nil {
			return &kvrpcpb.KeyError{Abort: err.Error()}
		}
		if lock == nil || lock.Ts == startTS {
			// Remove this transaction's prewritten value and lock. A missing
			// prewrite is harmless; the delete simply affects no value.
			txn.DeleteValue(key)
			txn.DeleteLock(key)
		}
		// For another transaction's lock, leave its value and lock untouched,
		// but still record this rollback marker at startTS.
		txn.PutWrite(key, startTS, &mvcc.Write{StartTS: startTS, Kind: mvcc.WriteKindRollback})
	}
	return nil
}

func (server *Server) KvBatchRollback(_ context.Context, req *kvrpcpb.BatchRollbackRequest) (*kvrpcpb.BatchRollbackResponse, error) {
	resp := new(kvrpcpb.BatchRollbackResponse)
	server.Latches.WaitForLatches(req.Keys)
	defer server.Latches.ReleaseLatches(req.Keys)

	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		if regionErr := regionErrorFromStorage(err); regionErr != nil {
			resp.RegionError = regionErr
			return resp, nil
		}
		return nil, err
	}
	defer reader.Close()

	txn := mvcc.NewMvccTxn(reader, req.StartVersion)
	if keyErr := rollbackTxnKeys(txn, req.Keys, req.StartVersion); keyErr != nil {
		resp.Error = keyErr
		return resp, nil
	}
	server.Latches.Validate(txn, req.Keys)
	if err := server.storage.Write(req.Context, txn.Writes()); err != nil {
		if regionErr := regionErrorFromStorage(err); regionErr != nil {
			resp.RegionError = regionErr
			return resp, nil
		}
		return nil, err
	}
	return resp, nil
}

func (server *Server) KvCheckTxnStatus(_ context.Context, req *kvrpcpb.CheckTxnStatusRequest) (*kvrpcpb.CheckTxnStatusResponse, error) {
	resp := new(kvrpcpb.CheckTxnStatusResponse)
	keys := [][]byte{req.PrimaryKey}
	server.Latches.WaitForLatches(keys)
	defer server.Latches.ReleaseLatches(keys)

	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		if regionErr := regionErrorFromStorage(err); regionErr != nil {
			resp.RegionError = regionErr
			return resp, nil
		}
		return nil, err
	}
	defer reader.Close()

	txn := mvcc.NewMvccTxn(reader, req.LockTs)
	currentWrite, commitTS, err := txn.CurrentWrite(req.PrimaryKey)
	if err != nil {
		return nil, err
	}
	if currentWrite != nil {
		if currentWrite.Kind != mvcc.WriteKindRollback {
			resp.CommitVersion = commitTS
		}
		return resp, nil
	}

	lock, err := txn.GetLock(req.PrimaryKey)
	if err != nil {
		return nil, err
	}
	expired := lock == nil
	if lock != nil {
		resp.LockTtl = lock.Ttl
		if lock.Ts == req.LockTs {
			expired = mvcc.PhysicalTime(lock.Ts)+lock.Ttl <= mvcc.PhysicalTime(req.CurrentTs)
		}
	}
	if !expired {
		return resp, nil
	}

	if keyErr := rollbackTxnKeys(txn, keys, req.LockTs); keyErr != nil {
		return nil, fmt.Errorf("rollback expired lock: %s", keyErr.String())
	}
	if lock == nil {
		resp.Action = kvrpcpb.Action_LockNotExistRollback
	} else {
		resp.Action = kvrpcpb.Action_TTLExpireRollback
	}
	resp.LockTtl = 0
	server.Latches.Validate(txn, keys)
	if err := server.storage.Write(req.Context, txn.Writes()); err != nil {
		if regionErr := regionErrorFromStorage(err); regionErr != nil {
			resp.RegionError = regionErr
			return resp, nil
		}
		return nil, err
	}
	return resp, nil
}

func (server *Server) KvResolveLock(_ context.Context, req *kvrpcpb.ResolveLockRequest) (*kvrpcpb.ResolveLockResponse, error) {
	resp := new(kvrpcpb.ResolveLockResponse)
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		if regionErr := regionErrorFromStorage(err); regionErr != nil {
			resp.RegionError = regionErr
			return resp, nil
		}
		return nil, err
	}
	txn := mvcc.NewMvccTxn(reader, req.StartVersion)
	locks, err := mvcc.AllLocksForTxn(txn)
	if err != nil {
		reader.Close()
		return nil, err
	}
	keys := make([][]byte, 0, len(locks))
	for _, pair := range locks {
		keys = append(keys, pair.Key)
	}
	reader.Close()
	if len(keys) == 0 {
		return resp, nil
	}

	server.Latches.WaitForLatches(keys)
	defer server.Latches.ReleaseLatches(keys)
	reader, err = server.storage.Reader(req.Context)
	if err != nil {
		if regionErr := regionErrorFromStorage(err); regionErr != nil {
			resp.RegionError = regionErr
			return resp, nil
		}
		return nil, err
	}
	defer reader.Close()
	txn = mvcc.NewMvccTxn(reader, req.StartVersion)

	var keyErr *kvrpcpb.KeyError
	if req.CommitVersion > 0 {
		keyErr = commitTxnKeys(txn, keys, req.StartVersion, req.CommitVersion)
	} else {
		keyErr = rollbackTxnKeys(txn, keys, req.StartVersion)
	}
	if keyErr != nil {
		resp.Error = keyErr
		return resp, nil
	}
	server.Latches.Validate(txn, keys)
	if err := server.storage.Write(req.Context, txn.Writes()); err != nil {
		if regionErr := regionErrorFromStorage(err); regionErr != nil {
			resp.RegionError = regionErr
			return resp, nil
		}
		return nil, err
	}
	return resp, nil
}

// SQL push down commands.
func (server *Server) Coprocessor(_ context.Context, req *coppb.Request) (*coppb.Response, error) {
	resp := new(coppb.Response)
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		if regionErr, ok := err.(*raft_storage.RegionError); ok {
			resp.RegionError = regionErr.RequestErr
			return resp, nil
		}
		return nil, err
	}
	switch req.Tp {
	case kv.ReqTypeDAG:
		return server.copHandler.HandleCopDAGRequest(reader, req), nil
	case kv.ReqTypeAnalyze:
		return server.copHandler.HandleCopAnalyzeRequest(reader, req), nil
	}
	return nil, nil
}
