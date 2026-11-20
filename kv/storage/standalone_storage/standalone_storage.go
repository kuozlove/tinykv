package standalone_storage

import (
	"github.com/Connor1996/badger"
	"github.com/pingcap-incubator/tinykv/kv/config"
	"github.com/pingcap-incubator/tinykv/kv/storage"
	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
)

// StandAloneStorage is an implementation of `Storage` for a single-node TinyKV instance. It does not
// communicate with other nodes and all data is stored locally.
type StandAloneStorage struct {
	engine *engine_util.Engines
	conf   *config.Config
}

func NewStandAloneStorage(conf *config.Config) *StandAloneStorage {
	return &StandAloneStorage{conf: conf}
}

func (s *StandAloneStorage) Start() error {
	kvDB := engine_util.CreateDB(s.conf.DBPath, false)
	s.engine = engine_util.NewEngines(kvDB, kvDB, s.conf.DBPath, "")
	return nil
}

func (s *StandAloneStorage) Stop() error {
	// In standalone mode Start() puts the same badger DB into both the Kv and
	// Raft slots, so Engines.Close() would close it twice and panic. Close it
	// once through Kv instead.
	return s.engine.Kv.Close()
}

func (s *StandAloneStorage) Reader(ctx *kvrpcpb.Context) (storage.StorageReader, error) {
	// Your Code Here (1).
	// A read-only badger transaction provides a consistent snapshot.
	txn := s.engine.Kv.NewTransaction(false)
	return &localReader{txn: txn}, nil
}

func (s *StandAloneStorage) Write(ctx *kvrpcpb.Context, batch []storage.Modify) error {
	// Your Code Here (1).
	// Translate the Modify batch into an engine_util WriteBatch, which is
	// committed to badger atomically.
	wb := new(engine_util.WriteBatch)
	for _, m := range batch {
		switch modify := m.Data.(type) {
		case storage.Put:
			wb.SetCF(modify.Cf, modify.Key, modify.Value)
		case storage.Delete:
			wb.DeleteCF(modify.Cf, modify.Key)
		}
	}
	return s.engine.WriteKV(wb)
}

// localReader implements storage.StorageReader on top of a badger snapshot
// transaction. Discard the transaction via Close when reading is done.
type localReader struct {
	txn *badger.Txn
}

func (r *localReader) GetCF(cf string, key []byte) ([]byte, error) {
	val, err := engine_util.GetCFFromTxn(r.txn, cf, key)
	// A missing key is not an error for the reader; callers expect (nil, nil).
	if err == badger.ErrKeyNotFound {
		return nil, nil
	}
	return val, err
}

func (r *localReader) IterCF(cf string) engine_util.DBIterator {
	return engine_util.NewCFIterator(cf, r.txn)
}

func (r *localReader) Close() {
	r.txn.Discard()
}
