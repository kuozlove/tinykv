package mvcc

import (
	"bytes"

	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
)

// Scanner is used for reading multiple sequential key/value pairs from the storage layer. It is aware of the implementation
// of the storage layer and returns results suitable for users.
// Invariant: either the scanner is finished and cannot be used, or it is ready to return a value immediately.
type Scanner struct {
	txn    *MvccTxn
	iter   engine_util.DBIterator
	closed bool
}

// NewScanner creates a new scanner ready to read from the snapshot in txn.
func NewScanner(startKey []byte, txn *MvccTxn) *Scanner {
	iter := txn.Reader.IterCF(engine_util.CfWrite)
	// TsMax sorts before every commit timestamp of the start key, so this
	// positions at the first write of the first user key >= startKey.
	iter.Seek(EncodeKey(startKey, TsMax))
	return &Scanner{txn: txn, iter: iter}
}

func (scan *Scanner) Close() {
	if scan == nil || scan.closed {
		return
	}
	scan.iter.Close()
	scan.closed = true
}

// Next returns the next key/value pair from the scanner. If the scanner is exhausted, then it will return `nil, nil, nil`.
func (scan *Scanner) Next() ([]byte, []byte, error) {
	if scan.closed {
		return nil, nil, nil
	}
	for scan.iter.Valid() {
		encodedKey := scan.iter.Item().KeyCopy(nil)
		key := DecodeUserKey(encodedKey)

		// Each user key has many commit versions. Consume all of them once;
		// GetValue independently selects the version visible at StartTS.
		for scan.iter.Valid() {
			nextEncoded := scan.iter.Item().KeyCopy(nil)
			if !bytes.Equal(DecodeUserKey(nextEncoded), key) {
				break
			}
			scan.iter.Next()
		}

		lock, err := scan.txn.GetLock(key)
		if err != nil {
			return nil, nil, err
		}
		if lock != nil && lock.Ts <= scan.txn.StartTS &&
			(scan.txn.StartTS != TsMax || bytes.Equal(key, lock.Primary)) {
			return key, nil, &KeyError{KeyError: kvrpcpb.KeyError{Locked: lock.Info(key)}}
		}

		value, err := scan.txn.GetValue(key)
		if err != nil {
			return nil, nil, err
		}
		if value == nil {
			// Deleted or no visible committed version.
			continue
		}
		return key, value, nil
	}
	return nil, nil, nil
}
