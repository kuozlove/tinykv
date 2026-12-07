// Copyright 2015 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package raft

import pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"

// RaftLog manage the log entries, its struct look like:
//
//	snapshot/first.....applied....committed....stabled.....last
//	--------|------------------------------------------------|
//	                          log entries
//
// for simplify the RaftLog implement should manage all log entries
// that not truncated
type RaftLog struct {
	// storage contains all stable entries since the last snapshot.
	storage Storage

	// committed is the highest log position that is known to be in
	// stable storage on a quorum of nodes.
	committed uint64

	// applied is the highest log position that the application has
	// been instructed to apply to its state machine.
	// Invariant: applied <= committed
	applied uint64

	// log entries with index <= stabled are persisted to storage.
	// It is used to record the logs that are not persisted by storage yet.
	// Everytime handling `Ready`, the unstabled logs will be included.
	stabled uint64

	// all entries that have not yet compact.
	// entries[0] is a dummy entry at the snapshot/compaction offset; real
	// entries start at entries[1].
	entries []pb.Entry

	// the incoming unstable snapshot, if any.
	// (Used in 2C)
	pendingSnapshot *pb.Snapshot

	// Your Data Here (2A).
}

// newLog returns log using the given storage. It recovers the log
// to the state that it just commits and applies the latest snapshot.
func newLog(storage Storage) *RaftLog {
	// Your Code Here (2A).
	firstIndex, err := storage.FirstIndex()
	if err != nil {
		panic(err)
	}
	lastIndex, err := storage.LastIndex()
	if err != nil {
		panic(err)
	}

	// The entry immediately before FirstIndex is retained for matching.
	offset := firstIndex - 1
	term, err := storage.Term(offset)
	if err != nil && err != ErrCompacted {
		panic(err)
	}

	entries, err := storage.Entries(firstIndex, lastIndex+1)
	if err != nil && err != ErrUnavailable {
		panic(err)
	}

	all := make([]pb.Entry, 0, len(entries)+1)
	all = append(all, pb.Entry{Index: offset, Term: term})
	all = append(all, entries...)

	return &RaftLog{
		storage:   storage,
		committed: offset,
		applied:   offset,
		stabled:   lastIndex,
		entries:   all,
	}
}

// firstIndex returns the index of the first available real entry.
func (l *RaftLog) firstIndex() uint64 {
	return l.entries[0].Index + 1
}

// lastIndex returns the index of the last entry, including unstable ones.
func (l *RaftLog) lastIndex() uint64 {
	return l.entries[len(l.entries)-1].Index
}

// restore installs a snapshot as the new log baseline.
func (l *RaftLog) restore(snapshot *pb.Snapshot) {
	index := snapshot.GetMetadata().GetIndex()
	term := snapshot.GetMetadata().GetTerm()
	l.entries = []pb.Entry{{Index: index, Term: term}}
	l.committed = index
	l.applied = index
	l.stabled = index
	l.pendingSnapshot = snapshot
}

// maybeCompact drops the in-memory prefix already compacted by storage.
func (l *RaftLog) maybeCompact() {
	// Your Code Here (2C).
	firstIndex, err := l.storage.FirstIndex()
	if err != nil {
		panic(err)
	}
	compactIndex := firstIndex - 1
	offset := l.entries[0].Index
	if compactIndex <= offset {
		return
	}
	if compactIndex > l.applied {
		compactIndex = l.applied
	}
	if compactIndex <= offset {
		return
	}
	// Keep the dummy entry at the new compaction offset.
	keep := compactIndex - offset
	l.entries = append([]pb.Entry{}, l.entries[keep:]...)
	if l.stabled < compactIndex {
		l.stabled = compactIndex
	}
}

// allEntries return all the entries not compacted.
// note, exclude any dummy entries from the return value.
// note, this is one of the test stub functions you need to implement.
func (l *RaftLog) allEntries() []pb.Entry {
	// Your Code Here (2A).
	ents := make([]pb.Entry, len(l.entries)-1)
	copy(ents, l.entries[1:])
	return ents
}

// unstableEntries return all the unstable entries
func (l *RaftLog) unstableEntries() []pb.Entry {
	// Your Code Here (2A).
	ents := make([]pb.Entry, 0)
	offset := l.entries[0].Index
	if l.stabled >= l.lastIndex() {
		return ents
	}
	start := l.stabled + 1
	if start < l.firstIndex() {
		start = l.firstIndex()
	}
	for i := start; i <= l.lastIndex(); i++ {
		ents = append(ents, l.entries[i-offset])
	}
	return ents
}

// nextEnts returns all the committed but not applied entries
func (l *RaftLog) nextEnts() (ents []pb.Entry) {
	// Your Code Here (2A).
	if l.committed <= l.applied {
		return nil
	}
	lo := l.applied + 1
	hi := l.committed + 1
	return l.slice(lo, hi)
}

// slice returns entries in [lo, hi). It consults storage for entries that
// have already been persisted and the in-memory tail for unstable entries.
func (l *RaftLog) slice(lo, hi uint64) []pb.Entry {
	if lo >= hi {
		return []pb.Entry{}
	}
	offset := l.entries[0].Index
	if lo < l.firstIndex() {
		lo = l.firstIndex()
	}
	if hi > l.lastIndex()+1 {
		hi = l.lastIndex() + 1
	}
	if lo >= hi {
		return []pb.Entry{}
	}
	if lo >= l.firstIndex() {
		out := make([]pb.Entry, 0, hi-lo)
		for i := lo; i < hi; i++ {
			out = append(out, l.entries[i-offset])
		}
		return out
	}
	ents, err := l.storage.Entries(lo, hi)
	if err != nil {
		panic(err)
	}
	return ents
}

// LastIndex return the last index of the log entries
func (l *RaftLog) LastIndex() uint64 {
	// Your Code Here (2A).
	return l.lastIndex()
}

// Term return the term of the entry in the given index
func (l *RaftLog) Term(i uint64) (uint64, error) {
	// Your Code Here (2A).
	offset := l.entries[0].Index
	if i < offset {
		return 0, ErrCompacted
	}
	if i > l.lastIndex() {
		return 0, ErrUnavailable
	}
	return l.entries[i-offset].Term, nil
}

// matchTerm reports whether the entry at index has the given term.
func (l *RaftLog) matchTerm(index, term uint64) bool {
	t, err := l.Term(index)
	return err == nil && t == term
}

// commitTo moves the commit index forward, never backwards and never past
// the end of the log.
func (l *RaftLog) commitTo(to uint64) {
	if to > l.committed {
		last := l.lastIndex()
		if to > last {
			to = last
		}
		if to > l.committed {
			l.committed = to
		}
	}
}

// truncateFrom removes the entry at index and everything after it. It also
// moves the stable index back if a persisted suffix is discarded.
func (l *RaftLog) truncateFrom(index uint64) {
	offset := l.entries[0].Index
	if index <= offset {
		panic("truncateFrom before compacted offset")
	}
	l.entries = l.entries[:index-offset]
	if l.stabled >= index {
		l.stabled = index - 1
	}
}

// appendEntries appends entries which start at lastIndex+1.
func (l *RaftLog) appendEntries(ents ...pb.Entry) {
	l.entries = append(l.entries, ents...)
}
