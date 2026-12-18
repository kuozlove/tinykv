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

import (
	"errors"
	"math/rand"
	"sort"

	pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
)

// None is a placeholder node ID used when there is no leader.
const None uint64 = 0

// StateType represents the role of a node in a cluster.
type StateType uint64

const (
	StateFollower StateType = iota
	StateCandidate
	StateLeader
)

var stmap = [...]string{
	"StateFollower",
	"StateCandidate",
	"StateLeader",
}

func (st StateType) String() string {
	return stmap[uint64(st)]
}

// ErrProposalDropped is returned when the proposal is ignored by some cases,
// so that the proposer can be notified and fail fast.
var ErrProposalDropped = errors.New("raft proposal dropped")

// Config contains the parameters to start a raft.
type Config struct {
	// ID is the identity of the local raft. ID cannot be 0.
	ID uint64

	// peers contains the IDs of all nodes (including self) in the raft cluster. It
	// should only be set when starting a new raft cluster. Restarting raft from
	// previous configuration will panic if peers is set. peer is private and only
	// used for testing right now.
	peers []uint64

	// ElectionTick is the number of Node.Tick invocations that must pass between
	// elections. That is, if a follower does not receive any message from the
	// leader of current term before ElectionTick has elapsed, it will become
	// candidate and start an election. ElectionTick must be greater than
	// HeartbeatTick. We suggest ElectionTick = 10 * HeartbeatTick to avoid
	// unnecessary leader switching.
	ElectionTick int
	// HeartbeatTick is the number of Node.Tick invocations that must pass between
	// heartbeats. That is, a leader sends heartbeat messages to maintain its
	// leadership every HeartbeatTick ticks.
	HeartbeatTick int

	// Storage is the storage for raft. raft generates entries and states to be
	// stored in storage. raft reads the persisted entries and states out of
	// Storage when it needs. raft reads out the previous state and configuration
	// out of storage when restarting.
	Storage Storage
	// Applied is the last applied index. It should only be set when restarting
	// raft. raft will not return entries to the application smaller or equal to
	// Applied. If Applied is unset when restarting, raft might return previous
	// applied entries. This is a very application dependent configuration.
	Applied uint64
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("cannot use none as id")
	}

	if c.HeartbeatTick <= 0 {
		return errors.New("heartbeat tick must be greater than 0")
	}

	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("election tick must be greater than heartbeat tick")
	}

	if c.Storage == nil {
		return errors.New("storage cannot be nil")
	}

	return nil
}

// Progress represents a follower’s progress in the view of the leader. Leader maintains
// progresses of all followers, and sends entries to the follower based on its progress.
type Progress struct {
	Match, Next uint64
}

type Raft struct {
	id uint64

	Term uint64
	Vote uint64

	// the log
	RaftLog *RaftLog

	// log replication progress of each peers
	Prs map[uint64]*Progress

	// this peer's role
	State StateType

	// votes records
	votes map[uint64]bool

	// msgs need to send
	msgs []pb.Message

	// the leader id
	Lead uint64

	// heartbeat interval, should send
	heartbeatTimeout int
	// baseline of election interval
	electionTimeout int
	// randomized election timeout for the current term/role
	randomizedElectionTimeout int
	// number of ticks since it reached last heartbeatTimeout.
	// only leader keeps heartbeatElapsed.
	heartbeatElapsed int
	// Ticks since it reached last electionTimeout when it is leader or candidate.
	// Number of ticks since it reached last electionTimeout or received a
	// valid message from current leader when it is a follower.
	electionElapsed int

	// leadTransferee is id of the leader transfer target when its value is not zero.
	// Follow the procedure defined in section 3.10 of Raft phd thesis.
	// (Used in 3A leader transfer)
	leadTransferee uint64

	// Only one conf change may be pending (in the log, but not yet
	// applied) at a time. This is enforced via PendingConfIndex, which
	// is set to a value >= the log index of the latest pending
	// configuration change (if any). Config changes are only allowed to
	// be proposed if the leader's applied index is greater than this
	// value.
	// (Used in 3A conf change)
	PendingConfIndex uint64
}

// newRaft return a raft peer with the given config
func newRaft(c *Config) *Raft {
	if err := c.validate(); err != nil {
		panic(err.Error())
	}
	// Your Code Here (2A).
	hardState, confState, err := c.Storage.InitialState()
	if err != nil {
		panic(err)
	}
	raftLog := newLog(c.Storage)

	peerIDs := c.peers
	if len(peerIDs) == 0 {
		peerIDs = confState.Nodes
	}
	// An empty peer set means this is an uninitialized replicated peer (or a
	// removed member), not a one-node cluster. In particular, do not invent a
	// sole local voter: a new peer could otherwise elect itself with quorum 1
	// before its snapshot/configuration arrives.
	prs := make(map[uint64]*Progress, len(peerIDs))
	for _, id := range peerIDs {
		prs[id] = &Progress{Next: raftLog.lastIndex() + 1}
	}

	r := &Raft{
		id:               c.ID,
		Term:             hardState.Term,
		Vote:             hardState.Vote,
		RaftLog:          raftLog,
		Prs:              prs,
		State:            StateFollower,
		Lead:             None,
		heartbeatTimeout: c.HeartbeatTick,
		electionTimeout:  c.ElectionTick,
	}
	if hardState.Commit > raftLog.committed {
		raftLog.commitTo(hardState.Commit)
	}
	applied := raftLog.entries[0].Index
	if c.Applied > applied {
		applied = c.Applied
	}
	if applied > raftLog.committed {
		raftLog.committed = applied
	}
	raftLog.applied = applied

	r.becomeFollower(r.Term, None)
	return r
}

func (r *Raft) quorum() int {
	return len(r.Prs)/2 + 1
}

func (r *Raft) resetRandomizedElectionTimeout() {
	r.randomizedElectionTimeout = r.electionTimeout + rand.Intn(r.electionTimeout)
}

// reset clears volatile term state when the term changes.
func (r *Raft) reset(term uint64) {
	if r.Term != term {
		r.Term = term
		r.Vote = None
	}
	r.Lead = None
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.leadTransferee = 0
	r.resetRandomizedElectionTimeout()
}

func (r *Raft) send(m pb.Message) {
	if m.From == None {
		m.From = r.id
	}
	if m.Term == 0 {
		m.Term = r.Term
	}
	r.msgs = append(r.msgs, m)
}

func (r *Raft) hardState() pb.HardState {
	return pb.HardState{Term: r.Term, Vote: r.Vote, Commit: r.RaftLog.committed}
}

func (r *Raft) softState() *SoftState {
	return &SoftState{Lead: r.Lead, RaftState: r.State}
}

func (r *Raft) lastTerm() uint64 {
	t, err := r.RaftLog.Term(r.RaftLog.LastIndex())
	if err != nil {
		panic(err)
	}
	return t
}

// sendAppend sends an append RPC with new entries (if any) and the
// current commit index to the given peer. Returns true if a message was sent.
func (r *Raft) sendAppend(to uint64) bool {
	// Your Code Here (2A).
	pr, ok := r.Prs[to]
	if !ok || to == r.id {
		return false
	}
	prevIndex := pr.Next - 1
	prevTerm, err := r.RaftLog.Term(prevIndex)
	if err != nil {
		if err == ErrCompacted {
			r.sendSnapshot(to)
		}
		// The follower is too far behind and needs a snapshot. If snapshot
		// generation is temporarily unavailable, a later heartbeat retries.
		return false
	}

	lastIndex := r.RaftLog.LastIndex()
	entries := make([]*pb.Entry, 0)
	if pr.Next <= lastIndex {
		ents := r.RaftLog.slice(pr.Next, lastIndex+1)
		for i := range ents {
			e := ents[i]
			entries = append(entries, &e)
		}
	}

	r.send(pb.Message{
		MsgType: pb.MessageType_MsgAppend,
		To:      to,
		Index:   prevIndex,
		LogTerm: prevTerm,
		Commit:  r.RaftLog.committed,
		Entries: entries,
	})
	if len(entries) > 0 {
		// Do not advance pr.Next optimistically: it moves only after a
		// successful AppendEntries response, which also makes retries and
		// conflict handling straightforward.
	}
	return true
}

// sendHeartbeat sends a heartbeat RPC to the given peer.
func (r *Raft) sendHeartbeat(to uint64) {
	// Your Code Here (2A).
	// Heartbeats in this skeleton carry no commit index; commit propagation
	// happens through MsgAppend. Commit == 0 also marks the heartbeat as an
	// initial message, allowing a store to create a missing peer.
	r.send(pb.Message{
		MsgType: pb.MessageType_MsgHeartbeat,
		To:      to,
	})
}

func (r *Raft) sendSnapshot(to uint64) {
	snapshot, err := r.RaftLog.storage.Snapshot()
	if err != nil || IsEmptySnap(&snapshot) {
		// A snapshot restored from an incoming message may not yet have
		// been persisted by the application. Reuse it directly; this also
		// covers the unit-test MemoryStorage case.
		if r.RaftLog.pendingSnapshot != nil {
			snapshot = *r.RaftLog.pendingSnapshot
		} else {
			// ErrSnapshotTemporarilyUnavailable is expected while the region
			// worker is generating the snapshot. Retry on a later heartbeat.
			return
		}
	}
	if IsEmptySnap(&snapshot) {
		return
	}
	r.send(pb.Message{
		MsgType:  pb.MessageType_MsgSnapshot,
		To:       to,
		Snapshot: &snapshot,
	})
}

func (r *Raft) bcastAppend() {
	for id := range r.Prs {
		if id == r.id {
			continue
		}
		r.sendAppend(id)
	}
}

func (r *Raft) bcastHeartbeat() {
	for id := range r.Prs {
		if id == r.id {
			continue
		}
		r.sendHeartbeat(id)
	}
}

// maybeCommit advances the commit index to the highest current-term entry
// replicated on a quorum. It returns true if the commit index changed.
func (r *Raft) maybeCommit() bool {
	if r.State != StateLeader || len(r.Prs) == 0 {
		return false
	}
	matches := make([]uint64, 0, len(r.Prs))
	for _, pr := range r.Prs {
		matches = append(matches, pr.Match)
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	n := matches[r.quorum()-1]
	if n <= r.RaftLog.committed {
		return false
	}
	if term, err := r.RaftLog.Term(n); err != nil || term != r.Term {
		return false
	}
	r.RaftLog.commitTo(n)
	// Tell followers about the new commit index.
	r.bcastAppend()
	return true
}

// tick advances the internal logical clock by a single tick.
func (r *Raft) tick() {
	// Your Code Here (2A).
	if _, ok := r.Prs[r.id]; !ok {
		// Uninitialized peers must wait for a leader message/snapshot before
		// joining elections; removed peers must not campaign either.
		return
	}
	if r.State == StateLeader {
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.heartbeatTimeout {
			r.heartbeatElapsed = 0
			_ = r.Step(pb.Message{MsgType: pb.MessageType_MsgBeat})
		}
		return
	}
	r.electionElapsed++
	if r.electionElapsed >= r.randomizedElectionTimeout {
		r.electionElapsed = 0
		_ = r.Step(pb.Message{MsgType: pb.MessageType_MsgHup})
	}
}

// becomeFollower transform this peer's state to Follower
func (r *Raft) becomeFollower(term uint64, lead uint64) {
	// Your Code Here (2A).
	r.reset(term)
	r.State = StateFollower
	r.Lead = lead
	r.votes = nil
}

// becomeCandidate transform this peer's state to candidate
func (r *Raft) becomeCandidate() {
	// Your Code Here (2A).
	r.Term++
	r.reset(r.Term)
	r.State = StateCandidate
	r.Lead = None
	r.votes = map[uint64]bool{r.id: true}
}

// becomeLeader transform this peer's state to leader
func (r *Raft) becomeLeader() {
	// Your Code Here (2A).
	// NOTE: Leader should propose a noop entry on its term
	r.reset(r.Term)
	r.State = StateLeader
	r.Lead = r.id
	r.heartbeatElapsed = 0

	lastIndex := r.RaftLog.LastIndex()
	for id, pr := range r.Prs {
		pr.Match = 0
		pr.Next = lastIndex + 1
		if id == r.id {
			pr.Match = lastIndex
		}
	}

	// The noop entry commits an entry of the new leader's term, which is
	// required before entries from older terms can be committed.
	r.appendEntry(pb.Entry{Data: nil})
	r.maybeCommit()
	// Replicate the noop immediately. Besides establishing the new leader
	// on followers, this lets a single-node cluster commit it at once.
	r.bcastAppend()
}

func (r *Raft) campaign() {
	if _, ok := r.Prs[r.id]; !ok {
		return
	}
	r.becomeCandidate()
	if r.quorum() == 1 {
		r.becomeLeader()
		return
	}
	lastIndex := r.RaftLog.LastIndex()
	lastTerm := r.lastTerm()
	for id := range r.Prs {
		if id == r.id {
			continue
		}
		r.send(pb.Message{
			MsgType: pb.MessageType_MsgRequestVote,
			To:      id,
			Index:   lastIndex,
			LogTerm: lastTerm,
		})
	}
}

func (r *Raft) poll(id uint64, granted bool) {
	if _, ok := r.votes[id]; ok {
		return
	}
	r.votes[id] = granted
	grantedVotes := 0
	rejectedVotes := 0
	for _, vote := range r.votes {
		if vote {
			grantedVotes++
		} else {
			rejectedVotes++
		}
	}
	if grantedVotes >= r.quorum() {
		r.becomeLeader()
	} else if rejectedVotes >= r.quorum() {
		r.becomeFollower(r.Term, None)
	}
}

func (r *Raft) upToDate(index, term uint64) bool {
	lastIndex := r.RaftLog.LastIndex()
	lastTerm := r.lastTerm()
	return term > lastTerm || (term == lastTerm && index >= lastIndex)
}

func (r *Raft) handleRequestVote(m pb.Message) {
	grant := (r.Vote == None || r.Vote == m.From) && r.upToDate(m.Index, m.LogTerm)
	if grant {
		r.Vote = m.From
		r.electionElapsed = 0
	}
	r.send(pb.Message{
		MsgType: pb.MessageType_MsgRequestVoteResponse,
		To:      m.From,
		Reject:  !grant,
	})
}

// Step the entrance of handle message, see `MessageType`
// on `eraftpb.proto` for what msgs should be handled
func (r *Raft) Step(m pb.Message) error {
	// Your Code Here (2A).
	local := m.MsgType == pb.MessageType_MsgHup ||
		m.MsgType == pb.MessageType_MsgBeat ||
		m.MsgType == pb.MessageType_MsgPropose ||
		m.MsgType == pb.MessageType_MsgTransferLeader

	if !local {
		if m.Term > r.Term {
			lead := m.From
			if m.MsgType == pb.MessageType_MsgRequestVote {
				lead = None
			}
			r.becomeFollower(m.Term, lead)
		} else if m.Term < r.Term {
			if m.MsgType == pb.MessageType_MsgRequestVote {
				r.send(pb.Message{
					MsgType: pb.MessageType_MsgRequestVoteResponse,
					To:      m.From,
					Reject:  true,
				})
			}
			return nil
		}
	}

	if m.MsgType == pb.MessageType_MsgRequestVote {
		r.handleRequestVote(m)
		return nil
	}

	if m.MsgType == pb.MessageType_MsgTransferLeader {
		r.handleTransferLeader(m)
		return nil
	}
	if m.MsgType == pb.MessageType_MsgTimeoutNow {
		// A removed/non-member must not start an election.
		if _, ok := r.Prs[r.id]; !ok {
			return nil
		}
		if r.State != StateLeader {
			// Start immediately without waiting for the election timeout.
			r.campaign()
		}
		return nil
	}

	switch r.State {
	case StateFollower:
		switch m.MsgType {
		case pb.MessageType_MsgHup:
			r.campaign()
		case pb.MessageType_MsgAppend:
			r.handleAppendEntries(m)
		case pb.MessageType_MsgHeartbeat:
			r.handleHeartbeat(m)
		case pb.MessageType_MsgSnapshot:
			r.handleSnapshot(m)
		case pb.MessageType_MsgPropose:
			if r.Lead != None {
				m.To = r.Lead
				r.send(m)
			}
		}
	case StateCandidate:
		switch m.MsgType {
		case pb.MessageType_MsgHup:
			r.campaign()
		case pb.MessageType_MsgRequestVoteResponse:
			r.poll(m.From, !m.Reject)
		case pb.MessageType_MsgAppend:
			r.becomeFollower(m.Term, m.From)
			r.handleAppendEntries(m)
		case pb.MessageType_MsgHeartbeat:
			r.becomeFollower(m.Term, m.From)
			r.handleHeartbeat(m)
		case pb.MessageType_MsgSnapshot:
			r.becomeFollower(m.Term, m.From)
			r.handleSnapshot(m)
		}
	case StateLeader:
		switch m.MsgType {
		case pb.MessageType_MsgBeat:
			r.bcastHeartbeat()
		case pb.MessageType_MsgPropose:
			if r.leadTransferee != None {
				// Stop accepting proposals while leadership transfer is pending.
				return nil
			}
			ents := make([]pb.Entry, 0, len(m.Entries))
			for _, e := range m.Entries {
				ents = append(ents, *e)
			}
			r.appendEntry(ents...)
			r.maybeCommit()
			r.bcastAppend()
		case pb.MessageType_MsgAppendResponse:
			r.handleAppendResponse(m)
		case pb.MessageType_MsgHeartbeatResponse:
			if pr := r.Prs[m.From]; pr != nil && pr.Match < r.RaftLog.LastIndex() {
				r.sendAppend(m.From)
			}
		}
	}
	return nil
}

func (r *Raft) appendEntry(ents ...pb.Entry) {
	lastIndex := r.RaftLog.LastIndex()
	for i := range ents {
		ents[i].Index = lastIndex + 1 + uint64(i)
		ents[i].Term = r.Term
	}
	r.RaftLog.appendEntries(ents...)
	if pr := r.Prs[r.id]; pr != nil {
		last := r.RaftLog.LastIndex()
		pr.Match = last
		pr.Next = last + 1
	}
}

func (r *Raft) handleAppendResponse(m pb.Message) {
	pr, ok := r.Prs[m.From]
	if !ok {
		return
	}
	if m.Reject {
		// m.Index is the PrevLogIndex the follower rejected. Retry with
		// the preceding entry: Next = PrevLogIndex.
		next := m.Index
		if next < 1 {
			next = 1
		}
		if next >= pr.Next {
			next = pr.Next - 1
			if next < 1 {
				next = 1
			}
		}
		pr.Next = next
		r.sendAppend(m.From)
		return
	}
	if m.Index > pr.Match {
		pr.Match = m.Index
	}
	pr.Next = pr.Match + 1
	r.maybeCommit()
	if pr.Match < r.RaftLog.LastIndex() {
		r.sendAppend(m.From)
	} else {
		r.maybeSendTimeoutNow(m.From)
	}
}

func (r *Raft) handleTransferLeader(m pb.Message) {
	if r.State != StateLeader {
		// Forward the local request to the known leader.
		if r.Lead != None {
			m.To = r.Lead
			r.send(m)
		}
		return
	}
	target := m.From
	if target == r.id {
		// Cancels any pending transfer and keeps leadership.
		r.leadTransferee = None
		return
	}
	if _, ok := r.Prs[target]; !ok {
		return
	}
	r.leadTransferee = target
	// Help the target catch up before asking it to take over.
	r.sendAppend(target)
	r.maybeSendTimeoutNow(target)
}

func (r *Raft) maybeSendTimeoutNow(target uint64) {
	if r.State != StateLeader || r.leadTransferee != target {
		return
	}
	pr, ok := r.Prs[target]
	if !ok || pr.Match < r.RaftLog.LastIndex() {
		return
	}
	r.leadTransferee = None
	r.send(pb.Message{MsgType: pb.MessageType_MsgTimeoutNow, To: target})
}

// observeLeader gives an uninitialized peer a minimal voter view until its
// snapshot arrives. Without the leader in Prs it would believe quorum is one.
func (r *Raft) observeLeader(from uint64) {
	if len(r.Prs) != 0 {
		return
	}
	last := r.RaftLog.LastIndex()
	r.Prs[r.id] = &Progress{Next: last + 1}
	if from != None && from != r.id {
		r.Prs[from] = &Progress{Next: last + 1}
	}
}

// handleAppendEntries handle AppendEntries RPC request
func (r *Raft) handleAppendEntries(m pb.Message) {
	// Your Code Here (2A).
	r.observeLeader(m.From)
	r.Lead = m.From
	r.electionElapsed = 0

	if m.Index < r.RaftLog.committed {
		r.send(pb.Message{
			MsgType: pb.MessageType_MsgAppendResponse,
			To:      m.From,
			Index:   r.RaftLog.committed,
		})
		return
	}

	if !r.RaftLog.matchTerm(m.Index, m.LogTerm) {
		r.send(pb.Message{
			MsgType: pb.MessageType_MsgAppendResponse,
			To:      m.From,
			Index:   m.Index,
			Reject:  true,
		})
		return
	}

	lastNewIndex := m.Index + uint64(len(m.Entries))
	for i, entryPtr := range m.Entries {
		entry := *entryPtr
		if entry.Index <= r.RaftLog.committed {
			continue
		}
		term, err := r.RaftLog.Term(entry.Index)
		if err == nil {
			if term == entry.Term {
				continue
			}
			// Same index, different term: truncate the conflicting suffix,
			// then append this and all remaining new entries.
			r.RaftLog.truncateFrom(entry.Index)
			for _, e := range m.Entries[i:] {
				r.RaftLog.appendEntries(*e)
			}
			break
		}
		if err == ErrUnavailable {
			for _, e := range m.Entries[i:] {
				r.RaftLog.appendEntries(*e)
			}
			break
		}
		panic(err)
	}

	commit := min(m.Commit, lastNewIndex)
	r.RaftLog.commitTo(commit)
	r.send(pb.Message{
		MsgType: pb.MessageType_MsgAppendResponse,
		To:      m.From,
		Index:   lastNewIndex,
	})
}

// handleHeartbeat handle Heartbeat RPC request
func (r *Raft) handleHeartbeat(m pb.Message) {
	// Your Code Here (2A).
	r.observeLeader(m.From)
	r.Lead = m.From
	r.electionElapsed = 0
	// A heartbeat carries no prev-log matching information, so it must not
	// advance commitIndex. Commit propagation is done by MsgAppend, whose
	// log consistency has been checked.
	r.send(pb.Message{
		MsgType: pb.MessageType_MsgHeartbeatResponse,
		To:      m.From,
	})
}

// handleSnapshot handle Snapshot RPC request
func (r *Raft) handleSnapshot(m pb.Message) {
	// Your Code Here (2C).
	snapshot := m.Snapshot
	if snapshot == nil || IsEmptySnap(snapshot) {
		return
	}
	index := snapshot.GetMetadata().GetIndex()
	if index <= r.RaftLog.committed {
		// Stale snapshot; the current committed state is newer.
		r.send(pb.Message{
			MsgType: pb.MessageType_MsgAppendResponse,
			To:      m.From,
			Index:   r.RaftLog.committed,
		})
		return
	}

	r.RaftLog.restore(snapshot)

	// Membership comes from the snapshot, replacing the old progress map.
	confNodes := snapshot.GetMetadata().GetConfState().GetNodes()
	r.Prs = make(map[uint64]*Progress, len(confNodes))
	for _, id := range confNodes {
		r.Prs[id] = &Progress{Next: index + 1, Match: 0}
	}
	if _, ok := r.Prs[r.id]; !ok {
		r.Prs[r.id] = &Progress{Next: index + 1, Match: index}
	} else {
		r.Prs[r.id].Match = index
	}
	r.Lead = m.From

	r.send(pb.Message{
		MsgType: pb.MessageType_MsgAppendResponse,
		To:      m.From,
		Index:   index,
	})
}

// addNode add a new node to raft group
func (r *Raft) addNode(id uint64) {
	// Your Code Here (3A).
	if _, ok := r.Prs[id]; ok {
		return
	}
	r.Prs[id] = &Progress{Next: r.RaftLog.LastIndex() + 1, Match: 0}
}

// removeNode remove a node from raft group
func (r *Raft) removeNode(id uint64) {
	// Your Code Here (3A).
	delete(r.Prs, id)
	if r.leadTransferee == id {
		r.leadTransferee = 0
	}
	// Shrinking the quorum can make pending current-term entries committed
	// immediately (e.g. removing the only slow follower in a 2-node group).
	if r.State == StateLeader {
		r.maybeCommit()
	}
}
