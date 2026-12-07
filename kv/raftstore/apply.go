package raftstore

import (
	"github.com/Connor1996/badger"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/meta"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/util"
	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
	"github.com/pingcap-incubator/tinykv/log"
	"github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
	"github.com/pingcap-incubator/tinykv/proto/pkg/raft_cmdpb"
)

// rejectStaleProposals fails callbacks whose proposal term has been superseded.
func (d *peerMsgHandler) rejectStaleProposals() {
	if len(d.proposals) == 0 {
		return
	}
	currentTerm := d.Term()
	kept := d.proposals[:0]
	for _, p := range d.proposals {
		if p.term != currentTerm {
			NotifyStaleReq(currentTerm, p.cb)
		} else {
			kept = append(kept, p)
		}
	}
	d.proposals = kept
}

// takeProposal returns the oldest pending proposal if it corresponds to the
// applied entry. Proposals are ordered by their proposed log index.
func (d *peerMsgHandler) takeProposal(index uint64) *proposal {
	if len(d.proposals) == 0 {
		return nil
	}
	p := d.proposals[0]
	if p.index < index {
		// The proposal was skipped (normally already failed by term change).
		d.proposals = d.proposals[1:]
		NotifyStaleReq(d.Term(), p.cb)
		return nil
	}
	if p.index == index {
		d.proposals = d.proposals[1:]
		return p
	}
	return nil
}

func (d *peerMsgHandler) applyCommittedEntry(entry *eraftpb.Entry) {
	req := new(raft_cmdpb.RaftCmdRequest)
	if len(entry.GetData()) > 0 {
		if err := req.Unmarshal(entry.Data); err != nil {
			log.Fatalf("%s failed to unmarshal raft command at %d: %v", d.Tag, entry.Index, err)
		}
	}

	resp := newCmdResp()
	kvWB := new(engine_util.WriteBatch)
	var snapRequested bool

	for _, request := range req.GetRequests() {
		switch request.GetCmdType() {
		case raft_cmdpb.CmdType_Put:
			put := request.GetPut()
			if err := util.CheckKeyInRegion(put.Key, d.Region()); err != nil {
				BindRespError(resp, err)
				break
			}
			kvWB.SetCF(put.Cf, put.Key, put.Value)
			resp.Responses = append(resp.Responses, &raft_cmdpb.Response{
				CmdType: raft_cmdpb.CmdType_Put,
				Put:     &raft_cmdpb.PutResponse{},
			})
		case raft_cmdpb.CmdType_Delete:
			del := request.GetDelete()
			if err := util.CheckKeyInRegion(del.Key, d.Region()); err != nil {
				BindRespError(resp, err)
				break
			}
			kvWB.DeleteCF(del.Cf, del.Key)
			resp.Responses = append(resp.Responses, &raft_cmdpb.Response{
				CmdType: raft_cmdpb.CmdType_Delete,
				Delete:  &raft_cmdpb.DeleteResponse{},
			})
		case raft_cmdpb.CmdType_Get:
			get := request.GetGet()
			if err := util.CheckKeyInRegion(get.Key, d.Region()); err != nil {
				BindRespError(resp, err)
				break
			}
			value, err := engine_util.GetCF(d.ctx.engine.Kv, get.Cf, get.Key)
			if err == badger.ErrKeyNotFound {
				value = nil
			} else if err != nil {
				BindRespError(resp, err)
				break
			}
			resp.Responses = append(resp.Responses, &raft_cmdpb.Response{
				CmdType: raft_cmdpb.CmdType_Get,
				Get:     &raft_cmdpb.GetResponse{Value: value},
			})
		case raft_cmdpb.CmdType_Snap:
			snapRequested = true
			resp.Responses = append(resp.Responses, &raft_cmdpb.Response{
				CmdType: raft_cmdpb.CmdType_Snap,
				Snap:    &raft_cmdpb.SnapResponse{Region: d.Region()},
			})
		default:
			BindRespError(resp, &util.ErrKeyNotInRegion{Key: nil, Region: d.Region()})
		}
		if resp.Header.Error != nil {
			break
		}
	}

	// CompactLog is an admin command which updates only raft metadata.
	var compactIndex uint64
	if admin := req.GetAdminRequest(); admin != nil &&
		admin.GetCmdType() == raft_cmdpb.AdminCmdType_CompactLog {
		compact := admin.GetCompactLog()
		compactIndex = compact.GetCompactIndex()
		if compactIndex > d.peerStorage.truncatedIndex() {
			d.peerStorage.applyState.TruncatedState.Index = compactIndex
			d.peerStorage.applyState.TruncatedState.Term = compact.GetCompactTerm()
		}
		resp.AdminResponse = &raft_cmdpb.AdminResponse{
			CmdType:    raft_cmdpb.AdminCmdType_CompactLog,
			CompactLog: &raft_cmdpb.CompactLogResponse{},
		}
	}

	// Data and applied index must be persisted atomically.
	d.peerStorage.applyState.AppliedIndex = entry.Index
	if err := kvWB.SetMeta(meta.ApplyStateKey(d.regionId), d.peerStorage.applyState); err != nil {
		log.Fatalf("%s set apply state failed: %v", d.Tag, err)
	}
	if err := kvWB.WriteToDB(d.ctx.engine.Kv); err != nil {
		log.Fatalf("%s apply entry %d failed: %v", d.Tag, entry.Index, err)
	}

	if compactIndex > 0 && compactIndex > d.LastCompactedIdx {
		d.ScheduleCompactLog(compactIndex)
	}

	var snapTxn *badger.Txn
	if snapRequested {
		snapTxn = d.ctx.engine.Kv.NewTransaction(false)
	}
	BindRespTerm(resp, d.Term())

	p := d.takeProposal(entry.Index)
	if p == nil {
		if snapTxn != nil {
			snapTxn.Discard()
		}
		return
	}
	if p.term != entry.Term {
		if snapTxn != nil {
			snapTxn.Discard()
		}
		NotifyStaleReq(d.Term(), p.cb)
		return
	}
	if p.cb != nil {
		p.cb.Txn = snapTxn
		p.cb.Done(resp)
	} else if snapTxn != nil {
		snapTxn.Discard()
	}
}
