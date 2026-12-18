package raftstore

import (
	"bytes"

	"github.com/Connor1996/badger"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/message"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/meta"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/util"
	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
	"github.com/pingcap-incubator/tinykv/log"
	"github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
	"github.com/pingcap-incubator/tinykv/proto/pkg/metapb"
	"github.com/pingcap-incubator/tinykv/proto/pkg/raft_cmdpb"
	rspb "github.com/pingcap-incubator/tinykv/proto/pkg/raft_serverpb"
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

func cloneRegion(region *metapb.Region) *metapb.Region {
	out := new(metapb.Region)
	if err := util.CloneMsg(region, out); err != nil {
		log.Fatalf("clone region failed: %v", err)
	}
	return out
}

func (d *peerMsgHandler) updateStoreMeta(oldRegion, newRegion, extraRegion *metapb.Region) {
	storeMeta := d.ctx.storeMeta
	storeMeta.Lock()
	defer storeMeta.Unlock()
	if oldRegion != nil {
		storeMeta.regionRanges.Delete(&regionItem{region: oldRegion})
	}
	storeMeta.regionRanges.ReplaceOrInsert(&regionItem{region: newRegion})
	storeMeta.regions[newRegion.GetId()] = newRegion
	if extraRegion != nil {
		storeMeta.regionRanges.ReplaceOrInsert(&regionItem{region: extraRegion})
		storeMeta.regions[extraRegion.GetId()] = extraRegion
	}
}

func (d *peerMsgHandler) createSplitPeer(region *metapb.Region, parentIsLeader bool) {
	if util.FindPeer(region, d.storeID()) == nil {
		return
	}
	if d.ctx.router.get(region.GetId()) != nil {
		return
	}
	peer, err := createPeer(d.storeID(), d.ctx.cfg, d.ctx.regionTaskSender, d.ctx.engine, region)
	if err != nil {
		log.Fatalf("%s create split peer for region %d failed: %v", d.Tag, region.GetId(), err)
	}
	d.ctx.router.register(peer)
	_ = d.ctx.router.send(region.GetId(), message.Msg{Type: message.MsgTypeStart})
	peer.MaybeCampaign(parentIsLeader)
	if parentIsLeader {
		// The parent leader's peer in the new region campaigns immediately.
		// Report the new region now with that expected leader so clients can
		// discover it without waiting for a full election timeout.
		peer.HeartbeatScheduler(d.ctx.schedulerTaskSender)
	}
}

func (d *peerMsgHandler) applyCommittedEntry(entry *eraftpb.Entry) {
	req := new(raft_cmdpb.RaftCmdRequest)
	var confChange *eraftpb.ConfChange

	if entry.GetEntryType() == eraftpb.EntryType_EntryConfChange {
		cc := new(eraftpb.ConfChange)
		if err := cc.Unmarshal(entry.Data); err != nil {
			log.Fatalf("%s failed to unmarshal conf change at %d: %v", d.Tag, entry.Index, err)
		}
		confChange = cc
		if len(cc.Context) > 0 {
			if err := req.Unmarshal(cc.Context); err != nil {
				log.Fatalf("%s failed to unmarshal conf change request at %d: %v", d.Tag, entry.Index, err)
			}
		}
	} else if len(entry.GetData()) > 0 {
		if err := req.Unmarshal(entry.Data); err != nil {
			log.Fatalf("%s failed to unmarshal raft command at %d: %v", d.Tag, entry.Index, err)
		}
	}

	resp := newCmdResp()
	kvWB := new(engine_util.WriteBatch)
	var snapRequested bool
	prevRegion := d.Region()
	var updatedRegion *metapb.Region
	var newRegion *metapb.Region
	var removeSelf bool
	parentIsLeader := d.IsLeader()

	// A request may pass the propose-time epoch check and then be ordered
	// after a split/conf-change in the raft log. Re-check at apply time so a
	// Snap/Get cannot return a region that no longer contains the caller's
	// key range; the client will retry with updated region metadata.
	applyEpochErr := false
	if req.GetAdminRequest() == nil && req.GetHeader() != nil {
		if err := util.CheckRegionEpoch(req, prevRegion, true); err != nil {
			BindRespError(resp, err)
			applyEpochErr = true
		}
	}

	if !applyEpochErr {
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
	}

	var compactIndex uint64
	if admin := req.GetAdminRequest(); admin != nil {
		switch admin.GetCmdType() {
		case raft_cmdpb.AdminCmdType_CompactLog:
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
		case raft_cmdpb.AdminCmdType_ChangePeer:
			change := admin.GetChangePeer()
			region := cloneRegion(prevRegion)
			peer := change.GetPeer()
			changed := false
			if change.GetChangeType() == eraftpb.ConfChangeType_AddNode {
				if util.FindPeer(region, peer.GetStoreId()) == nil {
					region.Peers = append(region.Peers, peer)
					region.RegionEpoch.ConfVer++
					changed = true
				}
			} else {
				for i, p := range region.Peers {
					if p.GetId() == peer.GetId() {
						region.Peers = append(region.Peers[:i], region.Peers[i+1:]...)
						region.RegionEpoch.ConfVer++
						changed = true
						removeSelf = peer.GetId() == d.PeerId()
						break
					}
				}
			}
			if changed {
				meta.WriteRegionState(kvWB, region, rspb.PeerState_Normal)
				updatedRegion = region
			}
			resp.AdminResponse = &raft_cmdpb.AdminResponse{
				CmdType:    raft_cmdpb.AdminCmdType_ChangePeer,
				ChangePeer: &raft_cmdpb.ChangePeerResponse{Region: region},
			}
			if confChange == nil {
				confChange = &eraftpb.ConfChange{
					ChangeType: change.GetChangeType(),
					NodeId:     peer.GetId(),
				}
			}
			if peer.GetId() != d.PeerId() {
				d.insertPeerCache(peer)
			}
		case raft_cmdpb.AdminCmdType_Split:
			split := admin.GetSplit()
			splitKey := split.GetSplitKey()
			if len(splitKey) == 0 || bytes.Compare(splitKey, prevRegion.GetStartKey()) <= 0 ||
				(len(prevRegion.GetEndKey()) > 0 && bytes.Compare(splitKey, prevRegion.GetEndKey()) >= 0) {
				BindRespError(resp, &util.ErrKeyNotInRegion{Key: splitKey, Region: prevRegion})
				break
			}

			left := cloneRegion(prevRegion)
			left.EndKey = append([]byte{}, splitKey...)
			left.RegionEpoch.Version++

			rightPeers := make([]*metapb.Peer, 0, len(prevRegion.Peers))
			for i, p := range prevRegion.Peers {
				newID := uint64(0)
				if i < len(split.GetNewPeerIds()) {
					newID = split.GetNewPeerIds()[i]
				}
				rightPeers = append(rightPeers, &metapb.Peer{Id: newID, StoreId: p.GetStoreId()})
			}
			right := &metapb.Region{
				Id:          split.GetNewRegionId(),
				StartKey:    append([]byte{}, splitKey...),
				EndKey:      append([]byte{}, prevRegion.GetEndKey()...),
				RegionEpoch: &metapb.RegionEpoch{Version: left.RegionEpoch.Version, ConfVer: left.RegionEpoch.ConfVer},
				Peers:       rightPeers,
			}
			meta.WriteRegionState(kvWB, left, rspb.PeerState_Normal)
			meta.WriteRegionState(kvWB, right, rspb.PeerState_Normal)
			updatedRegion = left
			newRegion = right
			resp.AdminResponse = &raft_cmdpb.AdminResponse{
				CmdType: raft_cmdpb.AdminCmdType_Split,
				Split:   &raft_cmdpb.SplitResponse{Regions: []*metapb.Region{left, right}},
			}
		}
	}

	// Data, region metadata and applied index must be persisted atomically.
	d.peerStorage.applyState.AppliedIndex = entry.Index
	if err := kvWB.SetMeta(meta.ApplyStateKey(d.regionId), d.peerStorage.applyState); err != nil {
		log.Fatalf("%s set apply state failed: %v", d.Tag, err)
	}
	if err := kvWB.WriteToDB(d.ctx.engine.Kv); err != nil {
		log.Fatalf("%s apply entry %d failed: %v", d.Tag, entry.Index, err)
	}

	if updatedRegion != nil {
		d.SetRegion(updatedRegion)
		d.updateStoreMeta(prevRegion, updatedRegion, newRegion)
		if d.IsLeader() && !removeSelf {
			// Publish the new epoch/range immediately instead of waiting for
			// the next periodic scheduler heartbeat. This is especially
			// important for closing the range gap created by a split.
			d.HeartbeatScheduler(d.ctx.schedulerTaskSender)
		}
	}
	if confChange != nil {
		d.RaftGroup.ApplyConfChange(*confChange)
	}
	if newRegion != nil {
		d.createSplitPeer(newRegion, parentIsLeader)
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
	if p != nil && p.term == entry.Term {
		if p.cb != nil {
			p.cb.Txn = snapTxn
			p.cb.Done(resp)
		} else if snapTxn != nil {
			snapTxn.Discard()
		}
	} else {
		if snapTxn != nil {
			snapTxn.Discard()
		}
		if p != nil {
			NotifyStaleReq(d.Term(), p.cb)
		}
	}

	// A removed peer must stop its Raft module after the removal is committed.
	if removeSelf {
		d.destroyPeer()
	}
}
