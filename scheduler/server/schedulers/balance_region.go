// Copyright 2017 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package schedulers

import (
	"sort"

	"github.com/pingcap-incubator/tinykv/scheduler/server/core"
	"github.com/pingcap-incubator/tinykv/scheduler/server/schedule"
	"github.com/pingcap-incubator/tinykv/scheduler/server/schedule/filter"
	"github.com/pingcap-incubator/tinykv/scheduler/server/schedule/operator"
	"github.com/pingcap-incubator/tinykv/scheduler/server/schedule/opt"
	"github.com/pingcap/log"
	"go.uber.org/zap"
)

func init() {
	schedule.RegisterSliceDecoderBuilder("balance-region", func(args []string) schedule.ConfigDecoder {
		return func(v interface{}) error {
			return nil
		}
	})
	schedule.RegisterScheduler("balance-region", func(opController *schedule.OperatorController, storage *core.Storage, decoder schedule.ConfigDecoder) (schedule.Scheduler, error) {
		return newBalanceRegionScheduler(opController), nil
	})
}

const (
	// balanceRegionRetryLimit is the limit to retry schedule for selected store.
	balanceRegionRetryLimit = 10
	balanceRegionName       = "balance-region-scheduler"
)

type balanceRegionScheduler struct {
	*baseScheduler
	name         string
	opController *schedule.OperatorController
}

// newBalanceRegionScheduler creates a scheduler that tends to keep regions on
// each store balanced.
func newBalanceRegionScheduler(opController *schedule.OperatorController, opts ...BalanceRegionCreateOption) schedule.Scheduler {
	base := newBaseScheduler(opController)
	s := &balanceRegionScheduler{
		baseScheduler: base,
		opController:  opController,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// BalanceRegionCreateOption is used to create a scheduler with an option.
type BalanceRegionCreateOption func(s *balanceRegionScheduler)

func (s *balanceRegionScheduler) GetName() string {
	if s.name != "" {
		return s.name
	}
	return balanceRegionName
}

func (s *balanceRegionScheduler) GetType() string {
	return "balance-region"
}

func (s *balanceRegionScheduler) IsScheduleAllowed(cluster opt.Cluster) bool {
	return s.opController.OperatorCount(operator.OpRegion) < cluster.GetRegionScheduleLimit()
}

func (s *balanceRegionScheduler) Schedule(cluster opt.Cluster) *operator.Operator {
	// Your Code Here (3C).
	filters := []filter.Filter{
		filter.StoreStateFilter{ActionScope: s.GetName(), MoveRegion: true},
	}
	stores := cluster.GetStores()
	sources := filter.SelectSourceStores(stores, filters, cluster)
	targets := filter.SelectTargetStores(stores, filters, cluster)

	sort.Slice(sources, func(i, j int) bool {
		return sources[i].GetRegionSize() > sources[j].GetRegionSize()
	})
	sort.Slice(targets, func(i, j int) bool {
		return targets[i].GetRegionSize() < targets[j].GetRegionSize()
	})

	for _, source := range sources {
		sourceID := source.GetID()
		for retry := 0; retry < balanceRegionRetryLimit; retry++ {
			region := cluster.RandPendingRegion(sourceID, core.HealthRegionAllowPending())
			if region == nil {
				region = cluster.RandFollowerRegion(sourceID, core.HealthRegion())
			}
			if region == nil {
				region = cluster.RandLeaderRegion(sourceID, core.HealthRegion())
			}
			if region == nil {
				break
			}
			if len(region.GetPeers()) < cluster.GetMaxReplicas() {
				break
			}

			for _, target := range targets {
				targetID := target.GetID()
				if targetID == sourceID || region.GetStorePeer(targetID) != nil {
					continue
				}
				if source.GetRegionSize()-target.GetRegionSize() <= 2*region.GetApproximateSize() {
					continue
				}
				peer, err := cluster.AllocPeer(targetID)
				if err != nil {
					log.Debug("failed to allocate peer", zap.Uint64("store", targetID), zap.Error(err))
					continue
				}
				op, err := operator.CreateMovePeerOperator(
					s.GetName(), cluster, region, operator.OpBalance, sourceID, targetID, peer.GetId())
				if err != nil {
					log.Debug("failed to create move-peer operator",
						zap.Uint64("region", region.GetID()), zap.Error(err))
					continue
				}
				return op
			}
		}
	}
	return nil
}
