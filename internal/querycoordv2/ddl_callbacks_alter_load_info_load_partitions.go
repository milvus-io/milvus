// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package querycoordv2

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus/internal/querycoordv2/job"
	"github.com/milvus-io/milvus/internal/querycoordv2/utils"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (s *Server) broadcastAlterLoadConfigCollectionV2ForLoadPartitions(ctx context.Context, req *querypb.LoadPartitionsRequest) error {
	broadcaster, coll, err := s.startBroadcastWithCollectionIDLock(ctx, req.GetCollectionID())
	if err != nil {
		return err
	}
	defer broadcaster.Close()

	// Verify all requested partitions still exist under the collection broadcast lock.
	// Size lookup state to the request (not the collection) so single/small partition
	// loads avoid building a collection-sized hash table.
	reqPartitionIDs := req.GetPartitionIDs()
	if len(reqPartitionIDs) == 1 {
		if !slices.Contains(coll.Partitions, reqPartitionIDs[0]) {
			return merr.WrapErrPartitionNotFound(reqPartitionIDs[0])
		}
	} else if len(reqPartitionIDs) > 1 {
		missing := make(map[int64]struct{}, len(reqPartitionIDs))
		for _, partitionID := range reqPartitionIDs {
			missing[partitionID] = struct{}{}
		}
		for _, partitionID := range coll.Partitions {
			delete(missing, partitionID)
			if len(missing) == 0 {
				break
			}
		}
		if len(missing) > 0 {
			for _, partitionID := range reqPartitionIDs {
				if _, ok := missing[partitionID]; ok {
					return merr.WrapErrPartitionNotFound(partitionID)
				}
			}
		}
	}

	replicaNumber, resourceGroups, scopedResourceGroups, userSpecifiedReplicaMode, err := s.getLoadReplicaConfigForRequest(
		ctx,
		req.GetReplicaNumber(),
		req.GetResourceGroups(),
		req.GetCollectionID(),
	)
	if err != nil {
		return err
	}

	currentLoadConfig := s.getCurrentLoadConfig(ctx, req.GetCollectionID())
	// Node numbers are checked on every load_partitions, which is master's
	// rule and stays the stock binary's. With a form, a scoped request that
	// adds no replica to the groups it names - the same load re-sent while
	// a node of the group restarts, or one that changes only its partitions
	// at the same counts - places nothing and is not admitted against
	// anything, exactly as in the LoadCollection callback: the per-group rule
	// would otherwise refuse a re-send for a group whose query node is
	// restarting, against a collection that is still serving.
	requestedReplicasNumber, err := utils.ReplicaNumberByResourceGroup(resourceGroups, replicaNumber)
	if err != nil {
		return err
	}
	checkNodeNum := !extension.FormInstalled() || len(scopedResourceGroups) == 0 || currentLoadConfig.Collection == nil ||
		scopedLoadAddsReplicas(requestedReplicasNumber, currentLoadConfig)
	expectedReplicasNumber, err := utils.AssignReplica(ctx, s.meta, resourceGroups, replicaNumber, checkNodeNum)
	if err != nil {
		return err
	}

	// With a form installed, a request that names resource groups speaks only
	// for those and leaves the placement of the others alone - same seam, same
	// reason as the LoadCollection callback: without it a scoped
	// LoadPartitions would be read as the whole placement and refused for
	// "changing" the replica number of resource groups it never mentioned. A
	// request that names none - and every request on a stock binary - states
	// the whole placement and this returns what AssignReplica just produced;
	// reading the defaulted list here instead would refuse a bare
	// load_partitions on a collection loaded in another resource group for
	// exactly that reason.
	expectedReplicasNumber = completePlacementForOutOfScopeResourceGroups(
		ctx, req.GetCollectionID(), scopedResourceGroups, expectedReplicasNumber, currentLoadConfig)
	partitionIDsSet := typeutil.NewSet(currentLoadConfig.GetPartitionIDs()...)
	// add new incoming partitionIDs.
	for _, partition := range req.PartitionIDs {
		partitionIDsSet.Insert(partition)
	}
	alterLoadConfigReq := &job.AlterLoadConfigRequest{
		IDAllocator:    s.idAllocator,
		CollectionInfo: coll,
		Current:        currentLoadConfig,
		Expected: job.ExpectedLoadConfig{
			ExpectedPartitionIDs:             partitionIDsSet.Collect(),
			ExpectedReplicaNumber:            expectedReplicasNumber,
			ExpectedFieldIndexID:             req.GetFieldIndexID(),
			ExpectedLoadFields:               loadmgr.PreloadFieldIDsForSchema(coll.Schema, req.GetLoadFields()),
			ExpectedRequiredFields:           loadmgr.FieldsToMessage(loadmgr.RequiredFieldsForSchema(coll.Schema)),
			ExpectedPriority:                 req.GetPriority(),
			ExpectedUserSpecifiedReplicaMode: userSpecifiedReplicaMode,
		},
		ScopedResourceGroups: scopedResourceGroups,
	}
	if err := alterLoadConfigReq.CheckIfLoadPartitionsExecutable(); err != nil {
		return err
	}
	msg, err := job.GenerateAlterLoadConfigMessage(ctx, alterLoadConfigReq)
	if err != nil {
		return err
	}
	if msg == nil {
		// load config unchanged, the partitions are already loaded as requested.
		mlog.Info(ctx, "load partitions ignored, load config is unchanged",
			mlog.Int64("collectionID", req.GetCollectionID()),
			mlog.Int64s("partitionIDs", req.GetPartitionIDs()))
		return nil
	}
	requiredByRG, err := s.checkLoadResource(ctx, alterLoadConfigReq)
	if err != nil {
		return err
	}
	_, err = broadcaster.Broadcast(ctx, msg)
	if err != nil {
		return err
	}
	recordLoadResourceDemand(metrics.LoadDemandSourceLoad, requiredByRG)
	return nil
}
