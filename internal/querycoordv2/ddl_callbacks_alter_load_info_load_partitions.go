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

	"go.uber.org/zap"

	"github.com/milvus-io/milvus/internal/querycoordv2/job"
	"github.com/milvus-io/milvus/internal/querycoordv2/utils"
	"github.com/milvus-io/milvus/pkg/v2/log"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

func (s *Server) broadcastAlterLoadConfigCollectionV2ForLoadPartitions(ctx context.Context, req *querypb.LoadPartitionsRequest) error {
	broadcaster, coll, err := s.startBroadcastWithCollectionIDLock(ctx, req.GetCollectionID())
	if err != nil {
		return err
	}
	defer broadcaster.Close()

	// double check if all requested partitions still exist under the collection broadcast lock
	partitionIDs, err := s.broker.GetPartitions(ctx, coll.CollectionID)
	if err != nil {
		return err
	}
	reqPartitionIDs := req.GetPartitionIDs()
	if len(reqPartitionIDs) == 1 {
		if !slices.Contains(partitionIDs, reqPartitionIDs[0]) {
			return merr.WrapErrPartitionNotFound(reqPartitionIDs[0])
		}
	} else if len(reqPartitionIDs) > 1 {
		missing := typeutil.NewUniqueSet(reqPartitionIDs...)
		for _, partitionID := range partitionIDs {
			missing.Remove(partitionID)
			if missing.Len() == 0 {
				break
			}
		}
		if missing.Len() > 0 {
			for _, partitionID := range reqPartitionIDs {
				if missing.Contain(partitionID) {
					return merr.WrapErrPartitionNotFound(partitionID)
				}
			}
		}
	}

	replicaNumber, resourceGroups, userSpecifiedReplicaMode, err := s.getLoadReplicaConfigForRequest(
		ctx,
		req.GetReplicaNumber(),
		req.GetResourceGroups(),
		req.GetCollectionID(),
	)
	if err != nil {
		return err
	}

	expectedReplicasNumber, err := utils.AssignReplica(ctx, s.meta, resourceGroups, replicaNumber, true)
	if err != nil {
		return err
	}

	currentLoadConfig := s.getCurrentLoadConfig(ctx, req.GetCollectionID())
	partitionIDsSet := typeutil.NewSet(currentLoadConfig.GetPartitionIDs()...)
	// add new incoming partitionIDs.
	for _, partition := range req.PartitionIDs {
		partitionIDsSet.Insert(partition)
	}
	alterLoadConfigReq := &job.AlterLoadConfigRequest{
		Meta:           s.meta,
		CollectionInfo: coll,
		Current:        currentLoadConfig,
		Expected: job.ExpectedLoadConfig{
			ExpectedPartitionIDs:             partitionIDsSet.Collect(),
			ExpectedReplicaNumber:            expectedReplicasNumber,
			ExpectedFieldIndexID:             req.GetFieldIndexID(),
			ExpectedLoadFields:               req.GetLoadFields(),
			ExpectedPriority:                 req.GetPriority(),
			ExpectedUserSpecifiedReplicaMode: userSpecifiedReplicaMode,
		},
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
		log.Ctx(ctx).Info("load partitions ignored, load config is unchanged",
			zap.Int64("collectionID", req.GetCollectionID()),
			zap.Int64s("partitionIDs", req.GetPartitionIDs()))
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
	recordLoadResourceDemand(requiredByRG)
	return nil
}
