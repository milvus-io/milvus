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

package integration

import (
	"context"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// WaitForNoExecutingCompaction waits until DataCoord lists no executing
// compaction task of the collection, or fails when ctx expires. It does not see
// a compaction that has reserved its segments but has not saved its task yet,
// nor does it keep a new one from starting afterwards.
func (s *MiniClusterSuite) WaitForNoExecutingCompaction(ctx context.Context, collectionName string) {
	for {
		resp, err := s.Cluster.MilvusClient.GetCompactionStateWithPlans(ctx, &milvuspb.GetCompactionPlansRequest{
			CollectionName: collectionName,
		})
		s.Require().NoError(merr.CheckRPCCall(resp, err))
		if resp.GetState() != commonpb.CompactionState_Executing {
			return
		}
		select {
		case <-ctx.Done():
			s.FailNow("compactions are still executing", "%v", resp.GetMergeInfos())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// RequireCompactionPlans requires the trigger returned by a manual compaction
// to have plans, all of the given type, and returns them.
func (s *MiniClusterSuite) RequireCompactionPlans(ctx context.Context, compactionID int64, compactionType commonpb.CompactionType) []*milvuspb.CompactionMergeInfo {
	s.Require().Positive(compactionID, "the manual compaction started no plan")
	resp, err := s.Cluster.MilvusClient.GetCompactionStateWithPlans(ctx, &milvuspb.GetCompactionPlansRequest{
		CompactionID: compactionID,
	})
	s.Require().NoError(merr.CheckRPCCall(resp, err))
	s.Require().NotEmpty(resp.GetMergeInfos())
	for _, plan := range resp.GetMergeInfos() {
		s.Require().Equal(compactionID, plan.GetTriggerId())
		s.Require().Equal(compactionType, plan.GetType(), "plan %d", plan.GetPlanId())
	}
	return resp.GetMergeInfos()
}

// RequireCompactionSucceeded requires every plan of a finished trigger to have
// succeeded and returns the plans. CompactionState_Completed alone does not
// mean success: it covers failed and timed out plans too, and a plan of any
// outcome soon reports the state Cleaned.
func (s *MiniClusterSuite) RequireCompactionSucceeded(ctx context.Context, compactionID int64, compactionType commonpb.CompactionType) []*milvuspb.CompactionMergeInfo {
	plans := s.RequireCompactionPlans(ctx, compactionID, compactionType)
	state, err := s.Cluster.MilvusClient.GetCompactionState(ctx, &milvuspb.GetCompactionStateRequest{
		CompactionID: compactionID,
	})
	s.Require().NoError(merr.CheckRPCCall(state, err))
	s.Require().Equal(commonpb.CompactionState_Completed, state.GetState())
	s.Require().Zero(state.GetFailedPlanNo(), "%v", plans)
	s.Require().Zero(state.GetTimeoutPlanNo(), "%v", plans)
	s.Require().EqualValues(len(plans), state.GetCompletedPlanNo())
	return plans
}
