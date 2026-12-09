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

package querynodev2

import (
	"context"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/materialize"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/searchutil/scheduler"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type inlineWorkerScheduler struct {
	scheduler.Scheduler
}

func (inlineWorkerScheduler) Add(task scheduler.Task) error {
	if err := task.PreExecute(); err != nil {
		task.Done(err)
		return nil
	}
	task.Done(task.Execute())
	return nil
}

func (inlineWorkerScheduler) GetWaitingTaskTotalNQ() int64 {
	return 0
}

type stubSegmentUnpinner struct {
	segments.SegmentManager
}

func (stubSegmentUnpinner) Unpin([]segments.Segment) {}

func TestWorkerQueryRPCsPropagateNodeServerID(t *testing.T) {
	type collectionTarget struct{ segments.CollectionManager }

	paramtable.Init()
	wantServerID := paramtable.GetNodeID() + 88

	colMgr := &collectionTarget{}
	node := &QueryNode{
		serverID: wantServerID,
		lifetime: lifetime.NewLifetime(commonpb.StateCode_Healthy),
		manager: &segments.Manager{
			Collection: colMgr,
			Segment:    stubSegmentUnpinner{},
		},
		scheduler: inlineWorkerScheduler{},
	}

	ref := mockey.Mock((*collectionTarget).Ref).Return(true).Build()
	defer ref.UnPatch()
	get := mockey.Mock((*collectionTarget).Get).Return(&segments.Collection{}).Build()
	defer get.UnPatch()
	unref := mockey.Mock((*collectionTarget).Unref).Return(true).Build()
	defer unref.UnPatch()
	mockNewPlan := mockey.Mock((*segments.Collection).NewRetrievePlan).Return(&segments.RetrievePlan{}, nil).Build()
	defer mockNewPlan.UnPatch()
	mockDelete := mockey.Mock((*segments.RetrievePlan).Delete).Return().Build()
	defer mockDelete.UnPatch()
	mockTake := mockey.Mock((*segments.RetrievePlan).SetTakeForOutputAllowed).Return().Build()
	defer mockTake.UnPatch()
	mockBits := mockey.Mock((*segments.RetrievePlan).FeatureBits).Return(uint64(0)).Build()
	defer mockBits.UnPatch()
	mockRetrieve := mockey.Mock(segments.Retrieve).Return([]segments.RetrieveSegmentResult{}, []segments.Segment{}, nil).Build()
	defer mockRetrieve.UnPatch()
	mockPipeline := mockey.Mock(segments.RunQNQueryPipeline).To(func(
		_ context.Context,
		_ *querypb.QueryRequest,
		_ *schemapb.CollectionSchema,
		_ *planpb.PlanNode,
		_ []*segcorepb.RetrieveResults,
		_ []arrow.Record,
		_ []segments.Segment,
		_ *segments.Manager,
		_ *segments.RetrievePlan,
	) (*segcorepb.RetrieveResults, *queryutil.ArrowSelection, error) {
		return &segcorepb.RetrieveResults{}, nil, nil
	}).Build()
	defer mockPipeline.UnPatch()

	planBytes, err := proto.Marshal(&planpb.PlanNode{
		Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}},
	})
	require.NoError(t, err)

	req := &querypb.QueryRequest{
		Req: &internalpb.RetrieveRequest{
			Base:               &commonpb.MsgBase{},
			CollectionID:       1,
			Limit:              typeutil.Unlimited,
			SerializedExprPlan: planBytes,
		},
		MaterializeFormatVersion: materialize.FormatVersion,
		DmlChannels:              []string{"ch0"},
	}

	qres, err := node.QuerySegments(t.Context(), req)
	require.NoError(t, err)
	require.NoError(t, merr.Error(qres.GetStatus()))
	require.Equal(t, wantServerID, qres.GetBase().GetSourceID())

	mres, err := node.MaterializeSegments(t.Context(), req)
	require.NoError(t, err)
	require.NoError(t, merr.Error(mres.GetHeader().GetStatus()))
	require.Equal(t, wantServerID, mres.GetHeader().GetSourceId())
}
