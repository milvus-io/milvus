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

package tasks

import (
	"context"
	"strconv"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestQueryTaskUsesInstanceServerID(t *testing.T) {
	paramtable.Init()

	serverID := paramtable.GetNodeID() + 101
	nodeLabel := strconv.FormatInt(serverID, 10)
	globalLabel := paramtable.GetStringNodeID()

	planBytes, err := proto.Marshal(&planpb.PlanNode{
		Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}},
	})
	require.NoError(t, err)

	req := &querypb.QueryRequest{
		Req: &internalpb.RetrieveRequest{
			Username:           "test-user-server-id",
			SerializedExprPlan: planBytes,
		},
	}
	col := &segments.Collection{}
	ctx := contextutil.WithQueryLabel(context.Background(), metrics.QueryLabel)

	mockNewPlan := mockey.Mock((*segments.Collection).NewRetrievePlan).Return(&segments.RetrievePlan{}, nil).Build()
	defer mockNewPlan.UnPatch()
	mockPlanDelete := mockey.Mock((*segments.RetrievePlan).Delete).Return().Build()
	defer mockPlanDelete.UnPatch()
	mockTakeAllowed := mockey.Mock((*segments.RetrievePlan).SetTakeForOutputAllowed).Return().Build()
	defer mockTakeAllowed.UnPatch()
	mockFeatureBits := mockey.Mock((*segments.RetrievePlan).FeatureBits).Return(uint64(0)).Build()
	defer mockFeatureBits.UnPatch()
	mockRetrieveSelected := mockey.Mock(segments.RetrieveSelectedSegments).Return([]segments.RetrieveSegmentResult{}, nil).Build()
	defer mockRetrieveSelected.UnPatch()
	mockRunPipeline := mockey.Mock(segments.RunQNQueryPipeline).To(func(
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
	defer mockRunPipeline.UnPatch()

	t.Run("query task metrics and source id", func(t *testing.T) {
		queueObs := metrics.QueryNodeSQLatencyInQueue.WithLabelValues(nodeLabel, metrics.QueryLabel, "", "")
		userQueueObs := metrics.QueryNodeSQPerUserLatencyInQueue.WithLabelValues(nodeLabel, metrics.QueryLabel, "test-user-server-id")
		reduceObs := metrics.QueryNodeReduceLatency.WithLabelValues(nodeLabel, metrics.QueryLabel, metrics.ReduceSegments, metrics.BatchReduce)
		globalReduceObs := metrics.QueryNodeReduceLatency.WithLabelValues(globalLabel, metrics.QueryLabel, metrics.ReduceSegments, metrics.BatchReduce)

		queueBefore := histogramSampleCount(t, queueObs)
		userQueueBefore := histogramSampleCount(t, userQueueObs)
		reduceBefore := histogramSampleCount(t, reduceObs)
		globalReduceBefore := histogramSampleCount(t, globalReduceObs)

		task := NewQueryTaskOnSegments(ctx, col, []segments.Segment{}, req, serverID)
		require.Equal(t, serverID, task.GetNodeID())
		require.NoError(t, task.PreExecute())
		require.NoError(t, task.Execute())

		require.Equal(t, serverID, task.Result().GetBase().GetSourceID())
		require.Equal(t, queueBefore+1, histogramSampleCount(t, queueObs))
		require.Equal(t, userQueueBefore+1, histogramSampleCount(t, userQueueObs))
		require.Equal(t, reduceBefore+1, histogramSampleCount(t, reduceObs))
		require.Equal(t, globalReduceBefore, histogramSampleCount(t, globalReduceObs))
	})

	t.Run("materialize task source id", func(t *testing.T) {
		task := NewMaterializeTask(ctx, col, nil, req, serverID)
		require.Equal(t, serverID, task.GetNodeID())
		require.NoError(t, task.PreExecute())
		require.NoError(t, task.ExecuteOnSegments([]segments.Segment{}))
		require.Equal(t, serverID, task.MaterializeResult().GetHeader().GetSourceId())
	})
}
