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

package segments

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
)

func TestContextTopKReduction(t *testing.T) {
	ctx := context.Background()
	p := &planpb.ContextTopK{GroupFieldIds: []int64{98, 99, 100}, SequenceFieldId: 101, PkFieldId: 102, Before: 1, After: 1, Anchors: []*planpb.ContextTopK_Anchor{{Group: []int64{1, 2, 7}, Sequence: 2, Pk: 4}, {Group: []int64{1, 2, 7}, Sequence: 2, Pk: 5}}}
	plan := &planpb.PlanNode{Node: &planpb.PlanNode_ContextTopk{ContextTopk: p}}
	wire, err := proto.Marshal(plan)
	require.NoError(t, err)
	req := &querypb.QueryRequest{Req: &internalpb.RetrieveRequest{SerializedExprPlan: wire}}
	run := func(keys ...int64) *segcorepb.RetrieveResults {
		r := &segcorepb.RetrieveResults{Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: keys}}}, AllRetrieveCount: int64(len(keys))}
		for i := 0; i < 5; i++ {
			v := make([]int64, len(keys))
			for j, id := range keys {
				v[j] = [5]int64{1, 2, 7, 2, id}[i]
			}
			r.FieldsData = append(r.FieldsData, &schemapb.FieldData{Type: schemapb.DataType_Int64, FieldId: 98 + int64(i), Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: v}}}}})
		}
		return r
	}
	var parts []*internalpb.RetrieveResults
	for _, runs := range [][]*segcorepb.RetrieveResults{{run(1, 6), run(2, 8)}, {run(3, 4), run(5, 6)}} {
		r, _, err := RunQNQueryPipeline(ctx, req, nil, plan, runs, nil, nil, nil, nil)
		require.NoError(t, err)
		parts = append(parts, &internalpb.RetrieveResults{Ids: r.Ids, FieldsData: r.FieldsData, AllRetrieveCount: r.AllRetrieveCount})
	}
	parts[0].ScannedRemoteBytes, parts[0].ScannedTotalBytes, parts[0].FeatureBits = 2, 5, 3
	parts[1].ScannedRemoteBytes, parts[1].ScannedTotalBytes, parts[1].FeatureBits = 3, 7, 6
	for range 2 {
		out, err := RunDelegatorQueryPipeline(ctx, req, nil, parts)
		require.NoError(t, err)
		require.Equal(t, []int64{3, 4, 5, 6}, out.Ids.GetIntId().Data)
		require.EqualValues(t, 8, out.AllRetrieveCount)
		require.EqualValues(t, 5, out.ScannedRemoteBytes)
		require.EqualValues(t, 12, out.ScannedTotalBytes)
		require.EqualValues(t, 7, out.FeatureBits)
		parts[0], parts[1] = parts[1], parts[0]
	}
	bad := run(6)
	bad.HasMoreResult = true
	for _, r := range []*segcorepb.RetrieveResults{bad, nil} {
		_, _, _, err := neighbors.ReduceContextRuns(ctx, p, []*segcorepb.RetrieveResults{r}, 1000)
		require.Error(t, err)
	}
	// The byte budget covers all runs, even where they overlap completely.
	part := run(3, 6)
	runs := []*segcorepb.RetrieveResults{part, part}
	budget := 2 * int64(proto.Size(part))
	got, _, _, err := neighbors.ReduceContextRuns(ctx, p, runs, budget)
	require.NoError(t, err)
	require.Equal(t, []int64{3, 6}, got.GetIntId().GetData())
	got, fields, count, err := neighbors.ReduceContextRuns(ctx, p, runs, budget-1)
	require.ErrorContains(t, err, "byte limit exceeded")
	require.Nil(t, got)
	require.Nil(t, fields)
	require.Zero(t, count)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, _, err = neighbors.ReduceContextRuns(canceled, p, runs, budget)
	require.ErrorIs(t, err, context.Canceled)
}
