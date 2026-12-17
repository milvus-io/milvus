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

package dql

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSearchScanAndWireChargeOneRead(t *testing.T) {
	ctx, meter := querymeter.WithSearchUsage(t.Context())
	require.NoError(t, meter.AddRead(&internalpb.QueryReadUsage{DataBytes: 40}))
	hits := newFinalSearchChunk([]int64{7}, []float32{.821}, "active")
	hits.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 49, ValidityBits: map[int64]uint64{101: 7}}
	hits.ScannedRemoteBytes, hits.ScannedTotalBytes = 10, 21
	hits.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 71}
	hits.FeatureBits = 1
	empty := &internalpb.SearchResults{Status: merr.Success(), SearchReadUsage: &internalpb.QueryReadUsage{ValidityBits: map[int64]uint64{101: 1}}}
	legacy := &fakeLegacyQueryClient{searchResult: &queryclient.LegacySearchResult{
		Results: []*internalpb.SearchResults{hits, empty},
		Plans:   []queryclient.ShardPlan{{ShardID: qviews.ShardID{VChannel: "empty"}, Mvcc: &viewpb.QueryPlanMVCC{TransformingTimetick: 13, GrowingTimetick: 7}}},
	}}
	task := newQueryViewSearchTask(t, legacy, 1)
	task.ctx = ctx
	task.schema = mustNewSchemaInfo(testSchema())
	task.request.CollectionName = "alias"
	task.queryInfos = []*planpb.QueryInfo{{RoundDecimal: -1}}
	task.CollectSearchReadUsage = true
	require.NoError(t, task.Execute(ctx))
	require.False(t, legacy.lastSearchRequest.AllowStreaming)
	require.NoError(t, task.PostExecute(ctx))
	require.Equal(t, []float32{.821}, task.result.GetResults().GetScores())
	require.Equal(t, "alias", task.result.GetCollectionName())
	require.Equal(t, map[string]uint64{"active": 1, "empty": 13}, task.queryChannelsTs)
	require.Equal(t, segcore.StorageCost{ScannedRemoteBytes: 10, ScannedTotalBytes: 21}, task.storageCost)
	require.EqualValues(t, 71, task.relatedDataSize)
	report, err := meter.Bytes(12)
	require.NoError(t, err)
	require.Equal(t, querymeter.ReadBytes{Queried: 90, Returned: 12}, report)
	require.EqualValues(t, 102, report.Total())
}

func TestQueryScanAndWireUsageBelongsToHost(t *testing.T) {
	for _, tc := range []struct {
		name              string
		internal, requery bool
		want              querymeter.ReadBytes
	}{
		{"public", false, false, querymeter.ReadBytes{Queried: 11, Returned: 16}},
		{"lookup", true, false, querymeter.ReadBytes{}},
		{"requery", true, true, querymeter.ReadBytes{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := computedQueryInput([]int64{7})
			r.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 10, ValidityBits: map[int64]uint64{100: 4}}}
			legacy := &fakeLegacyQueryClient{queryResult: &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{r}, Plans: []queryclient.ShardPlan{}}}
			task := newQueryViewQueryTask(t, legacy, 1)
			task.ctx = t.Context()
			task.schema = mustNewSchemaInfo(testSchema())
			task.queryParams = &queryParams{limit: 1, reduceType: reduce.IReduceNoOrder}
			task.reQuery, task.internalTask = tc.requery, tc.internal
			task.CollectQueryReadUsage = true
			task.OutputFieldsId = []int64{100}
			task.userOutputFields = []string{"pk", "matches"}
			if tc.requery {
				task.queryViewPlans = []queryclient.ShardPlan{}
			}
			require.NoError(t, task.Execute(t.Context()))
			require.False(t, legacy.lastQuery.AllowStreaming)
			if tc.requery {
				require.NotNil(t, legacy.lastQuery.Plans)
			}
			require.NoError(t, task.PostExecute(t.Context()))
			require.EqualValues(t, 10, task.ReadUsage().DataBytes)
			require.Equal(t, tc.want, task.UsageBytes())
			require.Len(t, task.result.FieldsData, 2)
		})
	}
}

func TestFormatTimestamptzFieldsKeepsPublicAdapter(t *testing.T) {
	col := &schemapb.FieldData{Type: schemapb.DataType_Timestamptz, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
		Data: &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{0}}},
	}}}
	require.NoError(t, FormatTimestamptzFields([]*schemapb.FieldData{col}, "UTC"))
	require.Equal(t, []string{"1970-01-01T00:00:00Z"}, col.GetScalars().GetStringData().GetData())
}
