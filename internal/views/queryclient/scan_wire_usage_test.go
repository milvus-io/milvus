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

package queryclient

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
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
	scanner := &fakeShardScanner{searchResult: &searchScanResult{
		Results: []*internalpb.SearchResults{hits, empty},
		Plans:   []frame.ShardPlan{{ShardID: qviews.ShardID{VChannel: "empty"}, Mvcc: &viewpb.QueryPlanMVCC{TransformingTimetick: 13, GrowingTimetick: 7}}},
	}}
	task := newSearchScanFixture(t, scanner, 1)
	task.ctx = ctx
	task.schema = mustNewSchemaInfo(scanFixtureSchema())
	task.request.CollectionName = "alias"
	task.queryInfos = []*planpb.QueryInfo{{RoundDecimal: -1}}
	task.CollectSearchReadUsage = true
	require.NoError(t, task.Execute(ctx))
	require.False(t, scanner.lastSearchRequest.AllowStreaming)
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

			meta := &CollectionMetadata{Schema: mustNewSchemaInfo(scanFixtureSchema()), CollectionID: 1}
			c := booksClient(t, meta, func(scan *queryScanRequest) (*queryScanResult, error) {
				assert.False(t, scan.AllowStreaming)
				if tc.requery {
					assert.NotNil(t, scan.Plans)
				}
				return scanResult(r), nil
			})
			request := booksQuery("pk")
			request.Expr = "pk >= 0"
			request.Limit = 1
			request.CollectReadUsage = true
			request.Wire = WireOptions{Raw: tc.internal, MeasureReturnedBytes: !tc.internal}
			if tc.requery {
				request.Time.Retained = &frame.ExecutionMeta{Binding: &frame.ReadBinding{ReadSchema: meta.Schema.CollectionSchema}, Plans: []frame.ShardPlan{}}
			}
			result, err := c.Query(t.Context(), request)
			require.NoError(t, err)
			require.EqualValues(t, 10, result.ReadUsage.DataBytes)
			if !tc.internal {
				bill, err := querymeter.SplitReadBytes(result.ReadUsage, result.ReturnedBytes)
				require.NoError(t, err)
				require.Equal(t, tc.want, bill)
			} else {
				require.Zero(t, result.ReturnedBytes)
			}
			require.Len(t, result.Result.FieldsData, 2)
		})
	}
}
