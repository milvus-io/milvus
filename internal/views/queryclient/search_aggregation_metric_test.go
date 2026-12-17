package queryclient

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
)

func TestSearchAggregationPipelineMetricDirection(t *testing.T) {
	for _, tc := range []struct {
		name       string
		metricType string
		rewritten  bool
		direction  string
	}{
		{name: "L2", metricType: metric.L2},
		{name: "HAMMING", metricType: metric.HAMMING},
		{name: "IP", metricType: metric.IP},
		{name: "COSINE", metricType: metric.COSINE},
		{name: "L2 rewritten", metricType: metric.L2, rewritten: true},
		{name: "L2 rewritten explicit asc", metricType: metric.L2, rewritten: true, direction: "asc"},
		{name: "L2 rewritten explicit desc", metricType: metric.L2, rewritten: true, direction: "desc"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metricType := tc.metricType
			pk := &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}
			task := &searchFixture{
				searchCompiler: searchCompiler{
					ctx: context.Background(),
					// MetricType is intentionally absent: the resolved metric is returned
					// by querynode, and must be shared by reduction and aggregation.
					SearchRequest: &internalpb.SearchRequest{Nq: 1},
					schema: &schemaInfo{
						PkField: pk,
						CollectionSchema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
							pk,
							{FieldID: 101, Name: "brand", DataType: schemapb.DataType_VarChar},
							{FieldID: 102, Name: "color", DataType: schemapb.DataType_VarChar},
						}},
					},
				},
				request: &milvuspb.SearchRequest{SearchAggregation: &commonpb.SearchAggregationSpec{
					Fields: []string{"brand"}, Size: 1,
					TopHits: &commonpb.TopHitsSpec{Size: 2},
					SubAggregation: &commonpb.SearchAggregationSpec{
						Fields: []string{"color"}, Size: 2,
						Order:   []*commonpb.OrderSpec{{Key: "_key", Direction: "asc"}},
						TopHits: &commonpb.TopHitsSpec{Size: 1},
					},
				}},
			}
			if tc.rewritten {
				task.request.FunctionChains = []*schemapb.FunctionChain{{
					Stage: schemapb.FunctionChainStage_FunctionChainStageL0Rerank,
					Ops:   []*schemapb.FunctionChainOp{{Op: "map", Outputs: []string{"$score"}}},
				}}
			}
			if tc.direction != "" {
				sort := []*commonpb.SortSpec{{FieldName: "_score", Direction: tc.direction}}
				task.request.SearchAggregation.TopHits.Sort = sort
				task.request.SearchAggregation.SubAggregation.TopHits.Sort = sort
			}
			require.NoError(t, task.initSearchAggregation())
			task.Topk = task.aggCtx.DerivedTopK
			task.queryInfos = []*planpb.QueryInfo{{
				Topk: task.Topk, GroupSize: task.aggCtx.DerivedGroupSize,
				GroupByFieldIds: task.GroupByFieldIds, RoundDecimal: -1,
			}}
			pipe, err := fixtureSearchPipeline(task)
			require.NoError(t, err)

			rawScores := []float32{0.1, 0.2, 0.3, 0.9}
			if tc.rewritten || metric.PositivelyRelated(metricType) {
				rawScores = []float32{0.9, 0.8, 0.3, 0.1}
			}
			shards := make([]*internalpb.SearchResults, 2)
			for i := range shards {
				scores := []float32{rawScores[i], rawScores[i+2]}
				if !tc.rewritten && !metric.PositivelyRelated(metricType) {
					// segcore normalizes distances to larger-is-better before reduce.
					for j := range scores {
						scores[j] = -scores[j]
					}
				}
				shards[i] = &internalpb.SearchResults{
					MetricType: metricType,
					ResultData: &schemapb.SearchResultData{
						NumQueries: 1, TopK: task.Topk, Topks: []int64{2},
						Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{int64(i + 1), int64(i + 3)}}}},
						Scores: scores,
						GroupByFieldValues: []*schemapb.FieldData{
							multiGroupByTestStringField(101, []string{"X", "X"}),
							multiGroupByTestStringField(102, []string{"red", "blue"}),
						},
					},
				}
			}
			// Exercise both the encoded wire path and the in-process result path.
			blob, err := proto.Marshal(shards[0].ResultData)
			require.NoError(t, err)
			shards[0].SlicedBlob = blob
			shards[0].ResultData = nil

			result, _, err := pipe.Run(context.Background(), trace.SpanFromContext(context.Background()), shards, segcore.StorageCost{})
			require.NoError(t, err)
			require.Equal(t, []int64{1}, result.GetResults().GetAggTopks())
			buckets := result.GetResults().GetAggBuckets()
			require.Len(t, buckets, 1)
			require.Equal(t, int64(4), buckets[0].GetCount())
			hits := buckets[0].GetHits()
			require.Len(t, hits, 2)
			wantPKs := []int64{1, 2}
			if tc.direction == "asc" {
				wantPKs = []int64{4, 3}
			}
			for i, hit := range hits {
				require.Equal(t, wantPKs[i], hit.GetIntPk())
				require.Equal(t, rawScores[wantPKs[i]-1], hit.GetScore())
			}
			sub := buckets[0].GetSubGroups()
			require.Len(t, sub, 2)
			leafPKs := []int64{3, 1} // blue, red
			if tc.direction == "asc" {
				leafPKs = []int64{4, 2}
			}
			for i, wantPK := range leafPKs {
				require.Len(t, sub[i].GetHits(), 1)
				require.Equal(t, wantPK, sub[i].GetHits()[0].GetIntPk())
				require.Equal(t, rawScores[wantPK-1], sub[i].GetHits()[0].GetScore())
			}
		})
	}
}
