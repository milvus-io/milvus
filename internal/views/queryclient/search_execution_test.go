package queryclient

import (
	"context"
	"math"
	"slices"
	"strconv"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/frontend"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func searchFixture(t *testing.T) (*viewQueryClientImpl, *milvuspb.SearchRequest) {
	t.Helper()
	c, m, _, _, _ := queryFixture(t, false)
	s := proto.CloneOf(m.meta.Schema.CollectionSchema)
	s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "embedding", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}}})
	var err error
	m.meta.Schema, err = schemautil.NewSchemaInfo(s)
	require.NoError(t, err)
	c.cfg.RuntimeConfig = func() RuntimeConfig {
		return RuntimeConfig{TopKLimit: 1024, LargeTopKLimit: 2048, MaxOutputSize: 1 << 20, EnableResultLimitCheck: true}
	}
	ph, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{make([]byte, 8)}}}})
	require.NoError(t, err)
	return c, &milvuspb.SearchRequest{DbName: "library", CollectionName: "books", Nq: 1, DslType: commonpb.DslType_BoolExprV1, SearchParams: []*commonpb.KeyValuePair{{Key: "anns_field", Value: "embedding"}, {Key: "metric_type", Value: "IP"}, {Key: "topk", Value: "2"}, {Key: "params", Value: "{}"}}, SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: ph}}
}

func TestStandaloneSearchRecallAfterFallback(t *testing.T) {
	for _, sampled := range []bool{false, true} {
		t.Run(map[bool]string{true: "sampled", false: "unsampled"}[sampled], func(t *testing.T) {
			c, req := searchFixture(t)
			md := c.deps.Metadata.(*staticQueryMeta)
			req.CollectionName = "alias"
			before := reduceSampleCount(t, c, metrics.SearchLabel)
			original := proto.CloneOf(req)
			calls := 0
			patch := mockey.Mock((*viewQueryClientImpl).searchBatch).To(func(_ context.Context, q *internalpb.SearchRequest) ([]*internalpb.SearchResults, []ShardPlan, error) {
				calls++
				chunk := newTestSearchChunk(2, []int64{1, 2}, []float32{0.9, 0.8})
				switch calls {
				case 1:
					require.True(t, q.GetIsTopkReduce())
					chunk = newTestSearchChunk(2, []int64{1}, []float32{0.9})
					chunk.IsTopkReduce = true
					chunk.IsRecallEvaluation = !sampled
					// The fallback wins. Only its collection can supply the ground truth.
					replacement := *md.meta
					replacement.CollectionID++
					md.meta = &replacement
				case 2:
					require.False(t, q.GetIsTopkReduce())
					require.False(t, q.GetIsRecallEvaluation())
					chunk.IsRecallEvaluation = sampled
				case 3:
					require.True(t, q.GetIsRecallEvaluation())
					require.EqualValues(t, 101, q.GetCollectionID())
					chunk.ResultData.Ids.GetIntId().Data = []int64{1, 3}
				default:
					t.Fatalf("unexpected scan %d", calls)
				}
				chunk.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 40}
				return []*internalpb.SearchResults{chunk}, nil, nil
			}).Build()
			defer patch.UnPatch()
			plan, err := c.ExplainSearch(t.Context(), req)
			require.NoError(t, err)
			require.NotNil(t, plan)
			require.Zero(t, calls)
			out, err := c.Search(t.Context(), &SearchRequest{Req: req, Options: RequestOptions{CollectReadUsage: true}})
			require.NoError(t, err)
			require.EqualValues(t, 1, out.Meta.FallbackSearchCount)
			require.EqualValues(t, 101, out.Meta.CollectionID)
			require.Equal(t, []int64{1, 2}, out.Results.GetResults().GetIds().GetIntId().Data)
			require.True(t, proto.Equal(original, req))
			if sampled {
				require.Equal(t, 3, calls)
				require.Equal(t, []float32{0.5}, out.Results.Results.Recalls)
				require.EqualValues(t, 1, out.Meta.RecallSearchCount)
			} else {
				require.Equal(t, 2, calls)
				require.Empty(t, out.Results.Results.Recalls)
			}
			require.EqualValues(t, 40*calls, out.Meta.Usage.Queried)
			require.Equal(t, before+uint64(calls), reduceSampleCount(t, c, metrics.SearchLabel))
		})
	}
}

func TestRecallRejectsReboundAlias(t *testing.T) {
	for _, phase := range []string{"before GT", "GT retry", "after fallback"} {
		t.Run(phase, func(t *testing.T) {
			c, req := searchFixture(t)
			req.CollectionName = "alias"
			original := proto.CloneOf(req)
			md := c.deps.Metadata.(*staticQueryMeta)
			replacement := *md.meta
			replacement.CollectionID++
			auto := &autoRead{}
			c.deps.AutoLoad = auto
			defer mockey.Mock((*viewQueryClientImpl).hasAvailableReplicas).Return(false, nil).Build().UnPatch()
			patchLoadCheck(t, func(context.Context, *querypb.GetQueryViewLoadInfoRequest) (*querypb.GetQueryViewLoadInfoResponse, error) {
				return &querypb.GetQueryViewLoadInfoResponse{}, nil
			})
			var scanned []int64
			defer mockey.Mock((*viewQueryClientImpl).searchBatch).To(func(_ context.Context, q *internalpb.SearchRequest) ([]*internalpb.SearchResults, []ShardPlan, error) {
				scanned = append(scanned, q.GetCollectionID())
				chunk := newTestSearchChunk(2, []int64{1}, []float32{1})
				switch {
				case phase == "after fallback" && q.GetIsTopkReduce():
					chunk.IsTopkReduce = true
				case phase == "GT retry" && len(scanned) == 2:
					md.meta = &replacement
					return nil, nil, merr.ErrQueryViewNotReady
				default:
					chunk.IsRecallEvaluation = true
					if phase != "GT retry" {
						md.meta = &replacement
					}
				}
				return []*internalpb.SearchResults{chunk}, nil, nil
			}).Build().UnPatch()
			out, err := c.Search(t.Context(), &SearchRequest{Req: req})
			require.ErrorIs(t, err, merr.ErrCollectionNotFound)
			require.Nil(t, out)
			want := []int64{100}
			if phase != "before GT" {
				want = append(want, 100)
			}
			require.Equal(t, want, scanned)
			require.Equal(t, len(want), auto.calls, "do not load the replacement collection")
			require.True(t, proto.Equal(original, req))
		})
	}
}

func TestStandaloneSearchBillsCompletedReadAfterRetainedRetry(t *testing.T) {
	c, req := searchFixture(t)
	req.SearchParams = append(req.SearchParams, &commonpb.KeyValuePair{Key: frontend.PipelineTraceKey, Value: "true"})
	req.OutputFields = []string{"embedding"}
	scans := 0
	patch := mockey.Mock((*viewQueryClientImpl).searchBatch).To(func(_ context.Context, q *internalpb.SearchRequest) ([]*internalpb.SearchResults, []ShardPlan, error) {
		scans++
		chunk := newTestSearchChunk(2, []int64{2}, []float32{1})
		chunk.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 40}
		chunk.ScannedTotalBytes = int64(scans)
		return []*internalpb.SearchResults{chunk}, []ShardPlan{{}}, nil
	}).Build()
	defer patch.UnPatch()
	reads := 0
	patch2 := mockey.Mock((*viewQueryClientImpl).queryRetained).To(func(_ *viewQueryClientImpl, ctx context.Context, q *QueryRequest, m *CollectionMeta, plans []ShardPlan, p *planpb.PlanNode, _ uint64, _ []int64) (*QueryResponse, error) {
		reads++
		require.Len(t, plans, 1)
		require.NotNil(t, p)
		if reads == 1 {
			return nil, merr.WrapErrInconsistentRequery("snapshot invalidated")
		}
		return &QueryResponse{Results: &milvuspb.QueryResults{FieldsData: []*schemapb.FieldData{
			{FieldId: 101, FieldName: "pk", Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{2}}}}}},
			{FieldId: 102, FieldName: "embedding", Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2}}}}}},
		}}, Meta: ExecutionMeta{ReadUsage: &internalpb.QueryReadUsage{DataBytes: 10}}}, nil
	}).Build()
	defer patch2.UnPatch()
	r, err := c.Search(t.Context(), &SearchRequest{Req: req, Options: RequestOptions{CollectReadUsage: true}})
	require.NoError(t, err)
	require.Equal(t, 2, scans)
	require.Equal(t, 2, reads)
	require.EqualValues(t, 90, r.Meta.Usage.Queried)
	require.EqualValues(t, 50, r.Meta.ReadUsage.GetDataBytes())
	require.EqualValues(t, 2, r.Meta.StorageCost.ScannedTotalBytes)
}

func TestStandaloneHybridSearchFusion(t *testing.T) {
	c, req := searchFixture(t)
	before := reduceSampleCount(t, c, metrics.SearchLabel)
	hybrid := &milvuspb.HybridSearchRequest{DbName: req.DbName, CollectionName: req.CollectionName, Requests: []*milvuspb.SearchRequest{req, proto.CloneOf(req)}, RankParams: []*commonpb.KeyValuePair{{Key: "limit", Value: "2"}, {Key: "strategy", Value: "rrf"}, {Key: "params", Value: `{"k":60}`}}}
	hybrid.RankParams = append(hybrid.RankParams, &commonpb.KeyValuePair{Key: frontend.PipelineTraceKey, Value: "true"})
	original := proto.CloneOf(hybrid)
	calls := 0
	patch := mockey.Mock((*viewQueryClientImpl).searchBatch).To(func(_ context.Context, q *internalpb.SearchRequest) ([]*internalpb.SearchResults, []ShardPlan, error) {
		calls++
		require.True(t, q.GetIsAdvanced())
		require.Len(t, q.GetSubReqs(), 2)
		chunk := &internalpb.SearchResults{IsAdvanced: true, IsRecallEvaluation: true, SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 64}}
		for i, ids := range [][]int64{{1, 2}, {2, 3}} {
			r := newTestSearchChunk(2, ids, []float32{1, 0.5})
			chunk.SubResults = append(chunk.SubResults, &internalpb.SubSearchResults{ReqIndex: int64(i), MetricType: r.MetricType, NumQueries: r.NumQueries, TopK: r.TopK, ResultData: r.ResultData})
		}
		return []*internalpb.SearchResults{chunk}, nil, nil
	}).Build()
	defer patch.UnPatch()
	response, err := c.HybridSearch(t.Context(), &HybridSearchRequest{Req: hybrid, Options: RequestOptions{CollectReadUsage: true}})
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	require.EqualValues(t, 64, response.Meta.Usage.Queried)
	require.Equal(t, []int64{2}, response.Results.Results.Topks)
	require.EqualValues(t, 2, response.Results.Results.Ids.GetIntId().Data[0])
	require.Empty(t, response.Results.Results.Recalls)
	require.True(t, proto.Equal(original, hybrid))
	require.Equal(t, before+1, reduceSampleCount(t, c, metrics.SearchLabel))
}

func TestStandaloneSearchInputErrors(t *testing.T) {
	c, req := searchFixture(t)
	_, err := c.Search(t.Context(), nil)
	require.ErrorIs(t, err, merr.ErrParameterMissing)
	_, err = c.HybridSearch(t.Context(), nil)
	require.ErrorIs(t, err, merr.ErrParameterMissing)
	_, err = c.ExplainSearch(t.Context(), nil)
	require.ErrorIs(t, err, merr.ErrParameterMissing)
	missing := proto.CloneOf(req)
	missing.PartitionNames = []string{"missing"}
	_, err = c.Search(t.Context(), &SearchRequest{Req: missing})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	for _, id := range [][]int64{{1, 1}, {1}} {
		request := proto.CloneOf(req)
		request.SearchInput = &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: id}}}}
		_, err = c.ExplainSearch(t.Context(), request)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		if len(id) > 1 {
			_, err = c.Search(t.Context(), &SearchRequest{Req: request})
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
		}
	}
	runtime := c.cfg.RuntimeConfig()
	runtime.TopKLimit = 1
	c.cfg.RuntimeConfig = func() RuntimeConfig { return runtime }
	_, err = c.Search(t.Context(), &SearchRequest{Req: req})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestStandaloneSearchByPK(t *testing.T) {
	for _, nulls := range []bool{false, true} {
		t.Run(map[bool]string{true: "all_null", false: "partial_null"}[nulls], func(t *testing.T) {
			c, req := searchFixture(t)
			schema := proto.CloneOf(c.deps.Metadata.(*staticQueryMeta).meta.Schema.CollectionSchema)
			schema.Fields[1].Nullable = true
			si, err := schemautil.NewSchemaInfo(schema)
			require.NoError(t, err)
			c.deps.Metadata.(*staticQueryMeta).meta.Schema = si
			req.SearchInput = &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{2, 1}}}}}
			req.Nq = 2
			reads, scans := 0, 0
			pq := mockey.Mock((*viewQueryClientImpl).queryBatch).To(func(context.Context, *internalpb.RetrieveRequest, *schemapb.CollectionSchema, bool) ([]*internalpb.RetrieveResults, []ShardPlan, error) {
				reads++
				r := newTestQueryChunk([]int64{1, 2})
				r.FieldsData[0].FieldName = "pk"
				r.FieldsData[0].FieldId = 101
				r.FieldsData[0].GetScalars().GetLongData().Data = []int64{1, 2}
				data := []float32{1, 2}
				if nulls {
					data = nil
				}
				field := &schemapb.FieldData{FieldId: 102, FieldName: "embedding", Type: schemapb.DataType_FloatVector, ValidData: []bool{!nulls, false}, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: data}}}}}
				r.FieldsData = append(r.FieldsData, field)
				r.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 11}}
				return []*internalpb.RetrieveResults{r}, nil, nil
			}).Build()
			defer pq.UnPatch()
			ps := mockey.Mock((*viewQueryClientImpl).searchBatch).To(func(_ context.Context, q *internalpb.SearchRequest) ([]*internalpb.SearchResults, []ShardPlan, error) {
				scans++
				require.EqualValues(t, 1, q.Nq)
				r := newTestSearchChunk(2, []int64{1}, []float32{1})
				r.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 13}
				return []*internalpb.SearchResults{r}, nil, nil
			}).Build()
			defer ps.UnPatch()
			original := proto.CloneOf(req)
			cfg := c.cfg.RuntimeConfig()
			cfg.MustUsePartitionKey = true
			c.cfg.RuntimeConfig = func() RuntimeConfig { return cfg }
			_, err = c.Search(t.Context(), &SearchRequest{Req: req})
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Zero(t, reads)
			require.Zero(t, scans)
			cfg.MustUsePartitionKey = false
			passes := 0
			opts := RequestOptions{CollectReadUsage: true, OnSearchPass: func(result *milvuspb.SearchResults, _ int64, _ segcore.StorageCost, gt bool) {
				passes++
				require.False(t, gt)
				require.EqualValues(t, 1, result.GetResults().GetNumQueries())
			}}
			r, err := c.Search(t.Context(), &SearchRequest{Req: req, Options: opts})
			require.NoError(t, err)
			require.Equal(t, 1, reads)
			require.Equal(t, scans, passes)
			require.EqualValues(t, 2, r.Meta.NumQueries)
			if nulls {
				require.Zero(t, scans)
				require.Equal(t, []int64{0, 0}, r.Results.Results.Topks)
				require.EqualValues(t, 11, r.Meta.Usage.Queried)
			} else {
				require.Equal(t, 1, scans)
				require.Equal(t, []int64{0, 1}, r.Results.Results.Topks)
				require.EqualValues(t, 24, r.Meta.Usage.Queried)
			}
			require.True(t, proto.Equal(original, req))
		})
	}
}

func TestStandaloneSearchRetriesOnlyFailedBranch(t *testing.T) {
	for _, gt := range []bool{false, true} {
		t.Run(map[bool]string{false: "fallback", true: "ground_truth"}[gt], func(t *testing.T) {
			c, req := searchFixture(t)
			patchLoadCheck(t, func(context.Context, *querypb.GetQueryViewLoadInfoRequest) (*querypb.GetQueryViewLoadInfoResponse, error) {
				return &querypb.GetQueryViewLoadInfoResponse{PartitionIDs: []int64{77}}, nil
			})
			calls := 0
			if gt {
				req.CollectionName = "alias"
				req.PartitionNames = []string{"part"}
				defer mockey.Mock((*staticQueryMeta).GetPartitions).To(func(_ *staticQueryMeta, _ context.Context, _, name string) (map[string]int64, error) {
					if name == "alias" {
						return map[string]int64{"part": 88}, nil
					}
					return map[string]int64{"part": 77}, nil
				}).Build().UnPatch()
			}
			before := reduceSampleCount(t, c, metrics.SearchLabel)
			patch := mockey.Mock((*viewQueryClientImpl).searchBatch).To(func(_ context.Context, q *internalpb.SearchRequest) ([]*internalpb.SearchResults, []ShardPlan, error) {
				calls++
				if gt && !slices.Equal(q.GetPartitionIDs(), []int64{77}) {
					return nil, nil, merr.ErrPartitionNotFound
				}
				chunk := newTestSearchChunk(2, []int64{1}, []float32{0.9})
				chunk.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 5}
				if calls == 1 {
					require.True(t, q.IsTopkReduce)
					require.False(t, q.IsRecallEvaluation)
					chunk.IsTopkReduce = !gt
					chunk.IsRecallEvaluation = gt
				} else {
					require.False(t, q.IsTopkReduce)
					require.Equal(t, gt, q.IsRecallEvaluation)
					if calls == 2 {
						return nil, nil, merr.ErrQueryViewNotReady
					}
				}
				return []*internalpb.SearchResults{chunk}, nil, nil
			}).Build()
			defer patch.UnPatch()
			out, err := c.Search(t.Context(), &SearchRequest{Req: req, Options: RequestOptions{CollectReadUsage: true}})
			require.NoError(t, err)
			require.Equal(t, 3, calls)
			require.Equal(t, before+2, reduceSampleCount(t, c, metrics.SearchLabel))
			require.EqualValues(t, 10, out.Meta.Usage.Queried)
			require.Equal(t, 1, c.deps.Metadata.(*staticQueryMeta).invalidate)
			if gt {
				require.Equal(t, 1, out.Meta.RecallSearchCount)
				require.Equal(t, []float32{1}, out.Results.Results.Recalls)
			} else {
				require.Equal(t, 1, out.Meta.FallbackSearchCount)
				require.True(t, out.Meta.FallbackStillInsufficient)
			}
		})
	}
}

func TestStandaloneSearchScanStreamFailures(t *testing.T) {
	patchLoadCheck(t, func(context.Context, *querypb.GetQueryViewLoadInfoRequest) (*querypb.GetQueryViewLoadInfoResponse, error) {
		return &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success()}, nil
	})

	for _, scenario := range []string{"open retry", "canceled open", "bad chunk", "close error", "receive canceled", "exhaust receive retries", "invalid usage"} {
		t.Run(scenario, func(t *testing.T) {
			c, req := searchFixture(t)
			cfg := c.cfg.RuntimeConfig()
			cfg.EnableReduceStream = true
			info, err := c.deps.Metadata.GetCollectionMeta(t.Context(), req.DbName, req.CollectionName, 0)
			require.NoError(t, err)
			p, err := frontend.CompileSearch(t.Context(), req, nil, frontend.SearchConfig{Meta: info, Metadata: c.deps.Metadata, Runtime: cfg})
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stream := &fakeSearchStream{}
			calls := 0
			batch := mockey.Mock((*viewQueryClientImpl).searchBatch).To(func(context.Context, *internalpb.SearchRequest) ([]*internalpb.SearchResults, []ShardPlan, error) {
				require.Equal(t, "invalid usage", scenario)
				return []*internalpb.SearchResults{{SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: math.MaxUint64}}, {SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 1}}}, nil, nil
			}).Build()
			defer batch.UnPatch()
			patch := mockey.Mock((*viewQueryClientImpl).searchStream).To(func(context.Context, *internalpb.SearchRequest, int, []error) ([]searchreducestream.ReduceStream, streamPlans, error) {
				calls++
				switch scenario {
				case "open retry":
					return nil, nil, viewerror.NewNotPrimaryError("changed")
				case "canceled open":
					cancel()
					return nil, nil, context.Canceled
				case "bad chunk":
					stream.recv = []fakeSearchStreamRecv{{}}
					stream.closeErr = merr.ErrParameterInvalid
				case "close error":
					stream.closeErr = merr.ErrParameterInvalid
				case "receive canceled":
					cancel()
					stream.ctx = ctx
				case "exhaust receive retries":
					stream.recv = []fakeSearchStreamRecv{{err: status.Error(codes.Unavailable, "lost")}}
				}
				return []searchreducestream.ReduceStream{stream}, nil, nil
			}).Build()
			defer patch.UnPatch()
			p.CollectSearchReadUsage = scenario == "invalid usage"
			r, err := c.scanSearch(ctx, p, p.SearchRequest)
			require.Error(t, err)
			require.Nil(t, r.Value)
			switch scenario {
			case "open retry", "canceled open", "invalid usage":
				require.Zero(t, stream.closeCount())
			default:
				require.Equal(t, calls, stream.closeCount())
			}
			switch scenario {
			case "canceled open", "receive canceled":
				require.ErrorIs(t, err, context.Canceled)
			case "close error":
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			case "invalid usage":
				require.ErrorContains(t, err, "counter")
			}
		})
	}
}

func TestStandaloneSearchPreflightDependencies(t *testing.T) {
	c, req := searchFixture(t)
	_, err := c.HybridSearch(t.Context(), &HybridSearchRequest{Req: &milvuspb.HybridSearchRequest{CollectionName: req.CollectionName}})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	bad := proto.CloneOf(req)
	bad.OutputFields = []string{"missing"}
	_, err = c.ExplainSearch(t.Context(), bad)
	require.Error(t, err)
	patch := mockey.Mock((*staticQueryMeta).GetCollectionMeta).Return(nil, merr.ErrCollectionNotFound).Build()
	_, err = c.ExplainSearch(t.Context(), req)
	patch.UnPatch()
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	clock := mockey.Mock((*queryClock).AllocOne).Return(uint64(0), merr.ErrServiceUnavailable).Build()
	defer clock.UnPatch()
	for _, pk := range []bool{false, true} {
		q := proto.CloneOf(req)
		q.ConsistencyLevel = commonpb.ConsistencyLevel_Strong
		if pk {
			q.SearchInput = &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{3}}}}}
		}
		_, err = c.Search(t.Context(), &SearchRequest{Req: q})
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	}
}

func TestSearchUsageOverflowPreservesSuccessfulMetadata(t *testing.T) {
	prior := &internalpb.QueryReadUsage{DataBytes: math.MaxUint64}
	r := &SearchResponse{Results: &milvuspb.SearchResults{Results: &schemapb.SearchResultData{}}, Meta: ExecutionMeta{ReadUsage: prior}}
	require.Error(t, addSearchRead(r, &internalpb.QueryReadUsage{DataBytes: 1}))
	require.Same(t, prior, r.Meta.ReadUsage)
	require.Error(t, applySearchUsage(r, RequestOptions{CollectReadUsage: true}, prior))
	r.Meta.ReadUsage = nil
	require.NoError(t, addSearchRead(r, &internalpb.QueryReadUsage{DataBytes: 9}))
	require.EqualValues(t, 9, r.Meta.ReadUsage.DataBytes)
}

func TestHybridSearchNilSubRequest(t *testing.T) {
	c, req := searchFixture(t)
	for i := range 2 {
		subs := []*milvuspb.SearchRequest{req, req}
		subs[i] = nil
		var err error
		require.NotPanics(t, func() {
			_, err = c.HybridSearch(t.Context(), &HybridSearchRequest{Req: &milvuspb.HybridSearchRequest{Requests: subs}})
		})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Equal(t, merr.InputError, merr.GetErrorType(err))
		require.ErrorContains(t, err, "requests["+strconv.Itoa(i)+"]")
	}
}

func TestSearchProjectedOutputLimit(t *testing.T) {
	for _, tc := range []struct {
		name               string
		hybrid, inline, pk bool
	}{
		{name: "retained"},
		{name: "hybrid", hybrid: true},
		{name: "explicit_pk", pk: true},
		{name: "inline", inline: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, req := searchFixture(t)
			cfg := c.cfg.RuntimeConfig()
			c.cfg.RuntimeConfig = func() RuntimeConfig { return cfg }
			md := c.deps.Metadata.(*staticQueryMeta)
			schema := proto.CloneOf(md.meta.Schema.CollectionSchema)
			schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 103, Name: "value", DataType: schemapb.DataType_Int64})
			var err error
			md.meta.Schema, err = schemautil.NewSchemaInfo(schema)
			require.NoError(t, err)
			output := []string{"embedding"}
			if tc.inline {
				output = []string{"value"}
			}
			if tc.pk {
				output = append(output, "pk")
			}
			req.Nq = 2
			ph, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{make([]byte, 8), make([]byte, 8)}}}})
			require.NoError(t, err)
			req.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: ph}
			// Two different queries hit the same row. Requery returns it only once.
			chunk := func() *internalpb.SearchResults {
				r := newTestSearchChunk(2, []int64{2, 2}, []float32{1, 1})
				r.NumQueries, r.ResultData.NumQueries, r.ResultData.Topks = 2, 2, []int64{1, 1}
				if tc.inline {
					r.ResultData.FieldsData = []*schemapb.FieldData{shardTestField(103, 7, 7)}
				}
				return r
			}
			defer mockey.Mock((*viewQueryClientImpl).searchBatch).To(func(context.Context, *internalpb.SearchRequest) ([]*internalpb.SearchResults, []ShardPlan, error) {
				r := chunk()
				if tc.hybrid {
					r.IsAdvanced = true
					r.SubResults = []*internalpb.SubSearchResults{{MetricType: "IP", TopK: 2, NumQueries: 2, ResultData: r.ResultData}}
					r.ResultData = nil
				}
				return []*internalpb.SearchResults{r}, []ShardPlan{{}}, nil
			}).Build().UnPatch()
			defer mockey.Mock((*viewQueryClientImpl).searchStream).To(func(context.Context, *internalpb.SearchRequest, int, []error) ([]searchreducestream.ReduceStream, streamPlans, error) {
				return []searchreducestream.ReduceStream{&fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: chunk()}}}}, nil, nil
			}).Build().UnPatch()
			defer mockey.Mock((*viewQueryClientImpl).queryRetained).To(func(_ context.Context, q *QueryRequest, _ *CollectionMeta, _ []ShardPlan, _ *planpb.PlanNode, _ uint64, _ []int64) (*QueryResponse, error) {
				require.False(t, tc.inline)
				require.Equal(t, []int64{2}, q.IDs.GetIntId().Data)
				return &QueryResponse{Results: &milvuspb.QueryResults{FieldsData: []*schemapb.FieldData{
					shardTestField(101, 2),
					{FieldId: 102, FieldName: "embedding", Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2}}}}}},
				}}}, nil
			}).Build().UnPatch()
			for _, stream := range []bool{false, true} {
				cfg.EnableReduceStream = stream
				size := int64(16 * len(output))
				for _, limit := range []int64{size, size - 1} {
					cfg.MaxOutputSize = limit
					var out *SearchResponse
					if tc.hybrid {
						out, err = c.HybridSearch(t.Context(), &HybridSearchRequest{Req: &milvuspb.HybridSearchRequest{CollectionName: req.CollectionName, Requests: []*milvuspb.SearchRequest{req}, OutputFields: output, RankParams: []*commonpb.KeyValuePair{{Key: "limit", Value: "2"}}}})
					} else {
						req.OutputFields = output
						out, err = c.Search(t.Context(), &SearchRequest{Req: req})
					}
					if limit == size {
						require.NoError(t, err)
						require.Len(t, out.Results.Results.FieldsData, len(output))
					} else {
						require.ErrorIs(t, err, merr.ErrParameterInvalid)
						require.ErrorContains(t, err, "maxOutputSize")
					}
				}
			}
		})
	}
}
