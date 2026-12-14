package queryclient

import (
	"context"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/views/queryclient/frontend"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type staticQueryMeta struct {
	meta       *CollectionMeta
	invalidate int
}

func (m *staticQueryMeta) GetCollectionMeta(context.Context, string, string, int64) (*CollectionMeta, error) {
	return m.meta, nil
}

func (m *staticQueryMeta) GetPartitions(context.Context, string, string) (map[string]int64, error) {
	return map[string]int64{"part": 77}, nil
}

func (m *staticQueryMeta) GetPartitionsIndex(context.Context, string, string) ([]string, error) {
	return []string{"part"}, nil
}
func (m *staticQueryMeta) InvalidateCollection(context.Context, string, string) { m.invalidate++ }

type queryClock struct {
	ts    uint64
	calls int
}

func (q *queryClock) AllocOne(context.Context) (uint64, error) { q.calls++; return q.ts, nil }

func queryFixture(t *testing.T, stream bool) (*viewQueryClientImpl, *staticQueryMeta, *queryClock, *fanoutPlanClient, *fanoutServiceClient) {
	t.Helper()
	setupTestReplicaRouting(t)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	schema, err := schemautil.NewSchemaInfo(&schemapb.CollectionSchema{Name: "books", Version: 9, Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64}}})
	require.NoError(t, err)
	m := &staticQueryMeta{meta: &CollectionMeta{CollectionID: 100, Name: "books", DBName: "library", Schema: schema, VChannels: []string{shardA.VChannel, shardB.VChannel}}}
	node := qviews.NewQueryNode(11)
	plans := &fanoutPlanClient{getQueryPlan: func(ctx context.Context, id qviews.ShardID, in *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		p := fanoutQueryPlan(id, node)
		p.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.CloneOf(in.GetLegacyRetrieveRequest())}
		if id.VChannel == shardB.VChannel {
			p.WorkNodes = nil
			p.Mvcc.TransformingTimetick = 120
		}
		return &viewpb.GetQueryPlanResponse{Plan: p}, nil
	}}
	service := &fanoutServiceClient{queryOnView: func(ctx context.Context, n qviews.WorkNode, in *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
		r := newTestQueryChunk([]int64{1, 2})
		r.FieldsData[0].GetScalars().GetLongData().Data = []int64{1, 2}
		r.ScannedTotalBytes = 50
		r.ScannedRemoteBytes = 30
		r.AllRetrieveCount = 5
		r.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 700, QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 64}}
		return &viewpb.QueryOnViewResponse{LegacyResults: r}, nil
	}, queryResults: map[string]*internalpb.RetrieveResults{shardA.VChannel: newTestQueryChunk([]int64{1, 2})}}
	clock := &queryClock{ts: tsoutil.ComposeTS(2_000_000, 0)}
	deps := Dependencies{Metadata: m, TimestampAllocator: clock, QueryPlanClient: plans, QueryServiceClient: service, LoadInfoClient: &loadCheckTestClient{}}
	cfg := Config{NodeID: 123, MaxRetries: 1, RuntimeConfig: func() RuntimeConfig {
		return RuntimeConfig{EnableReduceStream: stream, ReduceStreamChunkBytes: 2048, MaxOutputSize: 1 << 20}
	}}
	c, err := NewViewQueryClient(cfg, deps)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return any(c).(*viewQueryClientImpl), m, clock, plans, service
}

func reduceSampleCount(t *testing.T, c *viewQueryClientImpl, label string) uint64 {
	t.Helper()
	m := &dto.Metric{}
	h := metrics.ProxyReduceResultLatency.WithLabelValues(strconv.FormatInt(c.cfg.NodeID, 10), label)
	require.NoError(t, h.(prometheus.Metric).Write(m))
	return m.GetHistogram().GetSampleCount()
}

func executeSampleCount(t *testing.T, c *viewQueryClientImpl, label string) uint64 {
	t.Helper()
	m := &dto.Metric{}
	h := metrics.ProxyQueryExecuteLatency.WithLabelValues(strconv.FormatInt(c.cfg.NodeID, 10), label, "query")
	require.NoError(t, h.(prometheus.Metric).Write(m))
	return m.GetHistogram().GetSampleCount()
}

func TestStandaloneQueryAttempts(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(map[bool]string{false: "batch", true: "stream"}[stream], func(t *testing.T) {
			c, m, clock, _, _ := queryFixture(t, stream)
			before := reduceSampleCount(t, c, metrics.QueryLabel)
			executions := executeSampleCount(t, c, metrics.QueryLabel)
			request := &QueryRequest{Req: &milvuspb.QueryRequest{DbName: "library", CollectionName: "books", OutputFields: []string{"pk"}, QueryParams: []*commonpb.KeyValuePair{{Key: "limit", Value: "1"}, {Key: "offset", Value: "1"}, {Key: "iterator", Value: "true"}}}, IDs: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}}, ValidateReadSchema: func(s *schemautil.SchemaInfo) error { require.Same(t, m.meta.Schema, s); return nil }}
			orig := proto.CloneOf(request.Req)
			res, err := c.Query(t.Context(), request)
			require.NoError(t, err)
			require.Equal(t, int64(100), res.Meta.CollectionID)
			require.Equal(t, m.meta.DBName, res.Meta.DBName)
			require.Equal(t, clock.ts, res.Results.SessionTs)
			require.Equal(t, clock.ts, res.Meta.GuaranteeTimestamp)
			require.Equal(t, map[string]uint64{m.meta.VChannels[0]: 100, m.meta.VChannels[1]: 120}, res.Meta.ChannelSnapshots)
			require.True(t, proto.Equal(orig, request.Req))
			require.Equal(t, "pk", res.Results.PrimaryFieldName)
			require.Len(t, res.Results.FieldsData, 1)
			if stream {
				require.Equal(t, []int64{20}, res.Results.FieldsData[0].GetScalars().GetLongData().Data)
			} else {
				require.Equal(t, []int64{2}, res.Results.FieldsData[0].GetScalars().GetLongData().Data)
				require.EqualValues(t, 30, res.Meta.StorageCost.ScannedRemoteBytes)
				require.EqualValues(t, 50, res.Meta.StorageCost.ScannedTotalBytes)
				require.EqualValues(t, 700, res.Meta.RelatedDataSize)
				require.EqualValues(t, 5, res.Meta.AllCount)
			}
			require.Equal(t, 1, clock.calls)
			request.ValidateReadSchema = func(*schemautil.SchemaInfo) error { return merr.ErrCollectionSchemaMismatch }
			_, err = c.Query(t.Context(), request)
			require.ErrorIs(t, err, merr.ErrCollectionSchemaMismatch)
			require.Equal(t, before+1, reduceSampleCount(t, c, metrics.QueryLabel))
			require.Equal(t, executions+1, executeSampleCount(t, c, metrics.QueryLabel))
		})
	}
}

func TestStandaloneQueryRetained(t *testing.T) {
	c, m, clock, _, _ := queryFixture(t, false)
	q := &QueryRequest{Req: &milvuspb.QueryRequest{CollectionName: "books", OutputFields: []string{"pk"}, Expr: "pk > 0"}}
	out, err := c.Query(t.Context(), q)
	require.NoError(t, err)
	p := planparserv2.CreateRequeryPlan(m.meta.Schema.PkField, &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}})
	before := proto.CloneOf(p)
	q.Options.QueryLabel = metrics.ReQueryLabel
	cfg := c.cfg.RuntimeConfig()
	cfg.MustUsePartitionKey = true
	cfg.MaxOutputSize = 1
	c.cfg.RuntimeConfig = func() RuntimeConfig { return cfg }
	samples := reduceSampleCount(t, c, metrics.ReQueryLabel)
	executions := executeSampleCount(t, c, metrics.ReQueryLabel)
	retained, err := c.queryRetained(t.Context(), q, m.meta, out.Meta.Plans, p, clock.ts, []int64{77})
	require.NoError(t, err)
	require.Equal(t, samples+1, reduceSampleCount(t, c, metrics.ReQueryLabel))
	require.Equal(t, executions+1, executeSampleCount(t, c, metrics.ReQueryLabel))
	require.True(t, proto.Equal(before, p))
	require.Equal(t, out.Meta.ChannelSnapshots, retained.Meta.ChannelSnapshots)
	_, err = c.queryRetained(t.Context(), q, m.meta, nil, p, clock.ts, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	_, err = c.Query(t.Context(), nil)
	require.ErrorIs(t, err, merr.ErrParameterMissing)
}

func TestStandaloneQueryReadUsage(t *testing.T) {
	c, m, _, _, _ := queryFixture(t, true)
	// The two shards emit one metered partial and one empty partial.
	m.meta.VChannels = m.meta.VChannels[:1]
	query := &QueryRequest{Req: &milvuspb.QueryRequest{CollectionName: "books", Expr: "pk > 0", OutputFields: []string{"pk"}}, Options: RequestOptions{CollectReadUsage: true, ExtraReadFields: []string{"pk"}}}
	resp, err := c.Query(t.Context(), query)
	require.NoError(t, err)
	require.EqualValues(t, 64, resp.Meta.ReadUsage.GetDataBytes())
	require.Equal(t, resp.Meta.Usage.Total(), resp.Meta.UsageBytes)
	require.Positive(t, resp.Meta.Usage.Returned)
	query.Options.ExtraReadFields = []string{"missing"}
	_, err = c.Query(t.Context(), query)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	cfg := c.cfg.RuntimeConfig()
	cfg.MustUsePartitionKey = true
	cfg.MaxOutputSize = 1
	c.cfg.RuntimeConfig = func() RuntimeConfig { return cfg }
	query.Options.ExtraReadFields = nil
	query.Options.QueryLabel = metrics.UpsertQueryLabel
	query.ValidateReadSchema = func(*schemautil.SchemaInfo) error { return nil }
	for _, metered := range []bool{true, false} {
		query.Options.CollectReadUsage = metered
		result, err := c.Query(t.Context(), query)
		require.NoError(t, err)
		require.Len(t, result.Results.FieldsData[0].GetScalars().GetLongData().Data, 2)
		require.Equal(t, metered, result.Meta.ReadUsage != nil)
	}
}

func TestUpsertPartitionBinding(t *testing.T) {
	for _, tc := range []struct {
		name, partition, label string
		regexp                 bool
		wantErr                error
		wantIDs                []int64
	}{
		{"invalid", "bad.name", metrics.UpsertQueryLabel, false, merr.ErrParameterInvalid, nil},
		{"wildcard", ".*", metrics.UpsertQueryLabel, true, merr.ErrParameterInvalid, nil},
		{"missing", "doesnotexist", metrics.UpsertQueryLabel, false, merr.ErrPartitionNotFound, nil},
		{"missing_regexp_enabled", "doesnotexist", metrics.UpsertQueryLabel, true, merr.ErrPartitionNotFound, nil},
		{"exact", "part", metrics.UpsertQueryLabel, true, nil, []int64{77}},
		{"default", "_default", metrics.UpsertQueryLabel, false, nil, []int64{78}},
		{"query_regexp", ".*", metrics.QueryLabel, true, nil, []int64{77, 78}},
		{"query_missing", "doesnotexist", metrics.QueryLabel, false, merr.ErrParameterInvalid, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, m, _, _, _ := queryFixture(t, false)
			cfg := c.cfg.RuntimeConfig()
			cfg.PartitionNameRegexp = tc.regexp
			c.cfg.RuntimeConfig = func() RuntimeConfig { return cfg }
			c.deps.Metadata = &clusterMetadata{}
			binds, lookups, scans := 0, 0, 0
			var scannedIDs []int64
			defer mockey.Mock((*clusterMetadata).GetCollectionMeta).To(func(context.Context, string, string, int64) (*CollectionMeta, error) {
				binds++
				return m.meta, nil
			}).Build().UnPatch()
			defer mockey.Mock((*clusterMetadata).GetPartitionsByID).To(func(_ context.Context, col *CollectionMeta) (map[string]int64, []string, error) {
				lookups++
				require.Same(t, m.meta, col)
				return map[string]int64{"part": 77, "_default": 78}, nil, nil
			}).Build().UnPatch()
			defer mockey.Mock((*viewQueryClientImpl).queryBatch).To(func(_ context.Context, in *internalpb.RetrieveRequest, _ *schemapb.CollectionSchema, _ bool) ([]*internalpb.RetrieveResults, []ShardPlan, error) {
				scans++
				scannedIDs = append([]int64(nil), in.PartitionIDs...)
				return []*internalpb.RetrieveResults{newTestQueryChunk([]int64{1})}, nil, nil
			}).Build().UnPatch()
			req := &QueryRequest{
				Req:     &milvuspb.QueryRequest{CollectionName: "alias", PartitionNames: []string{tc.partition}, OutputFields: []string{"pk"}},
				Options: RequestOptions{QueryLabel: tc.label},
			}
			if tc.label == metrics.UpsertQueryLabel {
				req.IDs = &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}
			} else {
				req.Req.Expr = "pk > 0"
			}
			_, err := c.Query(t.Context(), req)
			require.Equal(t, 1, binds)
			require.ElementsMatch(t, tc.wantIDs, scannedIDs)
			if tc.wantErr != nil {
				require.Zero(t, scans)
				require.ErrorIs(t, err, tc.wantErr)
				require.Equal(t, merr.InputError, merr.GetErrorType(err))
				require.ErrorContains(t, err, tc.partition)
				if tc.label == metrics.UpsertQueryLabel && tc.wantErr == merr.ErrParameterInvalid {
					require.Zero(t, lookups)
					require.ErrorContains(t, err, "Invalid partition name")
					return
				}
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, scans)
			}
			require.Equal(t, 1, lookups)
		})
	}
}

func TestStandaloneQueryPartitionKeyPolicy(t *testing.T) {
	c, _, _, _, service := queryFixture(t, false)
	cfg := c.cfg.RuntimeConfig()
	c.cfg.RuntimeConfig = func() RuntimeConfig { return cfg }
	query := &QueryRequest{Req: &milvuspb.QueryRequest{CollectionName: "books", Expr: "pk > 0", OutputFields: []string{"pk"}}}
	original := proto.CloneOf(query.Req)
	for _, tc := range []struct{ runtime, explicit bool }{{true, false}, {false, false}, {false, true}, {true, true}} {
		cfg.MustUsePartitionKey = tc.runtime
		query.Options.MustUsePartitionKey = tc.explicit
		before := service.queryCallCount
		_, err := c.Query(t.Context(), query)
		if tc.runtime || tc.explicit {
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "mustUsePartitionKey")
			require.Equal(t, before, service.queryCallCount)
		} else {
			require.NoError(t, err)
			require.Equal(t, before+1, service.queryCallCount)
		}
		require.Equal(t, tc.explicit, query.Options.MustUsePartitionKey)
		require.True(t, proto.Equal(original, query.Req))
	}
}

func TestStandaloneQueryOutputLimit(t *testing.T) {
	for _, path := range []struct {
		name          string
		stream, meter bool
	}{
		{"batch", false, false},
		{"stream", true, false},
		{"metered_batch", true, true},
	} {
		t.Run(path.name, func(t *testing.T) {
			c, m, _, _, service := queryFixture(t, path.stream)
			m.meta.VChannels = m.meta.VChannels[:1]
			// Both transports return the same two rows. Metering forces batch even with streaming enabled.
			service.queryOnView = nil
			cfg := c.cfg.RuntimeConfig()
			c.cfg.RuntimeConfig = func() RuntimeConfig { return cfg }
			for _, tc := range []struct {
				name           string
				maxBytes       int64
				page, computed bool
				reject         bool
			}{
				{"exact", 16, false, false, false},
				{"over", 15, false, false, true},
				{"zero", 0, false, false, false},
				{"negative", -1, false, false, false},
				{"page_exact", 8, true, false, false},
				{"page_over", 7, true, false, true},
				{"computed_exact", 16, true, true, false},
				{"computed_over", 15, true, true, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					cfg.MaxOutputSize = tc.maxBytes
					rows := newTestQueryChunk([]int64{1, 2})
					rows.FieldsData[0].GetScalars().GetLongData().Data = []int64{1, 2}
					rows.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 16}}
					if tc.computed {
						col := shardTestField(0, 10, 20)
						col.FieldName = "matches"
						rows.ComputedResults = []*schemapb.FieldData{col}
					}
					service.queryResults[m.meta.VChannels[0]] = rows
					req := &milvuspb.QueryRequest{CollectionName: "books", Expr: "pk > 0", OutputFields: []string{"pk"}}
					want := []int64{1, 2}
					if tc.page {
						req.QueryParams = []*commonpb.KeyValuePair{{Key: "offset", Value: "1"}, {Key: "limit", Value: "1"}}
						want = []int64{2}
					}
					query := &QueryRequest{Req: req, Options: RequestOptions{CollectReadUsage: path.meter}}
					if path.meter {
						// An embedded caller can validate the schema without performing an upsert.
						query.ValidateReadSchema = func(*schemautil.SchemaInfo) error { return nil }
					}
					before := service.queryCallCount
					executions := executeSampleCount(t, c, metrics.QueryLabel)
					out, err := c.Query(t.Context(), query)
					require.Equal(t, !path.stream || path.meter, service.queryCallCount > before)
					if tc.reject {
						require.ErrorIs(t, err, merr.ErrParameterInvalid)
						require.ErrorContains(t, err, "maxOutputSize Limit "+strconv.FormatInt(tc.maxBytes, 10))
						require.Equal(t, executions, executeSampleCount(t, c, metrics.QueryLabel))
						require.Nil(t, out)
						return
					}
					require.NoError(t, err)
					require.Equal(t, want, out.Results.FieldsData[0].GetScalars().GetLongData().Data)
					if tc.computed {
						require.Len(t, out.Results.FieldsData, 2)
						require.Equal(t, []int64{20}, out.Results.FieldsData[1].GetScalars().GetLongData().Data)
					}
				})
			}
		})
	}
}

func TestStandaloneQueryRejectsIncompleteDelete(t *testing.T) {
	c, m, _, _, s := queryFixture(t, true)
	cfg := c.cfg.RuntimeConfig()
	cfg.MustUsePartitionKey = true // Public read policy must not constrain internal DML reads.
	cfg.MaxOutputSize = 1          // A complete delete must collect every matching PK.
	c.cfg.RuntimeConfig = func() RuntimeConfig { return cfg }
	m.meta.VChannels = m.meta.VChannels[:1]
	var incomplete bool
	s.queryOnView = func(ctx context.Context, _ qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
		r := newTestQueryChunk([]int64{5, 5, 8})
		if incomplete {
			// A truncated zero-row partial must survive the ordinarily empty-response shortcut.
			r = &internalpb.RetrieveResults{Status: merr.Success(), HasMoreResult: true}
		}
		return &viewpb.QueryOnViewResponse{LegacyResults: r}, nil
	}
	req := &QueryRequest{Req: &milvuspb.QueryRequest{CollectionName: "books", Expr: "pk > 0", OutputFields: []string{"pk"}}, Options: RequestOptions{QueryLabel: metrics.DeleteQueryLabel}, RequireComplete: true, BarrierMVCC: 100}
	before := reduceSampleCount(t, c, req.Options.QueryLabel)
	out, err := c.Query(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, []int64{5, 8}, out.Results.FieldsData[0].GetScalars().GetLongData().Data)
	incomplete = true
	out, err = c.Query(t.Context(), req)
	require.Nil(t, out)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Equal(t, before+1, reduceSampleCount(t, c, req.Options.QueryLabel))
	req.Req.Expr = ""
	_, err = c.Query(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

type queryObserver struct {
	phases       []PhaseEvent
	began, ended int
	levels       []commonpb.ConsistencyLevel
}

func (o *queryObserver) OnPhase(_ context.Context, e PhaseEvent) { o.phases = append(o.phases, e) }
func (o *queryObserver) OnConsistencyResolved(_ context.Context, l commonpb.ConsistencyLevel) {
	o.levels = append(o.levels, l)
}

func (o *queryObserver) BeginAttempt(ctx context.Context) (context.Context, func()) {
	o.began++
	return ctx, func() { o.ended++ }
}

type autoRead struct{ calls int }

func (*autoRead) Enabled() bool { return true }
func (a *autoRead) EnsureCollectionReady(context.Context, *CollectionMeta) (string, error) {
	a.calls++
	return "cold", nil
}

func TestReadScopeColdRefreshAndCancel(t *testing.T) {
	c, m, _, _, _ := queryFixture(t, false)
	obs := &queryObserver{}
	auto := &autoRead{}
	c.deps.AutoLoad = auto
	c.deps.Observer = obs
	patch := mockey.Mock((*viewQueryClientImpl).hasAvailableReplicas).Return(false, nil).Build()
	defer patch.UnPatch()
	count := 0
	wrapped := 0
	opts := RequestOptions{WrapRetry: func(ctx context.Context, run func(context.Context) error) error { wrapped++; return run(ctx) }}
	actual, cold, err := readScope(t.Context(), c, "library", "books", 0, nil, opts, true, func(ctx context.Context, meta *CollectionMeta, first bool) (int, error) {
		count++
		if first {
			return 0, merr.ErrQueryViewNotReady
		}
		return 7, nil
	})
	require.NoError(t, err)
	require.True(t, cold)
	require.Equal(t, 7, actual)
	require.Equal(t, 1, m.invalidate)
	require.Equal(t, 1, wrapped)
	require.Equal(t, 2, auto.calls)
	require.Equal(t, 2, obs.began)
	require.Equal(t, obs.began, obs.ended)
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(io.ErrClosedPipe)
	_, _, err = readScope(ctx, c, "library", "books", 0, nil, opts, true, func(context.Context, *CollectionMeta, bool) (int, error) { panic("unreachable") })
	require.ErrorIs(t, err, io.ErrClosedPipe)
}

func TestStandaloneQueryStreamTerminalErrors(t *testing.T) {
	patchLoadCheck(t, func(context.Context, *querypb.GetQueryViewLoadInfoRequest) (*querypb.GetQueryViewLoadInfoResponse, error) {
		return &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success()}, nil
	})
	c, meta, _, _, _ := queryFixture(t, true)
	req := &QueryRequest{Req: &milvuspb.QueryRequest{CollectionName: "books", Expr: "pk > 0", OutputFields: []string{"pk"}}}
	plan, err := frontend.BindQuery(t.Context(), req, meta.meta, meta, c.cfg.RuntimeConfig(), 7, 123, nil, true, nil, nil)
	require.NoError(t, err)
	for _, tc := range []struct {
		name                       string
		openErr, recvErr, closeErr error
		cancelRecv                 bool
	}{
		{name: "open", openErr: io.ErrClosedPipe},
		{name: "recv", recvErr: io.ErrClosedPipe},
		{name: "recv and close", recvErr: io.ErrClosedPipe, closeErr: io.ErrUnexpectedEOF},
		{name: "unavailable", recvErr: status.Error(codes.Unavailable, "worker disconnected")},
		{name: "close", closeErr: io.ErrClosedPipe},
		{name: "canceled recv", recvErr: context.Canceled, cancelRecv: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			stream := &fakeQueryStream{closeErr: tc.closeErr}
			if tc.recvErr != nil {
				stream.recv = []fakeQueryStreamRecv{{err: tc.recvErr}}
			}
			patch := mockey.Mock((*viewQueryClientImpl).queryStream).To(func(context.Context, *internalpb.RetrieveRequest, *schemapb.CollectionSchema, int, []error) (queryreducestream.ReduceStream, streamPlans, error) {
				if tc.cancelRecv {
					cancel(io.ErrClosedPipe)
				}
				return stream, nil, tc.openErr
			}).Build()
			defer patch.UnPatch()
			_, err := c.scanQuery(ctx, plan, meta.meta.Schema.CollectionSchema, nil, c.cfg.RuntimeConfig(), false)
			require.Error(t, err)
			if tc.cancelRecv {
				require.ErrorIs(t, err, io.ErrClosedPipe)
			}
			if tc.openErr == nil {
				require.Equal(t, 1, stream.closeCount())
			}
		})
	}
}

func TestStandaloneQueryLoadStateClassification(t *testing.T) {
	c, _, _, _, _ := queryFixture(t, false)
	var info *querypb.GetQueryViewLoadInfoResponse
	var rpcErr error
	patchLoadCheck(t, func(context.Context, *querypb.GetQueryViewLoadInfoRequest) (*querypb.GetQueryViewLoadInfoResponse, error) {
		return info, rpcErr
	})
	require.ErrorIs(t, c.loadError(t.Context(), 1, nil, io.ErrClosedPipe), io.ErrClosedPipe)
	for _, rootCause := range []error{merr.ErrCollectionNotFound, merr.ErrCollectionNotLoaded} {
		rpcErr = rootCause
		require.ErrorIs(t, c.loadError(t.Context(), 1, nil, merr.ErrQueryViewNotReady), rootCause)
	}
	rpcErr = io.ErrClosedPipe
	require.ErrorIs(t, c.loadError(t.Context(), 1, nil, merr.ErrQueryViewNotReady), merr.ErrQueryViewNotReady)
	rpcErr = nil
	info = &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success(), PartitionIDs: []int64{10}}
	require.ErrorIs(t, c.loadError(t.Context(), 1, []int64{10}, merr.ErrQueryViewNotReady), merr.ErrQueryViewNotReady)
	require.ErrorIs(t, c.loadError(t.Context(), 1, []int64{20}, merr.ErrQueryViewNotReady), merr.ErrPartitionNotLoaded)
}

func TestStandaloneQueryBinding(t *testing.T) {
	c, m, clock, _, _ := queryFixture(t, false)
	sc := proto.CloneOf(m.meta.Schema.CollectionSchema)
	sc.Fields = append(sc.Fields, &schemapb.FieldSchema{Name: "category", FieldID: 102, DataType: schemapb.DataType_Int64}, &schemapb.FieldSchema{Name: "vec", FieldID: 103, DataType: schemapb.DataType_FloatVector})
	var err error
	m.meta.Schema, err = schemautil.NewSchemaInfo(sc)
	require.NoError(t, err)
	m.meta.CollectionTTL = time.Second
	m.meta.UpdateTimestamp = clock.ts + 1
	for _, tc := range []struct {
		name, outputs, group, order, limit string
		valid                              bool
	}{
		{name: "plain sorted", outputs: "pk", order: "category:desc", limit: "2", valid: true},
		{name: "count groups", outputs: "category,count(*)", group: "category", order: "category:asc", limit: "2", valid: true},
		{name: "group sorted by aggregate", outputs: "category,count(*)", group: "category", order: "count(*)", limit: "2"},
		{name: "invalid group by order column", outputs: "category,count(*)", group: "category", order: "pk", limit: "2"},
		{name: "missing group field", outputs: "pk", group: "missing"},
		{name: "vector group field", outputs: "pk", group: "vec"},
		{name: "count with limit", outputs: "count(*)", limit: "2"},
		{name: "unbounded order", outputs: "pk", order: "category"},
		{name: "absent output field", outputs: "missing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &QueryRequest{Req: &milvuspb.QueryRequest{CollectionName: "books", Expr: "pk > 0", PartitionNames: []string{"part"}, OutputFields: strings.Split(tc.outputs, ","), UseDefaultConsistency: true}}
			for _, kv := range []*commonpb.KeyValuePair{{Key: "group_by_fields", Value: tc.group}, {Key: "order_by_fields", Value: tc.order}, {Key: "limit", Value: tc.limit}} {
				if kv.Value != "" {
					req.Req.QueryParams = append(req.Req.QueryParams, kv)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			p, err := frontend.BindQuery(ctx, req, m.meta, m, c.cfg.RuntimeConfig(), 42, clock.ts, nil, true, nil, nil)
			if !tc.valid {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []int64{77}, p.GetPartitionIDs())
			require.Equal(t, m.meta.UpdateTimestamp, p.GetGuaranteeTimestamp())
			require.NotZero(t, p.GetCollectionTtlTimestamps())
			require.NotZero(t, p.GetTimeoutTimestamp())
		})
	}
}

func TestStandaloneQueryScopeAndCursor(t *testing.T) {
	c, m, clock, _, _ := queryFixture(t, false)
	cfg := c.cfg.RuntimeConfig()
	cfg.PartitionNameRegexp = true
	bind := func(req *QueryRequest) (*frontend.QueryPlan, error) {
		return frontend.BindQuery(t.Context(), req, m.meta, m, cfg, 7, clock.ts, nil, true, nil, nil)
	}
	newReq := func() *QueryRequest {
		return &QueryRequest{Req: &milvuspb.QueryRequest{CollectionName: "books", Expr: "pk > 0", OutputFields: []string{"pk"}}}
	}
	for _, tc := range []struct {
		name    string
		prepare func(*QueryRequest)
		want    error
	}{
		{"wrong scope on user read", func(r *QueryRequest) {
			r.Req.QueryParams = []*commonpb.KeyValuePair{{Key: "collection_id", Value: "999"}}
		}, merr.ErrParameterInvalid},
		{"wrong scope on delete", func(r *QueryRequest) {
			r.RequireComplete = true
			r.Req.QueryParams = []*commonpb.KeyValuePair{{Key: "collection_id", Value: "999"}}
		}, merr.ErrCollectionNotFound},
		{"empty filter without limit", func(r *QueryRequest) { r.Req.Expr = "" }, merr.ErrParameterInvalid},
		{"bad ignore growing", func(r *QueryRequest) {
			r.Req.QueryParams = []*commonpb.KeyValuePair{{Key: "ignore_growing", Value: "invalid"}}
		}, merr.ErrParameterInvalid},
		{"unmatched partition", func(r *QueryRequest) { r.Req.PartitionNames = []string{"unknown"} }, merr.ErrParameterInvalid},
		{"invalid regex", func(r *QueryRequest) { r.Req.PartitionNames = []string{"["} }, merr.ErrParameterInvalid},
		{"bad partition key", func(r *QueryRequest) { r.Options.MustUsePartitionKey = true }, merr.ErrParameterInvalid},
		{"bad limit", func(r *QueryRequest) { r.Req.QueryParams = []*commonpb.KeyValuePair{{Key: "limit", Value: "x"}} }, merr.ErrParameterInvalid},
		{"bad timezone", func(r *QueryRequest) {
			r.Req.QueryParams = []*commonpb.KeyValuePair{{Key: "timezone", Value: "unknown/unknown"}}
		}, merr.ErrParameterInvalid},
		{"empty partition name", func(r *QueryRequest) { r.Req.PartitionNames = []string{""} }, merr.ErrParameterInvalid},
		{"order iterator", func(r *QueryRequest) {
			r.Req.QueryParams = []*commonpb.KeyValuePair{{Key: "order_by_fields", Value: "pk"}, {Key: "limit", Value: "1"}, {Key: "iterator", Value: "true"}}
		}, merr.ErrParameterInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := newReq()
			tc.prepare(req)
			_, err := bind(req)
			require.ErrorIs(t, err, tc.want)
		})
	}
	t.Run("iterator ttl and snapshot", func(t *testing.T) {
		req := newReq()
		req.Req.GuaranteeTimestamp = clock.ts - 1
		req.Req.QueryParams = []*commonpb.KeyValuePair{{Key: "iterator", Value: "true"}, {Key: "reduce_stop_for_best", Value: "true"}, {Key: "query_iter_last_pk", Value: "1"}, {Key: "query_iter_last_element_offset", Value: "2"}}
		req.Req.PartitionNames = []string{"p.*"}
		m.meta.CollectionTTL = time.Second
		p, err := bind(req)
		require.NoError(t, err)
		require.Equal(t, req.Req.GuaranteeTimestamp, p.GetMvccTimestamp())
		require.True(t, p.GetReduceStopForBest())
		require.Equal(t, []int64{77}, p.GetPartitionIDs())
	})
	t.Run("partition key routing", func(t *testing.T) {
		sc := proto.CloneOf(m.meta.Schema.CollectionSchema)
		sc.Fields = append(sc.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "region", DataType: schemapb.DataType_Int64, IsPartitionKey: true})
		var err error
		m.meta.Schema, err = schemautil.NewSchemaInfo(sc)
		require.NoError(t, err)
		req := newReq()
		req.Req.Expr = "region in [1, 2]"
		p, err := bind(req)
		require.NoError(t, err)
		require.Equal(t, []int64{77}, p.GetPartitionIDs())
		req.Req.PartitionNames = []string{"part"}
		_, err = bind(req)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	})
}

func TestStandaloneQueryRejectsUnsupportedSchemaAndNamespace(t *testing.T) {
	c, m, _, _, _ := queryFixture(t, false)
	req := &QueryRequest{Req: &milvuspb.QueryRequest{CollectionName: "books", Expr: "pk > 0", OutputFields: []string{"pk"}}}
	for _, ns := range []string{"", "tenant"} {
		req.Req.Namespace = &ns
		_, err := c.Query(t.Context(), req)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
	req.Req.Namespace = nil
	sc := proto.CloneOf(m.meta.Schema.CollectionSchema)
	sc.Fields = append(sc.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "blob", DataType: schemapb.DataType_Blob, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "16"}}})
	var err error
	m.meta.Schema, err = schemautil.NewSchemaInfo(sc)
	require.NoError(t, err)
	_, err = c.Query(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "BLOB")
}

func TestStandaloneDeleteBarriersAcrossRebind(t *testing.T) {
	c, _, _, _, _ := queryFixture(t, false)
	req := &QueryRequest{Req: &milvuspb.QueryRequest{CollectionName: "books", Expr: "pk > 0", OutputFields: []string{"pk"}}, RequireComplete: true, BarrierMVCC: 99}
	var observed []uint64
	req.BarrierMVCCOnRetry = func(context.Context) (uint64, error) { return 109, nil }
	patch := mockey.Mock((*viewQueryClientImpl).queryBatch).To(func(_ context.Context, req *internalpb.RetrieveRequest, _ *schemapb.CollectionSchema, complete bool) ([]*internalpb.RetrieveResults, []ShardPlan, error) {
		require.True(t, complete)
		observed = append(observed, req.GetMvccTimestamp())
		if len(observed) == 1 {
			return nil, nil, merr.ErrQueryViewNotReady
		}
		return nil, nil, nil
	}).Build()
	defer patch.UnPatch()
	patchLoadCheck(t, func(context.Context, *querypb.GetQueryViewLoadInfoRequest) (*querypb.GetQueryViewLoadInfoResponse, error) {
		return &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success()}, nil
	})
	out, err := c.Query(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, []uint64{99, 109}, observed)
	require.EqualValues(t, 109, out.Meta.BarrierMVCC)
	require.EqualValues(t, 99, req.BarrierMVCC)
	observed = nil
	req.BarrierMVCCOnRetry = func(context.Context) (uint64, error) { return 0, io.ErrClosedPipe }
	_, err = c.Query(t.Context(), req)
	require.ErrorIs(t, err, io.ErrClosedPipe)
}

func TestPercentileReadUsageIncludesRescan(t *testing.T) {
	for _, tc := range []struct {
		name         string
		meter, retry bool
	}{
		{"stream_enabled", false, true},
		{"metered", true, false},
		{"metered_retry", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, m, clock, plans, service := queryFixture(t, true)
			cfg := c.cfg.RuntimeConfig()
			cfg.MaxOutputSize = 8 // The final median fits even though its partial summaries are larger.
			c.cfg.RuntimeConfig = func() RuntimeConfig { return cfg }
			getPlan := plans.getQueryPlan
			plans.getQueryPlan = func(ctx context.Context, id qviews.ShardID, in *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
				resp, err := getPlan(ctx, id, in)
				if tc.retry && m.invalidate == 0 {
					resp.Plan.Mvcc.GrowingTimetick = 500
				}
				return resp, err
			}
			schema, err := schemautil.NewSchemaInfo(&schemapb.CollectionSchema{Name: "books", Version: 9, Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "val", DataType: schemapb.DataType_Int64},
			}})
			require.NoError(t, err)
			m.meta.Schema = schema
			var passes []bool
			var metering []bool
			service.queryOnView = func(_ context.Context, _ qviews.WorkNode, in *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
				req := in.GetLegacyReq()
				rescan := len(req.Aggregates[0].GetPercentile().GetTargets()) > 0
				passes = append(passes, rescan)
				metering = append(metering, req.GetCollectQueryReadUsage())
				// One bucket for [1, 4, 10] leaves the median unresolved.
				words := []int64{3, 1, 1, 10, 3}
				usage := &internalpb.QueryReadUsage{DataBytes: 48, ValidityBits: map[int64]uint64{101: 3}}
				if tc.retry && len(passes) == 1 {
					usage.DataBytes = 1234 // Completed summary from the failed attempt.
				}
				if rescan {
					if tc.retry && len(passes) == 2 {
						return nil, merr.ErrQueryViewNotReady
					}
					// One value equal to each endpoint and 4 inside the interval.
					words = []int64{2, 0, 1, 1, 4, 1, 1, 0}
					usage = &internalpb.QueryReadUsage{DataBytes: 32, ValidityBits: map[int64]uint64{101: 5}}
				}
				return &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{
					Status: merr.Success(), FieldsData: []*schemapb.FieldData{shardTestField(100, 1), shardTestPercentileField(words)},
					ScannedRemoteBytes: 7, ScannedTotalBytes: 13, CostAggregation: &internalpb.CostAggregation{QueryReadUsage: usage, TotalRelatedDataSize: 17},
				}}, nil
			}
			executions := executeSampleCount(t, c, metrics.QueryLabel)
			resp, err := c.Query(t.Context(), &QueryRequest{Req: &milvuspb.QueryRequest{
				CollectionName: "books", Expr: "pk > 0", OutputFields: []string{"percentile_cont(val, 0.5)"},
				QueryParams: []*commonpb.KeyValuePair{{Key: frontend.GroupByFieldsKey, Value: "pk"}},
			}, Options: RequestOptions{CollectReadUsage: tc.meter}})
			require.NoError(t, err)
			require.Equal(t, executions+1, executeSampleCount(t, c, metrics.QueryLabel))
			require.Equal(t, []float64{4}, resp.Results.GetFieldsData()[0].GetScalars().GetDoubleData().GetData())
			require.EqualValues(t, 14, resp.Meta.StorageCost.ScannedRemoteBytes)
			require.EqualValues(t, 26, resp.Meta.StorageCost.ScannedTotalBytes)
			require.EqualValues(t, 34, resp.Meta.RelatedDataSize)
			require.Len(t, resp.Meta.Plans, 2)
			require.Equal(t, map[string]uint64{m.meta.VChannels[0]: 100, m.meta.VChannels[1]: 120}, resp.Meta.ChannelSnapshots)
			if tc.retry {
				require.Equal(t, []bool{false, true, false, true}, passes)
				require.Equal(t, 1, m.invalidate)
				require.Equal(t, 2, clock.calls)
			} else {
				require.Equal(t, []bool{false, true}, passes)
			}
			for _, collected := range metering {
				require.Equal(t, tc.meter, collected)
			}
			if tc.meter {
				require.EqualValues(t, 80, resp.Meta.ReadUsage.GetDataBytes())
				require.EqualValues(t, 8, resp.Meta.ReadUsage.GetValidityBits()[101])
				require.EqualValues(t, 81, resp.Meta.Usage.Queried)
				require.EqualValues(t, 8, resp.Meta.Usage.Returned)
				require.EqualValues(t, 89, resp.Meta.UsageBytes)
			} else {
				require.Nil(t, resp.Meta.ReadUsage)
			}
		})
	}
}
