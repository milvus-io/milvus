package queryclient

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	querynode "github.com/milvus-io/milvus/internal/querynodev2/client/handler"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/views/queryclient/frontend"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

type stubMeta struct {
	MetadataProvider
	meta *CollectionMeta
	err  error
}

func (s stubMeta) GetCollectionMeta(context.Context, string, string, int64) (*CollectionMeta, error) {
	return s.meta, s.err
}

type stubClock struct{ TimestampAllocator }

func testDependencies() Dependencies {
	return Dependencies{Metadata: stubMeta{meta: &CollectionMeta{VChannels: []string{"p_1v0"}}}, TimestampAllocator: stubClock{}, QueryPlanClient: &replicaTestSource{}, QueryServiceClient: &fanoutServiceClient{}, LoadInfoClient: &loadCheckTestClient{}}
}

func TestNewViewQueryClient(t *testing.T) {
	for _, remove := range []func(*Dependencies){func(d *Dependencies) { d.Metadata = nil }, func(d *Dependencies) { d.TimestampAllocator = nil }, func(d *Dependencies) { d.QueryPlanClient = nil }, func(d *Dependencies) { d.QueryServiceClient = nil }, func(d *Dependencies) { d.LoadInfoClient = nil }} {
		deps := testDependencies()
		remove(&deps)
		_, err := NewViewQueryClient(Config{}, deps)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
	c, err := newViewQueryClient(Config{}, testDependencies())
	require.NoError(t, err)
	defer c.Close()
	require.Equal(t, defaultMaxRetries, c.shardClient.maxRetries)
	require.Equal(t, 3, c.cfg.MaxViewRefreshes)
	channels, err := c.deps.ShardResolver.ResolveVChannels(t.Context(), 1)
	require.NoError(t, err)
	require.Equal(t, []string{"p_1v0"}, channels)
	_, err = (metadataResolver{stubMeta{err: context.Canceled}}).ResolveVChannels(t.Context(), 1)
	require.ErrorIs(t, err, context.Canceled)
	_, err = c.Statistics(t.Context(), nil)
	require.Error(t, err)
	_, err = NewStandaloneClient(StandaloneConfig{})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

type clusterTestCoord struct {
	types.MixCoordClient
	col        *milvuspb.DescribeCollectionResponse
	partitions *milvuspb.ShowPartitionsResponse
	timestamp  *rootcoordpb.AllocTimestampResponse
	ready      *commonpb.Status
}

func (c *clusterTestCoord) DescribeCollection(context.Context, *milvuspb.DescribeCollectionRequest, ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
	return c.col, nil
}

func (c *clusterTestCoord) ShowPartitions(context.Context, *milvuspb.ShowPartitionsRequest, ...grpc.CallOption) (*milvuspb.ShowPartitionsResponse, error) {
	return c.partitions, nil
}

func (c *clusterTestCoord) AllocTimestamp(context.Context, *rootcoordpb.AllocTimestampRequest, ...grpc.CallOption) (*rootcoordpb.AllocTimestampResponse, error) {
	return c.timestamp, nil
}

func (c *clusterTestCoord) EnsureCollectionReady(context.Context, *querypb.EnsureCollectionReadyRequest, ...grpc.CallOption) (*commonpb.Status, error) {
	return c.ready, nil
}

type clusterTestWAL struct {
	streaming.WALAccesser
	stream  streaming.QueryViewClient
	schemas streaming.SchemaClient
}

func (w *clusterTestWAL) QueryViewClient() streaming.QueryViewClient { return w.stream }
func (w *clusterTestWAL) SchemaClient() streaming.SchemaClient       { return w.schemas }
func (w *clusterTestWAL) AnalyzerClient() streaming.AnalyzerClient   { return nil }

type clusterTestSchema struct {
	streaming.SchemaClient
	schema *schemautil.SchemaInfo
	calls  int
	req    streaming.GetSchemaVersionRequest
}

func (s *clusterTestSchema) GetSchemaVersion(_ context.Context, req streaming.GetSchemaVersionRequest) (*schemautil.SchemaInfo, error) {
	s.req = req
	s.calls++
	return s.schema, nil
}

type (
	clusterTestTransport struct{ streaming.QueryViewClient }
	clusterTestQN        struct{ closed int }
)

func (q *clusterTestQN) QueryViewClient() querynode.QueryViewClient { return nil }
func (q *clusterTestQN) Close()                                     { q.closed++ }

func TestStandaloneClusterHandles(t *testing.T) {
	schema := &schemapb.CollectionSchema{Name: "collection", Version: 8, Fields: []*schemapb.FieldSchema{{FieldID: 0, Name: "RowID", DataType: schemapb.DataType_Int64}, {FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64}}}
	schemas := &clusterTestSchema{schema: &schemautil.SchemaInfo{CollectionSchema: schema}}
	coord := &clusterTestCoord{col: &milvuspb.DescribeCollectionResponse{CollectionID: 7, Schema: schema, Status: merr.Success(), VirtualChannelNames: []string{"p_7v0"}}, partitions: &milvuspb.ShowPartitionsResponse{Status: merr.Success(), PartitionIDs: []int64{11, 10}, PartitionNames: []string{"part_1", "part_0"}, CreatedTimestamps: []uint64{2, 2}, CreatedUtcTimestamps: []uint64{2, 2}}, timestamp: &rootcoordpb.AllocTimestampResponse{Status: merr.Success(), Timestamp: 9, Count: 1}, ready: merr.Success()}
	wal := &clusterTestWAL{}
	cfg := StandaloneConfig{MixCoordClient: coord, EtcdClient: &clientv3.Client{}, WALAccesser: wal}
	_, err := NewStandaloneClient(cfg)
	require.Error(t, err)
	wal.stream = &clusterTestTransport{}
	_, err = NewStandaloneClient(cfg)
	require.Error(t, err)
	wal.schemas = schemas
	qn := &clusterTestQN{}
	createQN := mockey.Mock(querynode.NewClient).Return(qn).Build()
	defer createQN.UnPatch()
	c, err := newStandaloneClient(cfg, WithQueryHook(nil))
	require.NoError(t, err)
	defer c.Close()
	m, err := c.deps.Metadata.GetCollectionMeta(t.Context(), "", "alias", 0)
	require.NoError(t, err)
	require.Equal(t, "default", m.DBName)
	require.Equal(t, "collection", m.Name)
	require.Equal(t, []string{"p_7v0"}, m.VChannels)
	require.Len(t, m.Schema.GetFields(), 1)
	require.Len(t, schema.Fields, 2)
	require.Equal(t, int32(8), schemas.req.Version)
	require.True(t, schemas.req.BypassCache)
	names, err := c.deps.Metadata.GetPartitionsIndex(t.Context(), "", "alias")
	require.NoError(t, err)
	require.Equal(t, []string{"part_0", "part_1"}, names)
	require.Equal(t, 1, schemas.calls)
	c.deps.Metadata.InvalidateCollection(t.Context(), "", "alias")
	_, err = c.deps.Metadata.GetCollectionMeta(t.Context(), "", "", 7)
	require.NoError(t, err)
	require.Equal(t, 2, schemas.calls)
	ts, err := c.deps.TimestampAllocator.AllocOne(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 9, ts)
	coord.timestamp.Count = 0
	_, err = c.deps.TimestampAllocator.AllocOne(t.Context())
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	coord.timestamp.Status = merr.Status(merr.ErrServiceNotReady)
	_, err = c.deps.TimestampAllocator.AllocOne(t.Context())
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.Equal(t, paramtable.Get().ProxyCfg.EnableAutoLoad.GetAsBool(), c.deps.AutoLoad.Enabled())
	coord.ready.ExtraInfo = map[string]string{stage.ReadinessPathKey: stage.PathReady}
	path, err := c.deps.AutoLoad.EnsureCollectionReady(t.Context(), m)
	require.NoError(t, err)
	require.Equal(t, stage.PathReady, path)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = c.deps.AutoLoad.EnsureCollectionReady(canceled, m)
	require.ErrorIs(t, err, context.Canceled)
	coord.partitions.PartitionNames[1] = "bad"
	_, err = c.deps.Metadata.GetPartitionsIndex(t.Context(), "", "alias")
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	coord.partitions.PartitionIDs = nil
	_, err = c.deps.Metadata.GetPartitionsIndex(t.Context(), "", "alias")
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	coord.col.Status = merr.Status(merr.ErrCollectionNotFound)
	_, err = c.deps.Metadata.GetPartitions(t.Context(), "", "alias")
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	require.Equal(t, merr.InputError, merr.GetErrorType(err))
	c.Close()
	c.Close()
	require.Equal(t, 1, qn.closed)
	override, err := newStandaloneClient(cfg, WithMetadataProvider(stubMeta{}), WithTimestampAllocator(stubClock{}), WithAutoLoadPolicy(nil), WithObserver(nil), WithQueryHook(nil))
	require.NoError(t, err)
	require.Nil(t, override.deps.AutoLoad)
	override.Close()
	require.Equal(t, 2, qn.closed)
}

func TestStandaloneBoundPartitions(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		for _, op := range []string{"query", "search", "hybrid"} {
			t.Run(op+map[bool]string{true: "_key", false: "_explicit"}[keyed], func(t *testing.T) {
				c, req := searchFixture(t)
				schema := proto.CloneOf(c.deps.Metadata.(*staticQueryMeta).meta.Schema.CollectionSchema)
				req.CollectionName = "alias"
				req.PartitionNames = []string{"part_0"}
				req.Dsl = "pk > 0"
				if keyed {
					schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 103, Name: "tenant", DataType: schemapb.DataType_Int64, IsPartitionKey: true})
					req.Dsl, req.PartitionNames = "tenant == 1", nil
				}
				coord := &clusterTestCoord{col: &milvuspb.DescribeCollectionResponse{Status: merr.Success(), DbName: "library", CollectionID: 100, Schema: schema, VirtualChannelNames: []string{"p_100v0"}}}
				md := newClusterMetadata(coord, &clusterTestWAL{schemas: &clusterTestSchema{schema: &schemautil.SchemaInfo{CollectionSchema: schema}}})
				ctx := t.Context()
				m, err := md.GetCollectionMeta(ctx, req.DbName, req.CollectionName, 0)
				require.NoError(t, err)
				coord.col.CollectionID = 200 // alias now points at a different collection
				calls := 0
				defer mockey.Mock((*clusterTestCoord).ShowPartitions).To(func(_ context.Context, in *milvuspb.ShowPartitionsRequest, _ ...grpc.CallOption) (*milvuspb.ShowPartitionsResponse, error) {
					calls++
					require.Empty(t, in.CollectionName)
					require.Equal(t, "library", in.DbName)
					require.EqualValues(t, 100, in.CollectionID)
					return &milvuspb.ShowPartitionsResponse{Status: merr.Success(), PartitionNames: []string{"part_0"}, PartitionIDs: []int64{77}, CreatedTimestamps: []uint64{1}, CreatedUtcTimestamps: []uint64{1}}, nil
				}).Build().UnPatch()
				cfg := c.cfg.RuntimeConfig()
				if op == "query" {
					q := &QueryRequest{Req: &milvuspb.QueryRequest{DbName: req.DbName, CollectionName: req.CollectionName, PartitionNames: req.PartitionNames, Expr: req.Dsl}}
					plan, err := frontend.BindQuery(ctx, q, m, md, cfg, 1, 1, nil, false, nil, nil)
					require.NoError(t, err)
					require.Equal(t, []int64{77}, plan.PartitionIDs)
				} else {
					var hybrid *milvuspb.HybridSearchRequest
					if op == "hybrid" {
						hybrid = &milvuspb.HybridSearchRequest{DbName: req.DbName, CollectionName: req.CollectionName, PartitionNames: req.PartitionNames, Requests: []*milvuspb.SearchRequest{req, req}, RankParams: []*commonpb.KeyValuePair{{Key: "limit", Value: "2"}}}
					}
					plan, err := frontend.CompileSearch(ctx, req, hybrid, frontend.SearchConfig{Meta: m, Metadata: md, Runtime: cfg, Timestamp: 1})
					require.NoError(t, err)
					require.Equal(t, []int64{77}, plan.PartitionIDs)
					for _, sub := range plan.SubReqs {
						require.Equal(t, []int64{77}, sub.PartitionIDs)
					}
				}
				require.Equal(t, 1, calls)
			})
		}
	}
}
