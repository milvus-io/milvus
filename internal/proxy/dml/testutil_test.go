package dml

import (
	"bytes"
	"context"
	"encoding/binary"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/channelmgr"
	"github.com/milvus-io/milvus/internal/proxy/internal/querytest"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/pkg/v3/util/uniquegenerator"
)

const testVecDim = 128

// enableMultipleVectorFields indicates whether to enable multiple vector fields.
const (
	enableMultipleVectorFields = true
	testMaxVarCharLength       = 512
)

const (
	testInt64Field     = "int64"
	testVarCharField   = "varChar"
	testFloatVecField  = "fvec"
	int64Field         = "int64"
	floatVecField      = "fVec"
	testBoolField      = "bool"
	testInt32Field     = "int32"
	testFloatField     = "float"
	testDoubleField    = "double"
	testBinaryVecField = "bvec"
)

// mustNewSchemaInfo builds a schemaInfo for tests.
func mustNewSchemaInfo(schema *schemapb.CollectionSchema) *schemaInfo {
	si, err := metacache.NewSchemaInfo(schema)
	if err != nil {
		panic(err)
	}
	return si
}

// newSchemaInfo builds a schemaInfo for tests.
func newSchemaInfo(schema *schemapb.CollectionSchema) (*schemaInfo, error) {
	return metacache.NewSchemaInfo(schema)
}

// newScalarFieldData builds scalar field data for tests.
func newScalarFieldData(fieldSchema *schemapb.FieldSchema, fieldName string, numRows int) *schemapb.FieldData {
	return testutils.GenerateScalarFieldData(fieldSchema.GetDataType(), fieldName, numRows)
}

// newFloatVectorFieldData builds float-vector field data for tests.
func newFloatVectorFieldData(fieldName string, numRows, dim int) *schemapb.FieldData {
	return testutils.NewFloatVectorFieldData(fieldName, numRows, dim)
}

// generateFieldData builds field data for a data type.
func generateFieldData(dataType schemapb.DataType, fieldName string, numRows int) *schemapb.FieldData {
	if dataType < 100 {
		return testutils.GenerateScalarFieldData(dataType, fieldName, numRows)
	}
	return testutils.GenerateVectorFieldData(dataType, fieldName, numRows, testVecDim)
}

// newTestCache returns an empty metacache whose methods are expected to be
// patched by mockey in each test.
func newTestCache() *metacache.MetaCache {
	cache, err := metacache.NewMetaCache(nil)
	if err != nil {
		panic(err)
	}
	return cache
}

// mockTsoAllocator is a simple taskmodel.TsoAllocator for tests.
type mockTsoAllocator struct {
	mu        sync.Mutex
	logicPart uint32
}

func (tso *mockTsoAllocator) AllocOne(ctx context.Context) (Timestamp, error) {
	tso.mu.Lock()
	defer tso.mu.Unlock()
	tso.logicPart++
	physical := uint64(time.Now().UnixMilli())
	return (physical << 18) + uint64(tso.logicPart), nil
}

// mockIDAllocatorInterface is a stub allocator for tests.
type mockIDAllocatorInterface struct{}

func (m *mockIDAllocatorInterface) AllocOne() (UniqueID, error) {
	return UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()), nil
}

func (m *mockIDAllocatorInterface) Alloc(count uint32) (UniqueID, UniqueID, error) {
	return UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()), UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt() + int(count)), nil
}

// limiterMock is a minimal types.Limiter stub for tests.
type limiterMock struct {
	limit             bool
	rate              float64
	quotaStates       []milvuspb.QuotaState
	quotaStateReasons []commonpb.ErrorCode
}

func (l *limiterMock) Check(dbID int64, collectionIDToPartIDs map[int64][]int64, rt internalpb.RateType, n int) error {
	if l.rate == 0 {
		return merr.ErrServiceQuotaExceeded
	}
	if l.limit {
		return merr.ErrServiceRateLimit
	}
	return nil
}

func (l *limiterMock) Alloc(ctx context.Context, dbID int64, collectionIDToPartIDs map[int64][]int64, rt internalpb.RateType, n int) error {
	return l.Check(dbID, collectionIDToPartIDs, rt, n)
}

func newTextSchemaForStorageV3Test(collectionName string) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: collectionName,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: testInt64Field, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_Text},
			{
				FieldID:  102,
				Name:     testFloatVecField,
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: strconv.Itoa(testVecDim)},
				},
			},
		},
	}
}

// newBinaryVectorFieldData builds binary-vector field data for tests.
func newBinaryVectorFieldData(fieldName string, numRows, dim int) *schemapb.FieldData {
	return testutils.NewBinaryVectorFieldData(fieldName, numRows, dim)
}

// newFloat16VectorFieldData builds float16-vector field data for tests.
func newFloat16VectorFieldData(fieldName string, numRows, dim int) *schemapb.FieldData {
	return testutils.NewFloat16VectorFieldData(fieldName, numRows, dim)
}

// newBFloat16VectorFieldData builds bfloat16-vector field data for tests.
func newBFloat16VectorFieldData(fieldName string, numRows, dim int) *schemapb.FieldData {
	return testutils.NewBFloat16VectorFieldData(fieldName, numRows, dim)
}

// mockTaskNode is a taskmodel.TaskNode stub for tests whose methods are not
// invoked on the exercised paths.
type mockTaskNode struct {
	metaCache metacache.Cache
}

func (n *mockTaskNode) GetMetaCache() metacache.Cache        { return n.metaCache }
func (n *mockTaskNode) MixCoord() types.MixCoordClient       { return nil }
func (n *mockTaskNode) ChMgr() channelmgr.ChannelsMgr        { return nil }
func (n *mockTaskNode) TsoAllocator() taskmodel.TsoAllocator { return nil }

func (n *mockTaskNode) CheckClusterPrivilege(_ context.Context, _ interface{}, _, _ string) error {
	return nil
}

// mockUpsertNode is a test double for the proxy composition root that the
// UpsertTask holds as its node. Read-dependent tests inject a standalone client.
type mockUpsertNode struct {
	mockTaskNode
	tsoAllocator taskmodel.TsoAllocator
	mixCoord     types.MixCoordClient
	client       queryclient.ViewQueryClient
	chMgr        channelmgr.ChannelsMgr
}

func (n *mockUpsertNode) TsoAllocator() taskmodel.TsoAllocator         { return n.tsoAllocator }
func (n *mockUpsertNode) MixCoord() types.MixCoordClient               { return n.mixCoord }
func (n *mockUpsertNode) ViewQueryClient() queryclient.ViewQueryClient { return n.client }
func (n *mockUpsertNode) ChMgr() channelmgr.ChannelsMgr                { return n.chMgr }
func constructCollectionSchemaByDataType(collectionName string, fieldName2DataType map[string]schemapb.DataType, primaryFieldName string, autoID bool) *schemapb.CollectionSchema {
	fieldsSchema := make([]*schemapb.FieldSchema, 0)

	idx := int64(100)
	for fieldName, dataType := range fieldName2DataType {
		fieldSchema := &schemapb.FieldSchema{
			FieldID:  idx,
			Name:     fieldName,
			DataType: dataType,
		}
		idx++
		if typeutil.IsVectorType(dataType) {
			fieldSchema.TypeParams = []*commonpb.KeyValuePair{
				{
					Key:   common.DimKey,
					Value: strconv.Itoa(testVecDim),
				},
			}
		}
		if dataType == schemapb.DataType_VarChar {
			fieldSchema.TypeParams = []*commonpb.KeyValuePair{
				{
					Key:   common.MaxLengthKey,
					Value: strconv.Itoa(testMaxVarCharLength),
				},
			}
		}
		if fieldName == primaryFieldName {
			fieldSchema.IsPrimaryKey = true
			fieldSchema.AutoID = autoID
		}

		fieldsSchema = append(fieldsSchema, fieldSchema)
	}

	return &schemapb.CollectionSchema{
		Name:   collectionName,
		Fields: fieldsSchema,
	}
}

// mockTest registers a mockey patch that is automatically unpatched when the
// test finishes, so global mockey patches never leak between tests.
func mockTest(t *testing.T, target any, rets ...any) *mockey.Mocker {
	m := mockey.Mock(target).Return(rets...).Build()
	t.Cleanup(func() { m.UnPatch() })
	return m
}

// mockTestTo registers a mockey patch with a custom implementation that is
// automatically unpatched when the test finishes.
func mockTestTo(t *testing.T, target any, fn any) *mockey.Mocker {
	m := mockey.Mock(target).To(fn).Build()
	t.Cleanup(func() { m.UnPatch() })
	return m
}

// captureProxyLogs captures global logs for the duration of a test.
func captureProxyLogs(t *testing.T) *mlog.TestSink {
	t.Helper()

	return mlog.CaptureGlobalLogs(t, &mlog.Config{
		Level:             "debug",
		Format:            "text",
		DisableCaller:     true,
		DisableTimestamp:  true,
		DisableStacktrace: true,
	})
}

func constructPlaceholderGroup(nq, dim int) *commonpb.PlaceholderGroup {
	values := make([][]byte, 0, nq)
	for i := 0; i < nq; i++ {
		bs := make([]byte, 0, dim*4)
		for j := 0; j < dim; j++ {
			var buffer bytes.Buffer
			f := rand.Float32()
			err := binary.Write(&buffer, common.Endian, f)
			if err != nil {
				panic(err)
			}
			bs = append(bs, buffer.Bytes()...)
		}
		values = append(values, bs)
	}

	return &commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{
			{
				Tag:    "$0",
				Type:   commonpb.PlaceholderType_FloatVector,
				Values: values,
			},
		},
	}
}

func TestMain(m *testing.M) {
	paramtable.Init()
	os.Exit(m.Run())
}

// The real read client binds each attempt to the metadata published here.
type dmlReadHost struct {
	meta *queryclient.CollectionMetadata
	next *queryclient.CollectionMetadata
	err  error
	tso  mockTsoAllocator
}

func (h *dmlReadHost) ResolveCollection(context.Context, string, string) (*queryclient.CollectionMetadata, error) {
	return h.meta, h.err
}
func (h *dmlReadHost) InvalidateCollection(context.Context, string, string) { h.meta = h.next }
func (h *dmlReadHost) AllocTimestamp(ctx context.Context) (uint64, error)   { return h.tso.AllocOne(ctx) }

// Observe the actual binding, including its schema pointer, before the first
// RPC of each attempt. The host reader keeps its original observer callbacks.
type dmlReadClient struct {
	queryclient.ViewQueryClient
	onBound func(*frame.ReadBinding)
}

func (c *dmlReadClient) Query(ctx context.Context, req *queryclient.QueryRequest) (*frame.QueryResponse, error) {
	r := *req
	r.Observer.OnBound = func(b *frame.ReadBinding) {
		if req.Observer.OnBound != nil {
			req.Observer.OnBound(b)
		}
		if c.onBound != nil {
			c.onBound(b)
		}
	}
	return c.ViewQueryClient.Query(ctx, &r)
}

func (h *dmlReadHost) client(t *testing.T, query func(*viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error)) *dmlReadClient {
	t.Helper()
	shards := &querytest.Shards{}
	if query != nil {
		shards.Query = func(_ context.Context, req *viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error) {
			return query(req)
		}
	}
	return &dmlReadClient{ViewQueryClient: shards.Client(t, queryclient.ViewQueryClientConfig{MetadataProvider: h, TSOProvider: h})}
}

// installUpsertRead publishes all winning channel frontiers, including those
// of empty shards. One worker returns the rows and usage for this lookup.
func installUpsertRead(t *testing.T, task *UpsertTask, scan func(*viewpb.GetQueryPlanRequest, *internalpb.RetrieveResults, map[string]uint64) error, channels ...string) *dmlReadHost {
	t.Helper()
	querytest.UseBatch(t)
	if len(channels) == 0 {
		for channel := range task.partialUpdateCASGroups {
			channels = append(channels, channel)
		}
		if len(channels) == 0 {
			channels = []string{"v0"}
		}
	}
	meta := &queryclient.CollectionMetadata{
		CollectionID: task.collectionID, Schema: task.schema, VChannels: channels,
		PartitionIDs:          map[string]int64{"_default": 1002, "_default_0": 100},
		IndexedPartitionNames: []string{"_default_0"},
	}
	host := &dmlReadHost{meta: meta, next: meta}
	shards := &querytest.Shards{Channels: channels}
	client := &dmlReadClient{ViewQueryClient: shards.Client(t, queryclient.ViewQueryClientConfig{MetadataProvider: host, TSOProvider: host})}
	client.onBound = func(*frame.ReadBinding) {
		// Sibling GetQueryPlan RPCs share this attempt's fixture, even on
		// failure. Rebinding gets fresh rows, frontiers and a new sync.Once.
		var once sync.Once
		var err error
		rows := &internalpb.RetrieveResults{Status: merr.Success()}
		snapshots := make(map[string]uint64)
		shards.Plan = func(_ context.Context, req *viewpb.GetQueryPlanRequest, plan *viewpb.QueryPlan) error {
			once.Do(func() { err = scan(req, rows, snapshots) })
			channel := req.GetShardId().GetVchannel()
			plan.Mvcc.GrowingTimetick = snapshots[channel]
			if channel != channels[0] {
				plan.WorkNodes = nil
			}
			return err
		}
		shards.Query = func(context.Context, *viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error) {
			return rows, nil
		}
	}
	task.node.(*mockUpsertNode).client = client
	return host
}
