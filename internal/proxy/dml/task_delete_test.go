package dml

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/membership/roaringfilter"
	"github.com/milvus-io/milvus/client/v3/membership/sbbf"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	streamingtypes "github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func Test_getPrimaryKeysFromPlan(t *testing.T) {
	collSchema := &schemapb.CollectionSchema{
		Name:        "test_delete",
		Description: "",
		AutoID:      false,
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      common.StartOfUserFieldID,
				Name:         "pk",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
			},
			{
				FieldID:      common.StartOfUserFieldID + 1,
				Name:         "non_pk",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_Int64,
			},
		},
	}
	schema, err := typeutil.CreateSchemaHelper(collSchema)
	require.NoError(t, err)

	t.Run("delete with complex pk expr", func(t *testing.T) {
		expr := "pk < 4"
		plan, err := planparserv2.CreateRetrievePlan(schema, expr, nil)
		assert.NoError(t, err)
		isSimple, _, _ := getPrimaryKeysFromPlan(collSchema, plan)
		assert.Equal(t, isSimple, isSimpleDeletePlan(plan), "the shape check must agree with the extraction")
		assert.False(t, isSimple)
	})

	t.Run("delete with no-pk field expr", func(t *testing.T) {
		expr := "non_pk == 1"
		plan, err := planparserv2.CreateRetrievePlan(schema, expr, nil)
		assert.NoError(t, err)
		isSimple, _, _ := getPrimaryKeysFromPlan(collSchema, plan)
		assert.Equal(t, isSimple, isSimpleDeletePlan(plan), "the shape check must agree with the extraction")
		assert.False(t, isSimple)
	})

	t.Run("delete with simple term expr", func(t *testing.T) {
		expr := "pk in [1, 2, 3]"
		plan, err := planparserv2.CreateRetrievePlan(schema, expr, nil)
		assert.NoError(t, err)
		isSimple, _, rowNum := getPrimaryKeysFromPlan(collSchema, plan)
		assert.Equal(t, isSimple, isSimpleDeletePlan(plan), "the shape check must agree with the extraction")
		assert.True(t, isSimple)
		assert.Equal(t, int64(3), rowNum)
	})

	t.Run("delete failed with simple term expr", func(t *testing.T) {
		expr := "pk in [1, 2, 3]"
		plan, err := planparserv2.CreateRetrievePlan(schema, expr, nil)
		assert.NoError(t, err)
		termExpr := plan.Node.(*planpb.PlanNode_Query).Query.Predicates.Expr.(*planpb.Expr_TermExpr)
		termExpr.TermExpr.ColumnInfo.DataType = -1

		isSimple, _, _ := getPrimaryKeysFromPlan(collSchema, plan)
		assert.Equal(t, isSimple, isSimpleDeletePlan(plan), "the shape check must agree with the extraction")
		assert.False(t, isSimple)
	})

	t.Run("delete with simple equal expr", func(t *testing.T) {
		expr := "pk == 1"
		plan, err := planparserv2.CreateRetrievePlan(schema, expr, nil)
		assert.NoError(t, err)
		isSimple, _, rowNum := getPrimaryKeysFromPlan(collSchema, plan)
		assert.Equal(t, isSimple, isSimpleDeletePlan(plan), "the shape check must agree with the extraction")
		assert.True(t, isSimple)
		assert.Equal(t, int64(1), rowNum)
	})

	t.Run("delete failed with simple equal expr", func(t *testing.T) {
		expr := "pk == 1"
		plan, err := planparserv2.CreateRetrievePlan(schema, expr, nil)
		assert.NoError(t, err)
		unaryRangeExpr := plan.Node.(*planpb.PlanNode_Query).Query.Predicates.Expr.(*planpb.Expr_UnaryRangeExpr)
		unaryRangeExpr.UnaryRangeExpr.ColumnInfo.DataType = -1

		isSimple, _, _ := getPrimaryKeysFromPlan(collSchema, plan)
		assert.Equal(t, isSimple, isSimpleDeletePlan(plan), "the shape check must agree with the extraction")
		assert.False(t, isSimple)
	})
}

func TestDeleteTask_Execute(t *testing.T) {
	collectionName := "test_delete"
	collectionID := int64(111)
	partitionName := "default"
	partitionID := int64(222)
	channels := []string{"test_channel"}
	dbName := "test_1"
	pk := &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}},
	}

	t.Run("empty expr", func(t *testing.T) {
		dt := DeleteTask{}
		assert.Error(t, dt.Execute(context.Background()))
	})

	t.Run("alloc failed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		rc := mocks.NewMockRootCoordClient(t)
		allocator, err := allocator.NewIDAllocator(ctx, rc, paramtable.GetNodeID())
		assert.NoError(t, err)
		allocator.Close()

		dt := DeleteTask{
			collectionID: collectionID,
			partitionID:  partitionID,
			vChannels:    channels,
			idAllocator:  allocator,
			req: &milvuspb.DeleteRequest{
				CollectionName: collectionName,
				PartitionName:  partitionName,
				DbName:         dbName,
				Expr:           "pk in [1,2]",
			},
			primaryKeys: pk,
		}
		assert.Error(t, dt.Execute(context.Background()))
	})

	t.Run("delete produce failed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		rc := mocks.NewMockRootCoordClient(t)
		rc.EXPECT().AllocID(mock.Anything, mock.Anything).Return(
			&rootcoordpb.AllocIDResponse{
				Status: merr.Success(),
				ID:     0,
				Count:  1,
			}, nil)
		allocator, err := allocator.NewIDAllocator(ctx, rc, paramtable.GetNodeID())
		allocator.Start()
		assert.NoError(t, err)

		dt := DeleteTask{
			collectionID: collectionID,
			partitionID:  partitionID,
			vChannels:    channels,
			idAllocator:  allocator,
			req: &milvuspb.DeleteRequest{
				CollectionName: collectionName,
				PartitionName:  partitionName,
				DbName:         dbName,
				Expr:           "pk in [1,2]",
			},
			primaryKeys: pk,
		}
		streaming.SetupNoopWALForTest()
		defer streaming.SetupNoopWALForTest()
		streaming.ExpectErrorOnce(errors.New("mock error"))
		assert.Error(t, dt.Execute(context.Background()))
	})
}

func TestDeleteRunnerSuite(t *testing.T) {
	suite.Run(t, new(DeleteRunnerSuite))
}

func TestDeleteTaskExecuteSplitsBeforeAppend(t *testing.T) {
	paramtable.Init()
	oldLimit := paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue("-1")
	oldWAL := streaming.WAL()
	t.Cleanup(func() {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue(oldLimit)
		streaming.SetWALForTest(oldWAL)
	})
	keys := &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)}}}}
	whole, _, err := repackDeleteMessages(t.Context(), keys, []string{"vchan-0"}, allocator.NewLocalAllocator(100, 200),
		1000, 1, "collection", 2, "partition", "default")
	require.NoError(t, err)
	single := whole[0]
	single.PrimaryKeys.GetStrId().Data = single.PrimaryKeys.GetStrId().Data[:1]
	single.Timestamps, single.NumRows = single.Timestamps[:1], 1
	limit := single.Size()
	paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue(strconv.Itoa(limit))
	for _, oversized := range []bool{false, true} {
		t.Run(strconv.FormatBool(oversized), func(t *testing.T) {
			input := proto.Clone(keys).(*schemapb.IDs)
			if oversized {
				input.GetStrId().Data[2] = strings.Repeat("x", limit)
			}
			wal := mock_streaming.NewMockWALAccesser(t)
			streaming.SetWALForTest(wal)
			if !oversized {
				waveIdx := 0
				wal.EXPECT().AppendMessages(mock.Anything, mock.Anything).RunAndReturn(
					func(ctx context.Context, messages ...message.MutableMessage) streaming.AppendResponses {
						require.Len(t, messages, 1)
						typed := message.MustAsMutableDeleteMessageV1(messages[0])
						body, err := typed.Body(ctx)
						require.NoError(t, err)
						require.LessOrEqual(t, proto.Size(body), limit)
						require.Equal(t, uint64(1), typed.Header().Rows)
						require.Equal(t, []string{input.GetStrId().Data[waveIdx]}, body.PrimaryKeys.GetStrId().Data)
						responses := streamingtypes.NewAppendResponseN(1)
						responses.FillResponseAtIdx(streamingtypes.AppendResponse{AppendResult: &streamingtypes.AppendResult{TimeTick: uint64(100 + waveIdx)}}, 0)
						waveIdx++
						return responses
					}).Times(3)
			}
			task := DeleteTask{
				collectionID: 1,
				partitionID:  2,
				vChannels:    []string{"vchan-0"},
				ts:           1000,
				idAllocator:  allocator.NewLocalAllocator(100, 200),
				primaryKeys:  input,
				req:          &milvuspb.DeleteRequest{CollectionName: "collection", PartitionName: "partition", DbName: "default", Expr: "pk in [\"a\",\"b\",\"c\"]"},
			}
			err := task.Execute(t.Context())
			if oversized {
				require.ErrorIs(t, err, merr.ErrParameterTooLarge)
				require.Zero(t, task.count)
			} else {
				require.NoError(t, err)
				require.Equal(t, int64(3), task.count)
				require.Equal(t, uint64(102), task.sessionTS)
			}
		})
	}
}

type DeleteRunnerSuite struct {
	suite.Suite

	collectionName string
	collectionID   int64
	partitionName  string
	partitionIDs   []int64

	schema    *schemaInfo
	mockCache *MockCache
}

func (s *DeleteRunnerSuite) SetupSubTest() {
	s.SetupSuite()
}

func (s *DeleteRunnerSuite) SetupSuite() {
	s.collectionName = "test_delete"
	s.collectionID = int64(111)
	s.partitionName = "default"
	s.partitionIDs = []int64{222, 333, 444}

	schema := &schemapb.CollectionSchema{
		Name: s.collectionName,
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      common.StartOfUserFieldID,
				Name:         "pk",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
			},
			{
				FieldID:        common.StartOfUserFieldID + 1,
				Name:           "non_pk",
				DataType:       schemapb.DataType_Int64,
				IsPartitionKey: true,
			},
		},
	}
	s.schema = mustNewSchemaInfo(schema)
	s.mockCache = NewMockCache(s.T())
}

// deleteCollectionInfo is the pinned collection metadata DeleteRunner.Init
// reads its schema and vchannels from.
func deleteCollectionInfo(schema *schemaInfo) *collectionInfo {
	return &collectionInfo{
		Schema:    schema,
		VChannels: []string{"vchan1"},
	}
}

func (s *DeleteRunnerSuite) TestInitSuccess() {
	s.Run("non_pk == 1", func() {
		dr := DeleteRunner{
			req: &milvuspb.DeleteRequest{
				CollectionName: s.collectionName,
				Expr:           "non_pk == 1",
			},
		}
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(s.collectionID, nil)
		s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(s.schema), nil)
		s.mockCache.EXPECT().GetPartitionsIndex(mock.Anything, mock.Anything, mock.Anything).Return([]string{"part1", "part2"}, nil)
		s.mockCache.EXPECT().GetPartitions(mock.Anything, mock.Anything, mock.Anything).Return(map[string]int64{"part1": 100, "part2": 101}, nil)

		dr.metaCache = s.mockCache
		s.NoError(dr.Init(context.Background()))

		s.Require().Equal(1, len(dr.partitionIDs))
		s.True(typeutil.NewSet[int64](100, 101).Contain(dr.partitionIDs[0]))
		s.Equal([]vChan{"vchan1"}, dr.vChannels)
	})

	s.Run("non_pk > 1, partition key", func() {
		dr := DeleteRunner{
			req: &milvuspb.DeleteRequest{
				CollectionName: s.collectionName,
				Expr:           "non_pk > 1",
			},
		}
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(s.collectionID, nil)
		s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(s.schema), nil)
		s.mockCache.EXPECT().GetPartitionsIndex(mock.Anything, mock.Anything, mock.Anything).Return([]string{"part1", "part2"}, nil)
		s.mockCache.EXPECT().GetPartitions(mock.Anything, mock.Anything, mock.Anything).Return(map[string]int64{"part1": 100, "part2": 101}, nil)

		dr.metaCache = s.mockCache
		s.NoError(dr.Init(context.Background()))

		s.Require().Equal(0, len(dr.partitionIDs))
	})

	s.Run("pk == 1, partition key", func() {
		dr := DeleteRunner{
			req: &milvuspb.DeleteRequest{
				CollectionName: s.collectionName,
				Expr:           "pk == 1",
			},
		}
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(s.collectionID, nil)
		s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(s.schema), nil)
		s.mockCache.EXPECT().GetPartitionsIndex(mock.Anything, mock.Anything, mock.Anything).Return([]string{"part1", "part2"}, nil)
		s.mockCache.EXPECT().GetPartitions(mock.Anything, mock.Anything, mock.Anything).Return(map[string]int64{"part1": 100, "part2": 101}, nil)

		dr.metaCache = s.mockCache
		s.NoError(dr.Init(context.Background()))

		s.Require().Equal(0, len(dr.partitionIDs))
	})

	s.Run("pk == 1, no partition name", func() {
		dr := DeleteRunner{
			req: &milvuspb.DeleteRequest{
				CollectionName: s.collectionName,
				Expr:           "pk == 1",
			},
		}
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(s.collectionID, nil)
		// Schema without PartitionKey
		schema := &schemapb.CollectionSchema{
			Name: s.collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      common.StartOfUserFieldID,
					Name:         "pk",
					IsPrimaryKey: true,
					DataType:     schemapb.DataType_Int64,
				},
				{
					FieldID:        common.StartOfUserFieldID + 1,
					Name:           "non_pk",
					DataType:       schemapb.DataType_Int64,
					IsPartitionKey: false,
				},
			},
		}
		s.schema = mustNewSchemaInfo(schema)
		s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(s.schema), nil)

		dr.metaCache = s.mockCache
		s.NoError(dr.Init(context.Background()))

		s.Equal(0, len(dr.partitionIDs))
	})

	s.Run("pk == 1, with partition name", func() {
		dr := DeleteRunner{
			req: &milvuspb.DeleteRequest{
				CollectionName: s.collectionName,
				PartitionName:  "part1",
				Expr:           "pk == 1",
			},
		}
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(s.collectionID, nil)
		// Schema without PartitionKey
		schema := &schemapb.CollectionSchema{
			Name: s.collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      common.StartOfUserFieldID,
					Name:         "pk",
					IsPrimaryKey: true,
					DataType:     schemapb.DataType_Int64,
				},
				{
					FieldID:        common.StartOfUserFieldID + 1,
					Name:           "non_pk",
					DataType:       schemapb.DataType_Int64,
					IsPartitionKey: false,
				},
			},
		}
		s.schema = mustNewSchemaInfo(schema)
		s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(s.schema), nil)
		s.mockCache.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(int64(1000), nil)

		dr.metaCache = s.mockCache
		s.NoError(dr.Init(context.Background()))

		s.Equal(1, len(dr.partitionIDs))
		s.EqualValues(1000, dr.partitionIDs[0])
	})
}

func (s *DeleteRunnerSuite) TestInitFailure() {
	s.Run("empty collection name", func() {
		dr := DeleteRunner{}
		s.Error(dr.Init(context.Background()))
	})

	s.Run("namespace disabled", func() {
		namespace := "ns-1"
		dr := DeleteRunner{
			req: &milvuspb.DeleteRequest{
				CollectionName: s.collectionName,
				Expr:           "pk == 1",
				Namespace:      &namespace,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: s.collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      common.StartOfUserFieldID,
					Name:         "pk",
					IsPrimaryKey: true,
					DataType:     schemapb.DataType_Int64,
				},
			},
		}
		s.schema = mustNewSchemaInfo(schema)
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(s.collectionID, nil)
		s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(s.schema), nil)

		dr.metaCache = s.mockCache
		s.Error(dr.Init(context.Background()))
	})

	s.Run("fail to get database info", func() {
		dr := DeleteRunner{
			req: &milvuspb.DeleteRequest{
				CollectionName: s.collectionName,
			},
		}
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(nil, errors.New("mock error"))
		dr.metaCache = s.mockCache

		s.Error(dr.Init(context.Background()))
	})
	s.Run("fail to get collection id", func() {
		dr := DeleteRunner{
			req: &milvuspb.DeleteRequest{
				CollectionName: s.collectionName,
			},
		}
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).
			Return(int64(0), errors.New("mock get collectionID error"))

		dr.metaCache = s.mockCache
		s.Error(dr.Init(context.Background()))
	})

	s.Run("fail get collection info", func() {
		dr := DeleteRunner{req: &milvuspb.DeleteRequest{
			CollectionName: s.collectionName,
		}}
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).
			Return(s.collectionID, nil)
		s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Return(nil, errors.New("mock GetCollectionInfo err"))

		dr.metaCache = s.mockCache
		s.Error(dr.Init(context.Background()))
	})

	s.Run("create plan failed", func() {
		dr := DeleteRunner{
			req: &milvuspb.DeleteRequest{
				CollectionName: s.collectionName,
				Expr:           "????",
			},
		}
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).
			Return(s.collectionID, nil)
		s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(s.schema), nil)

		dr.metaCache = s.mockCache
		err := dr.Init(context.Background())
		s.ErrorIs(err, merr.ErrQueryPlan)
		s.ErrorIs(err, merr.ErrParameterInvalid)
		s.Equal(merr.InputError, merr.GetErrorType(err))
		s.Equal(int32(1100), merr.Status(err).GetCode())
		s.False(merr.Status(err).GetRetriable())
		s.Nil(dr.result)
	})
	s.Run("delete with always true expression failed", func() {
		alwaysTrueExpr := " "
		dr := DeleteRunner{
			req: &milvuspb.DeleteRequest{
				CollectionName: s.collectionName,
				Expr:           alwaysTrueExpr,
			},
		}
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(s.collectionID, nil)
		s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(s.schema), nil)

		dr.metaCache = s.mockCache
		s.Error(dr.Init(context.Background()))
	})

	s.Run("delete with bloom_match expression rejected", func() {
		// bloom_match takes a client pre-built blob as a {template} bytes param;
		// build a valid SBBF blob so the plan PARSES successfully and the delete
		// guard (not the arg validator) is what rejects it.
		builder, err := sbbf.NewBuilder(3, 0.001)
		s.Require().NoError(err)
		builder.AddInt64(1)
		builder.AddInt64(2)
		builder.AddInt64(3)
		blob := builder.Marshal()

		dr := DeleteRunner{
			req: &milvuspb.DeleteRequest{
				CollectionName: s.collectionName,
				Expr:           "membership_match(pk, {bf}, type=bloom)",
				ExprTemplateValues: map[string]*schemapb.TemplateValue{
					"bf": {Val: &schemapb.TemplateValue_BytesVal{BytesVal: blob}},
				},
			},
		}
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(s.collectionID, nil)
		s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(s.schema), nil)

		dr.metaCache = s.mockCache
		err = dr.Init(context.Background())
		s.Error(err)
		s.ErrorContains(err, "approximate bloom filter blob")
		s.ErrorContains(err, "cannot be used in delete expressions")
	})

	s.Run("delete with bloom_match under contradiction still rejected", func() {
		builder, err := sbbf.NewBuilder(3, 0.001)
		s.Require().NoError(err)
		builder.AddInt64(1)
		builder.AddInt64(2)
		builder.AddInt64(3)
		blob := builder.Marshal()

		for _, exprStr := range []string{
			"(pk > 10 && pk < 5) && membership_match(pk, {bf}, type=bloom)",
			"(1 == 2) && membership_match(pk, {bf}, type=bloom)",
			"(1 == 1) || membership_match(pk, {bf})",
			"not ((1 == 2) && membership_match(pk, {bf}))",
		} {
			dr := DeleteRunner{
				req: &milvuspb.DeleteRequest{
					CollectionName: s.collectionName,
					Expr:           exprStr,
					ExprTemplateValues: map[string]*schemapb.TemplateValue{
						"bf": {Val: &schemapb.TemplateValue_BytesVal{BytesVal: blob}},
					},
				},
			}
			s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil).Once()
			s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(s.collectionID, nil).Once()
			s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&collectionInfo{Schema: s.schema}, nil).Once()

			dr.metaCache = s.mockCache
			err = dr.Init(context.Background())
			s.Error(err, exprStr)
			s.ErrorContains(err, "approximate bloom filter blob", exprStr)
			s.ErrorContains(err, "cannot be used in delete expressions", exprStr)
		}
	})

	s.Run("delete with negated partition-key contradiction folds to always true and is rejected", func() {
		pkSchema := mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name: s.collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      common.StartOfUserFieldID,
					Name:         "pk",
					IsPrimaryKey: true,
					DataType:     schemapb.DataType_Int64,
				},
				{
					FieldID:        common.StartOfUserFieldID + 1,
					Name:           "key_field",
					IsPartitionKey: true,
					DataType:       schemapb.DataType_Int64,
				},
			},
		})
		dr := DeleteRunner{
			req: &milvuspb.DeleteRequest{
				CollectionName: s.collectionName,
				Expr:           "not (key_field == 10 && false)",
			},
		}
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil).Once()
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(s.collectionID, nil).Once()
		s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&collectionInfo{Schema: pkSchema}, nil).Once()

		dr.metaCache = s.mockCache
		err := dr.Init(context.Background())
		s.Error(err)
		s.ErrorContains(err, "delete plan can't be empty or always true")
	})

	s.Run("partition key mode but delete with partition name", func() {
		dr := DeleteRunner{req: &milvuspb.DeleteRequest{
			CollectionName: s.collectionName,
			PartitionName:  s.partitionName,
		}}
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).
			Return(s.collectionID, nil)
		s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(s.schema), nil)
		// The schema enabled partitionKey

		dr.metaCache = s.mockCache
		s.Error(dr.Init(context.Background()))
	})

	s.Run("invalid partition name", func() {
		dr := DeleteRunner{
			req: &milvuspb.DeleteRequest{
				CollectionName: s.collectionName,
				PartitionName:  "???",
				Expr:           "non_pk in [1, 2, 3]",
			},
		}
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(s.collectionID, nil)
		// Schema without PartitionKey
		schema := &schemapb.CollectionSchema{
			Name: s.collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      common.StartOfUserFieldID,
					Name:         "pk",
					IsPrimaryKey: true,
					DataType:     schemapb.DataType_Int64,
				},
				{
					FieldID:        common.StartOfUserFieldID + 1,
					Name:           "non_pk",
					DataType:       schemapb.DataType_Int64,
					IsPartitionKey: false,
				},
			},
		}
		s.schema = mustNewSchemaInfo(schema)
		s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(s.schema), nil)

		dr.metaCache = s.mockCache
		s.Error(dr.Init(context.Background()))
	})

	s.Run("get partition id failed", func() {
		dr := DeleteRunner{
			req: &milvuspb.DeleteRequest{
				CollectionName: s.collectionName,
				PartitionName:  s.partitionName,
				Expr:           "non_pk in [1, 2, 3]",
			},
		}
		// Schema without PartitionKey
		schema := &schemapb.CollectionSchema{
			Name: s.collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      common.StartOfUserFieldID,
					Name:         "pk",
					IsPrimaryKey: true,
					DataType:     schemapb.DataType_Int64,
				},
				{
					FieldID:        common.StartOfUserFieldID + 1,
					Name:           "non_pk",
					DataType:       schemapb.DataType_Int64,
					IsPartitionKey: false,
				},
			},
		}
		s.schema = mustNewSchemaInfo(schema)
		s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
		s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(s.collectionID, nil)
		s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(s.schema), nil)
		s.mockCache.EXPECT().GetPartitionID(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Return(int64(0), errors.New("mock GetPartitionID err"))
		dr.metaCache = s.mockCache
		s.Error(dr.Init(context.Background()))
	})
}

func TestDeleteRunner_Run(t *testing.T) {
	streaming.SetupNoopWALForTest()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	collectionName := "test_delete"
	collectionID := int64(111)
	partitionName := "default"
	partitionID := int64(222)
	channels := []string{"test_channel"}
	dbName := "test_1"
	tsoAllocator := &mockTsoAllocator{}
	idAllocator := &mockIDAllocatorInterface{}

	queue, err := scheduler.NewTaskScheduler(ctx, tsoAllocator)
	assert.NoError(t, err)
	queue.Start()
	defer queue.Close()

	collSchema := &schemapb.CollectionSchema{
		Name:        collectionName,
		Description: "",
		AutoID:      false,
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      common.StartOfUserFieldID,
				Name:         "pk",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
			},
			{
				FieldID:      common.StartOfUserFieldID + 1,
				Name:         "non_pk",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_Int64,
			},
		},
	}
	schema := mustNewSchemaInfo(collSchema)

	metaCache := NewMockCache(t)

	t.Run("simple delete meters keys only on success", func(t *testing.T) {
		expr := "pk in [1,2,3]"
		plan, err := planparserv2.CreateRetrievePlan(schema.SchemaHelper, expr, nil)
		require.NoError(t, err)

		dr := DeleteRunner{
			metaCache:       metaCache,
			schema:          schema,
			collectionID:    collectionID,
			partitionIDs:    []int64{partitionID},
			vChannels:       channels,
			tsoAllocatorIns: tsoAllocator,
			idAllocator:     idAllocator,
			queue:           queue.DmQueue,
			result: &milvuspb.MutationResult{
				Status: merr.Success(),
				IDs: &schemapb.IDs{
					IdField: nil,
				},
			},
			req: &milvuspb.DeleteRequest{
				CollectionName: collectionName,
				PartitionName:  partitionName,
				DbName:         dbName,
				Expr:           expr,
			},
			plan: plan,
		}
		dr.EnableWriteUsage()
		streaming.ExpectErrorOnce(errors.New("mock error"))
		assert.Error(t, dr.Run(context.Background()))
		assert.Equal(t, int64(0), dr.result.DeleteCnt)
		require.Zero(t, dr.WriteBytes())
		require.NoError(t, dr.Run(context.Background()))
		require.EqualValues(t, 24, dr.WriteBytes())
		readBytes, present := dr.QueryReadBytes()
		require.False(t, present)
		require.Zero(t, readBytes)
	})

	t.Run("complex delete query rpc failed", func(t *testing.T) {
		expr := "pk < 3"
		plan, err := planparserv2.CreateRetrievePlan(schema.SchemaHelper, expr, nil)
		require.NoError(t, err)

		dr := DeleteRunner{
			node:            &mockUpsertNode{},
			idAllocator:     idAllocator,
			tsoAllocatorIns: tsoAllocator,
			metaCache:       metaCache,
			queue:           queue.DmQueue,
			schema:          schema,
			collectionID:    collectionID,
			partitionIDs:    []int64{partitionID},
			vChannels:       channels,
			result: &milvuspb.MutationResult{
				Status: merr.Success(),
				IDs:    &schemapb.IDs{},
			},
			req: &milvuspb.DeleteRequest{
				CollectionName: collectionName,
				PartitionName:  partitionName,
				DbName:         dbName,
				Expr:           expr,
			},
			plan: plan,
		}
		dr.viewQueryClient = &testViewQueryClient{query: func(_ context.Context, req *queryclient.LegacyQueryRequest) (*queryclient.LegacyQueryResult, error) {
			return nil, merr.ErrServiceInternal
		}}
		assert.Error(t, dr.Run(context.Background()))
		assert.Equal(t, int64(0), dr.result.DeleteCnt)
	})

	t.Run("complex delete budgets and marshals before shard fanout", func(t *testing.T) {
		blob, err := roaringfilter.Build([]int64{1, 2, 3})
		require.NoError(t, err)
		plan, err := planparserv2.CreateRetrievePlan(
			schema.SchemaHelper,
			"membership_match(pk, {rb}, type=roaring)",
			map[string]*schemapb.TemplateValue{
				"rb": {Val: &schemapb.TemplateValue_BytesVal{BytesVal: blob}},
			})
		require.NoError(t, err)

		pt := paramtable.Get()
		pt.Save(pt.ProxyCfg.MaxMembershipFilterPlanSize.Key, "1")
		defer pt.Reset(pt.ProxyCfg.MaxMembershipFilterPlanSize.Key)
		dr := DeleteRunner{
			node:            &mockUpsertNode{},
			viewQueryClient: &testViewQueryClient{},
			schema:          schema,
			plan:            plan,
			collectionID:    collectionID,
			req: &milvuspb.DeleteRequest{
				CollectionName: collectionName,
				DbName:         dbName,
			},
		}
		err = dr.complexDelete(ctx)
		require.ErrorIs(t, err, merr.ErrParameterTooLarge)
		require.Equal(t, merr.InputError, merr.GetErrorType(err))
		require.Equal(t, int32(1102), merr.Status(err).GetCode())
		require.False(t, merr.Status(err).GetRetriable())
		require.NotEmpty(t, plan.GetOutputFieldIds(),
			"output fields must be finalized before the one-time marshal")
	})

	t.Run("complex delete query failed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		expr := "pk < 3"
		plan, err := planparserv2.CreateRetrievePlan(schema.SchemaHelper, expr, nil)
		require.NoError(t, err)

		dr := DeleteRunner{
			node:            &mockUpsertNode{},
			queue:           queue.DmQueue,
			metaCache:       metaCache,
			schema:          schema,
			collectionID:    collectionID,
			partitionIDs:    []int64{partitionID},
			vChannels:       channels,
			tsoAllocatorIns: tsoAllocator,
			idAllocator:     idAllocator,
			result: &milvuspb.MutationResult{
				Status: merr.Success(),
				IDs: &schemapb.IDs{
					IdField: nil,
				},
			},
			req: &milvuspb.DeleteRequest{
				CollectionName: collectionName,
				PartitionName:  partitionName,
				DbName:         dbName,
				Expr:           expr,
			},
			plan: plan,
		}

		dr.viewQueryClient = &testViewQueryClient{query: func(_ context.Context, req *queryclient.LegacyQueryRequest) (*queryclient.LegacyQueryResult, error) {
			return &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{{HasMoreResult: true}}}, nil
		}}

		assert.Error(t, dr.Run(ctx))
	})

	t.Run("complex delete rate limit check failed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		expr := "pk < 3"
		plan, err := planparserv2.CreateRetrievePlan(schema.SchemaHelper, expr, nil)
		require.NoError(t, err)

		dr := DeleteRunner{
			node:            &mockUpsertNode{},
			queue:           queue.DmQueue,
			metaCache:       metaCache,
			schema:          schema,
			collectionID:    collectionID,
			partitionIDs:    []int64{partitionID},
			vChannels:       channels,
			idAllocator:     idAllocator,
			tsoAllocatorIns: tsoAllocator,
			limiter:         &limiterMock{},
			result: &milvuspb.MutationResult{
				Status: merr.Success(),
				IDs: &schemapb.IDs{
					IdField: nil,
				},
			},
			req: &milvuspb.DeleteRequest{
				CollectionName: collectionName,
				PartitionName:  partitionName,
				DbName:         dbName,
				Expr:           expr,
			},
			plan: plan,
		}
		dr.viewQueryClient = &testViewQueryClient{query: func(_ context.Context, req *queryclient.LegacyQueryRequest) (*queryclient.LegacyQueryResult, error) {
			return &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{{Ids: partialUpdateCASIDs([]int64{0, 1, 2})}}}, nil
		}}

		assert.Error(t, dr.Run(ctx))
		assert.Equal(t, int64(0), dr.result.DeleteCnt)
	})

	t.Run("complex delete produce failed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		expr := "pk < 3"
		plan, err := planparserv2.CreateRetrievePlan(schema.SchemaHelper, expr, nil)
		require.NoError(t, err)

		dr := DeleteRunner{
			node:            &mockUpsertNode{},
			queue:           queue.DmQueue,
			metaCache:       metaCache,
			schema:          schema,
			collectionID:    collectionID,
			partitionIDs:    []int64{partitionID},
			vChannels:       channels,
			idAllocator:     idAllocator,
			tsoAllocatorIns: tsoAllocator,
			result: &milvuspb.MutationResult{
				Status: merr.Success(),
				IDs: &schemapb.IDs{
					IdField: nil,
				},
			},
			req: &milvuspb.DeleteRequest{
				CollectionName: collectionName,
				PartitionName:  partitionName,
				DbName:         dbName,
				Expr:           expr,
			},
			plan: plan,
		}
		dr.viewQueryClient = &testViewQueryClient{query: func(_ context.Context, req *queryclient.LegacyQueryRequest) (*queryclient.LegacyQueryResult, error) {
			return &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{{Ids: partialUpdateCASIDs([]int64{0, 1, 2})}}}, nil
		}}

		streaming.ExpectErrorOnce(errors.New("mock error"))
		assert.Error(t, dr.Run(ctx))
		assert.Equal(t, int64(0), dr.result.DeleteCnt)
	})

	t.Run("complex delete meters only the completed stream", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		expr := "pk < 3"
		plan, err := planparserv2.CreateRetrievePlan(schema.SchemaHelper, expr, nil)
		require.NoError(t, err)

		dr := DeleteRunner{
			node:            &mockUpsertNode{},
			queue:           queue.DmQueue,
			metaCache:       metaCache,
			schema:          schema,
			collectionID:    collectionID,
			partitionIDs:    []int64{partitionID},
			vChannels:       channels,
			idAllocator:     idAllocator,
			tsoAllocatorIns: tsoAllocator,
			result: &milvuspb.MutationResult{
				Status: merr.Success(),
				IDs: &schemapb.IDs{
					IdField: nil,
				},
			},
			req: &milvuspb.DeleteRequest{
				CollectionName: collectionName,
				PartitionName:  partitionName,
				DbName:         dbName,
				Expr:           expr,
			},
			plan: plan,
		}
		dr.EnableWriteUsage()
		dr.viewQueryClient = &testViewQueryClient{query: func(_ context.Context, req *queryclient.LegacyQueryRequest) (*queryclient.LegacyQueryResult, error) {
			return &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{{Ids: partialUpdateCASIDs([]int64{0, 1, 2})}}}, nil
		}}
		require.NoError(t, dr.Run(ctx))
		assert.Equal(t, int64(3), dr.result.DeleteCnt)
		require.EqualValues(t, 24, dr.WriteBytes())
		readBytes, present := dr.QueryReadBytes()
		require.False(t, present)
		require.Zero(t, readBytes)
	})

	schema.Fields[1].IsPartitionKey = true
	partitionMaps := make(map[string]int64)
	partitionMaps["test_0"] = 1
	partitionMaps["test_1"] = 2
	partitionMaps["test_2"] = 3

	t.Run("complex delete with partitionKey mode success", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		mockCache := NewMockCache(t)
		mockCache.EXPECT().GetCollectionID(mock.Anything, dbName, collectionName).Return(collectionID, nil).Maybe()
		expr := "non_pk in [2, 3]"
		plan, err := planparserv2.CreateRetrievePlan(schema.SchemaHelper, expr, nil)
		require.NoError(t, err)

		dr := DeleteRunner{
			node:            &mockUpsertNode{},
			metaCache:       mockCache,
			queue:           queue.DmQueue,
			schema:          schema,
			collectionID:    collectionID,
			partitionIDs:    []int64{common.AllPartitionsID},
			vChannels:       channels,
			idAllocator:     idAllocator,
			tsoAllocatorIns: tsoAllocator,
			result: &milvuspb.MutationResult{
				Status: merr.Success(),
				IDs: &schemapb.IDs{
					IdField: nil,
				},
			},
			req: &milvuspb.DeleteRequest{
				CollectionName: collectionName,
				DbName:         dbName,
				Expr:           expr,
			},
			plan: plan,
		}
		dr.viewQueryClient = &testViewQueryClient{query: func(_ context.Context, req *queryclient.LegacyQueryRequest) (*queryclient.LegacyQueryResult, error) {
			require.NotEmpty(t, req.Req.GetPartitionIDs())
			return &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{{Ids: partialUpdateCASIDs([]int64{0, 1, 2})}}}, nil
		}}

		assert.NoError(t, dr.Run(ctx))
		assert.Equal(t, int64(3), dr.result.DeleteCnt)
	})
}

func (s *DeleteRunnerSuite) TestPredicateOptimizationPlanParity() {
	params := paramtable.Get()
	item := &params.ProxyCfg.EnablePredicateOptimization
	previous := item.GetValue()
	defer params.Save(item.Key, previous)
	var legacy *planpb.PlanNode
	var partitions []int64
	for _, enabled := range []string{"false", "true"} {
		s.Run(enabled, func() {
			s.Require().NoError(params.Save(item.Key, enabled))
			s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
			s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(s.collectionID, nil)
			s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(s.schema), nil)
			s.mockCache.EXPECT().GetPartitionsIndex(mock.Anything, mock.Anything, mock.Anything).Return([]string{"part1", "part2"}, nil)
			s.mockCache.EXPECT().GetPartitions(mock.Anything, mock.Anything, mock.Anything).Return(map[string]int64{"part1": 100, "part2": 101}, nil)
			calls := 0
			var run func(*planpb.Expr, *typeutil.SchemaHelper, func(*planpb.Expr) error) (*planpb.Expr, error)
			patch := mockey.Mock(orchestration.Optimize).Origin(&run).To(func(source *planpb.Expr, schema *typeutil.SchemaHelper, validate func(*planpb.Expr) error) (*planpb.Expr, error) {
				calls++
				result, err := run(source, schema, validate)
				s.Require().NoError(err, "bound templates are supported by the optimizer")
				s.NotNil(result)
				return result, err
			}).Build()
			defer patch.UnPatch()
			dr := DeleteRunner{req: &milvuspb.DeleteRequest{CollectionName: s.collectionName, Expr: "pk in [1, 2] and non_pk == {tenant}", ExprTemplateValues: map[string]*schemapb.TemplateValue{"tenant": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 7}}}}}
			dr.metaCache = s.mockCache
			s.Require().NoError(dr.Init(context.Background()))
			if enabled == "false" {
				s.Zero(calls)
				// Compare the complete bound-template plan, including provenance.
				legacy = proto.Clone(dr.plan).(*planpb.PlanNode)
				partitions = append([]int64(nil), dr.partitionIDs...)
				s.Require().Len(partitions, 1)
			} else {
				s.Equal(1, calls)
				// Export consumes IsTemplate; compare every other field, including names.
				s.Empty(cmp.Diff(legacy, dr.plan, protocmp.Transform(), protocmp.IgnoreFields(&planpb.Expr{}, "is_template")))
				s.Equal(partitions, dr.partitionIDs)
			}
		})
	}
}

func TestSimpleDeleteRepeatedPrimaryKeys(t *testing.T) {
	previousWAL := streaming.WAL()
	t.Cleanup(func() { streaming.SetWALForTest(previousWAL) })
	queue, err := scheduler.NewTaskScheduler(t.Context(), &mockTsoAllocator{})
	require.NoError(t, err)
	require.NoError(t, queue.Start())
	defer queue.Close()

	for _, tc := range []struct {
		kind schemapb.DataType
		expr string
	}{
		{schemapb.DataType_Int64, "pk in [3, 1, 3]"},
		{schemapb.DataType_VarChar, `pk in ["b", "a", "b"]`},
	} {
		for _, enabled := range []string{"false", "true"} {
			t.Run(tc.kind.String()+"/optimize="+enabled, func(t *testing.T) {
				flag := &paramtable.Get().ProxyCfg.EnablePredicateOptimization
				old := flag.SwapTempValue(enabled)
				t.Cleanup(func() { flag.SwapTempValue(old) })
				schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
					Name: "delete_repeated_keys",
					Fields: []*schemapb.FieldSchema{
						{FieldID: 100, Name: "pk", DataType: tc.kind, IsPrimaryKey: true},
					},
				})
				cache := NewMockCache(t)
				cache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{}, nil)
				cache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(111), nil)
				cache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(schema), nil)

				// Capture the actual packed message at the WAL boundary. The runner
				// waits for the scheduled task before publishing the delete count.
				var packed message.MutableMessage
				wal := mock_streaming.NewMockWALAccesser(t)
				streaming.SetWALForTest(wal)
				wal.EXPECT().AppendMessages(mock.Anything, mock.Anything).RunAndReturn(
					func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
						packed = msgs[0]
						responses := streamingtypes.NewAppendResponseN(1)
						responses.FillResponseAtIdx(streamingtypes.AppendResponse{AppendResult: &streamingtypes.AppendResult{TimeTick: 100}}, 0)
						return responses
					}).Once()
				dr := &DeleteRunner{
					req:       &milvuspb.DeleteRequest{CollectionName: schema.Name, Expr: tc.expr},
					metaCache: cache, queue: queue.DmQueue, idAllocator: allocator.NewLocalAllocator(100, 200),
				}
				require.NoError(t, dr.Init(t.Context()))
				require.True(t, isSimpleDeletePlan(dr.plan))
				require.NoError(t, dr.Run(t.Context()))
				require.Equal(t, int64(2), dr.Result().GetDeleteCnt())
				require.NotNil(t, packed)
				deletion := message.MustAsMutableDeleteMessageV1(packed)
				body, err := deletion.Body(t.Context())
				require.NoError(t, err)
				require.Equal(t, uint64(2), deletion.Header().Rows)
				require.Equal(t, int64(2), body.GetNumRows())
				if tc.kind == schemapb.DataType_Int64 {
					require.ElementsMatch(t, []int64{1, 3}, body.GetPrimaryKeys().GetIntId().GetData())
				} else {
					require.ElementsMatch(t, []string{"a", "b"}, body.GetPrimaryKeys().GetStrId().GetData())
				}
			})
		}
	}
}

// Exercises Init's post-rewrite guards and Run's dispatch without issuing mutations.
func TestPredicateOptimizationDeleteRoutingAndSafety(t *testing.T) {
	params := paramtable.Get()
	// Isolate this pipeline: the legacy rewriter can also fold the tautology.
	previousLegacy := params.CommonCfg.EnabledOptimizeExpr.SwapTempValue("false")
	t.Cleanup(func() { params.CommonCfg.EnabledOptimizeExpr.SwapTempValue(previousLegacy) })
	item := &params.ProxyCfg.EnablePredicateOptimization
	previous := item.GetValue()
	defer params.Save(item.Key, previous)
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "delete_predicate_routes",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "non_pk", DataType: schemapb.DataType_Int64},
		},
	})
	builder, err := sbbf.NewBuilder(3, 0.001)
	require.NoError(t, err)
	builder.AddInt64(1)
	bloom := builder.Marshal()
	roaring, err := roaringfilter.Build([]int64{1, 2, 3})
	require.NoError(t, err)
	// Delete binding normally rejects Bloom before Init sees a plan. Inject a
	// materialized retrieve plan to exercise the runner's independent guard.
	for _, tc := range []struct{ name, expr string }{
		{"direct", "membership_match(pk, {filter}, type=bloom)"},
		{"nested", "pk == 1 and membership_match(pk, {filter}, type=bloom)"},
	} {
		t.Run("materialized Bloom/"+tc.name, func(t *testing.T) {
			bindings := map[string]*schemapb.TemplateValue{"filter": {Val: &schemapb.TemplateValue_BytesVal{BytesVal: bloom}}}
			plan, err := planparserv2.CreateRetrievePlan(schema.SchemaHelper, tc.expr, bindings)
			require.NoError(t, err)
			predicate := plan.GetQuery().GetPredicates()
			if tc.name == "nested" {
				require.Equal(t, planpb.BinaryExpr_LogicalAnd, predicate.GetBinaryExpr().GetOp())
				predicate = predicate.GetBinaryExpr().GetRight()
			}
			require.Equal(t, bloom, predicate.GetBloomFilterExpr().GetFilterBlob())

			parse := mockey.Mock(planparserv2.CreateRetrievePlanArgs).Return(plan, nil).Build()
			defer parse.UnPatch()
			cache := NewMockCache(t)
			cache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
			cache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(111), nil)
			cache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(schema), nil)
			dr := &DeleteRunner{metaCache: cache, req: &milvuspb.DeleteRequest{CollectionName: schema.Name, Expr: tc.expr, ExprTemplateValues: bindings}}
			err = dr.Init(context.Background())
			require.Same(t, plan, dr.plan, "rejection must occur after plan creation")
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "approximate bloom filter blob")
			require.Nil(t, dr.result, "rejection must precede execution setup")
		})
	}
	for _, tc := range []struct {
		name, expr       string
		blob             []byte
		ids              []int64
		reject           string
		becomesTrue      bool
		skipOptimization bool
	}{
		{name: "pk equality", expr: "pk == 1", ids: []int64{1}},
		{name: "pk set", expr: "pk in [1, 2, 3]", ids: []int64{1, 2, 3}},
		{name: "general predicate", expr: "non_pk > 7"},
		{name: "opaque arithmetic", expr: "pk + 1 < 20"},
		{name: "empty", expr: " ", reject: "empty or always true", skipOptimization: true},
		{name: "literal true", expr: "true", reject: "empty or always true"},
		{name: "tautology", expr: "not (pk == 1 and pk == 2)", becomesTrue: true},
		{name: "approximate membership", expr: "membership_match(pk, {filter}, type=bloom)", blob: bloom, reject: "approximate bloom filter blob", skipOptimization: true},
		{name: "nested approximate membership", expr: "pk == 1 and membership_match(pk, {filter}, type=bloom)", blob: bloom, reject: "approximate bloom filter blob", skipOptimization: true},
		{name: "exact membership", expr: "membership_match(pk, {filter}, type=roaring)", blob: roaring},
	} {
		var original *planpb.Expr
		for _, enabled := range []string{"false", "true"} {
			t.Run(tc.name+"/"+enabled, func(t *testing.T) {
				require.NoError(t, params.Save(item.Key, enabled))
				cache := NewMockCache(t)
				cache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
				cache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(111), nil)
				cache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(schema), nil)
				dr := &DeleteRunner{metaCache: cache, req: &milvuspb.DeleteRequest{CollectionName: schema.Name, Expr: tc.expr}}
				if tc.blob != nil {
					dr.req.ExprTemplateValues = map[string]*schemapb.TemplateValue{"filter": {Val: &schemapb.TemplateValue_BytesVal{BytesVal: tc.blob}}}
				}
				calls := 0
				var run func(*planpb.Expr, *typeutil.SchemaHelper, func(*planpb.Expr) error) (*planpb.Expr, error)
				observer := mockey.Mock(orchestration.Optimize).Origin(&run).To(func(source *planpb.Expr, helper *typeutil.SchemaHelper, validate func(*planpb.Expr) error) (*planpb.Expr, error) {
					calls++
					result, err := run(source, helper, validate)
					require.NoError(t, err)
					require.NotNil(t, result)
					if tc.becomesTrue {
						require.Nil(t, source.GetAlwaysTrueExpr())
						require.NotNil(t, result.GetAlwaysTrueExpr())
					}
					return result, err
				}).Build()
				defer observer.UnPatch()
				err := dr.Init(context.Background())
				// Empty filters bypass optimization; unsafe Bloom filters fail during binding.
				if enabled == "true" && !tc.skipOptimization {
					require.Equal(t, 1, calls)
				} else {
					require.Zero(t, calls)
				}
				rejection := tc.reject
				if tc.becomesTrue && enabled == "true" {
					rejection = "empty or always true"
				}
				if rejection != "" {
					require.ErrorContains(t, err, rejection)
					require.Nil(t, dr.result, "rejection must precede execution setup")
					return
				}
				require.NoError(t, err)
				if enabled == "false" {
					original = proto.Clone(dr.plan.GetQuery().GetPredicates()).(*planpb.Expr)
				}
				route := ""
				simple := mockey.Mock((*DeleteRunner).simpleDelete).To(func(got *DeleteRunner, _ context.Context, ids *schemapb.IDs, n int64) error {
					route = "simple"
					require.Same(t, dr, got)
					require.Equal(t, tc.ids, ids.GetIntId().GetData())
					require.Equal(t, int64(len(tc.ids)), n)
					return nil
				}).Build()
				defer simple.UnPatch()
				complex := mockey.Mock((*DeleteRunner).complexDelete).To(func(got *DeleteRunner, _ context.Context) error {
					route = "query"
					require.Same(t, dr, got)
					require.True(t, proto.Equal(original, got.plan.GetQuery().GetPredicates()), "query-assisted routing must preserve this fixture predicate")
					return nil
				}).Build()
				defer complex.UnPatch()
				require.NoError(t, dr.Run(context.Background()))
				if tc.ids != nil {
					require.Equal(t, "simple", route)
				} else {
					require.Equal(t, "query", route)
				}
			})
		}
	}
}

func (s *DeleteRunnerSuite) TestPredicateOptimizationFailureRetention() {
	params := paramtable.Get()
	item := &params.ProxyCfg.EnablePredicateOptimization
	previous := item.GetValue()
	s.Require().NoError(params.Save(item.Key, "true"))
	defer params.Save(item.Key, previous)
	for _, source := range []string{"pk in [1, 2]", "non_pk > 7"} {
		for _, fault := range []string{"error", "nil candidate"} {
			s.Run(fault+"/"+source, func() {
				r := s.Require()
				schema := proto.Clone(s.schema.CollectionSchema).(*schemapb.CollectionSchema)
				schema.Fields[1].IsPartitionKey = false
				s.schema = mustNewSchemaInfo(schema)
				s.mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 0}, nil)
				s.mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(s.collectionID, nil)
				s.mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(deleteCollectionInfo(s.schema), nil)
				var original *planpb.Expr
				attempts := 0
				observer := mockey.Mock(orchestration.Optimize).To(func(source *planpb.Expr, _ *typeutil.SchemaHelper, _ func(*planpb.Expr) error) (*planpb.Expr, error) {
					attempts++
					original = source
					if fault == "error" {
						return nil, merr.ErrServiceUnavailable
					}
					return nil, nil
				}).Build()
				defer observer.UnPatch()
				dr := &DeleteRunner{metaCache: s.mockCache, req: &milvuspb.DeleteRequest{CollectionName: s.collectionName, Expr: source}}
				err := dr.Init(context.Background())
				r.Equal(1, attempts)
				r.NoError(err)
				r.Same(original, dr.plan.GetQuery().GetPredicates())
				calls := 0
				simple := mockey.Mock((*DeleteRunner).simpleDelete).To(func(_ *DeleteRunner, _ context.Context, ids *schemapb.IDs, n int64) error {
					calls++
					r.Equal("pk in [1, 2]", source)
					r.Equal([]int64{1, 2}, ids.GetIntId().GetData())
					r.Equal(int64(2), n)
					return nil
				}).Build()
				defer simple.UnPatch()
				complex := mockey.Mock((*DeleteRunner).complexDelete).To(func(got *DeleteRunner, _ context.Context) error {
					calls++
					r.Equal("non_pk > 7", source)
					r.Same(original, got.plan.GetQuery().GetPredicates())
					return nil
				}).Build()
				defer complex.UnPatch()
				r.NoError(dr.Run(context.Background()))
				r.Equal(1, calls)
			})
		}
	}
}
