package shard

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/mock_wal"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/policy"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/stats"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/utils"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func allocWALSchemaForTest(t *testing.T, collectionID int64, vchannel string, schemaVersion int32) {
	t.Helper()
	key := WALFunctionRunnerKey(vchannel)
	assert.NoError(t, function.GetManager().Alloc(collectionID, key, &schemapb.CollectionSchema{Version: schemaVersion}))
	t.Cleanup(func() {
		function.GetManager().Release(collectionID, key)
	})
}

func TestMaterializeFunctionFieldsSkipsOmittedVersionWithoutFunctions(t *testing.T) {
	collectionID := int64(99000)
	vchannel := "v1"
	allocWALSchemaForTest(t, collectionID, vchannel, 1)
	shardManager := mock_shards.NewMockShardManager(t)
	impl := &shardInterceptor{
		shardManager: shardManager,
	}
	validMsg := message.NewInsertMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.InsertMessageHeader{CollectionId: collectionID}).
		WithBody(&msgpb.InsertRequest{}).
		MustBuildMutable()
	msg := message.WithTestMessageBody(validMsg, []byte("invalid insert body"))

	insertMsg := message.MustAsMutableInsertMessageV1(msg)
	err := impl.materializeFunctionFields(context.Background(), insertMsg, collectionID, function.LatestFunctionRunnerVersion)
	assert.NoError(t, err)
}

func TestShardInterceptorPassesOmittedSchemaVersionToChecker(t *testing.T) {
	b := NewInterceptorBuilder()
	shardManager := mock_shards.NewMockShardManager(t)
	shardManager.EXPECT().Logger().Return(mlog.With()).Maybe()
	i := b.Build(&interceptors.InterceptorBuildParam{
		ShardManager: shardManager,
	})
	defer i.Close()

	msg := message.NewInsertMessageBuilderV1().
		WithVChannel("v1").
		WithHeader(&messagespb.InsertMessageHeader{
			CollectionId: 1,
			Partitions: []*messagespb.PartitionSegmentAssignment{
				{
					PartitionId: 1,
					Rows:        1,
					BinarySize:  100,
				},
			},
		}).
		WithBody(&msgpb.InsertRequest{}).
		MustBuildMutable().WithTimeTick(1)

	insertHdrMatcher := mock.MatchedBy(func(h *message.InsertMessageHeader) bool {
		return h != nil && h.GetCollectionId() == int64(1) && h.SchemaVersion == nil
	})
	shardManager.EXPECT().CheckIfCollectionSchemaVersionMatch(insertHdrMatcher).Return(int32(5), shards.ErrCollectionSchemaVersionNotMatch)

	msgID, err := i.DoAppend(context.Background(), msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return rmq.NewRmqID(1), nil
	})
	assert.Error(t, err)
	assert.Nil(t, msgID)
}

func TestShardInterceptorReportsExplicitZeroSchemaVersionInMismatchError(t *testing.T) {
	b := NewInterceptorBuilder()
	shardManager := mock_shards.NewMockShardManager(t)
	shardManager.EXPECT().Logger().Return(mlog.With()).Maybe()
	i := b.Build(&interceptors.InterceptorBuildParam{
		ShardManager: shardManager,
	})
	defer i.Close()

	zero := proto.Int32(0)
	msg := message.NewInsertMessageBuilderV1().
		WithVChannel("v1").
		WithHeader(&messagespb.InsertMessageHeader{
			CollectionId: 1,
			Partitions: []*messagespb.PartitionSegmentAssignment{
				{
					PartitionId: 1,
					Rows:        1,
					BinarySize:  100,
				},
			},
			SchemaVersion: zero,
		}).
		WithBody(&msgpb.InsertRequest{}).
		MustBuildMutable().WithTimeTick(1)

	insertHdrMatcher := mock.MatchedBy(func(h *message.InsertMessageHeader) bool {
		return h != nil && h.GetCollectionId() == int64(1) && h.SchemaVersion != nil && h.GetSchemaVersion() == 0
	})
	shardManager.EXPECT().CheckIfCollectionSchemaVersionMatch(insertHdrMatcher).Return(int32(5), shards.ErrCollectionSchemaVersionNotMatch)

	msgID, err := i.DoAppend(context.Background(), msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return rmq.NewRmqID(1), nil
	})
	assert.Error(t, err)
	assert.ErrorContains(t, err, "input schema version: 0")
	assert.Nil(t, msgID)
}

func TestShardInterceptorUpdateFunctionRunnersRetainsSchemaWhenFunctionsDropped(t *testing.T) {
	collectionID := int64(99001)
	vchannel := "by-dev-rootcoord-dml_0_99001v0"
	schema := &schemapb.CollectionSchema{
		Name:    "test",
		Version: 1,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:  101,
				Name:     "text",
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "256"},
				},
			},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:           "bm25",
				Type:           schemapb.FunctionType_BM25,
				InputFieldIds:  []int64{101},
				OutputFieldIds: []int64{102},
			},
		},
	}
	assert.NoError(t, function.GetManager().Alloc(collectionID, WALFunctionRunnerKey(vchannel), schema))
	defer function.GetManager().Release(collectionID, WALFunctionRunnerKey(vchannel))

	ok, err := function.GetManager().RunWithAnalyzer(context.Background(), collectionID, WALFunctionRunnerKey(vchannel), 101, func(function.Analyzer) error {
		return nil
	})
	assert.NoError(t, err)
	assert.True(t, ok)

	shardManager := mock_shards.NewMockShardManager(t)
	shardManager.EXPECT().Logger().Return(mlog.With()).Maybe()
	impl := &shardInterceptor{shardManager: shardManager}

	noFunctionSchema := proto.Clone(schema).(*schemapb.CollectionSchema)
	noFunctionSchema.Version = 2
	noFunctionSchema.Functions = nil
	impl.updateFunctionRunners(collectionID, vchannel, noFunctionSchema)

	ok, err = function.GetManager().RunWithAnalyzer(context.Background(), collectionID, WALFunctionRunnerKey(vchannel), 101, func(function.Analyzer) error {
		return nil
	})
	assert.NoError(t, err)
	assert.False(t, ok)

	invalidSchema := proto.Clone(schema).(*schemapb.CollectionSchema)
	invalidSchema.Version = 3
	invalidSchema.Functions[0].OutputFieldIds = []int64{999}
	assert.NotPanics(t, func() {
		impl.updateFunctionRunners(collectionID, vchannel, invalidSchema)
	})
	assert.NotPanics(t, func() {
		impl.allocFunctionRunners(collectionID+1, vchannel+"-alloc", invalidSchema)
	})
}

type schemaTrackingFunctionRunnerManager struct {
	function.FunctionRunnerManager
	allocated *schemapb.CollectionSchema
	updated   *schemapb.CollectionSchema
}

func (m *schemaTrackingFunctionRunnerManager) Alloc(collectionID int64, key string, schema *schemapb.CollectionSchema) error {
	m.allocated = schema
	return m.FunctionRunnerManager.Alloc(collectionID, key, schema)
}

func (m *schemaTrackingFunctionRunnerManager) Update(collectionID int64, key string, schema *schemapb.CollectionSchema) error {
	m.updated = schema
	return m.FunctionRunnerManager.Update(collectionID, key, schema)
}

func TestShardInterceptorSharesWriteSchemaWithFunctionRunners(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(t)
	manager := &schemaTrackingFunctionRunnerManager{FunctionRunnerManager: function.NewFunctionRunnerManager()}
	defer manager.Close()
	getManager := mockey.Mock(function.GetManager).Return(manager).Build()
	defer getManager.UnPatch()
	schema := &schemapb.CollectionSchema{
		Version: 1,
		Fields:  []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
	}
	view := vchannel.NewVChannelViewFromMeta(&streamingpb.VChannelMeta{
		Vchannel: "p0_1v0", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, CheckpointTimeTick: 1,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			CollectionId: 1,
			Schemas: []*streamingpb.CollectionSchemaOfVChannel{{
				Schema: schema, State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL, CheckpointTimeTick: 1,
			}},
		},
	})
	state, ok := view.WritePathRecoveryState()
	require.True(t, ok)
	shardManager := shards.RecoverShardManager(&shards.ShardManagerRecoverParam{
		ChannelInfo: types.PChannelInfo{Name: "test_schema_sharing", Term: 1},
		WAL:         syncutil.NewFuture[wal.WAL](),
		InitialRecoverSnapshot: &recovery.RecoverySnapshot{
			Checkpoint: &recovery.WALCheckpoint{TimeTick: 1},
			WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{
				VChannels: map[string]moduleapi.VChannelWritePathRecoveryState{
					"p0_1v0": state,
				},
			},
		},
	})
	defer shardManager.Close()
	interceptor := NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{ShardManager: shardManager})
	defer interceptor.Close()
	_, recoverySchema := view.GetSchema(0)
	require.Same(t, recoverySchema, manager.allocated, "WAL registration must share recovery's schema")
	require.Same(t, shardManager.GetCollectionSchemaSnapshot(1), manager.allocated)

	for _, test := range []struct {
		name         string
		collectionID int64
		vchannel     string
		restore      bool
	}{
		{name: "create", collectionID: 2, vchannel: "p0_2v0"},
		{name: "restore", collectionID: 3, vchannel: "p0_3v0", restore: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			manager.allocated = nil
			header := &message.CreateCollectionMessageHeader{CollectionId: test.collectionID}
			body := &message.CreateCollectionRequest{CollectionSchema: schema}
			var msg message.MutableMessage
			if test.restore {
				msg = message.NewRestoreSnapshotMessageBuilderV2().WithVChannel(test.vchannel).
					WithHeader(&message.RestoreSnapshotMessageHeader{CollectionId: test.collectionID}).
					WithBody(&message.RestoreSnapshotMessageBody{CollectionHeader: header, Collection: body}).MustBuildMutable()
			} else {
				msg = message.NewCreateCollectionMessageBuilderV1().WithVChannel(test.vchannel).
					WithHeader(header).WithBody(body).MustBuildMutable()
			}
			msg = msg.WithTimeTick(2).WithLastConfirmedUseMessageID()
			_, err := interceptor.DoAppend(t.Context(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
				require.Nil(t, manager.allocated, "registration must follow a successful append")
				return rmq.NewRmqID(10), nil
			})
			require.NoError(t, err)
			require.NotNil(t, manager.allocated)
			require.Same(t, shardManager.GetCollectionSchemaSnapshot(test.collectionID), manager.allocated)
		})
	}

	for _, succeed := range []bool{true, false} {
		updated := proto.Clone(schema).(*schemapb.CollectionSchema)
		updated.Version = 2
		if !succeed {
			updated.Version = 3
		}
		manager.updated = nil
		msg := message.NewAlterCollectionMessageBuilderV2().WithVChannel("p0_1v0").
			WithHeader(&message.AlterCollectionMessageHeader{CollectionId: 1, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionSchema}}}).
			WithBody(&message.AlterCollectionMessageBody{Updates: &message.AlterCollectionMessageUpdates{Schema: updated}}).
			MustBuildMutable().WithTimeTick(uint64(updated.GetVersion()))
		_, err := interceptor.DoAppend(t.Context(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			require.Nil(t, manager.updated, "registration must follow a successful append")
			if !succeed {
				return nil, context.DeadlineExceeded
			}
			return rmq.NewRmqID(11), nil
		})
		if succeed {
			require.NoError(t, err)
			require.Same(t, shardManager.GetCollectionSchemaSnapshot(1), manager.updated)
		} else {
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Nil(t, manager.updated)
		}
	}
	require.True(t, proto.Equal(schema, recoverySchema), "writer updates must leave the shared recovery snapshot unchanged")
}

func TestShardInterceptorCreateCollectionAllocatesFunctionRunnersFromLegacySchema(t *testing.T) {
	collectionID := int64(99003)
	vchannel := "by-dev-rootcoord-dml_0_99003v0"
	key := WALFunctionRunnerKey(vchannel)
	schema := &schemapb.CollectionSchema{
		Version: 1,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:  101,
				Name:     "text",
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "analyzer_params", Value: "{}"},
				},
			},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{{
			Name:           "bm25",
			Type:           schemapb.FunctionType_BM25,
			InputFieldIds:  []int64{101},
			OutputFieldIds: []int64{102},
		}},
	}
	legacySchema, err := proto.Marshal(schema)
	require.NoError(t, err)

	shardManager := mock_shards.NewMockShardManager(t)
	shardManager.EXPECT().CheckIfCollectionCanBeCreated(collectionID).Return(nil).Once()
	shardManager.EXPECT().CreateCollection(mock.Anything).Return().Once()
	shardManager.EXPECT().GetCollectionSchemaSnapshot(collectionID).Return(schema).Once()
	shardManager.EXPECT().Logger().Return(mlog.With()).Maybe()
	impl := &shardInterceptor{shardManager: shardManager}
	msg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateCollectionMessageHeader{
			CollectionId: collectionID,
		}).
		WithBody(&msgpb.CreateCollectionRequest{Schema: legacySchema}).
		MustBuildMutable().
		WithTimeTick(1)

	msgID, err := impl.handleCreateCollection(context.Background(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return rmq.NewRmqID(1), nil
	})
	assert.NoError(t, err)
	assert.NotNil(t, msgID)
	defer function.GetManager().Release(collectionID, key)

	ok, err := function.GetManager().RunWithRunner(context.Background(), collectionID, key, 102, func(function.FunctionRunner) error {
		return nil
	})
	assert.NoError(t, err)
	assert.True(t, ok)
}

func TestShardInterceptorRejectsCreateCollectionWithoutSchema(t *testing.T) {
	shardManager := mock_shards.NewMockShardManager(t)
	impl := &shardInterceptor{shardManager: shardManager}
	msg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel("by-dev-rootcoord-dml_0_99004v0").
		WithHeader(&messagespb.CreateCollectionMessageHeader{CollectionId: 99004}).
		WithBody(&msgpb.CreateCollectionRequest{}).
		MustBuildMutable()

	appended := false
	msgID, err := impl.handleCreateCollection(context.Background(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		appended = true
		return rmq.NewRmqID(1), nil
	})
	assert.ErrorContains(t, err, "does not contain collection schema")
	assert.Nil(t, msgID)
	assert.False(t, appended)
}

func TestShardInterceptorRejectsInvalidLegacySchemaBeforeAppend(t *testing.T) {
	shardManager := mock_shards.NewMockShardManager(t)
	impl := &shardInterceptor{shardManager: shardManager}
	msg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel("by-dev-rootcoord-dml_0_99005v0").
		WithHeader(&messagespb.CreateCollectionMessageHeader{CollectionId: 99005}).
		WithBody(&msgpb.CreateCollectionRequest{Schema: []byte{0xff}}).
		MustBuildMutable()

	appended := false
	assert.Panics(t, func() {
		_, _ = impl.handleCreateCollection(context.Background(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			appended = true
			return rmq.NewRmqID(1), nil
		})
	})
	assert.False(t, appended)
}

func TestShardInterceptorAlterCollectionSkipsPartialSchemaForFunctionManager(t *testing.T) {
	collectionID := int64(99002)
	vchannel := "by-dev-rootcoord-dml_0_99002v0"
	key := WALFunctionRunnerKey(vchannel)
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
	assert.NoError(t, function.GetManager().Alloc(collectionID, key, schema))
	defer function.GetManager().Release(collectionID, key)

	shardManager := mock_shards.NewMockShardManager(t)
	shardManager.EXPECT().AlterCollection(mock.Anything).Return(nil, nil)
	impl := &shardInterceptor{shardManager: shardManager}
	msg := message.NewAlterCollectionMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&messagespb.AlterCollectionMessageHeader{
			CollectionId: collectionID,
			UpdateMask:   &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionExternalSpec}},
		}).
		WithBody(&messagespb.AlterCollectionMessageBody{
			Updates: &messagespb.AlterCollectionMessageUpdates{
				Schema: &schemapb.CollectionSchema{ExternalSource: "s3://bucket/object"},
			},
		}).
		MustBuildMutable().WithTimeTick(1)

	msgID, err := impl.handleAlterCollection(context.Background(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return rmq.NewRmqID(1), nil
	})
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	ok, err := function.GetManager().RunWithRunner(context.Background(), collectionID, key, 100, func(function.FunctionRunner) error {
		return nil
	})
	assert.NoError(t, err)
	assert.False(t, ok)
}

func TestShardInterceptorDeleteAppliesBeforeAppend(t *testing.T) {
	b := NewInterceptorBuilder()
	shardManager := mock_shards.NewMockShardManager(t)
	shardManager.EXPECT().Logger().Return(mlog.With()).Maybe()
	i := b.Build(&interceptors.InterceptorBuildParam{
		ShardManager: shardManager,
	})
	defer i.Close()

	msg := message.NewDeleteMessageBuilderV1().
		WithVChannel("vchannel").
		WithHeader(&messagespb.DeleteMessageHeader{
			CollectionId: 1,
			Rows:         10,
		}).
		WithBody(&msgpb.DeleteRequest{}).
		MustBuildMutable().WithTimeTick(1)

	shardManager.EXPECT().CheckIfCollectionExists(int64(1)).Return(nil)
	shardManager.EXPECT().RecordDelete("vchannel", uint64(1), uint64(10), uint64(msg.EstimateSize())).Once()

	msgID, err := i.DoAppend(context.Background(), msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return nil, errors.New("append failed")
	})
	assert.Error(t, err)
	assert.Nil(t, msgID)
}

func TestShardInterceptorPassesExplicitNonZeroSchemaVersion(t *testing.T) {
	// This test exercises the write-before materialization path, so the version
	// gate must be activated (otherwise materialization is skipped and the
	// append falls through to segment assignment).
	item := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := item.SwapTempValue("true")
	defer item.SwapTempValue(old)

	allocWALSchemaForTest(t, 1, "v1", 3)
	b := NewInterceptorBuilder()
	shardManager := mock_shards.NewMockShardManager(t)
	shardManager.EXPECT().Logger().Return(mlog.With()).Maybe()
	i := b.Build(&interceptors.InterceptorBuildParam{
		ShardManager: shardManager,
	})
	defer i.Close()

	msg := message.NewInsertMessageBuilderV1().
		WithVChannel("v1").
		WithHeader(&messagespb.InsertMessageHeader{
			CollectionId: 1,
			Partitions: []*messagespb.PartitionSegmentAssignment{
				{
					PartitionId: 1,
					Rows:        1,
					BinarySize:  100,
				},
			},
			SchemaVersion: proto.Int32(3),
		}).
		WithBody(&msgpb.InsertRequest{}).
		MustBuildMutable().WithTimeTick(1)

	insertHdrMatcher := mock.MatchedBy(func(h *message.InsertMessageHeader) bool {
		return h != nil && h.GetCollectionId() == int64(1) && h.SchemaVersion != nil && h.GetSchemaVersion() == 3
	})
	shardManager.EXPECT().CheckIfCollectionSchemaVersionMatch(insertHdrMatcher).Return(int32(3), nil)
	shardManager.EXPECT().AssignSegment(mock.Anything).Return(&shards.AssignSegmentResult{SegmentID: 1, Acknowledge: atomic.NewInt32(1)}, nil)

	msgID, err := i.DoAppend(context.Background(), msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return rmq.NewRmqID(1), nil
	})
	assert.NoError(t, err)
	assert.NotNil(t, msgID)
}

func TestShardInterceptorPassesExplicitZeroSchemaVersion(t *testing.T) {
	// This test exercises the write-before materialization path, so the version
	// gate must be activated (otherwise materialization is skipped and the
	// append falls through to segment assignment).
	item := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := item.SwapTempValue("true")
	defer item.SwapTempValue(old)

	allocWALSchemaForTest(t, 1, "v1", 0)
	b := NewInterceptorBuilder()
	shardManager := mock_shards.NewMockShardManager(t)
	shardManager.EXPECT().Logger().Return(mlog.With()).Maybe()
	i := b.Build(&interceptors.InterceptorBuildParam{
		ShardManager: shardManager,
	})
	defer i.Close()

	zero := proto.Int32(0)
	msg := message.NewInsertMessageBuilderV1().
		WithVChannel("v1").
		WithHeader(&messagespb.InsertMessageHeader{
			CollectionId: 1,
			Partitions: []*messagespb.PartitionSegmentAssignment{
				{
					PartitionId: 1,
					Rows:        1,
					BinarySize:  100,
				},
			},
			SchemaVersion: zero,
		}).
		WithBody(&msgpb.InsertRequest{}).
		MustBuildMutable().WithTimeTick(1)

	insertHdrMatcher := mock.MatchedBy(func(h *message.InsertMessageHeader) bool {
		return h != nil && h.GetCollectionId() == int64(1) && h.SchemaVersion != nil && h.GetSchemaVersion() == 0
	})
	shardManager.EXPECT().CheckIfCollectionSchemaVersionMatch(insertHdrMatcher).Return(int32(0), nil)
	shardManager.EXPECT().AssignSegment(mock.Anything).Return(&shards.AssignSegmentResult{SegmentID: 1, Acknowledge: atomic.NewInt32(1)}, nil)

	msgID, err := i.DoAppend(context.Background(), msg, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return rmq.NewRmqID(1), nil
	})
	assert.NoError(t, err)
	assert.NotNil(t, msgID)
}

func TestShardInterceptorRejectsMissingWALFunctionSnapshot(t *testing.T) {
	// This test exercises the write-before materialization failure path, so the
	// version gate must be activated (otherwise materialization is skipped and
	// the append falls through to segment assignment).
	item := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := item.SwapTempValue("true")
	defer item.SwapTempValue(old)

	b := NewInterceptorBuilder()
	shardManager := mock_shards.NewMockShardManager(t)
	shardManager.EXPECT().Logger().Return(mlog.With()).Maybe()
	i := b.Build(&interceptors.InterceptorBuildParam{
		ShardManager: shardManager,
	})
	defer i.Close()

	msg := message.NewInsertMessageBuilderV1().
		WithVChannel("missing-snapshot-v1").
		WithHeader(&messagespb.InsertMessageHeader{
			CollectionId: 99101,
			Partitions: []*messagespb.PartitionSegmentAssignment{
				{PartitionId: 1, Rows: 1, BinarySize: 100},
			},
			SchemaVersion: proto.Int32(1),
		}).
		WithBody(&msgpb.InsertRequest{}).
		MustBuildMutable().WithTimeTick(1)

	shardManager.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(1), nil)
	msgID, err := i.DoAppend(context.Background(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return rmq.NewRmqID(1), nil
	})
	assert.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	assert.Nil(t, msgID)
}

func TestShardInterceptorAllowsLegacyInsertWithoutCollectionSchema(t *testing.T) {
	b := NewInterceptorBuilder()
	shardManager := mock_shards.NewMockShardManager(t)
	shardManager.EXPECT().Logger().Return(mlog.With()).Maybe()
	i := b.Build(&interceptors.InterceptorBuildParam{
		ShardManager: shardManager,
	})
	defer i.Close()

	msg := message.NewInsertMessageBuilderV1().
		WithVChannel("legacy-v1").
		WithHeader(&messagespb.InsertMessageHeader{
			CollectionId: 99102,
			Partitions: []*messagespb.PartitionSegmentAssignment{
				{PartitionId: 1, Rows: 1, BinarySize: 100},
			},
		}).
		WithBody(&msgpb.InsertRequest{}).
		MustBuildMutable().WithTimeTick(1)

	shardManager.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), nil)
	shardManager.EXPECT().AssignSegment(mock.Anything).Return(&shards.AssignSegmentResult{SegmentID: 1, Acknowledge: atomic.NewInt32(1)}, nil)
	msgID, err := i.DoAppend(context.Background(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return rmq.NewRmqID(1), nil
	})
	assert.NoError(t, err)
	assert.NotNil(t, msgID)
}

func TestShardInterceptor(t *testing.T) {
	mockErr := errors.New("mock error")

	b := NewInterceptorBuilder()
	shardManager := mock_shards.NewMockShardManager(t)
	shardManager.EXPECT().Logger().Return(mlog.With()).Maybe()
	i := b.Build(&interceptors.InterceptorBuildParam{
		ShardManager: shardManager,
	})
	defer i.Close()
	ctx := context.Background()
	appender := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		return rmq.NewRmqID(1), nil
	}

	vchannel := "v1"
	msg := message.NewCreateCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateCollectionMessageHeader{
			CollectionId: 1,
			PartitionIds: []int64{1},
		}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionSchema: &schemapb.CollectionSchema{Version: 0}}).
		MustBuildMutable()
	shardManager.EXPECT().CheckIfCollectionCanBeCreated(mock.Anything).Return(nil)
	shardManager.EXPECT().CreateCollection(mock.Anything).Return()
	shardManager.EXPECT().GetCollectionSchemaSnapshot(int64(1)).Return(&schemapb.CollectionSchema{Version: 0})
	msgID, err := i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	shardManager.EXPECT().CheckIfCollectionCanBeCreated(mock.Anything).Unset()
	shardManager.EXPECT().CheckIfCollectionCanBeCreated(mock.Anything).Return(mockErr)
	shardManager.EXPECT().CreateCollection(mock.Anything).Return()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	msg = message.NewDropCollectionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.DropCollectionMessageHeader{
			CollectionId: 1,
		}).
		WithBody(&msgpb.DropCollectionRequest{}).
		MustBuildMutable()
	shardManager.EXPECT().CheckIfCollectionExists(mock.Anything).Return(nil)
	shardManager.EXPECT().DropCollection(mock.Anything).Return()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	shardManager.EXPECT().CheckIfCollectionExists(mock.Anything).Unset()
	shardManager.EXPECT().CheckIfCollectionExists(mock.Anything).Return(mockErr)
	shardManager.EXPECT().DropCollection(mock.Anything).Return()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	msg = message.NewCreatePartitionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreatePartitionMessageHeader{
			CollectionId: 1,
			PartitionId:  1,
		}).
		WithBody(&msgpb.CreatePartitionRequest{}).
		MustBuildMutable()
	shardManager.EXPECT().CheckIfPartitionCanBeCreated(mock.Anything).Return(nil)
	shardManager.EXPECT().CreatePartition(mock.Anything).Return()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	shardManager.EXPECT().CheckIfPartitionCanBeCreated(mock.Anything).Unset()
	shardManager.EXPECT().CheckIfPartitionCanBeCreated(mock.Anything).Return(mockErr)
	shardManager.EXPECT().CreatePartition(mock.Anything).Return()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	msg = message.NewDropPartitionMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.DropPartitionMessageHeader{
			CollectionId: 1,
			PartitionId:  1,
		}).
		WithBody(&msgpb.DropPartitionRequest{}).
		MustBuildMutable().WithTimeTick(1)
	shardManager.EXPECT().CheckIfPartitionExists(mock.Anything).Return(nil)
	shardManager.EXPECT().DropPartition(mock.Anything).Return()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	shardManager.EXPECT().CheckIfPartitionExists(mock.Anything).Unset()
	shardManager.EXPECT().CheckIfPartitionExists(mock.Anything).Return(mockErr)
	shardManager.EXPECT().DropPartition(mock.Anything).Return()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	msg = message.NewCreateSegmentMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&messagespb.CreateSegmentMessageHeader{
			CollectionId: 1,
			PartitionId:  1,
			SegmentId:    1,
		}).
		WithBody(&messagespb.CreateSegmentMessageBody{}).
		MustBuildMutable()
	shardManager.EXPECT().CheckIfSegmentCanBeCreated(mock.Anything, mock.Anything, mock.Anything).Return(nil)
	shardManager.EXPECT().CreateSegment(mock.Anything).Return()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	shardManager.EXPECT().CheckIfSegmentCanBeCreated(mock.Anything, mock.Anything, mock.Anything).Unset()
	shardManager.EXPECT().CheckIfSegmentCanBeCreated(mock.Anything, mock.Anything, mock.Anything).Return(mockErr)
	shardManager.EXPECT().CreateSegment(mock.Anything).Return()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.Error(t, err)
	assert.Nil(t, msgID)

	msg = message.NewFlushMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&messagespb.FlushMessageHeader{
			CollectionId: 1,
			PartitionId:  1,
			SegmentId:    1,
		}).
		WithBody(&messagespb.FlushMessageBody{}).
		MustBuildMutable()
	shardManager.EXPECT().CheckIfSegmentCanBeFlushed(mock.Anything, mock.Anything).Return(nil)
	shardManager.EXPECT().FlushSegment(mock.Anything).Return()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	shardManager.EXPECT().CheckIfSegmentCanBeFlushed(mock.Anything, mock.Anything).Unset()
	shardManager.EXPECT().CheckIfSegmentCanBeFlushed(mock.Anything, mock.Anything).Return(mockErr)
	shardManager.EXPECT().FlushSegment(mock.Anything).Return()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.Error(t, err)
	assert.Nil(t, msgID)

	// Flush from old arch should always be allowed.
	msgID, err = i.DoAppend(utility.WithFlushFromOldArch(ctx), msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	ctx = utility.WithExtraAppendResult(ctx, &utility.ExtraAppendResult{})
	msg = message.NewManualFlushMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&messagespb.ManualFlushMessageHeader{
			CollectionId: 1,
		}).
		WithBody(&messagespb.ManualFlushMessageBody{}).
		MustBuildMutable().WithTimeTick(1)
	shardManager.EXPECT().FlushAndFenceSegmentAllocUntil(mock.Anything, mock.Anything).Return(nil, nil)
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	shardManager.EXPECT().FlushAndFenceSegmentAllocUntil(mock.Anything, mock.Anything).Unset()
	shardManager.EXPECT().FlushAndFenceSegmentAllocUntil(mock.Anything, mock.Anything).Return(nil, mockErr)
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.Error(t, err)
	assert.Nil(t, msgID)

	msg = message.NewInsertMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.InsertMessageHeader{
			CollectionId: 1,
			Partitions: []*messagespb.PartitionSegmentAssignment{
				{
					PartitionId: 1,
					Rows:        1,
					BinarySize:  100,
				},
			},
		}).
		WithBody(&msgpb.InsertRequest{}).
		MustBuildMutable().WithTimeTick(1)
	allocWALSchemaForTest(t, 1, vchannel, 0)

	insertHdrMatcher := mock.MatchedBy(func(h *message.InsertMessageHeader) bool {
		return h != nil && h.GetCollectionId() == int64(1) && h.SchemaVersion == nil
	})

	shardManager.EXPECT().CheckIfCollectionSchemaVersionMatch(insertHdrMatcher).Return(int32(0), nil).Once()
	shardManager.EXPECT().AssignSegment(mock.Anything).Return(&shards.AssignSegmentResult{SegmentID: 1, Acknowledge: atomic.NewInt32(1)}, nil).Once()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	shardManager.EXPECT().CheckIfCollectionSchemaVersionMatch(insertHdrMatcher).Return(int32(0), nil).Once()
	shardManager.EXPECT().AssignSegment(mock.Anything).Return(nil, mockErr).Once()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.Error(t, err)
	assert.Nil(t, msgID)

	// ErrCollectionNotFound from schema version check must surface as an unrecoverable insert error.
	shardManager.EXPECT().CheckIfCollectionSchemaVersionMatch(insertHdrMatcher).Return(int32(-1), shards.ErrCollectionNotFound).Once()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.Error(t, err)
	assert.Nil(t, msgID)

	// ErrCollectionSchemaNotFound must also become an unrecoverable insert error.
	shardManager.EXPECT().CheckIfCollectionSchemaVersionMatch(insertHdrMatcher).Return(int32(-1), shards.ErrCollectionSchemaNotFound).Once()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.Error(t, err)
	assert.Nil(t, msgID)

	// ErrCollectionSchemaVersionNotMatch must surface as a schema-version-mismatch error
	// so the proxy can refresh its cache and retry.
	shardManager.EXPECT().CheckIfCollectionSchemaVersionMatch(insertHdrMatcher).Return(int32(5), shards.ErrCollectionSchemaVersionNotMatch).Once()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.Error(t, err)
	assert.Nil(t, msgID)

	// Unexpected error from the schema version check must stop producer retry.
	shardManager.EXPECT().CheckIfCollectionSchemaVersionMatch(insertHdrMatcher).Return(int32(-1), mockErr).Once()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.Error(t, err)
	assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	assert.Nil(t, msgID)

	msg = message.NewDeleteMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&messagespb.DeleteMessageHeader{
			CollectionId: 1,
		}).
		WithBody(&msgpb.DeleteRequest{}).
		MustBuildMutable().WithTimeTick(1)

	shardManager.EXPECT().CheckIfCollectionExists(mock.Anything).Unset()
	shardManager.EXPECT().CheckIfCollectionExists(mock.Anything).Return(nil)
	shardManager.EXPECT().RecordDelete(vchannel, uint64(1), uint64(0), uint64(msg.EstimateSize())).Once()
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	shardManager.EXPECT().CheckIfCollectionExists(mock.Anything).Unset()
	shardManager.EXPECT().CheckIfCollectionExists(mock.Anything).Return(mockErr)
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.Error(t, err)
	assert.Nil(t, msgID)

	msg = message.NewSchemaChangeMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&messagespb.SchemaChangeMessageHeader{
			CollectionId: 1,
		}).
		WithBody(&messagespb.SchemaChangeMessageBody{}).
		MustBuildMutable().WithTimeTick(1)
	shardManager.EXPECT().FlushAndFenceSegmentAllocUntil(mock.Anything, mock.Anything).Unset()
	shardManager.EXPECT().FlushAndFenceSegmentAllocUntil(mock.Anything, mock.Anything).Return(nil, nil)
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	shardManager.EXPECT().FlushAndFenceSegmentAllocUntil(mock.Anything, mock.Anything).Unset()
	shardManager.EXPECT().FlushAndFenceSegmentAllocUntil(mock.Anything, mock.Anything).Return(nil, mockErr)
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.Error(t, err)
	assert.Nil(t, msgID)

	msg = message.NewTruncateCollectionMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&messagespb.TruncateCollectionMessageHeader{
			CollectionId: 1,
		}).
		WithBody(&messagespb.TruncateCollectionMessageBody{}).
		MustBuildMutable().WithTimeTick(1)
	shardManager.EXPECT().FlushAndFenceSegmentAllocUntil(mock.Anything, mock.Anything).Unset()
	shardManager.EXPECT().FlushAndFenceSegmentAllocUntil(mock.Anything, mock.Anything).Return(nil, nil)
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.NoError(t, err)
	assert.NotNil(t, msgID)

	shardManager.EXPECT().FlushAndFenceSegmentAllocUntil(mock.Anything, mock.Anything).Unset()
	shardManager.EXPECT().FlushAndFenceSegmentAllocUntil(mock.Anything, mock.Anything).Return(nil, mockErr)
	msgID, err = i.DoAppend(ctx, msg, appender)
	assert.Error(t, err)
	assert.Nil(t, msgID)
}

func TestCreateSnapshotSealsSegmentsBeforeAppend(t *testing.T) {
	manager := &mock_shards.MockShardManager{}
	sealed := false
	patch := mockey.Mock(mockey.GetMethod(manager, "FlushAndFenceSegmentAllocUntil")).To(func(collectionID int64, tt uint64) ([]int64, error) {
		assert.Equal(t, int64(100), collectionID)
		assert.Equal(t, uint64(200), tt)
		sealed = true
		return []int64{1, 2}, nil
	}).Build()
	defer patch.UnPatch()
	impl := &shardInterceptor{shardManager: manager}
	impl.initOpTable()
	msg := message.NewCreateSnapshotMessageBuilderV2().WithVChannel("p1_100v0").
		WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 100}).
		WithBody(&message.CreateSnapshotMessageBody{}).MustBuildMutable().WithTimeTick(200)
	assert.True(t, msg.MessageType().IsExclusiveRequired())
	_, err := impl.DoAppend(context.Background(), msg, func(_ context.Context, _ message.MutableMessage) (message.MessageID, error) {
		assert.True(t, sealed)
		return rmq.NewRmqID(1), nil
	})
	assert.NoError(t, err)
}

func TestDropPartitionUpdatesManagerAfterAppend(t *testing.T) {
	for _, failAt := range []string{"none", "append"} {
		t.Run(failAt, func(t *testing.T) {
			manager := &mock_shards.MockShardManager{}
			check := mockey.Mock(mockey.GetMethod(manager, "CheckIfPartitionExists")).Return(nil).Build()
			defer check.UnPatch()
			var events []string
			drop := mockey.Mock(mockey.GetMethod(manager, "DropPartition")).To(func(msg message.ImmutableDropPartitionMessageV1) {
				require.Equal(t, int64(10), msg.Header().GetPartitionId())
				events = append(events, "drop")
			}).Build()
			defer drop.UnPatch()
			impl := &shardInterceptor{shardManager: manager}
			impl.initOpTable()
			newMessage := func() message.MutableMessage {
				return message.NewDropPartitionMessageBuilderV1().WithVChannel("p1_100v0").
					WithHeader(&messagespb.DropPartitionMessageHeader{CollectionId: 100, PartitionId: 10}).
					WithBody(&msgpb.DropPartitionRequest{}).MustBuildMutable().WithTimeTick(200)
			}
			require.True(t, newMessage().MessageType().IsExclusiveRequired())
			appendMessage := func(_ context.Context, _ message.MutableMessage) (message.MessageID, error) {
				events = append(events, "append")
				if failAt == "append" {
					return nil, context.DeadlineExceeded
				}
				return rmq.NewRmqID(1), nil
			}
			_, err := impl.DoAppend(context.Background(), newMessage(), appendMessage)
			if failAt == "none" {
				require.NoError(t, err)
				require.Equal(t, []string{"append", "drop"}, events)
				return
			}
			require.Error(t, err)
			require.NotContains(t, events, "drop", "a failed append must not remove the partition")
			// Retry updates the manager only after a successful append.
			failAt = "none"
			events = nil
			_, err = impl.DoAppend(context.Background(), newMessage(), appendMessage)
			require.NoError(t, err)
			require.Equal(t, []string{"append", "drop"}, events)
		})
	}
}

func TestCreateSegmentSchemaDDLOrdering(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(t)
	cfg := paramtable.Get()
	cfg.Save(cfg.CommonCfg.UseLoonFFI.Key, "false")
	defer cfg.Reset(cfg.CommonCfg.UseLoonFFI.Key)

	// Control when each worker's request reaches the interceptor.
	pending := make(chan message.MutableMessage, 1)
	appended := make(chan uint64)
	transport := mock_wal.NewMockWAL(t)
	patch := mockey.Mock((*mock_wal.MockWAL).Append).To(func(_ *mock_wal.MockWAL, _ context.Context, msg message.MutableMessage) (*wal.AppendResult, error) {
		pending <- msg
		tick := <-appended
		return &wal.AppendResult{MessageID: rmq.NewRmqID(int64(tick)), TimeTick: tick}, nil
	}).Build()
	defer patch.UnPatch()
	defer close(appended)
	future := syncutil.NewFuture[wal.WAL]()
	future.Set(transport)
	old := &schemapb.CollectionSchema{Version: 5, Fields: []*schemapb.FieldSchema{{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64}}}
	const channel = "p0_1v0"
	manager := shards.RecoverShardManager(&shards.ShardManagerRecoverParam{
		ChannelInfo: types.PChannelInfo{Name: "p0", Term: 1}, WAL: future,
		InitialRecoverSnapshot: &recovery.RecoverySnapshot{
			Checkpoint: &recovery.WALCheckpoint{TimeTick: 1},
			WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{VChannels: map[string]moduleapi.VChannelWritePathRecoveryState{
				channel: {VChannel: channel, CollectionID: 1, PartitionIDs: []int64{10, 11}, Schema: old},
			}},
		},
	})
	defer manager.Close()
	i := NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{ShardManager: manager})
	defer i.Close()

	beginAllocation := func(partition int64) message.MutableMessage {
		t.Helper()
		_, err := manager.AssignSegment(&shards.AssignSegmentRequest{CollectionID: 1, PartitionID: partition, TimeTick: 20, ModifiedMetrics: stats.ModifiedMetrics{Rows: 1, BinarySize: 16}})
		require.ErrorIs(t, err, shards.ErrWaitForNewSegment)
		select {
		case msg := <-pending:
			return msg
		case <-time.After(5 * time.Second):
			t.Fatal("allocation worker did not submit CreateSegment")
			return nil
		}
	}
	appendCreate := func(msg message.MutableMessage, tick uint64, version int32, format int64) int64 {
		t.Helper()
		var segmentID int64
		_, err := i.DoAppend(t.Context(), msg.WithTimeTick(tick).WithLastConfirmedUseMessageID(), func(_ context.Context, msg message.MutableMessage) (message.MessageID, error) {
			h := message.MustAsMutableCreateSegmentMessageV2(msg).Header()
			require.Equal(t, version, h.GetSchemaVersion())
			require.Equal(t, format, h.GetStorageVersion())
			segmentID = h.GetSegmentId()
			return rmq.NewRmqID(int64(tick)), nil
		})
		require.NoError(t, err)
		appended <- tick
		return segmentID
	}

	before := appendCreate(beginAllocation(10), 25, 5, storage.StorageV2)
	pendingAtDDL := beginAllocation(11)
	updated := proto.CloneOf(old)
	updated.Version = 6
	updated.Fields = append(updated.Fields, &schemapb.FieldSchema{FieldID: 125, DataType: schemapb.DataType_Text})
	ddl := message.NewAlterCollectionMessageBuilderV2().WithVChannel(channel).
		WithHeader(&message.AlterCollectionMessageHeader{CollectionId: 1, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionSchema}}}).
		WithBody(&message.AlterCollectionMessageBody{Updates: &message.AlterCollectionMessageUpdates{Schema: updated}}).
		MustBuildMutable().WithTimeTick(30)
	_, err := i.DoAppend(t.Context(), ddl, func(_ context.Context, msg message.MutableMessage) (message.MessageID, error) {
		require.Equal(t, []int64{before}, message.MustAsMutableAlterCollectionMessageV2(msg).Header().GetFlushedSegmentIds())
		return rmq.NewRmqID(30), nil
	})
	require.NoError(t, err)

	after := appendCreate(pendingAtDDL, 40, 6, storage.StorageV3)
	assignment, err := manager.AssignSegment(&shards.AssignSegmentRequest{CollectionID: 1, PartitionID: 11, TimeTick: 50, ModifiedMetrics: stats.ModifiedMetrics{Rows: 1, BinarySize: 16}})
	require.NoError(t, err)
	require.Equal(t, after, assignment.SegmentID)
	assignment.Ack()
}

func TestControlChannelPChannelLevelMessageRunsShardHandler(t *testing.T) {
	manager := mock_shards.NewMockShardManager(t)
	manager.EXPECT().FlushAllAndFenceSegmentAllocUntil(uint64(10)).Return([]int64{2}, nil).Once()
	interceptor := &shardInterceptor{shardManager: manager}
	interceptor.initOpTable()
	broadcast := message.NewFlushAllMessageBuilderV2().WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).WithClusterLevelBroadcast(message.ClusterChannels{Channels: []string{"p"}, ControlChannel: "p_vcchan"}).MustBuildBroadcast()
	broadcast.WithBroadcastID(1)
	messages := broadcast.SplitIntoMutableMessage()
	require.Len(t, messages, 1)
	msg := messages[0].WithTimeTick(10)
	require.Equal(t, "p_vcchan", msg.VChannel())
	require.True(t, msg.IsPChannelLevel())
	expectedID := walimplstest.NewTestMessageID(12)
	calls := 0
	id, err := interceptor.DoAppend(context.Background(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		calls++
		return expectedID, nil
	})
	require.NoError(t, err)
	require.Equal(t, expectedID, id)
	require.Equal(t, 1, calls)
}

func TestShardDispatcherPassThrough(t *testing.T) {
	for _, kind := range []string{"unregistered_commit", "control_ddl", "control_upsert"} {
		for _, fail := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/failure=%t", kind, fail), func(t *testing.T) {
				interceptor := &shardInterceptor{shardManager: mock_shards.NewMockShardManager(t)}
				interceptor.initOpTable()
				var msg message.MutableMessage
				switch kind {
				case "unregistered_commit":
					msg = message.NewCommitTxnMessageBuilderV2().WithVChannel("p_1v0").WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable()
				case "control_ddl":
					msg = message.NewCreatePartitionMessageBuilderV1().WithVChannel("p_vcchan").WithHeader(&message.CreatePartitionMessageHeader{}).WithBody(&msgpb.CreatePartitionRequest{}).MustBuildMutable()
				case "control_upsert":
					msg = upsertForTest("p_vcchan")
				}
				ctx := context.Background()
				expectedID := walimplstest.NewTestMessageID(12)
				var expectedError error
				if fail {
					expectedError = context.Canceled
				}
				calls := 0
				id, err := interceptor.DoAppend(ctx, msg, func(actualCtx context.Context, actual message.MutableMessage) (message.MessageID, error) {
					calls++
					require.Equal(t, ctx, actualCtx)
					require.Same(t, msg, actual)
					return expectedID, expectedError
				})
				require.Equal(t, 1, calls)
				require.Equal(t, expectedID, id)
				require.ErrorIs(t, err, expectedError)
			})
		}
	}
}

func TestShardInterceptorPrepareShardSplitAndRouting(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(t)
	const source, t1, t2 = "p0_71v0", "p1_71v1", "p2_71v2"
	targets := []string{t1, t2}
	schema := &schemapb.CollectionSchema{
		Name:   "split",
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
	}
	id := rmq.NewRmqID(14)
	appendOK := func(context.Context, message.MutableMessage) (message.MessageID, error) { return id, nil }

	// 1. Source PrepareShardSplit seals existing growing segments, records sorted SealedSegmentIds, and sets SPLIT_SOURCE_PREPARING.
	srcMgr := shards.RecoverShardManager(&shards.ShardManagerRecoverParam{
		ChannelInfo: types.PChannelInfo{Name: "p0", Term: 2},
		WAL:         syncutil.NewFuture[wal.WAL](),
		InitialRecoverSnapshot: &recovery.RecoverySnapshot{
			Checkpoint: &recovery.WALCheckpoint{TimeTick: 10},
			WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{
				VChannels: map[string]moduleapi.VChannelWritePathRecoveryState{
					source: {VChannel: source, CollectionID: 71, PartitionIDs: []int64{72}, Schema: schema},
				},
				GrowingSegments: map[int64]moduleapi.SegmentWritePathRecoveryState{
					90: {VChannel: source, CollectionID: 71, PartitionID: 72, SegmentID: 90, Stat: &streamingpb.SegmentAssignmentStat{MaxBinarySize: 10000, CreateSegmentTimeTick: 11}},
					80: {VChannel: source, CollectionID: 71, PartitionID: 72, SegmentID: 80, Stat: &streamingpb.SegmentAssignmentStat{MaxBinarySize: 10000, CreateSegmentTimeTick: 11}},
				},
			},
		},
	})
	srcInterceptor := NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{ShardManager: srcMgr})

	prepSrc := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(source).
		WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 71, SplitTaskId: 75, SourceVchannel: source, TargetVchannels: targets}).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: schema, PartitionIds: []int64{72}}).
		MustBuildMutable().WithTimeTick(20).WithLastConfirmed(id)
	_, err := srcInterceptor.DoAppend(t.Context(), prepSrc, appendOK)
	require.NoError(t, err)
	require.Equal(t, []int64{80, 90}, message.MustAsMutablePrepareShardSplitMessageV2(prepSrc).Header().GetSealedSegmentIds())
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, srcMgr.SplitState(source).VChannelState)

	// Redelivery of PrepareShardSplit on source is idempotent.
	_, err = srcInterceptor.DoAppend(t.Context(), prepSrc, appendOK)
	require.NoError(t, err)

	// Stale CreateSegment (no pending allocation for target) returns RoutingStale without collapsing to Unrecoverable.
	staleCreateSeg := message.NewCreateSegmentMessageBuilderV2().WithVChannel(source).
		WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: t1}).
		WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 71, PartitionId: 72, SegmentId: 99}).
		WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithTimeTick(21)
	_, err = srcInterceptor.DoAppend(t.Context(), staleCreateSeg, appendOK)
	require.True(t, status.AsStreamingError(err).IsRoutingStale())
	srcInterceptor.Close()
	srcMgr.Close()

	// 2. Target PrepareShardSplit validates schema, creates target collection, and sets SPLIT_TARGET_PREPARING.
	tgtMgr := shards.RecoverShardManager(&shards.ShardManagerRecoverParam{
		ChannelInfo: types.PChannelInfo{Name: "p1", Term: 2},
		WAL:         syncutil.NewFuture[wal.WAL](),
		InitialRecoverSnapshot: &recovery.RecoverySnapshot{
			Checkpoint:        &recovery.WALCheckpoint{TimeTick: 10},
			WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{VChannels: map[string]moduleapi.VChannelWritePathRecoveryState{}, GrowingSegments: map[int64]moduleapi.SegmentWritePathRecoveryState{}},
		},
	})
	defer tgtMgr.Close()
	tgtInterceptor := NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{ShardManager: tgtMgr})
	defer tgtInterceptor.Close()

	noSchema := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(t1).
		WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 71, SplitTaskId: 75, SourceVchannel: source, TargetVchannels: targets}).
		WithBody(&message.PrepareShardSplitMessageBody{PartitionIds: []int64{72}}).MustBuildMutable().WithTimeTick(20).WithLastConfirmed(id)
	_, err = tgtInterceptor.DoAppend(t.Context(), noSchema, appendOK)
	require.Error(t, err)

	prepTgt := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel(t1).
		WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 71, SplitTaskId: 75, SourceVchannel: source, TargetVchannels: targets}).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: schema, PartitionIds: []int64{72}}).
		MustBuildMutable().WithTimeTick(20).WithLastConfirmed(id)
	_, err = tgtInterceptor.DoAppend(t.Context(), prepTgt, appendOK)
	require.NoError(t, err)
	require.NoError(t, tgtMgr.CheckIfCollectionExists(71))
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING, tgtMgr.SplitState(t1).VChannelState)

	// CreateSegment on preparing target returns ShardFenced directly.
	tgtCreateSeg := message.NewCreateSegmentMessageBuilderV2().WithVChannel(t1).
		WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 71, PartitionId: 72, SegmentId: 100}).
		WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithTimeTick(21)
	_, err = tgtInterceptor.DoAppend(t.Context(), tgtCreateSeg, appendOK)
	require.True(t, status.AsStreamingError(err).IsShardFenced())

	// 3. Recovered preparing source remaps replicated DML _st via ordinal and routes to target-pure segment.
	split := &streamingpb.VChannelSplitState{SplitTaskId: 75, SourceVchannel: source, TargetVchannels: targets}
	recMgr := shards.RecoverShardManager(&shards.ShardManagerRecoverParam{
		ChannelInfo: types.PChannelInfo{Name: "p0", Term: 2},
		WAL:         syncutil.NewFuture[wal.WAL](),
		InitialRecoverSnapshot: &recovery.RecoverySnapshot{
			Checkpoint: &recovery.WALCheckpoint{TimeTick: 12},
			WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{
				VChannels: map[string]moduleapi.VChannelWritePathRecoveryState{
					source: {
						VChannel: source, CollectionID: 71, PartitionIDs: []int64{72}, Schema: schema,
						State: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, Split: split,
					},
				},
				GrowingSegments: map[int64]moduleapi.SegmentWritePathRecoveryState{
					73: {
						VChannel: source, CollectionID: 71, PartitionID: 72, SegmentID: 73, SplitTargetVchannel: t2,
						Stat: &streamingpb.SegmentAssignmentStat{MaxBinarySize: 10000, CreateSegmentTimeTick: 11},
					},
				},
			},
		},
	})
	defer recMgr.Close()
	recInterceptor := NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{ShardManager: recMgr})
	defer recInterceptor.Close()

	replica := &message.ReplicateHeader{ClusterID: "primary", VChannel: "remote_71v0", MessageID: id, LastConfirmedMessageID: id, TimeTick: 13}
	remoteTarget := &message.SplitTarget{Ordinal: 1, Vchannel: "remote_71v2"}
	in := message.NewInsertMessageBuilderV1().WithVChannel(source).WithSplitTarget(remoteTarget).
		WithHeader(&message.InsertMessageHeader{
			CollectionId: 71,
			Partitions:   []*message.PartitionSegmentAssignment{{PartitionId: 72, Rows: 1, BinarySize: 20}},
		}).
		WithBody(&msgpb.InsertRequest{
			CollectionID: 71, PartitionID: 72, NumRows: 1, Version: msgpb.InsertDataVersion_ColumnBased,
			FieldsData: []*schemapb.FieldData{{
				FieldId: 100, FieldName: "pk", Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{101}}}}},
			}},
		}).MustBuildMutable().WithTimeTick(14).WithReplicateHeader(replica)
	_, err = recInterceptor.DoAppend(t.Context(), in, appendOK)
	require.NoError(t, err)
	require.Equal(t, t2, message.SplitTargetOf(in).GetVchannel())
	require.EqualValues(t, 73, message.MustAsMutableInsertMessageV1(in).Header().Partitions[0].GetSegmentAssignment().GetSegmentId())

	del := message.NewDeleteMessageBuilderV1().WithVChannel(source).WithSplitTarget(remoteTarget).
		WithHeader(&message.DeleteMessageHeader{CollectionId: 71, Rows: 1}).
		WithBody(&msgpb.DeleteRequest{CollectionID: 71, NumRows: 1, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{101}}}}}).
		MustBuildMutable().WithTimeTick(15).WithReplicateHeader(replica)
	_, err = recInterceptor.DoAppend(t.Context(), del, appendOK)
	require.NoError(t, err)
	require.Equal(t, t2, message.SplitTargetOf(del).GetVchannel())

	// WAL-internal Flush carrying _st succeeds in SPLIT_SOURCE_PREPARING.
	recMgr.AsyncFlushSegment(utils.SealSegmentSignal{
		SegmentBelongs: utils.SegmentBelongs{PChannel: "p0", VChannel: source, CollectionID: 71, PartitionID: 72, SegmentID: 73},
		SealPolicy:     policy.PolicyCapacity(),
	})
	flushMsg := message.NewFlushMessageBuilderV2().WithVChannel(source).
		WithSplitTarget(&message.SplitTarget{Vchannel: t2}).
		WithHeader(&message.FlushMessageHeader{CollectionId: 71, PartitionId: 72, SegmentId: 73}).
		WithBody(&message.FlushMessageBody{}).MustBuildMutable().WithTimeTick(16).WithLastConfirmed(id)
	var flushedTarget string
	_, err = recInterceptor.DoAppend(t.Context(), flushMsg, func(_ context.Context, got message.MutableMessage) (message.MessageID, error) {
		flushedTarget = message.SplitTargetOf(got).GetVchannel()
		return id, nil
	})
	require.NoError(t, err)
	require.Equal(t, t2, flushedTarget)

	// Verify splitstate helper check passes on active preparing source.
	require.Error(t, splitstate.ValidateAdmission(
		message.NewDeleteMessageBuilderV1().WithVChannel(source).WithHeader(&message.DeleteMessageHeader{CollectionId: 71}).WithBody(&msgpb.DeleteRequest{}).MustBuildMutable(),
		recMgr.SplitState(source),
	))
}
