package querycoordv2

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/querycoordv2/autoscale"
	"github.com/milvus-io/milvus/internal/querycoordv2/job"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestQueryViewAutoLoadConfigBroadcastAndManualLoad(t *testing.T) {
	s := &Server{idAllocator: func() (int64, error) { return 1000, nil }}
	coll := &metacache.CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{}}
	expected := qviewsExpectedLoadConfig{AutoLoad: true, PartitionIDs: []int64{10}, ReplicaNumber: map[string]int{"rg1": 1}}
	msg, err := s.generateAlterLoadConfigMessageForLoadCollection(t.Context(), coll, nil, expected)
	require.NoError(t, err)
	header := message.MustAsBroadcastAlterLoadConfigMessageV2(msg).Header()
	// The persisted broadcast must retain the source across replay, not a context value.
	wire, err := proto.Marshal(header)
	require.NoError(t, err)
	replayed := &messagespb.AlterLoadConfigMessageHeader{}
	require.NoError(t, proto.Unmarshal(wire, replayed))
	current := loadmgr.FromAlterLoadConfigMessage(replayed)
	require.True(t, current.AutoLoad)
	require.True(t, loadConfigIntoAlterLoadConfigHeader(current).GetAutoLoad())
	msg, err = s.generateAlterLoadConfigMessageForLoadCollection(t.Context(), coll, current, expected)
	require.NoError(t, err)
	require.Nil(t, msg, "an identical automatic load remains a no-op")

	// Replica/partition operations through the admission adapter retain the source.
	adapted := qviewsCurrentLoadConfig(current)
	require.True(t, adapted.AutoLoad)
	require.True(t, adapted.IntoLoadConfigMessageHeader().GetAutoLoad())
	msg, err = job.GenerateAlterLoadConfigMessage(t.Context(), &job.AlterLoadConfigRequest{
		CollectionInfo: coll, Current: adapted,
		Expected: job.ExpectedLoadConfig{
			ExpectedAutoLoad: adapted.AutoLoad, ExpectedPartitionIDs: []int64{10, 20},
			ExpectedReplicaNumber: map[string]int{"rg1": 1},
		},
	})
	require.NoError(t, err)
	require.True(t, message.MustAsBroadcastAlterLoadConfigMessageV2(msg).Header().GetAutoLoad())

	// Explicit manual Load must publish even if only the source changes.
	expected.AutoLoad = false
	msg, err = s.generateAlterLoadConfigMessageForLoadCollection(t.Context(), coll, current, expected)
	require.NoError(t, err)
	require.NotNil(t, msg)
	require.False(t, message.MustAsBroadcastAlterLoadConfigMessageV2(msg).Header().GetAutoLoad())
	require.True(t, current.AutoLoad, "published config remains immutable")
}

func TestLoadCollectionSharedAdmissionAndRefresh(t *testing.T) {
	s := &Server{}
	s.UpdateStateCode(commonpb.StateCode_Abnormal)
	status, err := s.LoadCollection(t.Context(), &querypb.LoadCollectionRequest{CollectionID: 100})
	require.NoError(t, err)
	require.Error(t, merr.Error(status), "the shared helper must retain health admission")

	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "failure"}[fail], func(t *testing.T) {
			s.UpdateStateCode(commonpb.StateCode_Healthy)
			var refreshErr error
			if fail {
				refreshErr = merr.ErrServiceUnavailable
			}
			patch := mockey.Mock((*Server).refreshCollection).Return(refreshErr).Build()
			defer patch.UnPatch()
			// Refresh does not create a new load intent or need a LoadConfigStore.
			status, err := s.LoadCollection(t.Context(), &querypb.LoadCollectionRequest{CollectionID: 100, Refresh: true})
			require.NoError(t, err)
			require.ErrorIs(t, merr.Error(status), refreshErr)
			require.EqualValues(t, 1, patch.Times())
		})
	}
}

func TestLoadCollectionIdempotencyAndPrimaryVisibleDelta(t *testing.T) {
	catalog := catalogkv.NewCollectionLoadInfoCatalog(nil)
	patchList := mockey.Mock(mockey.GetMethod(catalog, "List")).Return([]*viewpb.CollectionLoadConfig(nil), nil).Build()
	defer patchList.UnPatch()
	patchSave := mockey.Mock(mockey.GetMethod(catalog, "Save")).Return(nil).Build()
	defer patchSave.UnPatch()

	var version uint64
	idxPrimary := &indexpb.IndexInfo{CollectionID: 100, FieldID: 101, IndexID: 200, IndexName: "price_sort"}
	idxSecondary := &indexpb.IndexInfo{CollectionID: 100, FieldID: 101, IndexID: 201, IndexName: "price_ngram"}
	indexes := []*indexpb.IndexInfo{idxPrimary, idxSecondary}
	deps := loadmgr.LoadConfigStoreDependencies{
		Catalog:         catalog,
		AllocateVersion: func(context.Context) (uint64, error) { version++; return version, nil },
		Indexes:         func(int64, ...int64) []*indexpb.IndexInfo { return indexes },
	}

	store, err := loadmgr.RecoverLoadConfigStore(t.Context(), deps)
	require.NoError(t, err)
	s := &Server{
		idAllocator:   func() (int64, error) { return 1000, nil },
		qviewsRuntime: &qviewsRuntime{loadConfigStore: store},
	}
	coll := &metacache.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		},
	}
	expected := qviewsExpectedLoadConfig{
		PartitionIDs:  []int64{10},
		ReplicaNumber: map[string]int{"rg1": 1},
		FieldIndexID:  map[int64]int64{101: 200},
	}

	msg, err := s.generateAlterLoadConfigMessageForLoadCollection(t.Context(), coll, nil, expected)
	require.NoError(t, err)
	require.NotNil(t, msg)
	header := message.MustAsBroadcastAlterLoadConfigMessageV2(msg).Header()
	require.EqualValues(t, 200, header.GetLoadFields()[0].GetIndexId())
	require.NoError(t, store.Put(t.Context(), loadmgr.FromAlterLoadConfigMessage(header)))
	require.Equal(t, []int64{200, 201}, store.GetConfig(100).RequiredFields[0].GetIndexIds())

	// Repeating LoadCollection and LoadPartitions with no index changes is an idempotent no-op.
	msg, err = s.generateAlterLoadConfigMessageForLoadCollection(t.Context(), coll, store.GetConfig(100), expected)
	require.NoError(t, err)
	require.Nil(t, msg)

	partReq := &job.AlterLoadConfigRequest{
		CollectionInfo: coll,
		Current:        qviewsCurrentLoadConfig(store.GetConfig(100)),
		Expected: job.ExpectedLoadConfig{
			ExpectedPartitionIDs:   []int64{10},
			ExpectedReplicaNumber:  map[string]int{"rg1": 1},
			ExpectedFieldIndexID:   map[int64]int64{101: 200},
			ExpectedLoadFields:     loadmgr.PreloadFieldIDsForSchema(coll.Schema, nil),
			ExpectedRequiredFields: loadmgr.FieldsToMessage(loadmgr.RequiredFieldsForSchema(coll.Schema)),
		},
	}
	partMsg, err := job.GenerateAlterLoadConfigMessage(t.Context(), partReq)
	require.NoError(t, err)
	require.Nil(t, partMsg)

	// Index visibility changes take effect via RefreshIndexes (invoked by PublishIndexes
	// in the AlterIndex WAL ACK callback), while EqualAlterLoadConfigHeaders ignores
	// non-authoritative LoadFieldConfig.IndexId on LoadCollection / LoadPartitions retries.
	idxSecondary.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}}
	mgr := loadmgr.NewCollectionLoadManager(store, nil, nil)
	require.NoError(t, mgr.RefreshIndexes(t.Context(), 100))
	require.Equal(t, []int64{200}, store.GetConfig(100).RequiredFields[0].GetIndexIds())

	idxPrimary.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}}
	idxSecondary.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "true"}}
	require.NoError(t, mgr.RefreshIndexes(t.Context(), 100))
	require.Equal(t, []int64{201}, store.GetConfig(100).RequiredFields[0].GetIndexIds())

	expected.FieldIndexID = map[int64]int64{101: 201}
	msg, err = s.generateAlterLoadConfigMessageForLoadCollection(t.Context(), coll, store.GetConfig(100), expected)
	require.NoError(t, err)
	require.Nil(t, msg)

	partReq.Current = qviewsCurrentLoadConfig(store.GetConfig(100))
	partReq.Expected.ExpectedFieldIndexID = map[int64]int64{101: 201}
	partMsg, err = job.GenerateAlterLoadConfigMessage(t.Context(), partReq)
	require.NoError(t, err)
	require.Nil(t, partMsg)
}

func TestRequiredLoadResourceDeltaForVisibleAndActiveIndexes(t *testing.T) {
	catalog := catalogkv.NewCollectionLoadInfoCatalog(nil)
	patchList := mockey.Mock(mockey.GetMethod(catalog, "List")).Return([]*viewpb.CollectionLoadConfig(nil), nil).Build()
	defer patchList.UnPatch()
	patchSave := mockey.Mock(mockey.GetMethod(catalog, "Save")).Return(nil).Build()
	defer patchSave.UnPatch()

	var version uint64
	idx1 := &indexpb.IndexInfo{CollectionID: 100, FieldID: 101, IndexID: 200, IndexName: "idx_1"}
	idx2 := &indexpb.IndexInfo{
		CollectionID: 100,
		FieldID:      101,
		IndexID:      201,
		IndexName:    "idx_2",
		IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}},
	}
	indexes := []*indexpb.IndexInfo{idx1, idx2}
	store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgr.LoadConfigStoreDependencies{
		Catalog:         catalog,
		AllocateVersion: func(context.Context) (uint64, error) { version++; return version, nil },
		Indexes:         func(int64, ...int64) []*indexpb.IndexInfo { return indexes },
	})
	require.NoError(t, err)

	broker := meta.NewMockBroker(t)
	seg := &datapb.SegmentInfo{ID: 500, CollectionID: 100, PartitionID: 10}
	broker.EXPECT().GetRecoveryInfoV2(mock.Anything, int64(100), int64(10)).Return(nil, []*datapb.SegmentInfo{seg}, nil)
	broker.EXPECT().GetSegmentInfoForResourceEstimation(mock.Anything, int64(100), int64(500)).RunAndReturn(
		func(_ context.Context, _ int64, _ ...int64) ([]*datapb.SegmentInfo, map[int64][]*querypb.FieldIndexInfo, error) {
			return []*datapb.SegmentInfo{seg},
				map[int64][]*querypb.FieldIndexInfo{
					500: {
						{FieldID: 101, IndexID: 200, IndexParams: idx1.IndexParams},
						{FieldID: 101, IndexID: 201, IndexParams: idx2.IndexParams},
					},
				},
				nil
		},
	)

	patchEstimate := mockey.Mock(autoscale.EstimateSegmentsLoadResourceForLoadConfig).To(
		func(_ context.Context, _ *schemapb.CollectionSchema, _ []*datapb.SegmentInfo, segIndexes map[int64][]*querypb.FieldIndexInfo, _ []int64, _ autoscale.EstimateOptions) (autoscale.ResourceUsage, error) {
			var mem int64 = 1000 // base raw/segment overhead
			for _, info := range segIndexes[500] {
				if info.GetIndexID() == 200 {
					mem += 300
				}
				if info.GetIndexID() == 201 {
					mem += 700
				}
			}
			return autoscale.ResourceUsage{MemoryBytes: mem}, nil
		},
	).Build()
	defer patchEstimate.UnPatch()

	s := &Server{
		broker:        broker,
		qviewsRuntime: &qviewsRuntime{loadConfigStore: store},
	}
	coll := &metacache.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		},
	}

	// 1. Initial load with idx2 invisible: expectedUsage counts only idx1 (1000 + 300 = 1300).
	initialReq := &job.AlterLoadConfigRequest{
		CollectionInfo: coll,
		Expected: job.ExpectedLoadConfig{
			ExpectedPartitionIDs:  []int64{10},
			ExpectedReplicaNumber: map[string]int{"rg1": 1},
		},
	}
	usage, err := s.requiredLoadResourceByRG(t.Context(), initialReq)
	require.NoError(t, err)
	require.Equal(t, autoscaleResourceUsage{memoryBytes: 1300}, usage["rg1"])

	// Commit initial load (active = [200]).
	require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
		CollectionID:   100,
		PartitionIDs:   []int64{10},
		RequiredFields: []*viewpb.LoadFieldConfig{{FieldId: 101}},
		Replicas:       []*loadmgr.ReplicaAssignment{{ReplicaID: 1, ResourceGroup: "rg1"}},
	}))
	require.Equal(t, []int64{200}, store.GetConfig(100).RequiredFields[0].GetIndexIds())

	// 2. Show idx2 and re-load: expectedUsage=2000 (idx1+idx2), currentUsage=1300 (active idx1) -> delta=700!
	idx2.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "true"}}
	reloadReq := &job.AlterLoadConfigRequest{
		CollectionInfo: coll,
		Current:        qviewsCurrentLoadConfig(store.GetConfig(100)),
		Expected: job.ExpectedLoadConfig{
			ExpectedPartitionIDs:  []int64{10},
			ExpectedReplicaNumber: map[string]int{"rg1": 1},
		},
	}
	usage, err = s.requiredLoadResourceByRG(t.Context(), reloadReq)
	require.NoError(t, err)
	require.Equal(t, autoscaleResourceUsage{memoryBytes: 700}, usage["rg1"])

	// 3. Once both idx1 and idx2 are active in LoadConfigStore, currentUsage reads
	// viewpb.LoadFieldConfig.IndexIds ([200, 201] => 2000) so re-checking rg1: 1->1 yields 0 delta,
	// and scaling rg1: 1->2 adds one full replica (2000).
	require.NoError(t, loadmgr.NewCollectionLoadManager(store, nil, nil).RefreshIndexes(t.Context(), 100))
	require.Equal(t, []int64{200, 201}, store.GetConfig(100).RequiredFields[0].GetIndexIds())

	steadyReq := &job.AlterLoadConfigRequest{
		CollectionInfo: coll,
		Current:        qviewsCurrentLoadConfig(store.GetConfig(100)),
		Expected: job.ExpectedLoadConfig{
			ExpectedPartitionIDs:  []int64{10},
			ExpectedReplicaNumber: map[string]int{"rg1": 1},
		},
	}
	usage, err = s.requiredLoadResourceByRG(t.Context(), steadyReq)
	require.NoError(t, err)
	require.Zero(t, usage["rg1"].memoryBytes)

	scaleOutReq := &job.AlterLoadConfigRequest{
		CollectionInfo: coll,
		Current:        qviewsCurrentLoadConfig(store.GetConfig(100)),
		Expected: job.ExpectedLoadConfig{
			ExpectedPartitionIDs:  []int64{10},
			ExpectedReplicaNumber: map[string]int{"rg1": 2},
		},
	}
	usage, err = s.requiredLoadResourceByRG(t.Context(), scaleOutReq)
	require.NoError(t, err)
	require.Equal(t, autoscaleResourceUsage{memoryBytes: 2000}, usage["rg1"])

	// 4. When LoadConfig is absent (e.g. qviewsRuntime == nil), currentUsage still
	// filters out invisible indexes to match expectedUsage.
	idx2.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}}
	noCfgServer := &Server{broker: broker}
	noCfgScaleOutReq := &job.AlterLoadConfigRequest{
		CollectionInfo: coll,
		Current:        qviewsCurrentLoadConfig(store.GetConfig(100)),
		Expected: job.ExpectedLoadConfig{
			ExpectedPartitionIDs:  []int64{10},
			ExpectedReplicaNumber: map[string]int{"rg1": 1},
		},
	}
	usage, err = noCfgServer.requiredLoadResourceByRG(t.Context(), noCfgScaleOutReq)
	require.NoError(t, err)
	// Both expectedUsage and currentUsage see only idx1 (1300) -> 0 delta.
	require.Zero(t, usage["rg1"].memoryBytes)

	// 5. requiredImportLoadResourceByRG respects empty RequiredFields strictly
	// (no fallback to all visible indexes).
	emptyCfg := &loadmgr.LoadConfig{
		CollectionID: 100,
		PartitionIDs: []int64{10},
		Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1, ResourceGroup: "rg1"}},
	}
	importUsage, err := s.requiredImportLoadResourceByRG(t.Context(), coll, emptyCfg, []int64{500})
	require.NoError(t, err)
	// Only base segment memory (1000), neither idx1 (300) nor idx2 (700).
	require.Equal(t, autoscaleResourceUsage{memoryBytes: 1000}, importUsage["rg1"])
}

func TestRequiredLoadResourcePreservesImplicitPKLookupIndex(t *testing.T) {
	catalog := catalogkv.NewCollectionLoadInfoCatalog(nil)
	patchList := mockey.Mock(mockey.GetMethod(catalog, "List")).Return([]*viewpb.CollectionLoadConfig(nil), nil).Build()
	defer patchList.UnPatch()
	patchSave := mockey.Mock(mockey.GetMethod(catalog, "Save")).Return(nil).Build()
	defer patchSave.UnPatch()

	var version uint64
	idx1 := &indexpb.IndexInfo{CollectionID: 100, FieldID: 101, IndexID: 200, IndexName: "idx_1"}
	idx2 := &indexpb.IndexInfo{
		CollectionID: 100,
		FieldID:      101,
		IndexID:      201,
		IndexName:    "idx_2",
		IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}},
	}
	// LoadConfigStore reads GetIndexesForCollection, which omits the implicit PK lookup index.
	userIndexes := []*indexpb.IndexInfo{idx1, idx2}
	store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgr.LoadConfigStoreDependencies{
		Catalog:         catalog,
		AllocateVersion: func(context.Context) (uint64, error) { version++; return version, nil },
		Indexes:         func(int64, ...int64) []*indexpb.IndexInfo { return userIndexes },
	})
	require.NoError(t, err)

	pkLookup := indexparams.PKLookupIndex(100, 101)
	broker := meta.NewMockBroker(t)
	seg := &datapb.SegmentInfo{ID: 500, CollectionID: 100, PartitionID: 10}
	broker.EXPECT().GetRecoveryInfoV2(mock.Anything, int64(100), int64(10)).Return(nil, []*datapb.SegmentInfo{seg}, nil)
	broker.EXPECT().GetSegmentInfoForResourceEstimation(mock.Anything, int64(100), int64(500)).RunAndReturn(
		func(_ context.Context, _ int64, _ ...int64) ([]*datapb.SegmentInfo, map[int64][]*querypb.FieldIndexInfo, error) {
			return []*datapb.SegmentInfo{seg},
				map[int64][]*querypb.FieldIndexInfo{
					500: {
						{FieldID: pkLookup.GetFieldID(), IndexID: pkLookup.GetIndexID(), IndexName: pkLookup.GetIndexName(), IndexParams: pkLookup.GetIndexParams()},
						{FieldID: 101, IndexID: 200, IndexParams: idx1.IndexParams},
						{FieldID: 101, IndexID: 201, IndexParams: idx2.IndexParams},
					},
				},
				nil
		},
	)

	patchEstimate := mockey.Mock(autoscale.EstimateSegmentsLoadResourceForLoadConfig).To(
		func(_ context.Context, _ *schemapb.CollectionSchema, _ []*datapb.SegmentInfo, segIndexes map[int64][]*querypb.FieldIndexInfo, _ []int64, _ autoscale.EstimateOptions) (autoscale.ResourceUsage, error) {
			var mem int64 = 1000
			for _, info := range segIndexes[500] {
				switch info.GetIndexID() {
				case -101:
					mem += 250
				case 200:
					mem += 300
				case 201:
					mem += 700
				}
			}
			return autoscale.ResourceUsage{MemoryBytes: mem}, nil
		},
	).Build()
	defer patchEstimate.UnPatch()

	s := &Server{
		broker:        broker,
		qviewsRuntime: &qviewsRuntime{loadConfigStore: store},
	}
	coll := &metacache.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		},
	}

	// Commit initial load with only user idx1 active in LoadConfig.RequiredFields (no -101).
	require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
		CollectionID:   100,
		PartitionIDs:   []int64{10},
		RequiredFields: []*viewpb.LoadFieldConfig{{FieldId: 101}},
		Replicas:       []*loadmgr.ReplicaAssignment{{ReplicaID: 1, ResourceGroup: "rg1"}},
	}))
	require.Equal(t, []int64{200}, store.GetConfig(100).RequiredFields[0].GetIndexIds())

	// 1. Steady-state AlterLoadConfig (rg1: 1->1): both expectedIndexes and currentIndexes
	// retain -101 alongside idx1 (1000 + 250 + 300 = 1550), so delta is 0.
	steadyReq := &job.AlterLoadConfigRequest{
		CollectionInfo: coll,
		Current:        qviewsCurrentLoadConfig(store.GetConfig(100)),
		Expected: job.ExpectedLoadConfig{
			ExpectedPartitionIDs:  []int64{10},
			ExpectedReplicaNumber: map[string]int{"rg1": 1},
		},
	}
	usage, err := s.requiredLoadResourceByRG(t.Context(), steadyReq)
	require.NoError(t, err)
	require.Zero(t, usage["rg1"].memoryBytes)

	// 2. Showing idx2 adds only idx2 (700) without falsely charging -101 as new growth.
	idx2.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "true"}}
	usage, err = s.requiredLoadResourceByRG(t.Context(), steadyReq)
	require.NoError(t, err)
	require.Equal(t, autoscaleResourceUsage{memoryBytes: 700}, usage["rg1"])

	// 3. Scaling out (rg1: 1->2) after both user indexes are active charges one full replica
	// including the implicit PK lookup index (1000 + 250 + 300 + 700 = 2250).
	require.NoError(t, loadmgr.NewCollectionLoadManager(store, nil, nil).RefreshIndexes(t.Context(), 100))
	scaleOutReq := &job.AlterLoadConfigRequest{
		CollectionInfo: coll,
		Current:        qviewsCurrentLoadConfig(store.GetConfig(100)),
		Expected: job.ExpectedLoadConfig{
			ExpectedPartitionIDs:  []int64{10},
			ExpectedReplicaNumber: map[string]int{"rg1": 2},
		},
	}
	usage, err = s.requiredLoadResourceByRG(t.Context(), scaleOutReq)
	require.NoError(t, err)
	require.Equal(t, autoscaleResourceUsage{memoryBytes: 2250}, usage["rg1"])

	// 4. Import precheck with empty RequiredFields still accounts for -101 (1000 + 250 = 1250),
	// matching QueryNode's unconditional physical loading of live PK lookup artifacts, while
	// excluding unselected user indexes.
	emptyCfg := &loadmgr.LoadConfig{
		CollectionID: 100,
		PartitionIDs: []int64{10},
		Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1, ResourceGroup: "rg1"}},
	}
	importUsage, err := s.requiredImportLoadResourceByRG(t.Context(), coll, emptyCfg, []int64{500})
	require.NoError(t, err)
	require.Equal(t, autoscaleResourceUsage{memoryBytes: 1250}, importUsage["rg1"])
}

func TestPrepareAutoLoadRequestSkipsInvisibleAndSelectsSmallestIndexID(t *testing.T) {
	mockMix := mocks.NewMixCoord(t)
	mockMix.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{
		Status: merr.Success(),
		IndexInfos: []*indexpb.IndexInfo{
			// Invisible vector index must be ignored.
			{
				FieldID:     101,
				IndexID:     10,
				IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}},
			},
			// Multiple visible scalar indexes on field 102 -> deterministic smallest IndexID (20).
			{FieldID: 102, IndexID: 30},
			{FieldID: 102, IndexID: 20},
			{
				FieldID:     102,
				IndexID:     5,
				IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}},
			},
			// Visible vector index on field 103.
			{FieldID: 103, IndexID: 40},
		},
	}, nil)

	s := &Server{mixCoord: mockMix}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec_disabled", DataType: schemapb.DataType_FloatVector},
			{FieldID: 102, Name: "scalar", DataType: schemapb.DataType_Int64},
			{FieldID: 103, Name: "vec_ok", DataType: schemapb.DataType_FloatVector},
		},
	}

	// Disabled vector index on field 101 causes unindexed vector error.
	_, err := s.prepareAutoLoadRequest(t.Context(), &milvuspb.DescribeCollectionResponse{
		CollectionID: 1,
		Schema:       schema,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "vec_disabled")

	// With only vec_ok as vector field, prepareAutoLoadRequest succeeds and picks smallest enabled IndexID (20) on field 102.
	schema.Fields = []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 102, Name: "scalar", DataType: schemapb.DataType_Int64},
		{FieldID: 103, Name: "vec_ok", DataType: schemapb.DataType_FloatVector},
	}
	loadReq, err := s.prepareAutoLoadRequest(t.Context(), &milvuspb.DescribeCollectionResponse{
		DbId:         2,
		CollectionID: 1,
		Schema:       schema,
	})
	require.NoError(t, err)
	require.Equal(t, map[int64]int64{102: 20, 103: 40}, loadReq.GetFieldIndexID())
}

func TestEqualAlterLoadConfigHeadersIgnoresIndexIDAndFieldOrder(t *testing.T) {
	a := &messagespb.AlterLoadConfigMessageHeader{
		CollectionId: 100,
		PartitionIds: []int64{10},
		RequiredFields: []*messagespb.LoadFieldConfig{
			{FieldId: 102, IndexId: 300},
			{FieldId: 101, IndexId: 200},
		},
		LoadFields: []*messagespb.LoadFieldConfig{
			{FieldId: 102, IndexId: 300},
			{FieldId: 101, IndexId: 200},
		},
	}
	b := &messagespb.AlterLoadConfigMessageHeader{
		CollectionId: 100,
		PartitionIds: []int64{10},
		RequiredFields: []*messagespb.LoadFieldConfig{
			{FieldId: 101},
			{FieldId: 102},
		},
		LoadFields: []*messagespb.LoadFieldConfig{
			{FieldId: 101, IndexId: 201},
			{FieldId: 102},
		},
	}
	require.True(t, job.EqualAlterLoadConfigHeaders(a, b))

	c := &messagespb.AlterLoadConfigMessageHeader{
		CollectionId: 100,
		PartitionIds: []int64{10},
		RequiredFields: []*messagespb.LoadFieldConfig{
			{FieldId: 101},
			{FieldId: 102},
		},
		LoadFields: []*messagespb.LoadFieldConfig{
			{FieldId: 101},
		},
	}
	require.False(t, job.EqualAlterLoadConfigHeaders(a, c))
}
