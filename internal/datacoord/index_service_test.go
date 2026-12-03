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

package datacoord

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	mockkv "github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_balancer"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func initStreamingSystem(t *testing.T) {
	// DDL-only fixtures have no loaded collections. Index callbacks still use
	// the real load owner to decide whether a new requirements version is needed.
	// In-memory load-config catalog: the etcd-backed dependency would block for the
	// full dial timeout in a unit-test environment without etcd.
	mockMetaKv := mockkv.NewMetaKv(t)
	mockMetaKv.EXPECT().WalkWithPrefix(mock.Anything, "coord/load_info/", mock.Anything, mock.Anything).
		Return(nil).Maybe()
	configs, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgr.LoadConfigStoreDependencies{
		Catalog: catalogkv.NewCollectionLoadInfoCatalog(mockMetaKv),
		AllocateVersion: func(context.Context) (uint64, error) {
			return 1, nil
		},
	})
	require.NoError(t, err)
	previous := qvresource.Resource()
	qvresource.Init(&qvresource.Resources{
		LoadConfigs: configs,
		LoadManager: loadmgr.NewCollectionLoadManager(configs, nil, nil),
	})
	t.Cleanup(func() { qvresource.Init(previous) })

	registry.ResetRegistration()
	wal := mock_streaming.NewMockWALAccesser(t)
	wal.EXPECT().ControlChannel().Return(funcutil.GetControlChannel("by-dev-rootcoord-dml_0")).Maybe()
	streaming.SetWALForTest(wal)

	bapi := mock_broadcaster.NewMockBroadcastAPI(t)
	bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
		results := make(map[string]*message.AppendResult)
		for _, vchannel := range msg.BroadcastHeader().VChannels {
			results[vchannel] = &message.AppendResult{
				MessageID:              rmq.NewRmqID(1),
				TimeTick:               tsoutil.ComposeTSByTime(time.Now()),
				LastConfirmedMessageID: rmq.NewRmqID(1),
			}
		}
		retry.Do(context.Background(), func() error {
			return registry.CallMessageAckCallback(context.Background(), msg, results)
		}, retry.AttemptAlways())
		return &types.BroadcastAppendResult{}, nil
	}).Maybe()
	bapi.EXPECT().Close().Return().Maybe()

	mb := mock_broadcaster.NewMockBroadcaster(t)
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything).Return(bapi, nil).Maybe()
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything, mock.Anything).Return(bapi, nil).Maybe()
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(bapi, nil).Maybe()
	mb.EXPECT().Close().Return().Maybe()
	broadcast.ResetBroadcaster()
	broadcast.Register(mb)
	t.Cleanup(broadcast.ResetBroadcaster)

	snmanager.ResetStreamingNodeManager()
	b := mock_balancer.NewMockBalancer(t)
	b.EXPECT().AllocVirtualChannels(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, param balancer.AllocVChannelParam) ([]string, error) {
		vchannels := make([]string, 0, param.Num)
		for i := 0; i < param.Num; i++ {
			vchannels = append(vchannels, funcutil.GetVirtualChannel(fmt.Sprintf("by-dev-rootcoord-dml_%d_100v0", i), param.CollectionID, i))
		}
		return vchannels, nil
	}).Maybe()
	b.EXPECT().WatchChannelAssignments(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, callback balancer.WatchChannelAssignmentsCallback) error {
		<-ctx.Done()
		return ctx.Err()
	}).Maybe()
	b.EXPECT().Close().Return().Maybe()
	balance.Register(b)
	channel.ResetStaticPChannelStatsManager()
	channel.RecoverPChannelStatsManager([]string{})
}

func TestServerId(t *testing.T) {
	s := &Server{session: &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 0}}}
	assert.Equal(t, int64(0), s.serverID())
}

func TestServer_CreateIndex(t *testing.T) {
	initStreamingSystem(t)

	var (
		collID  = UniqueID(1)
		fieldID = UniqueID(10)
		// indexID    = UniqueID(100)
		typeParams = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "128",
			},
		}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "IVF_FLAT",
			},
		}
		req = &indexpb.CreateIndexRequest{
			CollectionID:    collID,
			FieldID:         fieldID,
			IndexName:       "",
			TypeParams:      typeParams,
			IndexParams:     indexParams,
			Timestamp:       100,
			IsAutoIndex:     false,
			UserIndexParams: indexParams,
		}
		ctx = context.Background()
	)

	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil).Maybe()
	catalog.EXPECT().List(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()

	mock0Allocator := meta.NewMockAllocator(t)

	metaStore := metacache.NewMetaStore(catalog)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID:             collID,
		Partitions:     nil,
		StartPositions: nil,
		Properties:     nil,
		CreatedAt:      0,
	})

	indexMeta := index.NewSegmentIndexMeta(catalog)
	s := &Server{
		meta: &meta.Meta{
			MetaStore:    metaStore,
			IndexCatalog: indexMeta,
		},
		domainMetas:     domainMetas{indexMeta: indexMeta},
		allocator:       mock0Allocator,
		notifyIndexChan: make(chan UniqueID, 1),
	}
	RegisterDDLCallbacks(s)

	s.stateCode.Store(commonpb.StateCode_Healthy)

	b := mocks.NewMixCoord(t)

	t.Run("collection not found", func(t *testing.T) {
		metaStore.RemoveCollection(collID)

		s.broker = broker.NewCoordinatorBroker(b)
		s.ddl = newDDLCallbacks(s)
		resp, err := s.CreateIndex(ctx, req)
		assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrCollectionNotFound)
	})

	metaStore.PutCollection(&meta.CollectionInfo{
		ID: collID,
		Schema: &schemapb.CollectionSchema{
			Name:        "test_index",
			Description: "test index",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:        0,
					Name:           "pk",
					IsPrimaryKey:   false,
					Description:    "",
					DataType:       schemapb.DataType_Int64,
					TypeParams:     nil,
					IndexParams:    nil,
					AutoID:         false,
					State:          0,
					ElementType:    0,
					DefaultValue:   nil,
					IsDynamic:      false,
					IsPartitionKey: false,
				},
				{
					FieldID:        fieldID,
					Name:           "FieldFloatVector",
					IsPrimaryKey:   false,
					Description:    "",
					DataType:       schemapb.DataType_FloatVector,
					TypeParams:     nil,
					IndexParams:    nil,
					AutoID:         false,
					State:          0,
					ElementType:    0,
					DefaultValue:   nil,
					IsDynamic:      false,
					IsPartitionKey: false,
				},
				{
					FieldID:        fieldID + 1,
					Name:           "json",
					IsPrimaryKey:   false,
					Description:    "",
					DataType:       schemapb.DataType_JSON,
					TypeParams:     nil,
					IndexParams:    nil,
					AutoID:         false,
					State:          0,
					ElementType:    0,
					DefaultValue:   nil,
					IsDynamic:      false,
					IsPartitionKey: false,
				},
			},
			EnableDynamicField: false,
		},
	})

	t.Run("success", func(t *testing.T) {
		resp, err := s.CreateIndex(ctx, req)
		assert.NoError(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("test json path", func(t *testing.T) {
		req := &indexpb.CreateIndexRequest{
			CollectionID:    collID,
			FieldID:         fieldID + 1,
			IndexName:       "",
			TypeParams:      typeParams,
			IndexParams:     indexParams,
			Timestamp:       100,
			IsAutoIndex:     false,
			UserIndexParams: indexParams,
		}
		req.IndexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.JSONPathKey,
				Value: "json",
			},
			{
				Key:   common.JSONCastTypeKey,
				Value: "double",
			},
			{
				Key:   common.IndexTypeKey,
				Value: "INVERTED",
			},
		}
		resp, err := s.CreateIndex(ctx, req)
		assert.NoError(t, merr.CheckRPCCall(resp, err))

		indexes := s.indexMeta.GetFieldIndexes(req.GetCollectionID(), req.GetFieldID(), req.GetIndexName())
		assert.Equal(t, 1, len(indexes))
		jsonPath, err := funcutil.GetAttrByKeyFromRepeatedKV(common.JSONPathKey, indexes[0].IndexParams)
		assert.NoError(t, err)
		assert.Equal(t, "", jsonPath)
	})

	t.Run("success with index exist", func(t *testing.T) {
		req.IndexName = ""
		resp, err := s.CreateIndex(ctx, req)
		assert.NoError(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("existing index still rejects invalid runtime params", func(t *testing.T) {
		invalidRetry := &indexpb.CreateIndexRequest{
			CollectionID: collID,
			FieldID:      fieldID,
			IndexName:    req.GetIndexName(),
			TypeParams:   typeParams,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
				{Key: common.EvictableKey, Value: "garbage"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
				{Key: common.EvictableKey, Value: "garbage"},
			},
			Timestamp: 100,
		}
		resp, err := s.CreateIndex(ctx, invalidRetry)
		assert.Error(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("server not healthy", func(t *testing.T) {
		s.stateCode.Store(commonpb.StateCode_Abnormal)
		resp, err := s.CreateIndex(ctx, req)
		assert.Error(t, merr.CheckRPCCall(resp, err))
	})

	req.IndexName = "FieldFloatVector"
	t.Run("index not consistent", func(t *testing.T) {
		s.stateCode.Store(commonpb.StateCode_Healthy)
		req.FieldID++
		resp, err := s.CreateIndex(ctx, req)
		assert.Error(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("alloc ID fail", func(t *testing.T) {
		req.FieldID = fieldID
		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocID(mock.Anything).Return(0, errors.New("mock")).Maybe()
		alloc.EXPECT().AllocTimestamp(mock.Anything).Return(0, nil).Maybe()
		s.allocator = alloc
		s.indexMeta.Indexes = map[UniqueID]map[UniqueID]*model.Index{}
		resp, err := s.CreateIndex(ctx, req)
		assert.Error(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("disk index", func(t *testing.T) {
		s.allocator = mock0Allocator
		s.indexMeta.Indexes = map[UniqueID]map[UniqueID]*model.Index{}
		req.IndexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "DISKANN",
			},
		}
		resp, err := s.CreateIndex(ctx, req)
		assert.NoError(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("disk index with mmap", func(t *testing.T) {
		s.allocator = mock0Allocator
		s.indexMeta.Indexes = map[UniqueID]map[UniqueID]*model.Index{}
		req.IndexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "DISKANN",
			},
			{
				Key:   common.MmapEnabledKey,
				Value: "true",
			},
		}

		resp, err := s.CreateIndex(ctx, req)
		assert.Error(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("save index fail", func(t *testing.T) {
		metakv := mockkv.NewMetaKv(t)
		metakv.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, key string, value string) error {
			if rand.Intn(3) == 0 {
				return errors.New("failed")
			}
			return nil
		}).Maybe()
		metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, kvs map[string]string) error {
			if rand.Intn(3) == 0 {
				return errors.New("failed")
			}
			return nil
		}).Maybe()
		metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
		metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(context.Context, map[string]string, []string, ...predicates.Predicate) error {
				if rand.Intn(3) == 0 {
					return errors.New("failed")
				}
				return nil
			}).Maybe()
		s.indexMeta.Indexes = map[UniqueID]map[UniqueID]*model.Index{}
		failCatalog := &datacoord.Catalog{MetaKv: metakv}
		s.meta.Catalog = failCatalog
		s.indexMeta.Catalog = failCatalog
		req.IndexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "IVF_FLAT",
			},
		}
		resp, err := s.CreateIndex(ctx, req)
		assert.NoError(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("preserve index ID with valid ID", func(t *testing.T) {
		// Reset catalog and allocator
		s.meta.Catalog = catalog
		s.indexMeta.Catalog = catalog
		s.allocator = mock0Allocator
		s.indexMeta.Indexes = map[UniqueID]map[UniqueID]*model.Index{}

		preservedIndexID := int64(12345)
		req := &indexpb.CreateIndexRequest{
			CollectionID:    collID,
			FieldID:         fieldID,
			IndexName:       "preserved_index",
			TypeParams:      typeParams,
			IndexParams:     indexParams,
			Timestamp:       100,
			IsAutoIndex:     false,
			UserIndexParams: indexParams,
			PreserveIndexId: true,
			IndexId:         preservedIndexID,
		}

		resp, err := s.CreateIndex(ctx, req)
		assert.NoError(t, merr.CheckRPCCall(resp, err))

		// Verify the index was created with the preserved ID
		indexes := s.indexMeta.GetFieldIndexes(collID, fieldID, "preserved_index")
		assert.Equal(t, 1, len(indexes))
		assert.Equal(t, preservedIndexID, indexes[0].IndexID)
	})

	t.Run("preserve index ID with invalid ID (zero)", func(t *testing.T) {
		s.indexMeta.Indexes = map[UniqueID]map[UniqueID]*model.Index{}

		req := &indexpb.CreateIndexRequest{
			CollectionID:    collID,
			FieldID:         fieldID,
			IndexName:       "invalid_preserved_index",
			TypeParams:      typeParams,
			IndexParams:     indexParams,
			Timestamp:       100,
			IsAutoIndex:     false,
			UserIndexParams: indexParams,
			PreserveIndexId: true,
			IndexId:         0, // Invalid ID
		}

		resp, err := s.CreateIndex(ctx, req)
		assert.Error(t, merr.CheckRPCCall(resp, err))
		assert.Contains(t, resp.GetReason(), "index_id must be positive")
	})

	t.Run("preserve index ID with invalid ID (negative)", func(t *testing.T) {
		s.indexMeta.Indexes = map[UniqueID]map[UniqueID]*model.Index{}

		req := &indexpb.CreateIndexRequest{
			CollectionID:    collID,
			FieldID:         fieldID,
			IndexName:       "negative_preserved_index",
			TypeParams:      typeParams,
			IndexParams:     indexParams,
			Timestamp:       100,
			IsAutoIndex:     false,
			UserIndexParams: indexParams,
			PreserveIndexId: true,
			IndexId:         -100, // Invalid negative ID
		}

		resp, err := s.CreateIndex(ctx, req)
		assert.Error(t, merr.CheckRPCCall(resp, err))
		assert.Contains(t, resp.GetReason(), "index_id must be positive")
	})

	t.Run("normal index creation without preserve", func(t *testing.T) {
		// Verify normal path still works (without PreserveIndexId)
		s.meta.Catalog = catalog
		s.indexMeta.Catalog = catalog
		s.indexMeta.Indexes = map[UniqueID]map[UniqueID]*model.Index{}

		req := &indexpb.CreateIndexRequest{
			CollectionID:    collID,
			FieldID:         fieldID,
			IndexName:       "normal_index",
			TypeParams:      typeParams,
			IndexParams:     indexParams,
			Timestamp:       100,
			IsAutoIndex:     false,
			UserIndexParams: indexParams,
			PreserveIndexId: false, // Normal allocation
		}

		resp, err := s.CreateIndex(ctx, req)
		assert.NoError(t, merr.CheckRPCCall(resp, err))

		// Verify the index was created with an allocated ID (not zero)
		indexes := s.indexMeta.GetFieldIndexes(collID, fieldID, "normal_index")
		assert.Equal(t, 1, len(indexes))
		assert.NotEqual(t, int64(0), indexes[0].IndexID)
	})
}

func TestSortParamsByKey(t *testing.T) {
	kv := func(k, v string) *commonpb.KeyValuePair { return &commonpb.KeyValuePair{Key: k, Value: v} }
	tests := []struct {
		name string
		from []*commonpb.KeyValuePair
		edit func(from []*commonpb.KeyValuePair) []*commonpb.KeyValuePair
		want []*commonpb.KeyValuePair
	}{
		{
			name: "update",
			from: []*commonpb.KeyValuePair{kv("M", "16"), kv("index_type", "HNSW"), kv("efConstruction", "200")},
			edit: func(from []*commonpb.KeyValuePair) []*commonpb.KeyValuePair {
				return index.UpdateParams(from, []*commonpb.KeyValuePair{kv(common.MmapEnabledKey, "true")})
			},
			want: []*commonpb.KeyValuePair{kv("M", "16"), kv("efConstruction", "200"), kv("index_type", "HNSW"), kv(common.MmapEnabledKey, "true")},
		},
		{
			name: "delete",
			from: []*commonpb.KeyValuePair{kv(common.MmapEnabledKey, "true"), kv("index_type", "HNSW"), kv("M", "16")},
			edit: func(from []*commonpb.KeyValuePair) []*commonpb.KeyValuePair {
				return index.DeleteParams(from, []string{common.MmapEnabledKey})
			},
			want: []*commonpb.KeyValuePair{kv("M", "16"), kv("index_type", "HNSW")},
		},
		{
			name: "delete all",
			from: []*commonpb.KeyValuePair{kv(common.MmapEnabledKey, "true")},
			edit: func(from []*commonpb.KeyValuePair) []*commonpb.KeyValuePair {
				return index.DeleteParams(from, []string{common.MmapEnabledKey})
			},
			want: []*commonpb.KeyValuePair{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Map iteration makes the rebuilt order random; repeat so an
			// unsorted result would show up.
			for i := 0; i < 20; i++ {
				got := tt.edit(tt.from)
				sortParamsByKey(got)
				require.Len(t, got, len(tt.want))
				for j := range got {
					assert.Equal(t, tt.want[j].GetKey(), got[j].GetKey())
					assert.Equal(t, tt.want[j].GetValue(), got[j].GetValue())
				}
			}
		})
	}
}

func TestServer_AlterIndex(t *testing.T) {
	initStreamingSystem(t)
	var (
		collID       = UniqueID(1)
		partID       = UniqueID(2)
		fieldID      = UniqueID(10)
		indexID      = UniqueID(100)
		segID        = UniqueID(1000)
		invalidSegID = UniqueID(1001)
		buildID      = UniqueID(10000)
		indexName    = "default_idx"
		typeParams   = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "128",
			},
		}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "IVF_FLAT",
			},
		}
		createTS = uint64(1000)
		ctx      = context.Background()
		req      = &indexpb.AlterIndexRequest{
			CollectionID: collID,
			IndexName:    "default_idx",
			Params: []*commonpb.KeyValuePair{{
				Key:   common.MmapEnabledKey,
				Value: "true",
			}},
		}
	)

	catalog := catalogmocks.NewGenericCatalog(t)
	catalogmocks.ExpectSaves(catalog, metastore.IndexType, nil)

	mock0Allocator := meta.NewMockAllocator(t)

	indexMeta := &index.IndexMeta{
		Catalog: catalog,
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collID: {
				// finished
				indexID: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID,
					IndexID:         indexID,
					IndexName:       indexName,
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// deleted
				indexID + 1: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 1,
					IndexID:         indexID + 1,
					IndexName:       indexName + "_1",
					IsDeleted:       true,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// unissued
				indexID + 2: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 2,
					IndexID:         indexID + 2,
					IndexName:       indexName + "_2",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// inProgress
				indexID + 3: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 3,
					IndexID:         indexID + 3,
					IndexName:       indexName + "_3",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// failed
				indexID + 4: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 4,
					IndexID:         indexID + 4,
					IndexName:       indexName + "_4",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// unissued
				indexID + 5: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 5,
					IndexID:         indexID + 5,
					IndexName:       indexName + "_5",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	segIdx1 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx1.Insert(indexID, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID,
		BuildID:             buildID,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIdx1.Insert(indexID+1, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID + 1,
		BuildID:             buildID + 1,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIdx1.Insert(indexID+3, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID + 3,
		BuildID:             buildID + 3,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_InProgress,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIdx1.Insert(indexID+4, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID + 4,
		BuildID:             buildID + 4,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Failed,
		FailReason:          "mock failed",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIdx1.Insert(indexID+5, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID + 5,
		BuildID:             buildID + 5,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Unissued,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	indexMeta.SegmentIndexes.Insert(segID, segIdx1)

	segIdx2 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx2.Insert(indexID, &model.SegmentIndex{
		SegmentID:      segID - 1,
		CollectionID:   collID,
		PartitionID:    partID,
		NumRows:        10000,
		IndexID:        indexID,
		BuildID:        buildID,
		NodeID:         0,
		IndexVersion:   1,
		IndexState:     commonpb.IndexState_Finished,
		CreatedUTCTime: createTS,
	})
	segIdx2.Insert(indexID+1, &model.SegmentIndex{
		SegmentID:      segID - 1,
		CollectionID:   collID,
		PartitionID:    partID,
		NumRows:        10000,
		IndexID:        indexID + 1,
		BuildID:        buildID + 1,
		NodeID:         0,
		IndexVersion:   1,
		IndexState:     commonpb.IndexState_Finished,
		CreatedUTCTime: createTS,
	})
	segIdx2.Insert(indexID+3, &model.SegmentIndex{
		SegmentID:      segID - 1,
		CollectionID:   collID,
		PartitionID:    partID,
		NumRows:        10000,
		IndexID:        indexID + 3,
		BuildID:        buildID + 3,
		NodeID:         0,
		IndexVersion:   1,
		IndexState:     commonpb.IndexState_InProgress,
		CreatedUTCTime: createTS,
	})
	segIdx2.Insert(indexID+4, &model.SegmentIndex{
		SegmentID:      segID - 1,
		CollectionID:   collID,
		PartitionID:    partID,
		NumRows:        10000,
		IndexID:        indexID + 4,
		BuildID:        buildID + 4,
		NodeID:         0,
		IndexVersion:   1,
		IndexState:     commonpb.IndexState_Failed,
		FailReason:     "mock failed",
		CreatedUTCTime: createTS,
	})
	segIdx2.Insert(indexID+5, &model.SegmentIndex{
		SegmentID:      segID - 1,
		CollectionID:   collID,
		PartitionID:    partID,
		NumRows:        10000,
		IndexID:        indexID + 5,
		BuildID:        buildID + 5,
		NodeID:         0,
		IndexVersion:   1,
		IndexState:     commonpb.IndexState_Finished,
		CreatedUTCTime: createTS,
	})
	indexMeta.SegmentIndexes.Insert(segID-1, segIdx2)

	mockHandler := meta.NewNMockHandler(t)

	mockGetCollectionInfo := func() {
		mockHandler.EXPECT().GetCollection(mock.Anything, collID).Return(&meta.CollectionInfo{
			ID: collID,
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:  fieldID,
						Name:     "FieldFloatVector",
						DataType: schemapb.DataType_FloatVector,
					},
				},
			},
		}, nil).Once()
	}
	b := broker.NewMockBroker(t)

	s := &Server{
		meta: &meta.Meta{
			MetaStore:    metacache.NewMetaStore(catalog),
			IndexCatalog: indexMeta,
			Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{
				invalidSegID: {
					SegmentInfo: &datapb.SegmentInfo{
						ID:             invalidSegID,
						CollectionID:   collID,
						PartitionID:    partID,
						NumOfRows:      10000,
						State:          commonpb.SegmentState_Flushed,
						MaxRowNum:      65536,
						LastExpireTime: createTS,
						Stats:          &datapb.Statistics{TimestampFrom: createTS, TimestampTo: createTS},
						StartPosition: &msgpb.MsgPosition{
							// timesamp > index start time, will be filtered out
							Timestamp: createTS + 1,
						},
					},
				},
				segID: {
					SegmentInfo: &datapb.SegmentInfo{
						ID:             segID,
						CollectionID:   collID,
						PartitionID:    partID,
						NumOfRows:      10000,
						State:          commonpb.SegmentState_Flushed,
						MaxRowNum:      65536,
						LastExpireTime: createTS,
						Stats:          &datapb.Statistics{TimestampFrom: createTS, TimestampTo: createTS},
						StartPosition: &msgpb.MsgPosition{
							Timestamp: createTS,
						},
						CreatedByCompaction: true,
						CompactionFrom:      []int64{segID - 1},
					},
				},
				segID - 1: {
					SegmentInfo: &datapb.SegmentInfo{
						ID:             segID - 1,
						CollectionID:   collID,
						PartitionID:    partID,
						NumOfRows:      10000,
						State:          commonpb.SegmentState_Dropped,
						MaxRowNum:      65536,
						LastExpireTime: createTS,
						Stats:          &datapb.Statistics{TimestampFrom: createTS, TimestampTo: createTS},
						StartPosition: &msgpb.MsgPosition{
							Timestamp: createTS,
						},
					},
				},
			}),
		},
		domainMetas:     domainMetas{indexMeta: indexMeta},
		allocator:       mock0Allocator,
		notifyIndexChan: make(chan UniqueID, 1),
		handler:         mockHandler,
		broker:          b,
	}
	seedCollections(s, &meta.CollectionInfo{ID: collID, DatabaseName: "test_db", Schema: &schemapb.CollectionSchema{Name: "test_collection"}})
	RegisterDDLCallbacks(s)

	t.Run("server not available", func(t *testing.T) {
		s.stateCode.Store(commonpb.StateCode_Initializing)
		resp, err := s.AlterIndex(ctx, req)
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrServiceNotReady)
	})

	s.stateCode.Store(commonpb.StateCode_Healthy)

	t.Run("mmap_unsupported", func(t *testing.T) {
		mockGetCollectionInfo()
		indexParams[0].Value = "GPU_CAGRA"

		resp, err := s.AlterIndex(ctx, req)
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

		indexParams[0].Value = "IVF_FLAT"
	})

	t.Run("vector_visible_false_rejected", func(t *testing.T) {
		mockGetCollectionInfo()
		hideVecReq := &indexpb.AlterIndexRequest{
			CollectionID: collID,
			IndexName:    indexName,
			Params:       []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}},
		}
		resp, err := s.AlterIndex(ctx, hideVecReq)
		assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
		assert.Contains(t, resp.GetReason(), "hiding vector index")
	})

	t.Run("param_value_invalied", func(t *testing.T) {
		mockGetCollectionInfo()
		req.Params[0].Value = "abc"
		resp, err := s.AlterIndex(ctx, req)
		assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

		req.Params[0].Value = "true"
	})

	t.Run("delete_params", func(t *testing.T) {
		// One for AlterIndex, one for the DescribeIndex below: segID carries a
		// CompactionFrom, so DescribeIndex projects the query frontier and
		// resolves the collection a second time.
		mockGetCollectionInfo()
		mockGetCollectionInfo()
		deleteReq := &indexpb.AlterIndexRequest{
			CollectionID: collID,
			IndexName:    indexName,
			DeleteKeys:   []string{common.MmapEnabledKey},
		}
		resp, err := s.AlterIndex(ctx, deleteReq)
		assert.NoError(t, merr.CheckRPCCall(resp, err))

		describeResp, err := s.DescribeIndex(ctx, &indexpb.DescribeIndexRequest{
			CollectionID: collID,
			IndexName:    indexName,
			Timestamp:    createTS,
		})
		assert.NoError(t, merr.CheckRPCCall(describeResp, err))
		for _, param := range describeResp.IndexInfos[0].GetUserIndexParams() {
			assert.NotEqual(t, common.MmapEnabledKey, param.GetKey())
		}
	})
	t.Run("evictable_param", func(t *testing.T) {
		mockGetCollectionInfo()
		evictableReq := &indexpb.AlterIndexRequest{
			CollectionID: collID,
			IndexName:    indexName,
			Params: []*commonpb.KeyValuePair{{
				Key:   common.EvictableKey,
				Value: "false",
			}},
		}
		resp, err := s.AlterIndex(ctx, evictableReq)
		assert.NoError(t, merr.CheckRPCCall(resp, err))

		mockGetCollectionInfo() // DescribeIndex resolves the query frontier.
		describeResp, err := s.DescribeIndex(ctx, &indexpb.DescribeIndexRequest{
			CollectionID: collID,
			IndexName:    indexName,
			Timestamp:    createTS,
		})
		assert.NoError(t, merr.CheckRPCCall(describeResp, err))
		evictable, ok := common.IsEvictableEnabled(describeResp.IndexInfos[0].GetUserIndexParams()...)
		assert.True(t, ok)
		assert.False(t, evictable)
	})
	t.Run("invalid_evictable_param", func(t *testing.T) {
		mockGetCollectionInfo()
		evictableReq := &indexpb.AlterIndexRequest{
			CollectionID: collID,
			IndexName:    indexName,
			Params: []*commonpb.KeyValuePair{{
				Key:   common.EvictableKey,
				Value: "not-bool",
			}},
		}
		resp, err := s.AlterIndex(ctx, evictableReq)
		assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
	})
	t.Run("delete_evictable_param", func(t *testing.T) {
		mockGetCollectionInfo()
		deleteReq := &indexpb.AlterIndexRequest{
			CollectionID: collID,
			IndexName:    indexName,
			DeleteKeys:   []string{common.EvictableKey},
		}
		resp, err := s.AlterIndex(ctx, deleteReq)
		assert.NoError(t, merr.CheckRPCCall(resp, err))

		mockGetCollectionInfo() // DescribeIndex resolves the query frontier.
		describeResp, err := s.DescribeIndex(ctx, &indexpb.DescribeIndexRequest{
			CollectionID: collID,
			IndexName:    indexName,
			Timestamp:    createTS,
		})
		assert.NoError(t, merr.CheckRPCCall(describeResp, err))
		_, ok := common.IsEvictableEnabled(describeResp.IndexInfos[0].GetUserIndexParams()...)
		assert.False(t, ok)
	})
	t.Run("update_and_delete_params", func(t *testing.T) {
		// rejected before handler.GetCollection, so nothing to arm
		updateAndDeleteReq := &indexpb.AlterIndexRequest{
			CollectionID: collID,
			IndexName:    indexName,
			Params: []*commonpb.KeyValuePair{
				{
					Key:   common.MmapEnabledKey,
					Value: "true",
				},
			},
			DeleteKeys: []string{common.MmapEnabledKey},
		}
		resp, err := s.AlterIndex(ctx, updateAndDeleteReq)
		assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
	})

	t.Run("success", func(t *testing.T) {
		mockGetCollectionInfo()
		mockGetCollectionInfo()
		resp, err := s.AlterIndex(ctx, req)
		assert.NoError(t, merr.CheckRPCCall(resp, err))

		describeResp, err := s.DescribeIndex(ctx, &indexpb.DescribeIndexRequest{
			CollectionID: collID,
			IndexName:    "default_idx",
			Timestamp:    createTS,
		})
		assert.NoError(t, merr.CheckRPCCall(describeResp, err))
		enableMmap, ok := common.IsMmapDataEnabled(describeResp.IndexInfos[0].GetUserIndexParams()...)
		assert.True(t, enableMmap, "indexInfo: %+v", describeResp.IndexInfos[0])
		assert.True(t, ok)
	})
}

func TestServer_GetIndexState(t *testing.T) {
	var (
		collID     = UniqueID(1)
		partID     = UniqueID(2)
		fieldID    = UniqueID(10)
		indexID    = UniqueID(100)
		segID      = UniqueID(1000)
		buildID    = UniqueID(10000)
		indexName  = "default_idx"
		typeParams = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "128",
			},
		}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "IVF_FLAT",
			},
		}
		createTS = uint64(1000)
		ctx      = context.Background()
		req      = &indexpb.GetIndexStateRequest{
			CollectionID: collID,
			IndexName:    "",
		}
	)
	mock0Allocator := meta.NewMockAllocator(t)
	im := index.NewSegmentIndexMeta(&datacoord.Catalog{MetaKv: mockkv.NewMetaKv(t)})
	s := &Server{
		meta: &meta.Meta{
			MetaStore: metacache.NewMetaStore(&datacoord.Catalog{MetaKv: mockkv.NewMetaKv(t)}),
		},
		domainMetas:     domainMetas{indexMeta: im},
		allocator:       mock0Allocator,
		notifyIndexChan: make(chan UniqueID, 1),
	}

	t.Run("server not available", func(t *testing.T) {
		s.stateCode.Store(commonpb.StateCode_Initializing)
		resp, err := s.GetIndexState(ctx, req)
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
	})

	s.stateCode.Store(commonpb.StateCode_Healthy)
	t.Run("index not found", func(t *testing.T) {
		resp, err := s.GetIndexState(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_IndexNotExist, resp.GetStatus().GetErrorCode())
	})

	segments := map[UniqueID]*meta.SegmentInfo{
		segID: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:             segID,
				CollectionID:   collID,
				PartitionID:    partID,
				InsertChannel:  "",
				NumOfRows:      10250,
				State:          commonpb.SegmentState_Flushed,
				MaxRowNum:      65536,
				LastExpireTime: createTS - 1,
				Stats:          &datapb.Statistics{TimestampFrom: createTS - 1, TimestampTo: createTS - 1},
				StartPosition: &msgpb.MsgPosition{
					Timestamp: createTS - 1,
				},
			},
			LastFlushTime:   time.Time{},
			IsCompacting:    false,
			LastWrittenTime: time.Time{},
		},
	}
	stateStore1 := metacache.NewMetaStore(&datacoord.Catalog{MetaKv: mockkv.NewMetaKv(t)})
	im = &index.IndexMeta{
		Catalog: &datacoord.Catalog{MetaKv: mockkv.NewMetaKv(t)},
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collID: {
				indexID: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID,
					IndexID:         indexID,
					IndexName:       indexName,
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	s.meta = &meta.Meta{
		MetaStore: stateStore1,
		Segments:  meta.NewSegmentsInfo(stateStore1),
	}
	s.indexMeta = im
	for id, segment := range segments {
		s.meta.Segments.SetSegment(id, segment)
	}

	t.Run("index state is unissued", func(t *testing.T) {
		resp, err := s.GetIndexState(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.Equal(t, commonpb.IndexState_InProgress, resp.GetState())
	})

	segments = map[UniqueID]*meta.SegmentInfo{
		segID: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:             segID,
				CollectionID:   collID,
				PartitionID:    partID,
				InsertChannel:  "",
				NumOfRows:      10250,
				State:          commonpb.SegmentState_Flushed,
				MaxRowNum:      65536,
				LastExpireTime: createTS - 1,
				Stats:          &datapb.Statistics{TimestampFrom: createTS - 1, TimestampTo: createTS - 1},
				StartPosition: &msgpb.MsgPosition{
					Timestamp: createTS - 1,
				},
			},
			LastFlushTime:   time.Time{},
			IsCompacting:    false,
			LastWrittenTime: time.Time{},
		},
	}
	stateStore2 := metacache.NewMetaStore(&datacoord.Catalog{MetaKv: mockkv.NewMetaKv(t)})
	im = &index.IndexMeta{
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collID: {
				indexID: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID,
					IndexID:         indexID,
					IndexName:       indexName,
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	s.meta = &meta.Meta{
		MetaStore: stateStore2,
		Segments:  meta.NewSegmentsInfo(stateStore2),
	}
	s.indexMeta = im
	segIdx := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx.Insert(indexID, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             3000,
		IndexID:             indexID,
		BuildID:             buildID,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_IndexStateNone,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	s.indexMeta.SegmentIndexes.Insert(segID, segIdx)
	for id, segment := range segments {
		s.meta.Segments.SetSegment(id, segment)
	}

	t.Run("index state is none", func(t *testing.T) {
		resp, err := s.GetIndexState(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.Equal(t, commonpb.IndexState_IndexStateNone, resp.GetState())
	})

	t.Run("ambiguous index name", func(t *testing.T) {
		s.indexMeta.Indexes[collID][indexID+1] = &model.Index{
			TenantID:        "",
			CollectionID:    collID,
			IndexID:         indexID + 1,
			IndexName:       "default_idx_1",
			IsDeleted:       false,
			CreateTime:      createTS,
			TypeParams:      typeParams,
			IndexParams:     indexParams,
			IsAutoIndex:     false,
			UserIndexParams: nil,
		}
		resp, err := s.GetIndexState(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_UnexpectedError, resp.GetStatus().GetErrorCode())
	})
}

func TestServer_GetSegmentIndexState(t *testing.T) {
	var (
		collID     = UniqueID(1)
		partID     = UniqueID(2)
		fieldID    = UniqueID(10)
		indexID    = UniqueID(100)
		segID      = UniqueID(1000)
		indexName  = "default_idx"
		typeParams = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "128",
			},
		}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "IVF_FLAT",
			},
		}
		createTS = uint64(1000)
		ctx      = context.Background()
		req      = &indexpb.GetSegmentIndexStateRequest{
			CollectionID: collID,
			IndexName:    "",
			SegmentIDs:   []UniqueID{segID},
		}
	)

	mock0Allocator := meta.NewMockAllocator(t)
	indexMeta := index.NewSegmentIndexMeta(&datacoord.Catalog{MetaKv: mockkv.NewMetaKv(t)})

	idxStore := metacache.NewMetaStore(indexMeta.Catalog)
	s := &Server{
		meta: &meta.Meta{
			MetaStore:    idxStore,
			IndexCatalog: indexMeta,
			Segments:     meta.NewSegmentsInfo(idxStore),
		},
		domainMetas:     domainMetas{indexMeta: indexMeta},
		allocator:       mock0Allocator,
		notifyIndexChan: make(chan UniqueID, 1),
	}

	t.Run("server is not available", func(t *testing.T) {
		s.stateCode.Store(commonpb.StateCode_Abnormal)
		resp, err := s.GetSegmentIndexState(ctx, req)
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
	})

	t.Run("no indexes", func(t *testing.T) {
		s.stateCode.Store(commonpb.StateCode_Healthy)
		resp, err := s.GetSegmentIndexState(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_IndexNotExist, resp.GetStatus().GetErrorCode())
	})

	t.Run("unfinished", func(t *testing.T) {
		s.indexMeta.Indexes[collID] = map[UniqueID]*model.Index{
			indexID: {
				TenantID:        "",
				CollectionID:    collID,
				FieldID:         fieldID,
				IndexID:         indexID,
				IndexName:       indexName,
				IsDeleted:       false,
				CreateTime:      createTS,
				TypeParams:      typeParams,
				IndexParams:     indexParams,
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
		}
		s.indexMeta.UpdateSegmentIndex(&model.SegmentIndex{
			SegmentID:           segID,
			CollectionID:        collID,
			PartitionID:         partID,
			NumRows:             10250,
			IndexID:             indexID,
			BuildID:             10,
			NodeID:              0,
			IndexVersion:        1,
			IndexState:          commonpb.IndexState_InProgress,
			FailReason:          "",
			IsDeleted:           false,
			CreatedUTCTime:      createTS,
			IndexFileKeys:       []string{"file1", "file2"},
			IndexSerializedSize: 1025,
			WriteHandoff:        false,
		})
		s.meta.Segments.SetSegment(segID, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            segID,
				CollectionID:  collID,
				PartitionID:   partID,
				InsertChannel: "ch",
			},
			LastFlushTime:   time.Time{},
			IsCompacting:    false,
			LastWrittenTime: time.Time{},
		})

		resp, err := s.GetSegmentIndexState(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})

	t.Run("finish", func(t *testing.T) {
		s.indexMeta.UpdateSegmentIndex(&model.SegmentIndex{
			SegmentID:           segID,
			CollectionID:        collID,
			PartitionID:         partID,
			NumRows:             10250,
			IndexID:             indexID,
			BuildID:             10,
			NodeID:              0,
			IndexVersion:        1,
			IndexState:          commonpb.IndexState_Finished,
			FailReason:          "",
			IsDeleted:           false,
			CreatedUTCTime:      createTS,
			IndexFileKeys:       []string{"file1", "file2"},
			IndexSerializedSize: 1025,
			WriteHandoff:        false,
		})
		resp, err := s.GetSegmentIndexState(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
	})
}

func TestServer_GetIndexBuildProgress(t *testing.T) {
	var (
		collID     = UniqueID(1)
		partID     = UniqueID(2)
		fieldID    = UniqueID(10)
		indexID    = UniqueID(100)
		segID      = UniqueID(1000)
		indexName  = "default_idx"
		typeParams = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "128",
			},
		}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "IVF_FLAT",
			},
		}
		createTS = uint64(1000)
		ctx      = context.Background()
		req      = &indexpb.GetIndexBuildProgressRequest{
			CollectionID: collID,
			IndexName:    "",
		}
	)

	mock0Allocator := meta.NewMockAllocator(t)

	catalogInst := &datacoord.Catalog{MetaKv: mockkv.NewMetaKv(t)}
	bldStore := metacache.NewMetaStore(catalogInst)
	im := index.NewSegmentIndexMeta(catalogInst)
	s := &Server{
		meta: &meta.Meta{
			MetaStore: bldStore,
			Segments:  meta.NewSegmentsInfo(bldStore),
		},
		domainMetas:     domainMetas{indexMeta: im},
		allocator:       mock0Allocator,
		notifyIndexChan: make(chan UniqueID, 1),
	}
	s.meta.IndexCatalog = s.indexMeta
	t.Run("server not available", func(t *testing.T) {
		s.stateCode.Store(commonpb.StateCode_Initializing)
		resp, err := s.GetIndexBuildProgress(ctx, req)
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
	})

	t.Run("no indexes", func(t *testing.T) {
		s.stateCode.Store(commonpb.StateCode_Healthy)
		resp, err := s.GetIndexBuildProgress(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_IndexNotExist, resp.GetStatus().GetErrorCode())
	})

	t.Run("unissued", func(t *testing.T) {
		s.indexMeta.Indexes[collID] = map[UniqueID]*model.Index{
			indexID: {
				TenantID:        "",
				CollectionID:    collID,
				FieldID:         fieldID,
				IndexID:         indexID,
				IndexName:       indexName,
				IsDeleted:       false,
				CreateTime:      createTS,
				TypeParams:      typeParams,
				IndexParams:     indexParams,
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
		}
		s.meta.Segments = meta.NewSegmentsInfo(metacache.NewMetaStore(nil))
		s.meta.Segments.SetSegment(segID, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             segID,
				CollectionID:   collID,
				PartitionID:    partID,
				InsertChannel:  "",
				NumOfRows:      10250,
				State:          commonpb.SegmentState_Flushed,
				MaxRowNum:      65536,
				LastExpireTime: createTS,
				Stats:          &datapb.Statistics{TimestampFrom: createTS, TimestampTo: createTS},
				StartPosition: &msgpb.MsgPosition{
					Timestamp: createTS,
				},
			},
			LastFlushTime:   time.Time{},
			IsCompacting:    false,
			LastWrittenTime: time.Time{},
		})

		resp, err := s.GetIndexBuildProgress(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.Equal(t, int64(10250), resp.GetTotalRows())
		assert.Equal(t, int64(0), resp.GetIndexedRows())
	})

	t.Run("finish", func(t *testing.T) {
		s.indexMeta.UpdateSegmentIndex(&model.SegmentIndex{
			SegmentID:           segID,
			CollectionID:        collID,
			PartitionID:         partID,
			NumRows:             10250,
			IndexID:             indexID,
			BuildID:             10,
			NodeID:              0,
			IndexVersion:        1,
			IndexState:          commonpb.IndexState_Finished,
			FailReason:          "",
			IsDeleted:           false,
			CreatedUTCTime:      createTS,
			IndexFileKeys:       []string{"file1", "file2"},
			IndexSerializedSize: 0,
			WriteHandoff:        false,
		})
		s.meta.Segments = meta.NewSegmentsInfo(metacache.NewMetaStore(nil))
		s.meta.Segments.SetSegment(segID, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             segID,
				CollectionID:   collID,
				PartitionID:    partID,
				InsertChannel:  "",
				NumOfRows:      10250,
				State:          commonpb.SegmentState_Flushed,
				MaxRowNum:      65536,
				LastExpireTime: createTS,
				Stats:          &datapb.Statistics{TimestampFrom: createTS, TimestampTo: createTS},
				StartPosition: &msgpb.MsgPosition{
					Timestamp: createTS,
				},
			},
			LastFlushTime:   time.Time{},
			IsCompacting:    false,
			LastWrittenTime: time.Time{},
		})

		resp, err := s.GetIndexBuildProgress(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.Equal(t, int64(10250), resp.GetTotalRows())
		assert.Equal(t, int64(10250), resp.GetIndexedRows())
	})

	t.Run("multiple index", func(t *testing.T) {
		s.indexMeta.Indexes[collID] = map[UniqueID]*model.Index{
			indexID: {
				TenantID:        "",
				CollectionID:    collID,
				FieldID:         fieldID,
				IndexID:         indexID,
				IndexName:       indexName,
				IsDeleted:       false,
				CreateTime:      createTS,
				TypeParams:      typeParams,
				IndexParams:     indexParams,
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
			indexID + 1: {
				TenantID:        "",
				CollectionID:    collID,
				FieldID:         fieldID + 1,
				IndexID:         indexID + 1,
				IndexName:       "_default_idx_102",
				IsDeleted:       false,
				CreateTime:      0,
				TypeParams:      nil,
				IndexParams:     nil,
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
		}
		resp, err := s.GetIndexBuildProgress(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_UnexpectedError, resp.GetStatus().GetErrorCode())
	})
}

func TestServer_DescribeIndex(t *testing.T) {
	initStreamingSystem(t)

	var (
		collID       = UniqueID(1)
		partID       = UniqueID(2)
		fieldID      = UniqueID(10)
		indexID      = UniqueID(100)
		segID        = UniqueID(1000)
		invalidSegID = UniqueID(1001)
		buildID      = UniqueID(10000)
		indexName    = "default_idx"
		typeParams   = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "128",
			},
		}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "IVF_FLAT",
			},
		}
		createTS = uint64(1000)
		ctx      = context.Background()
		req      = &indexpb.DescribeIndexRequest{
			CollectionID: collID,
			IndexName:    "",
			Timestamp:    createTS,
		}
	)

	catalog := catalogmocks.NewGenericCatalog(t)
	catalogmocks.ExpectSaves(catalog, metastore.IndexType, nil)

	mock0Allocator := meta.NewMockAllocator(t)

	segments := map[UniqueID]*meta.SegmentInfo{
		invalidSegID: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:             invalidSegID,
				CollectionID:   collID,
				PartitionID:    partID,
				NumOfRows:      10000,
				State:          commonpb.SegmentState_Flushed,
				MaxRowNum:      65536,
				LastExpireTime: createTS,
				Stats:          &datapb.Statistics{TimestampFrom: createTS, TimestampTo: createTS},
				StartPosition: &msgpb.MsgPosition{
					// timesamp > index start time, will be filtered out
					Timestamp: createTS + 1,
				},
			},
		},
		segID: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:             segID,
				CollectionID:   collID,
				PartitionID:    partID,
				NumOfRows:      10000,
				State:          commonpb.SegmentState_Flushed,
				MaxRowNum:      65536,
				LastExpireTime: createTS,
				Stats:          &datapb.Statistics{TimestampFrom: createTS, TimestampTo: createTS},
				StartPosition: &msgpb.MsgPosition{
					Timestamp: createTS,
				},
				CreatedByCompaction: true,
				CompactionFrom:      []int64{segID - 1},
			},
		},
		segID - 1: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:             segID - 1,
				CollectionID:   collID,
				PartitionID:    partID,
				NumOfRows:      10000,
				State:          commonpb.SegmentState_Dropped,
				MaxRowNum:      65536,
				LastExpireTime: createTS,
				Stats:          &datapb.Statistics{TimestampFrom: createTS, TimestampTo: createTS},
				StartPosition: &msgpb.MsgPosition{
					Timestamp: createTS,
				},
			},
		},
	}

	b := broker.NewMockBroker(t)
	im := &index.IndexMeta{
		Catalog: catalog,
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collID: {
				// finished
				indexID: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID,
					IndexID:         indexID,
					IndexName:       indexName,
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// deleted
				indexID + 1: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 1,
					IndexID:         indexID + 1,
					IndexName:       indexName + "_1",
					IsDeleted:       true,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// unissued
				indexID + 2: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 2,
					IndexID:         indexID + 2,
					IndexName:       indexName + "_2",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// inProgress
				indexID + 3: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 3,
					IndexID:         indexID + 3,
					IndexName:       indexName + "_3",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// failed
				indexID + 4: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 4,
					IndexID:         indexID + 4,
					IndexName:       indexName + "_4",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// unissued
				indexID + 5: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 5,
					IndexID:         indexID + 5,
					IndexName:       indexName + "_5",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	s := &Server{
		meta: &meta.Meta{
			MetaStore: metacache.NewMetaStore(catalog),

			Segments: meta.NewSegmentsInfo(metacache.NewMetaStore(nil)),
		},
		domainMetas:     domainMetas{indexMeta: im},
		mixCoord:        mocks.NewMixCoord(t),
		allocator:       mock0Allocator,
		notifyIndexChan: make(chan UniqueID, 1),
		broker:          b,
	}
	seedCollections(s, &meta.CollectionInfo{ID: collID, DatabaseName: "test_db", Schema: &schemapb.CollectionSchema{Name: "test_collection"}})
	segIdx1 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx1.Insert(indexID, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID,
		BuildID:             buildID,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
		CurrentIndexVersion: 7,
	})
	segIdx1.Insert(indexID+1, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID + 1,
		BuildID:             buildID + 1,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
		// deleted index
		CurrentIndexVersion: 6,
	})
	segIdx1.Insert(indexID+3, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID + 3,
		BuildID:             buildID + 3,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_InProgress,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIdx1.Insert(indexID+4, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID + 4,
		BuildID:             buildID + 4,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Failed,
		FailReason:          "mock failed",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIdx1.Insert(indexID+5, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID + 5,
		BuildID:             buildID + 5,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Unissued,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	s.indexMeta.SegmentIndexes.Insert(segID, segIdx1)

	segIdx2 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx2.Insert(indexID, &model.SegmentIndex{
		SegmentID:           segID - 1,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID,
		BuildID:             buildID,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		CreatedUTCTime:      createTS,
		CurrentIndexVersion: 6,
	})
	segIdx2.Insert(indexID+1, &model.SegmentIndex{
		SegmentID:           segID - 1,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID + 1,
		BuildID:             buildID + 1,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		CreatedUTCTime:      createTS,
		CurrentIndexVersion: 6,
	})
	segIdx2.Insert(indexID+3, &model.SegmentIndex{
		SegmentID:      segID - 1,
		CollectionID:   collID,
		PartitionID:    partID,
		NumRows:        10000,
		IndexID:        indexID + 3,
		BuildID:        buildID + 3,
		NodeID:         0,
		IndexVersion:   1,
		IndexState:     commonpb.IndexState_InProgress,
		CreatedUTCTime: createTS,
	})
	segIdx2.Insert(indexID+4, &model.SegmentIndex{
		SegmentID:      segID - 1,
		CollectionID:   collID,
		PartitionID:    partID,
		NumRows:        10000,
		IndexID:        indexID + 4,
		BuildID:        buildID + 4,
		NodeID:         0,
		IndexVersion:   1,
		IndexState:     commonpb.IndexState_Failed,
		FailReason:     "mock failed",
		CreatedUTCTime: createTS,
	})
	segIdx2.Insert(indexID+5, &model.SegmentIndex{
		SegmentID:           segID - 1,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID + 5,
		BuildID:             buildID + 5,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		CreatedUTCTime:      createTS,
		CurrentIndexVersion: 6,
	})
	s.indexMeta.SegmentIndexes.Insert(segID-1, segIdx2)

	for id, segment := range segments {
		s.meta.Segments.SetSegment(id, segment)
	}
	RegisterDDLCallbacks(s)

	t.Run("server not available", func(t *testing.T) {
		s.stateCode.Store(commonpb.StateCode_Initializing)
		resp, err := s.DescribeIndex(ctx, req)
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
	})

	s.stateCode.Store(commonpb.StateCode_Healthy)

	t.Run("success", func(t *testing.T) {
		resp, err := s.DescribeIndex(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.Equal(t, 5, len(resp.GetIndexInfos()))
		minIndexVersion := int32(math.MaxInt32)
		maxIndexVersion := int32(math.MinInt32)
		for _, indexInfo := range resp.GetIndexInfos() {
			if indexInfo.GetMinIndexVersion() < minIndexVersion {
				minIndexVersion = indexInfo.GetMinIndexVersion()
			}
			if indexInfo.GetMaxIndexVersion() > maxIndexVersion {
				maxIndexVersion = indexInfo.GetMaxIndexVersion()
			}
		}
		assert.Equal(t, int32(7), minIndexVersion)
		assert.Equal(t, int32(7), maxIndexVersion)
	})

	t.Run("preserve evictable metadata", func(t *testing.T) {
		index := s.indexMeta.Indexes[collID][indexID]
		originalTypeParams := index.TypeParams
		originalIndexParams := index.IndexParams
		originalUserIndexParams := index.UserIndexParams
		defer func() {
			index.TypeParams = originalTypeParams
			index.IndexParams = originalIndexParams
			index.UserIndexParams = originalUserIndexParams
		}()

		index.TypeParams = append([]*commonpb.KeyValuePair{}, originalTypeParams...)
		index.TypeParams = append(index.TypeParams, &commonpb.KeyValuePair{Key: common.EvictableKey, Value: "false"})
		index.IndexParams = append([]*commonpb.KeyValuePair{}, originalIndexParams...)
		index.IndexParams = append(index.IndexParams, &commonpb.KeyValuePair{Key: common.EvictableKey, Value: "false"})
		index.UserIndexParams = []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "false"}}

		resp, err := s.DescribeIndex(ctx, &indexpb.DescribeIndexRequest{
			CollectionID: collID,
			IndexName:    indexName,
			Timestamp:    createTS,
		})
		assert.NoError(t, err)
		if assert.Len(t, resp.GetIndexInfos(), 1) {
			info := resp.GetIndexInfos()[0]
			assert.Equal(t, "false", funcutil.KeyValuePair2Map(info.GetTypeParams())[common.EvictableKey])
			assert.Equal(t, "false", funcutil.KeyValuePair2Map(info.GetIndexParams())[common.EvictableKey])
			assert.Equal(t, "false", funcutil.KeyValuePair2Map(info.GetUserIndexParams())[common.EvictableKey])
		}
	})

	t.Run("describe after drop index", func(t *testing.T) {
		s.mixCoord.(*mocks.MixCoord).EXPECT().ShowLoadCollections(
			mock.Anything,
			mock.Anything,
		).Return(&querypb.ShowCollectionsResponse{
			Status: &commonpb.Status{
				ErrorCode: commonpb.ErrorCode_Success,
			},
			CollectionIDs: []int64{},
		}, nil)
		status, err := s.DropIndex(ctx, &indexpb.DropIndexRequest{
			CollectionID: collID,
			PartitionIDs: nil,
			IndexName:    "",
			DropAll:      true,
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, status.GetErrorCode())

		resp, err := s.DescribeIndex(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_IndexNotExist, resp.GetStatus().GetErrorCode())
	})
}

func TestServer_ListIndexes(t *testing.T) {
	var (
		collID     = UniqueID(1)
		fieldID    = UniqueID(10)
		indexID    = UniqueID(100)
		indexName  = "default_idx"
		typeParams = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "128",
			},
		}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "IVF_FLAT",
			},
		}
		createTS = uint64(1000)
		ctx      = context.Background()
		req      = &indexpb.ListIndexesRequest{
			CollectionID: collID,
		}
	)

	mock0Allocator := meta.NewMockAllocator(t)

	catalog := catalogmocks.NewGenericCatalog(t)
	im := &index.IndexMeta{
		Catalog: catalog,
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collID: {
				// finished
				indexID: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID,
					IndexID:         indexID,
					IndexName:       indexName,
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// deleted
				indexID + 1: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 1,
					IndexID:         indexID + 1,
					IndexName:       indexName + "_1",
					IsDeleted:       true,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// unissued
				indexID + 2: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 2,
					IndexID:         indexID + 2,
					IndexName:       indexName + "_2",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// inProgress
				indexID + 3: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 3,
					IndexID:         indexID + 3,
					IndexName:       indexName + "_3",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// failed
				indexID + 4: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 4,
					IndexID:         indexID + 4,
					IndexName:       indexName + "_4",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// unissued
				indexID + 5: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 5,
					IndexID:         indexID + 5,
					IndexName:       indexName + "_5",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	s := &Server{
		meta: &meta.Meta{
			MetaStore: metacache.NewMetaStore(catalog),

			Segments: meta.NewSegmentsInfo(metacache.NewMetaStore(nil)),
		},
		domainMetas:     domainMetas{indexMeta: im},
		allocator:       mock0Allocator,
		notifyIndexChan: make(chan UniqueID, 1),
	}

	t.Run("server not available", func(t *testing.T) {
		s.stateCode.Store(commonpb.StateCode_Initializing)
		resp, err := s.ListIndexes(ctx, req)
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
	})

	s.stateCode.Store(commonpb.StateCode_Healthy)

	t.Run("success", func(t *testing.T) {
		resp, err := s.ListIndexes(ctx, req)
		assert.NoError(t, err)

		// assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.Equal(t, 5, len(resp.GetIndexInfos()))
	})

	t.Run("preserve evictable metadata", func(t *testing.T) {
		index := s.indexMeta.Indexes[collID][indexID]
		originalTypeParams := index.TypeParams
		originalIndexParams := index.IndexParams
		originalUserIndexParams := index.UserIndexParams
		defer func() {
			index.TypeParams = originalTypeParams
			index.IndexParams = originalIndexParams
			index.UserIndexParams = originalUserIndexParams
		}()

		index.TypeParams = append([]*commonpb.KeyValuePair{}, originalTypeParams...)
		index.TypeParams = append(index.TypeParams, &commonpb.KeyValuePair{Key: common.EvictableKey, Value: "false"})
		index.IndexParams = append([]*commonpb.KeyValuePair{}, originalIndexParams...)
		index.IndexParams = append(index.IndexParams, &commonpb.KeyValuePair{Key: common.EvictableKey, Value: "false"})
		index.UserIndexParams = []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "false"}}

		resp, err := s.ListIndexes(ctx, req)
		assert.NoError(t, err)
		var target *indexpb.IndexInfo
		for _, info := range resp.GetIndexInfos() {
			if info.GetIndexID() == indexID {
				target = info
				break
			}
		}
		if assert.NotNil(t, target) {
			assert.Equal(t, "false", funcutil.KeyValuePair2Map(target.GetTypeParams())[common.EvictableKey])
			assert.Equal(t, "false", funcutil.KeyValuePair2Map(target.GetIndexParams())[common.EvictableKey])
			assert.Equal(t, "false", funcutil.KeyValuePair2Map(target.GetUserIndexParams())[common.EvictableKey])
		}
	})
}

func TestServer_GetIndexStatistics(t *testing.T) {
	initStreamingSystem(t)
	var (
		collID       = UniqueID(1)
		partID       = UniqueID(2)
		fieldID      = UniqueID(10)
		indexID      = UniqueID(100)
		segID        = UniqueID(1000)
		invalidSegID = UniqueID(1001)
		buildID      = UniqueID(10000)
		indexName    = "default_idx"
		typeParams   = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "128",
			},
		}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "IVF_FLAT",
			},
		}
		createTS = uint64(1000)
		ctx      = context.Background()
		req      = &indexpb.GetIndexStatisticsRequest{
			CollectionID: collID,
			IndexName:    "",
		}
	)

	catalog := catalogmocks.NewGenericCatalog(t)
	catalogmocks.ExpectSaves(catalog, metastore.IndexType, nil)

	mock0Allocator := meta.NewMockAllocator(t)

	segments := map[UniqueID]*meta.SegmentInfo{
		invalidSegID: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:             invalidSegID,
				CollectionID:   collID,
				PartitionID:    partID,
				NumOfRows:      10000,
				State:          commonpb.SegmentState_Flushed,
				MaxRowNum:      65536,
				LastExpireTime: createTS,
				Stats:          &datapb.Statistics{TimestampFrom: createTS, TimestampTo: createTS},
				StartPosition: &msgpb.MsgPosition{
					// timesamp > index start time, will be filtered out
					Timestamp: createTS + 1,
				},
			},
		},
		segID: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:             segID,
				CollectionID:   collID,
				PartitionID:    partID,
				NumOfRows:      10000,
				State:          commonpb.SegmentState_Flushed,
				MaxRowNum:      65536,
				LastExpireTime: createTS,
				Stats:          &datapb.Statistics{TimestampFrom: createTS, TimestampTo: createTS},
				StartPosition: &msgpb.MsgPosition{
					Timestamp: createTS,
				},
			},
		},
	}
	b := broker.NewMockBroker(t)
	im := &index.IndexMeta{
		Catalog: catalog,
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collID: {
				// finished
				indexID: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID,
					IndexID:         indexID,
					IndexName:       indexName,
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// deleted
				indexID + 1: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 1,
					IndexID:         indexID + 1,
					IndexName:       indexName + "_1",
					IsDeleted:       true,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// unissued
				indexID + 2: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 2,
					IndexID:         indexID + 2,
					IndexName:       indexName + "_2",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// inProgress
				indexID + 3: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 3,
					IndexID:         indexID + 3,
					IndexName:       indexName + "_3",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// failed
				indexID + 4: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 4,
					IndexID:         indexID + 4,
					IndexName:       indexName + "_4",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// unissued
				indexID + 5: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 5,
					IndexID:         indexID + 5,
					IndexName:       indexName + "_5",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	s := &Server{
		meta: &meta.Meta{
			MetaStore: metacache.NewMetaStore(catalog),

			Segments: meta.NewSegmentsInfo(metacache.NewMetaStore(nil)),
		},
		domainMetas:     domainMetas{indexMeta: im},
		mixCoord:        mocks.NewMixCoord(t),
		allocator:       mock0Allocator,
		notifyIndexChan: make(chan UniqueID, 1),
		broker:          b,
	}
	seedCollections(s, &meta.CollectionInfo{ID: collID, DatabaseName: "test_db", Schema: &schemapb.CollectionSchema{Name: "test_collection"}})
	segIdx1 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx1.Insert(indexID, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID,
		BuildID:             buildID,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIdx1.Insert(indexID+1, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID + 1,
		BuildID:             buildID + 1,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIdx1.Insert(indexID+3, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID + 3,
		BuildID:             buildID + 3,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_InProgress,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIdx1.Insert(indexID+4, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID + 4,
		BuildID:             buildID + 4,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Failed,
		FailReason:          "mock failed",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIdx1.Insert(indexID+5, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID + 5,
		BuildID:             buildID + 5,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Unissued,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	s.indexMeta.SegmentIndexes.Insert(segID, segIdx1)
	for id, segment := range segments {
		s.meta.Segments.SetSegment(id, segment)
	}
	RegisterDDLCallbacks(s)

	t.Run("server not available", func(t *testing.T) {
		s.stateCode.Store(commonpb.StateCode_Initializing)
		resp, err := s.GetIndexStatistics(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_NotReadyServe, resp.GetStatus().GetErrorCode())
	})

	s.stateCode.Store(commonpb.StateCode_Healthy)

	t.Run("success", func(t *testing.T) {
		resp, err := s.GetIndexStatistics(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.Equal(t, 5, len(resp.GetIndexInfos()))
	})

	t.Run("describe after drop index", func(t *testing.T) {
		s.mixCoord.(*mocks.MixCoord).EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{
			Status:        merr.Success(),
			CollectionIDs: []int64{},
		}, nil)
		status, err := s.DropIndex(ctx, &indexpb.DropIndexRequest{
			CollectionID: collID,
			PartitionIDs: nil,
			IndexName:    "",
			DropAll:      true,
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, status.GetErrorCode())

		resp, err := s.GetIndexStatistics(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_IndexNotExist, resp.GetStatus().GetErrorCode())
	})
}

func TestServer_DropIndex(t *testing.T) {
	initStreamingSystem(t)
	var (
		collID     = UniqueID(1)
		partID     = UniqueID(2)
		fieldID    = UniqueID(10)
		indexID    = UniqueID(100)
		segID      = UniqueID(1000)
		indexName  = "default_idx"
		typeParams = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "128",
			},
		}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "IVF_FLAT",
			},
		}
		createTS = uint64(1000)
		ctx      = context.Background()
		req      = &indexpb.DropIndexRequest{
			CollectionID: collID,
			IndexName:    indexName,
		}
	)

	catalog := catalogmocks.NewGenericCatalog(t)
	catalogmocks.ExpectSaves(catalog, metastore.IndexType, nil)

	mock0Allocator := meta.NewMockAllocator(t)

	b := broker.NewMockBroker(t)

	im := &index.IndexMeta{
		Catalog: catalog,
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collID: {
				// finished
				indexID: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID,
					IndexID:         indexID,
					IndexName:       indexName,
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// deleted
				indexID + 1: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 1,
					IndexID:         indexID + 1,
					IndexName:       indexName + "_1",
					IsDeleted:       true,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// unissued
				indexID + 2: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 2,
					IndexID:         indexID + 2,
					IndexName:       indexName + "_2",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// inProgress
				indexID + 3: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID,
					IndexID:         indexID + 3,
					IndexName:       indexName + "_3",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				// failed
				indexID + 4: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID,
					IndexID:         indexID + 4,
					IndexName:       indexName + "_4",
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	s := &Server{
		meta: &meta.Meta{
			MetaStore: metacache.NewMetaStore(catalog),

			Segments: meta.NewSegmentsInfo(metacache.NewMetaStore(nil)),
		},
		domainMetas:     domainMetas{indexMeta: im},
		broker:          b,
		allocator:       mock0Allocator,
		notifyIndexChan: make(chan UniqueID, 1),
	}
	seedCollections(s, &meta.CollectionInfo{ID: collID, DatabaseName: "test_db", Schema: &schemapb.CollectionSchema{Name: "test_collection"}})

	mixCoord := mocks.NewMixCoord(t)
	mixCoord.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{
		Status:        merr.Success(),
		CollectionIDs: []int64{},
	}, nil)
	s.mixCoord = mixCoord

	s.meta.Segments.SetSegment(segID, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             segID,
			CollectionID:   collID,
			PartitionID:    partID,
			NumOfRows:      10000,
			State:          commonpb.SegmentState_Flushed,
			MaxRowNum:      65536,
			LastExpireTime: createTS,
			Stats:          &datapb.Statistics{TimestampFrom: createTS, TimestampTo: createTS},
		},
	})

	t.Run("server not available", func(t *testing.T) {
		s.stateCode.Store(commonpb.StateCode_Initializing)
		resp, err := s.DropIndex(ctx, req)
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrServiceNotReady)
	})

	RegisterDDLCallbacks(s)
	s.stateCode.Store(commonpb.StateCode_Healthy)

	t.Run("drop fail", func(t *testing.T) {
		catalog := catalogmocks.NewGenericCatalog(t)
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).RunAndReturn(func(ctx context.Context, _ ...metastore.UpdateAction) error {
			if rand.Intn(3) == 0 {
				return errors.New("fail")
			}
			return nil
		}).Maybe()
		s.indexMeta.Catalog = catalog
		resp, err := s.DropIndex(ctx, req)
		assert.NoError(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("drop one index", func(t *testing.T) {
		s.indexMeta.Catalog = catalog
		resp, err := s.DropIndex(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("drop one without indexName", func(t *testing.T) {
		req = &indexpb.DropIndexRequest{
			CollectionID: collID,
			PartitionIDs: nil,
			IndexName:    "",
			DropAll:      false,
		}
		resp, err := s.DropIndex(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_UnexpectedError, resp.GetErrorCode())
	})

	t.Run("drop all indexes", func(t *testing.T) {
		req = &indexpb.DropIndexRequest{
			CollectionID: collID,
			PartitionIDs: nil,
			IndexName:    "",
			DropAll:      true,
		}
		resp, err := s.DropIndex(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})

	t.Run("drop not exist index", func(t *testing.T) {
		req = &indexpb.DropIndexRequest{
			CollectionID: collID,
			PartitionIDs: nil,
			IndexName:    "",
			DropAll:      true,
		}
		resp, err := s.DropIndex(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
	})
}

func TestServer_DropIndex_DroppedField(t *testing.T) {
	initStreamingSystem(t)
	var (
		collID    = UniqueID(1)
		fieldID   = UniqueID(10)
		indexID   = UniqueID(100)
		indexName = "idx_dropped_field"
		createTS  = uint64(1000)
		ctx       = context.Background()
	)

	catalog := catalogmocks.NewGenericCatalog(t)
	catalogmocks.ExpectSaves(catalog, metastore.IndexType, nil)

	// Broker returns a schema that does NOT contain fieldID=10 (simulating a dropped field)
	b := broker.NewMockBroker(t)

	metaStore := metacache.NewMetaStore(nil)
	im := &index.IndexMeta{
		Catalog: catalog,
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collID: {
				indexID: {
					CollectionID: collID,
					FieldID:      fieldID, // points to dropped field
					IndexID:      indexID,
					IndexName:    indexName,
					IsDeleted:    false,
					CreateTime:   createTS,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.DimKey, Value: "128"},
					},
					IndexParams: []*commonpb.KeyValuePair{
						{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
					},
				},
			},
		},
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	s := &Server{
		meta: &meta.Meta{
			Catalog:   catalog,
			MetaStore: metaStore,
			Segments:  meta.NewSegmentsInfo(metaStore),
		},
		domainMetas:     domainMetas{indexMeta: im},
		broker:          b,
		allocator:       meta.NewMockAllocator(t),
		notifyIndexChan: make(chan UniqueID, 1),
	}
	seedCollections(s, &meta.CollectionInfo{ID: collID, DatabaseName: "test_db", Schema: &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
			// fieldID=10 is intentionally absent — it has been dropped
		},
	}})

	// Collection is loaded
	mixCoord := mocks.NewMixCoord(t)
	mixCoord.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{
		Status:        merr.Success(),
		CollectionIDs: []int64{collID},
	}, nil)
	s.mixCoord = mixCoord

	RegisterDDLCallbacks(s)
	s.stateCode.Store(commonpb.StateCode_Healthy)

	// DropIndex should succeed: field not in schema triggers continue, not error
	resp, err := s.DropIndex(ctx, &indexpb.DropIndexRequest{
		CollectionID: collID,
		IndexName:    indexName,
	})
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ErrorCode_Success, resp.GetErrorCode())
}

func TestServer_GetIndexInfos(t *testing.T) {
	var (
		collID     = UniqueID(1)
		partID     = UniqueID(2)
		fieldID    = UniqueID(10)
		indexID    = UniqueID(100)
		segID      = UniqueID(1000)
		buildID    = UniqueID(10000)
		indexName  = "default_idx"
		typeParams = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: "128",
			},
		}
		indexParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "IVF_FLAT",
			},
		}
		createTS = uint64(1000)
		ctx      = context.Background()
		req      = &indexpb.GetIndexInfoRequest{
			CollectionID: collID,
			SegmentIDs:   []UniqueID{segID},
			IndexName:    indexName,
		}
	)

	// This RPC only constructs paths; it must not depend on a running object store.
	cli := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))

	mock0Allocator := meta.NewMockAllocator(t)

	im := &index.IndexMeta{
		Catalog: &datacoord.Catalog{MetaKv: mockkv.NewMetaKv(t)},
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collID: {
				// finished
				indexID: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID,
					IndexID:         indexID,
					IndexName:       indexName,
					IsDeleted:       false,
					CreateTime:      createTS,
					TypeParams:      typeParams,
					IndexParams:     indexParams,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	s := &Server{
		meta: &meta.Meta{
			MetaStore: metacache.NewMetaStore(&datacoord.Catalog{MetaKv: mockkv.NewMetaKv(t)}),

			Segments:     meta.NewSegmentsInfo(metacache.NewMetaStore(nil)),
			ChunkManager: cli,
		},
		domainMetas:     domainMetas{indexMeta: im},
		allocator:       mock0Allocator,
		notifyIndexChan: make(chan UniqueID, 1),
	}
	segIdx1 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx1.Insert(indexID, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             10000,
		IndexID:             indexID,
		BuildID:             buildID,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      createTS,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	s.indexMeta.SegmentIndexes.Insert(segID, segIdx1)
	s.meta.Segments.SetSegment(segID, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             segID,
			CollectionID:   collID,
			PartitionID:    partID,
			NumOfRows:      10000,
			State:          commonpb.SegmentState_Flushed,
			MaxRowNum:      65536,
			LastExpireTime: createTS,
			Stats:          &datapb.Statistics{TimestampFrom: createTS, TimestampTo: createTS},
		},
	})

	t.Run("server not available", func(t *testing.T) {
		s.stateCode.Store(commonpb.StateCode_Initializing)
		resp, err := s.GetIndexInfos(ctx, req)
		assert.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrServiceNotReady)
	})

	s.stateCode.Store(commonpb.StateCode_Healthy)
	t.Run("get segment index infos", func(t *testing.T) {
		resp, err := s.GetIndexInfos(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		assert.Equal(t, 1, len(resp.GetSegmentInfo()))
	})

	t.Run("preserve evictable metadata", func(t *testing.T) {
		index := s.indexMeta.Indexes[collID][indexID]
		originalIndexParams := index.IndexParams
		defer func() {
			index.IndexParams = originalIndexParams
		}()

		index.IndexParams = append([]*commonpb.KeyValuePair{}, originalIndexParams...)
		index.IndexParams = append(index.IndexParams, &commonpb.KeyValuePair{Key: common.EvictableKey, Value: "false"})

		resp, err := s.GetIndexInfos(ctx, req)
		assert.NoError(t, err)
		infos := resp.GetSegmentInfo()[segID].GetIndexInfos()
		if assert.Len(t, infos, 1) {
			assert.Equal(t, "false", funcutil.KeyValuePair2Map(infos[0].GetIndexParams())[common.EvictableKey])
		}
	})

	t.Run("get legacy row domain segment index infos", func(t *testing.T) {
		segIdx1.Insert(indexID, &model.SegmentIndex{
			SegmentID:       segID,
			CollectionID:    collID,
			PartitionID:     partID,
			NumRows:         10000,
			IndexID:         indexID,
			BuildID:         buildID,
			IndexVersion:    1,
			IndexState:      commonpb.IndexState_Finished,
			CreatedUTCTime:  createTS,
			LegacyRowDomain: true,
		})
		defer segIdx1.Insert(indexID, &model.SegmentIndex{
			SegmentID:           segID,
			CollectionID:        collID,
			PartitionID:         partID,
			NumRows:             10000,
			IndexID:             indexID,
			BuildID:             buildID,
			IndexVersion:        1,
			IndexState:          commonpb.IndexState_Finished,
			CreatedUTCTime:      createTS,
			IndexFileKeys:       nil,
			IndexSerializedSize: 0,
			WriteHandoff:        false,
		})
		resp, err := s.GetIndexInfos(ctx, req)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		infos := resp.GetSegmentInfo()[segID].GetIndexInfos()
		if assert.Len(t, infos, 1) {
			assert.Contains(t, infos[0].GetIndexParams(), &commonpb.KeyValuePair{Key: common.LegacyRowDomainKey, Value: "true"})
		}
	})

	for _, tc := range []struct {
		name       string
		version    indexpb.IndexStorePathVersion
		segment    *datapb.SegmentInfo
		wantSuffix string
		wantErr    error
	}{
		{name: "v0 catalog files", version: 0, segment: &datapb.SegmentInfo{}, wantSuffix: "/index_files/10000/1/2/1000/index.bin"},
		{name: "v1 catalog files", version: 1, segment: &datapb.SegmentInfo{}, wantSuffix: "/index_v1/1/2/1000/10000/1/index.bin"},
		{name: "v2 missing manifest", version: 2, segment: &datapb.SegmentInfo{}, wantErr: merr.ErrDataIntegrity},
		{name: "v2 malformed manifest", version: 2, segment: &datapb.SegmentInfo{ManifestPath: "bad-json"}, wantErr: merr.ErrDataIntegrity},
		{name: "v2 empty base", version: 2, segment: &datapb.SegmentInfo{ManifestPath: packed.MarshalManifestPath("", 1)}, wantErr: merr.ErrDataIntegrity},
		{name: "v2 legacy base", version: 2, segment: &datapb.SegmentInfo{ManifestPath: packed.MarshalManifestPath("/data/legacy/insert_log/1/2/1000", 1)}, wantSuffix: "/data/legacy/insert_log/1/2/1000/_index/10000/1/index.bin"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			segIdx := s.indexMeta.GetSegmentIndexTasks(collID, segID)[indexID]
			segIdx.IndexStorePathVersion = tc.version
			segIdx.IndexFileKeys = []string{"index.bin"}
			segIdx1.Insert(indexID, segIdx)
			s.meta.Segments.DropSegment(segID)
			tc.segment.ID, tc.segment.CollectionID, tc.segment.PartitionID = segID, collID, partID
			tc.segment.State = commonpb.SegmentState_Flushed
			s.meta.Segments.SetSegment(segID, meta.NewSegmentInfo(tc.segment))
			resp, err := s.GetIndexInfos(ctx, req)
			require.NoError(t, err)
			if tc.wantErr != nil {
				require.ErrorIs(t, merr.Error(resp.GetStatus()), tc.wantErr)
				assert.Empty(t, resp.GetSegmentInfo(), "do not return guessed or partially resolved paths")
				return
			}
			require.NoError(t, merr.Error(resp.GetStatus()))
			infos := resp.GetSegmentInfo()[segID].GetIndexInfos()
			require.Len(t, infos, 1)
			expected := tc.wantSuffix
			if tc.version != 2 {
				expected = cli.RootPath() + tc.wantSuffix
			}
			assert.Equal(t, []string{expected}, infos[0].GetIndexFilePaths())
		})
	}
}

func TestValidateIndexParams(t *testing.T) {
	t.Run("valid", func(t *testing.T) {
		index := &model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: indexparamcheck.AutoIndex,
				},
				{
					Key:   common.MmapEnabledKey,
					Value: "true",
				},
			},
		}
		err := indexparamcheck.ValidateIndexParams(index)
		assert.NoError(t, err)
	})

	t.Run("invalid index param", func(t *testing.T) {
		index := &model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: indexparamcheck.AutoIndex,
				},
				{
					Key:   common.MmapEnabledKey,
					Value: "h",
				},
			},
		}
		err := indexparamcheck.ValidateIndexParams(index)
		assert.Error(t, err)
	})

	t.Run("invalid index user param", func(t *testing.T) {
		index := &model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: indexparamcheck.AutoIndex,
				},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.MmapEnabledKey,
					Value: "h",
				},
			},
		}
		err := indexparamcheck.ValidateIndexParams(index)
		assert.Error(t, err)
	})

	t.Run("valid evictable param", func(t *testing.T) {
		index := &model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.AutoIndex},
				{Key: common.EvictableKey, Value: "false"},
			},
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.EvictableKey, Value: "false"},
			},
		}
		err := indexparamcheck.ValidateIndexParams(index)
		assert.NoError(t, err)
	})

	t.Run("invalid evictable index param", func(t *testing.T) {
		index := &model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.AutoIndex},
				{Key: common.EvictableKey, Value: "not-bool"},
			},
		}
		err := indexparamcheck.ValidateIndexParams(index)
		assert.Error(t, err)
	})

	t.Run("invalid evictable user index param", func(t *testing.T) {
		index := &model.Index{
			UserIndexParams: []*commonpb.KeyValuePair{
				{Key: common.EvictableKey, Value: "not-bool"},
			},
		}
		err := indexparamcheck.ValidateIndexParams(index)
		assert.Error(t, err)
	})

	t.Run("duplicated_index_params", func(t *testing.T) {
		index := &model.Index{
			IndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: indexparamcheck.AutoIndex,
				},
				{
					Key:   common.IndexTypeKey,
					Value: indexparamcheck.AutoIndex,
				},
			},
		}
		err := indexparamcheck.ValidateIndexParams(index)
		assert.Error(t, err)
	})

	t.Run("duplicated_user_index_params", func(t *testing.T) {
		index := &model.Index{
			UserIndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: indexparamcheck.AutoIndex,
				},
				{
					Key:   common.IndexTypeKey,
					Value: indexparamcheck.AutoIndex,
				},
			},
		}
		err := indexparamcheck.ValidateIndexParams(index)
		assert.Error(t, err)
	})

	t.Run("duplicated_user_index_params", func(t *testing.T) {
		index := &model.Index{
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: indexparamcheck.AutoIndex,
				},
				{
					Key:   common.IndexTypeKey,
					Value: indexparamcheck.AutoIndex,
				},
			},
		}
		err := indexparamcheck.ValidateIndexParams(index)
		assert.Error(t, err)
	})
}

func TestJsonIndex(t *testing.T) {
	initStreamingSystem(t)

	// The requests below leave CollectionID unset.
	collID := UniqueID(0)
	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil).Maybe()
	mock0Allocator := meta.NewMockAllocator(t)
	indexMeta := index.NewSegmentIndexMeta(catalog)
	b := mocks.NewMixCoord(t)
	jsonSchema := &schemapb.CollectionSchema{
		Name: "test_index",
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:  0,
				Name:     "json",
				DataType: schemapb.DataType_JSON,
			},
			{
				FieldID:  1,
				Name:     "json2",
				DataType: schemapb.DataType_JSON,
			},
			{
				FieldID:   2,
				Name:      "dynamic",
				DataType:  schemapb.DataType_JSON,
				IsDynamic: true,
			},
			{FieldID: 3, Name: "scalar", DataType: schemapb.DataType_Int64},
		},
	}

	metaStore := metacache.NewMetaStore(nil)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID:     collID,
		Schema: jsonSchema,
	})

	s := &Server{
		meta: &meta.Meta{
			MetaStore:    metaStore,
			IndexCatalog: indexMeta,
		},
		domainMetas:     domainMetas{indexMeta: indexMeta},
		allocator:       mock0Allocator,
		notifyIndexChan: make(chan UniqueID, 1),
		broker:          broker.NewCoordinatorBroker(b),
	}
	RegisterDDLCallbacks(s)
	s.stateCode.Store(commonpb.StateCode_Healthy)

	req := &indexpb.CreateIndexRequest{
		FieldID:     0,
		IndexName:   "a",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "varchar"}, {Key: common.JSONPathKey, Value: "json[\"a\"]"}},
	}
	resp, err := s.CreateIndex(context.Background(), req)
	assert.NoError(t, merr.CheckRPCCall(resp, err))

	req = &indexpb.CreateIndexRequest{
		FieldID:     0,
		IndexName:   "",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "varchar"}, {Key: common.JSONPathKey, Value: "json[\"c\"]"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.NoError(t, merr.CheckRPCCall(resp, err))

	// different json field with same json path
	req = &indexpb.CreateIndexRequest{
		FieldID:     1,
		IndexName:   "",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "varchar"}, {Key: common.JSONPathKey, Value: "json2[\"c\"]"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.NoError(t, merr.CheckRPCCall(resp, err))

	// duplicated index with same params
	req = &indexpb.CreateIndexRequest{
		FieldID:     0,
		IndexName:   "a",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "varchar"}, {Key: common.JSONPathKey, Value: "json[\"a\"]"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.NoError(t, merr.CheckRPCCall(resp, err))

	// duplicated index with different cast type
	req = &indexpb.CreateIndexRequest{
		FieldID:     0,
		IndexName:   "a",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "double"}, {Key: common.JSONPathKey, Value: "json[\"a\"]"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.Error(t, merr.CheckRPCCall(resp, err))

	// duplicated index with different index name
	req = &indexpb.CreateIndexRequest{
		FieldID:     0,
		IndexName:   "b",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "double"}, {Key: common.JSONPathKey, Value: "json[\"a\"]"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.Error(t, merr.CheckRPCCall(resp, err))

	// another field json index with same index name
	req = &indexpb.CreateIndexRequest{
		FieldID:     0,
		IndexName:   "a",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "double"}, {Key: common.JSONPathKey, Value: "json[\"b\"]"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.Error(t, merr.CheckRPCCall(resp, err))

	// lack of json params
	req = &indexpb.CreateIndexRequest{
		FieldID:     0,
		IndexName:   "a",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONPathKey, Value: "json[\"a\"]"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.Error(t, merr.CheckRPCCall(resp, err))

	// incorrect field name in json path
	req = &indexpb.CreateIndexRequest{
		FieldID:     1,
		IndexName:   "c",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "double"}, {Key: common.JSONPathKey, Value: "bad_json[\"a\"]"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.Error(t, merr.CheckRPCCall(resp, err))

	// dynamic field
	req = &indexpb.CreateIndexRequest{
		FieldID:     2,
		IndexName:   "",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "double"}, {Key: common.JSONPathKey, Value: "dynamic_a_field"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.NoError(t, merr.CheckRPCCall(resp, err))

	// wrong path: missing quotes
	req = &indexpb.CreateIndexRequest{
		FieldID:     0,
		IndexName:   "d",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "double"}, {Key: common.JSONPathKey, Value: "json[a][\"b\"]"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.Error(t, merr.CheckRPCCall(resp, err))

	// wrong path: missing closing quote
	req = &indexpb.CreateIndexRequest{
		FieldID:     0,
		IndexName:   "e",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "double"}, {Key: common.JSONPathKey, Value: "json[\"a\"][\"b"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.Error(t, merr.CheckRPCCall(resp, err))

	// wrong path: malformed brackets
	req = &indexpb.CreateIndexRequest{
		FieldID:     0,
		IndexName:   "f",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "double"}, {Key: common.JSONPathKey, Value: "json[\"a\"[\"b]"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.Error(t, merr.CheckRPCCall(resp, err))

	// valid path with array index
	req = &indexpb.CreateIndexRequest{
		FieldID:     0,
		IndexName:   "g",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "double"}, {Key: common.JSONPathKey, Value: "json[\"a\"][0][\"b\"]"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.NoError(t, merr.CheckRPCCall(resp, err))

	// test json flat index
	req = &indexpb.CreateIndexRequest{
		FieldID:     0,
		IndexName:   "h",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: strconv.Itoa(int(schemapb.DataType_JSON))}, {Key: common.JSONPathKey, Value: "json[\"a\"][\"b\"]"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.NoError(t, merr.CheckRPCCall(resp, err))

	// test json flat index with dynamic field
	req = &indexpb.CreateIndexRequest{
		FieldID:     2,
		IndexName:   "i",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: strconv.Itoa(int(schemapb.DataType_JSON))}, {Key: common.JSONPathKey, Value: "dynamic"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.NoError(t, merr.CheckRPCCall(resp, err))

	// Flat metadata remains visible and repeated creates retain the successful hint.
	assert.Contains(t, resp.GetReason(), "deprecated")
	req = &indexpb.CreateIndexRequest{
		FieldID:     0,
		IndexName:   "h",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: strconv.Itoa(int(schemapb.DataType_JSON))}, {Key: common.JSONPathKey, Value: "json[\"a\"][\"b\"]"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.NoError(t, merr.CheckRPCCall(resp, err))
	assert.Contains(t, resp.GetReason(), "deprecated")
	assert.Len(t, indexMeta.GetIndexesForCollection(req.GetCollectionID(), "h"), 1)

	// Ignored JSON extras on a scalar index must not change its semantics or hint.
	req = &indexpb.CreateIndexRequest{FieldID: 3, IndexName: "scalar", IndexParams: []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: "INVERTED"},
		{Key: common.JSONCastTypeKey, Value: "JSON"},
		{Key: common.JSONPathKey, Value: ""},
	}}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.NoError(t, merr.CheckRPCCall(resp, err))
	assert.Empty(t, resp.GetReason())

	// duplicated json flat index
	req = &indexpb.CreateIndexRequest{
		FieldID:     0,
		IndexName:   "a",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: strconv.Itoa(int(schemapb.DataType_JSON))}, {Key: common.JSONPathKey, Value: "json[\"a\"]"}},
	}
	resp, err = s.CreateIndex(context.Background(), req)
	assert.Error(t, merr.CheckRPCCall(resp, err))
}

func newIndexMetaForMultiIndexTest(t *testing.T, indexes ...*model.Index) *index.IndexMeta {
	t.Helper()
	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil).Maybe()
	// NewIndexMeta loads the meta cache, which asks the catalog for its snapshot.
	catalog.EXPECT().List(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	m, err := index.NewIndexMeta(context.Background(), catalog, nil)
	require.NoError(t, err)
	for _, idx := range indexes {
		require.NoError(t, m.CreateIndex(context.Background(), idx))
	}
	return m
}

// storedIndex builds an index as it would be persisted by CreateIndex.
func storedIndex(collID, fieldID, indexID int64, name string, params ...*commonpb.KeyValuePair) *model.Index {
	return &model.Index{
		CollectionID:    collID,
		FieldID:         fieldID,
		IndexID:         indexID,
		IndexName:       name,
		IndexParams:     params,
		UserIndexParams: params,
	}
}

// setMultiScalarIndex sets dataCoord.index.multiScalarIndex.enable for the test.
func setMultiScalarIndex(t *testing.T, value string) {
	orig := Params.DataCoordCfg.MultiScalarIndexEnable.SwapTempValue(value)
	t.Cleanup(func() {
		Params.DataCoordCfg.MultiScalarIndexEnable.SwapTempValue(orig)
	})
}

// Fixture ids shared by the multi-index creation tests.
const (
	multiIndexCollID    = UniqueID(1)
	multiIndexPKFID     = UniqueID(1)
	multiIndexScalarFID = UniqueID(100)
	multiIndexVectorFID = UniqueID(101)
	multiIndexJSONFID   = UniqueID(102)
)

// multiIndexSchema is the collection schema the fixture requests are written
// against: one scalar, one vector and one JSON field, matching the fixture ids.
func multiIndexSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "multi_index",
		Fields: []*schemapb.FieldSchema{
			{FieldID: multiIndexPKFID, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: multiIndexScalarFID, Name: "scalar", DataType: schemapb.DataType_Int64},
			{
				FieldID: multiIndexVectorFID, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
			{FieldID: multiIndexJSONFID, Name: "json", DataType: schemapb.DataType_JSON},
		},
	}
}

func newMultiIndexPolicyTestServer(t *testing.T) (*Server, func(int32)) {
	initStreamingSystem(t)
	setMultiScalarIndex(t, "true")

	catalog := catalogmocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil).Maybe()

	// The collection registry lives in the shared MetaStore; building it from the
	// same catalog keeps this fixture's one mock in charge of collection lookups.
	metaStore := metacache.NewMetaStore(catalog)
	// CreateIndex resolves the field type from the collection schema, so the fixture
	// collection carries the same schema the requests are written against.
	metaStore.PutCollection(&metacache.CollectionInfo{ID: multiIndexCollID, Schema: multiIndexSchema()})

	resolvedVersion := common.CurrentScalarIndexEngineVersion
	mockVM := index.NewMockVersionManager(t)
	mockVM.EXPECT().ResolveScalarIndexVersion().RunAndReturn(func() int32 { return resolvedVersion }).Maybe()

	// meta.NewMeta loads the meta cache, which asks the catalog for its snapshot.
	catalog.EXPECT().List(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	brk := broker.NewMockBroker(t)
	mt, err := meta.NewMeta(context.Background(), catalog, nil, metaStore, brk,
		index.LoadIndexTestMetas(catalog, &index.IndexTestMetas{}))
	require.NoError(t, err)

	s := &Server{
		meta:        mt,
		domainMetas: domainMetas{indexMeta: newIndexMetaForMultiIndexTest(t)},
		broker:      brk,
		allocator: func() allocator.Allocator {
			a := allocator.NewMockAllocator(t)
			a.EXPECT().AllocID(mock.Anything).Return(int64(2001), nil).Maybe()
			return a
		}(),
		notifyIndexChan:           make(chan UniqueID, 1),
		indexEngineVersionManager: mockVM,
	}
	RegisterDDLCallbacks(s)
	s.stateCode.Store(commonpb.StateCode_Healthy)

	return s, func(version int32) { resolvedVersion = version }
}

func multiIndexIndexType(indexType string) []*commonpb.KeyValuePair {
	return []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexType}}
}

func multiIndexDimParams() []*commonpb.KeyValuePair {
	return []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}
}

func multiIndexJSONParams(path string) []*commonpb.KeyValuePair {
	return []*commonpb.KeyValuePair{
		{Key: common.JSONPathKey, Value: path},
		{Key: common.JSONCastTypeKey, Value: "varchar"},
	}
}

func multiIndexCreateReq(fieldID int64, name string, params, typeParams []*commonpb.KeyValuePair) *indexpb.CreateIndexRequest {
	return &indexpb.CreateIndexRequest{
		CollectionID:    multiIndexCollID,
		FieldID:         fieldID,
		IndexName:       name,
		TypeParams:      typeParams,
		IndexParams:     params,
		UserIndexParams: params,
		Timestamp:       100,
	}
}

// TestServer_CreateIndex_MultiIndexPolicy covers G1 and G2 end to end through
// Server.CreateIndex: the policy runs before any metadata is written, so the
// rejection is visible to the client and no index is persisted.
func TestServer_CreateIndex_MultiIndexPolicy(t *testing.T) {
	// CreateIndex only broadcasts: the index is persisted by the DDL callback that
	// consumes the WAL message. These cases therefore assert the RPC contract of the
	// policy (accepted / refused with which error), not the persisted row count --
	// persistence is covered by the DDL callback tests.
	s, _ := newMultiIndexPolicyTestServer(t)
	ctx := context.Background()

	t.Run("first index on the scalar field accepted", func(t *testing.T) {
		resp, err := s.CreateIndex(ctx, multiIndexCreateReq(multiIndexScalarFID, "scalar_inverted", multiIndexIndexType("INVERTED"), nil))
		assert.NoError(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("second index on the scalar field accepted once the gate has opened", func(t *testing.T) {
		setMultiScalarIndex(t, "true")
		defer setMultiScalarIndex(t, "true")

		resp, err := s.CreateIndex(ctx, multiIndexCreateReq(multiIndexScalarFID, "scalar_stl_sort", multiIndexIndexType("STL_SORT"), nil))
		assert.NoError(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("second index on the scalar field rejected while the switch is off", func(t *testing.T) {
		setMultiScalarIndex(t, "false")

		resp, err := s.CreateIndex(ctx, multiIndexCreateReq(multiIndexScalarFID, "scalar_bitmap_off", multiIndexIndexType("BITMAP"), nil))
		assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
		assert.Contains(t, resp.GetReason(), "creating multiple indexes on same field is not supported")
		assert.False(t, resp.GetRetriable())
	})

	t.Run("pending software upgrade gate (auto) rejects second index as invalid", func(t *testing.T) {
		setMultiScalarIndex(t, "auto")

		resp, err := s.CreateIndex(ctx, multiIndexCreateReq(multiIndexScalarFID, "scalar_bitmap", multiIndexIndexType("BITMAP"), nil))
		assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
		assert.Contains(t, resp.GetReason(), "creating multiple indexes on same field is not supported")
		assert.False(t, resp.GetRetriable())
	})

	t.Run("json indexes on different paths are not gated", func(t *testing.T) {
		setMultiScalarIndex(t, "auto")

		resp, err := s.CreateIndex(ctx, multiIndexCreateReq(multiIndexJSONFID, "json_a", multiIndexJSONParams(`json["a"]`), nil))
		assert.NoError(t, merr.CheckRPCCall(resp, err))
		// a second path on the same json field is the pre-existing capability
		resp, err = s.CreateIndex(ctx, multiIndexCreateReq(multiIndexJSONFID, "json_b", multiIndexJSONParams(`json["b"]`), nil))
		assert.NoError(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("second index on the vector field rejected", func(t *testing.T) {
		resp, err := s.CreateIndex(ctx, multiIndexCreateReq(multiIndexVectorFID, "vec_ivf", multiIndexIndexType("IVF_FLAT"), multiIndexDimParams()))
		assert.NoError(t, merr.CheckRPCCall(resp, err))

		resp, err = s.CreateIndex(ctx, multiIndexCreateReq(multiIndexVectorFID, "vec_hnsw", multiIndexIndexType("HNSW"), multiIndexDimParams()))
		assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
		assert.Contains(t, resp.GetReason(), "creating multiple indexes on a vector field is not supported")
	})
}

// TestServer_CreateIndex_IdenticalReplayIsNotASecondIndex pins the pre-existing
// invariant that replaying a CreateIndex stays idempotent -- same name, same
// field, same params -> a no-op (TestServer_CreateIndex/success_with_index_exist
// has covered the vector case long before this feature). A client retry, an SDK
// retry, a DDL replay and a snapshot restore all rely on it.
//
// It goes through Server.CreateIndex, so it pins the wiring as well:
// PlanCreateIndex recognizes the replay before the readiness gate, reuses the
// existing name, and reports ErrIndexOperationIgnored.
func TestServer_CreateIndex_IdenticalReplayIsNotASecondIndex(t *testing.T) {
	s, _ := newMultiIndexPolicyTestServer(t)
	ctx := context.Background()

	t.Run("identical replay on a vector field stays idempotent", func(t *testing.T) {
		req := multiIndexCreateReq(multiIndexVectorFID, "vec_replay", multiIndexIndexType("IVF_FLAT"), multiIndexDimParams())
		resp, err := s.CreateIndex(ctx, req)
		assert.NoError(t, merr.CheckRPCCall(resp, err))

		// the very same request again: no new index, the call is a no-op
		replay := multiIndexCreateReq(multiIndexVectorFID, "vec_replay", multiIndexIndexType("IVF_FLAT"), multiIndexDimParams())
		resp, err = s.CreateIndex(ctx, replay)
		assert.NoError(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("identical replay on a scalar field is not gated by auto or false", func(t *testing.T) {
		req := multiIndexCreateReq(multiIndexScalarFID, "scalar_replay", multiIndexIndexType("INVERTED"), nil)
		resp, err := s.CreateIndex(ctx, req)
		assert.NoError(t, merr.CheckRPCCall(resp, err))

		// a replay creates a second index only if it is NOT recognized as a
		// replay, so the rolling-upgrade gate must not apply to it
		setMultiScalarIndex(t, "auto")
		replay := multiIndexCreateReq(multiIndexScalarFID, "scalar_replay", multiIndexIndexType("INVERTED"), nil)
		resp, err = s.CreateIndex(ctx, replay)
		assert.NoError(t, merr.CheckRPCCall(resp, err))

		setMultiScalarIndex(t, "false")
		resp, err = s.CreateIndex(ctx, replay)
		assert.NoError(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("idempotent replay still rejects invalid index params such as offset cache on INVERTED", func(t *testing.T) {
		invalidParams := []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "INVERTED"},
			{Key: common.IndexOffsetCacheEnabledKey, Value: "true"},
		}
		badReplay := multiIndexCreateReq(multiIndexScalarFID, "scalar_replay", invalidParams, nil)
		resp, err := s.CreateIndex(ctx, badReplay)
		assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
		assert.Contains(t, resp.GetReason(), "invalid offset cache index params")
	})
}

func TestServer_CreateIndex_ReturnsResolvedIndexNameInExtraInfo(t *testing.T) {
	setMultiScalarIndex(t, "true")
	ctx := context.Background()

	t.Run("explicit index name returned in ExtraInfo", func(t *testing.T) {
		s, _ := newMultiIndexPolicyTestServer(t)
		resp, err := s.CreateIndex(ctx, multiIndexCreateReq(multiIndexScalarFID, "custom_scalar_idx", multiIndexIndexType("INVERTED"), nil))
		require.NoError(t, merr.CheckRPCCall(resp, err))
		assert.Equal(t, "custom_scalar_idx", resp.GetExtraInfo()[common.IndexNameKey])
	})

	t.Run("unnamed scalar index returns default field name in ExtraInfo", func(t *testing.T) {
		s, _ := newMultiIndexPolicyTestServer(t)
		resp, err := s.CreateIndex(ctx, multiIndexCreateReq(multiIndexScalarFID, "", multiIndexIndexType("STL_SORT"), nil))
		require.NoError(t, merr.CheckRPCCall(resp, err))
		assert.Equal(t, "scalar", resp.GetExtraInfo()[common.IndexNameKey])
	})

	t.Run("unnamed json path index returns default pointer name in ExtraInfo", func(t *testing.T) {
		s, _ := newMultiIndexPolicyTestServer(t)
		resp, err := s.CreateIndex(ctx, multiIndexCreateReq(multiIndexJSONFID, "", multiIndexJSONParams(`json["a"]["b"]`), nil))
		require.NoError(t, merr.CheckRPCCall(resp, err))
		assert.Equal(t, "json/a/b", resp.GetExtraInfo()[common.IndexNameKey])
	})

	t.Run("idempotent unnamed replay returns existing custom index name in ExtraInfo", func(t *testing.T) {
		s, _ := newMultiIndexPolicyTestServer(t)
		require.NoError(t, s.indexMeta.CreateIndex(ctx, storedIndex(
			multiIndexCollID,
			multiIndexScalarFID,
			4001,
			"custom_existing_inverted",
			multiIndexIndexType("INVERTED")...,
		)))

		resp, err := s.CreateIndex(ctx, multiIndexCreateReq(multiIndexScalarFID, "", multiIndexIndexType("INVERTED"), nil))
		require.NoError(t, merr.CheckRPCCall(resp, err))
		assert.Equal(t, "custom_existing_inverted", resp.GetExtraInfo()[common.IndexNameKey])
	})
}

// TestServer_DescribeIndexReturnsAscendingIndexID pins a deterministic response
// order. The store behind DescribeIndex is a map, so before this it changed
// between calls -- and anything deriving "the field's index" from the list (the
// proxy building a load config) would flap. Ordering is a convenience for every
// client; selecting a specific index still has to be done by indexID.
func TestServer_DescribeIndexReturnsAscendingIndexID(t *testing.T) {
	s, setResolvedVersion := newMultiIndexPolicyTestServer(t)
	setResolvedVersion(common.CurrentScalarIndexEngineVersion)
	setMultiScalarIndex(t, "true")
	ctx := context.Background()

	// CreateIndex only broadcasts; the rows come from the DDL callback. DescribeIndex
	// is about the order of the rows that exist, so the fixture writes them directly.
	seed := func(fieldID, indexID int64, name string, params ...*commonpb.KeyValuePair) {
		t.Helper()
		require.NoError(t, s.indexMeta.CreateIndex(ctx, storedIndex(multiIndexCollID, fieldID, indexID, name, params...)))
	}

	// three indexes on one scalar field
	seed(multiIndexScalarFID, 3001, "ord_inverted", multiIndexIndexType("INVERTED")...)
	seed(multiIndexScalarFID, 3002, "ord_bitmap", multiIndexIndexType("BITMAP")...)
	seed(multiIndexScalarFID, 3003, "ord_stl_sort", multiIndexIndexType("STL_SORT")...)

	// one more index on a later field: the result is field-major, so an index on a
	// later field never precedes one on an earlier field
	jsonParams := append(multiIndexIndexType("INVERTED"),
		&commonpb.KeyValuePair{Key: common.JSONCastTypeKey, Value: "varchar"},
		&commonpb.KeyValuePair{Key: common.JSONPathKey, Value: `json["a"]`})
	seed(multiIndexJSONFID, 3004, "ord_json", jsonParams...)

	// the same call twice: sorted each time, and identical between calls even
	// though the underlying iteration order is not deterministic
	var first []int64
	for round := 0; round < 2; round++ {
		resp, err := s.DescribeIndex(ctx, &indexpb.DescribeIndexRequest{
			CollectionID: multiIndexCollID,
		})
		if !assert.NoError(t, merr.CheckRPCCall(resp, err)) {
			return
		}
		ids := make([]int64, 0, len(resp.GetIndexInfos()))
		for _, info := range resp.GetIndexInfos() {
			ids = append(ids, (info.GetFieldID()<<32)|(info.GetIndexID()&0xffffffff))
		}
		if !assert.Len(t, ids, 4) {
			return
		}
		for i := 1; i < len(ids); i++ {
			assert.Less(t, ids[i-1], ids[i],
				"index infos must come back sorted by (fieldID, indexID), got %v", ids)
		}
		if round == 0 {
			first = ids
		} else {
			assert.Equal(t, first, ids, "the order must not change between calls")
		}
	}
}

func TestServer_CreateIndex_MultiIndexNamingAndCap(t *testing.T) {
	s, setResolvedVersion := newMultiIndexPolicyTestServer(t)
	setResolvedVersion(common.CurrentScalarIndexEngineVersion)
	ctx := context.Background()

	ngram := func(n int) []*commonpb.KeyValuePair {
		return append(multiIndexIndexType("NGRAM"),
			&commonpb.KeyValuePair{Key: "min_gram", Value: "2"},
			&commonpb.KeyValuePair{Key: "max_gram", Value: fmt.Sprint(3 + n)})
	}

	// The first unnamed index takes the fixed name derived from the field.
	resp, err := s.CreateIndex(ctx, multiIndexCreateReq(multiIndexScalarFID, "", multiIndexIndexType("INVERTED"), nil))
	require.NoError(t, merr.CheckRPCCall(resp, err))
	require.Eventually(t, func() bool {
		return len(s.indexMeta.GetIndexesForCollection(multiIndexCollID, "")) == 1
	}, 2*time.Second, 10*time.Millisecond)
	infos := s.indexMeta.GetIndexesForCollection(multiIndexCollID, "")
	require.Len(t, infos, 1)
	assert.Equal(t, "scalar", infos[0].IndexName)

	// A second unnamed index derives the same name and hits derived-name collision, not an ordinal suffix.
	resp, err = s.CreateIndex(ctx, multiIndexCreateReq(multiIndexScalarFID, "", ngram(1), nil))
	assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
	assert.Contains(t, resp.GetReason(), "specify index_name explicitly")

	// The same unnamed request again is a replay: same name, same definition.
	resp, err = s.CreateIndex(ctx, multiIndexCreateReq(multiIndexScalarFID, "", multiIndexIndexType("INVERTED"), nil))
	assert.NoError(t, merr.CheckRPCCall(resp, err))

	// Dynamic MultiScalarIndexMaxNumPerField override enforces the configured cap.
	origCap := Params.DataCoordCfg.MultiScalarIndexMaxNumPerField.SwapTempValue("3")
	for i := len(s.indexMeta.GetFieldIndexes(multiIndexCollID, multiIndexScalarFID, "")); i < 3; i++ {
		require.NoError(t, s.indexMeta.CreateIndex(ctx, &model.Index{
			CollectionID: multiIndexCollID,
			FieldID:      multiIndexScalarFID,
			IndexName:    fmt.Sprintf("cap_index_%d", i),
			IndexID:      int64(9000 + i),
			IndexParams:  ngram(i),
		}))
	}
	resp, err = s.CreateIndex(ctx, multiIndexCreateReq(multiIndexScalarFID, "cap_overflow_3", multiIndexIndexType("BITMAP"), nil))
	assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
	assert.Contains(t, resp.GetReason(), "the limit is 3")
	Params.DataCoordCfg.MultiScalarIndexMaxNumPerField.SwapTempValue(origCap)

	// Default ten indexes per field at most, whatever their names.
	capLimit := Params.DataCoordCfg.MultiScalarIndexMaxNumPerField.GetAsInt()
	require.Equal(t, 10, capLimit)
	for i := len(s.indexMeta.GetFieldIndexes(multiIndexCollID, multiIndexScalarFID, "")); i < capLimit; i++ {
		require.NoError(t, s.indexMeta.CreateIndex(ctx, &model.Index{
			CollectionID: multiIndexCollID,
			FieldID:      multiIndexScalarFID,
			IndexName:    fmt.Sprintf("cap_index_%d", i),
			IndexID:      int64(9000 + i),
			IndexParams:  ngram(i),
		}))
	}
	require.Len(t, s.indexMeta.GetFieldIndexes(multiIndexCollID, multiIndexScalarFID, ""), capLimit)
	resp, err = s.CreateIndex(ctx, multiIndexCreateReq(multiIndexScalarFID, "cap_index_11", ngram(11), nil))
	assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid, "the eleventh index on one field must be refused")
	assert.Contains(t, resp.GetReason(), "the limit is 10")
}

// TestServer_CreateIndex_JSONCapPerPath pins the cap scope: the per-key limit
// applies to one JSON path, so a field that already indexes ten distinct paths
// still accepts an eleventh path (that freedom predates multi-index), while an
// eleventh index on a single path is refused.
func TestServer_CreateIndex_JSONCapPerPath(t *testing.T) {
	s, setResolvedVersion := newMultiIndexPolicyTestServer(t)
	setResolvedVersion(common.CurrentScalarIndexEngineVersion)
	setMultiScalarIndex(t, "true")
	ctx := context.Background()

	seed := func(path string, i int) {
		require.NoError(t, s.indexMeta.CreateIndex(ctx, &model.Index{
			CollectionID: multiIndexCollID,
			FieldID:      multiIndexJSONFID,
			IndexName:    fmt.Sprintf("json_%s_%d", path, i),
			IndexID:      int64(7000 + len(path)*10 + i),
			IndexParams: append(multiIndexIndexType("INVERTED"),
				&commonpb.KeyValuePair{Key: common.JSONPathKey, Value: path},
				&commonpb.KeyValuePair{Key: common.JSONCastTypeKey, Value: "DOUBLE"}),
			IsDeleted: false,
		}))
	}

	capLimit := Params.DataCoordCfg.MultiScalarIndexMaxNumPerField.GetAsInt()
	// Ten indexes spread over ten paths.
	for i := 0; i < capLimit; i++ {
		seed(fmt.Sprintf("/p%d", i), i)
	}

	// A new path is still accepted.
	resp, err := s.CreateIndex(ctx, multiIndexCreateReq(multiIndexJSONFID, "json_new_path",
		append(multiIndexIndexType("INVERTED"),
			&commonpb.KeyValuePair{Key: common.JSONPathKey, Value: `json["fresh"]`},
			&commonpb.KeyValuePair{Key: common.JSONCastTypeKey, Value: "DOUBLE"}), nil))
	assert.NoError(t, merr.CheckRPCCall(resp, err))

	// A tenth+ first index on one path is refused: fill /p0 up to the cap.
	for i := 1; i < capLimit; i++ {
		seed("/p0", 100+i)
	}
	// A different cast so this is a new definition, not a replay of a seeded one.
	resp, err = s.CreateIndex(ctx, multiIndexCreateReq(multiIndexJSONFID, "json_p0_overflow",
		append(multiIndexIndexType("INVERTED"),
			&commonpb.KeyValuePair{Key: common.JSONPathKey, Value: `json["p0"]`},
			&commonpb.KeyValuePair{Key: common.JSONCastTypeKey, Value: "varchar"}), nil))
	assert.Error(t, merr.CheckRPCCall(resp, err), "an eleventh index on one path must be refused")
}

func TestServer_AlterIndex_ScalarVisiblePropertyAndEmptyIndexName(t *testing.T) {
	s, _ := newMultiIndexPolicyTestServer(t)
	s.indexMeta.Catalog.(*catalogmocks.GenericCatalog).EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.IndexType)).Return(nil).Maybe()
	mockHandler := meta.NewNMockHandler(t)
	mockHandler.EXPECT().GetCollection(mock.Anything, multiIndexCollID).Return(&meta.CollectionInfo{
		ID:     multiIndexCollID,
		Schema: multiIndexSchema(),
	}, nil).Maybe()
	s.handler = mockHandler
	ctx := context.Background()

	// Empty index_name on AlterIndex is rejected with ErrParameterInvalid.
	resp, err := s.AlterIndex(ctx, &indexpb.AlterIndexRequest{
		CollectionID: multiIndexCollID,
		IndexName:    "",
		Params:       []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}},
	})
	assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
	assert.Contains(t, resp.GetReason(), "index name is empty")

	require.NoError(t, s.indexMeta.CreateIndex(ctx, storedIndex(
		multiIndexCollID, multiIndexScalarFID, 8001, "title_ngram", multiIndexIndexType("INVERTED")...)))

	// Empty index_name on AlterIndex remains rejected even when the collection has a single index.
	resp, err = s.AlterIndex(ctx, &indexpb.AlterIndexRequest{
		CollectionID: multiIndexCollID,
		IndexName:    "",
		Params:       []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}},
	})
	assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

	// Explicit index_name alters visible=false and DeleteKeys restores default visible=true.
	resp, err = s.AlterIndex(ctx, &indexpb.AlterIndexRequest{
		CollectionID: multiIndexCollID,
		IndexName:    "title_ngram",
		Params:       []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	idx := s.indexMeta.GetIndexesForCollection(multiIndexCollID, "title_ngram")[0]
	visible, ok := common.IsIndexVisible(idx.IndexParams...)
	assert.True(t, ok)
	assert.False(t, visible)

	resp, err = s.AlterIndex(ctx, &indexpb.AlterIndexRequest{
		CollectionID: multiIndexCollID,
		IndexName:    "title_ngram",
		DeleteKeys:   []string{common.IndexVisibleKey},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	idx = s.indexMeta.GetIndexesForCollection(multiIndexCollID, "title_ngram")[0]
	visible, ok = common.IsIndexVisible(idx.IndexParams...)
	assert.False(t, ok)
	assert.True(t, visible)

	require.NoError(t, s.indexMeta.CreateIndex(ctx, storedIndex(
		multiIndexCollID, multiIndexVectorFID, 8002, "vec_hnsw", multiIndexIndexType("HNSW")...)))

	// DropIndex with empty index_name and DropAll=false reports ErrIndexDuplicate when >=2 indexes exist.
	resp, err = s.DropIndex(ctx, &indexpb.DropIndexRequest{
		CollectionID: multiIndexCollID,
		IndexName:    "",
		DropAll:      false,
	})
	assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrIndexDuplicate)

	// Under broadcast lock, AlterIndex rejects non-visible param mutations on a loaded collection
	// while still permitting visible toggles.
	mockMix := mocks.NewMixCoord(t)
	mockMix.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{
		Status:        merr.Success(),
		CollectionIDs: []int64{multiIndexCollID},
	}, nil).Once()
	s.mixCoord = mockMix
	resp, err = s.AlterIndex(ctx, &indexpb.AlterIndexRequest{
		CollectionID: multiIndexCollID,
		IndexName:    "title_ngram",
		Params:       []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
	})
	assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrCollectionLoaded)

	resp, err = s.AlterIndex(ctx, &indexpb.AlterIndexRequest{
		CollectionID: multiIndexCollID,
		IndexName:    "title_ngram",
		Params:       []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}},
	})
	assert.NoError(t, merr.CheckRPCCall(resp, err))

	// When QueryCoord returns ErrCollectionNotLoaded in Status (err == nil),
	// non-visible AlterIndex and DropIndex must treat the collection as unloaded and succeed.
	mockMix.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{
		Status: merr.Status(merr.WrapErrCollectionNotLoaded(multiIndexCollID)),
	}, nil).Twice()
	resp, err = s.AlterIndex(ctx, &indexpb.AlterIndexRequest{
		CollectionID: multiIndexCollID,
		IndexName:    "title_ngram",
		Params:       []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
	})
	assert.NoError(t, merr.CheckRPCCall(resp, err))

	resp, err = s.DropIndex(ctx, &indexpb.DropIndexRequest{
		CollectionID: multiIndexCollID,
		IndexName:    "vec_hnsw",
	})
	assert.NoError(t, merr.CheckRPCCall(resp, err))

	// Genuine coordinator errors (e.g. ErrServiceNotReady) must still propagate.
	mockMix.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{
		Status: merr.Status(merr.WrapErrServiceNotReady("querycoord", 1, "initializing")),
	}, nil).Twice()
	resp, err = s.AlterIndex(ctx, &indexpb.AlterIndexRequest{
		CollectionID: multiIndexCollID,
		IndexName:    "title_ngram",
		Params:       []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "false"}},
	})
	assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrServiceNotReady)

	resp, err = s.DropIndex(ctx, &indexpb.DropIndexRequest{
		CollectionID: multiIndexCollID,
		IndexName:    "title_ngram",
	})
	assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrServiceNotReady)

	// AlterIndex WAL ACK callback must publish updated index visibility to QueryView.
	mt := meta.NewEmptyTestMeta()
	mt.IndexCatalog = s.indexMeta
	s.meta = mt
	RegisterDDLCallbacks(s)

	var published []int64
	publishPatch := mockey.Mock(qvresource.PublishIndexes).To(func(_ context.Context, collID int64) error {
		published = append(published, collID)
		return nil
	}).Build()
	defer publishPatch.UnPatch()

	resp, err = s.AlterIndex(ctx, &indexpb.AlterIndexRequest{
		CollectionID: multiIndexCollID,
		IndexName:    "title_ngram",
		Params:       []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "true"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assert.Equal(t, []int64{multiIndexCollID}, published)
}

func TestServer_CreateIndex_Stage1EdgeCases(t *testing.T) {
	s, setResolvedVersion := newMultiIndexPolicyTestServer(t)
	ctx := context.Background()

	t.Run("retired Asceneding and marisa-trie aliases are rejected in CreateIndex", func(t *testing.T) {
		setResolvedVersion(3)
		for _, tc := range []struct {
			fieldID   int64
			indexName string
			indexType string
		}{
			{fieldID: multiIndexScalarFID, indexName: "int_asceneding", indexType: "Asceneding"},
			{fieldID: multiIndexScalarFID, indexName: "str_marisa", indexType: "marisa-trie"},
		} {
			resp, err := s.CreateIndex(ctx, multiIndexCreateReq(tc.fieldID, tc.indexName, []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: tc.indexType},
			}, nil))
			assert.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid, tc.indexType)
		}
	})
}
