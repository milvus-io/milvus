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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blang/semver/v4"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/uniquejob"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	pkTestCollectionID = UniqueID(1)
	pkTestFieldID      = UniqueID(100)
	pkTestVChannel0    = "by-dev-rootcoord-dml_0_1v0"
	pkTestVChannel1    = "by-dev-rootcoord-dml_1_1v1"
)

type pkTestMemKV struct {
	mu   sync.RWMutex
	data map[string]string
}

func newPKTestMemKV() *pkTestMemKV {
	return &pkTestMemKV{data: make(map[string]string)}
}

func (m *pkTestMemKV) Save(_ context.Context, key, value string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = value
	return nil
}

func (m *pkTestMemKV) MultiSave(_ context.Context, kvs map[string]string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, v := range kvs {
		m.data[k] = v
	}
	return nil
}

func (m *pkTestMemKV) MultiRemove(_ context.Context, keys []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range keys {
		delete(m.data, k)
	}
	return nil
}

func (m *pkTestMemKV) LoadWithPrefix(_ context.Context, prefix string) ([]string, []string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var keys []string
	for k := range m.data {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	vals := make([]string, len(keys))
	for i, k := range keys {
		vals[i] = m.data[k]
	}
	return keys, vals, nil
}

func (m *pkTestMemKV) GetPath(key string) string { return key }
func (m *pkTestMemKV) MaxTxnOps() int            { return 128 }

type pkTestBroadcasts struct {
	mu        sync.Mutex
	msgs      []message.BroadcastMutableMessage
	outcomeOf func(vchannel string) *anypb.Any
}

func (b *pkTestBroadcasts) list() []message.BroadcastMutableMessage {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]message.BroadcastMutableMessage(nil), b.msgs...)
}

func initPKIndexStreamingSystem(t *testing.T) *pkTestBroadcasts {
	initStreamingSystem(t)

	rec := &pkTestBroadcasts{outcomeOf: func(string) *anypb.Any { return nil }}
	bapi := mock_broadcaster.NewMockBroadcastAPI(t)
	bapi.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
		rec.mu.Lock()
		rec.msgs = append(rec.msgs, msg)
		rec.mu.Unlock()
		results := make(map[string]*message.AppendResult)
		appendResults := make(map[string]*types.AppendResult)
		vchannels := msg.BroadcastHeader().VChannels
		if len(vchannels) == 0 {
			// WithControlChannelBroadcast leaves BroadcastHeader.VChannels empty
			// until the real broadcaster appends the control channel.
			vchannels = []string{funcutil.GetControlChannel("by-dev-rootcoord-dml_0")}
		}
		for _, vchannel := range vchannels {
			msgID := rmq.NewRmqID(1)
			tt := tsoutil.ComposeTSByTime(time.Now())
			var extra *anypb.Any
			if !funcutil.IsControlChannel(vchannel) {
				extra = rec.outcomeOf(vchannel)
			}
			results[vchannel] = &message.AppendResult{
				MessageID:              msgID,
				TimeTick:               tt,
				LastConfirmedMessageID: msgID,
				Extra:                  extra,
			}
			appendResults[vchannel] = &types.AppendResult{
				MessageID:              msgID,
				TimeTick:               tt,
				LastConfirmedMessageID: msgID,
				Extra:                  extra,
			}
		}
		if err := registry.CallMessageAckCallback(context.Background(), msg, results); err != nil {
			return nil, err
		}
		return &types.BroadcastAppendResult{AppendResults: appendResults}, nil
	}).Maybe()
	bapi.EXPECT().Close().Return().Maybe()

	mb := mock_broadcaster.NewMockBroadcaster(t)
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything).Return(bapi, nil).Maybe()
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything, mock.Anything).Return(bapi, nil).Maybe()
	mb.EXPECT().WithResourceKeys(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(bapi, nil).Maybe()
	mb.EXPECT().HasPendingBroadcast(mock.Anything, mock.Anything).Return(false).Maybe()
	mb.EXPECT().Close().Return().Maybe()
	broadcast.Release()
	broadcast.ResetBroadcaster()
	broadcast.Register(mb)
	return rec
}

func pkTestSession(t *testing.T, version string) *sessionutil.MockSession {
	sessions := map[string]*sessionutil.Session{
		"1": {SessionRaw: sessionutil.SessionRaw{ServerID: 1}, Version: semver.MustParse(version)},
	}
	session := sessionutil.NewMockSession(t)
	session.EXPECT().GetSessions(mock.Anything, typeutil.StreamingNodeRole).Return(sessions, 0, nil).Maybe()
	session.EXPECT().GetSessionsWithVersionRange(typeutil.StreamingNodeRole, mock.Anything).RunAndReturn(
		func(_ string, r semver.Range) (map[string]*sessionutil.Session, int64, error) {
			in := make(map[string]*sessionutil.Session)
			for k, s := range sessions {
				if r(s.Version) {
					in[k] = s
				}
			}
			return in, 0, nil
		}).Maybe()
	return session
}

func pkTestSchema(external bool) *schemapb.CollectionSchema {
	schema := &schemapb.CollectionSchema{
		Name: "pk_index",
		Fields: []*schemapb.FieldSchema{
			{FieldID: pkTestFieldID, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}},
		},
	}
	if external {
		schema.Fields[1].ExternalField = "vec"
	}
	return schema
}

type runningCopyJobs struct {
	copysegment.CopySegmentMeta
	n int
}

func (m *runningCopyJobs) CountJobBy(context.Context, ...copysegment.CopySegmentJobFilter) int {
	return m.n
}

func newPKIndexTestServer(t *testing.T, schema *schemapb.CollectionSchema) (*Server, *pkTestBroadcasts) {
	params := paramtable.Get()
	params.Save(params.StreamingCfg.PKIndexEnabled.Key, "true")
	params.Save(params.CommonCfg.UseLoonFFI.Key, "true")
	t.Cleanup(func() {
		params.Reset(params.StreamingCfg.PKIndexEnabled.Key)
		params.Reset(params.CommonCfg.UseLoonFFI.Key)
	})
	rec := initPKIndexStreamingSystem(t)

	catalog := catalogmocks.NewGenericCatalog(t)
	catalogmocks.ExpectSaves(catalog, metastore.IndexType, nil)
	catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.IndexType)).Return(nil).Maybe()
	metaStore := metacache.NewMetaStore(catalog)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID:            pkTestCollectionID,
		DatabaseName:  "default",
		Schema:        schema,
		VChannelNames: []string{pkTestVChannel0, pkTestVChannel1},
	})
	indexMeta := index.NewSegmentIndexMeta(catalog)
	dcMeta := &meta.Meta{
		MetaStore:    metaStore,
		Segments:     meta.NewSegmentsInfo(metaStore),
		IndexCatalog: indexMeta,
	}

	mixCoord := mocks.NewMixCoord(t)
	mixCoord.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{Status: merr.Success()}, nil).Maybe()
	mixCoord.EXPECT().DescribeCollectionInternal(mock.Anything, mock.MatchedBy(func(req *milvuspb.DescribeCollectionRequest) bool {
		return req.GetBase() != nil && req.GetBase().GetMsgType() == commonpb.MsgType_DescribeCollection
	})).Return(&milvuspb.DescribeCollectionResponse{
		Status: merr.Success(),
	}, nil).Maybe()

	jobMeta := uniquejob.NewMeta(newPKTestMemKV(), func() time.Duration { return time.Hour })
	ctrl := uniquejob.NewController(context.Background(), jobMeta, nil, uniquejob.Deps{
		GetCollection: func(collectionID int64) *meta.CollectionInfo {
			return dcMeta.GetCollection(collectionID)
		},
		IsCollectionCreated: func(collectionID int64) bool {
			return dcMeta.GetCollection(collectionID).IsCreated()
		},
	})
	t.Cleanup(func() { ctrl.Close() })
	dcMeta.SetPKUniqueJobFence(jobMeta)

	s := &Server{
		meta:                  dcMeta,
		domainMetas:           domainMetas{indexMeta: indexMeta},
		allocator:             meta.NewMockAllocator(t),
		mixCoord:              mixCoord,
		pkUniqueJobController: ctrl,
		notifyIndexChan:       make(chan UniqueID, 16),
		pkIndexCompensateCh:   make(chan UniqueID, 16),
		session:               pkTestSession(t, common.Version.String()),
	}
	RegisterDDLCallbacks(s)
	s.stateCode.Store(commonpb.StateCode_Healthy)
	return s, rec
}

func pkCreateRequest(indexType string, extra ...*commonpb.KeyValuePair) *indexpb.CreateIndexRequest {
	params := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexType}}
	if indexType == common.KVIndexType && len(extra) == 0 {
		params = append(params, &commonpb.KeyValuePair{Key: common.IndexUniqueKey, Value: "true"})
	} else {
		params = append(params, extra...)
	}
	return &indexpb.CreateIndexRequest{
		CollectionID: pkTestCollectionID,
		FieldID:      pkTestFieldID,
		IndexName:    "pk_idx",
		IndexParams:  params,
		Timestamp:    100,
	}
}

func TestPKIndexCreateRejections(t *testing.T) {
	ctx := context.Background()

	t.Run("switch off", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		paramtable.Get().Save(paramtable.Get().StreamingCfg.PKIndexEnabled.Key, "false")
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
		assert.Empty(t, rec.list())
	})

	t.Run("unique missing, false, invalid, or extra param", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))

		reqMissing := &indexpb.CreateIndexRequest{
			CollectionID: pkTestCollectionID,
			FieldID:      pkTestFieldID,
			IndexName:    "pk_idx",
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: common.KVIndexType}},
			Timestamp:    100,
		}
		status, err := s.CreateIndex(ctx, reqMissing)
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)

		status, err = s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType, &commonpb.KeyValuePair{Key: common.IndexUniqueKey, Value: "false"}))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)

		status, err = s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType, &commonpb.KeyValuePair{Key: common.IndexUniqueKey, Value: "invalid"}))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)

		status, err = s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType,
			&commonpb.KeyValuePair{Key: common.IndexUniqueKey, Value: "true"},
			&commonpb.KeyValuePair{Key: common.IndexVisibleKey, Value: "false"},
		))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)

		status, err = s.CreateIndex(ctx, pkCreateRequest("INVERTED", &commonpb.KeyValuePair{Key: common.IndexUniqueKey, Value: "true"}))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)

		assert.Empty(t, rec.list())
	})

	t.Run("old streaming node", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		s.session = pkTestSession(t, "2.6.5")
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrServiceNotReady)
		assert.Empty(t, rec.list())
	})

	t.Run("not the primary key", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		req := pkCreateRequest(common.KVIndexType)
		req.FieldID = 101
		status, err := s.CreateIndex(ctx, req)
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
		assert.Empty(t, rec.list())
	})

	t.Run("external collection", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(true))
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
		assert.Empty(t, rec.list())
	})

	t.Run("StorageV3-only admission rejects UseLoonFFI=false and V2 segments", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "false")
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrOperationNotSupported)
		assert.Empty(t, rec.list())

		paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "true")
		s.meta.Segments.SetSegment(9, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 9, CollectionID: pkTestCollectionID, State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV2,
		}})
		status, err = s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrOperationNotSupported)
		assert.Empty(t, rec.list())

		// StorageV3 flushed segment without manifest_path is also rejected.
		s.meta.Segments.SetSegment(9, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 9, CollectionID: pkTestCollectionID, State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3, ManifestPath: "",
		}})
		status, err = s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrOperationNotSupported)
		assert.Empty(t, rec.list())
	})

	t.Run("snapshot restore is running", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		s.copySegmentMeta = &runningCopyJobs{n: 1}
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrServiceNotReady)
		assert.Empty(t, rec.list())
	})

	t.Run("unfinished import job is running", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		importMeta := bulkimport.NewMockImportMeta(t)
		importMeta.EXPECT().CountJobBy(mock.Anything, mock.Anything, mock.Anything).Return(1)
		s.importMeta = importMeta
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrServiceNotReady)
		assert.Contains(t, status.GetReason(), "unfinished import")
		assert.Empty(t, rec.list())
	})

	t.Run("active shard split is rejected with ServiceNotReady", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		mc := mocks.NewMixCoord(t)
		mc.EXPECT().DescribeCollectionInternal(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
			Status: merr.Success(),
			ShardInfos: []*schemapb.CollectionShardInfo{
				{VchannelName: pkTestVChannel0, State: schemapb.ShardState_ShardSplitting},
			},
		}, nil)
		s.mixCoord = mc
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrServiceNotReady)
		assert.Contains(t, status.GetReason(), "shard split")
		assert.Empty(t, rec.list())
	})

	t.Run("pending CreateSnapshot is rejected with ServiceNotReady", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		p := mockey.Mock(broadcast.HasPendingBroadcast).Return(true).Build()
		defer p.UnPatch()
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrServiceNotReady)
		assert.Contains(t, status.GetReason(), "pending snapshot")
		assert.Empty(t, rec.list())
	})
}

func TestPKIndexCreateAsyncBackfillOnPopulatedV3Collection(t *testing.T) {
	ctx := context.Background()
	s, rec := newPKIndexTestServer(t, pkTestSchema(false))

	// Populated StorageV3 collection is now ACCEPTED (checkPKIndexCollectionEmpty removed!).
	s.meta.Segments.SetSegment(9, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:             9,
		CollectionID:   pkTestCollectionID,
		State:          commonpb.SegmentState_Flushed,
		NumOfRows:      1000,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath("files/insert_log/1/10/9", 1),
	}})

	status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
	require.NoError(t, err)
	require.NoError(t, merr.Error(status))

	// CreateIndex(KV) uses WithControlChannelBroadcast() (no data vchannels in header).
	msgs := rec.list()
	require.Len(t, msgs, 1)
	bh := msgs[0].BroadcastHeader()
	assert.Empty(t, bh.VChannels)

	// Index is persisted in InProgress state and PKUniqueJob is created with jobID = indexID.
	indexes := s.indexMeta.GetIndexesForCollection(pkTestCollectionID, "")
	require.Len(t, indexes, 1)
	assert.Equal(t, commonpb.IndexState_InProgress, indexes[0].State)
	jobID, active := s.HasActivePKUniqueJob(pkTestCollectionID)
	assert.True(t, active)
	assert.Equal(t, indexes[0].IndexID, jobID)
	assert.True(t, s.meta.IsPKUniqueJobCompactionBlocked(pkTestCollectionID))
	assert.True(t, s.meta.IsCollectionTTLCompactionPaused(pkTestCollectionID))

	// completeIndexInfo MUST report IndexedRows=0, PendingIndexRows=totalRows while InProgress.
	segs := map[int64]*indexStats{
		9: {ID: 9, numRows: 1000, state: commonpb.SegmentState_Flushed},
	}
	info := &indexpb.IndexInfo{}
	s.completeIndexInfo(info, indexes[0], segs, false, 100)
	assert.Equal(t, commonpb.IndexState_InProgress, info.State)
	assert.Equal(t, int64(1000), info.TotalRows)
	assert.Equal(t, int64(0), info.IndexedRows)
	assert.Equal(t, int64(1000), info.PendingIndexRows)

	// Once Finished, completeIndexInfo reports IndexedRows=totalRows, PendingIndexRows=0.
	finishedIdx := *indexes[0]
	finishedIdx.State = commonpb.IndexState_Finished
	s.completeIndexInfo(info, &finishedIdx, segs, false, 100)
	assert.Equal(t, commonpb.IndexState_Finished, info.State)
	assert.Equal(t, int64(1000), info.IndexedRows)
	assert.Equal(t, int64(0), info.PendingIndexRows)

	// Idempotent duplicate request is ignored without broadcasting again.
	status, err = s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
	require.NoError(t, err)
	require.NoError(t, merr.Error(status))
	assert.Len(t, rec.list(), 1)

	// Unnamed duplicate request with uppercase TRUE is also idempotent.
	reqUnnamed := pkCreateRequest(common.KVIndexType, &commonpb.KeyValuePair{Key: common.IndexUniqueKey, Value: "TRUE"})
	reqUnnamed.IndexName = ""
	status, err = s.CreateIndex(ctx, reqUnnamed)
	require.NoError(t, err)
	require.NoError(t, merr.Error(status))
	assert.Len(t, rec.list(), 1)
}

func TestPKIndexDescribeIndexNamedFallbackAfterDropFailed(t *testing.T) {
	ctx := context.Background()
	s, rec := newPKIndexTestServer(t, pkTestSchema(false))

	status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
	require.NoError(t, err)
	require.NoError(t, merr.Error(status))

	indexes := s.indexMeta.GetIndexesForCollection(pkTestCollectionID, "pk_idx")
	require.Len(t, indexes, 1)
	idx := indexes[0]

	// Mark backfill job FAILED (113) and drop the failed index immediately.
	job := s.pkUniqueJobController.Meta().GetJob(idx.IndexID)
	require.NotNil(t, job)
	job.State = pkindexpb.PKJobState_PK_JOB_STATE_FAILED
	job.FailCode = merr.Code(merr.ErrDuplicatePrimaryKey)
	job.FailReason = "duplicate primary key 42"
	require.NoError(t, s.pkUniqueJobController.Meta().SaveJob(ctx, job))
	require.NoError(t, s.markPKIndexFailed(ctx, idx.CollectionID, idx.IndexID, job.FailReason))

	rolePatch := mockey.Mock(ddl.GetReplicationRole).Return(replicateutil.RolePrimary, nil, nil).Build()
	require.NoError(t, s.dropFailedPKIndex(ctx, idx))
	rolePatch.UnPatch()
	assert.Empty(t, s.indexMeta.GetIndexesForCollection(pkTestCollectionID, ""))
	assert.Len(t, rec.list(), 2)

	// Named DescribeIndex falls back to LatestFailedBackfill -> returns IndexState_Failed + reason.
	descResp, err := s.DescribeIndex(ctx, &indexpb.DescribeIndexRequest{
		CollectionID: pkTestCollectionID,
		IndexName:    "pk_idx",
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(descResp.GetStatus()))
	require.Len(t, descResp.GetIndexInfos(), 1)
	assert.Equal(t, commonpb.IndexState_Failed, descResp.GetIndexInfos()[0].GetState())
	assert.Equal(t, "duplicate primary key 42", descResp.GetIndexInfos()[0].GetIndexStateFailReason())

	// Collection-wide unnamed DescribeIndex returns live indexes only (ErrIndexNotFound).
	allResp, err := s.DescribeIndex(ctx, &indexpb.DescribeIndexRequest{
		CollectionID: pkTestCollectionID,
		IndexName:    "",
	})
	require.NoError(t, err)
	assert.ErrorIs(t, merr.Error(allResp.GetStatus()), merr.ErrIndexNotFound)

	// Secondary cluster returns ErrNotPrimaryCluster and does not broadcast DropIndex.
	require.NoError(t, s.indexMeta.CreateIndex(ctx, &model.Index{
		CollectionID: pkTestCollectionID,
		FieldID:      pkTestFieldID,
		IndexID:      idx.IndexID + 10,
		IndexName:    "pk_idx_sec",
		State:        commonpb.IndexState_Failed,
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	}))
	secIdx := s.indexMeta.GetIndexesForCollection(pkTestCollectionID, "pk_idx_sec")[0]
	rolePatch = mockey.Mock(ddl.GetReplicationRole).Return(replicateutil.RoleSecondary, nil, nil).Build()
	err = s.dropFailedPKIndex(ctx, secIdx)
	rolePatch.UnPatch()
	assert.ErrorIs(t, err, index.ErrNotPrimaryCluster)
	assert.Len(t, rec.list(), 2)
}

func TestPKIndexAlterIndexRejected(t *testing.T) {
	ctx := context.Background()
	s, rec := newPKIndexTestServer(t, pkTestSchema(false))

	status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
	require.NoError(t, err)
	require.NoError(t, merr.Error(status))

	alterStatus, err := s.AlterIndex(ctx, &indexpb.AlterIndexRequest{
		CollectionID: pkTestCollectionID,
		IndexName:    "pk_idx",
		Params:       []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
	})
	require.NoError(t, err)
	assert.ErrorIs(t, merr.Error(alterStatus), merr.ErrParameterInvalid)
	assert.Len(t, rec.list(), 1, "AlterIndex on KV must not broadcast")
}

func TestPKIndexDropBroadcastTarget(t *testing.T) {
	ctx := context.Background()
	s, rec := newPKIndexTestServer(t, pkTestSchema(false))

	status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
	require.NoError(t, err)
	require.NoError(t, merr.Error(status))

	dropStatus, err := s.DropIndex(ctx, &indexpb.DropIndexRequest{
		CollectionID: pkTestCollectionID,
		IndexName:    "pk_idx",
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(dropStatus))

	msgs := rec.list()
	require.Len(t, msgs, 2)
	dropMsg := message.MustAsBroadcastDropIndexMessageV2(msgs[1])
	assert.Equal(t, common.KVIndexType, dropMsg.Header().GetIndexType())
	assert.ElementsMatch(t, []string{pkTestVChannel0, pkTestVChannel1}, msgs[1].BroadcastHeader().VChannels)
}

func TestPKIndexAndActiveJobDDLMutex(t *testing.T) {
	ctx := context.Background()

	t.Run("active PKUniqueJob rejects ImportV2, BroadcastImport, CreateSnapshot, RestoreSnapshot", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		require.NoError(t, s.pkUniqueJobController.CreateBackfillJob(ctx, pkTestCollectionID, pkTestFieldID, 555, "pk_active"))

		// ImportV2 rejected.
		impResp, err := s.ImportV2(ctx, &internalpb.ImportRequestInternal{
			CollectionID: pkTestCollectionID,
			Files:        []*internalpb.ImportFile{{Paths: []string{"a.parquet"}}},
		})
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(impResp.GetStatus()), merr.ErrServiceNotReady)

		// BroadcastImport rejected under lock.
		patchVal := mockey.Mock((*ddl.Callbacks).ValidateImportRequest).Return(nil).Build()
		defer patchVal.UnPatch()
		patchRepl := mockey.Mock((*ddl.Callbacks).ValidateImportReplication).Return(nil).Build()
		defer patchRepl.UnPatch()
		_, _, err = s.ddl.BroadcastImport(ctx, pkTestCollectionID, []int64{10},
			[]*internalpb.ImportFile{{Paths: []string{"a.parquet"}}}, nil, 1000,
			[]string{pkTestVChannel0}, "", internalpb.ImportVersion_ImportVersionV2)
		assert.ErrorIs(t, err, merr.ErrServiceNotReady)

		// CreateSnapshot rejected under lock.
		patchGet := mockey.Mock((*snapshot.Manager).GetSnapshot).
			Return(nil, merr.WrapErrSnapshotNotFound("snap", "not found")).Build()
		defer patchGet.UnPatch()
		h := meta.NewNMockHandler(t)
		h.EXPECT().GetCollection(mock.Anything, pkTestCollectionID).Return(s.meta.GetCollection(pkTestCollectionID), nil).Maybe()
		s.handler = h
		s.snapshotManager = snapshot.NewSnapshotManager(s.meta, nil, nil, nil, nil, nil, nil, nil)
		snapStatus, err := s.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{
			Name:         "snap",
			CollectionId: pkTestCollectionID,
		})
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(snapStatus), merr.ErrServiceNotReady)

		// RestoreSnapshot from collection with active PKUniqueJob rejected.
		restoreResp, err := s.RestoreSnapshot(ctx, &datapb.RestoreSnapshotRequest{
			Name:                 "snap",
			SourceCollectionId:   pkTestCollectionID,
			TargetCollectionName: "target_coll",
		})
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(restoreResp.GetStatus()), merr.ErrServiceNotReady)
		assert.Empty(t, rec.list())
	})

	t.Run("live PKIndex rejects import commit and snapshot", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		require.NoError(t, merr.Error(status))

		importMeta := bulkimport.NewMockImportMeta(t)
		job := &bulkimport.Job{ImportJob: &datapb.ImportJob{
			JobID:        77,
			CollectionID: pkTestCollectionID,
			Vchannels:    []string{pkTestVChannel0},
			State:        internalpb.ImportJobState_Uncommitted,
		}}
		importMeta.EXPECT().GetJob(mock.Anything, int64(77)).Return(job)
		s.importMeta = importMeta
		err = s.broadcastCommitImportMessage(ctx, job)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Len(t, rec.list(), 1)
	})
}

func TestPKIndexCreateTTLMutualExclusion(t *testing.T) {
	ctx := context.Background()

	t.Run("collection.ttl.seconds > 0 in collection properties rejected", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		coll := s.meta.GetCollection(pkTestCollectionID)
		coll.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
		assert.Empty(t, rec.list())
	})

	t.Run("collection.ttl.seconds > 0 in schema properties fallback rejected", func(t *testing.T) {
		schema := pkTestSchema(false)
		schema.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}
		s, rec := newPKIndexTestServer(t, schema)
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
		assert.Empty(t, rec.list())
	})

	t.Run("non-empty ttl_field rejected", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		coll := s.meta.GetCollection(pkTestCollectionID)
		coll.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "expire_at"}}
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
		assert.Empty(t, rec.list())
	})

	t.Run("ttl 0 or -1 allowed", func(t *testing.T) {
		for _, val := range []string{"0", "-1"} {
			t.Run("ttl="+val, func(t *testing.T) {
				s, rec := newPKIndexTestServer(t, pkTestSchema(false))
				rec.outcomeOf = func(string) *anypb.Any { return pkAck(t, pkindexpb.CreateIndexAckResult_ENABLED) }
				coll := s.meta.GetCollection(pkTestCollectionID)
				coll.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: val}}
				status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
				require.NoError(t, err)
				require.NoError(t, merr.Error(status))
				assert.Len(t, rec.list(), 1)
			})
		}
	})
}
