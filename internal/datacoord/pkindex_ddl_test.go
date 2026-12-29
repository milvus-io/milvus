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
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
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

func pkAck(t *testing.T, outcome pkindexpb.CreateIndexAckResult_Outcome) *anypb.Any {
	extra, err := anypb.New(&pkindexpb.CreateIndexAckResult{Outcome: outcome})
	require.NoError(t, err)
	return extra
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
		for _, vchannel := range msg.BroadcastHeader().VChannels {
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
	t.Cleanup(func() { params.Reset(params.StreamingCfg.PKIndexEnabled.Key) })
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

	s := &Server{
		meta:                dcMeta,
		domainMetas:         domainMetas{indexMeta: indexMeta},
		allocator:           meta.NewMockAllocator(t),
		mixCoord:            mixCoord,
		notifyIndexChan:     make(chan UniqueID, 16),
		pkIndexCompensateCh: make(chan UniqueID, 16),
		session:             pkTestSession(t, common.Version.String()),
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

	t.Run("collection is not empty", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		s.meta.Segments.SetSegment(9, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 9, CollectionID: pkTestCollectionID, State: commonpb.SegmentState_Flushed,
		}})
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
		assert.Contains(t, status.GetReason(), "not empty")
		assert.Empty(t, rec.list())
	})

	t.Run("snapshot restore is running", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		s.copySegmentMeta = &runningCopyJobs{n: 1}
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
		assert.Empty(t, rec.list())
	})

	t.Run("unfinished import job is running", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		importMeta := bulkimport.NewMockImportMeta(t)
		importMeta.EXPECT().CountJobBy(mock.Anything, mock.Anything, mock.Anything).Return(1)
		s.importMeta = importMeta
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
		assert.Contains(t, status.GetReason(), "unfinished import")
		assert.Empty(t, rec.list())
	})

	t.Run("both collection.ttl.seconds and ttl_field set via collection properties", func(t *testing.T) {
		s, rec := newPKIndexTestServer(t, pkTestSchema(false))
		coll := s.meta.GetCollection(pkTestCollectionID)
		coll.Properties = []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLConfigKey, Value: "60"},
			{Key: common.CollectionTTLFieldKey, Value: "expire_at"},
		}
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
		assert.Empty(t, rec.list())
	})

	t.Run("both collection.ttl.seconds and ttl_field set via schema properties fallback", func(t *testing.T) {
		schema := pkTestSchema(false)
		schema.Properties = []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLConfigKey, Value: "60"},
			{Key: common.CollectionTTLFieldKey, Value: "expire_at"},
		}
		s, rec := newPKIndexTestServer(t, schema)
		status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
		assert.Empty(t, rec.list())
	})
}

func TestPKIndexCreateOfAnEmptyCollection(t *testing.T) {
	ctx := context.Background()
	s, rec := newPKIndexTestServer(t, pkTestSchema(false))
	// A dropped segment does not count, so a truncated collection is empty.
	s.meta.Segments.SetSegment(9, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 9, CollectionID: pkTestCollectionID, State: commonpb.SegmentState_Dropped,
	}})
	rec.outcomeOf = func(string) *anypb.Any { return pkAck(t, pkindexpb.CreateIndexAckResult_ENABLED) }

	status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
	require.NoError(t, err)
	require.NoError(t, merr.Error(status))

	msgs := rec.list()
	require.Len(t, msgs, 1)
	bh := msgs[0].BroadcastHeader()
	assert.ElementsMatch(t, []string{pkTestVChannel0, pkTestVChannel1}, bh.VChannels)
	assert.Equal(t, message.BroadcastAckModeSyncUp, bh.AckMode)
	header := message.MustAsBroadcastCreateIndexMessageV2(msgs[0]).Header()
	assert.Equal(t, common.KVIndexType, header.GetIndexType())

	indexes := s.indexMeta.GetIndexesForCollection(pkTestCollectionID, "")
	require.Len(t, indexes, 1)
	assert.Equal(t, commonpb.IndexState_Finished, indexes[0].State)
	select {
	case <-s.pkIndexCompensateCh:
		t.Fatal("a finished index needs no compensation")
	default:
	}

	// Idempotent duplicate request is ignored without broadcasting again,
	// even after data has been written to the collection.
	s.meta.Segments.SetSegment(10, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 10, CollectionID: pkTestCollectionID, State: commonpb.SegmentState_Flushed,
	}})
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

func TestPKIndexCreateFailedAndCompensated(t *testing.T) {
	ctx := context.Background()
	s, rec := newPKIndexTestServer(t, pkTestSchema(false))
	rec.outcomeOf = func(vchannel string) *anypb.Any {
		if vchannel == pkTestVChannel1 {
			return pkAck(t, pkindexpb.CreateIndexAckResult_NOT_EMPTY)
		}
		return pkAck(t, pkindexpb.CreateIndexAckResult_ENABLED)
	}

	status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
	require.NoError(t, err)
	assert.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
	assert.Contains(t, status.GetReason(), pkTestVChannel1)
	assert.NotContains(t, status.GetReason(), pkTestVChannel0)

	indexes := s.indexMeta.GetIndexesForCollection(pkTestCollectionID, "")
	require.Len(t, indexes, 1)
	assert.Equal(t, commonpb.IndexState_Failed, indexes[0].State)
	assert.Equal(t, pkTestCollectionID, <-s.pkIndexCompensateCh)

	// Retry while the failed index is not yet dropped returns ServiceNotReady.
	status, err = s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
	require.NoError(t, err)
	assert.ErrorIs(t, merr.Error(status), merr.ErrServiceNotReady)
	assert.Len(t, rec.list(), 1)

	// Secondary cluster returns ErrNotPrimaryCluster and does not drop.
	rolePatch := mockey.Mock(ddl.GetReplicationRole).Return(replicateutil.RoleSecondary, nil, nil).Build()
	err = s.dropFailedPKIndex(ctx, indexes[0])
	rolePatch.UnPatch()
	assert.ErrorIs(t, err, index.ErrNotPrimaryCluster)
	assert.Len(t, rec.list(), 1)

	// Primary cluster broadcasts DropIndex to all vchannels with IndexType=KV.
	rolePatch = mockey.Mock(ddl.GetReplicationRole).Return(replicateutil.RolePrimary, nil, nil).Build()
	err = s.dropFailedPKIndex(ctx, indexes[0])
	rolePatch.UnPatch()
	require.NoError(t, err)

	msgs := rec.list()
	require.Len(t, msgs, 2)
	dropMsg := message.MustAsBroadcastDropIndexMessageV2(msgs[1])
	assert.Equal(t, common.KVIndexType, dropMsg.Header().GetIndexType())
	assert.ElementsMatch(t, []string{pkTestVChannel0, pkTestVChannel1}, msgs[1].BroadcastHeader().VChannels)
	assert.Empty(t, s.indexMeta.GetIndexesForCollection(pkTestCollectionID, ""))
}

func TestPKIndexAlterIndexRejected(t *testing.T) {
	ctx := context.Background()
	s, rec := newPKIndexTestServer(t, pkTestSchema(false))
	rec.outcomeOf = func(string) *anypb.Any { return pkAck(t, pkindexpb.CreateIndexAckResult_ENABLED) }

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
	rec.outcomeOf = func(string) *anypb.Any { return pkAck(t, pkindexpb.CreateIndexAckResult_ENABLED) }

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

func TestPKIndexRejectsImportAndSnapshot(t *testing.T) {
	ctx := context.Background()
	s, rec := newPKIndexTestServer(t, pkTestSchema(false))
	rec.outcomeOf = func(string) *anypb.Any { return pkAck(t, pkindexpb.CreateIndexAckResult_ENABLED) }

	status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
	require.NoError(t, err)
	require.NoError(t, merr.Error(status))

	t.Run("import rejected", func(t *testing.T) {
		patchVal := mockey.Mock((*ddl.Callbacks).ValidateImportRequest).Return(nil).Build()
		defer patchVal.UnPatch()
		patchRepl := mockey.Mock((*ddl.Callbacks).ValidateImportReplication).Return(nil).Build()
		defer patchRepl.UnPatch()
		_, _, err := s.ddl.BroadcastImport(ctx, pkTestCollectionID, []int64{10},
			[]*internalpb.ImportFile{{Paths: []string{"a.parquet"}}}, nil, 1000,
			[]string{pkTestVChannel0}, "", internalpb.ImportVersion_ImportVersionV2)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Len(t, rec.list(), 1)
	})

	t.Run("import commit rejected", func(t *testing.T) {
		importMeta := bulkimport.NewMockImportMeta(t)
		job := &bulkimport.Job{ImportJob: &datapb.ImportJob{
			JobID:        77,
			CollectionID: pkTestCollectionID,
			Vchannels:    []string{pkTestVChannel0},
			State:        internalpb.ImportJobState_Uncommitted,
		}}
		importMeta.EXPECT().GetJob(mock.Anything, int64(77)).Return(job)
		s.importMeta = importMeta
		err := s.broadcastCommitImportMessage(ctx, job)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Len(t, rec.list(), 1)
	})

	t.Run("create snapshot rejected", func(t *testing.T) {
		patchGet := mockey.Mock((*snapshot.Manager).GetSnapshot).
			Return(nil, merr.WrapErrSnapshotNotFound("snap", "not found")).Build()
		defer patchGet.UnPatch()
		h := meta.NewNMockHandler(t)
		h.EXPECT().GetCollection(mock.Anything, pkTestCollectionID).Return(s.meta.GetCollection(pkTestCollectionID), nil).Maybe()
		s.handler = h
		s.snapshotManager = snapshot.NewSnapshotManager(s.meta, nil, nil, nil, nil, nil, nil, nil)
		resp, err := s.CreateSnapshot(ctx, &datapb.CreateSnapshotRequest{
			Name:         "snap",
			CollectionId: pkTestCollectionID,
		})
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp), merr.ErrParameterInvalid)
		assert.Len(t, rec.list(), 1)
	})
}

func TestPKIndexCompleteIndexInfoUsesPersistedState(t *testing.T) {
	ctx := context.Background()
	s, rec := newPKIndexTestServer(t, pkTestSchema(false))
	rec.outcomeOf = func(string) *anypb.Any { return pkAck(t, pkindexpb.CreateIndexAckResult_ENABLED) }

	status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
	require.NoError(t, err)
	require.NoError(t, merr.Error(status))

	idx := s.indexMeta.GetIndexesForCollection(pkTestCollectionID, "pk_idx")[0]
	info := &indexpb.IndexInfo{}
	s.completeIndexInfo(info, idx, nil, false, 100)
	assert.Equal(t, commonpb.IndexState_Finished, info.State)
	assert.Equal(t, int64(0), info.PendingIndexRows)
	assert.Equal(t, info.TotalRows, info.IndexedRows)
}

func TestPKIndexCreateResultSurvivesFastCompensationDelete(t *testing.T) {
	ctx := context.Background()
	s, rec := newPKIndexTestServer(t, pkTestSchema(false))
	rec.outcomeOf = func(string) *anypb.Any { return pkAck(t, pkindexpb.CreateIndexAckResult_NOT_EMPTY) }

	status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)

	failed := s.indexMeta.GetIndexesForCollection(pkTestCollectionID, "pk_idx")
	require.Len(t, failed, 1)
	indexID := failed[0].IndexID

	// Even after compensating DropIndex marks the Failed index logically deleted,
	// pkIndexCreateResult must still surface its Failed reason instead of nil.
	require.NoError(t, s.indexMeta.MarkIndexAsDeleted(ctx, pkTestCollectionID, []int64{indexID}))
	err = s.pkIndexCreateResult(pkTestCollectionID, indexID, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), failed[0].FailReason)

	// Even after recycleUnusedIndexes physically removes the Failed index,
	// pkIndexCreateResult must never return nil (both with broadcast acks and on fallback).
	require.NoError(t, s.indexMeta.RemoveIndex(ctx, pkTestCollectionID, indexID))
	err = s.pkIndexCreateResult(pkTestCollectionID, indexID, &types.BroadcastAppendResult{
		AppendResults: map[string]*types.AppendResult{
			pkTestVChannel0: {Extra: pkAck(t, pkindexpb.CreateIndexAckResult_NOT_EMPTY)},
		},
	})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), pkTestVChannel0)

	err = s.pkIndexCreateResult(pkTestCollectionID, indexID, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestPKIndexCreateAllowedOnTTLCollections(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name  string
		props []*commonpb.KeyValuePair
	}{
		{"collection.ttl.seconds > 0", []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}},
		{"ttl_field set", []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "expire_at"}}},
		{"ttl=0", []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "0"}}},
		{"ttl=-1", []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "-1"}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, rec := newPKIndexTestServer(t, pkTestSchema(false))
			rec.outcomeOf = func(string) *anypb.Any { return pkAck(t, pkindexpb.CreateIndexAckResult_ENABLED) }
			coll := s.meta.GetCollection(pkTestCollectionID)
			coll.Properties = tc.props
			status, err := s.CreateIndex(ctx, pkCreateRequest(common.KVIndexType))
			require.NoError(t, err)
			require.NoError(t, merr.Error(status))
			assert.Len(t, rec.list(), 1)
		})
	}
}
