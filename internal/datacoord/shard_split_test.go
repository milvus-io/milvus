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
	"path"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	pkindexmanifest "github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/datacoord/segment"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	dckv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	streamtypes "github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type noopBroadcastAPI struct{}

func (*noopBroadcastAPI) Close() {}
func (*noopBroadcastAPI) Broadcast(context.Context, message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error) {
	return &streamtypes.BroadcastAppendResult{}, nil
}

type splitBroadcastFunc func(context.Context, message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error)

func (f splitBroadcastFunc) Close() {}
func (f splitBroadcastFunc) Broadcast(ctx context.Context, msg message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error) {
	return f(ctx, msg)
}

func ackSplitBroadcast(s *Server, prepareTT uint64) splitBroadcastFunc {
	return func(ctx context.Context, msg message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error) {
		prep := message.MustAsBroadcastPrepareShardSplitMessageV2(msg)
		src := prep.Header().GetSourceVchannel()
		ackResults := map[string]*message.AppendResult{
			src: {TimeTick: prepareTT},
		}
		appendResults := map[string]*streamtypes.AppendResult{
			src: {TimeTick: prepareTT},
		}
		for _, tgt := range prep.Header().GetTargetVchannels() {
			ackResults[tgt] = &message.AppendResult{TimeTick: prepareTT}
			appendResults[tgt] = &streamtypes.AppendResult{TimeTick: prepareTT}
		}
		if err := s.ObserveShardSplitAck(ctx, message.BroadcastResultPrepareShardSplitMessageV2{
			Message: prep,
			Results: ackResults,
		}); err != nil {
			return nil, err
		}
		return &streamtypes.BroadcastAppendResult{AppendResults: appendResults}, nil
	}
}

func splitConfig(t *testing.T, item *paramtable.ParamItem, value string) {
	t.Helper()
	previous := item.SwapTempValue(value)
	t.Cleanup(func() { item.SwapTempValue(previous) })
}

func activeSplitTask(t *testing.T, s *Server, collectionID int64) *datapb.ShardSplitTaskInfo {
	t.Helper()
	task, err := s.meta.ActiveShardSplit(t.Context(), collectionID)
	require.NoError(t, err)
	return task
}

func newTestTxnCatalog(t *testing.T) *dckv.Catalog {
	t.Helper()
	cli, err := clientv3.New(clientv3.Config{Endpoints: Params.EtcdCfg.Endpoints.GetAsStrings(), DialTimeout: 3 * time.Second})
	require.NoError(t, err)
	root := path.Join("unittest/datacoord-catalog", funcutil.RandomString(12))
	kv := etcdkv.NewEtcdKV(cli, root)
	t.Cleanup(func() {
		clean, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = kv.RemoveWithPrefix(clean, "")
		_ = cli.Close()
	})
	return dckv.NewCatalog(kv, root)
}

func splitFixture(t *testing.T) (*Server, *datapb.ShardSplitTaskInfo) {
	t.Helper()
	c := &meta.CollectionInfo{
		ID:            31,
		DatabaseName:  "default",
		Schema:        readinessVectorSchema(),
		Partitions:    []int64{12},
		VChannelNames: []string{"p0_31v0", "p1_31v1"},
		PChannelNames: []string{"p0", "p1"},
	}
	task := &datapb.ShardSplitTaskInfo{
		TaskId:          9,
		CollectionId:    31,
		SourceVchannel:  c.VChannelNames[0],
		TargetVchannels: []string{"p2_31v2", "p3_31v3"},
		State:           datapb.ShardSplitTaskState_ShardSplitCompacting,
		PrepareTimeTick: 500,
	}
	catalog := newTestTxnCatalog(t)
	m, dm, err := newMemoryMetaWithDomainMetas(t)
	require.NoError(t, err)
	m.Catalog = catalog
	m.AddCollection(c)
	alloc := allocator.NewMockAllocator(t)
	server := &Server{
		kv:             catalog.MetaKv,
		meta:           m,
		ddl:            &ddl.Callbacks{Deps: ddl.Deps{Meta: m}},
		domainMetas:    *dm,
		allocator:      alloc,
		segmentManager: segment.NewSegmentManager(m),
	}
	server.stateCode.Store(commonpb.StateCode_Healthy)
	sess := sessionutil.NewMockSession(t)
	capableMap := map[string]*sessionutil.Session{
		"1": {SessionRaw: sessionutil.SessionRaw{ServerID: 1, ShardSplitCapable: true}},
	}
	sess.EXPECT().GetSessions(mock.Anything, mock.Anything).Return(capableMap, int64(1), nil).Maybe()
	server.session = sess
	return server, task
}

func TestShardSplitDiscoveryHotShardAndSnapshotProtection(t *testing.T) {
	s, task := splitFixture(t)
	c := s.meta.GetCollection(task.CollectionId)
	require.NoError(t, checkSplitCollectionEligible(c))
	// Collections with arbitrarily many partitions remain eligible for split.
	manyParts := *c
	manyParts.Partitions = make([]int64, 2048)
	for i := range manyParts.Partitions {
		manyParts.Partitions[i] = int64(i + 1)
	}
	require.NoError(t, checkSplitCollectionEligible(&manyParts))
	require.Error(t, checkSplitCollectionEligible(nil))
	for _, tc := range []struct {
		name    string
		change  func(*meta.CollectionInfo)
		wantErr error
	}{
		{"dropping collection", func(c *meta.CollectionInfo) { c.State = etcdpb.CollectionState_CollectionDropping }, merr.ErrParameterInvalid},
		{"dropping partition", func(c *meta.CollectionInfo) { c.DroppingPartitions = []int64{4} }, merr.ErrServiceNotReady},
		{"external fields", func(c *meta.CollectionInfo) { c.Schema.Fields[0].ExternalField = "foreign_id" }, merr.ErrParameterInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := *c
			changed.Schema = proto.CloneOf(c.Schema)
			tc.change(&changed)
			require.ErrorIs(t, checkSplitCollectionEligible(&changed), tc.wantErr)
		})
	}

	require.Zero(t, availableSplitDMLPChannels(nil))
	splitConfig(t, &Params.RootCoordCfg.DmlChannelNum, "16")
	require.Equal(t, 14, availableSplitDMLPChannels(c))
	splitConfig(t, &Params.CommonCfg.PreCreatedTopicEnabled, "true")
	splitConfig(t, &Params.CommonCfg.TopicNames, "p0,p1,p2,p3")
	require.Equal(t, 2, availableSplitDMLPChannels(c))
	splitConfig(t, &Params.CommonCfg.PreCreatedTopicEnabled, "false")

	splitConfig(t, &Params.DataCoordCfg.ShardSplitMaxShardRows, "0")
	splitConfig(t, &Params.DataCoordCfg.ShardSplitMaxShardSize, "0")
	require.Empty(t, s.hotShard(t.Context(), c))

	splitConfig(t, &Params.DataCoordCfg.ShardSplitMaxShardRows, "10")
	splitConfig(t, &Params.DataCoordCfg.ShardSplitMaxShardSize, "100")
	first, second := c.VChannelNames[0], c.VChannelNames[1]
	put := func(id int64, ch string, state commonpb.SegmentState, level datapb.SegmentLevel, rows, bytes int64, ts uint64) {
		s.meta.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: c.ID, PartitionID: c.Partitions[0], InsertChannel: ch,
			State: state, Level: level, NumOfRows: rows, TransformStartAfterTimetick: ts,
			Stats: &datapb.Statistics{InsertBinlogSize: bytes},
		}))
	}
	group := meta.NewTestGroup()
	group.CollectionID, group.PartitionID = c.ID, c.Partitions[0]
	staged := &datapb.SegmentInfo{
		ID: group.NewSegmentIDs[0], CollectionID: c.ID, PartitionID: group.PartitionID,
		InsertChannel: first, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		NumOfRows: 100, IsInvisible: true, TransformStartAfterTimetick: 10,
		Stats: &datapb.Statistics{InsertBinlogSize: 100},
	}
	s.meta.Segments.SetSegment(staged.ID, meta.NewSegmentInfo(staged))
	put(group.SupersededSegmentIDs[0], first, commonpb.SegmentState_Flushed, datapb.SegmentLevel_L1, 6, 2, 10)
	require.NoError(t, s.meta.AddSegmentChangeGroup(t.Context(), group))
	put(1, first, commonpb.SegmentState_Dropped, datapb.SegmentLevel_L1, 100, 100, 10)
	put(2, first, commonpb.SegmentState_Flushed, datapb.SegmentLevel_L0, 100, 100, 10)
	put(4, second, commonpb.SegmentState_Flushed, datapb.SegmentLevel_L1, 1, 99, 10)
	require.Empty(t, s.hotShard(t.Context(), c))
	put(5, first, commonpb.SegmentState_Growing, datapb.SegmentLevel_L1, 4, 2, 0)
	put(6, second, commonpb.SegmentState_Flushed, datapb.SegmentLevel_L1, 1, 1, 10)
	require.Equal(t, first, s.hotShard(t.Context(), c))

	// Collection-level snapshot compaction block skips hotShard.
	collBlocked := false
	segProtected := map[int64]bool{}
	pCollBlock := mockey.Mock((*meta.Meta).IsCollectionCompactionBlocked).To(func(_ *meta.Meta, cid int64) bool {
		return collBlocked && cid == c.ID
	}).Build()
	defer pCollBlock.UnPatch()
	pSegProt := mockey.Mock((*meta.Meta).IsSegmentCompactionProtected).To(func(_ *meta.Meta, segID int64) bool {
		return segProtected[segID]
	}).Build()
	defer pSegProt.UnPatch()

	collBlocked = true
	require.Empty(t, s.hotShard(t.Context(), c))
	collBlocked = false

	// Segment-level snapshot compaction protection on first shard skips first and selects eligible hot second shard.
	segProtected[group.SupersededSegmentIDs[0]] = true
	require.Equal(t, second, s.hotShard(t.Context(), c))
	delete(segProtected, group.SupersededSegmentIDs[0])

	// Non-normal shards (e.g. ShardSplitSourcePreparing) are skipped by hotShard.
	pair := [2]string{task.TargetVchannels[0], task.TargetVchannels[1]}
	vcs, _, infos, mod, _, err := routing.ApplyPrepare(c.VChannelNames, c.PChannelNames, c.ShardInfos, c.ShardModulus, task.SourceVchannel, pair)
	require.NoError(t, err)
	preparing := *c
	preparing.VChannelNames = vcs
	preparing.ShardInfos = infos
	preparing.ShardModulus = mod
	require.Equal(t, second, s.hotShard(t.Context(), &preparing))
}

func TestShardSplitCapabilitiesAndPKIndexExclusion(t *testing.T) {
	ctx := t.Context()
	s, task := splitFixture(t)

	// Nil session manager fails closed.
	origSess := s.session
	s.session = nil
	require.ErrorIs(t, s.checkSplitClusterCapabilities(ctx), merr.ErrServiceNotReady)

	// Non-capable active or stopping node blocks; RPC error propagates.
	badSess := sessionutil.NewMockSession(t)
	badSess.EXPECT().GetSessions(ctx, typeutil.ProxyRole).Return(nil, int64(0), errors.New("etcd down")).Once()
	s.session = badSess
	require.ErrorContains(t, s.checkSplitClusterCapabilities(ctx), "etcd down")

	stoppingSess := sessionutil.NewMockSession(t)
	stoppingSess.EXPECT().GetSessions(ctx, typeutil.ProxyRole).Return(map[string]*sessionutil.Session{
		"stopping": {SessionRaw: sessionutil.SessionRaw{ServerID: 2, Stopping: true, ShardSplitCapable: false}},
	}, int64(1), nil).Once()
	s.session = stoppingSess
	require.ErrorIs(t, s.checkSplitClusterCapabilities(ctx), merr.ErrServiceNotReady)

	mixedSess := sessionutil.NewMockSession(t)
	mixedSess.EXPECT().GetSessions(ctx, typeutil.ProxyRole).Return(map[string]*sessionutil.Session{
		"proxy": {SessionRaw: sessionutil.SessionRaw{ServerID: 2, ShardSplitCapable: true}},
	}, int64(1), nil).Once()
	mixedSess.EXPECT().GetSessions(ctx, typeutil.StreamingNodeRole).Return(map[string]*sessionutil.Session{
		"old-sn": {SessionRaw: sessionutil.SessionRaw{ServerID: 3, ShardSplitCapable: false}},
	}, int64(1), nil).Once()
	s.session = mixedSess
	require.ErrorIs(t, s.checkSplitClusterCapabilities(ctx), merr.ErrServiceNotReady)
	s.session = origSess

	// Nil s.kv fails closed instead of assuming no PKIndex exists.
	origKV := s.kv
	s.kv = nil
	_, err := s.collectionHasPKIndex(ctx, task.CollectionId)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	s.kv = origKV

	// PKIndex manifest pointer excludes collection from shard split.
	has, err := s.collectionHasPKIndex(ctx, task.CollectionId)
	require.NoError(t, err)
	require.False(t, has)
	require.NoError(t, s.kv.Save(ctx, pkindexmanifest.PointerPrefix+"31/p0_31v0", "v1"))
	has, err = s.collectionHasPKIndex(ctx, task.CollectionId)
	require.NoError(t, err)
	require.True(t, has)

	// PKIndex creation is rejected on split collections (ShardModulus > 0) or with an active split.
	pkSchema := &schemapb.CollectionSchema{
		Name: "pk_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
	splitColl := &meta.CollectionInfo{ID: 31, Schema: pkSchema, ShardModulus: 2}
	err = s.checkPKIndexCreateRequest(splitColl, &indexpb.CreateIndexRequest{
		CollectionID: 31, FieldID: 100,
		IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: common.KVIndexType}},
	})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)

	splitConfig(t, &Params.StreamingCfg.PKIndexEnabled, "true")
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	err = s.checkPKIndexCreatePreconditions(ctx, splitColl, &indexpb.CreateIndexRequest{CollectionID: 31, FieldID: 100})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)

	// Live PKIndex on indexMeta also blocks split.
	s.indexMeta = &index.IndexMeta{}
	hasLive := mockey.Mock(index.HasLivePKIndex).Return(true).Build()
	defer hasLive.UnPatch()
	has, err = s.collectionHasPKIndex(ctx, 999)
	require.NoError(t, err)
	require.True(t, has)
}

func TestShardSplitOneStepFastAckAdmissionAndObserveAck(t *testing.T) {
	s, task := splitFixture(t)
	ctx := t.Context()
	splitConfig(t, &Params.DataCoordCfg.EnableCompaction, "true")
	fail := errors.New("transport unavailable")
	role := replicateutil.RoleSecondary
	repl := false
	var roleErr error
	roleRPC := mockey.Mock(ddl.GetReplicationRole).To(func(context.Context) (replicateutil.Role, bool, error) {
		return role, repl, roleErr
	}).Build()
	defer roleRPC.UnPatch()

	var lockErr error
	var broadcastErr error
	var capturedMsg message.BroadcastMutableMessage
	bcImpl := splitBroadcastFunc(func(bctx context.Context, msg message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error) {
		capturedMsg = msg
		if broadcastErr != nil {
			return nil, broadcastErr
		}
		return ackSplitBroadcast(s, 500)(bctx, msg)
	})
	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).To(func(*ddl.Callbacks, context.Context, int64) (broadcaster.BroadcastAPI, error) {
		return bcImpl, lockErr
	}).Build()
	defer lock.UnPatch()

	var allocErr error
	targets := task.TargetVchannels
	nodes := mockey.Mock((*snmanager.StreamingNodeManager).AllocVirtualChannels).To(func(_ *snmanager.StreamingNodeManager, _ context.Context, p balancer.AllocVChannelParam) ([]string, error) {
		require.Equal(t, balancer.AllocVChannelParam{CollectionID: task.CollectionId, Num: 2, FirstIndex: 2, ExcludePChannels: []string{"p0", "p1"}, RequireReadyRW: true}, p)
		return targets, allocErr
	}).Build()
	defer nodes.UnPatch()

	source := task.SourceVchannel
	start := func() error {
		_, err := s.SplitShard(ctx, task.CollectionId, source)
		return err
	}

	lockErr = fail
	require.ErrorIs(t, start(), fail)
	lockErr = nil
	roleErr = fail
	require.ErrorIs(t, start(), fail)
	roleErr = nil
	require.ErrorContains(t, start(), "primary")

	role = replicateutil.RolePrimary
	repl = true
	require.ErrorIs(t, start(), merr.ErrServiceNotReady)
	repl = false

	_, err := s.SplitShard(ctx, 999, source)
	require.Error(t, err)

	t.Run("pkUpdate enabled", func(t *testing.T) {
		splitConfig(t, &Params.ProxyCfg.PKUpdateEnabled, "true")
		require.ErrorIs(t, start(), merr.ErrParameterInvalid)
	})
	t.Run("maxShardNum exceeded", func(t *testing.T) {
		splitConfig(t, &Params.ProxyCfg.MaxShardNum, "2")
		require.ErrorIs(t, start(), merr.ErrParameterInvalid)
	})
	t.Run("compaction disabled", func(t *testing.T) {
		splitConfig(t, &Params.DataCoordCfg.EnableCompaction, "false")
		require.ErrorContains(t, start(), "ineligible")
	})

	// Snapshot compaction protection blocks SplitShard admission.
	collBlocked := false
	segProtected := false
	pCollBlock := mockey.Mock((*meta.Meta).IsCollectionCompactionBlocked).To(func(*meta.Meta, int64) bool { return collBlocked }).Build()
	defer pCollBlock.UnPatch()
	pSegProt := mockey.Mock((*meta.Meta).IsSegmentCompactionProtected).To(func(*meta.Meta, int64) bool { return segProtected }).Build()
	defer pSegProt.UnPatch()

	collBlocked = true
	require.ErrorContains(t, start(), "snapshot protection")
	collBlocked = false

	legacy := &datapb.SegmentInfo{ID: 41, CollectionID: task.CollectionId, InsertChannel: source, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1}
	s.meta.Segments.SetSegment(41, meta.NewSegmentInfo(legacy))
	require.ErrorContains(t, start(), "certified transform start")
	legacy = proto.CloneOf(legacy)
	legacy.TransformStartAfterTimetick = 10
	s.meta.Segments.SetSegment(41, meta.NewSegmentInfo(legacy))

	segProtected = true
	require.ErrorContains(t, start(), "protected from compaction by snapshot")
	segProtected = false

	c := s.meta.GetCollection(task.CollectionId)
	exhausted := *c
	exhausted.VChannelNames = []string{"p0_31v4294967294", "p1_31v1"}
	s.meta.AddCollection(&exhausted)
	require.ErrorContains(t, start(), "index exhausted")
	s.meta.AddCollection(c)

	allocErr = fail
	require.ErrorIs(t, start(), fail)
	allocErr = nil
	targets = []string{"only_one"}
	require.ErrorIs(t, start(), merr.ErrDataIntegrity)
	targets = []string{"p2_31v2", "p2_31v3"}
	require.Error(t, start())
	require.Nil(t, activeSplitTask(t, s, c.ID))

	targets = task.TargetVchannels
	ids := s.allocator.(*allocator.MockAllocator)
	ids.EXPECT().AllocN(int64(1)).Return(0, 0, fail).Once()
	require.ErrorIs(t, start(), fail)

	// Broadcast error leaves zero unbroadcast orphan tasks in DataCoord meta!
	ids.EXPECT().AllocN(int64(1)).Return(9, 10, nil).Twice()
	broadcastErr = fail
	require.ErrorIs(t, start(), fail)
	require.Nil(t, activeSplitTask(t, s, c.ID))
	broadcastErr = nil

	// One-step SplitShard broadcasts with FastAck (BroadcastAckModeNone) and persists Compacting + PrepareTimeTick on ACK.
	accepted, err := s.SplitShard(ctx, c.ID, source)
	require.NoError(t, err)
	require.NotNil(t, capturedMsg)
	require.Equal(t, message.BroadcastAckModeNone, capturedMsg.BroadcastHeader().AckMode)
	require.Equal(t, message.NewCollectionScopedIdempotencyKey(c.ID, "9"), message.IdempotencyKeyOf(capturedMsg))
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCompacting, accepted.GetState())
	require.EqualValues(t, 500, accepted.GetPrepareTimeTick())
	require.NoError(t, s.meta.RecoverShardSplits(ctx, nil))
	require.True(t, proto.Equal(accepted, activeSplitTask(t, s, c.ID)))
	require.ErrorContains(t, start(), "already splitting")

	require.NoError(t, s.meta.CleanupDroppedShardSplit(ctx, c.ID))
	require.Nil(t, activeSplitTask(t, s, c.ID))
}

func TestShardSplitObserveAckIdempotencyAndEdgeCases(t *testing.T) {
	s, task := splitFixture(t)
	ctx := t.Context()
	src, targets := task.SourceVchannel, task.TargetVchannels

	buildResult := func(taskID int64, tgts []string, tt uint64) message.BroadcastResultPrepareShardSplitMessageV2 {
		raw := message.NewPrepareShardSplitMessageBuilderV2().
			WithHeader(&message.PrepareShardSplitMessageHeader{
				CollectionId:    task.CollectionId,
				SplitTaskId:     taskID,
				SourceVchannel:  src,
				TargetVchannels: tgts,
			}).
			WithBody(&message.PrepareShardSplitMessageBody{}).
			WithBroadcast(append([]string{src}, tgts...)).MustBuildBroadcast()
		return message.BroadcastResultPrepareShardSplitMessageV2{
			Message: message.MustAsBroadcastPrepareShardSplitMessageV2(raw),
			Results: map[string]*message.AppendResult{src: {TimeTick: tt}},
		}
	}

	// Nil message and invalid targets rejected with ErrDataIntegrity.
	require.ErrorIs(t, s.ObserveShardSplitAck(ctx, message.BroadcastResultPrepareShardSplitMessageV2{}), merr.ErrDataIntegrity)
	require.ErrorIs(t, s.ObserveShardSplitAck(ctx, buildResult(15, []string{"p2_31v2", "p2_31v3"}, 100)), merr.ErrDataIntegrity)

	// Fresh ACK creates Compacting task with PrepareTimeTick; duplicate ACK is idempotent.
	prep15 := buildResult(15, targets, 777)
	require.NoError(t, s.ObserveShardSplitAck(ctx, prep15))
	require.NoError(t, s.ObserveShardSplitAck(ctx, prep15))
	active := activeSplitTask(t, s, task.CollectionId)
	require.EqualValues(t, 15, active.GetTaskId())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCompacting, active.GetState())
	require.EqualValues(t, 777, active.GetPrepareTimeTick())

	// Conflicting task ID on the same active source surfaces ErrDataIntegrity.
	require.ErrorIs(t, s.ObserveShardSplitAck(ctx, buildResult(16, targets, 888)), merr.ErrDataIntegrity)

	// Mark task 15 Done; replayed PrepareShardSplit for task 15 is ignored by terminal replay guard.
	done := proto.CloneOf(active)
	done.State = datapb.ShardSplitTaskState_ShardSplitDone
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, active, done))
	require.NoError(t, s.ObserveShardSplitAck(ctx, prep15))
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))

	// Dropping or missing collection ignores PrepareShardSplit ACK.
	coll := s.meta.GetCollection(task.CollectionId)
	dropping := *coll
	dropping.State = etcdpb.CollectionState_CollectionDropping
	s.meta.AddCollection(&dropping)
	require.NoError(t, s.ObserveShardSplitAck(ctx, buildResult(17, targets, 900)))
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))

	s.meta.DropCollection(task.CollectionId)
	require.NoError(t, s.ObserveShardSplitAck(ctx, buildResult(18, targets, 950)))
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))
}

func TestShardSplitSelfCleanupOnDropHookAndUnsplitNoOp(t *testing.T) {
	s, task := splitFixture(t)
	ctx := t.Context()

	// Unsplit collection drop hook does not enqueue cleanup.
	s.enqueueDroppedShardSplitCleanup(999999)
	s.splitDropMu.Lock()
	require.Empty(t, s.droppedSplitColls)
	s.splitDropMu.Unlock()

	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))

	// Simulate transient error from collectionDropped checker followed by confirmed drop.
	var checkCalls atomic.Int32
	s.SetCollectionDroppedChecker(func(_ context.Context, cid int64) (bool, error) {
		if cid != task.CollectionId {
			return false, nil
		}
		if checkCalls.Add(1) == 1 {
			return false, context.DeadlineExceeded
		}
		return true, nil
	})
	s.metaStore = s.meta.MetaStore
	s.registerDroppedSplitHooks()
	s.enqueueDroppedShardSplitCleanup(task.CollectionId)

	// First cleanup pass hits transient error and retains the collection in the retry queue.
	s.cleanupDroppedShardSplits(ctx)
	require.NotNil(t, activeSplitTask(t, s, task.CollectionId))

	// Second pass confirms drop and removes both active and task records from etcd.
	s.cleanupDroppedShardSplits(ctx)
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))
	gotTask, err := s.meta.GetShardSplitTask(ctx, task.CollectionId, task.TaskId)
	require.NoError(t, err)
	require.Nil(t, gotTask)
}

func TestShardSplitAutomaticSchedulingAndUnboundedConcurrency(t *testing.T) {
	s, task := splitFixture(t)
	ctx := t.Context()
	splitConfig(t, &Params.DataCoordCfg.ShardSplitEnable, "false")
	splitConfig(t, &Params.DataCoordCfg.EnableCompaction, "true")
	splitConfig(t, &Params.DataCoordCfg.ShardSplitCheckInterval, "1")
	splitConfig(t, &Params.DataCoordCfg.ShardSplitMaxShardRows, "10")
	splitConfig(t, &Params.RootCoordCfg.DmlChannelNum, "16")
	oldPoll := splitWaitPollInterval
	splitWaitPollInterval = 20 * time.Millisecond
	t.Cleanup(func() { splitWaitPollInterval = oldPoll })

	// Add 6 eligible collections (exceeding old maxConcurrentTasks=4), one with >1024 partitions,
	// plus one dropping collection with an orphaned split task to verify background cleanup.
	const numColls = 6
	collIDs := make([]int64, numColls)
	for i := range numColls {
		cid := int64(200 + i)
		collIDs[i] = cid
		parts := []int64{1}
		if i == 0 {
			parts = make([]int64, 1500)
			for j := range parts {
				parts[j] = int64(j + 1)
			}
		}
		vch := "p0_" + strconv.FormatInt(cid, 10) + "v0"
		s.meta.AddCollection(&meta.CollectionInfo{
			ID:            cid,
			DatabaseName:  "default",
			Schema:        readinessVectorSchema(),
			State:         etcdpb.CollectionState_CollectionCreated,
			Partitions:    parts,
			VChannelNames: []string{vch},
			PChannelNames: []string{"p0"},
		})
		s.meta.Segments.SetSegment(int64(500+i), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:                          int64(500 + i),
			CollectionID:                cid,
			PartitionID:                 1,
			InsertChannel:               vch,
			State:                       commonpb.SegmentState_Flushed,
			Level:                       datapb.SegmentLevel_L1,
			TransformStartAfterTimetick: 10,
			NumOfRows:                   100,
		}))
	}

	dropping := &meta.CollectionInfo{
		ID: 32, Schema: readinessVectorSchema(), State: etcdpb.CollectionState_CollectionDropping,
		VChannelNames: []string{"p4_32v0"}, PChannelNames: []string{"p4"},
	}
	s.meta.AddCollection(dropping)
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, &datapb.ShardSplitTaskInfo{
		TaskId:          22,
		CollectionId:    dropping.ID,
		SourceVchannel:  dropping.VChannelNames[0],
		TargetVchannels: []string{"p5_32v1", "p6_32v2"},
		State:           datapb.ShardSplitTaskState_ShardSplitCompacting,
	}))
	_ = task

	var roleCalls atomic.Int32
	role := mockey.Mock(ddl.GetReplicationRole).To(func(context.Context) (replicateutil.Role, bool, error) {
		if roleCalls.Add(1) == 1 {
			return replicateutil.RoleSecondary, false, nil
		}
		return replicateutil.RolePrimary, false, nil
	}).Build()
	defer role.UnPatch()

	nodes := mockey.Mock((*snmanager.StreamingNodeManager).AllocVirtualChannels).To(func(_ *snmanager.StreamingNodeManager, _ context.Context, p balancer.AllocVChannelParam) ([]string, error) {
		cidStr := strconv.FormatInt(p.CollectionID, 10)
		return []string{"p1_" + cidStr + "v1", "p2_" + cidStr + "v2"}, nil
	}).Build()
	defer nodes.UnPatch()

	var nextTaskID atomic.Int64
	nextTaskID.Store(1000)
	s.allocator.(*allocator.MockAllocator).EXPECT().AllocN(int64(1)).RunAndReturn(func(int64) (int64, int64, error) {
		id := nextTaskID.Add(1)
		return id, id + 1, nil
	}).Maybe()

	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(ackSplitBroadcast(s, 300), nil).Build()
	defer lock.UnPatch()

	loopCtx, cancel := context.WithCancel(ctx)
	s.startShardSplitLoop(loopCtx)
	defer func() {
		cancel()
		s.serverLoopWg.Wait()
	}()

	require.Never(t, func() bool { return roleCalls.Load() > 0 }, 1100*time.Millisecond, 50*time.Millisecond)
	splitConfig(t, &Params.DataCoordCfg.ShardSplitEnable, "true")

	require.Eventually(t, func() bool {
		if activeSplitTask(t, s, dropping.ID) != nil {
			return false
		}
		for _, cid := range collIDs {
			t := activeSplitTask(t, s, cid)
			if t == nil || t.GetState() != datapb.ShardSplitTaskState_ShardSplitCompacting {
				return false
			}
		}
		return true
	}, 6*time.Second, 50*time.Millisecond)
}

func TestAllocSegmentAndSaveBinlogL0SplitTarget(t *testing.T) {
	s, task := splitFixture(t)
	ctx := t.Context()
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	require.NoError(t, s.CheckShardSplitOperation(ctx, task.CollectionId, "DropCollection"))

	// AllocSegment stores validated SplitTargetVchannel and is idempotent on retry.
	resp, err := s.AllocSegment(ctx, &datapb.AllocSegmentRequest{
		CollectionId:         task.CollectionId,
		PartitionId:          12,
		SegmentId:            7001,
		Vchannel:             task.SourceVchannel,
		SplitTargetVchannel:  task.TargetVchannels[0],
		IsCreatedByStreaming: true,
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Equal(t, task.TargetVchannels[0], resp.GetSegmentInfo().GetSplitTargetVchannel())

	// Retry returns existing segment info directly.
	retryResp, err := s.AllocSegment(ctx, &datapb.AllocSegmentRequest{
		CollectionId:         task.CollectionId,
		PartitionId:          12,
		SegmentId:            7001,
		Vchannel:             task.SourceVchannel,
		SplitTargetVchannel:  task.TargetVchannels[0],
		IsCreatedByStreaming: true,
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(retryResp.GetStatus()))
	require.Equal(t, task.TargetVchannels[0], retryResp.GetSegmentInfo().GetSplitTargetVchannel())

	wallOwner := mockey.Mock((*snmanager.StreamingNodeManager).GetLatestWALLocated).Return(int64(1), nil).Build()
	defer wallOwner.UnPatch()
	mockTriggerManager := compaction.NewMockTriggerManager(t)
	mockTriggerManager.EXPECT().OnCollectionUpdate(task.CollectionId).Return().Once()
	s.compactionTriggerManager = mockTriggerManager

	// Active split accepts L0 SaveBinlogPaths with validated SplitTargetVchannel.
	okL0, err := s.SaveBinlogPaths(ctx, &datapb.SaveBinlogPathsRequest{
		Base:                &commonpb.MsgBase{SourceID: 1},
		CollectionID:        task.CollectionId,
		PartitionID:         12,
		SegmentID:           7004,
		Channel:             task.SourceVchannel,
		SegLevel:            datapb.SegmentLevel_L0,
		SplitTargetVchannel: task.TargetVchannels[0],
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(okL0))
	require.Equal(t, task.TargetVchannels[0], s.meta.GetSegment(ctx, 7004).GetSplitTargetVchannel())

	// Dropping collection rejects new AllocSegment and SaveBinlogPaths L0, and blocks Index DDLs.
	droppingColl := *s.meta.GetCollection(task.CollectionId)
	droppingColl.State = etcdpb.CollectionState_CollectionDropping
	s.meta.AddCollection(&droppingColl)
	dropAlloc, err := s.AllocSegment(ctx, &datapb.AllocSegmentRequest{
		CollectionId:        task.CollectionId,
		PartitionId:         12,
		SegmentId:           7002,
		Vchannel:            task.SourceVchannel,
		SplitTargetVchannel: task.TargetVchannels[0],
	})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(dropAlloc.GetStatus()), merr.ErrCollectionNotFound)

	dropL0, err := s.SaveBinlogPaths(ctx, &datapb.SaveBinlogPathsRequest{
		Base:                &commonpb.MsgBase{SourceID: 1},
		CollectionID:        task.CollectionId,
		PartitionID:         12,
		SegmentID:           7003,
		Channel:             task.SourceVchannel,
		SegLevel:            datapb.SegmentLevel_L0,
		SplitTargetVchannel: task.TargetVchannels[0],
	})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(dropL0), merr.ErrCollectionNotFound)

	bc := mock_broadcaster.NewMockBroadcastAPI(t)
	bc.EXPECT().Close().Return().Times(3)
	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(bc, nil).Build()
	defer lock.UnPatch()

	ciResp, err := s.CreateIndex(ctx, &indexpb.CreateIndexRequest{CollectionID: task.CollectionId})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(ciResp), merr.ErrServiceNotReady)
	aiResp, err := s.AlterIndex(ctx, &indexpb.AlterIndexRequest{CollectionID: task.CollectionId, IndexName: "idx"})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(aiResp), merr.ErrServiceNotReady)
	diResp, err := s.DropIndex(ctx, &indexpb.DropIndexRequest{CollectionID: task.CollectionId})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(diResp), merr.ErrServiceNotReady)

	// BatchUpdateManifest rejects dropping collection with ErrCollectionNotFound,
	// rejects concurrent rename during broadcast lock acquisition with ErrServiceNotReady,
	// and rejects while split is active on a created collection with ErrServiceNotReady.
	startKeys := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(&noopBroadcastAPI{}, nil).Build()
	defer startKeys.UnPatch()
	bumDropResp, err := s.BatchUpdateManifest(ctx, &datapb.BatchUpdateManifestRequest{CollectionId: task.CollectionId})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(bumDropResp), merr.ErrCollectionNotFound)

	createdColl := droppingColl
	createdColl.State = etcdpb.CollectionState_CollectionCreated
	s.meta.AddCollection(&createdColl)
	bumResp, err := s.BatchUpdateManifest(ctx, &datapb.BatchUpdateManifestRequest{CollectionId: task.CollectionId})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(bumResp), merr.ErrServiceNotReady)

	startKeys.UnPatch()
	renameKeys := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
		renamed := createdColl
		renamed.Schema = proto.CloneOf(createdColl.Schema)
		renamed.Schema.Name = "renamed_during_lock"
		s.meta.AddCollection(&renamed)
		return &noopBroadcastAPI{}, nil
	}).Build()
	defer renameKeys.UnPatch()
	bumRenameResp, err := s.BatchUpdateManifest(ctx, &datapb.BatchUpdateManifestRequest{CollectionId: task.CollectionId})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(bumRenameResp), merr.ErrServiceNotReady)
	s.meta.AddCollection(&createdColl)

	// getChannelsByCollectionID uses DDLChannels (excludes retired).
	coll := s.meta.GetCollection(task.CollectionId)
	withRetired := *coll
	withRetired.VChannelNames = []string{"p0_31v0", "p1_31v1", "p2_31v2"}
	withRetired.ShardInfos = []*etcdpb.CollectionShardInfo{
		{State: etcdpb.ShardState_ShardRetired},
		{State: etcdpb.ShardState_ShardNormal},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing},
	}
	s.meta.AddCollection(&withRetired)
	chans, err := s.getChannelsByCollectionID(ctx, task.CollectionId)
	require.NoError(t, err)
	require.Len(t, chans, 2)
	require.Equal(t, "p1_31v1", chans[0].GetName())
	require.Equal(t, "p2_31v2", chans[1].GetName())
}

type flakySplitCatalog struct {
	metastore.GenericCatalog
	failUpdateOnce   bool
	failReadbackOnce bool
}

func (c *flakySplitCatalog) UpdateAtomic(ctx context.Context, actions ...metastore.UpdateAction) error {
	err := c.GenericCatalog.UpdateAtomic(ctx, actions...)
	if err == nil && c.failUpdateOnce {
		c.failUpdateOnce = false
		return context.DeadlineExceeded
	}
	return err
}

func (c *flakySplitCatalog) Get(ctx context.Context, t *metastore.ModelType, coordinate []string) (any, metastore.Revision, error) {
	if c.failReadbackOnce {
		c.failReadbackOnce = false
		return nil, 0, context.DeadlineExceeded
	}
	return c.GenericCatalog.Get(ctx, t, coordinate)
}

func TestObserveShardSplitAckRetryHydrationAndFrontierSnapshotRouting(t *testing.T) {
	s, task := splitFixture(t)
	ctx := t.Context()

	prepMsg := message.MustAsBroadcastPrepareShardSplitMessageV2(
		message.NewPrepareShardSplitMessageBuilderV2().
			WithHeader(&message.PrepareShardSplitMessageHeader{
				CollectionId:    task.CollectionId,
				SplitTaskId:     task.TaskId,
				SourceVchannel:  task.SourceVchannel,
				TargetVchannels: slices.Clone(task.TargetVchannels),
			}).
			WithBody(&message.PrepareShardSplitMessageBody{}).
			WithBroadcast(append([]string{task.SourceVchannel}, task.TargetVchannels...)).
			MustBuildBroadcast(),
	)

	// Missing source vchannel TimeTick in ACK results fails closed with ErrDataIntegrity.
	require.ErrorIs(t, s.ObserveShardSplitAck(ctx, message.BroadcastResultPrepareShardSplitMessageV2{
		Message: prepMsg,
		Results: map[string]*message.AppendResult{},
	}), merr.ErrDataIntegrity)

	// Ambiguous etcd commit + failed readback leaves in-memory active map empty on attempt 1,
	// and attempt 2 hydrates DataCoord memory instead of skipping hydration!
	flaky := &flakySplitCatalog{GenericCatalog: s.meta.Catalog, failUpdateOnce: true, failReadbackOnce: true}
	s.meta.Catalog = flaky
	ackRes := message.BroadcastResultPrepareShardSplitMessageV2{
		Message: prepMsg,
		Results: map[string]*message.AppendResult{
			task.SourceVchannel:     {TimeTick: 555},
			task.TargetVchannels[0]: {TimeTick: 555},
			task.TargetVchannels[1]: {TimeTick: 555},
		},
	}
	require.ErrorIs(t, s.ObserveShardSplitAck(ctx, ackRes), context.DeadlineExceeded)
	require.False(t, s.meta.HasActiveShardSplit(task.CollectionId))

	// Note: GetShardSplitTask in ObserveShardSplitAck uses Catalog.Get once, so clear failReadbackOnce is already false.
	require.NoError(t, s.ObserveShardSplitAck(ctx, ackRes))
	active := s.meta.ActiveShardSplitBySource(task.CollectionId, task.SourceVchannel)
	require.NotNil(t, active)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCompacting, active.GetState())
	require.EqualValues(t, 555, active.GetPrepareTimeTick())
	require.True(t, s.meta.HasKnownShardSplitRecords(task.CollectionId))

	// transformFrontierBounds checks PublishedReadVChannels (ignores quiet ShardSplitTargetPreparing targets without checkpoints).
	coll := s.meta.GetCollection(task.CollectionId)
	prepColl := *coll
	prepColl.ShardModulus = 2
	prepColl.VChannelNames = []string{"p0_31v0", "p1_31v1", "p2_31v2", "p3_31v3"}
	prepColl.ShardInfos = []*etcdpb.CollectionShardInfo{
		{State: etcdpb.ShardState_ShardSplitSourcePreparing},
		{State: etcdpb.ShardState_ShardNormal},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, SplitSourceVchannel: "p0_31v0"},
		{State: etcdpb.ShardState_ShardSplitTargetPreparing, SplitSourceVchannel: "p0_31v0"},
	}
	s.meta.AddCollection(&prepColl)
	require.NoError(t, s.meta.UpdateChannelCheckpoint(ctx, "p0_31v0", &msgpb.MsgPosition{ChannelName: "p0_31v0", MsgID: []byte{1}, Timestamp: 100}))
	require.NoError(t, s.meta.UpdateChannelCheckpoint(ctx, "p1_31v1", &msgpb.MsgPosition{ChannelName: "p1_31v1", MsgID: []byte{1}, Timestamp: 120}))
	bounds, err := transformFrontierBounds(ctx, s.meta, nil, task.CollectionId)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"p0_31v0": 100, "p1_31v1": 120}, bounds)

	// GenSnapshotFromDataViews and populateSnapshotMetadata use DDLChannels / PublishedReadVChannels (excluding ShardRetired).
	retiredColl := *coll
	retiredColl.ShardModulus = 2
	retiredColl.ShardsNum = 2
	retiredColl.VChannelNames = []string{"p0_31v0", "p1_31v1", "p2_31v2", "p3_31v3"}
	retiredColl.ShardInfos = []*etcdpb.CollectionShardInfo{
		{State: etcdpb.ShardState_ShardRetired},
		{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{1}},
		{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{0}},
		{State: etcdpb.ShardState_ShardRetired},
	}
	s.meta.AddCollection(&retiredColl)
	dv := &viewpb.DataViewOfCollection{
		CollectionId: task.CollectionId,
		Shards: []*viewpb.DataViewOfShard{
			{Vchannel: "p1_31v1", GrowingTransformStartAfterTimetick: 200, CompactedTransformStartAfterTimetick: 200},
			{Vchannel: "p2_31v2", GrowingTransformStartAfterTimetick: 200, CompactedTransformStartAfterTimetick: 200},
		},
	}
	handler := &ServerHandler{s: s}
	snapData, err := handler.GenSnapshotFromDataViews(ctx, task.CollectionId, []*msgpb.MsgPosition{
		{ChannelName: "p1_31v1", Timestamp: 210},
		{ChannelName: "p2_31v2", Timestamp: 220},
	}, map[string]*message.AppendResult{
		"p1_31v1": {DataView: func() *viewpb.DataViewOfCollection { return dv }},
		"p2_31v2": {DataView: func() *viewpb.DataViewOfCollection { return dv }},
	})
	require.NoError(t, err)
	require.Equal(t, []string{"p1_31v1", "p2_31v2"}, snapData.Collection.GetVirtualChannelNames())
	require.EqualValues(t, 2, snapData.Collection.GetNumShards())
}
