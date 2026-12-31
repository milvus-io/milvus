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
	task, err := newSplitTask(9, 31, c.VChannelNames[0], []string{"p2_31v2", "p3_31v3"}, c)
	require.NoError(t, err)
	catalog := newTestTxnCatalog(t)
	m, dm, err := newMemoryMetaWithDomainMetas(t)
	require.NoError(t, err)
	m.Catalog = catalog
	m.AddCollection(c)
	alloc := allocator.NewMockAllocator(t)
	server := &Server{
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

func TestShardSplitRoutingPreparing(t *testing.T) {
	c := &meta.CollectionInfo{
		VChannelNames: []string{"q_1v4", "p_1v8"},
		PChannelNames: []string{"q", "p"},
		ShardModulus:  2,
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{Residues: []uint32{0}, LastTruncateTimeTick: 777},
			{Residues: []uint32{1}, LastTruncateTimeTick: 333},
		},
	}
	first, err := routing.NextVChannelIndex(c.VChannelNames)
	require.NoError(t, err)
	require.EqualValues(t, 9, first)
	task, err := newSplitTask(10, 1, "q_1v4", []string{"r_1v9", "s_1v10"}, c)
	require.NoError(t, err)
	require.NoError(t, validateSplitRouting(c, task))

	pair := [2]string{"r_1v9", "s_1v10"}
	vcs, pcs, infos, mod, _, err := routing.ApplyPrepare(c.VChannelNames, c.PChannelNames, c.ShardInfos, c.ShardModulus, task.SourceVchannel, pair)
	require.NoError(t, err)
	prepared := &meta.CollectionInfo{VChannelNames: vcs, PChannelNames: pcs, ShardInfos: infos, ShardModulus: mod}
	require.NoError(t, validateSplitRouting(prepared, task))
	_, err = newSplitTask(10, 1, "q_1v4", []string{"r_1v9", "s_1v10"}, prepared)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	nextIdx, err := routing.NextVChannelIndex(vcs)
	require.NoError(t, err)
	require.EqualValues(t, 11, nextIdx)
	require.Equal(t, c.VChannelNames, routing.PublishedReadVChannels(vcs, infos))

	_, err = newSplitTask(10, 1, "q_1v4", []string{"r_1v9"}, c)
	require.Error(t, err)
	_, err = newSplitTask(10, 1, "q_1v4", []string{"r_1v9", "r_1v10"}, c)
	require.Error(t, err)
	_, err = newSplitTask(10, 1, "missing", []string{"r_1v9", "s_1v10"}, c)
	require.Error(t, err)
	require.Error(t, validateSplitRouting(c, &datapb.ShardSplitTaskInfo{TaskId: 10, TargetVchannels: []string{"only_one"}}))
	_, err = routing.NextVChannelIndex([]string{"bad"})
	require.Error(t, err)
	_, err = routing.NextVChannelIndex([]string{"p_1v4294967294"})
	require.Error(t, err)
}

func TestShardSplitDiscoveryAndEligibility(t *testing.T) {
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
		name   string
		change func(*meta.CollectionInfo)
	}{
		{"dropping collection", func(c *meta.CollectionInfo) { c.State = etcdpb.CollectionState_CollectionDropping }},
		{"dropping partition", func(c *meta.CollectionInfo) { c.DroppingPartitions = []int64{4} }},
		{"external fields", func(c *meta.CollectionInfo) { c.Schema.Fields[0].ExternalField = "foreign_id" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := *c
			changed.Schema = proto.CloneOf(c.Schema)
			tc.change(&changed)
			require.Error(t, checkSplitCollectionEligible(&changed))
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
	put := func(id int64, ch string, state commonpb.SegmentState, level datapb.SegmentLevel, rows, bytes int64) {
		s.meta.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: c.ID, PartitionID: c.Partitions[0], InsertChannel: ch,
			State: state, Level: level, NumOfRows: rows, Stats: &datapb.Statistics{InsertBinlogSize: bytes},
		}))
	}
	group := meta.NewTestGroup()
	group.CollectionID, group.PartitionID = c.ID, c.Partitions[0]
	staged := &datapb.SegmentInfo{
		ID: group.NewSegmentIDs[0], CollectionID: c.ID, PartitionID: group.PartitionID,
		InsertChannel: first, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		NumOfRows: 100, IsInvisible: true, Stats: &datapb.Statistics{InsertBinlogSize: 100},
	}
	s.meta.Segments.SetSegment(staged.ID, meta.NewSegmentInfo(staged))
	put(group.SupersededSegmentIDs[0], first, commonpb.SegmentState_Flushed, datapb.SegmentLevel_L1, 6, 2)
	require.NoError(t, s.meta.AddSegmentChangeGroup(t.Context(), group))
	put(1, first, commonpb.SegmentState_Dropped, datapb.SegmentLevel_L1, 100, 100)
	put(2, first, commonpb.SegmentState_Flushed, datapb.SegmentLevel_L0, 100, 100)
	put(4, second, commonpb.SegmentState_Flushed, datapb.SegmentLevel_L1, 1, 99)
	require.Empty(t, s.hotShard(t.Context(), c))
	put(5, first, commonpb.SegmentState_Growing, datapb.SegmentLevel_L1, 4, 2)
	put(6, second, commonpb.SegmentState_Flushed, datapb.SegmentLevel_L1, 1, 1)
	require.Equal(t, first, s.hotShard(t.Context(), c))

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

	// PKIndex manifest pointer excludes collection from shard split.
	has, err := s.collectionHasPKIndex(ctx, task.CollectionId)
	require.NoError(t, err)
	require.False(t, has)
	cat := s.meta.Catalog.(*dckv.Catalog)
	require.NoError(t, cat.MetaKv.Save(ctx, pkindexmanifest.PointerPrefix+"31/p0_31v0", "v1"))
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

func TestShardSplitAdmissionFailuresAndSuccess(t *testing.T) {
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
	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).To(func(*ddl.Callbacks, context.Context, int64) (broadcaster.BroadcastAPI, error) {
		return &noopBroadcastAPI{}, lockErr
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

	legacy := &datapb.SegmentInfo{ID: 41, CollectionID: task.CollectionId, InsertChannel: source, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1}
	s.meta.Segments.SetSegment(41, meta.NewSegmentInfo(legacy))
	require.ErrorContains(t, start(), "certified transform start")
	legacy = proto.CloneOf(legacy)
	legacy.TransformStartAfterTimetick = 10
	s.meta.Segments.SetSegment(41, meta.NewSegmentInfo(legacy))

	c := s.meta.GetCollection(task.CollectionId)
	exhausted := *c
	exhausted.VChannelNames = []string{"p0_31v4294967294", "p1_31v1"}
	s.meta.AddCollection(&exhausted)
	require.ErrorContains(t, start(), "index exhausted")
	s.meta.AddCollection(c)

	allocErr = fail
	require.ErrorIs(t, start(), fail)
	allocErr = nil
	ids := s.allocator.(*allocator.MockAllocator)
	ids.EXPECT().AllocN(int64(1)).Return(0, 0, fail).Once()
	require.ErrorIs(t, start(), fail)
	ids.EXPECT().AllocN(int64(1)).Return(9, 10, nil).Twice()
	targets = []string{"p2_31v2", "p2_31v3"}
	require.Error(t, start())
	require.Nil(t, activeSplitTask(t, s, c.ID))

	targets = task.TargetVchannels
	accepted, err := s.SplitShard(ctx, c.ID, source)
	require.NoError(t, err)
	require.NoError(t, s.meta.RecoverShardSplits(ctx, nil))
	require.True(t, proto.Equal(accepted, activeSplitTask(t, s, c.ID)))
	require.ErrorContains(t, start(), "already splitting")

	require.NoError(t, s.meta.CleanupDroppedShardSplit(ctx, c.ID))
	require.Nil(t, activeSplitTask(t, s, c.ID))
}

func TestShardSplitWALBroadcastObserveAndStep(t *testing.T) {
	s, task := splitFixture(t)
	ctx := t.Context()
	splitConfig(t, &Params.DataCoordCfg.EnableCompaction, "true")

	role := replicateutil.RolePrimary
	repl := false
	var roleErr error
	roleMock := mockey.Mock(ddl.GetReplicationRole).To(func(context.Context) (replicateutil.Role, bool, error) {
		return role, repl, roleErr
	}).Build()
	defer roleMock.UnPatch()

	// Unexpected state rejected by broadcastShardSplit.
	badState := proto.CloneOf(task)
	badState.State = datapb.ShardSplitTaskState_ShardSplitCompacting
	require.ErrorIs(t, s.broadcastShardSplit(ctx, badState), merr.ErrDataIntegrity)

	// stepShardSplit on non-primary drops unbroadcast Preparing task.
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	require.NoError(t, s.stepShardSplit(ctx, task, false))
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))

	// stepShardSplit parks cleanly in Compacting and other non-Preparing states.
	require.NoError(t, s.stepShardSplit(ctx, badState, true))
	require.NoError(t, s.stepShardSplit(ctx, &datapb.ShardSplitTaskInfo{State: datapb.ShardSplitTaskState_ShardSplitDone}, true))

	// Broadcast lock fails with CollectionNotFound -> drops unbroadcast Preparing task.
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	lockNotFound := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(nil, merr.WrapErrCollectionNotFound(task.CollectionId)).Build()
	require.NoError(t, s.broadcastShardSplit(ctx, task))
	lockNotFound.UnPatch()
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))

	// Broadcast drops task when collection is not created / invalid routing / ineligible / PKIndex / CDC / capabilities changed.
	bc := mock_broadcaster.NewMockBroadcastAPI(t)
	bc.EXPECT().Close().Return().Maybe()
	open := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(bc, nil).Build()
	defer open.UnPatch()

	origColl := s.meta.GetCollection(task.CollectionId)

	// Under-lock CDC enabled drops unbroadcast Preparing task (does not wedge collection DDL);
	// if targets were already broadcast, returns ErrServiceNotReady without dropping.
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	repl = true
	require.NoError(t, s.stepShardSplit(ctx, task, true))
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))

	withTargets := *origColl
	withTargets.VChannelNames = append(append([]string(nil), origColl.VChannelNames...), task.TargetVchannels...)
	s.meta.AddCollection(&withTargets)
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	require.ErrorIs(t, s.broadcastShardSplit(ctx, task), merr.ErrServiceNotReady)
	require.NotNil(t, activeSplitTask(t, s, task.CollectionId))
	require.NoError(t, s.meta.DropUnbroadcastShardSplit(ctx, task))
	repl = false
	s.meta.AddCollection(origColl)

	// Under-lock demotion to secondary drops unbroadcast Preparing task.
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	role = replicateutil.RoleSecondary
	require.NoError(t, s.broadcastShardSplit(ctx, task))
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))
	role = replicateutil.RolePrimary

	// Compaction disabled before broadcast drops unbroadcast Preparing task.
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	oldComp := Params.DataCoordCfg.EnableCompaction.SwapTempValue("false")
	require.NoError(t, s.broadcastShardSplit(ctx, task))
	Params.DataCoordCfg.EnableCompaction.SwapTempValue(oldComp)
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))

	// Non-capable node before broadcast drops unbroadcast Preparing task; transient session error retries.
	origSess := s.session
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	s.session = nil
	require.NoError(t, s.broadcastShardSplit(ctx, task))
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	errSess := sessionutil.NewMockSession(t)
	errSess.EXPECT().GetSessions(ctx, typeutil.ProxyRole).Return(nil, int64(0), errors.New("etcd busy")).Once()
	s.session = errSess
	require.ErrorContains(t, s.broadcastShardSplit(ctx, task), "etcd busy")
	require.NotNil(t, activeSplitTask(t, s, task.CollectionId))
	require.NoError(t, s.meta.DropUnbroadcastShardSplit(ctx, task))
	s.session = origSess

	// Collection missing after lock.
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	s.meta.DropCollection(task.CollectionId)
	require.NoError(t, s.broadcastShardSplit(ctx, task))
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))

	// Collection not in Created state.
	notCreated := *origColl
	notCreated.State = etcdpb.CollectionState_CollectionDropping
	s.meta.AddCollection(&notCreated)
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	require.NoError(t, s.broadcastShardSplit(ctx, task))
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))

	// Invalid routing image drops unbroadcast task.
	s.meta.AddCollection(origColl)
	badTask := proto.CloneOf(task)
	badTask.SourceVchannel = "missing_31v9"
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, badTask))
	require.NoError(t, s.broadcastShardSplit(ctx, badTask))
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))

	// Collection became ineligible before broadcast drops unbroadcast task.
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	withDroppingPart := *origColl
	withDroppingPart.DroppingPartitions = []int64{99}
	s.meta.AddCollection(&withDroppingPart)
	require.NoError(t, s.broadcastShardSplit(ctx, task))
	s.meta.AddCollection(origColl)
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))

	// Collection acquired PKIndex before broadcast drops unbroadcast task.
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	cat := s.meta.Catalog.(*dckv.Catalog)
	require.NoError(t, cat.MetaKv.Save(ctx, pkindexmanifest.PointerPrefix+"31/p0_31v0", "v1"))
	require.NoError(t, s.broadcastShardSplit(ctx, task))
	require.NoError(t, cat.MetaKv.RemoveWithPrefix(ctx, pkindexmanifest.PointerPrefix+"31/"))
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))

	// Lost broadcast reply + ObserveShardSplitAck idempotency + subsequent broadcast no-op.
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	var persisted message.BroadcastPrepareShardSplitMessageV2
	lost := merr.WrapErrServiceUnavailableMsg("prepare persisted before caller saw the reply")
	bc.EXPECT().Broadcast(ctx, mock.Anything).RunAndReturn(func(_ context.Context, msg message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error) {
		persisted = message.MustAsBroadcastPrepareShardSplitMessageV2(msg)
		require.Equal(t, message.NewCollectionScopedIdempotencyKey(task.CollectionId, "9"), message.IdempotencyKeyOf(msg))
		require.Equal(t, task.SourceVchannel, persisted.Header().GetSourceVchannel())
		require.Equal(t, task.TargetVchannels, persisted.Header().GetTargetVchannels())
		require.Equal(t, message.BroadcastAckModeSyncUp, msg.BroadcastHeader().AckMode)
		return nil, lost
	}).Once()
	require.ErrorIs(t, s.stepShardSplit(ctx, task, true), lost)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPreparing, activeSplitTask(t, s, task.CollectionId).GetState())

	require.NoError(t, s.ObserveShardSplitAck(ctx, persisted))
	require.NoError(t, s.ObserveShardSplitAck(ctx, persisted)) // idempotent replay
	require.NoError(t, s.broadcastShardSplit(ctx, task))       // stale task skips after lock
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCompacting, activeSplitTask(t, s, task.CollectionId).GetState())

	// Unsupported ack message type rejected.
	switchMsg := message.NewSwitchShardSplitMessageBuilderV2().
		WithHeader(&message.SwitchShardSplitMessageHeader{CollectionId: 31, SplitTaskId: 9}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		WithBroadcast([]string{"p0_31v0"}).MustBuildBroadcast()
	require.ErrorIs(t, s.ObserveShardSplitAck(ctx, switchMsg), merr.ErrDataIntegrity)
}

func TestShardSplitObserveAckFailoverSupersedeAndTerminalReplay(t *testing.T) {
	s, task := splitFixture(t)
	ctx := t.Context()
	src, targets := task.SourceVchannel, task.TargetVchannels

	buildPrepare := func(taskID int64, tgts []string) message.BroadcastPrepareShardSplitMessageV2 {
		return message.MustAsBroadcastPrepareShardSplitMessageV2(
			message.NewPrepareShardSplitMessageBuilderV2().
				WithHeader(&message.PrepareShardSplitMessageHeader{
					CollectionId:    task.CollectionId,
					SplitTaskId:     taskID,
					SourceVchannel:  src,
					TargetVchannels: tgts,
				}).
				WithBody(&message.PrepareShardSplitMessageBody{}).
				WithBroadcast(append([]string{src}, tgts...)).MustBuildBroadcast(),
		)
	}

	// Invalid targets rejected.
	require.ErrorIs(t, s.ObserveShardSplitAck(ctx, buildPrepare(15, []string{"p2_31v2", "p2_31v3"})), merr.ErrDataIntegrity)

	// Orphaned local unbroadcast Preparing task (ID=9) is superseded by committed PrepareShardSplit (ID=15).
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	prep15 := buildPrepare(15, targets)
	require.NoError(t, s.ObserveShardSplitAck(ctx, prep15))
	active := activeSplitTask(t, s, task.CollectionId)
	require.EqualValues(t, 15, active.GetTaskId())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCompacting, active.GetState())

	// While task 15 is Compacting, a different PrepareShardSplit is ignored.
	require.NoError(t, s.ObserveShardSplitAck(ctx, buildPrepare(16, targets)))
	require.EqualValues(t, 15, activeSplitTask(t, s, task.CollectionId).GetTaskId())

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
	require.NoError(t, s.ObserveShardSplitAck(ctx, buildPrepare(17, targets)))
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))

	s.meta.DropCollection(task.CollectionId)
	require.NoError(t, s.ObserveShardSplitAck(ctx, buildPrepare(18, targets)))
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))
}

func TestShardSplitDropPreemptsPreparingBroadcast(t *testing.T) {
	s, task := splitFixture(t)
	ctx := t.Context()
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	require.NoError(t, s.CheckShardSplitOperation(ctx, task.CollectionId, "DropCollection"))

	var acquired []message.ResourceKey
	entered, released := make(chan struct{}), make(chan struct{})
	guard := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
		acquired = keys
		close(entered)
		<-released
		return &noopBroadcastAPI{}, nil
	}).Build()
	defer guard.UnPatch()

	result := make(chan error, 1)
	go func() { result <- s.broadcastShardSplit(ctx, task) }()
	<-entered
	c := s.meta.GetCollection(task.CollectionId)
	require.ElementsMatch(t, []message.ResourceKey{
		message.NewSharedDBNameResourceKey(c.DatabaseName),
		message.NewExclusiveCollectionNameResourceKey(c.DatabaseName, c.Schema.GetName()),
	}, acquired)
	droppingColl := *c
	droppingColl.State = etcdpb.CollectionState_CollectionDropping
	s.meta.AddCollection(&droppingColl)
	close(released)
	require.NoError(t, <-result)
	require.Nil(t, activeSplitTask(t, s, task.CollectionId))
}

func TestShardSplitSelfCleanupOnDropHookAndRetry(t *testing.T) {
	s, task := splitFixture(t)
	ctx := t.Context()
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

func TestShardSplitAutomaticScheduling(t *testing.T) {
	s, task := splitFixture(t)
	splitConfig(t, &Params.DataCoordCfg.ShardSplitEnable, "false")
	splitConfig(t, &Params.DataCoordCfg.EnableCompaction, "true")
	splitConfig(t, &Params.DataCoordCfg.ShardSplitCheckInterval, "1")
	splitConfig(t, &Params.DataCoordCfg.ShardSplitMaxShardRows, "10")
	s.meta.Segments.SetSegment(50, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 50, CollectionID: task.CollectionId, InsertChannel: task.SourceVchannel,
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		TransformStartAfterTimetick: 10, NumOfRows: 10,
	}))
	dropping := &meta.CollectionInfo{
		ID: 32, Schema: readinessVectorSchema(), State: etcdpb.CollectionState_CollectionDropping,
		VChannelNames: []string{"p4_32v0"}, PChannelNames: []string{"p4"},
	}
	s.meta.AddCollection(dropping)
	other, err := newSplitTask(22, dropping.ID, dropping.VChannelNames[0], []string{"p5_32v1", "p6_32v2"}, dropping)
	require.NoError(t, err)
	require.NoError(t, s.meta.SaveShardSplitTask(t.Context(), nil, other))

	var roleCalls atomic.Int32
	role := mockey.Mock(ddl.GetReplicationRole).To(func(context.Context) (replicateutil.Role, bool, error) {
		switch roleCalls.Add(1) {
		case 1:
			return replicateutil.RolePrimary, false, errors.New("role unavailable")
		case 2:
			return replicateutil.RoleSecondary, true, nil
		default:
			return replicateutil.RolePrimary, false, nil
		}
	}).Build()
	defer role.UnPatch()
	var placementCalls atomic.Int32
	nodes := mockey.Mock((*snmanager.StreamingNodeManager).AllocVirtualChannels).To(func(*snmanager.StreamingNodeManager, context.Context, balancer.AllocVChannelParam) ([]string, error) {
		if placementCalls.Add(1) == 1 {
			return nil, errors.New("no ready channels")
		}
		return task.TargetVchannels, nil
	}).Build()
	defer nodes.UnPatch()
	s.allocator.(*allocator.MockAllocator).EXPECT().AllocN(int64(1)).Return(task.TaskId, task.TaskId+1, nil).Once()

	messages := make(chan message.BroadcastMutableMessage, 4)
	var broadcasts atomic.Int32
	guard := splitBroadcastFunc(func(ctx context.Context, msg message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error) {
		if broadcasts.Add(1) == 1 {
			return nil, errors.New("broadcast temporarily unavailable")
		}
		select {
		case messages <- msg:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		<-ctx.Done()
		return nil, ctx.Err()
	})
	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(guard, nil).Build()
	defer lock.UnPatch()

	ctx, cancel := context.WithCancel(t.Context())
	s.startShardSplitLoop(ctx)
	defer func() {
		cancel()
		s.serverLoopWg.Wait()
	}()
	require.Never(t, func() bool { return roleCalls.Load() > 0 }, 1100*time.Millisecond, 50*time.Millisecond)
	splitConfig(t, &Params.DataCoordCfg.ShardSplitEnable, "true")
	select {
	case msg := <-messages:
		prepare := message.MustAsBroadcastPrepareShardSplitMessageV2(msg)
		require.Equal(t, task.TaskId, prepare.Header().SplitTaskId)
		require.Equal(t, task.SourceVchannel, prepare.Header().SourceVchannel)
		require.Equal(t, task.TargetVchannels, prepare.Header().TargetVchannels)
	case <-time.After(12 * time.Second):
		t.Fatal("automatic detection did not produce a Prepare after transient failures")
	}
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPreparing, activeSplitTask(t, s, task.CollectionId).GetState())
	require.EqualValues(t, 2, placementCalls.Load())
	// Dropping collection's orphaned split task is self-cleaned by DataCoord's split loop.
	require.Eventually(t, func() bool {
		return activeSplitTask(t, s, dropping.ID) == nil
	}, 3*time.Second, 50*time.Millisecond)
}

func TestAllocSegmentAndSaveBinlogL0SplitTarget(t *testing.T) {
	s, task := splitFixture(t)
	ctx := t.Context()
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))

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

	// Dropping split rejects new AllocSegment and SaveBinlogPaths L0.
	wallOwner := mockey.Mock((*snmanager.StreamingNodeManager).GetLatestWALLocated).Return(int64(1), nil).Build()
	defer wallOwner.UnPatch()
	mockTriggerManager := compaction.NewMockTriggerManager(t)
	mockTriggerManager.EXPECT().OnCollectionUpdate(task.CollectionId).Return().Once()
	s.compactionTriggerManager = mockTriggerManager

	// Active Preparing split accepts L0 SaveBinlogPaths with validated SplitTargetVchannel.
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

	// Index DDL checks CheckShardSplitOperation during Switching/Dropping.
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

	// BatchUpdateManifest rejects while split is active.
	startKeys := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(&noopBroadcastAPI{}, nil).Build()
	defer startKeys.UnPatch()
	bumResp, err := s.BatchUpdateManifest(ctx, &datapb.BatchUpdateManifestRequest{CollectionId: task.CollectionId})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(bumResp), merr.ErrServiceNotReady)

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

type quarantineOnceCatalog struct {
	*dckv.Catalog
	failSaveOnce   atomic.Bool
	failActiveOnce atomic.Bool
}

func (c *quarantineOnceCatalog) SaveShardSplitTask(ctx context.Context, prev, next *datapb.ShardSplitTaskInfo) error {
	err := c.Catalog.SaveShardSplitTask(ctx, prev, next)
	if err == nil && c.failSaveOnce.CompareAndSwap(true, false) {
		return context.DeadlineExceeded
	}
	return err
}

func (c *quarantineOnceCatalog) ActiveShardSplit(ctx context.Context, coll int64) (*datapb.ShardSplitTaskInfo, error) {
	if c.failActiveOnce.CompareAndSwap(true, false) {
		return nil, context.DeadlineExceeded
	}
	return c.Catalog.ActiveShardSplit(ctx, coll)
}

func TestShardSplitLoopSkipsParkedCompactingAndReconcilesQuarantined(t *testing.T) {
	s, task := splitFixture(t)
	ctx := t.Context()
	splitConfig(t, &Params.DataCoordCfg.ShardSplitEnable, "false")
	splitConfig(t, &Params.DataCoordCfg.EnableCompaction, "true")
	oldPoll := splitWaitPollInterval
	splitWaitPollInterval = 20 * time.Millisecond
	t.Cleanup(func() { splitWaitPollInterval = oldPoll })

	// Parked ShardSplitCompacting task must not spin the worker loop.
	compacting := proto.CloneOf(task)
	compacting.State = datapb.ShardSplitTaskState_ShardSplitCompacting
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, compacting))

	var roleCalls atomic.Int32
	role := mockey.Mock(ddl.GetReplicationRole).To(func(context.Context) (replicateutil.Role, bool, error) {
		roleCalls.Add(1)
		return replicateutil.RolePrimary, false, nil
	}).Build()
	defer role.UnPatch()

	broadcasted := make(chan int64, 1)
	guard := splitBroadcastFunc(func(_ context.Context, msg message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error) {
		prep := message.MustAsBroadcastPrepareShardSplitMessageV2(msg)
		select {
		case broadcasted <- prep.Header().GetSplitTaskId():
		default:
		}
		return &streamtypes.BroadcastAppendResult{}, nil
	})
	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(guard, nil).Build()
	defer lock.UnPatch()

	loopCtx, cancel := context.WithCancel(ctx)
	s.startShardSplitLoop(loopCtx)
	defer func() {
		cancel()
		s.serverLoopWg.Wait()
	}()
	require.Never(t, func() bool { return roleCalls.Load() > 0 }, 150*time.Millisecond, 10*time.Millisecond)

	// Quarantined collection (with no activeShardSplits entry) is reconciled and driven by the loop.
	c2 := &meta.CollectionInfo{
		ID:            33,
		DatabaseName:  "default",
		Schema:        readinessVectorSchema(),
		State:         etcdpb.CollectionState_CollectionCreated,
		Partitions:    []int64{13},
		VChannelNames: []string{"p0_33v0"},
		PChannelNames: []string{"p0"},
	}
	s.meta.AddCollection(c2)
	wrapped := &quarantineOnceCatalog{Catalog: s.meta.Catalog.(*dckv.Catalog)}
	wrapped.failSaveOnce.Store(true)
	wrapped.failActiveOnce.Store(true)
	s.meta.Catalog = wrapped
	prep2 := &datapb.ShardSplitTaskInfo{
		TaskId:          99,
		CollectionId:    c2.ID,
		SourceVchannel:  "p0_33v0",
		TargetVchannels: []string{"p1_33v1", "p2_33v2"},
		State:           datapb.ShardSplitTaskState_ShardSplitPreparing,
	}
	require.ErrorIs(t, s.meta.SaveShardSplitTask(ctx, nil, prep2), context.DeadlineExceeded)
	require.Equal(t, []int64{c2.ID}, s.meta.QuarantinedShardSplits())

	select {
	case taskID := <-broadcasted:
		require.EqualValues(t, 99, taskID)
	case <-time.After(3 * time.Second):
		t.Fatal("split loop did not reconcile and drive quarantined collection")
	}
	require.Empty(t, s.meta.QuarantinedShardSplits())
}

func TestShardSplitAutomaticSchedulingUnboundedAcrossCollections(t *testing.T) {
	s, _ := splitFixture(t)
	ctx := t.Context()
	splitConfig(t, &Params.DataCoordCfg.ShardSplitEnable, "true")
	splitConfig(t, &Params.DataCoordCfg.EnableCompaction, "true")
	splitConfig(t, &Params.DataCoordCfg.ShardSplitCheckInterval, "1")
	splitConfig(t, &Params.DataCoordCfg.ShardSplitMaxShardRows, "10")
	splitConfig(t, &Params.RootCoordCfg.DmlChannelNum, "16")

	// Add 6 eligible collections (exceeding old maxConcurrentTasks=4), one with >1024 partitions.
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

	role := mockey.Mock(ddl.GetReplicationRole).Return(replicateutil.RolePrimary, false, nil).Build()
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
	}).Times(numColls)

	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(&noopBroadcastAPI{}, nil).Build()
	defer lock.UnPatch()

	loopCtx, cancel := context.WithCancel(ctx)
	s.startShardSplitLoop(loopCtx)
	defer func() {
		cancel()
		s.serverLoopWg.Wait()
	}()

	require.Eventually(t, func() bool {
		for _, cid := range collIDs {
			if activeSplitTask(t, s, cid) == nil {
				return false
			}
		}
		return true
	}, 5*time.Second, 50*time.Millisecond)
}
