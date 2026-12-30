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
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	pkindexmanifest "github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	dckv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	streamtypes "github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type splitTestViews struct {
	loaded, ready bool
	released      []string
}

func (v *splitTestViews) SplitCollectionLoaded(int64) bool { return v.loaded }
func (v *splitTestViews) SplitViewsReady(int64, []string, qviews.DataVersion, bool) bool {
	return v.ready
}

func (v *splitTestViews) ReleaseSplitShard(_ context.Context, _ int64, ch string) error {
	v.released = append(v.released, ch)
	return nil
}

type splitTestWAL struct {
	metastore.StreamingNodeCataLog
	base *streamingpb.VChannelMeta
}

func (w *splitTestWAL) GetVChannelBase(context.Context, string, string) (*streamingpb.VChannelMeta, error) {
	return w.base, nil
}

type splitTestQueue struct {
	compaction.CompactionInspector
	jobs []*datapb.CompactionTask
}

func (q *splitTestQueue) EnqueueCompaction(t *datapb.CompactionTask) error {
	q.jobs = append(q.jobs, t)
	return nil
}

type noopBroadcastAPI struct{}

func (*noopBroadcastAPI) Close() {}
func (*noopBroadcastAPI) Broadcast(context.Context, message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error) {
	return &streamtypes.BroadcastAppendResult{}, nil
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

func splitFixture(t *testing.T) (*Server, *datapb.ShardSplitTaskInfo, *splitTestViews, *splitTestQueue) {
	t.Helper()
	ctx := t.Context()
	c := &meta.CollectionInfo{ID: 31, Schema: readinessVectorSchema(), Partitions: []int64{12}, VChannelNames: []string{"p0_31v0", "p1_31v1"}, PChannelNames: []string{"p0", "p1"}}
	task, err := newSplitTask(9, 31, c.VChannelNames[0], []string{"p2_31v2", "p3_31v3"}, c)
	require.NoError(t, err)
	catalog := newTestTxnCatalog(t)
	m, dm, err := newMemoryMetaWithDomainMetas(t)
	require.NoError(t, err)
	m.Catalog = catalog
	m.AddCollection(c)
	m.StreamingNodeCatalog = &splitTestWAL{base: &streamingpb.VChannelMeta{Vchannel: task.SourceVchannel, TransformMaterializedTimeTick: 12}}
	manager := dataview.NewManager(catalog, nil)
	m.DataViewManager = manager
	_, err = manager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: c.ID, VChannels: c.VChannelNames, TransformStarts: map[string]uint64{c.VChannelNames[0]: 10, c.VChannelNames[1]: 10}})
	require.NoError(t, err)
	views := &splitTestViews{}
	queue := &splitTestQueue{}
	alloc := allocator.NewMockAllocator(t)
	imports, err := bulkimport.NewImportMeta(ctx, catalog, alloc, m)
	require.NoError(t, err)
	server := &Server{meta: m, ddl: &ddl.Callbacks{Deps: ddl.Deps{Meta: m}}, dataViewManager: manager, domainMetas: *dm, importMeta: imports, allocator: alloc, compactionInspector: queue}
	sess := sessionutil.NewMockSession(t)
	capableMap := map[string]*sessionutil.Session{
		"1": {SessionRaw: sessionutil.SessionRaw{ServerID: 1, ShardSplitCapable: true}},
	}
	sess.EXPECT().GetSessions(mock.Anything, mock.Anything).Return(capableMap, int64(1), nil).Maybe()
	server.session = sess
	server.SetSplitQueryViews(views)
	server.SetSplitRetirePublisher(func(context.Context, *datapb.ShardSplitTaskInfo) error { return nil })
	return server, task, views, queue
}

func TestShardSplitRoutingLifecycle(t *testing.T) {
	c := &meta.CollectionInfo{
		VChannelNames: []string{"q_1v4", "p_1v8"},
		PChannelNames: []string{"q", "p"},
		ShardModulus:  2,
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{Residues: []uint32{0}, LastTruncateTimeTick: 777},
			{Residues: []uint32{1}, LastTruncateTimeTick: 333},
		},
	}
	first, err := nextSplitChannelIndex(c.VChannelNames)
	require.NoError(t, err)
	require.EqualValues(t, 9, first)
	task, err := newSplitTask(10, 1, "q_1v4", []string{"r_1v9", "s_1v10"}, c)
	require.NoError(t, err)
	pair := [2]string{"r_1v9", "s_1v10"}
	for _, state := range []datapb.ShardSplitTaskState{datapb.ShardSplitTaskState_ShardSplitPreparing, datapb.ShardSplitTaskState_ShardSplitSwitching} {
		require.NoError(t, validateSplitRouting(c, task, state))
		vcs, pcs, infos, mod, _, err := routing.ApplyPrepare(c.VChannelNames, c.PChannelNames, c.ShardInfos, c.ShardModulus, task.SourceVchannel, pair)
		require.NoError(t, err)
		if state == datapb.ShardSplitTaskState_ShardSplitSwitching {
			infos, _, err = routing.ApplySwitch(vcs, infos, mod, task.SourceVchannel, pair)
			require.NoError(t, err)
		}
		_ = pcs
		nextIdx, err := nextSplitChannelIndex(vcs)
		require.NoError(t, err)
		require.EqualValues(t, 11, nextIdx)
		rt, err := routing.Compile(vcs, infos, mod)
		require.NoError(t, err)
		require.Len(t, infos, 4)
		require.EqualValues(t, 777, infos[0].GetLastTruncateTimeTick())
		require.EqualValues(t, 333, infos[1].GetLastTruncateTimeTick())
		require.EqualValues(t, 777, infos[2].GetLastTruncateTimeTick())
		require.EqualValues(t, 777, infos[3].GetLastTruncateTimeTick())
		for hash := uint32(0); hash < 16; hash++ {
			to := rt.LocateByHash(hash)
			if hash%2 == 1 {
				require.Equal(t, "p_1v8", to.LogicalVChannel)
				continue
			}
			switch state {
			case datapb.ShardSplitTaskState_ShardSplitPreparing:
				require.True(t, to.Preparing())
				require.Equal(t, "q_1v4", to.PhysicalWriteVChannel)
				require.Equal(t, c.VChannelNames, routing.PublishedReadVChannels(vcs, infos))
			case datapb.ShardSplitTaskState_ShardSplitSwitching:
				require.False(t, to.Preparing())
				require.Contains(t, task.TargetVchannels, to.LogicalVChannel)
				require.Equal(t, []string{"p_1v8", "r_1v9", "s_1v10"}, routing.PublishedReadVChannels(vcs, infos))
			}
		}
	}
	_, err = newSplitTask(10, 1, "q_1v4", []string{"r_1v9", "r_1v10"}, c)
	require.Error(t, err)
	_, err = newSplitTask(10, 1, "missing", []string{"r_1v9", "s_1v10"}, c)
	require.Error(t, err)
	_, err = nextSplitChannelIndex([]string{"bad"})
	require.Error(t, err)
	_, err = nextSplitChannelIndex([]string{"p_1v4294967294"})
	require.Error(t, err)
}

func TestShardSplitReplicaPrepareAndActivate(t *testing.T) {
	topology := mockey.Mock(ddl.GetReplicationTopology).Return(nil, nil).Build()
	defer topology.UnPatch()
	s, task, views, _ := splitFixture(t)
	ctx := t.Context()
	src := task.GetSourceVchannel()
	targets := task.GetTargetVchannels()
	prepare := message.MustAsBroadcastPrepareShardSplitMessageV2(
		message.NewPrepareShardSplitMessageBuilderV2().
			WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 31, SplitTaskId: 9, SourceVchannel: src, TargetVchannels: targets}).
			WithBody(&message.PrepareShardSplitMessageBody{}).
			WithBroadcast(append([]string{src}, targets...)).MustBuildBroadcast(),
	)
	require.NoError(t, s.ObserveShardSplitAck(ctx, prepare, 0, 15))
	require.NoError(t, s.ObserveShardSplitAck(ctx, prepare, 0, 16))
	active, err := s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCompacting, active.GetState())
	require.NoError(t, s.stepShardSplit(ctx, active, false, true)) // no mixed rows -> Prewarming
	active, err = s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPrewarming, active.State)
	require.NoError(t, s.stepShardSplit(ctx, active, false, true)) // unloaded secondary stays in Prewarming until SwitchShardSplit
	active, err = s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPrewarming, active.State)
	n, ready, err := s.LocalShardSplitPrecondition(ctx, active)
	require.NoError(t, err)
	require.True(t, ready)
	require.Zero(t, n)
	require.NoError(t, s.CheckShardSplitOperation(ctx, 31, "Import"))
	require.NoError(t, s.CheckShardSplitOperation(ctx, 31, "CreatePartition"))
	require.Error(t, s.CheckShardSplitOperation(ctx, 31, "AlterCollection"))

	// SwitchShardSplit transitions directly to Draining with local SwitchTimeTick.
	wal := s.meta.StreamingNodeCatalog.(*splitTestWAL)
	wal.base.State = streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED
	wal.base.Split = &streamingpb.VChannelSplitState{SplitTaskId: 9, SwitchTimeTick: 20}
	act := message.MustAsBroadcastSwitchShardSplitMessageV2(
		message.NewSwitchShardSplitMessageBuilderV2().
			WithHeader(&message.SwitchShardSplitMessageHeader{CollectionId: 31, SplitTaskId: 9, SourceVchannel: src, TargetVchannels: targets, SwitchTimeTick: 18}).
			WithBody(&message.SwitchShardSplitMessageBody{}).
			WithBroadcast(append([]string{src}, targets...)).MustBuildBroadcast(),
	)
	switchTick, err := s.ResolveShardSplitSwitchTimeTick(ctx, 9, src)
	require.NoError(t, err)
	require.EqualValues(t, 20, switchTick)
	require.Error(t, s.ObserveShardSplitAck(ctx, act, switchTick, 20)) // tick <= local switchTick 20 rejected
	require.NoError(t, s.ObserveShardSplitAck(ctx, act, switchTick, 25))
	require.NoError(t, s.ObserveShardSplitAck(ctx, act, switchTick, 25))
	active, err = s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDraining, active.State)
	require.EqualValues(t, 20, active.SwitchTimeTick)

	// Drain completes once VChannelBase checkpoint & L0 materialization cover SwitchTimeTick
	// without needing DataCoord UpdateChannelCheckpoint.
	wal.base.CheckpointTimeTick = 20
	wal.base.TransformMaterializedTimeTick = 20
	require.NoError(t, s.stepShardSplit(ctx, active, false, true))
	require.Equal(t, []string{src}, views.released)
	active, err = s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitRetiringSource, active.State)

	wal.base.State = streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED
	published := false
	s.SetSplitRetirePublisher(func(_ context.Context, job *datapb.ShardSplitTaskInfo) error {
		require.EqualValues(t, 9, job.TaskId)
		published = true
		return nil
	})
	require.NoError(t, s.stepShardSplit(ctx, active, false, true))
	require.True(t, published)
	active, err = s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.Nil(t, active)
	// Replayed PrepareShardSplit after Done is ignored.
	require.NoError(t, s.ObserveShardSplitAck(ctx, prepare, 0, 30))
	active, err = s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.Nil(t, active)
}

func TestShardSplitPlannerAndDrainingDeleteCertificate(t *testing.T) {
	s, task, _, queue := splitFixture(t)
	ctx := t.Context()
	src := task.SourceVchannel
	alloc := s.allocator.(*allocator.MockAllocator)
	put := func(id, part int64, level datapb.SegmentLevel, tag string, ts uint64) {
		seg := &datapb.SegmentInfo{ID: id, CollectionID: 31, PartitionID: part, InsertChannel: src, State: commonpb.SegmentState_Flushed, Level: level, SplitTargetVchannel: tag, NumOfRows: 10, TransformStartAfterTimetick: ts}
		require.NoError(t, s.meta.AddSegment(ctx, meta.NewSegmentInfo(seg)))
	}
	put(2, 12, datapb.SegmentLevel_L1, "", 10)
	put(4, 14, datapb.SegmentLevel_L1, "", 10)
	put(6, 12, datapb.SegmentLevel_L1, "", 10)
	alloc.EXPECT().AllocN(int64(5)).Return(100, 105, nil).Once()
	alloc.EXPECT().AllocN(int64(5)).Return(110, 115, nil).Once()
	done, err := s.compactMixedSourceSegments(ctx, task)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, queue.jobs, 2)
	require.Equal(t, []int64{2, 6}, queue.jobs[0].InputSegments)
	require.Equal(t, datapb.CompactionType_HashSplitCompaction, queue.jobs[0].Type)
	require.EqualValues(t, 12, queue.jobs[0].PartitionID)
	require.Equal(t, []int64{4}, queue.jobs[1].InputSegments)
	require.EqualValues(t, 14, queue.jobs[1].PartitionID)

	// Mark all segments pure and transition into Draining with SwitchTimeTick = 20.
	for _, id := range []int64{2, 4, 6} {
		seg := s.meta.GetSegment(ctx, id).Clone()
		seg.SplitTargetVchannel = task.TargetVchannels[0]
		require.NoError(t, s.meta.Catalog.Update(ctx, metastore.UpdateSegment(seg.SegmentInfo)))
		s.meta.Segments.PublishSegments([]*meta.SegmentInfo{seg})
	}
	task.State = datapb.ShardSplitTaskState_ShardSplitDraining
	task.SwitchTimeTick = 20
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))

	// Not ready until VChannelBase CheckpointTimeTick and TransformMaterializedTimeTick reach SwitchTimeTick.
	done, err = s.drainSplitSource(ctx, task)
	require.NoError(t, err)
	require.False(t, done)

	wal := s.meta.StreamingNodeCatalog.(*splitTestWAL).base
	wal.Split = &streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, SwitchTimeTick: 20}
	wal.CheckpointTimeTick = 20
	done, err = s.drainSplitSource(ctx, task)
	require.NoError(t, err)
	require.False(t, done) // TransformMaterializedTimeTick still 12
	wal.TransformMaterializedTimeTick = 20

	// Target-only import does NOT block drainSplitSource, while source import DOES.
	require.NoError(t, s.importMeta.AddJob(ctx, bulkimport.NewJob(&datapb.ImportJob{JobID: 41, CollectionID: 31, Vchannels: []string{task.TargetVchannels[0]}, State: internalpb.ImportJobState_Uncommitted})))
	require.False(t, s.hasSourceSplitImports(ctx, task))
	require.True(t, s.hasSplitImports(ctx, task))
	require.NoError(t, s.importMeta.RemoveJob(ctx, 41))

	require.NoError(t, s.importMeta.AddJob(ctx, bulkimport.NewJob(&datapb.ImportJob{JobID: 42, CollectionID: 31, Vchannels: []string{src}, State: internalpb.ImportJobState_Uncommitted})))
	done, err = s.drainSplitSource(ctx, task)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, queue.jobs, 2)
	require.NoError(t, s.importMeta.RemoveJob(ctx, 42))

	// With live L0 on S, drainSplitSource enqueues a Level0DeleteCompaction with SplitSwitchTimeTick = 20.
	alloc.EXPECT().AllocN(int64(1)).Return(200, 201, nil).Once()
	put(11, 12, datapb.SegmentLevel_L0, task.TargetVchannels[0], 10)
	done, err = s.drainSplitSource(ctx, task)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, queue.jobs, 3)
	require.Equal(t, []int64{11}, queue.jobs[2].InputSegments)
	require.Equal(t, task.TargetVchannels[0], queue.jobs[2].SplitTargetVchannel)
	require.EqualValues(t, 20, queue.jobs[2].SplitSwitchTimeTick)

	// Once live L0 is gone and TransformMaterializedTimeTick >= 20, drainSplitSource
	// returns true without dispatching an empty L0 job or redundantly rewriting segments
	// before FinishShardSplitDrain!
	s.meta.Segments.DropSegment(11)
	done, err = s.drainSplitSource(ctx, task)
	require.NoError(t, err)
	require.True(t, done)
	require.Len(t, queue.jobs, 3, "must not dispatch empty DataNode L0 job when len(l0)==0")
	for _, id := range []int64{2, 4, 6} {
		require.EqualValues(t, 10, s.meta.GetSegment(ctx, id).GetTransformStartAfterTimetick())
	}
	drained, err := s.meta.TryFinishShardSplitDrain(ctx, task)
	require.NoError(t, err)
	require.True(t, drained)
	for _, id := range []int64{2, 4, 6} {
		require.EqualValues(t, 20, s.meta.GetSegment(ctx, id).GetTransformStartAfterTimetick())
	}

	// DropCollection preempts cleanly.
	require.NoError(t, s.CheckShardSplitOperation(ctx, 31, "DropCollection"))
	require.NoError(t, s.BeginDroppedShardSplit(ctx, 31))
	active, err := s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.True(t, active.CollectionDropping)
	require.NoError(t, s.CompleteDroppedShardSplit(ctx, 31))
	active, err = s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.Nil(t, active)
}

func TestHotShardIgnoresZeroThresholds(t *testing.T) {
	ctx := t.Context()
	s, _, _, _ := splitFixture(t)
	coll := &metacache.CollectionInfo{
		ID:            99,
		VChannelNames: []string{"p0_99v0"},
		ShardInfos:    []*etcdpb.CollectionShardInfo{{State: etcdpb.ShardState_ShardNormal}},
	}
	origRows := Params.DataCoordCfg.ShardSplitMaxShardRows.SwapTempValue("0")
	origSize := Params.DataCoordCfg.ShardSplitMaxShardSize.SwapTempValue("0")
	t.Cleanup(func() {
		Params.DataCoordCfg.ShardSplitMaxShardRows.SwapTempValue(origRows)
		Params.DataCoordCfg.ShardSplitMaxShardSize.SwapTempValue(origSize)
	})
	// Empty shard must never trigger when both thresholds are 0.
	require.Empty(t, s.hotShard(ctx, coll))

	require.NoError(t, s.meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 500, CollectionID: 99, InsertChannel: "p0_99v0",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		NumOfRows: 100,
		Binlogs:   []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 1, MemorySize: 2048}}}},
	})))
	require.Empty(t, s.hotShard(ctx, coll))

	// Enabling only byte threshold triggers only when bytes >= maxSize.
	Params.DataCoordCfg.ShardSplitMaxShardSize.SwapTempValue("4096")
	require.Empty(t, s.hotShard(ctx, coll))
	Params.DataCoordCfg.ShardSplitMaxShardSize.SwapTempValue("2048")
	require.Equal(t, "p0_99v0", s.hotShard(ctx, coll))

	// Enabling only row threshold triggers only when rows >= maxRows.
	Params.DataCoordCfg.ShardSplitMaxShardSize.SwapTempValue("0")
	Params.DataCoordCfg.ShardSplitMaxShardRows.SwapTempValue("101")
	require.Empty(t, s.hotShard(ctx, coll))
	Params.DataCoordCfg.ShardSplitMaxShardRows.SwapTempValue("100")
	require.Equal(t, "p0_99v0", s.hotShard(ctx, coll))
}

func TestSplitWALAppendCooldownSuppressesReappendChurn(t *testing.T) {
	ctx := t.Context()
	s, task, _, _ := splitFixture(t)
	origCooldown := splitWALAppendCooldownInterval
	splitWALAppendCooldownInterval = time.Minute
	t.Cleanup(func() { splitWALAppendCooldownInterval = origCooldown })

	var rawAppends int
	walMock := &splitMockWAL{rawAppend: func(context.Context, message.MutableMessage) (*streamtypes.AppendResult, error) {
		rawAppends++
		return &streamtypes.AppendResult{TimeTick: 50}, nil
	}}
	walPatch := mockey.Mock(streaming.WAL).To(func() streaming.WALAccesser { return walMock }).Build()
	defer walPatch.UnPatch()

	// Exercise retireSplitSource cooldown: first call appends once, repeated
	// 250ms ticks poll GetVChannelBase without re-appending until ShardRetired.
	retireTask := proto.CloneOf(task)
	retireTask.State = datapb.ShardSplitTaskState_ShardSplitRetiringSource
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, retireTask))
	var published bool
	s.SetSplitRetirePublisher(func(context.Context, *datapb.ShardSplitTaskInfo) error {
		published = true
		return nil
	})
	require.NoError(t, s.retireSplitSource(ctx, retireTask))
	require.Equal(t, 1, rawAppends)
	require.NoError(t, s.retireSplitSource(ctx, retireTask))
	require.NoError(t, s.retireSplitSource(ctx, retireTask))
	require.Equal(t, 1, rawAppends, "cooldown must suppress repeated RetireSplitSource appends")

	walBase := s.meta.StreamingNodeCatalog.(*splitTestWAL).base
	walBase.State = streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED
	walBase.Split = &streamingpb.VChannelSplitState{SplitTaskId: retireTask.TaskId}
	require.NoError(t, s.retireSplitSource(ctx, retireTask))
	require.True(t, published)
	require.Equal(t, 1, rawAppends)
}

type splitMockWAL struct {
	streaming.WALAccesser
	rawAppend func(context.Context, message.MutableMessage) (*streamtypes.AppendResult, error)
}

func (w *splitMockWAL) RawAppend(ctx context.Context, msg message.MutableMessage, _ ...streaming.AppendOption) (*streamtypes.AppendResult, error) {
	return w.rawAppend(ctx, msg)
}

func TestShardSplitGatesHooksSessionsPKIndexAndDrainingFlush(t *testing.T) {
	ctx := t.Context()
	s, task, views, _ := splitFixture(t)
	c := s.meta.GetCollection(task.CollectionId)
	splitConfig(t, &Params.DataCoordCfg.EnableCompaction, "true")

	// 1. flushChannels must include ShardFenced (Draining) and exclude Preparing targets & Retired sources.
	collFlush := &meta.CollectionInfo{
		ID:            77,
		VChannelNames: []string{"s_prep", "s_fenced", "s_retired", "t_prep", "t_normal"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardFenced},
			{State: etcdpb.ShardState_ShardRetired},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing},
			{State: etcdpb.ShardState_ShardNormal},
		},
	}
	require.Equal(t, []string{"s_prep", "s_fenced", "t_normal"}, flushChannels(collFlush))

	// 2. Standalone nil-hook guard prevents SplitShard when L5 hooks are absent.
	s.SetSplitRetirePublisher(nil)
	_, err := s.SplitShard(ctx, c.ID, task.SourceVchannel)
	require.ErrorContains(t, err, "hooks are not initialized")
	s.SetSplitRetirePublisher(func(context.Context, *datapb.ShardSplitTaskInfo) error { return nil })
	s.SetSplitQueryViews(nil)
	_, err = s.SplitShard(ctx, c.ID, task.SourceVchannel)
	require.ErrorContains(t, err, "hooks are not initialized")
	s.SetSplitQueryViews(views)

	// Setup primary role, DDL lock, and vchannel allocation for admission gate checks.
	roleRPC := mockey.Mock(ddl.GetReplicationRole).To(func(context.Context) (replicateutil.Role, bool, error) {
		return replicateutil.RolePrimary, false, nil
	}).Build()
	defer roleRPC.UnPatch()
	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(&noopBroadcastAPI{}, nil).Build()
	defer lock.UnPatch()
	nodes := mockey.Mock((*snmanager.StreamingNodeManager).AllocVirtualChannels).Return(task.TargetVchannels, nil).Build()
	defer nodes.UnPatch()

	// 3. Session capability gate rejects mixed-version cluster sessions.
	sess := sessionutil.NewMockSession(t)
	s.session = sess
	capableMap := map[string]*sessionutil.Session{
		"1": {SessionRaw: sessionutil.SessionRaw{ServerID: 1, ShardSplitCapable: true}},
		"2": {SessionRaw: sessionutil.SessionRaw{ServerID: 2, Stopping: true, ShardSplitCapable: false}},
	}
	legacyQN := map[string]*sessionutil.Session{
		"3": {SessionRaw: sessionutil.SessionRaw{ServerID: 3, ShardSplitCapable: false}},
	}
	sess.EXPECT().GetSessions(mock.Anything, typeutil.ProxyRole).Return(capableMap, int64(1), nil)
	sess.EXPECT().GetSessions(mock.Anything, typeutil.StreamingNodeRole).Return(capableMap, int64(1), nil)
	sess.EXPECT().GetSessions(mock.Anything, typeutil.DataNodeRole).Return(capableMap, int64(1), nil)
	sess.EXPECT().GetSessions(mock.Anything, typeutil.QueryNodeRole).Return(legacyQN, int64(1), nil).Once()
	_, err = s.SplitShard(ctx, c.ID, task.SourceVchannel)
	require.ErrorContains(t, err, "does not advertise shard split capability")

	sess.EXPECT().GetSessions(mock.Anything, typeutil.QueryNodeRole).Return(capableMap, int64(1), nil)

	// 4. Per-collection PKIndex bidirectional mutual exclusion:
	// (a) Enabling streaming.pkindex.enabled alone does NOT exclude collections without a KV primary key index.
	splitConfig(t, &Params.StreamingCfg.PKIndexEnabled, "true")
	require.True(t, splitCollectionEligible(c))
	hasPK, err := s.collectionHasPKIndex(ctx, c.ID)
	require.NoError(t, err)
	require.False(t, hasPK)

	// (b) A live KV primary key index in indexMeta blocks SplitShard until dropped.
	pkIdx := &model.Index{
		CollectionID: c.ID,
		FieldID:      c.Schema.Fields[0].FieldID,
		IndexID:      801,
		IndexName:    "pk_kv",
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	}
	require.NoError(t, s.indexMeta.CreateIndex(ctx, pkIdx))
	_, err = s.SplitShard(ctx, c.ID, task.SourceVchannel)
	require.ErrorContains(t, err, "primary key index")
	require.NoError(t, s.indexMeta.MarkIndexAsDeleted(ctx, c.ID, []int64{pkIdx.IndexID}))

	// (c) Residual pkindex-meta/manifest/<collID>/ keys in MetaKv also block SplitShard.
	cat := s.meta.Catalog.(*dckv.Catalog)
	manifestKey := pkindexmanifest.PointerKey(c.ID, pkIdx.IndexID, task.SourceVchannel)
	require.NoError(t, cat.MetaKv.Save(ctx, manifestKey, "ptr"))
	_, err = s.SplitShard(ctx, c.ID, task.SourceVchannel)
	require.ErrorContains(t, err, "primary key index")
	require.NoError(t, cat.MetaKv.Remove(ctx, manifestKey))

	// (d) Reverse direction: CreateIndex(KV) rejects collections that have split (ShardModulus > 0)
	// or currently have an active shard split task.
	splitColl := *c
	splitColl.ShardModulus = 2
	pkCreateReq := &indexpb.CreateIndexRequest{
		CollectionID: c.ID,
		FieldID:      c.Schema.Fields[0].FieldID,
		IndexName:    "pk_kv_after_split",
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	}
	require.ErrorContains(t, s.checkPKIndexCreateRequest(&splitColl, pkCreateReq), "after shard split")

	s.allocator.(*allocator.MockAllocator).EXPECT().AllocN(int64(1)).Return(task.TaskId, task.TaskId+1, nil).Once()
	admitted, err := s.SplitShard(ctx, c.ID, task.SourceVchannel)
	require.NoError(t, err)
	require.Equal(t, task.TaskId, admitted.GetTaskId())
	require.ErrorContains(t, s.checkPKIndexCreatePreconditions(ctx, pkCreateReq), "while shard split is active")
}
