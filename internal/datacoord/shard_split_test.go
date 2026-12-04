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
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	cp "github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	ct "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datanode/compactor"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	dckv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	streamtypes "github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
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
	return dckv.NewCatalog(kv, "", root)
}

func splitFixture(t *testing.T) (*Server, *datapb.ShardSplitTaskInfo, *splitTestViews, *splitTestQueue) {
	t.Helper()
	ctx := t.Context()
	c := &meta.CollectionInfo{ID: 31, Schema: readinessVectorSchema(), Partitions: []int64{12}, VChannelNames: []string{"p0_31v0", "p1_31v1"}, PChannelNames: []string{"p0", "p1"}}
	task, err := newSplitTask(9, 31, c.VChannelNames[0], []string{"p2_31v2", "p3_31v3"}, splitBaseImage(c))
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
	server.SetSplitQueryViews(views)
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
	base := splitBaseImage(c)
	first, err := nextSplitChannelIndex(base)
	require.NoError(t, err)
	require.EqualValues(t, 9, first)
	task, err := newSplitTask(10, 1, "q_1v4", []string{"r_1v9", "s_1v10"}, base)
	require.NoError(t, err)
	for _, state := range []datapb.ShardSplitTaskState{datapb.ShardSplitTaskState_ShardSplitPreparing, datapb.ShardSplitTaskState_ShardSplitActivating, datapb.ShardSplitTaskState_ShardSplitAborting} {
		im, err := splitRoutingImage(task, state)
		require.NoError(t, err)
		require.EqualValues(t, 11, im.GetNextVchannelIndex())
		require.True(t, proto.Equal(base, splitBaseImage(c)))
		rt, err := routing.Compile(im.VirtualChannelNames, im.ShardInfos, im.ShardModulus)
		require.NoError(t, err)
		if state != datapb.ShardSplitTaskState_ShardSplitAborting {
			require.Len(t, im.ShardInfos, 4)
			require.EqualValues(t, 777, im.ShardInfos[0].GetLastTruncateTimeTick())
			require.EqualValues(t, 333, im.ShardInfos[1].GetLastTruncateTimeTick())
			require.EqualValues(t, 777, im.ShardInfos[2].GetLastTruncateTimeTick())
			require.EqualValues(t, 777, im.ShardInfos[3].GetLastTruncateTimeTick())
		}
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
				require.Equal(t, c.VChannelNames, im.PublishedShardTopology.ReadVchannels)
			case datapb.ShardSplitTaskState_ShardSplitActivating:
				require.False(t, to.Preparing())
				require.Contains(t, task.TargetVchannels, to.LogicalVChannel)
				require.Equal(t, []string{"r_1v9", "s_1v10", "p_1v8"}, im.PublishedShardTopology.ReadVchannels)
			case datapb.ShardSplitTaskState_ShardSplitAborting:
				require.Equal(t, "q_1v4", to.LogicalVChannel)
				require.Len(t, im.VirtualChannelNames, 2)
			}
		}
	}
	_, err = newSplitTask(10, 1, "q_1v4", []string{"r_1v9", "r_1v10"}, base)
	require.Error(t, err)
	_, err = newSplitTask(10, 1, "missing", []string{"r_1v9", "s_1v10"}, base)
	require.Error(t, err)
	_, err = nextSplitChannelIndex(&etcdpb.SplitRoutingImage{VirtualChannelNames: []string{"bad"}})
	require.Error(t, err)
	_, err = nextSplitChannelIndex(&etcdpb.SplitRoutingImage{NextVchannelIndex: ^uint32(0)})
	require.Error(t, err)
}

func TestShardSplitReplicaPrepareAndRollback(t *testing.T) {
	topology := mockey.Mock(ddl.GetReplicationTopology).Return(nil, uint64(8), nil).Build()
	defer topology.UnPatch()
	s, task, views, _ := splitFixture(t)
	ctx := t.Context()
	image, err := splitRoutingImage(task, datapb.ShardSplitTaskState_ShardSplitPreparing)
	require.NoError(t, err)
	src := task.GetSourceVchannel()
	targets := task.GetTargetVchannels()
	makePrepare := func() message.BroadcastMutableMessage {
		return message.NewPrepareSplitMessageBuilderV2().WithHeader(&message.PrepareSplitMessageHeader{CollectionId: 31, SplitTaskId: 9, SourceVchannel: src, TargetVchannels: targets}).WithBody(&message.PrepareSplitMessageBody{BaseRoutingImage: task.BaseRoutingImage, RoutingPostImage: image, ReplicateTopologyVersion: 444}).WithBroadcast(append([]string{src}, targets...)).MustBuildBroadcast()
	}
	prepare := message.MustAsBroadcastPrepareSplitMessageV2(makePrepare())
	require.NoError(t, s.ObserveShardSplitAck(ctx, prepare, 15))
	require.NoError(t, s.ObserveShardSplitAck(ctx, prepare, 16))
	active, err := s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.EqualValues(t, 15, active.GetPrepareTimeTick())
	require.EqualValues(t, 444, active.GetReplicateTopologyVersion())
	require.EqualValues(t, 8, active.GetLocalReplicationRevision())
	require.NotNil(t, active.GetSourceDataviewVersion())
	require.NoError(t, s.stepShardSplit(ctx, active, false, true)) // no mixed rows
	active, err = s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPrewarming, active.State)
	require.NoError(t, s.stepShardSplit(ctx, active, false, true)) // unloaded collection
	active, err = s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitSyncingSecondary, active.State)
	require.Nil(t, active.TargetDataviewVersion)
	n, ready, err := s.LocalShardSplitPrecondition(ctx, active)
	require.NoError(t, err)
	require.True(t, ready)
	require.Zero(t, n)
	require.NoError(t, s.CheckShardSplitOperation(ctx, 31, "Import"))
	require.NoError(t, s.CheckShardSplitOperation(ctx, 31, "CreatePartition"))
	require.Error(t, s.CheckShardSplitOperation(ctx, 31, "AlterCollection"))
	require.Error(t, s.CheckSplitActivation(ctx, 31, 9))
	rollback, err := splitRoutingImage(task, datapb.ShardSplitTaskState_ShardSplitAborting)
	require.NoError(t, err)
	abort := message.NewAbortSplitMessageBuilderV2().WithHeader(&message.AbortSplitMessageHeader{CollectionId: 31, SplitTaskId: 9, SourceVchannel: src, TargetVchannels: targets}).WithBody(&message.AbortSplitMessageBody{RoutingRollbackImage: rollback}).WithBroadcast(append([]string{src}, targets...)).MustBuildBroadcast()
	require.NoError(t, s.ObserveShardSplitAck(ctx, message.MustAsBroadcastAbortSplitMessageV2(abort), 17))
	require.ElementsMatch(t, targets, views.released)
	active, err = s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.Nil(t, active)
	require.NoError(t, s.ObserveShardSplitAck(ctx, prepare, 18))
	active, err = s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.Nil(t, active)
}

func TestShardSplitPlannerAndFencedDeleteCertificate(t *testing.T) {
	s, task, _, queue := splitFixture(t)
	ctx := t.Context()
	src := task.SourceVchannel
	alloc := s.allocator.(*allocator.MockAllocator)
	put := func(id, part int64, level datapb.SegmentLevel, tag string, ts uint64) {
		s.meta.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: 31, PartitionID: part, InsertChannel: src, State: commonpb.SegmentState_Flushed, Level: level, SplitTargetVchannel: tag, NumOfRows: 10, TransformStartAfterTimetick: ts}))
	}
	put(2, 12, datapb.SegmentLevel_L1, "", 10)
	put(4, 14, datapb.SegmentLevel_L1, "", 10)
	put(6, 12, datapb.SegmentLevel_L1, "", 10)
	alloc.EXPECT().AllocN(int64(5)).Return(100, 105, nil).Once()
	done, err := s.rewriteSplitSource(ctx, task)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, queue.jobs, 1)
	require.Equal(t, []int64{2, 6}, queue.jobs[0].InputSegments)
	require.Equal(t, datapb.CompactionType_HashSplitCompaction, queue.jobs[0].Type)
	require.EqualValues(t, 12, queue.jobs[0].PartitionID)
	for _, id := range []int64{2, 4, 6} {
		put(id, 12, datapb.SegmentLevel_L1, task.TargetVchannels[0], 10)
	}
	task.State = datapb.ShardSplitTaskState_ShardSplitFencing
	task.FenceTimeTick = 20
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	require.Error(t, s.CheckShardSplitOperation(ctx, 31, "Import"))
	require.Error(t, s.AbortSplitShard(ctx, 31))
	done, err = s.bakeSplitDeletes(ctx, task)
	require.NoError(t, err)
	require.False(t, done)
	require.NoError(t, s.meta.UpdateChannelCheckpoint(ctx, src, &msgpb.MsgPosition{ChannelName: src, Timestamp: 20, MsgID: []byte{1}}))
	done, err = s.bakeSplitDeletes(ctx, task)
	require.NoError(t, err)
	require.False(t, done) // W still 12
	wal := s.meta.StreamingNodeCatalog.(*splitTestWAL).base
	wal.Split = &streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, FenceTimeTick: 20}
	wal.TransformMaterializedTimeTick = 20
	require.NoError(t, s.importMeta.AddJob(ctx, &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 42, CollectionID: 31, Vchannels: []string{src}, State: internalpb.ImportJobState_Uncommitted}, Tr: timerecord.NewTimeRecorder("split")}))
	done, err = s.bakeSplitDeletes(ctx, task)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, queue.jobs, 1)
	require.NoError(t, s.importMeta.RemoveJob(ctx, 42))
	alloc.EXPECT().AllocN(int64(1)).Return(200, 201, nil).Twice()
	put(11, 12, datapb.SegmentLevel_L0, task.TargetVchannels[0], 10)
	done, err = s.bakeSplitDeletes(ctx, task)
	require.NoError(t, err)
	require.False(t, done)
	require.Equal(t, []int64{11}, queue.jobs[1].InputSegments)
	require.Equal(t, task.TargetVchannels[0], queue.jobs[1].SplitTargetVchannel)
	s.meta.Segments.DropSegment(11)
	done, err = s.bakeSplitDeletes(ctx, task)
	require.NoError(t, err)
	require.False(t, done)
	require.Empty(t, queue.jobs[2].InputSegments)
	require.EqualValues(t, 20, queue.jobs[2].SplitFenceTimeTick)
	// Execute the ordinary DataNode L0 compactor over the empty remainder.
	// Only IDs explicitly acknowledged by its Bloom pass receive the fence.
	alloc.EXPECT().AllocN(Params.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.GetAsInt64()).Return(700, 800, nil).Once()
	certificate := ct.NewL0CompactionTask(queue.jobs[2], s.allocator, s.meta, s.compactionTaskMeta)
	plan, err := certificate.BuildCompactionRequest()
	require.NoError(t, err)
	params, err := cp.ParseParamsFromJSON(plan.GetJsonParams())
	require.NoError(t, err)
	cm := storage.NewLocalChunkManager()
	worker := compactor.NewLevelZeroCompactionTask(ctx, io.NewBinlogIO(cm), cm, plan, params)
	result, err := worker.Compact()
	require.NoError(t, err)
	require.Len(t, result.GetSegments(), 3)
	for _, out := range result.GetSegments() {
		require.Empty(t, out.GetDeltalogs())
	}
	require.NoError(t, certificate.SaveSegmentMeta(result.GetSegments()))
	for _, id := range []int64{2, 4, 6} {
		require.EqualValues(t, 20, s.meta.GetSegment(ctx, id).GetTransformStartAfterTimetick())
	}
	done, err = s.bakeSplitDeletes(ctx, task)
	require.NoError(t, err)
	require.True(t, done)
	require.NoError(t, s.CheckShardSplitOperation(ctx, 31, "DropCollection"))
	require.NoError(t, s.BeginDroppedShardSplit(ctx, 31))
	active, err := s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.True(t, active.CollectionDropping)
	require.NoError(t, s.CompleteDroppedShardSplit(ctx, 31, nil))
	active, err = s.meta.ActiveShardSplit(ctx, 31)
	require.NoError(t, err)
	require.Nil(t, active)
}

func TestShardSplitRestartFromLocalFenceAndActivate(t *testing.T) {
	s, task, views, _ := splitFixture(t)
	ctx := t.Context()
	task.State = datapb.ShardSplitTaskState_ShardSplitPrewarming
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	current := func() *datapb.ShardSplitTaskInfo {
		t.Helper()
		v, err := s.meta.ActiveShardSplit(ctx, 31)
		require.NoError(t, err)
		return v
	}
	views.loaded = true
	require.NoError(t, s.stepShardSplit(ctx, current(), false, true))
	require.NotNil(t, current().TargetDataviewVersion)
	require.NoError(t, s.stepShardSplit(ctx, current(), false, true))
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPrewarming, current().State)
	views.ready = true
	require.NoError(t, s.stepShardSplit(ctx, current(), false, true))
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitSyncingSecondary, current().State)
	wal := s.meta.StreamingNodeCatalog.(*splitTestWAL)
	wal.base.Split = &streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, State: etcdpb.ShardState_ShardFenced, FenceTimeTick: 10}
	require.NoError(t, s.stepShardSplit(ctx, current(), false, true)) // secondary learns the local fence from durable WAL
	require.EqualValues(t, 10, current().FenceTimeTick)
	require.NoError(t, s.meta.UpdateChannelCheckpoint(ctx, task.SourceVchannel, &msgpb.MsgPosition{ChannelName: task.SourceVchannel, Timestamp: 10, MsgID: []byte{1}}))
	require.NoError(t, s.stepShardSplit(ctx, current(), false, true))
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitActivating, current().State)
	views.ready = false
	require.Error(t, s.CheckSplitActivation(ctx, 31, 9))
	views.ready = true
	require.NoError(t, s.CheckSplitActivation(ctx, 31, 9))
	image, err := splitRoutingImage(task, datapb.ShardSplitTaskState_ShardSplitActivating)
	require.NoError(t, err)
	act := message.NewActivateSplitMessageBuilderV2().WithHeader(&message.ActivateSplitMessageHeader{CollectionId: 31, SplitTaskId: 9, SourceVchannel: task.SourceVchannel, TargetVchannels: task.TargetVchannels, FenceTimeTick: 10}).WithBody(&message.ActivateSplitMessageBody{RoutingPostImage: image}).WithBroadcast(append([]string{task.SourceVchannel}, task.TargetVchannels...)).MustBuildBroadcast()
	ack := message.MustAsBroadcastActivateSplitMessageV2(act)
	require.Error(t, s.ObserveShardSplitAck(ctx, ack, 10))
	require.NoError(t, s.ObserveShardSplitAck(ctx, ack, 11))
	require.NoError(t, s.ObserveShardSplitAck(ctx, ack, 11))
	require.EqualValues(t, 11, current().ActivateTimeTick)
	require.NoError(t, s.stepShardSplit(ctx, current(), false, true))
	require.Equal(t, []string{task.SourceVchannel}, views.released)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitRetiringSource, current().State)
	require.NoError(t, s.meta.RecoverShardSplits(ctx))
	wal.base.Split.State = etcdpb.ShardState_ShardRetired
	published := false
	s.SetSplitRetirePublisher(func(_ context.Context, job *datapb.ShardSplitTaskInfo) error {
		require.EqualValues(t, 9, job.TaskId)
		published = true
		return nil
	})
	require.NoError(t, s.stepShardSplit(ctx, current(), false, true))
	require.True(t, published)
	require.Nil(t, current())
	require.NoError(t, s.CheckSplitActivation(ctx, 31, 9))
	require.Error(t, s.CheckSplitActivation(ctx, 31, 11))
}

type recoveryProbe struct {
	source string
	tick   uint64
	calls  int
}

func (p *recoveryProbe) Close() {}
func (p *recoveryProbe) Broadcast(ctx context.Context, msg message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error) {
	p.calls++
	if msg.MessageType() != message.MessageTypeManualFlush || !msg.IsUnreplicable() || msg.BroadcastHeader().AckMode != message.BroadcastAckModeSyncUp {
		return nil, merr.WrapErrDataIntegrityMsg("invalid local recovery probe")
	}
	return &streamtypes.BroadcastAppendResult{AppendResults: map[string]*streamtypes.AppendResult{p.source: {TimeTick: p.tick}}}, nil
}

func TestShardSplitAmbiguousFenceTopologyChange(t *testing.T) {
	for _, tc := range []struct {
		name           string
		issued, landed bool
	}{{"unissued", false, false}, {"issued-but-not-in-WAL", true, false}, {"fence-in-WAL-after-reply-lost", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			s, task, _, _ := splitFixture(t)
			ctx := t.Context()
			task.State = datapb.ShardSplitTaskState_ShardSplitFencing
			if tc.issued {
				task.FenceAttempt = datapb.ShardSplitFenceAttempt_ShardSplitFenceIssued
			}
			require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
			probe := &recoveryProbe{source: task.SourceVchannel, tick: 50}
			current := func() *datapb.ShardSplitTaskInfo {
				t.Helper()
				v, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
				require.NoError(t, err)
				return v
			}
			require.NoError(t, s.reconcileSplitFence(ctx, task, probe))
			if !tc.issued {
				require.Equal(t, datapb.ShardSplitTaskState_ShardSplitAborting, current().State)
				require.Zero(t, probe.calls)
				return
			}
			require.Equal(t, datapb.ShardSplitFenceAttempt_ShardSplitFenceReconciling, current().FenceAttempt)
			require.NoError(t, s.reconcileSplitFence(ctx, current(), probe))
			require.Equal(t, 1, probe.calls)
			base := s.meta.StreamingNodeCatalog.(*splitTestWAL).base
			base.Split = &streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, State: etcdpb.ShardState_ShardPreparingSplit}
			base.TransformMaterializedTimeTick = 49
			require.NoError(t, s.meta.RecoverShardSplits(ctx))
			require.NoError(t, s.reconcileSplitFence(ctx, current(), probe))
			require.Equal(t, datapb.ShardSplitTaskState_ShardSplitFencing, current().State)
			if tc.landed {
				base.Split.FenceTimeTick = 47
				base.Split.State = etcdpb.ShardState_ShardFenced
			}
			base.TransformMaterializedTimeTick = 50
			require.NoError(t, s.reconcileSplitFence(ctx, current(), probe))
			if tc.landed {
				require.EqualValues(t, 47, current().FenceTimeTick)
				require.Equal(t, datapb.ShardSplitTaskState_ShardSplitFencing, current().State)
			} else {
				require.Equal(t, datapb.ShardSplitTaskState_ShardSplitAborting, current().State)
			}
		})
	}
}

func TestShardSplitAbortPrepareRegistration(t *testing.T) {
	for _, admitted := range []bool{false, true} {
		s, task, _, _ := splitFixture(t)
		ctx := t.Context()
		s.ddl = &ddl.Callbacks{Deps: ddl.Deps{Meta: s.meta}}
		task.State = datapb.ShardSplitTaskState_ShardSplitPreparing
		require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
		guard := &recoveryProbe{}
		lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).To(func(_ *ddl.Callbacks, _ context.Context, collection int64) (broadcaster.BroadcastAPI, error) {
			require.Equal(t, task.CollectionId, collection)
			if admitted {
				require.NoError(t, s.saveSplitState(ctx, task, datapb.ShardSplitTaskState_ShardSplitPreSplitCompacting))
			}
			return guard, nil
		}).Build()
		func() {
			defer lock.UnPatch()
			require.NoError(t, s.AbortSplitShard(ctx, task.CollectionId))
		}()
		require.Zero(t, guard.calls)
		current, err := s.meta.ActiveShardSplit(ctx, task.CollectionId)
		require.NoError(t, err)
		if admitted {
			require.Equal(t, datapb.ShardSplitTaskState_ShardSplitAborting, current.State)
		} else {
			require.Nil(t, current)
		}
	}
}

func TestShardSplitCertifiedCheckpointOnIdleSource(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	ctx := t.Context()
	s.ctx = ctx
	s.UpdateStateCode(commonpb.StateCode_Healthy)
	localNode := mockey.Mock((*snmanager.StreamingNodeManager).GetLatestWALLocated).Return(int64(7), nil).Build()
	defer localNode.UnPatch()
	src := task.SourceVchannel
	manager := dataview.NewManager(s.meta.Catalog.(*dckv.Catalog), nil, dataview.WithPendingTransformProjector(func(ctx context.Context, view *viewpb.DataViewOfCollection) (map[string]uint64, error) {
		return pendingTransformBounds(ctx, s.meta, s.importMeta, view)
	}))
	s.meta.DataViewManager = manager
	s.dataViewManager = manager
	_, err := manager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: task.CollectionId, VChannels: []string{src}, TransformStarts: map[string]uint64{src: 10}})
	require.NoError(t, err)
	readSource := func() *viewpb.DataViewOfShard {
		ref, err := manager.Latest(ctx, task.CollectionId)
		require.NoError(t, err)
		defer ref.Deref()
		return proto.CloneOf(ref.DataView().GetShards()[0])
	}
	task.State = datapb.ShardSplitTaskState_ShardSplitFencing
	task.FenceTimeTick = 20
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	wal := s.meta.StreamingNodeCatalog.(*splitTestWAL).base
	wal.Split = &streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, FenceTimeTick: 20}
	wal.TransformMaterializedTimeTick = 20
	req := &datapb.UpdateChannelCheckpointRequest{Base: &commonpb.MsgBase{SourceID: 7}, VChannel: src, Position: &msgpb.MsgPosition{ChannelName: src, Timestamp: 20, MsgID: []byte{8}}}
	report := func() error {
		status, err := s.UpdateChannelCheckpoint(ctx, req)
		return merr.CheckRPCCall(status, err)
	}
	require.NoError(t, report()) // An ordinary checkpoint has no growing publication proof.
	require.EqualValues(t, 10, readSource().GetGrowingTransformStartAfterTimetick())
	require.Error(t, s.meta.AdoptShardSplit(ctx, task))
	req.SplitTaskId = task.TaskId
	req.VChannel = ""
	require.Error(t, report())
	req.VChannel = src
	req.Base.SourceID = 8
	require.Error(t, report())
	req.Base.SourceID = 7
	req.Position.Timestamp = 21
	require.Error(t, report())
	req.Position.Timestamp = 20
	require.NoError(t, s.importMeta.AddJob(ctx, &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 42, CollectionID: task.CollectionId, Vchannels: []string{src}, State: internalpb.ImportJobState_Uncommitted}, Tr: timerecord.NewTimeRecorder("split")}))
	require.Error(t, report())
	require.EqualValues(t, 10, readSource().GetGrowingTransformStartAfterTimetick())
	require.NoError(t, s.importMeta.UpdateJob(ctx, 42, bulkimport.UpdateJobState(internalpb.ImportJobState_Completed)))
	require.NoError(t, report())
	require.EqualValues(t, 20, readSource().GetGrowingTransformStartAfterTimetick())
	require.EqualValues(t, 20, readSource().GetCompactedTransformStartAfterTimetick())
	require.NoError(t, report())
	require.NoError(t, s.meta.AdoptShardSplit(ctx, task))
	require.NoError(t, report()) // A replay after adoption never recreates the source.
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
	require.Equal(t, 1, rawAppends, "cooldown must suppress repeated RetireSplitShard appends")

	walBase := s.meta.StreamingNodeCatalog.(*splitTestWAL).base
	walBase.Split = &streamingpb.VChannelSplitState{SplitTaskId: retireTask.TaskId, State: etcdpb.ShardState_ShardRetired}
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
