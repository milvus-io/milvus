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
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	streamtypes "github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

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

type schedulerPeers struct {
	version      uint64
	topologyErr  error
	reachableErr error
	ready        bool
	checkErr     error
}

func (p *schedulerPeers) ShardSplitTopology(context.Context) (uint64, error) {
	return p.version, p.topologyErr
}

func (p *schedulerPeers) CheckShardSplitPeersReachable(context.Context, uint64) error {
	return p.reachableErr
}

func (p *schedulerPeers) CheckShardSplitSecondaries(context.Context, *datapb.ShardSplitTaskInfo) (bool, error) {
	return p.ready, p.checkErr
}

type splitBroadcastFunc func(context.Context, message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error)

func (f splitBroadcastFunc) Close() {}
func (f splitBroadcastFunc) Broadcast(ctx context.Context, msg message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error) {
	return f(ctx, msg)
}

func TestShardSplitDiscoveryCandidates(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	c := s.meta.GetCollection(task.CollectionId)
	splitConfig(t, &Params.DataCoordCfg.ShardSplitMaxPartitions, "2")
	require.True(t, splitCollectionEligible(c))
	for _, tc := range []struct {
		name   string
		change func(*meta.CollectionInfo)
	}{
		{"dropping collection", func(c *meta.CollectionInfo) { c.State = etcdpb.CollectionState_CollectionDropping }},
		{"partition limit", func(c *meta.CollectionInfo) { c.Partitions = []int64{1, 2, 3} }},
		{"dropping partition", func(c *meta.CollectionInfo) { c.DroppingPartitions = []int64{4} }},
		{"external fields", func(c *meta.CollectionInfo) { c.Schema.Fields[0].ExternalField = "foreign_id" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := *c
			changed.Schema = proto.CloneOf(c.Schema)
			tc.change(&changed)
			require.False(t, splitCollectionEligible(&changed))
		})
	}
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
	image, err := splitRoutingImage(task, datapb.ShardSplitTaskState_ShardSplitActivating)
	require.NoError(t, err)
	activated := *c
	activated.VChannelNames = image.VirtualChannelNames
	activated.ShardInfos = image.ShardInfos
	require.Equal(t, second, s.hotShard(t.Context(), &activated))
}

func TestShardSplitAdmissionFailuresAndReplay(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	ctx := t.Context()
	s.ddl = &ddl.Callbacks{Deps: ddl.Deps{Meta: s.meta}}
	splitConfig(t, &Params.DataCoordCfg.EnableCompaction, "true")
	fail := errors.New("transport unavailable")
	role := replicateutil.RoleSecondary
	var roleErr error
	roleRPC := mockey.Mock(ddl.GetReplicationRole).To(func(context.Context) (replicateutil.Role, bool, error) { return role, true, roleErr }).Build()
	defer roleRPC.UnPatch()
	var lockErr error
	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).To(func(*ddl.Callbacks, context.Context, int64) (broadcaster.BroadcastAPI, error) {
		return &recoveryProbe{}, lockErr
	}).Build()
	defer lock.UnPatch()
	var allocErr error
	targets := task.TargetVchannels
	nodes := mockey.Mock((*snmanager.StreamingNodeManager).AllocVirtualChannels).To(func(_ *snmanager.StreamingNodeManager, _ context.Context, p balancer.AllocVChannelParam) ([]string, error) {
		require.Equal(t, balancer.AllocVChannelParam{CollectionID: task.CollectionId, Num: 2, FirstIndex: 2, ExcludePChannels: []string{"p0", "p1"}}, p)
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
	_, err := s.SplitShard(ctx, 999, source)
	require.Error(t, err)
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
	require.ErrorContains(t, start(), "transport")
	peers := &schedulerPeers{}
	s.SetSplitSecondaries(peers)
	require.ErrorContains(t, start(), "no version")
	peers.topologyErr = fail
	require.ErrorIs(t, start(), fail)
	peers.version, peers.topologyErr = 77, nil
	c := s.meta.GetCollection(task.CollectionId)
	exhausted := *c
	exhausted.NextVChannelIndex = ^uint32(0)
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
	require.EqualValues(t, 77, accepted.ReplicateTopologyVersion)
	require.NotNil(t, accepted.SourceDataviewVersion)
	require.NoError(t, s.meta.RecoverShardSplits(ctx))
	require.True(t, proto.Equal(accepted, activeSplitTask(t, s, c.ID)))
	require.ErrorContains(t, start(), "already splitting")
	require.NoError(t, s.AbortSplitShard(ctx, c.ID))
	require.NoError(t, s.AbortSplitShard(ctx, c.ID))
	require.NoError(t, s.CompleteDroppedShardSplit(ctx, c.ID, nil))
	require.Nil(t, activeSplitTask(t, s, c.ID))
}

func TestShardSplitAutomaticScheduling(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	s.ddl = &ddl.Callbacks{Deps: ddl.Deps{Meta: s.meta}}
	splitConfig(t, &Params.DataCoordCfg.ShardSplitEnable, "false")
	splitConfig(t, &Params.DataCoordCfg.EnableCompaction, "true")
	splitConfig(t, &Params.DataCoordCfg.ShardSplitCheckInterval, "1")
	splitConfig(t, &Params.DataCoordCfg.ShardSplitMaxShardRows, "10")
	s.meta.Segments.SetSegment(50, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 50, CollectionID: task.CollectionId, InsertChannel: task.SourceVchannel, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, TransformStartAfterTimetick: 10, NumOfRows: 10}))
	dropping := &meta.CollectionInfo{ID: 32, Schema: readinessVectorSchema(), State: etcdpb.CollectionState_CollectionDropping, VChannelNames: []string{"p4_32v0"}, PChannelNames: []string{"p4"}}
	s.meta.AddCollection(dropping)
	other, err := newSplitTask(22, dropping.ID, dropping.VChannelNames[0], []string{"p5_32v1", "p6_32v2"}, splitBaseImage(dropping))
	require.NoError(t, err)
	other.CollectionDropping = true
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
	// An unacknowledged Prepare must occupy one worker across several ticks.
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
	var standbyAdmissions atomic.Int32
	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).To(func(*ddl.Callbacks, context.Context, int64) (broadcaster.BroadcastAPI, error) {
		if roleCalls.Load() == 2 {
			standbyAdmissions.Add(1)
		}
		return guard, nil
	}).Build()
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
		prepare := message.MustAsBroadcastPrepareSplitMessageV2(msg)
		require.Equal(t, task.TaskId, prepare.Header().SplitTaskId)
		require.Equal(t, task.SourceVchannel, prepare.Header().SourceVchannel)
		require.Equal(t, task.TargetVchannels, prepare.Header().TargetVchannels)
	case <-time.After(12 * time.Second):
		t.Fatal("automatic detection did not produce a Prepare after transient failures")
	}
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPreparing, activeSplitTask(t, s, task.CollectionId).GetState())
	require.Never(t, func() bool { return broadcasts.Load() > 2 }, 1100*time.Millisecond, 50*time.Millisecond)
	require.Zero(t, standbyAdmissions.Load())
	require.EqualValues(t, 2, placementCalls.Load())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPlanning, activeSplitTask(t, s, dropping.ID).GetState())
}

func TestShardSplitSyncingChecksPeerBeforeFence(t *testing.T) {
	for _, tc := range []struct {
		name                                                    string
		initialVersion, guardedVersion                          uint64
		expired, readiness, transportError, guardedError, abort bool
	}{
		{name: "expired peer", initialVersion: 7, guardedVersion: 7, expired: true, abort: true},
		{name: "topology changed before preflush", initialVersion: 8, guardedVersion: 8, abort: true},
		{name: "peer not caught up", initialVersion: 7, guardedVersion: 7},
		{name: "peer readiness unavailable", initialVersion: 7, guardedVersion: 7, transportError: true},
		{name: "topology changed under fence lock", initialVersion: 7, guardedVersion: 8, readiness: true, abort: true},
		{name: "topology read failed under fence lock", initialVersion: 7, guardedVersion: 7, readiness: true, guardedError: true},
		{name: "peer ready and topology stable", initialVersion: 7, guardedVersion: 7, readiness: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, task, _, _ := splitFixture(t)
			ctx := t.Context()
			task.State = datapb.ShardSplitTaskState_ShardSplitSyncingSecondary
			task.ReplicateTopologyVersion = 7
			task.SecondaryWaitDeadlineUnixMillis = time.Now().Add(time.Hour).UnixMilli()
			if tc.expired {
				task.SecondaryWaitDeadlineUnixMillis = time.Now().Add(-time.Minute).UnixMilli()
			}
			task.PreflushCount = 1
			task.PreflushTimeTick = 50
			task.PreflushDataviewVersion = &viewpb.DataVersion{CompactVersion: 2}
			require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
			fail := errors.New("peer RPC unavailable")
			peers := &schedulerPeers{version: tc.initialVersion, ready: tc.readiness}
			if tc.transportError {
				peers.checkErr = fail
			}
			s.SetSplitSecondaries(peers)
			s.ddl = &ddl.Callbacks{Deps: ddl.Deps{Meta: s.meta}}
			locked := false
			lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).To(func(*ddl.Callbacks, context.Context, int64) (broadcaster.BroadcastAPI, error) {
				locked = true
				peers.version = tc.guardedVersion
				if tc.guardedError {
					peers.topologyErr = fail
				}
				return &recoveryProbe{}, nil
			}).Build()
			defer lock.UnPatch()
			err := s.stepShardSplit(ctx, task, true, true)
			if tc.transportError || tc.guardedError {
				require.ErrorIs(t, err, fail)
			} else {
				require.NoError(t, err)
			}
			want := task.State
			if tc.abort {
				want = datapb.ShardSplitTaskState_ShardSplitAborting
			} else if tc.readiness && !tc.guardedError {
				want = datapb.ShardSplitTaskState_ShardSplitFencing
			}
			require.Equal(t, tc.readiness, locked)
			require.NoError(t, s.meta.RecoverShardSplits(ctx))
			require.Equal(t, want, activeSplitTask(t, s, task.CollectionId).GetState())
		})
	}
}

func TestShardSplitSyncingDrainsImportsAndResidual(t *testing.T) {
	s, task, views, _ := splitFixture(t)
	ctx := t.Context()
	s.ddl = &ddl.Callbacks{Deps: ddl.Deps{Meta: s.meta}}
	task.State = datapb.ShardSplitTaskState_ShardSplitSyncingSecondary
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	current := func() *datapb.ShardSplitTaskInfo { return activeSplitTask(t, s, task.CollectionId) }
	step := func() error { return s.stepShardSplit(ctx, current(), true, false) }
	// An import accepted before Prepare can publish a mixed segment after precaching.
	mixed := &datapb.SegmentInfo{ID: 41, CollectionID: task.CollectionId, PartitionID: 12, InsertChannel: task.SourceVchannel, State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1}
	s.meta.Segments.SetSegment(mixed.ID, meta.NewSegmentInfo(mixed))
	require.NoError(t, step())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPreSplitCompacting, current().State)
	require.NoError(t, step())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPreSplitCompacting, current().State)
	s.meta.Segments.DropSegment(mixed.ID)
	require.NoError(t, step())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPrewarming, current().State)
	require.NoError(t, step())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitSyncingSecondary, current().State)
	views.loaded = true
	require.NoError(t, step())
	require.NotNil(t, current().TargetDataviewVersion)
	require.NoError(t, step())
	require.Zero(t, current().PreflushCount)
	views.ready = true
	addImport := func(ch string) {
		t.Helper()
		require.NoError(t, s.importMeta.AddJob(ctx, &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 51, CollectionID: task.CollectionId, Vchannels: []string{ch}, State: internalpb.ImportJobState_Uncommitted}, Tr: timerecord.NewTimeRecorder("split import")}))
	}
	addImport(task.SourceVchannel)
	require.NoError(t, step())
	require.Zero(t, current().PreflushCount)
	require.NoError(t, s.importMeta.RemoveJob(ctx, 51))
	wal := &splitTestWAL{base: &streamingpb.VChannelMeta{Split: &streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, SourceVchannel: task.SourceVchannel}}}
	s.meta.StreamingNodeCatalog = wal
	probe := &recoveryProbe{source: task.SourceVchannel, tick: 50}
	fail := errors.New("local flush unavailable")
	flushErr := fail
	flush := mockey.Mock((*ddl.Callbacks).StartLocalFlushBroadcast).To(func(*ddl.Callbacks, context.Context, int64) (broadcaster.BroadcastAPI, error) {
		return probe, flushErr
	}).Build()
	defer flush.UnPatch()
	require.ErrorIs(t, step(), fail)
	require.Zero(t, current().PreflushCount)
	flushErr = nil
	// A lost result leaves the source receipt durable before the coordinator
	// records its cut. Join the keyed AckSyncUp and keep that original cut.
	wal.base.Split.Preflush = &streamingpb.ShardSplitPreflushCheckpoint{Round: 1, TimeTick: 50}
	probe.tick = 55
	require.NoError(t, step())
	require.EqualValues(t, 50, current().GetPreflushTimeTick())
	require.EqualValues(t, 1, current().PreflushCount)
	splitConfig(t, &Params.DataCoordCfg.ShardSplitMaxResidualBytesBeforeFence, "10")
	tail := proto.CloneOf(mixed)
	tail.SplitTargetVchannel = task.TargetVchannels[0]
	tail.StartPosition = &msgpb.MsgPosition{Timestamp: 90}
	tail.Stats = &datapb.Statistics{InsertBinlogSize: 11}
	s.meta.Segments.SetSegment(tail.ID, meta.NewSegmentInfo(tail))
	sealed := proto.CloneOf(tail)
	sealed.ID, sealed.State = 42, commonpb.SegmentState_Flushed
	s.meta.Segments.SetSegment(sealed.ID, meta.NewSegmentInfo(sealed))
	require.EqualValues(t, 11, s.splitResidualBytes(ctx, task))
	wal.base.Split.Preflush = &streamingpb.ShardSplitPreflushCheckpoint{Round: 1, TimeTick: 50}
	wal.base.TransformMaterializedTimeTick = 49
	require.NoError(t, step())
	require.Nil(t, current().GetPreflushDataviewVersion())
	wal.base.TransformMaterializedTimeTick = 50
	require.NoError(t, step())
	require.NotNil(t, current().GetPreflushDataviewVersion())
	views.ready = false
	require.NoError(t, step())
	require.EqualValues(t, 1, current().GetPreflushCount())
	views.ready = true
	probe.tick = 70
	require.NoError(t, step())
	require.EqualValues(t, 2, current().GetPreflushCount())
	require.EqualValues(t, 70, current().GetPreflushTimeTick())
	require.Nil(t, current().GetPreflushDataviewVersion())
	wal.base.Split.Preflush = &streamingpb.ShardSplitPreflushCheckpoint{Round: 2, TimeTick: 70}
	wal.base.TransformMaterializedTimeTick = 70
	require.NoError(t, step())
	require.NotNil(t, current().GetPreflushDataviewVersion())
	var lockErr error
	importOnLock := true
	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).To(func(*ddl.Callbacks, context.Context, int64) (broadcaster.BroadcastAPI, error) {
		if importOnLock {
			addImport(task.TargetVchannels[1])
		}
		return probe, lockErr
	}).Build()
	defer lock.UnPatch()
	require.NoError(t, step())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitSyncingSecondary, current().State)
	require.NoError(t, s.importMeta.RemoveJob(ctx, 51))
	importOnLock = false
	lockErr = fail
	require.ErrorIs(t, step(), fail)
	lockErr = nil
	require.NoError(t, step())
	require.EqualValues(t, 2, probe.calls)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitFencing, current().State)
	// Neither role may adopt until it can observe the original local fence.
	require.NoError(t, s.stepShardSplit(ctx, current(), false, true))
	require.Zero(t, current().FenceTimeTick)
	wal.base.Split = &streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, FenceTimeTick: 50, State: etcdpb.ShardState_ShardFenced}
	require.NoError(t, step())
	require.EqualValues(t, 50, current().FenceTimeTick)
	require.NoError(t, step())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitFencing, current().State)
}

func TestShardSplitActivationAndDrainRetries(t *testing.T) {
	s, task, views, _ := splitFixture(t)
	ctx := t.Context()
	s.ddl = &ddl.Callbacks{Deps: ddl.Deps{Meta: s.meta}}
	task.State = datapb.ShardSplitTaskState_ShardSplitFencing
	task.FenceTimeTick = 10
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	wal := s.meta.StreamingNodeCatalog.(*splitTestWAL).base
	wal.Split = &streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, FenceTimeTick: 10, State: etcdpb.ShardState_ShardFenced}
	require.NoError(t, s.meta.UpdateChannelCheckpoint(ctx, task.SourceVchannel, &msgpb.MsgPosition{ChannelName: task.SourceVchannel, Timestamp: 10, MsgID: []byte{1}}))
	current := func() *datapb.ShardSplitTaskInfo { return activeSplitTask(t, s, task.CollectionId) }
	step := func(primary bool) error { return s.stepShardSplit(ctx, current(), primary, false) }
	require.NoError(t, step(true))
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitActivating, current().State)
	views.loaded = true
	activateCalls := 0
	guard := splitBroadcastFunc(func(ctx context.Context, msg message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error) {
		activate := message.MustAsBroadcastActivateSplitMessageV2(msg)
		require.Equal(t, task.FenceTimeTick, activate.Header().GetFenceTimeTick())
		activateCalls++
		return nil, s.ObserveShardSplitAck(ctx, activate, task.FenceTimeTick+1)
	})
	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(guard, nil).Build()
	defer lock.UnPatch()
	require.NoError(t, step(true))
	views.ready = true
	require.NoError(t, step(false))
	require.Zero(t, activateCalls)
	require.NoError(t, step(true))
	require.Equal(t, 1, activateCalls)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCleaning, current().State)
	require.NoError(t, s.CheckSplitActivation(ctx, task.CollectionId, task.TaskId))
	unavailable := errors.New("source query view still draining")
	drain := mockey.Mock((*splitTestViews).ReleaseSplitShard).Return(unavailable).Build()
	func() {
		defer drain.UnPatch()
		require.ErrorIs(t, step(true), unavailable)
	}()
	require.NoError(t, s.meta.RecoverShardSplits(ctx))
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCleaning, current().State)
	require.NoError(t, step(true))
	require.Equal(t, []string{task.SourceVchannel}, views.released)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitRetiringSource, current().State)
}

func TestSplitPreflushBakesOnlyTheAcknowledgedSourceBatch(t *testing.T) {
	s, task, _, queue := splitFixture(t)
	ctx := t.Context()
	task.State = datapb.ShardSplitTaskState_ShardSplitSyncingSecondary
	task.PreflushCount, task.PreflushTimeTick = 1, 50
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	wal := s.meta.StreamingNodeCatalog.(*splitTestWAL).base
	wal.Split = &streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, Preflush: &streamingpb.ShardSplitPreflushCheckpoint{Round: 1, TimeTick: 50, SealedSegmentIds: []int64{101}}}
	wal.TransformMaterializedTimeTick = 50
	put := func(id int64, level datapb.SegmentLevel, state commonpb.SegmentState, start uint64) {
		s.meta.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: task.CollectionId, PartitionID: 12, InsertChannel: task.SourceVchannel, Level: level, State: state, StartPosition: &msgpb.MsgPosition{Timestamp: start}, TransformStartAfterTimetick: 10, SplitTargetVchannel: task.TargetVchannels[0]}))
	}
	step := func() {
		t.Helper()
		ready, err := s.completeSplitPreflush(ctx, task)
		require.NoError(t, err)
		require.False(t, ready)
	}
	put(101, datapb.SegmentLevel_L1, commonpb.SegmentState_Growing, 0)
	put(102, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 42)
	put(103, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 60)
	put(104, datapb.SegmentLevel_L1, commonpb.SegmentState_Growing, 59)
	step()
	require.Empty(t, queue.jobs)
	put(101, datapb.SegmentLevel_L1, commonpb.SegmentState_Flushed, 25)
	wal.Split.Preflush.Round = 2
	step()
	require.Empty(t, queue.jobs)
	wal.Split.Preflush.Round = 1
	s.allocator.(*allocator.MockAllocator).EXPECT().AllocN(int64(1)).Return(710, 711, nil).Once()
	step()
	require.Len(t, queue.jobs, 1)
	job := queue.jobs[0]
	require.Equal(t, []int64{102}, job.GetInputSegments())
	require.Equal(t, task.TargetVchannels[0], job.GetSplitTargetVchannel())
	require.EqualValues(t, 50, job.GetPos().GetTimestamp())
	require.EqualValues(t, 1, job.GetSplitPreflushCount())
	require.EqualValues(t, 50, job.GetSplitPreflushTimeTick())
	require.Zero(t, job.GetSplitFenceTimeTick())
	require.NoError(t, s.compactionTaskMeta.SaveCompactionTask(ctx, job))
	step()
	require.Len(t, queue.jobs, 1)
}

func TestUnloadedSplitPreflushCompletesWithoutPublishingTargetViews(t *testing.T) {
	s, task, _, _ := splitFixture(t)
	task.State, task.PreflushCount, task.PreflushTimeTick = datapb.ShardSplitTaskState_ShardSplitSyncingSecondary, 1, 50
	wal := s.meta.StreamingNodeCatalog.(*splitTestWAL).base
	wal.TransformMaterializedTimeTick = 50
	wal.Split = &streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, Preflush: &streamingpb.ShardSplitPreflushCheckpoint{Round: 1, TimeTick: 50}}
	ready, err := s.completeSplitPreflush(t.Context(), task)
	require.NoError(t, err)
	require.True(t, ready)
	r, err := s.meta.DataViewManager.Latest(t.Context(), task.CollectionId)
	require.NoError(t, err)
	defer r.Deref()
	for _, shard := range r.DataView().GetShards() {
		require.False(t, shard.GetSplitPrewarm())
	}
}

func TestSplitFenceAfterPeerDeadline(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		ready, issued, expectAppend bool
		want                        datapb.ShardSplitTaskState
		attempt                     datapb.ShardSplitFenceAttempt
	}{
		{"local bake outlasted deadline and peer is ready", true, false, true, datapb.ShardSplitTaskState_ShardSplitFencing, datapb.ShardSplitFenceAttempt_ShardSplitFenceIssued},
		{"peer unavailable until deadline", false, false, false, datapb.ShardSplitTaskState_ShardSplitAborting, datapb.ShardSplitFenceAttempt_ShardSplitFenceNotIssued},
		{"ambiguous prior fence still needs reconciliation", true, true, false, datapb.ShardSplitTaskState_ShardSplitFencing, datapb.ShardSplitFenceAttempt_ShardSplitFenceReconciling},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, task, _, _ := splitFixture(t)
			ctx := t.Context()
			task.State = datapb.ShardSplitTaskState_ShardSplitFencing
			task.ReplicateTopologyVersion = 7
			task.SecondaryWaitDeadlineUnixMillis = time.Now().Add(-time.Minute).UnixMilli()
			if tc.issued {
				task.FenceAttempt = datapb.ShardSplitFenceAttempt_ShardSplitFenceIssued
			}
			require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
			guard := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(&recoveryProbe{}, nil).Build()
			defer guard.UnPatch()
			role := mockey.Mock(ddl.GetReplicationRole).Return(replicateutil.RolePrimary, true, nil).Build()
			defer role.UnPatch()
			s.SetSplitSecondaries(&schedulerPeers{version: 7, ready: tc.ready})
			wal := mock_streaming.NewMockWALAccesser(t)
			stream := mockey.Mock(streaming.WAL).Return(wal).Build()
			defer stream.UnPatch()
			if tc.expectAppend {
				wal.EXPECT().RawAppend(ctx, mock.MatchedBy(func(msg message.MutableMessage) bool {
					return msg.MessageType() == message.MessageTypeFenceSplit && msg.VChannel() == task.SourceVchannel
				})).Return(&streamtypes.AppendResult{}, nil).Once()
			}
			require.NoError(t, s.appendSplitFence(ctx, task))
			found := activeSplitTask(t, s, task.CollectionId)
			require.Equal(t, tc.want, found.State)
			require.Equal(t, tc.attempt, found.FenceAttempt)
		})
	}
}

func TestPromotedStandbySyncingReconcilesSourceFenceBeforeAbort(t *testing.T) {
	t.Run("materialized replicated fence is recovered immediately upon promotion", func(t *testing.T) {
		s, task, _, _ := splitFixture(t)
		ctx := t.Context()
		task.State = datapb.ShardSplitTaskState_ShardSplitSyncingSecondary
		task.ReplicateTopologyVersion = 7
		task.LocalReplicationRevision = 1
		require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))

		walBase := s.meta.StreamingNodeCatalog.(*splitTestWAL).base
		walBase.Split = &streamingpb.VChannelSplitState{
			SplitTaskId:    task.TaskId,
			SourceVchannel: task.SourceVchannel,
			State:          etcdpb.ShardState_ShardFenced,
			FenceTimeTick:  48,
		}
		catFail := errors.New("catalog read failed")
		catPatch := mockey.Mock((*splitTestWAL).GetVChannelBase).Return(nil, catFail).Build()
		require.ErrorIs(t, s.AbortSplitShard(ctx, task.CollectionId), catFail)
		catPatch.UnPatch()

		require.ErrorIs(t, s.AbortSplitShard(ctx, task.CollectionId), merr.ErrServiceNotReady)
		found := activeSplitTask(t, s, task.CollectionId)
		require.Equal(t, datapb.ShardSplitTaskState_ShardSplitFencing, found.GetState())
		require.EqualValues(t, 48, found.GetFenceTimeTick())

		// Also verify stepShardSplit(primary=true) directly from SyncingSecondary.
		task.State = datapb.ShardSplitTaskState_ShardSplitSyncingSecondary
		task.FenceTimeTick = 0
		require.NoError(t, s.meta.SaveShardSplitTask(ctx, found, task))
		require.NoError(t, s.stepShardSplit(ctx, task, true, false))
		found = activeSplitTask(t, s, task.CollectionId)
		require.Equal(t, datapb.ShardSplitTaskState_ShardSplitFencing, found.GetState())
		require.EqualValues(t, 48, found.GetFenceTimeTick())
	})

	for _, landed := range []bool{true, false} {
		name := "unmaterialized probe proves no fence and aborts"
		if landed {
			name = "unmaterialized replicated fence is recovered after probe"
		}
		t.Run(name, func(t *testing.T) {
			s, task, _, _ := splitFixture(t)
			ctx := t.Context()
			s.ddl = &ddl.Callbacks{Deps: ddl.Deps{Meta: s.meta}}
			task.State = datapb.ShardSplitTaskState_ShardSplitSyncingSecondary
			task.ReplicateTopologyVersion = 7
			task.LocalReplicationRevision = 1
			require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))

			walBase := s.meta.StreamingNodeCatalog.(*splitTestWAL).base
			walBase.Split = &streamingpb.VChannelSplitState{
				SplitTaskId:    task.TaskId,
				SourceVchannel: task.SourceVchannel,
				State:          etcdpb.ShardState_ShardPreparingSplit,
			}
			walBase.TransformMaterializedTimeTick = 30

			probe := &recoveryProbe{source: task.SourceVchannel, tick: 55}
			liveRole := replicateutil.RolePrimary
			var lockErr, roleErr error
			lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).To(func(*ddl.Callbacks, context.Context, int64) (broadcaster.BroadcastAPI, error) {
				return probe, lockErr
			}).Build()
			defer lock.UnPatch()
			role := mockey.Mock(ddl.GetReplicationRole).To(func(context.Context) (replicateutil.Role, bool, error) {
				return liveRole, false, roleErr
			}).Build()
			defer role.UnPatch()

			current := func() *datapb.ShardSplitTaskInfo { return activeSplitTask(t, s, task.CollectionId) }

			// Transient guard/role failures or role demotion do not abort prematurely.
			lockErr = errors.New("broadcast lock busy")
			require.Error(t, s.stepShardSplit(ctx, current(), true, false))
			lockErr = nil
			roleErr = errors.New("balancer role indeterminate")
			require.Error(t, s.stepShardSplit(ctx, current(), true, false))
			roleErr = nil
			liveRole = replicateutil.RoleSecondary
			require.NoError(t, s.stepShardSplit(ctx, current(), true, false))
			require.Zero(t, probe.calls)
			liveRole = replicateutil.RolePrimary

			// Stale task snapshot passed to abortOrReconcilePromotedSplit is ignored.
			stale := proto.CloneOf(current())
			stale.PreflushCount = 2
			require.NoError(t, s.abortOrReconcilePromotedSplit(ctx, stale, nil))
			require.Zero(t, probe.calls)

			// Missing probe receipt or broadcast failure does not corrupt task state.
			probe.tick = 0
			require.ErrorIs(t, s.stepShardSplit(ctx, current(), true, false), merr.ErrDataIntegrity)
			probe.calls = 0
			probe.tick = 55
			bcastFail := errors.New("probe broadcast failed")
			bcastPatch := mockey.Mock((*recoveryProbe).Broadcast).Return(nil, bcastFail).Build()
			require.ErrorIs(t, s.stepShardSplit(ctx, current(), true, false), bcastFail)
			bcastPatch.UnPatch()

			// Step 1: Promoted primary issues exclusive local ManualFlush probe and stays in SyncingSecondary.
			require.NoError(t, s.stepShardSplit(ctx, current(), true, false))
			require.Equal(t, 1, probe.calls)
			require.Equal(t, datapb.ShardSplitTaskState_ShardSplitSyncingSecondary, current().GetState())
			require.EqualValues(t, 55, current().GetFenceProbeTimeTick())

			// Catalog read error or unrecovered source task ID returns error without aborting.
			catFail := errors.New("catalog unavailable")
			catPatch := mockey.Mock((*splitTestWAL).GetVChannelBase).Return(nil, catFail).Build()
			require.ErrorIs(t, s.probeSplitFenceBeforeAbort(ctx, current(), probe), catFail)
			catPatch.UnPatch()
			walBase.Split.SplitTaskId = 0
			require.ErrorIs(t, s.stepShardSplit(ctx, current(), true, false), merr.ErrServiceNotReady)
			walBase.Split.SplitTaskId = task.TaskId

			// Step 2: While TransformMaterializedTimeTick < 55, DataCoord waits.
			walBase.TransformMaterializedTimeTick = 50
			require.NoError(t, s.stepShardSplit(ctx, current(), true, false))
			require.Equal(t, datapb.ShardSplitTaskState_ShardSplitSyncingSecondary, current().GetState())

			// Step 3: Materialization reaches probe watermark.
			if landed {
				walBase.Split.State = etcdpb.ShardState_ShardFenced
				walBase.Split.FenceTimeTick = 51
			}
			walBase.TransformMaterializedTimeTick = 55
			require.NoError(t, s.stepShardSplit(ctx, current(), true, false))
			if landed {
				require.Equal(t, datapb.ShardSplitTaskState_ShardSplitFencing, current().GetState())
				require.EqualValues(t, 51, current().GetFenceTimeTick())
			} else {
				require.Equal(t, datapb.ShardSplitTaskState_ShardSplitAborting, current().GetState())
			}
		})
	}

	t.Run("topology change under fencing lock on promoted standby probes instead of direct abort", func(t *testing.T) {
		s, task, _, _ := splitFixture(t)
		ctx := t.Context()
		s.ddl = &ddl.Callbacks{Deps: ddl.Deps{Meta: s.meta}}
		task.State = datapb.ShardSplitTaskState_ShardSplitSyncingSecondary
		task.ReplicateTopologyVersion = 7
		task.LocalReplicationRevision = 1
		task.SecondaryWaitDeadlineUnixMillis = time.Now().Add(time.Hour).UnixMilli()
		task.PreflushCount = 1
		task.PreflushTimeTick = 50
		task.PreflushDataviewVersion = &viewpb.DataVersion{CompactVersion: 2}
		require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))

		peers := &schedulerPeers{version: 7, ready: true}
		s.SetSplitSecondaries(peers)
		probe := &recoveryProbe{source: task.SourceVchannel, tick: 60}
		lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).To(func(*ddl.Callbacks, context.Context, int64) (broadcaster.BroadcastAPI, error) {
			peers.version = 8
			return probe, nil
		}).Build()
		defer lock.UnPatch()

		require.NoError(t, s.stepShardSplit(ctx, task, true, true))
		found := activeSplitTask(t, s, task.CollectionId)
		require.Equal(t, 1, probe.calls)
		require.Equal(t, datapb.ShardSplitTaskState_ShardSplitSyncingSecondary, found.GetState())
		require.EqualValues(t, 60, found.GetFenceProbeTimeTick())
	})
}
