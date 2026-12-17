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
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	streamtypes "github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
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
	version     uint64
	topologyErr error
	ready       bool
	checkErr    error
}

func (p *schedulerPeers) ShardSplitTopology(context.Context) (uint64, error) {
	return p.version, p.topologyErr
}

func (p *schedulerPeers) CheckShardSplitPeersReachable(context.Context, uint64) error {
	return nil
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
	image, err := splitRoutingImage(splitBaseImage(c), task, datapb.ShardSplitTaskState_ShardSplitSwitching)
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
		return &noopBroadcastAPI{}, lockErr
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
	require.NoError(t, s.meta.RecoverShardSplits(ctx))
	require.True(t, proto.Equal(accepted, activeSplitTask(t, s, c.ID)))
	require.ErrorContains(t, start(), "already splitting")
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
		prepare := message.MustAsBroadcastPrepareShardSplitMessageV2(msg)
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

func TestShardSplitPrewarmingChecksPeersAndImportsBeforeActivating(t *testing.T) {
	for _, tc := range []struct {
		name           string
		version        uint64
		readiness      bool
		transportError bool
		wantErr        bool
		wantActivating bool
	}{
		{name: "topology mismatch waits", version: 8, readiness: true, wantErr: true},
		{name: "peer not caught up waits", version: 7, readiness: false},
		{name: "peer readiness unavailable", version: 7, transportError: true, wantErr: true},
		{name: "peer ready and topology stable", version: 7, readiness: true, wantActivating: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, task, _, _ := splitFixture(t)
			ctx := t.Context()
			task.State = datapb.ShardSplitTaskState_ShardSplitPrewarming
			task.ReplicateTopologyVersion = 7
			require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
			fail := errors.New("peer RPC unavailable")
			peers := &schedulerPeers{version: tc.version, ready: tc.readiness}
			if tc.transportError {
				peers.checkErr = fail
			}
			s.SetSplitSecondaries(peers)
			s.ddl = &ddl.Callbacks{Deps: ddl.Deps{Meta: s.meta}}
			lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(&noopBroadcastAPI{}, nil).Build()
			defer lock.UnPatch()

			err := s.stepShardSplit(ctx, task, true, true)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			want := datapb.ShardSplitTaskState_ShardSplitPrewarming
			if tc.wantActivating {
				want = datapb.ShardSplitTaskState_ShardSplitSwitching
			}
			require.NoError(t, s.meta.RecoverShardSplits(ctx))
			require.Equal(t, want, activeSplitTask(t, s, task.CollectionId).GetState())
		})
	}
}

func TestShardSplitPrewarmingLoopsBackOnMixedAndSerializesImports(t *testing.T) {
	s, task, views, _ := splitFixture(t)
	ctx := t.Context()
	s.ddl = &ddl.Callbacks{Deps: ddl.Deps{Meta: s.meta}}
	task.State = datapb.ShardSplitTaskState_ShardSplitPrewarming
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	current := func() *datapb.ShardSplitTaskInfo { return activeSplitTask(t, s, task.CollectionId) }
	step := func() error { return s.stepShardSplit(ctx, current(), true, false) }

	// A pre-Prepare import publishing a mixed segment sends Prewarming back to PreSplitCompacting.
	mixed := &datapb.SegmentInfo{ID: 41, CollectionID: task.CollectionId, PartitionID: 12, InsertChannel: task.SourceVchannel, State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1}
	s.meta.Segments.SetSegment(mixed.ID, meta.NewSegmentInfo(mixed))
	require.NoError(t, step())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitCompacting, current().State)
	s.meta.Segments.DropSegment(mixed.ID)
	require.NoError(t, step())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPrewarming, current().State)

	// Loaded collection must publish prewarm view and wait for standby QueryViews to become Up.
	views.loaded = true
	require.NoError(t, step())
	require.NotNil(t, current().TargetDataviewVersion)
	require.NoError(t, step())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPrewarming, current().State)
	views.ready = true

	// Active import prevents entering Activating.
	addImport := func(ch string) {
		require.NoError(t, s.importMeta.AddJob(ctx, &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 51, CollectionID: task.CollectionId, Vchannels: []string{ch}, State: internalpb.ImportJobState_Uncommitted}, Tr: timerecord.NewTimeRecorder("split import")}))
	}
	addImport(task.SourceVchannel)
	require.NoError(t, step())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPrewarming, current().State)
	require.NoError(t, s.importMeta.RemoveJob(ctx, 51))

	// Import admitted right before collection lock blocks Activating.
	importOnLock := true
	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).To(func(*ddl.Callbacks, context.Context, int64) (broadcaster.BroadcastAPI, error) {
		if importOnLock {
			addImport(task.TargetVchannels[1])
		}
		return &noopBroadcastAPI{}, nil
	}).Build()
	defer lock.UnPatch()
	require.NoError(t, step())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitPrewarming, current().State)
	require.NoError(t, s.importMeta.RemoveJob(ctx, 51))
	importOnLock = false
	require.NoError(t, step())
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitSwitching, current().State)
}

func TestShardSplitActivationAndDrainRetries(t *testing.T) {
	s, task, views, _ := splitFixture(t)
	ctx := t.Context()
	s.ddl = &ddl.Callbacks{Deps: ddl.Deps{Meta: s.meta}}
	task.State = datapb.ShardSplitTaskState_ShardSplitSwitching
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	wal := s.meta.StreamingNodeCatalog.(*splitTestWAL).base
	wal.State = streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED
	wal.Split = &streamingpb.VChannelSplitState{SplitTaskId: task.TaskId, SwitchTimeTick: 10}
	require.NoError(t, s.meta.UpdateChannelCheckpoint(ctx, task.SourceVchannel, &msgpb.MsgPosition{ChannelName: task.SourceVchannel, Timestamp: 10, MsgID: []byte{1}}))
	current := func() *datapb.ShardSplitTaskInfo { return activeSplitTask(t, s, task.CollectionId) }
	step := func(primary bool) error { return s.stepShardSplit(ctx, current(), primary, false) }

	activateCalls := 0
	guard := splitBroadcastFunc(func(ctx context.Context, msg message.BroadcastMutableMessage) (*streamtypes.BroadcastAppendResult, error) {
		activate := message.MustAsBroadcastSwitchShardSplitMessageV2(msg)
		activateCalls++
		return nil, s.ObserveShardSplitAck(ctx, activate, 11)
	})
	lock := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(guard, nil).Build()
	defer lock.UnPatch()

	// Secondary does not initiate SwitchShardSplit broadcast.
	require.NoError(t, step(false))
	require.Zero(t, activateCalls)
	// Primary broadcasts SwitchShardSplit and transitions into Draining.
	require.NoError(t, step(true))
	require.Equal(t, 1, activateCalls)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDraining, current().State)
	require.NoError(t, s.CheckSplitActivation(ctx, task.CollectionId, task.TaskId))

	// ReleaseSplitShard failure retries in Draining before advancing to RetiringSource.
	unavailable := errors.New("source query view still draining")
	drain := mockey.Mock((*splitTestViews).ReleaseSplitShard).Return(unavailable).Build()
	func() {
		defer drain.UnPatch()
		require.ErrorIs(t, step(true), unavailable)
	}()
	require.NoError(t, s.meta.RecoverShardSplits(ctx))
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDraining, current().State)
	require.NoError(t, step(true))
	require.Equal(t, []string{task.SourceVchannel}, views.released)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitRetiringSource, current().State)
}
