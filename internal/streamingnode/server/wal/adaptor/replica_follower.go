package adaptor

import (
	"context"
	"sort"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type followerView struct {
	definition *viewpb.QueryViewOfShard
	target     viewpb.QueryViewState
}
type replicaFollower struct {
	channel        string
	handler        *snview.SNQueryViewHandler
	mu             sync.Mutex
	current        map[qviews.QueryViewKey]*followerView
	pending        map[qviews.QueryViewKey]*streamingpb.WALQueryViewReport
	changed        chan struct{}
	applyMu        sync.Mutex
	sentFloor      *uint64
	hasSnapshot    bool
	applying       bool
	targetsChanged chan struct{}
}

func newFollower(channel string, h *snview.SNQueryViewHandler, recovered []*viewpb.QueryViewOfShard) *replicaFollower {
	f := &replicaFollower{channel: channel, handler: h, current: make(map[qviews.QueryViewKey]*followerView), pending: make(map[qviews.QueryViewKey]*streamingpb.WALQueryViewReport), changed: make(chan struct{}, 1)}
	for _, v := range recovered {
		f.current[viewKey(v)] = &followerView{definition: v, target: v.Meta.State}
	}
	return f
}

func (f *replicaFollower) apply(ctx context.Context, state *streamingpb.WALReplicaState, snapshot bool) error {
	f.applyMu.Lock()
	defer f.applyMu.Unlock()
	if !snapshot && len(state.QueryViews) == 0 {
		return nil
	}
	targets := make(map[qviews.QueryViewKey]*followerView, len(state.QueryViews))
	for _, view := range state.QueryViews {
		if view.GetStreamingNode() == nil || view.GetMeta().GetVersion() == nil || funcutil.ToPhysicalChannel(view.Meta.Vchannel) != f.channel {
			return merr.WrapErrDataIntegrityMsg("invalid QueryView in WAL replica watch for %s", f.channel)
		}
		targets[viewKey(view)] = &followerView{definition: view, target: view.Meta.State}
	}
	f.mu.Lock()
	f.applying = true
	f.notifyTargetsLocked()
	if snapshot {
		clear(f.pending)
		f.sentFloor = nil
		for key, previous := range f.current {
			if _, ok := targets[key]; !ok {
				targets[key] = &followerView{definition: previous.definition, target: viewpb.QueryViewState_QueryViewStateDropped}
			}
		}
	}
	var preparing, retiring []handler.ApplyView
	for key, cmd := range targets {
		target := cmd.target
		f.current[key] = cmd
		first := target
		if target == viewpb.QueryViewState_QueryViewStateUp {
			first = viewpb.QueryViewState_QueryViewStatePreparing
		}
		if target == viewpb.QueryViewState_QueryViewStateDropped {
			first = viewpb.QueryViewState_QueryViewStateDown
		}
		command := f.command(ctx, key, cmd, first)
		if first == viewpb.QueryViewState_QueryViewStatePreparing {
			preparing = append(preparing, command)
		} else {
			retiring = append(retiring, command)
		}
	}
	f.mu.Unlock()
	// Shards on the same vchannel share a resource manager and its DataVersion
	// watermark. Register older bases first, before retiring their holders.
	sort.Slice(preparing, func(i, j int) bool {
		return preparing[j].View.QueryViewKey().QueryViewVersion.GT(preparing[i].View.QueryViewKey().QueryViewVersion)
	})
	for i := range preparing {
		// A multi-shard batch is grouped by ShardID inside the handler.
		f.handler.ApplyViews(preparing[i : i+1])
	}
	f.handler.ApplyViews(retiring)
	f.mu.Lock()
	f.applying = false
	f.hasSnapshot = f.hasSnapshot || snapshot
	f.notifyTargetsLocked()
	f.mu.Unlock()
	return nil
}

func (f *replicaFollower) command(ctx context.Context, key qviews.QueryViewKey, cmd *followerView, state viewpb.QueryViewState) handler.ApplyView {
	def := proto.CloneOf(cmd.definition)
	def.Meta.State = state
	view := qviews.NewQueryViewAtWorkNodeFromProto(def)
	return handler.ApplyView{View: view, OnReport: func(result qviews.QueryViewAtWorkNode) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if ctx.Err() != nil || f.current[key] != cmd {
			return
		}
		local := viewpb.QueryViewState(result.State())
		f.queueLocked(key, local)
		if local == viewpb.QueryViewState_QueryViewStateDropped {
			delete(f.current, key)
			return
		}
		if (cmd.target == viewpb.QueryViewState_QueryViewStateUp && local == viewpb.QueryViewState_QueryViewStateReady) || (cmd.target == viewpb.QueryViewState_QueryViewStateDropped && local == viewpb.QueryViewState_QueryViewStateDown) {
			go func() {
				f.applyMu.Lock()
				defer f.applyMu.Unlock()
				f.mu.Lock()
				current := ctx.Err() == nil && f.current[key] == cmd
				f.mu.Unlock()
				if current {
					f.handler.ApplyViews([]handler.ApplyView{f.command(ctx, key, cmd, cmd.target)})
				}
			}()
		}
	}}
}

func (f *replicaFollower) queueLocked(key qviews.QueryViewKey, state viewpb.QueryViewState) {
	f.pending[key] = &streamingpb.WALQueryViewReport{View: &viewpb.QueryViewKey{Shard: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()}, LocalState: state}
	select {
	case f.changed <- struct{}{}:
	default:
	}
}

func (f *replicaFollower) nextRequest(ctx context.Context, buffer *replica.Buffer) (*streamingpb.WatchWALReplicaStateRequest, error) {
	for {
		f.mu.Lock()
		for k, r := range f.pending {
			delete(f.pending, k)
			f.mu.Unlock()
			return &streamingpb.WatchWALReplicaStateRequest{Request: &streamingpb.WatchWALReplicaStateRequest_ViewReport{ViewReport: r}}, nil
		}
		floor, changed := buffer.Floor()
		if f.sentFloor == nil || floor != *f.sentFloor {
			f.sentFloor = &floor
			f.mu.Unlock()
			return &streamingpb.WatchWALReplicaStateRequest{Request: &streamingpb.WatchWALReplicaStateRequest_BufferFloor{BufferFloor: floor}}, nil
		}
		f.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-f.changed:
		}
	}
}

func (f *replicaFollower) notifyTargetsLocked() {
	if f.targetsChanged != nil {
		close(f.targetsChanged)
		f.targetsChanged = nil
	}
}

// A nil target set means dispatch is incomplete. An empty snapshot is valid.
func (f *replicaFollower) readinessTargets() (bool, map[qviews.QueryViewKey]struct{}, <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.targetsChanged == nil {
		f.targetsChanged = make(chan struct{})
	}
	if !f.hasSnapshot || f.applying {
		return f.hasSnapshot, nil, f.targetsChanged
	}
	targets := make(map[qviews.QueryViewKey]struct{})
	for key, cmd := range f.current {
		if cmd.target == viewpb.QueryViewState_QueryViewStateUp {
			targets[key] = struct{}{}
		}
	}
	return true, targets, f.targetsChanged
}
