package adaptor

import (
	"context"
	"sort"
	"sync"

	"github.com/cockroachdb/errors"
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

// The watch sender consumes this local signal by closing its stream.
var errReplicaWatchResubscribe = errors.New("resubscribing WAL replica watch after local view teardown")

type followerView struct {
	definition *viewpb.QueryViewOfShard
	target     viewpb.QueryViewState
}

func (v *followerView) activating() bool {
	return v.target == viewpb.QueryViewState_QueryViewStatePreparing || v.target == viewpb.QueryViewState_QueryViewStateUp
}

type replicaFollower struct {
	channel     string
	handler     *snview.SNQueryViewHandler
	mu          sync.Mutex
	current     map[qviews.QueryViewKey]*followerView
	pending     map[qviews.QueryViewKey]*streamingpb.WALQueryViewReport
	changed     chan struct{}
	applyMu     sync.Mutex
	sentFloor   *uint64
	resubscribe bool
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
	if snapshot {
		f.resubscribe = false
		clear(f.pending)
		f.sentFloor = nil
		for key, previous := range f.current {
			if _, ok := targets[key]; !ok {
				targets[key] = &followerView{definition: previous.definition, target: viewpb.QueryViewState_QueryViewStateDropped}
			}
		}
	}
	var preparing, retiring []handler.ApplyView
	var committedUp []*viewpb.QueryViewOfShard
	var retired []qviews.QueryViewKey
	for key, cmd := range targets {
		target := cmd.target
		f.current[key] = cmd
		first := target
		if target == viewpb.QueryViewState_QueryViewStateUp {
			first = viewpb.QueryViewState_QueryViewStatePreparing
			committedUp = append(committedUp, cmd.definition)
		}
		if target == viewpb.QueryViewState_QueryViewStateDown || target == viewpb.QueryViewState_QueryViewStateDropped {
			retired = append(retired, key)
		}
		if target == viewpb.QueryViewState_QueryViewStateDropped {
			first = viewpb.QueryViewState_QueryViewStateDown
		}
		command := f.command(ctx, key, cmd, first)
		if first == viewpb.QueryViewState_QueryViewStatePreparing {
			if !f.resubscribe {
				preparing = append(preparing, command)
			}
		} else {
			retiring = append(retiring, command)
		}
	}
	f.mu.Unlock()
	// Never take a shard lock under f.mu. Shard callbacks acquire f.mu.
	f.handler.FenceCommittedUpViews(committedUp)
	for _, key := range retired {
		f.handler.ClearCommittedUpFence(key)
	}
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
	return nil
}

// drainApply waits for any in-flight follower continuation holding applyMu to
// finish after the watch context has been canceled.
func (f *replicaFollower) drainApply() {
	f.applyMu.Lock()
	f.applyMu.Unlock() //nolint:staticcheck // barrier against in-flight ApplyViews continuations
}

func (f *replicaFollower) command(ctx context.Context, key qviews.QueryViewKey, cmd *followerView, state viewpb.QueryViewState) handler.ApplyView {
	var def *viewpb.QueryViewOfShard
	if state == viewpb.QueryViewState_QueryViewStateDown && cmd.target == viewpb.QueryViewState_QueryViewStateDropped {
		// Reconciling a terminal removal (including a snapshot after a timed-out
		// Down) must stop lease renewals so active RO queries cannot pin the view.
		def = viewWithPreemptServingLease(cmd.definition)
	} else {
		def = proto.CloneOf(cmd.definition)
	}
	def.Meta.State = state
	view := qviews.NewQueryViewAtWorkNodeFromProto(def)
	return handler.ApplyView{View: view, OnReport: func(result qviews.QueryViewAtWorkNode) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if ctx.Err() != nil {
			return
		}
		current := f.current[key]
		local := viewpb.QueryViewState(result.State())
		// Release can finish between replacing f.current and installing the
		// new callback under the shard lock. Check the latest target here.
		if local == viewpb.QueryViewState_QueryViewStateDropped && current != nil && current.activating() {
			// Keep the target and its fence. Only a new subscription can
			// invalidate Ready/Up votes held by the writer for this instance.
			f.resubscribe = true
			f.signalLocked()
			return
		}
		if current != cmd {
			return
		}
		activate := cmd.activating()
		// A rejected activation can still have draining leases. It is not
		// a Down vote for a subsequent writer retirement.
		if !activate || local != viewpb.QueryViewState_QueryViewStateDown {
			f.queueLocked(key, local)
		}
		switch local {
		case viewpb.QueryViewState_QueryViewStateDropped:
			delete(f.current, key)
		case viewpb.QueryViewState_QueryViewStateDown:
			if activate || cmd.target == viewpb.QueryViewState_QueryViewStateDropped {
				go f.continueCommand(ctx, key, cmd, viewpb.QueryViewState_QueryViewStateDropped)
			}
		case viewpb.QueryViewState_QueryViewStateReady:
			if cmd.target == viewpb.QueryViewState_QueryViewStateUp {
				go f.continueCommand(ctx, key, cmd, cmd.target)
			}
		}
	}}
}

func (f *replicaFollower) continueCommand(ctx context.Context, key qviews.QueryViewKey, cmd *followerView, next viewpb.QueryViewState) {
	f.applyMu.Lock()
	defer f.applyMu.Unlock()
	f.mu.Lock()
	current := ctx.Err() == nil && f.current[key] == cmd
	f.mu.Unlock()
	if current {
		f.handler.ApplyViews([]handler.ApplyView{f.command(ctx, key, cmd, next)})
	}
}

func (f *replicaFollower) queueLocked(key qviews.QueryViewKey, state viewpb.QueryViewState) {
	f.pending[key] = &streamingpb.WALQueryViewReport{View: &viewpb.QueryViewKey{Shard: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()}, LocalState: state}
	f.signalLocked()
}

func (f *replicaFollower) signalLocked() {
	select {
	case f.changed <- struct{}{}:
	default:
	}
}

func (f *replicaFollower) nextRequest(ctx context.Context, buffer *replica.Buffer) (*streamingpb.WatchWALReplicaStateRequest, error) {
	for {
		f.mu.Lock()
		if f.resubscribe {
			f.resubscribe = false
			f.mu.Unlock()
			return nil, errReplicaWatchResubscribe
		}
		for k, r := range f.pending {
			delete(f.pending, k)
			f.mu.Unlock()
			return &streamingpb.WatchWALReplicaStateRequest{Request: &streamingpb.WatchWALReplicaStateRequest_ViewReport{ViewReport: r}}, nil
		}
		floor, changed := buffer.Floor()
		if f.sentFloor == nil || floor != *f.sentFloor {
			f.sentFloor = &floor
			f.mu.Unlock()
			return &streamingpb.WatchWALReplicaStateRequest{Request: &streamingpb.WatchWALReplicaStateRequest_BufferFloor{BufferFloor: &streamingpb.WALReplicaBufferFloor{TimeTick: floor}}}, nil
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
