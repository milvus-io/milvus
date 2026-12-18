package assignment

import (
	"cmp"
	"context"
	"slices"
	"sync"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/discoverer"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func NewWatcher(r resolver.Resolver) Watcher {
	ctx, cancel := context.WithCancel(context.Background())
	w := &watcherImpl{
		ctx:         ctx,
		cancel:      cancel,
		r:           r,
		cond:        *syncutil.NewContextCond(&sync.Mutex{}),
		assignments: make(map[string]types.PChannelInfoAssigned),
	}
	go w.execute()
	return w
}

// watcherImpl is the implementation of the assignment watcher.
type watcherImpl struct {
	closed      bool
	ctx         context.Context
	cancel      context.CancelFunc
	r           resolver.Resolver
	cond        syncutil.ContextCond
	revision    uint64
	replicas    map[string][]types.PChannelInfoAssigned
	assignments map[string]types.PChannelInfoAssigned // map pchannel to node.
}

// execute starts the watcher.
func (w *watcherImpl) execute() {
	mlog.Info(w.ctx, "assignment watcher start")
	var err error
	defer func() {
		w.cond.LockAndBroadcast()
		w.closed = true
		w.cond.L.Unlock()
		mlog.Info(w.ctx, "assignment watcher close", mlog.Err(err))
	}()

	// error can be ignored here, error is always cancel by watcher's close as expected.
	// otherwise, the resolver's close is unexpected.
	err = w.r.Watch(w.ctx, func(state discoverer.VersionedState) error {
		w.updateAssignment(state)
		return nil
	})
}

// updateAssignment updates the assignment.
func (w *watcherImpl) updateAssignment(state discoverer.VersionedState) {
	newAssignments := make(map[string]types.PChannelInfoAssigned)
	replicas := make(map[string][]types.PChannelInfoAssigned)
	for _, assignments := range state.ChannelAssignmentInfo() {
		for _, pChannelInfo := range assignments.Channels {
			newAssignments[pChannelInfo.Name] = types.PChannelInfoAssigned{
				Channel: pChannelInfo,
				Node:    assignments.NodeInfo,
			}
			replicas[pChannelInfo.Name] = append(replicas[pChannelInfo.Name], newAssignments[pChannelInfo.Name])
		}
		for name, ch := range assignments.ReadOnlyChannels {
			replicas[name] = append(replicas[name], types.PChannelInfoAssigned{Channel: ch, Node: assignments.NodeInfo})
		}
	}
	for _, routes := range replicas {
		slices.SortFunc(routes, func(a, b types.PChannelInfoAssigned) int {
			return cmp.Compare(a.Node.ServerID, b.Node.ServerID)
		})
	}
	w.cond.LockAndBroadcast()
	w.revision++
	w.replicas = replicas
	w.assignments = newAssignments
	w.cond.L.Unlock()
}

// Get gets the current pchannel assignment.
func (w *watcherImpl) Get(ctx context.Context, channel string) *types.PChannelInfoAssigned {
	w.cond.L.Lock()
	defer w.cond.L.Unlock()

	if info, ok := w.assignments[channel]; ok {
		return &info
	}
	return nil
}

func (w *watcherImpl) GetAllReplicas(ctx context.Context, channel string) []types.PChannelInfoAssigned {
	routes, _ := w.SnapshotReplicas(ctx, channel)
	return routes
}

func (w *watcherImpl) SnapshotReplicas(_ context.Context, channel string) ([]types.PChannelInfoAssigned, uint64) {
	w.cond.L.Lock()
	defer w.cond.L.Unlock()
	return slices.Clone(w.replicas[channel]), w.revision
}

func (w *watcherImpl) WatchRevision(ctx context.Context, revision uint64) error {
	w.cond.L.Lock()
	for !w.closed && w.revision == revision {
		if err := w.cond.Wait(ctx); err != nil {
			return err // Wait unlocks on error.
		}
	}
	closed := w.closed
	w.cond.L.Unlock()
	if closed {
		return context.Canceled
	}
	return nil
}

func (w *watcherImpl) HasReplica(_ context.Context, channel string, serverID, replicaID int64) bool {
	w.cond.L.Lock()
	defer w.cond.L.Unlock()
	return slices.ContainsFunc(w.replicas[channel], func(r types.PChannelInfoAssigned) bool {
		return r.Node.ServerID == serverID && r.Channel.WALReplicaID == replicaID
	})
}

// Watch watches the channel assignment.
func (w *watcherImpl) Watch(ctx context.Context, channel string, previous *types.PChannelInfoAssigned) error {
	w.cond.L.Lock()

	term := types.InitialTerm
	if previous != nil {
		term = previous.Channel.Term
	}

	for {
		if w.closed {
			w.cond.L.Unlock()
			return context.Canceled
		}
		if info, ok := w.assignments[channel]; ok {
			if info.Channel.Term > term {
				break
			}
		}
		if err := w.cond.Wait(ctx); err != nil {
			return err
		}
	}
	w.cond.L.Unlock()
	return nil
}

// Close closes the watcher.
func (w *watcherImpl) Close() {
	w.cancel()
}
