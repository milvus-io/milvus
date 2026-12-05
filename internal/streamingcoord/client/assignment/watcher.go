package assignment

import (
	"context"
	"sync"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var ErrWatcherClosed = errors.New("watcher is closed")

// newWatcher creates a new watcher.
func newWatcher() *watcher {
	return &watcher{
		cond:        syncutil.NewContextCond(&sync.Mutex{}),
		highestTerm: make(map[string]int64),
		lastVersionedAssignment: types.VersionedStreamingNodeAssignments{
			Version:               typeutil.VersionInt64Pair{Global: -1, Local: -1},
			Assignments:           make(map[int64]types.StreamingNodeAssignment),
			ReplicateConfigHelper: nil,
		},
	}
}

// watcher is the watcher for assignment discovery.
type watcher struct {
	cond                        *syncutil.ContextCond
	sessions                    map[int64]*sessionutil.SessionRaw
	routes                      *types.VersionedStreamingNodeAssignments
	waitingForLegacyAssignments bool
	highestTerm                 map[string]int64
	lastVersionedAssignment     types.VersionedStreamingNodeAssignments
}

// hasCoordinatorAssignment reports whether the coordinator has sent its first snapshot.
func (w *watcher) hasCoordinatorAssignment() bool {
	version := w.lastVersionedAssignment.Version
	return version.Global != -1 || version.Local != -1
}

func (w *watcher) GetLatestStreamingVersion(ctx context.Context) (*streamingpb.StreamingVersion, error) {
	w.cond.L.Lock()
	for !w.hasCoordinatorAssignment() {
		if err := w.cond.Wait(ctx); err != nil {
			return nil, err
		}
	}
	last := w.lastVersionedAssignment.StreamingVersion
	w.cond.L.Unlock()
	return last, nil
}

func (w *watcher) GetLatestDiscover(ctx context.Context) (*types.VersionedStreamingNodeAssignments, error) {
	w.cond.L.Lock()
	for w.routes == nil || w.waitingForLegacyAssignments {
		if err := w.cond.Wait(ctx); err != nil {
			return nil, err
		}
	}
	last := w.routes
	w.cond.L.Unlock()
	return last, nil
}

// GetLatestReplicateConfiguration returns the replicate configuration of the
// latest assignment. It waits until an assignment has been received, and only
// for that: a nil ConfigHelper is a valid answer meaning "this cluster has no
// replication configured", which is the steady state of every cluster that has
// never been given one. Waiting for a non-nil helper would block forever there
// and surface as DEADLINE_EXCEEDED, indistinguishable from an unhealthy cluster.
func (w *watcher) GetLatestReplicateConfiguration(ctx context.Context) (*replicateutil.ConfigHelper, error) {
	w.cond.L.Lock()
	for !w.hasCoordinatorAssignment() {
		if err := w.cond.Wait(ctx); err != nil {
			return nil, err
		}
	}
	last := w.lastVersionedAssignment
	w.cond.L.Unlock()
	return last.ReplicateConfigHelper, nil
}

// AssignmentDiscover watches the assignment discovery.
func (w *watcher) AssignmentDiscover(ctx context.Context, cb func(*types.VersionedStreamingNodeAssignments) error) error {
	w.cond.L.Lock()
	for {
		if w.routes != nil {
			if err := cb(w.routes); err != nil {
				w.cond.L.Unlock()
				return err
			}
		}
		if err := w.cond.Wait(ctx); err != nil {
			return err
		}
	}
}

// Update updates the assignment.
func (w *watcher) Update(assignments types.VersionedStreamingNodeAssignments) {
	w.cond.LockAndBroadcast()
	if assignments.Version.GT(w.lastVersionedAssignment.Version) {
		w.lastVersionedAssignment = assignments
		w.refreshRoutes()
	}
	w.cond.L.Unlock()
}

func (w *watcher) updateSessions(sessions map[int64]*sessionutil.SessionRaw) {
	w.cond.LockAndBroadcast()
	defer w.cond.L.Unlock()
	w.sessions = sessions
	w.refreshRoutes()
}
