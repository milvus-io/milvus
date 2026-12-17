package qnview

import (
	"context"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/views/qviews"
	qvobserve "github.com/milvus-io/milvus/internal/views/qviews/observe"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// qnShardView manages all query view state machines for a single shard on a QueryNode.
// All public methods are concurrent-safe via the internal mutex.
type qnShardView struct {
	mu       sync.Mutex
	views    map[qviews.QueryViewVersion]*qnViewEntry
	segMgr   SegmentManager
	detached bool
	stopping bool
	onEmpty  func(*qnShardView) // called (under mu) when the last view entry is removed
}

// qnViewEntry pairs an ApplyView (carrying the OnReport callback) with its state machine.
type qnViewEntry struct {
	pin *viewCachePin
	handler.ApplyView
	sm                *QNQueryViewStateMachine
	queryRefs         int
	releasePending    bool
	releaseStarted    bool
	resourcesReleased bool
	dropped           chan struct{}
}

// ApplyViews applies a batch of coord-pushed views atomically.
// Preparing and Up views are processed first so new serving candidates are
// installed before older views are released.
func (s *qnShardView) ApplyViews(views []handler.ApplyView) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.detached {
		return false
	}

	for i := range views {
		state := views[i].View.State()
		if state == qviews.QueryViewStatePreparing || state == qviews.QueryViewStateUp {
			s.applyOneLocked(&views[i])
		}
	}
	for i := range views {
		state := views[i].View.State()
		if state != qviews.QueryViewStatePreparing && state != qviews.QueryViewStateUp {
			s.applyOneLocked(&views[i])
		}
	}
	return true
}

// applyOneLocked applies a single view. Caller must hold s.mu.
func (s *qnShardView) applyOneLocked(av *handler.ApplyView) {
	key := av.View.QueryViewKey()
	entry, exists := s.views[key.QueryViewVersion]
	pushedState := av.View.State()

	if !exists {
		switch pushedState {
		case qviews.QueryViewStatePreparing:
			if s.stopping {
				if av.OnReport != nil {
					pb := proto.Clone(av.View.IntoProto()).(*viewpb.QueryViewOfShard)
					pb.Meta.State = viewpb.QueryViewState_QueryViewStateUnrecoverable
					av.OnReport(qviews.NewQueryViewAtWorkNodeFromProto(pb))
				}
				return
			}
			// New Preparing view: create SM and acquire segments.
			qnView := av.View.(*qviews.QueryViewAtQueryNode)
			sm := NewQNQueryViewStateMachine(
				qnView.IntoProto().Meta,
				qnView.ViewOfQueryNode(),
			)
			entry = &qnViewEntry{ApplyView: *av, sm: sm, dropped: make(chan struct{})}
			s.views[key.QueryViewVersion] = entry
			qvobserve.Observe(context.TODO(), qvobserve.QueryNodeAcquireSegmentsEvent{View: key, SegmentCount: countViewSegments(qnView.ViewOfQueryNode())})

			// Tell SegmentManager to load segments. Callbacks will drive SM progress.
			meta := qnView.IntoProto().Meta
			if meta.GetPin() {
				entry.pin = newViewCachePin()
			}
			s.segMgr.Acquire(AcquireSegments{
				pin:  entry.pin,
				Key:  key,
				Meta: proto.Clone(meta).(*viewpb.QueryViewMeta),
				View: proto.Clone(qnView.ViewOfQueryNode()).(*viewpb.QueryViewOfQueryNode),
				OnPinError: func(err error) {
					s.mu.Lock()
					defer s.mu.Unlock()
					if s.views[key.QueryViewVersion] == entry && sm.State() == qviews.QueryViewStatePreparing {
						sm.pinErrorCode = merr.Code(err)
						sm.pendingReport = sm.buildReport()
						s.consumeReportAndCleanup(key, entry)
					}
				},
				OnReady: func(readySegments map[int64][]int64) {
					s.notifySegmentsReady(key.QueryViewVersion, readySegments)
				},
				OnUnrecoverable: func() {
					s.notifyUnrecoverable(key.QueryViewVersion)
				},
			})
		case qviews.QueryViewStateDropped:
			// View doesn't exist (e.g., QN restarted). Report Dropped immediately
			// so Coord can finish cleanup.
			if av.OnReport != nil {
				av.OnReport(av.View)
			}
		default:
			// View unknown to this node (e.g., state lost after restart).
			// Report Unrecoverable so Coord can generate a replacement view.
			if av.OnReport != nil {
				pb := av.View.IntoProto()
				pb.Meta.State = viewpb.QueryViewState(qviews.QueryViewStateUnrecoverable)
				av.OnReport(qviews.NewQueryViewAtWorkNodeFromProto(pb))
			}
		}
		return
	}

	// Unpin can arrive while this view still serves or prepares. Do not
	// wait for a replacement that may need space currently held by us.
	if entry.pin != nil && pushedState == qviews.QueryViewStatePreparing && !av.View.IntoProto().GetMeta().GetPin() {
		entry.pin.revoke()
		entry.sm.meta.Pin = false
	}

	// Existing view: replace callback and deliver coord push.
	entry.ApplyView = *av
	before := entry.sm.State()
	entry.sm.OnCoordStateDelivered(pushedState)
	qvobserve.Observe(context.TODO(), qvobserve.QueryNodeApplyCoordViewEvent{
		ViewStateTransition: qvobserve.ViewStateTransition{
			CollectionID: collectionIDForEntry(entry),
			View:         key,
			From:         before,
			To:           entry.sm.State(),
		},
	})
	s.consumeReportAndCleanup(key, entry)
}

// notifySegmentsReady is called by SegmentManager callback when segments
// have been loaded. Drives the SM from Preparing → Ready.
func (s *qnShardView) notifySegmentsReady(version qviews.QueryViewVersion, readySegments map[int64][]int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, exists := s.views[version]
	if !exists {
		return
	}

	key := entry.View.QueryViewKey()
	before := entry.sm.State()
	entry.sm.OnSegmentsReady(readySegments)
	qvobserve.Observe(context.TODO(), qvobserve.QueryNodeSegmentsReadyEvent{
		ViewStateTransition: qvobserve.ViewStateTransition{
			CollectionID: collectionIDForEntry(entry),
			View:         key,
			From:         before,
			To:           entry.sm.State(),
		},
		ReadySegmentCount: countReadySegments(readySegments),
	})
	s.consumeReportAndCleanup(entry.View.QueryViewKey(), entry)
}

// notifyUnrecoverable is called by SegmentManager callback when a fatal error
// occurs during segment loading.
func (s *qnShardView) notifyUnrecoverable(version qviews.QueryViewVersion) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, exists := s.views[version]
	if !exists {
		return
	}

	key := entry.View.QueryViewKey()
	before := entry.sm.State()
	entry.sm.OnUnrecoverable()
	qvobserve.Observe(context.TODO(), qvobserve.QueryNodeSegmentUnrecoverableEvent{
		ViewStateTransition: qvobserve.ViewStateTransition{
			CollectionID: collectionIDForEntry(entry),
			View:         key,
			From:         before,
			To:           entry.sm.State(),
		},
	})
	s.consumeReportAndCleanup(entry.View.QueryViewKey(), entry)
}

// notifyDropped is called by the SegmentManager Release callback when segment
// release completes. Drives the SM from Dropping → Dropped.
func (s *qnShardView) notifyDropped(version qviews.QueryViewVersion) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, exists := s.views[version]
	if !exists {
		return
	}

	key := entry.View.QueryViewKey()
	before := entry.sm.State()
	entry.resourcesReleased = true
	entry.sm.OnDropped()
	qvobserve.Observe(context.TODO(), qvobserve.QueryNodeReleaseDoneEvent{
		ViewStateTransition: qvobserve.ViewStateTransition{
			CollectionID: collectionIDForEntry(entry),
			View:         key,
			From:         before,
			To:           entry.sm.State(),
		},
	})
	s.consumeReportAndCleanup(entry.View.QueryViewKey(), entry)
}

// consumeReportAndCleanup drains pending report and release, invokes callbacks,
// and removes the entry if it has reached Dropped state.
// Caller must hold s.mu.
func (s *qnShardView) consumeReportAndCleanup(key qviews.QueryViewKey, entry *qnViewEntry) {
	if entry.sm.ConsumeRelease() {
		if entry.queryRefs > 0 {
			entry.releasePending = true
		} else {
			s.releaseQueryResourceLocked(key.QueryViewVersion, entry)
		}
	}
	report := entry.sm.ConsumeReport()
	if report != nil && entry.OnReport != nil {
		qvobserve.Observe(context.TODO(), qvobserve.QueryNodeReportViewEvent{View: entry.View.QueryViewKey(), State: qviews.QueryViewState(report.Meta.State)})
		entry.OnReport(qviews.NewQueryViewAtWorkNodeFromProto(report))
	}
	if entry.sm.State() == qviews.QueryViewStateDropped {
		delete(s.views, key.QueryViewVersion)
		close(entry.dropped)
		if len(s.views) == 0 && s.onEmpty != nil {
			s.detached = true
			s.onEmpty(s)
		}
	}
}

func (s *qnShardView) releaseQueryResourceLocked(version qviews.QueryViewVersion, entry *qnViewEntry) {
	entry.releasePending = false
	if entry.releaseStarted {
		if entry.resourcesReleased {
			entry.sm.OnDropped()
		}
		return
	}
	entry.releaseStarted = true
	qvobserve.Observe(context.TODO(), qvobserve.QueryNodeReleaseSegmentsEvent{View: entry.View.QueryViewKey()})
	s.segMgr.Release(ReleaseSegments{Key: entry.View.QueryViewKey(), OnDropped: func() { s.notifyDropped(version) }})
}

func countReadySegments(readySegments map[int64][]int64) int {
	total := 0
	for _, segmentIDs := range readySegments {
		total += len(segmentIDs)
	}
	return total
}

func collectionIDForEntry(entry *qnViewEntry) int64 {
	return entry.sm.Meta().GetCollectionId()
}

func countViewSegments(view *viewpb.QueryViewOfQueryNode) int {
	total := 0
	for _, partition := range view.GetPartitions() {
		total += len(partition.GetSegmentIds())
	}
	return total
}
