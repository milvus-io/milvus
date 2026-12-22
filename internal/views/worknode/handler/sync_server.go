package handler

import (
	"context"
	"io"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// CoordOwnerResolver resolves the currently active coordinator's etcd
// activation revision (liveEpoch), whether it advertises QueryView sync stream
// epoch metadata capability (supportsEpoch), and whether an active coordinator
// key is currently present (hasOwner). When hasOwner is false, liveEpoch carries
// the empty snapshot revision (if > 0) so the server can still advance its floor
// and revoke superseded streams. It is consulted ONLY for untagged (legacy)
// streams so upgraded streams incur zero etcd lookups.
type CoordOwnerResolver func(ctx context.Context) (liveEpoch uint64, supportsEpoch bool, hasOwner bool, err error)

// ViewSyncServer implements the server side of the ViewSyncService.SyncQueryView
// bidirectional streaming RPC. It receives query views from the coordinator,
// delegates them to a QueryViewHandler, and sends back sync reports.
type ViewSyncServer struct {
	viewpb.UnimplementedViewSyncServiceServer
	handler            QueryViewHandler
	coordOwnerResolver CoordOwnerResolver

	// applyMu serializes stream registration and ApplyViews execution so a
	// superseded stream can never replay a stale command or overwrite the
	// active stream's OnReport callbacks after a newer stream takes over.
	applyMu sync.Mutex

	// stateMu is a leaf mutex protecting stream fencing state.
	// Strict lock hierarchy: applyMu -> stateMu (NEVER acquire applyMu while
	// holding stateMu, and NEVER perform I/O or invoke handler callbacks while
	// holding stateMu). AdvanceObservedCoord, CloseActiveStream, and
	// unregisterStream acquire only stateMu so cross-slot revocation never
	// blocks behind a slow handler.ApplyViews call.
	stateMu            sync.Mutex
	closed             bool
	activeStreamGen    uint64
	activeClose        chan struct{}
	legacyCloses       map[chan struct{}]struct{}
	maxCoordEpoch      uint64
	maxStreamSeq       uint64
	ownerRequiresEpoch bool
}

// NewViewSyncServer creates a new ViewSyncServer with the given handler.
func NewViewSyncServer(handler QueryViewHandler) *ViewSyncServer {
	return NewViewSyncServerWithCoordResolver(handler, nil)
}

// NewViewSyncServerWithCoordResolver creates a ViewSyncServer that verifies
// untagged (legacy) stream takeovers against the currently active coordinator
// in etcd without performing etcd I/O on upgraded streams or under applyMu.
func NewViewSyncServerWithCoordResolver(handler QueryViewHandler, resolver CoordOwnerResolver) *ViewSyncServer {
	return &ViewSyncServer{
		handler:            handler,
		coordOwnerResolver: resolver,
	}
}

// closeActiveStreamsLocked closes and clears the active upgraded stream and all
// active anonymous legacy streams. Must be called with stateMu held.
func (s *ViewSyncServer) closeActiveStreamsLocked() {
	if s.activeClose != nil {
		close(s.activeClose)
		s.activeClose = nil
	}
	for ch := range s.legacyCloses {
		close(ch)
		delete(s.legacyCloses, ch)
	}
}

// AdvanceObservedCoord monotonically advances the observed active coordinator
// epoch floor and revokes any active stream belonging to a superseded epoch.
// When hasOwner is false, liveEpoch represents an empty snapshot or lease
// deletion revision and requiresEpoch is forced to true so no untagged legacy
// stream can claim that revision as an active legacy owner. Acquires only leaf
// stateMu (never blocks on slow ApplyViews) and never performs I/O.
func (s *ViewSyncServer) AdvanceObservedCoord(liveEpoch uint64, supportsEpoch bool, hasOwner bool) {
	if liveEpoch == 0 {
		return
	}
	s.stateMu.Lock()
	s.advanceObservedCoordLocked(liveEpoch, supportsEpoch, hasOwner)
	s.stateMu.Unlock()
}

func (s *ViewSyncServer) advanceObservedCoordLocked(liveEpoch uint64, supportsEpoch bool, hasOwner bool) {
	requiresEpoch := !hasOwner || supportsEpoch
	if liveEpoch > s.maxCoordEpoch || (liveEpoch == s.maxCoordEpoch && requiresEpoch && !s.ownerRequiresEpoch) {
		s.maxCoordEpoch = liveEpoch
		s.maxStreamSeq = 0
		s.ownerRequiresEpoch = requiresEpoch
		s.activeStreamGen++
		s.closeActiveStreamsLocked()
	}
}

// CloseActiveStream fences and signals closure to any currently active or
// delayed stream on this server (e.g. when a pchannel rotates WAL term).
func (s *ViewSyncServer) CloseActiveStream() {
	s.stateMu.Lock()
	s.closed = true
	s.activeStreamGen++
	s.closeActiveStreamsLocked()
	s.stateMu.Unlock()
}

func (s *ViewSyncServer) registerStream(ctx context.Context) (uint64, chan struct{}, error) {
	id, hasID := DecodeQueryViewSyncStreamFromIncomingContext(ctx)

	var (
		liveEpoch     uint64
		supportsEpoch bool
		hasOwner      bool
		resolveErr    error
	)
	if !hasID && s.coordOwnerResolver != nil {
		// Resolve active MixCoord ownership OUTSIDE applyMu and stateMu so etcd
		// I/O never blocks ApplyViews or upgraded stream registration.
		liveEpoch, supportsEpoch, hasOwner, resolveErr = s.coordOwnerResolver(ctx)
	}

	s.applyMu.Lock()
	defer s.applyMu.Unlock()

	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	if s.closed {
		return 0, nil, grpcstatus.Errorf(codes.Aborted, "query view sync server closed")
	}

	if hasID {
		if id.CoordEpoch < s.maxCoordEpoch || (id.CoordEpoch == s.maxCoordEpoch && id.Seq <= s.maxStreamSeq) {
			return 0, nil, grpcstatus.Errorf(
				codes.Aborted,
				"stale query view sync stream: epoch=%d seq=%d <= active epoch=%d seq=%d",
				id.CoordEpoch, id.Seq, s.maxCoordEpoch, s.maxStreamSeq,
			)
		}
		s.maxCoordEpoch = id.CoordEpoch
		s.maxStreamSeq = id.Seq
		s.ownerRequiresEpoch = true
		s.activeStreamGen++
		gen := s.activeStreamGen
		s.closeActiveStreamsLocked()
		superseded := make(chan struct{})
		s.activeClose = superseded
		return gen, superseded, nil
	}

	if s.coordOwnerResolver != nil {
		if resolveErr != nil {
			return 0, nil, grpcstatus.Errorf(
				codes.Unavailable,
				"cannot verify active coordinator for untagged query view sync stream: %v",
				resolveErr,
			)
		}
		// Advance the floor immediately whenever etcd reports a newer election
		// or an empty snapshot revision (hasOwner=false), revoking any lingering
		// stream from a superseded epoch.
		if liveEpoch > 0 {
			s.advanceObservedCoordLocked(liveEpoch, supportsEpoch, hasOwner)
		}
		if !hasOwner || liveEpoch == 0 {
			return 0, nil, grpcstatus.Errorf(codes.Aborted, "untagged query view sync stream rejected: no active coordinator")
		}
		if supportsEpoch || s.ownerRequiresEpoch {
			return 0, nil, grpcstatus.Errorf(
				codes.Aborted,
				"untagged query view sync stream rejected: active coordinator epoch=%d requires epoch metadata",
				s.maxCoordEpoch,
			)
		}
		if liveEpoch < s.maxCoordEpoch {
			return 0, nil, grpcstatus.Errorf(
				codes.Aborted,
				"stale untagged query view sync stream: live epoch=%d < active epoch=%d",
				liveEpoch, s.maxCoordEpoch,
			)
		}
		// Compatibility boundary: anonymous legacy builds carry no caller identity
		// on the wire, so same-epoch legacy streams keep baseline non-exclusive
		// behavior (neither preempting nor locking out a concurrent legacy peer)
		// until an election advance, lease deletion, or upgraded Coord takeover
		// revokes all streams in legacyCloses.
		gen := s.activeStreamGen
		superseded := make(chan struct{})
		if s.legacyCloses == nil {
			s.legacyCloses = make(map[chan struct{}]struct{})
		}
		s.legacyCloses[superseded] = struct{}{}
		return gen, superseded, nil
	}

	if s.ownerRequiresEpoch || s.maxCoordEpoch > 0 {
		// Without a resolver to verify legacy coordinator takeover, fail closed
		// once an epoch-tagged coordinator owns this server.
		return 0, nil, grpcstatus.Errorf(
			codes.Aborted,
			"stale untagged query view sync stream rejected by epoch=%d",
			s.maxCoordEpoch,
		)
	}

	s.activeStreamGen++
	gen := s.activeStreamGen
	s.closeActiveStreamsLocked()
	superseded := make(chan struct{})
	s.activeClose = superseded
	return gen, superseded, nil
}

func (s *ViewSyncServer) unregisterStream(superseded chan struct{}) {
	s.stateMu.Lock()
	if s.activeClose == superseded {
		s.activeClose = nil
	}
	delete(s.legacyCloses, superseded)
	s.stateMu.Unlock()
}

// SyncQueryView implements viewpb.ViewSyncServiceServer.
// It runs a recv loop in the current goroutine and a send loop in a background goroutine.
// All stream.Send calls are serialized through the send loop to ensure thread safety.
func (s *ViewSyncServer) SyncQueryView(stream viewpb.ViewSyncService_SyncQueryViewServer) error {
	return s.SyncQueryViewUntil(stream, nil)
}

// SyncQueryViewUntil runs SyncQueryView and sends a close response when closeSignal
// is closed. The client is expected to close its send side after receiving the
// close response so the server recv loop can exit.
func (s *ViewSyncServer) SyncQueryViewUntil(stream viewpb.ViewSyncService_SyncQueryViewServer, closeSignal <-chan struct{}) error {
	ctx := stream.Context()
	gen, superseded, err := s.registerStream(ctx)
	if err != nil {
		return err
	}
	defer s.unregisterStream(superseded)

	pending := newPendingReports()

	closeWatcherDone := make(chan struct{})
	go func() {
		select {
		case <-closeSignal:
			pending.SetCloseResponse()
		case <-superseded:
			pending.SetCloseResponse()
		case <-closeWatcherDone:
		case <-ctx.Done():
		}
	}()
	defer close(closeWatcherDone)

	// Start send loop goroutine — the only goroutine that calls stream.Send.
	sendDone := make(chan struct{})
	go func() {
		defer close(sendDone)
		s.sendLoop(ctx, stream, pending)
	}()

	// Recv loop: receive views from coord, apply them, update pending reports.
	err = s.recvLoop(stream, pending, gen)

	// Close pending to unblock the send loop so it can drain and exit.
	pending.Close()
	<-sendDone
	return err
}

// sendLoop is the only goroutine that calls stream.Send.
// It waits for pending reports to become available and sends them.
// Exits when ctx is canceled, a close response is sent, or pending is closed.
func (s *ViewSyncServer) sendLoop(
	ctx context.Context,
	stream viewpb.ViewSyncService_SyncQueryViewServer,
	pending *pendingReports,
) {
	timer := time.NewTimer(qviews.ViewFeedbackInterval)
	defer timer.Stop()
	sizeReady := s.handler.ViewFeedbackReady()
	feedbackReady := sizeReady
	lastFeedbackTake := time.Now()
	if s.sendViewFeedback(stream, pending) {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			lastFeedbackTake = time.Now()
			timer.Reset(qviews.ViewFeedbackInterval)
			if s.sendViewFeedback(stream, pending) {
				return
			}
			feedbackReady = sizeReady
		case <-feedbackReady:
			// Coalesce size notifications until the next allowed take. Keep
			// serving state reports while the timer enforces the minimum gap.
			feedbackReady = nil
			timer.Reset(max(0, time.Until(lastFeedbackTake.Add(qviews.ViewFeedbackMinInterval))))
		case _, ok := <-pending.Ready():
			// Drain pending reports regardless of whether the channel is
			// still open or was closed (final drain before exit).
			closing, err := s.sendPendingReports(stream, pending)
			if err != nil || closing || !ok {
				return
			}
		}
	}
}

// sendViewFeedback runs only in sendLoop. Return true when sending must stop.
func (s *ViewSyncServer) sendViewFeedback(stream viewpb.ViewSyncService_SyncQueryViewServer, pending *pendingReports) bool {
	window := s.handler.TakeViewFeedback()
	batch := make([]*viewpb.ViewFeedback, 0, min(256, len(window.Shards)))
	sendBatch := func() bool {
		// State/close reports take precedence between bounded feedback batches.
		select {
		case <-stream.Context().Done():
			return true
		case _, ok := <-pending.Ready():
			closing, err := s.sendPendingReports(stream, pending)
			if !ok || closing || err != nil {
				return true
			}
		default:
		}
		err := stream.Send(&viewpb.SyncResponse{Response: &viewpb.SyncResponse_ViewFeedback{ViewFeedback: &viewpb.ViewFeedbackReport{
			Shards: batch, WindowStartUnixNanos: window.StartUnixNanos, WindowEndUnixNanos: window.EndUnixNanos,
		}}})
		// Detached windows are best effort; never restore or replay them.
		return err != nil
	}
	for id, sample := range window.Shards {
		batch = append(batch, &viewpb.ViewFeedback{ShardId: id.IntoProto(), RequestCount: sample.RequestCount, LastAccessUnixNanos: sample.LastAccessUnixNanos})
		if len(batch) == 256 {
			if sendBatch() {
				return true
			}
			batch = make([]*viewpb.ViewFeedback, 0, 256)
		}
	}
	return len(batch) > 0 && sendBatch()
}

// sendPendingReports drains all pending reports and sends them on the stream.
// Returns closing=true if a close response was sent.
func (s *ViewSyncServer) sendPendingReports(
	stream viewpb.ViewSyncService_SyncQueryViewServer,
	pending *pendingReports,
) (closing bool, err error) {
	protos, closing := pending.Drain()
	if len(protos) > 0 {
		if err := stream.Send(&viewpb.SyncResponse{
			Response: &viewpb.SyncResponse_Views{
				Views: &viewpb.SyncQueryViewsResponse{
					QueryViews: protos,
				},
			},
		}); err != nil {
			mlog.Warn(stream.Context(), "ViewSyncServer: failed to send reports", mlog.Err(err))
			return false, err
		}
	}
	if closing {
		if err := stream.Send(&viewpb.SyncResponse{
			Response: &viewpb.SyncResponse_Close{
				Close: &viewpb.SyncCloseResponse{},
			},
		}); err != nil {
			mlog.Warn(stream.Context(), "ViewSyncServer: failed to send close response", mlog.Err(err))
			return false, err
		}
	}
	return closing, nil
}

// recvLoop receives SyncRequests from the coordinator and processes them.
func (s *ViewSyncServer) recvLoop(
	stream viewpb.ViewSyncService_SyncQueryViewServer,
	pending *pendingReports,
	gen uint64,
) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				return nil
			}
			mlog.Warn(stream.Context(), "ViewSyncServer: stream recv failed", mlog.Err(err))
			return err
		}

		switch r := req.GetRequest().(type) {
		case *viewpb.SyncRequest_Views:
			if !s.handleViewsRequest(gen, pending, r.Views) {
				return grpcstatus.Errorf(codes.Aborted, "query view sync stream superseded")
			}
		case *viewpb.SyncRequest_Close:
			// Graceful close: write close response through pending so
			// the send loop serializes it after any buffered reports.
			pending.SetCloseResponse()
			return nil
		}
	}
}

// handleViewsRequest processes a SyncQueryViewsRequest: converts protos to ApplyViews,
// verifies this stream is still the active generation under applyMu, and calls the
// handler atomically so a superseded stream cannot replay stale commands or overwrite
// the active stream's callbacks.
func (s *ViewSyncServer) handleViewsRequest(
	gen uint64,
	pending *pendingReports,
	viewsReq *viewpb.SyncQueryViewsRequest,
) bool {
	applyViews := make([]ApplyView, 0, len(viewsReq.QueryViews))
	for _, pb := range viewsReq.QueryViews {
		view := qviews.NewQueryViewAtWorkNodeFromProto(pb)
		applyViews = append(applyViews, ApplyView{
			View: view,
			OnReport: func(report qviews.QueryViewAtWorkNode) {
				// Non-blocking: updates the latest state for this view key
				// and signals the send loop.
				pending.Update(report)
			},
		})
	}

	s.applyMu.Lock()
	s.stateMu.Lock()
	valid := !s.closed && s.activeStreamGen == gen
	s.stateMu.Unlock()
	if !valid {
		s.applyMu.Unlock()
		return false
	}
	s.handler.ApplyViews(applyViews)
	s.applyMu.Unlock()
	return true
}
