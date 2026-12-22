package snview

import (
	"context"
	"reflect"
	"sync"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

type pchannelWALProvider interface {
	GetAvailableWAL(channel types.PChannelInfo) (wal.WAL, error)
}

var _ viewpb.ViewSyncServiceServer = (*PChannelViewSyncServer)(nil)

type pchannelSyncServerEntry struct {
	term     int64
	handler  handler.QueryViewHandler
	server   *handler.ViewSyncServer
	replaced chan struct{}
}

type pchannelSyncSlot struct {
	mu       sync.Mutex
	entry    *pchannelSyncServerEntry
	refs     int  // protected by PChannelViewSyncServer.mu
	hasEntry bool // protected by PChannelViewSyncServer.mu
}

type PChannelViewSyncServer struct {
	viewpb.UnimplementedViewSyncServiceServer

	walManager         pchannelWALProvider
	coordOwnerResolver handler.CoordOwnerResolver

	mu                    sync.Mutex
	slots                 map[string]*pchannelSyncSlot
	observedEpoch         uint64
	observedSupportsEpoch bool
	observedHasOwner      bool
}

func NewPChannelViewSyncServer(walManager pchannelWALProvider) *PChannelViewSyncServer {
	return NewPChannelViewSyncServerWithCoordResolver(walManager, nil)
}

func NewPChannelViewSyncServerWithCoordResolver(walManager pchannelWALProvider, resolver handler.CoordOwnerResolver) *PChannelViewSyncServer {
	return &PChannelViewSyncServer{
		walManager:         walManager,
		coordOwnerResolver: resolver,
	}
}

// AdvanceObservedCoord propagates a newly observed active MixCoord election (or
// empty snapshot / lease deletion with hasOwner=false) to all resident pchannel
// ViewSyncServers without holding s.mu or slot.mu while acquiring
// ViewSyncServer.applyMu.
func (s *PChannelViewSyncServer) AdvanceObservedCoord(liveEpoch uint64, supportsEpoch bool, hasOwner bool) {
	if liveEpoch == 0 {
		return
	}
	requiresEpoch := !hasOwner || supportsEpoch
	s.mu.Lock()
	curRequiresEpoch := !s.observedHasOwner || s.observedSupportsEpoch
	if liveEpoch > s.observedEpoch || (liveEpoch == s.observedEpoch && requiresEpoch && !curRequiresEpoch) {
		s.observedEpoch = liveEpoch
		s.observedSupportsEpoch = supportsEpoch
		s.observedHasOwner = hasOwner
	}
	slots := make([]*pchannelSyncSlot, 0, len(s.slots))
	for _, slot := range s.slots {
		slots = append(slots, slot)
	}
	s.mu.Unlock()

	servers := make([]*handler.ViewSyncServer, 0, len(slots))
	for _, slot := range slots {
		slot.mu.Lock()
		if slot.entry != nil {
			servers = append(servers, slot.entry.server)
		}
		slot.mu.Unlock()
	}
	for _, srv := range servers {
		srv.AdvanceObservedCoord(liveEpoch, supportsEpoch, hasOwner)
	}
}

func (s *PChannelViewSyncServer) SyncQueryView(stream viewpb.ViewSyncService_SyncQueryViewServer) error {
	pchannel, err := handler.DecodeQueryViewPChannelFromIncomingContext(stream.Context())
	if err != nil {
		return err
	}
	if pchannel.Term <= 0 {
		return viewerror.NewNotPrimaryError("query view control stream requires a writer term")
	}
	rawWAL, err := s.walManager.GetAvailableWAL(pchannel)
	if err != nil {
		return err
	}
	provider, ok := wal.Unwrap(rawWAL).(QueryViewHandlerProvider)
	if !ok {
		return viewerror.NewUnknownError("local WAL for pchannel %s does not implement query view sync", pchannel.Name)
	}
	queryViewHandler := provider.QueryViewHandler()
	srv, err := s.resolveSyncServer(pchannel, rawWAL, queryViewHandler)
	if err != nil {
		return err
	}
	return srv.SyncQueryViewUntil(stream, rawWAL.Unavailable())
}

func (s *PChannelViewSyncServer) acquireSlot(name string) *pchannelSyncSlot {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.slots == nil {
		s.slots = make(map[string]*pchannelSyncSlot)
	}
	slot := s.slots[name]
	if slot == nil {
		slot = &pchannelSyncSlot{}
		s.slots[name] = slot
	}
	slot.refs++
	return slot
}

func (s *PChannelViewSyncServer) releaseSlot(name string, slot *pchannelSyncSlot) {
	s.mu.Lock()
	slot.refs--
	if slot.refs == 0 && !slot.hasEntry && s.slots[name] == slot {
		delete(s.slots, name)
	}
	s.mu.Unlock()
}

func isWALUnavailable(w wal.WAL) bool {
	if w == nil {
		return true
	}
	ch := w.Unavailable()
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func (s *PChannelViewSyncServer) resolveSyncServer(
	pchannel types.PChannelInfo,
	rawWAL wal.WAL,
	queryViewHandler handler.QueryViewHandler,
) (*handler.ViewSyncServer, error) {
	slot := s.acquireSlot(pchannel.Name)
	defer s.releaseSlot(pchannel.Name, slot)

	slot.mu.Lock()
	if slot.entry != nil {
		if slot.entry.term > pchannel.Term {
			activeTerm := slot.entry.term
			slot.mu.Unlock()
			return nil, viewerror.NewNotPrimaryError(
				"stale query view control stream term %d < %d for pchannel %s",
				pchannel.Term, activeTerm, pchannel.Name,
			)
		}
		if slot.entry.term == pchannel.Term && sameQueryViewHandler(slot.entry.handler, queryViewHandler) {
			if isWALUnavailable(rawWAL) {
				slot.mu.Unlock()
				return nil, viewerror.NewNotPrimaryError("local WAL for pchannel %s term %d is unavailable", pchannel.Name, pchannel.Term)
			}
			srv := slot.entry.server
			slot.mu.Unlock()
			return srv, nil
		}
	}

	// Re-verify live WAL ownership inside the per-pchannel slot lock before
	// installing or replacing the slot entry so a paused stale lookup can never
	// close or overwrite a newer term/handler's ViewSyncServer.
	if isWALUnavailable(rawWAL) {
		slot.mu.Unlock()
		return nil, viewerror.NewNotPrimaryError("local WAL for pchannel %s term %d is unavailable", pchannel.Name, pchannel.Term)
	}
	curWAL, err := s.walManager.GetAvailableWAL(pchannel)
	if err != nil {
		slot.mu.Unlock()
		return nil, err
	}
	if isWALUnavailable(curWAL) {
		slot.mu.Unlock()
		return nil, viewerror.NewNotPrimaryError("local WAL for pchannel %s term %d is unavailable", pchannel.Name, pchannel.Term)
	}
	curProvider, ok := wal.Unwrap(curWAL).(QueryViewHandlerProvider)
	if !ok {
		slot.mu.Unlock()
		return nil, viewerror.NewUnknownError("local WAL for pchannel %s does not implement query view sync", pchannel.Name)
	}
	if !sameQueryViewHandler(curProvider.QueryViewHandler(), queryViewHandler) {
		slot.mu.Unlock()
		return nil, viewerror.NewNotPrimaryError("stale query view handler for pchannel %s term %d", pchannel.Name, pchannel.Term)
	}

	prev := slot.entry
	var resolver handler.CoordOwnerResolver
	if s.coordOwnerResolver != nil {
		resolver = func(ctx context.Context) (uint64, bool, bool, error) {
			liveEpoch, supportsEpoch, hasOwner, err := s.coordOwnerResolver(ctx)
			if err == nil && liveEpoch > 0 {
				// Propagate any slot probe observation (election, upgrade, or empty
				// snapshot) to the shared PChannelViewSyncServer watermark and all
				// resident slots so cross-slot fencing never waits for the watch loop.
				s.AdvanceObservedCoord(liveEpoch, supportsEpoch, hasOwner)
			}
			return liveEpoch, supportsEpoch, hasOwner, err
		}
	}
	srv := handler.NewViewSyncServerWithCoordResolver(&pchannelScopedQueryViewHandler{
		pchannel: pchannel.Name,
		handler:  queryViewHandler,
	}, resolver)
	s.mu.Lock()
	obsEpoch, obsSupports, obsHasOwner := s.observedEpoch, s.observedSupportsEpoch, s.observedHasOwner
	slot.hasEntry = true
	if unavailable := curWAL.Unavailable(); unavailable != nil {
		// Hold a slot reference for the watcher so s.slots[pchannel.Name] is
		// cleaned up only after this entry is removed or replaced.
		slot.refs++
		s.mu.Unlock()
		srv.AdvanceObservedCoord(obsEpoch, obsSupports, obsHasOwner)
		entry := &pchannelSyncServerEntry{
			term:     pchannel.Term,
			handler:  queryViewHandler,
			server:   srv,
			replaced: make(chan struct{}),
		}
		slot.entry = entry
		go func() {
			defer s.releaseSlot(pchannel.Name, slot)
			select {
			case <-unavailable:
				s.removeEntryIfSame(slot, entry)
			case <-entry.replaced:
			}
		}()
	} else {
		s.mu.Unlock()
		srv.AdvanceObservedCoord(obsEpoch, obsSupports, obsHasOwner)
		slot.entry = &pchannelSyncServerEntry{
			term:     pchannel.Term,
			handler:  queryViewHandler,
			server:   srv,
			replaced: make(chan struct{}),
		}
	}
	slot.mu.Unlock()

	// Retire the superseded entry OUTSIDE both s.mu and slot.mu.
	if prev != nil {
		close(prev.replaced)
		prev.server.CloseActiveStream()
	}
	return srv, nil
}

func (s *PChannelViewSyncServer) removeEntryIfSame(slot *pchannelSyncSlot, entry *pchannelSyncServerEntry) {
	slot.mu.Lock()
	removed := slot.entry == entry
	if removed {
		slot.entry = nil
		s.mu.Lock()
		slot.hasEntry = false
		s.mu.Unlock()
	}
	slot.mu.Unlock()
	if removed {
		entry.server.CloseActiveStream()
	}
}

func sameQueryViewHandler(a, b handler.QueryViewHandler) bool {
	if a == nil || b == nil {
		return a == b
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb || !ta.Comparable() {
		return false
	}
	return a == b
}

type pchannelScopedQueryViewHandler struct {
	pchannel string
	handler  handler.QueryViewHandler
}

func (h *pchannelScopedQueryViewHandler) TakeViewFeedback() qviews.ViewFeedbackWindow {
	return h.handler.TakeViewFeedback()
}

func (h *pchannelScopedQueryViewHandler) ViewFeedbackReady() <-chan struct{} {
	return h.handler.ViewFeedbackReady()
}

func (h *pchannelScopedQueryViewHandler) ApplyViews(views []handler.ApplyView) {
	var matched []handler.ApplyView
	for _, view := range views {
		shardID := view.View.ShardID()
		if shardID == (qviews.ShardID{}) || funcutil.ToPhysicalChannel(shardID.VChannel) != h.pchannel {
			reportUnrecoverable([]handler.ApplyView{view})
			continue
		}
		matched = append(matched, view)
	}
	if len(matched) == 0 {
		return
	}
	if h.handler == nil {
		reportUnrecoverable(matched)
		return
	}
	h.handler.ApplyViews(matched)
}
