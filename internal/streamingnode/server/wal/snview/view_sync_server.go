package snview

import (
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
	term    int64
	handler handler.QueryViewHandler
	server  *handler.ViewSyncServer
}

type PChannelViewSyncServer struct {
	viewpb.UnimplementedViewSyncServiceServer

	walManager pchannelWALProvider

	mu      sync.Mutex
	servers map[string]*pchannelSyncServerEntry
}

func NewPChannelViewSyncServer(walManager pchannelWALProvider) *PChannelViewSyncServer {
	return &PChannelViewSyncServer{
		walManager: walManager,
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
	return s.syncServerForPChannel(pchannel, queryViewHandler).SyncQueryViewUntil(stream, rawWAL.Unavailable())
}

func (s *PChannelViewSyncServer) syncServerForPChannel(pchannel types.PChannelInfo, queryViewHandler handler.QueryViewHandler) *handler.ViewSyncServer {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.servers == nil {
		s.servers = make(map[string]*pchannelSyncServerEntry)
	}
	if entry := s.servers[pchannel.Name]; entry != nil && entry.term == pchannel.Term && sameQueryViewHandler(entry.handler, queryViewHandler) {
		return entry.server
	}
	if prev := s.servers[pchannel.Name]; prev != nil {
		prev.server.CloseActiveStream()
	}
	srv := handler.NewViewSyncServer(&pchannelScopedQueryViewHandler{
		pchannel: pchannel.Name,
		handler:  queryViewHandler,
	})
	s.servers[pchannel.Name] = &pchannelSyncServerEntry{
		term:    pchannel.Term,
		handler: queryViewHandler,
		server:  srv,
	}
	return srv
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
