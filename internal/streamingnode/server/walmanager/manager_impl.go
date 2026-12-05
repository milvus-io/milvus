package walmanager

import (
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/adaptor"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/idempotency"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/lock"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/partialupdate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/redo"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/replicate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var errWALManagerClosed = status.NewOnShutdownError("wal manager is closed")

// OpenManager create a WAL Manager, which now uses dynamic opener that can handle multiple WALNames at runtime.
// The specific WALName will be determined when opening each channel based on checkpoint's MessageID.WALName
func OpenManager(publish func(context.Context, map[string]int64) error) (Manager, error) {
	resource.Resource().Logger().Info(context.TODO(), "open wal manager with dynamic opener")
	// Create dynamic opener directly with interceptors
	opener := adaptor.NewOpenerAdaptor(newInterceptorBuilders())
	m := newManager(opener)
	m.startPublishing(publish)
	return m, nil
}

// newInterceptorBuilders keeps shard validation ahead of partial-update write
// tracking while both remain inside the TimeTick publication boundary.
//
// Idempotency sits outermost, ahead of redo: a duplicate must be answered from
// the window before anything downstream can retry it, or a retry of a write
// that already landed would be redone as a second write.
//
// The primary key index interceptor sits between replicate and timetick: it may
// turn one append into a transaction, whose messages each need their own time tick,
// and it must run under the lock acquired for the original append.
func newInterceptorBuilders() []interceptors.InterceptorBuilder {
	return []interceptors.InterceptorBuilder{
		idempotency.NewInterceptorBuilder(),
		redo.NewInterceptorBuilder(),
		lock.NewInterceptorBuilder(),
		replicate.NewInterceptorBuilder(),
		pkindex.NewInterceptorBuilder(),
		timetick.NewInterceptorBuilder(),
		shard.NewInterceptorBuilder(),
		partialupdate.NewInterceptorBuilder(),
	}
}

// newManager create a wal manager.
func newManager(opener wal.Opener) *managerImpl {
	openingCtx, cancelOpening := context.WithCancel(context.Background())
	return &managerImpl{
		lifetime:      typeutil.NewGenericLifetime[managerState](managerOpenable | managerRemoveable | managerGetable),
		wltMap:        typeutil.NewConcurrentMap[string, *walLifetime](),
		opener:        opener,
		logger:        resource.Resource().Logger().With(mlog.FieldComponent("wal-manager")),
		openingCtx:    openingCtx,
		cancelOpening: cancelOpening,
	}
}

// All management operation for a wal will be serialized with order of term.
type managerImpl struct {
	publisher    sync.WaitGroup
	routeChanged chan struct{}
	lifetime     *typeutil.GenericLifetime[managerState]

	wltMap        *typeutil.ConcurrentMap[string, *walLifetime]
	opener        wal.Opener // wal allocator
	logger        *mlog.Logger
	openingCtx    context.Context    // done when the manager is closing, all wal open operations are canceled.
	cancelOpening context.CancelFunc // cancels openingCtx.
}

func (m *managerImpl) startPublishing(publish func(context.Context, map[string]int64) error) {
	m.routeChanged = make(chan struct{}, 1)
	m.publisher.Go(func() { m.publishRoutes(publish) })
}

// publishRoutes coalesces WAL transitions. On failure it takes a fresh snapshot
// before retrying, so an etcd outage cannot serialize or stall WAL handoff.
func (m *managerImpl) publishRoutes(publish func(context.Context, map[string]int64) error) {
	for {
		select {
		case <-m.openingCtx.Done():
			return
		case <-m.routeChanged:
		}
		for {
			terms := make(map[string]int64)
			m.wltMap.Range(func(name string, lifetime *walLifetime) bool {
				// Ownership lasts until removal, even if the writer starts rejecting requests.
				if w := lifetime.GetWAL(); w != nil && w.Channel().AccessMode == types.AccessModeRW {
					terms[name] = w.Channel().Term
				}
				return true
			})
			err := publish(m.openingCtx, terms)
			if err == nil {
				break
			}
			m.logger.Warn(m.openingCtx, "failed to publish WAL session routes", mlog.Err(err))
			select {
			case <-m.openingCtx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}
}

// Open opens a wal instance for the channel on this Manager.
func (m *managerImpl) Open(ctx context.Context, channel types.PChannelInfo) (err error) {
	// reject operation if manager is closing.
	if !m.lifetime.AddIf(isOpenable) {
		return errWALManagerClosed
	}
	defer func() {
		m.lifetime.Done()
		if err != nil {
			m.logger.Warn(ctx, "open wal failed", mlog.Err(err), mlog.String("channel", channel.String()))
			return
		}
		m.logger.Info(ctx, "open wal success", mlog.String("channel", channel.String()))
	}()

	return m.getWALLifetime(channel.Name).Open(ctx, channel)
}

// Remove removes the wal instance for the channel.
func (m *managerImpl) Remove(ctx context.Context, channel types.PChannelInfo) (err error) {
	// reject operation if manager is closing.
	if !m.lifetime.AddIf(isRemoveable) {
		return errWALManagerClosed
	}
	defer func() {
		m.lifetime.Done()
		if err != nil {
			m.logger.Warn(ctx, "remove wal failed", mlog.Err(err), mlog.String("channel", channel.Name), mlog.Int64("term", channel.Term))
			return
		}
		m.logger.Info(ctx, "remove wal success", mlog.String("channel", channel.Name), mlog.Int64("term", channel.Term))
	}()

	return m.getWALLifetime(channel.Name).Remove(ctx, channel.Term)
}

// GetAvailableWAL returns a available wal instance for the channel.
// Return nil if the wal instance is not found.
func (m *managerImpl) GetAvailableWAL(channel types.PChannelInfo) (wal.WAL, error) {
	// reject operation if manager is closing.
	if !m.lifetime.AddIf(isGetable) {
		return nil, errWALManagerClosed
	}
	defer m.lifetime.Done()

	l := m.getWALLifetime(channel.Name).GetWAL()
	if l == nil || !l.IsAvailable() {
		return nil, status.NewChannelNotExist(channel.Name)
	}

	currentTerm := l.Channel().Term
	if currentTerm != channel.Term {
		return nil, status.NewUnmatchedChannelTerm(channel.Name, channel.Term, currentTerm)
	}
	// wal's lifetime is fully managed by wal manager,
	// so wrap the wal instance to prevent it from being closed by other components.
	return nopCloseWAL{l}, nil
}

// GetAvailableRawWALByPChannel returns the available raw wal instance for the pchannel.
func (m *managerImpl) GetAvailableRawWALByPChannel(pchannel string) (wal.WAL, error) {
	if !m.lifetime.AddIf(isGetable) {
		return nil, errWALManagerClosed
	}
	defer m.lifetime.Done()

	l := m.getWALLifetime(pchannel).GetWAL()
	if l == nil || !l.IsAvailable() {
		return nil, status.NewChannelNotExist(pchannel)
	}
	return l, nil
}

func (m *managerImpl) Metrics() (*types.StreamingNodeMetrics, error) {
	if !m.lifetime.AddIf(isGetable) {
		return nil, errWALManagerClosed
	}
	defer m.lifetime.Done()

	metrics := make(map[types.ChannelID]types.WALMetrics)
	m.wltMap.Range(func(channel string, lt *walLifetime) bool {
		if l := lt.GetWAL(); l != nil {
			metrics[l.Channel().ChannelID()] = l.Metrics()
		}
		return true
	})
	return &types.StreamingNodeMetrics{
		WALMetrics: metrics,
	}, nil
}

// Close these manager and release all managed WAL.
func (m *managerImpl) Close() {
	m.lifetime.SetState(managerRemoveable)
	// Cancel the in-progress wal open operations, so the Open calls waiting for them can return.
	m.cancelOpening()
	m.publisher.Wait()
	m.lifetime.Wait()
	// close all underlying walLifetime.
	m.wltMap.Range(func(channel string, wlt *walLifetime) bool {
		wlt.Close()
		return true
	})
	m.lifetime.SetState(managerStopped)
	m.lifetime.Wait()

	// close all underlying wal instance by allocator if there's resource leak.
	m.opener.Close()
}

// getWALLifetime returns the wal lifetime for the channel.
func (m *managerImpl) getWALLifetime(channel string) *walLifetime {
	if wlt, loaded := m.wltMap.Get(channel); loaded {
		return wlt
	}

	// Perform a cas here.
	newWLT := newWALLifetime(m.openingCtx, m.opener, channel, m.logger, m.routeChanged)
	wlt, loaded := m.wltMap.GetOrInsert(channel, newWLT)
	// if loaded, lifetime is exist, close the redundant lifetime.
	if loaded {
		newWLT.Close()
	}
	return wlt
}

type managerState int32

const (
	managerStopped    managerState = 0
	managerOpenable   managerState = 0x1
	managerRemoveable managerState = 0x1 << 1
	managerGetable    managerState = 0x1 << 2
)

func isGetable(state managerState) bool {
	return state&managerGetable != 0
}

func isRemoveable(state managerState) bool {
	return state&managerRemoveable != 0
}

func isOpenable(state managerState) bool {
	return state&managerOpenable != 0
}

// wal can be only closed by the wal manager.
// So wrap the wal instance to prevent it from being closed by other components.
type nopCloseWAL struct {
	wal.WAL
}

func (w nopCloseWAL) UnwrapWAL() wal.WAL {
	return w.WAL
}

func (w nopCloseWAL) Close() {
	// do nothing
}
