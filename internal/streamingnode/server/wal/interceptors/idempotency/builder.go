package idempotency

import (
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/idempotency/spill"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func NewInterceptorBuilder() interceptors.InterceptorBuilder {
	return &Builder{}
}

// Builder shares one local spill database across the node's active WALs.
type Builder struct{ pool spill.Pool }

// PreparedWindow owns a fresh namespace throughout recovery and live admission.
type PreparedWindow struct{ cache *windowManager }

func (b *Builder) Prepare(channel types.PChannelInfo, onFatal func(error)) (*PreparedWindow, error) {
	store, err := b.pool.Open(paramtable.Get().LocalStorageCfg.Path.GetValue(), channel)
	if err != nil {
		return nil, err
	}
	cache := newWindowManager(windowConfig())
	cache.spill, cache.onFatal = store, onFatal
	cache.metrics = newSpillMetrics(channel)
	return &PreparedWindow{cache}, nil
}

// Restore receives committed facts in Summary order before the WAL accepts writes.
func (p *PreparedWindow) Restore(vc string, r *idempotencyview.Record) error {
	m := p.cache
	now := m.config.Now()
	if m.expired(r.SourceTimeTick, now) {
		return nil
	}
	w := m.acquireWindow(vc)
	defer w.release()
	m.mu.Lock()
	defer m.mu.Unlock()
	w.forgetColdLocked(IdempotencyKey(r.IdempotencyKey))
	m.admitLocked(w, r, now)
	observeWindowEntries(vc, len(w.entries))
	return m.storageErr
}

func (p *PreparedWindow) Build(param *interceptors.InterceptorBuildParam) interceptors.Interceptor {
	return newInterceptorWithCache(p.cache, param)
}

func (p *PreparedWindow) Close() { p.cache.shutdown() }

func windowConfig() WindowConfig {
	params := paramtable.Get()
	retention := idempotencyview.LoadRetentionConfig()
	return WindowConfig{
		MaxCount:     64,
		ttlNow:       idempotencyview.CurrentTTL,
		TTL:          retention.TTL,
		MaxSize:      retention.MaxSize,
		MinCount:     retention.MinCount,
		MaxKeyLength: params.StreamingCfg.IdempotencyMaxKeyLength.GetAsInt(),
	}
}

func (b *Builder) Build(param *interceptors.InterceptorBuildParam) interceptors.Interceptor {
	config := windowConfig()
	if param != nil && param.InitialRecoverSnapshot != nil {
		if param.InitialRecoverSnapshot.SummaryRecovery != nil {
			return newIdempotencyInterceptorWithRecovery(config, param.InitialRecoverSnapshot.SummaryRecovery, param)
		}
		return newIdempotencyInterceptorWithSnapshots(config, param.InitialRecoverSnapshot.SummarySnapshots, param)
	}
	return newIdempotencyInterceptorWithParam(config, param)
}
