package queryclient

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/views/queryclient/resolver"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	readOpSearch     = metrics.SearchLabel
	readOpQuery      = metrics.QueryLabel
	readOpStatistics = "statistics"
)

var (
	splitReadTopologyBaseDelay = 20 * time.Millisecond
	splitReadTopologyMaxDelay  = 200 * time.Millisecond
)

// Every collection attempt uses one immutable channel list and one reducer.
type readTopology struct {
	op              string
	resolver        resolver.ShardResolver
	collectionID    int64
	channels        []string
	firstRetryStart *atomic.Int64
	mu              sync.Mutex
	next            []string
}
type readTopologyKey struct{}

var errReadTopologyChanged = errors.New("published read channels changed")

func withReadTopology[T any](ctx context.Context, op string, directory resolver.ShardResolver, collectionID int64, run func(context.Context, []string) (T, error)) (result T, err error) {
	channels, err := directory.ResolveVChannels(ctx, collectionID)
	if err != nil {
		return result, err
	}
	var firstRetryStart atomic.Int64
	defer func() {
		if startNano := firstRetryStart.Load(); startNano > 0 {
			elapsed := float64(time.Since(time.Unix(0, startNano)).Microseconds()) / 1000.0
			metrics.ProxyShardSplitReadUnavailableLatency.WithLabelValues(paramtable.GetStringNodeID(), op).Observe(elapsed)
		}
	}()
	for {
		topology := &readTopology{
			op:              op,
			resolver:        directory,
			collectionID:    collectionID,
			channels:        channels,
			firstRetryStart: &firstRetryStart,
		}
		result, err = run(context.WithValue(ctx, readTopologyKey{}, topology), channels)
		if !errors.Is(err, errReadTopologyChanged) {
			return result, err
		}
		if ctx.Err() != nil {
			return result, context.Cause(ctx)
		}
		channels = topology.next
	}
}

// Only Phase 1 may trigger replanning. Phase 2 and retained-plan requery
// finish against their exact original view and executor MVCC.
func refreshReadTopology(ctx context.Context) error {
	topology, _ := ctx.Value(readTopologyKey{}).(*readTopology)
	if topology == nil {
		return nil
	}
	topology.mu.Lock()
	defer topology.mu.Unlock()
	if topology.next != nil {
		return errReadTopologyChanged
	}
	fresh, refreshErr := topology.resolver.RefreshVChannels(ctx, topology.collectionID)
	if refreshErr != nil {
		return refreshErr
	}
	if !slices.Equal(fresh, topology.channels) {
		topology.firstRetryStart.CompareAndSwap(0, time.Now().UnixNano())
		metrics.ProxyShardSplitReadRetryTotal.WithLabelValues(paramtable.GetStringNodeID(), topology.op).Inc()
		topology.next = fresh
		return errReadTopologyChanged
	}
	return nil
}

// waitReadTopologyChange waits for RootCoord to publish the replacement read
// channels after a split source raises RetireReadFence. Polling RefreshVChannels
// with backoff until topology changes, refresh fails, or ctx expires keeps reads
// from re-entering the permanently fenced source and exhausting shard maxRetries.
func waitReadTopologyChange(ctx context.Context) error {
	topology, _ := ctx.Value(readTopologyKey{}).(*readTopology)
	if topology == nil {
		return nil
	}
	topology.firstRetryStart.CompareAndSwap(0, time.Now().UnixNano())
	delay := splitReadTopologyBaseDelay
	for {
		if err := refreshReadTopology(ctx); err != nil {
			return err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return context.Cause(ctx)
		case <-timer.C:
		}
		delay = min(delay*2, splitReadTopologyMaxDelay)
	}
}
