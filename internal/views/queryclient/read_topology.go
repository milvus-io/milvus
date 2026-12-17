package queryclient

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/views/queryclient/resolver"
)

var (
	splitReadTopologyBaseDelay = 20 * time.Millisecond
	splitReadTopologyMaxDelay  = 200 * time.Millisecond
	splitReadTopologyMaxWait   = 30 * time.Second
)

// Every collection attempt uses one immutable channel list and one reducer.
type readTopology struct {
	resolver     resolver.ShardResolver
	collectionID int64
	channels     []string
	mu           sync.Mutex
	next         []string
}
type readTopologyKey struct{}

var errReadTopologyChanged = errors.New("published read channels changed")

func withReadTopology[T any](ctx context.Context, directory resolver.ShardResolver, collectionID int64, run func(context.Context, []string) (T, error)) (result T, err error) {
	channels, err := directory.ResolveVChannels(ctx, collectionID)
	if err != nil {
		return result, err
	}
	for {
		topology := &readTopology{resolver: directory, collectionID: collectionID, channels: channels}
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
		topology.next = fresh
		return errReadTopologyChanged
	}
	return nil
}

// waitReadTopologyChange waits for RootCoord to publish the replacement read
// channels after a split source raises RetireReadFence. Polling RefreshVChannels
// with backoff keeps reads from exhausting shard maxRetries during the window
// between source SwitchShardSplit append and broadcast ack publication.
func waitReadTopologyChange(ctx context.Context) error {
	topology, _ := ctx.Value(readTopologyKey{}).(*readTopology)
	if topology == nil {
		return nil
	}
	deadline := time.Now().Add(splitReadTopologyMaxWait)
	delay := splitReadTopologyBaseDelay
	for {
		if err := refreshReadTopology(ctx); err != nil {
			return err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil
		}
		sleep := min(delay, remaining)
		timer := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
			timer.Stop()
			return context.Cause(ctx)
		case <-timer.C:
		}
		delay = min(delay*2, splitReadTopologyMaxDelay)
	}
}
