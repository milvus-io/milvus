package querycoordv2

import (
	"context"
	"sync"

	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/nodeview"
	"github.com/milvus-io/milvus/internal/views/qviews"
)

// watchQueryViewNodes keeps recovered and already-acknowledged views covered by
// discovery. ReliableSyncer only tracks views with pending synchronization.
func watchQueryViewNodes(ctx context.Context, source nodeview.QueryNodeStatePublisher, registry *coordview.ShardViewRegistry) (func(), error) {
	ctx, cancel := context.WithCancel(ctx)
	var mu sync.Mutex
	alive := make(map[int64]bool)
	pending := make(map[int64]struct{})
	wake := make(chan struct{}, 1)
	notify := func() {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
	unsubscribe, err := source.RegisterQueryNodeListener(ctx, func(id int64, info *qnmanager.NodeInfo) {
		mu.Lock()
		if info == nil {
			delete(alive, id)
			pending[id] = struct{}{}
		} else {
			alive[id] = true // Stopping or an absent RG label does not mean dead.
			delete(pending, id)
		}
		mu.Unlock()
		notify()
	})
	if err != nil {
		cancel()
		return nil, err
	}
	// Registration has replayed the complete initial session set. Views recovered
	// from disk may refer to sessions that disappeared before this process began.
	stats := registry.Snapshot().StatsMap()
	mu.Lock()
	for _, stat := range stats {
		for _, id := range stat.ResidentNodes {
			if !alive[id] {
				pending[id] = struct{}{}
			}
		}
	}
	mu.Unlock()
	notify()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-wake:
			}
			mu.Lock()
			lost := pending
			pending = make(map[int64]struct{})
			mu.Unlock()
			// Do not acquire manager locks or publish stats inside discovery callbacks.
			for id := range lost {
				if ctx.Err() != nil {
					return
				}
				for _, shard := range registry.NodeShards(id) {
					if manager := registry.Get(shard); manager != nil {
						manager.OnQueryNodeLost(qviews.NewQueryNode(id))
					}
				}
			}
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { unsubscribe(); cancel(); <-done }) }, nil
}
