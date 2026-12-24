package dql

import (
	"context"
	"sync"
)

type iteratorSnapshotKey struct{}

type iteratorSnapshot struct {
	once          sync.Once
	barrier       uint64
	collectionTTL uint64
}

// WithIteratorSnapshot shares the first task's logical timestamp and TTL
// policy across rebuilt tasks without changing the caller's first-page request.
func WithIteratorSnapshot(ctx context.Context) context.Context {
	return context.WithValue(ctx, iteratorSnapshotKey{}, &iteratorSnapshot{})
}

func iteratorTimestamps(ctx context.Context, guarantee, begin, ttl uint64) (uint64, uint64) {
	if guarantee == 0 {
		guarantee = begin
	}
	snapshot, _ := ctx.Value(iteratorSnapshotKey{}).(*iteratorSnapshot)
	if snapshot == nil {
		return guarantee, ttl
	}
	snapshot.once.Do(func() {
		snapshot.barrier, snapshot.collectionTTL = guarantee, ttl
	})
	return snapshot.barrier, snapshot.collectionTTL
}
