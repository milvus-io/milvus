package broadcast

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type collectionLockGuard struct {
	broadcaster.BroadcastAPI
	closed bool
}

func (b *collectionLockGuard) Close() { b.closed = true }

func TestCollectionBroadcastRechecksOwnerAndTarget(t *testing.T) {
	target := &metacache.CollectionInfo{ID: 20, SourceCollectionID: 10}
	for _, scenario := range []string{"renamed", "missing source", "dropped source", "dropped target", "start failed"} {
		t.Run(scenario, func(t *testing.T) {
			owner := &metacache.CollectionInfo{ID: 10, DatabaseName: "db", Schema: &schemapb.CollectionSchema{Name: "old"}}
			first, second := &collectionLockGuard{}, &collectionLockGuard{}
			var calls int
			lookup := func(id int64) (*metacache.CollectionInfo, error) {
				if id == 10 {
					if scenario == "missing source" || (scenario == "dropped source" && calls > 0) {
						return nil, merr.ErrCollectionNotFound
					}
					return owner, nil
				}
				require.EqualValues(t, 20, id)
				if scenario == "dropped target" {
					return nil, merr.ErrCollectionNotFound
				}
				return target, nil
			}
			extra := message.NewExclusiveSnapshotNameResourceKey(20, "snap")
			start := func(_ context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
				require.Equal(t, []message.ResourceKey{message.NewSharedDBNameResourceKey("db"), message.NewExclusiveCollectionNameResourceKey("db", owner.Schema.Name), extra}, keys)
				calls++
				if scenario == "start failed" {
					return nil, context.Canceled
				}
				if calls == 1 && scenario == "renamed" {
					owner = &metacache.CollectionInfo{ID: 10, DatabaseName: "db", Schema: &schemapb.CollectionSchema{Name: "new"}}
				}
				if calls == 1 {
					return first, nil
				}
				return second, nil
			}
			b, err := StartCollectionBroadcast(t.Context(), target, lookup, message.NewExclusiveCollectionNameResourceKey, start, extra)
			if scenario == "renamed" {
				require.NoError(t, err)
				require.Equal(t, 2, calls)
				require.True(t, first.closed)
				require.Same(t, second, b)
				b.Close()
				return
			}
			require.Error(t, err)
			require.Nil(t, b)
			require.Equal(t, scenario == "dropped target" || scenario == "dropped source", first.closed)
		})
	}
}
