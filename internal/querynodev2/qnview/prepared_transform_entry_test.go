package qnview

import (
	"runtime"
	"sync"
	"testing"
	"weak"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/bloomfilter"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestPreparedTransformEntry(t *testing.T) {
	var empty *PreparedTransformEntry
	require.Nil(t, NewPreparedTransformEntry(nil))
	require.Zero(t, empty.TimeTick())
	require.Nil(t, empty.DeleteBlocks())
	require.Empty(t, NewPreparedTransformEntry(&streamingpb.TransformLogEntry{}).DeleteBlocks())

	var nilBlock *PreparedTransformDeleteBlock
	require.Zero(t, nilBlock.PartitionID())
	require.Zero(t, nilBlock.TimeTick())
	nilKeys, err := nilBlock.PrimaryKeys()
	require.NoError(t, err)
	require.Nil(t, nilKeys)
	nilCache, err := nilBlock.LocationsCache()
	require.NoError(t, err)
	require.Nil(t, nilCache)

	entry := &streamingpb.TransformLogEntry{
		TimeTick: 42,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{
				{PartitionId: 7, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{10, 11}},
				}}},
				{PartitionId: 8, PrimaryKeys: &schemapb.IDs{}},
				{PartitionId: 9, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_StrId{}}},
			},
		}},
	}
	prepared := NewPreparedTransformEntry(entry)
	require.EqualValues(t, 42, prepared.TimeTick())
	blocks := prepared.DeleteBlocks()
	require.Len(t, blocks, 3)
	block := blocks[0]
	require.EqualValues(t, 7, block.PartitionID())
	require.EqualValues(t, 42, block.TimeTick())
	require.NotNil(t, block.pks)
	keys, err := block.PrimaryKeys()
	require.NoError(t, err)
	require.Nil(t, block.cache.Value())
	cache, err := block.LocationsCache()
	require.NoError(t, err)
	require.Equal(t, []storage.PrimaryKey{keys.Get(0), keys.Get(1)}, cache.PKs())

	require.Error(t, blocks[1].parseErr)
	bad, err := blocks[1].LocationsCache()
	require.Nil(t, bad)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	_, again := blocks[1].PrimaryKeys()
	require.Same(t, err, again)

	cache, err = blocks[2].LocationsCache()
	require.NoError(t, err)
	require.Nil(t, cache)
}

func preparedTestEntry(ids *schemapb.IDs) *streamingpb.TransformLogEntry {
	return &streamingpb.TransformLogEntry{
		TimeTick: 99,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{{PartitionId: 7, PrimaryKeys: ids}},
		}},
	}
}

func TestPreparedTransformEntryReleasesProtobuf(t *testing.T) {
	entry := preparedTestEntry(&schemapb.IDs{IdField: &schemapb.IDs_IntId{
		IntId: &schemapb.LongArray{Data: []int64{10, 11}},
	}})
	block := entry.GetDelete().GetBlocks()[0]
	wireEntry, wireBlock, wireKeys := weak.Make(entry), weak.Make(block), weak.Make(block.GetPrimaryKeys())
	prepared := NewPreparedTransformEntry(entry)
	// Reusing the input message must not change the buffered payload.
	block.PrimaryKeys.GetIntId().Data[0] = 100
	block.PartitionId = 8
	entry.TimeTick = 100
	entry, block = nil, nil
	runtime.GC()
	require.Nil(t, wireEntry.Value())
	require.Nil(t, wireBlock.Value())
	require.Nil(t, wireKeys.Value())

	got := prepared.DeleteBlocks()[0]
	require.EqualValues(t, 7, got.PartitionID())
	require.EqualValues(t, 99, prepared.TimeTick())
	keys, err := got.PrimaryKeys()
	require.NoError(t, err)
	require.Equal(t, storage.NewInt64PrimaryKey(10), keys.Get(0))
	require.EqualValues(t, 99, got.TimeTick())
}

func TestPreparedTransformDeleteBlockConcurrent(t *testing.T) {
	entry := preparedTestEntry(&schemapb.IDs{
		IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a", "b"}}},
	})
	block := NewPreparedTransformEntry(entry).DeleteBlocks()[0]
	type result struct {
		keys  storage.PrimaryKeys
		cache *storage.BatchLocationsCache
		err   error
	}
	results := make([]result, 32)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range results {
		wg.Go(func() {
			<-start
			r := &results[i]
			r.keys, r.err = block.PrimaryKeys()
			if r.err == nil {
				r.cache, r.err = block.LocationsCache()
			}
		})
	}
	close(start)
	wg.Wait()
	for _, r := range results {
		require.NoError(t, r.err)
		require.Same(t, results[0].keys, r.keys)
		require.Same(t, results[0].cache, r.cache)
	}
	require.Equal(t, storage.NewVarCharPrimaryKey("b"), results[0].cache.PKs()[1])
}

func TestPreparedTransformDeleteBlockParseFailure(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failure any
	}{
		{"error panic", merr.ErrServiceNotReady},
		{"string panic", "invalid primary key"},
		{"nil result", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parse := mockey.Mock(storage.ParseIDs2PrimaryKeysBatch).To(func(*schemapb.IDs) storage.PrimaryKeys {
				if tc.failure != nil {
					panic(tc.failure)
				}
				return nil
			}).Build()
			defer parse.UnPatch()
			entry := preparedTestEntry(&schemapb.IDs{IdField: &schemapb.IDs_IntId{}})
			block := NewPreparedTransformEntry(entry).DeleteBlocks()[0]
			require.Equal(t, 1, parse.Times())
			keys, err := block.PrimaryKeys()
			require.ErrorContains(t, err, "failed to parse transform delete primary keys")
			require.Nil(t, keys)
			if cause, ok := tc.failure.(error); ok {
				require.ErrorIs(t, err, cause)
			} else {
				require.ErrorIs(t, err, merr.ErrServiceInternal)
			}
			cache, again := block.LocationsCache()
			require.Nil(t, cache)
			require.Same(t, err, again)
			require.Equal(t, 1, parse.Times())
		})
	}
}

func TestPreparedTransformEntryReleasesLocationsCache(t *testing.T) {
	entry := NewPreparedTransformEntry(preparedTestEntry(&schemapb.IDs{IdField: &schemapb.IDs_IntId{
		IntId: &schemapb.LongArray{Data: []int64{7, 9}},
	}}))
	block := entry.DeleteBlocks()[0]
	// End both users' strong references before collecting the retained entry's cache.
	first, want := func() (weak.Pointer[storage.BatchLocationsCache], uint64) {
		cache, err := block.LocationsCache()
		require.NoError(t, err)
		shared, err := block.LocationsCache()
		require.NoError(t, err)
		require.Same(t, cache, shared)
		return weak.Make(cache), cache.Locations(1, bloomfilter.BlockedBF)[0][0]
	}()
	runtime.GC()
	require.Nil(t, first.Value())
	require.Nil(t, block.cache.Value())

	rebuilt, err := block.LocationsCache()
	require.NoError(t, err)
	require.NotEqual(t, first, weak.Make(rebuilt))
	require.Equal(t, 2, rebuilt.Size())
	require.Equal(t, want, rebuilt.Locations(1, bloomfilter.BlockedBF)[0][0])
	runtime.KeepAlive(entry)
}
