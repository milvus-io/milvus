package spill

import (
	"math"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

func record(key string, tt uint64) *idempotencyview.Record {
	return &idempotencyview.Record{IdempotencyKey: key, SourceTimeTick: tt,
		SourceMessageID: &commonpb.MessageID{Id: "10"}, LastConfirmedMessageID: &commonpb.MessageID{Id: "7"},
		InsertResult: &messagespb.IdempotentInsertResult{RowOffsets: []uint32{3, 19}, Ids: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a", strings.Repeat("z", 1024)}}}}}}
}

func TestSpillRoundTripAndIsolation(t *testing.T) {
	root := t.TempDir()
	pool := &Pool{}
	ch := types.PChannelInfo{Name: "p\x00", Term: 2}
	old, err := pool.Open(root, ch)
	require.NoError(t, err)
	next, err := pool.Open(root, ch)
	require.NoError(t, err)
	defer func() { require.NoError(t, next.Close()) }()
	require.Same(t, old.db, next.db)
	vc, key := "a\x00b", "k\x00"
	r := record(key, 10)
	require.NoError(t, old.Put(vc, Pack(r)))
	got, err := old.Get(vc, key, 9)
	require.NoError(t, err)
	require.Equal(t, r.SourceTimeTick, got.SourceTimeTick)
	require.True(t, proto.Equal(r.SourceMessageID, got.Id))
	require.True(t, proto.Equal(r.LastConfirmedMessageID, got.LastConfirmedId))
	require.True(t, proto.Equal(r.InsertResult, got.Expand().InsertResult))
	got, err = old.Get(vc, key, 10)
	require.NoError(t, err)
	require.Nil(t, got)
	got, err = old.Get("a", "\x00bk\x00", 0)
	require.NoError(t, err)
	require.Nil(t, got)
	require.False(t, next.MayContain(vc))
	r = record(key, 20)
	require.NoError(t, next.Put(vc, Pack(r)))
	require.NoError(t, old.Close())
	got, err = next.Get(vc, key, 0)
	require.NoError(t, err)
	require.EqualValues(t, 20, got.SourceTimeTick)

	// A valid timestamp whose paired response is unreadable must fail closed.
	require.NoError(t, next.db.Delete(next.key(result, vc, key), pebble.NoSync))
	_, err = next.Get(vc, key, 0)
	require.ErrorContains(t, err, "missing idempotency spill result")
}

func TestSweepSurvivesKeyReuseBetweenBatches(t *testing.T) {
	s, err := new(Pool).Open(t.TempDir(), types.PChannelInfo{Name: "p"})
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	for _, key := range []string{"a", "b", "c"} {
		require.NoError(t, s.Put("v", Pack(record(key, 1))))
	}
	more, err := s.Sweep(1, 1)
	require.NoError(t, err)
	require.True(t, more)
	require.True(t, s.MayContain("v"))
	require.NoError(t, s.Put("v", Pack(record("b", 2))))
	for more {
		more, err = s.Sweep(1, 1)
		require.NoError(t, err)
	}
	got, err := s.Get("v", "b", 1)
	require.NoError(t, err)
	require.EqualValues(t, 2, got.SourceTimeTick)
	got, err = s.Get("v", "a", 0)
	require.NoError(t, err)
	require.Nil(t, got)
	require.NoError(t, s.Forget("v", "b"))
	require.False(t, s.MayContain("v"))
	for _, key := range []string{"a", "b", "c"} {
		_, _, err = s.db.Get(s.key(result, "v", key))
		require.ErrorIs(t, err, pebble.ErrNotFound)
	}
}

func TestRestartWithStaleSameTermSST(t *testing.T) {
	root := t.TempDir()
	ch := types.PChannelInfo{Name: "p", Term: 1}
	// Leave a real compacted SST on the volume as a killed process would.
	old, err := new(Pool).Open(root, ch)
	require.NoError(t, err)
	require.NoError(t, old.Put("v", Pack(record("stale", 12))))
	require.NoError(t, old.db.Flush())
	require.NoError(t, old.db.Close())
	fresh, err := new(Pool).Open(root, ch)
	require.NoError(t, err)
	defer func() { require.NoError(t, fresh.Close()) }()
	require.Equal(t, old.prefix, fresh.prefix)
	require.NoError(t, fresh.Put("v", Pack(record("current", 20))))
	got, err := fresh.Get("v", "stale", 0)
	require.NoError(t, err)
	require.Nil(t, got)
	// A second independent owner cannot clear ranges in a locked directory.
	_, err = new(Pool).Open(root, ch)
	require.Error(t, err)
	_, err = new(Pool).Open(filepath.Join(root, "idempotency", "CURRENT"), ch)
	require.Error(t, err)
}

func TestCachedResultRoundTrip(t *testing.T) {
	s, err := new(Pool).Open(t.TempDir(), types.PChannelInfo{Name: "p"})
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()

	intIDs := func(values ...int64) *schemapb.IDs {
		return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: values}}}
	}
	dense := []uint32{7, 8, 9, 10}
	strings := record("key", 10).InsertResult.Ids
	unknown := []byte{0x78, 0x01}
	futureResult := &messagespb.IdempotentInsertResult{Ids: intIDs(5, 6, 7, 8), RowOffsets: dense}
	futureResult.ProtoReflect().SetUnknown(unknown)
	futureIDs := intIDs(5, 6, 7, 8)
	futureIDs.ProtoReflect().SetUnknown(unknown)
	futureArray := intIDs(5, 6, 7, 8)
	futureArray.GetIntId().ProtoReflect().SetUnknown(unknown)

	for _, tc := range []struct {
		name         string
		result       *messagespb.IdempotentInsertResult
		pks, offsets uint32
	}{
		{"no result", nil, 0, 0},
		{"present empty result", &messagespb.IdempotentInsertResult{}, 0, 0},
		{"empty integer IDs", &messagespb.IdempotentInsertResult{Ids: intIDs(), RowOffsets: dense}, 0, 4},
		{"both", &messagespb.IdempotentInsertResult{Ids: intIDs(-2, -1, 0, 1), RowOffsets: dense}, 4, 4},
		{"only PKs", &messagespb.IdempotentInsertResult{Ids: intIDs(0, 1, 2, 3), RowOffsets: []uint32{2, 0, 2, 9}}, 4, 0},
		{"offsets with string PKs", &messagespb.IdempotentInsertResult{Ids: strings, RowOffsets: dense}, 0, 4},
		{"only offsets", &messagespb.IdempotentInsertResult{RowOffsets: dense}, 0, 4},
		{"different lengths", &messagespb.IdempotentInsertResult{Ids: intIDs(0, 1, 2, 3, 4), RowOffsets: dense}, 5, 4},
		{"same endpoints but reordered", &messagespb.IdempotentInsertResult{Ids: intIDs(0, 2, 1, 3), RowOffsets: []uint32{0, 2, 2, 3}}, 0, 0},
		{"wraparound", &messagespb.IdempotentInsertResult{Ids: intIDs(math.MaxInt64-1, math.MaxInt64, math.MinInt64, math.MinInt64+1),
			RowOffsets: []uint32{math.MaxUint32 - 1, math.MaxUint32, 0, 1}}, 0, 0},
		{"upper bounds", &messagespb.IdempotentInsertResult{Ids: intIDs(math.MaxInt64-3, math.MaxInt64-2, math.MaxInt64-1, math.MaxInt64),
			RowOffsets: []uint32{math.MaxUint32 - 3, math.MaxUint32 - 2, math.MaxUint32 - 1, math.MaxUint32}}, 4, 4},
		{"unknown result fields", futureResult, 0, 0},
		{"unknown IDs fields", &messagespb.IdempotentInsertResult{Ids: futureIDs, RowOffsets: dense}, 0, 4},
		{"unknown array fields", &messagespb.IdempotentInsertResult{Ids: futureArray, RowOffsets: dense}, 0, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := record(tc.name, 23)
			src.InsertResult = tc.result
			want := proto.Clone(tc.result)
			cached := Pack(src)
			require.Equal(t, tc.pks, cached.PkCount)
			require.Equal(t, tc.offsets, cached.OffsetCount)
			if tc.pks > 0 {
				require.Nil(t, cached.InsertResult.GetIds())
			}
			if tc.offsets > 0 {
				require.Empty(t, cached.InsertResult.GetRowOffsets())
			}
			require.True(t, proto.Equal(want, cached.Expand().InsertResult))
			require.NoError(t, s.Put("vc", cached))
			cold, err := s.Get("vc", tc.name, 22)
			require.NoError(t, err)
			got := cold.Expand()
			require.True(t, proto.Equal(want, got.InsertResult))
			require.True(t, proto.Equal(src.SourceMessageID, got.SourceMessageID))
			require.True(t, proto.Equal(src.LastConfirmedMessageID, got.LastConfirmedMessageID))
			require.Equal(t, src.SourceTimeTick, got.SourceTimeTick)
			require.True(t, proto.Equal(want, src.InsertResult), "Summary and concurrent waiters may still own the source")
		})
	}
}

func TestCorruptSpillRangeFailsClosed(t *testing.T) {
	s, err := new(Pool).Open(t.TempDir(), types.PChannelInfo{Name: "p"})
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	r := Pack(record("k", 10))
	require.NoError(t, s.Put("v", r))
	for _, corrupt := range []*streamingpb.CachedIdempotencyResult{
		{PkCount: maxRunLength + 1}, {OffsetCount: math.MaxUint32},
		{FirstPk: math.MaxInt64, PkCount: 2}, {FirstOffset: math.MaxUint32, OffsetCount: 2},
		{FirstPk: 1}, {OffsetCount: 4, InsertResult: r.InsertResult},
	} {
		wire, err := proto.Marshal(corrupt)
		require.NoError(t, err)
		require.NoError(t, s.db.Set(s.key(result, "v", "k"), wire, pebble.NoSync))
		_, err = s.Get("v", "k", 0)
		require.ErrorContains(t, err, "invalid idempotency spill result range")
	}
}
