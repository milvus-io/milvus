package spill

import (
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
	require.NoError(t, old.Put(vc, r))
	got, err := old.Get(vc, key, 9)
	require.NoError(t, err)
	require.Equal(t, r.SourceTimeTick, got.SourceTimeTick)
	require.True(t, proto.Equal(r.SourceMessageID, got.SourceMessageID))
	require.True(t, proto.Equal(r.LastConfirmedMessageID, got.LastConfirmedMessageID))
	require.True(t, proto.Equal(r.InsertResult, got.InsertResult))
	got, err = old.Get(vc, key, 10)
	require.NoError(t, err)
	require.Nil(t, got)
	got, err = old.Get("a", "\x00bk\x00", 0)
	require.NoError(t, err)
	require.Nil(t, got)
	require.False(t, next.MayContain(vc))
	r = record(key, 20)
	require.NoError(t, next.Put(vc, r))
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
		require.NoError(t, s.Put("v", record(key, 1)))
	}
	more, err := s.Sweep(1, 1)
	require.NoError(t, err)
	require.True(t, more)
	require.True(t, s.MayContain("v"))
	require.NoError(t, s.Put("v", record("b", 2)))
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
	require.NoError(t, old.Put("v", record("stale", 12)))
	require.NoError(t, old.db.Flush())
	require.NoError(t, old.db.Close())
	fresh, err := new(Pool).Open(root, ch)
	require.NoError(t, err)
	defer func() { require.NoError(t, fresh.Close()) }()
	require.Equal(t, old.prefix, fresh.prefix)
	require.NoError(t, fresh.Put("v", record("current", 20)))
	got, err := fresh.Get("v", "stale", 0)
	require.NoError(t, err)
	require.Nil(t, got)
	// A second independent owner cannot clear ranges in a locked directory.
	_, err = new(Pool).Open(root, ch)
	require.Error(t, err)
	_, err = new(Pool).Open(filepath.Join(root, "idempotency", "CURRENT"), ch)
	require.Error(t, err)
}
