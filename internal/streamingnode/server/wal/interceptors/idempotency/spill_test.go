package idempotency

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/idempotency/spill"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestConcurrentRetriesAfterSpill(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name        string
		count, size int
	}{{"count", 1, 1 << 20}, {"bytes", 64, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			m := newWindowManager(WindowConfig{MaxCount: tc.count, MaxSize: tc.size, TTL: time.Minute})
			var err error
			m.spill, err = new(spill.Pool).Open(t.TempDir(), types.PChannelInfo{Name: "p", Term: 1})
			require.NoError(t, err)
			impl := newInterceptorWithCache(m, nil)
			defer impl.Close()
			original := &messagespb.IdempotentInsertResult{Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{15, 19}}}}, RowOffsets: []uint32{1, 5}}
			tick := tsoutil.ComposeTSByTime(time.Now())
			var appended atomic.Int64
			appendMessage := func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
				n := appended.Add(1)
				utility.ReplaceAppendResultTimeTick(ctx, tick+uint64(n))
				utility.ReplaceAppendResultLastConfirmedMessageID(ctx, newTestMessageID(7))
				return newTestMessageID(n), nil
			}
			send := func(key string) (message.MessageID, *utility.ExtraAppendResult, error) {
				extra := &utility.ExtraAppendResult{}
				ctx := utility.WithExtraAppendResult(t.Context(), extra)
				id, err := impl.DoAppend(ctx, newIdempotentInsertMessageWithInsertResult(t, "v", key, original), appendMessage)
				return id, extra, err
			}
			first, _, err := send("first")
			require.NoError(t, err)
			_, _, err = send("another")
			require.NoError(t, err)
			require.True(t, m.spill.MayContain("v"))
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					id, extra, err := send("first")
					if err != nil {
						t.Error(err)
						return
					}
					if !first.EQ(id) || extra.TimeTick != tick+1 || !extra.LastConfirmedMessageID.EQ(newTestMessageID(7)) || !proto.Equal(original, extra.Extra) {
						t.Error("retry changed the original append result")
					}
				})
			}
			wg.Wait()
			require.EqualValues(t, 2, appended.Load())
		})
	}
}

func TestStreamedRestoreAboveHotBudget(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	path := &params.LocalStorageCfg.Path
	old := path.SwapTempValue(t.TempDir())
	t.Cleanup(func() { path.SwapTempValue(old) })
	b := &Builder{}
	window, err := b.Prepare(types.PChannelInfo{Name: "p", Term: 2}, nil)
	require.NoError(t, err)
	defer window.Close()
	now := time.Now()
	window.cache.config.Now = func() time.Time { return now }
	ttl := time.Minute
	window.cache.config.ttlNow = func() time.Duration { return ttl }
	result := &messagespb.IdempotentInsertResult{Ids: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{strings.Repeat("k", 1<<20)}}}}, RowOffsets: []uint32{3}}
	tt := tsoutil.ComposeTSByTime(now)
	for i := range 70 {
		r := &idempotencyview.Record{IdempotencyKey: fmt.Sprint(i), SourceTimeTick: tt + uint64(i), InsertResult: result}
		require.NoError(t, window.Restore("v", r))
	}
	m := window.cache
	w := m.acquireWindow("v")
	defer w.release()
	require.LessOrEqual(t, m.bytes, 64<<20)
	require.LessOrEqual(t, w.Len(), 64)
	require.NotContains(t, w.entries, IdempotencyKey("0"))
	disk := w.Begin("0", nil)
	require.NoError(t, disk.Err)
	require.Equal(t, BeginDecisionDuplicate, disk.Decision)
	require.True(t, proto.Equal(result, disk.Entry.InsertResult))
	now = now.Add(30 * time.Second)
	ttl = 30 * time.Second
	for _, k := range []IdempotencyKey{"0", "69"} {
		require.Equal(t, BeginDecisionOwner, w.Begin(k, nil).Decision)
	}
}

func TestSpillFailurePreservesCommittedResult(t *testing.T) {
	paramtable.Init()
	m := newWindowManager(WindowConfig{MaxSize: 1, TTL: time.Minute})
	var err error
	m.spill, err = new(spill.Pool).Open(t.TempDir(), types.PChannelInfo{Name: "p", Term: 1})
	require.NoError(t, err)
	defer m.shutdown()
	var fatal error
	m.onFatal = func(err error) { fatal = err }
	fault := mockey.Mock((*spill.Store).Put).Return(syscall.ENOSPC).Build()
	defer fault.UnPatch()
	w := m.acquireWindow("v")
	defer w.release()
	tt := tsoutil.ComposeTSByTime(time.Now())
	owner := w.Begin("k", nil)
	ok, _ := w.Complete(owner.Pending, CommitResult{CommitTimeTick: tt}, nil)
	require.True(t, ok)
	require.ErrorIs(t, fatal, syscall.ENOSPC)
	require.Equal(t, BeginDecisionDuplicate, w.Begin("k", nil).Decision)
	require.Equal(t, tt, owner.Pending.Wait(t.Context(), nil).Entry.SourceTimeTick)
	require.ErrorIs(t, w.Begin("new", nil).Err, syscall.ENOSPC)
}

func TestIdleWindowObservesSharedDatabaseFailure(t *testing.T) {
	paramtable.Init()
	m := newWindowManager(WindowConfig{TTL: time.Minute})
	var err error
	m.spill, err = new(spill.Pool).Open(t.TempDir(), types.PChannelInfo{Name: "idle"})
	require.NoError(t, err)
	failed := make(chan struct{})
	signal := mockey.Mock((*spill.Store).Failed).Return((<-chan struct{})(failed)).Build()
	defer signal.UnPatch()
	fault := mockey.Mock((*spill.Store).Err).Return(syscall.EIO).Build()
	defer fault.UnPatch()
	fatal := make(chan error, 1)
	m.onFatal = func(err error) { fatal <- err }
	m.start()
	defer m.shutdown()
	close(failed)
	select {
	case err := <-fatal:
		require.ErrorIs(t, err, syscall.EIO)
	case <-time.After(5 * time.Second):
		t.Fatal("idle WAL missed the shared spill failure")
	}
	w := m.acquireWindow("v")
	defer w.release()
	require.ErrorIs(t, w.Begin("new", nil).Err, syscall.EIO)
}

func TestIdleSweepDropsExpiredColdPair(t *testing.T) {
	paramtable.Init()
	var clock atomic.Int64
	clock.Store(time.Now().UnixMilli())
	now := func() time.Time { return time.UnixMilli(clock.Load()) }
	m := newWindowManager(WindowConfig{MaxSize: 1, TTL: 20 * time.Millisecond, Now: now})
	var err error
	m.spill, err = new(spill.Pool).Open(t.TempDir(), types.PChannelInfo{Name: "p"})
	require.NoError(t, err)
	w := m.acquireWindow("idle-spill")
	completeKey(t, w, "key", tsoutil.ComposeTSByTime(now()))
	w.release()
	require.True(t, m.spill.MayContain("idle-spill"))
	m.dropVChannel("idle-spill")
	retry := m.acquireWindow("idle-spill")
	require.Equal(t, BeginDecisionDuplicate, retry.Begin("key", nil).Decision)
	retry.release()
	clock.Add(20)
	m.start()
	defer m.shutdown()
	require.Eventually(t, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return !m.spill.MayContain("idle-spill")
	}, 2*time.Second, 5*time.Millisecond)
}

func TestReplacedColdResultCannotReturnAfterTTLExtension(t *testing.T) {
	paramtable.Init()
	now := time.Now()
	ttl := time.Minute
	m := newWindowManager(WindowConfig{MaxCount: 1, TTL: ttl, Now: func() time.Time { return now }, ttlNow: func() time.Duration { return ttl }})
	var err error
	m.spill, err = new(spill.Pool).Open(t.TempDir(), types.PChannelInfo{Name: "p"})
	require.NoError(t, err)
	defer m.shutdown()
	w := m.acquireWindow("vc")
	defer w.release()
	completeKey(t, w, "reused", tsoutil.ComposeTSByTime(now))
	completeKey(t, w, "other", tsoutil.ComposeTSByTime(now))
	now = now.Add(10 * time.Second)
	w.Record("reused", CommitResult{CommitTimeTick: tsoutil.ComposeTSByTime(now)}, nil)
	now = now.Add(20 * time.Second)
	ttl = 20 * time.Second
	// Expire the hot version before an idle disk sweep, then extend TTL.
	m.mu.Lock()
	m.expireLocked(now, 1)
	m.mu.Unlock()
	ttl = time.Hour
	require.Equal(t, BeginDecisionOwner, w.Begin("reused", nil).Decision)
}

func TestExpiredRestoreSupersedesEarlierResult(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name      string
		maxSize   int
		wantSpill bool
	}{
		{"hot", 1024, false},
		{"spilled", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			ttl := time.Minute
			m := newWindowManager(WindowConfig{
				MaxSize: tc.maxSize,
				TTL:     ttl,
				Now:     func() time.Time { return now },
				ttlNow:  func() time.Duration { return ttl },
			})
			var err error
			m.spill, err = new(spill.Pool).Open(t.TempDir(), types.PChannelInfo{Name: "p"})
			require.NoError(t, err)
			prepared := &PreparedWindow{cache: m}
			defer prepared.Close()

			// A shorter historical TTL allowed reuse. Both versions pass the
			// current cutoff when Summary starts streaming records.
			first := &idempotencyview.Record{
				IdempotencyKey: "k", SourceTimeTick: tsoutil.ComposeTSByTime(now.Add(-30 * time.Second)),
			}
			second := &idempotencyview.Record{
				IdempotencyKey: "k", SourceTimeTick: tsoutil.ComposeTSByTime(now.Add(-10 * time.Second)),
			}
			require.NoError(t, prepared.Restore("vc", first))
			require.Equal(t, tc.wantSpill, m.spill.MayContain("vc"))

			// Recovery crosses the newer version's expiry before delivering it.
			now = now.Add(time.Minute)
			require.NoError(t, prepared.Restore("vc", second))
			ttl = time.Hour
			w := m.acquireWindow("vc")
			defer w.release()
			retry := w.Begin("k", nil)
			require.NoError(t, retry.Err)
			require.Equal(t, BeginDecisionOwner, retry.Decision)
		})
	}
}

func TestDenseRestoredResultFitsHotBudgetAndSurvivesSpill(t *testing.T) {
	m := newWindowManager(WindowConfig{MaxCount: 1})
	var err error
	m.spill, err = new(spill.Pool).Open(t.TempDir(), types.PChannelInfo{Name: "p"})
	require.NoError(t, err)
	defer m.shutdown()
	prepared := &PreparedWindow{m}
	ids := make([]int64, 8192)
	offsets := make([]uint32, len(ids))
	for i := range ids {
		ids[i], offsets[i] = 1<<58+int64(i), uint32(2+i)
	}
	original := &messagespb.IdempotentInsertResult{
		Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
		RowOffsets: offsets,
	}
	m.config.MaxSize = proto.Size(original) - 1
	require.NoError(t, prepared.Restore("v", &idempotencyview.Record{IdempotencyKey: "first", SourceTimeTick: 1, InsertResult: original}))
	w := m.acquireWindow("v")
	defer w.release()
	require.False(t, m.spill.MayContain("v"))
	require.LessOrEqual(t, m.bytes, m.config.MaxSize)
	hot := w.Begin("first", nil)
	require.Equal(t, BeginDecisionDuplicate, hot.Decision)
	require.True(t, proto.Equal(original, hot.Entry.InsertResult))
	// A caller owning an expanded response cannot change the compressed block.
	hot.Entry.InsertResult.RowOffsets[0]++
	require.NoError(t, prepared.Restore("v", &idempotencyview.Record{IdempotencyKey: "second", SourceTimeTick: 2}))
	require.NotContains(t, w.entries, IdempotencyKey("first"))
	cold := w.Begin("first", nil)
	require.NoError(t, cold.Err)
	require.Equal(t, BeginDecisionDuplicate, cold.Decision)
	require.True(t, proto.Equal(original, cold.Entry.InsertResult))
	require.EqualValues(t, 1, cold.Entry.SourceTimeTick)
}

func TestCorruptDuplicateDoesNotAdmitAnotherAppend(t *testing.T) {
	m := newWindowManager(WindowConfig{TTL: time.Minute})
	var err error
	m.spill, err = new(spill.Pool).Open(t.TempDir(), types.PChannelInfo{Name: "p"})
	require.NoError(t, err)
	defer m.shutdown()
	w := m.acquireWindow("v")
	defer w.release()
	bad := spill.Pack(&idempotencyview.Record{IdempotencyKey: "committed", SourceTimeTick: tsoutil.ComposeTSByTime(time.Now())})
	bad.Result = &streamingpb.CachedIdempotencyResult_SnappyInsertResult{SnappyInsertResult: []byte{0xff}}
	require.NoError(t, m.spill.Put("v", bad))
	require.ErrorIs(t, w.Begin("committed", nil).Err, merr.ErrDataIntegrity)
	require.ErrorIs(t, w.Begin("new", nil).Err, merr.ErrDataIntegrity)
	require.Empty(t, w.inflight)
}
