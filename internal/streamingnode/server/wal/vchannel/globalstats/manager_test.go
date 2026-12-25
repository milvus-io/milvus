package globalstats

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func descriptor(version int64, paths ...int64) *model.GlobalStatsInfo {
	p := model.GlobalStatsPartition{PartitionID: 10}
	if len(paths) > 0 {
		p.Diffs.Add(model.GlobalStatsSegment, 1, model.GlobalStatsDiff{FileIDs: paths})
	}
	return &model.GlobalStatsInfo{
		Key:     model.GlobalStatsKey{CollectionID: 1, VChannel: "v1", FieldID: 101, GlobalID: 1},
		Version: version, Format: model.GlobalStatsFormatMap, Partitions: []model.GlobalStatsPartition{p},
	}
}

func reference(info *model.GlobalStatsInfo) model.GlobalStatsRef {
	return model.GlobalStatsRef{Key: info.Key, Version: info.Version}
}

func oneRow(term uint32) *storage.BM25Stats {
	s := storage.NewBM25Stats()
	s.Append(map[uint32]float32{term: 2})
	return s
}

func TestGlobalStatsLoadAndQueryIgnoreContributionOrder(t *testing.T) {
	var total storage.BM25StatsSum
	total.Accumulate(oneRow(7), false)
	data, err := total.SerializeMain()
	require.NoError(t, err)
	common.Endian.PutUint64(data[4:], math.MaxInt64)
	common.Endian.PutUint64(data[12:], math.MaxInt64)
	common.Endian.PutUint64(data[24:], math.MaxInt64)
	main, err := storage.DecodeBM25Main(data)
	require.NoError(t, err)
	positive, negative := oneRow(7), storage.NewBM25Stats()
	negative.Minus(positive)
	m := NewManager("/data", func(_ context.Context, path string) (storage.BM25StatsReader, error) {
		switch path {
		case testMainPath(101):
			return main, nil
		case testDiffPath(103):
			return positive, nil
		default:
			return negative, nil
		}
	}, nil)
	// Keep both files in the same group so their order reaches the accumulator.
	for i, files := range [][]int64{{103, 104}, {104, 103}} {
		info := descriptor(int64(i+1), files...)
		info.Main = 101

		handle, err := m.Acquire(t.Context(), info.IntoProto(), nil)
		require.NoError(t, err)
		require.NoError(t, handle.PreparePartitions(t.Context(), nil))
		selected, err := handle.SelectTerms([]uint32{7})
		handle.Release(t.Context())
		require.NoError(t, err)
		got, err := selected.SerializeMain()
		require.NoError(t, err)
		require.Equal(t, data, got)
	}
}

func TestVersionsShareObjectsUntilPinsDrain(t *testing.T) {
	var mu sync.Mutex
	reads := make(map[string]int)
	m := NewManager("/data", func(_ context.Context, path string) (storage.BM25StatsReader, error) {
		mu.Lock()
		reads[path]++
		mu.Unlock()
		return oneRow(7), nil
	}, nil)
	v1, v3 := descriptor(1, int64(3207222276)), descriptor(3, int64(3207222276), int64(1165086283))
	old, err := m.Acquire(t.Context(), v1.IntoProto(), nil)
	require.NoError(t, err)
	latest, err := m.Acquire(t.Context(), v3.IntoProto(), nil)
	require.NoError(t, err)
	require.Empty(t, reads, "diffs belong to a View load scope")
	require.Len(t, m.versions, 2)
	require.NoError(t, old.PreparePartitions(t.Context(), nil))
	require.NoError(t, latest.PreparePartitions(t.Context(), nil))
	require.Equal(t, map[string]int{testDiffPath(int64(3207222276)): 1, testDiffPath(int64(1165086283)): 1}, reads)
	oldStats, err := old.SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.Equal(t, int64(1), oldStats.NumRow())
	old.Release(t.Context())
	old.Release(t.Context())
	require.NotContains(t, m.versions, reference(v1))
	require.Len(t, m.objects, 2)
	stats, err := latest.SelectTerms([]uint32{7, 7})
	require.NoError(t, err)
	require.Equal(t, int64(2), stats.NumRow())
	require.Equal(t, int64(4), stats.NumToken())
	empty, err := latest.SelectTerms(nil)
	require.NoError(t, err)
	require.EqualValues(t, 2, empty.NumRow(), "empty query terms still retain the channel corpus counts")
	latest.Release(t.Context())
	require.Empty(t, m.objects, "last View released its diffs")
	require.Empty(t, m.versions)
}

func TestConcurrentVersionsShareReadUntilLastWaiterLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads atomic.Int32
		resume := make(chan struct{})
		m := NewManager("/data", func(ctx context.Context, path string) (storage.BM25StatsReader, error) {
			if path == testMainPath(11) {
				reads.Add(1)
				select {
				case <-resume:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return oneRow(7), nil
		}, nil)
		first, next := descriptor(1), descriptor(2, 12)
		first.Main, first.Partitions, next.Main = 11, nil, 11
		firstDone, nextDone := make(chan error, 1), make(chan error, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { _, err := m.Acquire(ctx, first.IntoProto(), nil); firstDone <- err }()
		synctest.Wait()
		var pin *Handle
		go func() {
			var err error
			pin, err = m.Acquire(t.Context(), next.IntoProto(), nil)
			nextDone <- err
		}()
		synctest.Wait()

		require.Equal(t, 2, m.objects[testMainPath(11)].refs)
		require.EqualValues(t, 1, reads.Load())
		other := descriptor(3)
		other.Main, other.Partitions = 13, nil
		otherPin, err := m.Acquire(t.Context(), other.IntoProto(), nil)
		require.NoError(t, err, "a different file can load immediately")
		defer otherPin.Release(t.Context())
		cancel()
		require.ErrorIs(t, <-firstDone, context.Canceled)
		close(resume)
		require.NoError(t, <-nextDone)
		require.EqualValues(t, 1, reads.Load())
		require.Equal(t, 1, m.objects[testMainPath(11)].refs)
		require.NoError(t, pin.Release(t.Context()))
		require.NotContains(t, m.objects, testMainPath(11))
	})
}

func TestSharedReadFailureAllowsFreshAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads atomic.Int32
		fail := make(chan struct{})
		m := NewManager("/data", func(ctx context.Context, _ string) (storage.BM25StatsReader, error) {
			if reads.Add(1) == 1 {
				<-fail
				return nil, merr.ErrServiceUnavailable
			}
			return oneRow(7), nil
		}, nil)
		results := make(chan error, 2)
		for _, version := range []int64{1, 2} {
			info := descriptor(version)
			info.Main, info.Partitions = 11, nil
			go func() { _, err := m.Acquire(t.Context(), info.IntoProto(), nil); results <- err }()
		}
		synctest.Wait()
		close(fail)
		for range 2 {
			require.ErrorIs(t, <-results, merr.ErrServiceUnavailable)
		}
		require.Empty(t, m.objects)
		require.Empty(t, m.versions)
		retry := descriptor(2)
		retry.Main, retry.Partitions = 11, nil
		pin, err := m.Acquire(t.Context(), retry.IntoProto(), nil)
		require.NoError(t, err)
		defer pin.Release(t.Context())
		require.EqualValues(t, 2, reads.Load())
	})
}

func TestPartitionLoadFailureLeavesOldViewAndCleansPartialObjects(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	m := NewManager("/data", func(_ context.Context, path string) (storage.BM25StatsReader, error) {
		if path == testDiffPath(int64(2183970971)) && fail.Load() {
			return nil, merr.WrapErrServiceUnavailableMsg("injected read failure")
		}
		return oneRow(7), nil
	}, nil)
	v1, v3 := descriptor(1, int64(3207222276)), descriptor(3, int64(3207222276), int64(1296077829), int64(2183970971))

	old, err := m.Acquire(t.Context(), v1.IntoProto(), nil)
	require.NoError(t, err)
	defer old.Release(t.Context())
	require.NoError(t, old.PreparePartitions(t.Context(), nil))

	next, err := m.Acquire(t.Context(), v3.IntoProto(), nil)
	require.NoError(t, err)
	defer next.Release(t.Context())
	require.ErrorIs(t, next.PreparePartitions(t.Context(), nil), merr.ErrServiceUnavailable)
	require.Nil(t, next.scoped)
	require.Len(t, m.objects, 1)
	require.Equal(t, 1, m.objects[testDiffPath(int64(3207222276))].refs)
	fail.Store(false)
	require.NoError(t, next.PreparePartitions(t.Context(), nil))
	require.Len(t, next.scoped, 3)
}

func TestLoadSameVersionKeepsExistingStats(t *testing.T) {
	reads := 0
	m := NewManager("/data", func(context.Context, string) (storage.BM25StatsReader, error) {
		reads++
		return oneRow(7), nil
	}, nil)
	original := descriptor(1, 3207222276)

	pin, err := m.Acquire(t.Context(), original.IntoProto(), nil)
	require.NoError(t, err)
	defer pin.Release(t.Context())
	require.NoError(t, pin.PreparePartitions(t.Context(), nil))
	changed := descriptor(1, 3207222276, 1165086283)
	replay := changed.IntoProto()
	replay.Partitions[0].Diffs[0].FileIds = []int64{-1}
	reused, err := m.Acquire(t.Context(), replay, nil)
	require.NoError(t, err)
	defer reused.Release(t.Context())
	require.Same(t, pin.version, reused.version)
	require.Equal(t, 1, reads)
	stats, err := pin.SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.EqualValues(t, 1, stats.NumRow())

	invalidView := original.IntoProto()
	invalidView.LegacyPartitions = []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 10, SegmentIds: []int64{2, 2}}}
	_, err = m.Acquire(t.Context(), invalidView, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity, "cache hits still validate the View's legacy membership")

	changed.Version++
	replay.Ref.Field.Version = changed.Version
	_, err = m.Acquire(t.Context(), replay, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	latest, err := m.Acquire(t.Context(), changed.IntoProto(), nil)
	require.NoError(t, err)
	require.NoError(t, latest.PreparePartitions(t.Context(), nil))
	require.Equal(t, 2, reads)
	defer latest.Release(t.Context())
	stats, err = latest.SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.EqualValues(t, 2, stats.NumRow())
}

func TestViewCancellationStopsAnInFlightAcquire(t *testing.T) {
	started := make(chan struct{})
	stopped := make(chan struct{})
	done := make(chan error, 1)
	m := NewManager("/data", func(ctx context.Context, _ string) (storage.BM25StatsReader, error) {
		close(started)
		<-ctx.Done()
		close(stopped)
		return nil, ctx.Err()
	}, nil)
	v := descriptor(1)
	v.Main, v.Partitions = 3570860377, nil
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _, err := m.Acquire(ctx, v.IntoProto(), nil); done <- err }()
	<-started
	_, err := m.Acquire(t.Context(), v.IntoProto(), nil)
	require.ErrorIs(t, err, nodescheduler.ErrDelay)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the last waiter left without canceling the file read")
	}
	require.Empty(t, m.versions)
	require.Empty(t, m.objects)
}

func TestNegativeTotalsAreClampedOnlyInQueryCopy(t *testing.T) {
	negative := storage.NewBM25Stats()
	negative.Minus(oneRow(7))
	m := NewManager("/data", func(context.Context, string) (storage.BM25StatsReader, error) { return negative, nil }, nil)
	main := descriptor(1)
	main.Main, main.Partitions = 101, nil
	for _, info := range []*model.GlobalStatsInfo{main, descriptor(2, 102)} {
		h, err := m.Acquire(t.Context(), info.IntoProto(), nil)
		require.NoError(t, err)
		require.NoError(t, h.PreparePartitions(t.Context(), nil))
		sum, err := h.SelectTerms([]uint32{7})
		require.NoError(t, err)
		require.Zero(t, sum.NumRow())
		require.Zero(t, sum.NumToken())
		require.Zero(t, sum.DocumentFrequency(7))
		require.EqualValues(t, -1, negative.NumRow())
		require.EqualValues(t, -2, negative.NumToken())
		require.EqualValues(t, -1, negative.DocumentFrequency(7))
		require.NoError(t, h.Release(t.Context()))
	}
	require.Empty(t, m.versions)
	require.Empty(t, m.objects)
}

func TestViewsReuseVersionUntilLastRelease(t *testing.T) {
	reads := 0
	m := NewManager("/data", func(context.Context, string) (storage.BM25StatsReader, error) {
		reads++
		return oneRow(7), nil
	}, nil)
	info := descriptor(1)
	info.Main, info.Partitions = 11, nil
	first, err := m.Acquire(t.Context(), info.IntoProto(), nil)
	require.NoError(t, err)
	second, err := m.Acquire(t.Context(), info.IntoProto(), nil)
	require.NoError(t, err)
	require.NotNil(t, second)
	require.Same(t, first.version, second.version)
	require.NoError(t, first.Release(t.Context()))
	require.Len(t, m.objects, 1)
	require.Equal(t, 1, reads)
	require.NoError(t, second.Release(t.Context()))
	require.Empty(t, m.objects)
	require.Empty(t, m.versions)
}

func TestSameGlobalVersionUsesEachViewsFallback(t *testing.T) {
	useLegacyCache(t)
	m := NewManager("", func(context.Context, string) (storage.BM25StatsReader, error) {
		return oneRow(7), nil
	}, func(_ context.Context, _ model.GlobalStatsKey, missing map[int64]int64) (map[int64][]string, error) {
		return map[int64][]string{1: {"a"}, 2: {"b"}, 3: {"c"}}, nil
	})
	prepare := func(ids ...int64) *Handle {
		t.Helper()
		info := descriptor(0).IntoProto()
		info.Partitions = nil
		info.LegacyPartitions = []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 10, SegmentIds: ids}}
		h, err := m.Acquire(t.Context(), info, nil)
		require.NoError(t, err)
		require.NoError(t, h.PreparePartitions(t.Context(), nil))
		return h
	}
	old := prepare(1, 2)
	next := prepare(3)
	require.Same(t, old.version, next.version)
	require.Equal(t, []int64{1, 2}, old.legacyIDs)
	require.Equal(t, []int64{3}, next.legacyIDs)
	require.NoError(t, old.Release(t.Context()))
	require.Len(t, next.legacy.snapshot(), 1)
	require.Contains(t, next.legacy.snapshot(), int64(3))
	require.NoError(t, next.Release(t.Context()))
}

func TestChannelBaselineDropQueueAndOldVersion(t *testing.T) {
	a, b, diff := oneRow(7), oneRow(8), oneRow(7)
	channel := a.Clone()
	channel.Merge(b)
	pNew := a.Clone()
	pNew.Merge(diff)
	channelNew := channel.Clone()
	channelNew.Merge(diff)
	files := map[int64]*storage.BM25Stats{int64(2734363879): channel, int64(3904455907): a, int64(1908438681): b, int64(2760624628): pNew, int64(4151476790): channelNew, int64(204705451): b}
	objects := make(map[string]*storage.BM25Stats, len(files))
	for id, stats := range files {
		objects[testMainPath(id)] = stats
	}
	objects[testDiffPath(1165086283)] = diff
	var mu sync.Mutex
	reads := map[string]int{}
	m := NewManager("/data", func(_ context.Context, path string) (storage.BM25StatsReader, error) {
		mu.Lock()
		reads[path]++
		mu.Unlock()
		return objects[path], nil
	}, nil)
	v1 := descriptor(1)
	v1.Main = int64(2734363879)
	v1.Partitions = []model.GlobalStatsPartition{{PartitionID: 10, Main: int64(3904455907), Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {1: {FileIDs: []int64{int64(1165086283)}}}}}, {PartitionID: 20, Main: int64(1908438681)}}

	old, err := m.Acquire(t.Context(), v1.IntoProto(), nil)
	require.NoError(t, err)
	defer old.Release(t.Context())
	require.NoError(t, old.PreparePartitions(t.Context(), nil))
	require.Equal(t, map[string]int{testMainPath(int64(2734363879)): 1, testDiffPath(int64(1165086283)): 1}, reads, "live partition mains are not loaded")
	v2 := v1.Clone()
	v2.Version = 2
	v2.DroppedPartitions = []int64{10}

	h, err := m.Acquire(t.Context(), v2.IntoProto(), nil)
	require.NoError(t, err)
	require.NoError(t, h.PreparePartitions(t.Context(), nil))
	stats, err := h.SelectTerms([]uint32{7, 8})
	require.NoError(t, err)
	require.EqualValues(t, 1, stats.NumRow())
	require.EqualValues(t, 2, stats.NumToken())
	h.Release(t.Context())
	require.Equal(t, 1, reads[testDiffPath(int64(1165086283))], "dropped diffs were not reloaded")
	v3 := v2.Clone()
	v3.Version = 3
	v3.Main = int64(4151476790)
	v3.Partitions[0].Main = int64(2760624628)
	v3.Partitions[0].Diffs = nil

	h, err = m.Acquire(t.Context(), v3.IntoProto(), nil)
	require.NoError(t, err)
	require.NoError(t, h.PreparePartitions(t.Context(), nil))
	stats, err = h.SelectTerms([]uint32{7, 8})
	require.NoError(t, err)
	require.EqualValues(t, 1, stats.NumRow())
	h.Release(t.Context())
	v4 := v3.Clone()
	v4.Version = 4
	v4.Main = int64(204705451)
	v4.DroppedPartitions = nil
	v4.Partitions = v4.Partitions[1:]
	latest, err := m.Acquire(t.Context(), v4.IntoProto(), nil)
	require.NoError(t, err)
	defer latest.Release(t.Context())
	require.NoError(t, latest.PreparePartitions(t.Context(), nil))
	stats, err = latest.SelectTerms([]uint32{7, 8})
	require.NoError(t, err)
	require.EqualValues(t, 1, stats.NumRow())
	require.Contains(t, m.versions, reference(v1))
	stats, err = old.SelectTerms([]uint32{7, 8})
	require.NoError(t, err)
	require.EqualValues(t, 3, stats.NumRow(), "old pinned version keeps its original corpus")
	require.EqualValues(t, 1, a.NumRow(), "negative contribution never mutates the shared object")
}

func testMainPath(id int64) string {
	return storage.GlobalBM25MainPath("/data", 1, "v1", 101, 1, id)
}

func testDiffPath(id int64) string {
	return storage.GlobalBM25DiffPath("/data", 1, "v1", 101, id)
}

func TestGlobalStatsDiffSharedOnlyWithinVChannelField(t *testing.T) {
	reads := make(map[string]int)
	m := NewManager("files", func(_ context.Context, path string) (storage.BM25StatsReader, error) {
		reads[path]++
		return oneRow(7), nil
	}, nil)
	first := descriptor(1, int64(2286545522))
	var handles []*Handle
	for _, mutate := range []func(*model.GlobalStatsKey){
		func(*model.GlobalStatsKey) {},
		func(k *model.GlobalStatsKey) { k.CollectionID++ },
		func(k *model.GlobalStatsKey) { k.VChannel = "v2" },
		func(k *model.GlobalStatsKey) { k.FieldID++ },
		func(k *model.GlobalStatsKey) { k.GlobalID++ },
	} {
		info := first.Clone()
		mutate(&info.Key)

		h, err := m.Acquire(t.Context(), info.IntoProto(), nil)
		require.NoError(t, err)
		defer h.Release(t.Context())
		require.NoError(t, h.PreparePartitions(t.Context(), nil))
		handles = append(handles, h)
	}
	require.Len(t, reads, 4)
	sharedPath := storage.GlobalBM25DiffPath("files", 1, "v1", 101, 2286545522)
	require.Equal(t, 1, reads[sharedPath])
	require.Equal(t, 2, m.objects[sharedPath].refs)
	require.NoError(t, handles[0].Release(t.Context()))
	require.NotContains(t, m.versions, reference(first))
	require.Equal(t, 1, m.objects[sharedPath].refs)
	stats, err := handles[len(handles)-1].SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.EqualValues(t, 1, stats.NumRow())
}

func TestGlobalStatsTruncateFiltersBeforeObjectIO(t *testing.T) {
	var mu sync.Mutex
	reads := map[string]int{}
	m := NewManager("/data", func(_ context.Context, path string) (storage.BM25StatsReader, error) {
		mu.Lock()
		reads[path]++
		mu.Unlock()
		if path == testMainPath(101) || path == testMainPath(99) || path == testDiffPath(99) {
			return nil, merr.WrapErrDataIntegrityMsg("expired object must not be read")
		}
		return oneRow(7), nil
	}, nil)
	old := descriptor(1, 1)

	pinned, err := m.Acquire(t.Context(), old.IntoProto(), nil)
	require.NoError(t, err)
	require.NoError(t, pinned.PreparePartitions(t.Context(), nil))
	defer pinned.Release(t.Context())
	info := descriptor(2)
	info.TruncateTT = 100
	info.Main = 99
	info.DroppedPartitions = []int64{20}
	info.Partitions = []model.GlobalStatsPartition{
		{PartitionID: 10, Main: 101, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {1: {FileIDs: []int64{99}, DmlTs: 100}, 2: {FileIDs: []int64{2}, DmlTs: 101}, 3: {FileIDs: []int64{3}, DmlTs: 200}}}},
		{PartitionID: 20, Main: 101},
	}
	// Exercise the actual DataView/load RPC descriptor roundtrip.
	loaded := info.IntoProto()

	h, err := m.Acquire(t.Context(), loaded, nil)
	require.NoError(t, err)
	require.NoError(t, h.PreparePartitions(t.Context(), nil))
	defer h.Release(t.Context())
	stats, err := h.SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.EqualValues(t, 2, stats.NumRow())
	older, err := pinned.SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.EqualValues(t, 1, older.NumRow())
	require.Equal(t, map[string]int{testDiffPath(1): 1, testDiffPath(2): 1, testDiffPath(3): 1}, reads)
	empty := info.Clone()
	empty.Version++
	empty.TruncateTT = 300

	h2, err := m.Acquire(t.Context(), empty.IntoProto(), nil)
	require.NoError(t, err)
	require.NoError(t, h2.PreparePartitions(t.Context(), nil))
	defer h2.Release(t.Context())
	stats, err = h2.SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.Zero(t, stats.NumRow())
	require.Len(t, reads, 3, "empty logical version does not load placeholders or stale resources")
}

func TestLegacyUpdatesOnlyExcludeTheSameField(t *testing.T) {
	useLegacyCache(t)
	started := make(chan struct{})
	m := NewManager("", func(context.Context, string) (storage.BM25StatsReader, error) {
		return oneRow(7), nil
	}, func(ctx context.Context, _ model.GlobalStatsKey, _ map[int64]int64) (map[int64][]string, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	first := descriptor(1)
	first.Partitions = nil
	load := first.IntoProto()
	load.LegacyPartitions = []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 10, SegmentIds: []int64{1}}}
	pin, err := m.Acquire(t.Context(), load, nil)
	require.NoError(t, err)
	defer pin.Release(t.Context())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- pin.PreparePartitions(ctx, nil) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("legacy lookup did not start")
	}
	key := first.Key
	_, err = m.AcquireViewLegacy(t.Context(), key, map[int64][]string{1: {"a"}})
	require.ErrorIs(t, err, nodescheduler.ErrDelay)
	key.FieldID++
	h, err := m.AcquireViewLegacy(t.Context(), key, map[int64][]string{1: {"a"}})
	require.NoError(t, err)
	require.NoError(t, h.Release(t.Context()))
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Zero(t, m.legacy.Len())
}

func useLegacyCache(t *testing.T) string {
	t.Helper()
	paramtable.Init()
	cache := &paramtable.Get().LocalStorageCfg.Path
	old := cache.GetValue()
	require.NoError(t, paramtable.Get().Save(cache.Key, t.TempDir()))
	t.Cleanup(func() { _ = paramtable.Get().Save(cache.Key, old) })
	return filepath.Join(cache.GetValue(), common.LocalCacheRootPath, paramtable.GetStringNodeID(), "bm25", "queryview")
}

func TestLegacyBatchSurvivesConcurrentLastRelease(t *testing.T) {
	dir := useLegacyCache(t)
	limiter := getFileLoadLimiter()
	defer limiter.SetCapacity(limiter.Cap())
	limiter.SetCapacity(2)
	started, resume := make(chan string, 2), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	var shared atomic.Int32
	m := NewManager("", func(ctx context.Context, path string) (storage.BM25StatsReader, error) {
		if path == "shared" {
			shared.Add(1)
		} else {
			started <- path
			<-resume
		}
		return oneRow(7), nil
	}, nil)
	key := descriptor(1).Key
	old, err := m.AcquireViewLegacy(t.Context(), key, map[int64][]string{1: {"shared"}})
	require.NoError(t, err)
	var next *Handle
	done := make(chan error, 1)
	go func() {
		var loadErr error
		next, loadErr = m.AcquireViewLegacy(t.Context(), key, map[int64][]string{1: {"shared"}, 2: {"a"}, 3: {"b"}})
		done <- loadErr
	}()
	for range 2 {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("both missing segments should load concurrently")
		}
	}
	require.True(t, m.mu.TryLock())
	m.mu.Unlock()
	require.True(t, old.legacy.mu.TryLock())
	old.legacy.mu.Unlock()
	require.NoError(t, old.Release(t.Context()))
	unblock()
	require.NoError(t, <-done)
	require.EqualValues(t, 2, shared.Load(), "the previously shared segment was retired while loading")
	require.Empty(t, started, "completed segment reads must be reused")
	stats, err := next.SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.EqualValues(t, 3, stats.DocumentFrequency(7))
	require.NoError(t, next.Release(t.Context()))
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestLegacyRetirementRechecksLastReferences(t *testing.T) {
	for _, change := range []string{"load", "drop"} {
		t.Run(change, func(t *testing.T) {
			dir := useLegacyCache(t)
			started, resume := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resume) })
			defer unblock()
			var reads atomic.Int32
			m := NewManager("", func(_ context.Context, path string) (storage.BM25StatsReader, error) {
				if path == "a" && reads.Add(1) == 2 {
					close(started)
					<-resume
				}
				return oneRow(7), nil
			}, nil)
			key := descriptor(1).Key
			old, err := m.AcquireViewLegacy(t.Context(), key, map[int64][]string{1: {"a"}, 2: {"b"}})
			require.NoError(t, err)
			shared, err := m.AcquireViewLegacy(t.Context(), key, map[int64][]string{2: {"b"}})
			require.NoError(t, err)
			// Pause the subtraction of segment 1 after selecting the last references.
			require.NoError(t, os.Remove(old.legacy.snapshot()[1].path))
			done := make(chan error, 1)
			go func() { done <- old.Release(t.Context()) }()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("expected retirement of segment 1")
			}
			var next *Handle
			if change == "load" {
				next, err = m.AcquireViewLegacy(t.Context(), key, map[int64][]string{1: {"a"}})
				require.NoError(t, err)
			} else {
				require.NoError(t, shared.Release(t.Context()))
			}
			unblock()
			require.ErrorIs(t, <-done, nodescheduler.ErrDelay)
			require.EqualValues(t, 2, old.legacy.stats.NumRow())
			require.NoError(t, old.Release(t.Context()))
			if next != nil {
				require.EqualValues(t, 2, next.legacy.stats.NumRow())
				require.EqualValues(t, 1, next.legacy.snapshot()[1].refs.Load())
				require.NoError(t, shared.Release(t.Context()))
				require.EqualValues(t, 1, next.legacy.stats.NumRow())
				require.NoError(t, next.Release(t.Context()))
			}
			require.Zero(t, m.legacy.Len())
			files, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Empty(t, files)
		})
	}
}

func TestLegacyDiskFullAbortsViewPreparation(t *testing.T) {
	dir := useLegacyCache(t)
	m := NewManager("", func(context.Context, string) (storage.BM25StatsReader, error) {
		return oneRow(7), nil
	}, func(context.Context, model.GlobalStatsKey, map[int64]int64) (map[int64][]string, error) {
		return map[int64][]string{2: {"b"}, 3: {"c"}}, nil
	})
	info := descriptor(2, 11)
	load := info.IntoProto()
	load.LegacyPartitions = []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 10, SegmentIds: []int64{2, 3}}}
	old, err := m.AcquireViewLegacy(t.Context(), info.Key, map[int64][]string{4: {"a"}})
	require.NoError(t, err)
	defer old.Release(t.Context())

	var syncs atomic.Int32
	patch := mockey.Mock((*os.File).Sync).When(func(f *os.File) bool {
		return filepath.Dir(f.Name()) == dir && syncs.Add(1) == 2
	}).To(func(f *os.File) error {
		return &os.PathError{Op: "sync", Path: f.Name(), Err: syscall.ENOSPC}
	}).Build()
	defer patch.UnPatch()

	revisions := map[int64]int64{2: 7, 3: 8}
	h, err := m.Acquire(t.Context(), load, revisions)
	require.NoError(t, err)
	err = h.PreparePartitions(t.Context(), nil)
	require.ErrorIs(t, err, syscall.ENOSPC)
	require.Equal(t, load.LegacyPartitions, h.legacyPartitions)
	require.Equal(t, revisions, h.legacyRevisions)
	require.ErrorIs(t, err, merr.ErrServiceResourceInsufficient)
	require.ErrorContains(t, err, "insufficient local disk space")
	require.True(t, merr.IsRetryableErr(err))
	require.Contains(t, m.versions, reference(info))
	require.Nil(t, h.legacy)
	require.Nil(t, h.scoped)
	require.Empty(t, m.objects)
	require.EqualValues(t, 1, old.legacy.stats.NumRow())
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	require.Equal(t, filepath.Base(old.legacy.snapshot()[4].path), files[0].Name())

	require.NoError(t, h.PreparePartitions(t.Context(), nil))
	require.EqualValues(t, 3, h.legacy.stats.NumRow())
	require.NoError(t, h.Release(t.Context()))
	require.NotContains(t, m.versions, reference(info))
}

func TestLegacyCacheError(t *testing.T) {
	require.ErrorIs(t, legacyCacheError("cache", syscall.EDQUOT), merr.ErrServiceResourceInsufficient)
	require.ErrorIs(t, legacyCacheError("cache", syscall.EACCES), merr.ErrIoFailed)
}

func TestLegacyUnionFollowsPreparedViews(t *testing.T) {
	useLegacyCache(t)
	var mu sync.Mutex
	reads := map[string]int{}
	failRead := false
	m := NewManager("", func(ctx context.Context, path string) (storage.BM25StatsReader, error) {
		mu.Lock()
		reads[path]++
		mu.Unlock()
		if path == "bad" || failRead {
			return nil, os.ErrNotExist
		}
		return oneRow(7), nil
	}, func(_ context.Context, _ model.GlobalStatsKey, ids map[int64]int64) (map[int64][]string, error) {
		paths := map[int64]string{1: "a", 2: "b", 3: "c", 4: "bad", 5: "d"}
		result := make(map[int64][]string)
		for id := range ids {
			if p, ok := paths[id]; ok {
				result[id] = []string{p}
			}
		}
		return result, nil
	})
	makeVersion := func(version int64, ids ...int64) *viewpb.GlobalStatsInfo {
		load := descriptor(version).IntoProto()
		load.Partitions = nil
		if len(ids) > 0 {
			load.LegacyPartitions = []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 10, SegmentIds: ids}}
		}
		return load
	}
	a := makeVersion(1, 1, 2)
	b := makeVersion(2, 2, 3)
	complete := makeVersion(3)
	require.Empty(t, reads)
	pin, err := m.Acquire(t.Context(), a, nil)
	require.NoError(t, err)
	require.NoError(t, pin.PreparePartitions(t.Context(), nil))
	h, err := m.Acquire(t.Context(), b, nil)
	require.NoError(t, err)
	defer h.Release(t.Context())
	require.NoError(t, h.PreparePartitions(t.Context(), nil))
	require.Equal(t, map[string]int{"a": 1, "b": 1, "c": 1}, reads)
	full, err := m.Acquire(t.Context(), complete, map[int64]int64{1: 7})
	require.NoError(t, err)
	require.Nil(t, full.legacyRevisions, "a complete field must not pin other fields' manifest versions")
	defer full.Release(t.Context())
	count := func(h *Handle) int64 {
		sum, err := h.SelectTerms([]uint32{7})
		require.NoError(t, err)
		return sum.NumRow()
	}
	require.EqualValues(t, 3, count(h))
	require.Zero(t, count(full), "a complete version never uses another version's legacy aggregate")
	require.Contains(t, m.versions, model.GlobalStatsRefFromProto(a.Ref))
	// Fail both cache and source reads. The retiring View keeps its references until retry.
	require.NoError(t, os.Remove(pin.legacy.snapshot()[1].path))
	failRead = true
	require.ErrorIs(t, pin.Release(t.Context()), os.ErrNotExist)
	require.Contains(t, m.versions, model.GlobalStatsRefFromProto(a.Ref))
	require.EqualValues(t, 3, count(h))
	failRead = false
	require.NoError(t, pin.Release(t.Context()))
	require.NotContains(t, m.versions, model.GlobalStatsRefFromProto(a.Ref))
	require.EqualValues(t, 2, count(h))
	next, err := m.Acquire(t.Context(), makeVersion(5, 5), nil)
	require.NoError(t, err)
	require.NoError(t, next.PreparePartitions(t.Context(), nil))
	require.Equal(t, 1, reads["d"])
	require.NoError(t, next.Release(t.Context()))
	for _, id := range []int64{4, 6} { // unreadable object, missing segment resource
		bad := makeVersion(id, id)

		failed, err := m.Acquire(t.Context(), bad, nil)
		require.NoError(t, err)
		err = failed.PreparePartitions(t.Context(), nil)
		if id == 6 {
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		} else {
			require.ErrorIs(t, err, os.ErrNotExist)
		}
		require.Nil(t, failed.legacy)
		require.EqualValues(t, 2, count(h))
		require.NoError(t, failed.Release(t.Context()))
		require.NotContains(t, m.versions, model.GlobalStatsRefFromProto(bad.Ref))
	}
	pending := makeVersion(4)
	pending.HasUnresolvedSegments = true
	_, err = m.Acquire(t.Context(), pending, nil)
	require.Error(t, err)
	require.EqualValues(t, 2, count(h))
}

func TestViewLegacySharesSegmentsAndRetriesRelease(t *testing.T) {
	useLegacyCache(t)
	var mu sync.Mutex
	reads := map[string]int{}
	fail := false
	m := NewManager("", func(_ context.Context, path string) (storage.BM25StatsReader, error) {
		mu.Lock()
		reads[path]++
		mu.Unlock()
		if fail {
			return nil, os.ErrNotExist
		}
		return oneRow(7), nil
	}, nil)
	key := model.GlobalStatsKey{CollectionID: 1, VChannel: "v1", FieldID: 101}
	local, err := m.AcquireViewLegacy(t.Context(), key, map[int64][]string{1: {"a"}, 2: {"b"}})
	require.NoError(t, err)
	require.Empty(t, m.versions)
	info := descriptor(1)
	info.Partitions = nil
	load := info.IntoProto()
	load.LegacyPartitions = []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 10, SegmentIds: []int64{2}}}
	pin, err := m.Acquire(t.Context(), load, nil)
	require.NoError(t, err)
	require.NoError(t, pin.PreparePartitions(t.Context(), nil))
	require.Len(t, m.versions, 1)
	require.Equal(t, map[string]int{"a": 1, "b": 1}, reads)
	require.Same(t, local.legacy, pin.legacy)
	require.NoError(t, os.Remove(local.legacy.snapshot()[1].path))
	fail = true
	require.ErrorIs(t, local.Release(t.Context()), os.ErrNotExist)
	require.EqualValues(t, 2, pin.legacy.stats.NumRow())
	fail = false
	require.NoError(t, local.Release(t.Context()))
	require.NoError(t, local.Release(t.Context()))
	require.EqualValues(t, 1, pin.legacy.stats.NumRow())
	require.EqualValues(t, 1, pin.legacy.snapshot()[2].refs.Load())
	require.NoError(t, pin.Release(t.Context()))
	require.NotContains(t, m.versions, reference(info))
	require.Zero(t, m.legacy.Len())
}

func TestLegacyPartitionScopeFollowsViewWithoutReloadingGlobal(t *testing.T) {
	useLegacyCache(t)
	var requests []map[int64]int64
	var mu sync.Mutex
	reads := map[string]int{}
	m := NewManager("/data", func(_ context.Context, path string) (storage.BM25StatsReader, error) {
		mu.Lock()
		reads[path]++
		mu.Unlock()
		return oneRow(7), nil
	}, func(_ context.Context, _ model.GlobalStatsKey, missing map[int64]int64) (map[int64][]string, error) {
		requests = append(requests, missing)
		return map[int64][]string{1: {"a"}, 2: {"b"}}, nil
	})
	info := descriptor(1)
	info.Partitions = nil // A legacy-only partition has no Global main or diffs.
	load := info.IntoProto()
	load.LegacyPartitions = []*viewpb.GlobalStatsLegacyPartition{
		{PartitionId: 10, SegmentIds: []int64{1}},
		{PartitionId: 20, SegmentIds: []int64{2}},
	}
	revisions := map[int64]int64{1: 7, 2: 8}
	require.Empty(t, requests)
	prepare := func(ids []int64) *Handle {
		t.Helper()
		h, err := m.Acquire(t.Context(), load, revisions)
		require.NoError(t, err)
		require.NoError(t, h.PreparePartitions(t.Context(), ids))
		require.Nil(t, h.legacyPartitions)
		require.Nil(t, h.legacyRevisions)
		require.NoError(t, h.PreparePartitions(t.Context(), ids), "retry must not double-pin")
		return h
	}
	rows := func(h *Handle) int64 {
		t.Helper()
		stats, err := h.SelectTerms([]uint32{7})
		require.NoError(t, err)
		return stats.NumRow()
	}

	a := prepare([]int64{10})
	require.Equal(t, []map[int64]int64{{1: 7}}, requests)
	require.Equal(t, map[string]int{"a": 1}, reads)
	require.EqualValues(t, 1, rows(a))
	empty := prepare([]int64{})
	require.Zero(t, rows(empty))
	require.NoError(t, empty.Release(t.Context()))
	both := prepare([]int64{10, 20})
	require.Equal(t, []map[int64]int64{{1: 7}, {2: 8}}, requests)
	require.EqualValues(t, 2, rows(both))
	require.EqualValues(t, 2, both.legacy.snapshot()[1].refs.Load())
	require.EqualValues(t, 1, both.legacy.snapshot()[2].refs.Load())
	require.NoError(t, both.Release(t.Context()))
	require.EqualValues(t, 1, rows(a))
	require.NotContains(t, a.legacy.snapshot(), int64(2))
	again := prepare(nil)
	require.Equal(t, []map[int64]int64{{1: 7}, {2: 8}, {2: 8}}, requests)
	require.Equal(t, map[string]int{"a": 1, "b": 2}, reads)
	require.NoError(t, a.Release(t.Context()))
	require.NoError(t, again.Release(t.Context()))
	require.Zero(t, m.legacy.Len())
	require.Empty(t, m.versions)
}

func TestReleaseSkipsDiffAndSubtractsOnlyUnloadedPartitionMain(t *testing.T) {
	channel := oneRow(7)
	channel.Merge(oneRow(8))
	reads := map[string]int{}
	m := NewManager("/data", func(_ context.Context, path string) (storage.BM25StatsReader, error) {
		reads[path]++
		if path == testMainPath(100) {
			return channel, nil
		}
		return oneRow(8), nil
	}, nil)
	info := descriptor(1, 12)
	info.Main = 100
	info.Partitions[0].Main = 11
	info.Partitions = append(info.Partitions, model.GlobalStatsPartition{PartitionID: 20, Main: 21})

	h, err := m.Acquire(t.Context(), info.IntoProto(), nil)
	require.NoError(t, err)
	defer h.Release(t.Context())
	require.NoError(t, h.PreparePartitions(t.Context(), []int64{20}))
	stats, err := h.SelectTerms([]uint32{7, 8})
	require.NoError(t, err)
	require.EqualValues(t, 1, stats.NumRow())
	require.Equal(t, map[string]int{testMainPath(100): 1, testMainPath(11): 1}, reads)
}

func TestLegacyAggregateKeepsWideDFUntilLastReference(t *testing.T) {
	useLegacyCache(t)
	data := oneRow(7).SerializeGlobalMap()
	common.Endian.PutUint64(data[4:], math.MaxInt32)
	common.Endian.PutUint64(data[12:], math.MaxInt32)
	common.Endian.PutUint32(data[24:], math.MaxInt32)
	m := NewManager("", func(context.Context, string) (storage.BM25StatsReader, error) {
		return storage.DecodeGlobalBM25Stats(data)
	}, nil)
	key := descriptor(1).Key
	first, err := m.AcquireViewLegacy(t.Context(), key, map[int64][]string{1: {"a"}, 2: {"b"}})
	require.NoError(t, err)
	second, err := m.AcquireViewLegacy(t.Context(), key, map[int64][]string{3: {"c"}})
	require.NoError(t, err)
	cached, err := os.ReadFile(first.legacy.snapshot()[1].path)
	require.NoError(t, err)
	require.Equal(t, data, cached)
	combined, err := second.SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.EqualValues(t, 3*int64(math.MaxInt32), combined.DocumentFrequency(7))
	require.NoError(t, first.Release(t.Context()))
	remaining, err := second.SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.EqualValues(t, math.MaxInt32, remaining.DocumentFrequency(7))
	require.NoError(t, second.Release(t.Context()))
	require.Zero(t, m.legacy.Len())
}

func TestPreGlobalViewOwnsLegacyFilesUntilRelease(t *testing.T) {
	useLegacyCache(t)
	m := NewManager("", func(context.Context, string) (storage.BM25StatsReader, error) {
		return oneRow(7), nil
	}, nil)
	key := model.GlobalStatsKey{CollectionID: 1, VChannel: "v1", FieldID: 101}
	h, err := m.AcquireViewLegacy(t.Context(), key, map[int64][]string{1: {"a"}})
	require.NoError(t, err)
	path := h.legacy.snapshot()[1].path
	require.FileExists(t, path)
	require.NoError(t, h.Release(t.Context()))
	require.NoFileExists(t, path)
	require.Zero(t, m.legacy.Len())
}

func TestReplicaReleaseDoesNotWaitForLegacyIOInAnotherShard(t *testing.T) {
	useLegacyCache(t)
	a := NewManager("", nil, nil)
	b := NewManager("", nil, nil)
	key := model.GlobalStatsKey{CollectionID: 1, VChannel: "p_1v0", FieldID: 101}
	sources := map[int64][]string{1: {"old"}}
	a.read = func(context.Context, string) (storage.BM25StatsReader, error) { return oneRow(7), nil }
	old, err := a.AcquireViewLegacy(t.Context(), key, sources)
	require.NoError(t, err)
	started := make(chan struct{})
	b.read = func(ctx context.Context, _ string) (storage.BM25StatsReader, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := b.AcquireViewLegacy(ctx, key, sources)
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("replica 2 did not load its own copy")
	}
	require.NoError(t, old.Release(t.Context()))
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Zero(t, a.legacy.Len())
	require.Zero(t, b.legacy.Len())
}
