//go:build test && dynamic

package sqscheduler

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/execution"
	"github.com/milvus-io/milvus/internal/views/sqscheduler/schedulertest"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type indexedSegment struct {
	segments.Segment
	id int64
}

func (s indexedSegment) ID() int64 { return s.id }

func indexedSearch(t *testing.T, ids ...int64) *stageRequest {
	plan := &querypb.SearchRequest{Req: schedulertest.FloatANN(t, 1), SegmentIDs: ids, DmlChannels: []string{"v1"}}
	reads := &PinnedSegments{Collection: &segments.Collection{}}
	for _, id := range ids {
		reads.Segments = append(reads.Segments, PinnedSegment{Segment: indexedSegment{id: id}, ReadIdentity: id})
	}
	r := newStageRequest(t.Context(), "search", len(ids))
	r.owner = &SQHandle{}
	r.search = &scheduledSearch{req: plan, reads: reads}
	r.search.prepare(execution.SearchScheduling{AllowNQMerge: true})
	return r
}

func TestSQMergeIndex(t *testing.T) {
	q := newHandlePendingQueue()
	a, b, c, d := indexedSearch(t, 1, 2), indexedSearch(t, 2, 3), indexedSearch(t, 1), indexedSearch(t, 1, 2)
	// Segment 2 is in partition 22 and is visible in both request scopes.
	b.search.req.Req.PartitionIDs = []int64{22, 33}
	b.search.compat = makeNQSignature(b.search.req, nil)
	d.search.reads.Segments[1].ReadIdentity = int64(42)
	// Force different exact descriptors under one fingerprint.
	c.search.req.Req.MvccTimestamp++
	c.search.compat = makeNQSignature(c.search.req, nil)
	c.search.compat.hash = a.search.compat.hash
	for _, r := range []*stageRequest{a, b, c, d} {
		q.push(r)
	}
	require.Len(t, q.nqMergeIndex, 1)
	var matches []*stageTask
	collect := func(e *stageTask) bool { matches = append(matches, e); return true }
	q.visitMatches(a.entries[1], 8, collect)
	require.Equal(t, []*stageTask{b.entries[0]}, matches)
	matches = nil
	q.visitMatches(a.entries[0], 1, collect)
	require.Empty(t, matches)
	q.visitMatches(a.entries[0], 8, collect)
	require.Equal(t, []*stageTask{d.entries[0]}, matches)
	for _, r := range []*stageRequest{a, d, b, c} {
		for _, e := range r.entries {
			require.True(t, q.remove(e))
		}
	}
	require.Empty(t, q.nqMergeIndex)
}

func TestSQMergeIndexPinnedReadsAndMVCC(t *testing.T) {
	a := indexedSearch(t, 1, 3, 5)
	reads := a.search.reads.Segments
	require.Equal(t, -1, findSegment(reads, 3, 0))
	require.Equal(t, -1, findSegment(reads, 0, 6))
	require.Equal(t, -1, findSegment(reads, 0, 4))
	require.Equal(t, 1, findSegment(reads, 2, 3))
	require.Equal(t, 2, findSegment(reads, 2, 5))

	b := indexedSearch(t, 1)
	b.search.req.Req.MvccTimestamp++
	b.search.compat = makeNQSignature(b.search.req, nil)
	b.search.compat.hash = a.search.compat.hash
	q := newHandlePendingQueue()
	q.push(a)
	q.push(b)
	require.NotSame(t, a.search.bucket, b.search.bucket)
	q.remove(b.entries[0])
	require.Same(t, a.search.bucket, q.nqMergeIndex[a.search.compat.hash])
}

func TestSQDispatchChangingSegmentMembers(t *testing.T) {
	setExecutionSlots(t, "1")
	scheduler := NewSQScheduler(718, metrics.QueryNodeSQScheduler)
	defer scheduler.Close()
	h, _ := scheduler.BeginSQ(t.Context(), SQInput[SQMeta]{})
	defer h.Payload.Close()
	// Queue three groups before the first free slot. Each pair shares a
	// different read and the second member's ordinal can differ.
	groups := []*stageRequest{indexedSearch(t, 1, 2), indexedSearch(t, 1, 3), indexedSearch(t, 2, 3)}
	got := make(chan []*stageTask, 3)
	mock := mockey.Mock(scanMergedSegment).To(func(_ context.Context, members []*stageTask) ([]error, error) { got <- members; return nil, nil }).Build()
	defer mock.UnPatch()
	require.NoError(t, h.Payload.submit(groups))
	receive(t, h.Payload.run.done)
	require.NoError(t, h.Payload.run.err)
	for _, want := range [][]*stageTask{{groups[0].entries[0], groups[1].entries[0]}, {groups[0].entries[1], groups[2].entries[0]}, {groups[1].entries[1], groups[2].entries[1]}} {
		require.Equal(t, want, receive(t, got))
	}
}

func TestSQMergedExportFailsOnlyItsHandle(t *testing.T) {
	setExecutionSlots(t, "1")
	s := NewSQScheduler(720, metrics.QueryNodeSQScheduler)
	defer s.Close()
	blocked, gate := make(chan int, 1), make(chan struct{})
	resume := sync.OnceFunc(func() { close(gate) })
	defer resume()
	block := launchRead(s, blockingRead(t.Context(), "query", 1, blocked, gate))
	receive(t, blocked)
	failure := viewerror.NewViewInvalidated("member export failed")
	patch := mockey.Mock(scanMergedSegment).Return([]error{failure, nil}, nil).Build()
	defer patch.UnPatch()
	var results []*handleExecution
	for range 2 {
		h, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
		require.NoError(t, err)
		defer h.Payload.Close()
		r := indexedSearch(t, 1)
		r.ctx = h.Payload.ctx
		err = h.Payload.submit([]*stageRequest{r})
		require.NoError(t, err)
		results = append(results, h.Payload.run)
	}
	resume()
	require.NoError(t, receive(t, block))
	for _, r := range results {
		receive(t, r.done)
	}
	require.Same(t, failure, results[0].err)
	require.NoError(t, results[1].err)
}

func TestSQMergedFollowerQueueBudget(t *testing.T) {
	setExecutionSlots(t, "1")
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "1")
	temporaryConfig(t, &cfg.MaxQueueWait, "1h")
	s := NewSQScheduler(722, metrics.QueryNodeSQScheduler)
	defer s.Close()
	gate, entered := make(chan struct{}), make(chan int, 1)
	unblock := sync.OnceFunc(func() { close(gate) })
	defer unblock()
	block := launchRead(s, blockingRead(t.Context(), "query", 1, entered, gate))
	receive(t, entered)

	started := make(chan []*stageTask, 1)
	drain := make(chan struct{})
	release := sync.OnceFunc(func() { close(drain) })
	defer mockey.Mock(scanMergedSegment).To(func(ctx context.Context, members []*stageTask) ([]error, error) {
		started <- members
		select {
		case <-drain:
			return nil, nil
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		}
	}).Build().UnPatch()
	defer release()

	submit := func(requests ...*stageRequest) *SQHandle {
		begin, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
		require.NoError(t, err)
		h := begin.Payload
		for _, r := range requests {
			r.ctx = h.ctx
		}
		err = h.submit(requests)
		require.NoError(t, err)
		return h
	}
	primary := indexedSearch(t, 1)
	owner := submit(primary)
	defer owner.Close()
	expired := submit(indexedSearch(t, 1), indexedSearch(t, 1))
	defer expired.Close()
	// Force dispatch to discover expiry while visiting a matching candidate.
	// The delayed timer cannot remove the expired siblings before this visit.
	s.mu.Lock()
	expired.queueExpires = time.Now()
	s.mu.Unlock()

	temporaryConfig(t, &cfg.MaxQueueWait, "300ms")
	full, partial := indexedSearch(t, 1), indexedSearch(t, 1, 2)
	fullOwner := submit(full)
	defer fullOwner.Close()
	partialOwner := submit(partial)
	defer partialOwner.Close()
	unblock()
	require.NoError(t, receive(t, block))
	members := receive(t, started)
	require.Len(t, members, 3)
	require.Same(t, primary.entries[0], members[0])
	require.Same(t, full.entries[0], members[1])
	require.Same(t, partial.entries[0], members[2])
	for _, h := range []*SQHandle{expired, partialOwner} {
		receive(t, h.run.done)
		require.ErrorIs(t, h.run.err, merr.ErrServiceTooManyRequests)
	}
	s.mu.Lock()
	timer := fullOwner.queueTimer
	live := members[0].running.live
	s.mu.Unlock()

	require.Nil(t, timer)
	require.Equal(t, 2, live)
	release()
	for _, stage := range []*handleExecution{owner.run, fullOwner.run} {
		receive(t, stage.done)
		require.NoError(t, stage.err)
	}
}

func TestSQMergeIndexSteadyStateAllocs(t *testing.T) {
	a, b := indexedSearch(t, 1, 2), indexedSearch(t, 2, 3)
	idx := make(nqMergeIndex)
	idx.add(a)
	b.entries[0].queued = true
	count := 0
	visit := func(*stageTask) bool { count++; return true }
	allocs := testing.AllocsPerRun(100, func() { idx.add(b); idx.visitMatches(a.entries[1], 64, visit); idx.remove(b) })
	require.Positive(t, count)
	require.Zero(t, allocs)
}

func TestSQMergedScanCancellation(t *testing.T) {
	for _, cancelBoth := range []bool{false, true} {
		t.Run(fmt.Sprintf("all_%t", cancelBoth), func(t *testing.T) {
			setExecutionSlots(t, "1")
			s := NewSQScheduler(719, metrics.QueryNodeSQScheduler)
			defer s.Close()
			a, _ := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
			b, _ := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
			defer a.Payload.Close()
			defer b.Payload.Close()
			blocked, gate := make(chan int, 1), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(gate) })
			defer unblock()
			block := launchRead(s, blockingRead(t.Context(), "query", 1, blocked, gate))
			receive(t, blocked)
			running := make(chan context.Context, 1)
			gate2 := make(chan struct{})
			release := sync.OnceFunc(func() { close(gate2) })
			defer release()
			failure := viewerror.NewViewInvalidated("pinned segment was replaced")
			patch := mockey.Mock(scanMergedSegment).To(func(ctx context.Context, _ []*stageTask) ([]error, error) {
				running <- ctx
				select {
				case <-gate2:
					return nil, failure
				case <-ctx.Done():
					return nil, context.Cause(ctx)
				}
			}).Build()
			defer patch.UnPatch()
			var logical [2]*handleExecution
			physical := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
			for i, h := range []*SQHandle{a.Payload, b.Payload} {
				r := indexedSearch(t, 1, 2)
				r.ctx = h.ctx
				r.release = func() { close(physical[i]) }
				err := h.submit([]*stageRequest{r})
				require.NoError(t, err)
				logical[i] = h.run
			}
			unblock()
			require.NoError(t, receive(t, block))
			ctx := receive(t, running)
			a.Payload.Close()
			receive(t, logical[0].done)
			require.ErrorIs(t, logical[0].err, context.Canceled)
			require.Positive(t, logical[0].observation.ExecutionDuration)
			require.NoError(t, context.Cause(ctx))
			if cancelBoth {
				b.Payload.Close()
				receive(t, ctx.Done())
				require.ErrorIs(t, context.Cause(ctx), context.Canceled)
			}
			release()
			receive(t, logical[1].done)
			if cancelBoth {
				require.ErrorIs(t, logical[1].err, context.Canceled)
			} else {
				require.Same(t, failure, logical[1].err)
			}
			b.Payload.Close()
			for _, r := range physical {
				receive(t, r)
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			require.Zero(t, s.queue.len())
			require.Zero(t, s.slots.active)
		})
	}
}

// Compare indexing a small request. Both methods start with
// borrowed plan bytes; the string key includes a length-framed MVCC suffix.
func BenchmarkNQSignature(b *testing.B) {
	for _, size := range []int{128, 65536} {
		plan := make([]byte, size)
		q := &querypb.SearchRequest{Req: &internalpb.SearchRequest{CollectionID: 1, Topk: 10}, DmlChannels: []string{"v1"}}
		mvcc := &viewpb.QueryPlanMVCC{GrowingTimetick: 20, TransformingTimetick: 10}
		b.Run(fmt.Sprintf("plan_%d/fingerprint", size), func(b *testing.B) {
			b.ReportAllocs()
			index := make(map[uint64]*nqSignature)
			for i := 0; i < b.N; i++ {
				q.Req.SerializedExprPlan = plan
				sig := makeNQSignature(q, nil)
				if prev := index[sig.hash]; prev == nil {
					index[sig.hash] = sig
				} else if !sig.equal(prev) {
					b.Fatal("unequal signature")
				}
			}
		})
		b.Run(fmt.Sprintf("plan_%d/string", size), func(b *testing.B) {
			b.ReportAllocs()
			enc := proto.MarshalOptions{Deterministic: true}
			index := make(map[string]struct{})
			q.Req.SerializedExprPlan = plan
			for i := 0; i < b.N; i++ {
				key := binary.AppendUvarint(nil, uint64(proto.Size(mvcc)))
				key, err := enc.MarshalAppend(key, mvcc)
				if err != nil {
					b.Fatal(err)
				}
				key, err = enc.MarshalAppend(key, q)
				if err != nil {
					b.Fatal(err)
				}
				s := string(key)
				if _, ok := index[s]; !ok {
					index[s] = struct{}{}
				}
			}
		})
	}
}

func TestSQPollPrimaryKeepsSlotAfterMergedScan(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprintf("lateArrival=%t", late), func(t *testing.T) {
			setExecutionSlots(t, "1")
			cfg := &paramtable.Get().QueryNodeCfg
			temporaryConfig(t, &cfg.MaxQueueWaitRatio, "1")
			temporaryConfig(t, &cfg.MaxQueueWait, "1h")
			q := &trackedQueue{handlePendingQueue: newHandlePendingQueue()}
			s := newSQScheduler(746, q, metrics.QueryNodeSQScheduler)
			t.Cleanup(s.Close)
			a, b := newPollHandle(t, s), newPollHandle(t, s)
			first, resume := make(chan int, 1), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resume) })
			defer unblock()
			var order []string
			wide, narrow := indexedSearch(t, 2, 3), indexedSearch(t, 2)
			if late {
				wide = indexedSearch(t, 1, 2, 3)
			} else {
				// Queue both before A starts so its first claim wins by rank.
				busy := newPollHandle(t, s)
				require.NoError(t, busy.submit([]*stageRequest{blockingRead(busy.ctx, "query", 1, first, resume)}))
				receive(t, first)
			}
			wide.ctx, narrow.ctx = a.ctx, b.ctx
			wide.visit = func(_ context.Context, i int) error {
				if late && i == 0 {
					first <- i
					<-resume
				}
				order = append(order, "scan")
				return nil
			}
			narrow.successor = newStageRequest(b.ctx, "search_reduce", 1)
			narrow.successor.visit = func(context.Context, int) error {
				order = append(order, "reduce")
				return nil
			}
			merged := make(chan []*stageTask, 1)
			var mergedTurns int
			patch := mockey.Mock(scanMergedSegment).To(func(_ context.Context, members []*stageTask) ([]error, error) {
				s.mu.Lock()
				mergedTurns = s.cpuNarrowTurns
				s.mu.Unlock()
				order = append(order, "merged")
				merged <- members
				return nil, nil
			}).Build()
			defer patch.UnPatch()
			require.NoError(t, a.submit([]*stageRequest{wide}))
			if late {
				receive(t, first)
			}
			require.NoError(t, b.submit([]*stageRequest{narrow}))
			s.mu.Lock()
			timer, pending := b.queueTimer, b.initialPending
			s.mu.Unlock()
			require.NotNil(t, timer)
			require.Equal(t, 1, pending)
			unblock()
			members := receive(t, merged)
			receive(t, a.run.done)
			receive(t, b.run.done)
			require.NoError(t, a.run.err)
			require.NoError(t, b.run.err)
			require.Len(t, members, 2)
			require.Nil(t, b.queueTimer)
			require.Zero(t, b.initialPending)
			wait := narrow.entries[0].started.Sub(narrow.enqueued)
			if late {
				require.Same(t, b, members[0].request.owner)
				require.Same(t, a, members[1].request.owner)
				require.Zero(t, mergedTurns, "a wide follower cannot replenish a narrow primary's turn")
				require.Equal(t, []string{"scan", "merged", "reduce", "scan"}, order)
				require.Equal(t, 3, q.dispatches)
				require.Equal(t, []string{"search", "search"}, q.pushes)
			} else {
				require.Same(t, a, members[0].request.owner)
				require.Same(t, b, members[1].request.owner)
				require.Equal(t, narrowYieldTurns, mergedTurns, "a narrow follower cannot consume the wide primary's yield")
				require.Equal(t, []string{"merged", "reduce", "scan"}, order)
				require.Equal(t, 4, q.dispatches)
				require.Equal(t, []string{"query", "search", "search", "search_reduce"}, q.pushes)
				// The follower must publish its successor first. It wins the
				// CPU yield before the old claim retires, without a wait.
				require.Equal(t, narrow.enqueued, b.run.waitingSince)
			}
			require.Equal(t, wait, b.run.observation.HandleQueueDuration)
		})
	}
}

func TestSQPollMergedSuccessors(t *testing.T) {
	setExecutionSlots(t, "1")
	q := &trackedQueue{handlePendingQueue: newHandlePendingQueue()}
	s := newSQScheduler(739, q, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	blocked, gate := make(chan int, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(gate) })
	defer unblock()
	blocker := launchRead(s, blockingRead(t.Context(), "query", 1, blocked, gate))
	receive(t, blocked)
	scanned := make(chan int, 1)
	patch := mockey.Mock(scanMergedSegment).To(func(_ context.Context, members []*stageTask) ([]error, error) {
		scanned <- len(members)
		return nil, nil
	}).Build()
	defer patch.UnPatch()
	var order []uint64
	handles := []*SQHandle{newPollHandle(t, s), newPollHandle(t, s), newPollHandle(t, s)}
	for _, h := range handles {
		scan := indexedSearch(t, 1)
		scan.ctx = h.ctx
		reduce := newStageRequest(h.ctx, "search_reduce", 1)
		reduce.visit = func(context.Context, int) error { order = append(order, h.rank); return nil }
		scan.successor = reduce
		require.NoError(t, h.submit([]*stageRequest{scan}))
	}
	unblock()
	require.NoError(t, receive(t, blocker))
	require.Equal(t, 3, receive(t, scanned))
	for _, h := range handles {
		receive(t, h.run.done)
		require.NoError(t, h.run.err)
	}
	require.Equal(t, []uint64{handles[0].rank, handles[1].rank, handles[2].rank}, order)
	require.Equal(t, []string{"query", "search", "search", "search", "search_reduce", "search_reduce"}, q.pushes)
}

func TestSQCancelDuringNQSelection(t *testing.T) {
	setExecutionSlots(t, "1")
	s := NewSQScheduler(740, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	canceled, healthy := newPollHandle(t, s), newPollHandle(t, s)
	a, b := indexedSearch(t, 1), indexedSearch(t, 1)
	var find func([]PinnedSegment, int, int64) int
	lookup := mockey.Mock(findSegment).Origin(&find).To(func(reads []PinnedSegment, hint int, id int64) int {
		if &reads[0] == &b.search.reads.Segments[0] {
			canceled.Fail(context.Canceled)
		}
		return find(reads, hint, id)
	}).Build()
	defer lookup.UnPatch()
	// While finding B, cancellation also removes the already selected primary A.
	require.NoError(t, canceled.submit([]*stageRequest{a, b}))
	receive(t, canceled.run.done)
	require.ErrorIs(t, canceled.run.err, context.Canceled)
	r := indexedSearch(t, 1)
	r.visit = func(context.Context, int) error { return nil }
	require.NoError(t, healthy.submit([]*stageRequest{r}))
	receive(t, healthy.run.done)
	require.NoError(t, healthy.run.err)
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Zero(t, s.queue.len())
	require.Zero(t, s.slots.active)
}

// The canceled member's provider cannot finish cleanup until the surviving
// RPC has reduced. Even with one slot this must not block the worker.
func TestSQPollMergedDrainDoesNotBlockSurvivor(t *testing.T) {
	setExecutionSlots(t, "1")
	s := NewSQScheduler(741, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	a, b := newPollHandle(t, s), newPollHandle(t, s)
	entered, gate := make(chan int, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(gate) })
	defer unblock()
	blocker := launchRead(s, blockingRead(t.Context(), "query", 1, entered, gate))
	receive(t, entered)
	scanning, finishScan := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(finishScan) })
	defer resume()
	patch := mockey.Mock(scanMergedSegment).To(func(context.Context, []*stageTask) ([]error, error) {
		close(scanning)
		<-finishScan
		return nil, nil
	}).Build()
	defer patch.UnPatch()
	cleanup, drain := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(drain) })
	defer release()
	first, second := indexedSearch(t, 1), indexedSearch(t, 1)
	first.ctx, second.ctx = a.ctx, b.ctx
	first.release = func() {
		close(cleanup)
		<-drain
	}
	second.successor = blockingRead(b.ctx, "search_reduce", 1, entered, closedGate())
	require.NoError(t, a.submit([]*stageRequest{first}))
	require.NoError(t, b.submit([]*stageRequest{second}))
	unblock()
	require.NoError(t, receive(t, blocker))
	receive(t, scanning)
	a.Close()
	resume()
	receive(t, cleanup)
	receive(t, entered)
	receive(t, b.run.done)
	require.NoError(t, b.run.err)
	b.Close()
	stopped := make(chan struct{})
	go func() { s.Close(); close(stopped) }()
	receive(t, s.stop)
	select {
	case <-stopped:
		t.Fatal("shutdown returned before provider cleanup")
	default:
	}
	release()
	receive(t, stopped)
}

// A is still scanning its first segment when the second scan completes.
// B joined the second scan as a follower. Its reduce can inherit the worker
// while another branch of B still has an undispatched initial scan.
func TestSQPollFollowerInlineBudget(t *testing.T) {
	for _, expired := range []bool{false, true} {
		t.Run(fmt.Sprintf("expired=%t", expired), func(t *testing.T) {
			setExecutionSlots(t, "2")
			cfg := &paramtable.Get().QueryNodeCfg
			temporaryConfig(t, &cfg.MaxQueueWaitRatio, "1")
			temporaryConfig(t, &cfg.MaxQueueWait, "1h")
			s := NewSQScheduler(749, metrics.QueryNodeSQScheduler)
			t.Cleanup(s.Close)
			blocker, a, b := newPollHandle(t, s), newPollHandle(t, s), newPollHandle(t, s)
			entered, gate := make(chan int, 1), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(gate) })
			defer unblock()
			require.NoError(t, blocker.submit([]*stageRequest{blockingRead(blocker.ctx, "query", 1, entered, gate)}))
			receive(t, entered)
			slow := make(chan struct{})
			defer close(slow)
			primary := indexedSearch(t, 1, 2)
			primary.ctx = a.ctx
			primary.visit = blockingRead(a.ctx, "search", 1, entered, slow).visit
			require.NoError(t, a.submit([]*stageRequest{primary}))
			require.Equal(t, 0, receive(t, entered))
			// Both handles fit in two slots. A leads the merge by FIFO rank.
			follower, other := indexedSearch(t, 2), indexedSearch(t, 1)
			follower.ctx, other.ctx = b.ctx, b.ctx
			other.visit = func(context.Context, int) error { return nil }
			reducing, drain := make(chan int, 1), make(chan struct{})
			release := sync.OnceFunc(func() { close(drain) })
			defer release()
			follower.successor = blockingRead(b.ctx, "search_reduce", 1, reducing, drain)
			merged := make(chan []*stageTask, 1)
			resume := make(chan struct{})
			finish := sync.OnceFunc(func() { close(resume) })
			patch := mockey.Mock(scanMergedSegment).To(func(_ context.Context, members []*stageTask) ([]error, error) {
				merged <- members
				<-resume
				return nil, nil
			}).Build()
			defer patch.UnPatch()
			defer finish()
			require.NoError(t, b.submit([]*stageRequest{follower, other}))
			unblock()
			members := receive(t, merged)
			require.Len(t, members, 2)
			require.Same(t, a, members[0].request.owner)
			require.Same(t, b, members[1].request.owner)
			require.Same(t, follower, members[1].request)
			s.mu.Lock()
			before, deadline, initial := b.queueTimer, b.queueExpires, b.initialPending
			turns := s.cpuNarrowTurns
			started, admission := b.started, b.admission
			if expired {
				// Delay the timer notification until the worker checks the budget.
				b.queueExpires = time.Now()
			}
			s.mu.Unlock()
			require.NotNil(t, before)
			require.False(t, deadline.IsZero())
			require.Equal(t, 1, initial)
			require.True(t, started)
			require.Nil(t, admission)
			require.True(t, a.narrow)
			require.True(t, b.narrow)
			require.Zero(t, turns)
			finish()
			if expired {
				select {
				case <-reducing:
					t.Fatal("expired follower claimed the slot")
				case <-b.run.done:
				case <-time.After(5 * time.Second):
					t.Fatal("follower did not terminate")
				}
				require.ErrorIs(t, b.run.err, merr.ErrServiceTooManyRequests)
				awaitDepth(t, s, 0)
				return
			}
			receive(t, reducing)
			s.mu.Lock()
			timer, expires, pending := b.queueTimer, b.queueExpires, other.entries[0].queued
			s.mu.Unlock()
			require.True(t, pending)
			require.Nil(t, timer)
			require.True(t, expires.IsZero())
			release()
			receive(t, b.run.done)
			require.NoError(t, b.run.err)
		})
	}
}
