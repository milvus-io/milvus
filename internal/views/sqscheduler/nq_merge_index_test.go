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
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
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
	r.search.prepare()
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
	stages, err := scheduler.submitBatch(h.Payload, groups)
	require.NoError(t, err)
	for _, f := range stages {
		receive(t, f.done)
		require.NoError(t, f.err)
	}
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
		stages, err := s.submitBatch(h.Payload, []*stageRequest{r})
		require.NoError(t, err)
		results = append(results, stages[0])
	}
	resume()
	require.NoError(t, receive(t, block))
	for _, r := range results {
		receive(t, r.done)
	}
	require.Same(t, failure, results[0].err)
	require.NoError(t, results[1].err)
}

func TestSQCancelDuringNQSelection(t *testing.T) {
	setExecutionSlots(t, "1")
	temporaryConfig(t, &paramtable.Get().QueryNodeCfg.MaxQueueWaitRatio, "0")
	for _, tc := range []struct {
		name      string
		follower  bool
		healthyID int64
	}{
		{"primary", false, 1},
		{"follower", true, 1},
		{"primary without followers", false, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			a, b := indexedSearch(t, 1), indexedSearch(t, 1)
			a.visit = func(context.Context, int) error {
				t.Error("dispatched a canceled primary alone")
				return nil
			}
			releasedA, releasedB := make(chan struct{}), make(chan struct{})
			a.release = func() { close(releasedA) }
			b.release = func() { close(releasedB) }
			// The dispatcher has selected A when it looks up B. Cancel before
			// B's expiry check so it ends their shared execution under s.mu.
			var find func([]PinnedSegment, int, int64) int
			lookup := mockey.Mock(findSegment).Origin(&find).To(func(reads []PinnedSegment, hint int, id int64) int {
				if &reads[0] == &b.search.reads.Segments[0] {
					cancel()
				}
				return find(reads, hint, id)
			}).Build()
			t.Cleanup(func() { lookup.UnPatch() })

			one, two := indexedSearch(t, tc.healthyID), indexedSearch(t, tc.healthyID)
			scanning, drain := make(chan bool, 1), make(chan struct{})
			scan := mockey.Mock(scanMergedSegment).To(func(_ context.Context, members []*stageTask) ([]error, error) {
				scanning <- len(members) == 2 && members[0] == one.entries[0] && members[1] == two.entries[0]
				<-drain
				return nil, nil
			}).Build()
			t.Cleanup(func() { scan.UnPatch() })
			q := newHandlePendingQueue()
			s := newSQScheduler(735, q, metrics.QueryNodeSQScheduler)
			t.Cleanup(s.Close)
			release := sync.OnceFunc(func() { close(drain) })
			defer release()
			events := make(chan dispatchEvent)
			blocker := submitGated(t, s, "block", 1, false, events)
			defer blocker.Close()
			slot := receive(t, events)

			snapshot := func() map[string]*dto.Histogram {
				node := s.nodeLabel()
				out := make(map[string]*dto.Histogram)
				for name, observer := range map[string]prometheus.Observer{
					"dispatched": s.metrics.FirstDispatch.WithLabelValues(node, "dispatched"),
					"canceled":   s.metrics.FirstDispatch.WithLabelValues(node, "canceled"),
					"probes":     s.metrics.SearchGroupProbes.WithLabelValues(node),
					"size":       s.metrics.SearchGroupSize.WithLabelValues(node),
					"nq":         s.metrics.SearchGroupNQ.WithLabelValues(node),
				} {
					var point dto.Metric
					require.NoError(t, observer.(prometheus.Metric).Write(&point))
					out[name] = point.GetHistogram()
				}
				return out
			}
			before := snapshot()

			submit := func(parent context.Context, stages ...*stageRequest) *Future[struct{}] {
				t.Helper()
				begin, err := s.BeginSQ(parent, SQInput[SQMeta]{})
				require.NoError(t, err)
				t.Cleanup(begin.Payload.Close)
				for _, r := range stages {
					r.ctx = begin.Payload.Context()
				}
				f, err := submitExecution(begin.Payload, stages, emptyValue)
				require.NoError(t, err)
				return f
			}
			var failed, first *Future[struct{}]
			if tc.follower {
				first = submit(t.Context(), one)
				failed = submit(ctx, a, b)
			} else {
				failed = submit(ctx, a, b)
				first = submit(t.Context(), one)
			}
			second := submit(t.Context(), two)
			close(slot.release)

			receive(t, failed.Done())
			_, err := failed.Await()
			require.ErrorIs(t, err, context.Canceled)
			assert.True(t, receive(t, scanning), "only the two healthy members should scan together")
			s.mu.Lock()
			_, started := s.started[a.owner]
			assert.False(t, started)
			assert.False(t, a.owner.started)
			assert.Zero(t, a.owner.inFlight)
			assert.Zero(t, a.owner.primarySlots)
			assert.Equal(t, 1, one.owner.primarySlots)
			assert.Equal(t, uint64(2), q.turn) // The blocker and one physical scan.
			s.mu.Unlock()

			release()
			for _, f := range []*Future[struct{}]{first, second} {
				receive(t, f.Done())
				_, err := f.Await()
				require.NoError(t, err)
			}
			after := snapshot()
			for name, want := range map[string]uint64{"dispatched": 2, "canceled": 1, "probes": 1, "size": 1, "nq": 1} {
				assert.Equal(t, want, after[name].GetSampleCount()-before[name].GetSampleCount(),
					"%s sum=%g", name, after[name].GetSampleSum()-before[name].GetSampleSum())
			}
			for name, want := range map[string]float64{"probes": 1, "size": 2, "nq": 2} {
				assert.Equal(t, want, after[name].GetSampleSum()-before[name].GetSampleSum(), name)
			}
			a.owner.Close()
			receive(t, releasedA)
			receive(t, releasedB)
			s.mu.Lock()
			defer s.mu.Unlock()
			require.Empty(t, s.requests)
			require.Empty(t, s.started)
			require.Empty(t, q.nqMergeIndex)
			require.Zero(t, q.len())
			require.Zero(t, s.slots.active)
		})
	}
}

func TestSQMergedFollowerQueueBudget(t *testing.T) {
	setExecutionSlots(t, "1")
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "1")
	temporaryConfig(t, &cfg.MaxQueueWait, "1h")
	s := NewSQScheduler(722, metrics.QueryNodeSQScheduler)
	defer s.Close()
	registry := prometheus.NewRegistry()
	metrics.RegisterQueryNode(registry)
	before := gatherSQ(t, registry, "querynode", "722")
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

	submit := func(requests ...*stageRequest) (*SQHandle, []*handleExecution) {
		begin, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
		require.NoError(t, err)
		h := begin.Payload
		for _, r := range requests {
			r.ctx = h.ctx
		}
		stages, err := s.submitBatch(h, requests)
		require.NoError(t, err)
		return h, stages
	}
	primary := indexedSearch(t, 1)
	owner, primaryStage := submit(primary)
	defer owner.Close()
	expired, expiredStages := submit(indexedSearch(t, 1), indexedSearch(t, 1))
	defer expired.Close()
	// Force dispatch to discover expiry while visiting a matching candidate.
	// The delayed timer cannot remove the expired siblings before this visit.
	s.mu.Lock()
	expired.queueExpires = time.Now()
	s.mu.Unlock()

	// Drive expiry under the lock once the physical scan is held.
	full, partial := indexedSearch(t, 1), indexedSearch(t, 1, 2)
	fullOwner, fullStage := submit(full)
	defer fullOwner.Close()
	partialOwner, partialStage := submit(partial)
	defer partialOwner.Close()
	unblock()
	require.NoError(t, receive(t, block))
	members := receive(t, started)
	require.Len(t, members, 3)
	require.Same(t, primary.entries[0], members[0])
	require.Same(t, full.entries[0], members[1])
	require.Same(t, partial.entries[0], members[2])
	running := gatherSQ(t, registry, "querynode", "722")
	const first = "handle_first_dispatch_ms outcome=dispatched"
	const dispatch = "scheduler_dispatch_total reason=waiting_only resource=cpu"
	// The blocker and a single merged scan started four handles.
	require.Equal(t, before[first].GetHistogram().GetSampleCount()+4, running[first].GetHistogram().GetSampleCount())
	require.Equal(t, before[dispatch].GetCounter().GetValue()+2, running[dispatch].GetCounter().GetValue())
	require.Zero(t, running["oldest_stall_seconds resource=cpu"].GetGauge().GetValue())
	for _, stage := range expiredStages {
		receive(t, stage.done)
		require.ErrorIs(t, stage.err, merr.ErrServiceTooManyRequests)
	}

	s.mu.Lock()
	_, partialStarted := s.started[partialOwner]
	_, fullStarted := s.started[fullOwner]
	_, primaryStarted := s.started[owner]
	primarySlots, fullSlots, partialSlots := owner.primarySlots, fullOwner.primarySlots, partialOwner.primarySlots
	followerInFlight := partialOwner.inFlight
	deadline := partialOwner.queueExpires
	s.expireQueueBudget(partialOwner, deadline)
	_, partialAfterExpiry := s.started[partialOwner]
	_, partialResident := s.handles[partialOwner]
	s.mu.Unlock()
	require.True(t, partialStarted && fullStarted && primaryStarted)
	require.Equal(t, 1, primarySlots)
	require.Zero(t, fullSlots)
	require.Zero(t, partialSlots)
	require.Equal(t, 1, followerInFlight)
	require.False(t, deadline.IsZero())
	require.False(t, partialAfterExpiry)
	require.True(t, partialResident)
	receive(t, partialStage[0].done)
	require.ErrorIs(t, partialStage[0].err, merr.ErrServiceTooManyRequests)
	s.mu.Lock()
	dispatched, timer := fullOwner.started, fullOwner.queueTimer
	live := members[0].running.live
	s.mu.Unlock()
	require.True(t, dispatched)
	require.Nil(t, timer)
	require.Equal(t, 2, live)
	release()
	for _, stage := range []*handleExecution{primaryStage[0], fullStage[0]} {
		receive(t, stage.done)
		require.NoError(t, stage.err)
	}
	after := gatherSQ(t, registry, "querynode", "722")
	const expiredFirst = "handle_first_dispatch_ms outcome=budget_exhausted"
	const rejected = "request_rejections_total reason=queue_budget"
	require.Equal(t, before[expiredFirst].GetHistogram().GetSampleCount()+1, after[expiredFirst].GetHistogram().GetSampleCount())
	require.Equal(t, before[rejected].GetCounter().GetValue()+2, after[rejected].GetCounter().GetValue())
	require.Equal(t, before["handle_stall_ms"].GetHistogram().GetSampleCount()+4, after["handle_stall_ms"].GetHistogram().GetSampleCount())
	require.Equal(t, before["handle_stall_ms"].GetHistogram().GetSampleSum(), after["handle_stall_ms"].GetHistogram().GetSampleSum())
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
			var physical [2]*stageRequest
			for i, h := range []*SQHandle{a.Payload, b.Payload} {
				r := indexedSearch(t, 1, 2)
				r.ctx = h.ctx
				stages, err := s.submitBatch(h, []*stageRequest{r})
				require.NoError(t, err)
				logical[i], physical[i] = stages[0], r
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
			for _, r := range physical {
				receive(t, r.done)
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
