package sqscheduler

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Include every label in the key so extra dimensions fail the export checks.
func gatherSQ(t *testing.T, registry *prometheus.Registry, role, node string) map[string]*dto.Metric {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	prefix := "milvus_" + role + "_view_"
	out := make(map[string]*dto.Metric)
	for _, f := range families {
		name, ok := strings.CutPrefix(f.GetName(), prefix)
		if !ok {
			continue
		}
		for _, metric := range f.Metric {
			key, id := name, ""
			for _, label := range metric.Label {
				if label.GetName() == "node_id" {
					id = label.GetValue()
				} else {
					key += " " + label.GetName() + "=" + label.GetValue()
				}
			}
			if id == node {
				out[key] = metric
			}
		}
	}
	return out
}

func TestSQSchedulerLiveMetrics(t *testing.T) {
	setExecutionSlots(t, "1")
	pt := paramtable.Get()
	temporaryConfig(t, &pt.QueryViewCfg.SchedulerStartedBurst, "1")
	temporaryConfig(t, &pt.QueryNodeCfg.MaxQueueWaitRatio, "0")
	registry := prometheus.NewRegistry()
	metrics.RegisterQueryNode(registry)
	metrics.RegisterStreamingNode(registry)
	for _, tc := range []struct {
		role string
		m    *metrics.SQSchedulerMetrics
	}{
		{"querynode", metrics.QueryNodeSQScheduler},
		{"streamingnode", metrics.StreamingNodeSQScheduler},
	} {
		t.Run(tc.role, func(t *testing.T) {
			gather := func() map[string]*dto.Metric { return gatherSQ(t, registry, tc.role, "731") }
			s := NewSQScheduler(731, tc.m)
			defer s.Close()
			before := gather()
			events := make(chan dispatchEvent)
			nextDispatch := func(want string) chan struct{} {
				t.Helper()
				event := receive(t, events)
				require.Equal(t, want, event.name)
				return event.release
			}
			begin, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
			require.NoError(t, err)
			h := begin.Payload
			defer h.Close()
			scan := gatedStage(h, "scan", 3, true, events)
			scan.successor = gatedStage(h, "reduce", 1, false, events)
			future, err := submitExecution(h, []*stageRequest{scan, gatedStage(h, "sibling", 1, false, events)}, emptyValue)
			require.NoError(t, err)
			first := nextDispatch("scan")
			b := submitGated(t, s, "B", 1, false, events)
			defer b.Close()
			waitingSince := time.Now()
			c := submitGated(t, s, "C", 1, true, events)
			defer c.Close()
			running := gather()
			for _, key := range []string{
				"ready_handles resource=cpu state=started", "ready_handles resource=gpu state=started",
				"ready_handles resource=cpu state=waiting", "ready_handles resource=gpu state=waiting",
				"scheduler_slots pool=gpu state=active", "active_segments",
			} {
				require.Equal(t, 1.0, running[key].GetGauge().GetValue(), key)
			}
			require.NotContains(t, running, "scheduler_slots pool=total state=active")
			const cpuAge = "oldest_stall_seconds resource=cpu"
			const gpuAge = "oldest_stall_seconds resource=gpu"
			require.Zero(t, running[cpuAge].GetGauge().GetValue())
			close(first)
			second := nextDispatch("scan")
			minFirstWait := time.Since(waitingSince)
			close(second)
			forced := nextDispatch("B")
			stalled := gather()
			age := stalled[cpuAge].GetGauge().GetValue()
			require.Positive(t, age)
			require.Equal(t, age, stalled[gpuAge].GetGauge().GetValue())
			// No scheduling event between scrapes.
			later := gather()[cpuAge].GetGauge().GetValue()
			require.Greater(t, later, age)
			c.Close()
			awaitDepth(t, s, 2)
			close(forced)
			last := nextDispatch("scan")
			// After another dispatch, force a second stall with only the reduce ready.
			d := submitGated(t, s, "D", 2, false, events)
			defer d.Close()
			close(last)
			close(nextDispatch("sibling"))
			next := nextDispatch("D")
			reducing := gather()
			secondAge := reducing[cpuAge].GetGauge().GetValue()
			require.Positive(t, secondAge)
			require.Zero(t, reducing[gpuAge].GetGauge().GetValue())
			close(next)
			reduce := nextDispatch("reduce")
			// D terminates while stalled. Its final interval has no later dispatch.
			cancelAge := gather()[cpuAge].GetGauge().GetValue()
			require.Positive(t, cancelAge)
			d.Fail(context.Canceled)
			awaitDepth(t, s, 0)
			canceled := gather()
			require.Zero(t, canceled[cpuAge].GetGauge().GetValue())
			cancelMs := canceled["handle_stall_ms"].GetHistogram().GetSampleSum() - before["handle_stall_ms"].GetHistogram().GetSampleSum()
			require.GreaterOrEqual(t, cancelMs, cancelAge*1000)
			close(reduce)
			_, err = future.Await()
			require.NoError(t, err)
			after := gather()
			require.Zero(t, after[cpuAge].GetGauge().GetValue())
			require.Zero(t, after[gpuAge].GetGauge().GetValue())
			for key, count := range map[string]float64{
				"scheduler_dispatch_total reason=waiting_only resource=gpu":   1,
				"scheduler_dispatch_total reason=waiting_forced resource=cpu": 2,
				"scheduler_dispatch_total reason=started resource=gpu":        2,
				"scheduler_dispatch_total reason=started resource=cpu":        2,
			} {
				require.Equal(t, count, after[key].GetCounter().GetValue()-before[key].GetCounter().GetValue(), key)
			}
			for key, count := range map[string]uint64{
				"handle_first_dispatch_ms outcome=dispatched": 3,
				"handle_first_dispatch_ms outcome=canceled":   1,
				"handle_stall_ms": 3,
			} {
				require.Equal(t, count, after[key].GetHistogram().GetSampleCount()-before[key].GetHistogram().GetSampleCount(), key)
			}
			const dispatched = "handle_first_dispatch_ms outcome=dispatched"
			firstMs := after[dispatched].GetHistogram().GetSampleSum() - before[dispatched].GetHistogram().GetSampleSum()
			require.GreaterOrEqual(t, firstMs, float64(minFirstWait)/float64(time.Millisecond))
			ms := after["handle_stall_ms"].GetHistogram().GetSampleSum() - canceled["handle_stall_ms"].GetHistogram().GetSampleSum()
			require.GreaterOrEqual(t, ms, (later+secondAge)*1000)
		})
	}
}

func TestSQSchedulerHybridStallAndDrain(t *testing.T) {
	setExecutionSlots(t, "2")
	registry := prometheus.NewRegistry()
	metrics.RegisterStreamingNode(registry)
	gather := func() map[string]*dto.Metric { return gatherSQ(t, registry, "streamingnode", "732") }
	s := NewSQScheduler(732, metrics.StreamingNodeSQScheduler)
	defer s.Close()
	before := gather()
	begin, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
	require.NoError(t, err)
	h := begin.Payload
	defer h.Close()
	events := make(chan dispatchEvent)
	scan := gatedStage(h, "scan", 1, true, events)
	scan.successor = gatedStage(h, "reduce", 1, false, events)
	// This sibling holds a physical slot even after the RPC fails.
	entered, drain := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(drain) })
	defer release()
	sibling := newStageRequest(h.ctx, "query", 1)
	sibling.visit = func(context.Context, int) error {
		close(entered)
		<-drain
		return nil
	}
	future, err := submitExecution(h, []*stageRequest{scan, sibling}, emptyValue)
	require.NoError(t, err)
	event := receive(t, events)
	receive(t, entered)
	temporaryConfig(t, &paramtable.Get().QueryViewCfg.SchedulerMaxExecutionSlots, "1")
	close(event.release)
	awaitDepth(t, s, 1)
	snapshot := gather()
	require.Equal(t, 1.0, snapshot["ready_handles resource=cpu state=started"].GetGauge().GetValue())
	require.Zero(t, snapshot["oldest_stall_seconds resource=cpu"].GetGauge().GetValue())
	h.Fail(merr.ErrServiceTooManyRequests)
	receive(t, future.Done())
	_, err = future.Await()
	require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
	terminal := gather()
	require.Equal(t, 1.0, terminal["active_segments"].GetGauge().GetValue())
	require.NotContains(t, terminal, "request_rejections_total reason=queue_budget")
	h.Close()
	release()
	s.Close()
	for _, sample := range []map[string]*dto.Metric{terminal, gather()} {
		stall := sample["handle_stall_ms"].GetHistogram()
		require.Equal(t, before["handle_stall_ms"].GetHistogram().GetSampleCount()+1, stall.GetSampleCount())
		require.Equal(t, before["handle_stall_ms"].GetHistogram().GetSampleSum(), stall.GetSampleSum())
	}
}

func TestSQSchedulerGaugeLifecycle(t *testing.T) {
	pt := paramtable.Get()
	setExecutionSlots(t, "3")
	temporaryConfig(t, &pt.QueryNodeCfg.CGOPoolSizeRatio, "1.25")
	temporaryConfig(t, &pt.QueryNodeCfg.MaxGpuReadConcurrency, "3")
	key := pt.QueryViewCfg.SchedulerMaxExecutionSlots.Key
	t.Cleanup(func() { require.NoError(t, pt.Reset(key)) })
	defer paramtable.SetNodeID(paramtable.GetNodeID())
	paramtable.SetNodeID(0)
	registry := prometheus.NewRegistry()
	metrics.RegisterQueryNode(registry)
	s := NewSQScheduler(0, metrics.QueryNodeSQScheduler)
	defer s.Close()
	const total = "scheduler_slots pool=total state=limit"
	const gpu = "scheduler_slots pool=gpu state=limit"
	gather := func(id string) map[string]*dto.Metric { return gatherSQ(t, registry, "querynode", id) }
	require.Equal(t, 4.0, gather("0")[total].GetGauge().GetValue())
	paramtable.SetNodeID(733)
	require.NotContains(t, gather("0"), total)
	require.Equal(t, 3.0, gather("733")[gpu].GetGauge().GetValue())
	require.NoError(t, pt.Save(key, "2"))
	sample := gather("733")
	require.Equal(t, 2.0, sample[total].GetGauge().GetValue())
	require.Equal(t, 2.0, sample[gpu].GetGauge().GetValue())
	temporaryConfig(t, &pt.QueryNodeCfg.MaxGpuReadConcurrency, "0")
	require.Equal(t, 1.0, gather("733")[gpu].GetGauge().GetValue())

	// A blocked Prometheus send must not block dispatch or closing the old instance.
	ch := make(chan prometheus.Metric)
	go func() {
		s.metrics.Live.Collect(ch)
		close(ch)
	}()
	defer func() {
		for range ch {
		}
	}()
	receive(t, ch)
	replacement := NewSQScheduler(733, metrics.QueryNodeSQScheduler)
	defer replacement.Close()
	require.Contains(t, gather("733"), total)
	done := make(chan struct{})
	go func() { s.Close(); close(done) }()
	receive(t, done)
	s.Close()
	require.Equal(t, 2.0, gather("733")[total].GetGauge().GetValue())
	replacement.Close()
	require.NotContains(t, gather("733"), total)
}

func TestSQSchedulerUnrelatedRejection(t *testing.T) {
	setExecutionSlots(t, "1")
	temporaryConfig(t, &paramtable.Get().QueryNodeCfg.MaxQueueWaitRatio, "0")
	registry := prometheus.NewRegistry()
	metrics.RegisterQueryNode(registry)
	s := NewSQScheduler(734, metrics.QueryNodeSQScheduler)
	defer s.Close()
	events := make(chan dispatchEvent)
	block := submitGated(t, s, "block", 1, false, events)
	defer block.Close()
	receive(t, events)
	before := gatherSQ(t, registry, "querynode", "734")
	for _, cancelBeforeSubmit := range []bool{true, false} {
		begin, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
		require.NoError(t, err)
		h := begin.Payload
		defer h.Close()
		if cancelBeforeSubmit {
			h.Fail(merr.ErrServiceTooManyRequests)
		}
		future, err := submitExecution(h, []*stageRequest{newStageRequest(h.ctx, "query", 3)}, emptyValue)
		if !cancelBeforeSubmit {
			require.NoError(t, err)
			h.Fail(merr.ErrServiceTooManyRequests)
			_, err = future.Await()
		}
		require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
	}
	after := gatherSQ(t, registry, "querynode", "734")
	const failed = "handle_first_dispatch_ms outcome=failed"
	require.Equal(t, before[failed].GetHistogram().GetSampleCount()+1, after[failed].GetHistogram().GetSampleCount())
	require.NotContains(t, after, "handle_first_dispatch_ms outcome=budget_exhausted")
	// Preserve the existing task-level classification, including rejected submissions.
	const tasks = "segment_queue_wait_ms outcome=budget_exhausted query_type=query"
	require.Equal(t, before[tasks].GetHistogram().GetSampleCount()+6, after[tasks].GetHistogram().GetSampleCount())
	require.NotContains(t, after, "request_rejections_total reason=queue_budget")
	require.Equal(t, before["handle_stall_ms"].GetHistogram().GetSampleCount(), after["handle_stall_ms"].GetHistogram().GetSampleCount())
}

type cancelOnDeadlineCheck struct {
	context.Context
	cancel func()
}

func (c *cancelOnDeadlineCheck) Deadline() (time.Time, bool) {
	if c.cancel != nil {
		c.cancel()
	}
	return c.Context.Deadline()
}

func TestSQSchedulerQueueBudgetFirstCause(t *testing.T) {
	setExecutionSlots(t, "1")
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "1")
	temporaryConfig(t, &cfg.MaxQueueWait, "1h")
	registry := prometheus.NewRegistry()
	metrics.RegisterQueryNode(registry)
	s := NewSQScheduler(736, metrics.QueryNodeSQScheduler)
	defer s.Close()
	events := make(chan dispatchEvent)
	block := submitGated(t, s, "block", 1, false, events)
	defer block.Close()
	receive(t, events)

	deadline := time.Now().Add(2 * time.Hour)
	rpc, stop := context.WithDeadline(t.Context(), deadline)
	defer stop()
	for _, tc := range []struct {
		name        string
		cause       error
		first, task string
	}{
		{"caller", context.Canceled, "canceled", "canceled"},
		{"other_limit", merr.Wrap(merr.ErrServiceTooManyRequests, "caller limit"), "failed", "budget_exhausted"},
		{"rpc_deadline", context.DeadlineExceeded, "deadline", "deadline"},
		{"budget", nil, "budget_exhausted", "budget_exhausted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent, cancel := context.WithCancelCause(rpc)
			defer cancel(nil)
			ctx := &cancelOnDeadlineCheck{Context: parent}
			begin, err := s.BeginSQ(ctx, SQInput[SQMeta]{})
			require.NoError(t, err)
			h := begin.Payload
			defer h.Close()
			before := gatherSQ(t, registry, "querynode", s.nodeLabel())
			future, err := submitExecution(h, []*stageRequest{
				newStageRequest(h.ctx, "search", 1),
				newStageRequest(h.ctx, "search", 2),
			}, emptyValue)
			require.NoError(t, err)

			s.mu.Lock()
			now := h.queueExpires
			if tc.cause == context.DeadlineExceeded {
				now = deadline
			} else if tc.cause != nil {
				// Cancel after expireQueueBudget checks Cause, before it can fail the handle.
				ctx.cancel = func() { cancel(tc.cause) }
			}
			s.expireQueueBudget(h, now)
			s.expireQueueBudget(h, now) // A late timer must not count the handle again.
			exhausted := h.budgetExhausted
			s.mu.Unlock()

			receive(t, future.Done())
			_, err = future.Await()
			require.Equal(t, context.Cause(h.ctx), err)
			var wantRejections float64
			if tc.cause == nil {
				require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
				wantRejections = 1
			} else {
				require.Equal(t, tc.cause, err)
			}

			after := gatherSQ(t, registry, "querynode", s.nodeLabel())
			const rejected = "request_rejections_total reason=queue_budget"
			first := "handle_first_dispatch_ms outcome=" + tc.first
			task := "segment_queue_wait_ms outcome=" + tc.task + " query_type=search"
			assert.Equal(t, tc.cause == nil, exhausted)
			assert.Equal(t, wantRejections, after[rejected].GetCounter().GetValue()-before[rejected].GetCounter().GetValue(), rejected)
			assert.Equal(t, before[first].GetHistogram().GetSampleCount()+1, after[first].GetHistogram().GetSampleCount(), first)
			assert.Equal(t, before[task].GetHistogram().GetSampleCount()+3, after[task].GetHistogram().GetSampleCount(), task)
		})
	}
}
