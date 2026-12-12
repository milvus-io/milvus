package sqscheduler

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type dispatchEvent struct {
	name    string
	release chan struct{}
}

func gatedStage(h *SQHandle, name string, width int, gpu bool, events chan<- dispatchEvent) *stageRequest {
	r := newStageRequest(h.ctx, name, width)
	r.gpu = gpu
	r.visit = func(ctx context.Context, _ int) error {
		event := dispatchEvent{name, make(chan struct{})}
		select {
		case events <- event:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
		select {
		case <-event.release:
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
	return r
}

func submitGated(t *testing.T, s *SQScheduler, name string, width int, gpu bool, events chan<- dispatchEvent) *SQHandle {
	t.Helper()
	h, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
	require.NoError(t, err)
	_, err = submitExecution(h.Payload, []*stageRequest{gatedStage(h.Payload, name, width, gpu, events)}, emptyValue)
	require.NoError(t, err)
	return h.Payload
}

func TestFairDispatchSingleSlot(t *testing.T) {
	setExecutionSlots(t, "1")
	temporaryConfig(t, &paramtable.Get().QueryNodeCfg.MaxQueueWaitRatio, "0")
	s := NewSQScheduler(723, metrics.QueryNodeSQScheduler)
	defer s.Close()
	events := make(chan dispatchEvent)
	a := submitGated(t, s, "A", 20, false, events)
	defer a.Close()
	event := receive(t, events)
	require.Equal(t, "A", event.name)
	b := submitGated(t, s, "B", 20, false, events)
	defer b.Close()
	c := submitGated(t, s, "C", 1, false, events)
	defer c.Close()
	// Each release creates exactly one dispatch opportunity.
	for _, want := range []string{"A", "A", "A", "A", "B", "A", "B", "A", "B", "C"} {
		close(event.release)
		event = receive(t, events)
		require.Equal(t, want, event.name)
	}
}

func TestFairDispatchStartedBurstRefresh(t *testing.T) {
	setExecutionSlots(t, "1")
	pt := paramtable.Get()
	temporaryConfig(t, &pt.QueryNodeCfg.MaxQueueWaitRatio, "0")
	key := pt.QueryViewCfg.SchedulerStartedBurst.Key
	t.Cleanup(func() { require.NoError(t, pt.Reset(key)) })
	for _, tc := range []struct {
		before, after string
		want          []string
	}{
		{"4", "1", []string{"B"}},
		{"1", "2", []string{"A", "B"}},
	} {
		t.Run(tc.before+"->"+tc.after, func(t *testing.T) {
			require.NoError(t, pt.Save(key, tc.before))
			s := NewSQScheduler(727, metrics.StreamingNodeSQScheduler)
			defer s.Close()
			events := make(chan dispatchEvent)
			a := submitGated(t, s, "A", 5, false, events)
			defer a.Close()
			first := receive(t, events)
			b := submitGated(t, s, "B", 1, false, events)
			defer b.Close()
			close(first.release)
			event := receive(t, events)
			require.Equal(t, "A", event.name) // B has already been bypassed once.
			require.NoError(t, pt.Save(key, tc.after))
			for _, want := range tc.want {
				close(event.release)
				event = receive(t, events)
				require.Equal(t, want, event.name)
			}
		})
	}
}

func TestFairDispatchGPUOpportunity(t *testing.T) {
	setExecutionSlots(t, "2")
	burst := &paramtable.Get().QueryViewCfg.SchedulerStartedBurst
	temporaryConfig(t, burst, "2")
	temporaryConfig(t, &paramtable.Get().QueryNodeCfg.MaxGpuReadConcurrency, "1")
	temporaryConfig(t, &paramtable.Get().QueryNodeCfg.MaxQueueWaitRatio, "0")
	s := NewSQScheduler(724, metrics.QueryNodeSQScheduler)
	defer s.Close()
	events := make(chan dispatchEvent)
	gpu := submitGated(t, s, "running GPU", 12, true, events)
	defer gpu.Close()
	held := receive(t, events)
	cpu := submitGated(t, s, "running CPU", 12, false, events)
	defer cpu.Close()
	event := receive(t, events)
	waitGPU := submitGated(t, s, "waiting GPU", 1, true, events)
	defer waitGPU.Close()
	waitCPU := submitGated(t, s, "waiting CPU", 1, false, events)
	defer waitCPU.Close()
	for range 2 {
		close(event.release)
		event = receive(t, events)
		require.Equal(t, "running CPU", event.name)
	}
	close(event.release)
	event = receive(t, events)
	require.Equal(t, "waiting CPU", event.name)
	// The CPU reservation also bypassed the blocked GPU, bringing its count to three.
	temporaryConfig(t, burst, "3")
	close(held.release)
	require.Equal(t, "waiting GPU", receive(t, events).name)
}

func TestFairDispatchRepeatedGPUOpportunities(t *testing.T) {
	setExecutionSlots(t, "2")
	pt := paramtable.Get()
	temporaryConfig(t, &pt.QueryNodeCfg.MaxQueueWaitRatio, "0")
	temporaryConfig(t, &pt.QueryViewCfg.SchedulerStartedBurst, "4")
	key := pt.QueryNodeCfg.MaxGpuReadConcurrency.Key
	t.Cleanup(func() { require.NoError(t, pt.Reset(key)) })
	for _, limit := range []string{"1", "2"} {
		t.Run("initial GPU limit "+limit, func(t *testing.T) {
			require.NoError(t, pt.Save(key, limit))
			s := NewSQScheduler(728, metrics.QueryNodeSQScheduler)
			defer s.Close()
			events := make(chan dispatchEvent)
			defer submitGated(t, s, "A", 8, true, events).Close()
			gpu := receive(t, events)
			if limit == "2" {
				extra := receive(t, events)
				require.NoError(t, pt.Save(key, "1"))
				close(extra.release)
			}
			defer submitGated(t, s, "CPU", 32, false, events).Close()
			cpu := receive(t, events)
			require.Equal(t, "CPU", cpu.name)
			for _, name := range []string{"B1", "B2", "B3", "B4"} {
				defer submitGated(t, s, name, 1, true, events).Close()
			}
			// Each GPU reservation lasts long enough for the next waiter to be due.
			for _, want := range []string{"B1", "A", "B2", "A", "B3", "A"} {
				for range 4 {
					close(cpu.release)
					cpu = receive(t, events)
					require.Equal(t, "CPU", cpu.name)
				}
				close(gpu.release)
				gpu = receive(t, events)
				require.Equal(t, want, gpu.name)
				require.Equal(t, 1, s.SchedulerSnapshot().GPUActive)
			}
			// A's protected turn did not spend B4's credit. No CPU refill is needed.
			close(gpu.release)
			require.Equal(t, "B4", receive(t, events).name)
		})
	}
}

func TestFairDispatchMinimumBurst(t *testing.T) {
	setExecutionSlots(t, "1")
	temporaryConfig(t, &paramtable.Get().QueryNodeCfg.MaxQueueWaitRatio, "0")
	temporaryConfig(t, &paramtable.Get().QueryViewCfg.SchedulerStartedBurst, "1")
	for _, resource := range []string{"CPU", "GPU", "both"} {
		t.Run(resource, func(t *testing.T) {
			s := NewSQScheduler(729, metrics.QueryNodeSQScheduler)
			defer s.Close()
			events := make(chan dispatchEvent)
			defer submitGated(t, s, "started", 16, resource == "GPU", events).Close()
			event := receive(t, events)
			if resource == "both" {
				defer submitGated(t, s, "started GPU", 16, true, events).Close()
				for _, want := range []string{"started", "started GPU"} {
					close(event.release)
					event = receive(t, events)
					require.Equal(t, want, event.name)
				}
			}
			for range 6 {
				defer submitGated(t, s, "CPU", 1, false, events).Close()
				defer submitGated(t, s, "GPU", 1, true, events).Close()
			}
			close(event.release)
			event = receive(t, events)
			require.Equal(t, "started", event.name) // Both waiting classes are now due.
			var order []string
			for range 6 {
				close(event.release)
				event = receive(t, events)
				order = append(order, event.name)
			}
			require.Contains(t, order, "started")
			if resource == "both" {
				require.Contains(t, order, "started GPU")
			}
			require.Contains(t, order, "CPU")
			require.Contains(t, order, "GPU")
		})
	}
}

func TestSQSerializedSuccessor(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		name := "success"
		if cancel {
			name = "cancel during successor preparation"
		}
		t.Run(name, func(t *testing.T) {
			setExecutionSlots(t, "2")
			s := NewSQScheduler(725, metrics.QueryNodeSQScheduler)
			defer s.Close()
			handle, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
			require.NoError(t, err)
			h := handle.Payload
			defer h.Close()
			entered := make(chan struct{}, 2)
			scanGate := make(chan struct{})
			scan := newStageRequest(h.ctx, "query", 2)
			scan.visit = func(context.Context, int) error { entered <- struct{}{}; <-scanGate; return nil }
			var visits, successors, releases atomic.Int32
			building, ready := make(chan struct{}), make(chan struct{})
			resume := sync.OnceFunc(func() { close(ready) })
			defer resume()
			scan.release = func() { releases.Add(1) }
			scan.then(func() *stageRequest {
				successors.Add(1)
				close(building)
				<-ready
				r := newStageRequest(h.ctx, "query_reduce", 1)
				r.visit = func(context.Context, int) error { visits.Add(1); return nil }
				return r
			})
			f, err := submitExecution(h, []*stageRequest{scan}, visits.Load)
			require.NoError(t, err)
			receive(t, entered)
			receive(t, entered)
			close(scanGate)
			receive(t, building)
			s.mu.Lock()
			_, started := s.started[h]
			pending := s.queue.len()
			s.mu.Unlock()
			require.True(t, started)
			require.Zero(t, pending)
			if cancel {
				h.Fail(context.Canceled)
				receive(t, f.Done())
				_, err = f.Await()
				require.ErrorIs(t, err, context.Canceled)
				require.Zero(t, releases.Load())
			}
			if !cancel {
				resume()
				out, err := f.Await()
				require.NoError(t, err)
				require.EqualValues(t, 1, out.Payload)
			}
			s.mu.Lock()
			_, resident := s.handles[h]
			_, started = s.started[h]
			s.mu.Unlock()
			require.True(t, resident)
			require.False(t, started)
			gauge := s.metrics.OpenHandles.WithLabelValues(s.nodeLabel())
			require.Equal(t, 1.0, testutil.ToFloat64(gauge))
			if !cancel {
				go s.Close()
				receive(t, h.ctx.Done())
				require.True(t, viewerror.AsViewError(context.Cause(h.ctx)).IsOnShutdown())
			}
			h.Close()
			if cancel {
				require.Zero(t, releases.Load(), "physical worker still prepares the successor")
				resume()
			}
			s.Close()
			require.Zero(t, testutil.ToFloat64(gauge))
			require.EqualValues(t, 1, successors.Load())
			require.EqualValues(t, 1, releases.Load())
			if cancel {
				require.Zero(t, visits.Load())
			}
		})
	}
}

func TestFairDispatchUnderSaturation(t *testing.T) {
	setExecutionSlots(t, "4")
	temporaryConfig(t, &paramtable.Get().QueryNodeCfg.MaxQueueWaitRatio, "0")
	s := NewSQScheduler(726, metrics.QueryNodeSQScheduler)
	defer s.Close()
	events := make(chan dispatchEvent)
	a := submitGated(t, s, "A", 32, false, events)
	defer a.Close()
	held := make([]dispatchEvent, 4)
	for i := range held {
		held[i] = receive(t, events)
		require.Equal(t, "A", held[i].name)
	}
	b := submitGated(t, s, "B", 32, false, events)
	defer b.Close()
	c := submitGated(t, s, "C", 1, false, events)
	defer c.Close()
	// Release only A slots. B keeps every slot it earns. Once both wide
	// handles occupy half the pool, A can replace its own completions.
	wants := []string{"A", "A", "A", "A", "B", "B", "A", "A", "A", "C"}
	for _, want := range wants {
		for i, slot := range held {
			if slot.name != "A" {
				continue
			}
			close(slot.release)
			held[i] = receive(t, events)
			require.Equal(t, want, held[i].name)
			break
		}
		counts := map[string]int{}
		for _, slot := range held {
			counts[slot.name]++
		}
		s.mu.Lock()
		active := s.slots.active
		charges := [3]int{a.primarySlots, b.primarySlots, c.primarySlots}
		s.mu.Unlock()
		require.Equal(t, 4, active)
		require.Equal(t, [3]int{counts["A"], counts["B"], counts["C"]}, charges)
	}
}
