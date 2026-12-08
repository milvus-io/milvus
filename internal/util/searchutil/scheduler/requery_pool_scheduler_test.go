package scheduler

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/collector"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func configureRequeryPoolTest(t *testing.T) {
	paramtable.Init()
	// Keep test configuration isolated from other scheduler tests.
	pt := &paramtable.ComponentParam{}
	base := paramtable.NewBaseTable(paramtable.SkipRemote(true))
	t.Cleanup(base.Manager().Close)
	pt.Init(base)
	getParams := mockey.Mock(paramtable.Get).Return(pt).Build()
	t.Cleanup(func() { getParams.UnPatch() })
	cfg := &pt.QueryNodeCfg
	for key, value := range map[string]string{
		cfg.RequeryPoolEnabled.Key:     "true",
		cfg.RequeryPoolConcurrency.Key: strconv.FormatFloat(0.5/float64(max(1, hardware.GetCPUNum())), 'g', -1, 64),
		cfg.MaxReadConcurrency.Key:     "0.001", // Clamped to one worker.
		cfg.MaxUnsolvedQueueSize.Key:   "1",
		cfg.MaxQueueWaitRatio.Key:      "0",
	} {
		require.NoError(t, pt.Save(key, value))
		t.Cleanup(func() { require.NoError(t, pt.Reset(key)) })
	}
}

func TestRequeryPoolDisabled(t *testing.T) {
	configureRequeryPoolTest(t)
	require.NoError(t, paramtable.Get().Save(paramtable.Get().QueryNodeCfg.RequeryPoolEnabled.Key, "false"))
	for _, policy := range []string{schedulePolicyNameFIFO, schedulePolicyNameUserTaskPolling} {
		s := NewScheduler(policy)
		require.IsType(t, &scheduler{}, s)
		require.Nil(t, s.(*scheduler).requeryPool)
		s.Stop()
	}
}

func TestRequeryPoolIndependentDispatchAndAdmission(t *testing.T) {
	for _, blockedLabel := range []string{metrics.QueryLabel, metrics.ReQueryLabel} {
		t.Run(blockedLabel, func(t *testing.T) {
			configureRequeryPoolTest(t)
			s := NewScheduler(schedulePolicyNameFIFO).(*scheduler)
			require.NotNil(t, s.gpuPool)
			s.Start()
			release := make(chan struct{})
			t.Cleanup(func() {
				close(release)
				s.Stop()
			})

			blockedPool, blockedCounter := s.pool, &s.regularCounter
			otherLabel := metrics.ReQueryLabel
			if blockedLabel == metrics.ReQueryLabel {
				blockedPool, blockedCounter, otherLabel = s.requeryPool, &s.requeryCounter, metrics.QueryLabel
			}
			newTask := func(label string, execute func(context.Context) error) Task {
				return newMockTask(mockTaskConfig{
					ctx:         contextutil.WithQueryLabel(context.Background(), label),
					executeCost: time.Nanosecond,
					execution:   execute,
				})
			}
			started := make(chan struct{})
			require.NoError(t, s.Add(newTask(blockedLabel, func(context.Context) error {
				close(started)
				<-release
				return nil
			})))
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("first task did not start")
			}
			// The second task blocks this pool's submit loop; the third
			// fills its sole waiting slot, including the staged head.
			require.NoError(t, s.Add(newTask(blockedLabel, nil)))
			require.Eventually(t, func() bool { return blockedPool.Waiting() == 1 }, 5*time.Second, time.Millisecond)
			require.NoError(t, s.Add(newTask(blockedLabel, nil)))
			require.Eventually(t, func() bool { return blockedCounter.GetWaitingTaskTotal() == 1 }, 5*time.Second, time.Millisecond)
			require.ErrorIs(t, s.Add(newTask(blockedLabel, nil)), merr.ErrServiceTooManyRequests)

			finished := make(chan struct{})
			require.NoError(t, s.Add(newTask(otherLabel, func(context.Context) error {
				close(finished)
				return nil
			})))
			select {
			case <-finished:
			case <-time.After(5 * time.Second):
				t.Fatal("other pool was blocked by the saturated pool")
			}

			ctx, cancel := context.WithCancel(contextutil.WithQueryLabel(context.Background(), metrics.ReQueryLabel))
			cancel()
			require.ErrorIs(t, s.Add(newMockTask(mockTaskConfig{ctx: ctx})), context.Canceled)
		})
	}
}

func TestRequeryPoolAggregateCounters(t *testing.T) {
	configureRequeryPoolTest(t)
	s := NewScheduler(schedulePolicyNameUserTaskPolling).(*scheduler)
	defer s.Stop()
	require.IsType(t, newUserTaskPollingPolicy(), s.policy)
	s.regularCounter.updateWaitingTaskCounter(2, 7)
	s.requeryCounter.updateWaitingTaskCounter(3, 3)
	require.EqualValues(t, 5, s.GetWaitingTaskTotal())
	require.EqualValues(t, 10, s.GetWaitingTaskTotalNQ())
	s.setupReadyLenMetric()
	require.EqualValues(t, 5, collector.Counter.Get(metricsinfo.ReadyQueueType))
	require.Equal(t, float64(5), testutil.ToFloat64(metrics.QueryNodeReadTaskReadyLen.WithLabelValues(paramtable.GetStringNodeID())))
	require.Equal(t, float64(10), testutil.ToFloat64(metrics.QueryNodeReadTaskReadyNQ.WithLabelValues(paramtable.GetStringNodeID())))
	s.regularCounter.updateWaitingTaskCounter(-2, -7)
	s.requeryCounter.updateWaitingTaskCounter(-3, -3)
}

func TestRequeryPoolExecutionMetrics(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(strconv.FormatBool(enabled), func(t *testing.T) {
			configureRequeryPoolTest(t)
			pt := paramtable.Get()
			require.NoError(t, pt.Save(pt.QueryNodeCfg.RequeryPoolEnabled.Key, strconv.FormatBool(enabled)))
			s := NewScheduler(schedulePolicyNameFIFO).(*scheduler)
			s.Start()
			defer s.Stop()
			nodeID := paramtable.GetStringNodeID()
			for _, label := range []string{metrics.QueryLabel, metrics.ReQueryLabel} {
				queueBefore := readTaskQueueDurationCount(readTaskQueueOutcomeScheduled)
				allBefore := readTaskExecuteDurationCount(metrics.SuccessLabel)
				var concurrency float64
				task := newMockTask(mockTaskConfig{
					ctx:         contextutil.WithQueryLabel(context.Background(), label),
					executeCost: time.Nanosecond,
					execution: func(context.Context) error {
						concurrency = testutil.ToFloat64(metrics.QueryNodeReadTaskConcurrency.WithLabelValues(nodeID))
						return nil
					},
				}).(*MockTask)
				require.NoError(t, s.Add(task))
				select {
				case err := <-task.notifier:
					require.NoError(t, err)
				case <-time.After(5 * time.Second):
					t.Fatal("dispatched task did not complete")
				}
				require.Equal(t, float64(1), concurrency)
				require.Equal(t, queueBefore+1, readTaskQueueDurationCount(readTaskQueueOutcomeScheduled))
				require.Equal(t, allBefore+1, readTaskExecuteDurationCount(metrics.SuccessLabel))
				require.Eventually(t, func() bool {
					return testutil.ToFloat64(metrics.QueryNodeReadTaskConcurrency.WithLabelValues(nodeID)) == 0
				}, time.Second, time.Millisecond)
			}
		})
	}
}

func TestRequeryPoolUsesSharedQueueSizeSetting(t *testing.T) {
	configureRequeryPoolTest(t)
	pt := paramtable.Get()
	s := NewScheduler(schedulePolicyNameFIFO).(*scheduler)
	t.Cleanup(func() {
		s.Start()
		s.Stop()
	})
	add := func(label string) error {
		task := newMockTask(mockTaskConfig{ctx: contextutil.WithQueryLabel(context.Background(), label), executeCost: time.Nanosecond})
		errCh := make(chan error, 1)
		s.consumeRecvChan(addTaskReq{task: task, err: errCh}, 1, time.Now())
		return <-errCh
	}
	for _, label := range []string{metrics.QueryLabel, metrics.ReQueryLabel} {
		require.NoError(t, add(label), "each queue has its own waiting capacity")
		require.ErrorIs(t, add(label), merr.ErrServiceTooManyRequests)
	}
	require.NoError(t, pt.Save(pt.QueryNodeCfg.MaxUnsolvedQueueSize.Key, "2"))
	for _, label := range []string{metrics.QueryLabel, metrics.ReQueryLabel} {
		require.NoError(t, add(label), "both queues must observe the updated setting")
		require.ErrorIs(t, add(label), merr.ErrServiceTooManyRequests)
	}
}

func TestRequeryPoolAdmissionCleansOnlyItsQueue(t *testing.T) {
	configureRequeryPoolTest(t)
	s := NewScheduler(schedulePolicyNameFIFO).(*scheduler)
	t.Cleanup(func() {
		s.Start()
		s.Stop()
	})
	now := time.Now()
	add := func(task Task) {
		errCh := make(chan error, 1)
		keepConsuming := s.admitTask(addTaskReq{task: task, err: errCh}, 1, now)
		require.NoError(t, <-errCh)
		require.False(t, keepConsuming, "accepted task fills this queue's last slot")
	}
	regular := newMockTask(mockTaskConfig{ctx: contextutil.WithQueryLabel(context.Background(), metrics.QueryLabel), nq: 7, executeCost: time.Nanosecond})
	add(regular)
	ctx, cancel := context.WithCancel(contextutil.WithQueryLabel(context.Background(), metrics.ReQueryLabel))
	defer cancel()
	expired := newMockTask(mockTaskConfig{ctx: ctx, nq: 3, executeCost: time.Nanosecond}).(*MockTask)
	add(expired)
	cancel()
	allBefore := readTaskQueueDurationCount(readTaskQueueOutcomeExpired)

	add(newMockTask(mockTaskConfig{ctx: contextutil.WithQueryLabel(context.Background(), metrics.ReQueryLabel), nq: 5, executeCost: time.Nanosecond}))
	select {
	case err := <-expired.notifier:
		require.ErrorIs(t, err, context.Canceled)
	default:
		t.Fatal("expired Requery was not completed during admission cleanup")
	}
	require.EqualValues(t, 1, s.regularCounter.GetWaitingTaskTotal())
	require.EqualValues(t, 7, s.regularCounter.GetWaitingTaskTotalNQ())
	require.EqualValues(t, 1, s.requeryCounter.GetWaitingTaskTotal())
	require.EqualValues(t, 5, s.requeryCounter.GetWaitingTaskTotalNQ())
	require.Equal(t, allBefore+1, readTaskQueueDurationCount(readTaskQueueOutcomeExpired))
}

func TestRequeryPoolUsesUnlimitedQueueSizeSetting(t *testing.T) {
	for _, limit := range []string{"0", "-1"} {
		t.Run(limit, func(t *testing.T) {
			configureRequeryPoolTest(t)
			pt := paramtable.Get()
			require.NoError(t, pt.Save(pt.QueryNodeCfg.MaxUnsolvedQueueSize.Key, limit))
			s := NewScheduler(schedulePolicyNameFIFO).(*scheduler)
			t.Cleanup(func() {
				s.Start()
				s.Stop()
			})
			add := func(label string) error {
				task := newMockTask(mockTaskConfig{ctx: contextutil.WithQueryLabel(context.Background(), label), executeCost: time.Nanosecond})
				errCh := make(chan error, 1)
				s.consumeRecvChan(addTaskReq{task: task, err: errCh}, 1, time.Now())
				return <-errCh
			}
			for i := 0; i < 1024; i++ {
				require.NoError(t, add(metrics.QueryLabel))
				require.NoError(t, add(metrics.ReQueryLabel))
			}
			for _, label := range []string{metrics.QueryLabel, metrics.ReQueryLabel} {
				require.NoError(t, add(label), "both queues keep unlimited admission beyond 1024 waiting tasks")
			}
		})
	}
}

func TestRequeryPoolStopDrainsBothQueues(t *testing.T) {
	configureRequeryPoolTest(t)
	s := NewScheduler(schedulePolicyNameFIFO).(*scheduler)
	var tasks []*MockTask
	// Seed both queues before starting, including different NQs so drain must
	// account for each task rather than reusing the previous head's NQ.
	for _, label := range []string{metrics.QueryLabel, metrics.ReQueryLabel} {
		handleAddTask := s.handleAddRegularTaskRequest
		if label == metrics.ReQueryLabel {
			handleAddTask = s.handleAddRequeryTaskRequest
		}
		for _, nq := range []int64{1, 3, 5} {
			task := newMockTask(mockTaskConfig{ctx: contextutil.WithQueryLabel(context.Background(), label), nq: nq, executeCost: time.Nanosecond}).(*MockTask)
			errCh := make(chan error, 1)
			handleAddTask(addTaskReq{task: task, err: errCh}, 0, time.Now())
			require.NoError(t, <-errCh)
			tasks = append(tasks, task)
		}
	}
	s.Start()
	s.Stop()
	for _, task := range tasks {
		select {
		case err := <-task.notifier:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("accepted task lost during drain")
		}
	}
	require.Zero(t, s.GetWaitingTaskTotal())
	require.Zero(t, s.GetWaitingTaskTotalNQ())
	require.Zero(t, collector.Counter.Get(metricsinfo.ReadyQueueType))
	require.Error(t, s.Add(newMockTask(mockTaskConfig{})))
}

func TestRequeryPoolAdmissionBatchStopsAtQueueLimit(t *testing.T) {
	for _, label := range []string{metrics.QueryLabel, metrics.ReQueryLabel} {
		t.Run(label, func(t *testing.T) {
			configureRequeryPoolTest(t)
			pt := paramtable.Get()
			require.NoError(t, pt.Save(pt.QueryNodeCfg.MaxUnsolvedQueueSize.Key, "2"))
			s := NewScheduler(schedulePolicyNameFIFO).(*scheduler)
			s.receiveChan = make(chan addTaskReq, 3)
			t.Cleanup(func() { s.Start(); s.Stop() })
			ctx := contextutil.WithQueryLabel(context.Background(), label)
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			firstResult := make(chan error, 1)
			first := addTaskReq{task: newMockTask(mockTaskConfig{ctx: canceled}), err: firstResult}
			requests := make([]addTaskReq, 3)
			results := make([]chan error, len(requests))
			for i := range requests {
				results[i] = make(chan error, 1)
				requests[i] = addTaskReq{
					task: newMockTask(mockTaskConfig{ctx: ctx, nq: int64(i + 2), executeCost: time.Nanosecond}),
					err:  results[i],
				}
				s.receiveChan <- requests[i]
			}

			s.consumeRecvChan(first, 4, time.Now())
			require.Len(t, firstResult, 1)
			require.ErrorIs(t, <-firstResult, context.Canceled)
			for _, result := range results[:2] {
				require.Len(t, result, 1)
				require.NoError(t, <-result)
			}
			require.Len(t, s.receiveChan, 1, "the next request stays in the receive channel when this queue fills")
			require.Empty(t, results[2])
			require.EqualValues(t, 2, s.GetWaitingTaskTotal())
			require.EqualValues(t, 5, s.GetWaitingTaskTotalNQ())
			if label == metrics.ReQueryLabel {
				require.Zero(t, s.regularCounter.GetWaitingTaskTotal())
			} else {
				require.Zero(t, s.requeryCounter.GetWaitingTaskTotal())
			}
		})
	}
}

func TestRequeryPoolCancellationAfterPruning(t *testing.T) {
	for _, label := range []string{metrics.QueryLabel, metrics.ReQueryLabel} {
		t.Run(label, func(t *testing.T) {
			configureRequeryPoolTest(t)
			s := NewScheduler(schedulePolicyNameFIFO).(*scheduler)
			defer s.Stop()
			ctx, cancel := context.WithCancel(contextutil.WithQueryLabel(context.Background(), label))
			defer cancel()
			executed := false
			task := newMockTask(mockTaskConfig{ctx: ctx, executeCost: time.Nanosecond, execution: func(context.Context) error {
				executed = true
				return nil
			}}).(*MockTask)
			task.prune = func() (Task, int, error) {
				// Model cancellation arriving after pruning checked the context.
				cancel()
				return task, 0, nil
			}
			before := readTaskQueueDurationCount(readTaskQueueOutcomeExpired)
			_, err := s.processTask(newQueuedTask(task, time.Now()))
			require.NoError(t, err)
			require.Len(t, task.notifier, 1)
			require.ErrorIs(t, <-task.notifier, context.Canceled)
			require.Empty(t, task.notifier, "complete the canceled task exactly once")
			require.False(t, executed)
			require.Equal(t, before+1, readTaskQueueDurationCount(readTaskQueueOutcomeExpired))
		})
	}
}

func TestRequeryPoolPreExecuteFailure(t *testing.T) {
	for _, label := range []string{metrics.QueryLabel, metrics.ReQueryLabel} {
		t.Run(label, func(t *testing.T) {
			configureRequeryPoolTest(t)
			s := NewScheduler(schedulePolicyNameFIFO).(*scheduler)
			defer s.Stop()
			want := errors.New("retrieve plan initialization failed")
			executed := false
			task := newMockTask(mockTaskConfig{
				ctx: contextutil.WithQueryLabel(context.Background(), label), executeCost: time.Nanosecond,
				preExecuteErr: want,
				execution:     func(context.Context) error { executed = true; return nil },
			}).(*MockTask)
			queueBefore := readTaskQueueDurationCount(readTaskQueueOutcomeScheduled)
			executeBefore := readTaskExecuteDurationCount(metrics.FailLabel)
			concurrency := metrics.QueryNodeReadTaskConcurrency.WithLabelValues(paramtable.GetStringNodeID())
			concurrencyBefore := testutil.ToFloat64(concurrency)
			_, err := s.processTask(newQueuedTask(task, time.Now()))
			require.ErrorIs(t, err, want)
			require.Len(t, task.notifier, 1)
			require.ErrorIs(t, <-task.notifier, want)
			require.Empty(t, task.notifier)
			require.False(t, executed)
			require.Equal(t, queueBefore+1, readTaskQueueDurationCount(readTaskQueueOutcomeScheduled))
			require.Equal(t, executeBefore, readTaskExecuteDurationCount(metrics.FailLabel))
			require.Equal(t, concurrencyBefore, testutil.ToFloat64(concurrency))
		})
	}
}

func TestRequeryPoolClearQueued(t *testing.T) {
	for _, policy := range []string{schedulePolicyNameFIFO, schedulePolicyNameUserTaskPolling} {
		for _, selectedLabel := range []string{"", metrics.QueryLabel, metrics.ReQueryLabel} {
			t.Run(policy+"/"+selectedLabel, func(t *testing.T) {
				configureRequeryPoolTest(t)
				pt := paramtable.Get()
				require.NoError(t, pt.Save(pt.QueryNodeCfg.MaxUnsolvedQueueSize.Key, "0"))
				s := NewScheduler(policy).(*scheduler)
				// Run only scheduling so each queue keeps its staged head and
				// policy entries; no task can race the administrative clear.
				s.wg.Add(1)
				go s.schedule()
				s.lifetime.SetState(lifetime.Working)
				t.Cleanup(func() {
					// Drain remaining work even if an assertion fails before clear.
					s.wg.Add(2)
					go s.exec()
					go s.execRequery()
					s.Stop()
				})
				tasks := make(map[string][]*MockTask)
				for _, label := range []string{metrics.QueryLabel, metrics.ReQueryLabel} {
					for _, nq := range []int64{2, 3} {
						task := newMockTask(mockTaskConfig{
							ctx: contextutil.WithQueryLabel(context.Background(), label),
							nq:  nq, executeCost: time.Nanosecond,
						}).(*MockTask)
						require.NoError(t, s.Add(task))
						tasks[label] = append(tasks[label], task)
					}
				}
				var filter TaskFilter
				want := ClearResult{QueuedCleared: 4, QueuedNQCleared: 10}
				if selectedLabel != "" {
					filter = func(task Task) bool {
						return contextutil.GetQueryLabel(task.Context()) == selectedLabel
					}
					want = ClearResult{QueuedCleared: 2, QueuedNQCleared: 5}
				}
				before := readTaskQueueDurationCount(readTaskQueueOutcomeCleared)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				result, err := s.ClearQueued(ctx, filter, "maintenance")
				require.NoError(t, err)
				require.Equal(t, want, result)
				require.EqualValues(t, 4-want.QueuedCleared, s.GetWaitingTaskTotal())
				require.EqualValues(t, 10-want.QueuedNQCleared, s.GetWaitingTaskTotalNQ())
				require.Equal(t, before+uint64(want.QueuedCleared), readTaskQueueDurationCount(readTaskQueueOutcomeCleared))
				for label, group := range tasks {
					for _, task := range group {
						select {
						case err := <-task.notifier:
							require.True(t, selectedLabel == "" || label == selectedLabel)
							require.ErrorIs(t, err, context.Canceled)
							require.ErrorContains(t, err, "maintenance")
						default:
							require.NotEmpty(t, selectedLabel)
							require.NotEqual(t, selectedLabel, label)
						}
					}
				}
				// Repeating the filter must not finish or count a task twice.
				result, err = s.ClearQueued(ctx, filter, "again")
				require.NoError(t, err)
				require.Equal(t, ClearResult{}, result)
				result, err = s.ClearQueued(ctx, nil, "remaining")
				require.NoError(t, err)
				require.EqualValues(t, 4-want.QueuedCleared, result.QueuedCleared)
				require.EqualValues(t, 10-want.QueuedNQCleared, result.QueuedNQCleared)
				require.Zero(t, s.GetWaitingTaskTotal())
				require.Zero(t, s.GetWaitingTaskTotalNQ())
			})
		}
	}
}

func TestRequeryPoolClearQueuedPreservesDispatchedTasks(t *testing.T) {
	configureRequeryPoolTest(t)
	pt := paramtable.Get()
	require.NoError(t, pt.Save(pt.QueryNodeCfg.MaxUnsolvedQueueSize.Key, "0"))
	s := NewScheduler(schedulePolicyNameFIFO).(*scheduler)
	s.Start()
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(func() { unblock(); s.Stop() })
	var dispatched, queued []*MockTask
	for _, label := range []string{metrics.QueryLabel, metrics.ReQueryLabel} {
		started := make(chan struct{})
		for i := 0; i < 4; i++ {
			config := mockTaskConfig{
				ctx: contextutil.WithQueryLabel(context.Background(), label),
				nq:  2, executeCost: time.Nanosecond,
			}
			if i == 0 {
				config.execution = func(context.Context) error {
					close(started)
					<-release
					return nil
				}
			}
			task := newMockTask(config).(*MockTask)
			require.NoError(t, s.Add(task))
			if i < 2 {
				dispatched = append(dispatched, task)
			} else {
				queued = append(queued, task)
			}
			if i == 0 {
				select {
				case <-started:
				case <-time.After(5 * time.Second):
					t.Fatal("task did not start")
				}
			} else if i == 1 {
				pool := s.pool
				if label == metrics.ReQueryLabel {
					pool = s.requeryPool
				}
				require.Eventually(t, func() bool { return pool.Waiting() == 1 }, 5*time.Second, time.Millisecond)
			}
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := s.ClearQueued(ctx, nil, "maintenance")
	require.NoError(t, err)
	require.Equal(t, ClearResult{QueuedCleared: 4, QueuedNQCleared: 8}, result)
	require.Zero(t, s.GetWaitingTaskTotal())
	require.Zero(t, s.GetWaitingTaskTotalNQ())
	for _, task := range queued {
		select {
		case err := <-task.notifier:
			require.ErrorIs(t, err, context.Canceled)
		default:
			t.Fatal("queued task was not canceled")
		}
	}
	for _, task := range dispatched {
		select {
		case <-task.notifier:
			t.Fatal("administrative clear completed a dispatched task")
		default:
		}
	}
	unblock()
	for _, task := range dispatched {
		select {
		case err := <-task.notifier:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("dispatched task did not complete after release")
		}
	}
	for _, task := range queued {
		select {
		case <-task.notifier:
			t.Fatal("cleared task was completed twice")
		default:
		}
	}
}
