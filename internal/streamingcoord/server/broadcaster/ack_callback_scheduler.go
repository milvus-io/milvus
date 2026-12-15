package broadcaster

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"go.opentelemetry.io/otel/codes"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// newAckCallbackScheduler creates a new ack callback scheduler.
func newAckCallbackScheduler(logger *mlog.Logger) *ackCallbackScheduler {
	s := &ackCallbackScheduler{
		notifier:           syncutil.NewAsyncTaskNotifier[struct{}](),
		pending:            typeutil.NewMultipartQueue[*broadcastTask](),
		triggerChan:        make(chan struct{}, 1),
		keysReleased:       make(chan struct{}, 1),
		rkLockerMu:         sync.Mutex{},
		rkLocker:           newResourceKeyLocker(),
		tombstoneScheduler: newTombstoneScheduler(logger),
	}
	s.SetLogger(logger)
	return s
}

type ackCallbackScheduler struct {
	mlog.Binder

	notifier           *syncutil.AsyncTaskNotifier[struct{}]
	triggerChan        chan struct{}
	keysReleased       chan struct{} // Separate from triggerChan so promotion cannot consume scheduler wakeups.
	callbacks          sync.WaitGroup
	tombstoneScheduler *tombstoneScheduler
	// Only enqueue and queue exchange hold pendingMu; task inspection and
	// resource-key scheduling run after releasing it.
	pendingMu         sync.Mutex
	pending           *typeutil.MultipartQueue[*broadcastTask]
	pendingAckedTasks []*broadcastTask // Ordered by the control-channel ACK.
	// Callbacks acquire their keys in control-channel order before waiting for
	// business-channel ACKs. Conflicting tasks can span different business
	// channels, so all-key dependencies must also be retained while pending.
	rkLockerMu sync.Mutex // because batch lock operation will be executed on rkLocker,
	// so we may encounter following cases:
	// 1. task A, B, C are competing with rkLocker, and we want the operation is executed in order of A -> B -> C.
	// 2. A is on running, and B, C are waiting for the lock.
	// 3. When triggerAckCallback, B is failed to acquire the lock, C is pending to call FastLock.
	// 4. Then A is done, the lock is released, C acquires the lock and executes the ack callback, the order is broken as A -> C -> B.
	// To avoid the order broken, we need to use a mutex to protect the batch lock operation.
	rkLocker *resourceKeyLocker // it is used to lock the resource-key of ack operation.
	// it is not same instance with the resourceKeyLocker in the broadcastTaskManager.
	// because it is just used to check if the resource-key is locked when acked.
	// For primary milvus cluster, it makes no sense, because the execution order is already protected by the broadcastTaskManager.
	// But for secondary milvus cluster, it is necessary to use this rkLocker to protect the resource-key when acked to avoid the execution order broken.

	bm *broadcastTaskManager // reference to the broadcast task manager for accessing incomplete tasks
}

// Initialize initializes the ack scheduler with a list of broadcast tasks.
func (s *ackCallbackScheduler) Initialize(tasks []*broadcastTask, tombstoneIDs []uint64, bm *broadcastTaskManager) {
	// when initializing, the tasks in recovery info may be out of order, so we need to sort them by the broadcastID.
	sortByControlChannelTimeTick(tasks)
	s.tombstoneScheduler.Initialize(bm, tombstoneIDs)
	// Mark all tasks as already joined the ack callback scheduler to prevent duplicate scheduling.
	// Without this, when fixIncompleteBroadcastsForForcePromote calls FastAck → ack on a recovered task,
	// ack() would re-add the task to the scheduler (since joinAckCallbackScheduled was false),
	// causing two concurrent doAckCallback goroutines on the same task (data race on taskMetricsGuard).
	for _, task := range tasks {
		task.mu.Lock()
		task.joinAckCallbackScheduled = true
		task.mu.Unlock()
	}
	s.pendingAckedTasks = tasks
	go s.background()
}

// AddTask adds a new broadcast task into the ack scheduler.
func (s *ackCallbackScheduler) AddTask(task *broadcastTask) {
	s.pendingMu.Lock()
	if s.notifier.Context().Err() != nil {
		s.pendingMu.Unlock()
		panic("unreachable: ack scheduler is closing when adding new task")
	}
	s.pending.AddOne(task)
	s.pendingMu.Unlock()
	s.notify()
}

// notify coalesces wakeups: the loop drains pending tasks and retries blocked
// callbacks before waiting again, so one outstanding notification is enough.
func (s *ackCallbackScheduler) notify() {
	select {
	case s.triggerChan <- struct{}{}:
	default:
	}
}

// Close closes the ack scheduler.
func (s *ackCallbackScheduler) Close() {
	s.notifier.Cancel()
	s.notifier.BlockUntilFinish()
	s.callbacks.Wait()

	// close the tombstone scheduler after the ack scheduler is closed.
	s.tombstoneScheduler.Close()
}

// background is the background task of the ack scheduler.
func (s *ackCallbackScheduler) background() {
	defer func() {
		s.notifier.Finish(struct{}{})
		s.Logger().Info(context.TODO(), "ack scheduler background exit")
	}()
	s.Logger().Info(context.TODO(), "ack scheduler background start")

	// it's weired to find that FastLock may be failure even if there's no resource-key locked,
	// also see: #45285
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	var triggerTicker <-chan time.Time
	for {
		s.triggerAckCallback()
		if len(s.pendingAckedTasks) > 0 {
			// if there's pending tasks, trigger the ack callback after a delay.
			triggerTicker = ticker.C
		} else {
			triggerTicker = nil
		}
		select {
		case <-s.notifier.Context().Done():
			return
		case <-s.triggerChan:
		case <-triggerTicker:
		}
	}
}

// triggerAckCallback triggers the ack callback.
func (s *ackCallbackScheduler) triggerAckCallback() {
	s.pendingMu.Lock()
	pending := s.pending
	s.pending = typeutil.NewMultipartQueue[*broadcastTask]()
	s.pendingMu.Unlock()
	for pending.Len() > 0 {
		s.pendingAckedTasks = append(s.pendingAckedTasks, pending.Next())
		pending.UnsafeAdvance()
	}

	s.rkLockerMu.Lock()
	defer s.rkLockerMu.Unlock()

	pendingTasks := make([]*broadcastTask, 0, len(s.pendingAckedTasks))
	// An earlier task may be blocked on just one of its keys. Reserve its
	// other conflicting keys for this pass too, or a later callback can
	// overtake it.
	blockedKeys := make(map[resourceLockKey]bool) // whether a pending writer needs the key
	for _, task := range s.pendingAckedTasks {
		if task.IsForcePromoteMessage() {
			// Force promote: handle fix + ack callback entirely in background goroutine.
			// No FastLock needed upfront — fix doesn't require resource key lock,
			// and the goroutine acquires the lock itself before running ack callback.
			s.callbacks.Go(func() { s.doForcePromoteFixIncompleteBroadcasts(task) })
			continue
		}

		keys := task.Header().ResourceKeys.Collect()
		var g *lockGuards
		var err error
		for _, key := range keys {
			if exclusive, pending := blockedKeys[newResourceLockKey(key)]; pending && (exclusive || !key.Shared) {
				err = errFastLockFailed
				break
			}
		}
		if err == nil {
			g, err = s.rkLocker.FastLock(keys...)
		}
		if err != nil {
			pendingTasks = append(pendingTasks, task)
			for _, key := range keys {
				k := newResourceLockKey(key)
				blockedKeys[k] = blockedKeys[k] || !key.Shared
			}
			continue
		}

		// Execute the ack callback in background.
		s.callbacks.Go(func() { s.doAckCallback(task, g) })
	}
	s.pendingAckedTasks = pendingTasks
	if len(pendingTasks) > 0 {
		// Blocked tasks are retried on every wakeup: log a rate-limited summary,
		// not one line per task.
		s.Logger().RatedWarn(s.notifier.Context(), rate.Every(time.Second), "lock is occupied, delay the ack callbacks",
			mlog.Int("blockedTaskCount", len(pendingTasks)),
			mlog.Uint64("firstBlockedBroadcastID", pendingTasks[0].Header().BroadcastID))
	}
}

// doForcePromoteFixIncompleteBroadcasts handles the full force promote lifecycle:
// 1. Wait for all vchannels to ack the force promote message (replicate messages are fenced after this)
// 2. Fix incomplete broadcasts by delegating to broadcastScheduler (WAL append + ack + callback + tombstone)
// 3. Acquire resource key lock and execute ack callback (close done channel → unblock RPC)
func (s *ackCallbackScheduler) doForcePromoteFixIncompleteBroadcasts(bt *broadcastTask) {
	logger := s.Logger().With(mlog.FieldBroadcastID(bt.Header().BroadcastID))
	ctx := s.notifier.Context()

	if err := bt.BlockUntilAllAck(ctx); err != nil {
		logger.Warn(ctx, "force promote BlockUntilAllAck failed", mlog.Err(err))
		return
	}

	if err := s.fixIncompleteBroadcastsForForcePromote(ctx); err != nil {
		logger.Warn(ctx, "force promote fix incomplete broadcasts aborted", mlog.Err(err))
		return
	}
	logger.Info(ctx, "completed fixing incomplete broadcasts for force promote")

	// A waiting RWMutex writer would block new SharedCluster readers, including
	// callbacks needed by the current readers. Retry without parking a writer.
	keys := bt.Header().ResourceKeys.Collect()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		s.rkLockerMu.Lock()
		g, err := s.rkLocker.FastLock(keys...)
		s.rkLockerMu.Unlock()
		if err == nil {
			if ctx.Err() != nil {
				s.releaseCallbackKeys(g)
				return
			}
			s.doAckCallback(bt, g)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-s.keysReleased:
		case <-ticker.C:
		}
	}
}

// fixIncompleteBroadcastsForForcePromote fences superseded configurations,
// supplements missing copies in ascending BroadcastID order, and waits for
// every pre-promotion incomplete task to reach durable TOMBSTONE.
func (s *ackCallbackScheduler) fixIncompleteBroadcastsForForcePromote(ctx context.Context) error {
	incompleteTasks := s.bm.getIncompleteBroadcastTasks()
	if len(incompleteTasks) == 0 {
		s.Logger().Info(ctx, "no incomplete broadcasts to fix for force promote")
		return nil
	}
	sort.Slice(incompleteTasks, func(i, j int) bool {
		return incompleteTasks[i].Header().BroadcastID < incompleteTasks[j].Header().BroadcastID
	})

	s.Logger().Info(ctx, "fixing incomplete broadcasts for force promote", mlog.Int("incompleteTasks", len(incompleteTasks)))

	// Persist Ignore before any supplement can unblock an older config.
	for _, task := range incompleteTasks {
		if !task.IsAlterReplicateConfigMessage() {
			continue
		}
		policy := backoff.NewExponentialBackOff()
		policy.MaxElapsedTime = 0
		if err := backoff.RetryNotify(func() error { return task.MarkIgnore(ctx) }, backoff.WithContext(policy, ctx), func(err error, delay time.Duration) {
			s.Logger().Warn(ctx, "retrying persistence of superseded replication config",
				mlog.FieldBroadcastID(task.Header().BroadcastID), mlog.Duration("nextInterval", delay), mlog.Err(err))
		}); err != nil {
			return err
		}
	}

	for _, task := range incompleteTasks {
		pending := newPendingBroadcastTask(task)
		if pending == nil {
			// WAL presence alone doesn't imply consuming ACK or durable TOMBSTONE.
			if _, err := task.BlockUntilDone(ctx, nil); err != nil {
				return err
			}
			continue
		}
		for i, msg := range pending.pendingMessages {
			pending.pendingMessages[i] = message.ClearReplicateHeader(msg)
		}
		s.Logger().Info(ctx, "supplementing incomplete broadcast",
			mlog.FieldBroadcastID(task.Header().BroadcastID),
			mlog.String("messageType", task.BroadcastMessage().MessageType().String()),
			mlog.Int("pendingVChannels", len(pending.pendingMessages)))
		if _, err := s.bm.broadcastScheduler.AddTask(ctx, pending); err != nil {
			return merr.Wrapf(err, "failed to supplement task %d via broadcastScheduler", task.Header().BroadcastID)
		}
	}
	s.Logger().Info(ctx, "force promote incomplete broadcasts completed")
	return nil
}

// doAckCallback executes the ack callback.
func (s *ackCallbackScheduler) doAckCallback(bt *broadcastTask, g *lockGuards) error {
	if err := s.executeAckCallback(bt, g); err != nil {
		return err
	}
	// GC handoff must happen after the callback releases its resource keys.
	s.tombstoneScheduler.AddPending(bt.Header().BroadcastID)
	return nil
}

func (s *ackCallbackScheduler) releaseCallbackKeys(g *lockGuards) {
	s.rkLockerMu.Lock()
	g.Unlock()
	s.rkLockerMu.Unlock()
	s.notify()
	select {
	case s.keysReleased <- struct{}{}:
	default:
	}
}

// executeAckCallback holds resource keys through callback completion and durable tombstoning.
func (s *ackCallbackScheduler) executeAckCallback(bt *broadcastTask, g *lockGuards) (err error) {
	ctx := s.notifier.Context()
	logger := s.Logger().With(mlog.FieldBroadcastID(bt.Header().BroadcastID))
	defer func() {
		s.releaseCallbackKeys(g)
		if err == nil {
			logger.Info(ctx, "execute ack callback done")
		} else {
			logger.Warn(ctx, "execute ack callback failed", mlog.Err(err))
		}
	}()
	logger.Info(ctx, "start to execute ack callback")
	if err := bt.BlockUntilAllAck(ctx); err != nil {
		return err
	}
	logger.Debug(ctx, "all vchannels are acked")

	msg, result := bt.BroadcastResult()
	makeMap := messageAppendResults(result)
	// Lend only the reader to AckAll. DataView clones outside the task lock,
	// and the RPC result never holds a reference to the view.
	bt.mu.Lock()
	for channel, ref := range bt.dataViewRefs {
		makeMap[channel].DataView = ref.DataView
	}
	bt.mu.Unlock()
	// call the ack callback until done, under the persisted trace context.
	bt.ObserveAckCallbackBegin()
	if err := runAckCallbackWithTrace(ctx, msg, func(spanCtx context.Context) error {
		return s.callMessageAckCallbackUntilDone(spanCtx, bt, makeMap)
	}); err != nil {
		return err
	}
	bt.ObserveAckCallbackDone()

	logger.Debug(ctx, "ack callback done")
	// A lost catalog response must retry the tombstone without repeating AckAll.
	policy := backoff.NewExponentialBackOff()
	policy.MaxElapsedTime = 0
	return backoff.Retry(func() error { return bt.MarkAckCallbackDone(ctx) }, backoff.WithContext(policy, ctx))
}

// callMessageAckCallbackUntilDone calls the message ack callback until done.
func (s *ackCallbackScheduler) callMessageAckCallbackUntilDone(ctx context.Context, bt *broadcastTask, result map[string]*message.AppendResult) error {
	backoff := backoff.NewExponentialBackOff()
	backoff.InitialInterval = 10 * time.Millisecond
	backoff.MaxInterval = 10 * time.Second
	backoff.MaxElapsedTime = 0
	backoff.Reset()

	for {
		// MarkIgnore may have replaced the configuration during the backoff.
		msg := bt.BroadcastMessage()
		if err := ctx.Err(); err != nil {
			return err
		}
		err := registry.CallMessageAckCallback(ctx, msg, result)
		if err == nil {
			return nil
		}
		nextInterval := backoff.NextBackOff()
		s.Logger().Warn(ctx,
			"failed to call message ack callback, wait for retry...",
			mlog.FieldMessage(msg),
			mlog.Duration("nextInterval", nextInterval),
			mlog.Err(err))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(nextInterval):
		}
	}
}

// runAckCallbackWithTrace extracts the persisted trace context from the
// broadcast task's message Properties and opens a wal.bc_callback
// span under it, invoking fn with the new ctx. Span is always ended,
// and errors are recorded on the span.
func runAckCallbackWithTrace(baseCtx context.Context, msg message.BroadcastMutableMessage, fn func(ctx context.Context) error) error {
	parentCtx := message.ExtractTraceContext(baseCtx, msg)
	ctx, span := message.StartSpanForMessage(parentCtx, msg, message.SpanNameWALBCCallback)
	defer span.End()
	err := fn(ctx)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}

// sortByControlChannelTimeTick sorts the tasks by the time tick of the control channel,
// breaking ties by broadcastID.
//
// The tick is the primary key: it is the WAL order on the single control channel, which
// orders every pair of tasks that shares a resource key -- the ack scheduler's only
// ordering obligation. But a message not broadcast to the control channel has no tick
// (ControlChannelTimeTick returns 0), and two such tasks tie. sort.Slice is not stable:
// its permutation of tied elements depends on the whole slice, which differs between
// clusters (different recovery info), so tied tasks could be ordered differently on the
// primary and on a secondary. broadcastID is unique and travels with the replicated message, so
// every cluster breaks the tie the same way.
func sortByControlChannelTimeTick(tasks []*broadcastTask) {
	sort.Slice(tasks, func(i, j int) bool {
		ti, tj := tasks[i].ControlChannelTimeTick(), tasks[j].ControlChannelTimeTick()
		if ti != tj {
			return ti < tj
		}
		return tasks[i].Header().BroadcastID < tasks[j].Header().BroadcastID
	})
}

// messageAppendResults converts the acked results of a broadcast task into
// the results that the ack callback receives.
func messageAppendResults(results map[string]*types.AppendResult) map[string]*message.AppendResult {
	out := make(map[string]*message.AppendResult, len(results))
	for vchannel, result := range results {
		out[vchannel] = &message.AppendResult{
			AckDataVersion:         result.AckDataVersion,
			MessageID:              result.MessageID,
			LastConfirmedMessageID: result.LastConfirmedMessageID,
			TimeTick:               result.TimeTick,
			Extra:                  result.Extra,
		}
	}
	return out
}
