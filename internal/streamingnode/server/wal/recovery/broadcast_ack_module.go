package recovery

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

const (
	broadcastAckRetryInterval = 200 * time.Millisecond
	maxObserveBatchBytes      = 4 << 20
)

type broadcastAckModule struct {
	runtime       moduleapi.Runtime
	staging       atomic.Bool
	admission     atomic.Pointer[replica.PersistenceAdmission]
	ctx           context.Context
	cancel        context.CancelFunc
	retryDelay    time.Duration
	closeOnce     sync.Once
	workerMu      sync.Mutex
	closed        bool
	workerWG      sync.WaitGroup
	ackTaskMu     sync.Mutex
	ackTasks      []*broadcastAckTask
	wakeup        chan struct{}
	prepareSwitch func(context.Context, message.ImmutableMessage) error
	ack           func(context.Context, message.ImmutableMessage, *anypb.Any) error
	observe       func(context.Context, ...message.ImmutableMessage) error
}

func newBroadcastAckModule(runtime moduleapi.Runtime) *broadcastAckModule {
	ctx, cancel := context.WithCancel(context.Background()) // #nosec G118 -- Close invokes the retained cancel function.
	m := &broadcastAckModule{
		runtime:    runtime,
		ctx:        ctx,
		cancel:     cancel,
		retryDelay: broadcastAckRetryInterval,
		wakeup:     make(chan struct{}, 1),
		ack: func(ctx context.Context, msg message.ImmutableMessage, extra *anypb.Any) error {
			return streaming.WAL().Broadcast().Ack(ctx, msg, extra)
		},
		observe: func(ctx context.Context, msgs ...message.ImmutableMessage) error {
			return streaming.WAL().Broadcast().Observe(ctx, msgs...)
		},
	}
	m.workerWG.Add(1)
	go m.background()
	return m
}

func isSourceSwitchShardSplit(msg message.ImmutableMessage) bool {
	return msg.MessageType() == message.MessageTypeSwitchShardSplit &&
		msg.VChannel() == message.MustAsImmutableSwitchShardSplitMessageV2(msg).Header().SourceVchannel
}

func (m *broadcastAckModule) Accept(
	owner message.OwnedImmutableMessage,
	extra *anypb.Any,
) {
	msg := owner.Message()
	if msg.BroadcastHeader() == nil && !isSourceSwitchShardSplit(msg) {
		owner.Release()
		return
	}
	task := &broadcastAckTask{
		module:       m,
		owner:        owner,
		msg:          msg,
		extra:        extra,
		replicated:   msg.ReplicateHeader() != nil,
		vchannel:     msg.VChannel(),
		pchannelWide: msg.IsPChannelLevel(),
	}
	if msg.MessageType() == message.MessageTypeAlterReplicateConfig {
		if alter, err := message.AsImmutableAlterReplicateConfigMessageV2(msg); err == nil {
			h := alter.Header()
			task.isForcePromote = h.ForcePromote && !h.Ignore
		}
	}
	if isSourceSwitchShardSplit(msg) && !message.IsAckBarrier(msg) {
		poisoned := owner.IsPoisoned()
		m.ackTaskMu.Lock()
		if poisoned {
			task.poisoned = true
			task.msg = nil
		}
		m.ackTasks = append(m.ackTasks, task)
		m.ackTaskMu.Unlock()
		if poisoned {
			owner.Release()
			return
		}
		// Cut over as soon as SwitchTimeTick is durable in VChannelMeta
		// (prepareSwitch); residual L1/L0 flushes drain during ShardSplitDraining
		// while retaining their cloned handles in ackTracker for WAL replay safety.
		task.exclusive.Store(true)
		m.wakeDispatcher()
		return
	}
	m.ackTaskMu.Lock()
	m.ackTasks = append(m.ackTasks, task)
	m.ackTaskMu.Unlock()
	owner.RegisterExclusiveCallback(func() {
		if owner.IsPoisoned() {
			m.ackTaskMu.Lock()
			task.poisoned = true
			task.msg = nil
			m.ackTaskMu.Unlock()
			// Release payload memory, but keep this task as a shard-ordering
			// blocker. Failed local work must not be acknowledged to the coordinator.
			owner.Release()
		}
		task.exclusive.Store(true)
		m.wakeDispatcher()
	})
}

func (m *broadcastAckModule) background() {
	defer m.workerWG.Done()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-m.wakeup:
			m.dispatchReadyTasks()
		}
	}
}

func (m *broadcastAckModule) wakeDispatcher() {
	select {
	case m.wakeup <- struct{}{}:
	default:
	}
}

func (m *broadcastAckModule) setStaging(staging bool) {
	if m.staging.Swap(staging) && !staging {
		m.wakeDispatcher()
	}
}

func (m *broadcastAckModule) setAdmission(admission *replica.PersistenceAdmission) {
	m.admission.Store(admission)
}

func (m *broadcastAckModule) beginPersistence(ctx context.Context) (context.Context, func(), bool) {
	return m.admission.Load().Begin(ctx)
}

type pendingObservation struct {
	task *broadcastAckTask
	msg  message.ImmutableMessage
}

func (m *broadcastAckModule) dispatchReadyTasks() {
	if m.ctx.Err() != nil || m.staging.Load() {
		return
	}

	m.ackTaskMu.Lock()
	m.compactCompletedTasksLocked()
	type dispatch struct {
		task              *broadcastAckTask
		pendingReplicated []pendingObservation
	}
	var readyTasks []dispatch
	for idx, task := range m.ackTasks {
		if !task.exclusive.Load() || task.poisoned || task.inFlight {
			continue
		}
		if hasEarlierBroadcastAckConflict(m.ackTasks[:idx], task) {
			continue
		}
		task.inFlight = true
		ready := dispatch{task: task}
		if task.isForcePromote {
			// Include copies still waiting for exclusive ownership. They may
			// depend on a flush fenced by an earlier unacknowledged BARRIER.
			for _, candidate := range m.ackTasks[:idx] {
				if !candidate.completed && candidate.replicated && candidate.msg != nil {
					ready.pendingReplicated = append(ready.pendingReplicated, pendingObservation{task: candidate, msg: candidate.msg})
				}
			}
		}
		readyTasks = append(readyTasks, ready)
	}
	m.ackTaskMu.Unlock()

	for _, ready := range readyTasks {
		if m.beginWorker() {
			go func() {
				defer m.workerWG.Done()
				ready.task.execute(m.ctx, ready.pendingReplicated)
			}()
		}
	}
}

func (m *broadcastAckModule) Close() {
	m.closeOnce.Do(func() {
		m.workerMu.Lock()
		m.closed = true
		m.cancel()
		m.workerMu.Unlock()
		m.workerWG.Wait()
	})
}

func (m *broadcastAckModule) beginWorker() bool {
	m.workerMu.Lock()
	defer m.workerMu.Unlock()
	if m.closed {
		return false
	}
	m.workerWG.Add(1)
	return true
}

func (m *broadcastAckModule) finishTask(task *broadcastAckTask) {
	m.ackTaskMu.Lock()
	task.completed = true
	task.msg = nil
	task.inFlight = false
	m.ackTaskMu.Unlock()
	// Publish completion before release can advance the checkpoint and allow GC.
	task.owner.Release()
	m.wakeDispatcher()
}

func (m *broadcastAckModule) compactCompletedTasksLocked() {
	pending := m.ackTasks[:0]
	for _, task := range m.ackTasks {
		if !task.completed {
			pending = append(pending, task)
		}
	}
	clear(m.ackTasks[len(pending):])
	m.ackTasks = pending
}

type broadcastAckTask struct {
	module         *broadcastAckModule
	owner          message.OwnedImmutableMessage
	msg            message.ImmutableMessage // Snapshot under ackTaskMu before the owner can be released.
	extra          *anypb.Any
	isForcePromote bool
	replicated     bool
	vchannel       string
	pchannelWide   bool
	exclusive      atomic.Bool
	poisoned       bool // Protected by ackTaskMu, even before exclusive ownership.
	inFlight       bool
	completed      bool
	prepared       bool
}

// execute owns no NodeScheduler slot. The same shard stays queued through retry,
// while CChannel and other shards can finish the prerequisites this ACK needs.
func (t *broadcastAckTask) execute(ctx context.Context, pendingReplicated []pendingObservation) {
	next := 0
	_ = retry.Handle(ctx, func() (bool, error) {
		runCtx, done, admitted := t.module.beginPersistence(ctx)
		if !admitted {
			return false, context.Canceled
		}
		defer done()

		// Advance only after a whole batch succeeds. Completed copies may have
		// lost their coordinator tombstones since the dispatch snapshot.
		for next < len(pendingReplicated) {
			var msgs []message.ImmutableMessage
			var guards []message.RetainedImmutableMessage
			var poisoned bool
			end, batchBytes := next, 0
			t.module.ackTaskMu.Lock()
			poisoned = t.module.hasEarlierPoisonedLocked(t)
			for ; !poisoned && end < len(pendingReplicated); end++ {
				entry := pendingReplicated[end]
				if entry.task.completed {
					continue
				}
				if entry.task.isPoisoned() {
					poisoned = true
					break
				}
				size := entry.msg.EstimateSize()
				if len(msgs) > 0 && batchBytes+size > maxObserveBatchBytes {
					break
				}
				if entry.task.owner != nil {
					// Keep each checkpoint pinned even if its ACK finishes during the RPC.
					guards = append(guards, entry.task.owner.Clone())
					msgs = append(msgs, entry.msg)
					batchBytes += size
				}
			}
			t.module.ackTaskMu.Unlock()

			var err error
			if !poisoned && len(msgs) > 0 {
				err = t.module.observe(runCtx, msgs...)
			}
			for _, guard := range guards {
				// Another consumer may have poisoned a copy during the RPC.
				poisoned = poisoned || guard.IsPoisoned()
				guard.Release()
			}
			if poisoned {
				return false, nil
			}
			if canceled := runCtx.Err(); canceled != nil {
				return false, canceled
			}
			if err != nil {
				return true, merr.Wrapf(err, "observe %d replicated broadcasts before force promote", len(msgs))
			}
			next = end
		}

		if t.isForcePromote && t.module.hasEarlierPoisoned(t) {
			return false, nil
		}

		if t.isPoisoned() {
			return false, nil
		}

		// Historical business-channel CommitImport must finish its RPC before ACK.
		msg := t.msg
		if isSourceSwitchShardSplit(msg) && !t.prepared {
			if err := t.module.prepareSwitch(runCtx, msg); err != nil {
				if canceled := runCtx.Err(); canceled != nil {
					return false, canceled
				}
				return true, err
			}
			t.prepared = true
		}
		if t.isPoisoned() {
			return false, nil
		}
		var err error
		if msg.BroadcastHeader() != nil {
			err = ackLegacyCommitImport(runCtx, msg)
			if err == nil {
				err = t.module.ack(runCtx, msg, t.extra)
			}
		}
		if canceled := runCtx.Err(); canceled != nil {
			return false, canceled
		}
		if err != nil {
			return true, err
		}

		// Drain must observe the fence and owner release before this attempt leaves admission.
		if message.IsAckBarrier(msg) {
			if t.pchannelWide {
				t.module.runtime.FlushBarrier.ReleasePChannel(msg.TimeTick())
			} else if !funcutil.IsControlChannel(t.vchannel) {
				t.module.runtime.FlushBarrier.Release(t.vchannel, msg.TimeTick())
			}
		}
		t.module.finishTask(t)
		return false, nil
	}, retry.AttemptAlways(), retry.Sleep(t.module.retryDelay))
}

// Recheck every unfinished predecessor (observed or non-replicated) before
// sending ForcePromote's observe batches or consuming ACK.
func (m *broadcastAckModule) hasEarlierPoisoned(task *broadcastAckTask) bool {
	m.ackTaskMu.Lock()
	defer m.ackTaskMu.Unlock()
	return m.hasEarlierPoisonedLocked(task)
}

func (m *broadcastAckModule) hasEarlierPoisonedLocked(task *broadcastAckTask) bool {
	for _, candidate := range m.ackTasks {
		if candidate == task {
			break
		}
		if !candidate.completed && candidate.isPoisoned() {
			return true
		}
	}
	return false
}

// Caller holds ackTaskMu. An unfinished, unpoisoned task still owns its handle.
func hasEarlierBroadcastAckConflict(earlier []*broadcastAckTask, task *broadcastAckTask) bool {
	for _, candidate := range earlier {
		if candidate.completed {
			continue
		}
		if task.isForcePromote {
			if candidate.isForcePromote || candidate.isPoisoned() {
				return true
			}
			continue
		}
		if task.pchannelWide || candidate.pchannelWide || candidate.vchannel == task.vchannel {
			return true
		}
	}
	return false
}

// Another consumer can poison the message before the exclusive callback fires.
func (t *broadcastAckTask) isPoisoned() bool {
	return t.poisoned || (t.owner != nil && t.owner.IsPoisoned())
}

// ackLegacyCommitImport preserves the old flusher's completion owner when a
// new StreamingNode replays an old CommitImport. Keep the message owner until
// the RPC succeeds, even when its broadcaster task has already been retired.
func ackLegacyCommitImport(ctx context.Context, msg message.ImmutableMessage) error {
	if msg.MessageType() != message.MessageTypeCommitImport || funcutil.IsControlChannel(msg.VChannel()) {
		return nil
	}
	commit := message.MustAsImmutableCommitImportMessageV2(msg)
	if commit.Header().GetCommitByCoordinator() {
		return nil
	}
	return commitLegacyImportVChannel(ctx, &datapb.HandleCommitVchannelRequest{
		Base:  commonpbutil.NewMsgBase(commonpbutil.WithSourceID(paramtable.GetNodeID())),
		JobId: commit.Header().GetJobId(), Vchannel: msg.VChannel(), CommitTimestamp: msg.TimeTick(),
	})
}

func commitLegacyImportVChannel(ctx context.Context, req *datapb.HandleCommitVchannelRequest) error {
	ctx = retry.WithMaxAttemptsContext(ctx, 3)
	coord, err := resource.Resource().MixCoordClient().GetWithContext(ctx)
	if err != nil {
		return err
	}
	resp, err := coord.HandleCommitVchannel(ctx, req)
	return merr.CheckRPCCall(resp, err)
}
