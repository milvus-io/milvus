package recovery

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

const broadcastAckAttemptTimeout = 100 * time.Millisecond

type broadcastAckModule struct {
	runtime      moduleapi.Runtime
	ctx          context.Context
	cancel       context.CancelFunc
	closeOnce    sync.Once
	workerWG     sync.WaitGroup
	ackTaskMu    sync.Mutex
	ackTasks     []*broadcastAckTask
	wakeup       chan struct{}
	prepareFence func(context.Context, message.ImmutableMessage) error
	ack          func(context.Context, message.ImmutableMessage) error
}

func newBroadcastAckModule(runtime moduleapi.Runtime) *broadcastAckModule {
	ctx, cancel := context.WithCancel(context.Background()) // #nosec G118 -- Close invokes the retained cancel function.
	m := &broadcastAckModule{
		runtime: runtime,
		ctx:     ctx,
		cancel:  cancel,
		wakeup:  make(chan struct{}, 1),
		ack: func(ctx context.Context, msg message.ImmutableMessage) error {
			return streaming.WAL().Broadcast().Ack(ctx, msg)
		},
	}
	m.workerWG.Add(1)
	go m.background()
	return m
}

func (m *broadcastAckModule) Accept(
	owner message.OwnedImmutableMessage,
) {
	msg := owner.Message()
	if msg.BroadcastHeader() == nil && msg.MessageType() != message.MessageTypeFenceSplit {
		owner.Release()
		return
	}
	task := &broadcastAckTask{
		module: m,
		owner:  owner,
	}
	if broadcast := msg.BroadcastHeader(); broadcast != nil {
		task.resourceKeys = normalizeBroadcastAckResourceKeys(broadcast.ResourceKeys.Collect())
	}
	m.ackTaskMu.Lock()
	m.ackTasks = append(m.ackTasks, task)
	m.ackTaskMu.Unlock()
	owner.RegisterExclusiveCallback(func() {
		task.poisoned = owner.IsPoisoned()
		if task.poisoned {
			// Release payload memory, but keep this task as a resource-ordering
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

func (m *broadcastAckModule) dispatchReadyTasks() {
	if m.runtime.Scheduler == nil || m.ctx.Err() != nil {
		return
	}

	m.ackTaskMu.Lock()
	m.compactCompletedTasksLocked()
	readyTasks := make([]*broadcastAckTask, 0)
	for idx, task := range m.ackTasks {
		if !task.exclusive.Load() || task.poisoned || task.inFlight {
			continue
		}
		if hasEarlierBroadcastAckConflict(m.ackTasks[:idx], task) {
			continue
		}
		task.inFlight = true
		readyTasks = append(readyTasks, task)
	}
	m.ackTaskMu.Unlock()

	for _, task := range readyTasks {
		m.runtime.Scheduler.Submit(task, nodescheduler.WithPriority(20))
	}
}

func (m *broadcastAckModule) Close() {
	m.closeOnce.Do(func() {
		m.cancel()
		m.workerWG.Wait()
	})
}

func (m *broadcastAckModule) finishTask(task *broadcastAckTask) {
	m.ackTaskMu.Lock()
	task.completed = true
	task.inFlight = false
	m.ackTaskMu.Unlock()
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
	module       *broadcastAckModule
	owner        message.OwnedImmutableMessage
	resourceKeys []message.ResourceKey
	exclusive    atomic.Bool
	poisoned     bool // Published by exclusive.Store after the last consumer releases.
	inFlight     bool
	completed    bool
	prepared     bool
}

func (t *broadcastAckTask) Execute(ctx context.Context) error {
	// Legacy import completion has no additional deadline. Scheduler
	// cancellation and module shutdown still stop an in-flight attempt.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(t.module.ctx, cancel)
	defer stop()
	if t.module.ctx.Err() != nil {
		return t.module.ctx.Err()
	}
	msg := t.owner.Message()
	if msg.MessageType() == message.MessageTypeFenceSplit && msg.VChannel() == message.MustAsImmutableFenceSplitMessageV2(msg).Header().SourceVchannel && !t.prepared {
		if err := t.module.prepareFence(ctx, msg); err != nil {
			return nodescheduler.ErrDelay
		}
		t.prepared = true
	}
	if err := ackLegacyCommitImport(ctx, t.owner.Message()); err != nil {
		return nodescheduler.ErrDelay
	}
	ackCtx, ackCancel := context.WithTimeout(ctx, broadcastAckAttemptTimeout)
	defer ackCancel()
	if msg.BroadcastHeader() != nil {
		if err := t.module.ack(ackCtx, msg); err != nil {
			return nodescheduler.ErrDelay
		}
	}
	t.owner.Release()
	t.module.finishTask(t)
	return nil
}

func normalizeBroadcastAckResourceKeys(keys []message.ResourceKey) []message.ResourceKey {
	if len(keys) == 0 {
		return []message.ResourceKey{message.NewExclusiveClusterResourceKey()}
	}
	for _, key := range keys {
		if key.Domain == message.NewSharedClusterResourceKey().Domain {
			return keys
		}
	}
	return append(keys, message.NewSharedClusterResourceKey())
}

func hasEarlierBroadcastAckConflict(earlier []*broadcastAckTask, task *broadcastAckTask) bool {
	for _, candidate := range earlier {
		if broadcastAckResourceKeysConflict(candidate.resourceKeys, task.resourceKeys) {
			return true
		}
	}
	return false
}

func broadcastAckResourceKeysConflict(left, right []message.ResourceKey) bool {
	for _, leftKey := range left {
		for _, rightKey := range right {
			if leftKey.Domain == rightKey.Domain &&
				leftKey.Key == rightKey.Key &&
				(!leftKey.Shared || !rightKey.Shared) {
				return true
			}
		}
	}
	return false
}

var _ nodescheduler.Task = (*broadcastAckTask)(nil)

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
