package recovery

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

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

const broadcastAckRetryInterval = 200 * time.Millisecond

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
	ack           func(context.Context, message.ImmutableMessage) error
}

func newBroadcastAckModule(runtime moduleapi.Runtime) *broadcastAckModule {
	ctx, cancel := context.WithCancel(context.Background()) // #nosec G118 -- Close invokes the retained cancel function.
	m := &broadcastAckModule{
		runtime:    runtime,
		ctx:        ctx,
		cancel:     cancel,
		retryDelay: broadcastAckRetryInterval,
		wakeup:     make(chan struct{}, 1),
		ack: func(ctx context.Context, msg message.ImmutableMessage) error {
			return streaming.WAL().Broadcast().Ack(ctx, msg)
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
) {
	msg := owner.Message()
	if msg.BroadcastHeader() == nil && !isSourceSwitchShardSplit(msg) {
		owner.Release()
		return
	}
	task := &broadcastAckTask{
		module:       m,
		owner:        owner,
		vchannel:     owner.Message().VChannel(),
		pchannelWide: owner.Message().IsPChannelLevel(),
	}
	m.ackTaskMu.Lock()
	m.ackTasks = append(m.ackTasks, task)
	m.ackTaskMu.Unlock()
	owner.RegisterExclusiveCallback(func() {
		task.poisoned = owner.IsPoisoned()
		if task.poisoned {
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

func (m *broadcastAckModule) dispatchReadyTasks() {
	if m.ctx.Err() != nil || m.staging.Load() {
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
		if m.beginWorker() {
			go func() {
				defer m.workerWG.Done()
				task.execute(m.ctx)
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
	vchannel     string
	pchannelWide bool
	exclusive    atomic.Bool
	poisoned     bool // Published by exclusive.Store after the last consumer releases.
	inFlight     bool
	completed    bool
	prepared     bool
}

// execute owns no NodeScheduler slot. The same shard stays queued through retry,
// while CChannel and other shards can finish the prerequisites this ACK needs.
func (t *broadcastAckTask) execute(ctx context.Context) {
	_ = retry.Handle(ctx, func() (bool, error) {
		runCtx, done, admitted := t.module.beginPersistence(ctx)
		if !admitted {
			return false, context.Canceled
		}
		defer done()

		// Historical business-channel CommitImport must finish its RPC before ACK.
		msg := t.owner.Message()
		if isSourceSwitchShardSplit(msg) && !t.prepared {
			if err := t.module.prepareSwitch(runCtx, msg); err != nil {
				if canceled := runCtx.Err(); canceled != nil {
					return false, canceled
				}
				return true, err
			}
			t.prepared = true
		}
		var err error
		if msg.BroadcastHeader() != nil {
			err = ackLegacyCommitImport(runCtx, msg)
			if err == nil {
				err = t.module.ack(runCtx, msg)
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
		t.owner.Release()
		t.module.finishTask(t)
		return false, nil
	}, retry.AttemptAlways(), retry.Sleep(t.module.retryDelay))
}

func hasEarlierBroadcastAckConflict(earlier []*broadcastAckTask, task *broadcastAckTask) bool {
	for _, candidate := range earlier {
		if candidate.completed {
			continue
		}
		if candidate.pchannelWide || task.pchannelWide {
			return true
		}
		if candidate.vchannel == task.vchannel {
			return true
		}
	}
	return false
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
