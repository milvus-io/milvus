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
	runtime    moduleapi.Runtime
	staging    atomic.Bool
	admission  atomic.Pointer[replica.PersistenceAdmission]
	ctx        context.Context
	cancel     context.CancelFunc
	retryDelay time.Duration
	closeOnce  sync.Once
	workerMu   sync.Mutex
	closed     bool
	workerWG   sync.WaitGroup
	wakeup     chan struct{}
	ack        func(context.Context, message.ImmutableMessage, *anypb.Any) error
	observe    func(context.Context, ...message.ImmutableMessage) error

	// ackTaskMu protects all queue membership, sequence numbers and dirty flags.
	ackTaskMu        sync.Mutex
	seq              uint64
	allList          taskList
	lanes            map[string]*taskList
	pchannelWideList taskList
	forcePromoteList taskList
	replicatedList   taskList
	readyLanes       map[string]struct{}
	checkAllLanes    bool
	checkSpecial     bool
}

func newBroadcastAckModule(runtime moduleapi.Runtime) *broadcastAckModule {
	ctx, cancel := context.WithCancel(context.Background()) // #nosec G118 -- Close invokes the retained cancel function.
	m := &broadcastAckModule{
		runtime:          runtime,
		ctx:              ctx,
		cancel:           cancel,
		retryDelay:       broadcastAckRetryInterval,
		wakeup:           make(chan struct{}, 1),
		allList:          taskList{link: allLink},
		lanes:            make(map[string]*taskList),
		pchannelWideList: taskList{link: laneLink},
		forcePromoteList: taskList{link: promotionLink},
		replicatedList:   taskList{link: replicatedLink},
		readyLanes:       make(map[string]struct{}),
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

func (m *broadcastAckModule) Accept(
	owner message.OwnedImmutableMessage,
	extra *anypb.Any,
) {
	msg := owner.Message()
	if msg.BroadcastHeader() == nil {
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
	m.ackTaskMu.Lock()
	m.seq++
	task.seq = m.seq
	m.allList.pushBack(task)
	if task.pchannelWide {
		// A promotion can overtake a gate but is itself a gate for later copies.
		m.pchannelWideList.pushBack(task)
	} else {
		lane := m.lanes[task.vchannel]
		if lane == nil {
			lane = &taskList{link: laneLink}
			m.lanes[task.vchannel] = lane
		}
		lane.pushBack(task)
	}
	if task.isForcePromote {
		m.forcePromoteList.pushBack(task)
	}
	if task.replicated {
		m.replicatedList.pushBack(task)
	}
	m.ackTaskMu.Unlock()
	owner.RegisterExclusiveCallback(func() {
		m.ackTaskMu.Lock()
		poisoned := owner.IsPoisoned()
		if poisoned {
			task.poisoned = true
			task.msg = nil
		}
		task.exclusive.Store(true)
		if task.pchannelWide || task.isForcePromote {
			m.checkSpecial = true
		} else if m.lanes[task.vchannel].front == task {
			// Completion of the current head will expose any ready successor.
			m.readyLanes[task.vchannel] = struct{}{}
		}
		m.ackTaskMu.Unlock()
		if poisoned {
			// Release the payload but leave the task linked as an ordering blocker.
			owner.Release()
		}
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
		m.ackTaskMu.Lock()
		m.checkAllLanes = true
		m.checkSpecial = true
		m.ackTaskMu.Unlock()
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

	type dispatch struct {
		task              *broadcastAckTask
		pendingReplicated []pendingObservation
	}
	readyTasks := make([]dispatch, 0, 1)
	m.ackTaskMu.Lock()
	gate := m.pchannelWideList.front
	checkLane := func(lane *taskList) {
		task := lane.front
		if !task.isForcePromote && task.ready() && (gate == nil || task.seq < gate.seq) {
			task.inFlight = true
			readyTasks = append(readyTasks, dispatch{task: task})
		}
	}
	if m.checkAllLanes {
		for _, lane := range m.lanes {
			checkLane(lane)
		}
		m.checkAllLanes = false
	} else {
		for channel := range m.readyLanes {
			checkLane(m.lanes[channel])
		}
	}
	// Do not keep scanning a large sparse map after a burst of ready lanes.
	if len(m.readyLanes) > 8 {
		m.readyLanes = make(map[string]struct{})
	} else {
		clear(m.readyLanes)
	}
	if m.checkSpecial {
		m.checkSpecial = false
		if gate != nil && !gate.isForcePromote && gate == m.allList.front && gate.ready() {
			gate.inFlight = true
			readyTasks = append(readyTasks, dispatch{task: gate})
		}
		if fp := m.forcePromoteList.front; fp != nil && fp.ready() && !m.hasEarlierPoisonedLocked(fp) {
			fp.inFlight = true
			readyTasks = append(readyTasks, dispatch{task: fp, pendingReplicated: m.pendingReplicatedLocked(fp)})
		}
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
	m.allList.remove(task)
	if task.pchannelWide {
		if m.pchannelWideList.front == task {
			m.checkAllLanes = true
			m.checkSpecial = true
		}
		m.pchannelWideList.remove(task)
	} else {
		lane := m.lanes[task.vchannel]
		wasHead := lane.front == task
		lane.remove(task)
		if lane.front == nil {
			delete(m.lanes, task.vchannel)
		} else if wasHead && !lane.front.isForcePromote {
			m.readyLanes[task.vchannel] = struct{}{}
		}
	}
	if task.isForcePromote {
		m.forcePromoteList.remove(task)
		m.checkSpecial = true
	}
	if task.replicated {
		m.replicatedList.remove(task)
	}
	// The last ordinary predecessor may have just unblocked a FlushAll.
	if m.allList.front != nil && m.allList.front == m.pchannelWideList.front {
		m.checkSpecial = true
	}
	m.ackTaskMu.Unlock()
	// Publish completion before release can advance the checkpoint and allow GC.
	task.owner.Release()
	m.wakeDispatcher()
}

// Tasks embed one link per simultaneous membership. A PChannel-wide task
// never belongs to a VChannel lane, so those lists share the same link.
const (
	allLink = iota
	laneLink
	promotionLink
	replicatedLink
	numTaskLinks
)

type taskLink struct {
	prev, next *broadcastAckTask
}

type taskList struct {
	front, back *broadcastAckTask
	link        int
}

func (l *taskList) pushBack(task *broadcastAckTask) {
	task.links[l.link].prev = l.back
	if l.back == nil {
		l.front = task
	} else {
		l.back.links[l.link].next = task
	}
	l.back = task
}

func (l *taskList) remove(task *broadcastAckTask) {
	link := task.links[l.link]
	if link.prev == nil {
		l.front = link.next
	} else {
		link.prev.links[l.link].next = link.next
	}
	if link.next == nil {
		l.back = link.prev
	} else {
		link.next.links[l.link].prev = link.prev
	}
	task.links[l.link] = taskLink{}
}

type broadcastAckTask struct {
	seq            uint64
	links          [numTaskLinks]taskLink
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

		// Historical business-channel CommitImport must finish its RPC before ACK.
		msg := t.msg
		err := ackLegacyCommitImport(runCtx, msg)
		if err == nil {
			err = t.module.ack(runCtx, msg, t.extra)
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
	for candidate := m.allList.front; candidate != nil && candidate != task; candidate = candidate.links[allLink].next {
		if candidate.isPoisoned() {
			return true
		}
	}
	return false
}

// Include copies still waiting for exclusive ownership. They may depend on
// a flush fenced by an earlier unacknowledged BARRIER.
func (m *broadcastAckModule) pendingReplicatedLocked(fp *broadcastAckTask) []pendingObservation {
	var pending []pendingObservation
	for t := m.replicatedList.front; t != nil && t.seq < fp.seq; t = t.links[replicatedLink].next {
		if !t.completed && t.msg != nil {
			pending = append(pending, pendingObservation{task: t, msg: t.msg})
		}
	}
	return pending
}

func (t *broadcastAckTask) ready() bool {
	return t.exclusive.Load() && !t.poisoned && !t.inFlight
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
