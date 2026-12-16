// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package task

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type (
	Status   = string
	Priority int32
)

const (
	TaskStatusStarted   = "started"
	TaskStatusSucceeded = "succeeded"
	TaskStatusCanceled  = "canceled"
	TaskStatusFailed    = "failed"
)

const (
	TaskPriorityLow    Priority = iota // for balance checker
	TaskPriorityNormal                 // for segment checker
	TaskPriorityHigh                   // for channel checker
)

var TaskPriorityName = map[Priority]string{
	TaskPriorityLow:    "Low",
	TaskPriorityNormal: "Normal",
	TaskPriorityHigh:   "High",
}

func (p Priority) String() string {
	return TaskPriorityName[p]
}

// All task priorities from low to high
var TaskPriorities = []Priority{TaskPriorityLow, TaskPriorityNormal, TaskPriorityHigh}

type Source fmt.Stringer

type Task interface {
	Context() context.Context
	Source() Source
	ID() typeutil.UniqueID
	CollectionID() typeutil.UniqueID
	// Return 0 if the task is a reduce task without given replica.
	ReplicaID() typeutil.UniqueID
	// Return "" if the task is a reduce task without given replica.
	ResourceGroup() string
	Shard() string
	SetID(id typeutil.UniqueID)
	Status() Status
	SetStatus(status Status)
	Err() error
	Priority() Priority
	SetPriority(priority Priority)
	Index() string // dedup indexing string

	// ActivateDeadline arms a fresh execution timeout for the given step once
	// it's actually dispatched to a QueryNode, so time spent waiting for a
	// scheduler slot doesn't count against the RPC budget, and each step of a
	// multi-action task gets its own full budget instead of sharing one
	// deadline across the whole task lifetime. No-op if already armed for
	// this step.
	ActivateDeadline(step int)
	// cancel the task as we don't need to continue it
	Cancel(err error)
	// fail the task as we encounter some error so be unable to continue,
	// this error will be recorded for response to user requests
	Fail(err error)
	// Wait blocks until the task has finished (succeeded, failed or been
	// canceled) and returns its error, or until ctx is done, whichever comes
	// first. ctx is what bounds the caller: a task that keeps getting bounced
	// by the executor's admission cap never arms a deadline (see
	// ActivateDeadline), so it carries no lifetime guarantee of its own while
	// it is still queued.
	Wait(ctx context.Context) error
	Actions() []Action
	Step() int
	StepUp() int
	IsFinished(dist *meta.DistributionManager) bool
	SetReason(reason string)
	String() string

	// MarshalJSON marshal task info to json
	MarshalJSON() ([]byte, error)

	Name() string
	GetReason() string

	RecordStartTs()
	GetTaskLatency() int64
}

type baseTask struct {
	// ctxMu is a leaf mutex guarding context/deadline fields (rootCtx, ctx,
	// stepCancel, baseTimeout, timeout, armedStep) and serializing lifecycle
	// transitions (SetStatus, StepUp, Cancel, Fail, Err) so that once a task
	// leaves TaskStatusStarted, its status, step, and err are permanently frozen.
	ctxMu sync.Mutex
	// rootCtx/rootCancel are deadline-free (only canceled by Cancel/Fail/
	// parent cancellation) and never replaced; every per-step deadline in ctx
	// is derived from rootCtx, so canceling rootCtx always tears down
	// whichever per-step deadline is currently active too.
	rootCtx    context.Context
	rootCancel context.CancelFunc
	// ctx is the context task.Context() currently returns: rootCtx itself
	// before the first ActivateDeadline call, or rootCtx wrapped in a fresh
	// context.WithTimeout for the step ActivateDeadline was last called for.
	ctx         context.Context
	stepCancel  context.CancelFunc
	baseTimeout time.Duration
	timeout     time.Duration
	// armedStep is the step ActivateDeadline last armed a deadline for, or -1
	// if never armed. Re-arming for the same step is a no-op so repeated
	// dispatch attempts within one step don't reset the clock.
	armedStep int

	doneCh   chan struct{}
	canceled *atomic.Bool

	id           typeutil.UniqueID // Set by scheduler
	collectionID typeutil.UniqueID
	replica      *meta.Replica
	shard        string
	loadType     querypb.LoadType

	source   Source
	status   *atomic.String
	priority Priority
	err      error
	actions  []Action
	// The scheduler advances step under the collection lock; monitoring reads
	// it independently when serializing task statistics.
	step   atomic.Int32
	reason string

	// span for tracing
	span trace.Span
	name string

	// startTs
	startTs atomic.Time
}

func newBaseTask(ctx context.Context, timeout time.Duration, source Source, collectionID typeutil.UniqueID, replica *meta.Replica, shard string, taskTag string) *baseTask {
	// The deadline is deliberately NOT applied here: at construction time the
	// task hasn't been scheduled yet and may sit in the wait queue or be
	// repeatedly rejected by the executor's admission cap. Starting the clock
	// now would burn the RPC budget on queueing delay rather than on the
	// action RPCs it's meant to bound. ActivateDeadline arms it on first
	// dispatch instead.
	rootCtx, rootCancel := context.WithCancel(ctx)
	rootCtx, span := otel.Tracer(typeutil.QueryCoordRole).Start(rootCtx, taskTag)
	startTs := atomic.Time{}
	startTs.Store(time.Now())

	return &baseTask{
		source:       source,
		collectionID: collectionID,
		replica:      replica,
		shard:        shard,

		status:      atomic.NewString(TaskStatusStarted),
		priority:    TaskPriorityNormal,
		rootCtx:     rootCtx,
		rootCancel:  rootCancel,
		ctx:         rootCtx,
		armedStep:   -1,
		baseTimeout: timeout,
		timeout:     timeout,
		doneCh:      make(chan struct{}),
		canceled:    atomic.NewBool(false),
		span:        span,
		startTs:     startTs,
	}
}

// ActivateDeadline arms a fresh execution timeout for the given step,
// bounding the action RPC issued with task.Context() for that step so a
// stuck server-side operation cannot pin the scheduler slot forever. Called
// by Executor.Execute once a step actually clears admission. It is a no-op
// if the task was constructed with timeout <= 0, or if already armed for
// this step (so repeated dispatch attempts within one step don't reset the
// clock). Each step gets its own full budget rather than sharing one
// deadline across the whole task lifetime, so an earlier step finishing
// under budget doesn't eat into a later step's.
//
// TODO: the budget still covers the dist-confirmation wait between this
// step's RPC returning and the step being marked finished (see
// taskScheduler.checkActionFinish) -- a step whose RPC returns quickly but
// whose distribution/leader-promotion confirmation is slow can still be
// starved by a deadline armed for an earlier, already-returned RPC. Fully
// isolating "wait for dist confirmation" from "RPC in flight" needs its own
// design, in the same bucket as the no-backoff TODO below.
//
// The scheduler escalates task.timeout via the timeout ladder
// (channelTaskRetryTimeout / segmentTaskRetryTimeout) when a prior attempt for
// the same (replica, channel) or (replica, segment) ended on DeadlineExceeded,
// and resets it once the load/grow step completes. Reduce steps always keep the
// task's base timeout.
func (task *baseTask) ActivateDeadline(step int) {
	task.ctxMu.Lock()
	defer task.ctxMu.Unlock()
	stepTimeout := task.timeout
	if step >= 0 && step < len(task.actions) && task.actions[step].Type() == ActionTypeReduce {
		stepTimeout = task.baseTimeout
	}
	if stepTimeout <= 0 || task.canceled.Load() || task.armedStep == step {
		return
	}
	if task.stepCancel != nil {
		// Release the previous step's timer now that a new step is starting;
		// rootCtx being canceled would also propagate this, but there's no
		// need to wait for that to happen.
		task.stepCancel()
	}
	ctx, cancel := context.WithTimeout(task.rootCtx, stepTimeout)
	task.ctx = ctx
	task.stepCancel = cancel
	task.armedStep = step
}

func (task *baseTask) Timeout() time.Duration {
	task.ctxMu.Lock()
	defer task.ctxMu.Unlock()
	return task.timeout
}

// SetTimeout updates the per-step execution timeout before the first step's
// deadline is armed. It is a no-op once ActivateDeadline has run.
func (task *baseTask) SetTimeout(timeout time.Duration) {
	task.ctxMu.Lock()
	defer task.ctxMu.Unlock()
	if task.armedStep != -1 {
		return
	}
	task.timeout = timeout
}

func (task *baseTask) Context() context.Context {
	task.ctxMu.Lock()
	defer task.ctxMu.Unlock()
	return task.ctx
}

func (task *baseTask) Source() Source {
	return task.source
}

func (task *baseTask) ID() typeutil.UniqueID {
	return task.id
}

func (task *baseTask) SetID(id typeutil.UniqueID) {
	task.id = id
}

func (task *baseTask) CollectionID() typeutil.UniqueID {
	return task.collectionID
}

func (task *baseTask) ReplicaID() typeutil.UniqueID {
	// replica may be nil, 0 will be generated.
	return task.replica.GetID()
}

func (task *baseTask) ResourceGroup() string {
	// replica may be nil, empty string will be generated.
	return task.replica.GetResourceGroup()
}

func (task *baseTask) Shard() string {
	return task.shard
}

func (task *baseTask) LoadType() querypb.LoadType {
	return task.loadType
}

func (task *baseTask) Status() Status {
	return task.status.Load()
}

func (task *baseTask) SetStatus(status Status) {
	task.ctxMu.Lock()
	defer task.ctxMu.Unlock()
	if status == TaskStatusSucceeded && task.status.Load() != TaskStatusStarted {
		return
	}
	task.status.Store(status)
}

func (task *baseTask) Priority() Priority {
	return task.priority
}

func (task *baseTask) SetPriority(priority Priority) {
	task.priority = priority
}

func (task *baseTask) Index() string {
	return fmt.Sprintf("[replica=%d]", task.ReplicaID())
}

func (task *baseTask) RecordStartTs() {
	task.startTs.Store(time.Now())
}

func (task *baseTask) GetTaskLatency() int64 {
	return time.Since(task.startTs.Load()).Milliseconds()
}

func (task *baseTask) Err() error {
	task.ctxMu.Lock()
	defer task.ctxMu.Unlock()
	return task.err
}

func (task *baseTask) Cancel(err error) {
	task.ctxMu.Lock()
	if !task.canceled.CompareAndSwap(false, true) {
		task.ctxMu.Unlock()
		return
	}
	rootCancel := task.rootCancel
	task.err = err
	if task.status.Load() != TaskStatusSucceeded {
		task.status.Store(TaskStatusCanceled)
	}
	task.ctxMu.Unlock()
	rootCancel()
	close(task.doneCh)
	if task.span != nil {
		task.span.End()
	}
}

func (task *baseTask) Fail(err error) {
	task.ctxMu.Lock()
	if !task.canceled.CompareAndSwap(false, true) {
		task.ctxMu.Unlock()
		return
	}
	rootCancel := task.rootCancel
	task.err = err
	if task.status.Load() != TaskStatusSucceeded {
		task.status.Store(TaskStatusFailed)
	}
	task.ctxMu.Unlock()
	rootCancel()
	close(task.doneCh)
	if task.span != nil {
		task.span.End()
	}
}

func (task *baseTask) Wait(ctx context.Context) error {
	// Task completion is signaled solely by closing doneCh, never by the err
	// value: a succeeded task is finished with a nil err, so err is not a
	// reliable "finished" predicate. Reading task.err is only safe after a
	// receive from doneCh because Fail/Cancel write task.err before closing
	// doneCh, and that receive synchronizes-with the close.
	select {
	case <-task.doneCh:
		// Task finished (succeeded, failed or canceled); report its real
		// outcome.
		return task.err
	case <-ctx.Done():
		// ctx expired first, but the task may have finished in the same
		// instant. When both doneCh and ctx.Done() are ready at once the
		// runtime picks a case at random, so recheck doneCh here: once the
		// task has finished it reports its real outcome instead of a
		// spurious context error, keeping the tie-break deterministic.
		select {
		case <-task.doneCh:
			return task.err
		default:
			return ctx.Err()
		}
	}
}

func (task *baseTask) Actions() []Action {
	return task.actions
}

func (task *baseTask) Step() int {
	return int(task.step.Load())
}

func (task *baseTask) StepUp() int {
	task.ctxMu.Lock()
	defer task.ctxMu.Unlock()
	if task.status.Load() != TaskStatusStarted {
		return int(task.step.Load())
	}
	return int(task.step.Inc())
}

func (task *baseTask) IsFinished(distMgr *meta.DistributionManager) bool {
	if task.Status() != TaskStatusStarted {
		return false
	}
	return task.Step() >= len(task.Actions())
}

func (task *baseTask) SetReason(reason string) {
	task.reason = reason
}

func (task *baseTask) GetReason() string {
	return task.reason
}

func (task *baseTask) MarshalJSON() ([]byte, error) {
	return marshalJSON(task)
}

func (task *baseTask) String() string {
	var actionsStr string
	for _, action := range task.actions {
		actionsStr += action.String() + ","
	}
	return fmt.Sprintf(
		"[id=%d] [type=%s] [source=%s] [reason=%s] [collectionID=%d] [replicaID=%d] [resourceGroup=%s] [priority=%s] [actionsCount=%d] [actions=%s]",
		task.id,
		GetTaskType(task).String(),
		task.source.String(),
		task.reason,
		task.collectionID,
		task.ReplicaID(),
		task.ResourceGroup(),
		task.priority.String(),
		len(task.actions),
		actionsStr,
	)
}

func (task *baseTask) Name() string {
	return fmt.Sprintf("%s-%s-%d", task.source.String(), GetTaskType(task).String(), task.id)
}

type SegmentTask struct {
	*baseTask

	segmentID    typeutil.UniqueID
	loadPriority commonpb.LoadPriority
	// for balance segment task, expected load and release execution on the same shard leader
	shardLeaderID atomic.Int64
}

// NewSegmentTask creates a SegmentTask with actions,
// all actions must process the same segment,
// empty actions is not allowed
func NewSegmentTask(ctx context.Context,
	timeout time.Duration,
	source Source,
	collectionID typeutil.UniqueID,
	replica *meta.Replica,
	loadPriority commonpb.LoadPriority,
	actions ...Action,
) (*SegmentTask, error) {
	if len(actions) == 0 {
		return nil, errors.WithStack(merr.WrapErrParameterInvalid("non-empty actions", "no action"))
	}

	segmentID := int64(-1)
	shard := ""
	for _, action := range actions {
		action, ok := action.(*SegmentAction)
		if !ok {
			return nil, errors.WithStack(merr.WrapErrParameterInvalid("SegmentAction", "other action", "all actions must be with the same type"))
		}
		if segmentID == -1 {
			segmentID = action.GetSegmentID()
			shard = action.GetShard()
		} else if segmentID != action.GetSegmentID() {
			return nil, errors.WithStack(merr.WrapErrParameterInvalid(segmentID, action.GetSegmentID(), "all actions must operate the same segment"))
		}
	}

	base := newBaseTask(ctx, timeout, source, collectionID, replica, shard, fmt.Sprintf("SegmentTask-%s-%d", actions[0].Type().String(), segmentID))
	base.actions = actions
	task := &SegmentTask{
		baseTask:     base,
		segmentID:    segmentID,
		loadPriority: loadPriority,
	}
	task.shardLeaderID.Store(-1)
	return task, nil
}

func (task *SegmentTask) LoadPriority() commonpb.LoadPriority {
	return task.loadPriority
}

func (task *SegmentTask) SegmentID() typeutil.UniqueID {
	return task.segmentID
}

func (task *SegmentTask) Index() string {
	return fmt.Sprintf("%s[segment=%d][growing=%t]", task.baseTask.Index(), task.segmentID, task.Actions()[0].(*SegmentAction).GetScope() == querypb.DataScope_Streaming)
}

func (task *SegmentTask) Name() string {
	return fmt.Sprintf("%s-SegmentTask[%d]-%d", task.source.String(), task.ID(), task.segmentID)
}

func (task *SegmentTask) String() string {
	return fmt.Sprintf("%s [segmentID=%d][loadPriority=%d]", task.baseTask.String(), task.segmentID, task.loadPriority)
}

func (task *SegmentTask) MarshalJSON() ([]byte, error) {
	return marshalJSON(task)
}

func (task *SegmentTask) ShardLeaderID() int64 {
	return task.shardLeaderID.Load()
}

func (task *SegmentTask) SetShardLeaderID(id int64) {
	task.shardLeaderID.Store(id)
}

type ChannelTask struct {
	*baseTask
	// watchVersion is the generation carried by every Watch this task sends,
	// so re-sending it does not advance an already subscribed delegator.
	watchVersion atomic.Int64
}

// NewChannelTask creates a ChannelTask with actions,
// all actions must process the same channel, and the same type of channel
// empty actions is not allowed
func NewChannelTask(ctx context.Context,
	timeout time.Duration,
	source Source,
	collectionID typeutil.UniqueID,
	replica *meta.Replica,
	actions ...Action,
) (*ChannelTask, error) {
	if len(actions) == 0 {
		return nil, errors.WithStack(merr.WrapErrParameterInvalid("non-empty actions", "no action"))
	}

	channel := ""
	for _, action := range actions {
		channelAction, ok := action.(*ChannelAction)
		if !ok {
			return nil, errors.WithStack(merr.WrapErrParameterInvalid("ChannelAction", "other action", "all actions must be with the same type"))
		}
		if channel == "" {
			channel = channelAction.ChannelName()
		} else if channel != channelAction.ChannelName() {
			return nil, errors.WithStack(merr.WrapErrParameterInvalid(channel, channelAction.ChannelName(), "all actions must operate the same channel"))
		}
	}

	base := newBaseTask(ctx, timeout, source, collectionID, replica, channel, fmt.Sprintf("ChannelTask-%s-%s", actions[0].Type().String(), channel))
	base.actions = actions
	return &ChannelTask{
		baseTask: base,
	}, nil
}

func (task *ChannelTask) Channel() string {
	return task.shard
}

// WatchVersion returns the delegator version this task subscribes with,
// fixed when the task first sends a Watch.
//
// The value is QueryCoord's wall clock. It only has to order Watches of the
// same channel issued by the active coordinator: GetShardLeader prefers the
// higher version among serviceable delegators, and the channel checker
// retires the lower one. If the clock steps backwards (NTP correction, or
// failover to a host with a slower clock), new Watches compare lower than an
// existing delegator and that channel's handoff stalls until the clock passes
// the old value; query results are unaffected. A monotonic source such as TSO,
// or clamping to the highest version already reported for the channel, would
// close that window.
func (task *ChannelTask) WatchVersion() int64 {
	task.watchVersion.CompareAndSwap(0, time.Now().UnixNano())
	return task.watchVersion.Load()
}

func (task *ChannelTask) Index() string {
	return fmt.Sprintf("%s[channel=%s]", task.baseTask.Index(), task.shard)
}

func (task *ChannelTask) Name() string {
	return fmt.Sprintf("%s-ChannelTask[%d]-%s", task.source.String(), task.ID(), task.shard)
}

func (task *ChannelTask) String() string {
	return fmt.Sprintf("%s [channel=%s]", task.baseTask.String(), task.Channel())
}

func (task *ChannelTask) MarshalJSON() ([]byte, error) {
	return marshalJSON(task)
}

type LeaderTask struct {
	*baseTask

	segmentID typeutil.UniqueID
	leaderID  int64
	innerName string
}

func NewLeaderSegmentTask(ctx context.Context,
	timeout time.Duration,
	source Source,
	collectionID typeutil.UniqueID,
	replica *meta.Replica,
	leaderID int64,
	action *LeaderAction,
) *LeaderTask {
	segmentID := action.SegmentID()
	base := newBaseTask(ctx, timeout, source, collectionID, replica, action.Shard, fmt.Sprintf("LeaderSegmentTask-%s-%d", action.Type().String(), segmentID))
	base.actions = []Action{action}
	return &LeaderTask{
		baseTask:  base,
		segmentID: segmentID,
		leaderID:  leaderID,
		innerName: fmt.Sprintf("%s-LeaderSegmentTask", source.String()),
	}
}

func NewLeaderPartStatsTask(ctx context.Context,
	timeout time.Duration,
	source Source,
	collectionID typeutil.UniqueID,
	replica *meta.Replica,
	leaderID int64,
	action *LeaderAction,
) *LeaderTask {
	base := newBaseTask(ctx, timeout, source, collectionID, replica, action.Shard, fmt.Sprintf("LeaderPartitionStatsTask-%s", action.Type().String()))
	base.actions = []Action{action}
	return &LeaderTask{
		baseTask:  base,
		leaderID:  leaderID,
		innerName: fmt.Sprintf("%s-LeaderPartitionStatsTask", source.String()),
	}
}

func (task *LeaderTask) SegmentID() typeutil.UniqueID {
	return task.segmentID
}

func (task *LeaderTask) Index() string {
	return fmt.Sprintf("%s[segment=%d][growing=false]", task.baseTask.Index(), task.segmentID)
}

func (task *LeaderTask) String() string {
	return fmt.Sprintf("%s [segmentID=%d][leader=%d]", task.baseTask.String(), task.segmentID, task.leaderID)
}

func (task *LeaderTask) Name() string {
	return fmt.Sprintf("%s[%d]-%d", task.innerName, task.ID(), task.leaderID)
}

func (task *LeaderTask) MarshalJSON() ([]byte, error) {
	return marshalJSON(task)
}

func marshalJSON(task Task) ([]byte, error) {
	return json.Marshal(&metricsinfo.QueryCoordTask{
		TaskName:     task.Name(),
		CollectionID: task.CollectionID(),
		Replica:      task.ReplicaID(),
		TaskType:     GetTaskType(task).String(),
		TaskStatus:   task.Status(),
		Priority:     task.Priority().String(),
		Actions: lo.Map(task.Actions(), func(t Action, i int) string {
			return t.Desc()
		}),
		Step:   task.Step(),
		Reason: task.GetReason(),
	})
}
