package broadcaster

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/util/ddlrequest"
	"github.com/milvus-io/milvus/internal/util/streamingutil/cchannel"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// RecoverBroadcaster recovers the broadcaster from the recovery info.
// ctx only scopes recovery; the returned broadcaster owns its lifetime and must
// be closed by the caller. It does not retain ctx or its values after recovery.
func RecoverBroadcaster(ctx context.Context) (Broadcaster, error) {
	tasks, err := resource.Resource().StreamingCatalog().ListBroadcastTask(ctx)
	if err != nil {
		return nil, err
	}
	if err := checkLegacyNamespaceBroadcastTasks(ctx, tasks); err != nil {
		return nil, err
	}
	for _, task := range tasks {
		if value, ok := task.GetMessage().GetProperties()[ddlProperty]; ok {
			if _, _, err := ddlrequest.ParseBinding(value); err != nil {
				return nil, err
			}
		}
	}
	return newBroadcastTaskManager(tasks), nil
}

type legacyNamespaceBroadcastTask struct {
	broadcastID uint64
	description string
}

// checkLegacyNamespaceBroadcastTasks rejects startup before broadcaster scheduling
// begins if any non-finished broadcast task would replay a CreateCollectionV1 or
// RestoreSnapshotV2 carrying the removed enable_namespace=true schema flag.
func checkLegacyNamespaceBroadcastTasks(ctx context.Context, protos []*streamingpb.BroadcastTask) error {
	var found []legacyNamespaceBroadcastTask
	for _, task := range protos {
		if task.GetState() == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE ||
			task.GetState() == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE {
			continue
		}
		msgProto := task.GetMessage()
		if msgProto == nil {
			continue
		}
		msg := message.NewBroadcastMutableMessageBeforeAppend(msgProto.Payload, msgProto.Properties)
		broadcastID := msg.BroadcastHeader().BroadcastID
		switch msg.MessageTypeWithVersion() {
		case message.MessageTypeCreateCollectionV1:
			createMsg, err := message.AsMutableCreateCollectionMessageV1(msg)
			if err != nil {
				return merr.Wrapf(err, "failed to decode CreateCollectionV1 broadcast task %d during legacy namespace recovery check", broadcastID)
			}
			body, err := createMsg.Body(ctx)
			if err != nil {
				return merr.Wrapf(err, "failed to decode CreateCollectionV1 broadcast task %d body during legacy namespace recovery check", broadcastID)
			}
			if body.GetCollectionSchema().GetEnableNamespace() {
				header := createMsg.Header()
				found = append(found, legacyNamespaceBroadcastTask{
					broadcastID: broadcastID,
					description: fmt.Sprintf(
						"broadcast_id=%d(CreateCollectionV1,db=%d/%s,id=%d)",
						broadcastID,
						header.GetDbId(),
						body.GetCollectionSchema().GetName(),
						header.GetCollectionId(),
					),
				})
			}
		case message.MessageTypeRestoreSnapshotV2:
			restoreMsg, err := message.AsMutableRestoreSnapshotMessageV2(msg)
			if err != nil {
				return merr.Wrapf(err, "failed to decode RestoreSnapshotV2 broadcast task %d during legacy namespace recovery check", broadcastID)
			}
			body, err := restoreMsg.Body(ctx)
			if err != nil {
				return merr.Wrapf(err, "failed to decode RestoreSnapshotV2 broadcast task %d body during legacy namespace recovery check", broadcastID)
			}
			if body.GetCollection().GetCollectionSchema().GetEnableNamespace() {
				collHeader := body.GetCollectionHeader()
				found = append(found, legacyNamespaceBroadcastTask{
					broadcastID: broadcastID,
					description: fmt.Sprintf(
						"broadcast_id=%d(RestoreSnapshotV2,db=%d/%s,id=%d)",
						broadcastID,
						collHeader.GetDbId(),
						body.GetCollection().GetCollectionSchema().GetName(),
						collHeader.GetCollectionId(),
					),
				})
			}
		}
	}
	if len(found) == 0 {
		return nil
	}
	slices.SortFunc(found, func(a, b legacyNamespaceBroadcastTask) int {
		return cmp.Compare(a.broadcastID, b.broadcastID)
	})
	descriptions := make([]string, 0, len(found))
	for _, entry := range found {
		descriptions = append(descriptions, entry.description)
	}
	mlog.Error(ctx, "found pending legacy enable_namespace broadcast tasks during recovery",
		mlog.Strings("tasks", descriptions))
	return retry.Unrecoverable(merr.WrapErrServiceInternalMsg(
		"collection namespace feature has been removed, found pending legacy enable_namespace=true broadcast tasks: [%s]; downgrade to the previous Milvus version to let these tasks finish, export data if needed, and drop these collections before upgrading",
		strings.Join(descriptions, ", "),
	))
}

// newBroadcastTaskManager creates a new broadcast task manager with recovery info.
// Its independent lifecycle ends when Close is called.
func newBroadcastTaskManager(protos []*streamingpb.BroadcastTask) *broadcastTaskManager {
	logger := resource.Resource().Logger().With(mlog.FieldComponent("broadcaster"))
	metrics := newBroadcasterMetrics()
	rkLocker := newResourceKeyLocker()
	ackScheduler := newAckCallbackScheduler(logger)

	recoveryTasks := make([]*broadcastTask, 0, len(protos))
	for _, proto := range protos {
		t := newBroadcastTaskFromProto(proto, metrics, ackScheduler)
		t.SetLogger(logger)
		recoveryTasks = append(recoveryTasks, t)
	}
	tasks := make(map[uint64]*broadcastTask, len(recoveryTasks))
	schemaTasks := newSchemaTaskIndex()
	pendingTasks := make([]*pendingBroadcastTask, 0, len(recoveryTasks))
	pendingAckCallbackTasks := make([]*broadcastTask, 0, len(recoveryTasks))
	tombstoneIDs := make([]uint64, 0, len(recoveryTasks))
	idxOfKeys := newIdempotencyIndex()
	managerCtx, cancel := context.WithCancel(context.Background())
	admission, stopAdmission := context.WithCancel(managerCtx)
	m := &broadcastTaskManager{
		admission:         admission,
		stopAdmission:     stopAdmission,
		lifetime:          typeutil.NewLifetime(),
		ctx:               managerCtx,
		cancel:            cancel,
		mu:                &sync.Mutex{},
		tasks:             tasks,
		schemaTasks:       schemaTasks,
		idempotencyIndex:  idxOfKeys,
		resourceKeyLocker: rkLocker,
		metrics:           metrics,
		ackScheduler:      ackScheduler,
	}

	for _, task := range recoveryTasks {
		switch task.task.State {
		case streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_WAIT_ACK:
			m.pending.track(task)
			guards, err := rkLocker.FastLock(task.Header().ResourceKeys.Collect()...)
			if err != nil {
				panic(err)
			}
			task.WithResourceKeyLockGuards(guards)

			if newPending := newPendingBroadcastTask(task); newPending != nil {
				// if there's some pending messages that is not appended, it should be continued to be appended.
				pendingTasks = append(pendingTasks, newPending)
			} else if task.isControlChannelAcked() || isAllDone(task.task) {
				// if there's no pending messages, it should be added to the pending ack callback tasks
				// to call the ack callback function.
				pendingAckCallbackTasks = append(pendingAckCallbackTasks, task)
			}
		case streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED:
			m.pending.track(task)
			// Replicated tasks bypass admission locks. The callback scheduler
			// orders conflicting AckAll callbacks by CChannel TimeTick.
			if task.isControlChannelAcked() || isAllDone(task.task) {
				pendingAckCallbackTasks = append(pendingAckCallbackTasks, task)
			}
		case streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE:
			tombstoneIDs = append(tombstoneIDs, task.Header().BroadcastID)
		}
		tasks[task.Header().BroadcastID] = task
		task.schemaTasks = schemaTasks
		schemaTasks.update(task)
		// Rebuild the idempotency index across EVERY state, tombstones included:
		// a tombstoned task is exactly what a late retry must still hit.
		idxOfKeys.Add(task.IdempotencyScope(), task.Header().BroadcastID)
		idxOfKeys.Add(task.ddlScope(), task.Header().BroadcastID)
	}

	m.broadcastScheduler = newBroadcasterScheduler(pendingTasks, logger)
	// Set the broadcast task manager reference for accessing incomplete tasks.
	ackScheduler.bm = m

	// add the pending ack callback tasks into the ack scheduler.
	ackScheduler.Initialize(pendingAckCallbackTasks, tombstoneIDs, m)
	m.SetLogger(logger)
	return m
}

// broadcastTaskManager is the manager of the broadcast task.
type broadcastTaskManager struct {
	mlog.Binder

	// Admission stops before the scheduler and ACK lifetime. Already admitted
	// broadcasts keep their locks until their tombstones are durable.
	admission     context.Context
	stopAdmission context.CancelFunc
	lifetime      *typeutil.Lifetime
	ctx           context.Context
	cancel        context.CancelFunc
	// mu protects task membership and the idempotency index. Never acquire a
	// published task's lock while holding mu; immutable task attributes are safe.
	mu                 *sync.Mutex
	dataViews          *DataViewSource
	tasks              map[uint64]*broadcastTask // map the broadcastID to the broadcastTaskState
	schemaTasks        *schemaTaskIndex
	pending            pendingBroadcastIndex
	idempotencyIndex   *idempotencyIndex // map the idempotency key to the broadcastID that owns it
	resourceKeyLocker  *resourceKeyLocker
	metrics            *broadcasterMetrics
	broadcastScheduler *broadcasterScheduler // the scheduler of the broadcast task
	ackScheduler       *ackCallbackScheduler // the scheduler of the ack task
}

// WithResourceKeys acquires the resource keys for the broadcast task.
func (bm *broadcastTaskManager) WithResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (BroadcastAPI, error) {
	return bm.withResourceKeys(ctx, bm.checkClusterRole, false, resourceKeys...)
}

// WithUnreplicableResourceKeys acquires the resource keys for a broadcast that stays in this cluster.
// The message never leaves this cluster, so the replicate role is not checked.
func (bm *broadcastTaskManager) WithUnreplicableResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (BroadcastAPI, error) {
	return bm.withResourceKeys(ctx, func(ctx context.Context) error { return ctx.Err() }, true, resourceKeys...)
}

// withResourceKeys acquires the resource keys, then checks the cluster with checkCluster.
func (bm *broadcastTaskManager) withResourceKeys(ctx context.Context, checkCluster func(context.Context) error, unreplicable bool, resourceKeys ...message.ResourceKey) (BroadcastAPI, error) {
	// Only preparation is canceled by draining. The RPC context still owns
	// the wait for any broadcast that has already passed admission.
	if bm.admission.Err() != nil {
		return nil, broadcastShutdownError(ctx)
	}
	admission, cancel := contextutil.MergeContext(ctx, bm.admission)
	defer cancel()
	controlChannel, err := cchannel.Get(admission)
	if err != nil {
		if bm.admission.Err() != nil || ctx.Err() != nil {
			return nil, broadcastShutdownError(ctx)
		}
		return nil, err
	}
	startLockInstant := time.Now()
	guards, err := bm.resourceKeyLocker.LockContext(admission, bm.appendSharedClusterRK(resourceKeys...)...)
	if err == nil {
		var id uint64
		id, err = resource.Resource().IDAllocator().Allocate(admission)
		if err != nil {
			err = merr.Wrap(err, "allocate broadcast id")
		} else {
			err = checkCluster(admission)
		}
		if err == nil && bm.admission.Err() == nil && ctx.Err() == nil {
			bm.metrics.ObserveAcquireLockDuration(startLockInstant, guards.ResourceKeys())
			return &broadcasterWithRK{
				broadcaster:    bm,
				broadcastID:    id,
				controlChannel: controlChannel,
				unreplicable:   unreplicable,
				guards:         guards,
			}, nil
		}
		guards.Unlock()
	}
	if bm.admission.Err() != nil || ctx.Err() != nil {
		return nil, broadcastShutdownError(ctx)
	}
	return nil, err
}

// WithSecondaryClusterResourceKey serializes ForcePromote with every DDL.
func (bm *broadcastTaskManager) WithSecondaryClusterResourceKey(ctx context.Context) (BroadcastAPI, error) {
	return bm.withResourceKeys(ctx, bm.checkClusterRoleSecondary, false, message.NewExclusiveClusterResourceKey())
}

// checkClusterRole checks if the cluster status is primary, otherwise return error.
func (bm *broadcastTaskManager) checkClusterRole(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// Check if the cluster status is primary, otherwise return error.
	b, err := balance.GetWithContext(ctx)
	if err != nil {
		return err
	}
	if b.ReplicateRole() != replicateutil.RolePrimary {
		// a non-primary cluster cannot do any broadcast operation.
		return ErrNotPrimary
	}
	return nil
}

// checkClusterRoleSecondary checks if the cluster status is secondary, otherwise return error.
// This is used for force promote operations that should only be executed on secondary clusters.
func (bm *broadcastTaskManager) checkClusterRoleSecondary(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// Check if the cluster status is secondary, otherwise return error.
	b, err := balance.GetWithContext(ctx)
	if err != nil {
		return err
	}
	if b.ReplicateRole() != replicateutil.RoleSecondary {
		// Force promote can only be performed on a secondary cluster.
		return ErrNotSecondary
	}
	return nil
}

// appendSharedClusterRK appends the shared cluster resource key to the resource keys.
// shared cluster resource key is required for all broadcast messages.
func (bm *broadcastTaskManager) appendSharedClusterRK(resourceKeys ...message.ResourceKey) []message.ResourceKey {
	for _, rk := range resourceKeys {
		if rk.Domain == messagespb.ResourceDomain_ResourceDomainCluster {
			return resourceKeys
		}
	}
	return append(resourceKeys, message.NewSharedClusterResourceKey())
}

// broadcast broadcasts the message to all vchannels, or resolves it to the
// broadcast that already owns its idempotency scope, waiting for that owner to
// complete before answering.
//
// Either way it consumes the caller's lock guards: a registered task takes them
// over and releases them from its ack callback, and every other path -- shutdown,
// duplicate -- releases them here before returning. An early return added to this
// function MUST keep that contract; the caller cannot tell the paths apart and
// stops releasing on all of them.
func (bm *broadcastTaskManager) broadcast(
	ctx context.Context,
	msg message.BroadcastMutableMessage,
	broadcastID uint64,
	guards *lockGuards,
) (*types.BroadcastAppendResult, error) {
	if !bm.lifetime.Add(typeutil.LifetimeStateWorking) {
		guards.Unlock()
		return nil, errors.Mark(broadcastShutdownError(ctx), ErrBroadcastTaskNotCreated)
	}
	defer bm.lifetime.Done()

	// Validation is now done before calling broadcast (in DataCoord for import operations)
	// CheckCallback mechanism has been removed as part of the import refactoring

	task, created := bm.getOrAddBroadcastTask(ctx, msg, broadcastID, guards)
	if !created {
		// Nothing was registered and nothing reached the WAL for THIS request; the
		// answer is the owner's. This call is about to wait on that owner, so its own
		// guards are released first rather than held across someone else's broadcast
		// -- they may even name a different collection than the owner's, when the
		// two requests raced a rename.
		guards.Unlock()

		if op := ddlrequest.Current(ctx); op != nil && task.ddlBinding != "" {
			owner, _, err := ddlrequest.ParseBinding(task.ddlBinding)
			if err != nil {
				return nil, errors.Mark(err, ErrBroadcastTaskNotCreated)
			}
			if owner != op.Identity {
				return nil, errors.Mark(ddlrequest.Conflict(), ErrBroadcastTaskNotCreated)
			}
			op.Registered = true
		}
		// Wait for the owner to reach the state a non-duplicate caller returns from:
		// ack callback done. The owner is not serialized behind this caller's
		// resource lock on the two paths that can observe it mid-flight -- a retry
		// that raced a rename holds the stale name's lock, and a task recovered from
		// a replicated WAL holds no lock at all -- and answering before the owner
		// finishes hands the client a broadcastID whose effects (for import, the job
		// itself: it is created in the ack callback) do not exist yet. The wait is
		// bounded by the request context, which answers with the caller's own timeout
		// instead of an ID that nothing backs. An owner already tombstoned returns
		// immediately.
		result, err := task.BlockUntilDone(ctx, bm.ctx.Done())
		if err != nil {
			return nil, err
		}
		result.Duplicated = task.BroadcastMessage()
		return result, nil
	}

	// Add it into broadcast scheduler to broadcast the message into all vchannels.
	return bm.broadcastScheduler.AddTask(ctx, newPendingBroadcastTask(task))
}

// Prefer the caller's cancellation or deadline if it races with shutdown.
func broadcastShutdownError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return status.NewOnShutdownError("broadcaster is closing")
}

// LegacyAck is the legacy ack function for the broadcast task.
// It will not be used after upgrading to 2.6.1, only used for compatibility.
func (bm *broadcastTaskManager) LegacyAck(ctx context.Context, broadcastID uint64, vchannel string) error {
	task, ok := bm.getBroadcastTaskByID(broadcastID)
	if !ok {
		bm.Logger().Warn(ctx,
			"broadcast task not found, it may already acked, ignore the request", mlog.FieldBroadcastID(broadcastID), mlog.String("vchannel", vchannel))
		return nil
	}
	msg := task.GetImmutableMessageFromVChannel(vchannel)
	if msg == nil {
		task.Logger().Warn(ctx, "vchannel is already acked, ignore the ack request", mlog.FieldMessage(task.BroadcastMessage()), mlog.String("vchannel", vchannel))
		return nil
	}
	return bm.Ack(ctx, msg, nil)
}

// Ack acknowledges consumption of one broadcast copy.
func (bm *broadcastTaskManager) Ack(ctx context.Context, msg message.ImmutableMessage, extra *anypb.Any) error {
	if !bm.lifetime.Add(typeutil.LifetimeStateWorking) {
		return status.NewOnShutdownError("broadcaster is closing")
	}
	defer bm.lifetime.Done()
	ctx, cancel := contextutil.MergeContext(ctx, bm.ctx)
	defer cancel()

	t, ok := bm.getOrCreateBroadcastTask(msg)
	if !ok {
		bm.Logger().Debug(ctx,
			"task is tombstone, ignored the ack request",
			mlog.FieldBroadcastID(msg.BroadcastHeader().BroadcastID),
			mlog.String("vchannel", msg.VChannel()))
		return nil
	}
	return t.Ack(ctx, msg, extra)
}

// Observe persists each task once, in the order its first copy appeared in the WAL.
func (bm *broadcastTaskManager) Observe(ctx context.Context, msgs ...message.ImmutableMessage) error {
	if !bm.lifetime.Add(typeutil.LifetimeStateWorking) {
		return status.NewOnShutdownError("broadcaster is closing")
	}
	defer bm.lifetime.Done()
	ctx, cancel := contextutil.MergeContext(ctx, bm.ctx)
	defer cancel()

	groups := make(map[uint64][]message.ImmutableMessage)
	var order []uint64
	for _, msg := range msgs {
		if msg.ReplicateHeader() == nil {
			continue
		}
		id := msg.BroadcastHeader().BroadcastID
		if _, ok := groups[id]; !ok {
			order = append(order, id)
		}
		groups[id] = append(groups[id], msg)
	}
	for _, id := range order {
		taskMsgs := groups[id]
		t, ok := bm.getOrCreateBroadcastTask(taskMsgs[0])
		if !ok {
			continue
		}
		if err := t.observe(ctx, taskMsgs...); err != nil {
			return err
		}
	}
	return nil
}

// DropTombstones drops the tombstones of the broadcast tasks with one catalog
// call, which splits the keys into bounded transactions, and then removes the
// tasks from the manager. After the tombstones are dropped, the idempotency and
// deduplication can not be guaranteed.
func (bm *broadcastTaskManager) DropTombstones(ctx context.Context, broadcastIDs []uint64) error {
	if !bm.lifetime.Add(typeutil.LifetimeStateWorking) {
		return status.NewOnShutdownError("broadcaster is closing")
	}
	defer bm.lifetime.Done()
	ctx, cancel := contextutil.MergeContext(ctx, bm.ctx)
	defer cancel()

	bm.mu.Lock()
	tasks := make([]*broadcastTask, 0, len(broadcastIDs))
	for _, id := range broadcastIDs {
		if t, ok := bm.tasks[id]; ok {
			tasks = append(tasks, t)
		}
	}
	bm.mu.Unlock()
	// Mark DONE before deleting: a save that races the deletion then writes DONE,
	// which the catalog turns into a removal.
	for _, t := range tasks {
		t.markTombstoneDropped()
	}
	if err := resource.Resource().StreamingCatalog().RemoveBroadcastTasks(ctx, broadcastIDs); err != nil {
		return err
	}
	bm.removeBroadcastTask(broadcastIDs...)
	return nil
}

// drain cancels blocked admission, then waits on the same cluster key every
// local broadcast holds. ACKs, Observe and callbacks use an independent
// lifetime and can still release those guards. No waiter survives a timeout.
func (bm *broadcastTaskManager) drain(ctx context.Context) error {
	bm.stopAdmission()
	g, err := bm.resourceKeyLocker.LockContext(ctx, message.NewExclusiveClusterResourceKey())
	if err != nil {
		return err
	}
	g.Unlock()
	return nil
}

// MixCoord stops gRPC after the broadcaster. Long-lived streams can consume
// the full gRPC timeout. Keep most of the remaining time for component cleanup.
func drainBudget(total, grpcTimeout time.Duration) time.Duration {
	return min(2*time.Second, max(0, total-grpcTimeout)/4)
}

// Close cancels outstanding requests after bounded draining. An ACK
// callback whose result was not persisted can run again after recovery, so
// callbacks must tolerate retries even when they already produced side effects.
func (bm *broadcastTaskManager) Close() {
	if bm.stopAdmission != nil {
		params := paramtable.Get()
		budget := drainBudget(params.RootCoordCfg.GracefulStopTimeout.GetAsDuration(time.Second),
			params.ProxyGrpcServerCfg.GracefulStopTimeout.GetAsDuration(time.Second))
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		if err := bm.drain(ctx); err != nil {
			bm.Logger().Info(ctx, "broadcast drain timed out, leaving pending tasks for recovery", mlog.Err(err))
		}
		cancel()
	}
	bm.lifetime.SetState(typeutil.LifetimeStateStopped)
	bm.cancel()
	// Cancel the queue before waiting for requests: a request can be blocked
	// submitting a registered task, independently of its completion wait.
	bm.broadcastScheduler.Close()
	bm.lifetime.Wait()
	bm.ackScheduler.Close()
	for _, task := range bm.tasks {
		task.releaseDataViewRefs()
	}
}

// getOrAddBroadcastTask resolves the idempotency scope and registers the task in
// ONE critical section.
//
// The lookup and the insert used to be two critical sections on bm.mu, and only
// the caller's resource lock kept two same-key requests out of the gap between
// them. That works only when the lock is exclusive on the very object the scope
// names. It is not: import scopes by collection ID (so a retry still dedups after
// a rename) but locks by collection name, and RenameCollection takes DB-level keys
// only. A rename between name resolution and lock acquisition therefore leaves two
// same-key requests holding non-conflicting collection-name locks -- both miss,
// both register, both reach the WAL, and idempotencyIndex.Add silently keeps the
// first. Deciding under bm.mu retires that caller obligation instead of restating
// it in a comment.
//
// Returns the owning task and created=false on a hit, having registered nothing;
// the caller still holds its lock guards. Returns the newly registered task and
// created=true on a miss, and that task now owns the guards.
func (bm *broadcastTaskManager) getOrAddBroadcastTask(
	ctx context.Context,
	msg message.BroadcastMutableMessage,
	broadcastID uint64,
	guards *lockGuards,
) (task *broadcastTask, created bool) {
	// The scope comes from the message alone, so the hit path and the miss path
	// cannot drift apart. It touches no shared state, so it is derived outside the
	// lock.
	scope := idempotencyScopeOfMessage(msg)
	op := ddlrequest.Current(ctx)

	bm.mu.Lock()
	defer bm.mu.Unlock()

	if op != nil {
		if ownerID, ok := bm.idempotencyIndex.Get("ddl/" + op.Key); ok {
			return bm.tasks[ownerID], false
		}
	}
	if ownerID, ok := bm.idempotencyIndex.Get(scope); ok {
		if t, ok := bm.tasks[ownerID]; ok {
			return t, false
		}
		// tasks and idempotencyIndex are written together under this lock and
		// removeBroadcastTask drops the index entry first, so a scope whose owner
		// has no task is unreachable. Say so rather than trusting the entry, and
		// fall through to registration.
		bm.Logger().Warn(ctx, "idempotency index entry has no task, treating it as a miss",
			mlog.Uint64("ownerBroadcastID", ownerID))
	}
	// Constructed only once the broadcast is certain to be registered: construction
	// counts the task into the PENDING gauge, and the hit path above transitions no
	// state, so an earlier construction would leak that count for the lifetime of the
	// process. It builds no shared state, but it is cheap enough to hold bm.mu across
	// at DDL frequency.
	newIncomingTask := newBroadcastTaskFromBroadcastMessage(msg, bm.metrics, bm.ackScheduler)
	newIncomingTask.dataViews = bm.dataViews
	newIncomingTask.SetLogger(bm.Logger())
	newIncomingTask.WithResourceKeyLockGuards(guards)
	bm.pending.track(newIncomingTask)
	bm.tasks[broadcastID] = newIncomingTask
	newIncomingTask.schemaTasks = bm.schemaTasks
	bm.idempotencyIndex.Add(scope, broadcastID)
	if op != nil {
		newIncomingTask.bindDDL(op)
		bm.idempotencyIndex.Add(newIncomingTask.ddlScope(), broadcastID)
		op.Registered = true
	}
	return newIncomingTask, true
}

// getOrCreateBroadcastTask returns the task by the broadcastID
// return false if the task is tombstone.
// if the task is not found, it will create a new task.
func (bm *broadcastTaskManager) getOrCreateBroadcastTask(msg message.ImmutableMessage) (*broadcastTask, bool) {
	bm.mu.Lock()
	bh := msg.BroadcastHeader()
	t, ok := bm.tasks[bh.BroadcastID]
	if ok {
		bm.mu.Unlock()
		state := t.State()
		return t, state != streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE && state != streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE
	}
	if msg.ReplicateHeader() == nil {
		bm.mu.Unlock()
		bm.Logger().Warn(context.TODO(), "try to recover task from the wal from non-replicate message, ignore it")
		return nil, false
	}

	newBroadcastTask := newBroadcastTaskFromImmutableMessage(msg, bm.metrics, bm.ackScheduler)
	newBroadcastTask.dataViews = bm.dataViews
	newBroadcastTask.SetLogger(bm.Logger())
	bm.pending.track(newBroadcastTask)
	bm.tasks[bh.BroadcastID] = newBroadcastTask
	newBroadcastTask.schemaTasks = bm.schemaTasks
	bm.idempotencyIndex.Add(newBroadcastTask.IdempotencyScope(), bh.BroadcastID)
	bm.mu.Unlock()
	return newBroadcastTask, true
}

// getBroadcastTaskByID return the task by the broadcastID.
func (bm *broadcastTaskManager) getBroadcastTaskByID(broadcastID uint64) (*broadcastTask, bool) {
	bm.mu.Lock()
	defer bm.mu.Unlock()

	t, ok := bm.tasks[broadcastID]
	return t, ok
}

// removeBroadcastTask removes the broadcast tasks by the broadcastIDs.
func (bm *broadcastTaskManager) removeBroadcastTask(broadcastIDs ...uint64) {
	bm.mu.Lock()
	defer bm.mu.Unlock()

	for _, broadcastID := range broadcastIDs {
		if t, ok := bm.tasks[broadcastID]; ok {
			bm.idempotencyIndex.Remove(t.IdempotencyScope(), broadcastID)
			bm.idempotencyIndex.Remove(t.ddlScope(), broadcastID)
			if t.pending != nil {
				t.pending.remove(t.collectionID, broadcastID)
			}
		}
		delete(bm.tasks, broadcastID)
	}
}

// Include fully observed tasks so promotion waits for durable completion even when
// there is nothing to append. Never wait on the promotion doing the repair.
func (bm *broadcastTaskManager) getIncompleteBroadcastTasks() []*broadcastTask {
	var result []*broadcastTask
	for _, task := range bm.snapshotBroadcastTasks() {
		switch task.State() {
		case streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED:
			if !task.IsForcePromoteMessage() {
				result = append(result, task)
			}
		}
	}
	return result
}

// GetPendingSchemaFileResources returns collection ID -> file resource IDs
// for all non-tombstone schema broadcast tasks. Used during recovery to rebuild
// file resource refCnt for resources referenced by pending schema changes.
func (bm *broadcastTaskManager) GetPendingSchemaFileResources() map[int64][]int64 {
	result := make(map[int64][]int64)
	for _, task := range bm.snapshotBroadcastTasks() {
		typ := task.MessageTypeWithVersion()
		if typ != message.MessageTypeCreateCollectionV1 && typ != message.MessageTypeAlterCollectionV2 {
			continue
		}
		collectionID, ids, ok := task.PendingSchemaFileResourceSnapshot()
		if !ok {
			continue
		}
		appendPendingFileResourceIDs(result, collectionID, ids)
	}
	return result
}

// snapshotBroadcastTasks copies the task pointers while holding the manager
// lock. Task-local inspection must happen after the manager lock is released.
func (bm *broadcastTaskManager) snapshotBroadcastTasks() []*broadcastTask {
	bm.mu.Lock()
	defer bm.mu.Unlock()

	tasks := make([]*broadcastTask, 0, len(bm.tasks))
	for _, task := range bm.tasks {
		tasks = append(tasks, task)
	}
	return tasks
}

func appendPendingFileResourceIDs(result map[int64][]int64, collectionID int64, ids []int64) {
	if len(ids) == 0 {
		return
	}
	seen := make(map[int64]struct{}, len(result[collectionID])+len(ids))
	for _, id := range result[collectionID] {
		seen[id] = struct{}{}
	}
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		result[collectionID] = append(result[collectionID], id)
		seen[id] = struct{}{}
	}
}
