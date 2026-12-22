package replicates

import (
	"context"
	"sync"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
)

// ErrNotHandledByReplicateManager is a special error to indicate that the message should not be handled by the replicate manager.
var ErrNotHandledByReplicateManager = errors.New("not handled by replicate manager")

// ReplicateManagerRecoverParam is the parameter for recovering the replicate manager.
type ReplicateManagerRecoverParam struct {
	ChannelInfo            types.PChannelInfo
	CurrentClusterID       string
	InitialRecoverSnapshot *recovery.RecoverySnapshot     // the initial recover snapshot of the replicate manager.
	SalvageCheckpoints     []*utility.ReplicateCheckpoint // loaded from etcd, one per source cluster
	// OnPromote is called with the promotion message's TimeTick when the
	// cluster transitions from secondary to primary.
	OnPromote func(promotionTT uint64)
}

// RecoverReplicateManager recovers the replicate manager from the initial recover snapshot.
// It will recover the replicate manager from the initial recover snapshot.
// If the wal is on replicating mode, it will recover the replicate state.
func RecoverReplicateManager(param *ReplicateManagerRecoverParam) (ReplicatesManager, error) {
	replicateConfig := param.InitialRecoverSnapshot.PChannelControl.GetReplicateConfig()
	replicateConfigHelper, err := replicateutil.NewConfigHelper(param.CurrentClusterID, replicateConfig)
	if err != nil {
		return nil, newReplicateViolationErrorForConfig(replicateConfig, err)
	}
	salvageCheckpoints := make(map[string]*utility.ReplicateCheckpoint, len(param.SalvageCheckpoints))
	for _, cp := range param.SalvageCheckpoints {
		salvageCheckpoints[cp.ClusterID] = cp
	}
	rm := &replicatesManagerImpl{
		mu:                    sync.Mutex{},
		currentClusterID:      param.CurrentClusterID,
		pchannel:              param.ChannelInfo,
		replicateConfigHelper: replicateConfigHelper,
		salvageCheckpoints:    salvageCheckpoints,
		onPromote:             param.OnPromote,
	}
	if !rm.isPrimaryRole() {
		// if current cluster is not the primary role,
		// recover the secondary state for it.
		if rm.secondaryState, err = recoverSecondaryState(param); err != nil {
			return nil, err
		}
	}
	return rm, nil
}

// replicatesManagerImpl is the implementation of the replicates manager.
type replicatesManagerImpl struct {
	mu                    sync.Mutex
	pchannel              types.PChannelInfo
	currentClusterID      string
	replicateConfigHelper *replicateutil.ConfigHelper
	secondaryState        *secondaryState                         // if the current cluster is not the primary role, it will have secondaryState.
	salvageCheckpoints    map[string]*utility.ReplicateCheckpoint // captured on force promote, keyed by source clusterID
	onPromote             func(promotionTT uint64)
}

// beginAlterReplicateConfig runs under the exclusive PChannel WAL lock.
func (impl *replicatesManagerImpl) beginAlterReplicateConfig(ctx context.Context, msg message.MutableAlterReplicateConfigMessageV2) (ReplicateAcker, error) {
	header := msg.Header()
	if header.Ignore {
		mlog.Info(ctx, "AlterReplicateConfig message has ignore flag set, skipping replicate mode switch and txn rollback")
		return nil, ErrNotHandledByReplicateManager
	}
	newGraph, err := replicateutil.NewConfigHelper(impl.currentClusterID, header.ReplicateConfiguration)
	if err != nil {
		return nil, newReplicateViolationErrorForConfig(header.ReplicateConfiguration, err)
	}
	// Promotion drops the source checkpoint. The applied configuration survives
	// both the role change and WAL recovery, so it can recognize a replay.
	isReplicatedPromotion := msg.ReplicateHeader() != nil && newGraph.GetCurrentCluster().Role() == replicateutil.RolePrimary && newGraph.IsJoinReplication()
	impl.mu.Lock()
	if isReplicatedPromotion && proto.Equal(impl.replicateConfigHelper.GetReplicateConfiguration(), header.ReplicateConfiguration) {
		impl.mu.Unlock()
		return nil, status.NewIgnoreOperation("replicated switchover already applied")
	}
	return replicateAckerImpl(func(err error) {
		defer impl.mu.Unlock()
		if err == nil {
			wasSecondary := !impl.isPrimaryRole()
			impl.switchReplicateMode(newGraph, header.ForcePromote)
			if wasSecondary && impl.isPrimaryRole() && impl.onPromote != nil && msg.Properties().Exist("_tt") {
				impl.onPromote(msg.TimeTick())
			}
		}
	}), nil
}

func (impl *replicatesManagerImpl) switchReplicateMode(newGraph *replicateutil.ConfigHelper, forcePromote bool) {
	incomingCurrentClusterConfig := newGraph.GetCurrentCluster()
	switch incomingCurrentClusterConfig.Role() {
	case replicateutil.RolePrimary:
		// Capture salvage checkpoint before dropping secondary state on force promote.
		// Store keyed by source clusterID so multiple force promotes don't overwrite each other.
		if forcePromote && impl.secondaryState != nil {
			cp := impl.secondaryState.GetCheckpoint().Clone()
			impl.salvageCheckpoints[cp.ClusterID] = cp
		}
		// drop the replicating state if the current cluster is switched to primary.
		impl.secondaryState = nil
	case replicateutil.RoleSecondary:
		if impl.isPrimaryRole() || impl.secondaryState.SourceClusterID() != incomingCurrentClusterConfig.SourceCluster().GetClusterId() {
			// Only update the replicating state when the current cluster switch from primary to secondary,
			// or the source cluster is changed.
			impl.secondaryState = newSecondaryState(
				incomingCurrentClusterConfig.SourceCluster().GetClusterId(),
				incomingCurrentClusterConfig.MustGetSourceChannel(impl.pchannel.Name),
			)
		}
	}
	// A non-ignored topology change is a PChannel transaction boundary.
	// The outer WAL lock excludes transaction appends until sessions are aborted.
	if impl.secondaryState != nil {
		impl.secondaryState.clear()
	}
	impl.replicateConfigHelper = newGraph
}

func (impl *replicatesManagerImpl) BeginReplicateMessage(ctx context.Context, msg message.MutableMessage) (g ReplicateAcker, err error) {
	if msg.MessageType() == message.MessageTypeAlterReplicateConfig {
		return impl.beginAlterReplicateConfig(ctx, message.MustAsMutableAlterReplicateConfigMessageV2(msg))
	}
	rh := msg.ReplicateHeader()
	// some message type like timetick, create segment, flush are generated by wal itself.
	// it should never be handled by the replicates manager.
	if msg.MessageType().IsSelfControlled() {
		if rh != nil {
			return nil, status.NewIgnoreOperation("wal self-controlled message cannot be replicated")
		}
		return nil, ErrNotHandledByReplicateManager
	}
	if msg.IsUnreplicable() {
		if rh != nil {
			return nil, status.NewIgnoreOperation("wal unreplicable message cannot be replicated")
		}
		if msg.MessageType().IsExclusiveRequired() {
			// The outer WAL lock excludes appends in the affected scope until
			// both the prefix and sessions are cleared. Only lock shared replication
			// state during cleanup, so other VChannels can append concurrently.
			return replicateAckerImpl(func(err error) {
				if err != nil {
					return
				}
				impl.mu.Lock()
				defer impl.mu.Unlock()
				if impl.secondaryState != nil {
					helper := impl.secondaryState.replicateTxnHelper
					if msg.IsPChannelLevel() || msg.VChannel() == "" || msg.VChannel() == impl.pchannel.Name || msg.VChannel() == helper.vchannel {
						helper.clear()
					}
				}
			}), nil
		}
		return nil, ErrNotHandledByReplicateManager
	}

	impl.mu.Lock()
	defer func() {
		if err != nil {
			impl.mu.Unlock()
		}
	}()

	switch impl.getRole() {
	case replicateutil.RolePrimary:
		if rh != nil {
			return nil, status.NewReplicateViolation("replicate message cannot be received in primary role")
		}
		return nil, ErrNotHandledByReplicateManager
	case replicateutil.RoleSecondary:
		if rh == nil {
			return nil, status.NewReplicateViolation("non-replicate message cannot be received in secondary role")
		}
		return impl.beginReplicateMessage(ctx, msg)
	default:
		panic("unreachable: invalid role")
	}
}

// GetReplicateCheckpoint gets the replicate checkpoint.
func (impl *replicatesManagerImpl) GetReplicateCheckpoint() (*utility.ReplicateCheckpoint, error) {
	impl.mu.Lock()
	defer impl.mu.Unlock()

	if impl.isPrimaryRole() {
		return nil, status.NewReplicateViolation("wal is not a secondary cluster in replicating topology")
	}
	return impl.secondaryState.GetCheckpoint(), nil
}

// GetSalvageCheckpoint returns all salvage checkpoints captured during force promote.
func (impl *replicatesManagerImpl) GetSalvageCheckpoint() []*utility.ReplicateCheckpoint {
	impl.mu.Lock()
	defer impl.mu.Unlock()
	if len(impl.salvageCheckpoints) == 0 {
		return nil
	}
	result := make([]*utility.ReplicateCheckpoint, 0, len(impl.salvageCheckpoints))
	for _, cp := range impl.salvageCheckpoints {
		result = append(result, cp)
	}
	return result
}

// beginReplicateMessage begins the replicate message operation.
func (impl *replicatesManagerImpl) beginReplicateMessage(ctx context.Context, msg message.MutableMessage) (ReplicateAcker, error) {
	rh := msg.ReplicateHeader()
	if rh.ClusterID != impl.secondaryState.SourceClusterID() {
		return nil, status.NewReplicateViolation("cluster id mismatch, current: %s, expected: %s", rh.ClusterID, impl.secondaryState.SourceClusterID())
	}

	// If the incoming message's time tick is covered by the checkpoint, it means
	// that the message has been written to the wal, so it can be ignored.
	// Txn messages in the current in-flight txn share the same time tick, so keep
	// the equality case for txnHelper to deduplicate by message id.
	isTxnBody := msg.TxnContext() != nil && msg.MessageType() != message.MessageTypeBeginTxn
	if isTxnBody {
		currentTxn := impl.secondaryState.CurrentTxn()
		isTxnBody = currentTxn != nil && currentTxn.TxnID == msg.TxnContext().TxnID
	}
	checkpoint := impl.secondaryState.GetCheckpoint()
	if (isTxnBody && rh.TimeTick < checkpoint.TimeTick) || (!isTxnBody && rh.TimeTick <= checkpoint.TimeTick) {
		return nil, status.NewIgnoreOperation("message is too old, message_id: %s, time_tick: %d, txn: %t, current time tick: %d",
			rh.MessageID, rh.TimeTick, isTxnBody, checkpoint.TimeTick)
	}

	if msg.TxnContext() != nil {
		return impl.startReplicateTxnMessage(ctx, msg, rh)
	}
	return impl.startReplicateNonTxnMessage(ctx, msg, rh)
}

// startReplicateTxnMessage starts the replicate txn message operation.
func (impl *replicatesManagerImpl) startReplicateTxnMessage(_ context.Context, msg message.MutableMessage, rh *message.ReplicateHeader) (ReplicateAcker, error) {
	txn := msg.TxnContext()
	switch msg.MessageType() {
	case message.MessageTypeBeginTxn:
		if err := impl.secondaryState.StartBegin(txn); err != nil {
			return nil, err
		}
		return replicateAckerImpl(func(err error) {
			if err == nil {
				impl.secondaryState.BeginDone(txn, msg.VChannel())
			}
			impl.mu.Unlock()
		}), nil
	case message.MessageTypeCommitTxn:
		if err := impl.secondaryState.StartCommit(txn, message.MustAsMutableCommitTxnMessageV2(msg).Header().BodyCnt); err != nil {
			return nil, err
		}
		// only update the checkpoint when the txn is committed.
		return replicateAckerImpl(func(err error) {
			if err == nil {
				impl.secondaryState.CommitDone()
				impl.secondaryState.PushForwardCheckpoint(rh.TimeTick, rh.LastConfirmedMessageID)
			}
			impl.mu.Unlock()
		}), nil
	case message.MessageTypeRollbackTxn:
		panic("unreachable: rollback txn message should never be replicated when wal is on replicating mode")
	default:
		if err := impl.secondaryState.AddNewMessage(txn, rh); err != nil {
			return nil, err
		}
		return replicateAckerImpl(func(err error) {
			if err == nil {
				impl.secondaryState.AddNewMessageDone(rh)
			}
			impl.mu.Unlock()
		}), nil
	}
}

// startReplicateNonTxnMessage starts the replicate non-txn message operation.
func (impl *replicatesManagerImpl) startReplicateNonTxnMessage(_ context.Context, _ message.MutableMessage, rh *message.ReplicateHeader) (ReplicateAcker, error) {
	if impl.secondaryState.CurrentTxn() != nil {
		return nil, status.NewReplicateViolation(
			"txn is in progress, so the incoming message must be txn message, current txn: %d",
			impl.secondaryState.CurrentTxn().TxnID,
		)
	}
	return replicateAckerImpl(func(err error) {
		if err == nil {
			impl.secondaryState.PushForwardCheckpoint(rh.TimeTick, rh.LastConfirmedMessageID)
		}
		impl.mu.Unlock()
	}), nil
}

// Role returns the role of the current cluster in the replicate topology.
func (impl *replicatesManagerImpl) Role() replicateutil.Role {
	impl.mu.Lock()
	defer impl.mu.Unlock()

	return impl.getRole()
}

// getRole returns the role of the current cluster in the replicate topology.
func (impl *replicatesManagerImpl) getRole() replicateutil.Role {
	if impl.replicateConfigHelper == nil {
		return replicateutil.RolePrimary
	}
	return impl.replicateConfigHelper.MustGetCluster(impl.currentClusterID).Role()
}

// isPrimaryRole checks if the current cluster is the primary role.
func (impl *replicatesManagerImpl) isPrimaryRole() bool {
	return impl.getRole() == replicateutil.RolePrimary
}

// newReplicateViolationErrorForConfig creates a new replicate violation error for the given configuration and error.
func newReplicateViolationErrorForConfig(cfg *commonpb.ReplicateConfiguration, err error) error {
	bytes, _ := protojson.Marshal(cfg)
	return status.NewReplicateViolation("when greating replciate graph, %s, %s", string(bytes), err.Error())
}
