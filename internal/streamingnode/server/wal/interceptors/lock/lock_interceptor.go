package lock

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
)

type lockAppendInterceptor struct {
	channel        types.PChannelInfo
	glock          sync.RWMutex // glock is a wal level lock, it will acquire a highest level lock for wal.
	vchannelLocker *lock.KeyLock[string]
	txnManager     *txn.TxnManager
	// Builders run in chain order; a later builder can install the row-lock hook.
	buildParam *interceptors.InterceptorBuildParam
}

func (r *lockAppendInterceptor) DoAppend(ctx context.Context, msg message.MutableMessage, append interceptors.Append) (msgID message.MessageID, err error) {
	if msg.MessageType() == message.MessageTypeAlterWAL && r.buildParam != nil {
		r.buildParam.TimeTickSyncMu.Lock()
		defer r.buildParam.TimeTickSyncMu.Unlock()
	}
	unlock := r.acquireLockGuard(msg)
	defer unlock()

	// Shard-split write admission runs under the VChannel lock before PKIndexGuard,
	// RowLock, and TimeTick allocation. Replicated messages and native appends on a
	// CDC secondary reach the replicate interceptor first so role violations still
	// report NOT_PRIMARY.
	if admit := r.splitAdmission(); admit != nil && msg.ReplicateHeader() == nil && !r.isSecondaryReplicateRole() {
		if err = admit(msg); err != nil {
			return nil, err
		}
	}

	// Primary-key-index admission runs under the shard lifecycle lock and before
	// RowLock and TimeTick, so same-PK writers are serialized FIFO before
	// timestamp allocation and a WaitRequiredError exits before RowLock is touched.
	if pkGuard := r.pkIndexGuard(); pkGuard != nil && msg.ReplicateHeader() == nil {
		var releasePK func(error)
		if ctx, releasePK, err = pkGuard.Acquire(ctx, msg); err != nil {
			return nil, err
		}
		defer func() { releasePK(err) }()
	}

	// Row locks are taken under the shard lifecycle lock and before TimeTick
	// allocates the write timestamp, so a later lock holder always receives a
	// later timestamp. They are released after the downstream append returns,
	// which is after transaction completion, acknowledgement and MVCC update.
	// Replicated messages are already serialized by the replicate interceptor
	// and must reach it before any partial-update admission check.
	if rowLock := r.rowLock(); rowLock != nil && msg.ReplicateHeader() == nil {
		var release func()
		if ctx, release, err = rowLock.Acquire(ctx, msg); err != nil {
			return nil, err
		}
		defer release()
	}

	msgID, err = append(ctx, msg)
	if err != nil || !msg.MessageType().IsExclusiveRequired() {
		return msgID, err
	}
	if msg.MessageType() == message.MessageTypeAlterReplicateConfig &&
		message.MustAsMutableAlterReplicateConfigMessageV2(msg).Header().Ignore {
		return msgID, nil
	}

	// Only a durable exclusive operation ends transactions, while still holding
	// the WAL lock. Failed, deduplicated and explicitly ignored operations do not.
	vchannel := msg.VChannel()
	if vchannel == "" || vchannel == r.channel.Name || msg.IsPChannelLevel() {
		r.txnManager.FailTxnAtVChannel("", msg.TimeTick())
	} else if !funcutil.IsControlChannel(vchannel) {
		r.txnManager.FailTxnAtVChannel(vchannel, msg.TimeTick())
	}
	return msgID, nil
}

func (r *lockAppendInterceptor) splitAdmission() func(message.MutableMessage) error {
	if r.buildParam == nil {
		return nil
	}
	return r.buildParam.SplitAdmission
}

func (r *lockAppendInterceptor) isSecondaryReplicateRole() bool {
	return r.buildParam != nil && r.buildParam.ReplicateManager != nil &&
		r.buildParam.ReplicateManager.Role() == replicateutil.RoleSecondary
}

func (r *lockAppendInterceptor) pkIndexGuard() interceptors.WriteGuard {
	if r.buildParam == nil {
		return nil
	}
	return r.buildParam.PKIndexGuard
}

func (r *lockAppendInterceptor) rowLock() interceptors.MessageRowLock {
	if r.buildParam == nil {
		return nil
	}
	return r.buildParam.RowLock
}

// acquireLockGuard acquires the required WAL locks and returns only their unlock function.
func (r *lockAppendInterceptor) acquireLockGuard(msg message.MutableMessage) func() {
	vchannel := msg.VChannel()
	if msg.MessageType().IsExclusiveRequired() {
		if vchannel == "" || vchannel == r.channel.Name || msg.IsPChannelLevel() {
			r.glock.Lock()
			return r.glock.Unlock
		} else if !funcutil.IsControlChannel(vchannel) {
			r.glock.RLock()
			r.vchannelLocker.Lock(vchannel)
			return func() {
				r.vchannelLocker.Unlock(vchannel)
				r.glock.RUnlock()
			}
		}
		// Collection-scoped DDL is exclusive on its data VChannels. Its
		// control-channel copy uses the shared path below so DDL with
		// non-conflicting resource keys can append concurrently. Conflicting
		// DDL is serialized by the broadcaster resource-key lock. PChannel-level
		// messages already acquire the global write lock above.
	}
	// DML, including CAS commits, keeps the shard lifecycle stable with a
	// shared lock. Row-level exclusion is taken by PK in DoAppend.
	r.glock.RLock()
	r.vchannelLocker.RLock(vchannel)
	return func() {
		r.vchannelLocker.RUnlock(vchannel)
		r.glock.RUnlock()
	}
}

// Close the interceptor release all the resources.
func (r *lockAppendInterceptor) Close() {}
