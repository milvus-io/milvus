package broadcaster

import (
	"context"
	"maps"
	"strings"

	"github.com/milvus-io/milvus/internal/util/ddlrequest"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Reserved only on the catalog copy. IntoMessageProto shares the mutable
// message's property map, so detach it before attaching the binding.
const ddlProperty = "_ddl_request_v1"

func (b *broadcastTask) bindDDL(op *ddlrequest.Operation) {
	b.ddlBinding = op.Binding()
	msg := b.task.Message
	msg.Properties = maps.Clone(msg.Properties)
	msg.Properties[ddlProperty] = b.ddlBinding
}

func (b *broadcastTask) ddlScope() string {
	if b.ddlBinding == "" {
		return ""
	}
	key, _, _ := strings.Cut(b.ddlBinding, ":")
	return "ddl/" + key
}

// LookupDDL runs before validation and resource allocation. The index lookup
// is the only part protected by mu. In particular ACK and GC can run while
// a duplicate waits for the original callback and durable tombstone.
func LookupDDL(ctx context.Context, bc Broadcaster, op *ddlrequest.Operation) (*types.BroadcastAppendResult, error) {
	bm, ok := bc.(*broadcastTaskManager)
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("broadcaster cannot recover DDL requests")
	}
	if !bm.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, broadcastShutdownError(ctx)
	}
	defer bm.lifetime.Done()
	if bm.admission.Err() != nil {
		return nil, broadcastShutdownError(ctx)
	}
	bm.mu.Lock()
	id, found := bm.idempotencyIndex.Get("ddl/" + op.Key)
	task := bm.tasks[id]
	bm.mu.Unlock()
	if !found {
		return nil, nil
	}
	if task == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing DDL broadcast task")
	}
	identity, prepared, err := ddlrequest.ParseBinding(task.ddlBinding)
	if err != nil {
		return nil, err
	}
	if identity != op.Identity {
		return nil, ddlrequest.Conflict()
	}
	if !task.BroadcastMessage().IsUnreplicable() {
		check, cancel := contextutil.MergeContext(ctx, bm.admission)
		err := bm.checkClusterRole(check)
		cancel()
		if bm.admission.Err() != nil || ctx.Err() != nil {
			return nil, broadcastShutdownError(ctx)
		}
		if err != nil {
			return nil, err
		}
	}
	op.Registered = true
	op.Prepared = prepared
	result, err := task.BlockUntilDone(ctx, bm.ctx.Done())
	if err != nil {
		return nil, err
	}
	result.Duplicated = task.BroadcastMessage()
	return result, nil
}
