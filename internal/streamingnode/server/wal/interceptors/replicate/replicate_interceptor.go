package replicate

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/replicate/replicates"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/pkg/v2/log"
	"github.com/milvus-io/milvus/pkg/v2/streaming/util/message"
)

const interceptorName = "replicate"

type replicateInterceptor struct {
	replicateManager replicates.ReplicatesManager
	txnManager       *txn.TxnManager
}

func (impl *replicateInterceptor) Name() string {
	return interceptorName
}

func (impl *replicateInterceptor) DoAppend(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (msgID message.MessageID, err error) {
	// Begin to replicate the message.
	acker, err := impl.replicateManager.BeginReplicateMessage(ctx, msg)
	if errors.Is(err, replicates.ErrNotHandledByReplicateManager) {
		// the message is not handled by replicate manager, write it into wal directly.
		return appendOp(ctx, msg)
	}
	if err != nil {
		return nil, err
	}

	defer func() {
		acker.Ack(err)
		if err != nil || msg.MessageType() != message.MessageTypeAlterReplicateConfig {
			return
		}
		// Keep 2.6 force-promote rollback after the configuration is persisted.
		header := message.MustAsMutableAlterReplicateConfigMessageV2(msg).Header()
		if header.ForcePromote && impl.txnManager != nil {
			impl.txnManager.RollbackAllInFlightTransactions()
			log.Ctx(ctx).Info("Force promote replicate config and roll back all in-flight transactions successfully")
		}
	}()
	return appendOp(ctx, msg)
}

func (impl *replicateInterceptor) Close() {
}
