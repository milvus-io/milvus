package partialupdate

import (
	"context"
	"slices"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility/primarykey"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const interceptorName = "partialupdate"

var _ interceptors.InterceptorBuilder = (*interceptorBuilder)(nil)

type interceptorBuilder struct {
	versionIndexBudget *versionByteBudget
}

type primaryKeyDescriptorGetter interface {
	GetPrimaryKeyDescriptor(collectionID int64, schemaVersion int32) (shards.PrimaryKeyDescriptor, error)
}

// NewInterceptorBuilder creates one per-WAL partial-update write tracker.
func NewInterceptorBuilder() interceptors.InterceptorBuilder {
	maxBytes := paramtable.Get().StreamingCfg.PartialUpdateVersionIndexMaxBytes.GetAsSize()
	labels := prometheus.Labels{metrics.NodeIDLabelName: paramtable.GetStringNodeID()}
	used := metrics.StreamingNodePartialUpdateVersionIndexBytes.With(labels)
	limit := metrics.StreamingNodePartialUpdateVersionIndexMaxBytes.With(labels)
	missed := metrics.StreamingNodePartialUpdateVersionIndexMissedWrites.With(labels)
	limit.Set(float64(maxBytes))
	return &interceptorBuilder{
		versionIndexBudget: newVersionByteBudgetWithMetrics(maxBytes, used, missed),
	}
}

func (b *interceptorBuilder) Build(param *interceptors.InterceptorBuildParam) interceptors.Interceptor {
	state := newPartialUpdateStateWithBudget(defaultVersionIndexTTL, b.versionIndexBudget)
	state.channel = param.ChannelInfo
	if param.LastTimeTickMessage != nil {
		state.historyStartTs = param.LastTimeTickMessage.TimeTick()
	}
	pkDescriptorGetter, _ := param.ShardManager.(primaryKeyDescriptorGetter)
	interceptor := &appendInterceptor{
		enableCAS:          paramtable.Get().StreamingCfg.PartialUpdateEnableCAS.GetAsBool(),
		state:              state,
		pkDescriptorGetter: pkDescriptorGetter,
	}
	if !interceptor.enableCAS {
		// Skip write-set recovery and row locks. UPDATE body validation still runs.
		return interceptor
	}
	interceptor.recoverTransactions(param)
	// Builders share this per-WAL parameter. The lock interceptor reads the
	// hook at append time, after every builder has completed.
	param.RowLock = interceptor
	return interceptor
}

type appendInterceptor struct {
	enableCAS          bool
	state              *partialUpdateState
	pkDescriptorGetter primaryKeyDescriptorGetter
}

func (i *appendInterceptor) Name() string {
	return interceptorName
}

func (i *appendInterceptor) DoAppend(
	ctx context.Context,
	msg message.MutableMessage,
	appendOp interceptors.Append,
) (message.MessageID, error) {
	if !i.enableCAS {
		// With CAS enabled, write-set extraction already validates the same body.
		if msg.MessageType() == message.MessageTypeUpdate {
			if _, err := extractUpdatePKs(ctx, msg); err != nil {
				return nil, err
			}
		}
		return appendOp(ctx, msg)
	}
	switch msg.MessageType() {
	case message.MessageTypeSwitchShardSplit:
		id, err := appendOp(ctx, msg)
		if err == nil && slices.Contains(message.MustAsMutableSwitchShardSplitMessageV2(msg).Header().GetTargetVchannels(), msg.VChannel()) {
			i.state.targetHistoryStart.Update(msg.VChannel(), msg.TimeTick())
		}
		return id, err
	case message.MessageTypeCommitTxn:
		return i.appendCommit(ctx, msg, appendOp)
	case message.MessageTypeRollbackTxn:
		return i.appendRollback(ctx, msg, appendOp)
	default:
		return i.appendWrite(ctx, msg, appendOp)
	}
}

func (i *appendInterceptor) appendCommit(
	ctx context.Context,
	msg message.MutableMessage,
	appendOp interceptors.Append,
) (message.MessageID, error) {
	txnContext := msg.TxnContext()
	if txnContext == nil {
		return nil, status.NewUnrecoverableError("partial update commit transaction context is missing")
	}
	defer i.state.deleteTxn(txnContext.TxnID)

	txnState, err := i.state.validateCommit(msg, txnContext.TxnID)
	if err != nil {
		return nil, txn.MarkCommitAdmissionRejected(err)
	}
	msgID, err := appendOp(ctx, msg)
	if err != nil {
		return msgID, err
	}
	i.state.publishCommit(msg, txnState)
	return msgID, nil
}

func (i *appendInterceptor) appendRollback(
	ctx context.Context,
	msg message.MutableMessage,
	appendOp interceptors.Append,
) (message.MessageID, error) {
	if txnContext := msg.TxnContext(); txnContext != nil {
		defer i.state.deleteTxn(txnContext.TxnID)
	}
	return appendOp(ctx, msg)
}

func (i *appendInterceptor) appendWrite(
	ctx context.Context,
	msg message.MutableMessage,
	appendOp interceptors.Append,
) (message.MessageID, error) {
	markedCAS := message.HasPartialUpdateCAS(msg)
	if markedCAS && msg.TxnContext() == nil {
		return i.appendCASAutocommit(ctx, msg, appendOp)
	}

	var pks primarykey.Keys
	var metaEncoded string
	var casScope casInsertScope
	var fenceCollectionID int64
	var droppedCollectionID int64
	var err error
	if markedCAS {
		pks, casScope, metaEncoded, err = extractPKsFromCASInsertWithContext(ctx, msg, i.pkDescriptorGetter)
		if err != nil {
			return nil, err
		}
		meta, err := message.DecodePartialUpdateCASMetadata(metaEncoded)
		if err != nil {
			return nil, status.NewUnrecoverableError("partial update CAS proof is malformed: %v", err)
		}
		if err := i.state.recordTxnCAS(msg.TxnContext().TxnID, meta, casScope); err != nil {
			return nil, err
		}
	} else {
		set, cached := ctx.Value(ordinaryWriteSetContextKey{}).(ordinaryWriteSet)
		if !cached {
			set, err = i.extractOrdinaryWriteSet(ctx, msg)
			if err != nil {
				return nil, err
			}
		}
		pks = set.pks
		fenceCollectionID = set.fenceCollectionID
		droppedCollectionID = set.droppedCollectionID
	}

	if msg.TxnContext() != nil {
		session := txn.GetTxnSessionFromContext(ctx)
		if msg.MessageType() == message.MessageTypeBeginTxn {
			i.state.prepareTxnBegin(session)
		}
		i.state.registerTxnCleanup(session, msg.TimeTick())
	}

	msgID, err := appendOp(ctx, msg)
	if err != nil {
		return msgID, err
	}

	if msg.TxnContext() != nil {
		// Transaction write bodies are Insert, Update and Delete, whose PKs are exact.
		// Collection fences and drops come from exclusive DDL, which is not
		// transactional and fails every transaction on its vchannel.
		txnID := msg.TxnContext().TxnID
		if msg.MessageType() == message.MessageTypeBeginTxn {
			i.state.recordTxnBegin(txnID)
		}
		i.state.recordTxnWritesTyped(txnID, pks)
		return msgID, nil
	}

	if pks.Len() > 0 {
		i.state.pkVersions.UpdateAllTyped(msg.VChannel(), pks, msg.TimeTick())
	} else {
		i.state.pkVersions.Advance(msg.TimeTick())
	}
	if fenceCollectionID != 0 {
		i.state.fences.Update(msg.VChannel(), fenceCollectionID, msg.TimeTick())
	}
	if droppedCollectionID != 0 {
		i.state.removeDroppedVChannel(msg.VChannel(), droppedCollectionID)
	}
	return msgID, nil
}

// casWrite is owned by one inner append attempt. Redo releases its row locks
// and extracts a fresh write set before allocating another TimeTick.
type casWrite struct {
	pks   primarykey.Keys
	scope casInsertScope
	proof *messagespb.PartialUpdateCAS
}

// casWriteAttempt is owned by one inner append attempt. Redo releases its row
// locks and extracts a fresh write set before allocating another TimeTick.
type casWriteAttempt struct {
	write     casWrite
	validated bool
}

type casWriteContextKey struct{}

func (i *appendInterceptor) extractCASAutocommit(ctx context.Context, msg message.MutableMessage) (casWrite, error) {
	if msg.MessageType() != message.MessageTypeUpsert {
		return casWrite{}, status.NewUnrecoverableError("partial update CAS requires a transaction unless carried by Upsert")
	}
	return extractCASUpsert(ctx, msg, i.pkDescriptorGetter)
}

func extractCASUpsert(ctx context.Context, msg message.BasicMessage, descriptorGetter primaryKeyDescriptorGetter) (casWrite, error) {
	header, err := message.ReadInsertOrUpsertHeader(msg)
	if err != nil {
		return casWrite{}, status.RowWriteDecodeError(ctx, err)
	}
	if header.SchemaVersion == nil {
		return casWrite{}, status.NewUnrecoverableError("partial update CAS upsert schema version is missing")
	}
	body, err := message.ReadInsertOrUpsertProjection(ctx, msg)
	if err != nil {
		return casWrite{}, status.RowWriteDecodeError(ctx, err)
	}
	pks, err := extractPKsFromInsertOrUpsertProjection(header, body, descriptorGetter)
	if err != nil {
		return casWrite{}, err
	}
	proof := body.GetPartialUpdateCas()
	if proof == nil {
		return casWrite{}, status.NewUnrecoverableError("partial update CAS proof is missing")
	}
	if err := message.ValidatePartialUpdateCAS(proof); err != nil {
		return casWrite{}, errors.Join(status.NewUnrecoverableError("partial update CAS proof is malformed"), err)
	}
	return casWrite{
		pks:   pks,
		scope: casInsertScope{collectionID: header.GetCollectionId(), schemaVersion: header.GetSchemaVersion()},
		proof: proof,
	}, nil
}

func (i *appendInterceptor) appendCASAutocommit(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	attempt, cached := ctx.Value(casWriteContextKey{}).(*casWriteAttempt)
	var write casWrite
	if cached {
		write = attempt.write
	} else {
		// Replicated messages bypass local row-lock admission. The primary has
		// already decided their effects, but they still publish local versions.
		var err error
		write, err = i.extractCASAutocommit(ctx, msg)
		if err != nil {
			return nil, err
		}
	}
	if msg.ReplicateHeader() == nil && (!cached || !attempt.validated) {
		if err := i.state.validateLocalCAS(msg, write.scope.collectionID, write.pks, write.proof); err != nil {
			return nil, err
		}
	}
	msgID, err := appendOp(ctx, msg)
	if err != nil {
		return msgID, err
	}
	i.state.pkVersions.UpdateAllTyped(msg.VChannel(), write.pks, msg.TimeTick())
	return msgID, nil
}

func (i *appendInterceptor) Close() {
	i.state.pkVersions.Close()
}
