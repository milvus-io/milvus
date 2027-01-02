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

package pkindex

import (
	"context"
	"fmt"
	"slices"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility/primarykey"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// ObserveMessage applies one message the WAL recovery delivered to the index:
// a complete transaction, an autocommit write, a DDL or a TimeTick, in time
// tick order. The recovery delivers the messages from the global checkpoint
// to the recovery barrier and then the live messages through the same call,
// so the replay and the live path are one. An error before Run is kept and
// Run returns it; an error after Run stops the observe, see fail. After an
// error or Close it does nothing.
//
// It returns the work of the message that waits, nil when there is none: the
// close of the index of a dropped collection. The caller runs it after it
// releases the lock of the recovery storage, before it observes the next
// message.
func (r *Recovery) ObserveMessage(ctx context.Context, msg message.ImmutableMessage) (after func(context.Context)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.stopped || r.err != nil {
		return nil
	}
	after, err := r.observe(ctx, msg)
	if err != nil {
		r.fail(ctx, msg, err)
		return nil
	}
	return after
}

// ObserveVolatileTimeTick advances observedTT (waking WaitObserved) and
// forwards a non-persisted TimeTick to the Decider of every vchannel so writes
// waiting on WaitUntil or write-path barriers can proceed, without moving
// lastObserved or evaluating handover triggers.
func (r *Recovery) ObserveVolatileTimeTick(tt uint64) {
	r.mu.Lock()
	if r.closed || r.stopped || r.err != nil {
		r.mu.Unlock()
		return
	}
	r.advanceLivePrewarmsLocked(r.m.ctx, tt)
	r.mu.Unlock()
	r.m.observeVolatileTimeTick(tt)
}

// fail handles an error of the observe of msg. Before Run the WAL open is
// still running and the error fails it. After Run, if the WAL or observe
// context is already closing (ctx canceled, Recovery closed, or
// PChannelIndexManager closed), the recovery stops without calling OnFatal: it
// applies nothing more and does not move the observed time tick, so no later
// handover covers a write it skipped. Every other error — including a
// cancellation, deadline, or closed error returned by a downstream dependency
// while the WAL is still active — is fatal for this WAL: the index missed a
// write it cannot get back, so the WAL becomes unavailable and reopens from the
// manifest and the WAL. A corruption error also marks the vchannel for a cold
// start, see wipe.
func (r *Recovery) fail(ctx context.Context, msg message.ImmutableMessage, err error) {
	class := errorClass(err)
	if errors.Is(err, pkroot.ErrCorrupted) {
		r.wipe[msg.VChannel()] = struct{}{}
	}
	wrapped := errors.Wrapf(err, "apply %s of vchannel %s to the primary key index", msg.MessageType(), msg.VChannel())
	if !r.finished {
		r.err = wrapped
		r.logger.Error(ctx, "primary key index observe failed, the WAL open fails", mlog.FieldVChannel(msg.VChannel()), mlog.FieldMessage(msg), mlog.String("class", class), mlog.Err(err))
		return
	}
	r.stopped = true
	if ctx.Err() != nil || r.closed || r.m.ctx.Err() != nil {
		r.logger.Info(ctx, "primary key index observe stopped, the WAL is closing", mlog.FieldVChannel(msg.VChannel()), mlog.String("class", class), mlog.Err(err))
		return
	}
	r.logger.Error(ctx, "primary key index observe failed, the WAL becomes unavailable", mlog.FieldVChannel(msg.VChannel()), mlog.FieldMessage(msg), mlog.String("class", class), mlog.Err(err))
	metrics.StreamingNodePKIndexFatalTotal.WithLabelValues(paramtable.GetStringNodeID(), class).Inc()
	r.onFatal(wrapped)
}

// observe dispatches one message by its type. A message of the control
// channel is not indexed. A replicated message is applied like any other:
// the index of a secondary cluster follows its WAL. A CreateCollection of a
// vchannel that Recover opened from the catalog does nothing. A failed
// DropCollection is logged and does not fail the open.
//
// The engine write of a message happens here, before the TimeTick after the
// message moves the observed time tick of the pchannel. A handover reads
// that tick before it rotates, so every write it covers is in the engine.
func (r *Recovery) observe(ctx context.Context, msg message.ImmutableMessage) (func(context.Context), error) {
	if msg.TimeTick() > r.lastLiveMsgTT {
		r.lastLiveMsgTT = msg.TimeTick()
	}
	switch msg.MessageType() {
	case message.MessageTypeTimeTick, message.MessageTypeMVCCBarrier, message.MessageTypeRecoveryBarrier:
		// Every write before the tick is in the engine by now, on this
		// goroutine. The index passes the tick to the Decider of every
		// vchannel and evaluates its handover triggers with the tail.
		r.m.ObserveTimeTick(msg.TimeTick(), r.tail())
		r.advanceLivePrewarmsLocked(ctx, msg.TimeTick())
		return nil, nil
	case message.MessageTypeManualFlush:
		// A flush of a collection is broadcast to every vchannel of the
		// collection, so the message names the vchannel it flushes. The
		// handover of the vchannel covers the flush, see RequestFlush.
		r.m.RequestFlush(msg.VChannel(), msg.TimeTick())
		return nil, nil
	case message.MessageTypeFlushAll:
		// A flush of the cluster is broadcast to the control channel of every
		// pchannel, so it flushes every vchannel of this pchannel.
		r.m.RequestFlushAll(msg.TimeTick())
		return nil, nil
	case message.MessageTypeAlterWAL:
		// AlterWAL acts as a pchannel-wide flush; linked WAL switches also
		// serve as a TimeTick confirmation barrier.
		r.m.RequestFlushAll(msg.TimeTick())
		if message.IsWALSwitch(msg) {
			r.m.ObserveTimeTick(msg.TimeTick(), r.tail())
			r.advanceLivePrewarmsLocked(ctx, msg.TimeTick())
		}
		return nil, nil
	case message.MessageTypeCreateIndex:
		if funcutil.IsControlChannel(msg.VChannel()) {
			return nil, nil
		}
		header := message.MustAsImmutableCreateIndexMessageV2(msg).Header()
		if header.GetIndexType() != common.KVIndexType {
			return nil, nil
		}
		return r.observeCreateIndex(ctx, msg.VChannel(), header, msg.TimeTick())
	case message.MessageTypePreparePKIndexBackfill:
		if funcutil.IsControlChannel(msg.VChannel()) {
			return nil, nil
		}
		header := message.MustAsImmutablePreparePKIndexBackfillMessageV2(msg).Header()
		state, ok := r.m.VChannelState(msg.VChannel())
		if ok && state.PKIndex != nil &&
			state.PKIndex.GetIndexId() == header.GetIndexId() &&
			state.PKIndex.GetState() == streamingpb.PKIndexVChannelState_PK_INDEX_VCHANNEL_STATE_BACKFILLING &&
			state.PKIndex.GetCheckpointTimeTick() == msg.TimeTick() {
			r.m.SetBackfillPin(msg.VChannel(), BackfillPin{
				CollectionID:     header.GetCollectionId(),
				IndexID:          header.GetIndexId(),
				CutTimeTick:      msg.TimeTick(),
				CutMessageID:     msg.LastConfirmedMessageID(),
				ActivateTimeTick: state.PKIndex.GetActivateTimeTick(),
			})
		}
		return nil, nil
	case message.MessageTypeActivatePKIndex:
		if funcutil.IsControlChannel(msg.VChannel()) {
			return nil, nil
		}
		header := message.MustAsImmutableActivatePKIndexMessageV2(msg).Header()
		return r.observeActivatePKIndex(ctx, msg.VChannel(), header, msg.TimeTick(), msg.ReplicateHeader() != nil)
	case message.MessageTypeDropIndex:
		if funcutil.IsControlChannel(msg.VChannel()) {
			return nil, nil
		}
		header := message.MustAsImmutableDropIndexMessageV2(msg).Header()
		if header.GetIndexType() != common.KVIndexType {
			return nil, nil
		}
		return r.observeDropIndex(msg.VChannel(), header.GetIndexIds(), msg.TimeTick()), nil
	case message.MessageTypeTruncateCollection:
		if funcutil.IsControlChannel(msg.VChannel()) {
			return nil, nil
		}
		if err := r.m.ResetIndex(ctx, msg.VChannel(), msg.TimeTick()); err != nil {
			return nil, err
		}
		return r.observeBackfillMessageLocked(ctx, msg), nil
	case message.MessageTypeDropCollection:
		if funcutil.IsControlChannel(msg.VChannel()) {
			return nil, nil
		}
		return r.dropIndex(msg.VChannel(), 0), nil
	case message.MessageTypeTxn:
		if _, ok := r.targets[msg.VChannel()]; ok {
			return nil, r.observeTxn(ctx, msg.(message.ImmutableTxnMessage))
		}
		return r.observeBackfillMessageLocked(ctx, msg), nil
	case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeDelete:
		t, ok := r.targets[msg.VChannel()]
		if !ok {
			return r.observeBackfillMessageLocked(ctx, msg), nil
		}
		if msg.TimeTick() <= t.idx.LastCommittedTimeTick() || msg.TimeTick() < t.idx.EnableTimeTick() {
			return nil, nil
		}
		w, err := r.writeOf(ctx, t, msg)
		if err != nil {
			return nil, err
		}
		w.TimeTick = msg.TimeTick()
		return nil, r.m.Apply(ctx, msg.VChannel(), w)
	default:
		return nil, nil
	}
}

// observeTxn applies a committed transaction as one write, at its commit time
// tick. Standalone 3.1 Deletes use independent autocommit waves (no WAL txn);
// observeTxn is retained for historical WAL replay and 3.0
// rolling-upgrade/replication compatibility. The deletes and puts of every body
// form one Write so the index applies them in one batch with deletes first.
func (r *Recovery) observeTxn(ctx context.Context, txn message.ImmutableTxnMessage) error {
	t, ok := r.targets[txn.VChannel()]
	commitTT := txn.Commit().TimeTick()
	if !ok || commitTT <= t.idx.LastCommittedTimeTick() || commitTT < t.idx.EnableTimeTick() {
		return nil
	}
	txnID := int64(txn.TxnContext().TxnID)
	w := Write{TimeTick: commitTT}
	if err := txn.RangeOver(func(body message.ImmutableMessage) error {
		bw, err := r.writeOf(ctx, t, body)
		if err != nil {
			return err
		}
		w.Deletes = append(w.Deletes, bw.Deletes...)
		w.Puts = append(w.Puts, bw.Puts...)
		return nil
	}); err != nil {
		return errors.Wrapf(err, "txn %d", txnID)
	}
	return r.m.Apply(ctx, txn.VChannel(), w)
}

// observeCreateIndex enables or does not enable the primary key index of a
// vchannel at its CreateIndex at tt. The vchannel module of the WAL recovery
// observed the message before, so the vchannel state holds the decision at tt:
// the index is enabled when the state names this index at tt.
//
// When the index is enabled, observe opens its Index (or keeps the one already
// opened by Recover from catalog meta). An Index opened here is ready at once:
// an index enabled after the checkpoint has no manifest. When the index is not
// enabled, observe opens nothing.
func (r *Recovery) observeCreateIndex(ctx context.Context, vchannel string, header *message.CreateIndexMessageHeader, tt uint64) (func(context.Context), error) {
	state, ok := r.m.VChannelState(vchannel)
	pk := state.PKIndex
	enabled := ok && pk.GetIndexId() == header.GetIndexId() && pk.GetCheckpointTimeTick() == tt
	if t, ok := r.targets[vchannel]; ok {
		if t.idx.IndexID() == header.GetIndexId() || t.idx.EnableTimeTick() > tt {
			// The index is open already, or a replay reached the CreateIndex
			// of an index that a later index replaced.
			return nil, nil
		}
	}
	if !enabled {
		return nil, nil
	}
	var after func(context.Context)
	if t, ok := r.targets[vchannel]; ok {
		// The DropIndex of the earlier index is before tt and dropped it, so
		// this should not happen; drop it anyway so OpenIndex succeeds.
		after = r.dropIndex(vchannel, t.idx.IndexID())
	}
	if err := r.openIndex(ctx, vchannel, header.GetCollectionId(), pk, state.Schema); err != nil {
		return after, err
	}
	r.targets[vchannel].idx.MarkReady(ctx)
	return after, nil
}

// observeDropIndex drops the active or backfilling Index of a vchannel when
// the DropIndex at tt names its index ID, or names no index. A DropIndex at or
// before the enable/cut time tick of the index is the replay of a drop of an
// earlier index and does nothing.
func (r *Recovery) observeDropIndex(vchannel string, indexIDs []int64, tt uint64) func(context.Context) {
	var activeAfter func(context.Context)
	if t, ok := r.targets[vchannel]; ok && t.idx.EnableTimeTick() < tt &&
		(len(indexIDs) == 0 || slices.Contains(indexIDs, t.idx.IndexID())) {
		activeAfter = r.dropIndex(vchannel, t.idx.IndexID())
	}

	var backfillAfter func(context.Context)
	pin, hasPin := r.m.BackfillPinOf(vchannel)
	sess := r.prewarms[vchannel]
	var matchID int64
	if hasPin && pin.CutTimeTick < tt && (len(indexIDs) == 0 || slices.Contains(indexIDs, pin.IndexID)) {
		matchID = pin.IndexID
	} else if sess != nil && sess.cutTT < tt && (len(indexIDs) == 0 || slices.Contains(indexIDs, sess.indexID)) {
		matchID = sess.indexID
	}
	if matchID != 0 {
		backfillAfter = r.dropBackfillLocked(vchannel, matchID)
	}
	return combineAfter(activeAfter, backfillAfter)
}

// dropIndex forgets the target of vchannel and detaches the matching Index at
// once, so writes after the drop are not applied and a later CreateIndex can
// open a new Index. indexID 0 matches any Index (collection drop), including
// any active backfill pin or prewarm session on the vchannel. The returned
// function cancels any pending install task or prewarm, closes the Index, and
// removes its local files outside the recovery storage lock.
func (r *Recovery) dropIndex(vchannel string, indexID int64) func(context.Context) {
	var handle nodescheduler.TaskHandle
	if t, ok := r.targets[vchannel]; ok && (indexID == 0 || t.idx.IndexID() == indexID) {
		delete(r.targets, vchannel)
		handle = r.handles[vchannel]
		delete(r.handles, vchannel)
	}
	detached, abortedIndexID, aborted := r.m.detachIndexWithAbort(vchannel, indexID)
	var activeAfter func(context.Context)
	if detached || handle != nil || aborted {
		activeAfter = func(ctx context.Context) {
			if handle != nil {
				handle.Cancel()
				_ = handle.Wait(ctx)
			}
			if aborted && r.onBackfillActivationAborted != nil {
				r.onBackfillActivationAborted(vchannel, abortedIndexID)
			}
			if detached || handle != nil {
				if err := r.m.DropIndex(ctx, vchannel, indexID); err != nil {
					r.logger.Warn(ctx, "failed to drop the primary key index",
						mlog.FieldVChannel(vchannel), mlog.FieldIndexID(indexID), mlog.Err(err))
				}
			}
		}
	}
	var backfillAfter func(context.Context)
	if indexID == 0 {
		backfillAfter = r.dropBackfillLocked(vchannel, 0)
	}
	return combineAfter(activeAfter, backfillAfter)
}

func combineAfter(fns ...func(context.Context)) func(context.Context) {
	var nonNil []func(context.Context)
	for _, fn := range fns {
		if fn != nil {
			nonNil = append(nonNil, fn)
		}
	}
	if len(nonNil) == 0 {
		return nil
	}
	if len(nonNil) == 1 {
		return nonNil[0]
	}
	return func(ctx context.Context) {
		for _, fn := range nonNil {
			fn(ctx)
		}
	}
}

// writeOf translates an Insert (V1 or V2), Upsert V2, or Delete into index
// terms. A message of another type gives an empty write. The caller sets the
// time tick.
//
// All persisted Deletes at tt >= enableTimeTick (both AllPartitions and
// single-partition) write tombstones blindly: single-partition Deletes are
// verified and filtered against PKEntry.PartitionID by the primary's write-path
// Decider before entering the WAL. Partition-scoped Upsert V2 delete effects
// remain skipped because they do not go through Decider(KindDelete).
func (r *Recovery) writeOf(ctx context.Context, t *target, msg message.ImmutableMessage) (Write, error) {
	if message.IsInsertOrUpsertMessage(msg) {
		return r.writeOfInsertOrUpsertV2(ctx, t, msg)
	}
	switch msg.MessageType() {
	case message.MessageTypeInsert:
		insert := message.MustAsImmutableInsertMessageV1(msg)
		body, err := readBody(ctx, "insert", insert.Body)
		if err != nil {
			return Write{}, errors.Wrap(err, "read the body of an insert")
		}
		keys, err := primarykey.KeysOfInsert(body, t.pkFieldID, t.pkDataType)
		if err != nil {
			panic(fmt.Sprintf("the primary keys of a persisted insert of vchannel %s can not be read in the primary key index observe: %v", msg.VChannel(), err))
		}
		var partitionID int64
		if partitions := insert.Header().GetPartitions(); len(partitions) > 0 {
			partitionID = partitions[0].GetPartitionId()
		}
		puts := make([]Put, 0, keys.Len())
		for _, pk := range pksOf(keys) {
			puts = append(puts, Put{PK: pk, PartitionID: partitionID})
		}
		return Write{Puts: puts}, nil
	case message.MessageTypeDelete:
		del := message.MustAsImmutableDeleteMessageV1(msg)
		body, err := readBody(ctx, "delete", del.Body)
		if err != nil {
			return Write{}, errors.Wrap(err, "read the body of a delete")
		}
		if len(body.GetSerializedExprPlan()) > 0 {
			panic("a delete by expression reached the primary key index observe, the append path does not accept it")
		}
		keys, err := primarykey.KeysOfDelete(body)
		if err != nil {
			panic(fmt.Sprintf("the primary keys of a persisted delete of vchannel %s can not be read in the primary key index observe: %v", msg.VChannel(), err))
		}
		pks := pksOf(keys)
		if body.GetPartitionID() != common.AllPartitionsID &&
			t.idx.ActivateTimeTick() > 0 && msg.TimeTick() < t.idx.ActivateTimeTick() {
			pks, err = filterPartitionMatchedDeletes(ctx, t.idx.eng, body.GetPartitionID(), pks)
			if err != nil {
				return Write{}, err
			}
		}
		return Write{Deletes: pks}, nil
	default:
		return Write{}, nil
	}
}

// writeOfInsertOrUpsertV2 decodes only the row projection (shared through the
// immutable body cache, without decoding ordinary scalar/vector columns), maps
// each inserted PK to its partition, and for Upsert V2 also extracts
// AllPartitions delete effects as tombstones.
func (r *Recovery) writeOfInsertOrUpsertV2(ctx context.Context, t *target, msg message.ImmutableMessage) (Write, error) {
	header, err := message.ReadInsertOrUpsertHeader(msg)
	if err != nil {
		panic(fmt.Sprintf("the header of a persisted %s of vchannel %s can not be read in the primary key index observe: %v", msg.MessageType(), msg.VChannel(), err))
	}
	proj, err := readBody(ctx, msg.MessageType().String(), func(ctx context.Context) (*message.InsertOrUpsertProjection, error) {
		return message.ReadInsertOrUpsertProjection(ctx, msg)
	})
	if err != nil {
		return Write{}, errors.Wrapf(err, "read the projection of a %s", msg.MessageType())
	}

	rows := proj.GetRows()
	pks, err := pksFromProtoIDs(rows.GetPrimaryKeys(), t.pkDataType)
	if err != nil {
		panic(fmt.Sprintf("the primary keys of a persisted %s of vchannel %s can not be read in the primary key index observe: %v", msg.MessageType(), msg.VChannel(), err))
	}

	partitions := header.GetPartitions()
	partIdxs := rows.GetPartitionIndexes()
	if len(partIdxs) != 0 && len(partIdxs) != len(pks) {
		panic(fmt.Sprintf("persisted %s of vchannel %s has %d partition indexes for %d rows", msg.MessageType(), msg.VChannel(), len(partIdxs), len(pks)))
	}
	puts := make([]Put, len(pks))
	for i, pk := range pks {
		var partID int64
		if len(partitions) > 0 {
			partIdx := 0
			if len(partIdxs) > 0 {
				partIdx = int(partIdxs[i])
			}
			if partIdx < 0 || partIdx >= len(partitions) {
				panic(fmt.Sprintf("persisted %s of vchannel %s has out-of-range partition index %d for %d partitions", msg.MessageType(), msg.VChannel(), partIdx, len(partitions)))
			}
			partID = partitions[partIdx].GetPartitionId()
		}
		puts[i] = Put{PK: pk, PartitionID: partID}
	}

	var deletes []dedup.PK
	if msg.MessageType() == message.MessageTypeUpsert {
		preActivate := t.idx.ActivateTimeTick() > 0 && msg.TimeTick() < t.idx.ActivateTimeTick()
		for _, effect := range proj.GetDeleteEffects() {
			keys := effect.GetPrimaryKeys()
			if effect.GetAllInsertedKeys() != nil {
				keys = rows.GetPrimaryKeys()
			}
			switch scope := effect.GetScope().(type) {
			case *messagespb.UpsertDeleteEffect_AllPartitions:
				delPKs, err := pksFromProtoIDs(keys, t.pkDataType)
				if err != nil {
					panic(fmt.Sprintf("the delete keys of a persisted upsert of vchannel %s can not be read in the primary key index observe: %v", msg.VChannel(), err))
				}
				deletes = append(deletes, delPKs...)
			case *messagespb.UpsertDeleteEffect_PartitionId:
				if !preActivate {
					// Partition-scoped delete effect after activation: skip to preserve the superset invariant.
					continue
				}
				delPKs, err := pksFromProtoIDs(keys, t.pkDataType)
				if err != nil {
					panic(fmt.Sprintf("the delete keys of a persisted upsert of vchannel %s can not be read in the primary key index observe: %v", msg.VChannel(), err))
				}
				matched, err := filterPartitionMatchedDeletes(ctx, t.idx.eng, scope.PartitionId, delPKs)
				if err != nil {
					return Write{}, err
				}
				deletes = append(deletes, matched...)
			}
		}
	}
	return Write{Deletes: deletes, Puts: puts}, nil
}

// pksFromProtoIDs converts a schemapb.IDs of expectedType into dedup.PK values.
func pksFromProtoIDs(ids *schemapb.IDs, expectedType schemapb.DataType) ([]dedup.PK, error) {
	if ids == nil {
		return nil, nil
	}
	switch expectedType {
	case schemapb.DataType_Int64:
		if ids.GetIntId() == nil {
			if ids.GetStrId() != nil {
				return nil, merr.WrapErrDataIntegrityMsg("expected Int64 primary keys, got VarChar")
			}
			return nil, nil
		}
		data := ids.GetIntId().GetData()
		out := make([]dedup.PK, len(data))
		for i, v := range data {
			out[i] = dedup.Int64PK(v)
		}
		return out, nil
	case schemapb.DataType_VarChar:
		if ids.GetStrId() == nil {
			if ids.GetIntId() != nil {
				return nil, merr.WrapErrDataIntegrityMsg("expected VarChar primary keys, got Int64")
			}
			return nil, nil
		}
		data := ids.GetStrId().GetData()
		out := make([]dedup.PK, len(data))
		for i, v := range data {
			out[i] = dedup.VarCharPK(v)
		}
		return out, nil
	default:
		return nil, merr.WrapErrDataIntegrityMsg("unsupported primary key data type %s", expectedType)
	}
}

// pksOf translates the primary keys that wal/utility/primarykey reads from
// legacy Insert V1 or Delete messages into the PK values of the dedup package.
func pksOf(keys primarykey.Keys) []dedup.PK {
	if keys.Len() == 0 {
		return nil
	}
	pks := make([]dedup.PK, 0, keys.Len())
	for _, v := range keys.Int64Values {
		pks = append(pks, dedup.Int64PK(v))
	}
	for _, v := range keys.StringValues {
		pks = append(pks, dedup.VarCharPK(v))
	}
	return pks
}

// readBody reads the body or projection of a persisted message with read. A
// body that does not unmarshal is storage corruption: the append path rejects
// such a body before it is written, and the other modules of the recovery
// storage read a persisted body with MustBody. This follows the same rule and
// ends the process; a WAL that reopened would only read the same body again.
// Transient cipher failures are already retried inside message.decodePayload
// (decryptPayloadWithRetry); any other error returned by read is terminal (or
// ctx cancellation) and is returned immediately to fail startup or trigger
// OnFatal instead of spinning under r.mu.
func readBody[B any](ctx context.Context, what string, read func(context.Context) (B, error)) (B, error) {
	body, err := read(ctx)
	if errors.Is(err, message.ErrMalformedBody) {
		panic(fmt.Sprintf("malformed body of a persisted %s message in the primary key index observe: %v", what, err))
	}
	return body, err
}
