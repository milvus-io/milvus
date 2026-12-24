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

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility/primarykey"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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

// ObserveVolatileTimeTick forwards a non-persisted TimeTick to the Decider of
// every vchannel so writes waiting on WaitUntil can proceed, without moving
// lastObserved or evaluating handover triggers.
func (r *Recovery) ObserveVolatileTimeTick(tt uint64) {
	r.mu.Lock()
	if r.closed || r.stopped || r.err != nil {
		r.mu.Unlock()
		return
	}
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
	switch msg.MessageType() {
	case message.MessageTypeTimeTick, message.MessageTypeMVCCBarrier, message.MessageTypeRecoveryBarrier:
		// Every write before the tick is in the engine by now, on this
		// goroutine. The index passes the tick to the Decider of every
		// vchannel and evaluates its handover triggers with the tail.
		r.m.ObserveTimeTick(msg.TimeTick(), r.tail())
		return nil, nil
	case message.MessageTypeManualFlush:
		// A flush of a collection is broadcast to every vchannel of the
		// collection, so the message names the vchannel it flushes. The
		// handover of the vchannel covers the flush, see RequestFlush.
		r.m.RequestFlush(msg.VChannel(), msg.TimeTick())
		return nil, nil
	case message.MessageTypeFlushAll, message.MessageTypeCreateAllSnapshots:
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
		}
		return nil, nil
	case message.MessageTypeCreateCollection:
		// TODO: the enabling message of the index is a CreateIndex of type
		// PRIMARY_KEY, not CreateCollection. CreateIndex does not carry the
		// index type yet and goes to the control channel only, so the index
		// of a collection is opened at its CreateCollection until M1/M11.
		if funcutil.IsControlChannel(msg.VChannel()) {
			return nil, nil
		}
		if _, ok := r.targets[msg.VChannel()]; ok {
			// Already opened during Recover (or duplicate); get-or-create.
			return nil, nil
		}
		create := message.MustAsImmutableCreateCollectionMessageV1(msg)
		body, err := readBody(ctx, "create collection", create.Body)
		if err != nil {
			return nil, errors.Wrap(err, "read the body of the create collection")
		}
		schema := messageutil.MustGetSchemaFromCreateCollectionMessageBody(body)
		if err := r.addCollection(ctx, msg.VChannel(), create.Header().GetCollectionId(), schema); err != nil {
			return nil, err
		}
		if t, ok := r.targets[msg.VChannel()]; ok {
			// A collection created after the checkpoint has no manifest, so its
			// committed set is empty and the Index is ready at once, see
			// Index.MarkReady.
			t.idx.MarkReady(ctx)
		}
		return nil, nil
	case message.MessageTypeDropCollection:
		if funcutil.IsControlChannel(msg.VChannel()) {
			return nil, nil
		}
		if _, ok := r.targets[msg.VChannel()]; !ok {
			return nil, nil
		}
		delete(r.targets, msg.VChannel())
		handle := r.handles[msg.VChannel()]
		delete(r.handles, msg.VChannel())
		// The drop is in the WAL, so the collection is gone and writes after
		// it are not indexed either way. The observe closes the index, not the
		// write path: a write before the drop in WAL order reaches the observe
		// after the append of the drop returned, and it must still find the
		// engine open. The close waits for any in-flight install or handover
		// upload, so it runs after the lock of the recovery storage is released
		// and before the next message is observed. A failed drop is logged.
		vchannel := msg.VChannel()
		return func(ctx context.Context) {
			if handle != nil {
				handle.Cancel()
				_ = handle.Wait(ctx)
			}
			if err := r.m.DropCollection(ctx, vchannel); err != nil {
				r.logger.Warn(ctx, "failed to drop the primary key index of a dropped collection", mlog.FieldVChannel(vchannel), mlog.Err(err))
			}
		}, nil
	case message.MessageTypeTxn:
		return nil, r.observeTxn(ctx, msg.(message.ImmutableTxnMessage))
	case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeDelete:
		t, ok := r.targets[msg.VChannel()]
		if !ok {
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
	if !ok {
		return nil
	}
	txnID := int64(txn.TxnContext().TxnID)
	w := Write{TimeTick: txn.Commit().TimeTick()}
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

// writeOf translates an Insert (V1 or V2), Upsert V2, or Delete into index
// terms. A message of another type gives an empty write. The caller sets the
// time tick.
//
// Partition-scoped deletes (and partition-scoped Upsert delete effects) are
// skipped so a delete in one partition never removes a key still alive in
// another partition, preserving the invariant that the index is a superset of
// live primary keys.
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
		var segmentID int64
		if partitions := insert.Header().GetPartitions(); len(partitions) > 0 {
			segmentID = partitions[0].GetSegmentAssignment().GetSegmentId()
		}
		puts := make([]Put, 0, keys.Len())
		for _, pk := range pksOf(keys) {
			puts = append(puts, Put{PK: pk, SegmentID: segmentID})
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
		if body.GetPartitionID() != common.AllPartitionsID {
			// Single-partition delete is blind in the WAL and does not delete
			// rows with the same PK in other partitions; skip to preserve the
			// superset invariant.
			return Write{}, nil
		}
		keys, err := primarykey.KeysOfDelete(body)
		if err != nil {
			panic(fmt.Sprintf("the primary keys of a persisted delete of vchannel %s can not be read in the primary key index observe: %v", msg.VChannel(), err))
		}
		return Write{Deletes: pksOf(keys)}, nil
	default:
		return Write{}, nil
	}
}

// writeOfInsertOrUpsertV2 decodes only the row projection (shared through the
// immutable body cache, without decoding ordinary scalar/vector columns), maps
// each inserted PK to its partition's assigned segment, and for Upsert V2 also
// extracts AllPartitions delete effects as tombstones.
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
		var segID int64
		if len(partitions) > 0 {
			partIdx := 0
			if len(partIdxs) > 0 {
				partIdx = int(partIdxs[i])
			}
			if partIdx < 0 || partIdx >= len(partitions) {
				panic(fmt.Sprintf("persisted %s of vchannel %s has out-of-range partition index %d for %d partitions", msg.MessageType(), msg.VChannel(), partIdx, len(partitions)))
			}
			segID = partitions[partIdx].GetSegmentAssignment().GetSegmentId()
		}
		puts[i] = Put{PK: pk, SegmentID: segID}
	}

	var deletes []dedup.PK
	if msg.MessageType() == message.MessageTypeUpsert {
		for _, effect := range proj.GetDeleteEffects() {
			if effect.GetAllPartitions() == nil {
				// Partition-scoped delete effect: skip to preserve the superset invariant.
				continue
			}
			keys := effect.GetPrimaryKeys()
			if effect.GetAllInsertedKeys() != nil {
				keys = rows.GetPrimaryKeys()
			}
			delPKs, err := pksFromProtoIDs(keys, t.pkDataType)
			if err != nil {
				panic(fmt.Sprintf("the delete keys of a persisted upsert of vchannel %s can not be read in the primary key index observe: %v", msg.VChannel(), err))
			}
			deletes = append(deletes, delPKs...)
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
