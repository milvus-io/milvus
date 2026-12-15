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

package compactor

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type cellUpdate struct {
	ts           uint64
	size         uint64
	extraOffsets uint64
	literal      *schemapb.UpdateLiteral
}

// All input segments share the task schema. Build the eligibility map once,
// on the first UPDATE, even when MergeSort opens readers concurrently.
type updateProjection struct {
	decoder *deltacodec.FieldProjection
	fields  func() map[int64]*schemapb.FieldSchema
	// Additive backfill only needs the inputs of missing Functions.
	additiveInputs typeutil.Set[int64]
}

func newUpdateProjection(schema *schemapb.CollectionSchema) updateProjection {
	return updateProjection{
		decoder: deltacodec.NewFieldProjection(schema),
		fields: sync.OnceValue(func() map[int64]*schemapb.FieldSchema {
			restricted := replayFieldRestriction(schema)
			fields := make(map[int64]*schemapb.FieldSchema)
			for _, f := range schema.GetFields() {
				if typeutil.SupportsPKUpdateType(f) && !restricted(f) {
					fields[f.GetFieldID()] = f
				}
			}
			return fields
		}),
	}
}

// Each input segment owns its delta prefix. Never share matches across inputs
// even if they contain the same PK.
type mixDeltas struct {
	compaction.EntityFilter
	projection updateProjection
	schema     *schemapb.CollectionSchema
	pkField    *schemapb.FieldSchema
	commitTS   uint64
	updates    map[any]map[int64]*cellUpdate
}

func loadMixDeltas(ctx context.Context, plan *datapb.CompactionPlan, seg *datapb.CompactionSegmentBinlogs,
	pk *schemapb.FieldSchema, now time.Time, projection updateProjection, readBytes int64, opts ...storage.RwOption,
) (*mixDeltas, error) {
	if pk.GetDataType() != schemapb.DataType_Int64 && pk.GetDataType() != schemapb.DataType_VarChar {
		return nil, merr.WrapErrDataIntegrityMsg("invalid primary key type %s for MixCompaction", pk.GetDataType())
	}
	d := &mixDeltas{
		schema: plan.GetSchema(), projection: projection, pkField: pk, commitTS: seg.GetCommitTimestamp(),
	}
	scope := deltacodec.Layout{
		CollectionID: seg.GetCollectionID(), PartitionID: seg.GetPartitionID(),
		VChannel: plan.GetChannel(), PKType: pk.GetDataType(),
	}
	opts = append(opts, storage.WithBufferSize(readBytes))
	deletes := make(map[any]uint64)
	if seg.GetManifest() != "" {
		plugin, err := hookutil.GetCPluginContext(plan.GetPluginContext(), seg.GetCollectionID())
		if err != nil {
			return nil, err
		}
		err = storage.VisitManifestDeltaFiles(ctx, seg.GetManifest(), func(file *datapb.Binlog, r *packed.PackedReader) error {
			if _, update := r.Schema().Metadata().GetValue("delta_format_version"); update {
				return storage.VisitManifestMutationDelta(ctx, r, file, scope, projection.decoder, d.addUpdates)
			}
			reader, err := storage.NewManifestDeleteReader(r, file, scope.PKType)
			if err != nil {
				return err
			}
			if projection.additiveInputs != nil {
				// Additive writes must preserve every physical row, including tombstones.
				return nil
			}
			return compaction.AccumulateDeletesFromReader(ctx, reader, scope.PKType, deletes)
		}, append(opts, storage.WithPluginContext(plugin))...)
		if err != nil {
			return nil, err
		}
	} else {
		var cfg *indexpb.StorageConfig
		var plugin *indexcgopb.StoragePluginContext
		for _, group := range seg.GetDeltalogs() {
			for _, file := range group.GetBinlogs() {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if file.GetUpdateKeys() > 0 {
					if cfg == nil {
						cfg = storage.GetStorageConfig(opts...)
						var err error
						plugin, err = hookutil.GetCPluginContext(plan.GetPluginContext(), seg.GetCollectionID())
						if err != nil {
							return nil, err
						}
					}
					if err := storage.VisitMutationDelta(ctx, file, scope, projection.decoder, cfg, plugin, readBytes, d.addUpdates); err != nil {
						return nil, merr.Wrapf(err, "reading segment %d delta %s", seg.GetSegmentID(), file.GetLogPath())
					}
					continue
				}
				reader, err := storage.NewDeltalogReader(ctx, scope.PKType, []string{file.GetLogPath()}, opts...)
				if err != nil {
					return nil, err
				}
				err = compaction.AccumulateDeletesFromReader(ctx, reader, scope.PKType, deletes)
				reader.Close()
				if err != nil {
					return nil, err
				}
			}
		}
	}
	d.EntityFilter = compaction.NewEntityFilter(deletes, plan.GetCollectionTtl(), now, d.commitTS)
	return d, nil
}

func canReplayFunctionInput(fn *schemapb.FunctionSchema) bool {
	return len(fn.GetInputFieldIds()) != 0 && (fn.GetType() == schemapb.FunctionType_BM25 || fn.GetType() == schemapb.FunctionType_MinHash)
}

// An UPDATE can predate a Function that now consumes its field. Relax only
// the input restriction for Functions we can recompute during the rewrite.
func replayFieldRestriction(schema *schemapb.CollectionSchema) func(*schemapb.FieldSchema) bool {
	if len(schema.GetFunctions()) == 0 {
		return typeutil.PKUpdateFieldRestriction(schema)
	}
	replay := proto.Clone(schema).(*schemapb.CollectionSchema)
	for _, fn := range replay.GetFunctions() {
		if canReplayFunctionInput(fn) {
			fn.InputFieldIds = nil
			fn.InputFieldNames = nil
		}
	}
	return typeutil.PKUpdateFieldRestriction(replay)
}

// File order is immaterial. Each field keeps its own latest assignment and
// all PKs from a row can share the decoded literal.
func (d *mixDeltas) addUpdates(batch storage.MutationDelta) error {
	eligible := d.projection.fields()
	inputs := d.projection.additiveInputs
	relevant := inputs == nil
	for _, f := range batch.Layout.Fields {
		if eligible[f.ID] == nil {
			return merr.WrapErrDataIntegrityMsg("cannot apply UPDATE to field %d", f.ID)
		}
		relevant = relevant || inputs.Contain(f.ID)
	}
	if !relevant {
		return nil
	}
	if d.updates == nil {
		d.updates = make(map[any]map[int64]*cellUpdate)
	}
	// Reuse the slice across rows. The PK lookup retains the cells themselves.
	var updates []typeutil.Pair[int64, *cellUpdate]
	for _, row := range batch.Rows {
		if row.TimeTick <= d.commitTS {
			continue
		}
		updates = updates[:0]
		for _, a := range row.Assignments {
			id := a.GetFieldId()
			if inputs != nil && !inputs.Contain(id) {
				continue
			}
			literal := a.GetLiteral()
			update := &cellUpdate{
				ts: row.TimeTick, literal: literal,
				size: storage.MutationLiteralSize(literal, eligible[id]),
			}
			// List offsets count elements even when BOOL values are bit-packed.
			if n := uint64(len(typeutil.GetArrayElementValidData(literal.GetArrayValue()))); n > update.size {
				update.extraOffsets = n - update.size
			}
			updates = append(updates, typeutil.NewPair(id, update))
		}
		if len(updates) == 0 {
			continue
		}
		for i := range typeutil.GetSizeOfIDs(row.PrimaryKeys) {
			pk := typeutil.GetPK(row.PrimaryKeys, int64(i))
			fields := d.updates[pk]
			if fields == nil {
				fields = make(map[int64]*cellUpdate, len(updates))
				d.updates[pk] = fields
			}
			for _, change := range updates {
				id, update := change.A, change.B
				prev := fields[id]
				if prev == nil || update.ts > prev.ts {
					fields[id] = update
				} else if update.ts == prev.ts && !proto.Equal(prev.literal, update.literal) {
					return merr.WrapErrDataIntegrityMsg("conflicting UPDATEs for field %d at %d", id, prev.ts)
				}
			}
		}
	}
	return nil
}

type columnChanges struct {
	values           []typeutil.Pair[int, *schemapb.UpdateLiteral]
	replacementBytes int
}

// updateBatch borrows the input until all of its row ranges have been consumed.
// Charge copied values as well as each occurrence of a shared literal before
// allocating the replacement arrays. A single row may exceed the runtime
// budget, but Arrow string, binary and list offsets must still fit in int32.
type updateBatch struct {
	materializer *RecordMaterializer
	base         storage.Record
	start        int
	ttl          *array.Int64
	splitFields  []*schemapb.FieldSchema
}

func (b *updateBatch) next(d *mixDeltas, limit uint64, checkVisibility bool) (storage.Record, error) {
	if d == nil || len(d.updates) == 0 {
		base := b.base
		b.base = nil
		return b.materializer.Wrap(base)
	}
	limit = min(limit, uint64(math.MaxInt32))
	// Row index and literal pointer, with room for slice growth.
	const changeBytes = 32
	keys := b.base.Column(d.pkField.GetFieldID())
	timestamps := b.base.Column(common.TimeStampField).(*array.Int64)
	var variableColumns []typeutil.Pair[int64, arrow.Array]
	changes := make(map[int64]columnChanges)
	var size, extraOffsets uint64
	var slotBits int // Active fixed-width values or offsets, plus one validity bit per column.
	end := b.start
	for ; end < b.base.Len(); end++ {
		var fields map[int64]*cellUpdate
		var hitPK any
		if d.pkField.GetDataType() == schemapb.DataType_Int64 {
			pk := keys.(*array.Int64).Value(end)
			fields = d.updates[pk]
			if checkVisibility && len(fields) > 0 {
				hitPK = pk
			}
		} else {
			pk := keys.(*array.String).Value(end)
			fields = d.updates[pk]
			if checkVisibility && len(fields) > 0 {
				hitPK = pk
			}
		}
		effective := tsoutil.EffectiveTimestamp(uint64(timestamps.Value(end)), d.commitTS)
		// Sort and full rewrites already filtered their writer input. Readers
		// can prefetch ahead of the consumer, which owns the filter counters.
		if hitPK != nil {
			expire := int64(-1)
			if b.ttl != nil && b.ttl.IsValid(end) {
				expire = b.ttl.Value(end)
			}
			if d.WouldFilter(hitPK, effective, expire) {
				fields = nil
			}
		}
		rowBytes, rowExtra := copiedRowBytes(slotBits, variableColumns, end, fields, effective)
		for id, update := range fields {
			if effective >= update.ts {
				continue
			}
			rowBytes += update.size + changeBytes
			rowExtra += update.extraOffsets
			if changes[id].values == nil {
				// The first match activates this column for the whole slice,
				// including the preceding rows copied without replacements.
				col := b.base.Column(id)
				prefixEnd := end + 1
				if fixed, ok := col.DataType().(arrow.FixedWidthDataType); ok {
					slotBits += fixed.BitWidth() + 1
				} else {
					slotBits += arrow.Int32SizeBytes*8 + 1
					variableColumns = append(variableColumns, typeutil.NewPair(id, col))
					prefixEnd = end // Only the replacement occupies the current slot.
					rowBytes += uint64(arrow.Int32SizeBytes + 1)
				}
				prefix := array.NewSliceData(col.Data(), int64(b.start), int64(prefixEnd))
				prefixSize := storage.ActualSizeInBytes(prefix)
				prefix.Release()
				rowBytes += prefixSize
				// BOOL is bit-packed. For the int32 limit only, count copied
				// list elements in place of the prefix bytes already charged.
				if list, ok := col.(*array.List); ok && list.ListValues().DataType().ID() == arrow.BOOL {
					first, _ := list.ValueOffsets(b.start)
					last, _ := list.ValueOffsets(end)
					if slots := uint64(last - first); slots > prefixSize {
						rowExtra += slots - prefixSize
					}
				}
			}
		}
		if end > b.start && (size+rowBytes > limit || size+rowBytes+extraOffsets+rowExtra > math.MaxInt32) {
			break
		}
		if rowBytes+rowExtra > math.MaxInt32 {
			return nil, merr.WrapErrSerializationFailedMsg("UPDATE replay row %d exceeds the Arrow int32 offset limit", end)
		}
		size += rowBytes
		extraOffsets += rowExtra
		for id, update := range fields {
			if effective >= update.ts {
				continue
			}
			col := changes[id]
			col.values = append(col.values, typeutil.NewPair(end-b.start, update.literal))
			col.replacementBytes += int(update.size)
			changes[id] = col
		}
	}

	base := b.base
	if b.start != 0 || end != b.base.Len() {
		if b.splitFields == nil {
			b.splitFields = typeutil.GetAllFieldSchemas(d.schema)
		}
		cols := make(map[int64]arrow.Array, len(b.splitFields))
		for _, f := range b.splitFields {
			id := f.GetFieldID()
			if b.materializer != nil {
				if _, pending := b.materializer.pendingOutputs[id]; pending {
					continue
				}
			}
			cols[id] = array.NewSlice(base.Column(id), int64(b.start), int64(end))
		}
		base = &selectedRecord{base: base, columns: cols, selection: &recordSelection{length: end - b.start}}
	}
	b.start = end
	if end == b.base.Len() {
		b.base = nil
		b.ttl = nil
	}
	if len(changes) == 0 {
		return b.materializer.Wrap(base)
	}
	out := &materializedRecord{base: base, computed: make(map[int64]arrow.Array, len(changes))}
	eligible := d.projection.fields()
	for id, change := range changes {
		col, err := storage.ApplyMutationLiterals(base.Column(id), eligible[id], change.values, change.replacementBytes)
		if err != nil {
			out.cleanupDerived()
			return nil, err
		}
		out.computed[id] = col
	}
	if d.projection.additiveInputs != nil {
		// Backfill evaluates Functions on the overlay, but any newly appended
		// ordinary column keeps its original reader-filled defaults.
		defer releaseArrowArrays(out.computed)
		return b.materializer.materialize(base, out)
	}
	if b.materializer != nil {
		if err := b.materializer.refreshOutputs(out, changes); err != nil {
			out.cleanupDerived()
			return nil, err
		}
	}
	return b.materializer.Wrap(out)
}

func copiedRowBytes(slotBits int, variableColumns []typeutil.Pair[int64, arrow.Array], i int, fields map[int64]*cellUpdate, effective uint64) (size, extraOffsets uint64) {
	// Fixed-width data or offsets plus validity. Only retained values add payload.
	size = uint64(slotBits+7) / 8
	for _, col := range variableColumns {
		if update := fields[col.A]; update != nil && effective < update.ts {
			continue
		}
		switch a := col.B.(type) {
		case *array.String:
			size += uint64(a.ValueLen(i))
		case *array.Binary:
			size += uint64(a.ValueLen(i))
		case *array.List:
			begin, end := a.ValueOffsets(i)
			n := uint64(end - begin)
			child := a.ListValues()
			validity := (n + 7) / 8
			if strings, ok := child.(*array.String); ok {
				size += validity + 4*n + uint64(strings.ValueOffset(int(end))-strings.ValueOffset(int(begin)))
			} else if fixed, ok := child.DataType().(arrow.FixedWidthDataType); ok {
				bytes := validity + (n*uint64(fixed.BitWidth())+7)/8
				size += bytes
				// Packed BOOL offsets count elements even when several fit in a byte.
				if n > bytes {
					extraOffsets += n - bytes
				}
			} else {
				size += 9 * n
			}
		}
	}
	return size, extraOffsets
}

// MergeSort needs the source segment's lookup before it merges equal PKs.
type updateRecordReader struct {
	storage.RecordReader
	ctx          context.Context
	materializer *RecordMaterializer
	deltas       *mixDeltas
	limit        uint64
	ttlFieldID   int64
	batch        updateBatch
	current      storage.Record
}

func (d *mixDeltas) wrapReader(ctx context.Context, reader storage.RecordReader, limit uint64, ttlFieldID int64, materializer *RecordMaterializer) storage.RecordReader {
	if len(d.updates) == 0 {
		return newMaterializedRecordReader(reader, materializer)
	}
	return &updateRecordReader{RecordReader: reader, ctx: ctx, materializer: materializer, deltas: d, limit: limit, ttlFieldID: ttlFieldID}
}

func (r *updateRecordReader) Next() (storage.Record, error) {
	cleanupMaterializedRecord(r.current)
	r.current = nil
	if r.batch.base == nil {
		rec, err := r.RecordReader.Next()
		if err != nil {
			return nil, err
		}
		r.batch = updateBatch{base: rec, materializer: r.materializer}
		if r.ttlFieldID >= common.StartOfUserFieldID {
			r.batch.ttl = rec.Column(r.ttlFieldID).(*array.Int64)
		}
	}
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	var err error
	r.current, err = r.batch.next(r.deltas, r.limit, true)
	return r.current, err
}

func (r *updateRecordReader) Close() error {
	cleanupMaterializedRecord(r.current)
	r.current = nil
	r.batch = updateBatch{}
	r.materializer.Close()
	return r.RecordReader.Close()
}

// Sort and full schema rewrites have one source segment. Expand only surviving
// rows at the writer, after sorting and before normalizing import timestamps.
type updateRecordWriter struct {
	storage.RecordWriter
	ctx          context.Context
	materializer *RecordMaterializer
	deltas       *mixDeltas
	limit        uint64
}

func (w *updateRecordWriter) Write(rec storage.Record) error {
	batch := updateBatch{base: rec, materializer: w.materializer}
	for batch.base != nil {
		if err := w.ctx.Err(); err != nil {
			return err
		}
		part, err := batch.next(w.deltas, w.limit, false)
		if err != nil {
			return err
		}
		out := overwriteRecordTimestamps(part, w.deltas.commitTS)
		err = w.RecordWriter.Write(out)
		if out != part {
			out.Release()
		}
		if part != rec {
			cleanupMaterializedRecord(part)
		}
		if err != nil {
			return err
		}
	}
	return nil
}
