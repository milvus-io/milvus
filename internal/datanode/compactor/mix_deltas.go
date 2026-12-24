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
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type cellUpdate struct {
	ts      uint64
	size    uint64
	literal *schemapb.UpdateLiteral
}

// Each input segment owns its delta prefix. Never share matches across inputs
// even if they contain the same PK.
type mixDeltas struct {
	compaction.EntityFilter
	fields   map[int64]*schemapb.FieldSchema
	schema   *schemapb.CollectionSchema
	pkField  *schemapb.FieldSchema
	commitTS uint64
	updates  map[any]map[int64]*cellUpdate
}

func loadMixDeltas(ctx context.Context, plan *datapb.CompactionPlan, seg *datapb.CompactionSegmentBinlogs,
	pk *schemapb.FieldSchema, now time.Time, projection *deltacodec.FieldProjection, readBytes int64, opts ...storage.RwOption,
) (*mixDeltas, error) {
	if pk.GetDataType() != schemapb.DataType_Int64 && pk.GetDataType() != schemapb.DataType_VarChar {
		return nil, merr.WrapErrDataIntegrityMsg("invalid primary key type %s for MixCompaction", pk.GetDataType())
	}
	d := &mixDeltas{
		schema: plan.GetSchema(), pkField: pk, commitTS: seg.GetCommitTimestamp(),
	}
	scope := deltacodec.Layout{
		CollectionID: seg.GetCollectionID(), PartitionID: seg.GetPartitionID(),
		VChannel: plan.GetChannel(), PKType: pk.GetDataType(),
	}
	opts = append(opts, storage.WithBufferSize(readBytes))
	var deletes map[any]uint64
	if seg.GetManifest() != "" {
		plugin, err := hookutil.GetCPluginContext(plan.GetPluginContext(), seg.GetCollectionID())
		if err != nil {
			return nil, err
		}
		reader, err := storage.NewManifestDeltalogReader(ctx, seg.GetManifest(), scope, projection, d.addUpdates,
			append(opts, storage.WithPluginContext(plugin))...)
		if err != nil {
			return nil, err
		}
		defer reader.Close()
		deletes, err = compaction.ComposeDeleteFromReader(ctx, reader, pk.GetDataType())
		if err != nil {
			return nil, err
		}
	} else {
		var updateFiles []*datapb.Binlog
		var deleteLogs []*datapb.FieldBinlog
		var err error
		for _, group := range seg.GetDeltalogs() {
			del := &datapb.FieldBinlog{FieldID: group.GetFieldID()}
			for _, file := range group.GetBinlogs() {
				if file.GetUpdateKeys() > 0 {
					updateFiles = append(updateFiles, file)
				} else {
					del.Binlogs = append(del.Binlogs, file)
				}
			}
			if len(del.Binlogs) > 0 {
				deleteLogs = append(deleteLogs, del)
			}
		}
		deletes, err = compaction.ComposeDeleteFromDeltalogsV1(ctx, pk.GetDataType(), deleteLogs, opts...)
		if err != nil {
			return nil, err
		}
		if len(updateFiles) > 0 {
			cfg := storage.GetStorageConfig(opts...)
			plugin, err := hookutil.GetCPluginContext(plan.GetPluginContext(), seg.GetCollectionID())
			if err != nil {
				return nil, err
			}
			for _, file := range updateFiles {
				if err := storage.VisitMutationDelta(ctx, file, scope, projection, cfg, plugin, readBytes, d.addUpdates); err != nil {
					return nil, merr.Wrapf(err, "reading segment %d delta %s", seg.GetSegmentID(), file.GetLogPath())
				}
			}
		}
	}
	d.EntityFilter = compaction.NewEntityFilter(deletes, plan.GetCollectionTtl(), now, d.commitTS)
	return d, nil
}

// File order is immaterial. Each field keeps its own latest assignment and
// all PKs from a row can share the decoded literal.
func (d *mixDeltas) addUpdates(batch storage.MutationDelta) error {
	if d.updates == nil {
		d.updates = make(map[any]map[int64]*cellUpdate)
		d.fields = make(map[int64]*schemapb.FieldSchema)
		restricted := typeutil.PKUpdateFieldRestriction(d.schema)
		for _, f := range d.schema.GetFields() {
			if typeutil.SupportsPKUpdateType(f) && !restricted(f) {
				d.fields[f.GetFieldID()] = f
			}
		}
	}
	for _, f := range batch.Layout.Fields {
		if d.fields[f.ID] == nil {
			return merr.WrapErrDataIntegrityMsg("cannot apply UPDATE to field %d", f.ID)
		}
	}
	for _, row := range batch.Rows {
		if row.TimeTick <= d.commitTS {
			continue
		}
		updates := make([]*cellUpdate, len(row.Assignments))
		for i, a := range row.Assignments {
			updates[i] = &cellUpdate{
				ts: row.TimeTick, literal: a.GetLiteral(),
				size: storage.MutationLiteralSize(a.GetLiteral(), d.fields[a.GetFieldId()]),
			}
		}
		for i := range typeutil.GetSizeOfIDs(row.PrimaryKeys) {
			pk := typeutil.GetPK(row.PrimaryKeys, int64(i))
			fields := d.updates[pk]
			if fields == nil {
				fields = make(map[int64]*cellUpdate, len(row.Assignments))
				d.updates[pk] = fields
			}
			for j, a := range row.Assignments {
				id := a.GetFieldId()
				prev := fields[id]
				if prev == nil || row.TimeTick > prev.ts {
					fields[id] = updates[j]
				} else if row.TimeTick == prev.ts && !proto.Equal(prev.literal, a.GetLiteral()) {
					return merr.WrapErrDataIntegrityMsg("conflicting UPDATEs for field %d at %d", id, prev.ts)
				}
			}
		}
	}
	return nil
}

// updateBatch borrows the input until all of its row ranges have been consumed.
// Charge copied values as well as each occurrence of a shared literal before
// allocating the replacement arrays. A single oversized row is indivisible.
type updateBatch struct {
	base  storage.Record
	start int
	ttl   *array.Int64
}

func (b *updateBatch) next(d *mixDeltas, limit uint64, checkVisibility bool) (storage.Record, error) {
	// Row index and literal pointer, with room for slice growth.
	const changeBytes = 32
	keys := b.base.Column(d.pkField.GetFieldID())
	timestamps := b.base.Column(common.TimeStampField).(*array.Int64)
	var variableColumns []arrow.Array
	changes := make(map[int64][]typeutil.Pair[int, *schemapb.UpdateLiteral])
	var size uint64
	end := b.start
	for ; end < b.base.Len(); end++ {
		var pk any
		if d.pkField.GetDataType() == schemapb.DataType_Int64 {
			pk = keys.(*array.Int64).Value(end)
		} else {
			pk = keys.(*array.String).Value(end)
		}
		effective := tsoutil.EffectiveTimestamp(uint64(timestamps.Value(end)), d.commitTS)
		fields := d.updates[pk]
		// Sort and full rewrites already filtered their writer input. Readers
		// can prefetch ahead of the consumer, which owns the filter counters.
		if checkVisibility && len(fields) > 0 {
			expire := int64(-1)
			if b.ttl != nil && b.ttl.IsValid(end) {
				expire = b.ttl.Value(end)
			}
			if d.WouldFilter(pk, effective, expire) {
				fields = nil
			}
		}
		rowBytes := copiedRowBytes(len(changes), variableColumns, end)
		for id, update := range fields {
			if effective >= update.ts {
				continue
			}
			rowBytes += update.size + changeBytes
			if changes[id] == nil {
				// The first match activates this column for the whole slice,
				// including the preceding rows copied without replacements.
				col := b.base.Column(id)
				prefix := array.NewSliceData(col.Data(), int64(b.start), int64(end+1))
				rowBytes += storage.ActualSizeInBytes(prefix)
				prefix.Release()
				if _, fixed := col.DataType().(arrow.FixedWidthDataType); !fixed {
					variableColumns = append(variableColumns, col)
				}
			}
		}
		if end > b.start && size+rowBytes > limit {
			break
		}
		size += rowBytes
		for id, update := range fields {
			if effective >= update.ts {
				continue
			}
			changes[id] = append(changes[id], typeutil.NewPair(end-b.start, update.literal))
		}
	}

	base := b.base
	if b.start != 0 || end != b.base.Len() {
		cols := make(map[int64]arrow.Array)
		for _, f := range typeutil.GetAllFieldSchemas(d.schema) {
			id := f.GetFieldID()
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
		return base, nil
	}
	out := &materializedRecord{base: base, computed: make(map[int64]arrow.Array, len(changes))}
	for id, values := range changes {
		col, err := storage.ApplyMutationLiterals(base.Column(id), d.fields[id], values)
		if err != nil {
			out.cleanupDerived()
			return nil, err
		}
		out.computed[id] = col
	}
	return out, nil
}

func copiedRowBytes(columnCount int, variableColumns []arrow.Array, i int) uint64 {
	// Fixed-width data or offsets plus validity. Include the original value
	// even for replaced cells so no second pass over sparse changes is needed.
	size := uint64(columnCount) * 9
	for _, col := range variableColumns {
		switch a := col.(type) {
		case *array.String:
			size += uint64(a.ValueLen(i))
		case *array.Binary:
			size += uint64(a.ValueLen(i))
		case *array.List:
			begin, end := a.ValueOffsets(i)
			size += uint64(end-begin) * 9
			if strings, ok := a.ListValues().(*array.String); ok {
				size += uint64(strings.ValueOffset(int(end)) - strings.ValueOffset(int(begin)))
			}
		}
	}
	return size
}

// MergeSort needs the source segment's lookup before it merges equal PKs.
type updateRecordReader struct {
	storage.RecordReader
	deltas     *mixDeltas
	limit      uint64
	ttlFieldID int64
	batch      updateBatch
	current    storage.Record
}

func (d *mixDeltas) wrapReader(reader storage.RecordReader, limit uint64, ttlFieldID int64) storage.RecordReader {
	if len(d.updates) == 0 {
		return reader
	}
	return &updateRecordReader{RecordReader: reader, deltas: d, limit: limit, ttlFieldID: ttlFieldID}
}

func (r *updateRecordReader) Next() (storage.Record, error) {
	cleanupMaterializedRecord(r.current)
	r.current = nil
	if r.batch.base == nil {
		rec, err := r.RecordReader.Next()
		if err != nil {
			return nil, err
		}
		r.batch = updateBatch{base: rec}
		if r.ttlFieldID >= common.StartOfUserFieldID {
			r.batch.ttl = rec.Column(r.ttlFieldID).(*array.Int64)
		}
	}
	var err error
	r.current, err = r.batch.next(r.deltas, r.limit, true)
	return r.current, err
}

func (r *updateRecordReader) Close() error {
	cleanupMaterializedRecord(r.current)
	r.current = nil
	r.batch = updateBatch{}
	return r.RecordReader.Close()
}

// Sort and full schema rewrites have one source segment. Expand only surviving
// rows at the writer, after sorting and before normalizing import timestamps.
type updateRecordWriter struct {
	storage.RecordWriter
	deltas *mixDeltas
	limit  uint64
}

func (w *updateRecordWriter) Write(rec storage.Record) error {
	if len(w.deltas.updates) == 0 {
		out := overwriteRecordTimestamps(rec, w.deltas.commitTS)
		if out != rec {
			defer out.Release()
		}
		return w.RecordWriter.Write(out)
	}
	batch := updateBatch{base: rec}
	for batch.base != nil {
		part, err := batch.next(w.deltas, w.limit, false)
		if err != nil {
			return err
		}
		out := overwriteRecordTimestamps(part, w.deltas.commitTS)
		err = w.RecordWriter.Write(out)
		if out != part {
			out.Release()
		}
		cleanupMaterializedRecord(part)
		if err != nil {
			return err
		}
	}
	return nil
}
