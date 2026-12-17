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
	"io"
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
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type cellUpdate struct {
	ts      uint64
	literal *schemapb.UpdateLiteral
}

// Each input segment owns its delta prefix. Never share matches across inputs
// even if they contain the same PK.
type mixDeltas struct {
	compaction.EntityFilter
	fields     map[int64]*schemapb.FieldSchema
	schema     *schemapb.CollectionSchema
	pkField    *schemapb.FieldSchema
	ttlFieldID int64
	commitTS   uint64
	updates    map[any]map[int64]cellUpdate
	filtered   []bool
	touched    map[int64]struct{}

	// Borrowed only while scanning the current record of this segment.
	intPKs     *array.Int64
	strPKs     *array.String
	timestamps *array.Int64
	expires    *array.Int64
}

func loadMixDeltas(ctx context.Context, plan *datapb.CompactionPlan, seg *datapb.CompactionSegmentBinlogs,
	pk *schemapb.FieldSchema, ttl int64, now time.Time, opts ...storage.RwOption,
) (*mixDeltas, error) {
	if pk.GetDataType() != schemapb.DataType_Int64 && pk.GetDataType() != schemapb.DataType_VarChar {
		return nil, merr.WrapErrDataIntegrityMsg("invalid primary key type %s for MixCompaction", pk.GetDataType())
	}
	d := &mixDeltas{
		schema: plan.GetSchema(), pkField: pk,
		ttlFieldID: getTTLFieldID(plan.GetSchema()), commitTS: seg.GetCommitTimestamp(),
	}
	scope := deltacodec.Layout{
		CollectionID: seg.GetCollectionID(), PartitionID: seg.GetPartitionID(),
		VChannel: plan.GetChannel(), PKType: pk.GetDataType(),
	}
	var deletes map[any]uint64
	if seg.GetManifest() != "" {
		plugin, err := hookutil.GetCPluginContext(plan.GetPluginContext(), seg.GetCollectionID())
		if err != nil {
			return nil, err
		}
		opts = append(opts, storage.WithPluginContext(plugin), storage.WithUpdateDeltaHandler(func(r *packed.PackedReader) error {
			return d.readUpdateDelta(ctx, r, scope)
		}))
		deletes, err = compaction.ComposeDeleteFromDeltalogs(ctx, pk.GetDataType(), seg, opts...)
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
				if err := storage.ReadMutationDelta(ctx, file, scope, d.schema, cfg, plugin, d.addUpdates); err != nil {
					return nil, merr.Wrapf(err, "reading segment %d delta %s", seg.GetSegmentID(), file.GetLogPath())
				}
			}
		}
	}
	d.EntityFilter = compaction.NewEntityFilter(deletes, ttl, now, d.commitTS)
	return d, nil
}

func (d *mixDeltas) readUpdateDelta(ctx context.Context, r *packed.PackedReader, scope deltacodec.Layout) error {
	if err := scope.ValidateIdentity(); err != nil {
		return err
	}
	layout, err := deltacodec.ReadLayout(scope, r.Schema(), d.schema)
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec, err := r.ReadNext()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		rows, err := deltacodec.Decode(layout, rec)
		if err != nil {
			return err
		}
		if len(rows) > 0 {
			if err := d.addUpdates(storage.MutationDelta{Layout: layout, Rows: rows}); err != nil {
				return err
			}
		}
	}
}

// File order is immaterial. Each field keeps its own latest assignment and
// all PKs from a row can share the decoded literal.
func (d *mixDeltas) addUpdates(batch storage.MutationDelta) error {
	if d.updates == nil {
		d.updates = make(map[any]map[int64]cellUpdate)
		d.fields = make(map[int64]*schemapb.FieldSchema)
		d.touched = make(map[int64]struct{})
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
		d.touched[f.ID] = struct{}{}
	}
	for _, row := range batch.Rows {
		if row.TimeTick <= d.commitTS {
			continue
		}
		for i := range typeutil.GetSizeOfIDs(row.PrimaryKeys) {
			pk := typeutil.GetPK(row.PrimaryKeys, int64(i))
			fields := d.updates[pk]
			if fields == nil {
				fields = make(map[int64]cellUpdate, len(row.Assignments))
				d.updates[pk] = fields
			}
			for _, a := range row.Assignments {
				id := a.GetFieldId()
				prev := fields[id]
				if row.TimeTick > prev.ts {
					fields[id] = cellUpdate{ts: row.TimeTick, literal: a.GetLiteral()}
				} else if row.TimeTick == prev.ts && !proto.Equal(prev.literal, a.GetLiteral()) {
					return merr.WrapErrDataIntegrityMsg("conflicting UPDATEs for field %d at %d", id, prev.ts)
				}
			}
		}
	}
	return nil
}

// Each merge reader advances only after its current record has been consumed.
// With updates the reader has already evaluated visibility for this batch.
func (d *mixDeltas) isFiltered(rec storage.Record, i int) bool {
	if d.filtered != nil {
		return d.filtered[i]
	}
	if i == 0 {
		d.bind(rec, true)
	}
	pk, ts := d.key(i)
	filtered := d.filter(pk, ts, i)
	if i+1 == rec.Len() {
		d.unbind()
	}
	return filtered
}

func (d *mixDeltas) bind(rec storage.Record, filter bool) {
	keys := rec.Column(d.pkField.GetFieldID())
	if d.pkField.GetDataType() == schemapb.DataType_Int64 {
		d.intPKs = keys.(*array.Int64)
	} else {
		d.strPKs = keys.(*array.String)
	}
	d.timestamps = rec.Column(common.TimeStampField).(*array.Int64)
	if filter && d.ttlFieldID >= common.StartOfUserFieldID {
		d.expires = rec.Column(d.ttlFieldID).(*array.Int64)
	}
}

func (d *mixDeltas) unbind() {
	d.intPKs, d.strPKs, d.timestamps, d.expires = nil, nil, nil, nil
}

func (d *mixDeltas) key(i int) (any, uint64) {
	ts := uint64(d.timestamps.Value(i))
	if d.intPKs != nil {
		return d.intPKs.Value(i), ts
	}
	return d.strPKs.Value(i), ts
}

func (d *mixDeltas) filter(pk any, ts uint64, i int) bool {
	expire := int64(-1)
	if d.expires != nil && d.expires.IsValid(i) {
		expire = d.expires.Value(i)
	}
	return d.Filtered(pk, ts, expire)
}

// updateBatch borrows the input until all of its row ranges have been consumed.
// Charge copied values as well as each occurrence of a shared literal before
// allocating the replacement arrays. A single oversized row is indivisible.
type updateBatch struct {
	base    storage.Record
	start   int
	columns []arrow.Array
}

func (b *updateBatch) reset(rec storage.Record, d *mixDeltas, filter bool) {
	b.base, b.start = rec, 0
	d.bind(rec, filter)
	b.columns = b.columns[:0]
	for id := range d.touched {
		b.columns = append(b.columns, rec.Column(id))
	}
}

func (b *updateBatch) next(d *mixDeltas, limit uint64, filter bool) (storage.Record, error) {
	if filter {
		d.filtered = d.filtered[:0]
	}
	changes := make(map[int64]map[int]*schemapb.UpdateLiteral)
	var size uint64
	end := b.start
	for ; end < b.base.Len(); end++ {
		pk, ts := d.key(end)
		effective := tsoutil.EffectiveTimestamp(ts, d.commitTS)
		fields := d.updates[pk]
		rowBytes := copiedRowBytes(b.columns, end)
		for id, update := range fields {
			if effective < update.ts {
				rowBytes += storage.MutationLiteralSize(update.literal, d.fields[id])
			}
		}
		if end > b.start && size+rowBytes > limit {
			break
		}
		size += rowBytes
		if filter {
			filtered := d.filter(pk, ts, end)
			d.filtered = append(d.filtered, filtered)
			if filtered {
				continue
			}
		}
		for id, update := range fields {
			if effective >= update.ts {
				continue
			}
			if changes[id] == nil {
				changes[id] = make(map[int]*schemapb.UpdateLiteral)
			}
			changes[id][end-b.start] = update.literal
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
		d.unbind()
		b.base = nil
		clear(b.columns)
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

func copiedRowBytes(cols []arrow.Array, i int) uint64 {
	// Fixed-width data or offsets plus validity. Include the original value
	// even for replaced cells so no second pass over sparse changes is needed.
	size := uint64(len(cols)) * 9
	for _, col := range cols {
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
	deltas  *mixDeltas
	limit   uint64
	batch   updateBatch
	current storage.Record
}

func (d *mixDeltas) wrapReader(reader storage.RecordReader, limit uint64) storage.RecordReader {
	if len(d.updates) == 0 {
		return reader
	}
	return &updateRecordReader{RecordReader: reader, deltas: d, limit: limit}
}

func (r *updateRecordReader) Next() (storage.Record, error) {
	cleanupMaterializedRecord(r.current)
	r.current = nil
	if r.batch.base == nil {
		rec, err := r.RecordReader.Next()
		if err != nil {
			return nil, err
		}
		r.batch.reset(rec, r.deltas, true)
	}
	var err error
	r.current, err = r.batch.next(r.deltas, r.limit, true)
	return r.current, err
}

func (r *updateRecordReader) Close() error {
	cleanupMaterializedRecord(r.current)
	r.current = nil
	r.deltas.unbind()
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
	var batch updateBatch
	batch.reset(rec, w.deltas, false)
	defer w.deltas.unbind()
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
