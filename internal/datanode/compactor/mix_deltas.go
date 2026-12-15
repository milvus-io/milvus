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
	"slices"
	"strings"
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
	cfg := storage.GetStorageConfig(opts...)
	var paths []string
	var deletes map[any]uint64
	var err error
	if seg.GetManifest() != "" {
		paths, err = packed.GetDeltaLogPathsFromManifest(seg.GetManifest(), cfg)
		if err != nil {
			return nil, err
		}
		deletes = make(map[any]uint64)
	} else {
		var deleteLogs []*datapb.FieldBinlog
		for _, group := range seg.GetDeltalogs() {
			del := &datapb.FieldBinlog{FieldID: group.GetFieldID()}
			for _, file := range group.GetBinlogs() {
				if file.GetUpdateKeys() > 0 {
					paths = append(paths, file.GetLogPath())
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
	}
	if len(paths) > 0 {
		scope := deltacodec.Layout{
			CollectionID: seg.GetCollectionID(), PartitionID: seg.GetPartitionID(),
			VChannel: plan.GetChannel(), PKType: pk.GetDataType(),
		}
		plugin, err := hookutil.GetCPluginContext(plan.GetPluginContext(), seg.GetCollectionID())
		if err != nil {
			return nil, err
		}
		for _, path := range paths {
			if seg.GetManifest() != "" {
				err = d.readManifestDelta(ctx, path, scope, cfg, plugin, deletes)
			} else {
				err = storage.ReadMutationDelta(ctx, path, scope, d.schema, cfg, plugin, d.addUpdates)
			}
			if err != nil {
				return nil, merr.Wrapf(err, "reading segment %d delta %s", seg.GetSegmentID(), path)
			}
		}
	}
	d.EntityFilter = compaction.NewEntityFilter(deletes, ttl, now, d.commitTS)
	return d, nil
}

// Manifest entries lack Binlog.UpdateKeys. Inspect and consume each file on
// the same reader. An unknown UPDATE version must never fall back to DELETE.
func (d *mixDeltas) readManifestDelta(ctx context.Context, path string, scope deltacodec.Layout, cfg *indexpb.StorageConfig, plugin *indexcgopb.StoragePluginContext, deletes map[any]uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r, err := packed.NewPackedReader([]string{path}, nil, packed.DefaultReadBufferSize, cfg, plugin)
	if err != nil {
		return err
	}
	defer r.Close()
	schema := r.Schema()
	_, update := schema.Metadata().GetValue("delta_format_version")
	if update {
		if err := scope.ValidateIdentity(); err != nil {
			return err
		}
		scope, err = deltacodec.ReadLayout(scope, schema, d.schema)
		if err != nil {
			return err
		}
	} else {
		pkType, err := storage.ArrowTypeForField(d.pkField)
		if err != nil {
			return err
		}
		if schema.NumFields() != 2 || !arrow.TypeEqual(schema.Field(0).Type, pkType) || schema.Field(1).Type.ID() != arrow.INT64 {
			return merr.WrapErrDataIntegrityMsg("invalid DELETE delta schema")
		}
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
		if update {
			rows, err := deltacodec.Decode(scope, rec)
			if err != nil {
				return err
			}
			if err := d.addUpdates(storage.MutationDelta{Layout: scope, Rows: rows}); err != nil {
				return err
			}
			continue
		}
		keys, ts := rec.Column(0), rec.Column(1).(*array.Int64)
		if keys.NullN() != 0 || ts.NullN() != 0 {
			return merr.WrapErrDataIntegrityMsg("NULL in DELETE delta")
		}
		for i := range keys.Len() {
			var pk any
			if scope.PKType == schemapb.DataType_Int64 {
				pk = keys.(*array.Int64).Value(i)
			} else {
				pk = strings.Clone(keys.(*array.String).Value(i))
			}
			deletes[pk] = max(deletes[pk], uint64(ts.Value(i)))
		}
	}
}

// File order is immaterial. Each field keeps its own latest assignment and
// all PKs from a row can share the decoded literal.
func (d *mixDeltas) addUpdates(batch storage.MutationDelta) error {
	if d.updates == nil {
		d.updates = make(map[any]map[int64]cellUpdate)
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

func (d *mixDeltas) attach(m *RecordMaterializer) {
	if len(d.updates) > 0 {
		m.materializers = append(m.materializers, d)
	}
}

func (d *mixDeltas) Close() {
	d.updates = nil
	d.filtered = nil
}

// Both merge paths finish a reader's current record before advancing it.
// With UPDATEs we evaluate visibility during materialization and reuse that
// decision in the merge predicate so DELETE and TTL are counted only once.
func (d *mixDeltas) isFiltered(rec storage.Record, i int) bool {
	if d.filtered != nil {
		return d.filtered[i]
	}
	_, _, filtered := d.filterRow(rec, i)
	return filtered
}

func (d *mixDeltas) filterRow(rec storage.Record, i int) (any, uint64, bool) {
	keys := rec.Column(d.pkField.GetFieldID())
	var pk any
	if d.pkField.GetDataType() == schemapb.DataType_Int64 {
		pk = keys.(*array.Int64).Value(i)
	} else {
		pk = keys.(*array.String).Value(i)
	}
	ts := uint64(rec.Column(common.TimeStampField).(*array.Int64).Value(i))
	expire := int64(-1)
	if d.ttlFieldID >= common.StartOfUserFieldID {
		if col := rec.Column(d.ttlFieldID).(*array.Int64); col.IsValid(i) {
			expire = col.Value(i)
		}
	}
	return pk, ts, d.Filtered(pk, ts, expire)
}

func (d *mixDeltas) Materialize(rec storage.Record) (map[int64]arrow.Array, error) {
	d.filtered = slices.Grow(d.filtered[:0], rec.Len())[:rec.Len()]
	changes := make(map[int64]map[int]*schemapb.UpdateLiteral)
	for i := range rec.Len() {
		pk, ts, filtered := d.filterRow(rec, i)
		d.filtered[i] = filtered
		if filtered {
			continue
		}
		effective := tsoutil.EffectiveTimestamp(ts, d.commitTS)
		for id, update := range d.updates[pk] {
			if effective >= update.ts {
				continue
			}
			if changes[id] == nil {
				changes[id] = make(map[int]*schemapb.UpdateLiteral)
			}
			changes[id][i] = update.literal
		}
	}
	out := make(map[int64]arrow.Array, len(changes))
	for id, values := range changes {
		col, err := storage.ApplyMutationLiterals(rec.Column(id), d.fields[id], values)
		if err != nil {
			releaseArrowArrays(out)
			return nil, err
		}
		out[id] = col
	}
	return out, nil
}
