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
	"fmt"
	"math/bits"
	"slices"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type l0Scan struct {
	deletes    map[int64]deleteScan
	updates    []l0UpdateFile
	schemas    map[int64]*l0UpdateSchema
	projection *deltacodec.FieldProjection
}

type l0UpdateFile struct {
	file  *datapb.Binlog
	scope deltacodec.Layout
}

type l0UpdateSchema struct {
	encoder      *deltacodec.Encoder
	columnGroups []storagecommon.ColumnGroup
	spill        storage.OutputSpill
}

// Group only DELETE inputs by scope. UPDATE files retain plan order even
// when private and ALL_PARTITIONS inputs contribute to the same target.
func (t *LevelZeroCompactionTask) planScan(ctx context.Context, sources, targets []*datapb.CompactionSegmentBinlogs, budget taskcost.Budget) (l0Scan, error) {
	var scan l0Scan
	var targetParts typeutil.UniqueSet
	deletes := make(map[int64][]*datapb.CompactionSegmentBinlogs)
	for _, source := range sources {
		if err := ctx.Err(); err != nil {
			return scan, err
		}
		part := source.GetPartitionID()
		if part <= 0 && part != common.AllPartitionsID {
			return scan, merr.WrapErrDataIntegrityMsg("invalid L0 partition %d on segment %d", part, source.GetSegmentID())
		}
		hasUpdates := false
		for _, field := range source.GetDeltalogs() {
			for _, file := range field.GetBinlogs() {
				updateKeys := file.GetUpdateKeys()
				if updateKeys < 0 {
					return scan, merr.WrapErrDataIntegrityMsg("negative update key count %d for L0 log %d on segment %d", updateKeys, file.GetLogID(), source.GetSegmentID())
				}
				if updateKeys > 0 {
					hasUpdates = true
					// Use the original dispatch targets. Applicable files still need
					// validation even if projection later drops all their fields.
					if targetParts == nil {
						targetParts = typeutil.NewUniqueSet(common.AllPartitionsID)
						for _, target := range targets {
							targetParts.Insert(target.GetPartitionID())
						}
					}
					if !targetParts.Contain(part) {
						continue
					}
					scan.updates = append(scan.updates, l0UpdateFile{file, deltacodec.Layout{
						CollectionID: source.GetCollectionID(), PartitionID: part, VChannel: t.plan.GetChannel(),
					}})
				}
			}
		}
		if !hasUpdates {
			deletes[part] = append(deletes[part], source)
			continue
		}
		if source.GetManifest() != "" {
			return scan, merr.WrapErrDataIntegrityMsg("manifest-backed L0 segment %d contains UPDATE logs", source.GetSegmentID())
		}
		var files []*datapb.Binlog
		for _, field := range source.GetDeltalogs() {
			for _, file := range field.GetBinlogs() {
				if file.GetUpdateKeys() == 0 {
					files = append(files, file)
				}
			}
		}
		if len(files) > 0 {
			deletes[part] = append(deletes[part], &datapb.CompactionSegmentBinlogs{
				Deltalogs:       []*datapb.FieldBinlog{{Binlogs: files}},
				CommitTimestamp: source.GetCommitTimestamp(),
			})
		}
	}
	scan.deletes = make(map[int64]deleteScan, len(deletes))
	for part, inputs := range deletes {
		scan.deletes[part] = func(pkType schemapb.DataType, visit func(*storage.DeleteBatch) error) error {
			return compaction.VisitDeleteBatches(ctx, pkType, inputs, visit,
				storage.WithBufferSize(budget.ReadBatchBytes(1)),
				storage.WithDownloader(t.Download),
				storage.WithPluginContext(t.pluginContext),
				storage.WithStorageConfig(t.compactionParams.StorageConfig))
		}
	}
	if len(scan.updates) == 0 {
		return scan, nil
	}
	pk, err := typeutil.GetPrimaryFieldSchema(t.plan.GetSchema())
	if err != nil {
		return scan, err
	}
	// The native reader opens files sequentially and cannot observe cancellation.
	const footerBatchSize = 16
	fields := make(map[int64]typeutil.UniqueSet)
	var paths [footerBatchSize]string
	for batch := range slices.Chunk(scan.updates, footerBatchSize) {
		if err := ctx.Err(); err != nil {
			return scan, err
		}
		for i := range batch {
			paths[i] = batch[i].file.GetLogPath()
		}
		ids, err := packed.GetPackedFileFieldIDs(paths[:len(batch)], t.compactionParams.StorageConfig, t.pluginContext)
		if err != nil {
			return scan, err
		}
		for i, columns := range ids {
			input := &batch[i]
			if len(columns) < 3 || columns[0] != 0 || columns[1] != common.TimeStampField {
				return scan, merr.WrapErrDataIntegrityMsg("invalid UPDATE footer for log %d", input.file.GetLogID())
			}
			scope := &input.scope
			scope.PKType = pk.GetDataType()
			if fields[scope.PartitionID] == nil {
				fields[scope.PartitionID] = typeutil.NewUniqueSet()
			}
			fields[scope.PartitionID].Insert(columns[2:]...)
		}
	}
	if err := ctx.Err(); err != nil {
		return scan, err
	}
	// IPC requires one stable schema per scratch file. Share the encoder
	// and scratch file when different partitions have the same projection.
	scan.projection = deltacodec.NewFieldProjection(t.plan.GetSchema())
	scan.schemas = make(map[int64]*l0UpdateSchema)
	byFields := make(map[string]*l0UpdateSchema)
	var sharedOnlyPart int64
	for _, target := range targets {
		part := target.GetPartitionID()
		if _, seen := scan.schemas[part]; seen {
			continue
		}
		// Partitions without private fields share the same projection, even if all fields were dropped.
		if len(fields[part]) == 0 {
			if sharedOnlyPart != 0 {
				scan.schemas[part] = scan.schemas[sharedOnlyPart]
				continue
			}
			sharedOnlyPart = part
		}
		scan.schemas[part] = nil
		union := fields[part].Union(fields[common.AllPartitionsID]).Collect()
		slices.Sort(union)
		projected, err := scan.projection.ProjectFields(union)
		if err != nil {
			return scan, err
		}
		if len(projected) == 0 {
			continue
		}
		for i, f := range projected {
			union[i] = f.ID
		}
		key := fmt.Sprint(union[:len(projected)])
		if byFields[key] == nil {
			metadata := arrow.MetadataFrom(map[string]string{"delta_format_version": "1"})
			encoder, err := deltacodec.NewEncoder(deltacodec.Layout{PKType: pk.GetDataType(), Fields: projected}, &metadata)
			if err != nil {
				return scan, err
			}
			byFields[key] = &l0UpdateSchema{
				encoder:      encoder,
				columnGroups: []storagecommon.ColumnGroup{{Columns: lo.Range(encoder.Schema().NumFields())}},
			}
		}
		scan.schemas[part] = byFields[key]
	}
	return scan, nil
}

func (s l0Scan) hasDeletes(part int64) bool {
	return s.deletes[common.AllPartitionsID] != nil || s.deletes[part] != nil
}

func (s l0Scan) writerCount(targets []*datapb.CompactionSegmentBinlogs) int {
	var deletes, updates int
	for _, target := range targets {
		if s.hasDeletes(target.GetPartitionID()) {
			deletes++
		}
		if s.schemas[target.GetPartitionID()] != nil {
			updates++
		}
	}
	// DELETE writers, including replay, finish before UPDATE writers open.
	return max(deletes, updates)
}

type l0TargetScope struct {
	filters map[int64]*pkoracle.BloomFilterSet
	indexes []int
}

func (s l0Scan) scopeFilters(targets []*datapb.CompactionSegmentBinlogs, all map[int64]*pkoracle.BloomFilterSet) map[int64]l0TargetScope {
	scoped := map[int64]l0TargetScope{common.AllPartitionsID: {filters: all, indexes: lo.Range(len(targets))}}
	_, globalDelete := s.deletes[common.AllPartitionsID]
	globalDeletesOnly := len(s.deletes) == 0 || len(s.deletes) == 1 && globalDelete
	if len(targets) == 0 || globalDeletesOnly && !slices.ContainsFunc(s.updates, func(input l0UpdateFile) bool {
		return input.scope.PartitionID != common.AllPartitionsID
	}) {
		return scoped
	}
	part := targets[0].GetPartitionID()
	if !slices.ContainsFunc(targets, func(t *datapb.CompactionSegmentBinlogs) bool {
		return t.GetPartitionID() != part
	}) {
		scoped[part] = scoped[common.AllPartitionsID]
		return scoped
	}
	for i, target := range targets {
		id, part := target.GetSegmentID(), target.GetPartitionID()
		scope := scoped[part]
		if scope.filters == nil {
			scope.filters = make(map[int64]*pkoracle.BloomFilterSet)
		}
		scope.filters[id] = all[id]
		scope.indexes = append(scope.indexes, i)
		scoped[part] = scope
	}
	return scoped
}

type l0UpdateOutput struct {
	log    *datapb.Binlog
	writer *packed.PackedWriter
	buffer storage.OutputBuffer

	// Selected rows own their values, but the selection slice is reused
	// across targets. Keep only this target's unencoded tail.
	pending      []deltacodec.Row
	pendingBytes int64
}

func (out *l0UpdateOutput) close() {
	if out.writer != nil {
		_ = out.writer.Close()
		out.writer = nil
	}
	out.pending = nil
	out.buffer.Release()
}

func (t *LevelZeroCompactionTask) openUpdate(target *l0Target, schema *l0UpdateSchema) error {
	out := target.update
	if target.result == nil {
		target.result = &datapb.CompactionSegment{
			SegmentID: target.input.GetSegmentID(), Channel: t.plan.GetChannel(), Deltalogs: []*datapb.FieldBinlog{{}},
		}
	}
	field := target.result.Deltalogs[0]
	field.Binlogs = append(field.Binlogs, out.log)
	var err error
	out.writer, err = packed.NewPackedWriter([]string{out.log.GetLogPath()}, schema.encoder.Schema(), schema.spill.Share,
		packed.DefaultMultiPartUploadSize, schema.columnGroups, t.compactionParams.StorageConfig, t.pluginContext)
	return err
}

func (out *l0UpdateOutput) finish() error {
	sizes, err := out.writer.CloseAndTell(1)
	out.writer = nil
	if err != nil {
		return err
	}
	out.log.LogSize = sizes[0]
	return nil
}

type l0UpdateBatch struct {
	storage.MutationDelta
	keys    []storage.PrimaryKey
	offsets []int
}

func prepareL0Updates(d storage.MutationDelta) *l0UpdateBatch {
	b := &l0UpdateBatch{
		MutationDelta: d,
		offsets:       make([]int, len(d.Rows)+1),
	}
	for i, row := range d.Rows {
		b.offsets[i+1] = b.offsets[i] + typeutil.GetSizeOfIDs(row.PrimaryKeys)
	}
	n := b.offsets[len(d.Rows)]
	b.keys = make([]storage.PrimaryKey, n)
	if n == 0 {
		return b
	}
	// All rows come from one Arrow PK column. Keep the wrappers in one allocation.
	if d.Rows[0].PrimaryKeys.GetIntId() != nil {
		keys := make([]storage.Int64PrimaryKey, n)
		for i, row := range d.Rows {
			for j, pk := range row.PrimaryKeys.GetIntId().GetData() {
				k := b.offsets[i] + j
				keys[k].Value = pk
				b.keys[k] = &keys[k]
			}
		}
	} else {
		keys := make([]storage.VarCharPrimaryKey, n)
		for i, row := range d.Rows {
			// Decode already copied the strings out of Arrow.
			for j, pk := range row.PrimaryKeys.GetStrId().GetData() {
				k := b.offsets[i] + j
				keys[k].Value = pk
				b.keys[k] = &keys[k]
			}
		}
	}
	return b
}

// Select only matching keys. Each retained row still shares its assignments.
func (b *l0UpdateBatch) selectRows(id int64, hits []l0BatchHits, rows []deltacodec.Row) []deltacodec.Row {
	rows = rows[:0]
	i, next := -1, 0
	var matched []storage.PrimaryKey
	flush := func() {
		if i < 0 {
			return
		}
		row := b.Rows[i]
		if len(matched) > 0 {
			row.PrimaryKeys = storage.ParsePrimaryKeys2IDs(matched)
		} else if next < b.offsets[i+1] {
			row.PrimaryKeys = storage.ParsePrimaryKeys2IDs(b.keys[b.offsets[i]:next])
		}
		rows = append(rows, row)
	}
	for _, group := range hits {
		mask := group.Segment2Hits[id]
		for j, word := range mask.Bytes() {
			for word != 0 {
				key := group.StartIdx + j*64 + bits.TrailingZeros64(word)
				word &= word - 1
				if key >= b.offsets[i+1] {
					flush()
					i++
					if key >= b.offsets[i+1] {
						// Jump over rows with no hits.
						pos, found := slices.BinarySearch(b.offsets, key)
						i = pos
						if !found {
							i--
						}
					}
					next = b.offsets[i]
					matched = matched[:0]
				}
				// Reuse the original IDs until a gap splits the matched prefix.
				if key != next || len(matched) != 0 {
					if len(matched) == 0 {
						matched = append(matched, b.keys[b.offsets[i]:next]...)
					}
					matched = append(matched, b.keys[key])
				}
				next = key + 1
			}
		}
	}
	flush()
	return rows
}

func (t *LevelZeroCompactionTask) writeUpdates(ctx context.Context, scan l0Scan, scopes map[int64]l0TargetScope, outputs []l0Target, plan taskcost.WriterPlan, readBytes int64) error {
	var groups map[*l0UpdateSchema][]*l0Target
	if plan.Stage {
		groups = make(map[*l0UpdateSchema][]*l0Target)
		defer func() {
			for schema := range groups {
				schema.spill.Close()
			}
		}()
	}
	var hits []l0BatchHits
	for i, input := range scan.updates {
		part := input.scope.PartitionID
		if i > 0 && scan.updates[i-1].scope.PartitionID != part {
			hits = nil
		}
		scope := scopes[part]
		err := storage.VisitMutationDelta(ctx, input.file, input.scope, scan.projection, t.compactionParams.StorageConfig, t.pluginContext, readBytes, func(d storage.MutationDelta) error {
			if len(scope.filters) == 0 {
				return nil
			}
			batch := prepareL0Updates(d)
			var err error
			hits, err = t.applyBFInParallel(ctx, batch.keys, scope.filters, hits)
			if err != nil {
				return err
			}
			var rows []deltacodec.Row
			for _, i := range scope.indexes {
				target := &outputs[i]
				id := target.input.GetSegmentID()
				if err := ctx.Err(); err != nil {
					return err
				}
				rows = batch.selectRows(id, hits, rows)
				if len(rows) == 0 {
					continue
				}
				schema := scan.schemas[target.input.GetPartitionID()]
				if schema == nil {
					return merr.WrapErrDataIntegrityMsg("missing UPDATE layout for segment %d", id)
				}
				if target.update == nil {
					log, err := t.newDeltaLog(target.input)
					if err != nil {
						return err
					}
					target.update = &l0UpdateOutput{log: log}
					schema.spill.Share = plan.Share
					if plan.Stage {
						if _, seen := groups[schema]; !seen {
							schema.spill.Encrypted = t.pluginContext != nil || encryptedCompaction(t.plan)
						}
						groups[schema] = append(groups[schema], target)
					} else if err := t.openUpdate(target, schema); err != nil {
						return err
					}
				}
				if err := target.update.append(ctx, schema, rows); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	// Drain the final partial record before closing writers or replaying IPC.
	for i := range outputs {
		target := &outputs[i]
		if out := target.update; out != nil {
			if err := out.flushRows(ctx, scan.schemas[target.input.GetPartitionID()]); err != nil {
				return err
			}
			out.pending = nil
			if !plan.Stage {
				if err := target.commits.Seal(func() (struct{}, error) {
					return struct{}{}, out.finish()
				}); err != nil {
					return err
				}
			}
		}
	}
	if !plan.Stage {
		for i := range outputs {
			if _, err := outputs[i].commits.Wait(); err != nil {
				return err
			}
		}
		return ctx.Err()
	}
	// Drain one schema at a time so replay concurrency is task-wide.
	for schema, targets := range groups {
		for _, target := range targets {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := target.update.buffer.Flush(&schema.spill, nil); err != nil {
				return err
			}
		}
		err := schema.spill.ReplayWriters(ctx, plan.ReplayConcurrency(0), func(replay *storage.OutputReplay) error {
			for _, target := range targets {
				out := target.update
				if err := replay.Submit(func(ctx context.Context) error {
					defer out.close()
					if err := t.openUpdate(target, schema); err != nil {
						return err
					}
					if err := replay.ForEach(&out.buffer, func(input storage.OutputBatch) error {
						return input.WriteUpdates(out.writer)
					}); err != nil {
						return err
					}
					return out.finish()
				}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (out *l0UpdateOutput) append(ctx context.Context, schema *l0UpdateSchema, rows []deltacodec.Row) error {
	share := schema.spill.Share
	limit := min(share, storage.MaxUpdateRecordBytes)
	// Match deltaBatchEnd's allowance for dense slots in sparse UPDATEs.
	slots := int64(schema.encoder.Schema().NumFields()-2) * 12
	for _, row := range rows {
		size, padding := row.MemorySizeWithArrowPadding()
		cost := size + padding + slots
		// Encoded batches and the decoded tail draw from one share. After
		// encoding, use the actual Arrow charge to decide whether to spill.
		if cost > min(limit, share-out.buffer.LogicalBytes)-out.pendingBytes {
			if err := out.flushRows(ctx, schema); err != nil {
				return err
			}
			if cost > share-out.buffer.LogicalBytes && out.buffer.Rows > 0 {
				if err := out.buffer.Flush(&schema.spill, nil); err != nil {
					return err
				}
			}
		}
		out.log.EntriesNum++
		out.log.UpdateKeys += int64(typeutil.GetSizeOfIDs(row.PrimaryKeys))
		out.log.MemorySize += size
		out.log.TimestampFrom = min(out.log.TimestampFrom, row.TimeTick)
		out.log.TimestampTo = max(out.log.TimestampTo, row.TimeTick)

		out.pending = append(out.pending, row)
		out.pendingBytes += cost
		if len(out.pending) == 256 || out.pendingBytes >= min(limit, share-out.buffer.LogicalBytes) {
			if err := out.flushRows(ctx, schema); err != nil {
				return err
			}
		}
	}
	return nil
}

func (out *l0UpdateOutput) flushRows(ctx context.Context, schema *l0UpdateSchema) error {
	if len(out.pending) == 0 {
		return nil
	}
	defer func() {
		clear(out.pending)
		out.pending = out.pending[:0]
		out.pendingBytes = 0
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	rec, err := schema.encoder.Encode(out.pending)
	if err != nil {
		return err
	}
	defer rec.Release()
	if out.writer != nil {
		return out.writer.WriteRecordBatch(rec)
	}
	var bytes int64
	for _, column := range rec.Columns() {
		bytes += int64(column.Data().SizeInBytes())
	}
	return out.buffer.Append(&schema.spill, bytes, func() (storage.Record, error) {
		rec.Retain()
		return storage.NewSimpleArrowRecord(rec, nil), nil
	}, nil)
}
