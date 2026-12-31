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

package meta

import (
	"context"
	"reflect"
	"slices"
	"strconv"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// CommitSchemaDrop publishes the drop and any materialized columns in one
// revision. A concurrent L0 or index commit is safe if the input data is still
// the same. Pin the inspected revision through the catalog write.
func (m *Meta) CommitSchemaDrop(ctx context.Context, current *SegmentInfo, schema *schemapb.CollectionSchema, result *datapb.CompactionSegment, config *indexpb.StorageConfig) error {
	if err := m.checkCompactionSchemaPublication(ctx, current.GetCollectionID(), schema); err != nil {
		return err
	}
	// PrepareSchema advances the DataView before RootCoord publishes the read
	// schema. A preparing view can still fetch this segment by its unchanged ID.
	// Only the published schema tells us which fields it may still need.
	public := m.GetCollection(current.GetCollectionID())
	if public == nil || public.Schema == nil {
		return merr.WrapErrServiceNotReadyMsg("collection %d has no published schema", current.GetCollectionID())
	}
	dropped := result.GetManifestDelta().GetDroppedFieldIds()
	for _, id := range dropped {
		// A field also present in the target is an invalid plan. Leave it to
		// planSchemaDrop to reject instead of retrying publication forever.
		if typeutil.GetField(public.Schema, id) != nil && typeutil.GetField(schema, id) == nil {
			return merr.WrapErrServiceNotReadyMsg("collection %d still publishes field %d", current.GetCollectionID(), id)
		}
	}
	path := current.GetManifestPath()
	if result.GetSegmentID() != current.GetID() || result.GetBaseManifest() == "" || result.GetNumOfRows() != current.GetNumOfRows() {
		return merr.WrapErrIllegalCompactionPlan("schema drop requires the source manifest and unchanged row count")
	}
	manifest, err := packed.ReadSchemaDropManifest(path, config)
	if err != nil {
		return err
	}
	// The worker inspected its plan-time revision. Even with identical
	// column groups, the current revision may have gained LOB references.
	for _, id := range dropped {
		if _, ok := manifest.LOBFields[id]; ok {
			return merr.WrapErrIllegalCompactionPlanMsg("dropping field %d with external LOBs requires a full rewrite", id)
		}
	}
	if !packed.SameManifestPath(path, result.GetBaseManifest()) {
		source, err := packed.ReadSchemaDropManifest(result.GetBaseManifest(), config)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(manifest.Groups, source.Groups) {
			return merr.WrapErrIllegalCompactionPlan("schema drop input column groups changed")
		}
	}
	change, err := planSchemaDrop(manifest.Groups, schema, result)
	if err != nil {
		return err
	}
	change.retireFieldStats(manifest.Stats, dropped)
	if len(change.updates.RewrittenColumns) > 0 {
		if err := change.preserveIndexes(path, config); err != nil {
			return err
		}
	}
	return m.CommitSegmentManifest(ctx, SegmentManifestCommit{
		SegmentID:         current.GetID(),
		InspectedManifest: path,
		StorageConfig:     config,
		Mutation:          ManifestMutation{Type: ManifestMutationCommitUpdates, Updates: &change.updates},
		CatalogMutation:   SegmentCatalogMutation{Operators: []UpdateOperator{change.operator(schema, result)}},
	})
}

type schemaDrop struct {
	retiredStatsBytes int64
	updates           packed.ManifestUpdates
	retired           typeutil.Set[int64] // deleted fields and the old copies of rewritten fields
	fileCount         int64
	formats           []string
}

func planSchemaDrop(groups []packed.ColumnGroupEntry, schema *schemapb.CollectionSchema, result *datapb.CompactionSegment) (*schemaDrop, error) {
	delta := result.GetManifestDelta()
	drops := typeutil.NewSet(delta.GetDroppedFieldIds()...)
	if len(drops) == 0 || len(drops) != len(delta.GetDroppedFieldIds()) {
		return nil, merr.WrapErrIllegalCompactionPlan("schema drop requires distinct dropped fields")
	}
	change := &schemaDrop{
		retired: typeutil.NewSet[int64](),
		updates: packed.ManifestUpdates{
			ColumnGroups: packed.ColumnGroupEntriesFromProto(delta.GetColumnGroups()),
			Stats:        packed.StatEntriesFromProto(delta.GetStats()),
		},
	}
	for _, id := range delta.GetDroppedFieldIds() {
		if id < common.StartOfUserFieldID || typeutil.GetField(schema, id) != nil {
			return nil, merr.WrapErrIllegalCompactionPlanMsg("cannot drop live or system column %d", id)
		}
		change.updates.DropColumns = append(change.updates.DropColumns, strconv.FormatInt(id, 10))
		change.retired.Insert(id)
	}
	written := typeutil.NewSet[string]()
	var files int64
	for _, group := range change.updates.ColumnGroups {
		var rows int64
		for _, file := range group.Files {
			if file.EndIndex <= file.StartIndex || file.StartIndex < 0 {
				return nil, merr.WrapErrIllegalCompactionPlan("invalid schema drop file row range")
			}
			files++
			rows += file.EndIndex - file.StartIndex
		}
		if len(group.Columns) == 0 || rows != result.GetNumOfRows() {
			return nil, merr.WrapErrIllegalCompactionPlan("schema drop output group does not cover segment")
		}
		for _, name := range group.Columns {
			id, err := strconv.ParseInt(name, 10, 64)
			if err != nil || typeutil.GetField(schema, id) == nil || written.Contain(name) {
				return nil, merr.WrapErrIllegalCompactionPlanMsg("invalid schema drop output column %q", name)
			}
			written.Insert(name)
		}
	}
	if files != result.GetStats().GetInsertBinlogCount() || len(change.updates.ColumnGroups) != len(result.GetStats().GetLoadResource().GetColumnGroups()) {
		return nil, merr.WrapErrIllegalCompactionPlan("schema drop statistics do not cover written column groups")
	}
	for _, group := range groups {
		dropped := 0
		var rewritten []string
		for _, name := range group.Columns {
			id, err := strconv.ParseInt(name, 10, 64)
			if err != nil {
				return nil, merr.WrapErrDataIntegrity(err, "invalid manifest column")
			}
			if drops.Contain(id) {
				drops.Remove(id)
				dropped++
			} else if written.Contain(name) {
				rewritten = append(rewritten, name)
				change.retired.Insert(id)
			} else if id >= common.StartOfUserFieldID && typeutil.GetField(schema, id) == nil {
				return nil, merr.WrapErrIllegalCompactionPlanMsg("missing drop for column %d", id)
			}
		}
		if len(rewritten) > 0 && (dropped == 0 || dropped+len(rewritten) != len(group.Columns)) {
			return nil, merr.WrapErrIllegalCompactionPlan("schema drop can only rewrite all survivors of an affected group")
		}
		change.updates.RewrittenColumns = append(change.updates.RewrittenColumns, rewritten...)
		if dropped+len(rewritten) < len(group.Columns) {
			change.fileCount += int64(len(group.Files))
			if group.Format != "" {
				change.formats = append(change.formats, group.Format)
			}
		}
	}
	if drops.Len() != 0 {
		return nil, merr.WrapErrIllegalCompactionPlan("dropped columns missing from input manifest")
	}
	slices.Sort(change.formats)
	change.formats = slices.Compact(change.formats)
	return change, nil
}

// Loon retracts indexes on every drop_column, including a drop followed by
// re-adding identical values. Re-register those artifacts in the transaction.
// Only truly dropped fields invalidate the corresponding catalog records.
func (d *schemaDrop) preserveIndexes(path string, config *indexpb.StorageConfig) error {
	indexes, err := packed.GetManifestIndexInfos(path, config)
	if err != nil {
		return err
	}
	base, _, err := packed.UnmarshalManifestPath(path)
	if err != nil {
		return err
	}
	for _, index := range indexes {
		if !slices.Contains(d.updates.RewrittenColumns, strconv.FormatInt(index.FieldID, 10)) {
			continue
		}
		index.Path, err = packed.ManifestIndexRelativePath(base, index.Path)
		if err != nil {
			return err
		}
		d.updates.Indexes = append(d.updates.Indexes, index)
	}
	return nil
}

func (d *schemaDrop) operator(schema *schemapb.CollectionSchema, result *datapb.CompactionSegment) UpdateOperator {
	return func(pack *UpdateSegmentPack) bool {
		segment := pack.Get(result.GetSegmentID())
		if segment == nil {
			pack.err = merr.WrapErrSegmentNotFound(result.GetSegmentID())
			return false
		}
		if segment.GetSchemaVersion() >= schema.GetVersion() || segment.GetNumOfRows() != result.GetNumOfRows() {
			pack.err = merr.WrapErrIllegalCompactionPlan("stale schema drop result")
			return false
		}
		if err := d.projectStats(pack.Meta.Ctx, segment, result); err != nil {
			pack.err = err
			return false
		}
		// V3 binlogs are a derived cache. Its group IDs may have disappeared.
		segment.Binlogs = nil
		if !slices.ContainsFunc(schema.GetProperties(), func(p *commonpb.KeyValuePair) bool {
			return p.GetKey() == common.CollectionTTLFieldKey && p.GetValue() != ""
		}) {
			segment.ExpirQuantiles = nil
		}
		segment.SchemaVersion = schema.GetVersion()
		segment.DataVersion++
		ClearFieldLogicalSizes(segment.SegmentInfo)
		return true
	}
}

// DropColumn removes indexes but leaves file-backed statistics in Loon.
// Overwrite only existing entries of truly dropped fields. Rewritten
// survivors keep their stats because their values and row offsets are stable.
func (d *schemaDrop) retireFieldStats(stats map[string]packed.ManifestStat, dropped []int64) {
	for _, id := range dropped {
		suffix := "." + strconv.FormatInt(id, 10)
		for _, prefix := range []string{"bm25", "text_index", "json_stats"} {
			key := prefix + suffix
			stat, ok := stats[key]
			if !ok {
				continue
			}
			d.updates.Stats = append(d.updates.Stats, packed.StatEntry{Key: key})
			// Only BM25 and bloom filters contribute to StatsBinlogSize.
			if prefix == "bm25" {
				if size, err := strconv.ParseInt(stat.Metadata["memory_size"], 10, 64); err == nil && size > 0 {
					d.retiredStatsBytes += size
				}
			}
		}
	}
}

// projectStats first retires old group measurements, then merges the worker's
// increment. Both steps run on the locked clone of the latest segment.
func (d *schemaDrop) projectStats(ctx context.Context, segment *SegmentInfo, result *datapb.CompactionSegment) error {
	stats := copyStatistics(segment.EnsureStats())
	stats.StatsBinlogSize = max(0, stats.StatsBinlogSize-d.retiredStatsBytes)
	stats.InsertBinlogCount = d.fileCount
	stats.Formats = slices.Clone(d.formats)
	for id := range d.retired {
		delete(stats.NullCounts, id)
		delete(stats.ValidElementCounts, id)
	}
	// A partially visible file still occupies its original bytes. Only
	// subtract a group when its last reference leaves the active layout.
	// After an additive bump, the V3 binlog cache may contain only the new
	// groups. Never promote it to a full layout for an aggregate-only segment.
	layout := stats.GetLoadResource()
	hasLayout := len(layout.GetColumnGroups()) > 0
	if hasLayout {
		layout.ColumnGroups = slices.DeleteFunc(layout.ColumnGroups, func(group *datapb.ColumnGroupStatistics) bool {
			group.FieldIds = slices.DeleteFunc(group.FieldIds, func(id int64) bool { return d.retired.Contain(id) })
			if len(group.FieldIds) > 0 {
				return false
			}
			stats.InsertBinlogSize -= group.GetMemorySize()
			return true
		})
		if stats.InsertBinlogSize < 0 {
			return merr.WrapErrDataIntegrityMsg("invalid schema drop group sizes for segment %d", segment.GetID())
		}
	}
	segment.Stats = stats
	if len(d.updates.ColumnGroups) > 0 {
		segment.Stats = addStatsDelta(ctx, segment, result)
		if hasLayout && len(layout.ColumnGroups) == 0 {
			segment.Stats.LoadResource = copyStatistics(result.GetStats()).GetLoadResource()
		}
		if !hasLayout && len(d.updates.RewrittenColumns) > 0 {
			// Legacy aggregate only. Never add survivor bytes a second time.
			segment.Stats.InsertBinlogSize = stats.InsertBinlogSize
			for _, group := range result.GetStats().GetLoadResource().GetColumnGroups() {
				if !slices.ContainsFunc(group.GetFieldIds(), func(id int64) bool { return d.retired.Contain(id) }) {
					segment.Stats.InsertBinlogSize += group.GetMemorySize()
				}
			}
		}
	}

	return nil
}
