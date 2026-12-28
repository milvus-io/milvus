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
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// completeSchemaDrop follows the 3.0 manifest publication contract. The
// storage transaction can race another writer, but only a successor of the
// currently published revision can enter the catalog.
func (m *Meta) completeSchemaDrop(ctx context.Context, task *datapb.CompactionTask, result *datapb.CompactionSegment) ([]*SegmentInfo, *SegMetricMutation, error) {
	schema := task.GetSchema()
	id := result.GetSegmentID()
	if len(task.GetInputSegments()) != 1 || task.GetInputSegments()[0] != id || schema == nil || result.GetStorageVersion() != storage.StorageV3 || result.GetBaseManifest() == "" {
		return nil, nil, merr.WrapErrIllegalCompactionPlan("schema drop requires a single in-place V3 result")
	}
	metrics := &SegMetricMutation{StateChange: make(segmentMetricStateChange)}
	current := m.GetSegment(ctx, id)
	if !IsSegmentHealthy(current) {
		return nil, nil, merr.WrapErrSegmentNotFound(id)
	}
	path := current.GetManifestPath()
	if current.GetStorageVersion() != storage.StorageV3 || path == "" || current.GetIsInvisible() || current.GetSchemaVersion() > schema.GetVersion() || current.GetNumOfRows() != result.GetNumOfRows() {
		return nil, nil, merr.WrapErrIllegalCompactionPlan("invalid or stale schema drop input")
	}
	if current.GetSchemaVersion() == schema.GetVersion() {
		return []*SegmentInfo{current}, metrics, nil
	}
	config := CreateStorageConfig()
	groups, stats, err := packed.ReadManifestGroupsAndStats(path, config)
	if err != nil {
		return nil, nil, err
	}
	if !packed.SameManifestPath(path, result.GetBaseManifest()) {
		source, _, err := packed.ReadManifestGroupsAndStats(result.GetBaseManifest(), config)
		if err != nil {
			return nil, nil, err
		}
		if !reflect.DeepEqual(groups, source) {
			return nil, nil, merr.WrapErrIllegalCompactionPlan("schema drop input column groups changed")
		}
	}
	change, err := planSchemaDrop(groups, schema, result)
	if err != nil {
		return nil, nil, err
	}
	change.retireFieldStats(stats, result.GetManifestDelta().GetDroppedFieldIds())
	base, version, err := packed.UnmarshalManifestPath(path)
	if err != nil {
		return nil, nil, err
	}
	next, err := packed.CommitManifestUpdates(base, version, config, &change.updates)
	if err != nil {
		return nil, nil, err
	}
	if cmp, err := packed.CompareManifestPath(next, path); err != nil || cmp <= 0 {
		return nil, nil, merr.WrapErrIllegalCompactionPlan("schema drop did not advance the manifest")
	}

	m.SegMu.Lock()
	defer m.SegMu.Unlock()
	latest := m.Segments.GetSegment(id)
	if !IsSegmentHealthy(latest) {
		return nil, nil, merr.WrapErrSegmentNotFound(id)
	}
	if latest.GetManifestPath() != path || latest.GetSchemaVersion() != current.GetSchemaVersion() || latest.GetIsInvisible() || latest.GetNumOfRows() != result.GetNumOfRows() {
		return nil, nil, merr.WrapErrIllegalCompactionPlan("schema drop input changed during manifest preparation")
	}
	segment := latest.Clone()
	if err := change.projectStats(ctx, segment, result); err != nil {
		return nil, nil, err
	}
	// RootCoord cascades the drop to field indexes. Retained fields keep
	// their existing SegmentIndex records and unchanged row offsets.
	for _, fieldID := range result.GetManifestDelta().GetDroppedFieldIds() {
		delete(segment.TextStatsLogs, fieldID)
		delete(segment.JsonKeyStats, fieldID)
	}
	segment.Binlogs = nil
	if !slices.ContainsFunc(schema.GetProperties(), func(p *commonpb.KeyValuePair) bool {
		return p.GetKey() == common.CollectionTTLFieldKey && p.GetValue() != ""
	}) {
		segment.ExpirQuantiles = nil
	}
	segment.ManifestPath = next
	segment.SchemaVersion = schema.GetVersion()
	segment.DataVersion++
	if err := m.Catalog.AlterSegments(ctx, []*datapb.SegmentInfo{segment.SegmentInfo}); err != nil {
		return nil, nil, err
	}
	m.Segments.SetSegment(id, segment)
	return []*SegmentInfo{segment}, metrics, nil
}

type schemaDrop struct {
	retiredStatsBytes int64
	updates           packed.ManifestUpdates
	hasRewrites       bool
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
		if len(rewritten) > 0 {
			change.hasRewrites = true
			change.updates.DropColumns = append(change.updates.DropColumns, rewritten...)
		}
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
	layout := stats.GetLoadResource()
	if len(layout.GetColumnGroups()) == 0 && len(segment.GetBinlogs()) > 0 {
		layout = storage.BuildLoadResourceStatistics(segment.GetBinlogs())
		stats.LoadResource = layout
	}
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
		segment.Stats = addStatsDelta(ctx, segment.GetID(), stats, materializationDelta(result))
		if hasLayout && len(layout.ColumnGroups) == 0 {
			segment.Stats.LoadResource = copyStatistics(result.GetStats()).GetLoadResource()
		}
		if !hasLayout && d.hasRewrites {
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
