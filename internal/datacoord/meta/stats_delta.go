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
	"cmp"
	"context"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// addStatsDelta applies an in-place rewrite. File aggregates are additive, but
// the known size of a rewritten column is an absolute replacement. Unmentioned
// IDs remain accurate because this operation preserves the segment's row set.
func addStatsDelta(ctx context.Context, segment *SegmentInfo, result *datapb.CompactionSegment, schema *schemapb.CollectionSchema) *datapb.Statistics {
	out := addFileStatsDelta(ctx, segment.GetID(), segment.GetNumOfRows() > 0 || len(segment.GetBinlogs()) > 0, segment.GetStats(), materializationDelta(segment.GetStats(), result))
	if out == nil {
		return nil
	}
	if typeutil.IsExternalCollection(schema) {
		out.FieldLogicalSizes = nil
		return out
	}
	rows := segment.GetNumOfRows()
	if SegmentFieldLogicalSizes(segment.SegmentInfo) == nil {
		out.FieldLogicalSizes = nil
	}
	ids := result.GetFieldLogicalSizeUpdateIds()
	if len(ids) == 0 {
		// A legacy writer did not count its output. Its manifest delta or
		// the ChildFields of its freshly written groups can still identify
		// exactly which entries to invalidate. Group IDs are not field IDs.
		ids = legacyMaterializedFieldIDs(result)
		if len(ids) == 0 {
			out.FieldLogicalSizes = nil // opaque prebuilt materialization
		}
		for _, id := range ids {
			delete(out.GetFieldLogicalSizes().GetFields(), id)
		}
		for _, parent := range schema.GetStructArrayFields() {
			for _, child := range parent.GetFields() {
				if slices.Contains(ids, child.GetFieldID()) {
					delete(out.GetFieldLogicalSizes().GetFields(), parent.GetFieldID())
					break
				}
			}
		}
		return out
	}
	report := result.GetStats().GetFieldLogicalSizes()
	measured := result.GetNumOfRows() == rows && storage.FieldLogicalSizesCover(report, rows)
	for _, id := range ids {
		size := report.GetFields()[id]
		if !measured || size == nil {
			delete(out.GetFieldLogicalSizes().GetFields(), id)
			continue
		}
		if out.FieldLogicalSizes == nil {
			out.FieldLogicalSizes = &datapb.FieldLogicalSizes{Version: storage.FieldLogicalSizeVersion, RowCount: rows}
		}
		if out.FieldLogicalSizes.Fields == nil {
			out.FieldLogicalSizes.Fields = make(map[int64]*datapb.FieldLogicalSize)
		}
		out.FieldLogicalSizes.Fields[id] = proto.Clone(size).(*datapb.FieldLogicalSize)
	}
	return out
}

func legacyMaterializedFieldIDs(result *datapb.CompactionSegment) []int64 {
	var ids []int64
	if groups := result.GetManifestDelta().GetColumnGroups(); len(groups) > 0 {
		for _, group := range groups {
			columns := group.GetColumns()
			fields := droppedColumnFieldIDs(columns)
			if len(fields) == 0 || len(fields) != len(columns) {
				return nil
			}
			ids = append(ids, fields...)
		}
		return ids
	}
	for _, group := range result.GetInsertLogs() {
		if len(group.GetChildFields()) == 0 {
			return nil
		}
		ids = append(ids, group.GetChildFields()...)
	}
	return ids
}

// addFileStatsDelta folds an increment into a segment's existing Statistics and
// returns a fresh object; neither input is mutated, and the result never
// aliases base or delta — including when delta is nil, in which case an
// independent copy of base is returned rather than base itself — so a
// caller mutating the result cannot corrupt the segment's previous state.
//
// Only the additive fields participate: insert_binlog_size,
// insert_binlog_count, stats_binlog_size, and a union over null_counts and
// valid_element_counts. Materialized groups extend the load layout and formats.
// Everything else — delta_*, timestamp_from/to, delta_timestamp_from/to,
// timestamp_quantiles — is carried over from base untouched, so a malformed
// increment cannot overwrite aggregates it has no business changing.
//
// Producers of an increment are in-place compaction outputs, which only ever
// add columns, so every field is expected to be non-negative. Each result is
// clamped at zero anyway: nothing emits a negative increment today, and the
// clamp keeps a future producer that does from silently corrupting Stats.
func addFileStatsDelta(ctx context.Context, segmentID int64, baseHasPreexistingData bool, base, delta *datapb.Statistics) *datapb.Statistics {
	if delta == nil {
		// Still hand back an independent copy: the caller may freely mutate
		// the result, and that must never reach back into the segment's
		// current Statistics.
		return copyStatistics(base)
	}

	out := copyStatistics(base)
	if out == nil {
		mlog.Warn(ctx, "applying stats delta onto a segment with no existing Statistics",
			mlog.FieldSegmentID(segmentID))
		out = &datapb.Statistics{}
	}

	out.InsertBinlogSize = clampStatsField(ctx, segmentID, "insert_binlog_size",
		out.InsertBinlogSize+delta.GetInsertBinlogSize())
	out.InsertBinlogCount = clampStatsField(ctx, segmentID, "insert_binlog_count",
		out.InsertBinlogCount+delta.GetInsertBinlogCount())
	out.StatsBinlogSize = clampStatsField(ctx, segmentID, "stats_binlog_size",
		out.StatsBinlogSize+delta.GetStatsBinlogSize())

	baseHasData := base == nil || baseHasPreexistingData || base.GetInsertBinlogCount() > 0 || base.GetInsertBinlogSize() > 0 ||
		len(base.GetLoadResource().GetColumnGroups()) > 0 || len(base.GetNullCounts()) > 0
	deltaHasData := delta.GetInsertBinlogCount() > 0 || delta.GetInsertBinlogSize() > 0 ||
		len(delta.GetLoadResource().GetColumnGroups()) > 0
	baseHasFormats := len(out.Formats) > 0
	deltaHasFormats := len(delta.GetFormats()) > 0
	out.Formats = append(out.Formats, delta.GetFormats()...)
	if len(out.Formats) > 0 && ((baseHasData && !baseHasFormats) || (deltaHasData && !deltaHasFormats)) {
		out.Formats = append(out.Formats, storage.FormatUnknown)
	}
	slices.Sort(out.Formats)
	out.Formats = slices.Compact(out.Formats)
	if delta.GetInsertBinlogCount() > 0 || delta.GetLoadResource() != nil {
		out.LoadResource = appendMaterializedGroups(out.GetLoadResource(), delta.GetLoadResource())
	}

	// valid_element_counts: an increment's columns are new to the segment, so
	// its count is the whole count. A field that already has data but no
	// count stays unknown; adding the increment would publish a partial sum.
	if vc := delta.GetValidElementCounts(); len(vc) > 0 {
		for f, n := range vc {
			_, counted := out.GetValidElementCounts()[f]
			_, hasData := base.GetNullCounts()[f]
			if !counted && hasData {
				continue
			}
			if out.ValidElementCounts == nil {
				out.ValidElementCounts = make(map[int64]int64, len(vc))
			}
			out.ValidElementCounts[f] = clampStatsField(ctx, segmentID, "valid_element_counts", out.ValidElementCounts[f]+n)
		}
	}

	if nc := delta.GetNullCounts(); len(nc) > 0 {
		if out.NullCounts == nil {
			out.NullCounts = make(map[int64]int64, len(nc))
		}
		for f, n := range nc {
			out.NullCounts[f] = clampStatsField(ctx, segmentID, "null_counts", out.NullCounts[f]+n)
		}
	}

	return out
}

// Older compactors report per-group sizes and formats through InsertLogs.
// Legacy v3.0.0 DataNodes may also omit Stats entirely (result.GetStats() == nil)
// on BumpSchemaVersionCompaction while returning InsertLogs that echo existing
// groups alongside newly materialized groups. Filter out already-covered groups
// against base.LoadResource so retries/echoes never double-count while new
// column groups and formats are still merged into segment.Stats before V3
// metacache normalization clears runtime Binlogs.
func materializationDelta(base *datapb.Statistics, result *datapb.CompactionSegment) *datapb.Statistics {
	delta := result.GetStats()
	if delta != nil {
		if delta.GetLoadResource() != nil || len(result.GetInsertLogs()) == 0 {
			return delta
		}
		out := copyStatistics(delta)
		fromLogs := storage.BuildStatsFromFieldBinlogs(result.GetInsertLogs(), nil, nil, nil)
		out.LoadResource = fromLogs.GetLoadResource()
		if len(out.Formats) == 0 {
			out.Formats = fromLogs.GetFormats()
		}
		return out
	}
	if base == nil || len(result.GetInsertLogs()) == 0 {
		return nil
	}
	existingFields := make(map[int64]struct{})
	for _, group := range base.GetLoadResource().GetColumnGroups() {
		fields := group.GetFieldIds()
		if len(fields) == 0 {
			existingFields[group.GetGroupId()] = struct{}{}
			continue
		}
		for _, fid := range fields {
			existingFields[fid] = struct{}{}
		}
	}
	if len(existingFields) == 0 {
		// Base has no LoadResource groups, so echoed vs newly added groups cannot
		// be separated safely for byte/count addition. Propagate any observed
		// formats alongside FormatUnknown when format tracking is active so
		// format compaction is never suppressed.
		fromLogs := storage.BuildStatsFromFieldBinlogs(result.GetInsertLogs(), nil, nil, nil)
		if len(base.GetFormats()) == 0 && len(fromLogs.GetFormats()) == 0 {
			return nil
		}
		formats := append(slices.Clone(fromLogs.GetFormats()), storage.FormatUnknown)
		return &datapb.Statistics{Formats: formats}
	}
	var newGroups []*datapb.FieldBinlog
	hasPartialOverlap := false
	hasEmptyFormatNewGroup := false
	for _, fb := range result.GetInsertLogs() {
		if fb == nil {
			continue
		}
		fields := fb.GetChildFields()
		if len(fields) == 0 {
			fields = []int64{fb.GetFieldID()}
		}
		covered := 0
		for _, fid := range fields {
			if _, ok := existingFields[fid]; ok {
				covered++
			}
		}
		switch {
		case covered == len(fields):
			// Echoed pre-existing column group: exclude to avoid double-counting.
			continue
		case covered == 0:
			newGroups = append(newGroups, fb)
			if fmt := strings.TrimSpace(fb.GetFormat()); fmt == "" || fmt == storage.FormatUnknown {
				hasEmptyFormatNewGroup = true
			}
		default:
			hasPartialOverlap = true
		}
	}
	if hasPartialOverlap {
		// Cannot add sizes without risking double-counting; mark formats unknown
		// and invalidate LoadResource if any format tracking is present.
		out := &datapb.Statistics{}
		if len(base.GetFormats()) > 0 || storage.BinlogsHaveAnyFormat(result.GetInsertLogs()) {
			fromLogs := storage.BuildStatsFromFieldBinlogs(result.GetInsertLogs(), nil, nil, nil)
			out.Formats = append(slices.Clone(fromLogs.GetFormats()), storage.FormatUnknown)
		}
		// A non-nil empty delta layout invalidates the incomplete projection
		// without inventing a file or charging its size twice.
		out.LoadResource = &datapb.LoadResourceStatistics{}
		return out
	}
	if len(newGroups) == 0 {
		return nil
	}
	fromNew := storage.BuildStatsFromFieldBinlogs(newGroups, nil, nil, nil)
	if hasEmptyFormatNewGroup && (len(fromNew.Formats) > 0 || len(base.GetFormats()) > 0) {
		fromNew.Formats = append(fromNew.Formats, storage.FormatUnknown)
	}
	return fromNew
}

// A materialization adds whole groups to an existing segment. A partial
// layout would cause field-specific load estimates to omit stored columns.
func appendMaterializedGroups(base, delta *datapb.LoadResourceStatistics) *datapb.LoadResourceStatistics {
	if len(base.GetColumnGroups()) == 0 || len(delta.GetColumnGroups()) == 0 {
		return nil
	}
	used := make(map[int64]bool)
	fields := make(map[int64]bool)
	for _, group := range base.ColumnGroups {
		used[group.GetGroupId()] = true
		for _, id := range group.GetFieldIds() {
			fields[id] = true
		}
	}
	var nextID int64
	for _, group := range delta.ColumnGroups {
		if len(group.GetFieldIds()) == 0 {
			return nil
		}
		for _, id := range group.FieldIds {
			if fields[id] {
				return nil
			}
			fields[id] = true
		}
		added := proto.CloneOf(group)
		if used[added.GroupId] {
			for used[nextID] {
				nextID++
			}
			added.GroupId = nextID
		}
		used[added.GroupId] = true
		base.ColumnGroups = append(base.ColumnGroups, added)
	}
	slices.SortFunc(base.ColumnGroups, func(a, b *datapb.ColumnGroupStatistics) int { return cmp.Compare(a.GroupId, b.GroupId) })
	return base
}

// copyStatistics returns an independent copy of base — nil in, nil out —
// so neither the nil-delta pass-through nor the additive path in
// addStatsDelta ever hands the caller a pointer that aliases base.
//
// Uses proto.Clone rather than a field-by-field copy: the result is
// persisted, so a hand-rolled copy would silently drop any field added to
// the Statistics message in the future (no compile error, no test failure)
// and would drop unknown fields when talking to a mixed-version fleet.
// proto.Clone deep-copies every field, known and unknown, so it stays
// correct as the message evolves.
func copyStatistics(base *datapb.Statistics) *datapb.Statistics {
	if base == nil {
		return nil
	}
	return proto.Clone(base).(*datapb.Statistics)
}

func clampStatsField(ctx context.Context, segmentID int64, field string, v int64) int64 {
	if v < 0 {
		mlog.Warn(ctx, "stats delta drove aggregate below zero, clamping",
			mlog.FieldSegmentID(segmentID),
			mlog.String("field", field),
			mlog.Int64("value", v))
		return 0
	}
	return v
}

// materializationGroups supplies the shape required by the column conflict
// check after a manifest segment has dropped its in-memory log arrays.
// The merge mutates its inputs, so it must not alias the persisted layout.
func materializationGroups(seg *SegmentInfo) []*datapb.FieldBinlog {
	if len(seg.GetBinlogs()) > 0 || seg.GetStorageVersion() != storage.StorageV3 || seg.GetManifestPath() == "" {
		return seg.GetBinlogs()
	}
	groups := seg.GetStats().GetLoadResource().GetColumnGroups()
	out := make([]*datapb.FieldBinlog, 0, len(groups))
	for _, group := range groups {
		out = append(out, &datapb.FieldBinlog{FieldID: group.GetGroupId(), ChildFields: slices.Clone(group.GetFieldIds())})
	}
	return out
}

// MarkFormatsUnknown invalidates a format summary when a writer replaces
// columns without reporting their physical formats.
func MarkFormatsUnknown(segmentID int64) UpdateOperator {
	return func(pack *UpdateSegmentPack) bool {
		return markSegmentFormatsUnknown(pack.Get(segmentID))
	}
}

// MarkReplacedManifestFormatsUnknown preserves a proven summary on replay.
func MarkReplacedManifestFormatsUnknown(segmentID int64, manifest string) UpdateOperator {
	return func(pack *UpdateSegmentPack) bool {
		seg := pack.Get(segmentID)
		return seg != nil && !packed.SameManifestPath(seg.GetManifestPath(), manifest) && markSegmentFormatsUnknown(seg)
	}
}

func markSegmentFormatsUnknown(seg *SegmentInfo) bool {
	if seg == nil || seg.GetStorageVersion() != storage.StorageV3 {
		return false
	}
	formats := seg.GetStats().GetFormats()
	if len(formats) == 0 || slices.Contains(formats, storage.FormatUnknown) {
		return false
	}
	seg.Stats.Formats = append(formats, storage.FormatUnknown)
	slices.Sort(seg.Stats.Formats)
	return true
}
