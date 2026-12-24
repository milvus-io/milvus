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

package backfillstats

import (
	"cmp"
	"maps"
	"math"
	"slices"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Project computes the insert statistics for the field membership after all drops and adds.
// The report and writes are ordered like the operations in the result JSON.
func (r Report) Project(base *datapb.Statistics, existing, writes []packed.ColumnGroupEntry, rows int64) (*datapb.Statistics, error) {
	if len(writes) == 0 || len(r.Groups) != len(writes) {
		return nil, merr.WrapErrParameterInvalidMsg("backfill writeStats must describe every manifest operation")
	}
	written := make(map[int64]bool)
	for _, g := range r.Groups {
		if len(g.FieldIDs) != 1 {
			return nil, merr.WrapErrParameterInvalidMsg("backfill statistics require single-field output groups")
		}
		id := g.FieldIDs[0]
		if written[id] {
			return nil, merr.WrapErrParameterInvalidMsg("duplicate backfill statistics for field %d", id)
		}
		written[id] = true
	}
	counted := make(map[int64]bool)
	for _, g := range base.GetLoadResource().GetColumnGroups() {
		for _, id := range g.GetFieldIds() {
			counted[id] = true
		}
	}
	layout := make([]storagecommon.ColumnGroup, 0, len(existing))
	// A file can still be referenced after dropping a subset of its columns.
	// Keep descriptors separate from logical group IDs, which may be normalized.
	filesByField := make(map[int64][]packed.ColumnGroupFileEntry)
	files := make(map[string]bool)
	for _, g := range existing {
		group := storagecommon.ColumnGroup{Format: g.Format}
		for _, col := range g.Columns {
			id, err := strconv.ParseInt(col, 10, 64)
			if err != nil {
				return nil, merr.WrapErrDataIntegrityMsg("cannot match existing manifest column %q to segment statistics", col)
			}
			if _, duplicate := filesByField[id]; duplicate {
				return nil, merr.WrapErrDataIntegrityMsg("duplicate manifest group for field %d", id)
			}
			filesByField[id] = g.Files
			group.Fields = append(group.Fields, id)
		}
		if len(group.Fields) == 1 {
			id := group.Fields[0]
			if !counted[id] {
				// A legacy add did not contribute to the persisted totals.
				// A complete replacement can supply this group's measurements.
				if !written[id] {
					return nil, merr.WrapErrDataIntegrityMsg("missing statistics for existing field %d; include a measured replacement of this field using fresh files", id)
				}
				continue
			}
		}
		layout = append(layout, group)
		for _, file := range g.Files {
			files[file.Path] = true
		}
	}
	layout, err := storagecommon.RestoreColumnGroupLayout(layout, base.GetLoadResource().GetColumnGroups())
	if err != nil {
		return nil, err
	}
	out, err := storagecommon.NormalizeColumnGroupStatistics(layout, base)
	if err != nil {
		return nil, err
	}
	var oldSize int64
	for _, g := range out.GetLoadResource().GetColumnGroups() {
		if g.GetMemorySize() < 0 || g.GetMemorySize() > math.MaxInt64-oldSize {
			return nil, merr.WrapErrDataIntegrityMsg("invalid baseline backfill memory size")
		}
		oldSize += g.GetMemorySize()
	}
	if int64(len(files)) != base.GetInsertBinlogCount() || oldSize != base.GetInsertBinlogSize() {
		return nil, merr.WrapErrDataIntegrityMsg("segment statistics do not cover the current backfill layout")
	}
	if out == nil {
		out = &datapb.Statistics{}
	}
	if out.LoadResource == nil {
		out.LoadResource = &datapb.LoadResourceStatistics{}
	}
	if out.NullCounts == nil {
		out.NullCounts = make(map[int64]int64)
	}
	// Retire or shrink each old group once, even if several writes target it.
	// NormalizeColumnGroupStatistics returned an owned copy.
	formats := make(map[int64]string)
	for _, g := range layout {
		formats[g.GroupID] = g.Format
	}
	clear(files)
	standalone := make(map[int64]*datapb.ColumnGroupStatistics)
	kept := out.LoadResource.ColumnGroups[:0]
	out.InsertBinlogSize = 0
	for _, group := range out.LoadResource.ColumnGroups {
		if len(group.FieldIds) == 1 && written[group.FieldIds[0]] {
			// Keep the original logical ID for a standalone replacement or replay.
			standalone[group.FieldIds[0]] = group
			kept = append(kept, group)
			continue
		}
		if err := retainUnwrittenFields(group, written); err != nil {
			return nil, err
		}
		if len(group.FieldIds) == 0 {
			delete(formats, group.GroupId)
			continue
		}
		kept = append(kept, group)
		out.InsertBinlogSize += group.MemorySize
		for _, file := range filesByField[group.FieldIds[0]] {
			files[file.Path] = true
		}
	}
	out.LoadResource.ColumnGroups = kept
	for i := 0; i < len(writes) && i < len(r.Groups); i++ {
		g := r.Groups[i]
		m, err := g.Measure(writes[i], rows)
		if err != nil {
			return nil, err
		}
		id := g.FieldIDs[0]
		dst := standalone[id]
		if dst == nil {
			groupID := id
			if _, used := formats[groupID]; used {
				// Every live group has a non-empty physical format.
				groupID = 0
				for formats[groupID] != "" {
					groupID++
				}
			}
			dst = &datapb.ColumnGroupStatistics{GroupId: groupID, FieldIds: []int64{id}}
			out.LoadResource.ColumnGroups = append(out.LoadResource.ColumnGroups, dst)
		}
		if m.MemorySize > math.MaxInt64-out.InsertBinlogSize {
			return nil, merr.WrapErrParameterInvalidMsg("backfill insert size overflows for field %d", id)
		}
		dst.MemorySize = m.MemorySize
		dst.FieldMemorySizes = nil
		formats[dst.GroupId] = g.Format
		out.InsertBinlogSize += m.MemorySize
		for _, file := range g.Files {
			files[file.Path] = true
		}
		out.NullCounts[id] = m.NullCounts[id]
		delete(out.ValidElementCounts, id)
		if n, ok := m.ValidElementCounts[id]; ok {
			if out.ValidElementCounts == nil {
				out.ValidElementCounts = make(map[int64]int64)
			}
			out.ValidElementCounts[id] = n
		}
	}
	out.InsertBinlogCount = int64(len(files))
	slices.SortFunc(out.LoadResource.ColumnGroups, func(a, b *datapb.ColumnGroupStatistics) int { return cmp.Compare(a.GroupId, b.GroupId) })
	out.Formats = slices.Compact(slices.Sorted(maps.Values(formats)))
	return out, nil
}

// retainUnwrittenFields mirrors the manifest's DropColumn operation. Retiring
// a whole group needs no breakdown, even if it predates per-field accounting.
func retainUnwrittenFields(group *datapb.ColumnGroupStatistics, written map[int64]bool) error {
	if !slices.ContainsFunc(group.FieldIds, func(id int64) bool { return written[id] }) {
		return nil
	}
	if !slices.ContainsFunc(group.FieldIds, func(id int64) bool { return !written[id] }) {
		group.FieldIds = nil
		return nil
	}
	if !storagecommon.FieldMemorySizesComplete(group.FieldIds, group.MemorySize, group.FieldMemorySizes) {
		return merr.WrapErrDataIntegrityMsg("shared group %d requires remeasuring the remaining columns or replacing all fields %v", group.GroupId, group.FieldIds)
	}
	kept := group.FieldIds[:0]
	for _, id := range group.FieldIds {
		if written[id] {
			group.MemorySize -= group.FieldMemorySizes[id]
			delete(group.FieldMemorySizes, id)
		} else {
			kept = append(kept, id)
		}
	}
	group.FieldIds = kept
	if len(kept) == 1 {
		group.FieldMemorySizes = nil
	}
	return nil
}

// Install updates just the insert projection, retaining concurrently published
// deletes, timestamps, logical-size invalidations, and unknown proto fields.
func Install(segment *datapb.SegmentInfo, projection *datapb.Statistics) {
	if segment.Stats == nil {
		segment.Stats = &datapb.Statistics{}
	}
	stats := segment.Stats
	stats.InsertBinlogSize = projection.InsertBinlogSize
	stats.InsertBinlogCount = projection.InsertBinlogCount
	stats.LoadResource = proto.CloneOf(projection.LoadResource)
	stats.Formats = slices.Clone(projection.Formats)
	stats.NullCounts = maps.Clone(projection.NullCounts)
	stats.ValidElementCounts = maps.Clone(projection.ValidElementCounts)
}
