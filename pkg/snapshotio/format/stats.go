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

package format

import (
	"math"
	"slices"
	"sort"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// HasNonEmptySegmentStats reports whether stats carries any non-zero counter,
// timestamp bound, map entry, format, or load-resource metadata.
func HasNonEmptySegmentStats(stats *datapb.Statistics) bool {
	if stats == nil {
		return false
	}
	return stats.GetInsertBinlogSize() > 0 ||
		stats.GetStatsBinlogSize() > 0 ||
		stats.GetDeltaBinlogSize() > 0 ||
		stats.GetDeleteNumRows() > 0 ||
		stats.GetInsertBinlogCount() > 0 ||
		stats.GetDeltaBinlogCount() > 0 ||
		stats.GetTimestampFrom() > 0 ||
		stats.GetTimestampTo() > 0 ||
		stats.GetDeltaTimestampFrom() > 0 ||
		stats.GetDeltaTimestampTo() > 0 ||
		len(stats.GetTimestampQuantiles()) > 0 ||
		len(stats.GetNullCounts()) > 0 ||
		len(stats.GetValidElementCounts()) > 0 ||
		len(stats.GetFormats()) > 0 ||
		len(stats.GetLoadResource().GetColumnGroups()) > 0
}

// HasDeltaSegmentStats reports whether stats carries any non-zero delete counter.
func HasDeltaSegmentStats(stats *datapb.Statistics) bool {
	return stats.GetDeltaBinlogSize() > 0 || stats.GetDeleteNumRows() > 0 || stats.GetDeltaBinlogCount() > 0
}

// InsertBinlogCoverage classifies how completely a FieldBinlog slice represents
// a segment's insert data.
type InsertBinlogCoverage uint8

const (
	InsertBinlogCoverageNone InsertBinlogCoverage = iota
	// InsertBinlogCoverageFullRows means every non-empty FieldBinlog covers all
	// NumOfRows, but required schema columns are missing or schema is unknown.
	InsertBinlogCoverageFullRows
	// InsertBinlogCoverageComplete means every non-empty FieldBinlog covers all
	// NumOfRows and every non-nullable user field (including StructArray subfields).
	InsertBinlogCoverageComplete
)

func fieldBinlogCoversAllRows(fb *datapb.FieldBinlog, numOfRows int64) bool {
	if len(fb.GetBinlogs()) == 0 || numOfRows <= 0 {
		return false
	}
	var entries int64
	for _, b := range fb.GetBinlogs() {
		e := b.GetEntriesNum()
		if e < 0 || entries > math.MaxInt64-e {
			return false
		}
		entries += e
	}
	return entries == numOfRows
}

// NativeManifestColumnGroupFields extracts materialized column-group field ID
// lists from a decoded StorageV3 manifest for insert-binlog coverage validation.
// A nil manifest or one with no column files/groups returns nil. A materialized
// column group without parsed numeric field IDs (or column files without group
// metadata) yields an empty entry so protobuf binlogs are not treated as complete.
func NativeManifestColumnGroupFields(manifest *NativeManifestFiles) [][]int64 {
	if manifest == nil {
		return nil
	}
	var groups [][]int64
	for _, cg := range manifest.ColumnGroups {
		if len(cg.Files) == 0 {
			continue
		}
		groups = append(groups, cg.FieldIDs)
	}
	if len(groups) == 0 && len(manifest.ColumnFiles) > 0 {
		return [][]int64{nil}
	}
	return groups
}

func coveredFieldsIncludeManifestGroups(
	coveredFields map[int64]struct{},
	manifestColumnGroups [][]int64,
	externalFields map[int64]struct{},
) bool {
	for _, groupFieldIDs := range manifestColumnGroups {
		if len(groupFieldIDs) == 0 {
			return false
		}
		hasUserField := false
		for _, fID := range groupFieldIDs {
			if fID < common.StartOfUserFieldID {
				continue
			}
			hasUserField = true
			if _, isExternal := externalFields[fID]; isExternal {
				continue
			}
			if _, ok := coveredFields[fID]; !ok {
				return false
			}
		}
		if !hasUserField {
			for _, fID := range groupFieldIDs {
				if _, ok := coveredFields[fID]; !ok {
					return false
				}
			}
		}
	}
	return true
}

// ClassifyInsertBinlogCoverage checks row and non-nullable user-field coverage
// of binlogs against schema and numOfRows.
func ClassifyInsertBinlogCoverage(binlogs []*datapb.FieldBinlog, schema *schemapb.CollectionSchema, numOfRows int64) InsertBinlogCoverage {
	return ClassifyInsertBinlogCoverageWithManifest(binlogs, schema, numOfRows, nil)
}

// ClassifyInsertBinlogCoverageWithManifest checks row and user-field coverage
// of binlogs against schema, numOfRows, and any materialized column groups from
// the pinned StorageV3 manifest (each entry holds one column group's field IDs).
// A nullable field absent from the manifest remains optional, while any field
// materialized in a manifest column group (for example via Spark backfill) must
// be covered by binlogs before returning InsertBinlogCoverageComplete.
func ClassifyInsertBinlogCoverageWithManifest(
	binlogs []*datapb.FieldBinlog,
	schema *schemapb.CollectionSchema,
	numOfRows int64,
	manifestColumnGroups [][]int64,
) InsertBinlogCoverage {
	if len(binlogs) == 0 || numOfRows <= 0 {
		return InsertBinlogCoverageNone
	}
	coveredFields := make(map[int64]struct{}, len(binlogs))
	hasNonEmpty := false
	for _, fb := range binlogs {
		if len(fb.GetBinlogs()) == 0 {
			continue
		}
		hasNonEmpty = true
		if !fieldBinlogCoversAllRows(fb, numOfRows) {
			return InsertBinlogCoverageNone
		}
		if childFields := fb.GetChildFields(); len(childFields) > 0 {
			for _, fID := range childFields {
				coveredFields[fID] = struct{}{}
			}
		} else {
			coveredFields[fb.GetFieldID()] = struct{}{}
		}
	}
	if !hasNonEmpty {
		return InsertBinlogCoverageNone
	}
	if schema == nil {
		return InsertBinlogCoverageFullRows
	}
	externalFields := make(map[int64]struct{})
	checkField := func(field *schemapb.FieldSchema) bool {
		if field.GetExternalField() != "" {
			externalFields[field.GetFieldID()] = struct{}{}
			return true
		}
		if field.GetFieldID() < common.StartOfUserFieldID ||
			field.GetNullable() ||
			field.GetIsDynamic() {
			return true
		}
		_, ok := coveredFields[field.GetFieldID()]
		return ok
	}
	for _, field := range schema.GetFields() {
		if !checkField(field) {
			return InsertBinlogCoverageFullRows
		}
	}
	for _, structField := range schema.GetStructArrayFields() {
		if structField.GetExternalField() != "" {
			for _, field := range structField.GetFields() {
				externalFields[field.GetFieldID()] = struct{}{}
			}
			continue
		}
		if structField.GetNullable() {
			continue
		}
		for _, field := range structField.GetFields() {
			if !checkField(field) {
				return InsertBinlogCoverageFullRows
			}
		}
	}
	if !coveredFieldsIncludeManifestGroups(coveredFields, manifestColumnGroups, externalFields) {
		return InsertBinlogCoverageFullRows
	}
	return InsertBinlogCoverageComplete
}

// DeriveSegmentStatsFromBinlogs builds Statistics from protobuf FieldBinlog
// arrays with per-group row gating and whole-segment coverage gating:
//   - Non-insert logs (statslogs, bm25logs, deltalogs) are always summarized.
//   - Row-level insert fields (Timestamp*, NullCounts, ValidElementCounts) are
//     derived only from FieldBinlogs that individually cover all numOfRows, so
//     one partial-row group does not erase a full-row nullable vector's NullCounts.
//   - Whole-segment insert fields (InsertBinlogSize/Count, Formats, LoadResource)
//     are retained only when coverage is InsertBinlogCoverageComplete.
func DeriveSegmentStatsFromBinlogs(
	binlogs, statslogs, bm25logs, deltalogs []*datapb.FieldBinlog,
	schema *schemapb.CollectionSchema,
	numOfRows int64,
) (*datapb.Statistics, InsertBinlogCoverage) {
	return DeriveSegmentStatsFromBinlogsWithManifest(binlogs, statslogs, bm25logs, deltalogs, schema, numOfRows, nil)
}

// DeriveSegmentStatsFromBinlogsWithManifest is like DeriveSegmentStatsFromBinlogs
// but also checks materialized column groups from the pinned StorageV3 manifest
// before treating protobuf insert binlogs as complete.
func DeriveSegmentStatsFromBinlogsWithManifest(
	binlogs, statslogs, bm25logs, deltalogs []*datapb.FieldBinlog,
	schema *schemapb.CollectionSchema,
	numOfRows int64,
	manifestColumnGroups [][]int64,
) (*datapb.Statistics, InsertBinlogCoverage) {
	coverage := ClassifyInsertBinlogCoverageWithManifest(binlogs, schema, numOfRows, manifestColumnGroups)
	var insertLogs []*datapb.FieldBinlog
	if coverage >= InsertBinlogCoverageFullRows {
		insertLogs = binlogs
	} else if len(binlogs) > 0 && numOfRows > 0 {
		for _, fb := range binlogs {
			if fieldBinlogCoversAllRows(fb, numOfRows) {
				insertLogs = append(insertLogs, fb)
			}
		}
	}
	derived := buildStatsFromFieldBinlogs(insertLogs, statslogs, bm25logs, deltalogs)
	if coverage < InsertBinlogCoverageComplete {
		derived.InsertBinlogSize = 0
		derived.InsertBinlogCount = 0
		derived.Formats = nil
		derived.LoadResource = nil
	}
	return derived, coverage
}

// CapSegmentStatsSize bounds value so value + max(0, otherA) + max(0, otherB)
// never overflows int64 in GetSegmentSize.
func CapSegmentStatsSize(otherA, otherB, value int64) int64 {
	if value <= 0 {
		return 0
	}
	limit := int64(math.MaxInt64)
	if otherA > 0 {
		limit -= otherA
	}
	if otherB > 0 {
		if otherB >= limit {
			return 0
		}
		limit -= otherB
	}
	if value > limit {
		return limit
	}
	return value
}

// CapInsertBinlogSize bounds an insert size so InsertBinlogSize +
// StatsBinlogSize + DeltaBinlogSize never overflows int64 in GetSegmentSize.
func CapInsertBinlogSize(stats *datapb.Statistics, insertSize int64) int64 {
	if stats == nil {
		return CapSegmentStatsSize(0, 0, insertSize)
	}
	return CapSegmentStatsSize(stats.GetStatsBinlogSize(), stats.GetDeltaBinlogSize(), insertSize)
}

// MergeMissingSegmentStats fills zero or absent non-InsertBinlogSize fields on
// dst from src without overwriting populated counters or map entries already
// present on dst. Callers manage InsertBinlogSize separately based on coverage.
func MergeMissingSegmentStats(dst, src *datapb.Statistics) {
	if dst == nil || src == nil {
		return
	}
	if dst.StatsBinlogSize == 0 && src.GetStatsBinlogSize() > 0 {
		dst.StatsBinlogSize = CapSegmentStatsSize(dst.GetInsertBinlogSize(), dst.GetDeltaBinlogSize(), src.GetStatsBinlogSize())
	}
	if !HasDeltaSegmentStats(dst) && HasDeltaSegmentStats(src) {
		dst.DeltaBinlogSize = CapSegmentStatsSize(dst.GetInsertBinlogSize(), dst.GetStatsBinlogSize(), src.GetDeltaBinlogSize())
		dst.DeleteNumRows = src.GetDeleteNumRows()
		dst.DeltaBinlogCount = src.GetDeltaBinlogCount()
		dst.DeltaTimestampFrom = src.GetDeltaTimestampFrom()
		dst.DeltaTimestampTo = src.GetDeltaTimestampTo()
	}
	if dst.InsertBinlogCount == 0 && src.GetInsertBinlogCount() > 0 {
		dst.InsertBinlogCount = src.GetInsertBinlogCount()
	}
	if dst.TimestampFrom == 0 && src.GetTimestampFrom() > 0 {
		dst.TimestampFrom = src.GetTimestampFrom()
	}
	if dst.TimestampTo == 0 && src.GetTimestampTo() > 0 {
		dst.TimestampTo = src.GetTimestampTo()
	}
	if len(dst.TimestampQuantiles) == 0 && len(src.GetTimestampQuantiles()) > 0 {
		dst.TimestampQuantiles = append([]int64(nil), src.GetTimestampQuantiles()...)
	}
	if len(src.GetNullCounts()) > 0 {
		if dst.NullCounts == nil {
			dst.NullCounts = make(map[int64]int64, len(src.GetNullCounts()))
		}
		for fieldID, count := range src.GetNullCounts() {
			if _, exists := dst.NullCounts[fieldID]; !exists {
				dst.NullCounts[fieldID] = count
			}
		}
	}
	if len(src.GetValidElementCounts()) > 0 {
		if dst.ValidElementCounts == nil {
			dst.ValidElementCounts = make(map[int64]int64, len(src.GetValidElementCounts()))
		}
		for fieldID, count := range src.GetValidElementCounts() {
			if _, exists := dst.ValidElementCounts[fieldID]; !exists {
				dst.ValidElementCounts[fieldID] = count
			}
		}
	}
	if len(dst.Formats) == 0 && len(src.GetFormats()) > 0 {
		dst.Formats = append([]string(nil), src.GetFormats()...)
	}
	if len(dst.GetLoadResource().GetColumnGroups()) == 0 && len(src.GetLoadResource().GetColumnGroups()) > 0 {
		dst.LoadResource = proto.Clone(src.GetLoadResource()).(*datapb.LoadResourceStatistics)
	}
}

func mergeColumnGroup(groups map[int64]*datapb.ColumnGroupStatistics, fieldBinlog *datapb.FieldBinlog) {
	if fieldBinlog == nil {
		return
	}
	groupID := fieldBinlog.GetFieldID()
	group, ok := groups[groupID]
	if !ok {
		group = &datapb.ColumnGroupStatistics{GroupId: groupID}
		groups[groupID] = group
	}
	fieldIDs := fieldBinlog.GetChildFields()
	if len(fieldIDs) == 0 {
		fieldIDs = []int64{groupID}
	}
	for _, fieldID := range fieldIDs {
		if !slices.Contains(group.FieldIds, fieldID) {
			group.FieldIds = append(group.FieldIds, fieldID)
		}
	}
	for _, binlog := range fieldBinlog.GetBinlogs() {
		group.MemorySize += binlog.GetMemorySize()
	}
}

func buildLoadResourceStatistics(inserts []*datapb.FieldBinlog) *datapb.LoadResourceStatistics {
	groupByID := make(map[int64]*datapb.ColumnGroupStatistics, len(inserts))
	for _, fieldBinlog := range inserts {
		mergeColumnGroup(groupByID, fieldBinlog)
	}
	groups := make([]*datapb.ColumnGroupStatistics, 0, len(groupByID))
	for _, group := range groupByID {
		slices.Sort(group.FieldIds)
		groups = append(groups, group)
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i].GetGroupId() < groups[j].GetGroupId() })
	return &datapb.LoadResourceStatistics{
		ColumnGroups: groups,
	}
}

func buildValidElementCounts(binlogs []*datapb.FieldBinlog) map[int64]int64 {
	var counts map[int64]int64
	for _, fb := range binlogs {
		for _, l := range fb.GetBinlogs() {
			for f, n := range l.GetFieldValidElementCounts() {
				if counts == nil {
					counts = make(map[int64]int64)
				}
				counts[f] += n
			}
		}
	}
	for _, fb := range binlogs {
		if len(fb.GetBinlogs()) == 0 {
			continue
		}
		members := fb.GetChildFields()
		if len(members) == 0 {
			members = []int64{fb.GetFieldID()}
		}
		for _, f := range members {
			if _, ok := counts[f]; !ok {
				continue
			}
			for _, l := range fb.GetBinlogs() {
				if _, ok := l.GetFieldValidElementCounts()[f]; !ok {
					delete(counts, f)
					break
				}
			}
		}
	}
	if len(counts) == 0 {
		return nil
	}
	return counts
}

func buildStatsFromFieldBinlogs(binlogs, statslogs, bm25logs, deltalogs []*datapb.FieldBinlog) *datapb.Statistics {
	s := &datapb.Statistics{}

	var tsFrom uint64 = math.MaxUint64
	var tsTo uint64
	var nullCounts map[int64]int64
	var formatSet map[string]struct{}
	for _, fb := range binlogs {
		if f := strings.TrimSpace(fb.GetFormat()); f != "" {
			if formatSet == nil {
				formatSet = make(map[string]struct{})
			}
			formatSet[f] = struct{}{}
		}
		if len(fb.GetBinlogs()) == 0 {
			continue
		}
		memberFields := fb.GetChildFields()
		if len(memberFields) == 0 {
			memberFields = []int64{fb.GetFieldID()}
		}
		if nullCounts == nil {
			nullCounts = make(map[int64]int64)
		}
		for _, fID := range memberFields {
			if _, ok := nullCounts[fID]; !ok {
				nullCounts[fID] = 0
			}
		}
		for _, l := range fb.GetBinlogs() {
			s.InsertBinlogSize += l.GetMemorySize()
			s.InsertBinlogCount++
			if from := l.GetTimestampFrom(); from > 0 && from < tsFrom {
				tsFrom = from
			}
			if to := l.GetTimestampTo(); to > tsTo {
				tsTo = to
			}
			for fID, n := range l.GetFieldNullCounts() {
				nullCounts[fID] += n
			}
		}
	}
	if tsFrom != math.MaxUint64 {
		s.TimestampFrom = tsFrom
	}
	s.TimestampTo = tsTo
	s.NullCounts = nullCounts
	s.ValidElementCounts = buildValidElementCounts(binlogs)
	if len(formatSet) > 0 {
		formats := make([]string, 0, len(formatSet))
		for f := range formatSet {
			formats = append(formats, f)
		}
		slices.Sort(formats)
		s.Formats = formats
	}
	for _, fb := range statslogs {
		for _, l := range fb.GetBinlogs() {
			s.StatsBinlogSize += l.GetMemorySize()
		}
	}
	for _, fb := range bm25logs {
		for _, l := range fb.GetBinlogs() {
			s.StatsBinlogSize += l.GetMemorySize()
		}
	}
	var deltaFrom uint64 = math.MaxUint64
	var deltaTo uint64
	for _, fb := range deltalogs {
		for _, l := range fb.GetBinlogs() {
			s.DeltaBinlogSize += l.GetMemorySize()
			s.DeleteNumRows += l.GetEntriesNum()
			s.DeltaBinlogCount++
			if from := l.GetTimestampFrom(); from > 0 && from < deltaFrom {
				deltaFrom = from
			}
			if to := l.GetTimestampTo(); to > deltaTo {
				deltaTo = to
			}
		}
	}
	if deltaFrom != math.MaxUint64 {
		s.DeltaTimestampFrom = deltaFrom
	}
	s.DeltaTimestampTo = deltaTo
	if len(binlogs) > 0 {
		s.LoadResource = buildLoadResourceStatistics(binlogs)
	}

	if len(binlogs) > 0 {
		type tsEntry struct {
			ts      int64
			entries int64
		}
		var tsEntries []tsEntry
		var totalEntries int64
		for _, l := range binlogs[0].GetBinlogs() {
			if l.GetEntriesNum() <= 0 {
				continue
			}
			tsEntries = append(tsEntries, tsEntry{ts: int64(l.GetTimestampTo()), entries: l.GetEntriesNum()})
			totalEntries += l.GetEntriesNum()
		}
		if totalEntries > 0 {
			sort.Slice(tsEntries, func(i, j int) bool { return tsEntries[i].ts < tsEntries[j].ts })
			percentiles := []float64{0.2, 0.4, 0.6, 0.8, 1.0}
			result := make([]int64, len(percentiles))
			for i, p := range percentiles {
				target := int64(math.Ceil(p * float64(totalEntries)))
				if target < 1 {
					target = 1
				}
				var acc int64
				pick := tsEntries[len(tsEntries)-1].ts
				for _, e := range tsEntries {
					acc += e.entries
					if acc >= target {
						pick = e.ts
						break
					}
				}
				result[i] = pick
			}
			s.TimestampQuantiles = result
		}
	}

	return s
}
