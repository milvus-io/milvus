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

package storage

import (
	"maps"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// FormatUnknown marks that at least one column group in a segment had an
// unrecorded/empty storage format alongside other groups whose formats are
// known. When every group lacks a recorded format, Statistics.Formats stays
// empty so V1/V2 segments pay zero overhead; when known and unknown groups
// coexist (e.g. a legacy segment extended with a Vortex column group),
// FormatUnknown prevents consumers from treating the partial format list as
// complete coverage of every column group.
const FormatUnknown = "unknown"

// BinlogsHaveAnyFormat reports whether any FieldBinlog carries a known
// non-empty storage format (excluding FormatUnknown), matching the formats
// collected by BuildStatsFromFieldBinlogs.
func BinlogsHaveAnyFormat(binlogs []*datapb.FieldBinlog) bool {
	for _, fb := range binlogs {
		if fmt := strings.TrimSpace(fb.GetFormat()); fmt != "" && fmt != FormatUnknown {
			return true
		}
	}
	return false
}

type quantileEntry struct {
	tsTo uint64
	rows int64
}

// StatisticsCollector accumulates the writes of one growing segment across
// its sync tasks. It lives on the metacache SegmentInfo and is read at flush
// via Publish, which emits the complete cumulative Statistics (every field)
// for the segment. That whole object is shipped on flush and stored wholesale
// by DataCoord's UpdateSegmentStats — no per-field recompute on the receiver.
//
// The collector itself is not persisted, but its output — the cumulative
// Statistics — is persisted on SegmentInfo every flush. On datanode restart
// a recovered growing segment's collector is reseeded from that persisted
// Stats (see NewStatisticsCollectorFromStats), so it resumes accumulating
// exactly where it left off.
//
// BuildStatsFromFieldBinlogs (array derivation) survives only as legacy
// migration and as the receiver's nil-stats fallback (storage V1 /
// pre-Statistics datanodes during rolling upgrade) plus the one-shot
// producers (compaction, import); it is no longer on the normal flush path.
//
// Not safe for concurrent use — the metacache SegmentStats wrapper guards it.
type StatisticsCollector struct {
	numRows              int64
	missingInsertPrefix  bool // recovered rows with no statistics envelope
	logicalWriteBytes    int64
	hasLogicalWriteBytes bool
	logicalWriteInvalid  bool
	insertBinlogSize     int64
	insertBinlogCount    int64
	statsBinlogSize      int64
	deltaBinlogSize      int64
	deltaBinlogCount     int64
	deleteNumRows        int64
	updateNumRows        int64
	deltaTimestampFrom   uint64
	deltaTimestampTo     uint64
	timestampFrom        uint64
	timestampTo          uint64
	nullCounts           map[int64]int64
	// validElementCounts holds the VectorArray fields whose every binlog so
	// far carried a valid element count; validElementUnknown the fields that
	// lost it (see digestValidElementCounts).
	validElementCounts  map[int64]int64
	validElementUnknown map[int64]struct{}
	quantileEntries     []quantileEntry
	columnGroups        map[int64]*datapb.ColumnGroupStatistics
	formats             map[string]struct{}
	hasUnknownFormat    bool
}

// NewStatisticsCollector returns an empty collector.
func NewStatisticsCollector() *StatisticsCollector {
	return &StatisticsCollector{}
}

// NewStatisticsCollectorFromStats reseeds a collector from a previously
// published Statistics — used to restore a growing segment's cumulative state
// on datanode restart from the Stats persisted on SegmentInfo (the binlog
// arrays themselves are not in etcd for V3, but Stats always is). numRows is
// the segment's authoritative row count (Statistics omits the insert row
// count). The persisted TimestampQuantiles are reconstructed as synthetic
// per-bucket entries so post-restart quantiles round-trip and keep
// accumulating as new syncs arrive. A nil stats envelope can cover a nonempty
// historical prefix. In that case future batches cannot establish field totals,
// and existing statistics such as quantiles still start with the first new batch.
func NewStatisticsCollectorFromStats(stats *datapb.Statistics, numRows int64) *StatisticsCollector {
	if stats == nil {
		return &StatisticsCollector{
			missingInsertPrefix: numRows > 0,
			logicalWriteInvalid: numRows > 0,
			hasUnknownFormat:    numRows > 0,
		}
	}
	c := &StatisticsCollector{numRows: numRows, logicalWriteInvalid: numRows > 0}
	c.insertBinlogSize = stats.GetInsertBinlogSize()
	c.insertBinlogCount = stats.GetInsertBinlogCount()
	c.statsBinlogSize = stats.GetStatsBinlogSize()
	c.deltaBinlogSize = stats.GetDeltaBinlogSize()
	c.deltaBinlogCount = stats.GetDeltaBinlogCount()
	c.deleteNumRows = stats.GetDeleteNumRows()
	c.updateNumRows = stats.GetUpdateNumRows()
	c.deltaTimestampFrom = stats.GetDeltaTimestampFrom()
	c.deltaTimestampTo = stats.GetDeltaTimestampTo()
	c.timestampFrom = stats.GetTimestampFrom()
	c.timestampTo = stats.GetTimestampTo()
	if loadResource := stats.GetLoadResource(); loadResource != nil {
		c.columnGroups = make(map[int64]*datapb.ColumnGroupStatistics, len(loadResource.GetColumnGroups()))
		for _, group := range loadResource.GetColumnGroups() {
			c.columnGroups[group.GetGroupId()] = cloneColumnGroup(group)
		}
	}
	if nc := stats.GetNullCounts(); len(nc) > 0 {
		c.nullCounts = make(map[int64]int64, len(nc))
		for f, n := range nc {
			c.nullCounts[f] = n
		}
	}
	if vc := stats.GetValidElementCounts(); len(vc) > 0 {
		c.validElementCounts = make(map[int64]int64, len(vc))
		for f, n := range vc {
			c.validElementCounts[f] = n
		}
	}
	if fmts := stats.GetFormats(); len(fmts) > 0 {
		for _, f := range fmts {
			if f == "" || f == FormatUnknown {
				c.hasUnknownFormat = true
				continue
			}
			if c.formats == nil {
				c.formats = make(map[string]struct{}, len(fmts))
			}
			c.formats[f] = struct{}{}
		}
	} else if stats.GetInsertBinlogCount() > 0 || stats.GetInsertBinlogSize() > 0 ||
		len(stats.GetLoadResource().GetColumnGroups()) > 0 || numRows > 0 {
		c.hasUnknownFormat = true
	}
	// Rebuild quantile buckets from the persisted marks: bucket i carries the
	// rows between the (i-1)th and ith cumulative thresholds, computed the same
	// way quantiles() derives them (int64(mark_i * numRows)). Sizing by the
	// threshold difference — rather than a flat numRows/N that loses the
	// remainder — makes the walk in quantiles() land on each persisted mark
	// exactly (idempotent restore) even when numRows is not divisible by N;
	// new Digest entries append on top.
	if q := stats.GetTimestampQuantiles(); len(q) > 0 && numRows > 0 {
		n := len(q)
		var prev int64
		for i, ts := range q {
			thr := int64(float64(i+1) / float64(n) * float64(numRows))
			rows := thr - prev
			prev = thr
			if rows > 0 {
				c.quantileEntries = append(c.quantileEntries, quantileEntry{tsTo: uint64(ts), rows: rows})
			}
		}
	}
	return c
}

// mergeColumnGroups folds one sync's insert metadata into the current map in
// place. Packed formats use ChildFields to describe a physical column group;
// legacy field binlogs naturally form one group per field.
func mergeColumnGroups(current map[int64]*datapb.ColumnGroupStatistics, inserts map[int64]*datapb.FieldBinlog, firstSync bool) map[int64]*datapb.ColumnGroupStatistics {
	if current == nil {
		current = make(map[int64]*datapb.ColumnGroupStatistics)
	}
	for _, fieldBinlog := range inserts {
		mergeColumnGroup(current, fieldBinlog, firstSync)
	}
	return current
}

func mergeColumnGroup(groups map[int64]*datapb.ColumnGroupStatistics, fieldBinlog *datapb.FieldBinlog, allowFirst bool) {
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
	for i, binlog := range fieldBinlog.GetBinlogs() {
		storagecommon.AccumulateFieldMemorySizes(group, binlog.GetMemorySize(), binlog.GetFieldMemorySizes(), allowFirst && !ok && i == 0)
		group.MemorySize += binlog.GetMemorySize()
	}
}

// BuildLoadResourceStatistics builds deterministic load-estimation metadata
// from final or incremental insert groups. It has no file paths and excludes
// PK Bloom, BM25, and every other stats blob.
func BuildLoadResourceStatistics(inserts []*datapb.FieldBinlog) *datapb.LoadResourceStatistics {
	groupByID := make(map[int64]*datapb.ColumnGroupStatistics, len(inserts))
	for _, fieldBinlog := range inserts {
		mergeColumnGroup(groupByID, fieldBinlog, true)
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

func cloneColumnGroup(group *datapb.ColumnGroupStatistics) *datapb.ColumnGroupStatistics {
	return &datapb.ColumnGroupStatistics{
		GroupId:          group.GetGroupId(),
		FieldIds:         slices.Clone(group.GetFieldIds()),
		MemorySize:       group.GetMemorySize(),
		FieldMemorySizes: maps.Clone(group.GetFieldMemorySizes()),
	}
}

func cloneColumnGroups(groups map[int64]*datapb.ColumnGroupStatistics) map[int64]*datapb.ColumnGroupStatistics {
	if groups == nil {
		return nil
	}
	cloned := make(map[int64]*datapb.ColumnGroupStatistics, len(groups))
	for groupID, group := range groups {
		cloned[groupID] = cloneColumnGroup(group)
	}
	return cloned
}

// Digest folds one sync task's writes into the cumulative state. inserts are
// the sync's insert FieldBinlogs (one per column group), delta its delta
// FieldBinlog (nil if none), statsBlobSize the bloom-filter/BM25 blob bytes
// this sync produced, rows the sync's insert row count, and tsFrom/tsTo the
// batch's insert timestamp range. Every member field of a non-empty insert
// FieldBinlog gets a NullCounts entry (zero included). The coord keeps only
// the entries of nullable fields and VectorArray fields in memory (metacache
// normalizeStats), so the presence contract holds for those fields only: the
// index task reads it for nullable fields, and digestValidElementCounts for
// VectorArray fields once a collector is reseeded from coord stats.
func (c *StatisticsCollector) Digest(
	inserts map[int64]*datapb.FieldBinlog,
	delta *datapb.FieldBinlog,
	statsBlobSize, rows int64,
	tsFrom, tsTo uint64,
) {
	c.DigestWithLogicalWriteBytes(inserts, delta, statsBlobSize, rows, tsFrom, tsTo, nil)
}

// DigestWithLogicalWriteBytes records one sync. logicalWriteBytes, when
// non-nil, carries the scalar logical user payload bytes measured for this
// sync's inserted rows (used only by bulk-import V2 writers; never published
// onto SegmentInfo.Stats).
func (c *StatisticsCollector) DigestWithLogicalWriteBytes(
	inserts map[int64]*datapb.FieldBinlog, delta *datapb.FieldBinlog,
	statsBlobSize, rows int64, tsFrom, tsTo uint64,
	logicalWriteBytes *int64,
) {
	if rows > 0 {
		if logicalWriteBytes == nil || *logicalWriteBytes < 0 {
			c.logicalWriteInvalid = true
			c.hasLogicalWriteBytes = false
			c.logicalWriteBytes = 0
		} else if !c.logicalWriteInvalid {
			if *logicalWriteBytes > math.MaxInt64-c.logicalWriteBytes {
				c.logicalWriteBytes = math.MaxInt64
			} else {
				c.logicalWriteBytes += *logicalWriteBytes
			}
			c.hasLogicalWriteBytes = true
		}
	} else if logicalWriteBytes != nil && *logicalWriteBytes == 0 && !c.logicalWriteInvalid && !c.hasLogicalWriteBytes {
		c.hasLogicalWriteBytes = true
	}
	firstSync := c.numRows == 0 && !c.missingInsertPrefix
	c.numRows += rows
	c.digestValidElementCounts(inserts)
	for _, fb := range inserts {
		if len(fb.GetBinlogs()) == 0 {
			continue
		}
		members := fb.GetChildFields()
		if len(members) == 0 {
			members = []int64{fb.GetFieldID()}
		}
		if c.nullCounts == nil {
			c.nullCounts = make(map[int64]int64)
		}
		for _, f := range members {
			if _, ok := c.nullCounts[f]; !ok {
				c.nullCounts[f] = 0
			}
		}
		for _, l := range fb.GetBinlogs() {
			c.insertBinlogSize += l.GetMemorySize()
			c.insertBinlogCount++
			for f, n := range l.GetFieldNullCounts() {
				c.nullCounts[f] += n
			}
		}
		if fmt := strings.TrimSpace(fb.GetFormat()); fmt != "" && fmt != FormatUnknown {
			if c.formats == nil {
				c.formats = make(map[string]struct{})
			}
			c.formats[fmt] = struct{}{}
		} else {
			c.hasUnknownFormat = true
		}
	}
	if len(inserts) > 0 {
		c.columnGroups = mergeColumnGroups(c.columnGroups, inserts, firstSync)
	}
	c.statsBinlogSize += statsBlobSize
	if delta != nil {
		for _, l := range delta.GetBinlogs() {
			c.deltaBinlogSize += l.GetMemorySize()
			c.deltaBinlogCount++
			c.deleteNumRows += DeleteKeyCount(l)
			c.updateNumRows += l.GetUpdateKeys()
			if f := l.GetTimestampFrom(); f > 0 && (c.deltaTimestampFrom == 0 || f < c.deltaTimestampFrom) {
				c.deltaTimestampFrom = f
			}
			if t := l.GetTimestampTo(); t > c.deltaTimestampTo {
				c.deltaTimestampTo = t
			}
		}
	}
	if tsFrom > 0 && (c.timestampFrom == 0 || tsFrom < c.timestampFrom) {
		c.timestampFrom = tsFrom
	}
	if tsTo > c.timestampTo {
		c.timestampTo = tsTo
	}
	if rows > 0 && tsTo > 0 {
		c.quantileEntries = append(c.quantileEntries, quantileEntry{tsTo: tsTo, rows: rows})
	}
}

// digestValidElementCounts folds one sync's FieldValidElementCounts into the
// collector. It must run before Digest records the sync's fields in
// nullCounts, which it uses to tell whether a field already has data. A
// field keeps a count only while every binlog of it carried one: a field
// with data from before counts were recorded, or a binlog without the
// entry, makes the count unknown for good, so a partial sum is never
// published.
func (c *StatisticsCollector) digestValidElementCounts(inserts map[int64]*datapb.FieldBinlog) {
	for _, fb := range inserts {
		if len(fb.GetBinlogs()) == 0 {
			continue
		}
		members := fb.GetChildFields()
		if len(members) == 0 {
			members = []int64{fb.GetFieldID()}
		}
		for _, f := range members {
			if _, ok := c.validElementUnknown[f]; ok {
				continue
			}
			counted, missing := int64(0), 0
			for _, l := range fb.GetBinlogs() {
				n, ok := l.GetFieldValidElementCounts()[f]
				if !ok {
					missing++
					continue
				}
				counted += n
			}
			_, known := c.validElementCounts[f]
			// Reseeded coord stats keep this key for VectorArray fields
			// even when not nullable (see Digest).
			_, hadData := c.nullCounts[f]
			switch {
			case missing == len(fb.GetBinlogs()) && !known:
				// Not a counted VectorArray field (or never counted).
				continue
			case missing > 0 || (!known && hadData):
				if c.validElementUnknown == nil {
					c.validElementUnknown = make(map[int64]struct{})
				}
				c.validElementUnknown[f] = struct{}{}
				delete(c.validElementCounts, f)
			default:
				if c.validElementCounts == nil {
					c.validElementCounts = make(map[int64]int64)
				}
				c.validElementCounts[f] += counted
			}
		}
	}
}

// LogicalWriteBytes returns the cumulative scalar logical write bytes measured
// across all digested batches, or (0, false) if any non-empty batch lacked a
// valid measurement or no batch was measured.
func (c *StatisticsCollector) LogicalWriteBytes() (int64, bool) {
	if c.logicalWriteInvalid || !c.hasLogicalWriteBytes {
		return 0, false
	}
	return c.logicalWriteBytes, true
}

// Publish returns the cumulative Statistics digested so far, or nil if nothing
// has been digested. No scaling — the value reflects exactly what the collector
// has seen.
func (c *StatisticsCollector) Publish() *datapb.Statistics {
	if c.numRows == 0 && c.deltaBinlogCount == 0 && c.statsBinlogSize == 0 && c.insertBinlogCount == 0 && c.columnGroups == nil {
		return nil
	}
	var nullCounts map[int64]int64
	if len(c.nullCounts) > 0 {
		nullCounts = make(map[int64]int64, len(c.nullCounts))
		for f, n := range c.nullCounts {
			nullCounts[f] = n
		}
	}
	var validElementCounts map[int64]int64
	if len(c.validElementCounts) > 0 {
		validElementCounts = make(map[int64]int64, len(c.validElementCounts))
		for f, n := range c.validElementCounts {
			validElementCounts[f] = n
		}
	}
	var formats []string
	if len(c.formats) > 0 {
		formats = make([]string, 0, len(c.formats)+1)
		for f := range c.formats {
			formats = append(formats, f)
		}
		if c.hasUnknownFormat {
			formats = append(formats, FormatUnknown)
		}
		slices.Sort(formats)
	}
	stats := &datapb.Statistics{
		InsertBinlogSize:   c.insertBinlogSize,
		InsertBinlogCount:  c.insertBinlogCount,
		StatsBinlogSize:    c.statsBinlogSize,
		DeltaBinlogSize:    c.deltaBinlogSize,
		DeltaBinlogCount:   c.deltaBinlogCount,
		DeleteNumRows:      c.deleteNumRows,
		UpdateNumRows:      c.updateNumRows,
		DeltaTimestampFrom: c.deltaTimestampFrom,
		DeltaTimestampTo:   c.deltaTimestampTo,
		TimestampFrom:      c.timestampFrom,
		TimestampTo:        c.timestampTo,
		NullCounts:         nullCounts,
		ValidElementCounts: validElementCounts,
		TimestampQuantiles: c.quantiles(),
		Formats:            formats,
	}
	if c.columnGroups != nil {
		groups := make([]*datapb.ColumnGroupStatistics, 0, len(c.columnGroups))
		for _, group := range c.columnGroups {
			cloned := cloneColumnGroup(group)
			slices.Sort(cloned.FieldIds)
			groups = append(groups, cloned)
		}
		sort.Slice(groups, func(i, j int) bool {
			return groups[i].GetGroupId() < groups[j].GetGroupId()
		})
		stats.LoadResource = &datapb.LoadResourceStatistics{ColumnGroups: groups}
	}
	return stats
}

// quantiles picks the 20/40/60/80/100% TimestampTo marks over the digested
// rows (entries are in sync order; timestamps are roughly monotonic within a
// growing segment).
func (c *StatisticsCollector) quantiles() []int64 {
	if len(c.quantileEntries) == 0 || c.numRows == 0 {
		return nil
	}
	marks := []float64{0.2, 0.4, 0.6, 0.8, 1.0}
	out := make([]int64, len(marks))
	mi := 0
	var cum int64
	for _, e := range c.quantileEntries {
		cum += e.rows
		for mi < len(marks) && cum >= int64(marks[mi]*float64(c.numRows)) {
			out[mi] = int64(e.tsTo)
			mi++
		}
	}
	for ; mi < len(marks); mi++ {
		out[mi] = int64(c.timestampTo)
	}
	return out
}

// Clone returns a deep copy of the collector. Used by the metacache
// SegmentStats wrapper to share the accumulator by pointer across Clone().
func (c *StatisticsCollector) Clone() *StatisticsCollector {
	cp := *c
	if c.nullCounts != nil {
		cp.nullCounts = make(map[int64]int64, len(c.nullCounts))
		for f, n := range c.nullCounts {
			cp.nullCounts[f] = n
		}
	}
	if c.validElementCounts != nil {
		cp.validElementCounts = make(map[int64]int64, len(c.validElementCounts))
		for f, n := range c.validElementCounts {
			cp.validElementCounts[f] = n
		}
	}
	if c.validElementUnknown != nil {
		cp.validElementUnknown = make(map[int64]struct{}, len(c.validElementUnknown))
		for f := range c.validElementUnknown {
			cp.validElementUnknown[f] = struct{}{}
		}
	}
	if c.quantileEntries != nil {
		cp.quantileEntries = append([]quantileEntry(nil), c.quantileEntries...)
	}
	cp.columnGroups = cloneColumnGroups(c.columnGroups)
	if c.formats != nil {
		cp.formats = make(map[string]struct{}, len(c.formats))
		for f := range c.formats {
			cp.formats[f] = struct{}{}
		}
	}
	return &cp
}

// BuildStatsFromFieldBinlogs reconstructs a datapb.Statistics from the
// cumulative FieldBinlog arrays. Used by the DataCoord side as the legacy or
// nil-stats fallback when the writer didn't ship Statistics directly.
//
// TimestampQuantiles is approximated from binlog-level TimestampTo
// weighted by EntriesNum: walk the (first field's) binlogs sorted by
// TimestampTo and pick the 20/40/60/80/100 cumulative-rowcount marks.
// This treats every row in a binlog as sharing the file's TimestampTo
// (upward bias) — a best-effort approximation for V2; the live collector
// produces row-level quantiles.
func BuildStatsFromFieldBinlogs(binlogs, statslogs, bm25logs, deltalogs []*datapb.FieldBinlog) *datapb.Statistics {
	s := &datapb.Statistics{}

	// TimestampFrom (min) and TimestampTo (max) come from iterating every
	// FieldBinlog's binlogs: the same row writes the same timestamp across
	// every field, so min/max are stable regardless of how many fields we
	// scan. Iterating all fields ensures we don't lose data on test fixtures
	// that split per-flush files across separate FieldBinlogs.
	var tsFrom uint64 = math.MaxUint64
	var tsTo uint64
	var nullCounts map[int64]int64
	var formatSet map[string]struct{}
	hasUnknownFormat := false
	for _, fb := range binlogs {
		if fmt := strings.TrimSpace(fb.GetFormat()); fmt != "" && fmt != FormatUnknown {
			if formatSet == nil {
				formatSet = make(map[string]struct{})
			}
			formatSet[fmt] = struct{}{}
		} else if len(fb.GetBinlogs()) > 0 {
			// Match StatisticsCollector: empty FieldBinlog placeholders without
			// binlogs do not mark the segment as having an unknown-format group.
			// Explicit non-empty formats on empty binlog slices remain collected
			// for #52388 compatibility.
			hasUnknownFormat = true
		}
		if len(fb.GetBinlogs()) == 0 {
			continue
		}
		// Completion rule: every member field of a non-empty FieldBinlog is
		// physically present in the segment, so it must have a NullCounts
		// entry even when the binlogs carry no FieldNullCounts metadata
		// (storage V1 and pre-#46903 binlogs). Packed formats list members
		// in ChildFields; V1 uses FieldID directly. Pre-ChildFields packed
		// binlogs also take the FieldID fallback: their vector/text groups
		// used GroupID == fieldID, so the seeded entry is still the right
		// key for the nullable-vector consumers of this invariant.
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
		formats := make([]string, 0, len(formatSet)+1)
		for f := range formatSet {
			formats = append(formats, f)
		}
		if hasUnknownFormat {
			formats = append(formats, FormatUnknown)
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
	AccumulateDeltaStatistics(s, deltalogs)
	if len(binlogs) > 0 {
		s.LoadResource = BuildLoadResourceStatistics(binlogs)
	}

	if len(binlogs) > 0 {
		type tsEntry struct {
			ts      int64
			entries int64
		}
		var tsEntries []tsEntry
		var totalEntries int64
		// First-field binlogs alone — every field shares the same per-file
		// row counts and timestamps, matching segmentutil.CalcRowCountFromBinLog.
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

// VectorArrayValidElementCount returns the number of valid elements of a
// VectorArray (ArrayOfVector) column: the elements of its non-null rows,
// without null elements of an element-nullable field. ok is false when col
// is not the list layout VectorArray columns use.
func VectorArrayValidElementCount(col arrow.Array) (int64, bool) {
	list, ok := col.(*array.List)
	if !ok {
		return 0, false
	}
	values := list.ListValues()
	hasNullElements := values.NullN() > 0
	var count int64
	for i := 0; i < list.Len(); i++ {
		if list.IsNull(i) {
			continue
		}
		start, end := list.ValueOffsets(i)
		if !hasNullElements {
			count += end - start
			continue
		}
		for j := start; j < end; j++ {
			if values.IsValid(int(j)) {
				count++
			}
		}
	}
	return count, true
}

// CollectVectorArrayValidElements adds the valid element counts of the
// VectorArray fields of schema found in r to counts. A field whose column
// cannot be counted moves to unknown and is never counted again, so no
// binlog reports a partial count. Both maps are created on demand and
// returned.
func CollectVectorArrayValidElements(schema *schemapb.CollectionSchema, r Record,
	counts map[FieldID]int64, unknown map[FieldID]struct{},
) (map[FieldID]int64, map[FieldID]struct{}) {
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		if !typeutil.IsVectorArrayType(field.GetDataType()) {
			continue
		}
		fieldID := field.GetFieldID()
		if _, ok := unknown[fieldID]; ok {
			continue
		}
		col := r.Column(fieldID)
		if col == nil {
			continue
		}
		if counts == nil {
			counts = make(map[FieldID]int64)
		}
		n, ok := VectorArrayValidElementCount(col)
		if !ok {
			if unknown == nil {
				unknown = make(map[FieldID]struct{})
			}
			unknown[fieldID] = struct{}{}
			delete(counts, fieldID)
			continue
		}
		counts[fieldID] += n
	}
	return counts, unknown
}

// ColumnGroupValidElementCounts returns the entries of counts for the fields
// of columnGroup, or nil when it has none.
func ColumnGroupValidElementCounts(columnGroup storagecommon.ColumnGroup, counts map[FieldID]int64) map[int64]int64 {
	var result map[int64]int64
	for _, fieldID := range columnGroup.Fields {
		if n, ok := counts[fieldID]; ok {
			if result == nil {
				result = make(map[int64]int64)
			}
			result[fieldID] = n
		}
	}
	return result
}

// buildValidElementCounts sums FieldValidElementCounts over binlogs. A field
// gets an entry only when every binlog of every FieldBinlog that holds it
// carries one; otherwise its count is unknown and it is left out.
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

// DeleteKeyCount returns the logical delete count for legacy and typed delta files.
func DeleteKeyCount(binlog *datapb.Binlog) int64 {
	if binlog.GetUpdateKeys() > 0 {
		return 0
	}
	return binlog.GetEntriesNum()
}

// AccumulateDeltaStatistics adds physical file size/count and logical DELETE/UPDATE counts
// for the supplied deltalogs, preserving previously observed timestamp bounds.
func AccumulateDeltaStatistics(s *datapb.Statistics, deltalogs []*datapb.FieldBinlog) {
	for _, fb := range deltalogs {
		for _, file := range fb.GetBinlogs() {
			s.DeltaBinlogSize += file.GetMemorySize()
			s.DeleteNumRows += DeleteKeyCount(file)
			s.UpdateNumRows += file.GetUpdateKeys()
			s.DeltaBinlogCount++
			if ts := file.GetTimestampFrom(); ts > 0 && (s.DeltaTimestampFrom == 0 || ts < s.DeltaTimestampFrom) {
				s.DeltaTimestampFrom = ts
			}
			s.DeltaTimestampTo = max(s.DeltaTimestampTo, file.GetTimestampTo())
		}
	}
}
