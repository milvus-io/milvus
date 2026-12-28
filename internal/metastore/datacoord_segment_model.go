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

package metastore

import (
	"context"
	"reflect"
	"strings"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segmentutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// A segment is stored as one record without its binlogs, and, for a V2
// segment, one record per field and binlog kind (insert, delta, stats,
// BM25 stats). A V3 segment (one with a manifest) keeps its binlogs in the
// manifest and stores the record alone; the binlog types exist for V2
// segments only.

// SegmentType is the model type of segment records, values of
// *datapb.SegmentInfo stored without their binlogs at
// datacoord-meta/s/{collectionID}/{partitionID}/{segmentID}. A save writes
// the record alone; AddSegment and AlterSegments write the binlogs too.
var SegmentType = RegisterModelType(ModelType{
	Root:   "datacoord-meta/s",
	Depth:  3,
	GoType: reflect.TypeOf((*datapb.SegmentInfo)(nil)),
	Coordinate: func(v any) []string {
		s := v.(*datapb.SegmentInfo)
		return []string{id(s.GetCollectionID()), id(s.GetPartitionID()), id(s.GetID())}
	},
	Marshal: func(v any) ([]byte, error) {
		segment := v.(*datapb.SegmentInfo)
		record := proto.Clone(segment).(*datapb.SegmentInfo)
		record.Binlogs, record.Deltalogs, record.Statslogs, record.Bm25Statslogs = nil, nil, nil, nil
		// Row-count reconciliation is V2-only (any segment with a manifest
		// carries an authoritative row count). Clearing stats file-path slices
		// and skipping V2 stats path transforms requires both StorageV3 and a
		// non-empty ManifestPath, matching metacache and GC ownership checks.
		if !isV3Segment(segment) {
			segmentutil.ReCalcRowCount(segment, record)
		}
		hasTextFiles := hasTextStatsFiles(record.GetTextStatsLogs())
		hasJSONFiles := hasJSONKeyStatsFiles(record.GetJsonKeyStats())
		if hasTextFiles || hasJSONFiles {
			if basePath, ok := committedV3ManifestBasePath(segment); ok {
				clearV3ManifestOwnedStatsFiles(record, basePath)
			} else {
				if hasTextFiles {
					metautil.ExtractTextLogFilenames(record.GetTextStatsLogs())
				}
				if hasJSONFiles {
					metautil.ExtractJSONKeyStatsRelativePaths(record.GetJsonKeyStats())
				}
			}
		}
		value, err := proto.Marshal(record)
		if err != nil {
			return nil, merr.WrapErrSerializationFailed(err, "marshal segment: %d", segment.GetID())
		}
		return value, nil
	},
	Unmarshal: func(_ []string, value []byte) (any, error) {
		segment := &datapb.SegmentInfo{}
		if err := proto.Unmarshal(value, segment); err != nil {
			return nil, merr.WrapErrDataIntegrity(err, "failed to unmarshal datapb.SegmentInfo")
		}
		if hasTextStatsFiles(segment.GetTextStatsLogs()) || hasJSONKeyStatsFiles(segment.GetJsonKeyStats()) {
			if basePath, ok := committedV3ManifestBasePath(segment); ok {
				clearV3ManifestOwnedStatsFiles(segment, basePath)
			} else {
				// JsonKeyStats.Files stay relative; callers rebuild full paths with
				// the segment's base path. Text log paths need the chunk manager
				// root: ListSegments rebuilds them.
				metautil.ExtractJSONKeyStatsRelativePaths(segment.GetJsonKeyStats())
			}
		}
		return segment, nil
	},
})

func isV3Segment(segment *datapb.SegmentInfo) bool {
	return segment.GetManifestPath() != ""
}

// committedV3ManifestBasePath returns the committed V3 manifest base path when
// segment carries StorageV3 and a valid committed revision (non-blank base_path
// and ver > ManifestEarliest), matching metacache and GC ownership checks.
func committedV3ManifestBasePath(segment *datapb.SegmentInfo) (string, bool) {
	if segment.GetStorageVersion() != storage.StorageV3 {
		return "", false
	}
	return storagev2.CommittedManifestBasePath(segment.GetManifestPath())
}

// isV3ManifestSegment reports whether segment carries a committed V3 manifest
// revision (non-blank base_path and ver > ManifestEarliest) whose stats files
// are manifest-owned and cleaned by V3 prefix GC (matching metacache and GC).
func isV3ManifestSegment(segment *datapb.SegmentInfo) bool {
	_, ok := committedV3ManifestBasePath(segment)
	return ok
}

func hasTextStatsFiles(logs map[int64]*datapb.TextIndexStats) bool {
	for _, stats := range logs {
		if len(stats.GetFiles()) > 0 {
			return true
		}
	}
	return false
}

func hasJSONKeyStatsFiles(logs map[int64]*datapb.JsonKeyStats) bool {
	for _, stats := range logs {
		if len(stats.GetFiles()) > 0 {
			return true
		}
	}
	return false
}

func bareTextStatsEntries(logs map[int64]*datapb.TextIndexStats) map[int64]*datapb.TextIndexStats {
	var bare map[int64]*datapb.TextIndexStats
	for fieldID, stats := range logs {
		for _, f := range stats.GetFiles() {
			if f != "" && !strings.ContainsRune(f, '/') {
				if bare == nil {
					bare = make(map[int64]*datapb.TextIndexStats)
				}
				bare[fieldID] = stats
				break
			}
		}
	}
	return bare
}

// clearV3ManifestOwnedStatsFiles drops unused file-path slices from V3
// TextStatsLogs and JsonKeyStats entries whose paths are manifest-owned (under
// <basePath>/_stats/ or clean V3-relative names), while preserving legacy
// external non-manifest paths so snapshot writers fall back to Avro instead of
// dropping external references.
func clearV3ManifestOwnedStatsFiles(segment *datapb.SegmentInfo, basePath string) {
	for fieldID, stats := range segment.GetTextStatsLogs() {
		if stats != nil && storagev2.IsManifestOwnedStatsFiles(basePath, storagev2.TextIndexStatPrefix, fieldID, stats.GetFiles()) {
			stats.Files = nil
		}
	}
	for fieldID, stats := range segment.GetJsonKeyStats() {
		if stats != nil && storagev2.IsManifestOwnedStatsFiles(basePath, storagev2.JSONKeyStatPrefix, fieldID, stats.GetFiles()) {
			stats.Files = nil
		}
	}
}

// SegmentBinlog is the binlogs of one field of a V2 segment, of one kind.
// The FieldBinlog carries log IDs only, no paths.
type SegmentBinlog struct {
	CollectionID int64
	PartitionID  int64
	SegmentID    int64
	Binlog       *datapb.FieldBinlog
}

// The Go types of the four binlog kinds, one model type each.
type (
	InsertBinlog SegmentBinlog
	DeltaBinlog  SegmentBinlog
	StatsBinlog  SegmentBinlog
	BM25Binlog   SegmentBinlog
)

// binlogKind is one kind of V2 segment binlog: its model type, how its
// values wrap a SegmentBinlog, and the SegmentInfo field it fills.
type binlogKind struct {
	t      *ModelType
	wrap   func(SegmentBinlog) any
	unwrap func(any) SegmentBinlog
	of     func(*BinlogsIncrement) []*datapb.FieldBinlog
	get    func(*datapb.SegmentInfo) []*datapb.FieldBinlog
	set    func(*datapb.SegmentInfo, []*datapb.FieldBinlog)
}

// binlogKinds lists the binlog kinds in the order of SegmentInfo's fields.
var binlogKinds = []*binlogKind{
	newBinlogKind("datacoord-meta/binlog",
		func(b SegmentBinlog) any { v := InsertBinlog(b); return &v },
		func(v any) SegmentBinlog { return SegmentBinlog(*v.(*InsertBinlog)) },
		(*BinlogsIncrement).GetUpdateBinlogs, (*datapb.SegmentInfo).GetBinlogs,
		func(s *datapb.SegmentInfo, b []*datapb.FieldBinlog) { s.Binlogs = b }),
	newBinlogKind("datacoord-meta/deltalog",
		func(b SegmentBinlog) any { v := DeltaBinlog(b); return &v },
		func(v any) SegmentBinlog { return SegmentBinlog(*v.(*DeltaBinlog)) },
		(*BinlogsIncrement).GetUpdateDeltalogs, (*datapb.SegmentInfo).GetDeltalogs,
		func(s *datapb.SegmentInfo, b []*datapb.FieldBinlog) { s.Deltalogs = b }),
	newBinlogKind("datacoord-meta/statslog",
		func(b SegmentBinlog) any { v := StatsBinlog(b); return &v },
		func(v any) SegmentBinlog { return SegmentBinlog(*v.(*StatsBinlog)) },
		(*BinlogsIncrement).GetUpdateStatslogs, (*datapb.SegmentInfo).GetStatslogs,
		func(s *datapb.SegmentInfo, b []*datapb.FieldBinlog) { s.Statslogs = b }),
	newBinlogKind("datacoord-meta/bm25log",
		func(b SegmentBinlog) any { v := BM25Binlog(b); return &v },
		func(v any) SegmentBinlog { return SegmentBinlog(*v.(*BM25Binlog)) },
		(*BinlogsIncrement).GetUpdateBm25Statslogs, (*datapb.SegmentInfo).GetBm25Statslogs,
		func(s *datapb.SegmentInfo, b []*datapb.FieldBinlog) { s.Bm25Statslogs = b }),
}

// The binlog model types, stored at
// datacoord-meta/{binlog,deltalog,statslog,bm25log}/{collectionID}/{partitionID}/{segmentID}/{fieldID}.
var (
	InsertBinlogType = binlogKinds[0].t
	DeltaBinlogType  = binlogKinds[1].t
	StatsBinlogType  = binlogKinds[2].t
	BM25BinlogType   = binlogKinds[3].t
)

func newBinlogKind(root string, wrap func(SegmentBinlog) any, unwrap func(any) SegmentBinlog,
	of func(*BinlogsIncrement) []*datapb.FieldBinlog,
	get func(*datapb.SegmentInfo) []*datapb.FieldBinlog,
	set func(*datapb.SegmentInfo, []*datapb.FieldBinlog),
) *binlogKind {
	return &binlogKind{t: registerBinlogType(root, wrap, unwrap), wrap: wrap, unwrap: unwrap, of: of, get: get, set: set}
}

func registerBinlogType(root string, wrap func(SegmentBinlog) any, unwrap func(any) SegmentBinlog) *ModelType {
	return RegisterModelType(ModelType{
		Root:   root,
		Depth:  4,
		GoType: reflect.TypeOf(wrap(SegmentBinlog{})),
		Coordinate: func(v any) []string {
			b := unwrap(v)
			return []string{id(b.CollectionID), id(b.PartitionID), id(b.SegmentID), id(b.Binlog.GetFieldID())}
		},
		Marshal: func(v any) ([]byte, error) {
			b := unwrap(v)
			for _, log := range b.Binlog.GetBinlogs() {
				if log.GetLogID() == 0 {
					return nil, merr.WrapErrServiceInternalMsg("invalid log id, binlog:%v", log)
				}
				if log.GetLogPath() != "" {
					return nil, merr.WrapErrServiceInternalMsg("fieldBinlog no need to store logpath, binlog:%v", log)
				}
			}
			value, err := proto.Marshal(b.Binlog)
			if err != nil {
				return nil, merr.WrapErrSerializationFailed(err, "marshal binlogs failed, collectionID:%d, segmentID:%d, fieldID:%d",
					b.CollectionID, b.SegmentID, b.Binlog.GetFieldID())
			}
			return value, nil
		},
		Unmarshal: func(coordinate []string, value []byte) (any, error) {
			fieldBinlog := &datapb.FieldBinlog{}
			if err := proto.Unmarshal(value, fieldBinlog); err != nil {
				return nil, merr.WrapErrDataIntegrity(err, "failed to unmarshal datapb.FieldBinlog")
			}
			// Binlogs of segments before v2.4.3 have no memory size.
			for _, log := range fieldBinlog.GetBinlogs() {
				if log.GetMemorySize() == 0 {
					log.MemorySize = log.GetLogSize()
				}
			}
			ids, err := parseIDs(coordinate, 3)
			if err != nil || len(coordinate) != 4 {
				return nil, merr.WrapErrDataIntegrityMsg("parse binlog key failed, coordinate:%v", coordinate)
			}
			return wrap(SegmentBinlog{CollectionID: ids[0], PartitionID: ids[1], SegmentID: ids[2], Binlog: fieldBinlog}), nil
		},
	})
}

// UpdateSegment returns an UpdateAction that rewrites the record of seg,
// leaving its binlogs as stored.
func UpdateSegment(seg *datapb.SegmentInfo) UpdateAction {
	return save(seg)
}

// segmentBinlogActions returns the UpdateActions that write the binlogs of
// increments and those that remove the binlogs of their dropped fields. A
// V3 segment keeps its binlogs in its manifest and writes none.
func segmentBinlogActions(increments ...BinlogsIncrement) (saves, removals []UpdateAction) {
	for i := range increments {
		inc := &increments[i]
		seg := inc.Segment
		if isV3Segment(seg) {
			continue
		}
		for _, fieldID := range inc.DroppedBinlogFieldIDs {
			removals = append(removals, drop(&InsertBinlog{
				CollectionID: seg.GetCollectionID(), PartitionID: seg.GetPartitionID(), SegmentID: seg.GetID(),
				Binlog: &datapb.FieldBinlog{FieldID: fieldID},
			}))
		}
		for _, kind := range binlogKinds {
			for _, fieldBinlog := range kind.of(inc) {
				saves = append(saves, save(kind.wrap(SegmentBinlog{
					CollectionID: seg.GetCollectionID(), PartitionID: seg.GetPartitionID(), SegmentID: seg.GetID(),
					Binlog: fieldBinlog,
				})))
			}
		}
	}
	return saves, removals
}

// AddSegment returns the UpdateActions that persist a new segment: its
// binlogs, then its record.
func AddSegment(seg *datapb.SegmentInfo) []UpdateAction {
	saves, _ := segmentBinlogActions(BinlogsIncrement{Segment: seg})
	return append(saves, save(seg))
}

// AlterSegments persists segments and the binlog increments in one Update,
// ordered as AlterSegmentActions orders them.
func AlterSegments(ctx context.Context, c GenericCatalog, segments []*datapb.SegmentInfo, increments ...BinlogsIncrement) error {
	actions, err := AlterSegmentActions(ctx, c, segments, increments...)
	if err != nil {
		return err
	}
	return c.Update(ctx, actions...)
}

// AlterSegmentActions returns the UpdateActions that persist segments and
// the binlog increments, in the order a chunked write must keep: the binlogs
// first; then the records, those of retiring segments (dropped by
// compaction) last, so a crash between chunks never leaves an input retired
// before its output or targets landed (a retired L0 is also no longer
// counted as a gap by other completions); then the removals of dropped
// binlog fields.
//
// A dropped V2 segment whose binlogs are not stored (it predates their
// separate records) also gets its binlogs written, for GC; finding that out
// reads the catalog.
func AlterSegmentActions(ctx context.Context, c GenericCatalog, segments []*datapb.SegmentInfo, increments ...BinlogsIncrement) ([]UpdateAction, error) {
	var binlogs []UpdateAction
	for _, seg := range segments {
		if seg.GetState() != commonpb.SegmentState_Dropped || isV3Segment(seg) {
			continue
		}
		stored, err := hasSegmentBinlogs(ctx, c, seg)
		if err != nil {
			return nil, err
		}
		if !stored {
			saves, _ := segmentBinlogActions(BinlogsIncrement{Segment: seg})
			binlogs = append(binlogs, saves...)
		}
	}
	saves, removals := segmentBinlogActions(increments...)
	actions := append(binlogs, saves...)
	for _, retiring := range []bool{false, true} {
		for _, seg := range segments {
			if isRetiring(seg) == retiring {
				actions = append(actions, save(seg))
			}
		}
	}
	return append(actions, removals...), nil
}

func isRetiring(segment *datapb.SegmentInfo) bool {
	return segment.GetState() == commonpb.SegmentState_Dropped && segment.GetCompacted()
}

// hasSegmentBinlogs reports whether any insert, delta or stats binlog of
// seg is stored.
func hasSegmentBinlogs(ctx context.Context, c GenericCatalog, seg *datapb.SegmentInfo) (bool, error) {
	for _, t := range []*ModelType{InsertBinlogType, DeltaBinlogType, StatsBinlogType} {
		if has, err := hasAny(ctx, c, t, segmentPrefix(seg)); err != nil || has {
			return has, err
		}
	}
	return false, nil
}

// segmentPrefix is the coordinate prefix of seg's binlogs.
func segmentPrefix(seg *datapb.SegmentInfo) []string {
	return []string{id(seg.GetCollectionID()), id(seg.GetPartitionID()), id(seg.GetID())}
}

// DropSegment removes the record and the binlogs of seg: the binlogs
// first, so a crash between the two leaves the record for GC to retry.
func DropSegment(ctx context.Context, c GenericCatalog, seg *datapb.SegmentInfo) error {
	subtrees := make([]UpdateAction, 0, len(binlogKinds))
	for _, kind := range binlogKinds {
		subtrees = append(subtrees, dropSubtree(kind.t, segmentPrefix(seg)...))
	}
	if err := c.Update(ctx, subtrees...); err != nil {
		return err
	}
	return c.Update(ctx, drop(&datapb.SegmentInfo{
		ID: seg.GetID(), CollectionID: seg.GetCollectionID(), PartitionID: seg.GetPartitionID(),
	}))
}

// ListSegments returns the segments of collectionID with their binlogs.
// Text index log paths are rebuilt under rootPath, the chunk manager root.
func ListSegments(ctx context.Context, c GenericCatalog, collectionID int64, rootPath string) ([]*datapb.SegmentInfo, error) {
	prefix := []string{id(collectionID)}
	var segments []*datapb.SegmentInfo
	logs := make([]map[int64][]*datapb.FieldBinlog, len(binlogKinds))
	group, gctx := errgroup.WithContext(ctx)
	group.Go(func() (err error) {
		segments, err = ListValues[*datapb.SegmentInfo](gctx, c, SegmentType, prefix)
		return err
	})
	for i, kind := range binlogKinds {
		group.Go(func() error {
			listed, err := c.List(gctx, kind.t, prefix, ListOptions{})
			if err != nil {
				return err
			}
			bySegment := make(map[int64][]*datapb.FieldBinlog)
			for _, v := range listed.Values {
				b := kind.unwrap(v)
				bySegment[b.SegmentID] = append(bySegment[b.SegmentID], b.Binlog)
			}
			logs[i] = bySegment
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	for _, segment := range segments {
		for i, kind := range binlogKinds {
			if len(kind.get(segment)) == 0 {
				kind.set(segment, logs[i][segment.GetID()])
			}
			if err := binlog.CompressFieldBinlogs(kind.get(segment)); err != nil {
				return nil, err
			}
		}
		if hasTextStatsFiles(segment.GetTextStatsLogs()) {
			if !isV3ManifestSegment(segment) {
				// Restore full paths for text index logs (compatible with old
				// versions).
				metautil.BuildTextLogPaths(rootPath, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID(),
					segment.GetTextStatsLogs())
			} else if bareOnly := bareTextStatsEntries(segment.GetTextStatsLogs()); len(bareOnly) > 0 {
				// Expand legacy baseline-encoded bare basenames preserved by
				// Unmarshal back to their full text_log/... paths so
				// normalizeWith and CanInlineV3Segment preserve Avro fallback.
				metautil.BuildTextLogPaths(rootPath, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID(), bareOnly)
			}
		}
	}
	return segments, nil
}

// BinlogsIncrement is the binlog change of one segment to persist: the
// binlog kinds of Segment that UpdateMask does not exclude are written,
// and the insert binlogs of DroppedBinlogFieldIDs are removed. A V3
// segment keeps its binlogs in its manifest and writes none.
type BinlogsIncrement struct {
	Segment    *datapb.SegmentInfo
	UpdateMask BinlogsUpdateMask
	// DroppedBinlogFieldIDs lists FieldBinlog.FieldID values whose insert
	// binlog records must be removed. Saves only upsert; without explicit
	// removal, ListSegments will resurrect the zombie entry on restart. Used by operators (e.g. V2 column-group backfill commit)
	// that structurally drop a FieldBinlog from segment.Binlogs.
	DroppedBinlogFieldIDs []int64
}

type BinlogsUpdateMask struct {
	WithoutBinlogs       bool // if true, the binlogs will not be updated
	WithoutDeltalogs     bool // if true, the deltalogs will not be updated
	WithoutStatslogs     bool // if true, the statslogs will not be updated
	WithoutBm25Statslogs bool // if true, the bm25 statslogs will not be updated
}

func (m *BinlogsIncrement) GetUpdateBinlogs() []*datapb.FieldBinlog {
	if m.UpdateMask.WithoutBinlogs {
		return nil
	}
	return m.cloneBinlogs(m.Segment.GetBinlogs())
}

func (m *BinlogsIncrement) GetUpdateDeltalogs() []*datapb.FieldBinlog {
	if m.UpdateMask.WithoutDeltalogs {
		return nil
	}
	return m.cloneBinlogs(m.Segment.GetDeltalogs())
}

func (m *BinlogsIncrement) GetUpdateStatslogs() []*datapb.FieldBinlog {
	if m.UpdateMask.WithoutStatslogs {
		return nil
	}
	return m.cloneBinlogs(m.Segment.GetStatslogs())
}

func (m *BinlogsIncrement) GetUpdateBm25Statslogs() []*datapb.FieldBinlog {
	if m.UpdateMask.WithoutBm25Statslogs {
		return nil
	}
	return m.cloneBinlogs(m.Segment.GetBm25Statslogs())
}

func (m *BinlogsIncrement) cloneBinlogs(binlogs []*datapb.FieldBinlog) []*datapb.FieldBinlog {
	res := make([]*datapb.FieldBinlog, len(binlogs))
	for i, binlog := range binlogs {
		res[i] = proto.Clone(binlog).(*datapb.FieldBinlog)
	}
	return res
}
