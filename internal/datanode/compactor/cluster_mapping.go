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
	"os"
	"path/filepath"
	"sync"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/ipc"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

const (
	maxTwoTierCoarseBuckets     = 16
	maxDirectConcurrentWriters  = 32
	twoTierSpillFlushThresholdB = 8 * 1024 * 1024 // 8 MiB per coarse bucket buffer
)

// cachedShuffleSeg stores compact 12B/row (int64 dstGID + int32 dstCID) assignments
// computed during Window 0 when non-Two-Tier windowed fallback runs.
type cachedShuffleSeg struct {
	groups     []int64
	clusterIDs []int32
}

// stableMapping holds immutable routing and delta-accounting state for ClusterShuffleCompaction.
// Under the converged v3 architecture, ClusterShuffleCompaction routes rows strictly to writable
// groups/centroids of plan.route_snapshot using process-cached HeadIndex + BitsetView (Vector)
// or ScalarClusterSpec.ranges binary search (Scalar), isolating Vector NULL and COSINE zero-norm
// rows into G_special.
type stableMapping struct {
	isScalar        bool
	scope           *clusteringpb.ClusterScope
	snapshot        *clusterutil.Snapshot
	snapshotMeta    *clusteringpb.ClusterStatsSnapshot
	snapshotVersion int64
	specialGID      int64
	scalarNullGID   int64
	writableGIDs    []int64
	groups          map[int64]*ClusterBuffer
	scalarRanges    []*clusteringpb.ScalarGroupRange

	// Vector HeadIndex + BitsetView routing + lazy col-7 linear fallback
	cmAdapter       storage.ChunkManager
	headLease       *clusteringindex.CachedHeadLease
	topo            *clusterutil.VectorTopology
	disableBitset   []byte
	centroidsFile   string
	centroidsSize   int64
	fallbackOnce    sync.Once
	fallbackVectors []float32
	fallbackErr     error

	vecByteWidth   int
	shuffleCache   map[int64]*cachedShuffleSeg
	expectedRef    *clusteringpb.ClusterSnapshotRef
	l2Mu           sync.Mutex
	windowTracking bool
	totalBuffers   int
	pendingBuffers map[int64][]bool

	// Plan-level delta & row-counter accounting
	dtype          schemapb.DataType
	dim            int64
	metricType     string
	deltaAcc       *clusterutil.PlanDeltaAccumulator
	groupRowDeltas map[int64]int64
	nullRowDeltas  map[int64]int64
	changedRows    int64

	// Optional Two-Tier <= 16 coarse-bucket local staging for high-fanout L1 Shuffle
	useTwoTier     bool
	groupToCoarse  map[int64]int
	coarseGroups   [][]int64
	coarseSpillers []*twoTierCoarseSpiller
	spillDir       string
}

func (m *stableMapping) mergeSegmentAccounting(
	segAcc *clusterutil.PlanDeltaAccumulator,
	segGroupDeltas map[int64]int64,
	segNullDeltas map[int64]int64,
	segChangedRows int64,
) error {
	if m == nil {
		return nil
	}
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	if m.deltaAcc != nil && segAcc != nil {
		if err := m.deltaAcc.Merge(segAcc); err != nil {
			return err
		}
	}
	for gid, d := range segGroupDeltas {
		if d != 0 {
			m.groupRowDeltas[gid] += d
		}
	}
	for gid, d := range segNullDeltas {
		if d != 0 {
			m.nullRowDeltas[gid] += d
		}
	}
	m.changedRows += segChangedRows
	return nil
}

func (m *stableMapping) ensureFallbackVectorsLoaded(ctx context.Context) ([]float32, error) {
	m.fallbackOnce.Do(func() {
		readerAt, err := m.openCentroidsReaderAt(ctx)
		if err != nil {
			m.fallbackErr = err
			return
		}
		m.fallbackVectors, m.fallbackErr = clusterparquet.ReadCentroidsVectorsOnly(ctx, readerAt, m.topo.Len(), m.dim)
	})
	return m.fallbackVectors, m.fallbackErr
}

func (m *stableMapping) openCentroidsReaderAt(ctx context.Context) (arrowReaderAtSeeker, error) {
	if m.cmAdapter != nil && m.centroidsSize > 0 {
		return clusterparquet.NewSizedReaderAtSeeker(
			ctx, m.centroidsSize, clusterparquet.NewChunkRangeReadFunc(m.cmAdapter, m.centroidsFile),
		)
	}
	raw, err := m.cmAdapter.Read(ctx, m.centroidsFile)
	if err != nil {
		return nil, err
	}
	return clusterparquet.NewBytesReaderAtSeeker(raw), nil
}

type arrowReaderAtSeeker interface {
	ReadAt(p []byte, off int64) (n int, err error)
	Seek(offset int64, whence int) (int64, error)
}

func (m *stableMapping) close() {
	if m == nil {
		return
	}
	if m.headLease != nil {
		m.headLease.Release()
		m.headLease = nil
	}
	for _, sp := range m.coarseSpillers {
		if sp != nil {
			_ = sp.Close()
		}
	}
	if m.spillDir != "" {
		_ = os.RemoveAll(m.spillDir)
		m.spillDir = ""
	}
}

func (m *stableMapping) getShuffleCache(segID int64) *cachedShuffleSeg {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	if m.shuffleCache == nil {
		return nil
	}
	return m.shuffleCache[segID]
}

func (m *stableMapping) setShuffleCache(segID int64, cache *cachedShuffleSeg) {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	if m.shuffleCache != nil && cache != nil {
		m.shuffleCache[segID] = cache
	}
}

func (m *stableMapping) enableWindowTracking(totalBuffers int) {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	m.windowTracking = true
	m.totalBuffers = totalBuffers
	m.pendingBuffers = make(map[int64][]bool)
}

func (m *stableMapping) setSegmentPendingBuffers(segID int64, pending []bool) {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	if m.pendingBuffers != nil {
		m.pendingBuffers[segID] = pending
	}
}

func (m *stableMapping) segmentHasBufferInRange(segID int64, loID, hiID int) bool {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	if !m.windowTracking {
		return true
	}
	pending := m.pendingBuffers[segID]
	if len(pending) == 0 {
		return false
	}
	for id := max(0, loID); id <= hiID && id < len(pending); id++ {
		if pending[id] {
			return true
		}
	}
	return false
}

func validateSnapshotRefPath(root string, scope *clusteringpb.ClusterScope, ref *clusteringpb.ClusterSnapshotRef) bool {
	if ref == nil || !proto.Equal(scope, ref.GetScope()) || ref.GetVersion() <= 0 {
		return false
	}
	parsedScope, parsedAnalyzeVer, parsedVer, _, ok := metautil.ParseClusterStatsSnapshotPathAttempt(root, ref.GetPath())
	return ok && parsedAnalyzeVer > 0 && parsedVer == ref.GetVersion() && proto.Equal(parsedScope, scope)
}

// binlogIOChunkAdapter adapts test/mock BinlogIO implementations that do not embed storage.ChunkManager.
type binlogIOChunkAdapter struct {
	storage.ChunkManager
	bio io.BinlogIO
}

func resolveChunkManagerFromBinlogIO(bio io.BinlogIO) storage.ChunkManager {
	if cm, ok := bio.(storage.ChunkManager); ok && cm != nil {
		return cm
	}
	return &binlogIOChunkAdapter{bio: bio}
}

func (a *binlogIOChunkAdapter) Read(ctx context.Context, filePath string) ([]byte, error) {
	blobs, err := a.bio.Download(ctx, []string{filePath})
	if err != nil {
		return nil, err
	}
	if len(blobs) != 1 {
		return nil, merr.WrapErrDataIntegrityMsg("missing object %q", filePath)
	}
	return blobs[0], nil
}

func (a *binlogIOChunkAdapter) ReadAt(ctx context.Context, filePath string, off int64, length int64) ([]byte, error) {
	raw, err := a.Read(ctx, filePath)
	if err != nil {
		return nil, err
	}
	if off < 0 || length < 0 || off+length > int64(len(raw)) {
		return nil, merr.WrapErrIoFailed(filePath, fmt.Errorf("out-of-range ReadAt [%d, %d) on len=%d", off, off+length, len(raw)))
	}
	return raw[off : off+length], nil
}

// mapStableWindows executes either Two-Tier (<= 16 coarse buckets -> sequential Tier-2 group flush)
// when m.useTwoTier is active, or bounded-window direct buffer mapping (active writers <= 32).
func (t *clusteringCompactionTask) mapStableWindows(ctx context.Context) ([]*datapb.CompactionSegment, error) {
	t.preserveSorted = t.canPreserveSortedClusterShuffle()
	if t.stable.useTwoTier {
		segments, err := t.mapTwoTierCoarseBuckets(ctx)
		if err != nil {
			return nil, err
		}
		if err := t.finalizeSortedClusterOutputs(ctx, segments); err != nil {
			return nil, err
		}
		return segments, nil
	}
	buffers := t.clusterBuffers
	defer func() { t.clusterBuffers = buffers }()
	var segments []*datapb.CompactionSegment
	window := len(buffers)
	if window == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("stable snapshot has no writable mapping group")
	}
	if t.compactionParams.StorageVersion >= storage.StorageV2 {
		perWriter := int64(packed.DefaultMultiPartUploadSize) + max(int64(1), t.bufferSize/2)
		window = int(min(int64(window), max(int64(1), t.memoryLimit/2/perWriter)))
	}
	if window > maxDirectConcurrentWriters {
		window = maxDirectConcurrentWriters
	}
	if window < len(buffers) {
		t.stable.enableWindowTracking(len(buffers))
	}
	for start := 0; start < len(buffers); start += window {
		t.clusterBuffers = buffers[start:min(start+window, len(buffers))]
		output, _, err := t.mapping(ctx)
		if err != nil {
			return nil, err
		}
		segments = append(segments, output...)
	}
	if err := t.finalizeSortedClusterOutputs(ctx, segments); err != nil {
		return nil, err
	}
	return segments, nil
}

// plainSpillRecord strips any source *storage.clusterRecord wrapper so Tier-1 staging
// never copies discarded source ClusterIDs and preserves the SimpleArrowRecord ArrowSchema() fast path.
type plainSpillRecord struct {
	storage.Record
}

// twoTierCoarseSpiller stages surviving rows destined for <= 16 target group_ids into a local
// Arrow IPC file so Tier 1 scans S3 input segments once with <= 16 buffers and Tier 2 opens
// at most 16 MultiSegmentWriters at a time.
type twoTierCoarseSpiller struct {
	mu                sync.Mutex
	path              string
	schema            *schemapb.CollectionSchema
	allFields         []*schemapb.FieldSchema
	useFieldID        bool
	cmekEnabled       bool
	keepTextBinaryRef map[int64]bool
	rb                *storage.RecordBuilder
	gids              []int64
	cids              []int32
	file              *os.File
	ipcWriter         *ipc.FileWriter
	ipcSchema         *arrow.Schema
	baseSchema        *arrow.Schema
	field2Col         map[storage.FieldID]int
	totalSpilled      int64
}

func newTwoTierCoarseSpiller(path string, schema *schemapb.CollectionSchema, useFieldID bool) *twoTierCoarseSpiller {
	allFields := make([]*schemapb.FieldSchema, 0, len(schema.GetFields())+len(schema.GetStructArrayFields())*4)
	allFields = append(allFields, schema.GetFields()...)
	for _, sf := range schema.GetStructArrayFields() {
		allFields = append(allFields, sf.GetFields()...)
	}
	return &twoTierCoarseSpiller{
		path:       path,
		schema:     schema,
		allFields:  allFields,
		useFieldID: useFieldID,
	}
}

func coerceSpillTextColumn(col arrow.Array, wantType arrow.DataType) (arrow.Array, bool, error) {
	if col.DataType().ID() == wantType.ID() {
		return col, false, nil
	}
	if col.NullN() == col.Len() {
		b := array.NewBuilder(memory.DefaultAllocator, wantType)
		defer b.Release()
		b.AppendNulls(col.Len())
		return b.NewArray(), true, nil
	}
	srcID, dstID := col.DataType().ID(), wantType.ID()
	if (srcID == arrow.STRING && dstID == arrow.BINARY) || (srcID == arrow.BINARY && dstID == arrow.STRING) {
		retyped := array.NewData(wantType, col.Len(), col.Data().Buffers(), nil, col.NullN(), col.Data().Offset())
		defer retyped.Release()
		return array.MakeFromData(retyped), true, nil
	}
	return nil, false, merr.WrapErrDataIntegrityMsg("incompatible two-tier spill column type %s vs %s", col.DataType(), wantType)
}

func (s *twoTierCoarseSpiller) AppendRow(r storage.Record, row int, dstGID int64, dstCID int32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cmekEnabled {
		return merr.WrapErrParameterInvalidMsg("local plaintext spill is disabled for CMEK-encrypted collections")
	}
	if s.rb == nil {
		if s.useFieldID {
			s.rb = storage.NewRecordBuilderWithFieldID(s.schema)
		} else {
			s.rb = storage.NewRecordBuilder(s.schema)
		}
	}
	if err := s.rb.Append(plainSpillRecord{Record: r}, row, row+1); err != nil {
		return err
	}
	s.gids = append(s.gids, dstGID)
	s.cids = append(s.cids, dstCID)
	s.totalSpilled++
	if s.rb.GetMemorySize() >= twoTierSpillFlushThresholdB {
		return s.flushLocked()
	}
	return nil
}

func (s *twoTierCoarseSpiller) flushLocked() error {
	if s.cmekEnabled {
		return merr.WrapErrParameterInvalidMsg("local plaintext spill is disabled for CMEK-encrypted collections")
	}
	if s.rb == nil || s.rb.GetRowNum() == 0 {
		return nil
	}
	built := s.rb.Build()
	defer built.Release()
	nRows := built.Len()

	cols := make([]arrow.Array, len(s.allFields)+2)
	var ownedCols []arrow.Array
	defer func() {
		for _, a := range ownedCols {
			a.Release()
		}
	}()
	for i, f := range s.allFields {
		cols[i] = built.Column(f.GetFieldID())
	}

	if s.ipcWriter == nil {
		for i, f := range s.allFields {
			if f.GetDataType() == schemapb.DataType_Text &&
				cols[i].DataType().ID() == arrow.BINARY &&
				cols[i].NullN() == cols[i].Len() &&
				!s.keepTextBinaryRef[f.GetFieldID()] {
				coerced, owned, cErr := coerceSpillTextColumn(cols[i], arrow.BinaryTypes.String)
				if cErr != nil {
					return cErr
				}
				cols[i] = coerced
				if owned {
					ownedCols = append(ownedCols, coerced)
				}
			}
		}

		baseFields := make([]arrow.Field, len(s.allFields))
		var baseMeta *arrow.Metadata
		if sar, ok := built.(interface{ ArrowSchema() *arrow.Schema }); ok {
			base := sar.ArrowSchema()
			metaCopy := base.Metadata()
			baseMeta = &metaCopy
			for i := range s.allFields {
				fld := base.Field(i)
				fld.Type = cols[i].DataType()
				baseFields[i] = fld
			}
		} else {
			for i, f := range s.allFields {
				baseFields[i] = arrow.Field{Name: f.GetName(), Type: cols[i].DataType(), Nullable: f.GetNullable()}
			}
		}
		s.baseSchema = arrow.NewSchema(baseFields, baseMeta)
		s.field2Col = make(map[storage.FieldID]int, len(s.allFields))
		for i, f := range s.allFields {
			s.field2Col[f.GetFieldID()] = i
		}
		arrowFields := make([]arrow.Field, 0, len(baseFields)+2)
		arrowFields = append(arrowFields, baseFields...)
		arrowFields = append(arrowFields,
			arrow.Field{Name: "__cluster_dst_gid", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
			arrow.Field{Name: "__cluster_dst_cid", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		)
		f, err := os.Create(s.path)
		if err != nil {
			return err
		}
		ipcSchema := arrow.NewSchema(arrowFields, nil)
		fw, err := ipc.NewFileWriter(f, ipc.WithSchema(ipcSchema))
		if err != nil {
			_ = f.Close()
			return err
		}
		s.file = f
		s.ipcWriter = fw
		s.ipcSchema = ipcSchema
	} else {
		for i := range s.allFields {
			wantType := s.ipcSchema.Field(i).Type
			if cols[i].DataType().ID() != wantType.ID() {
				coerced, owned, cErr := coerceSpillTextColumn(cols[i], wantType)
				if cErr != nil {
					return cErr
				}
				cols[i] = coerced
				if owned {
					ownedCols = append(ownedCols, coerced)
				}
			}
		}
	}

	gidB := array.NewInt64Builder(memory.DefaultAllocator)
	cidB := array.NewInt32Builder(memory.DefaultAllocator)
	gidB.AppendValues(s.gids, nil)
	cidB.AppendValues(s.cids, nil)
	gidArr := gidB.NewArray()
	cidArr := cidB.NewArray()
	gidB.Release()
	cidB.Release()
	defer gidArr.Release()
	defer cidArr.Release()
	cols[len(s.allFields)] = gidArr
	cols[len(s.allFields)+1] = cidArr

	ipcRec := array.NewRecord(s.ipcSchema, cols, int64(nRows))
	defer ipcRec.Release()
	s.gids = s.gids[:0]
	s.cids = s.cids[:0]
	return s.ipcWriter.Write(ipcRec)
}

func (s *twoTierCoarseSpiller) FlushAndSeal() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer func() {
		if s.rb != nil {
			s.rb.Release()
			s.rb = nil
		}
	}()
	if err := s.flushLocked(); err != nil {
		return err
	}
	var wErr, fErr error
	if s.ipcWriter != nil {
		wErr = s.ipcWriter.Close()
		s.ipcWriter = nil
	}
	if s.file != nil {
		fErr = s.file.Close()
		s.file = nil
	}
	return merr.Combine(wErr, fErr)
}

func (s *twoTierCoarseSpiller) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rb != nil {
		s.rb.Release()
		s.rb = nil
	}
	var wErr, fErr error
	if s.ipcWriter != nil {
		wErr = s.ipcWriter.Close()
		s.ipcWriter = nil
	}
	if s.file != nil {
		fErr = s.file.Close()
		s.file = nil
	}
	return merr.Combine(wErr, fErr)
}

func (t *clusteringCompactionTask) initTwoTierSpillers() error {
	cmek, err := isCompactionPlanCMEKEnabled(t.plan, t.collectionID)
	if err != nil {
		return err
	}
	if cmek {
		return merr.WrapErrParameterInvalidMsg("local plaintext spill is disabled for CMEK-encrypted collections")
	}
	dir, err := os.MkdirTemp("", fmt.Sprintf("milvus-shuffle-twotier-%d-*", t.GetPlanID()))
	if err != nil {
		return err
	}
	m := t.stable
	m.spillDir = dir
	gw := len(m.writableGIDs)
	numCoarse := min(maxTwoTierCoarseBuckets, (gw+maxTwoTierCoarseBuckets-1)/maxTwoTierCoarseBuckets)
	if numCoarse < 1 {
		numCoarse = 1
	}
	m.coarseGroups = make([][]int64, numCoarse)
	m.groupToCoarse = make(map[int64]int, gw)
	for rank, gid := range m.writableGIDs {
		b := (rank * numCoarse) / gw
		m.groupToCoarse[gid] = b
		m.coarseGroups[b] = append(m.coarseGroups[b], gid)
	}
	useFieldID := t.compactionParams.StorageVersion == storage.StorageV3
	m.coarseSpillers = make([]*twoTierCoarseSpiller, numCoarse)
	for b := 0; b < numCoarse; b++ {
		m.coarseSpillers[b] = newTwoTierCoarseSpiller(
			filepath.Join(dir, fmt.Sprintf("coarse_%02d.arrow", b)),
			t.plan.GetSchema(),
			useFieldID,
		)
	}
	return nil
}

func (t *clusteringCompactionTask) mapTwoTierCoarseBuckets(ctx context.Context) ([]*datapb.CompactionSegment, error) {
	// Tier 1: single pass across input segments into <= 16 local coarse Arrow IPC spill files.
	inputSegments := t.plan.GetSegmentBinlogs()
	if t.preserveSorted {
		if err := t.mapSegmentsSorted(ctx, inputSegments, true); err != nil {
			return nil, err
		}
	} else {
		t1Ctx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		futures := make([]*conc.Future[any], 0, len(inputSegments))
		for _, seg := range inputSegments {
			segment := seg
			futures = append(futures, t.mappingPool.Submit(func() (any, error) {
				if err := t1Ctx.Err(); err != nil {
					return nil, err
				}
				if err := t.mappingSegment(t1Ctx, segment); err != nil {
					cancel(err)
					return nil, err
				}
				return struct{}{}, nil
			}))
		}
		if err := conc.BlockOnAll(futures...); err != nil {
			if cause := context.Cause(t1Ctx); cause != nil {
				return nil, cause
			}
			return nil, err
		}
	}
	for _, sp := range t.stable.coarseSpillers {
		if err := sp.FlushAndSeal(); err != nil {
			return nil, err
		}
	}

	// Tier 2: sequentially open <= 16 MultiSegmentWriters per coarse bucket, emit L2 segments, and delete spill file.
	var resultSegments []*datapb.CompactionSegment
	ckFieldID := t.clusteringKeyField.GetFieldID()
	for b, sp := range t.stable.coarseSpillers {
		if sp.totalSpilled == 0 {
			continue
		}
		segs, err := t.drainTwoTierCoarseBucket(ctx, b, sp, ckFieldID)
		_ = os.Remove(sp.path)
		if err != nil {
			return nil, err
		}
		resultSegments = append(resultSegments, segs...)
	}
	return resultSegments, nil
}

func (t *clusteringCompactionTask) drainTwoTierCoarseBucket(
	ctx context.Context,
	bucketIdx int,
	sp *twoTierCoarseSpiller,
	ckFieldID int64,
) ([]*datapb.CompactionSegment, error) {
	m := t.stable
	gids := m.coarseGroups[bucketIdx]
	localBuffers := make([]*ClusterBuffer, 0, len(gids))
	byGID := make(map[int64]*ClusterBuffer, len(gids))
	for i, gid := range gids {
		noMCLV := m.isScalar || gid == m.specialGID
		w, err := t.newStableBucketWriter(ctx, gid, ckFieldID, m.snapshotVersion, noMCLV)
		if err != nil {
			for _, prev := range localBuffers {
				_ = prev.abortWithoutFlush()
			}
			return nil, err
		}
		buf := newClusterBuffer(i, w, nil)
		localBuffers = append(localBuffers, buf)
		byGID[gid] = buf
	}
	succeeded := false
	prevBuffers := t.clusterBuffers
	t.clusterBuffers = localBuffers
	defer func() {
		if !succeeded {
			for _, buf := range localBuffers {
				_ = buf.abortWithoutFlush()
			}
		}
		t.clusterBuffers = prevBuffers
	}()

	f, err := os.Open(sp.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	rdr, err := ipc.NewFileReader(f)
	if err != nil {
		return nil, err
	}
	defer rdr.Close()

	numCols := len(sp.allFields)
	var written int64
	for recIdx := 0; recIdx < rdr.NumRecords(); recIdx++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ipcRec, err := rdr.Record(recIdx)
		if err != nil {
			return nil, err
		}
		dataCols := make([]arrow.Array, numCols)
		for c := 0; c < numCols; c++ {
			dataCols[c] = ipcRec.Column(c)
		}
		baseArrow := array.NewRecord(sp.baseSchema, dataCols, ipcRec.NumRows())
		baseRec := storage.NewSimpleArrowRecord(baseArrow, sp.field2Col)

		gidCol := ipcRec.Column(numCols).(*array.Int64)
		cidCol := ipcRec.Column(numCols + 1).(*array.Int32)
		cidSlice := cidCol.Int32Values()

		var wrappedByGroup map[int64]storage.Record
		if !m.isScalar {
			wrappedByGroup = make(map[int64]storage.Record, len(gids))
		}
		for row := 0; row < int(ipcRec.NumRows()); row++ {
			dstGID := gidCol.Value(row)
			buf := byGID[dstGID]
			if buf == nil {
				baseRec.Release()
				return nil, merr.WrapErrDataIntegrityMsg("two-tier coarse bucket %d missing writer for group %d", bucketIdx, dstGID)
			}
			recToWrite := storage.Record(baseRec)
			if !m.isScalar && dstGID != m.specialGID {
				wrapped := wrappedByGroup[dstGID]
				if wrapped == nil {
					var wErr error
					wrapped, wErr = storage.WithRecordVectorClusterData(baseRec, &storage.VectorClusterRecordData{
						FieldID: ckFieldID,
						GroupID: dstGID,
						Stats:   storage.VectorClusterStats{ClusterIDs: cidSlice},
					})
					if wErr != nil {
						baseRec.Release()
						return nil, wErr
					}
					wrappedByGroup[dstGID] = wrapped
				}
				recToWrite = wrapped
			}
			if err := buf.WriteRecord(recToWrite, row); err != nil {
				baseRec.Release()
				return nil, err
			}
			t.writtenRowNum.Inc()
			written++
			if (written+1)%100 == 0 && t.getBufferTotalUsedMemorySize() > t.getMemoryBufferHighWatermark() {
				if err := t.flushLargestBuffers(ctx); err != nil {
					baseRec.Release()
					return nil, err
				}
			}
		}
		baseRec.Release()
	}

	if err := t.flushAll(); err != nil {
		return nil, err
	}
	succeeded = true
	var out []*datapb.CompactionSegment
	for _, buf := range localBuffers {
		out = append(out, buf.GetCompactionSegments()...)
	}
	return out, nil
}
