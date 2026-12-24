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
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

const (
	shuffleWriterBufferBytes          = 2 * 1024 * 1024 // 2 MiB per bucket (preserves 1 MiB C++ Parquet RowGroup)
	shuffleWriterMultiPartUploadBytes = 5 * 1024 * 1024 // 5 MiB S3 Multipart minimum part floor
)

// stableMapping holds immutable routing and delta-accounting state for ClusterShuffleCompaction.
// ClusterShuffleCompaction executes a single-pass read of input segments and writes directly to
// lazy-opened, compact-budget MultiSegmentWriters across writable groups/centroids of plan.route_snapshot
// using process-cached HeadIndex + BitsetView (Vector) or ScalarClusterSpec.ranges binary search (Scalar),
// isolating NULL rows into is_null_group.
type stableMapping struct {
	isScalar        bool
	scope           *clusteringpb.ClusterScope
	snapshot        *clusterutil.Snapshot
	snapshotMeta    *clusteringpb.ClusterStatsSnapshot
	snapshotVersion int64
	specialGID      int64
	scalarNullGID   int64
	writableGIDs    []int64
	groups          map[int64]*shuffleGroupBuffer
	scalarRanges    []*clusteringpb.ScalarGroupRange

	// Vector HeadIndex + BitsetView routing + lazy col-7 linear fallback
	cmAdapter       storage.ChunkManager
	headLease       *clusteringindex.SharedHeadLease
	topo            *clusterutil.VectorTopology
	disableBitset   []byte
	centroidsFile   string
	centroidsSize   int64
	fallbackOnce    sync.Once
	fallbackVectors []float32
	fallbackErr     error

	vecByteWidth int
	expectedRef  *clusteringpb.ClusterSnapshotRef
	l2Mu         sync.Mutex

	// Plan-level delta & row-counter accounting
	dtype          schemapb.DataType
	dim            int64
	metricType     string
	deltaAcc       *clusterutil.PlanDeltaAccumulator
	groupRowDeltas map[int64]int64
	changedRows    int64
}

func (m *stableMapping) mergeSegmentAccounting(
	segAcc *clusterutil.PlanDeltaAccumulator,
	segGroupDeltas map[int64]int64,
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

// mapStableSinglePass executes single-pass concurrent object-storage mapping across all writable
// shuffleGroupBuffers without physical PK sorting (outputs rely on segment-local STL_SORT PK lookup indexes).
func (t *clusterShuffleCompactionTask) mapStableSinglePass(ctx context.Context) ([]*datapb.CompactionSegment, error) {
	if len(t.groupBuffers) == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("stable snapshot has no writable mapping group")
	}
	if err := t.mapUnsortedSegments(ctx, t.plan.GetSegmentBinlogs()); err != nil {
		return nil, err
	}
	if err := t.flushAll(); err != nil {
		return nil, err
	}
	segments := make([]*datapb.CompactionSegment, 0, len(t.groupBuffers))
	for _, buffer := range t.groupBuffers {
		segments = append(segments, buffer.GetCompactionSegments()...)
	}
	return segments, nil
}
