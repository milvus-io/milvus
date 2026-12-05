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
	"maps"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// cachedShuffleSeg stores compact 8B/row (uint32 offset + float32 dist) assignments
// computed during Window 0 so multi-window vector shuffles never re-run Knowhere.
type cachedShuffleSeg struct {
	offsets []uint32
	dists   []float32
}

// NewClusterShuffleCompactionTask reuses clusteringCompactionTask's windowed buffer,
// memory watermark, LOB, TTL/deltalog, and MultiSegmentWriter pipeline for single-stage
// Vector and Scalar ClusterShuffleCompaction (zero AnalyzeTask, zero snapshot writes).
func NewClusterShuffleCompactionTask(
	ctx context.Context,
	binlogIO io.BinlogIO,
	plan *datapb.CompactionPlan,
	compactionParams compaction.Params,
) *clusteringCompactionTask {
	return NewClusteringCompactionTask(ctx, binlogIO, plan, compactionParams)
}

func (t *clusteringCompactionTask) prepareClusterShuffle(ctx context.Context) error {
	scope := &clusteringpb.ClusterScope{
		CollectionId: t.collectionID,
		PartitionId:  t.partitionID,
		Channel:      t.plan.GetChannel(),
		FieldId:      t.clusteringKeyField.GetFieldID(),
	}
	root := t.compactionParams.StorageConfig.GetRootPath()
	ref := t.plan.GetClusterExpectedSnapshot()
	if !validateSnapshotRefPath(root, scope, ref) {
		return merr.WrapErrDataIntegrityMsg("invalid or missing cluster snapshot ref on shuffle plan %d", t.plan.GetPlanID())
	}
	blobs, err := t.binlogIO.Download(ctx, []string{ref.GetPath()})
	if err != nil {
		return err
	}
	if len(blobs) != 1 {
		return merr.WrapErrDataIntegrityMsg("missing cluster snapshot %q", ref.GetPath())
	}
	snap, err := clusterutil.UnmarshalSnapshot(blobs[0])
	if err != nil {
		return err
	}
	md := snap.Metadata()
	if err := clusterutil.ValidateSnapshotBinding(md, ref); err != nil {
		return err
	}
	if md.GetDataType() != t.clusteringKeyField.GetDataType() {
		return merr.WrapErrDataIntegrityMsg("snapshot dtype %s differs from field dtype %s", md.GetDataType(), t.clusteringKeyField.GetDataType())
	}

	seen := make(map[int64]struct{}, len(t.plan.GetSegmentBinlogs()))
	for _, s := range t.plan.GetSegmentBinlogs() {
		id := s.GetSegmentID()
		if _, dup := seen[id]; dup || s.GetCollectionID() != scope.CollectionId || s.GetPartitionID() != scope.PartitionId || (s.GetInsertChannel() != "" && s.GetInsertChannel() != scope.Channel) {
			return merr.WrapErrDataIntegrityMsg("segment %d has duplicate or mismatched scope in shuffle plan", id)
		}
		seen[id] = struct{}{}
		effLevel := clusterutil.MixLevel(s.GetLevel())
		if effLevel != datapb.SegmentLevel_L1 && effLevel != datapb.SegmentLevel_L2 {
			return merr.WrapErrDataIntegrityMsg("invalid cluster shuffle segment level %s", s.GetLevel())
		}
		if effLevel == datapb.SegmentLevel_L2 && (s.GetClusterFieldId() != scope.FieldId || s.GetClusterGroupId() <= 0) {
			return merr.WrapErrDataIntegrityMsg("missing source L2 ownership for segment %d", id)
		}
		if effLevel == datapb.SegmentLevel_L1 && clusterutil.HasClusterOwnership(s) {
			return merr.WrapErrDataIntegrityMsg("L1 segment %d already has cluster ownership", id)
		}
	}

	m := &stableMapping{
		isShuffle:       true,
		scope:           scope,
		snapshot:        snap,
		topologyVersion: clusterutil.EffectiveTopologyVersion(md),
		groups:          make(map[int64]*ClusterBuffer),
		expectedRef:     ref,
	}

	if clusterutil.IsScalarSnapshot(md) {
		m.isScalar = true
		m.snapshotVersion = md.GetVersion()
		m.scalarRanges = md.GetScalar().GetRanges()
		t.stable = m
		for _, r := range m.scalarRanges {
			gid := r.GetGroupId()
			writer, err := t.newStableBucketWriter(ctx, gid, scope.FieldId, m.snapshotVersion, true)
			if err != nil {
				return err
			}
			b := newClusterBuffer(len(t.clusterBuffers), writer, nil)
			m.groups[gid] = b
			t.clusterBuffers = append(t.clusterBuffers, b)
		}
		return nil
	}

	vec := md.GetVector()
	if vec == nil {
		return merr.WrapErrDataIntegrityMsg("nil vector spec on vector cluster shuffle plan %d", t.plan.GetPlanID())
	}
	dim, err := typeutil.GetDim(t.clusteringKeyField)
	if err != nil {
		return err
	}
	if vec.GetDim() != dim {
		return merr.WrapErrDataIntegrityMsg("snapshot dim %d differs from schema dim %d", vec.GetDim(), dim)
	}
	centroidBlobs, err := t.binlogIO.Download(ctx, []string{vec.GetCentroidsFile()})
	if err != nil {
		return err
	}
	if len(centroidBlobs) != 1 || int64(len(centroidBlobs[0])) != vec.GetCentroidsFileSize() {
		return merr.WrapErrDataIntegrityMsg("shuffle centroid file size differs from snapshot")
	}
	cfg := &paramtable.Get().KnowhereConfig
	assigner, err := analyzecgowrapper.OpenClusterAssigner(
		centroidBlobs[0],
		md.GetDataType(),
		vec.GetMetricType(),
		cfg.ClusterType.GetValue(),
		maps.Clone(cfg.GetClusterIndexParams()),
	)
	if err != nil {
		return err
	}
	m.assigner = assigner
	m.vecByteWidth = int(dim) * clusterutil.MCCNElementBytes(md.GetDataType())
	m.snapshotVersion = clusterutil.EffectiveCentroidsVersion(md)
	m.shuffleCache = make(map[int64]*cachedShuffleSeg)
	t.stable = m

	for _, gid := range vec.GetClusterGroupIds() {
		if _, found := m.groups[gid]; found {
			continue
		}
		writer, err := t.newStableBucketWriter(ctx, gid, scope.FieldId, m.snapshotVersion, false)
		if err != nil {
			return err
		}
		b := newClusterBuffer(len(t.clusterBuffers), writer, nil)
		m.groups[gid] = b
		t.clusterBuffers = append(t.clusterBuffers, b)
	}
	return nil
}

func (t *clusteringCompactionTask) newStableBucketWriter(ctx context.Context, groupID, fieldID, snapshotVersion int64, isScalar bool) (*MultiSegmentWriter, error) {
	writer, err := NewMultiSegmentWriter(ctx, t.binlogIO, NewCompactionAllocator(t.segIDAlloc, t.logIDAlloc),
		t.plan.GetMaxSize(), t.plan.GetSchema(), t.compactionParams, t.plan.MaxSegmentRows,
		t.partitionID, t.collectionID, t.plan.Channel, 100, t.getWriterOpts()...,
	)
	if err != nil {
		return nil, err
	}
	writer.SetSegmentMaxRows(t.compactionParams.SegmentMaxRows)
	if isScalar {
		writer.SetClusterOwnership(groupID, fieldID, snapshotVersion)
	} else {
		writer.SetClusterSnapshotVersion(snapshotVersion)
	}
	return writer, nil
}

// assignVectorBatch computes (or replays from Window-0 cache) per-row cluster assignments
// for a single Arrow record batch during Vector R0/FullRetrain and ClusterShuffleCompaction.
func (m *stableMapping) assignVectorBatch(
	ctx context.Context,
	segID int64,
	r storage.Record,
	fieldID int64,
	isWindowZero bool,
	isLaterWindow bool,
	rowCursor *int,
	segCache **cachedShuffleSeg,
) ([]int64, []uint32, *storage.ClusterRecordData, error) {
	rows := r.Len()
	var offsets []uint32
	var dists []float32
	if isLaterWindow && *segCache != nil {
		if *rowCursor+rows > len((*segCache).offsets) {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("cached shuffle assignments shorter than rows on segment %d", segID)
		}
		offsets = (*segCache).offsets[*rowCursor : *rowCursor+rows]
		dists = (*segCache).dists[*rowCursor : *rowCursor+rows]
	} else {
		col, exists := storage.TryRecordColumn(r, fieldID)
		vecCol, ok := col.(*array.FixedSizeBinary)
		if !exists || !ok || vecCol.NullN() != 0 || vecCol.DataType().(*arrow.FixedSizeBinaryType).ByteWidth != m.vecByteWidth {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("invalid dense vector column on segment %d", segID)
		}
		buf := make([]byte, rows*m.vecByteWidth)
		for i := 0; i < rows; i++ {
			copy(buf[i*m.vecByteWidth:(i+1)*m.vecByteWidth], vecCol.Value(i))
		}
		var err error
		offsets, dists, err = m.assigner.Assign(ctx, buf, rows)
		if err != nil {
			return nil, nil, nil, err
		}
		if isWindowZero && m.windowTracking {
			if *segCache == nil {
				*segCache = &cachedShuffleSeg{}
			}
			(*segCache).offsets = append((*segCache).offsets, offsets...)
			(*segCache).dists = append((*segCache).dists, dists...)
		}
	}
	*rowCursor += rows

	groups := make([]int64, rows)
	clusterIDs := make([]int64, rows)
	for i, off := range offsets {
		cid, ok := m.snapshot.ClusterID(int(off))
		if !ok {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("invalid shuffle centroid offset %d", off)
		}
		gid, _ := m.snapshot.Group(cid)
		if m.groups[gid] == nil {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("shuffle routed to unknown group %d", gid)
		}
		groups[i] = gid
		clusterIDs[i] = cid
	}
	data := &storage.ClusterRecordData{
		FieldID: fieldID,
		Stats:   storage.VectorClusterStats{ClusterIDs: clusterIDs, Distances: dists},
	}
	return groups, offsets, data, nil
}
