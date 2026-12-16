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
	"slices"

	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// NewClusterShuffleCompactionTask creates a unified Vector and Scalar ClusterShuffleCompaction task
// (covering both L1->L2 ingest and L2->L2 asynchronous E-step convergence).
func NewClusterShuffleCompactionTask(
	ctx context.Context,
	binlogIO io.BinlogIO,
	plan *datapb.CompactionPlan,
	compactionParams compaction.Params,
) *clusteringCompactionTask {
	return NewClusteringCompactionTask(ctx, binlogIO, plan, compactionParams)
}

func (t *clusteringCompactionTask) prepareClusterShuffle(ctx context.Context) error {
	cmek, err := isCompactionPlanCMEKEnabled(t.plan, t.collectionID)
	if err != nil {
		return err
	}
	if cmek {
		return merr.WrapErrParameterInvalidMsg("cluster index does not support CMEK-encrypted collections yet")
	}
	scope := &clusteringpb.ClusterScope{
		CollectionId: t.collectionID,
		PartitionId:  t.partitionID,
		Channel:      t.plan.GetChannel(),
		FieldId:      t.clusteringKeyField.GetFieldID(),
	}
	root := t.compactionParams.StorageConfig.GetRootPath()
	ref := t.plan.GetRouteSnapshot()
	if !validateSnapshotRefPath(root, scope, ref) {
		return merr.WrapErrDataIntegrityMsg("invalid or missing route_snapshot ref on shuffle plan %d", t.plan.GetPlanID())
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

	specialGID := clusterutil.FindUniqueSpecialGroupID(md)
	if t.plan.GetSpecialClusterGroupId() > 0 && specialGID > 0 && t.plan.GetSpecialClusterGroupId() != specialGID {
		return merr.WrapErrDataIntegrityMsg("plan special_cluster_group_id %d != snapshot G_special %d", t.plan.GetSpecialClusterGroupId(), specialGID)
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
		if effLevel == datapb.SegmentLevel_L2 && s.GetClusterGroupId() <= 0 {
			return merr.WrapErrDataIntegrityMsg("missing source L2 ownership for segment %d", id)
		}
		if effLevel == datapb.SegmentLevel_L2 && specialGID > 0 && s.GetClusterGroupId() == specialGID {
			return merr.WrapErrDataIntegrityMsg("G_special segment %d (group %d) must never enter L2 Shuffle", id, specialGID)
		}
		if effLevel == datapb.SegmentLevel_L1 && clusterutil.HasClusterOwnership(s) {
			return merr.WrapErrDataIntegrityMsg("L1 segment %d already has cluster ownership", id)
		}
	}

	cmAdapter := resolveChunkManagerFromBinlogIO(t.binlogIO)
	m := &stableMapping{
		scope:           scope,
		snapshot:        snap,
		snapshotMeta:    md,
		snapshotVersion: md.GetVersion(),
		specialGID:      specialGID,
		groups:          make(map[int64]*ClusterBuffer),
		expectedRef:     ref,
		cmAdapter:       cmAdapter,
		groupRowDeltas:  make(map[int64]int64),
		nullRowDeltas:   make(map[int64]int64),
	}

	if clusterutil.IsScalarSnapshot(md) {
		m.isScalar = true
		m.scalarNullGID = clusterutil.FindUniqueActiveContainsNullGroupID(md)
		for _, r := range md.GetScalar().GetRanges() {
			gid := r.GetGroupId()
			if !clusterutil.IsGroupWritable(md, gid) {
				return merr.WrapErrDataIntegrityMsg("scalar snapshot v%d contains non-writable range group %d", md.GetVersion(), gid)
			}
			m.scalarRanges = append(m.scalarRanges, r)
			m.writableGIDs = append(m.writableGIDs, gid)
		}
		if len(m.scalarRanges) == 0 {
			return merr.WrapErrDataIntegrityMsg("scalar snapshot v%d has no writable range groups", md.GetVersion())
		}
		slices.Sort(m.writableGIDs)
		t.stable = m
		if t.plan.GetUseTwoTierShuffle() && len(m.writableGIDs) > maxTwoTierCoarseBuckets {
			m.useTwoTier = true
			return t.initTwoTierSpillers()
		}
		for _, gid := range m.writableGIDs {
			writer, wErr := t.newStableBucketWriter(ctx, gid, scope.FieldId, m.snapshotVersion, true)
			if wErr != nil {
				return wErr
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

	m.centroidsFile = vec.GetCentroidsFile()
	m.centroidsSize = vec.GetCentroidsFileSize()
	readerAt, err := m.openCentroidsReaderAt(ctx)
	if err != nil {
		return err
	}
	topo, err := clusterparquet.ReadCentroidsShuffleTopology(ctx, readerAt, int(vec.GetNumCentroids()))
	if err != nil {
		return err
	}
	snap, err = clusterutil.NewSnapshotWithTopology(md, topo)
	if err != nil {
		return err
	}
	disableBitset, writableCount := topo.BuildDisableBitset(md)
	if writableCount <= 0 {
		return merr.WrapErrDataIntegrityMsg("vector snapshot v%d has 0 writable centroids", md.GetVersion())
	}

	headLease, err := clusteringindex.DefaultProcessHeadCache().Acquire(ctx, cmAdapter, md)
	if err != nil {
		return err
	}
	deltaAcc, err := clusterutil.NewPlanDeltaAccumulator(md.GetDataType(), dim, vec.GetMetricType())
	if err != nil {
		headLease.Release()
		return err
	}

	m.snapshot = snap
	m.topo = topo
	m.disableBitset = disableBitset
	m.headLease = headLease
	m.vecByteWidth = int(dim) * clusterutil.VectorElementBytes(md.GetDataType())
	m.shuffleCache = make(map[int64]*cachedShuffleSeg)
	m.dtype = md.GetDataType()
	m.dim = dim
	m.metricType = vec.GetMetricType()
	m.deltaAcc = deltaAcc

	writableGroupSet := make(map[int64]struct{})
	for off, gid := range topo.GroupIDs {
		if topo.IsEffectiveCentroidWritable(md, off) {
			writableGroupSet[gid] = struct{}{}
		}
	}
	if specialGID > 0 {
		writableGroupSet[specialGID] = struct{}{}
	}
	m.writableGIDs = make([]int64, 0, len(writableGroupSet))
	for gid := range writableGroupSet {
		m.writableGIDs = append(m.writableGIDs, gid)
	}
	slices.Sort(m.writableGIDs)
	t.stable = m

	if t.plan.GetUseTwoTierShuffle() && len(m.writableGIDs) > maxTwoTierCoarseBuckets {
		m.useTwoTier = true
		return t.initTwoTierSpillers()
	}

	for _, gid := range m.writableGIDs {
		noMCLV := gid == specialGID
		writer, wErr := t.newStableBucketWriter(ctx, gid, scope.FieldId, m.snapshotVersion, noMCLV)
		if wErr != nil {
			return wErr
		}
		b := newClusterBuffer(len(t.clusterBuffers), writer, nil)
		m.groups[gid] = b
		t.clusterBuffers = append(t.clusterBuffers, b)
	}
	return nil
}

func (t *clusteringCompactionTask) newStableBucketWriter(
	ctx context.Context,
	groupID, fieldID, snapshotVersion int64,
	noMCLV bool,
) (*MultiSegmentWriter, error) {
	opts := t.getWriterOptsWithMCLV(!noMCLV)
	writer, err := NewMultiSegmentWriter(ctx, t.binlogIO, NewCompactionAllocator(t.segIDAlloc, t.logIDAlloc),
		t.plan.GetMaxSize(), t.plan.GetSchema(), t.compactionParams, t.plan.MaxSegmentRows,
		t.partitionID, t.collectionID, t.plan.Channel, 100, opts...,
	)
	if err != nil {
		return nil, err
	}
	writer.SetSegmentMaxRows(t.compactionParams.SegmentMaxRows)
	if noMCLV {
		writer.SetClusterOwnership(groupID, snapshotVersion)
	} else {
		writer.SetClusterSnapshotVersion(snapshotVersion)
	}
	return writer, nil
}

// assignVectorBatch computes (or replays from Window-0 cache) per-row target (dst_gid, dst_cid)
// assignments using process-cached HeadIndex + BitsetView, routing NULL rows exclusively to
// G_special (dst_cid = 0), retaining COSINE zero-norm rows in-place when their current L2
// centroid remains writable (or routing to the first writable centroid otherwise), and lazy-falling
// back to exact linear scan if HNSW returns slot < 0.
func (m *stableMapping) assignVectorBatch(
	ctx context.Context,
	segID int64,
	srcGID int64,
	r storage.Record,
	fieldID int64,
	isWindowZero bool,
	isLaterWindow bool,
	rowCursor *int,
	segCache **cachedShuffleSeg,
) ([]int64, *storage.VectorClusterRecordData, error) {
	rows := r.Len()
	if isLaterWindow && *segCache != nil {
		if *rowCursor+rows > len((*segCache).groups) {
			return nil, nil, merr.WrapErrDataIntegrityMsg("cached shuffle assignments shorter than rows on segment %d", segID)
		}
		groups := (*segCache).groups[*rowCursor : *rowCursor+rows]
		cids := (*segCache).clusterIDs[*rowCursor : *rowCursor+rows]
		*rowCursor += rows
		return groups, &storage.VectorClusterRecordData{
			FieldID: fieldID,
			Stats:   storage.VectorClusterStats{ClusterIDs: cids},
		}, nil
	}

	col, exists := storage.TryRecordColumn(r, fieldID)
	if !exists || col == nil {
		return nil, nil, merr.WrapErrDataIntegrityMsg("missing vector column %d on segment %d", fieldID, segID)
	}

	groups := make([]int64, rows)
	clusterIDs := make([]int32, rows)
	validBuf := make([]byte, 0, rows*m.vecByteWidth)
	validRows := make([]int, 0, rows)
	dimInt := int(m.dim)
	var scratchFP32 []float32
	var scratchFP64 []float64
	var oldCD *storage.VectorClusterRecordData
	var srcTbl *clusterutil.GroupOffsetTable
	var oldResolved bool
	firstWritableSlot := -2
	if m.metricType == "COSINE" {
		scratchFP64 = make([]float64, dimInt)
	}

	for i := 0; i < rows; i++ {
		rawVec, isNull, err := extractCompactionDenseVector(col, i, m.vecByteWidth)
		if err != nil {
			return nil, nil, err
		}
		if isNull {
			if m.specialGID <= 0 {
				return nil, nil, merr.WrapErrDataIntegrityMsg("NULL vector encountered without G_special on segment %d", segID)
			}
			groups[i] = m.specialGID
			clusterIDs[i] = 0
			continue
		}
		if m.metricType == "COSINE" {
			l2Norm, zErr := clusterutil.DecodeRawVectorToFloat64(rawVec, m.dtype, dimInt, scratchFP64)
			if zErr != nil {
				return nil, nil, zErr
			}
			if l2Norm <= 0 {
				if srcGID > 0 && (m.specialGID <= 0 || srcGID != m.specialGID) {
					if !oldResolved {
						oldCD = storage.GetRecordVectorClusterData(r)
						srcTbl, _ = m.snapshot.GroupOffsetIndex(srcGID)
						oldResolved = true
					}
					if oldCD != nil && i < len(oldCD.Stats.ClusterIDs) && srcTbl != nil {
						oldCID := oldCD.Stats.ClusterIDs[i]
						if oldSlot, ok := srcTbl.HeadOffset(oldCID); ok && !isSlotMaskedCompactor(m.disableBitset, oldSlot) && (m.useTwoTier || m.groups[srcGID] != nil) {
							groups[i] = srcGID
							clusterIDs[i] = oldCID
							continue
						}
					}
				}
				if firstWritableSlot == -2 {
					firstWritableSlot = firstUnmaskedSlotCompactor(m.disableBitset, m.topo.Len())
				}
				if firstWritableSlot < 0 {
					return nil, nil, merr.WrapErrDataIntegrityMsg("no writable centroid slot found for COSINE zero-norm vector on segment %d", segID)
				}
				cid, gid, ok := m.snapshot.ClusterIdentity(firstWritableSlot)
				if !ok || cid <= 0 || (!m.useTwoTier && m.groups[gid] == nil) {
					return nil, nil, merr.WrapErrDataIntegrityMsg("invalid writable centroid slot %d for COSINE zero-norm vector", firstWritableSlot)
				}
				groups[i] = gid
				clusterIDs[i] = cid
				continue
			}
			if l2Norm < 1e-12 {
				// Rescale tiny/subnormal nonzero vectors in transient SearchMasked query buffer so
				// single-precision FP32 squaring inside Knowhere never underflows ||v||_2 to 0.
				if scratchFP32 == nil {
					scratchFP32 = make([]float32, dimInt)
				}
				inv := 1.0 / l2Norm
				for d := 0; d < dimInt; d++ {
					scratchFP32[d] = float32(scratchFP64[d] * inv)
				}
				validBuf = appendEncodedFloat32VectorBytes(validBuf, m.dtype, scratchFP32)
				validRows = append(validRows, i)
				continue
			}
		}
		validBuf = append(validBuf, rawVec...)
		validRows = append(validRows, i)
	}

	if len(validRows) > 0 {
		slots, _, err := m.headLease.Index().SearchMasked(ctx, validBuf, int64(len(validRows)), 1, m.disableBitset, m.topo.Len())
		if err != nil {
			return nil, nil, err
		}
		for idx, rowIdx := range validRows {
			slot := int(slots[idx])
			if slot < 0 || slot >= m.topo.Len() || isSlotMaskedCompactor(m.disableBitset, slot) {
				fallbackVecs, fErr := m.ensureFallbackVectorsLoaded(ctx)
				if fErr != nil {
					return nil, nil, fErr
				}
				if scratchFP32 == nil {
					scratchFP32 = make([]float32, dimInt)
				}
				rawSlice := validBuf[idx*m.vecByteWidth : (idx+1)*m.vecByteWidth]
				if _, dErr := clusterutil.DecodeRawVectorToFloat32(rawSlice, m.dtype, dimInt, scratchFP32); dErr != nil {
					return nil, nil, dErr
				}
				slot = exactLinearScanWritableSlotCompactor(scratchFP32, fallbackVecs, dimInt, m.metricType, m.disableBitset, m.topo.Len())
				if slot < 0 {
					return nil, nil, merr.WrapErrDataIntegrityMsg("no writable centroid slot found during shuffle fallback on segment %d", segID)
				}
			}
			cid, gid, ok := m.snapshot.ClusterIdentity(slot)
			if !ok || cid <= 0 {
				return nil, nil, merr.WrapErrDataIntegrityMsg("invalid shuffle centroid slot %d", slot)
			}
			if !m.useTwoTier && m.groups[gid] == nil {
				return nil, nil, merr.WrapErrDataIntegrityMsg("shuffle routed to non-writable or unknown group %d", gid)
			}
			groups[rowIdx] = gid
			clusterIDs[rowIdx] = cid
		}
	}

	if isWindowZero && m.windowTracking {
		if *segCache == nil {
			*segCache = &cachedShuffleSeg{}
		}
		(*segCache).groups = append((*segCache).groups, groups...)
		(*segCache).clusterIDs = append((*segCache).clusterIDs, clusterIDs...)
	}
	*rowCursor += rows

	return groups, &storage.VectorClusterRecordData{
		FieldID: fieldID,
		Stats:   storage.VectorClusterStats{ClusterIDs: clusterIDs},
	}, nil
}
