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
	sio "io"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type shuffleSortKeyKind uint8

const (
	shuffleKeyInt64 shuffleSortKeyKind = iota
	shuffleKeyString
)

type shuffleSortKeyCol struct {
	kind shuffleSortKeyKind
	i64  []int64
	str  *array.String
}

func resolveClusterSortFieldIDs(_ *schemapb.CollectionSchema, pkField *schemapb.FieldSchema) ([]int64, error) {
	if pkField == nil {
		return nil, merr.WrapErrServiceInternalMsg("no primary key field found")
	}
	return []int64{pkField.GetFieldID()}, nil
}

// canPreserveSortedClusterShuffle reports whether this ClusterShuffleCompaction plan can
// stream rows in globally sorted key order via K-way merge and mark outputs IsSorted=true,
// bypassing follow-up private SortCompaction tasks on every output segment.
func (t *clusteringCompactionTask) canPreserveSortedClusterShuffle() bool {
	if t.stable == nil || len(t.sortByFieldIDs) == 0 {
		return false
	}
	if !compaction.CanMergeSort(t.plan, t.compactionParams) {
		return false
	}
	schema := t.plan.GetSchema()
	for _, fid := range t.sortByFieldIDs {
		f := typeutil.GetField(schema, fid)
		if f == nil {
			return false
		}
		if f.GetDataType() != schemapb.DataType_Int64 && f.GetDataType() != schemapb.DataType_VarChar {
			return false
		}
	}
	return true
}

func schemaHasTextMatchField(schema *schemapb.CollectionSchema) bool {
	if schema == nil {
		return false
	}
	for _, f := range schema.GetFields() {
		if typeutil.IsTextMatchEnabled(f) {
			return true
		}
	}
	return false
}

// finalizeSortedClusterOutputs marks every output segment as sorted (PK or namespace-PK)
// and builds inline text indexes for enable_match fields, mirroring mixCompactionTask.
func (t *clusteringCompactionTask) finalizeSortedClusterOutputs(ctx context.Context, segments []*datapb.CompactionSegment) error {
	if !t.preserveSorted {
		return nil
	}
	for _, seg := range segments {
		seg.IsSorted = true
	}
	if !schemaHasTextMatchField(t.plan.GetSchema()) {
		return nil
	}
	cm := t.stable.cmAdapter
	for _, seg := range segments {
		if seg.GetNumOfRows() == 0 {
			continue
		}
		textStatsLogs, err := createTextIndex(
			ctx, cm, t.plan, t.compactionParams,
			seg.GetStorageVersion(), t.collectionID, t.partitionID, seg.GetSegmentID(), t.GetPlanID(), seg,
		)
		if err != nil {
			return err
		}
		if seg.GetManifest() != "" && len(textStatsLogs) > 0 {
			statEntries := packed.TextIndexStatEntries(textStatsLogs, t.plan.GetCurrentScalarIndexVersion())
			newManifest, mErr := packed.AddStatsToManifest(seg.GetManifest(), t.compactionParams.StorageConfig, statEntries)
			if mErr != nil {
				return mErr
			}
			seg.Manifest = newManifest
		}
		seg.TextStatsLogs = textStatsLogs
	}
	return nil
}

type sortedShuffleSource struct {
	seg           *datapb.CompactionSegmentBinlogs
	rr            storage.RecordReader
	entityFilter  compaction.EntityFilter
	isInputL2     bool
	isNormalVecL2 bool

	segDelta       *clusterutil.PlanDeltaAccumulator
	segGroupDeltas map[int64]int64
	segNullDeltas  map[int64]int64
	segChangedRows int64

	pendingBufs      []bool
	shuffleSegCache  *cachedShuffleSeg
	shuffleRowCursor int

	rec            storage.Record
	pos            int
	keyCols        []shuffleSortKeyCol
	pkCol          arrow.Array
	tsCol          *array.Int64
	ttlCol         arrow.Array
	ckCol          arrow.Array
	deltaVecCol    arrow.Array
	oldClusterData *storage.VectorClusterRecordData
	groups         []int64
	clusterData    *storage.VectorClusterRecordData
	recordsByGroup map[int64]storage.Record

	stagedRow    int
	stagedDstGID int64
	stagedDstCID int32
	remained     int64
}

type shuffleSourceHeap struct {
	items   []int
	sources []*sortedShuffleSource
	nk      int
}

func (h *shuffleSourceHeap) compare(ai, bi int) int {
	a, b := h.sources[ai], h.sources[bi]
	ar, br := a.stagedRow, b.stagedRow
	for fp := 0; fp < h.nk; fp++ {
		ca, cb := &a.keyCols[fp], &b.keyCols[fp]
		switch ca.kind {
		case shuffleKeyInt64:
			av, bv := ca.i64[ar], cb.i64[br]
			if av != bv {
				if av < bv {
					return -1
				}
				return 1
			}
		case shuffleKeyString:
			av, bv := ca.str.Value(ar), cb.str.Value(br)
			if av != bv {
				if av < bv {
					return -1
				}
				return 1
			}
		}
	}
	if ai < bi {
		return -1
	}
	if ai > bi {
		return 1
	}
	return 0
}

func (h *shuffleSourceHeap) push(idx int) {
	h.items = append(h.items, idx)
	i := len(h.items) - 1
	for i > 0 {
		p := (i - 1) / 2
		if h.compare(h.items[i], h.items[p]) >= 0 {
			break
		}
		h.items[i], h.items[p] = h.items[p], h.items[i]
		i = p
	}
}

func (h *shuffleSourceHeap) pop() int {
	n := len(h.items) - 1
	top := h.items[0]
	h.items[0] = h.items[n]
	h.items = h.items[:n]
	i := 0
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		best := l
		if r := l + 1; r < n && h.compare(h.items[r], h.items[l]) < 0 {
			best = r
		}
		if h.compare(h.items[i], h.items[best]) <= 0 {
			break
		}
		h.items[i], h.items[best] = h.items[best], h.items[i]
		i = best
	}
	return top
}

// mapSegmentsSorted streams already-sorted input segments in globally ascending sortByFieldIDs
// order via K-way merge into either Two-Tier coarse spillers (isTwoTier=true) or the active
// window's ClusterBuffers (isTwoTier=false), preserving exact per-segment delta accounting and
// Knowhere batch Vector assignment performance.
func (t *clusteringCompactionTask) mapSegmentsSorted(
	ctx context.Context,
	inputSegments []*datapb.CompactionSegmentBinlogs,
	isTwoTier bool,
) error {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, fmt.Sprintf("mapSegmentsSorted-%d", t.GetPlanID()))
	defer span.End()

	if len(inputSegments) == 0 {
		return nil
	}
	processStart := time.Now()
	isVectorStable := !t.stable.isScalar
	isScalarStable := t.stable.isScalar
	isWindowZero := isTwoTier || (len(t.clusterBuffers) > 0 && t.clusterBuffers[0].id == 0)
	isLaterWindow := !isTwoTier && len(t.clusterBuffers) > 0 && t.clusterBuffers[0].id > 0
	var loID, hiID int
	if !isTwoTier && len(t.clusterBuffers) > 0 {
		loID = t.clusterBuffers[0].id
		hiID = t.clusterBuffers[len(t.clusterBuffers)-1].id
	}

	hasTTLField := t.ttlFieldID >= common.StartOfUserFieldID
	var ttlField *schemapb.FieldSchema
	if hasTTLField {
		ttlField = typeutil.GetField(t.plan.Schema, t.ttlFieldID)
	}

	readerBudget := max(int64(1), t.bufferSize/2)
	readCtx := ctx
	if t.stable.specialGID > 0 {
		readCtx = withSpecialClusterGroupID(ctx, t.stable.specialGID)
	}
	deltaOpts := []storage.RwOption{
		storage.WithDownloader(t.binlogIO.Download),
		storage.WithStorageConfig(t.compactionParams.StorageConfig),
	}

	sources := make([]*sortedShuffleSource, 0, len(inputSegments))
	defer func() {
		for _, src := range sources {
			if src != nil && src.rr != nil {
				_ = src.rr.Close()
			}
		}
	}()

	nk := len(t.sortByFieldIDs)
	for _, segment := range inputSegments {
		delta, err := compaction.ComposeDeleteFromDeltalogs(ctx, t.primaryKeyField.DataType, segment, deltaOpts...)
		if err != nil {
			return err
		}
		entityFilter := compaction.NewEntityFilter(delta, t.plan.GetCollectionTtl(), t.currentTime, segment.GetCommitTimestamp())

		textDecodeConfigs, err := t.lobContext.GetSourceTextColumnConfigs(segment.GetManifest())
		if err != nil {
			return err
		}
		rr, existingFields, err := newTextDecodedCompactionSegmentRecordReader(readCtx, segment, t.plan.Schema, t.compactionParams.StorageConfig, textDecodeConfigs,
			storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
				return t.binlogIO.Download(ctx, paths)
			}),
			storage.WithCollectionID(t.GetCollection()),
			storage.WithVersion(segment.StorageVersion),
			storage.WithBufferSize(readerBudget),
			storage.WithStorageConfig(t.compactionParams.StorageConfig),
		)
		if err != nil {
			if err == sio.EOF {
				continue
			}
			mlog.Warn(ctx, "new binlog record reader wrong in sorted shuffle", mlog.Err(err))
			return err
		}
		materializer, err := NewRecordMaterializer(t.plan.Schema, t.plan.Schema.GetFunctions(), existingFields)
		if err != nil {
			_ = rr.Close()
			return err
		}
		rr = newMaterializedRecordReader(rr, materializer)
		rr = wrapReaderWithTimestampOverwrite(rr, segment.GetCommitTimestamp())

		isInputL2 := segment.GetClusterGroupId() > 0
		isNormalVecL2 := isInputL2 && isVectorStable && (t.stable.specialGID <= 0 || segment.GetClusterGroupId() != t.stable.specialGID)

		src := &sortedShuffleSource{
			seg:           segment,
			rr:            rr,
			entityFilter:  entityFilter,
			isInputL2:     isInputL2,
			isNormalVecL2: isNormalVecL2,
			keyCols:       make([]shuffleSortKeyCol, nk),
		}
		if isWindowZero {
			src.segGroupDeltas = make(map[int64]int64)
			src.segNullDeltas = make(map[int64]int64)
			if isVectorStable && t.stable.deltaAcc != nil {
				src.segDelta, err = clusterutil.NewPlanDeltaAccumulator(t.stable.dtype, t.stable.dim, t.stable.metricType)
				if err != nil {
					_ = rr.Close()
					return err
				}
			}
		}
		if isVectorStable && isLaterWindow {
			src.shuffleSegCache = t.stable.getShuffleCache(segment.GetSegmentID())
		}
		if isWindowZero && !isTwoTier && t.stable.windowTracking && t.stable.totalBuffers > len(t.clusterBuffers) {
			src.pendingBufs = make([]bool, t.stable.totalBuffers)
		}
		sources = append(sources, src)
	}

	if len(sources) == 0 {
		return nil
	}

	done := ctx.Done()
	advanceRecord := func(src *sortedShuffleSource) error {
		for {
			select {
			case <-done:
				return ctx.Err()
			default:
			}
			r, err := src.rr.Next()
			if err != nil {
				src.rec = nil
				src.groups = nil
				src.clusterData = nil
				src.recordsByGroup = nil
				return err
			}
			if r.Len() == 0 {
				continue
			}

			if isVectorStable {
				groups, clusterData, err := t.stable.assignVectorBatch(
					ctx, src.seg.GetSegmentID(), src.seg.GetClusterGroupId(), r, t.clusteringKeyField.GetFieldID(),
					isWindowZero, isLaterWindow, &src.shuffleRowCursor, &src.shuffleSegCache,
				)
				if err != nil {
					return err
				}
				if isLaterWindow {
					hasInWindow := false
					for _, g := range groups {
						id := t.stable.groups[g].id
						if id >= loID && id <= hiID {
							hasInWindow = true
							break
						}
					}
					if !hasInWindow {
						continue
					}
				}
				src.groups = groups
				src.clusterData = clusterData
				if !isTwoTier {
					src.recordsByGroup = make(map[int64]storage.Record)
				}
			}

			for fp, fid := range t.sortByFieldIDs {
				col, exists := storage.TryRecordColumn(r, fid)
				if !exists || col == nil {
					return merr.WrapErrServiceInternalMsg("missing sort key field %d in sorted shuffle record", fid)
				}
				switch a := col.(type) {
				case *array.Int64:
					src.keyCols[fp] = shuffleSortKeyCol{kind: shuffleKeyInt64, i64: a.Int64Values()}
				case *array.String:
					src.keyCols[fp] = shuffleSortKeyCol{kind: shuffleKeyString, str: a}
				default:
					return merr.WrapErrStorageMsg("unsupported type for shuffle sorting key")
				}
			}

			pkCol, _ := storage.TryRecordColumn(r, t.primaryKeyField.GetFieldID())
			ts, exists := storage.TryRecordColumn(r, common.TimeStampField)
			tsCol, ok := ts.(*array.Int64)
			if !exists || !ok {
				return merr.WrapErrServiceInternalMsg("timestamp field is not an int64 column in clustering compaction record")
			}
			src.pkCol = pkCol
			src.tsCol = tsCol
			if hasTTLField {
				src.ttlCol, _ = storage.TryRecordColumn(r, t.ttlFieldID)
			}
			if isScalarStable {
				src.ckCol, _ = storage.TryRecordColumn(r, t.clusteringKeyField.GetFieldID())
			}
			if isVectorStable && isWindowZero {
				src.deltaVecCol, _ = storage.TryRecordColumn(r, t.clusteringKeyField.GetFieldID())
				if src.isNormalVecL2 {
					oldCD := storage.GetRecordVectorClusterData(r)
					if oldCD == nil || len(oldCD.Stats.ClusterIDs) != r.Len() {
						return merr.WrapErrDataIntegrityMsg("normal Vector L2 segment %d missing MCLV during ClusterShuffle", src.seg.GetSegmentID())
					}
					src.oldClusterData = oldCD
				}
			}

			src.rec = r
			src.pos = 0
			return nil
		}
	}

	h := &shuffleSourceHeap{
		items:   make([]int, 0, len(sources)),
		sources: sources,
		nk:      nk,
	}

	seedNext := func(ri int) error {
		src := sources[ri]
		for {
			if src.rec == nil {
				if err := advanceRecord(src); err != nil {
					if err == sio.EOF {
						return nil
					}
					return err
				}
			}
			r := src.rec
			for src.pos < r.Len() {
				row := src.pos
				src.pos++

				if isVectorStable && isLaterWindow {
					bufID := t.stable.groups[src.groups[row]].id
					if bufID < loID || bufID > hiID {
						continue
					}
				}
				pk, err := clusteringScalarValue(src.pkCol, t.primaryKeyField, row)
				if err != nil {
					return err
				}
				expireTs := int64(-1)
				if hasTTLField {
					value, err := clusteringScalarValue(src.ttlCol, ttlField, row)
					if err != nil {
						return err
					}
					if timestamp, ok := value.(int64); ok {
						expireTs = timestamp
					}
				}
				if src.entityFilter.Filtered(pk, uint64(src.tsCol.Value(row)), expireTs) {
					if isWindowZero && src.isInputL2 {
						src.segChangedRows++
						srcGID := src.seg.GetClusterGroupId()
						if src.isNormalVecL2 {
							rawVec, isNull, vErr := extractCompactionDenseVector(src.deltaVecCol, row, t.stable.vecByteWidth)
							if vErr != nil {
								return vErr
							}
							if isNull {
								return merr.WrapErrDataIntegrityMsg("unexpected NULL vector in normal Vector L2 segment %d", src.seg.GetSegmentID())
							}
							oldKey := clusterutil.ClusterKey{
								GroupID:   srcGID,
								ClusterID: src.oldClusterData.Stats.ClusterIDs[row],
							}
							if err := src.segDelta.AddRawVector(oldKey, rawVec, -1); err != nil {
								return err
							}
						} else {
							src.segGroupDeltas[srcGID]--
							if isCompactionClusterKeyNull(r, t.clusteringKeyField, row) {
								src.segNullDeltas[srcGID]--
							}
						}
					}
					continue
				}

				var dstGID int64
				var dstCID int32
				if isVectorStable {
					dstGID = src.groups[row]
					dstCID = src.clusterData.Stats.ClusterIDs[row]
					if isWindowZero {
						rawVec, isNull, vErr := extractCompactionDenseVector(src.deltaVecCol, row, t.stable.vecByteWidth)
						if vErr != nil {
							return vErr
						}
						if !src.isInputL2 {
							src.segChangedRows++
							if dstGID != t.stable.specialGID {
								if err := src.segDelta.AddRawVector(clusterutil.ClusterKey{GroupID: dstGID, ClusterID: dstCID}, rawVec, +1); err != nil {
									return err
								}
							} else {
								src.segGroupDeltas[dstGID]++
								if isNull {
									src.segNullDeltas[dstGID]++
								}
							}
						} else if src.isNormalVecL2 {
							oldKey := clusterutil.ClusterKey{
								GroupID:   src.seg.GetClusterGroupId(),
								ClusterID: src.oldClusterData.Stats.ClusterIDs[row],
							}
							if dstGID == t.stable.specialGID {
								if err := src.segDelta.AddRawVector(oldKey, rawVec, -1); err != nil {
									return err
								}
								src.segGroupDeltas[dstGID]++
								if isNull {
									src.segNullDeltas[dstGID]++
								}
							} else if newKey := (clusterutil.ClusterKey{GroupID: dstGID, ClusterID: dstCID}); newKey != oldKey {
								if err := src.segDelta.AddRawVector(oldKey, rawVec, -1); err != nil {
									return err
								}
								if err := src.segDelta.AddRawVector(newKey, rawVec, +1); err != nil {
									return err
								}
							}
						}
					}
				} else if isScalarStable {
					scalarKey, err := clusteringScalarValue(src.ckCol, t.clusteringKeyField, row)
					if err != nil {
						return err
					}
					if scalarKey == nil && t.stable.scalarNullGID <= 0 {
						return merr.WrapErrDataIntegrityMsg(
							"NULL scalar clustering key encountered on sorted segment %d without contains_null group in snapshot v%d",
							src.seg.GetSegmentID(), t.stable.snapshotVersion,
						)
					}
					_, dstGID, err = clusterutil.FindScalarGroupWithNullGroup(
						t.clusteringKeyField.GetDataType(), t.stable.scalarRanges, t.stable.scalarNullGID, scalarKey,
					)
					if err != nil {
						return err
					}
					if isWindowZero {
						if !src.isInputL2 {
							src.segChangedRows++
							src.segGroupDeltas[dstGID]++
							if scalarKey == nil {
								src.segNullDeltas[dstGID]++
							}
						} else if dstGID != src.seg.GetClusterGroupId() {
							srcGID := src.seg.GetClusterGroupId()
							src.segGroupDeltas[srcGID]--
							src.segGroupDeltas[dstGID]++
							if scalarKey == nil {
								src.segNullDeltas[srcGID]--
								src.segNullDeltas[dstGID]++
							}
						}
					}
				}

				if !isTwoTier {
					clusterBuffer := t.stable.groups[dstGID]
					if clusterBuffer == nil {
						return merr.WrapErrDataIntegrityMsg("sorted shuffle routed to unknown group %d", dstGID)
					}
					if clusterBuffer.id < loID || clusterBuffer.id > hiID {
						if src.pendingBufs != nil {
							src.pendingBufs[clusterBuffer.id] = true
						}
						continue
					}
				}

				src.stagedRow = row
				src.stagedDstGID = dstGID
				src.stagedDstCID = dstCID
				h.push(ri)
				return nil
			}
			src.rec = nil
		}
	}

	for ri := range sources {
		if err := seedNext(ri); err != nil {
			return err
		}
	}

	var emitted int64
	for len(h.items) > 0 {
		select {
		case <-done:
			return ctx.Err()
		default:
		}
		ri := h.pop()
		src := sources[ri]
		row := src.stagedRow
		dstGID := src.stagedDstGID
		dstCID := src.stagedDstCID

		if isTwoTier {
			coarseIdx, ok := t.stable.groupToCoarse[dstGID]
			if !ok || coarseIdx < 0 || coarseIdx >= len(t.stable.coarseSpillers) {
				return merr.WrapErrDataIntegrityMsg("two-tier shuffle routed to unknown target group %d", dstGID)
			}
			if err := t.stable.coarseSpillers[coarseIdx].AppendRow(src.rec, row, dstGID, dstCID); err != nil {
				return err
			}
			src.remained++
			emitted++
		} else {
			clusterBuffer := t.stable.groups[dstGID]
			record := src.rec
			if isVectorStable && dstGID != t.stable.specialGID {
				wrapped := src.recordsByGroup[dstGID]
				if wrapped == nil {
					d := *src.clusterData
					d.GroupID = dstGID
					var wErr error
					wrapped, wErr = storage.WithRecordVectorClusterData(src.rec, &d)
					if wErr != nil {
						return wErr
					}
					src.recordsByGroup[dstGID] = wrapped
				}
				record = wrapped
			}
			if err := clusterBuffer.WriteRecord(record, row); err != nil {
				return err
			}
			t.writtenRowNum.Inc()
			src.remained++
			emitted++
			if (emitted+1)%100 == 0 && t.getBufferTotalUsedMemorySize() > t.getMemoryBufferHighWatermark() {
				if err := t.flushLargestBuffers(ctx); err != nil {
					return err
				}
			}
		}

		if err := seedNext(ri); err != nil {
			return err
		}
	}

	for _, src := range sources {
		if src.pendingBufs != nil {
			t.stable.setSegmentPendingBuffers(src.seg.GetSegmentID(), src.pendingBufs)
		}
		if isWindowZero && src.shuffleSegCache != nil {
			t.stable.setShuffleCache(src.seg.GetSegmentID(), src.shuffleSegCache)
		}
		if isWindowZero {
			if err := t.stable.mergeSegmentAccounting(src.segDelta, src.segGroupDeltas, src.segNullDeltas, src.segChangedRows); err != nil {
				return err
			}
			metrics.DataNodeCompactionDeleteCount.WithLabelValues(fmt.Sprint(t.collectionID)).Add(float64(src.entityFilter.GetDeltalogDeleteCount()))
			metrics.DataNodeCompactionMissingDeleteCount.WithLabelValues(fmt.Sprint(t.collectionID)).Add(float64(src.entityFilter.GetMissingDeleteCount()))
		}
	}

	mlog.Info(ctx, "sorted cluster shuffle mapping pass end",
		mlog.Int64("planID", t.GetPlanID()),
		mlog.Bool("twoTier", isTwoTier),
		mlog.Int("inputSegments", len(sources)),
		mlog.Int64("emittedRows", emitted),
		mlog.Duration("elapse", time.Since(processStart)))
	return nil
}
