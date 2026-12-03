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
	"math"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type binlogBlobWriter struct {
	io io.BinlogIO
}

func (w binlogBlobWriter) Write(ctx context.Context, key string, data []byte) error {
	return w.io.Upload(ctx, map[string][]byte{key: data})
}

type stableMapping struct {
	snapshot          *clusterutil.Snapshot
	snapshotVersion   int64
	numClusters       int
	files             map[int64]string
	groups            map[int64]*ClusterBuffer
	drift             *analyzecgowrapper.ClusterDrift
	driftPartialPath  string
	vecByteWidth      int
	hasL1             bool
	expectedRef       *clusteringpb.ClusterSnapshotRef
	expectedMeta      *clusteringpb.ClusterStatsSnapshot
	prevKeys          *clusteringpb.ClusteringCentroidsStats
	r0Meta            *clusteringpb.ClusterStatsSnapshot
	r0Keys            *clusteringpb.ClusteringCentroidsStats
	r0Counts          []int64
	l1Counts          []int64
	l2Mu              sync.Mutex
	l2Deltas          []int64
	windowTracking    bool
	totalBuffers      int
	pendingBuffers    map[int64][]bool
	publishedSnapshot *clusteringpb.ClusterSnapshotRef
	snapshotDecided   bool
}

func (m *stableMapping) close() {
	if m != nil && m.drift != nil {
		_ = m.drift.Close()
		m.drift = nil
	}
}

func (m *stableMapping) addL2Deltas(deltas []int64) {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	for i, d := range deltas {
		if d != 0 {
			m.l2Deltas[i] += d
		}
	}
}

func (m *stableMapping) addL1Counts(counts []int64) {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	for i, c := range counts {
		if c != 0 {
			m.l1Counts[i] += c
		}
	}
}

func (m *stableMapping) addR0Counts(counts []int64) {
	m.l2Mu.Lock()
	defer m.l2Mu.Unlock()
	for i, c := range counts {
		if c != 0 {
			m.r0Counts[i] += c
		}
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

func parseAnalyzeResultPath(root, analyzeResultPath string) (int64, int64, bool) {
	version, err := strconv.ParseInt(path.Base(analyzeResultPath), 10, 64)
	if err != nil || version <= 0 {
		return 0, 0, false
	}
	taskID, err := strconv.ParseInt(path.Base(path.Dir(analyzeResultPath)), 10, 64)
	if err != nil || taskID <= 0 {
		return 0, 0, false
	}
	return taskID, version, analyzeResultPath == metautil.BuildClusterAnalyzeResultPath(root, taskID, version)
}

// initialClusterIdentities assigns deterministic stable cluster IDs and group IDs
// for first training (R0). Empty buckets inherit the smallest occupied group ID.
func initialClusterIdentities(first int64, groups []int32, counts []int64) ([]int64, []int64, error) {
	k := int64(len(groups))
	if k <= 0 || len(groups) != len(counts) || first <= 0 || k > (math.MaxInt64-first)/2 {
		return nil, nil, merr.WrapErrDataIntegrityMsg("invalid stable cluster ID allocation")
	}
	fallback := int32(math.MaxInt32)
	for i, g := range groups {
		if int64(g) >= k || g < -1 || counts[i] < 0 || (counts[i] > 0 && g < 0) {
			return nil, nil, merr.WrapErrDataIntegrityMsg("invalid first training group")
		}
		if g >= 0 && counts[i] > 0 && g < fallback {
			fallback = g
		}
	}
	if fallback == math.MaxInt32 {
		return nil, nil, merr.WrapErrDataIntegrityMsg("no occupied cluster after first training")
	}
	ids := make([]int64, k)
	owners := make([]int64, k)
	for i, g := range groups {
		if g < 0 {
			g = fallback
		}
		ids[i] = first + int64(i)
		owners[i] = first + k + int64(g)
	}
	return ids, owners, nil
}

func validateSnapshotRefPath(root string, scope *clusteringpb.ClusterScope, ref *clusteringpb.ClusterSnapshotRef) bool {
	return ref != nil && proto.Equal(scope, ref.GetScope()) && ref.GetVersion() > 0 &&
		ref.GetPath() == metautil.BuildClusterStatsSnapshotPath(root, scope.CollectionId, scope.PartitionId, scope.Channel, scope.FieldId, ref.GetVersion())
}

func (t *clusteringCompactionTask) prepareStableMapping(ctx context.Context) error {
	mode := t.plan.GetAnalyzeMode()
	if mode != clusteringpb.AnalyzeMode_TrainAndAssign && mode != clusteringpb.AnalyzeMode_AssignOnly {
		return merr.WrapErrDataIntegrityMsg("invalid global mapping analyze mode %s", mode)
	}
	scope := &clusteringpb.ClusterScope{
		CollectionId: t.collectionID,
		PartitionId:  t.partitionID,
		Channel:      t.plan.GetChannel(),
		FieldId:      t.clusteringKeyField.GetFieldID(),
	}
	if !typeutil.IsVectorType(t.clusteringKeyField.GetDataType()) || t.clusteringKeyField.GetNullable() {
		return merr.WrapErrDataIntegrityMsg("invalid or nullable clustering key field %d on vector mapping plan", scope.FieldId)
	}
	root := t.compactionParams.StorageConfig.GetRootPath()
	analyzeResultPath := t.plan.GetAnalyzeResultPath()
	if _, _, ok := parseAnalyzeResultPath(root, analyzeResultPath); !ok {
		return merr.WrapErrDataIntegrityMsg("invalid Analyze result path %q", analyzeResultPath)
	}
	driftPartialPath := t.plan.GetClusterDriftPartialPath()
	if driftPartialPath != "" {
		planID, _, ok := metautil.ParseClusterDriftPartialPath(root, driftPartialPath)
		if mode != clusteringpb.AnalyzeMode_AssignOnly || !ok || planID != t.plan.GetPlanID() {
			return merr.WrapErrDataIntegrityMsg("invalid cluster drift partial path %q", driftPartialPath)
		}
	}
	dim, err := typeutil.GetDim(t.clusteringKeyField)
	if err != nil {
		return err
	}

	var hasL1 bool
	for _, s := range t.plan.GetSegmentBinlogs() {
		if clusterutil.MixLevel(s.GetLevel()) == datapb.SegmentLevel_L1 {
			hasL1 = true
			break
		}
	}

	candidate := t.plan.GetClusterCandidateSnapshot()
	var mapping *stableMapping
	var descriptor *clusteringpb.ClusterStatsSnapshot

	if candidate != nil {
		if t.plan.GetClusterAttempt() <= 0 || !validateSnapshotRefPath(root, scope, candidate) {
			return merr.WrapErrDataIntegrityMsg("invalid candidate cluster snapshot on plan %d", t.plan.GetPlanID())
		}
		if mode == clusteringpb.AnalyzeMode_TrainAndAssign {
			expected := t.plan.GetClusterExpectedSnapshot()
			if expected != nil && (!validateSnapshotRefPath(root, scope, expected) || candidate.GetVersion() <= expected.GetVersion()) {
				return merr.WrapErrDataIntegrityMsg("invalid TrainAndAssign expected/candidate snapshot pair on plan %d", t.plan.GetPlanID())
			}
			centroidsFile := t.plan.GetAnalyzeCentroidsFile()
			if centroidsFile == "" || !strings.HasPrefix(centroidsFile, strings.TrimSuffix(analyzeResultPath, "/")+"/") {
				return merr.WrapErrDataIntegrityMsg("invalid trained centroids file %q", centroidsFile)
			}
			blobs, err := t.binlogIO.Download(ctx, []string{centroidsFile})
			if err != nil {
				return err
			}
			if len(blobs) != 1 {
				return merr.WrapErrDataIntegrityMsg("missing trained centroids file %q", centroidsFile)
			}
			keys := new(clusteringpb.ClusteringCentroidsStats)
			if err := proto.Unmarshal(blobs[0], keys); err != nil {
				return merr.WrapErrDataIntegrity(err, "decode trained centroids")
			}
			counts := keys.GetNumInCentroid()
			if int64(len(keys.GetCentroids())) != t.plan.GetClusterNumClusters() || len(counts) != len(keys.GetCentroids()) {
				return merr.WrapErrDataIntegrityMsg("unexpected first training geometry")
			}
			cfg := &paramtable.Get().KnowhereConfig
			planParams := maps.Clone(cfg.GetCompactionPlanParams())
			if planParams == nil {
				planParams = make(map[string]string, 1)
			}
			planParams["metric_type"] = t.plan.GetClusterMetricType()
			groups, err := analyzecgowrapper.BuildCompactionPlan(ctx, keys, t.clusteringKeyField.GetDataType(), counts, cfg.ClusterType.GetValue(), planParams, t.plan.GetPreferSegmentRows())
			if err != nil {
				return err
			}
			ids, groupIDs, err := initialClusterIdentities(t.plan.GetClusterStableIdBegin(), groups, counts)
			if err != nil {
				return err
			}
			attemptPrefix := metautil.ClusterAttemptPrefix(root, t.plan.GetPlanID(), t.plan.GetClusterAttempt())
			storedKeys := proto.Clone(keys).(*clusteringpb.ClusteringCentroidsStats)
			storedKeys.NumInCentroid = nil
			keyBytes, err := proto.Marshal(storedKeys)
			if err != nil {
				return err
			}
			md := &clusteringpb.ClusterStatsSnapshot{
				FormatVersion:      clusterutil.SnapshotFormatVersion,
				Scope:              scope,
				Version:            candidate.GetVersion(),
				CentroidsVersion:   candidate.GetVersion(),
				DataType:           t.clusteringKeyField.GetDataType(),
				Dim:                dim,
				MetricType:         t.plan.GetClusterMetricType(),
				ClusterIds:         ids,
				ClusterGroupIds:    groupIDs,
				CentroidsFile:      attemptPrefix + "centroids.pb",
				CentroidsFileSize:  int64(len(keyBytes)),
				HeadIndexFiles:     []string{attemptPrefix + "head/placeholder"},
				HeadIndexVersion:   clusteringindex.DefaultHeadVersion(),
				HeadIndexParams:    maps.Clone(cfg.GetClusterIndexParams()),
				ClusterCountFile:   attemptPrefix + "cluster_counts",
				GroupScoreVersions: analyzecgowrapper.InitialGroupScoreVersions(candidate.GetVersion(), groupIDs),
			}
			snapshot, err := clusterutil.NewSnapshot(md)
			if err != nil {
				return err
			}
			descriptor = md
			mapping = &stableMapping{
				snapshot:        snapshot,
				snapshotVersion: candidate.GetVersion(),
				numClusters:     len(ids),
				files:           make(map[int64]string, len(t.plan.GetSegmentBinlogs())),
				groups:          make(map[int64]*ClusterBuffer),
				hasL1:           hasL1,
				expectedRef:     expected,
				r0Meta:          md,
				r0Keys:          storedKeys,
				r0Counts:        make([]int64, len(ids)),
			}
		} else {
			expected := t.plan.GetClusterExpectedSnapshot()
			if !validateSnapshotRefPath(root, scope, expected) || candidate.GetVersion() <= expected.GetVersion() {
				return merr.WrapErrDataIntegrityMsg("invalid AssignOnly expected/candidate snapshot pair on plan %d", t.plan.GetPlanID())
			}
			blobs, err := t.binlogIO.Download(ctx, []string{expected.GetPath()})
			if err != nil {
				return err
			}
			if len(blobs) != 1 {
				return merr.WrapErrDataIntegrityMsg("missing expected snapshot %q", expected.GetPath())
			}
			snapshot, err := clusterutil.UnmarshalSnapshot(blobs[0])
			if err != nil {
				return err
			}
			descriptor = snapshot.Metadata()
			if err = clusterutil.ValidateSnapshotBinding(descriptor, expected); err != nil {
				return err
			}
			if descriptor.GetDim() != dim || descriptor.GetDataType() != t.clusteringKeyField.GetDataType() {
				return merr.WrapErrDataIntegrityMsg("mapping snapshot geometry differs from schema")
			}
			k := len(descriptor.GetClusterIds())
			mapping = &stableMapping{
				snapshot:         snapshot,
				snapshotVersion:  descriptor.GetVersion(),
				numClusters:      k,
				files:            make(map[int64]string, len(t.plan.GetSegmentBinlogs())),
				groups:           make(map[int64]*ClusterBuffer),
				driftPartialPath: driftPartialPath,
				hasL1:            hasL1,
				expectedRef:      expected,
				expectedMeta:     descriptor,
			}
			if hasL1 || driftPartialPath != "" {
				centroidBlobs, err := t.binlogIO.Download(ctx, []string{descriptor.GetCentroidsFile()})
				if err != nil {
					return err
				}
				if len(centroidBlobs) != 1 || int64(len(centroidBlobs[0])) != descriptor.GetCentroidsFileSize() {
					return merr.WrapErrDataIntegrityMsg("mapping centroid file size differs from snapshot")
				}
				prevKeys := new(clusteringpb.ClusteringCentroidsStats)
				if err := proto.Unmarshal(centroidBlobs[0], prevKeys); err != nil || len(prevKeys.GetCentroids()) != k {
					return merr.WrapErrDataIntegrityMsg("invalid frozen centroid file on plan %d", t.plan.GetPlanID())
				}
				drift, err := analyzecgowrapper.OpenClusterDrift(
					centroidBlobs[0],
					descriptor.GetDataType(),
					descriptor.GetMetricType(),
					paramtable.Get().KnowhereConfig.ClusterType.GetValue(),
					0,
					uint32(k),
				)
				if err != nil {
					return err
				}
				valueBytes := 2
				if descriptor.GetDataType() == schemapb.DataType_FloatVector {
					valueBytes = 4
				}
				mapping.prevKeys = prevKeys
				mapping.drift = drift
				mapping.vecByteWidth = int(dim) * valueBytes
				mapping.l1Counts = make([]int64, k)
				mapping.l2Deltas = make([]int64, k)
			}
		}
	} else {
		ref := t.plan.GetClusterMappingSnapshot()
		if !validateSnapshotRefPath(root, scope, ref) {
			return merr.WrapErrDataIntegrityMsg("foreign mapping snapshot")
		}
		blobs, err := t.binlogIO.Download(ctx, []string{ref.GetPath()})
		if err != nil {
			return err
		}
		if len(blobs) != 1 {
			return merr.WrapErrDataIntegrityMsg("missing mapping snapshot %q", ref.GetPath())
		}
		snapshot, err := clusterutil.UnmarshalSnapshot(blobs[0])
		if err != nil {
			return err
		}
		descriptor = snapshot.Metadata()
		if err = clusterutil.ValidateSnapshotBinding(descriptor, ref); err != nil {
			return err
		}
		if descriptor.GetDim() != dim || descriptor.GetDataType() != t.clusteringKeyField.GetDataType() {
			return merr.WrapErrDataIntegrityMsg("mapping snapshot geometry differs from schema")
		}
		k := len(descriptor.GetClusterIds())
		mapping = &stableMapping{
			snapshot:         snapshot,
			snapshotVersion:  descriptor.GetVersion(),
			numClusters:      k,
			files:            make(map[int64]string, len(t.plan.GetSegmentBinlogs())),
			groups:           make(map[int64]*ClusterBuffer),
			driftPartialPath: driftPartialPath,
			hasL1:            hasL1,
		}
		if driftPartialPath != "" {
			centroidBlobs, err := t.binlogIO.Download(ctx, []string{descriptor.GetCentroidsFile()})
			if err != nil {
				return err
			}
			if len(centroidBlobs) != 1 || int64(len(centroidBlobs[0])) != descriptor.GetCentroidsFileSize() {
				return merr.WrapErrDataIntegrityMsg("mapping centroid file size differs from snapshot")
			}
			drift, err := analyzecgowrapper.OpenClusterDrift(
				centroidBlobs[0],
				descriptor.GetDataType(),
				descriptor.GetMetricType(),
				paramtable.Get().KnowhereConfig.ClusterType.GetValue(),
				0,
				uint32(k),
			)
			if err != nil {
				return err
			}
			valueBytes := 2
			if descriptor.GetDataType() == schemapb.DataType_FloatVector {
				valueBytes = 4
			}
			mapping.drift = drift
			mapping.vecByteWidth = int(dim) * valueBytes
			mapping.l1Counts = make([]int64, k)
			mapping.l2Deltas = make([]int64, k)
		}
	}

	planSegIDs := make([]int64, 0, len(t.plan.GetSegmentBinlogs()))
	for _, s := range t.plan.GetSegmentBinlogs() {
		id := s.GetSegmentID()
		if _, dup := mapping.files[id]; dup || s.GetCollectionID() != scope.CollectionId || s.GetPartitionID() != scope.PartitionId || (s.GetInsertChannel() != "" && s.GetInsertChannel() != scope.Channel) {
			mapping.close()
			return merr.WrapErrDataIntegrityMsg("segment %d has duplicate or mismatched scope in mapping plan", id)
		}
		effLevel := clusterutil.MixLevel(s.GetLevel())
		allowL2 := mode == clusteringpb.AnalyzeMode_AssignOnly || t.plan.GetClusterExpectedSnapshot() != nil
		if effLevel != datapb.SegmentLevel_L1 && (!allowL2 || effLevel != datapb.SegmentLevel_L2) {
			mapping.close()
			return merr.WrapErrDataIntegrityMsg("invalid cluster mapping segment level %s", s.GetLevel())
		}
		if effLevel == datapb.SegmentLevel_L2 {
			if s.GetClusterFieldId() != scope.FieldId || s.GetClusterGroupId() <= 0 {
				mapping.close()
				return merr.WrapErrDataIntegrityMsg("missing source L2 ownership for segment %d", id)
			}
		} else if clusterutil.HasClusterOwnership(s) {
			mapping.close()
			return merr.WrapErrDataIntegrityMsg("L1 segment %d already has cluster ownership", id)
		}
		mapping.files[id] = metautil.BuildClusterAssignmentPath(analyzeResultPath, scope.CollectionId, scope.PartitionId, scope.FieldId, id)
		planSegIDs = append(planSegIDs, id)
	}
	if expected := slices.Clone(t.plan.GetAnalyzeSegmentIds()); len(expected) > 0 {
		slices.Sort(expected)
		actual := slices.Clone(planSegIDs)
		slices.Sort(actual)
		if !slices.Equal(expected, actual) {
			mapping.close()
			return merr.WrapErrDataIntegrityMsg("mapping plan segments differ from analyzed segment IDs")
		}
	}

	t.stable = mapping
	for _, group := range descriptor.GetClusterGroupIds() {
		if _, found := mapping.groups[group]; found {
			continue
		}
		writer, err := t.newBucketWriter(ctx)
		if err != nil {
			return err
		}
		b := newClusterBuffer(len(t.clusterBuffers), writer, nil)
		mapping.groups[group] = b
		t.clusterBuffers = append(t.clusterBuffers, b)
	}
	return nil
}

func (m *stableMapping) batch(ctx context.Context, cursor *storage.AssignmentReader, rows int, field int64) ([]int64, []uint32, *storage.ClusterRecordData, error) {
	offsets, dist, err := cursor.Read(ctx, rows)
	if err != nil {
		return nil, nil, nil, err
	}
	groups := make([]int64, len(offsets))
	data := &storage.ClusterRecordData{
		FieldID: field,
		Stats:   storage.VectorClusterStats{ClusterIDs: make([]int64, len(offsets)), Distances: dist},
	}
	for i, o := range offsets {
		id, ok := m.snapshot.ClusterID(int(o))
		if !ok {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("invalid frozen centroid offset %d", o)
		}
		groups[i], _ = m.snapshot.Group(id)
		if m.groups[groups[i]] == nil {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("assignment references unknown group %d", groups[i])
		}
		data.Stats.ClusterIDs[i] = id
	}
	return groups, offsets, data, nil
}

// Packed writers retain a multipart buffer until Close. Each scan routes rows
// to one bounded window. Window 0 records which segments contain surviving rows
// for later windows so non-overlapping segments are never re-opened.
func (t *clusteringCompactionTask) mapStableWindows(ctx context.Context) ([]*datapb.CompactionSegment, error) {
	buffers := t.clusterBuffers
	defer func() { t.clusterBuffers = buffers }()
	var segments []*datapb.CompactionSegment
	window := len(buffers)
	if window == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("stable snapshot has no mapping group")
	}
	if t.compactionParams.StorageVersion >= storage.StorageV2 {
		perWriter := int64(packed.DefaultMultiPartUploadSize) + max(int64(1), t.bufferSize/2)
		window = int(min(int64(window), max(int64(1), t.memoryLimit/2/perWriter)))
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
	if err := t.finalizeClusterPublication(ctx, segments); err != nil {
		return nil, err
	}
	return segments, nil
}

func (t *clusteringCompactionTask) finalizeClusterPublication(ctx context.Context, segments []*datapb.CompactionSegment) error {
	if t.stable.drift != nil && t.stable.driftPartialPath != "" {
		partial, err := t.stable.drift.ExportPartial()
		if err != nil {
			return err
		}
		for i, delta := range t.stable.l2Deltas {
			if delta != 0 {
				if partial.L2CountDeltas == nil {
					partial.L2CountDeltas = make(map[uint32]int64)
				}
				partial.L2CountDeltas[uint32(i)] = delta
			}
		}
		raw, err := clusterutil.MarshalDriftPartial(partial)
		if err != nil {
			return err
		}
		if err := t.binlogIO.Upload(ctx, map[string][]byte{t.stable.driftPartialPath: raw}); err != nil {
			return err
		}
	}

	candidate := t.plan.GetClusterCandidateSnapshot()
	if candidate == nil {
		return nil
	}

	var hasNonEmptyOutput bool
	for _, s := range segments {
		if s.GetNumOfRows() > 0 {
			hasNonEmptyOutput = true
			break
		}
	}

	if t.plan.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign {
		if !hasNonEmptyOutput {
			if t.stable.expectedRef != nil {
				t.stable.publishedSnapshot = proto.Clone(t.stable.expectedRef).(*clusteringpb.ClusterSnapshotRef)
			} else {
				t.stable.publishedSnapshot = nil
			}
			t.stable.snapshotDecided = true
			return nil
		}
		if err := t.writeWorkerClusterCandidate(ctx, nil, t.stable.r0Meta, t.stable.r0Keys, t.stable.r0Counts); err != nil {
			return err
		}
		t.stable.publishedSnapshot = proto.Clone(candidate).(*clusteringpb.ClusterSnapshotRef)
		t.stable.snapshotDecided = true
		return nil
	}

	if !t.stable.hasL1 || !hasNonEmptyOutput {
		t.stable.publishedSnapshot = proto.Clone(t.stable.expectedRef).(*clusteringpb.ClusterSnapshotRef)
		t.stable.snapshotDecided = true
		return nil
	}

	expectedMeta := t.stable.expectedMeta
	k := len(expectedMeta.GetClusterIds())
	countBlobs, err := t.binlogIO.Download(ctx, []string{expectedMeta.GetClusterCountFile()})
	if err != nil {
		return err
	}
	if len(countBlobs) != 1 {
		return merr.WrapErrDataIntegrityMsg("missing expected cluster count file %q", expectedMeta.GetClusterCountFile())
	}
	baseCounts, err := clusterutil.UnmarshalClusterCounts(countBlobs[0], k)
	if err != nil {
		return err
	}

	histCounts := make([]int64, k)
	nextCounts := make([]int64, k)
	for i := 0; i < k; i++ {
		h := baseCounts[i] + t.stable.l2Deltas[i]
		if h < 0 {
			h = 0
		}
		histCounts[i] = h
		if t.stable.l1Counts[i] > math.MaxInt64-h {
			return merr.WrapErrDataIntegrityMsg("cluster bucket count overflow")
		}
		nextCounts[i] = h + t.stable.l1Counts[i]
	}

	updatedKeys, centroidsChanged, err := t.stable.drift.Finalize(ctx, histCounts)
	if err != nil {
		return err
	}
	countsChanged := !slices.Equal(nextCounts, baseCounts)
	if centroidsChanged {
		stepDrift, err := analyzecgowrapper.ComputeGroupCentroidDrift(
			t.stable.prevKeys,
			updatedKeys,
			expectedMeta.GetDataType(),
			expectedMeta.GetDim(),
			expectedMeta.GetClusterGroupIds(),
		)
		if err != nil {
			return err
		}
		cumDrift, scoreVers := analyzecgowrapper.AdvanceGroupScoreVersions(
			expectedMeta,
			candidate.GetVersion(),
			stepDrift,
			expectedMeta.GetClusterGroupIds(),
			t.plan.GetScoreDriftTolerance(),
		)
		md := proto.Clone(expectedMeta).(*clusteringpb.ClusterStatsSnapshot)
		md.Version = candidate.GetVersion()
		md.CentroidsVersion = candidate.GetVersion()
		md.GroupCumulativeDrift = cumDrift
		md.GroupScoreVersions = scoreVers
		if err := t.writeWorkerClusterCandidate(ctx, expectedMeta, md, updatedKeys, nextCounts); err != nil {
			return err
		}
		t.stable.publishedSnapshot = proto.Clone(candidate).(*clusteringpb.ClusterSnapshotRef)
		t.stable.snapshotDecided = true
		return nil
	}
	if countsChanged {
		if err := t.writeWorkerPartialCountCandidate(ctx, expectedMeta, nextCounts); err != nil {
			return err
		}
		t.stable.publishedSnapshot = proto.Clone(candidate).(*clusteringpb.ClusterSnapshotRef)
		t.stable.snapshotDecided = true
		return nil
	}
	t.stable.publishedSnapshot = proto.Clone(t.stable.expectedRef).(*clusteringpb.ClusterSnapshotRef)
	t.stable.snapshotDecided = true
	return nil
}

func (t *clusteringCompactionTask) writeWorkerClusterCandidate(
	ctx context.Context,
	prevMeta *clusteringpb.ClusterStatsSnapshot,
	md *clusteringpb.ClusterStatsSnapshot,
	keys *clusteringpb.ClusteringCentroidsStats,
	counts []int64,
) error {
	root := t.compactionParams.StorageConfig.GetRootPath()
	candidate := t.plan.GetClusterCandidateSnapshot()
	prefix := metautil.ClusterAttemptPrefix(root, t.plan.GetPlanID(), t.plan.GetClusterAttempt())
	storedKeys := proto.Clone(keys).(*clusteringpb.ClusteringCentroidsStats)
	storedKeys.NumInCentroid = nil
	keyBytes, err := proto.Marshal(storedKeys)
	if err != nil {
		return err
	}
	rawCounts, err := clusterutil.MarshalClusterCounts(counts)
	if err != nil {
		return err
	}
	md.Version = candidate.GetVersion()
	md.CentroidsVersion = md.Version
	md.CentroidsFile = prefix + "centroids.pb"
	md.CentroidsFileSize = int64(len(keyBytes))
	md.HeadIndexVersion = clusteringindex.DefaultHeadVersion()
	md.HeadIndexParams = maps.Clone(paramtable.Get().KnowhereConfig.GetClusterIndexParams())
	md.HeadIndexFiles = nil
	md.ClusterCountFile = prefix + "cluster_counts"
	if err := t.binlogIO.Upload(ctx, map[string][]byte{
		md.CentroidsFile:    keyBytes,
		md.ClusterCountFile: rawCounts,
	}); err != nil {
		return err
	}
	md.HeadIndexFiles, err = clusteringindex.Build(ctx, binlogBlobWriter{io: t.binlogIO}, md, storedKeys, prefix)
	if err != nil {
		return err
	}
	if err := clusterutil.ValidatePublicationArtifacts(md, prevMeta, candidate, root, t.plan.GetPlanID(), t.plan.GetClusterAttempt()); err != nil {
		return err
	}
	snapshot, err := clusterutil.NewSnapshot(md)
	if err != nil {
		return err
	}
	snapBytes, err := snapshot.MarshalBinary()
	if err != nil {
		return err
	}
	return t.binlogIO.Upload(ctx, map[string][]byte{candidate.GetPath(): snapBytes})
}

func (t *clusteringCompactionTask) writeWorkerPartialCountCandidate(
	ctx context.Context,
	prevMeta *clusteringpb.ClusterStatsSnapshot,
	counts []int64,
) error {
	root := t.compactionParams.StorageConfig.GetRootPath()
	candidate := t.plan.GetClusterCandidateSnapshot()
	prefix := metautil.ClusterAttemptPrefix(root, t.plan.GetPlanID(), t.plan.GetClusterAttempt())
	rawCounts, err := clusterutil.MarshalClusterCounts(counts)
	if err != nil {
		return err
	}
	md := proto.Clone(prevMeta).(*clusteringpb.ClusterStatsSnapshot)
	md.Version = candidate.GetVersion()
	md.CentroidsVersion = clusterutil.EffectiveCentroidsVersion(prevMeta)
	md.ClusterCountFile = prefix + "cluster_counts"
	if err := t.binlogIO.Upload(ctx, map[string][]byte{md.ClusterCountFile: rawCounts}); err != nil {
		return err
	}
	if err := clusterutil.ValidatePublicationArtifacts(md, prevMeta, candidate, root, t.plan.GetPlanID(), t.plan.GetClusterAttempt()); err != nil {
		return err
	}
	snapshot, err := clusterutil.NewSnapshot(md)
	if err != nil {
		return err
	}
	snapBytes, err := snapshot.MarshalBinary()
	if err != nil {
		return err
	}
	return t.binlogIO.Upload(ctx, map[string][]byte{candidate.GetPath(): snapBytes})
}
