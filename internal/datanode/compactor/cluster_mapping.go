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
	"path"
	"slices"
	"strconv"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type stableMapping struct {
	snapshot         *clusterutil.Snapshot
	snapshotVersion  int64
	files            map[int64]string
	groups           map[int64]*ClusterBuffer
	drift            *analyzecgowrapper.ClusterDrift
	driftPartialPath string
	vecByteWidth     int
	l2Mu             sync.Mutex
	l2Deltas         []int64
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
	if !typeutil.IsVectorType(t.clusteringKeyField.GetDataType()) {
		return merr.WrapErrDataIntegrityMsg("non-vector clustering key field %d on vector mapping plan", scope.FieldId)
	}
	root := t.compactionParams.StorageConfig.GetRootPath()
	ref := t.plan.GetClusterMappingSnapshot()
	if !proto.Equal(scope, ref.GetScope()) || ref.GetPath() != metautil.BuildClusterStatsSnapshotPath(root, scope.CollectionId, scope.PartitionId, scope.Channel, scope.FieldId, ref.GetVersion()) {
		return merr.WrapErrDataIntegrityMsg("foreign mapping snapshot")
	}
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
	descriptor := snapshot.Metadata()
	if err = clusterutil.ValidateSnapshotBinding(descriptor, ref); err != nil {
		return err
	}
	if descriptor.GetDim() != dim || descriptor.GetDataType() != t.clusteringKeyField.GetDataType() {
		return merr.WrapErrDataIntegrityMsg("mapping snapshot geometry differs from schema")
	}

	mapping := &stableMapping{
		snapshot:         snapshot,
		snapshotVersion:  descriptor.GetVersion(),
		files:            make(map[int64]string, len(t.plan.GetSegmentBinlogs())),
		groups:           make(map[int64]*ClusterBuffer),
		driftPartialPath: driftPartialPath,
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
			uint32(len(descriptor.GetClusterIds())),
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
		mapping.l2Deltas = make([]int64, len(descriptor.GetClusterIds()))
	}

	planSegIDs := make([]int64, 0, len(t.plan.GetSegmentBinlogs()))
	for _, s := range t.plan.GetSegmentBinlogs() {
		id := s.GetSegmentID()
		if _, dup := mapping.files[id]; dup || s.GetCollectionID() != scope.CollectionId || s.GetPartitionID() != scope.PartitionId || (s.GetInsertChannel() != "" && s.GetInsertChannel() != scope.Channel) {
			mapping.close()
			return merr.WrapErrDataIntegrityMsg("segment %d has duplicate or mismatched scope in mapping plan", id)
		}
		if s.GetLevel() != datapb.SegmentLevel_L1 && (mode != clusteringpb.AnalyzeMode_AssignOnly || s.GetLevel() != datapb.SegmentLevel_L2) {
			mapping.close()
			return merr.WrapErrDataIntegrityMsg("invalid cluster mapping segment level %s", s.GetLevel())
		}
		if s.GetLevel() == datapb.SegmentLevel_L2 {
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
// to one bounded window. The next scan reopens the frozen assignments, so TTL,
// deletes, offsets and stable identity use exactly the same input row order.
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
	for start := 0; start < len(buffers); start += window {
		t.clusterBuffers = buffers[start:min(start+window, len(buffers))]
		output, _, err := t.mapping(ctx)
		if err != nil {
			return nil, err
		}
		segments = append(segments, output...)
	}
	if t.stable.drift != nil {
		partial, err := t.stable.drift.ExportPartial()
		if err != nil {
			return nil, err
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
			return nil, err
		}
		if err := t.binlogIO.Upload(ctx, map[string][]byte{t.stable.driftPartialPath: raw}); err != nil {
			return nil, err
		}
	}
	return segments, nil
}
