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

package copysegment

import (
	"context"
	"slices"
	"strconv"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// SnapshotSource is the snapshot metadata that copy-segment code reads and unpins.
type SnapshotSource interface {
	// ReadSnapshotData reads the snapshot data of a named snapshot of a collection from object storage.
	ReadSnapshotData(ctx context.Context, collectionID int64, snapshotName string, includeSegments bool) (*snapshotstorage.SnapshotData, error)
	// ReadExternalSnapshotDataWithChunkManager reads the snapshot data at an external location through the given chunk manager.
	ReadExternalSnapshotDataWithChunkManager(
		ctx context.Context,
		cm storage.ChunkManager,
		snapshotS3Location string,
		includeSegments bool,
	) (*snapshotstorage.SnapshotData, error)
	// UnpinSnapshot removes a pin ID from its snapshot and returns the collection ID, snapshot name and active pin count.
	UnpinSnapshot(ctx context.Context, pinID int64) (int64, string, int, error)
}

func IsPermanentSnapshotError(err error) bool {
	return errors.Is(err, merr.ErrDataIntegrity) ||
		merr.GetErrorType(err) == merr.InputError ||
		merr.IsNonRetryableErr(err)
}

func hasLegacyRowDomain(index *indexpb.IndexFilePathInfo) bool {
	return slices.ContainsFunc(index.GetIndexParams(), func(param *commonpb.KeyValuePair) bool {
		return param.GetKey() == common.LegacyRowDomainKey && param.GetValue() == "true"
	})
}

func nestedScalarFields(schema *schemapb.CollectionSchema) map[int64]bool {
	fields := make(map[int64]bool)
	for _, parent := range schema.GetStructArrayFields() {
		for _, field := range parent.GetFields() {
			if field.GetDataType() == schemapb.DataType_Array {
				fields[field.GetFieldID()] = true
			}
		}
	}
	return fields
}

// A v3.0 assignment has no persisted index placement and may have copied a
// row-domain index. The worker's response keeps the source index ID, but has
// no slot for the marker. Check all still-uninstalled artifacts against their
// own source segment before installing any target. Current dispatch filters
// these artifacts before handing the request to the worker.
func validateRecoveredCopyIndexes(ctx context.Context, task CopySegmentTask, job CopySegmentJob, results []*datapb.CopySegmentResult, mt *meta.Meta) error {
	if _, known := task.GetIndexWriteToManifest(); known || len(results) == 0 || job == nil || (job.GetSnapshotName() == "" && !job.GetExternal()) {
		return nil
	}
	var schema *schemapb.CollectionSchema
	if collection := mt.GetCollection(task.GetCollectionId()); collection != nil {
		schema = collection.Schema
	}
	fields := nestedScalarFields(schema)
	candidates := make(map[int64][]*datapb.VectorScalarIndexInfo)
	for _, result := range results {
		for _, info := range result.GetIndexInfos() {
			if len(info.GetIndexFilePaths()) != 0 && (schema == nil || fields[info.GetFieldId()]) {
				id := result.GetSegmentId()
				candidates[id] = append(candidates[id], info)
			}
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	targetToSource := make(map[int64]int64, len(candidates))
	for _, mapping := range task.GetIdMappings() {
		id := mapping.GetTargetSegmentId()
		if len(candidates[id]) == 0 {
			continue
		}
		if _, exists := targetToSource[id]; exists {
			return merr.WrapErrDataIntegrityMsg("copy task %d has duplicate source mappings for target %d", task.GetTaskId(), id)
		}
		targetToSource[id] = mapping.GetSourceSegmentId()
	}
	snapshots := task.(*Task).SnapshotMeta
	if snapshots == nil {
		return merr.WrapErrServiceUnavailableMsg("snapshot source unavailable for recovered copy task %d", task.GetTaskId())
	}
	snapshot, err := loadCopySnapshot(ctx, job, snapshots, mt.ReadManifestIndexesWithIO)
	if err != nil {
		return merr.Wrapf(err, "read pinned snapshot for recovered copy task %d", task.GetTaskId())
	}
	if schema == nil {
		schema = snapshot.Collection.GetSchema()
		if schema == nil {
			return merr.WrapErrDataIntegrityMsg("copy task %d snapshot has no schema", task.GetTaskId())
		}
		fields = nestedScalarFields(schema)
	}
	segments := make(map[int64]*datapb.SegmentDescription, len(snapshot.Segments))
	for _, segment := range snapshot.Segments {
		segments[segment.GetSegmentId()] = segment
	}
	for targetID, indexes := range candidates {
		sourceID := targetToSource[targetID]
		for _, info := range indexes {
			if !fields[info.GetFieldId()] {
				continue
			}
			segment := segments[sourceID]
			if sourceID == 0 || segment == nil {
				return merr.WrapErrDataIntegrityMsg("copy task %d has a missing source segment for target %d", task.GetTaskId(), targetID)
			}
			matched := false
			for _, desc := range segment.GetIndexFiles() {
				if desc.GetIndexID() != info.GetIndexId() || desc.GetFieldID() != info.GetFieldId() || len(desc.GetIndexFilePaths()) == 0 {
					continue
				}
				if hasLegacyRowDomain(desc) {
					return merr.Wrapf(merr.ErrServiceUnimplemented, "copied index %d from source segment %d has a legacy row-domain artifact; retry the restore", info.GetIndexId(), sourceID)
				}
				matched = true
			}
			if !matched {
				return merr.WrapErrDataIntegrityMsg("copy task %d has no matching snapshot index %d on source segment %d for target %d", task.GetTaskId(), info.GetIndexId(), sourceID, targetID)
			}
		}
	}
	return nil
}

// setSnapshotActivePinsGauge publishes the active-pins gauge for a snapshot.
// When active falls to zero we drop the label series to keep Prometheus
// cardinality bounded — otherwise every dropped snapshot leaves behind a
// stale series until process restart.
func SetSnapshotActivePinsGauge(collectionID int64, name string, active int) {
	label := []string{strconv.FormatInt(collectionID, 10), name}
	if active == 0 {
		metrics.DataCoordSnapshotActivePins.DeleteLabelValues(label...)
		return
	}
	metrics.DataCoordSnapshotActivePins.WithLabelValues(label...).Set(float64(active))
}
