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
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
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

// Current dispatch filters marked artifacts before sending the request and
// persists placement even when it selects the catalog. A response from an
// older assignment cannot attest to the row domain of a nested scalar index.
func validateRecoveredCopyIndexes(task CopySegmentTask, results []*datapb.CopySegmentResult, mt *meta.Meta) error {
	if _, known := task.GetIndexWriteToManifest(); known || len(results) == 0 {
		return nil
	}
	var schema *schemapb.CollectionSchema
	if collection := mt.GetCollection(task.GetCollectionId()); collection != nil {
		schema = collection.Schema
	}
	fields := nestedScalarFields(schema)
	for _, result := range results {
		for _, info := range result.GetIndexInfos() {
			if len(info.GetIndexFilePaths()) == 0 {
				continue
			}
			fieldID := info.GetFieldId()
			field := typeutil.GetFieldByID(schema, fieldID)
			if fieldID <= 0 || field.GetDataType() == schemapb.DataType_None || fields[fieldID] {
				return merr.Wrapf(merr.ErrServiceUnimplemented,
					"cannot verify legacy row-domain safety for recovered index %d (field %d, target segment %d); rerun the restore as a new job",
					info.GetIndexId(), fieldID, result.GetSegmentId())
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
