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

package storage

import (
	"context"

	milvusstorage "github.com/milvus-io/milvus/internal/storage"
	sharedsnapshot "github.com/milvus-io/milvus/pkg/v3/snapshotio"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const ExportedSnapshotFilesPath = snapshotio.ExportedSnapshotFilesPath

type SnapshotFileType = sharedsnapshot.SnapshotFileType

const (
	SnapshotFileTypeInsertBinlog            = sharedsnapshot.SnapshotFileTypeInsertBinlog
	SnapshotFileTypeStatsBinlog             = sharedsnapshot.SnapshotFileTypeStatsBinlog
	SnapshotFileTypeDeltaBinlog             = sharedsnapshot.SnapshotFileTypeDeltaBinlog
	SnapshotFileTypeBM25StatsBinlog         = sharedsnapshot.SnapshotFileTypeBM25StatsBinlog
	SnapshotFileTypeIndexFile               = sharedsnapshot.SnapshotFileTypeIndexFile
	SnapshotFileTypeTextIndexFile           = sharedsnapshot.SnapshotFileTypeTextIndexFile
	SnapshotFileTypeJSONKeyIndexFile        = sharedsnapshot.SnapshotFileTypeJSONKeyIndexFile
	SnapshotFileTypeJSONStatsFile           = sharedsnapshot.SnapshotFileTypeJSONStatsFile
	SnapshotFileTypeStorageV2Manifest       = sharedsnapshot.SnapshotFileTypeStorageV2Manifest
	SnapshotFileTypeStorageV3ManifestRoot   = sharedsnapshot.SnapshotFileTypeStorageV3ManifestRoot
	SnapshotFileTypeStorageV3ManifestFile   = sharedsnapshot.SnapshotFileTypeStorageV3ManifestFile
	SnapshotFileTypeStorageV3ManifestObject = sharedsnapshot.SnapshotFileTypeStorageV3ManifestObject
	SnapshotFileTypeStorageV3LOBFile        = sharedsnapshot.SnapshotFileTypeStorageV3LOBFile
)

type SnapshotFileRef = sharedsnapshot.SnapshotFileRef

// ValidateExternalSnapshotDataFiles checks metadata/Avro references only. Native
// references are checked by DataNode's pinned inventory before any task writes;
// missing objects fail copying instead of requiring per-object existence probes.
func ValidateExternalSnapshotDataFiles(
	ctx context.Context,
	metadataFilePath string,
	snapshot *SnapshotData,
) error {
	if snapshot == nil {
		return merr.WrapErrServiceInternalMsg("snapshot cannot be nil")
	}
	collector := snapshotio.NewSnapshotFileRefCollector(false)
	for _, segment := range snapshot.Segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if segment.GetStorageVersion() >= milvusstorage.StorageV3 {
			if _, err := collector.AddStorageV3ManifestRoot(segment); err != nil {
				return err
			}
			collector.AddSegmentSupplements(segment)
		} else {
			collector.AddLegacySegment(segment)
		}
	}
	return ValidateExternalSnapshotPaths(metadataFilePath, snapshot, collector.Refs())
}

// WithoutJSONFlatIndexFiles returns a shallow copy of snapshot whose segments
// exclude retired JSON flat index entries.
func WithoutJSONFlatIndexFiles(snapshot *SnapshotData) *SnapshotData {
	if snapshot == nil {
		return nil
	}
	result := *snapshot
	result.Segments, result.BuildIDs, _ = snapshotio.FilterJSONFlatIndexFiles(
		snapshot.Collection.GetSchema(),
		snapshot.Indexes,
		snapshot.Segments,
		snapshot.BuildIDs,
	)
	return &result
}
