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

package snapshotio

import "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"

type SnapshotFileType = format.SnapshotFileType

const (
	SnapshotFileTypeInsertBinlog            = format.SnapshotFileTypeInsertBinlog
	SnapshotFileTypeStatsBinlog             = format.SnapshotFileTypeStatsBinlog
	SnapshotFileTypeDeltaBinlog             = format.SnapshotFileTypeDeltaBinlog
	SnapshotFileTypeBM25StatsBinlog         = format.SnapshotFileTypeBM25StatsBinlog
	SnapshotFileTypeIndexFile               = format.SnapshotFileTypeIndexFile
	SnapshotFileTypeTextIndexFile           = format.SnapshotFileTypeTextIndexFile
	SnapshotFileTypeJSONKeyIndexFile        = format.SnapshotFileTypeJSONKeyIndexFile
	SnapshotFileTypeJSONStatsFile           = format.SnapshotFileTypeJSONStatsFile
	SnapshotFileTypeStorageV2Manifest       = format.SnapshotFileTypeStorageV2Manifest
	SnapshotFileTypeStorageV3ManifestRoot   = format.SnapshotFileTypeStorageV3ManifestRoot
	SnapshotFileTypeStorageV3ManifestFile   = format.SnapshotFileTypeStorageV3ManifestFile
	SnapshotFileTypeStorageV3ManifestObject = format.SnapshotFileTypeStorageV3ManifestObject
	SnapshotFileTypeStorageV3LOBFile        = format.SnapshotFileTypeStorageV3LOBFile
)

type SnapshotFileRef = format.SnapshotFileRef

func withoutJSONFlatIndexFiles(snapshot *snapshotData) (*snapshotData, []int64) {
	result := *snapshot
	var retired []int64
	result.Segments, result.BuildIDs, retired = format.FilterJSONFlatIndexFiles(
		snapshot.Collection.GetSchema(),
		snapshot.Indexes,
		snapshot.Segments,
		snapshot.BuildIDs,
	)
	return &result, retired
}
