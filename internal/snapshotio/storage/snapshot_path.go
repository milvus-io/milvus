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
	"strings"

	milvusstorage "github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type bucketChunkManager interface {
	BucketName() string
}

// NormalizeSnapshotObjectPath converts snapshot URIs to chunk-manager object
// keys so validation and copy code can compare URI and object-key references.
func NormalizeSnapshotObjectPath(objectPath string) string {
	return snapshotio.NormalizeSnapshotObjectPath(objectPath)
}

func ValidateSnapshotObjectPathForBucket(cm milvusstorage.ChunkManager, fieldName string, objectPath string, expectedBucket string) error {
	bucket := strings.TrimSpace(expectedBucket)
	if bucket == "" {
		if bucketCM, ok := cm.(bucketChunkManager); ok {
			bucket = bucketCM.BucketName()
		}
	}
	return snapshotio.ValidateSnapshotObjectPathForBucket(fieldName, objectPath, bucket)
}

// RedactSnapshotObjectPath removes embedded URI credentials before logging.
func RedactSnapshotObjectPath(objectPath string) string {
	return snapshotio.RedactSnapshotObjectPath(objectPath)
}

func ValidateSelfContainedSnapshotMetadata(
	metadataFilePath string,
	metadata *datapb.SnapshotMetadata,
	segments []*datapb.SegmentDescription,
) error {
	return snapshotio.ValidateSelfContainedSnapshotMetadata(metadataFilePath, metadata, segments)
}

func ValidateExternalSnapshotPaths(
	metadataFilePath string,
	snapshot *SnapshotData,
	refs []SnapshotFileRef,
) error {
	if snapshot == nil {
		return merr.WrapErrDataIntegrityMsg("snapshot cannot be nil")
	}
	return snapshotio.ValidateExternalSnapshotPaths(metadataFilePath, snapshot.Layout, snapshot.ManifestPaths, refs)
}

// ValidateSnapshotImportPaths enforces snapshot root confinement and, when
// snapshot-source Import addresses metadata by a bucket-relative object key,
// rejects internal references carrying any URI transport scheme so bare-key
// imports remain cluster-neutral and cannot strip cross-storage URIs onto the
// instance bucket.
func ValidateSnapshotImportPaths(
	metadataFilePath string,
	snapshot *SnapshotData,
	refs []SnapshotFileRef,
) error {
	if err := ValidateExternalSnapshotPaths(metadataFilePath, snapshot, refs); err != nil {
		return err
	}
	if snapshotio.HasURITransportScheme(metadataFilePath) {
		return nil
	}
	for _, manifestPath := range snapshot.ManifestPaths {
		if snapshotio.HasURITransportScheme(manifestPath) {
			return merr.WrapErrDataIntegrityMsg(
				"snapshot object URI %q does not match metadata source storage",
				RedactSnapshotObjectPath(manifestPath),
			)
		}
	}
	for _, ref := range refs {
		if snapshotio.HasURITransportScheme(ref.Path) {
			return merr.WrapErrDataIntegrityMsg(
				"snapshot object URI %q does not match metadata source storage",
				RedactSnapshotObjectPath(ref.Path),
			)
		}
	}
	return nil
}

// DeriveSnapshotRootPath returns the bundle root before the terminal
// snapshots/{collectionID}/metadata/{snapshotID}.json anchor. An empty root
// with found=true represents a bundle at the bucket root.
func DeriveSnapshotRootPath(snapshotS3Location string) (root string, found bool) {
	return snapshotio.DeriveSnapshotRootPath(snapshotS3Location)
}

func ValidateSnapshotMetadataLocation(metadataFilePath string, snapshotInfo *datapb.SnapshotInfo) error {
	return snapshotio.ValidateSnapshotMetadataLocation(metadataFilePath, snapshotInfo)
}

func IsSnapshotPathUnderRoot(filePath, root string) bool {
	return snapshotio.IsSnapshotPathUnderRoot(filePath, root)
}
