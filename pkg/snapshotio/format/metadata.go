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

package format

import (
	"fmt"
	"path"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	SnapshotSubPath           = "snapshots"
	SnapshotMetadataSubPath   = "metadata"
	SnapshotManifestsSubPath  = "manifests"
	SnapshotStagingSubPath    = "_staging"
	ExportedSnapshotFilesPath = "files"

	storageV2 int64 = 2
	storageV3 int64 = 3
)

func GetSnapshotPaths(rootPath string, collectionID int64, snapshotID int64) (manifestDir, metadataPath string) {
	basePath := path.Join(rootPath, SnapshotSubPath, fmt.Sprintf("%d", collectionID))
	manifestDir = path.Join(basePath, SnapshotManifestsSubPath, fmt.Sprintf("%d", snapshotID))
	metadataPath = path.Join(basePath, SnapshotMetadataSubPath, fmt.Sprintf("%d.json", snapshotID))
	return manifestDir, metadataPath
}

func GetSegmentManifestPath(manifestDir string, segmentID int64) string {
	return path.Join(manifestDir, fmt.Sprintf("%d.avro", segmentID))
}

func GetSnapshotStagingMetadataPath(rootPath string) string {
	return path.Join(rootPath, SnapshotStagingSubPath, "metadata.json")
}

// ValidateStagedSnapshotMetadata verifies that staged metadata JSON parses cleanly,
// carries a valid identity matching metadataURI, and obeys self-contained layout rules.
func ValidateStagedSnapshotMetadata(data []byte, metadataURI string) error {
	metadata, err := ParseSnapshotMetadata(data)
	if err != nil {
		return merr.WrapErrDataIntegrity(err, "invalid staged snapshot metadata")
	}
	if metadata.GetSnapshotInfo() == nil || metadata.GetCollection() == nil {
		return merr.WrapErrDataIntegrityMsg("staged snapshot metadata is incomplete")
	}
	if metadata.GetSnapshotInfo().GetId() <= 0 || metadata.GetSnapshotInfo().GetCollectionId() <= 0 {
		return merr.WrapErrDataIntegrityMsg("staged snapshot metadata has invalid snapshot identity")
	}
	if metadata.GetSnapshotInfo().GetS3Location() != metadataURI {
		return merr.WrapErrDataIntegrityMsg(
			"staged snapshot metadata location %q does not match expected %q",
			metadata.GetSnapshotInfo().GetS3Location(),
			metadataURI,
		)
	}
	if metadata.GetLayout() != datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		return merr.WrapErrDataIntegrityMsg("invalid staged snapshot metadata: layout must be self-contained")
	}
	if err := ValidateSelfContainedSnapshotMetadata(metadataURI, metadata, nil); err != nil {
		return merr.Wrap(err, "invalid staged self-contained snapshot metadata")
	}
	return nil
}

// ApplyStorageManifestPaths binds top-level StorageV2/V3 manifest descriptors
// onto the matching segment descriptions, rejecting nil, empty, duplicate, or unknown entries.
func ApplyStorageManifestPaths(
	manifestMappings []*datapb.StorageV2SegmentManifest,
	segments []*datapb.SegmentDescription,
) error {
	segmentsByID := make(map[int64]*datapb.SegmentDescription, len(segments))
	for _, segment := range segments {
		segmentsByID[segment.GetSegmentId()] = segment
	}
	seen := make(map[int64]struct{}, len(manifestMappings))
	for index, mapping := range manifestMappings {
		if mapping == nil {
			return merr.WrapErrDataIntegrityMsg("storage manifest mapping at index %d cannot be nil", index)
		}
		segmentID := mapping.GetSegmentId()
		if strings.TrimSpace(mapping.GetManifest()) == "" {
			return merr.WrapErrDataIntegrityMsg("storage manifest mapping for segment %d cannot be empty", segmentID)
		}
		if _, ok := seen[segmentID]; ok {
			return merr.WrapErrDataIntegrityMsg("duplicate storage manifest mapping for segment %d", segmentID)
		}
		segment, ok := segmentsByID[segmentID]
		if !ok {
			return merr.WrapErrDataIntegrityMsg("storage manifest mapping references unknown segment %d", segmentID)
		}
		seen[segmentID] = struct{}{}
		segment.ManifestPath = mapping.GetManifest()
	}
	return nil
}

// ValidateSnapshotSegmentIDs verifies that loaded segments match the metadata's
// expected segment ID list without duplicates, omissions, or unexpected segments.
func ValidateSnapshotSegmentIDs(expected []int64, segments []*datapb.SegmentDescription) error {
	expectedSet := make(map[int64]struct{}, len(expected))
	for _, segmentID := range expected {
		if _, ok := expectedSet[segmentID]; ok {
			return merr.WrapErrDataIntegrityMsg("snapshot segment IDs contain duplicate segment %d", segmentID)
		}
		expectedSet[segmentID] = struct{}{}
	}
	loadedSet := make(map[int64]struct{}, len(segments))
	for index, segment := range segments {
		if segment == nil {
			return merr.WrapErrDataIntegrityMsg("snapshot manifest at index %d produced a nil segment", index)
		}
		segmentID := segment.GetSegmentId()
		if _, ok := loadedSet[segmentID]; ok {
			return merr.WrapErrDataIntegrityMsg("snapshot segment IDs do not match manifests: duplicate manifest for segment %d", segmentID)
		}
		loadedSet[segmentID] = struct{}{}
	}
	if len(expected) == 0 {
		return nil
	}
	for _, segmentID := range expected {
		if _, ok := loadedSet[segmentID]; !ok {
			return merr.WrapErrDataIntegrityMsg("snapshot segment IDs do not match manifests: missing segment %d", segmentID)
		}
	}
	for _, segment := range segments {
		if _, ok := expectedSet[segment.GetSegmentId()]; !ok {
			return merr.WrapErrDataIntegrityMsg("snapshot segment IDs do not match manifests: unexpected segment %d", segment.GetSegmentId())
		}
	}
	return nil
}
