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
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func RebaseSelfContainedSnapshotMetadata(
	metadata *datapb.SnapshotMetadata,
	oldRoot string,
	newRoot string,
) error {
	return snapshotio.RebaseSelfContainedSnapshotMetadata(metadata, oldRoot, newRoot)
}

func RebaseSelfContainedSnapshotData(
	snapshot *SnapshotData,
	oldRoot string,
	newRoot string,
) error {
	if snapshot == nil {
		return nil
	}
	originalLocation := snapshot.originalLocation
	if originalLocation == "" {
		originalLocation = snapshot.SnapshotInfo.GetS3Location()
	}
	for i, segment := range snapshot.Segments {
		if segment == nil {
			return merr.WrapErrDataIntegrityMsg("snapshot segment at index %d cannot be nil", i)
		}
	}
	return snapshotio.RebaseSelfContainedSnapshotSegments(snapshot.Segments, oldRoot, newRoot, originalLocation)
}

// RebaseBareImportSelfContainedSnapshot strips origin-storage URIs from a
// same-prefix relocated self-contained snapshot when Import addresses it by a
// bare metadata key, without altering shared SnapshotReader behavior used by
// persisted restore fingerprints.
func RebaseBareImportSelfContainedSnapshot(
	metadataFilePath string,
	originalLocation string,
	snapshot *SnapshotData,
) error {
	if snapshot == nil || snapshotio.HasURITransportScheme(metadataFilePath) ||
		snapshot.Layout != datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		return nil
	}
	oldRoot, oldFound := DeriveSnapshotRootPath(originalLocation)
	newRoot, newFound := DeriveSnapshotRootPath(metadataFilePath)
	if !oldFound || !newFound || oldRoot != newRoot {
		return nil
	}
	if _, completeOriginURI, err := snapshotio.ParseSnapshotURIIdentity(originalLocation); err != nil || !completeOriginURI {
		return nil
	}
	rebasedManifests, err := snapshotio.RebaseSegmentManifestPaths(snapshot.ManifestPaths, metadataFilePath, originalLocation)
	if err != nil {
		return err
	}
	snapshot.ManifestPaths = rebasedManifests
	if len(snapshot.SegmentManifestPaths) > 0 {
		ids := make([]int64, 0, len(snapshot.SegmentManifestPaths))
		paths := make([]string, 0, len(snapshot.SegmentManifestPaths))
		for id, manifestPath := range snapshot.SegmentManifestPaths {
			ids = append(ids, id)
			paths = append(paths, manifestPath)
		}
		rebasedSegPaths, err := snapshotio.RebaseSegmentManifestPaths(paths, metadataFilePath, originalLocation)
		if err != nil {
			return err
		}
		for i, id := range ids {
			snapshot.SegmentManifestPaths[id] = rebasedSegPaths[i]
		}
	}
	for i, segment := range snapshot.Segments {
		if segment == nil {
			return merr.WrapErrDataIntegrityMsg("snapshot segment at index %d cannot be nil", i)
		}
	}
	return snapshotio.RebaseSelfContainedSnapshotSegments(snapshot.Segments, oldRoot, newRoot, originalLocation)
}
