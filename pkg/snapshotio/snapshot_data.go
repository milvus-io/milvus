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

import (
	"bytes"
	"context"
	"fmt"
	"path"
	"strings"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	snapshotSubPath          = "snapshots"
	snapshotMetadataSubPath  = "metadata"
	snapshotManifestsSubPath = "manifests"
	snapshotStagingSubPath   = "_staging"
)

type snapshotData struct {
	SnapshotInfo           *datapb.SnapshotInfo
	Collection             *datapb.CollectionDescription
	Segments               []*datapb.SegmentDescription
	Indexes                []*indexpb.IndexInfo
	MetadataPath           string
	ManifestPaths          []string
	StorageManifests       []*datapb.StorageV2SegmentManifest
	SegmentIDs             []int64
	BuildIDs               []int64
	Layout                 datapb.SnapshotLayout
	IndexFilesFromManifest bool
	ManifestFormatVersion  int32
	oldRoot                string
	newRoot                string
	shouldRebase           bool
	originalLocation       string
}

func getSnapshotPaths(rootPath string, collectionID int64, snapshotID int64) (manifestDir, metadataPath string) {
	basePath := path.Join(rootPath, snapshotSubPath, fmt.Sprintf("%d", collectionID))
	manifestDir = path.Join(basePath, snapshotManifestsSubPath, fmt.Sprintf("%d", snapshotID))
	metadataPath = path.Join(basePath, snapshotMetadataSubPath, fmt.Sprintf("%d.json", snapshotID))
	return manifestDir, metadataPath
}

func getSegmentManifestPath(manifestDir string, segmentID int64) string {
	return path.Join(manifestDir, fmt.Sprintf("%d.avro", segmentID))
}

func getSnapshotStagingMetadataPath(rootPath string) string {
	return path.Join(rootPath, snapshotStagingSubPath, "metadata.json")
}

type snapshotWriter struct {
	io *objectStoreIO
}

func newSnapshotWriter(io *objectStoreIO) *snapshotWriter {
	return &snapshotWriter{io: io}
}

func (w *snapshotWriter) prepareMetadataWithStaging(
	ctx context.Context,
	metadata *datapb.SnapshotMetadata,
	metadataURI string,
	stagingMetadataPath string,
) error {
	if metadata == nil || metadata.GetSnapshotInfo() == nil || metadata.GetCollection() == nil {
		return merr.WrapErrServiceInternalMsg("snapshot metadata is incomplete")
	}
	if strings.TrimSpace(metadataURI) == "" {
		return merr.WrapErrServiceInternalMsg("snapshot metadata URI cannot be empty")
	}
	data, err := protojson.Marshal(metadata)
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "failed to marshal metadata JSON")
	}
	if err := validateStagedSnapshotMetadata(data, metadataURI); err != nil {
		return err
	}
	metadataPath := normalizeSnapshotObjectPath(metadataURI)
	stagingMetadataPath = normalizeSnapshotObjectPath(stagingMetadataPath)
	if strings.TrimSpace(stagingMetadataPath) == "" {
		return merr.WrapErrServiceInternalMsg("staging metadata path cannot be empty")
	}
	if stagingMetadataPath == metadataPath {
		return merr.WrapErrServiceInternalMsg("staging metadata path must differ from final metadata path")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := w.io.Write(ctx, stagingMetadataPath, data); err != nil {
		return merr.Wrap(err, "failed to write staged snapshot metadata object")
	}
	stagedData, err := w.io.Read(ctx, stagingMetadataPath)
	if err != nil {
		return merr.Wrap(err, "failed to verify staged snapshot metadata object")
	}
	if !bytes.Equal(stagedData, data) {
		return merr.WrapErrDataIntegrityMsg("staged snapshot metadata differs from prepared metadata")
	}
	return nil
}

func (w *snapshotWriter) commitStagedMetadata(
	ctx context.Context,
	stagingMetadataPath string,
	metadataPath string,
	metadataURI string,
) (int64, error) {
	stagingMetadataPath = normalizeSnapshotObjectPath(stagingMetadataPath)
	metadataPath = normalizeSnapshotObjectPath(metadataPath)
	if stagingMetadataPath == "" || metadataPath == "" || strings.TrimSpace(metadataURI) == "" {
		return 0, merr.WrapErrServiceInternalMsg("staging path, metadata path, and metadata URI are required")
	}
	if stagingMetadataPath == metadataPath {
		return 0, merr.WrapErrServiceInternalMsg("staging metadata path must differ from final metadata path")
	}

	stagedData, err := w.io.Read(ctx, stagingMetadataPath)
	if err != nil {
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			return 0, merr.WrapErrDataIntegrityMsg("staged snapshot metadata object is missing")
		}
		return 0, merr.Wrap(err, "failed to read staged snapshot metadata object")
	}
	if err := validateStagedSnapshotMetadata(stagedData, metadataURI); err != nil {
		return 0, err
	}

	finalData, err := w.io.Read(ctx, metadataPath)
	if err == nil {
		if !bytes.Equal(finalData, stagedData) {
			return 0, merr.WrapErrDataIntegrityMsg("published snapshot metadata differs from staged metadata")
		}
		return int64(len(stagedData)), nil
	}
	if !errors.Is(err, merr.ErrIoKeyNotFound) {
		return 0, merr.Wrap(err, "failed to inspect published snapshot metadata object")
	}

	writeErr := w.io.Write(ctx, metadataPath, stagedData)
	finalData, readErr := w.io.Read(ctx, metadataPath)
	if readErr == nil {
		if !bytes.Equal(finalData, stagedData) {
			return 0, merr.WrapErrDataIntegrityMsg("published snapshot metadata differs from staged metadata")
		}
		return int64(len(stagedData)), nil
	}
	if writeErr != nil {
		return 0, merr.Wrap(writeErr, "snapshot metadata write result could not be verified")
	}
	return 0, merr.Wrap(readErr, "failed to verify published snapshot metadata object")
}

func validateStagedSnapshotMetadata(data []byte, metadataURI string) error {
	metadata, err := format.ParseSnapshotMetadata(data)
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
	if metadata.GetLayout() == datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		if err := validateSelfContainedSnapshotMetadata(metadataURI, metadata, nil); err != nil {
			return merr.Wrap(err, "invalid staged self-contained snapshot metadata")
		}
	}
	return nil
}

type snapshotReader struct {
	io                  *objectStoreIO
	manifestReadPermits chan struct{}
}

func newSnapshotReader(io *objectStoreIO, permits ...chan struct{}) *snapshotReader {
	r := &snapshotReader{io: io}
	if len(permits) > 0 {
		r.manifestReadPermits = permits[0]
	}
	return r
}

func (r *snapshotReader) readSnapshot(ctx context.Context, metadataFilePath string, includeSegments bool) (*snapshotData, error) {
	if metadataFilePath == "" {
		return nil, merr.WrapErrServiceInternalMsg("metadata file path cannot be empty")
	}
	normalizedMetadataPath, err := normalizeSnapshotPathReference(metadataFilePath)
	if err != nil {
		return nil, err
	}
	raw, err := r.io.Read(ctx, normalizeSnapshotObjectPath(normalizedMetadataPath))
	if err != nil {
		return nil, merr.Wrap(err, "failed to read metadata file")
	}
	metadata, err := format.ParseSnapshotMetadata(raw)
	if err != nil {
		return nil, merr.WrapErrDataIntegrity(err, "invalid snapshot metadata")
	}
	return r.readSnapshotFromMetadata(ctx, metadataFilePath, metadata, includeSegments)
}

func (r *snapshotReader) readSnapshotFromMetadata(ctx context.Context, metadataFilePath string, metadata *datapb.SnapshotMetadata, includeSegments bool) (*snapshotData, error) {
	if metadata == nil {
		return nil, merr.WrapErrDataIntegrityMsg("snapshot metadata cannot be nil")
	}
	metadata = proto.Clone(metadata).(*datapb.SnapshotMetadata)
	if metadata.GetSnapshotInfo() == nil {
		return nil, merr.WrapErrDataIntegrityMsg("invalid snapshot metadata: snapshot info cannot be nil")
	}
	if metadata.GetCollection() == nil {
		return nil, merr.WrapErrDataIntegrityMsg("invalid snapshot metadata: collection cannot be nil")
	}
	layout := metadata.GetLayout()
	if layout == datapb.SnapshotLayout_SnapshotLayoutUnknown {
		layout = datapb.SnapshotLayout_SnapshotLayoutReferenced
	}

	var oldRoot, newRoot string
	shouldRebase := false
	if layout == datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		var newRootFound bool
		newRoot, newRootFound = deriveSnapshotRootPath(metadataFilePath)
		if !newRootFound {
			return nil, merr.WrapErrDataIntegrityMsg("invalid self-contained snapshot: cannot derive snapshot root from metadata path %q", metadataFilePath)
		}
		var oldRootFound bool
		oldRoot, oldRootFound = deriveSnapshotRootPath(metadata.GetSnapshotInfo().GetS3Location())
		shouldRebase = oldRootFound && oldRoot != newRoot
		if oldRootFound && oldRoot == newRoot {
			oldIdentity, oldURI, oldErr := parseSnapshotURIIdentity(metadata.GetSnapshotInfo().GetS3Location())
			newIdentity, newURI, newErr := parseSnapshotURIIdentity(metadataFilePath)
			shouldRebase = oldErr == nil && newErr == nil && oldURI && newURI && oldIdentity != newIdentity
		}
		if shouldRebase {
			if err := rebaseSelfContainedSnapshotMetadata(metadata, oldRoot, newRoot); err != nil {
				return nil, merr.Wrap(err, "failed to rebase snapshot metadata")
			}
		}
	}
	if err := checkSnapshotMetadataPaths(metadata, validateSnapshotPathReference, validateSnapshotPathReference); err != nil {
		return nil, err
	}

	data := &snapshotData{
		oldRoot:                oldRoot,
		newRoot:                newRoot,
		shouldRebase:           shouldRebase,
		originalLocation:       metadata.GetSnapshotInfo().GetS3Location(),
		SnapshotInfo:           metadata.GetSnapshotInfo(),
		Collection:             metadata.GetCollection(),
		Indexes:                metadata.GetIndexes(),
		MetadataPath:           metadataFilePath,
		ManifestPaths:          append([]string(nil), metadata.GetManifestList()...),
		StorageManifests:       metadata.GetStoragev2ManifestList(),
		SegmentIDs:             metadata.GetSegmentIds(),
		BuildIDs:               metadata.GetBuildIds(),
		Layout:                 layout,
		IndexFilesFromManifest: metadata.GetIndexFilesFromManifest(),
		ManifestFormatVersion:  metadata.GetFormatVersion(),
	}
	if layout == datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		data.SnapshotInfo.S3Location = metadataFilePath
		if err := validateSelfContainedSnapshotMetadata(metadataFilePath, metadata, data.Segments); err != nil {
			return nil, merr.Wrap(err, "invalid self-contained snapshot")
		}
	}
	return data, nil
}

func (r *snapshotReader) readSegmentManifest(ctx context.Context, filePath string, formatVersion int) (*datapb.SegmentDescription, error) {
	data, err := r.io.Read(ctx, normalizeSnapshotObjectPath(filePath))
	if err != nil {
		return nil, merr.Wrap(err, "failed to read manifest file")
	}
	segment, err := format.ParseSegmentManifest(data, formatVersion)
	if err != nil {
		return nil, merr.WrapErrDataIntegrity(err, "invalid snapshot segment manifest")
	}
	return segment, nil
}

func (r *snapshotReader) visitSnapshotSegments(
	ctx context.Context,
	snapshot *snapshotData,
	oldRoot, newRoot string,
	rebase bool,
	visit func(context.Context, *snapshotData) error,
) error {
	if cap(r.manifestReadPermits) == 0 {
		return merr.WrapErrServiceInternalMsg("segment processing requires buffered permits")
	}
	allowed := make(map[int64]bool, len(snapshot.SegmentIDs))
	for _, id := range snapshot.SegmentIDs {
		allowed[id] = true
	}
	selected := make(map[int64]bool, len(snapshot.ManifestPaths))
	placeholders := make([]*datapb.SegmentDescription, len(snapshot.ManifestPaths))
	for i, manifest := range snapshot.ManifestPaths {
		id, err := snapshotExportManifestSegmentID(manifest)
		if err != nil {
			return err
		}
		if selected[id] || len(allowed) > 0 && !allowed[id] {
			return merr.WrapErrDataIntegrityMsg("duplicate or unexpected shard segment %d", id)
		}
		selected[id] = true
		placeholders[i] = &datapb.SegmentDescription{SegmentId: id}
	}
	var mappings []*datapb.StorageV2SegmentManifest
	for _, mapping := range snapshot.StorageManifests {
		if selected[mapping.GetSegmentId()] {
			mappings = append(mappings, mapping)
		}
	}
	if err := applyStorageManifestPaths(mappings, placeholders); err != nil {
		return err
	}
	group, workCtx := errgroup.WithContext(ctx)
	group.SetLimit(cap(r.manifestReadPermits))
	for i, manifest := range snapshot.ManifestPaths {
		if workCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			select {
			case r.manifestReadPermits <- struct{}{}:
			case <-workCtx.Done():
				return workCtx.Err()
			}
			segment, err := r.readSegmentManifest(workCtx, manifest, int(snapshot.ManifestFormatVersion))
			<-r.manifestReadPermits
			if err != nil {
				return err
			}
			if segment.GetSegmentId() != placeholders[i].GetSegmentId() {
				return merr.WrapErrDataIntegrityMsg("snapshot manifest identity does not match segment %d", placeholders[i].GetSegmentId())
			}
			one := *snapshot
			one.ManifestPaths = []string{manifest}
			one.Segments = []*datapb.SegmentDescription{segment}
			if rebase {
				if err := rebaseSelfContainedSnapshotData(&one, oldRoot, newRoot); err != nil {
					return err
				}
			}
			if nativePath := placeholders[i].GetManifestPath(); nativePath != "" {
				segment.ManifestPath = nativePath
			}
			if err := checkSegmentSnapshotPaths(segment, validateSnapshotPathReference, validateSnapshotPathReference); err != nil {
				return err
			}
			if snapshot.Layout == datapb.SnapshotLayout_SnapshotLayoutSelfContained {
				if err := validateSelfContainedSnapshotMetadata(snapshot.MetadataPath, &datapb.SnapshotMetadata{}, one.Segments); err != nil {
					return err
				}
			}
			if err := workCtx.Err(); err != nil {
				return err
			}
			return visit(workCtx, &one)
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

func applyStorageManifestPaths(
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

func validateSnapshotSegmentIDs(expected []int64, segments []*datapb.SegmentDescription) error {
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
