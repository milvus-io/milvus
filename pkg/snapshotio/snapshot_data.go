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
	"strings"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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
	data, err := format.MarshalSnapshotMetadata(metadata)
	if err != nil {
		return err
	}
	if err := format.ValidateStagedSnapshotMetadata(data, metadataURI); err != nil {
		return err
	}
	metadataPath := format.NormalizeSnapshotObjectPath(metadataURI)
	stagingMetadataPath = format.NormalizeSnapshotObjectPath(stagingMetadataPath)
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
	stagingMetadataPath = format.NormalizeSnapshotObjectPath(stagingMetadataPath)
	metadataPath = format.NormalizeSnapshotObjectPath(metadataPath)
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
	if err := format.ValidateStagedSnapshotMetadata(stagedData, metadataURI); err != nil {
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

func (r *snapshotReader) readSnapshot(ctx context.Context, metadataFilePath string) (*snapshotData, error) {
	if metadataFilePath == "" {
		return nil, merr.WrapErrServiceInternalMsg("metadata file path cannot be empty")
	}
	normalizedMetadataPath, err := format.NormalizeSnapshotPathReference(metadataFilePath)
	if err != nil {
		return nil, err
	}
	raw, err := r.io.Read(ctx, format.NormalizeSnapshotObjectPath(normalizedMetadataPath))
	if err != nil {
		return nil, merr.Wrap(err, "failed to read metadata file")
	}
	metadata, err := format.ParseSnapshotMetadata(raw)
	if err != nil {
		return nil, merr.WrapErrDataIntegrity(err, "invalid snapshot metadata")
	}
	return r.readSnapshotFromMetadata(metadataFilePath, metadata)
}

func (r *snapshotReader) readSnapshotFromMetadata(metadataFilePath string, metadata *datapb.SnapshotMetadata) (*snapshotData, error) {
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
		var err error
		oldRoot, newRoot, shouldRebase, err = format.ShouldRebaseSelfContained(metadataFilePath, metadata.GetSnapshotInfo().GetS3Location())
		if err != nil {
			return nil, err
		}
		if shouldRebase {
			if err := format.RebaseSelfContainedSnapshotMetadata(metadata, oldRoot, newRoot); err != nil {
				return nil, merr.Wrap(err, "failed to rebase snapshot metadata")
			}
		}
	}
	if err := format.CheckSnapshotMetadataPaths(metadata, format.ValidateSnapshotPathReference, format.ValidateSnapshotPathReference); err != nil {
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
		if err := format.ValidateSelfContainedSnapshotMetadata(metadataFilePath, metadata, data.Segments); err != nil {
			return nil, merr.Wrap(err, "invalid self-contained snapshot")
		}
	}
	return data, nil
}

func (r *snapshotReader) readSegmentManifest(ctx context.Context, filePath string, formatVersion int) (*datapb.SegmentDescription, error) {
	data, err := r.io.Read(ctx, format.NormalizeSnapshotObjectPath(filePath))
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
	mappingByID := make(map[int64]*datapb.StorageV2SegmentManifest, len(snapshot.StorageManifests))
	for _, mapping := range snapshot.StorageManifests {
		if mapping.GetSegmentMeta() != nil || selected[mapping.GetSegmentId()] {
			mappings = append(mappings, mapping)
			mappingByID[mapping.GetSegmentId()] = mapping
		}
	}
	segments, err := format.ApplyStorageManifestEntries(mappings, snapshot.Collection.GetVirtualChannelNames(), placeholders)
	if err != nil {
		return err
	}
	for _, segment := range segments[len(placeholders):] {
		if len(allowed) > 0 && !allowed[segment.GetSegmentId()] {
			return merr.WrapErrDataIntegrityMsg("unexpected shard segment %d", segment.GetSegmentId())
		}
	}
	group, workCtx := errgroup.WithContext(ctx)
	group.SetLimit(cap(r.manifestReadPermits))
	for i, segment := range segments {
		if workCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			one := *snapshot
			one.ManifestPaths = nil
			one.StorageManifests = nil
			if mapping := mappingByID[segment.GetSegmentId()]; mapping != nil {
				one.StorageManifests = []*datapb.StorageV2SegmentManifest{mapping}
			}
			if i < len(snapshot.ManifestPaths) {
				manifest := snapshot.ManifestPaths[i]
				select {
				case r.manifestReadPermits <- struct{}{}:
				case <-workCtx.Done():
					return workCtx.Err()
				}
				decoded, err := r.readSegmentManifest(workCtx, manifest, int(snapshot.ManifestFormatVersion))
				<-r.manifestReadPermits
				if err != nil {
					return err
				}
				if decoded.GetSegmentId() != segment.GetSegmentId() {
					return merr.WrapErrDataIntegrityMsg("snapshot manifest identity does not match segment %d", segment.GetSegmentId())
				}
				one.ManifestPaths = []string{manifest}
				one.Segments = []*datapb.SegmentDescription{decoded}
				if rebase {
					origLoc := one.originalLocation
					if origLoc == "" {
						origLoc = one.SnapshotInfo.GetS3Location()
					}
					if err := format.RebaseSelfContainedSnapshotSegments(one.Segments, oldRoot, newRoot, origLoc); err != nil {
						return err
					}
				}
				if nativePath := segment.GetManifestPath(); nativePath != "" {
					decoded.ManifestPath = nativePath
				}
				segment = decoded
			}
			one.Segments = []*datapb.SegmentDescription{segment}
			if err := format.CheckSegmentSnapshotPaths(segment, format.ValidateSnapshotPathReference, format.ValidateSnapshotPathReference); err != nil {
				return err
			}
			if snapshot.Layout == datapb.SnapshotLayout_SnapshotLayoutSelfContained {
				if err := format.ValidateSelfContainedSnapshotMetadata(snapshot.MetadataPath, &datapb.SnapshotMetadata{}, one.Segments); err != nil {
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
