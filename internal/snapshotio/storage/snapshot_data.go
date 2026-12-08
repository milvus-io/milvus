// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package storage

import (
	"bytes"
	"context"
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	milvusstorage "github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	SnapshotRootPath         = common.SnapshotRootPath
	SnapshotMetadataSubPath  = "metadata"
	SnapshotManifestsSubPath = "manifests"
	SnapshotStagingSubPath   = "_staging"
	SnapshotFormatVersion    = snapshotio.SnapshotFormatVersion
)

// SnapshotData is the in-memory form of a stored snapshot.
type SnapshotData struct {
	originalLocation string

	SnapshotInfo *datapb.SnapshotInfo
	Collection   *datapb.CollectionDescription
	Segments     []*datapb.SegmentDescription
	Indexes      []*indexpb.IndexInfo

	MetadataPath  string
	ManifestPaths []string
	// SegmentManifestPaths identifies the Avro object for each Avro-backed segment.
	SegmentManifestPaths map[int64]string
	// Top-level entries retained for validation when reading segment ranges.
	StorageManifests []*datapb.StorageV2SegmentManifest
	SegmentIDs       []int64
	BuildIDs         []int64
	Layout           datapb.SnapshotLayout
	// IndexFilesFromManifest marks an inventory whose file paths are resolved on demand.
	IndexFilesFromManifest bool
	// Retain the recorded Avro version for metadata-only preflight fingerprints.
	ManifestFormatVersion int32
	// ResolvedManifestStats caches inline text/JSON stats extracted during the
	// index-resolution manifest read so restore avoids reading the same manifest twice.
	ResolvedManifestStats map[int64]packed.ManifestSnapshotMeta
}

// InlineV3Segments indexes the existing inline metadata for repeated segment lookups.
func (s *SnapshotData) InlineV3Segments() map[int64]*datapb.SnapshotSegmentMeta {
	if s == nil {
		return nil
	}
	return snapshotio.InlineV3Segments(s.StorageManifests)
}

// ValidateSnapshotSourceNoRawDataMode checks both places that can carry the
// creation property in a snapshot used for restore or import.
func ValidateSnapshotSourceNoRawDataMode(collection *datapb.CollectionDescription) error {
	for _, properties := range [][]*commonpb.KeyValuePair{collection.GetProperties(), collection.GetSchema().GetProperties()} {
		mode, err := common.GetExternalCollectionNoRawDataMode(properties)
		if err != nil {
			return err
		}
		if mode == "true" {
			return merr.WrapErrParameterInvalidMsg("no-raw-data collection snapshots cannot be restored or imported")
		}
	}
	return nil
}

// SnapshotWriter writes snapshot metadata and segment manifests.
type SnapshotWriter struct {
	chunkManager     milvusstorage.ChunkManager
	inlineV3Metadata func() bool
}

type SnapshotWriterOption func(*SnapshotWriter)

// WithInlineV3Metadata enables the V6 inline extension for eligible segments.
func WithInlineV3Metadata(enabled bool) SnapshotWriterOption {
	return WithInlineV3MetadataProvider(func() bool { return enabled })
}

// WithInlineV3MetadataProvider evaluates the current write policy once per snapshot.
func WithInlineV3MetadataProvider(enabled func() bool) SnapshotWriterOption {
	return func(w *SnapshotWriter) { w.inlineV3Metadata = enabled }
}

// NewSnapshotWriter creates a snapshot writer. By default every segment uses Avro.
func NewSnapshotWriter(cm milvusstorage.ChunkManager, opts ...SnapshotWriterOption) *SnapshotWriter {
	w := &SnapshotWriter{chunkManager: cm}
	for _, opt := range opts {
		opt(w)
	}
	return w
}

// GetSnapshotPaths returns the manifest directory and metadata path for a snapshot.
func GetSnapshotPaths(rootPath string, collectionID int64, snapshotID int64) (manifestDir, metadataPath string) {
	basePath := path.Join(rootPath, SnapshotRootPath, strconv.FormatInt(collectionID, 10))
	snapshotIDStr := strconv.FormatInt(snapshotID, 10)
	manifestDir = path.Join(basePath, SnapshotManifestsSubPath, snapshotIDStr)
	metadataPath = path.Join(basePath, SnapshotMetadataSubPath, fmt.Sprintf("%s.json", snapshotIDStr))
	return manifestDir, metadataPath
}

// GetSegmentManifestPath returns the path for one segment manifest.
func GetSegmentManifestPath(manifestDir string, segmentID int64) string {
	return path.Join(manifestDir, fmt.Sprintf("%d.avro", segmentID))
}

// GetSnapshotStagingMetadataPath returns the private metadata object used to
// make snapshot publication recoverable without rebuilding the source snapshot.
func GetSnapshotStagingMetadataPath(rootPath string) string {
	return path.Join(rootPath, SnapshotStagingSubPath, "metadata.json")
}

// Save stores a referenced snapshot under the writer root.
func (w *SnapshotWriter) Save(ctx context.Context, snapshot *SnapshotData) (string, error) {
	metadataPath, _, err := w.SaveToRootWithSize(ctx, snapshot, w.chunkManager.RootPath(), datapb.SnapshotLayout_SnapshotLayoutReferenced)
	return metadataPath, err
}

// SaveToRootWithSize saves snapshot data and returns the bytes written for manifests and metadata.
func (w *SnapshotWriter) SaveToRootWithSize(
	ctx context.Context,
	snapshot *SnapshotData,
	rootPath string,
	layout datapb.SnapshotLayout,
) (string, int64, error) {
	metadataPath, metadataData, manifestBytes, err := w.writeManifestsAndMarshalMetadata(
		ctx,
		snapshot,
		rootPath,
		layout,
	)
	if err != nil {
		return "", 0, err
	}

	// Metadata is the publication marker for a complete snapshot. Recheck the
	// caller context after manifest writes so a canceled operation does not
	// publish a partially prepared snapshot.
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
	if err := w.chunkManager.Write(ctx, metadataPath, metadataData); err != nil {
		return "", 0, merr.Wrap(err, "failed to write snapshot metadata object")
	}

	mlog.Info(ctx, "Successfully wrote metadata file",
		mlog.String("metadataPath", metadataPath))

	return metadataPath, manifestBytes + int64(len(metadataData)), nil
}

// PrepareMetadataWithStaging verifies and stages metadata after worker outputs exist.
func (w *SnapshotWriter) PrepareMetadataWithStaging(ctx context.Context, metadata *datapb.SnapshotMetadata, metadataURI, stagingMetadataPath string) error {
	data, err := marshalSnapshotMetadataMessage(metadata)
	if err != nil {
		return err
	}
	if err := validateStagedSnapshotMetadata(data, metadataURI); err != nil {
		return err
	}
	return w.prepareMetadataWithStaging(ctx, NormalizeSnapshotObjectPath(metadataURI), data, stagingMetadataPath)
}

func (w *SnapshotWriter) prepareMetadataWithStaging(ctx context.Context, metadataPath string, metadataData []byte, stagingMetadataPath string) error {
	stagingMetadataPath = NormalizeSnapshotObjectPath(stagingMetadataPath)
	if strings.TrimSpace(stagingMetadataPath) == "" {
		return merr.WrapErrServiceInternalMsg("staging metadata path cannot be empty")
	}
	if stagingMetadataPath == metadataPath {
		return merr.WrapErrServiceInternalMsg("staging metadata path must differ from final metadata path")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := w.chunkManager.Write(ctx, stagingMetadataPath, metadataData); err != nil {
		return merr.Wrap(err, "failed to write staged snapshot metadata object")
	}
	stagedData, err := w.chunkManager.Read(ctx, stagingMetadataPath)
	if err != nil {
		return merr.Wrap(err, "failed to verify staged snapshot metadata object")
	}
	if !bytes.Equal(stagedData, metadataData) {
		return merr.WrapErrDataIntegrityMsg("staged snapshot metadata differs from prepared metadata")
	}

	return nil
}

// CommitStagedMetadata publishes the prepared metadata idempotently. A write
// error is treated as successful when a read-back proves that the expected
// bytes reached the final object.
func (w *SnapshotWriter) CommitStagedMetadata(
	ctx context.Context,
	stagingMetadataPath string,
	metadataPath string,
	metadataURI string,
) (int64, error) {
	stagingMetadataPath = NormalizeSnapshotObjectPath(stagingMetadataPath)
	metadataPath = NormalizeSnapshotObjectPath(metadataPath)
	if stagingMetadataPath == "" || metadataPath == "" || strings.TrimSpace(metadataURI) == "" {
		return 0, merr.WrapErrServiceInternalMsg("staging path, metadata path, and metadata URI are required")
	}
	if stagingMetadataPath == metadataPath {
		return 0, merr.WrapErrServiceInternalMsg("staging metadata path must differ from final metadata path")
	}

	stagedData, err := w.chunkManager.Read(ctx, stagingMetadataPath)
	if err != nil {
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			return 0, merr.WrapErrDataIntegrityMsg("staged snapshot metadata object is missing")
		}
		return 0, merr.Wrap(err, "failed to read staged snapshot metadata object")
	}
	if err := validateStagedSnapshotMetadata(stagedData, metadataURI); err != nil {
		return 0, err
	}

	finalData, err := w.chunkManager.Read(ctx, metadataPath)
	if err == nil {
		if !bytes.Equal(finalData, stagedData) {
			return 0, merr.WrapErrDataIntegrityMsg("published snapshot metadata differs from staged metadata")
		}
		return int64(len(stagedData)), nil
	}
	if !errors.Is(err, merr.ErrIoKeyNotFound) {
		return 0, merr.Wrap(err, "failed to inspect published snapshot metadata object")
	}

	writeErr := w.chunkManager.Write(ctx, metadataPath, stagedData)
	finalData, readErr := w.chunkManager.Read(ctx, metadataPath)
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

func (w *SnapshotWriter) writeManifestsAndMarshalMetadata(
	ctx context.Context,
	snapshot *SnapshotData,
	rootPath string,
	layout datapb.SnapshotLayout,
) (string, []byte, int64, error) {
	if snapshot == nil {
		return "", nil, 0, merr.WrapErrServiceInternalMsg("snapshot cannot be nil")
	}
	if snapshot.SnapshotInfo == nil {
		return "", nil, 0, merr.WrapErrServiceInternalMsg("snapshot info cannot be nil")
	}
	collectionID := snapshot.SnapshotInfo.GetCollectionId()
	if collectionID <= 0 {
		return "", nil, 0, merr.WrapErrServiceInternalMsg("invalid collection ID: %d", collectionID)
	}
	if snapshot.Collection == nil {
		return "", nil, 0, merr.WrapErrServiceInternalMsg("collection description cannot be nil")
	}

	snapshotID := snapshot.SnapshotInfo.GetId()
	if snapshotID <= 0 {
		return "", nil, 0, merr.WrapErrServiceInternalMsg("invalid snapshot ID: %d", snapshotID)
	}
	if layout == datapb.SnapshotLayout_SnapshotLayoutUnknown {
		layout = datapb.SnapshotLayout_SnapshotLayoutReferenced
	}
	snapshot.Layout = layout
	manifestDir, metadataPath := GetSnapshotPaths(rootPath, collectionID, snapshotID)

	inline := w.inlineV3Metadata != nil && w.inlineV3Metadata()
	var channelIndexes map[string]int32
	if inline {
		channels := snapshot.Collection.GetVirtualChannelNames()
		channelIndexes = make(map[string]int32, len(channels))
		for i, channel := range channels {
			channelIndexes[channel] = int32(i)
		}
	}

	var manifestPaths []string
	var storagev2Manifests []*datapb.StorageV2SegmentManifest
	var totalBytes int64
	for _, segment := range snapshot.Segments {
		if segment.GetManifestPath() != "" {
			mapping := &datapb.StorageV2SegmentManifest{SegmentId: segment.GetSegmentId(), Manifest: segment.GetManifestPath()}
			storagev2Manifests = append(storagev2Manifests, mapping)
			if inline && snapshotio.CanInlineV3Segment(segment) {
				mapping.SegmentMeta = snapshotio.InlineV3SegmentMeta(segment, channelIndexes)
				continue
			}
		}
		manifestPath := GetSegmentManifestPath(manifestDir, segment.GetSegmentId())
		manifestBytes, err := w.writeSegmentManifest(ctx, manifestPath, segment)
		if err != nil {
			return "", nil, 0, merr.Wrapf(err, "failed to write manifest for segment %d", segment.GetSegmentId())
		}
		totalBytes += manifestBytes
		manifestPaths = append(manifestPaths, manifestPath)
	}

	mlog.Info(ctx, "Successfully wrote segment manifest files",
		mlog.Int("numManifests", len(manifestPaths)),
		mlog.String("manifestDir", manifestDir))

	metadataData, err := marshalSnapshotMetadata(snapshot, manifestPaths, storagev2Manifests)
	if err != nil {
		return "", nil, 0, err
	}
	return metadataPath, metadataData, totalBytes, nil
}

func (w *SnapshotWriter) writeSegmentManifest(ctx context.Context, manifestPath string, segment *datapb.SegmentDescription) (int64, error) {
	binaryData, err := snapshotio.MarshalSegmentManifest(segment)
	if err != nil {
		return 0, merr.WrapErrServiceInternalErr(err, "failed to marshal segment manifest")
	}
	if err := w.chunkManager.Write(ctx, manifestPath, binaryData); err != nil {
		return 0, merr.Wrap(err, "failed to write segment manifest object")
	}
	return int64(len(binaryData)), nil
}

func marshalSnapshotMetadata(snapshot *SnapshotData, manifestPaths []string, storagev2Manifests []*datapb.StorageV2SegmentManifest) ([]byte, error) {
	info := proto.Clone(snapshot.SnapshotInfo).(*datapb.SnapshotInfo)
	clearSnapshotCatalogFields(info)
	metadata := &datapb.SnapshotMetadata{
		FormatVersion:          int32(SnapshotFormatVersion),
		SnapshotInfo:           info,
		Collection:             snapshot.Collection,
		Indexes:                snapshot.Indexes,
		ManifestList:           manifestPaths,
		Storagev2ManifestList:  storagev2Manifests,
		SegmentIds:             snapshot.SegmentIDs,
		BuildIds:               snapshot.BuildIDs,
		Layout:                 snapshot.Layout,
		IndexFilesFromManifest: snapshot.IndexFilesFromManifest,
	}

	return marshalSnapshotMetadataMessage(metadata)
}

func marshalSnapshotMetadataMessage(metadata *datapb.SnapshotMetadata) ([]byte, error) {
	return snapshotio.MarshalSnapshotMetadata(metadata)
}

func validateStagedSnapshotMetadata(data []byte, metadataURI string) error {
	return snapshotio.ValidateStagedSnapshotMetadata(data, metadataURI)
}

// Drop removes snapshot metadata and manifest files.
func (w *SnapshotWriter) Drop(ctx context.Context, metadataFilePath string) error {
	if metadataFilePath == "" {
		return merr.WrapErrServiceInternalMsg("metadata file path cannot be empty")
	}

	metadata, err := w.readMetadataFile(ctx, metadataFilePath)
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "failed to read metadata file")
	}

	snapshotID := metadata.GetSnapshotInfo().GetId()
	collectionID := metadata.GetSnapshotInfo().GetCollectionId()

	manifestList := metadata.GetManifestList()
	if len(manifestList) > 0 {
		if err := w.chunkManager.MultiRemove(ctx, manifestList); err != nil {
			return merr.WrapErrServiceInternalErr(err, "failed to remove manifest files")
		}
		mlog.Info(ctx, "Successfully removed manifest files",
			mlog.Int("count", len(manifestList)),
			mlog.Int64("snapshotID", snapshotID))
	}

	// Clean up any stale per-segment Avro files left under this snapshot's
	// exclusive manifest directory (for example, from an earlier retry before
	// inlineV3MetadataEnabled was turned on).
	if collectionID > 0 && snapshotID > 0 {
		manifestDir, expectedMetaPath := GetSnapshotPaths(w.chunkManager.RootPath(), collectionID, snapshotID)
		if NormalizeSnapshotObjectPath(metadataFilePath) == NormalizeSnapshotObjectPath(expectedMetaPath) {
			if err := w.chunkManager.RemoveWithPrefix(ctx, manifestDir+"/"); err != nil && !errors.Is(err, merr.ErrIoKeyNotFound) {
				return merr.WrapErrServiceInternalErr(err, "failed to remove snapshot manifest directory")
			}
		}
	}

	if err := w.chunkManager.Remove(ctx, metadataFilePath); err != nil {
		return merr.WrapErrServiceInternalErr(err, "failed to remove metadata file")
	}
	mlog.Info(ctx, "Successfully removed metadata file",
		mlog.String("metadataFilePath", metadataFilePath))

	mlog.Info(ctx, "Successfully dropped snapshot",
		mlog.Int64("snapshotID", snapshotID))
	return nil
}

func (w *SnapshotWriter) readMetadataFile(ctx context.Context, filePath string) (*datapb.SnapshotMetadata, error) {
	data, err := w.chunkManager.Read(ctx, NormalizeSnapshotObjectPath(filePath))
	if err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "failed to read metadata file")
	}

	return snapshotio.ParseSnapshotMetadata(data)
}

// SnapshotReader reads snapshot metadata and segment manifests.
type SnapshotReader struct {
	chunkManager        milvusstorage.ChunkManager
	manifestReadPermits chan struct{}
}

// SnapshotReaderOption configures how a reader loads snapshot manifests.
type SnapshotReaderOption func(*SnapshotReader)

// WithManifestReadPermits enables concurrent manifest reads and Avro decoding.
// Export Snapshot shares these permits with file copies on the DataNode.
// The caller owns the buffered channel; the reader never closes it. Nil keeps
// the default serial behavior.
func WithManifestReadPermits(permits chan struct{}) SnapshotReaderOption {
	return func(r *SnapshotReader) { r.manifestReadPermits = permits }
}

// NewSnapshotReader creates a snapshot reader. Manifest reads are serial unless
// shared permits are supplied explicitly by the caller.
func NewSnapshotReader(cm milvusstorage.ChunkManager, options ...SnapshotReaderOption) *SnapshotReader {
	r := &SnapshotReader{
		chunkManager: cm,
	}
	for _, option := range options {
		option(r)
	}
	return r
}

// ReadSnapshot reads a snapshot by metadata path.
func (r *SnapshotReader) ReadSnapshot(ctx context.Context, metadataFilePath string, includeSegments bool) (*SnapshotData, error) {
	metadata, err := r.ReadMetadata(ctx, metadataFilePath)
	if err != nil {
		return nil, err
	}
	return r.ReadSnapshotFromMetadata(ctx, metadataFilePath, metadata, includeSegments)
}

// ReadMetadata performs only the top-level object read.
func (r *SnapshotReader) ReadMetadata(ctx context.Context, metadataFilePath string) (*datapb.SnapshotMetadata, error) {
	if metadataFilePath == "" {
		return nil, merr.WrapErrServiceInternalMsg("metadata file path cannot be empty")
	}
	normalizedMetadataPath, err := snapshotio.NormalizeSnapshotPathReference(metadataFilePath)
	if err != nil {
		return nil, err
	}

	metadata, err := r.readMetadataFile(ctx, normalizedMetadataPath)
	if err != nil {
		return nil, merr.Wrap(err, "failed to read metadata file")
	}
	return metadata, nil
}

// ReadSnapshotFromMetadata never rereads the top-level metadata. Clone before
// rebasing so retries and CDC consumers keep the same immutable input.
func (r *SnapshotReader) ReadSnapshotFromMetadata(ctx context.Context, metadataFilePath string, metadata *datapb.SnapshotMetadata, includeSegments bool) (*SnapshotData, error) {
	return r.readSnapshotFromMetadata(ctx, metadataFilePath, metadata, includeSegments, r.ReadSegmentManifest)
}

func (r *SnapshotReader) readSnapshotFromMetadata(
	ctx context.Context,
	metadataFilePath string,
	metadata *datapb.SnapshotMetadata,
	includeSegments bool,
	readManifest func(context.Context, string, int) (*datapb.SegmentDescription, error),
) (*SnapshotData, error) {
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
		// Metadata written before layout was introduced is the referenced layout:
		// manifests point at the original Milvus files instead of an exported bundle.
		layout = datapb.SnapshotLayout_SnapshotLayoutReferenced
	}

	var oldRoot, newRoot string
	shouldRebase := false
	if layout == datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		var err error
		oldRoot, newRoot, shouldRebase, err = snapshotio.ShouldRebaseSelfContained(metadataFilePath, metadata.GetSnapshotInfo().GetS3Location())
		if err != nil {
			return nil, err
		}
		if shouldRebase {
			if err := RebaseSelfContainedSnapshotMetadata(metadata, oldRoot, newRoot); err != nil {
				return nil, merr.Wrap(err, "failed to rebase snapshot metadata")
			}
		}
	}
	if err := snapshotio.CheckSnapshotMetadataPaths(
		metadata,
		snapshotio.ValidateSnapshotPathReference,
		snapshotio.ValidateSnapshotPathReference,
	); err != nil {
		return nil, err
	}

	manifestVersion := metadata.GetFormatVersion()
	manifestPaths := metadata.GetManifestList()
	snapshotData := &SnapshotData{
		originalLocation:       metadata.GetSnapshotInfo().GetS3Location(),
		SnapshotInfo:           metadata.GetSnapshotInfo(),
		Collection:             metadata.GetCollection(),
		Segments:               nil,
		Indexes:                metadata.GetIndexes(),
		MetadataPath:           metadataFilePath,
		ManifestPaths:          append([]string(nil), manifestPaths...),
		StorageManifests:       metadata.GetStoragev2ManifestList(),
		SegmentIDs:             metadata.GetSegmentIds(),
		BuildIDs:               metadata.GetBuildIds(),
		Layout:                 layout,
		IndexFilesFromManifest: metadata.GetIndexFilesFromManifest(),
		ManifestFormatVersion:  manifestVersion,
	}

	var allSegments []*datapb.SegmentDescription
	if includeSegments {
		var err error
		allSegments, err = r.readManifests(ctx, manifestPaths, int(manifestVersion), readManifest)
		if err != nil {
			return nil, err
		}

		snapshotData.SegmentManifestPaths = make(map[int64]string, len(allSegments))
		for i, segment := range allSegments {
			snapshotData.SegmentManifestPaths[segment.GetSegmentId()] = manifestPaths[i]
		}
		if shouldRebase {
			// Rebase Avro contents before installing top-level native entry points,
			// which metadata relocation has already rebased. Applying the old root
			// twice would corrupt native paths if the new bundle is below that root.
			if err := RebaseSelfContainedSnapshotData(&SnapshotData{SnapshotInfo: metadata.GetSnapshotInfo(), Segments: allSegments}, oldRoot, newRoot); err != nil {
				return nil, merr.Wrap(err, "failed to rebase snapshot data")
			}
		}
		allSegments, err = snapshotio.ApplyStorageManifestEntries(metadata.GetStoragev2ManifestList(), metadata.GetCollection().GetVirtualChannelNames(), allSegments)
		if err != nil {
			return nil, err
		}
		if err := snapshotio.ValidateSnapshotSegmentIDs(metadata.GetSegmentIds(), allSegments); err != nil {
			return nil, err
		}
		for _, segment := range allSegments {
			if err := snapshotio.CheckSegmentSnapshotPaths(segment, snapshotio.ValidateSnapshotPathReference, snapshotio.ValidateSnapshotPathReference); err != nil {
				return nil, err
			}
		}
	}

	snapshotData.Segments = allSegments

	if layout == datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		// Treat the metadata URI used by this read as the source of truth. The
		// original S3Location may point to the pre-relocation bundle root.
		snapshotData.SnapshotInfo.S3Location = metadataFilePath
		if err := ValidateSelfContainedSnapshotMetadata(metadataFilePath, metadata, snapshotData.Segments); err != nil {
			return nil, merr.Wrap(err, "invalid self-contained snapshot")
		}
	}

	return snapshotData, nil
}

func (r *SnapshotReader) readManifests(ctx context.Context, paths []string, formatVersion int, readManifest func(context.Context, string, int) (*datapb.SegmentDescription, error)) ([]*datapb.SegmentDescription, error) {
	permits := r.manifestReadPermits
	if permits != nil && cap(permits) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("manifest read permits must be buffered")
	}
	if len(paths) == 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return []*datapb.SegmentDescription{}, nil
	}
	segments := make([]*datapb.SegmentDescription, len(paths))
	read := func(ctx context.Context, i int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		segment, err := readManifest(ctx, paths[i], formatVersion)
		if err != nil {
			return merr.Wrapf(err, "failed to read manifest file %s", paths[i])
		}
		// Each slot has one writer. Export relies on segments[i] matching paths[i].
		segments[i] = segment
		return nil
	}
	if permits == nil {
		for i := range paths {
			if err := read(ctx, i); err != nil {
				return nil, err
			}
		}
		return segments, nil
	}

	group, readCtx := errgroup.WithContext(ctx)
	workers := min(cap(permits), len(paths))
	jobs := make(chan int, workers)
	group.Go(func() error {
		defer close(jobs)
		for i := range paths {
			select {
			case jobs <- i:
			case <-readCtx.Done():
				return readCtx.Err()
			}
		}
		return nil
	})
	for i := 0; i < workers; i++ {
		group.Go(func() error {
			for i := range jobs {
				select {
				case permits <- struct{}{}:
				case <-readCtx.Done():
					return readCtx.Err()
				}
				err := read(readCtx, i)
				<-permits
				if err != nil {
					return err
				}
			}
			return nil
		})
	}
	// Join every worker before returning so the caller can safely close clients.
	if err := group.Wait(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return segments, nil
}

func (r *SnapshotReader) readMetadataFile(ctx context.Context, filePath string) (*datapb.SnapshotMetadata, error) {
	data, err := r.chunkManager.Read(ctx, NormalizeSnapshotObjectPath(filePath))
	if err != nil {
		return nil, merr.Wrap(err, "failed to read metadata file")
	}

	metadata, err := snapshotio.ParseSnapshotMetadata(data)
	if err != nil {
		return nil, merr.WrapErrDataIntegrity(err, "invalid snapshot metadata")
	}
	return metadata, nil
}

// ReadSegmentManifest reads one snapshot Avro using its captured format version.
func (r *SnapshotReader) ReadSegmentManifest(ctx context.Context, filePath string, formatVersion int) (*datapb.SegmentDescription, error) {
	data, err := r.chunkManager.Read(ctx, NormalizeSnapshotObjectPath(filePath))
	if err != nil {
		return nil, merr.Wrap(err, "failed to read manifest file")
	}

	segment, err := snapshotio.ParseSegmentManifest(data, formatVersion)
	if err != nil {
		return nil, merr.WrapErrDataIntegrity(err, "invalid snapshot segment manifest")
	}
	return segment, nil
}

// ListSnapshots lists stored snapshot metadata for a collection.
func (r *SnapshotReader) ListSnapshots(ctx context.Context, collectionID int64) ([]*datapb.SnapshotInfo, error) {
	if collectionID <= 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid collection ID: %d", collectionID)
	}

	basePath := path.Join(SnapshotRootPath, strconv.FormatInt(collectionID, 10))
	metadataDir := path.Join(basePath, SnapshotMetadataSubPath)

	files, _, err := milvusstorage.ListAllChunkWithPrefix(ctx, r.chunkManager, metadataDir, false)
	if err != nil {
		return nil, merr.Wrap(milvusstorage.ToMilvusIoError(metadataDir, err), "failed to list metadata files")
	}

	var snapshots []*datapb.SnapshotInfo
	for _, file := range files {
		if !strings.HasSuffix(file, ".json") {
			continue
		}

		metadata, err := r.readMetadataFile(ctx, file)
		if err != nil {
			mlog.Warn(ctx, "Failed to parse metadata file, skipping",
				mlog.String("file", file),
				mlog.Err(err))
			continue
		}

		snapshots = append(snapshots, metadata.GetSnapshotInfo())
	}

	return snapshots, nil
}
