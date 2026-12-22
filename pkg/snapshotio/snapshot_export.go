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
	"context"
	"path"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type snapshotExportPlan struct {
	TargetRoot       string
	MetadataURI      string
	ManifestPaths    []string
	StorageManifests []*datapb.StorageV2SegmentManifest
}

func planSnapshotExportFiles(
	ctx context.Context,
	sourceIO *objectStoreIO,
	targetIO *objectStoreIO,
	snapshot *snapshotData,
	targetPath string,
	permits chan struct{},
	readManifest ManifestReader,
	readManifestWithStats ManifestReader,
) ([]FileCopy, []int64, []int64, error) {
	if snapshot == nil || snapshot.SnapshotInfo == nil {
		return nil, nil, nil, merr.WrapErrServiceInternalMsg("snapshot cannot be nil")
	}
	if snapshot.Collection == nil {
		return nil, nil, nil, merr.WrapErrDataIntegrityMsg("snapshot collection cannot be nil")
	}
	for i, segment := range snapshot.Segments {
		if segment == nil {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("snapshot segment at index %d cannot be nil", i)
		}
	}
	for i, index := range snapshot.Indexes {
		if index == nil {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("snapshot index at index %d cannot be nil", i)
		}
	}
	if sourceIO == nil {
		return nil, nil, nil, merr.WrapErrServiceInternalMsg("source reader cannot be nil")
	}
	if targetIO == nil {
		return nil, nil, nil, merr.WrapErrServiceInternalMsg("target store cannot be nil")
	}
	// External collection manifests can reference lake fragments outside the
	// snapshot file set, so they cannot yet form a self-contained export bundle.
	if typeutil.IsExternalCollection(snapshot.Collection.GetSchema()) {
		return nil, nil, nil, merr.WrapErrParameterInvalidMsg("exporting external collections is not supported")
	}
	if err := format.ValidateSnapshotObjectPathForBucket("target_s3_path", targetPath, targetIO.bucket); err != nil {
		return nil, nil, nil, err
	}
	targetRoot := strings.TrimSuffix(format.NormalizeSnapshotObjectPath(targetPath), "/")
	if targetRoot == "" {
		return nil, nil, nil, merr.WrapErrParameterMissingMsg("target_s3_path cannot be empty")
	}

	_, metadataObjectPath := format.GetSnapshotPaths(
		targetRoot,
		snapshot.SnapshotInfo.GetCollectionId(),
		snapshot.SnapshotInfo.GetId(),
	)
	_, err := format.SnapshotTargetObjectURI(targetPath, metadataObjectPath)
	if err != nil {
		return nil, nil, nil, merr.Wrap(err, "failed to build snapshot metadata URI")
	}
	sourceRoot, err := snapshotExportSourceRoot(snapshot, sourceIO.root)
	if err != nil {
		return nil, nil, nil, err
	}
	refs, resolvedBuildIDs, retiredBuildIDs, err := listSnapshotExportFiles(ctx, snapshot, sourceRoot, targetRoot, sourceIO.bucket, permits, readManifest, readManifestWithStats)
	if err != nil {
		return nil, nil, nil, err
	}
	inlineSegments := format.InlineV3Segments(snapshot.StorageManifests)
	if len(snapshot.ManifestPaths)+len(inlineSegments) != len(snapshot.Segments) {
		return nil, nil, nil, merr.WrapErrDataIntegrityMsg("snapshot manifest count does not match segment count")
	}
	sourceIdentity, completeSourceURI, err := format.ParseSnapshotURIIdentity(snapshot.MetadataPath)
	if err != nil {
		return nil, nil, nil, err
	}
	sameBucket := strings.TrimSpace(sourceIO.bucket) == strings.TrimSpace(targetIO.bucket)
	items := make([]FileCopy, 0, len(refs)+len(snapshot.Segments))
	for _, ref := range refs {
		if ref.Type != SnapshotFileTypeStorageV3ManifestRoot {
			items = append(items, FileCopy{
				SourcePath: ref.NormalizedPath,
				IsVoe:      ref.IsVoe,
				IsMetadata: ref.Type == SnapshotFileTypeStorageV2Manifest || ref.Type == SnapshotFileTypeStorageV3ManifestFile,
			})
		}
	}
	if sameBucket {
		if err := rejectExportObjectOverlap(snapshot, refs, sourceRoot, targetRoot, metadataObjectPath); err != nil {
			return nil, nil, nil, err
		}
	}
	manifestDir, _ := format.GetSnapshotPaths(targetRoot, snapshot.SnapshotInfo.GetCollectionId(), snapshot.SnapshotInfo.GetId())
	avroIdx := 0
	for _, segment := range snapshot.Segments {
		dst := format.GetSegmentManifestPath(manifestDir, segment.GetSegmentId())
		if inlineSegments[segment.GetSegmentId()] != nil {
			items = append(items, FileCopy{DestinationPath: dst, IsMetadata: true})
			continue
		}
		if avroIdx >= len(snapshot.ManifestPaths) {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("snapshot manifest count does not match segment count")
		}
		src := snapshot.ManifestPaths[avroIdx]
		avroIdx++
		if completeSourceURI {
			if err := format.ValidateSnapshotURIIdentity(sourceIdentity, src); err != nil {
				return nil, nil, nil, err
			}
		}
		if err := format.ValidateSnapshotObjectPathForBucket("snapshot manifest", src, sourceIO.bucket); err != nil {
			return nil, nil, nil, err
		}
		items = append(items, FileCopy{SourcePath: format.NormalizeSnapshotObjectPath(src), DestinationPath: dst, IsMetadata: true})
	}
	// Include the Avro manifests as well as data/index files in the shared
	// destination check. A conflicting plan must fail before any provider write.
	items, err = PlanFileCopies(items, func(file FileCopy) (FileCopy, error) {
		// Generated Avro destinations were assigned from the segment identity.
		if file.DestinationPath == "" {
			file.DestinationPath = format.ExportedSnapshotPath(sourceRoot, file.SourcePath, targetRoot)
		}
		return file, nil
	})
	if err != nil {
		return nil, nil, nil, err
	}
	return items, resolvedBuildIDs, retiredBuildIDs, nil
}

// copySnapshotExportSegment consumes one visitor segment and its validated plan.
// Progress reports deltas; the caller owns synchronization and overflow checks.
func copySnapshotExportSegment(
	ctx context.Context,
	sourceBucket string,
	items []FileCopy,
	snapshot *snapshotData,
	sourceRoot string,
	targetRoot string,
	targetIO *objectStoreIO,
	permits chan struct{},
	progress func(int64, int64, int64),
) error {
	if len(snapshot.Segments) != 1 || snapshot.Segments[0] == nil {
		return merr.WrapErrServiceInternalMsg("export copy requires one segment")
	}
	// The planner includes the generated Avro destination in conflict checks.
	// Copy physical files first, then write that Avro from the decoded segment
	// with retired JSON flat index entries excluded.
	filtered, _ := withoutJSONFlatIndexFiles(snapshot)
	segment := filtered.Segments[0]
	manifestDir, _ := format.GetSnapshotPaths(targetRoot, snapshot.SnapshotInfo.GetCollectionId(), snapshot.SnapshotInfo.GetId())
	manifest := FileCopy{DestinationPath: format.GetSegmentManifestPath(manifestDir, segment.GetSegmentId())}
	files := slices.DeleteFunc(items, func(file FileCopy) bool {
		return file.DestinationPath == manifest.DestinationPath
	})
	// Only required files and the final Avro are guaranteed. Grow the
	// estimate if confirmed copies exceed that lower bound.
	var pending int64
	if progress != nil {
		for _, file := range files {
			if !file.IsVoe {
				pending++
			}
		}
		progress(0, 0, pending+1)
	}
	completed := func(size int64) {
		if progress == nil {
			return
		}
		if pending > 0 {
			pending--
			progress(1, size, 0)
		} else {
			progress(1, size, 1)
		}
	}
	if err := CopyObjectFiles(ctx, files, sourceBucket, targetIO.bucket, targetIO.store, permits, completed); err != nil {
		return err
	}
	// Encode under the same task permit; do not reread source Avro or mutate it.
	// Legacy pre-Stats V3 snapshots are exported with Stats unset rather than
	// guessing from potentially stale protobuf Binlogs; restore recomputes exact
	// statistics directly from the copied manifest data.
	if err := CopyFiles(ctx, []FileCopy{manifest}, permits, func(writeCtx context.Context, file FileCopy) error {
		data, err := marshalSnapshotExportManifest(segment, sourceRoot, targetRoot)
		if err != nil {
			return err
		}
		if err := targetIO.Write(writeCtx, file.DestinationPath, data); err != nil {
			return merr.Wrap(err, "failed to write exported snapshot manifest")
		}
		if progress != nil {
			progress(1, 0, 0) // Avro counts as a file but not as data/index bytes.
		}
		return nil
	}); err != nil {
		return err
	}
	return ctx.Err()
}

func snapshotExportManifestSegmentID(manifest string) (int64, error) {
	name := path.Base(format.NormalizeSnapshotObjectPath(manifest))
	id, err := strconv.ParseInt(strings.TrimSuffix(name, ".avro"), 10, 64)
	if err != nil || id <= 0 || name != strconv.FormatInt(id, 10)+".avro" {
		return 0, merr.WrapErrDataIntegrityMsg("snapshot manifest has no canonical segment identity: %s", manifest)
	}
	return id, nil
}

func buildSnapshotExportMetadataPlan(snapshot *snapshotData, sourceRoot, target, targetBucket string) (*snapshotExportPlan, error) {
	targetRoot := strings.TrimSuffix(format.NormalizeSnapshotObjectPath(target), "/")
	manifestDir, metadata := format.GetSnapshotPaths(targetRoot, snapshot.SnapshotInfo.GetCollectionId(), snapshot.SnapshotInfo.GetId())
	uri, err := format.SnapshotTargetObjectURI(target, metadata)
	if err != nil {
		return nil, err
	}
	sourceRoot, err = snapshotExportSourceRoot(snapshot, sourceRoot)
	if err != nil {
		return nil, err
	}
	plan := &snapshotExportPlan{TargetRoot: targetRoot, MetadataURI: uri}
	segments := make([]*datapb.SegmentDescription, 0, len(snapshot.ManifestPaths))
	for _, manifest := range snapshot.ManifestPaths {
		id, err := snapshotExportManifestSegmentID(manifest)
		if err != nil {
			return nil, err
		}
		segments = append(segments, &datapb.SegmentDescription{SegmentId: id})
		plan.ManifestPaths = append(plan.ManifestPaths, format.GetSegmentManifestPath(manifestDir, id))
	}
	segments, err = format.ApplyStorageManifestEntries(snapshot.StorageManifests, snapshot.Collection.GetVirtualChannelNames(), segments)
	if err != nil {
		return nil, err
	}
	if err := format.ValidateSnapshotSegmentIDs(snapshot.SegmentIDs, segments); err != nil {
		return nil, err
	}
	storageType := "local"
	if strings.TrimSpace(targetBucket) != "" {
		storageType = "remote"
	}
	for _, entry := range snapshot.StorageManifests {
		manifest := entry.GetManifest()
		if strings.HasPrefix(strings.TrimSpace(manifest), "{") {
			revision, err := storagev2.ParseManifestPath(manifest)
			if err != nil {
				return nil, merr.WrapErrDataIntegrity(err, "invalid storage manifest descriptor")
			}
			manifest = storagev2.CommittedManifestPath(format.ExportedSnapshotPath(sourceRoot, format.NormalizeSnapshotObjectPath(revision.BasePath), targetRoot), revision.ManifestVersion, revision.Size, storageType)
		} else {
			manifest = format.ExportedSnapshotPath(sourceRoot, format.NormalizeSnapshotObjectPath(manifest), targetRoot)
		}
		rewritten := proto.Clone(entry).(*datapb.StorageV2SegmentManifest)
		rewritten.Manifest = manifest
		if entry.GetSegmentMeta() != nil {
			plan.ManifestPaths = append(plan.ManifestPaths, format.GetSegmentManifestPath(manifestDir, entry.GetSegmentId()))
			rewritten.SegmentMeta = nil
		}
		plan.StorageManifests = append(plan.StorageManifests, rewritten)
	}
	return plan, nil
}

// prepareSnapshotExportMetadata validates and stages the final metadata.
func prepareSnapshotExportMetadata(
	ctx context.Context,
	targetIO *objectStoreIO,
	snapshot *snapshotData,
	plan *snapshotExportPlan,
) error {
	if plan == nil || snapshot == nil || snapshot.SnapshotInfo == nil || snapshot.Collection == nil {
		return merr.WrapErrServiceInternalMsg("snapshot export plan and metadata are required")
	}
	info := proto.Clone(snapshot.SnapshotInfo).(*datapb.SnapshotInfo)
	info.PinIds, info.PinExpireAtMs = nil, nil
	info.S3Location = plan.MetadataURI
	metadata := &datapb.SnapshotMetadata{
		FormatVersion:         format.SnapshotFormatVersion,
		SnapshotInfo:          info,
		Collection:            snapshot.Collection,
		Indexes:               snapshot.Indexes,
		ManifestList:          plan.ManifestPaths,
		Storagev2ManifestList: plan.StorageManifests,
		SegmentIds:            snapshot.SegmentIDs,
		BuildIds:              snapshot.BuildIDs,
		Layout:                datapb.SnapshotLayout_SnapshotLayoutSelfContained,
	}
	return newSnapshotWriter(targetIO).prepareMetadataWithStaging(ctx, metadata, plan.MetadataURI, format.GetSnapshotStagingMetadataPath(plan.TargetRoot))
}

func rejectExportObjectOverlap(
	snapshot *snapshotData,
	refs []SnapshotFileRef,
	sourceRoot string,
	targetRoot string,
	metadataURI string,
) error {
	sourceObjects := make(map[string]struct{}, len(refs)+len(snapshot.ManifestPaths)+1)
	addSource := func(objectPath string) {
		if normalized := format.NormalizeSnapshotObjectPath(objectPath); normalized != "" {
			sourceObjects[normalized] = struct{}{}
		}
	}
	addSource(snapshot.MetadataPath)
	if snapshot.MetadataPath == "" {
		addSource(snapshot.SnapshotInfo.GetS3Location())
	}
	for _, manifestPath := range snapshot.ManifestPaths {
		addSource(manifestPath)
	}
	for _, ref := range refs {
		if ref.Type != SnapshotFileTypeStorageV3ManifestRoot {
			addSource(ref.NormalizedPath)
		}
	}

	checkTarget := func(objectPath string) error {
		normalized := format.NormalizeSnapshotObjectPath(objectPath)
		if normalized == "" {
			return nil
		}
		if _, ok := sourceObjects[normalized]; ok {
			return merr.WrapErrParameterInvalidMsg(
				"export target object %q overlaps source snapshot object",
				normalized,
			)
		}
		return nil
	}
	if err := checkTarget(metadataURI); err != nil {
		return err
	}
	manifestDir, _ := format.GetSnapshotPaths(
		targetRoot,
		snapshot.SnapshotInfo.GetCollectionId(),
		snapshot.SnapshotInfo.GetId(),
	)
	for _, segment := range snapshot.Segments {
		if err := checkTarget(format.GetSegmentManifestPath(manifestDir, segment.GetSegmentId())); err != nil {
			return err
		}
	}
	for _, ref := range refs {
		if err := checkTarget(format.ExportedSnapshotPath(sourceRoot, ref.NormalizedPath, targetRoot)); err != nil {
			return err
		}
	}
	return nil
}

// File planning, Avro rewriting and coordinator finalization use the same root.
// Loaded self-contained paths are already rebased to the current bundle.
func snapshotExportSourceRoot(snapshot *snapshotData, sourceRoot string) (string, error) {
	if snapshot.Layout == datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		bundleRoot, found := format.DeriveSnapshotRootPath(snapshot.MetadataPath)
		if !found {
			return "", merr.WrapErrDataIntegrityMsg("self-contained export source has no bundle root")
		}
		return path.Join(bundleRoot, format.ExportedSnapshotFilesPath), nil
	}
	return sourceRoot, nil
}

// marshalSnapshotExportManifest materializes target paths in the upstream V6 OCF
// schema. Clone only active segments so source records and cached snapshots stay
// unchanged; native manifests retain their relative references and copied bytes.
func marshalSnapshotExportManifest(source *datapb.SegmentDescription, sourceRoot, targetRoot string) ([]byte, error) {
	segment := proto.Clone(source).(*datapb.SegmentDescription)
	if segment.Stats != nil {
		segment.Stats.FieldLogicalSizes = nil //nolint:staticcheck // omit deprecated field on export
		if !format.HasNonEmptySegmentStats(segment.Stats) {
			segment.Stats = nil
		}
	}
	includeManifestOwned := segment.GetStorageVersion() < storageV3
	if !includeManifestOwned {
		segment.Binlogs = nil // V3 insert paths are legacy placeholders, not files.
		// The V5 flag cannot represent an unknown pre-V5 index section.
		// Older Restore must inspect and retract inherited native indexes,
		// rather than interpret the missing source flag as proven empty.
		if segment.ManifestHasIndex == nil {
			segment.ManifestHasIndex = proto.Bool(true)
		}
	}
	if err := format.RewriteSegmentFilePaths(segment, includeManifestOwned, includeManifestOwned, func(src, _ string) (string, error) {
		if src == "" {
			return "", nil
		}
		normalized, err := format.NormalizeSnapshotPathReference(src)
		if err != nil {
			return "", err
		}
		return format.ExportedSnapshotPath(sourceRoot, normalized, targetRoot), nil
	}); err != nil {
		return nil, err
	}
	if !includeManifestOwned {
		// StorageV3 JSON key stats store manifest-relative filenames and stay
		// as-is, whereas V3 text index stats typically store full object paths
		// under the source root (<base>/_stats/text_index.<fieldID>/...).
		// Rewrite source-rooted paths to the exported bundle root while leaving
		// manifest-relative paths untouched.
		normalizedSourceRoot := strings.TrimRight(format.NormalizeSnapshotObjectPath(sourceRoot), "/")
		if err := format.RewriteTextIndexPaths(segment, func(src, _ string) (string, error) {
			if src == "" {
				return "", nil
			}
			normalized, err := format.NormalizeSnapshotPathReference(src)
			if err != nil {
				return "", err
			}
			isSourceRooted := (normalizedSourceRoot != "" && strings.HasPrefix(normalized, normalizedSourceRoot+"/")) ||
				(normalizedSourceRoot == "" && strings.Contains(normalized, "/_stats/text_index."))
			if !isSourceRooted {
				return src, nil
			}
			return format.ExportedSnapshotPath(sourceRoot, normalized, targetRoot), nil
		}); err != nil {
			return nil, err
		}
	}
	data, err := format.MarshalSegmentManifest(segment)
	if err != nil {
		return nil, merr.Wrap(err, "failed to encode exported snapshot manifest")
	}
	return data, nil
}
