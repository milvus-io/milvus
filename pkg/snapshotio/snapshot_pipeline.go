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

// Package snapshotio provides reusable snapshot copy, manifest decoding, and
// segment file inventory APIs for external backup tools and Milvus servers.
//
// External callers should use CopySnapshot, DecodeManifest, EnumerateSegmentFiles,
// PlanFileCopies, and ExecuteFileCopies. Distributed coordinators and workers
// can compose CopySegmentRange and PrepareSegmentRanges over objectstore interfaces.
package snapshotio

import (
	"context"
	"math"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	objectstore "github.com/milvus-io/milvus/pkg/v3/objectstorage/store"
	"github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Options configures a standalone CopySnapshot call.
type Options struct {
	Concurrency int
}

// CopyRequest identifies a complete source metadata URI and destination root URI.
type CopyRequest struct {
	SourceMetadataURI string
	TargetRoot        string
}

// CopyResult reports the published metadata URI and copied data statistics.
type CopyResult struct {
	MetadataURI            string
	TotalFiles, TotalBytes int64
}

// RangeCopyRequest configures a single segment-range copy over explicit object
// storage boundaries without server RPC or ChunkManager coupling.
type RangeCopyRequest struct {
	Source                objectstore.ObjectReader
	Target                objectstore.ObjectStore
	SourceBucket          string
	SourceRoot            string
	SourceMetadataPath    string
	ExpectedSnapshotID    int64
	ExpectedCollectionID  int64
	TargetBucket          string
	TargetRoot            string
	SegmentStart          int64
	SegmentEnd            int64
	Permits               chan struct{}
	ReadManifest          ManifestReader
	ReadManifestWithStats ManifestReader
	Progress              func(copiedFiles, copiedBytes, totalFiles int64)
}

// RangeCopyResult summarizes one completed segment-range copy for later
// finalization by PrepareSegmentRanges.
type RangeCopyResult struct {
	SourceMetadataURI                    string
	SourceBucket                         string
	SourceRoot                           string
	SnapshotID, CollectionID             int64
	TargetRoot                           string
	SegmentStart, SegmentEnd             int64
	CopiedFiles, CopiedBytes, TotalFiles int64
	ResolvedBuildIDs                     []int64
	RetiredBuildIDs                      []int64
}

// PrepareRangesRequest validates completed range results and writes staged
// self-contained snapshot metadata without publishing the final metadata object.
type PrepareRangesRequest struct {
	Source               objectstore.ObjectReader
	Target               objectstore.ObjectStore
	SourceBucket         string
	SourceRoot           string
	SourceMetadataPath   string
	ExpectedSnapshotID   int64
	ExpectedCollectionID int64
	TargetBucket         string
	TargetRoot           string
	Ranges               []RangeCopyResult
}

// PreparedExport describes staged metadata ready for atomic publication.
type PreparedExport struct {
	StagingMetadataURI     string
	MetadataURI            string
	TotalFiles, TotalBytes int64
}

// CopySnapshot copies and publishes a complete snapshot. Each call owns its
// concurrency budget; source and target must support concurrent operations.
func CopySnapshot(ctx context.Context, source objectstore.ObjectReader, target objectstore.ObjectStore, req CopyRequest, options Options) (*CopyResult, error) {
	if options.Concurrency <= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("copy concurrency must be positive")
	}
	if source == nil {
		return nil, merr.WrapErrParameterMissingMsg("source reader is required")
	}
	if err := format.ValidateCanonicalURI(req.SourceMetadataURI); err != nil {
		return nil, err
	}
	bucket, _, _, err := format.ParseObjectURI(req.SourceMetadataURI, false)
	if err != nil {
		return nil, err
	}
	if bucket == "" && !filepath.IsAbs(req.SourceMetadataURI) {
		return nil, merr.WrapErrParameterInvalidMsg("snapshot metadata URI must be an absolute path or remote URI")
	}
	root, ok := format.DeriveSnapshotRootPath(req.SourceMetadataURI)
	if !ok {
		return nil, merr.WrapErrParameterInvalidMsg("snapshot metadata URI requires a snapshot root")
	}
	targetIO, err := resolveSnapshotTarget(target, req.TargetRoot)
	if err != nil {
		return nil, err
	}
	if (bucket == "") != (targetIO.bucket == "") {
		return nil, merr.WrapErrParameterInvalidMsg("snapshot source and target must both use remote URIs or both use local paths")
	}
	sourceIO := &objectStoreIO{reader: source, bucket: bucket, root: root}
	snapshot, err := newSnapshotReader(sourceIO).readSnapshot(ctx, req.SourceMetadataURI)
	if err != nil {
		return nil, err
	}
	if err := format.ValidateSnapshotMetadataLocation(req.SourceMetadataURI, snapshot.SnapshotInfo); err != nil {
		return nil, err
	}
	if typeutil.IsExternalCollection(snapshot.Collection.GetSchema()) {
		return nil, merr.WrapErrParameterInvalidMsg("exporting external collections is not supported")
	}
	var ranges []RangeCopyResult
	if count := format.ExportSegmentCount(snapshot.ManifestPaths, snapshot.StorageManifests); count > 0 {
		result, err := copyRange(ctx, copyRangeInternalRequest{
			snapshot:   snapshot,
			sourceIO:   sourceIO,
			targetIO:   targetIO,
			targetRoot: req.TargetRoot,
			start:      0,
			end:        count,
			permits:    make(chan struct{}, options.Concurrency),
			readManifest: func(ctx context.Context, descriptor string) (*format.NativeManifestFiles, error) {
				return readManifestBytes(ctx, sourceIO, bucket, req.SourceMetadataURI, descriptor, false)
			},
			readManifestWithStats: func(ctx context.Context, descriptor string) (*format.NativeManifestFiles, error) {
				return readManifestBytes(ctx, sourceIO, bucket, req.SourceMetadataURI, descriptor, true)
			},
		})
		if err != nil {
			return nil, err
		}
		ranges = append(ranges, *result)
	}
	prepared, err := prepareRanges(ctx, snapshot, sourceIO.root, bucket, req.TargetRoot, targetIO, ranges)
	if err != nil {
		return nil, err
	}
	return publishSnapshot(ctx, targetIO, *prepared)
}

// resolveRangeEndpoints validates source and target URI/bucket alignment once at
// the public boundary before any storage I/O runs.
func resolveRangeEndpoints(
	source objectstore.ObjectReader,
	target objectstore.ObjectStore,
	sourceBucket, sourceRoot, sourceMetadataPath string,
	targetBucket, targetRoot string,
) (*objectStoreIO, *objectStoreIO, error) {
	if source == nil {
		return nil, nil, merr.WrapErrParameterMissingMsg("source reader is required")
	}
	if target == nil {
		return nil, nil, merr.WrapErrParameterMissingMsg("target store is required")
	}
	if strings.TrimSpace(sourceMetadataPath) == "" {
		return nil, nil, merr.WrapErrParameterMissingMsg("source metadata path is required")
	}
	if err := format.ValidateCanonicalURI(sourceMetadataPath); err != nil {
		return nil, nil, err
	}
	srcURIBucket, err := format.ValidateSnapshotObjectPathShape("source_metadata_path", sourceMetadataPath)
	if err != nil {
		return nil, nil, err
	}
	effectiveSourceBucket := strings.TrimSpace(sourceBucket)
	if srcURIBucket != "" {
		if effectiveSourceBucket != "" && effectiveSourceBucket != srcURIBucket {
			return nil, nil, merr.WrapErrParameterInvalidMsg("source_metadata_path bucket %q does not match configured bucket %q", srcURIBucket, effectiveSourceBucket)
		}
		effectiveSourceBucket = srcURIBucket
	}

	if strings.TrimSpace(targetRoot) == "" {
		return nil, nil, merr.WrapErrParameterMissingMsg("target_root is required")
	}
	if err := format.ValidateCanonicalURI(targetRoot); err != nil {
		return nil, nil, err
	}
	dstURIBucket, err := format.ValidateSnapshotObjectPathShape("target_root", targetRoot)
	if err != nil {
		return nil, nil, err
	}
	effectiveTargetBucket := strings.TrimSpace(targetBucket)
	if dstURIBucket != "" {
		if effectiveTargetBucket != "" && effectiveTargetBucket != dstURIBucket {
			return nil, nil, merr.WrapErrParameterInvalidMsg("target_root bucket %q does not match configured bucket %q", dstURIBucket, effectiveTargetBucket)
		}
		effectiveTargetBucket = dstURIBucket
	}
	targetKey := strings.TrimSuffix(format.NormalizeSnapshotObjectPath(targetRoot), "/")
	if targetKey == "" {
		return nil, nil, merr.WrapErrParameterInvalidMsg("target root requires a non-empty path prefix")
	}
	if _, err := format.SnapshotTargetObjectURI(targetRoot, format.GetSnapshotStagingMetadataPath(targetKey)); err != nil {
		return nil, nil, err
	}

	sourceIO := &objectStoreIO{reader: source, bucket: effectiveSourceBucket, root: sourceRoot}
	targetIO := &objectStoreIO{reader: target, store: target, bucket: effectiveTargetBucket, root: targetKey}
	return sourceIO, targetIO, nil
}

// CopySegmentRange copies one segment range [SegmentStart, SegmentEnd) for a
// distributed export worker and returns scalar completion statistics.
func CopySegmentRange(ctx context.Context, req RangeCopyRequest) (*RangeCopyResult, error) {
	if cap(req.Permits) <= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("range copy requires buffered permits")
	}
	sourceIO, targetIO, err := resolveRangeEndpoints(
		req.Source, req.Target,
		req.SourceBucket, req.SourceRoot, req.SourceMetadataPath,
		req.TargetBucket, req.TargetRoot,
	)
	if err != nil {
		return nil, err
	}
	snapshot, err := newSnapshotReader(sourceIO).readSnapshot(ctx, req.SourceMetadataPath)
	if err != nil {
		return nil, err
	}
	if req.ExpectedSnapshotID > 0 && snapshot.SnapshotInfo.GetId() != req.ExpectedSnapshotID ||
		req.ExpectedCollectionID > 0 && snapshot.SnapshotInfo.GetCollectionId() != req.ExpectedCollectionID {
		return nil, merr.WrapErrDataIntegrityMsg("snapshot export source identity changed")
	}
	readManifest := req.ReadManifest
	readManifestWithStats := req.ReadManifestWithStats
	if readManifest == nil {
		readManifest = func(ctx context.Context, descriptor string) (*format.NativeManifestFiles, error) {
			return readManifestBytes(ctx, sourceIO, sourceIO.bucket, req.SourceMetadataPath, descriptor, false)
		}
	}
	if readManifestWithStats == nil {
		readManifestWithStats = func(ctx context.Context, descriptor string) (*format.NativeManifestFiles, error) {
			return readManifestBytes(ctx, sourceIO, sourceIO.bucket, req.SourceMetadataPath, descriptor, true)
		}
	}
	return copyRange(ctx, copyRangeInternalRequest{
		snapshot:              snapshot,
		sourceIO:              sourceIO,
		targetIO:              targetIO,
		targetRoot:            req.TargetRoot,
		start:                 req.SegmentStart,
		end:                   req.SegmentEnd,
		permits:               req.Permits,
		readManifest:          readManifest,
		readManifestWithStats: readManifestWithStats,
		progress:              req.Progress,
	})
}

// PrepareSegmentRanges validates complete shard range results and writes staged
// self-contained snapshot metadata without publishing the final metadata object.
func PrepareSegmentRanges(ctx context.Context, req PrepareRangesRequest) (*PreparedExport, error) {
	sourceIO, targetIO, err := resolveRangeEndpoints(
		req.Source, req.Target,
		req.SourceBucket, req.SourceRoot, req.SourceMetadataPath,
		req.TargetBucket, req.TargetRoot,
	)
	if err != nil {
		return nil, err
	}
	snapshot, err := newSnapshotReader(sourceIO).readSnapshot(ctx, req.SourceMetadataPath)
	if err != nil {
		return nil, err
	}
	if req.ExpectedSnapshotID > 0 && snapshot.SnapshotInfo.GetId() != req.ExpectedSnapshotID ||
		req.ExpectedCollectionID > 0 && snapshot.SnapshotInfo.GetCollectionId() != req.ExpectedCollectionID {
		return nil, merr.WrapErrDataIntegrityMsg("snapshot export source identity changed")
	}
	if typeutil.IsExternalCollection(snapshot.Collection.GetSchema()) {
		return nil, merr.WrapErrParameterInvalidMsg("exporting external collections is not supported")
	}
	return prepareRanges(ctx, snapshot, sourceIO.root, sourceIO.bucket, req.TargetRoot, targetIO, req.Ranges)
}

func resolveSnapshotTarget(target objectstore.ObjectStore, targetRoot string) (*objectStoreIO, error) {
	if target == nil {
		return nil, merr.WrapErrParameterMissingMsg("target store is required")
	}
	bucket, key, _, err := format.ParseObjectURI(targetRoot, false)
	if err != nil {
		return nil, err
	}
	if strings.TrimSuffix(key, "/") == "" {
		return nil, merr.WrapErrParameterInvalidMsg("target root requires a non-empty path prefix")
	}
	if _, err := format.SnapshotTargetObjectURI(targetRoot, format.GetSnapshotStagingMetadataPath(key)); err != nil {
		return nil, err
	}
	return &objectStoreIO{reader: target, store: target, bucket: bucket, root: key}, nil
}

func publishSnapshot(ctx context.Context, targetIO *objectStoreIO, p PreparedExport) (*CopyResult, error) {
	if p.TotalFiles < 0 || p.TotalBytes < 0 {
		return nil, merr.WrapErrDataIntegrityMsg("negative publication statistics")
	}
	if err := format.ValidateSnapshotObjectPathForBucket("staging metadata", p.StagingMetadataURI, targetIO.bucket); err != nil {
		return nil, err
	}
	stagingKey := format.NormalizeSnapshotObjectPath(p.StagingMetadataURI)
	staging, err := format.SnapshotTargetObjectURI(p.StagingMetadataURI, stagingKey)
	if err != nil {
		return nil, err
	}
	expected, err := format.SnapshotTargetObjectURI(p.MetadataURI, stagingKey)
	if err != nil {
		return nil, err
	}
	if staging != expected {
		return nil, merr.WrapErrParameterInvalidMsg("publication URIs must use the same storage location")
	}
	_, err = newSnapshotWriter(targetIO).commitStagedMetadata(ctx, p.StagingMetadataURI, p.MetadataURI, p.MetadataURI)
	if err != nil {
		return nil, err
	}
	return &CopyResult{MetadataURI: p.MetadataURI, TotalFiles: p.TotalFiles, TotalBytes: p.TotalBytes}, nil
}

type objectStoreIO struct {
	reader       objectstore.ObjectReader
	store        objectstore.ObjectStore
	bucket, root string
}

func (s *objectStoreIO) Read(ctx context.Context, key string) ([]byte, error) {
	data, err := s.reader.Read(ctx, objectstore.Object{Bucket: s.bucket, Key: key})
	return data, objectstorage.ToMilvusIoError(key, err)
}

func (s *objectStoreIO) Write(ctx context.Context, key string, data []byte) error {
	if s.store == nil {
		return merr.Wrap(merr.ErrServiceUnimplemented, "source store is read-only")
	}
	return objectstorage.ToMilvusIoError(key, s.store.Write(ctx, objectstore.Object{Bucket: s.bucket, Key: key}, data))
}

type copyRangeInternalRequest struct {
	snapshot              *snapshotData
	sourceIO              *objectStoreIO
	targetIO              *objectStoreIO
	targetRoot            string
	start, end            int64
	permits               chan struct{}
	readManifest          ManifestReader
	readManifestWithStats ManifestReader
	progress              func(int64, int64, int64)
}

func copyRange(ctx context.Context, req copyRangeInternalRequest) (*RangeCopyResult, error) {
	snapshot := req.snapshot
	if req.start < 0 || req.end <= req.start || req.end > format.ExportSegmentCount(snapshot.ManifestPaths, snapshot.StorageManifests) {
		return nil, merr.WrapErrDataIntegrityMsg("invalid snapshot manifest range")
	}
	if typeutil.IsExternalCollection(snapshot.Collection.GetSchema()) {
		return nil, merr.WrapErrParameterInvalidMsg("exporting external collections is not supported")
	}
	data := *snapshot
	data.ManifestPaths, data.StorageManifests = format.SliceSnapshotExportRange(snapshot.ManifestPaths, snapshot.StorageManifests, req.start, req.end)
	result := &RangeCopyResult{
		SourceMetadataURI: snapshot.MetadataPath,
		SourceBucket:      req.sourceIO.bucket,
		SourceRoot:        req.sourceIO.root,
		SnapshotID:        snapshot.SnapshotInfo.GetId(),
		CollectionID:      snapshot.SnapshotInfo.GetCollectionId(),
		TargetRoot:        req.targetRoot,
		SegmentStart:      req.start,
		SegmentEnd:        req.end,
	}
	var mu sync.Mutex
	var statsErr error
	var resolvedBuildIDs map[int64]struct{}
	retiredBuildIDs := make(map[int64]struct{})
	if snapshot.IndexFilesFromManifest {
		resolvedBuildIDs = make(map[int64]struct{})
	}
	update := func(dc, db, dt int64) {
		mu.Lock()
		defer mu.Unlock()
		if db < 0 || dc < 0 || dt < 0 ||
			db > math.MaxInt64-result.CopiedBytes ||
			dc > math.MaxInt64-result.CopiedFiles ||
			dt > math.MaxInt64-result.TotalFiles {
			statsErr = merr.WrapErrDataIntegrityMsg("export statistics overflow")
			return
		}
		result.CopiedFiles += dc
		result.CopiedBytes += db
		result.TotalFiles += dt
		if req.progress != nil {
			req.progress(result.CopiedFiles, result.CopiedBytes, result.TotalFiles)
		}
	}
	reader := newSnapshotReader(req.sourceIO, req.permits)
	err := reader.visitSnapshotSegments(ctx, &data, data.oldRoot, data.newRoot, data.shouldRebase, func(ctx context.Context, one *snapshotData) error {
		segment := one.Segments[0]
		// The visitor already binds the Avro identity; require its native entry point.
		if segment.GetStorageVersion() == storageV3 && segment.GetNumOfRows() > 0 && segment.GetManifestPath() == "" {
			return merr.WrapErrDataIntegrityMsg("snapshot metadata is missing storage manifest for segment %d", segment.GetSegmentId())
		}
		items, ids, retired, err := planSnapshotExportFiles(ctx, req.sourceIO, req.targetIO, one, req.targetRoot, req.permits, req.readManifest, req.readManifestWithStats)
		if err != nil {
			return err
		}
		if len(ids) > 0 || len(retired) > 0 {
			mu.Lock()
			// Segments may share a build ID: older compactions gave the text
			// indexes of all their outputs the plan ID.
			for _, id := range ids {
				resolvedBuildIDs[id] = struct{}{}
			}
			for _, id := range retired {
				retiredBuildIDs[id] = struct{}{}
			}
			mu.Unlock()
		}
		sourceRoot, err := snapshotExportSourceRoot(one, req.sourceIO.root)
		if err != nil {
			return err
		}
		if err := copySnapshotExportSegment(ctx, req.sourceIO.bucket, items, one, sourceRoot, format.NormalizeSnapshotObjectPath(req.targetRoot), req.targetIO, req.permits, update); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if statsErr != nil {
		return nil, statsErr
	}
	if len(resolvedBuildIDs) > 0 {
		result.ResolvedBuildIDs = make([]int64, 0, len(resolvedBuildIDs))
		for id := range resolvedBuildIDs {
			result.ResolvedBuildIDs = append(result.ResolvedBuildIDs, id)
		}
		slices.Sort(result.ResolvedBuildIDs)
	}
	if len(retiredBuildIDs) > 0 {
		result.RetiredBuildIDs = make([]int64, 0, len(retiredBuildIDs))
		for id := range retiredBuildIDs {
			result.RetiredBuildIDs = append(result.RetiredBuildIDs, id)
		}
		slices.Sort(result.RetiredBuildIDs)
	}
	return result, nil
}

func prepareRanges(
	ctx context.Context,
	snapshot *snapshotData,
	sourceRoot string,
	srcBucket string,
	targetRoot string,
	targetIO *objectStoreIO,
	results []RangeCopyResult,
) (*PreparedExport, error) {
	plan, err := buildSnapshotExportMetadataPlan(snapshot, sourceRoot, targetRoot, targetIO.bucket)
	if err != nil {
		return nil, err
	}
	// Empty snapshots also need overlap protection; they have no range copy.
	if srcBucket == targetIO.bucket && format.NormalizeSnapshotObjectPath(plan.MetadataURI) == format.NormalizeSnapshotObjectPath(snapshot.MetadataPath) {
		return nil, merr.WrapErrParameterInvalidMsg("export metadata would overwrite its source")
	}
	segmentCount := format.ExportSegmentCount(snapshot.ManifestPaths, snapshot.StorageManifests)
	ranges := append([]RangeCopyResult(nil), results...)
	sort.Slice(ranges, func(i, j int) bool { return ranges[i].SegmentStart < ranges[j].SegmentStart })
	var next, totalFiles, totalBytes int64
	for _, r := range ranges {
		if r.SourceMetadataURI != snapshot.MetadataPath ||
			(r.SourceBucket != "" && r.SourceBucket != srcBucket) ||
			(r.SourceRoot != "" && r.SourceRoot != sourceRoot) ||
			r.SnapshotID != snapshot.SnapshotInfo.GetId() ||
			r.CollectionID != snapshot.SnapshotInfo.GetCollectionId() ||
			r.TargetRoot != targetRoot ||
			r.SegmentStart != next ||
			r.SegmentEnd <= next ||
			r.SegmentEnd > segmentCount ||
			r.TotalFiles < r.SegmentEnd-r.SegmentStart ||
			r.CopiedFiles != r.TotalFiles ||
			r.CopiedBytes < 0 {
			return nil, merr.WrapErrDataIntegrityMsg("incomplete or conflicting snapshot range result")
		}
		if r.CopiedFiles > math.MaxInt64-totalFiles || r.CopiedBytes > math.MaxInt64-totalBytes {
			return nil, merr.WrapErrDataIntegrityMsg("export statistics overflow")
		}
		next = r.SegmentEnd
		totalFiles += r.CopiedFiles
		totalBytes += r.CopiedBytes
	}
	if next != segmentCount {
		return nil, merr.WrapErrDataIntegrityMsg("incomplete export range coverage")
	}
	if snapshot.IndexFilesFromManifest {
		expected := typeutil.NewUniqueSet(snapshot.BuildIDs...)
		resolved := typeutil.NewUniqueSet()
		for _, r := range ranges {
			for _, id := range r.ResolvedBuildIDs {
				if !expected.Contain(id) {
					return nil, merr.WrapErrDataIntegrityMsg("unexpected build %d in pinned snapshot manifests", id)
				}
				resolved.Insert(id) // Ranges may share a build ID, as segments do.
			}
		}
		for id := range expected {
			if !resolved.Contain(id) {
				return nil, merr.WrapErrDataIntegrityMsg("snapshot build %d is missing from the pinned manifests", id)
			}
		}
	}
	retiredBuilds := typeutil.NewUniqueSet()
	for _, r := range ranges {
		for _, id := range r.RetiredBuildIDs {
			retiredBuilds.Insert(id)
		}
	}
	exportSnapshot := snapshot
	if len(retiredBuilds) > 0 {
		copied := *snapshot
		copied.BuildIDs = make([]int64, 0, len(snapshot.BuildIDs))
		for _, id := range snapshot.BuildIDs {
			if !retiredBuilds.Contain(id) {
				copied.BuildIDs = append(copied.BuildIDs, id)
			}
		}
		exportSnapshot = &copied
	}
	if err := prepareSnapshotExportMetadata(ctx, targetIO, exportSnapshot, plan); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	staging, err := format.SnapshotTargetObjectURI(targetRoot, format.GetSnapshotStagingMetadataPath(plan.TargetRoot))
	if err != nil {
		return nil, err
	}
	return &PreparedExport{StagingMetadataURI: staging, MetadataURI: plan.MetadataURI, TotalFiles: totalFiles, TotalBytes: totalBytes}, nil
}
