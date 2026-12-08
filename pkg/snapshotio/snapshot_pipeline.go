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
// PlanFileCopies, and ExecuteFileCopies. Functions taking internal DataCoord/DataNode
// RPC types (such as ExecuteSnapshotExport and FinalizeSnapshotExport) exist for
// Milvus server adapters and are not part of the minimal backup API.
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
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type (
	Options      struct{ Concurrency int }
	segmentRange struct{ Start, End int64 }
	CopyRequest  struct {
		SourceMetadataURI string
		TargetRoot        string
	}
)

type rangeResult struct {
	SourceMetadataURI                    string
	SnapshotID, CollectionID             int64
	TargetRoot                           string
	Range                                segmentRange
	CopiedFiles, CopiedBytes, TotalFiles int64
	ResolvedBuildIDs                     []int64
	RetiredBuildIDs                      []int64
}

// publication describes the staged metadata and final destination.
type publication struct {
	StagingMetadataURI     string
	MetadataURI            string
	TotalFiles, TotalBytes int64
}
type CopyResult struct {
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
	bucket, _, _, err := ParseForeignURI(req.SourceMetadataURI)
	if err != nil {
		return nil, err
	}
	if bucket == "" && !filepath.IsAbs(req.SourceMetadataURI) {
		return nil, merr.WrapErrParameterInvalidMsg("snapshot metadata URI must be an absolute path or remote URI")
	}
	root, ok := DeriveSnapshotRootPath(req.SourceMetadataURI)
	if !ok {
		return nil, merr.WrapErrParameterInvalidMsg("snapshot metadata URI requires a snapshot root")
	}
	resolved, err := resolveSnapshotTarget(target, req.TargetRoot)
	if err != nil {
		return nil, err
	}
	if (bucket == "") != (resolved.ForeignBucket == "") {
		return nil, merr.WrapErrParameterInvalidMsg("snapshot source and target must both use remote URIs or both use local paths")
	}
	sourceCM := &chunkManagerAdapter{reader: source, bucket: bucket, root: root}
	snapshot, err := NewSnapshotReader(sourceCM).ReadSnapshot(ctx, req.SourceMetadataURI, false)
	if err != nil {
		return nil, err
	}
	if err := ValidateSnapshotMetadataLocation(req.SourceMetadataURI, snapshot.SnapshotInfo); err != nil {
		return nil, err
	}
	if typeutil.IsExternalCollection(snapshot.Collection.GetSchema()) {
		return nil, merr.WrapErrParameterInvalidMsg("exporting external collections is not supported")
	}
	var ranges []rangeResult
	if count := int64(len(snapshot.ManifestPaths)); count > 0 {
		result, err := copyRange(ctx, copyRangeRequest{
			snapshot:   snapshot,
			sourceCM:   sourceCM,
			resolved:   resolved,
			targetRoot: req.TargetRoot,
			segRange:   segmentRange{End: count},
			permits:    make(chan struct{}, options.Concurrency),
			readManifest: func(ctx context.Context, descriptor string) (*format.NativeManifestFiles, error) {
				return readManifestBytes(ctx, sourceCM, bucket, descriptor)
			},
		})
		if err != nil {
			return nil, err
		}
		ranges = append(ranges, *result)
	}
	prepared, err := prepareRanges(ctx, snapshot, sourceCM.RootPath(), bucket, req.TargetRoot, resolved, ranges)
	if err != nil {
		return nil, err
	}
	return publishSnapshot(ctx, resolved, *prepared)
}

func resolveSnapshotTarget(target objectstore.ObjectStore, targetRoot string) (*ResolvedForeignStorage, error) {
	if target == nil {
		return nil, merr.WrapErrParameterMissingMsg("target store is required")
	}
	bucket, key, _, err := ParseForeignURI(targetRoot)
	if err != nil {
		return nil, err
	}
	if strings.TrimSuffix(key, "/") == "" {
		return nil, merr.WrapErrParameterInvalidMsg("target root requires a non-empty path prefix")
	}
	if _, err := snapshotTargetObjectURI(targetRoot, GetSnapshotStagingMetadataPath(key)); err != nil {
		return nil, err
	}
	cm := &chunkManagerAdapter{reader: target, store: target, bucket: bucket, root: key}
	return &ResolvedForeignStorage{ForeignBucket: bucket, ForeignCM: cm, TargetStore: target}, nil
}

func publishSnapshot(ctx context.Context, resolved *ResolvedForeignStorage, p publication) (*CopyResult, error) {
	if p.TotalFiles < 0 || p.TotalBytes < 0 {
		return nil, merr.WrapErrDataIntegrityMsg("negative publication statistics")
	}
	if err := ValidateSnapshotObjectPathForBucket(resolved.ForeignCM, "staging metadata", p.StagingMetadataURI, resolved.ForeignBucket); err != nil {
		return nil, err
	}
	stagingKey := NormalizeSnapshotObjectPath(p.StagingMetadataURI)
	staging, err := snapshotTargetObjectURI(p.StagingMetadataURI, stagingKey)
	if err != nil {
		return nil, err
	}
	expected, err := snapshotTargetObjectURI(p.MetadataURI, stagingKey)
	if err != nil {
		return nil, err
	}
	if staging != expected {
		return nil, merr.WrapErrParameterInvalidMsg("publication URIs must use the same storage location")
	}
	_, err = NewSnapshotWriter(resolved.ForeignCM).CommitStagedMetadata(ctx, p.StagingMetadataURI, p.MetadataURI, p.MetadataURI)
	if err != nil {
		return nil, err
	}
	return &CopyResult{MetadataURI: p.MetadataURI, TotalFiles: p.TotalFiles, TotalBytes: p.TotalBytes}, nil
}

type chunkManagerAdapter struct {
	reader       objectstore.ObjectReader
	store        objectstore.ObjectStore
	bucket, root string
}

func (s *chunkManagerAdapter) RootPath() string   { return s.root }
func (s *chunkManagerAdapter) BucketName() string { return s.bucket }
func (s *chunkManagerAdapter) Read(ctx context.Context, key string) ([]byte, error) {
	data, err := s.reader.Read(ctx, objectstore.Object{Bucket: s.bucket, Key: key})
	return data, objectstorage.ToMilvusIoError(key, err)
}

func (s *chunkManagerAdapter) Write(ctx context.Context, key string, data []byte) error {
	if s.store == nil {
		return merr.Wrap(merr.ErrServiceUnimplemented, "source store is read-only")
	}
	return objectstorage.ToMilvusIoError(key, s.store.Write(ctx, objectstore.Object{Bucket: s.bucket, Key: key}, data))
}

func (s *chunkManagerAdapter) Remove(context.Context, string) error {
	return merr.Wrap(merr.ErrServiceUnimplemented, "caller owns snapshot cleanup")
}

func (s *chunkManagerAdapter) MultiRemove(context.Context, []string) error {
	return merr.Wrap(merr.ErrServiceUnimplemented, "caller owns snapshot cleanup")
}

type copyRangeRequest struct {
	snapshot     *SnapshotData
	sourceCM     ChunkManager
	sourceConfig *indexpb.StorageConfig
	resolved     *ResolvedForeignStorage
	targetRoot   string
	segRange     segmentRange
	permits      chan struct{}
	readManifest ManifestReader
	progress     func(int64, int64, int64)
}

func copyRange(ctx context.Context, req copyRangeRequest) (*rangeResult, error) {
	snapshot := req.snapshot
	r := req.segRange
	if r.Start < 0 || r.End <= r.Start || r.End > int64(len(snapshot.ManifestPaths)) {
		return nil, merr.WrapErrDataIntegrityMsg("invalid snapshot manifest range")
	}
	if typeutil.IsExternalCollection(snapshot.Collection.GetSchema()) {
		return nil, merr.WrapErrParameterInvalidMsg("exporting external collections is not supported")
	}
	readManifest := req.readManifest
	if readManifest == nil {
		readManifest = nativeManifestReader(req.sourceConfig)
	}
	data := *snapshot
	data.ManifestPaths = snapshot.ManifestPaths[r.Start:r.End]
	result := &rangeResult{
		SourceMetadataURI: snapshot.MetadataPath,
		SnapshotID:        snapshot.SnapshotInfo.GetId(),
		CollectionID:      snapshot.SnapshotInfo.GetCollectionId(),
		TargetRoot:        req.targetRoot,
		Range:             r,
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
	reader := NewSnapshotReader(req.sourceCM, WithManifestReadPermits(req.permits))
	err := reader.visitSnapshotSegments(ctx, &data, data.oldRoot, data.newRoot, data.shouldRebase, func(ctx context.Context, one *SnapshotData) error {
		segment := one.Segments[0]
		// The visitor already binds the Avro identity; require its native entry point.
		if segment.GetStorageVersion() == StorageV3 && segment.GetNumOfRows() > 0 && segment.GetManifestPath() == "" {
			return merr.WrapErrDataIntegrityMsg("snapshot metadata is missing storage manifest for segment %d", segment.GetSegmentId())
		}
		bucket := sourceBucket(req.sourceCM, req.sourceConfig)
		items, ids, retired, err := planSnapshotExportFiles(ctx, req.sourceCM, req.resolved.ForeignCM, bucket, req.resolved.ForeignBucket, one, req.targetRoot, req.permits, readManifest)
		if err != nil {
			return err
		}
		if len(ids) > 0 || len(retired) > 0 {
			mu.Lock()
			for _, id := range ids {
				if _, dup := resolvedBuildIDs[id]; dup {
					mu.Unlock()
					return merr.WrapErrDataIntegrityMsg("duplicate build %d in pinned snapshot manifests", id)
				}
				resolvedBuildIDs[id] = struct{}{}
			}
			for _, id := range retired {
				retiredBuildIDs[id] = struct{}{}
			}
			mu.Unlock()
		}
		sourceRoot, err := snapshotExportSourceRoot(one, req.sourceCM.RootPath())
		if err != nil {
			return err
		}
		if err := copySnapshotExportSegment(ctx, bucket, items, one, sourceRoot, NormalizeSnapshotObjectPath(req.targetRoot), req.resolved, req.permits, update); err != nil {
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
	snapshot *SnapshotData,
	sourceRoot string,
	srcBucket string,
	targetRoot string,
	resolved *ResolvedForeignStorage,
	results []rangeResult,
) (*publication, error) {
	plan, err := buildSnapshotExportMetadataPlan(snapshot, sourceRoot, targetRoot)
	if err != nil {
		return nil, err
	}
	// Empty snapshots also need overlap protection; they have no range copy.
	if srcBucket == resolved.ForeignBucket && NormalizeSnapshotObjectPath(plan.MetadataURI) == NormalizeSnapshotObjectPath(snapshot.MetadataPath) {
		return nil, merr.WrapErrParameterInvalidMsg("export metadata would overwrite its source")
	}
	ranges := append([]rangeResult(nil), results...)
	sort.Slice(ranges, func(i, j int) bool { return ranges[i].Range.Start < ranges[j].Range.Start })
	var next, totalFiles, totalBytes int64
	for _, r := range ranges {
		if r.SourceMetadataURI != snapshot.MetadataPath ||
			r.SnapshotID != snapshot.SnapshotInfo.GetId() ||
			r.CollectionID != snapshot.SnapshotInfo.GetCollectionId() ||
			r.TargetRoot != targetRoot ||
			r.Range.Start != next ||
			r.Range.End <= next ||
			r.Range.End > int64(len(snapshot.ManifestPaths)) ||
			r.TotalFiles < r.Range.End-r.Range.Start ||
			r.CopiedFiles != r.TotalFiles ||
			r.CopiedBytes < 0 {
			return nil, merr.WrapErrDataIntegrityMsg("incomplete or conflicting snapshot range result")
		}
		if r.CopiedFiles > math.MaxInt64-totalFiles || r.CopiedBytes > math.MaxInt64-totalBytes {
			return nil, merr.WrapErrDataIntegrityMsg("export statistics overflow")
		}
		next = r.Range.End
		totalFiles += r.CopiedFiles
		totalBytes += r.CopiedBytes
	}
	if next != int64(len(snapshot.ManifestPaths)) {
		return nil, merr.WrapErrDataIntegrityMsg("incomplete export range coverage")
	}
	if snapshot.IndexFilesFromManifest {
		pending := typeutil.NewUniqueSet(snapshot.BuildIDs...)
		for _, r := range ranges {
			for _, id := range r.ResolvedBuildIDs {
				if !pending.Contain(id) {
					return nil, merr.WrapErrDataIntegrityMsg("duplicate or unexpected build %d in pinned snapshot manifests", id)
				}
				pending.Remove(id)
			}
		}
		for id := range pending {
			return nil, merr.WrapErrDataIntegrityMsg("snapshot build %d is missing from the pinned manifests", id)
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
	if err := prepareSnapshotExportMetadata(ctx, resolved.ForeignCM, exportSnapshot, plan); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	staging, err := snapshotTargetObjectURI(targetRoot, GetSnapshotStagingMetadataPath(plan.TargetRoot))
	if err != nil {
		return nil, err
	}
	return &publication{StagingMetadataURI: staging, MetadataURI: plan.MetadataURI, TotalFiles: totalFiles, TotalBytes: totalBytes}, nil
}

func sourceBucket(cm ChunkManager, config *indexpb.StorageConfig) string {
	if config != nil {
		return config.GetBucketName()
	}
	if source, ok := cm.(bucketChunkManager); ok {
		return source.BucketName()
	}
	return ""
}
