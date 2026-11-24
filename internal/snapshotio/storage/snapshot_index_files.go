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
	"context"
	"slices"

	"golang.org/x/sync/errgroup"

	milvusstorage "github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ManifestIndexReader reads a pinned manifest using the caller's I/O admission.
type ManifestIndexReader func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error)

// ResolveSnapshotIndexFiles fills the missing file records of a snapshot read from
// storage. The explicit records and the pinned BuildIDs together define the
// inventory. The caller owns the snapshot and supplies the source storage config.
func ResolveSnapshotIndexFiles(ctx context.Context, snapshot *SnapshotData, config *indexpb.StorageConfig, read ManifestIndexReader) error {
	_, err := resolveSnapshotIndexFiles(ctx, snapshot, config, read, true)
	return err
}

// ResolveSnapshotShardIndexFiles resolves deferred manifest index files for a
// subset of segments (such as one distributed export shard) against the
// snapshot's global BuildID inventory. Unlike ResolveSnapshotIndexFiles, it
// does not require this slice alone to account for every global BuildID;
// instead it returns the BuildIDs accounted for by these segments (both
// explicit Avro records and manifest-resolved entries) so finalization can
// verify global completeness across all shards.
func ResolveSnapshotShardIndexFiles(ctx context.Context, snapshot *SnapshotData, config *indexpb.StorageConfig, read ManifestIndexReader) ([]int64, error) {
	return resolveSnapshotIndexFiles(ctx, snapshot, config, read, false)
}

func resolveSnapshotIndexFiles(ctx context.Context, snapshot *SnapshotData, config *indexpb.StorageConfig, read ManifestIndexReader, requireComplete bool) ([]int64, error) {
	if snapshot == nil || !snapshot.IndexFilesFromManifest {
		return nil, nil
	}
	if config == nil {
		config = packed.CreateStorageConfig()
	}

	pending := typeutil.NewUniqueSet(snapshot.BuildIDs...)
	accounted := typeutil.NewUniqueSet()
	for _, segment := range snapshot.Segments {
		for _, index := range segment.GetIndexFiles() {
			if pending.Contain(index.GetBuildID()) {
				pending.Remove(index.GetBuildID())
				accounted.Insert(index.GetBuildID())
			}
		}
		for _, index := range segment.GetTextIndexFiles() {
			if pending.Contain(index.GetBuildID()) {
				pending.Remove(index.GetBuildID())
				accounted.Insert(index.GetBuildID())
			}
		}
		for _, index := range segment.GetJsonKeyIndexFiles() {
			if pending.Contain(index.GetBuildID()) {
				pending.Remove(index.GetBuildID())
				accounted.Insert(index.GetBuildID())
			}
		}
	}
	if len(pending) == 0 {
		ids := accounted.Collect()
		slices.Sort(ids)
		return ids, nil
	}

	type source struct {
		segment *datapb.SegmentDescription
		path    string
		files   []*indexpb.IndexFilePathInfo
	}
	var sources []source
	var refs []SnapshotFileRef
	checkSourceRoot := hasURITransportScheme(snapshot.MetadataPath)
	for _, segment := range snapshot.Segments {
		if !segment.GetManifestHasIndex() || segment.GetStorageVersion() != milvusstorage.StorageV3 {
			continue
		}
		revision, err := packed.ParseManifestPath(segment.GetManifestPath())
		if err != nil || revision.ManifestVersion <= packed.ManifestEarliest || revision.BasePath == "" {
			return nil, merr.WrapErrDataIntegrityMsg("snapshot segment %d has no valid pinned manifest revision", segment.GetSegmentId())
		}
		base, err := normalizeSnapshotPathReference(revision.BasePath)
		if err != nil {
			return nil, merr.Wrapf(err, "resolve manifest path for snapshot segment %d", segment.GetSegmentId())
		}
		if checkSourceRoot {
			refs = append(refs, SnapshotFileRef{Path: revision.BasePath, NormalizedPath: base})
		}
		sources = append(sources, source{
			segment: segment,
			path:    packed.CommittedManifestPath(base, revision.ManifestVersion, revision.Size, config.GetStorageType()),
		})
	}
	if checkSourceRoot {
		if err := ValidateExternalSnapshotPaths(snapshot.MetadataPath, snapshot, refs); err != nil {
			return nil, err
		}
	}

	definitions := make(map[int64]*indexpb.IndexInfo, len(snapshot.Indexes))
	for _, index := range snapshot.Indexes {
		definitions[index.GetIndexID()] = index
	}
	if len(sources) > 0 {
		if read == nil {
			return nil, merr.WrapErrServiceInternalMsg("snapshot manifest index reader is not configured")
		}
		limit := max(1, min(len(sources), paramtable.Get().DataCoordCfg.SegmentIndexManifestLoadConcurrency.GetAsInt()))
		if connections := config.GetMaxConnections(); connections > 0 {
			limit = min(limit, int(connections))
		}
		io := packed.NewManifestIOContext(limit)
		defer io.Close()
		group, readCtx := errgroup.WithContext(ctx)
		group.SetLimit(limit)
		for i := range sources {
			group.Go(func() error {
				source := &sources[i]
				files, err := readSnapshotManifestIndexes(readCtx, io, config, read,
					snapshot.SnapshotInfo.GetCollectionId(), source.segment, source.path, pending, definitions)
				source.files = files
				return err
			})
		}
		if err := group.Wait(); err != nil {
			return nil, err
		}
	}

	for _, source := range sources {
		for _, file := range source.files {
			if !pending.Contain(file.GetBuildID()) {
				return nil, merr.WrapErrDataIntegrityMsg("duplicate build %d in pinned snapshot manifests", file.GetBuildID())
			}
			pending.Remove(file.GetBuildID())
			accounted.Insert(file.GetBuildID())
		}
	}
	if requireComplete {
		for id := range pending {
			return nil, merr.WrapErrDataIntegrityMsg("snapshot build %d is missing from the pinned manifests", id)
		}
	}
	for _, source := range sources {
		source.segment.IndexFiles = append(source.segment.IndexFiles, source.files...)
	}
	ids := accounted.Collect()
	slices.Sort(ids)
	return ids, nil
}

func readSnapshotManifestIndexes(ctx context.Context, io *packed.ManifestIOContext, config *indexpb.StorageConfig, read ManifestIndexReader, collectionID int64,
	segment *datapb.SegmentDescription, manifestPath string, pending typeutil.UniqueSet, definitions map[int64]*indexpb.IndexInfo,
) ([]*indexpb.IndexFilePathInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	entries, err := read(ctx, io, manifestPath, config)
	if err != nil {
		return nil, merr.Wrapf(err, "read indexes for snapshot segment %d", segment.GetSegmentId())
	}
	seen := typeutil.NewUniqueSet()
	for _, index := range segment.GetIndexFiles() {
		seen.Insert(index.GetIndexID())
	}
	var files []*indexpb.IndexFilePathInfo
	for _, entry := range entries {
		if !pending.Contain(entry.BuildID) {
			continue
		}
		definition := definitions[entry.IndexID]
		if definition == nil || entry.FieldID != definition.GetFieldID() || seen.Contain(entry.IndexID) ||
			!metautil.IsSegmentRooted(entry.IndexStorePathVersion) {
			return nil, merr.WrapErrDataIntegrityMsg("invalid index identity for snapshot segment %d build %d", segment.GetSegmentId(), entry.BuildID)
		}
		info, valid := packed.ManifestIndexFilePathInfoForSegment(config.GetRootPath(), manifestPath,
			collectionID, segment.GetPartitionId(), segment.GetSegmentId(), entry)
		if !valid {
			return nil, merr.WrapErrDataIntegrityMsg("invalid index paths for snapshot segment %d build %d", segment.GetSegmentId(), entry.BuildID)
		}
		info.IndexName = definition.GetIndexName()
		info.IndexParams = common.CloneKeyValuePairs(definition.GetIndexParams())
		info.IndexParams = append(info.IndexParams, common.CloneKeyValuePairs(definition.GetTypeParams())...)
		for _, param := range info.IndexParams {
			if param.GetKey() == common.IndexTypeKey {
				param.Value = info.GetIndexType()
			}
		}
		seen.Insert(entry.IndexID)
		files = append(files, info)
	}
	return files, nil
}
