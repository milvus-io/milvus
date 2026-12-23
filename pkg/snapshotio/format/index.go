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
	"context"
	"slices"

	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ManifestIndexReader reads the index entries of one pinned StorageV3 manifest.
type ManifestIndexReader func(context.Context, string) ([]storagev2.ManifestIndexInfo, error)

// ManifestIndexResolveInput carries the snapshot metadata and segments needed
// to resolve deferred manifest index files into IndexFilePathInfo records.
type ManifestIndexResolveInput struct {
	MetadataPath           string
	Layout                 datapb.SnapshotLayout
	ManifestPaths          []string
	CollectionID           int64
	BuildIDs               []int64
	Indexes                []*indexpb.IndexInfo
	Segments               []*datapb.SegmentDescription
	IndexFilesFromManifest bool
	RootPath               string
	StorageType            string
	Concurrency            int
	RequireComplete        bool
}

// ResolveManifestIndexFiles fills deferred StorageV3 index file records from
// pinned manifests and returns the sorted BuildIDs accounted for by input.Segments.
func ResolveManifestIndexFiles(ctx context.Context, input ManifestIndexResolveInput, read ManifestIndexReader) ([]int64, error) {
	if !input.IndexFilesFromManifest {
		return nil, nil
	}

	pending := typeutil.NewUniqueSet(input.BuildIDs...)
	accounted := typeutil.NewUniqueSet()
	for _, segment := range input.Segments {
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
	checkSourceRoot := HasURITransportScheme(input.MetadataPath)
	for _, segment := range input.Segments {
		if !segment.GetManifestHasIndex() || segment.GetStorageVersion() != storageV3 {
			continue
		}
		revision, err := storagev2.ParseManifestPath(segment.GetManifestPath())
		if err != nil || revision.ManifestVersion <= storagev2.ManifestEarliest || revision.BasePath == "" {
			return nil, merr.WrapErrDataIntegrityMsg("snapshot segment %d has no valid pinned manifest revision", segment.GetSegmentId())
		}
		base, err := NormalizeSnapshotPathReference(revision.BasePath)
		if err != nil {
			return nil, merr.Wrapf(err, "resolve manifest path for snapshot segment %d", segment.GetSegmentId())
		}
		if checkSourceRoot {
			refs = append(refs, SnapshotFileRef{Path: revision.BasePath, NormalizedPath: base})
		}
		sources = append(sources, source{
			segment: segment,
			path:    storagev2.CommittedManifestPath(base, revision.ManifestVersion, revision.Size, input.StorageType),
		})
	}
	if checkSourceRoot {
		if err := ValidateExternalSnapshotPaths(input.MetadataPath, input.Layout, input.ManifestPaths, refs); err != nil {
			return nil, err
		}
	}

	definitions := make(map[int64]*indexpb.IndexInfo, len(input.Indexes))
	for _, index := range input.Indexes {
		definitions[index.GetIndexID()] = index
	}
	if len(sources) > 0 {
		if read == nil {
			return nil, merr.WrapErrServiceInternalMsg("snapshot manifest index reader is not configured")
		}
		limit := max(1, min(len(sources), max(1, input.Concurrency)))
		group, readCtx := errgroup.WithContext(ctx)
		group.SetLimit(limit)
		for i := range sources {
			group.Go(func() error {
				source := &sources[i]
				files, err := readSnapshotManifestIndexes(readCtx, input.RootPath, read,
					input.CollectionID, source.segment, source.path, pending, definitions)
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
	if input.RequireComplete {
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

func readSnapshotManifestIndexes(ctx context.Context, rootPath string, read ManifestIndexReader, collectionID int64,
	segment *datapb.SegmentDescription, manifestPath string, pending typeutil.UniqueSet, definitions map[int64]*indexpb.IndexInfo,
) ([]*indexpb.IndexFilePathInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	entries, err := read(ctx, manifestPath)
	if err != nil {
		return nil, merr.Wrapf(err, "read indexes for snapshot segment %d", segment.GetSegmentId())
	}
	return SelectManifestIndexFiles(rootPath, manifestPath, collectionID, segment, entries, definitions, pending)
}

// LiveSnapshotIndexes excludes retired JSON flat indexes (and indexes targeting
// fields absent from a provided schema) from manifest fallback.
func LiveSnapshotIndexes(schema *schemapb.CollectionSchema, indexes []*indexpb.IndexInfo) map[int64]*indexpb.IndexInfo {
	live := make(map[int64]*indexpb.IndexInfo, len(indexes))
	for _, index := range indexes {
		if index == nil {
			continue
		}
		if schema != nil {
			field := typeutil.GetFieldByID(schema, index.GetFieldID())
			if field == nil || IsJSONFlatIndex(field.GetDataType(), index.GetIndexParams()) {
				continue
			}
		}
		live[index.GetIndexID()] = index
	}
	return live
}

// SelectManifestIndexFiles validates segment-rooted artifacts selected by the
// snapshot's pending BuildIDs. Inline snapshots without summaries pass nil
// for pending and select entries by live index definition instead.
func SelectManifestIndexFiles(rootPath, manifestPath string, collectionID int64, segment *datapb.SegmentDescription,
	entries []storagev2.ManifestIndexInfo, definitions map[int64]*indexpb.IndexInfo, pending typeutil.UniqueSet,
) ([]*indexpb.IndexFilePathInfo, error) {
	seen := typeutil.NewUniqueSet()
	for _, index := range segment.GetIndexFiles() {
		seen.Insert(index.GetIndexID())
	}
	var files []*indexpb.IndexFilePathInfo
	for _, entry := range entries {
		if pending != nil && !pending.Contain(entry.BuildID) {
			continue
		}
		definition := definitions[entry.IndexID]
		if pending == nil && definition == nil {
			continue
		}
		if definition == nil || entry.FieldID != definition.GetFieldID() || seen.Contain(entry.IndexID) ||
			!metautil.IsSegmentRooted(entry.IndexStorePathVersion) {
			return nil, merr.WrapErrDataIntegrityMsg("invalid index identity for snapshot segment %d build %d", segment.GetSegmentId(), entry.BuildID)
		}
		info, valid := storagev2.ManifestIndexFilePathInfoForSegment(rootPath, manifestPath,
			collectionID, segment.GetPartitionId(), segment.GetSegmentId(), entry)
		if !valid {
			return nil, merr.WrapErrDataIntegrityMsg("invalid index paths for snapshot segment %d build %d", segment.GetSegmentId(), entry.BuildID)
		}
		PopulateSnapshotIndexInfo(info, definition)
		seen.Insert(entry.IndexID)
		files = append(files, info)
	}
	return files, nil
}
