// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gc

import (
	"context"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
)

func (gc *GarbageCollector) recycleSummaryIndexes(ctx context.Context, io *packed.ManifestIOContext, signal <-chan gcCmd) {
	for _, segment := range gc.Meta.SelectSegments(ctx) {
		if ctx.Err() != nil {
			return
		}
		gc.recycleUnusedSegIndexesForSegment(ctx, io, segment.GetID(), gc.Option.IndexMeta.GetAllSegmentIndexSummaries(segment.GetID()), signal)
	}
	// Tasks may outlive their segment row. Completed artifacts never enter this map.
	for _, task := range gc.Option.IndexMeta.GetAllSegIndexes() {
		if ctx.Err() != nil {
			return
		}
		if gc.Meta.GetSegment(ctx, task.SegmentID) == nil {
			gc.recycleUnusedSegIndexesForSegment(ctx, io, task.SegmentID, []*model.SegmentIndexSummary{model.SummarizeSegmentIndex(task)}, signal)
		}
	}
}

func (gc *GarbageCollector) removeIndexRecordLocked(ctx context.Context, record *model.SegmentIndexSummary) error {
	if gc.Option.IndexMeta.UsesSegmentSummaries() {
		return gc.Meta.RetireIndexSummaryLocked(ctx, record.SegmentID, record.BuildID)
	}
	return gc.Option.IndexMeta.RemoveSegmentIndex(ctx, record.BuildID)
}

// v0SummaryVersions records the published version of each candidate with
// artifacts. Forward migration preserves IndexVersion and the V0 alias uses
// the same version as the segment-rooted manifest entry.
func (gc *GarbageCollector) v0SummaryVersions(ctx context.Context, builds map[int64]struct{}) map[int64]int64 {
	if len(builds) == 0 || ctx.Err() != nil || gc.Meta == nil || !gc.Option.IndexMeta.UsesSegmentSummaries() {
		return nil
	}
	versions := make(map[int64]int64)
	gc.Meta.Segments.RangeReused(func(segment *meta.SegmentInfo) bool {
		if ctx.Err() != nil {
			return false
		}
		for _, summary := range segment.GetIndexSummaries() {
			id := summary.GetBuildId()
			if _, candidate := builds[id]; candidate && summary.GetHasArtifact() {
				versions[id] = summary.GetIndexVersion()
				delete(builds, id)
			}
		}
		return len(builds) != 0
	})
	return versions
}

// Each orphan traversal keeps only the most recently read manifest revision.
type indexManifestCache struct {
	path    string
	byBuild map[int64][]packed.ManifestIndexInfo
	failed  bool
}

// referencedSummaryBuild fails closed on every manifest read/validation error.
func (gc *GarbageCollector) referencedSummaryBuild(ctx context.Context, cache *indexManifestCache, segment *meta.SegmentInfo, buildID int64) (map[string]struct{}, bool) {
	if segment == nil {
		return nil, true
	}
	if !meta.IsSegmentHealthy(segment) {
		return nil, false
	}
	if !segment.GetManifestHasIndex() {
		return nil, true
	}
	if cache.byBuild == nil || cache.path != segment.GetManifestPath() {
		path := segment.GetManifestPath()
		entries, err := gc.Meta.ReadManifestIndexesWithIO(ctx, nil, path, meta.CreateStorageConfig())
		*cache = indexManifestCache{path: path, byBuild: make(map[int64][]packed.ManifestIndexInfo), failed: err != nil}
		for _, entry := range entries {
			cache.byBuild[entry.BuildID] = append(cache.byBuild[entry.BuildID], entry)
		}
	}
	if cache.failed {
		return nil, false
	}

	var files map[string]struct{}
	for _, entry := range cache.byBuild[buildID] {
		info, ok := meta.ManifestIndexFilePathInfoForSegment(gc.Option.Cli.RootPath(), segment.SegmentInfo, entry)
		if !ok {
			return nil, false
		}
		if files == nil {
			files = gc.getRetainedIndexFilesOfIndex(&model.SegmentIndex{
				SegmentID: segment.GetID(), CollectionID: segment.GetCollectionID(), PartitionID: segment.GetPartitionID(),
				BuildID: buildID, IndexVersion: entry.IndexVersion, IndexStorePathVersion: entry.IndexStorePathVersion,
				IndexFileKeys: entry.IndexFileKeys,
			})
		}
		for _, file := range info.GetIndexFilePaths() {
			files[file] = struct{}{}
		}
	}
	if files != nil {
		return files, false
	}
	return nil, true
}

// guardIndexGC spans the final pin check and object deletion, including deletes
// dispatched after the scan has advanced. A pending snapshot owns its selected
// revisions until its durable pins are installed.
func (gc *GarbageCollector) guardIndexGC(collectionID int64) (func(), bool) {
	if gc.Option.SnapshotMeta == nil || !gc.Option.IndexMeta.UsesSegmentSummaries() {
		return func() {}, true
	}
	return gc.Option.SnapshotMeta.TryGuardIndexGC(collectionID)
}

// removeIndexFile rechecks the captured build after both snapshot admission gates.
// Async workers acquire the guards here, immediately before removing the object.
func (gc *GarbageCollector) removeIndexFile(ctx context.Context, file string, collectionID, buildID int64) (bool, error) {
	ctx, release, admitted := gc.tryBeginIndexGC(ctx, collectionID)
	if !admitted {
		return false, nil
	}
	defer release()
	releaseIndex, ok := gc.guardIndexGC(collectionID)
	if !ok {
		return false, nil
	}
	defer releaseIndex()
	if gc.resourceFileProtected(collectionID, -1, buildID) {
		return false, nil
	}
	err := gc.Option.Cli.Remove(ctx, file)
	return err == nil, err
}
