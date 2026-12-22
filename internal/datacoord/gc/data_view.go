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
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// fileGCProtection belongs to one sweep. The scanning goroutine resolves
// immutable pinned manifests lazily. Workers revalidate the sampled pins and
// the independent snapshot reference index without repeating manifest I/O.
type fileGCProtection struct {
	dataview.RetainedDataViewProtection
	gc     *GarbageCollector
	builds map[int64]map[int64]struct{}
}

func (gc *GarbageCollector) fileProtection() *fileGCProtection {
	p := &fileGCProtection{gc: gc}
	if gc.Meta != nil && gc.Meta.DataViewManager != nil {
		p.RetainedDataViewProtection = gc.Meta.DataViewManager.SnapshotGCProtection()
	}
	return p
}

func (p *fileGCProtection) blocksSegment(collectionID, segmentID int64) bool {
	if !p.CoversPins(collectionID) {
		return true
	}
	_, retained := p.Segments[segmentID]
	snapshots := p.gc.Option.SnapshotMeta
	return retained || snapshots != nil && snapshots.IsSegmentGCBlocked(collectionID, segmentID)
}

// Compaction can retire an L0 before a reader has moved past its last delete.
// After collection removal no new cut can use a missing channel.
func (p *fileGCProtection) retainsL0(seg *meta.SegmentInfo) bool {
	if seg.GetLevel() != datapb.SegmentLevel_L0 || !seg.GetCompacted() {
		return false
	}
	floor, ok := p.MinRetainedTransformStarts[seg.GetInsertChannel()]
	if !ok {
		return !p.gc.Meta.GetCollection(seg.GetCollectionID()).IsDropped()
	}
	end := meta.SegmentEffectiveDmlTs(seg.SegmentInfo)
	return end == 0 || end > floor
}

// A reader of today's revision does not need historical TEXT/JSON files.
// This distinction lets loaded collections reclaim old versions normally.
func (p *fileGCProtection) blocksStats(seg *meta.SegmentInfo) bool {
	collectionID, segmentID := seg.GetCollectionID(), seg.GetID()
	if !p.CoversPins(collectionID) {
		return true
	}
	if snapshots := p.gc.Option.SnapshotMeta; snapshots != nil && snapshots.IsSegmentGCBlocked(collectionID, segmentID) {
		return true
	}
	versions := p.PinnedManifestVersions[segmentID]
	if len(versions) == 0 {
		return false
	}
	_, current, err := packed.UnmarshalManifestPath(seg.GetManifestPath())
	if err != nil {
		return true
	}
	for _, version := range versions {
		if version != current {
			return true
		}
	}
	return false
}

func (p *fileGCProtection) canRemoveBuild(collectionID, buildID int64) bool {
	sm := p.gc.Option.SnapshotMeta
	return p.CoversPins(collectionID) && (sm == nil || !sm.IsBuildIDGCBlocked(collectionID, buildID))
}

// A nil set means the pin could not be resolved. In that case retain all
// builds for this segment, including migration aliases and orphan objects.
func (p *fileGCProtection) pinnedBuilds(ctx context.Context, segmentID int64) map[int64]struct{} {
	if ids, ok := p.builds[segmentID]; ok {
		return ids
	}
	if p.builds == nil {
		p.builds = make(map[int64]map[int64]struct{})
	}
	p.builds[segmentID] = nil
	seg := p.gc.Meta.GetSegment(ctx, segmentID)
	if seg == nil {
		return nil
	}
	base, current, err := packed.UnmarshalManifestPath(seg.GetManifestPath())
	if err != nil || base == "" {
		return nil
	}
	ids := make(map[int64]struct{})
	for _, version := range p.PinnedManifestVersions[segmentID] {
		if version > current {
			return nil
		}
		if version == current && !seg.GetManifestHasIndex() {
			continue
		}
		path := packed.MarshalManifestPath(base, version)
		entries, err := p.gc.Meta.ReadManifestIndexesWithIO(ctx, nil, path, meta.CreateStorageConfig())
		if err != nil {
			mlog.Warn(ctx, "retain index files after pinned manifest read failed", mlog.FieldSegmentID(segmentID), mlog.Int64("version", version), mlog.Err(err))
			return nil
		}
		for _, entry := range entries {
			ids[entry.BuildID] = struct{}{}
		}
	}
	p.builds[segmentID] = ids
	return ids
}

func (p *fileGCProtection) blocksBuild(ctx context.Context, collectionID, segmentID, buildID int64) bool {
	if !p.canRemoveBuild(collectionID, buildID) {
		return true
	}
	if len(p.PinnedManifestVersions[segmentID]) == 0 {
		return false
	}
	ids := p.pinnedBuilds(ctx, segmentID)
	_, pinned := ids[buildID]
	return ids == nil || pinned
}

// V0 build directories carry no collection or segment ID. Build a reverse
// lookup once for the entire orphan pass, failing closed on unknown owners.
func (p *fileGCProtection) orphanBuilds(ctx context.Context) (map[int64]struct{}, bool) {
	if len(p.BusyCollections) != 0 {
		return nil, false
	}
	all := make(map[int64]struct{})
	for id := range p.PinnedManifestVersions {
		ids := p.pinnedBuilds(ctx, id)
		if ids == nil {
			return nil, false
		}
		for build := range ids {
			all[build] = struct{}{}
		}
	}
	return all, true
}
