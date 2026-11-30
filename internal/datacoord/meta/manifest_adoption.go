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

// Package datacoord contains core functions in datacoord
package meta

import (
	"context"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ManifestAdoptionConflict is a rejected inventory check. ACK callbacks must
// distinguish it from failures to read storage or persist the catalog.
type ManifestAdoptionConflict struct{ error }

func (e *ManifestAdoptionConflict) Unwrap() error { return e.error }

func manifestAdoptionConflict(segmentID int64, reason string) error {
	return &ManifestAdoptionConflict{merr.Wrapf(merr.ErrServiceUnimplemented,
		"direct manifest adoption for segment %d cannot preserve the published index inventory: %s", segmentID, reason)}
}

func hasPublishedIndexInventory(segment *SegmentInfo) bool {
	return segment != nil && (segment.GetManifestHasIndex() || len(segment.GetIndexSummaries()) != 0)
}

// CheckManifestAdoption preflights a version-only RPC. The ACK applies the same
// check against the current metadata under the manifest locks.
func (m *Meta) CheckManifestAdoption(ctx context.Context, segment *SegmentInfo, version int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !hasPublishedIndexInventory(segment) {
		return nil
	}
	base, current, err := packed.UnmarshalManifestPath(segment.GetManifestPath())
	if err != nil {
		return merr.Wrap(err, "read current manifest pointer for adoption")
	}
	if current >= version {
		return nil
	}
	return m.checkManifestAdoption(ctx, segment, packed.MarshalManifestPath(base, version), CreateStorageConfig())
}

// checkManifestAdoption compares only published index artifacts. Candidate and
// current revisions are immutable. File-free summaries need no physical entry.
func (m *Meta) checkManifestAdoption(ctx context.Context, segment *SegmentInfo, candidate string, config *indexpb.StorageConfig) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !hasPublishedIndexInventory(segment) || candidate == segment.GetManifestPath() {
		return nil
	}
	described := segment.SegmentInfo
	old, required, err := MergeSegmentIndexSummaries(described, nil, nil)
	if err != nil {
		return err
	}
	legacy := segment.GetManifestHasIndex() && len(segment.GetIndexSummaries()) == 0
	if len(required) == 0 && !legacy {
		return nil
	}

	oldEntries, err := m.ReadManifestIndexesWithIO(ctx, nil, segment.GetManifestPath(), config)
	if err != nil {
		return merr.Wrap(err, "read current manifest for index inventory")
	}
	// Marker-only segments predate summaries. Their current manifest is the
	// inventory, so preserve every published legacy entry.
	if legacy {
		described = proto.Clone(segment.SegmentInfo).(*datapb.SegmentInfo)
		for _, entry := range oldEntries {
			described.IndexSummaries = append(described.IndexSummaries, &datapb.SegmentIndexSummary{
				IndexId: entry.IndexID, FieldId: entry.FieldID, BuildId: entry.BuildID,
				IndexVersion: entry.IndexVersion, HasArtifact: true,
			})
		}
		old, required, err = MergeSegmentIndexSummaries(described, nil, nil)
		if err != nil {
			return err
		}
	}
	if len(required) == 0 {
		return ctx.Err()
	}
	// Query loading selects by IndexID, while pinned snapshot export selects
	// by BuildID. A foreign IndexID must not claim a protected build even
	// when the expected entry also exists.
	buildOwners := make(map[int64]int64, len(required))
	for id := range required {
		buildID := old[id].BuildID
		if _, exists := buildOwners[buildID]; exists {
			return merr.WrapErrDataIntegrityMsg("segment %d has multiple indexes for build %d", segment.GetID(), buildID)
		}
		buildOwners[buildID] = id
	}
	if err := validateManifestBuildOwners(segment.GetID(), buildOwners, oldEntries); err != nil {
		return err
	}
	root := m.ChunkManager.RootPath()
	old, err = resolveSegmentIndexEntries(root, described, old, required, oldEntries)
	if err != nil {
		return err
	}

	nextEntries, err := m.ReadManifestIndexesWithIO(ctx, nil, candidate, config)
	if err != nil {
		return merr.Wrap(err, "read candidate manifest for index inventory")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateManifestBuildOwners(segment.GetID(), buildOwners, nextEntries); err != nil {
		return manifestAdoptionConflict(segment.GetID(), err.Error())
	}
	next := &datapb.SegmentInfo{
		ID: described.GetID(), CollectionID: described.GetCollectionID(), PartitionID: described.GetPartitionID(),
		ManifestPath: candidate,
	}
	records := make(map[int64]*model.SegmentIndex, len(required))
	for id := range required {
		records[id] = old[id]
	}
	records, err = resolveSegmentIndexEntries(root, next, records, required, nextEntries)
	if err != nil {
		return manifestAdoptionConflict(segment.GetID(), err.Error())
	}
	for id := range required {
		if !sameManifestIndexArtifact(old[id], records[id]) {
			return manifestAdoptionConflict(segment.GetID(), fmt.Sprintf("artifact metadata changed for index %d build %d", id, old[id].BuildID))
		}
	}
	return nil
}

func validateManifestBuildOwners(segmentID int64, owners map[int64]int64, entries []packed.ManifestIndexInfo) error {
	for _, entry := range entries {
		if owner, protected := owners[entry.BuildID]; protected && owner != entry.IndexID {
			return merr.WrapErrDataIntegrityMsg("segment %d build %d belongs to index %d, also claimed by index %d",
				segmentID, entry.BuildID, owner, entry.IndexID)
		}
	}
	return nil
}

// Both records have already passed the reader's identity and namespace
// checks. Collection definitions supply the names and parameters, and the
// physical artifact supplies the type, versions, sizing, and file keys.
func sameManifestIndexArtifact(before, after *model.SegmentIndex) bool {
	return before.IndexType == after.IndexType &&
		before.NumRows == after.NumRows &&
		before.IndexSerializedSize == after.IndexSerializedSize &&
		before.IndexMemSize == after.IndexMemSize &&
		before.CurrentIndexVersion == after.CurrentIndexVersion &&
		before.CurrentScalarIndexVersion == after.CurrentScalarIndexVersion &&
		before.IndexStorePathVersion == after.IndexStorePathVersion &&
		(slices.Equal(before.IndexFileKeys, after.IndexFileKeys) ||
			slices.Equal(slices.Sorted(slices.Values(before.IndexFileKeys)), slices.Sorted(slices.Values(after.IndexFileKeys))))
}

// Manifest locks serialize index publication. Check the fields used by the
// proof under the writer lock as well, so an out-of-band metadata change
// cannot invalidate the storage reads between preparation and publication.
func recheckManifestAdoption(checked, latest *SegmentInfo) error {
	if checked.GetManifestPath() != latest.GetManifestPath() ||
		checked.GetCollectionID() != latest.GetCollectionID() ||
		checked.GetPartitionID() != latest.GetPartitionID() ||
		checked.GetManifestHasIndex() != latest.GetManifestHasIndex() ||
		!slices.EqualFunc(checked.GetIndexSummaries(), latest.GetIndexSummaries(), func(a, b *datapb.SegmentIndexSummary) bool {
			return proto.Equal(a, b)
		}) {
		return merr.WrapErrServiceUnavailableErr(ErrSegmentManifestStale, "manifest inventory changed while checking segment %d", latest.GetID())
	}
	return nil
}

// ManifestVersionUpdate is a strictly forward pointer adoption carried by the
// BatchUpdateManifest ACK. Equal or older revisions are successful no-ops.
type ManifestVersionUpdate struct {
	SegmentID int64
	Version   int64
}

// The old monotonic operators could only leave the highest version in the
// segment. Preflight and replay must validate that same effective version.
func normalizeManifestVersions(versions []ManifestVersionUpdate) ([]int64, map[int64]int64) {
	latestRequested := make(map[int64]int64, len(versions))
	ids := make([]int64, 0, len(versions))
	for _, update := range versions {
		if update.Version <= 0 {
			continue
		}
		old, exists := latestRequested[update.SegmentID]
		if !exists {
			ids = append(ids, update.SegmentID)
		}
		latestRequested[update.SegmentID] = max(old, update.Version)
	}
	slices.Sort(ids)
	return ids, latestRequested
}

// CheckManifestVersions preflights the same V3 updates that the ACK will
// verify again while holding the manifest publication locks.
func (m *Meta) CheckManifestVersions(ctx context.Context, versions []ManifestVersionUpdate) error {
	ids, latestRequested := normalizeManifestVersions(versions)
	for _, id := range ids {
		if err := m.CheckManifestAdoption(ctx, m.Segments.GetSegment(id), latestRequested[id]); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// AdoptManifestVersions holds all manifest locks before taking any segment
// writer locks. It reads immutable manifests outside the writer locks and
// stages every update before any catalog write, including the V2 operators.
func (m *Meta) AdoptManifestVersions(ctx context.Context, versions []ManifestVersionUpdate, operators ...UpdateOperator) error {
	if len(versions) == 0 {
		return m.UpdateSegmentsInfo(ctx, operators...)
	}
	ids, latestRequested := normalizeManifestVersions(versions)

	var committed []*SegmentInfo
	defer func() { m.NotifyQueryViewSegmentUpdates(ctx, committed) }()
	locks := m.GetSegmentManifestLocks()
	if err := AcquireSegmentManifestLocks(ctx, locks, ids); err != nil {
		return err
	}
	defer locks.UnlockMany(ids)

	for _, id := range ids {
		segment := m.Segments.GetSegment(id)
		if segment == nil {
			continue
		}
		if err := m.CheckManifestAdoption(ctx, segment, latestRequested[id]); err != nil {
			return err
		}
		operators = append(operators, updateManifestVersion(id, latestRequested[id], segment))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var err error
	committed, err = m.UpdateSegmentsInfoWithoutNotify(ctx, operators...)
	return err
}
