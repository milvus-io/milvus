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

package observation

import (
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// CheckIndexes checks the segment-wide marker against the entire V3 manifest.
// Only the PK field is constrained to an exact set of published index IDs.
func CheckIndexes(seg *datapb.SegmentInfo, entries []storagev2.ManifestIndexInfo, pk int64, expected []int64) error {
	if seg.GetManifestHasIndex() != (len(entries) > 0) {
		return merr.WrapErrServiceInternalMsg("segment %d manifest %s: manifest_has_index=%t, entries=%d", seg.GetID(), seg.GetManifestPath(), seg.GetManifestHasIndex(), len(entries))
	}
	// Keep multiplicity so that an extra copy of an expected ID also fails.
	var manifest, summaries []int64
	for _, entry := range entries {
		if entry.FieldID != pk && (entry.IndexID < 0 || slices.Contains(expected, entry.IndexID)) {
			return merr.WrapErrServiceInternalMsg("segment %d manifest PK index %d belongs to field %d", seg.GetID(), entry.IndexID, entry.FieldID)
		}
		// All manifest-backed system builds in this fixture are new V3 tasks.
		// Catalog-only completions have no manifest entry, even after a switch.
		if entry.IndexID == -pk && entry.IndexVersion <= 0 {
			return merr.WrapErrServiceInternalMsg("segment %d system PK index_version must be positive, got %d", seg.GetID(), entry.IndexVersion)
		}
		if entry.IndexID == -pk && !metautil.IsSegmentRooted(entry.IndexStorePathVersion) {
			return merr.WrapErrServiceInternalMsg("segment %d expected a segment-rooted PK index, got layout %v", seg.GetID(), entry.IndexStorePathVersion)
		}
		if entry.FieldID == pk {
			manifest = append(manifest, entry.IndexID)
		}
	}
	for _, summary := range seg.GetIndexSummaries() {
		if summary.GetFieldId() != pk && (summary.GetIndexId() < 0 || slices.Contains(expected, summary.GetIndexId())) {
			return merr.WrapErrServiceInternalMsg("segment %d summary PK index %d belongs to field %d", seg.GetID(), summary.GetIndexId(), summary.GetFieldId())
		}
		if summary.GetFieldId() == pk {
			summaries = append(summaries, summary.GetIndexId())
		}
	}
	want := slices.Clone(expected)
	slices.Sort(want)
	slices.Sort(manifest)
	slices.Sort(summaries)
	if !slices.Equal(manifest, want) || !slices.Equal(summaries, want) {
		return merr.WrapErrServiceInternalMsg("segment %d field %d: expected index IDs %v, manifest %v, summaries %v", seg.GetID(), pk, want, manifest, summaries)
	}
	// Non-PK artifacts share the same manifest. A metadata-only completion
	// (for example a small FLAT index) must not fabricate a physical entry.
	byID := make(map[int64]*datapb.SegmentIndexSummary)
	for _, meta := range seg.GetIndexSummaries() {
		id := meta.GetIndexId()
		if id == 0 || byID[id] != nil || (meta.GetFieldId() == pk && !meta.GetHasArtifact()) {
			return merr.WrapErrServiceInternalMsg("invalid or duplicate summary %d for segment %d", id, seg.GetID())
		}
		byID[id] = meta
	}
	for _, entry := range entries {
		meta := byID[entry.IndexID]
		if !meta.GetHasArtifact() || meta.GetFieldId() != entry.FieldID || meta.GetBuildId() != entry.BuildID ||
			meta.GetIndexVersion() != entry.IndexVersion || meta.GetIndexType() != entry.IndexType ||
			meta.GetNumRows() != entry.NumRows || entry.SerializedSize < 0 || meta.GetSerializedSize() != uint64(entry.SerializedSize) {
			return merr.WrapErrServiceInternalMsg("unmatched manifest artifact %d for segment %d", entry.IndexID, seg.GetID())
		}
		if entry.MemSize < 0 || meta.GetMemSize() != uint64(entry.MemSize) {
			return merr.WrapErrServiceInternalMsg("segment %d index %d mem_size: summary=%d manifest=%d", seg.GetID(), entry.IndexID, meta.GetMemSize(), entry.MemSize)
		}
		if meta.GetVectorEngineVersion() != entry.CurrentIndexVersion {
			return merr.WrapErrServiceInternalMsg("segment %d index %d vector_engine_version: summary=%d manifest=%d", seg.GetID(), entry.IndexID, meta.GetVectorEngineVersion(), entry.CurrentIndexVersion)
		}
		if meta.GetScalarEngineVersion() != entry.CurrentScalarIndexVersion {
			return merr.WrapErrServiceInternalMsg("segment %d index %d scalar_engine_version: summary=%d manifest=%d", seg.GetID(), entry.IndexID, meta.GetScalarEngineVersion(), entry.CurrentScalarIndexVersion)
		}
		if state := entry.EncryptionState(); meta.GetEncryptionState() != state {
			return merr.WrapErrServiceInternalMsg("segment %d index %d encryption_state: summary=%s manifest=%s", seg.GetID(), entry.IndexID, meta.GetEncryptionState(), state)
		}
		delete(byID, entry.IndexID)
	}
	for id, meta := range byID {
		if meta.GetHasArtifact() {
			return merr.WrapErrServiceInternalMsg("missing manifest artifact %d for segment %d", id, seg.GetID())
		}
	}
	return nil
}

// Summaries includes completions without files, which the manifest cannot represent.
// CheckIndexes validates uniqueness before this snapshot is taken.
type Summaries map[int64]*datapb.SegmentIndexSummary

func CaptureSummaries(seg *datapb.SegmentInfo) Summaries {
	result := make(Summaries, len(seg.GetIndexSummaries()))
	for _, item := range seg.GetIndexSummaries() {
		result[item.GetIndexId()] = proto.CloneOf(item)
	}
	return result
}

func CheckSummaryPublication(before, after Summaries, published int64) error {
	if before[published] != nil || !after[published].GetHasArtifact() {
		return merr.WrapErrServiceInternalMsg("expected new artifact for index %d", published)
	}
	for id, peer := range before {
		if !proto.Equal(peer, after[id]) {
			return merr.WrapErrServiceInternalMsg("publishing %d changed peer summary %d: before %v, after %v", published, id, peer, after[id])
		}
	}
	if len(after) != len(before)+1 {
		return merr.WrapErrServiceInternalMsg("unexpected summaries after publishing %d: %v", published, after)
	}
	return nil
}

// RowRanges tracks the next expected row of a single writer's column group.
// The caller also compares the final boundary with the physical segment size.
type RowRanges int64

func (next *RowRanges) Append(start, end int64) error {
	if int64(*next) != start || end <= start {
		return merr.WrapErrServiceInternalMsg("expected contiguous rows from %d, got [%d,%d)", *next, start, end)
	}
	*next = RowRanges(end)
	return nil
}

// FLAT completes without an artifact even at or above the training threshold.
// Match the collection schema and DescribeIndex independently of the manifest.
func CheckFlatSummary(flat *datapb.SegmentIndexSummary, field, index, rows int64) error {
	if flat == nil || flat.GetFieldId() != field || flat.GetIndexId() != index || flat.GetBuildId() <= 0 ||
		flat.GetIndexType() != "FLAT" || flat.GetHasArtifact() || flat.GetNumRows() != rows {
		return merr.WrapErrServiceInternalMsg("expected metadata-only FLAT field=%d index=%d rows=%d, got %v", field, index, rows, flat)
	}
	return nil
}
