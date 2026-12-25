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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
)

func TestPKIndexMetadata(t *testing.T) {
	const pk = 100
	system := storagev2.ManifestIndexInfo{FieldID: pk, IndexID: -pk, IndexVersion: 1, IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED}
	user := storagev2.ManifestIndexInfo{FieldID: pk, IndexID: 42}
	vector := storagev2.ManifestIndexInfo{FieldID: 101, IndexID: 43}
	systemSummary := &datapb.SegmentIndexSummary{HasArtifact: true, FieldId: pk, IndexId: -pk, IndexVersion: 1}
	userSummary := &datapb.SegmentIndexSummary{HasArtifact: true, FieldId: pk, IndexId: 42}
	vectorSummary := &datapb.SegmentIndexSummary{HasArtifact: true, FieldId: 101, IndexId: 43}
	seg := &datapb.SegmentInfo{ID: 7}
	require.NoError(t, CheckIndexes(seg, nil, pk, nil))
	require.ErrorContains(t, CheckIndexes(seg, []storagev2.ManifestIndexInfo{vector}, pk, nil), "manifest_has_index")
	seg.ManifestHasIndex = true
	require.ErrorContains(t, CheckIndexes(seg, nil, pk, nil), "manifest_has_index")
	seg.IndexSummaries = []*datapb.SegmentIndexSummary{vectorSummary}
	require.NoError(t, CheckIndexes(seg, []storagev2.ManifestIndexInfo{vector}, pk, nil))
	seg.IndexSummaries = []*datapb.SegmentIndexSummary{userSummary}
	require.NoError(t, CheckIndexes(seg, []storagev2.ManifestIndexInfo{user}, pk, []int64{42}))
	seg.IndexSummaries = []*datapb.SegmentIndexSummary{systemSummary}
	require.NoError(t, CheckIndexes(seg, []storagev2.ManifestIndexInfo{system}, pk, []int64{-pk}))
	seg.ManifestHasIndex = false
	require.ErrorContains(t, CheckIndexes(seg, []storagev2.ManifestIndexInfo{system}, pk, []int64{-pk}), "manifest_has_index")
	seg.ManifestHasIndex = true
	entries := []storagev2.ManifestIndexInfo{user, vector, system}
	want := []int64{-pk, 42}
	require.ErrorContains(t, CheckIndexes(seg, entries, pk, want), "summaries")
	seg.IndexSummaries = []*datapb.SegmentIndexSummary{systemSummary, userSummary, vectorSummary}
	require.NoError(t, CheckIndexes(seg, entries, pk, want))
	require.ErrorContains(t, CheckIndexes(seg, []storagev2.ManifestIndexInfo{user, system}, pk, want), "missing manifest")
	require.Error(t, CheckIndexes(seg, append(entries, vector), pk, want))
	vectorSummary.BuildId = 7
	require.Error(t, CheckIndexes(seg, entries, pk, want))
	vectorSummary.BuildId = 0
	vectorSummary.HasArtifact = false
	require.Error(t, CheckIndexes(seg, entries, pk, want))
	require.NoError(t, CheckIndexes(seg, []storagev2.ManifestIndexInfo{user, system}, pk, want))
	vectorSummary.HasArtifact = true
	require.Error(t, CheckIndexes(seg, entries, pk, []int64{-pk}))
	require.Error(t, CheckIndexes(seg, entries[:2], pk, want))
	misplaced := system
	misplaced.FieldID = 101
	require.ErrorContains(t, CheckIndexes(seg, []storagev2.ManifestIndexInfo{misplaced, user}, pk, want), "belongs to field")
	systemSummary.FieldId = 101
	require.ErrorContains(t, CheckIndexes(seg, entries, pk, want), "belongs to field")
	systemSummary.FieldId = pk
	require.Error(t, CheckIndexes(seg, append(entries, user), pk, want))
	ghost := storagev2.ManifestIndexInfo{FieldID: pk, IndexID: 99}
	require.Error(t, CheckIndexes(seg, append(entries, ghost), pk, want))
	seg.IndexSummaries = append(seg.IndexSummaries, systemSummary)
	require.Error(t, CheckIndexes(seg, entries, pk, want))
	seg.IndexSummaries[3] = &datapb.SegmentIndexSummary{HasArtifact: true, FieldId: pk, IndexId: 99}
	require.Error(t, CheckIndexes(seg, entries, pk, want))
	for _, id := range []int64{-101, -888} {
		seg.IndexSummaries[3] = &datapb.SegmentIndexSummary{HasArtifact: true, FieldId: 101, IndexId: id}
		require.ErrorContains(t, CheckIndexes(seg, entries, pk, want), "belongs to field")
		seg.IndexSummaries = seg.IndexSummaries[:3]
		extra := storagev2.ManifestIndexInfo{FieldID: 101, IndexID: id}
		require.ErrorContains(t, CheckIndexes(seg, append(entries, extra), pk, want), "belongs to field")
		seg.IndexSummaries = append(seg.IndexSummaries, nil)
	}
}

func TestContiguousRowRanges(t *testing.T) {
	var next RowRanges
	require.Error(t, next.Append(1, 2049))
	require.NoError(t, next.Append(0, 2048))
	require.Error(t, next.Append(1024, 3072))
	require.Error(t, next.Append(2049, 4096))
	require.Error(t, next.Append(2048, 2048))
	require.NoError(t, next.Append(2048, 4096))
	require.EqualValues(t, 4096, next)
}

func TestIndexResourceMetadata(t *testing.T) {
	const pk = 100
	for _, tc := range []struct {
		name         string
		field, index int64
	}{
		{"system_pk", pk, -pk},
		{"user_pk", pk, 42},
		{"vector", 101, 43},
	} {
		t.Run(tc.name, func(t *testing.T) {
			summary := &datapb.SegmentIndexSummary{
				FieldId: tc.field, IndexId: tc.index, HasArtifact: true,
				IndexVersion: 1, EncryptionState: indexpb.IndexEncryptionState_INDEX_ENCRYPTION_PLAIN,
				MemSize: 64, VectorEngineVersion: 4, ScalarEngineVersion: 3,
			}
			seg := &datapb.SegmentInfo{ID: 7, ManifestHasIndex: true, IndexSummaries: []*datapb.SegmentIndexSummary{summary}}
			var ids []int64
			if tc.field == pk {
				ids = []int64{tc.index}
			}
			entry := storagev2.ManifestIndexInfo{
				FieldID: tc.field, IndexID: tc.index, IndexVersion: 1,
				Properties:            storagev2.IndexEncryptionProperties(summary.GetEncryptionState()),
				IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
				MemSize:               64, CurrentIndexVersion: 4, CurrentScalarIndexVersion: 3,
			}
			check := func(e storagev2.ManifestIndexInfo) error {
				return CheckIndexes(seg, []storagev2.ManifestIndexInfo{e}, pk, ids)
			}
			require.NoError(t, check(entry))
			if tc.index == -pk {
				// Matching invalid versions in both records must still fail.
				for _, v := range []int64{0, -1} {
					bad := entry
					bad.IndexVersion, summary.IndexVersion = v, v
					require.ErrorContains(t, check(bad), "index_version")
				}
				summary.IndexVersion = entry.IndexVersion
				for _, version := range []indexpb.IndexStorePathVersion{
					indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED,
					indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
				} {
					legacy := entry
					legacy.IndexStorePathVersion = version
					require.ErrorContains(t, check(legacy), "segment-rooted")
				}
			}
			for _, field := range []string{"mem_size", "vector_engine_version", "scalar_engine_version", "encryption_state"} {
				t.Run(field, func(t *testing.T) {
					bad := entry
					switch field {
					case "encryption_state":
						bad.Properties = storagev2.IndexEncryptionProperties(indexpb.IndexEncryptionState_INDEX_ENCRYPTION_ENCRYPTED)
					case "mem_size":
						bad.MemSize++
					case "vector_engine_version":
						bad.CurrentIndexVersion++
					case "scalar_engine_version":
						bad.CurrentScalarIndexVersion++
					}
					require.ErrorContains(t, check(bad), field)
				})
			}
			// A negative manifest size must not match through an unsigned cast.
			summary.SerializedSize = ^uint64(0)
			entry.SerializedSize = -1
			require.Error(t, check(entry))
			summary.SerializedSize, entry.SerializedSize = 0, 0

			summary.MemSize = ^uint64(0)
			entry.MemSize = -1
			require.ErrorContains(t, check(entry), "mem_size")
		})
	}
}

// A small FLAT completion lives only in SegmentInfo. Publishing a system
// index must not erase it, even if the manifest remains self-consistent.
func TestPublicationPreservesMetadataOnlyPeer(t *testing.T) {
	n := int64(3)
	flat := &datapb.SegmentIndexSummary{FieldId: 101, IndexId: 42, IndexType: "FLAT", BuildId: 99, NumRows: &n}
	pk := &datapb.SegmentIndexSummary{FieldId: 100, IndexId: -100, BuildId: 98, HasArtifact: true}
	seg := &datapb.SegmentInfo{IndexSummaries: []*datapb.SegmentIndexSummary{flat}}
	before := CaptureSummaries(seg)
	seg.IndexSummaries = append(seg.IndexSummaries, pk)
	require.NoError(t, CheckSummaryPublication(before, CaptureSummaries(seg), -100))
	require.Error(t, CheckSummaryPublication(before, before, -100))
	flat.BuildId++
	require.Error(t, CheckSummaryPublication(before, CaptureSummaries(seg), -100))
	flat.BuildId--
	n++
	require.Error(t, CheckSummaryPublication(before, CaptureSummaries(seg), -100))
	seg.IndexSummaries = []*datapb.SegmentIndexSummary{pk}
	require.Error(t, CheckSummaryPublication(before, CaptureSummaries(seg), -100))
}

func TestFlatSummaryAcrossBuildThreshold(t *testing.T) {
	for _, rows := range []int64{1, 3, 1023, 1024, 1025, 4096} {
		const field, index = 101, 43
		flat := &datapb.SegmentIndexSummary{FieldId: field, IndexId: index, IndexType: "FLAT", BuildId: 7, NumRows: &rows}
		check := func() error { return CheckFlatSummary(flat, field, index, rows) }
		require.NoError(t, check())
		require.Error(t, CheckFlatSummary(nil, field, index, rows))
		require.Error(t, CheckFlatSummary(flat, 999, index, rows))
		require.Error(t, CheckFlatSummary(flat, field, index+1, rows))
		require.Error(t, CheckFlatSummary(flat, field, index, rows+1))
		flat.HasArtifact = true
		require.Error(t, check())
		flat.HasArtifact = false
		flat.IndexType = "HNSW"
		require.Error(t, check())
		flat.IndexType = "FLAT"
		flat.BuildId = 0
		require.Error(t, check())
	}
}
