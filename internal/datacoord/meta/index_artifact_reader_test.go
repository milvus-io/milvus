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

package meta

import (
	"context"
	"path"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestReadCompletedIndexesUsesSelectedManifest(t *testing.T) {
	root := t.TempDir()
	base := path.Join(root, "insert_log/1/2/3")
	segment := &datapb.SegmentInfo{
		ID: 3, CollectionID: 1, PartitionID: 2,
		ManifestPath: packed.MarshalManifestPath(base, 7), ManifestHasIndex: true,
		IndexSummaries: []*datapb.SegmentIndexSummary{{IndexId: 4, FieldId: 100, BuildId: 99, HasArtifact: true, IndexVersion: 1}},
	}
	definitions := map[int64]*indexpb.IndexInfo{4: {FieldID: 100}}
	mt := &Meta{ChunkManager: storage.NewLocalChunkManager(objectstorage.RootPath(root))}
	entry := packed.ManifestIndexInfo{
		IndexID: 4, FieldID: 100, BuildID: 5, IndexVersion: 1, IndexName: "idx", IndexType: "HNSW",
		Path: path.Join(base, "_index/5/1"), IndexFileKeys: []string{"index"}, IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
	}
	entries := []packed.ManifestIndexInfo{entry, {IndexID: 99}}
	read := mockey.Mock(packed.GetManifestIndexInfosAsync).To(func(_ context.Context, _ *packed.ManifestIOContext, manifest string, _ *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
		require.Equal(t, segment.GetManifestPath(), manifest)
		return entries, nil
	}).Build()
	defer read.UnPatch()
	records, err := mt.ResolveSegmentIndexes(t.Context(), segment, nil, definitions)
	require.NoError(t, err)
	require.Len(t, records, 1)
	require.EqualValues(t, 5, records[4].BuildID)
	require.Equal(t, []string{"index"}, records[4].IndexFileKeys)
	for _, tc := range []struct {
		name    string
		buildID int64
		state   commonpb.IndexState
		deleted bool
		wins    bool
	}{
		{name: "older", buildID: 4, state: commonpb.IndexState_Finished},
		{name: "tied", buildID: 5, state: commonpb.IndexState_Finished, wins: true},
		{name: "newer", buildID: 6, state: commonpb.IndexState_Finished, wins: true},
		{name: "in progress", buildID: 6, state: commonpb.IndexState_InProgress},
		{name: "deleted", buildID: 6, state: commonpb.IndexState_Finished, deleted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &model.SegmentIndex{
				IndexID: 4, BuildID: tc.buildID, IndexState: tc.state,
				IsDeleted: tc.deleted, LegacyRowDomain: true, IndexFileKeys: []string{"catalog"},
			}
			records, err := mt.ResolveSegmentIndexes(t.Context(), segment, map[int64]*model.SegmentIndex{4: task, 99: {}}, definitions)
			require.NoError(t, err)
			require.Len(t, records, 1)
			if tc.wins {
				require.Same(t, task, records[4])
			} else {
				require.EqualValues(t, 5, records[4].BuildID)
				require.Equal(t, []string{"index"}, records[4].IndexFileKeys)
				require.False(t, records[4].LegacyRowDomain)
			}
		})
	}
	for _, tc := range []struct {
		name   string
		mutate func(*packed.ManifestIndexInfo)
	}{
		{name: "nonpositive build", mutate: func(e *packed.ManifestIndexInfo) { e.BuildID = 0 }},
		{name: "wrong field", mutate: func(e *packed.ManifestIndexInfo) { e.FieldID = 101 }},
		{name: "wrong prefix", mutate: func(e *packed.ManifestIndexInfo) { e.Path = "elsewhere" }},
		{name: "empty file list", mutate: func(e *packed.ManifestIndexInfo) { e.IndexFileKeys = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries = []packed.ManifestIndexInfo{entry}
			tc.mutate(&entries[0])
			_, err := mt.ResolveSegmentIndexes(t.Context(), segment, nil, definitions)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		})
	}
	entries = []packed.ManifestIndexInfo{entry, entry}
	_, err = mt.ResolveSegmentIndexes(t.Context(), segment, nil, definitions)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = mt.ResolveSegmentIndexes(t.Context(), &datapb.SegmentInfo{ID: 3, ManifestHasIndex: true}, nil, definitions)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	before := read.Times()
	_, err = mt.ResolveSegmentIndexes(t.Context(), segment, nil, nil)
	require.NoError(t, err)
	require.Equal(t, before, read.Times())
	read.UnPatch()
	failed := mockey.Mock(packed.GetManifestIndexInfosAsync).Return(nil, merr.ErrServiceUnavailable).Build()
	defer failed.UnPatch()
	_, err = mt.ResolveSegmentIndexes(t.Context(), segment, nil, definitions)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
}
