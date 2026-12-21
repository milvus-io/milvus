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

package index

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// TestGetPKLookupIndexReadyMergedSource covers both read modes of
// GetPKLookupIndexReady: the legacy task map (SegmentIndexes) and the
// summary mode (segmentIndexSummaries merges completed summaries with
// retained tasks, newest build wins). The system PK lookup index is
// addressed by the deterministic negative IndexID -(pkFieldID) (design
// R1/R2).
func TestGetPKLookupIndexReadyMergedSource(t *testing.T) {
	const collectionID, segmentID, pkFieldID = 1, 3, 7
	const systemPKIndex = -pkFieldID

	newTasks := func() *typeutil.ConcurrentMap[int64, *typeutil.ConcurrentMap[int64, *model.SegmentIndex]] {
		return typeutil.NewConcurrentMap[int64, *typeutil.ConcurrentMap[int64, *model.SegmentIndex]]()
	}
	summaryStore := func(summaries ...*datapb.SegmentIndexSummary) metacache.MetaStore {
		store := metacache.NewMetaStore(nil)
		store.LoadSegments([]*datapb.SegmentInfo{{
			ID: segmentID, CollectionID: collectionID,
			ManifestHasIndex: true, IndexSummaries: summaries,
		}})
		return store
	}
	taskRow := func(state commonpb.IndexState, buildID int64, deleted bool) *model.SegmentIndex {
		return &model.SegmentIndex{
			CollectionID: collectionID, SegmentID: segmentID, IndexID: systemPKIndex,
			IndexType: "STL_SORT", IndexFileKeys: []string{"file"}, BuildID: buildID, IndexState: state, IsDeleted: deleted,
		}
	}

	t.Run("legacy task finished", func(t *testing.T) {
		im := &IndexMeta{SegmentIndexes: newTasks()}
		tasks := typeutil.NewConcurrentMap[int64, *model.SegmentIndex]()
		tasks.Insert(systemPKIndex, taskRow(commonpb.IndexState_Finished, 30, false))
		im.SegmentIndexes.Insert(segmentID, tasks)
		require.True(t, im.GetPKLookupIndexReady(collectionID, segmentID, pkFieldID))
	})

	t.Run("missing or mismatched artifact", func(t *testing.T) {
		for _, summary := range []*datapb.SegmentIndexSummary{
			{IndexId: systemPKIndex, FieldId: pkFieldID, BuildId: 30, IndexType: "STL_SORT"},
			{IndexId: systemPKIndex, FieldId: pkFieldID, BuildId: 30, IndexType: "INVERTED", HasArtifact: true},
			{IndexId: systemPKIndex, FieldId: pkFieldID + 1, BuildId: 30, IndexType: "STL_SORT", HasArtifact: true},
		} {
			im := &IndexMeta{SegmentIndexes: newTasks(), summarySource: summaryStore(summary)}
			require.False(t, im.GetPKLookupIndexReady(collectionID, segmentID, pkFieldID))
		}
	})
	t.Run("legacy task in progress", func(t *testing.T) {
		im := &IndexMeta{SegmentIndexes: newTasks()}
		tasks := typeutil.NewConcurrentMap[int64, *model.SegmentIndex]()
		tasks.Insert(systemPKIndex, taskRow(commonpb.IndexState_InProgress, 30, false))
		im.SegmentIndexes.Insert(segmentID, tasks)
		require.False(t, im.GetPKLookupIndexReady(collectionID, segmentID, pkFieldID))
	})

	t.Run("legacy task failed", func(t *testing.T) {
		im := &IndexMeta{SegmentIndexes: newTasks()}
		tasks := typeutil.NewConcurrentMap[int64, *model.SegmentIndex]()
		tasks.Insert(systemPKIndex, taskRow(commonpb.IndexState_Failed, 30, false))
		im.SegmentIndexes.Insert(segmentID, tasks)
		require.False(t, im.GetPKLookupIndexReady(collectionID, segmentID, pkFieldID))
	})

	t.Run("legacy deleted task", func(t *testing.T) {
		im := &IndexMeta{SegmentIndexes: newTasks()}
		tasks := typeutil.NewConcurrentMap[int64, *model.SegmentIndex]()
		tasks.Insert(systemPKIndex, taskRow(commonpb.IndexState_Finished, 30, true))
		im.SegmentIndexes.Insert(segmentID, tasks)
		require.False(t, im.GetPKLookupIndexReady(collectionID, segmentID, pkFieldID))
	})

	t.Run("summary finished", func(t *testing.T) {
		im := &IndexMeta{
			SegmentIndexes: newTasks(),
			summarySource: summaryStore(&datapb.SegmentIndexSummary{
				IndexType: "STL_SORT", HasArtifact: true, IndexId: systemPKIndex, FieldId: pkFieldID, BuildId: 30,
			}),
		}
		require.True(t, im.GetPKLookupIndexReady(collectionID, segmentID, pkFieldID))
	})

	t.Run("summary missing", func(t *testing.T) {
		im := &IndexMeta{
			SegmentIndexes: newTasks(),
			summarySource:  summaryStore(),
		}
		require.False(t, im.GetPKLookupIndexReady(collectionID, segmentID, pkFieldID))
	})

	t.Run("summary newer failed task wins", func(t *testing.T) {
		// A retained task at a newer build overrides the completed summary
		// (segmentIndexSummaries newest-build merge), so readiness must follow
		// the task's non-finished state.
		im := &IndexMeta{
			SegmentIndexes: newTasks(),
			summarySource: summaryStore(&datapb.SegmentIndexSummary{
				IndexType: "STL_SORT", HasArtifact: true, IndexId: systemPKIndex, FieldId: pkFieldID, BuildId: 30,
			}),
		}
		tasks := typeutil.NewConcurrentMap[int64, *model.SegmentIndex]()
		tasks.Insert(systemPKIndex, taskRow(commonpb.IndexState_Failed, 31, false))
		im.SegmentIndexes.Insert(segmentID, tasks)
		_, failed := im.GetPKLookupIndexFailure(collectionID, segmentID, pkFieldID)
		require.True(t, failed)
		require.False(t, im.GetPKLookupIndexReady(collectionID, segmentID, pkFieldID))
	})

	t.Run("summary older task keeps summary", func(t *testing.T) {
		im := &IndexMeta{
			SegmentIndexes: newTasks(),
			summarySource: summaryStore(&datapb.SegmentIndexSummary{
				IndexType: "STL_SORT", HasArtifact: true, IndexId: systemPKIndex, FieldId: pkFieldID, BuildId: 31,
			}),
		}
		tasks := typeutil.NewConcurrentMap[int64, *model.SegmentIndex]()
		tasks.Insert(systemPKIndex, taskRow(commonpb.IndexState_Failed, 30, false))
		im.SegmentIndexes.Insert(segmentID, tasks)
		_, failed := im.GetPKLookupIndexFailure(collectionID, segmentID, pkFieldID)
		require.False(t, failed)
		require.True(t, im.GetPKLookupIndexReady(collectionID, segmentID, pkFieldID))
	})

	t.Run("summary deleted task wins", func(t *testing.T) {
		im := &IndexMeta{
			SegmentIndexes: newTasks(),
			summarySource: summaryStore(&datapb.SegmentIndexSummary{
				IndexType: "STL_SORT", HasArtifact: true, IndexId: systemPKIndex, FieldId: pkFieldID, BuildId: 30,
			}),
		}
		tasks := typeutil.NewConcurrentMap[int64, *model.SegmentIndex]()
		tasks.Insert(systemPKIndex, taskRow(commonpb.IndexState_Finished, 31, true))
		im.SegmentIndexes.Insert(segmentID, tasks)
		require.False(t, im.GetPKLookupIndexReady(collectionID, segmentID, pkFieldID))
	})
}
