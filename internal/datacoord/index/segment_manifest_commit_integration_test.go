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

package index

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// TestCommitSegmentManifestPublishesIndexTaskAtomically proves the index task
// record and the manifest pointer that publishes its artifact land in one
// catalog transaction, and that in-memory index metadata is installed only
// after that write.
func manifestIndexEntryForCommitTest(t *testing.T, m *meta.Meta, indexMeta *IndexMeta, segmentID, buildID int64, taskInfo *workerpb.IndexTaskInfo) packed.ManifestIndexInfo {
	t.Helper()
	if m.ChunkManager == nil {
		m.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/milvus"))
	}
	segIdx, ok := indexMeta.GetIndexJob(buildID)
	require.True(t, ok)
	finished, err := indexMeta.buildFinishedSegmentIndex(segIdx, taskInfo)
	require.NoError(t, err)
	entry, err := meta.BuildManifestIndexInfo(m, m.GetSegment(context.Background(), segmentID), finished)
	require.NoError(t, err)
	// These focused commit tests do not load collection/index definitions; the
	// task-owned fields above are the contract under test.
	entry.ColumnName = "field"
	entry.IndexName = "index"
	entry.IndexType = "HNSW"
	return entry
}

func TestCommitSegmentManifestPublishesIndexTaskAtomically(t *testing.T) {
	t.Run("writes disabled", func(t *testing.T) { testCommitSegmentManifestIndexPublication(t, false) })
	t.Run("writes enabled", func(t *testing.T) { testCommitSegmentManifestIndexPublication(t, true) })
}

func testCommitSegmentManifestIndexPublication(t *testing.T, writeToManifest bool) {
	meta.WithSegmentIndexManifestWrites(t, writeToManifest)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const (
		collectionID = int64(1)
		partitionID  = int64(10)
		segmentID    = int64(210)
		indexID      = int64(101)
		buildID      = int64(102)
	)
	basePath := "/tmp/milvus/insert_log/1/10/210"
	oldManifest := packed.MarshalManifestPath(basePath, 3)
	newManifest := packed.MarshalManifestPath(basePath, 4)

	mt, dm, err := NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	require.True(t, dm.IndexMeta.UsesSegmentSummaries())

	require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             segmentID,
		CollectionID:   collectionID,
		PartitionID:    partitionID,
		State:          commonpb.SegmentState_Flushed,
		Level:          datapb.SegmentLevel_L1,
		InsertChannel:  "index-publication-vchannel",
		NumOfRows:      4096,
		StorageVersion: storage.StorageV3,
		ManifestPath:   oldManifest,
	})))
	manager, err := dataview.RecoverManager(ctx, mt.Catalog, func(context.Context, int64) (bool, error) { return true, nil }, mt.LoadableProjection, nil, nil)
	require.NoError(t, err)
	mt.DataViewManager = manager
	loadable, err := mt.LoadableProjection(ctx, collectionID, nil)
	require.NoError(t, err)
	_, err = manager.OnBootstrapCollection(ctx, dataview.BootstrapCollectionDataViewEvent{CollectionID: collectionID, VChannels: []string{"index-publication-vchannel"}, Segments: loadable})
	require.NoError(t, err)
	previous, err := manager.Latest(ctx, collectionID)
	require.NoError(t, err)
	defer previous.Deref()
	require.NoError(t, dm.IndexMeta.AddSegmentIndex(context.Background(), &model.SegmentIndex{
		CollectionID:          collectionID,
		PartitionID:           partitionID,
		SegmentID:             segmentID,
		IndexID:               indexID,
		BuildID:               buildID,
		IndexVersion:          4,
		IndexState:            commonpb.IndexState_InProgress,
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
	}))

	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, updates *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			// The transaction opens at the segment's currently published
			// revision, not at whatever revision the build was issued against.
			require.Equal(t, oldManifest, baseManifest)
			require.Len(t, updates.Indexes, 1)
			require.EqualValues(t, indexID, updates.Indexes[0].IndexID)
			return meta.MockManifestUpdateResult(newManifest, updates), nil
		},
	).Build()
	defer commit.UnPatch()

	taskInfo := &workerpb.IndexTaskInfo{
		BuildID:               buildID,
		State:                 commonpb.IndexState_Finished,
		IndexFileKeys:         []string{"0", "1"},
		SerializedSize:        2000,
		MemSize:               3000,
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
	}
	entry := manifestIndexEntryForCommitTest(t, mt, dm.IndexMeta, segmentID, buildID, taskInfo)
	request := meta.SegmentManifestCommit{
		SegmentID:     segmentID,
		StorageConfig: &indexpb.StorageConfig{},
		Mutation: meta.ManifestMutation{
			Type:    meta.ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{entry}},
		},
		CatalogMutation: meta.SegmentCatalogMutation{
			SegmentIndexes: []meta.SegmentIndexMutation{{
				Type:         meta.SegmentIndexUpsert,
				BuildID:      buildID,
				FinishedTask: taskInfo,
			}},
		},
	}
	failCatalog := mockey.Mock((*datacoord.Catalog).UpdateAtomic).Return(merr.ErrServiceUnavailable).Build()
	defer failCatalog.UnPatch()
	require.ErrorIs(t, mt.CommitSegmentManifest(ctx, request), merr.ErrServiceUnavailable)
	require.Equal(t, oldManifest, mt.GetSegment(ctx, segmentID).GetManifestPath())
	require.Empty(t, mt.GetSegment(ctx, segmentID).GetIndexSummaries())
	pending, exists := dm.IndexMeta.GetIndexJob(buildID)
	require.True(t, exists)
	require.Equal(t, commonpb.IndexState_InProgress, pending.IndexState)
	pendingRows, err := metastore.ListSegmentIndexes(ctx, mt.Catalog, collectionID)
	require.NoError(t, err)
	require.Len(t, pendingRows, 1)
	require.Equal(t, commonpb.IndexState_InProgress, pendingRows[0].IndexState)
	failedSegments, err := metastore.ListSegments(ctx, mt.Catalog, collectionID, "")
	require.NoError(t, err)
	require.Len(t, failedSegments, 1)
	require.Equal(t, oldManifest, failedSegments[0].GetManifestPath())
	require.Empty(t, failedSegments[0].GetIndexSummaries())
	failCatalog.UnPatch()
	require.NoError(t, mt.CommitSegmentManifest(ctx, request))

	require.Equal(t, newManifest, mt.GetSegment(context.Background(), segmentID).GetManifestPath())
	require.True(t, mt.GetSegment(context.Background(), segmentID).GetManifestHasIndex())
	persistedSegments, err := metastore.ListSegments(context.Background(), mt.Catalog, collectionID, "")
	require.NoError(t, err)
	require.Len(t, persistedSegments, 1)
	require.True(t, persistedSegments[0].GetManifestHasIndex())
	finishedRows, err := metastore.ListSegmentIndexes(ctx, mt.Catalog, collectionID)
	require.NoError(t, err)
	require.Empty(t, finishedRows)
	require.Len(t, persistedSegments[0].GetIndexSummaries(), 1)
	require.Len(t, mt.GetSegment(ctx, segmentID).GetIndexSummaries(), 1)
	summary := persistedSegments[0].GetIndexSummaries()[0]
	require.EqualValues(t, buildID, summary.GetBuildId())
	require.EqualValues(t, indexID, summary.GetIndexId())
	require.EqualValues(t, 2000, summary.GetSerializedSize())
	require.True(t, summary.GetHasArtifact())
	require.False(t, dm.IndexMeta.HasBuildInfo(buildID))
	require.Zero(t, dm.IndexMeta.SegmentIndexes.Len())
	published, exists := dm.IndexMeta.GetSegmentIndexSummary(segmentID, buildID)
	require.True(t, exists)
	require.True(t, published.HasArtifact)

	// The same physical-index commit must drive a new DataView even though
	// SegmentID and SchemaVersion did not change. Retained Views keep revision 3.
	require.Eventually(t, func() bool {
		next, err := manager.Latest(ctx, collectionID)
		if err != nil || next == nil {
			return false
		}
		defer next.Deref()
		return next.Version().GetStreamingVersion() == previous.Version().GetStreamingVersion() &&
			next.Version().GetCompactVersion() == previous.Version().GetCompactVersion()+1 &&
			next.DataView().GetShards()[0].GetPartitions()[0].GetSegmentManifestVersions()[0] == 4
	}, 5*time.Second, time.Millisecond)
	require.EqualValues(t, 3, previous.DataView().GetShards()[0].GetPartitions()[0].GetSegmentManifestVersions()[0])
}

// The manifest entry is assembled before CommitSegmentManifest takes the
// build lock. If the task is reset in that window, publishing the old entry
// would pair the manifest with a newer SegmentIndex projection. Reject the
// stale entry before creating any manifest revision.
func TestCommitSegmentManifestRejectsStaleIndexTaskProjection(t *testing.T) {
	const (
		collectionID = int64(1)
		partitionID  = int64(10)
		segmentID    = int64(218)
		indexID      = int64(103)
		buildID      = int64(104)
	)
	basePath := "/tmp/milvus/insert_log/1/10/218"
	oldManifest := packed.MarshalManifestPath(basePath, 3)

	mt, dm, err := NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             segmentID,
		CollectionID:   collectionID,
		PartitionID:    partitionID,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   oldManifest,
	})))
	require.NoError(t, dm.IndexMeta.AddSegmentIndex(context.Background(), &model.SegmentIndex{
		CollectionID:          collectionID,
		PartitionID:           partitionID,
		SegmentID:             segmentID,
		IndexID:               indexID,
		BuildID:               buildID,
		IndexVersion:          4,
		IndexState:            commonpb.IndexState_InProgress,
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
	}))

	taskInfo := &workerpb.IndexTaskInfo{
		BuildID:               buildID,
		State:                 commonpb.IndexState_Finished,
		IndexFileKeys:         []string{"0"},
		SerializedSize:        100,
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
	}
	entry := manifestIndexEntryForCommitTest(t, mt, dm.IndexMeta, segmentID, buildID, taskInfo)

	// Simulate a reset after the caller built entry. The same build ID now has
	// a newer task version, which must not be represented by the old artifact.
	require.NoError(t, dm.IndexMeta.UpdateVersion(buildID, 1000))

	manifestCalls := 0
	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig, *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			manifestCalls++
			return meta.MockManifestUpdateResult(packed.MarshalManifestPath(basePath, 4), nil), nil
		},
	).Build()
	defer commit.UnPatch()

	err = mt.CommitSegmentManifest(context.Background(), meta.SegmentManifestCommit{
		SegmentID:     segmentID,
		StorageConfig: &indexpb.StorageConfig{},
		Mutation: meta.ManifestMutation{
			Type:    meta.ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{entry}},
		},
		CatalogMutation: meta.SegmentCatalogMutation{
			SegmentIndexes: []meta.SegmentIndexMutation{{
				Type:         meta.SegmentIndexUpsert,
				BuildID:      buildID,
				FinishedTask: taskInfo,
			}},
		},
	})
	require.Error(t, err)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Zero(t, manifestCalls)
	require.Equal(t, oldManifest, mt.GetSegment(context.Background(), segmentID).GetManifestPath())
	current, ok := dm.IndexMeta.GetIndexJob(buildID)
	require.True(t, ok)
	require.EqualValues(t, 5, current.IndexVersion)
	require.Equal(t, commonpb.IndexState_InProgress, current.IndexState)
}

// A worker result for a task that was deleted mid-flight must not advance the
// pointer: publishing it would strand a manifest index entry with no
// SegmentIndex record to drive its GC.
func TestCommitSegmentManifestDiscardsResultForDeletedIndexTask(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/211"
	oldManifest := packed.MarshalManifestPath(basePath, 3)
	mt, _, err := NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             211,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   oldManifest,
	})))

	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).
		Return(meta.MockManifestUpdateResult(packed.MarshalManifestPath(basePath, 4), nil), nil).Build()
	defer commit.UnPatch()

	require.NoError(t, mt.CommitSegmentManifest(context.Background(), meta.SegmentManifestCommit{
		SegmentID:     211,
		StorageConfig: &indexpb.StorageConfig{},
		Mutation: meta.ManifestMutation{
			Type:    meta.ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{{IndexID: 1, BuildID: 999}}},
		},
		CatalogMutation: meta.SegmentCatalogMutation{
			SegmentIndexes: []meta.SegmentIndexMutation{{
				Type:    meta.SegmentIndexUpsert,
				BuildID: 999,
				FinishedTask: &workerpb.IndexTaskInfo{
					BuildID: 999,
					State:   commonpb.IndexState_Finished,
				},
			}},
		},
	}))
	require.Equal(t, oldManifest, mt.GetSegment(context.Background(), 211).GetManifestPath())
}

// The GC counterpart of the index-task commit: the revision that retracts an
// index artifact and the removal of the SegmentIndex record claiming it must
// become visible together, so a reader can never load an index whose artifact
// the published manifest no longer carries.
func TestCommitSegmentManifestRemovesSegmentIndexWithRetraction(t *testing.T) {
	const (
		collectionID = int64(1)
		partitionID  = int64(10)
		segmentID    = int64(214)
		indexID      = int64(700)
		buildID      = int64(701)
	)
	basePath := "/tmp/milvus/insert_log/1/10/214"
	oldManifest := packed.MarshalManifestPath(basePath, 3)
	newManifest := packed.MarshalManifestPath(basePath, 4)

	mt, dm, err := NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:               segmentID,
		CollectionID:     collectionID,
		PartitionID:      partitionID,
		State:            commonpb.SegmentState_Flushed,
		StorageVersion:   storage.StorageV3,
		ManifestPath:     oldManifest,
		ManifestHasIndex: true,
	})))
	require.NoError(t, dm.IndexMeta.AddSegmentIndex(context.Background(), &model.SegmentIndex{
		CollectionID:  collectionID,
		PartitionID:   partitionID,
		SegmentID:     segmentID,
		IndexID:       indexID,
		BuildID:       buildID,
		IndexVersion:  1,
		IndexState:    commonpb.IndexState_Finished,
		IndexFileKeys: []string{"0"},
	}))

	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, updates *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			require.Equal(t, oldManifest, baseManifest)
			require.Len(t, updates.DropIndexes, 1)
			require.EqualValues(t, indexID, updates.DropIndexes[0].IndexID)
			return meta.MockManifestUpdateResult(newManifest, updates), nil
		},
	).Build()
	defer commit.UnPatch()
	read := mockey.Mock(packed.GetManifestIndexInfosAsync).Return(nil, merr.ErrServiceInternal).Build()
	defer read.UnPatch()
	defer func() { require.Zero(t, read.Times(), "use the commit result without reopening its manifest") }()

	require.NoError(t, mt.CommitSegmentManifest(context.Background(), meta.SegmentManifestCommit{
		SegmentID:     segmentID,
		StorageConfig: &indexpb.StorageConfig{},
		Mutation: meta.ManifestMutation{
			Type: meta.ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{
				DropIndexes: []packed.DropIndexEntry{{IndexID: indexID, ExpectedBuildID: buildID}},
			},
		},
		CatalogMutation: meta.SegmentCatalogMutation{
			SegmentIndexes: []meta.SegmentIndexMutation{{
				Type:    meta.SegmentIndexRemove,
				BuildID: buildID,
			}},
		},
	}))

	require.Equal(t, newManifest, mt.GetSegment(context.Background(), segmentID).GetManifestPath())
	require.False(t, mt.GetSegment(context.Background(), segmentID).GetManifestHasIndex(),
		"a verified empty revision clears the recovery marker atomically")
	_, ok := dm.IndexMeta.GetIndexJob(buildID)
	require.False(t, ok)
	require.Empty(t, dm.IndexMeta.GetSegmentIndexSummaries(collectionID, segmentID))
}

// A removal whose record is already gone is not an error: the record's absence
// is the mutation's intended end state, and the manifest may still carry the
// entry an earlier interrupted attempt failed to retract. Publish anyway.
func TestCommitSegmentManifestRemovesMissingSegmentIndexStillPublishes(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/215"
	oldManifest := packed.MarshalManifestPath(basePath, 3)
	newManifest := packed.MarshalManifestPath(basePath, 4)

	mt, _, err := NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             215,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   oldManifest,
	})))

	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).Return(meta.MockManifestUpdateResult(newManifest, nil), nil).Build()
	defer commit.UnPatch()

	require.NoError(t, mt.CommitSegmentManifest(context.Background(), meta.SegmentManifestCommit{
		SegmentID:     215,
		StorageConfig: &indexpb.StorageConfig{},
		Mutation: meta.ManifestMutation{
			Type: meta.ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{
				DropIndexes: []packed.DropIndexEntry{{IndexID: 800, ExpectedBuildID: 801}},
			},
		},
		CatalogMutation: meta.SegmentCatalogMutation{
			SegmentIndexes: []meta.SegmentIndexMutation{{Type: meta.SegmentIndexRemove, BuildID: 801}},
		},
	}))
	require.Equal(t, newManifest, mt.GetSegment(context.Background(), 215).GetManifestPath())
}

// The mutation is the framework's only SegmentIndex contract, so its shape is
// validated before any manifest I/O rather than producing a half-applied
// commit.
func TestCommitSegmentManifestRejectsMalformedSegmentIndexMutation(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/216"
	newMeta := func(t *testing.T) *meta.Meta {
		m, _, err := NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		require.NoError(t, m.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:             216,
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 3),
		})))
		return m
	}

	cases := []struct {
		name     string
		mutation *meta.SegmentIndexMutation
	}{
		{"no build ID", &meta.SegmentIndexMutation{Type: meta.SegmentIndexUpsert, FinishedTask: &workerpb.IndexTaskInfo{}}},
		{"unknown type", &meta.SegmentIndexMutation{BuildID: 1}},
		{"upsert without task", &meta.SegmentIndexMutation{Type: meta.SegmentIndexUpsert, BuildID: 1}},
		{"upsert with mismatched task", &meta.SegmentIndexMutation{
			Type: meta.SegmentIndexUpsert, BuildID: 1,
			FinishedTask: &workerpb.IndexTaskInfo{BuildID: 2},
		}},
		{"removal with task", &meta.SegmentIndexMutation{
			Type: meta.SegmentIndexRemove, BuildID: 1,
			FinishedTask: &workerpb.IndexTaskInfo{BuildID: 1},
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := newMeta(t)
			commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).
				Return(meta.MockManifestUpdateResult(packed.MarshalManifestPath(basePath, 4), nil), nil).Build()
			defer commit.UnPatch()

			err := m.CommitSegmentManifest(context.Background(), meta.SegmentManifestCommit{
				SegmentID:       216,
				StorageConfig:   &indexpb.StorageConfig{},
				Mutation:        meta.ManifestMutation{Type: meta.ManifestMutationCommitUpdates, Updates: &packed.ManifestUpdates{}},
				CatalogMutation: meta.SegmentCatalogMutation{SegmentIndexes: []meta.SegmentIndexMutation{*tc.mutation}},
			})
			require.Error(t, err)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			// The pointer must not have advanced.
			require.Equal(t, packed.MarshalManifestPath(basePath, 3),
				m.GetSegment(context.Background(), 216).GetManifestPath())
		})
	}
}

// After successful manifest publication, that revision is the sole record of
// the finished artifact - which is the migration's end state. The commit must
// then carry no SegmentIndex upsert,
// but it must carry a SegmentIndex *delete*: a row for this buildID may
// pre-date the switch flipping on, and leaving it would let the next boot's
// etcd-wins dedup resurrect a non-terminal state over the manifest's Finished
// entry. indexMeta's in-memory view still completes the task.
func TestCommitSegmentManifestRetiresIndexEtcdRowWhenGated(t *testing.T) {
	meta.WithSegmentIndexManifestWrites(t, true)

	const (
		collectionID = int64(1)
		partitionID  = int64(10)
		segmentID    = int64(217)
		indexID      = int64(900)
		buildID      = int64(901)
	)
	basePath := "/tmp/milvus/insert_log/1/10/217"
	newManifest := packed.MarshalManifestPath(basePath, 4)

	mt, dm, err := NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             segmentID,
		CollectionID:   collectionID,
		PartitionID:    partitionID,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath(basePath, 3),
	})))
	require.NoError(t, dm.IndexMeta.AddSegmentIndex(context.Background(), &model.SegmentIndex{
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
		CollectionID:          collectionID,
		PartitionID:           partitionID,
		SegmentID:             segmentID,
		IndexID:               indexID,
		BuildID:               buildID,
		IndexVersion:          1,
		IndexState:            commonpb.IndexState_InProgress,
	}))

	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).Return(meta.MockManifestUpdateResult(newManifest, nil), nil).Build()
	defer commit.UnPatch()

	var actionCount int
	var indexDeletes int
	update := mockey.Mock((*datacoord.Catalog).UpdateAtomic).To(
		func(_ *datacoord.Catalog, _ context.Context, actions ...metastore.UpdateAction) error {
			actionCount = len(actions)
			for _, action := range actions {
				segIdx, ok := action.Entry.(*model.SegmentIndex)
				if !ok {
					continue
				}
				switch action.Type {
				case metastore.ActionDelete:
					indexDeletes++
					assert.Equal(t, buildID, segIdx.BuildID)
				default:
					t.Fatal("a manifest-published finished index must retire its etcd task row")
				}
			}
			return nil
		},
	).Build()
	defer update.UnPatch()

	taskInfo := &workerpb.IndexTaskInfo{
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
		BuildID:               buildID,
		State:                 commonpb.IndexState_Finished,
		IndexFileKeys:         []string{"0"},
		SerializedSize:        100,
	}
	entry := manifestIndexEntryForCommitTest(t, mt, dm.IndexMeta, segmentID, buildID, taskInfo)
	require.NoError(t, mt.CommitSegmentManifest(context.Background(), meta.SegmentManifestCommit{
		SegmentID:     segmentID,
		StorageConfig: &indexpb.StorageConfig{},
		Mutation: meta.ManifestMutation{
			Type:    meta.ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{entry}},
		},
		CatalogMutation: meta.SegmentCatalogMutation{
			SegmentIndexes: []meta.SegmentIndexMutation{{
				Type:         meta.SegmentIndexUpsert,
				BuildID:      buildID,
				FinishedTask: taskInfo,
			}},
		},
	}))

	assert.Equal(t, 2, actionCount, "the segment record plus the retiring index delete")
	assert.Equal(t, 1, indexDeletes, "any pre-switch etcd row must be retired in the same transaction")
	assert.Equal(t, newManifest, mt.GetSegment(context.Background(), segmentID).GetManifestPath())
	require.False(t, dm.IndexMeta.HasBuildInfo(buildID))
	published, ok := dm.IndexMeta.GetSegmentIndexSummary(segmentID, buildID)
	require.True(t, ok)
	assert.Equal(t, commonpb.IndexState_Finished, published.IndexState)
	assert.True(t, published.HasArtifact)
}

// Regression test for a stall between the manifest commit and every index DDL.
//
// Index DDL takes indexMeta.fieldIndexLock's write side to install field index
// definitions. The commit installs its staged SegmentIndex mutations under the
// segment writer lock, so it must never wait for that lock: sync.RWMutex is
// writer-preferring, and a commit parked on it with the writer lock held stalls
// every writer of the segment. The install updates indexMeta's memory-only task
// counters, and the stored-index-size gauge is published from them without the
// lock, so the whole commit completes while the lock is held.
func TestCommitSegmentManifestDoesNotWaitForIndexDDL(t *testing.T) {
	meta.WithSegmentIndexManifestWrites(t, true)
	meta.NewFakeManifestStore(t)
	ctx := context.TODO()

	catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	m, mDomains := BootMetaForRestart(t, catalog, meta.RestartCollID)
	SeedRestartTask(t, m, mDomains.IndexMeta)

	segIdx, ok := mDomains.IndexMeta.GetIndexJob(meta.RestartBuildID)
	require.True(t, ok)
	finished, err := mDomains.IndexMeta.buildFinishedSegmentIndex(segIdx, &workerpb.IndexTaskInfo{
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
		BuildID:               meta.RestartBuildID,
		State:                 commonpb.IndexState_Finished,
		IndexFileKeys:         []string{"0", "1"},
	})
	require.NoError(t, err)
	entry, err := meta.BuildManifestIndexInfo(m, m.GetSegment(ctx, meta.RestartSegID), finished)
	require.NoError(t, err)
	baseManifest := m.GetSegment(ctx, meta.RestartSegID).GetManifestPath()

	// Stand in for an index DDL installing definitions.
	mDomains.IndexMeta.fieldIndexLock.Lock()

	committed := make(chan error, 1)
	go func() {
		committed <- m.CommitSegmentManifest(ctx, meta.SegmentManifestCommit{
			SegmentID:     meta.RestartSegID,
			StorageConfig: &indexpb.StorageConfig{},
			Mutation: meta.ManifestMutation{
				Type:    meta.ManifestMutationCommitUpdates,
				Updates: &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{entry}},
			},
			CatalogMutation: meta.SegmentCatalogMutation{
				SegmentIndexes: []meta.SegmentIndexMutation{{
					Type:    meta.SegmentIndexUpsert,
					BuildID: meta.RestartBuildID,
					FinishedTask: &workerpb.IndexTaskInfo{
						IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
						BuildID:               meta.RestartBuildID,
						State:                 commonpb.IndexState_Finished,
						IndexFileKeys:         []string{"0", "1"},
					},
				}},
			},
		})
	}()

	select {
	case err = <-committed:
		mDomains.IndexMeta.fieldIndexLock.Unlock()
	case <-time.After(10 * time.Second):
		mDomains.IndexMeta.fieldIndexLock.Unlock()
		<-committed
		t.Fatal("commit waited on the field index lock")
	}
	require.NoError(t, err)
	assert.NotEqual(t, baseManifest, m.GetSegment(ctx, meta.RestartSegID).GetManifestPath(),
		"publication must complete while index DDL holds the field index lock")
}

// Regression test for a stall between the manifest commit and a Prometheus
// scrape. A scrape holds the stored-index-size gauge vector's read lock while it
// sends series, and creating or deleting a series waits for it, so a gauge write
// under the segment writer lock would stall every writer of the segment for the
// length of the scrape. The commit publishes the gauge only after the writer lock
// is released.
func TestCommitSegmentManifestPublishesIndexSizeOutsideSegmentLock(t *testing.T) {
	meta.WithSegmentIndexManifestWrites(t, true)
	meta.NewFakeManifestStore(t)
	ctx := context.TODO()

	catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	m, mDomains := BootMetaForRestart(t, catalog, meta.RestartCollID)
	SeedRestartTask(t, m, mDomains.IndexMeta)
	baseManifest := m.GetSegment(ctx, meta.RestartSegID).GetManifestPath()

	metrics.DataCoordStoredIndexFilesSize.Reset()
	t.Cleanup(metrics.DataCoordStoredIndexFilesSize.Reset)
	release := holdStoredIndexSizeScrape(t)

	// Publishing the finished task creates the collection's series.
	segIdx, ok := mDomains.IndexMeta.GetIndexJob(meta.RestartBuildID)
	require.True(t, ok)
	it := NewIndexBuildTask(segIdx, 1, m, mDomains.IndexMeta, nil, nil, nil)
	committed := make(chan error, 1)
	go func() {
		committed <- it.SetJobInfo(&workerpb.IndexTaskInfo{
			BuildID:               meta.RestartBuildID,
			State:                 commonpb.IndexState_Finished,
			IndexFileKeys:         []string{"0", "1"},
			SerializedSize:        4096,
			IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
		})
	}()

	require.Eventually(t, func() bool {
		if !m.GetSegmentLocks().TryLock(meta.RestartSegID) {
			return false
		}
		defer m.GetSegmentLocks().Unlock(meta.RestartSegID)
		return m.GetSegment(ctx, meta.RestartSegID).GetManifestPath() != baseManifest
	}, 10*time.Second, time.Millisecond, "commit held the segment writer lock while its gauge write waited for the scrape")
	require.Empty(t, committed, "the gauge write must wait for the scrape")
	release()
	require.NoError(t, <-committed)
	require.Equal(t, map[int64]int64{meta.RestartCollID: 4096}, storedIndexSizeSeries(t))
}

func TestCommitSegmentManifestAddsColumnWithoutRetractingSummaries(t *testing.T) {
	ctx := t.Context()
	mt, _, err := NewMemoryMetaWithIndex(t)
	require.NoError(t, err)

	root := t.TempDir()
	basePath := filepath.Join(root, "insert_log", "1", "10", "210")
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	columnGroup := func(field, file string) packed.ColumnGroupEntry {
		return packed.ColumnGroupEntry{
			Columns: []string{field},
			Format:  "parquet",
			Files: []packed.ColumnGroupFileEntry{{
				Path: filepath.Join(basePath, "_data", file), EndIndex: 1,
			}},
		}
	}
	artifact := packed.ManifestIndexInfo{
		ColumnName: "indexed_field", FieldID: 100, IndexID: 200, BuildID: 300, IndexVersion: 1, NumRows: 1,
		IndexName: "idx", IndexType: "HNSW", Path: "300/1", IndexFileKeys: []string{"index"},
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
	}
	original, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(basePath, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{
		ColumnGroups: []packed.ColumnGroupEntry{columnGroup("100", "original.parquet")},
		Indexes:      []packed.ManifestIndexInfo{artifact},
	})
	require.NoError(t, err)
	summaries := []*datapb.SegmentIndexSummary{
		{FieldId: 100, IndexId: 200, BuildId: 300, IndexVersion: 1, HasArtifact: true},
		// A small segment can complete a build without artifacts before its
		// new column is materialized. Adding the column does not add rows.
		{FieldId: 101, IndexId: 201, BuildId: 301, IndexVersion: 1},
	}
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 210, CollectionID: 1, PartitionID: 10, State: commonpb.SegmentState_Flushed, NumOfRows: 1,
		StorageVersion: storage.StorageV3, ManifestPath: original, ManifestHasIndex: true, IndexSummaries: summaries,
	})))
	require.NoError(t, mt.CommitSegmentManifest(ctx, meta.SegmentManifestCommit{
		SegmentID: 210, StorageConfig: cfg,
		Mutation: meta.ManifestMutation{
			Type: meta.ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{
				ColumnGroups: []packed.ColumnGroupEntry{columnGroup("101", "added.parquet")},
			},
		},
	}))
	segment := mt.GetSegment(ctx, 210)
	require.NotEqual(t, original, segment.GetManifestPath())
	require.True(t, segment.GetManifestHasIndex())
	require.Equal(t, summaries, segment.GetIndexSummaries())
	fields, err := packed.GetManifestFieldIDs(segment.GetManifestPath(), cfg)
	require.NoError(t, err)
	require.Contains(t, fields, int64(101))
	indexes, err := packed.GetManifestIndexInfos(segment.GetManifestPath(), cfg)
	require.NoError(t, err)
	require.Len(t, indexes, 1)
	require.Equal(t, artifact.BuildID, indexes[0].BuildID)
}

func TestSummaryModeLateCompletionRetiresOnlyObsoleteBuild(t *testing.T) {
	testSummaryModeLateCompletion(t, false)
}

func TestSummaryModeColumnReplacementRetiresSupersededBuilds(t *testing.T) {
	testSummaryModeLateCompletion(t, true)
}

func testSummaryModeLateCompletion(t *testing.T, replaceColumn bool) {
	t.Helper()
	ctx := t.Context()
	mt, dm, err := NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	require.NoError(t, dm.IndexMeta.UseSegmentSummaries(mt.MetaStore))
	require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{CollectionID: 1, IndexID: 10, FieldID: 100, IndexName: "idx"}))
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cfgMock := mockey.Mock(meta.CreateStorageConfig).Return(cfg).Build()
	defer cfgMock.UnPatch()
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(root))
	mt.MetaStore.PutCollection(&meta.CollectionInfo{ID: 1, Schema: &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "indexed_field"}},
	}})
	basePath := filepath.Join(root, "insert_log", "1", "2", "3")
	pathVersion := indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED
	columnGroup := func(file string) packed.ColumnGroupEntry {
		return packed.ColumnGroupEntry{
			Columns: []string{"100"},
			Format:  "parquet",
			Files:   []packed.ColumnGroupFileEntry{{Path: filepath.Join(basePath, "_data", file), EndIndex: 10}},
		}
	}
	manifest, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(basePath, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{
		ColumnGroups: []packed.ColumnGroupEntry{columnGroup("original.parquet")},
	})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 3, CollectionID: 1, PartitionID: 2, StorageVersion: storage.StorageV3, State: commonpb.SegmentState_Flushed,
		ManifestPath: manifest, NumOfRows: 10,
	})))
	newTask := func(buildID int64) *indexBuildTask {
		require.NoError(t, dm.IndexMeta.AddSegmentIndex(ctx, &model.SegmentIndex{
			SegmentID: 3, CollectionID: 1, PartitionID: 2, IndexID: 10, BuildID: buildID, IndexVersion: 1, NumRows: 10,
			IndexState: commonpb.IndexState_InProgress, IndexStorePathVersion: pathVersion, IndexType: "HNSW",
		}))
		record, ok := dm.IndexMeta.GetIndexJob(buildID)
		require.True(t, ok)
		return NewIndexBuildTask(record, 1, mt, dm.IndexMeta, nil, nil, nil)
	}
	lateArtifact := newTask(19)
	lateEmpty := newTask(20)
	newer := newTask(21)
	complete := func(task *indexBuildTask, keys []string, size uint64) error {
		return task.SetJobInfo(&workerpb.IndexTaskInfo{
			BuildID: task.BuildID, State: commonpb.IndexState_Finished, IndexFileKeys: keys,
			SerializedSize: size, MemSize: size * 4, IndexStorePathVersion: pathVersion,
		})
	}
	require.NoError(t, complete(newer, []string{"new.bin"}, 64))
	before := mt.GetSegment(ctx, 3)
	require.EqualValues(t, 21, before.GetIndexSummaries()[0].GetBuildId())
	if replaceColumn {
		require.True(t, dm.IndexMeta.HasBuildInfo(lateArtifact.BuildID))
		require.True(t, dm.IndexMeta.HasBuildInfo(lateEmpty.BuildID))
		recovered, err := NewIndexMeta(ctx, mt.Catalog, []int64{1})
		require.NoError(t, err)
		var recoveredIDs []int64
		for _, summary := range recovered.GetAllSegmentIndexSummaries(3) {
			recoveredIDs = append(recoveredIDs, summary.BuildID)
		}
		require.ElementsMatch(t, []int64{lateArtifact.BuildID, lateEmpty.BuildID}, recoveredIDs)
		require.NoError(t, mt.CommitSegmentManifest(ctx, meta.SegmentManifestCommit{
			SegmentID: 3, StorageConfig: cfg, InspectedManifest: before.GetManifestPath(),
			Mutation: meta.ManifestMutation{Type: meta.ManifestMutationCommitUpdates, Updates: &packed.ManifestUpdates{
				DropColumns:  []string{"100"},
				ColumnGroups: []packed.ColumnGroupEntry{columnGroup("replacement.parquet")},
			}},
		}))
		before = mt.GetSegment(ctx, 3)
		require.Empty(t, before.GetIndexSummaries())
		require.False(t, before.GetManifestHasIndex())
	}
	dm.IndexMeta.taskCounts.mu.Lock()
	sizeBefore := dm.IndexMeta.taskCounts.activeSizes[1]
	dm.IndexMeta.taskCounts.mu.Unlock()
	if replaceColumn {
		require.Zero(t, sizeBefore)
	} else {
		require.EqualValues(t, 64, sizeBefore)
	}
	require.NoError(t, complete(lateArtifact, []string{"old.bin"}, 32))
	require.Equal(t, before.GetManifestPath(), mt.GetSegment(ctx, 3).GetManifestPath(), "a late artifact must not advance the manifest")
	require.NoError(t, complete(lateEmpty, nil, 0))
	for _, task := range []*indexBuildTask{lateArtifact, lateEmpty} {
		require.Equal(t, commonpb.IndexState_Finished, task.IndexState)
		require.False(t, dm.IndexMeta.HasBuildInfo(task.BuildID))
	}
	after := mt.GetSegment(ctx, 3)
	require.Equal(t, before.GetManifestPath(), after.GetManifestPath())
	require.Equal(t, before.GetIndexSummaries(), after.GetIndexSummaries())
	entries, err := packed.GetManifestIndexInfos(after.GetManifestPath(), cfg)
	require.NoError(t, err)
	if replaceColumn {
		require.Empty(t, entries)
	} else {
		require.Len(t, entries, 1)
		require.Equal(t, []string{"new.bin"}, entries[0].IndexFileKeys)
	}
	rows, err := metastore.ListSegmentIndexes(ctx, mt.Catalog, 1)
	require.NoError(t, err)
	require.Empty(t, rows)
	dm.IndexMeta.taskCounts.mu.Lock()
	sizeAfter := dm.IndexMeta.taskCounts.activeSizes[1]
	dm.IndexMeta.taskCounts.mu.Unlock()
	require.Equal(t, sizeBefore, sizeAfter)
	if replaceColumn {
		require.Zero(t, dm.IndexMeta.supersededBuilds.Len())
		fresh := newTask(22)
		require.NoError(t, complete(fresh, []string{"replacement.bin"}, 16))
		segment := mt.GetSegment(ctx, 3)
		require.Len(t, segment.GetIndexSummaries(), 1)
		require.Equal(t, fresh.BuildID, segment.GetIndexSummaries()[0].GetBuildId())
		entries, err := packed.GetManifestIndexInfos(segment.GetManifestPath(), cfg)
		require.NoError(t, err)
		require.Len(t, entries, 1)
		require.Equal(t, fresh.BuildID, entries[0].BuildID)
		require.Equal(t, []string{"replacement.bin"}, entries[0].IndexFileKeys)
	}
}

// A backfill replace holds fieldIndexLock's read side across its publication
// section, so a CreateIndex for the replaced field that starts while the
// replace is committing is blocked until the new pointer is published. Without
// that hold, the definition could be created between the verify-set
// re-resolution and the check, and its build would read the pre-replace
// manifest in that gap — FinishTask would then accept an index built from the
// old column values after backfill succeeded.
func TestCommitSegmentManifestReplaceBlocksIndexCreationUntilPublished(t *testing.T) {
	const (
		collectionID = int64(1)
		segmentID    = int64(310)
	)
	basePath := "/tmp/milvus/insert_log/1/10/310"
	oldManifest := packed.MarshalManifestPath(basePath, 3)
	newManifest := packed.MarshalManifestPath(basePath, 4)

	mt, dm, err := NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             segmentID,
		CollectionID:   collectionID,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   oldManifest,
	})))

	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, updates *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			require.Equal(t, oldManifest, baseManifest)
			require.Equal(t, []string{"100"}, updates.DropColumns)
			return meta.MockManifestUpdateResult(newManifest, updates), nil
		},
	).Build()
	defer commit.UnPatch()

	// Park the commit inside its writer-lock publication section (blocked in the
	// catalog write). At that point it holds fieldIndexLock's read side, which
	// the fix keeps through the pointer advance.
	enteredCatalog := make(chan struct{})
	releaseCatalog := make(chan struct{})
	mt.Catalog = &meta.BlockingManifestCatalog{
		GenericCatalog: mt.Catalog,
		Entered:        enteredCatalog,
		Release:        releaseCatalog,
	}

	result := make(chan error, 1)
	go func() {
		result <- mt.CommitSegmentManifest(context.Background(), meta.SegmentManifestCommit{
			SegmentID:     segmentID,
			StorageConfig: &indexpb.StorageConfig{},
			Mutation: meta.ManifestMutation{
				Type:    meta.ManifestMutationCommitUpdates,
				Updates: &packed.ManifestUpdates{DropColumns: []string{"100"}},
			},
		})
	}()

	select {
	case <-enteredCatalog:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "commit did not reach the publication section")
	}

	created := make(chan error, 1)
	go func() {
		created <- dm.IndexMeta.CreateIndex(context.Background(), &model.Index{
			CollectionID: collectionID, FieldID: 100, IndexID: 10, IndexName: "idx_100",
		})
	}()

	// The CreateIndex must wait on fieldIndexLock until the replace publishes;
	// without the fix nothing held fieldIndexLock during publication, so the
	// definition could slip in between the verify-set re-resolution and the
	// pointer advance.
	select {
	case err := <-created:
		require.FailNow(t, "CreateIndex completed while the replace was committing", "err=%v", err)
	case <-time.After(200 * time.Millisecond):
	}

	close(releaseCatalog)
	require.NoError(t, <-result)

	select {
	case err := <-created:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("CreateIndex did not complete after the replace published")
	}

	// The replace published and the index definition arrived only afterwards, so
	// its build reads the new column values, never the pre-replace ones.
	require.Equal(t, newManifest, mt.GetSegment(context.Background(), segmentID).GetManifestPath())
	require.True(t, dm.IndexMeta.IsIndexExist(collectionID, 10))
}

// A backfill replace drops a column whose text/json-key stats were built from
// the OLD values; milvus-storage's DropColumns leaves the segment's stats
// entries alone, so the commit must retire them atomically with the manifest
// pointer or needDoTextIndex/needDoJSONKeyIndex would never rebuild and
// text-match / JSON filters would keep answering from data that no longer
// exists.
func TestCommitSegmentManifestClearsDroppedColumnStats(t *testing.T) {
	const segmentID = 300
	basePath := "/tmp/milvus/insert_log/1/10/300"
	oldManifest := packed.MarshalManifestPath(basePath, 1)
	newManifest := packed.MarshalManifestPath(basePath, 2)
	mt, _, err := NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             segmentID,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   oldManifest,
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {FieldID: 100, BuildID: 11, Files: []string{"text_100.parquet"}},
			101: {FieldID: 101, BuildID: 21, Files: []string{"text_101.parquet"}},
		},
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			100: {FieldID: 100, BuildID: 12, Files: []string{"json_100.parquet"}},
		},
	})))

	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig, *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			return meta.MockManifestUpdateResult(newManifest, nil), nil
		},
	).Build()
	defer commit.UnPatch()

	require.NoError(t, mt.CommitSegmentManifest(context.Background(), meta.SegmentManifestCommit{
		SegmentID:     segmentID,
		StorageConfig: &indexpb.StorageConfig{},
		Mutation: meta.ManifestMutation{
			Type:    meta.ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{DropColumns: []string{"100"}},
		},
	}))

	updated := mt.GetSegment(context.Background(), segmentID)
	require.Equal(t, newManifest, updated.GetManifestPath())
	// The stale entries for the dropped field are gone so the next stats pass
	// rebuilds them from the replacement column data.
	require.Nil(t, updated.GetTextStatsLogs()[100])
	require.Nil(t, updated.GetJsonKeyStats()[100])
	// Entries for fields the commit does NOT drop are preserved.
	require.Equal(t, int64(21), updated.GetTextStatsLogs()[101].GetBuildID())
}

// Block the actual commit boundary reached through QueryIndex. A compaction
// enqueued after that point needs a new check round to reach its worker.
func TestIndexPublicationDoesNotBlockCompactionQuery(t *testing.T) {
	meta.WithSegmentIndexManifestWrites(t, true)
	catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	mt, dm := BootMetaForRestart(t, catalog, meta.RestartCollID)
	SeedRestartTask(t, mt, dm.IndexMeta)
	record, ok := dm.IndexMeta.GetIndexJob(meta.RestartBuildID)
	require.True(t, ok)
	build := NewIndexBuildTask(record, 1, mt, dm.IndexMeta, nil, nil, nil)
	original := mt.GetSegment(t.Context(), record.SegmentID).GetManifestPath()
	next, err := meta.AdvanceManifest(original, 1)
	require.NoError(t, err)

	entered, queried, dropped := make(chan struct{}), make(chan struct{}), make(chan struct{})
	blocked, release := context.WithCancel(t.Context())
	var attempts atomic.Int32
	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, base string, _ *indexpb.StorageConfig, updates *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			assert.Equal(t, original, base)
			if attempts.Add(1) == 1 {
				close(entered)
				<-blocked.Done()
				return packed.ManifestUpdateResult{}, merr.ErrServiceUnavailable
			}
			return meta.MockManifestUpdateResult(next, updates), nil
		}).Build()
	defer commit.UnPatch()

	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QueryIndex(record.NodeID, mock.Anything).Return(&workerpb.IndexJobResults{
		Results: []*workerpb.IndexTaskInfo{{
			BuildID: record.BuildID, State: commonpb.IndexState_Finished,
			IndexFileKeys: []string{"0", "1"}, IndexStorePathVersion: record.IndexStorePathVersion,
		}},
	}, nil).Twice()
	cluster.EXPECT().DropIndex(record.NodeID, record.BuildID).RunAndReturn(func(int64, int64) error {
		assert.Equal(t, next, mt.GetSegment(t.Context(), record.SegmentID).GetManifestPath())
		assert.False(t, dm.IndexMeta.HasBuildInfo(record.BuildID))
		close(dropped)
		return nil
	}).Once()

	const planID = int64(42)
	cluster.EXPECT().QueryCompaction(int64(1), mock.Anything).RunAndReturn(func(_ int64, req *datapb.CompactionStateRequest) (*datapb.CompactionPlanResult, error) {
		assert.Equal(t, planID, req.GetPlanID())
		close(queried)
		return &datapb.CompactionPlanResult{PlanID: planID, State: datapb.CompactionTaskState_executing}, nil
	}).Once()
	compaction := task.NewMockTask(t)
	compaction.EXPECT().GetTaskID().Return(planID)
	compaction.EXPECT().GetTaskType().Return(taskcommon.Compaction)
	compaction.EXPECT().GetTaskState().Return(taskcommon.InProgress)
	compaction.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
	compaction.EXPECT().QueryTaskOnWorker(cluster).Run(func(c session.Cluster) {
		_, _ = c.QueryCompaction(1, &datapb.CompactionStateRequest{PlanID: planID})
	}).Once()

	scheduler := task.NewGlobalTaskScheduler(t.Context(), cluster)
	scheduler.Enqueue(build)
	scheduler.Start()
	defer scheduler.Stop()
	defer release()
	await := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for scheduler progress")
		}
	}
	await(entered)
	scheduler.Enqueue(compaction)
	await(queried)
	scheduler.RemoveTask(planID)
	cluster.AssertNotCalled(t, "DropIndex", mock.Anything, mock.Anything)
	require.Equal(t, original, mt.GetSegment(t.Context(), record.SegmentID).GetManifestPath())
	require.True(t, dm.IndexMeta.HasBuildInfo(record.BuildID))
	release()
	await(dropped)
	require.EqualValues(t, 2, attempts.Load())
}

func newPKLookupManifestSegment(t *testing.T, root string) (*meta.Meta, *IndexMeta, string) {
	t.Helper()
	ctx := t.Context()
	meta.WithSegmentIndexManifestWrites(t, true)
	mt, dm, err := NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	im := dm.IndexMeta
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(root))
	mt.AddCollection(&meta.CollectionInfo{ID: 1, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}})
	original := packed.MarshalManifestPath(filepath.Join(root, "insert_log", "1", "10", "210"), 1)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 210, CollectionID: 1, PartitionID: 10, InsertChannel: "pk-ch", NumOfRows: 1, State: commonpb.SegmentState_Flushed,
		Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3, ManifestPath: original,
	})))
	return mt, im, original
}

func newPKLookupPublication(t *testing.T, mt *meta.Meta, im *IndexMeta) (*indexBuildTask, *workerpb.IndexTaskInfo) {
	t.Helper()
	row := &model.SegmentIndex{
		CollectionID: 1, PartitionID: 10, SegmentID: 210, NumRows: 1, IndexID: -100, IndexType: "STL_SORT",
		BuildID: 102, IndexVersion: 1, IndexState: commonpb.IndexState_InProgress,
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
	}
	require.NoError(t, im.AddSegmentIndex(t.Context(), row))
	task := NewIndexBuildTask(row, 1, mt, im, nil, nil, nil)
	result := &workerpb.IndexTaskInfo{BuildID: 102, State: commonpb.IndexState_Finished, IndexFileKeys: []string{"0"}, SerializedSize: 1024, IndexStorePathVersion: row.IndexStorePathVersion}
	return task, result
}

// Simulate the batch-update ACK advancing the pointer while the PK writer
// prepares a new revision. The stale result must be retriable with the same
// BuildID. Only the retry against the winning revision may advertise readiness.
func TestPKLookupManifestStaleRevision(t *testing.T) {
	ctx := t.Context()
	mt, im, original := newPKLookupManifestSegment(t, t.TempDir())
	task, result := newPKLookupPublication(t, mt, im)
	winner, err := meta.AdvanceManifest(original, 1)
	require.NoError(t, err)
	var bases []string
	var artifacts []packed.ManifestIndexInfo
	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(ctx context.Context, _ *packed.ManifestIOContext, base string, _ *indexpb.StorageConfig, updates *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			bases = append(bases, base)
			artifacts = append(artifacts, updates.Indexes...)
			if len(bases) == 1 {
				if err := mt.UpdateSegmentsInfo(ctx, meta.UpdateManifestVersion(210, 2)); err != nil {
					return packed.ManifestUpdateResult{}, err
				}
			}
			path, err := meta.AdvanceManifest(original, int64(len(bases)+1))
			return meta.MockManifestUpdateResult(path, updates), err
		}).Build()
	defer commit.UnPatch()

	err = task.SetJobInfo(result)
	require.ErrorIs(t, err, meta.ErrSegmentManifestStale)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Equal(t, []string{original}, bases)
	seg := mt.GetSegment(ctx, 210)
	require.Equal(t, winner, seg.GetManifestPath())
	require.Empty(t, seg.GetIndexSummaries())
	require.False(t, im.GetPKLookupIndexReady(1, 210, 100))
	pending, err := metastore.ListSegmentIndexes(ctx, mt.Catalog, 1)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	require.Equal(t, result.GetBuildID(), pending[0].BuildID)
	require.Equal(t, commonpb.IndexState_InProgress, pending[0].IndexState)

	require.NoError(t, task.SetJobInfo(result))
	require.Equal(t, []string{original, winner}, bases)
	require.Len(t, artifacts, 2)
	require.Equal(t, artifacts[0], artifacts[1])
	require.EqualValues(t, -100, artifacts[1].IndexID)
	require.Equal(t, result.GetBuildID(), artifacts[1].BuildID)
	persisted, err := metastore.ListSegments(ctx, mt.Catalog, 1, "")
	require.NoError(t, err)
	require.Len(t, persisted, 1)
	final, err := meta.AdvanceManifest(original, 3)
	require.NoError(t, err)
	require.Equal(t, final, persisted[0].GetManifestPath())
	require.Equal(t, final, mt.GetSegment(ctx, 210).GetManifestPath())
	require.Len(t, persisted[0].GetIndexSummaries(), 1)
	require.Equal(t, result.GetBuildID(), persisted[0].GetIndexSummaries()[0].GetBuildId())
	require.True(t, im.GetPKLookupIndexReady(1, 210, 100))
	pending, err = metastore.ListSegmentIndexes(ctx, mt.Catalog, 1)
	require.NoError(t, err)
	require.Empty(t, pending)
}

func TestPKLookupManifestPublicationRetry(t *testing.T) {
	ctx := t.Context()
	mt, im, original := newPKLookupManifestSegment(t, t.TempDir())
	store := meta.NewFakeManifestStore(t)
	// Ordinary flush is already visible before the lookup finishes.
	manager, err := dataview.RecoverManager(ctx, mt.Catalog, func(context.Context, int64) (bool, error) { return true, nil }, mt.LoadableProjection, nil, nil)
	require.NoError(t, err)
	mt.DataViewManager = manager
	loadable, err := mt.LoadableProjection(ctx, 1, nil)
	require.NoError(t, err)
	require.Len(t, loadable, 1)
	_, err = manager.OnBootstrapCollection(ctx, dataview.BootstrapCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"pk-ch"}, Segments: loadable})
	require.NoError(t, err)
	previous, err := manager.Latest(ctx, 1)
	require.NoError(t, err)
	defer previous.Deref()
	task, result := newPKLookupPublication(t, mt, im)
	fail := mockey.Mock((*datacoord.Catalog).UpdateAtomic).Return(merr.ErrServiceUnavailable).Build()
	defer fail.UnPatch()
	require.ErrorIs(t, task.SetJobInfo(result), merr.ErrServiceUnavailable)
	require.Equal(t, original, mt.GetSegment(ctx, 210).GetManifestPath())
	require.False(t, im.GetPKLookupIndexReady(1, 210, 100))
	require.True(t, im.HasBuildInfo(102))
	fail.UnPatch()
	require.NoError(t, task.SetJobInfo(result))
	seg := mt.GetSegment(ctx, 210)
	require.NotEqual(t, original, seg.GetManifestPath())
	_, revision, err := packed.UnmarshalManifestPath(seg.GetManifestPath())
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		next, err := manager.Latest(ctx, 1)
		if err != nil || next == nil {
			return false
		}
		defer next.Deref()
		return next.Version().GetCompactVersion() == previous.Version().GetCompactVersion()+1 &&
			next.DataView().GetShards()[0].GetPartitions()[0].GetSegmentManifestVersions()[0] == revision
	}, 5*time.Second, time.Millisecond)
	require.EqualValues(t, 1, previous.DataView().GetShards()[0].GetPartitions()[0].GetSegmentManifestVersions()[0])
	entries := store.Revisions[seg.GetManifestPath()]
	require.Len(t, entries, 1)
	require.EqualValues(t, -100, entries[0].IndexID)
	require.Equal(t, "STL_SORT", entries[0].IndexType)
	require.Equal(t, "id", entries[0].ColumnName)
	require.False(t, im.HasBuildInfo(102))
	require.True(t, im.GetPKLookupIndexReady(1, 210, 100))
	require.Empty(t, im.GetIndexesForCollection(1, ""))
	records, _, err := meta.MergeSegmentIndexSummaries(seg.SegmentInfo, nil, nil)
	require.NoError(t, err)
	require.EqualValues(t, 102, records[-100].BuildID)
	require.Empty(t, records[-100].IndexFileKeys)
	inspector := &IndexInspector{meta: mt, indexMeta: im}
	require.Empty(t, inspector.getUnIndexTaskSegments(ctx))
}

// Race two callers at the segment writer lock. Both commits use real local
// manifest IO. A stats producer that inspected an older revision must retry
// without losing the system index published in the meantime.
func TestPKLookupManifestConcurrentStats(t *testing.T) {
	t.Run("race", func(t *testing.T) { runPKLookupManifestStats(t, false) })
	t.Run("pk_first", func(t *testing.T) { runPKLookupManifestStats(t, true) })
}

func runPKLookupManifestStats(t *testing.T, pkFirst bool) {
	ctx := t.Context()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	config := mockey.Mock(meta.CreateStorageConfig).Return(cfg).Build()
	defer config.UnPatch()
	mt, im, original := newPKLookupManifestSegment(t, root)
	base, _, err := packed.UnmarshalManifestPath(original)
	require.NoError(t, err)
	seed, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{
		ColumnGroups: []packed.ColumnGroupEntry{{
			Columns: []string{"100"}, Format: "parquet",
			Files: []packed.ColumnGroupFileEntry{{Path: filepath.Join(base, "_data", "id.parquet"), EndIndex: 1}},
		}},
	})
	require.NoError(t, err)
	require.Equal(t, original, seed)
	task, result := newPKLookupPublication(t, mt, im)
	statPath := filepath.Join(base, "_stats", "bloom_filter.100", "1")
	payload := []byte("stats-before-publication")
	require.NoError(t, mt.ChunkManager.Write(ctx, statPath, payload))
	stat := packed.StatEntry{Key: "bloom_filter.100", Files: []string{statPath}}
	writeStats := func(inspected string) error {
		return mt.CommitSegmentManifest(ctx, meta.SegmentManifestCommit{
			SegmentID: 210, StorageConfig: cfg, InspectedManifest: inspected,
			Mutation: meta.ManifestMutation{Type: meta.ManifestMutationCommitUpdates, Updates: &packed.ManifestUpdates{
				Stats: []packed.StatEntry{stat},
			}},
		})
	}
	var statsErr error
	if pkFirst {
		require.NoError(t, task.SetJobInfo(result))
		statsErr = writeStats(seed)
	} else {
		start := make(chan struct{})
		pkDone, statsDone := make(chan error, 1), make(chan error, 1)
		go func() { <-start; pkDone <- task.SetJobInfo(result) }()
		go func() { <-start; statsDone <- writeStats(seed) }()
		close(start)
		pkErr := <-pkDone
		statsErr = <-statsDone
		require.NoError(t, pkErr)
	}
	if pkFirst || statsErr != nil {
		require.ErrorIs(t, statsErr, meta.ErrSegmentManifestStale)
		// The rejected stats write must leave both pointers at the PK revision.
		published, err := meta.AdvanceManifest(seed, 1)
		require.NoError(t, err)
		require.Equal(t, published, mt.GetSegment(ctx, 210).GetManifestPath())
		current, err := metastore.ListSegments(ctx, mt.Catalog, 1, "")
		require.NoError(t, err)
		require.Len(t, current, 1)
		require.Equal(t, published, current[0].GetManifestPath())
		require.NoError(t, writeStats(published))
	}
	final, err := meta.AdvanceManifest(seed, 2)
	require.NoError(t, err)
	persisted, err := metastore.ListSegments(ctx, mt.Catalog, 1, "")
	require.NoError(t, err)
	require.Len(t, persisted, 1)
	require.Equal(t, final, persisted[0].GetManifestPath())
	require.Equal(t, final, mt.GetSegment(ctx, 210).GetManifestPath())
	require.Len(t, persisted[0].GetIndexSummaries(), 1)
	require.Equal(t, result.GetBuildID(), persisted[0].GetIndexSummaries()[0].GetBuildId())
	require.True(t, im.GetPKLookupIndexReady(1, 210, 100))
	indexes, err := packed.GetManifestIndexInfos(final, cfg)
	require.NoError(t, err)
	require.Len(t, indexes, 1)
	require.EqualValues(t, -100, indexes[0].IndexID)
	require.Equal(t, result.GetBuildID(), indexes[0].BuildID)
	require.Equal(t, result.GetIndexFileKeys(), indexes[0].IndexFileKeys)
	stats, err := packed.GetManifestStats(final, cfg)
	require.NoError(t, err)
	require.Equal(t, stat.Files, stats[stat.Key].Paths)
	got, err := mt.ChunkManager.Read(ctx, stats[stat.Key].Paths[0])
	require.NoError(t, err)
	require.Equal(t, payload, got)
}
