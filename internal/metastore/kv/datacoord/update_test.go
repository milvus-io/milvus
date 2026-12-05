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

package datacoord

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestCatalog_Update_Atomic(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	var removals []string
	metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _ map[string]string, keys []string, _ ...predicates.Predicate) error {
			removals = keys
			return nil
		}).Once()
	c := NewCatalog(metakv, "", "")
	seg := &datapb.SegmentInfo{ID: 1, CollectionID: 1, PartitionID: 1, State: commonpb.SegmentState_Flushed}
	err := c.Update(context.TODO(),
		metastore.AddSegment(seg),
		metastore.DropChannelFlag("ch-1"))
	assert.NoError(t, err)
	assert.Contains(t, removals, buildChannelRemovePath("ch-1"))
}

func TestCatalog_Update_Empty(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	c := NewCatalog(metakv, "", "")
	err := c.Update(context.TODO())
	assert.NoError(t, err)
}

// TestCatalog_Update_AddSegmentEncodingMatchesLegacy proves AddSegment writes
// the same kvs as the legacy AlterSegments (record + binlog KVs).
func TestCatalog_Update_AddSegmentEncodingMatchesLegacy(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	seg := &datapb.SegmentInfo{ID: 1, CollectionID: 1, PartitionID: 1, State: commonpb.SegmentState_Flushed}

	var legacySaves map[string]string
	metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, kvs map[string]string) error {
		legacySaves = kvs
		return nil
	}).Once()
	c := NewCatalog(metakv, "", "")
	assert.NoError(t, c.AlterSegments(context.TODO(), []*datapb.SegmentInfo{seg}, metastore.BinlogsIncrement{Segment: seg}))

	var compositeSaves map[string]string
	metakv2 := mocks.NewMetaKv(t)
	metakv2.EXPECT().MaxTxnOps().Return(128).Maybe()
	metakv2.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, removals []string, _ ...predicates.Predicate) error {
			compositeSaves = saves
			assert.Empty(t, removals)
			return nil
		}).Once()
	c2 := NewCatalog(metakv2, "", "")
	assert.NoError(t, c2.Update(context.TODO(), metastore.AddSegment(seg)))

	assert.Equal(t, legacySaves, compositeSaves)
}

// TestCatalog_Update_UpdateSegmentEncodingMatchesLegacy proves UpdateSegment
// (record-only) writes the same kvs as the legacy SaveDroppedSegmentsInBatch.
func TestCatalog_Update_UpdateSegmentEncodingMatchesLegacy(t *testing.T) {
	seg := &datapb.SegmentInfo{
		ID:           1,
		CollectionID: 1,
		PartitionID:  1,
		State:        commonpb.SegmentState_Dropped,
		Binlogs:      []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
	}

	var legacySaves map[string]string
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, kvs map[string]string) error {
		legacySaves = kvs
		return nil
	}).Once()
	c := NewCatalog(metakv, "", "")
	assert.NoError(t, c.SaveDroppedSegmentsInBatch(context.TODO(), []*datapb.SegmentInfo{seg}))

	var compositeSaves map[string]string
	metakv2 := mocks.NewMetaKv(t)
	metakv2.EXPECT().MaxTxnOps().Return(128).Maybe()
	metakv2.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, removals []string, _ ...predicates.Predicate) error {
			compositeSaves = saves
			assert.Empty(t, removals)
			return nil
		}).Once()
	c2 := NewCatalog(metakv2, "", "")
	assert.NoError(t, c2.Update(context.TODO(), metastore.UpdateSegment(seg)))

	assert.Equal(t, legacySaves, compositeSaves)
	// UpdateSegment writes the record only - no binlog KVs, unlike AddSegment.
	assert.Len(t, compositeSaves, 1)
}

// TestCatalog_Update_AlterSegmentEncodingMatchesLegacy proves AlterSegment
// (the compaction compactFrom path) writes the same kvs as the legacy
// AlterSegments - including the handleDroppedSegment GC-compat binlog write
// that fires for a dropped segment lacking binlog-prefix KVs (the pre-split
// inline-binlog format). This is the baseline the record-only UpdateSegment
// path does NOT match, which is why compaction uses AlterSegment.
func TestCatalog_Update_AlterSegmentEncodingMatchesLegacy(t *testing.T) {
	seg := &datapb.SegmentInfo{
		ID:           1,
		CollectionID: 1,
		PartitionID:  1,
		State:        commonpb.SegmentState_Dropped,
		Binlogs:      []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
	}

	// No binlog-prefix KVs exist, so handleDroppedSegment writes the GC-compat
	// binlog KVs from the inline Binlogs on both paths.
	var legacySaves map[string]string
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	metakv.EXPECT().HasPrefix(mock.Anything, mock.Anything).Return(false, nil)
	metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, kvs map[string]string) error {
		legacySaves = kvs
		return nil
	}).Once()
	c := NewCatalog(metakv, "", "")
	assert.NoError(t, c.AlterSegments(context.TODO(), []*datapb.SegmentInfo{seg}))

	var compositeSaves map[string]string
	metakv2 := mocks.NewMetaKv(t)
	metakv2.EXPECT().MaxTxnOps().Return(128).Maybe()
	metakv2.EXPECT().HasPrefix(mock.Anything, mock.Anything).Return(false, nil)
	metakv2.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, removals []string, _ ...predicates.Predicate) error {
			compositeSaves = saves
			assert.Empty(t, removals)
			return nil
		}).Once()
	c2 := NewCatalog(metakv2, "", "")
	assert.NoError(t, c2.Update(context.TODO(), metastore.AlterSegment(seg)))

	assert.Equal(t, legacySaves, compositeSaves)
	// record KV + at least one GC-compat binlog KV - proves the compat write is
	// preserved, unlike the record-only UpdateSegment path (which writes 1 KV).
	assert.Greater(t, len(compositeSaves), 1)
}

// TestCatalog_Update_SegmentRecordPersistedAsIs proves UpdateSegment persists
// the caller-supplied segment record as-is: the caller sets the desired state
// (e.g. Dropped) before calling, and the catalog performs no mutation of its
// own.
func TestCatalog_Update_SegmentRecordPersistedAsIs(t *testing.T) {
	seg := &datapb.SegmentInfo{ID: 1, CollectionID: 1, PartitionID: 1, State: commonpb.SegmentState_Dropped}

	var saved map[string]string
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, _ []string, _ ...predicates.Predicate) error {
			saved = saves
			return nil
		}).Once()
	c := NewCatalog(metakv, "", "")

	err := c.Update(context.TODO(), metastore.UpdateSegment(seg))
	assert.NoError(t, err)

	// The persisted record reflects the caller-supplied state.
	key := buildSegmentPath(seg.CollectionID, seg.PartitionID, seg.ID)
	persisted := &datapb.SegmentInfo{}
	assert.NoError(t, proto.Unmarshal([]byte(saved[key]), persisted))
	assert.Equal(t, commonpb.SegmentState_Dropped, persisted.GetState())
}

// TestCatalog_Update_RejectsForeignEntry proves the datacoord catalog's
// Update rejects an entry it does not own (CollectionEntry belongs to the
// rootcoord catalog) with a merr ServiceInternal error (a programming bug,
// not user input), and issues no KV call.
func TestCatalog_Update_RejectsForeignEntry(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	c := NewCatalog(metakv, "", "")
	err := c.Update(context.TODO(), metastore.UpdateAction{
		Type:  metastore.ActionAdd,
		Entry: metastore.CollectionEntry{},
	})
	assert.True(t, errors.Is(err, merr.ErrServiceInternal))
}

// TestCatalog_Update_RejectsUnsupportedType proves the datacoord catalog's
// Update rejects a segment entry paired with an action type it does not
// implement (ActionDelete: physical segment removal, not wired) with a merr
// ServiceInternal error and no KV call (metakv has no EXPECT, so any KV call
// would panic).
func TestCatalog_Update_RejectsUnsupportedType(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	c := NewCatalog(metakv, "", "")
	seg := &datapb.SegmentInfo{ID: 1, CollectionID: 1, PartitionID: 1, State: commonpb.SegmentState_Flushed}
	err := c.Update(context.TODO(), metastore.UpdateAction{
		Type:  metastore.ActionDelete,
		Entry: metastore.SegmentEntry{Segment: seg},
	})
	assert.True(t, errors.Is(err, merr.ErrServiceInternal))
}

// TestCatalog_Update_DropRefreshJobAndTasks proves DropRefreshTask actions
// remove the task keys and a trailing DropRefreshJob action removes the job
// key, with the job landing last among the removals.
func TestCatalog_Update_DropRefreshJobAndTasks(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	var removals []string
	metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, dels []string, _ ...predicates.Predicate) error {
			assert.Empty(t, saves)
			removals = dels
			return nil
		}).Once()
	c := NewCatalog(metakv, "", "")

	err := c.Update(context.TODO(),
		metastore.DropRefreshTask(1001),
		metastore.DropRefreshTask(1002),
		metastore.DropRefreshJob(1))
	assert.NoError(t, err)

	assert.Equal(t, []string{
		buildExternalCollectionRefreshTaskKey(1001),
		buildExternalCollectionRefreshTaskKey(1002),
		buildExternalCollectionRefreshJobKey(1),
	}, removals)
}

// TestCatalog_Update_RefreshEntries_RejectsUnsupportedType proves a
// RefreshTaskEntry/RefreshJobEntry paired with an action type it does not
// implement is rejected, with no KV call. A RefreshTaskEntry supports
// ActionAdd (save) and ActionDelete (remove); a RefreshJobEntry supports
// ActionUpdate (save) and ActionDelete (remove).
func TestCatalog_Update_RefreshEntries_RejectsUnsupportedType(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	c := NewCatalog(metakv, "", "")

	err := c.Update(context.TODO(), metastore.UpdateAction{Type: metastore.ActionUpdate, Entry: metastore.RefreshTaskEntry{TaskID: 1}})
	assert.True(t, errors.Is(err, merr.ErrServiceInternal))

	err = c.Update(context.TODO(), metastore.UpdateAction{Type: metastore.ActionAdd, Entry: metastore.RefreshJobEntry{JobID: 1}})
	assert.True(t, errors.Is(err, merr.ErrServiceInternal))
}

// TestCatalog_Update_AddRefreshTask_RejectsNilTask proves a RefreshTaskEntry
// ActionAdd with a nil Task is rejected with no KV call.
func TestCatalog_Update_AddRefreshTask_RejectsNilTask(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	c := NewCatalog(metakv, "", "")
	err := c.Update(context.TODO(), metastore.UpdateAction{Type: metastore.ActionAdd, Entry: metastore.RefreshTaskEntry{}})
	assert.True(t, errors.Is(err, merr.ErrServiceInternal))
}

// TestCatalog_Update_SaveRefreshJob_RejectsNilJob proves a RefreshJobEntry
// ActionUpdate with a nil Job is rejected with no KV call.
func TestCatalog_Update_SaveRefreshJob_RejectsNilJob(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	c := NewCatalog(metakv, "", "")
	err := c.Update(context.TODO(), metastore.UpdateAction{Type: metastore.ActionUpdate, Entry: metastore.RefreshJobEntry{}})
	assert.True(t, errors.Is(err, merr.ErrServiceInternal))
}

// TestCatalog_Update_AddRefreshTasksAndSaveJobEncodingMatchesLegacy proves the
// composite create-side write (AddRefreshTask x N + SaveRefreshJob) persists
// byte-identical kvs to the legacy per-object catalog methods
// (SaveExternalCollectionRefreshTask + SaveExternalCollectionRefreshJob), and
// that the job save lands last among the saves (the commit marker).
func TestCatalog_Update_AddRefreshTasksAndSaveJobEncodingMatchesLegacy(t *testing.T) {
	task1 := &datapb.ExternalCollectionRefreshTask{TaskId: 1001, JobId: 7, CollectionId: 3}
	task2 := &datapb.ExternalCollectionRefreshTask{TaskId: 1002, JobId: 7, CollectionId: 3}
	job := &datapb.ExternalCollectionRefreshJob{JobId: 7, CollectionId: 3, TaskIds: []int64{1001, 1002}}

	// Legacy: three independent Saves.
	legacySaves := make(map[string]string)
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	metakv.EXPECT().Save(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, k string, v string) error {
		legacySaves[k] = v
		return nil
	}).Times(3)
	c := NewCatalog(metakv, "", "")
	assert.NoError(t, c.SaveExternalCollectionRefreshTask(context.TODO(), task1))
	assert.NoError(t, c.SaveExternalCollectionRefreshTask(context.TODO(), task2))
	assert.NoError(t, c.SaveExternalCollectionRefreshJob(context.TODO(), job))

	// Composite: one MultiSave.
	var compositeSaves map[string]string
	metakv2 := mocks.NewMetaKv(t)
	metakv2.EXPECT().MaxTxnOps().Return(128).Maybe()
	metakv2.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, removals []string, _ ...predicates.Predicate) error {
			compositeSaves = saves
			assert.Empty(t, removals)
			return nil
		}).Once()
	c2 := NewCatalog(metakv2, "", "")
	assert.NoError(t, c2.Update(context.TODO(),
		metastore.AddRefreshTask(task1),
		metastore.AddRefreshTask(task2),
		metastore.SaveRefreshJob(job)))

	assert.Equal(t, legacySaves, compositeSaves)
	assert.Len(t, compositeSaves, 3)
}

// TestCatalog_Update_DropPartitionStatsAndAnalyzeTask proves the composite
// partition-stats-and-analyze-task cleanup issues: a Remove for the analyze
// task, a Save for the current-partition-stats-version rollback (when
// present), and a Remove for the partition-stats info, with the
// partition-stats removal landing last.
func TestCatalog_Update_DropPartitionStatsAndAnalyzeTask(t *testing.T) {
	info := &datapb.PartitionStatsInfo{CollectionID: 1, PartitionID: 2, VChannel: "ch-1", Version: 100}

	t.Run("with rollback", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
		var saves map[string]string
		var removals []string
		metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(_ context.Context, s map[string]string, dels []string, _ ...predicates.Predicate) error {
				saves = s
				removals = dels
				return nil
			}).Once()
		c := NewCatalog(metakv, "", "")

		err := c.Update(context.TODO(),
			metastore.DropAnalyzeTask(55),
			metastore.SavePartitionStatsVersion(1, 2, "ch-1", 90),
			metastore.DropPartitionStats(info))
		assert.NoError(t, err)

		assert.Equal(t, map[string]string{
			buildCurrentPartitionStatsVersionPath(1, 2, "ch-1"): "90",
		}, saves)
		assert.Equal(t, []string{
			"datacoord-meta/analyze-task/55",
			buildPartitionStatsInfoPath(info),
		}, removals)
	})

	t.Run("without rollback", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
		var saves map[string]string
		var removals []string
		metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(_ context.Context, s map[string]string, dels []string, _ ...predicates.Predicate) error {
				saves = s
				removals = dels
				return nil
			}).Once()
		c := NewCatalog(metakv, "", "")

		err := c.Update(context.TODO(),
			metastore.DropAnalyzeTask(55),
			metastore.DropPartitionStats(info))
		assert.NoError(t, err)

		assert.Empty(t, saves)
		assert.Equal(t, []string{
			"datacoord-meta/analyze-task/55",
			buildPartitionStatsInfoPath(info),
		}, removals)
	})
}

// TestCatalog_Update_DropPartitionStats_RejectsNilInfo proves a
// PartitionStatsEntry with a nil Info is rejected with no KV call.
func TestCatalog_Update_DropPartitionStats_RejectsNilInfo(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	c := NewCatalog(metakv, "", "")

	err := c.Update(context.TODO(), metastore.UpdateAction{Type: metastore.ActionDelete, Entry: metastore.PartitionStatsEntry{}})
	assert.True(t, errors.Is(err, merr.ErrServiceInternal))
}

// TestCatalog_Update_AddPartitionStats_RejectsNilInfo proves a
// PartitionStatsEntry ActionAdd with a nil Info is rejected with no KV call.
func TestCatalog_Update_AddPartitionStats_RejectsNilInfo(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	c := NewCatalog(metakv, "", "")

	err := c.Update(context.TODO(), metastore.UpdateAction{Type: metastore.ActionAdd, Entry: metastore.PartitionStatsEntry{}})
	assert.True(t, errors.Is(err, merr.ErrServiceInternal))
}

// TestCatalog_Update_AddPartitionStatsAndVersionEncodingMatchesLegacy proves
// the composite save-side write (AddPartitionStats + SavePartitionStatsVersion)
// persists byte-identical kvs to the legacy pair of catalog methods
// (the removed SavePartitionStatsInfo + SaveCurrentPartitionStatsVersion),
// reproduced here directly from the shared encoders.
func TestCatalog_Update_AddPartitionStatsAndVersionEncodingMatchesLegacy(t *testing.T) {
	info := &datapb.PartitionStatsInfo{CollectionID: 1, PartitionID: 2, VChannel: "ch-1", Version: 100, SegmentIDs: []int64{5, 6}}

	// Legacy encoding: the partition-stats info kv (buildPartitionStatsInfoKv,
	// on a clone) plus the current-version pointer (formatted int at
	// buildCurrentPartitionStatsVersionPath).
	legacySaves := make(map[string]string)
	k, v, err := buildPartitionStatsInfoKv(proto.Clone(info).(*datapb.PartitionStatsInfo))
	assert.NoError(t, err)
	legacySaves[k] = v
	legacySaves[buildCurrentPartitionStatsVersionPath(1, 2, "ch-1")] = "100"

	// Composite: one MultiSave.
	var compositeSaves map[string]string
	metakv2 := mocks.NewMetaKv(t)
	metakv2.EXPECT().MaxTxnOps().Return(128).Maybe()
	metakv2.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, removals []string, _ ...predicates.Predicate) error {
			compositeSaves = saves
			assert.Empty(t, removals)
			return nil
		}).Once()
	c2 := NewCatalog(metakv2, "", "")
	assert.NoError(t, c2.Update(context.TODO(),
		metastore.AddPartitionStats(info),
		metastore.SavePartitionStatsVersion(1, 2, "ch-1", 100)))

	assert.Equal(t, legacySaves, compositeSaves)
	assert.Equal(t, "100", compositeSaves[buildCurrentPartitionStatsVersionPath(1, 2, "ch-1")])
}

// A bundle carrying a segment index must never take the chunked fallback:
// exposing a new manifest pointer without retiring its old etcd record (or the
// reverse) leaves two conflicting sources of truth.
func TestCatalog_Update_IndexAndManifestRejectNonAtomicFallback(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(1).Maybe()
	// No write expectation: the catalog must refuse before touching the store.

	c := NewCatalog(metakv, "", "")
	err := c.Update(context.TODO(),
		metastore.AlterSegment(&datapb.SegmentInfo{
			ID: 1, CollectionID: 2, PartitionID: 3,
			State: commonpb.SegmentState_Flushed,
		}),
		metastore.DropSegmentIndex(&model.SegmentIndex{
			CollectionID: 2, PartitionID: 3, SegmentID: 1, IndexID: 10, BuildID: 11,
		}))
	assert.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestCatalog_Update_SegmentIndexRejectsNilAndUnsupportedType(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	c := NewCatalog(metakv, "", "")

	err := c.Update(context.TODO(), metastore.DropSegmentIndex(nil))
	assert.Error(t, err)

	assert.Error(t, c.Update(context.TODO(), metastore.SaveSegmentIndex(nil)))
	// PUT uses ActionUpdate; a separate create-only action is unsupported.
	err = c.Update(context.TODO(), metastore.UpdateAction{
		Type:  metastore.ActionAdd,
		Entry: metastore.SegmentIndexEntry{SegmentIndex: &model.SegmentIndex{BuildID: 1}},
	})
	assert.Error(t, err)
}

func TestCatalog_Update_IndexRollbackEncodingAndAtomicity(t *testing.T) {
	ctx := context.TODO()
	record := &model.SegmentIndex{
		CollectionID: 2, PartitionID: 3, SegmentID: 1, IndexID: 10, BuildID: 11,
		IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"file"},
		IndexVersion: 7, NumRows: 100, CreatedUTCTime: 123, FinishedUTCTime: 456,
	}
	legacyKV := mocks.NewMetaKv(t)
	var legacy map[string]string
	legacyKV.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, values map[string]string) error {
		legacy = values
		return nil
	}).Once()
	assert.NoError(t, NewCatalog(legacyKV, "", "").AlterSegmentIndexes(ctx, []*model.SegmentIndex{record}))
	for _, limit := range []int{1, 128} {
		kv := mocks.NewMetaKv(t)
		kv.EXPECT().MaxTxnOps().Return(limit).Maybe()
		if limit > 1 {
			kv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
				RunAndReturn(func(_ context.Context, values map[string]string, removals []string, _ ...predicates.Predicate) error {
					assert.Len(t, values, 2)
					assert.Empty(t, removals)
					assert.Equal(t, legacy[BuildSegmentIndexKey(2, 3, 1, 11)], values[BuildSegmentIndexKey(2, 3, 1, 11)])
					assert.Contains(t, values, buildSegmentPath(2, 3, 1))
					return nil
				}).Once()
		}
		err := NewCatalog(kv, "", "").Update(ctx,
			metastore.UpdateSegment(&datapb.SegmentInfo{ID: 1, CollectionID: 2, PartitionID: 3, State: commonpb.SegmentState_Dropped}),
			metastore.SaveSegmentIndex(record))
		if limit == 1 {
			assert.ErrorIs(t, err, merr.ErrServiceInternal)
		} else {
			assert.NoError(t, err)
		}
	}
}

// The revision that retracts an index artifact and the removal of the record
// claiming it must land in the same etcd txn, so no reader can see a
// SegmentIndex whose artifact the visible manifest no longer carries.
func TestCatalog_Update_IndexRemovalAndManifestAreOneWrite(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	var saved map[string]string
	var removed []string
	metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, kvs map[string]string, removals []string, _ ...predicates.Predicate) error {
			saved = kvs
			removed = removals
			return nil
		}).Once()

	c := NewCatalog(metakv, "", "")
	err := c.Update(context.TODO(),
		metastore.AlterSegment(&datapb.SegmentInfo{
			ID: 1, CollectionID: 2, PartitionID: 3,
			State:        commonpb.SegmentState_Flushed,
			ManifestPath: `{"base_path":"a","ver":5}`,
		}),
		metastore.DropSegmentIndex(&model.SegmentIndex{
			CollectionID: 2, PartitionID: 3, SegmentID: 1, IndexID: 10, BuildID: 11,
		}))
	assert.NoError(t, err)

	indexKey := BuildSegmentIndexKey(2, 3, 1, 11)
	assert.Contains(t, saved, buildSegmentPath(2, 3, 1))
	assert.NotContains(t, saved, indexKey)
	assert.Contains(t, removed, indexKey)
}

// A removal bundle must refuse the chunked fallback for the same reason an
// upsert bundle does.
func TestCatalog_Update_IndexRemovalRejectsNonAtomicFallback(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(1).Maybe()
	// No write expectation: the catalog must refuse before touching the store.

	c := NewCatalog(metakv, "", "")
	err := c.Update(context.TODO(),
		metastore.AlterSegment(&datapb.SegmentInfo{
			ID: 1, CollectionID: 2, PartitionID: 3,
			State: commonpb.SegmentState_Flushed,
		}),
		metastore.DropSegmentIndex(&model.SegmentIndex{
			CollectionID: 2, PartitionID: 3, SegmentID: 1, IndexID: 10, BuildID: 11,
		}))
	assert.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrServiceInternal)
}

// TestCatalog_Update_DataViewEntryEncoding verifies the DataView entry of the
// composite Update writes the two-part version key and lands on the commit
// boundary: in the over-limit fallback a visible DataView implies its
// SegmentMeta ops (recorded before it) are already committed.
func TestCatalog_Update_DataViewEntryEncoding(t *testing.T) {
	dv := &viewpb.DataViewOfCollection{
		CollectionId: 100,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 1},
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel: "ch-1",
			Partitions: []*viewpb.DataViewOfPartition{{
				PartitionId: 10,
				SegmentIds:  []int64{101, 102},
			}},
		}},
	}

	var saves map[string]string
	var removals []string
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, s map[string]string, r []string, _ ...predicates.Predicate) error {
			saves = s
			removals = r
			return nil
		}).Once()
	c := NewCatalog(metakv, "", "")
	assert.NoError(t, c.Update(context.TODO(), metastore.SaveDataView(dv)))

	assert.Empty(t, removals)
	assert.Len(t, saves, 1)
	key := buildDataViewVersionKey(100, 2, 1)
	value, ok := saves[key]
	assert.True(t, ok, "expected DataView key %q in saves", key)
	decoded := &viewpb.DataViewOfCollection{}
	assert.NoError(t, proto.Unmarshal([]byte(value), decoded))
	assert.True(t, proto.Equal(dv, decoded))
}

// TestCatalog_Update_ClusteringPublicationFallbackMarkers pins the markers
// of a clustering publication over the txn limit: the partition stats
// version pointer and the DataView land in the final txn; the stats info
// and the group, a migrated type without markers, are flushed before it.
// Meta publication writes a terminal group in a later Update of its own.
func TestCatalog_Update_ClusteringPublicationFallbackMarkers(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(3).Maybe()
	stats := &datapb.PartitionStatsInfo{CollectionID: 10, PartitionID: 100, VChannel: "ch-1", Version: 5000, SegmentIDs: []int64{1001}}
	group := newTestCatalogGroup()
	group.Source = model.SegmentChangeSourceClustering
	group.SourceJobID = 5000
	group.GroupID = 5000
	group.PartitionID = 100
	group.State = model.SegmentChangeStateCommitted
	group.PartitionStats = stats
	view := &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 1}}
	statsKey, _, err := buildPartitionStatsInfoKv(stats)
	assert.NoError(t, err)
	metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, saves map[string]string) error {
		assert.Contains(t, saves, statsKey)
		assert.Contains(t, saves, recordKeyOf(t, metastore.SegmentGroupType, []string{"10", "5000"}))
		assert.NotContains(t, saves, buildCurrentPartitionStatsVersionPath(10, 100, "ch-1"))
		return nil
	}).Once()
	metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, _ []string, _ ...predicates.Predicate) error {
			assert.Len(t, saves, 2)
			assert.Contains(t, saves, buildCurrentPartitionStatsVersionPath(10, 100, "ch-1"))
			assert.Contains(t, saves, buildDataViewVersionKey(10, 1, 1))
			return nil
		}).Once()
	c := NewCatalog(metakv, "", "")
	assert.NoError(t, c.Update(context.TODO(), metastore.AddPartitionStats(stats),
		metastore.SavePartitionStatsVersion(10, 100, "ch-1", 5000),
		metastore.SaveSegmentChangeGroup(group), metastore.SaveDataView(view)))
}

// recordKeyOf is the key of the record of t at coord.
func recordKeyOf(t *testing.T, typ *metastore.ModelType, coord []string) string {
	key, err := recordKey(typ, coord)
	require.NoError(t, err)
	return key
}

// A failed nonfinal chunk cannot produce a durable registration receipt,
// a query handoff, or a DDL retirement. Retrying the same actions converges.
// Generic group records use caller ordering; Meta writes terminal groups in
// a subsequent Update after their member records and DataView have landed.
func TestCatalog_Update_StreamingFlushCommitMarkers(t *testing.T) {
	for _, phase := range []string{"registration", "publication", "ddl"} {
		t.Run(phase, func(t *testing.T) {
			g := &model.SegmentChangeGroup{
				GroupID: 100, CollectionID: 10, PartitionID: 1,
				Source: model.SegmentChangeSourceStreamingFlush, SourceJobID: 100,
				StreamingSegmentID: 100, VChannel: "ch-1", NewSegmentIDs: []int64{100}, State: model.SegmentChangeStateStaged,
			}
			source := &datapb.SegmentInfo{ID: 100, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed, IsInvisible: true, NumOfRows: 10}
			for i := int64(1); i <= 6; i++ {
				source.Binlogs = append(source.Binlogs, &datapb.FieldBinlog{FieldID: i, Binlogs: []*datapb.Binlog{{LogID: i, EntriesNum: 10}}})
			}
			actions := []metastore.UpdateAction{metastore.SaveSegmentChangeGroup(g), metastore.AddSegment(source)}
			markerKeys := []string{buildSegmentPath(10, 1, 100)}
			switch phase {
			case "publication":
				g.State = model.SegmentChangeStateCommitted
				g.StreamingDataVersion = &viewpb.DataVersion{StreamingVersion: 2}
				source.SealedAtDataVersion = proto.CloneOf(g.StreamingDataVersion)
				source.IsInvisible = false
				actions = append(actions, metastore.SaveDataView(&viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: g.StreamingDataVersion}))
				markerKeys = append(markerKeys, buildDataViewVersionKey(10, 2, 0))
			case "ddl":
				g.State, g.StreamingDataRetired = model.SegmentChangeStateAborted, true
				g.NewSegmentIDs = []int64{200}
				source.State = commonpb.SegmentState_Dropped
				actions = []metastore.UpdateAction{
					metastore.SaveSegmentChangeGroup(g), metastore.UpdateSegment(source),
					metastore.UpdateSegment(&datapb.SegmentInfo{ID: 200, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Dropped}),
				}
				for i := int64(300); i < 306; i++ {
					actions = append(actions, metastore.UpdateSegment(&datapb.SegmentInfo{ID: i, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Dropped}))
				}
				markerKeys = append(markerKeys, buildSegmentPath(10, 1, 200))
			}
			metakv := mocks.NewMetaKv(t)
			metakv.EXPECT().MaxTxnOps().Return(3).Maybe()
			failChunk, committed := true, false
			metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, saves map[string]string) error {
				for _, key := range markerKeys {
					assert.NotContains(t, saves, key)
				}
				if failChunk {
					failChunk = false
					return context.DeadlineExceeded
				}
				return nil
			})
			metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
				RunAndReturn(func(_ context.Context, saves map[string]string, _ []string, _ ...predicates.Predicate) error {
					for _, key := range markerKeys {
						assert.Contains(t, saves, key)
					}
					committed = true
					return nil
				}).Once()
			c := NewCatalog(metakv, "", "")
			assert.ErrorIs(t, c.Update(t.Context(), actions...), context.DeadlineExceeded)
			assert.False(t, committed)
			assert.NoError(t, c.Update(t.Context(), actions...))
			assert.True(t, committed)
		})
	}
}
