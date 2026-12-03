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
	"github.com/samber/lo"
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
	assert.Contains(t, removals, "datacoord-meta/channel-removal/ch-1")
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
		"datacoord-meta/external-collection-refresh-task/1001",
		"datacoord-meta/external-collection-refresh-task/1002",
		"datacoord-meta/external-collection-refresh-job/1",
	}, removals)
}

// TestCatalog_Update_SaveRefreshTasksAndJobEncodingMatchesLegacy proves the
// composite create-side write (SaveRefreshTask x N + SaveRefreshJob) persists
// the legacy keys and proto values in one txn, and that the job, composed
// last, lands last on the chunked fallback.
func TestCatalog_Update_SaveRefreshTasksAndJobEncodingMatchesLegacy(t *testing.T) {
	task1 := &datapb.ExternalCollectionRefreshTask{TaskId: 1001, JobId: 7, CollectionId: 3}
	task2 := &datapb.ExternalCollectionRefreshTask{TaskId: 1002, JobId: 7, CollectionId: 3}
	job := &datapb.ExternalCollectionRefreshJob{JobId: 7, CollectionId: 3, TaskIds: []int64{1001, 1002}}
	encode := func(m proto.Message) string {
		b, err := proto.Marshal(m)
		assert.NoError(t, err)
		return string(b)
	}
	jobKey := "datacoord-meta/external-collection-refresh-job/7"
	legacy := map[string]string{
		"datacoord-meta/external-collection-refresh-task/1001": encode(task1),
		"datacoord-meta/external-collection-refresh-task/1002": encode(task2),
		jobKey: encode(job),
	}
	actions := []metastore.UpdateAction{
		metastore.SaveRefreshTask(task1),
		metastore.SaveRefreshTask(task2),
		metastore.SaveRefreshJob(job),
	}

	// Fits: one MultiSaveAndRemove.
	var compositeSaves map[string]string
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, removals []string, _ ...predicates.Predicate) error {
			compositeSaves = saves
			assert.Empty(t, removals)
			return nil
		}).Once()
	assert.NoError(t, NewCatalog(metakv, "", "").Update(context.TODO(), actions...))
	assert.Equal(t, legacy, compositeSaves)

	// Over the limit: chunks in the caller's order, the job last.
	var chunks []map[string]string
	metakv2 := mocks.NewMetaKv(t)
	metakv2.EXPECT().MaxTxnOps().Return(2).Maybe()
	metakv2.EXPECT().MultiSave(mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string) error {
			chunks = append(chunks, saves)
			return nil
		}).Times(2)
	assert.NoError(t, NewCatalog(metakv2, "", "").Update(context.TODO(), actions...))
	assert.Len(t, chunks, 2)
	assert.Equal(t, map[string]string{jobKey: legacy[jobKey]}, chunks[1])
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
			"datacoord-meta/current-partition-stats-version/1/2/ch-1": "90",
		}, saves)
		assert.Equal(t, []string{
			"datacoord-meta/analyze-task/55",
			"datacoord-meta/partition-stats/1/2/ch-1/100",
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
			"datacoord-meta/partition-stats/1/2/ch-1/100",
		}, removals)
	})
}

// TestCatalog_Update_DropPartitionStats_RejectsNilInfo proves a
// DropPartitionStats of a nil info is rejected with no KV call.
func TestCatalog_Update_DropPartitionStats_RejectsNilInfo(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	c := NewCatalog(metakv, "", "")

	err := c.Update(context.TODO(), metastore.DropPartitionStats(nil))
	assert.True(t, errors.Is(err, merr.ErrServiceInternal))
}

// TestCatalog_Update_AddPartitionStats_RejectsNilInfo proves an
// AddPartitionStats of a nil info is rejected with no KV call.
func TestCatalog_Update_AddPartitionStats_RejectsNilInfo(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	c := NewCatalog(metakv, "", "")

	err := c.Update(context.TODO(), metastore.AddPartitionStats(nil))
	assert.True(t, errors.Is(err, merr.ErrServiceInternal))
}

// TestCatalog_Update_AddPartitionStatsAndVersionEncodingMatchesLegacy proves
// the composite save-side write (AddPartitionStats + SavePartitionStatsVersion)
// persists byte-identical kvs to the legacy pair of catalog methods
// (the removed SavePartitionStatsInfo + SaveCurrentPartitionStatsVersion),
// reproduced here directly from the shared encoders.
func TestCatalog_Update_AddPartitionStatsAndVersionEncodingMatchesLegacy(t *testing.T) {
	info := &datapb.PartitionStatsInfo{CollectionID: 1, PartitionID: 2, VChannel: "ch-1", Version: 100, SegmentIDs: []int64{5, 6}}

	// Legacy encoding: the marshaled info at its key, and the current version
	// as a decimal string.
	legacySaves := make(map[string]string)
	v, err := proto.Marshal(info)
	assert.NoError(t, err)
	legacySaves["datacoord-meta/partition-stats/1/2/ch-1/100"] = string(v)
	legacySaves["datacoord-meta/current-partition-stats-version/1/2/ch-1"] = "100"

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
	assert.Equal(t, "100", compositeSaves["datacoord-meta/current-partition-stats-version/1/2/ch-1"])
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

// TestCatalog_UpdateAtomic checks that actions over the txn limit take the
// ordered chunked fallback in Update and, in UpdateAtomic, fail without
// writing.
func TestCatalog_UpdateAtomic(t *testing.T) {
	for _, tc := range []struct {
		name   string
		atomic bool
	}{
		{name: "Update falls back to chunks"},
		{name: "UpdateAtomic fails without writing", atomic: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metakv := mocks.NewMetaKv(t)
			metakv.EXPECT().MaxTxnOps().Return(1).Maybe()
			if !tc.atomic {
				metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(nil).Times(2)
			}
			c := NewCatalog(metakv, "", "")
			update := c.Update
			if tc.atomic {
				update = c.UpdateAtomic
			}
			err := update(context.TODO(), metastore.MarkChannelAdded("ch-1"), metastore.MarkChannelAdded("ch-2"))
			if tc.atomic {
				assert.ErrorIs(t, err, merr.ErrServiceInternal)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestCatalog_Update_SegmentIndexRejectsNilAndUnsupportedType(t *testing.T) {
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	c := NewCatalog(metakv, "", "")

	err := c.Update(context.TODO(), metastore.DropSegmentIndex(nil))
	assert.Error(t, err)

	assert.Error(t, c.Update(context.TODO(), metastore.SaveSegmentIndex(nil)))
}

func TestCatalog_Update_IndexRollbackEncodingAndAtomicity(t *testing.T) {
	ctx := context.TODO()
	record := &model.SegmentIndex{
		CollectionID: 2, PartitionID: 3, SegmentID: 1, IndexID: 10, BuildID: 11,
		IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"file"},
		IndexVersion: 7, NumRows: 100, CreatedUTCTime: 123, FinishedUTCTime: 456,
	}
	legacyValue, err := proto.Marshal(model.MarshalSegmentIndexModel(record))
	assert.NoError(t, err)
	legacy := map[string]string{BuildSegmentIndexKey(2, 3, 1, 11): string(legacyValue)}
	for _, limit := range []int{1, 128} {
		kv := mocks.NewMetaKv(t)
		kv.EXPECT().MaxTxnOps().Return(limit).Maybe()
		if limit > 1 {
			kv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
				RunAndReturn(func(_ context.Context, values map[string]string, removals []string, _ ...predicates.Predicate) error {
					assert.Len(t, values, 2)
					assert.Empty(t, removals)
					assert.Equal(t, legacy[BuildSegmentIndexKey(2, 3, 1, 11)], values[BuildSegmentIndexKey(2, 3, 1, 11)])
					assert.Contains(t, values, "datacoord-meta/s/2/3/1")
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
	assert.Contains(t, saved, "datacoord-meta/s/2/3/1")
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
	key := "coord/dv/100/versions/2/1"
	value, ok := saves[key]
	assert.True(t, ok, "expected DataView key %q in saves", key)
	decoded := &viewpb.DataViewOfCollection{}
	assert.NoError(t, proto.Unmarshal([]byte(value), decoded))
	assert.True(t, proto.Equal(dv, decoded))
}

// TestCatalog_Update_FallbackKeepsCallerOrder pins that no op is held back
// for a final txn: over the txn limit, the partition stats version pointer
// and the DataView land in the caller's order like any other op. Meta
// publication writes them in an UpdateAtomic of their own.
func TestCatalog_Update_FallbackKeepsCallerOrder(t *testing.T) {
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
	statsKey := "datacoord-meta/partition-stats/10/100/ch-1/5000"
	var chunks []map[string]string
	metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, saves map[string]string) error {
		chunks = append(chunks, saves)
		return nil
	}).Times(2)
	c := NewCatalog(metakv, "", "")
	assert.NoError(t, c.Update(context.TODO(), metastore.AddPartitionStats(stats),
		metastore.SavePartitionStatsVersion(10, 100, "ch-1", 5000),
		metastore.SaveSegmentChangeGroup(group), metastore.SaveDataView(view)))
	require.Len(t, chunks, 2)
	assert.Len(t, chunks[0], 3)
	assert.Contains(t, chunks[0], statsKey)
	assert.Contains(t, chunks[0], "datacoord-meta/current-partition-stats-version/10/100/ch-1")
	assert.Contains(t, chunks[0], recordKeyOf(t, metastore.SegmentGroupType, []string{"10", "5000"}))
	assert.Equal(t, []string{"coord/dv/10/versions/1/1"}, lo.Keys(chunks[1]))
}

// TestCatalog_Update_SegmentBinlogsEntry checks that a binlogs entry writes
// the binlog KVs of its increments and removes their dropped fields, but no
// segment record; a V3 segment writes none.
func TestCatalog_Update_SegmentBinlogsEntry(t *testing.T) {
	binlog := &datapb.FieldBinlog{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 7, EntriesNum: 10}}}
	v2 := &datapb.SegmentInfo{ID: 1, CollectionID: 2, PartitionID: 3, State: commonpb.SegmentState_Flushed, Binlogs: []*datapb.FieldBinlog{binlog}}
	v3 := &datapb.SegmentInfo{ID: 4, CollectionID: 2, PartitionID: 3, State: commonpb.SegmentState_Flushed, Binlogs: []*datapb.FieldBinlog{binlog}, ManifestPath: "manifest"}
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, removals []string, _ ...predicates.Predicate) error {
			assert.Equal(t, []string{buildFieldBinlogPath(2, 3, 1, 100)}, lo.Keys(saves))
			assert.Equal(t, []string{buildFieldBinlogPath(2, 3, 1, 101)}, removals)
			return nil
		}).Once()
	c := NewCatalog(metakv, "", "")
	assert.NoError(t, c.Update(context.TODO(), metastore.UpdateAction{
		Type: metastore.ActionUpdate,
		Entry: metastore.SegmentBinlogsEntry{Binlogs: []metastore.BinlogsIncrement{
			{Segment: v2, DroppedBinlogFieldIDs: []int64{101}},
			{Segment: v3},
		}},
	}))
}

// recordKeyOf is the key of the record of t at coord.
func recordKeyOf(t *testing.T, typ *metastore.ModelType, coord []string) string {
	key, err := recordKey(typ, coord)
	require.NoError(t, err)
	return key
}
