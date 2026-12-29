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

package task

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestL0CompactionUsesUnpublishedMembersFromMetaInterface(t *testing.T) {
	mt := NewMockCompactionMeta(t)
	mt.EXPECT().CompactionContext().Return(t.Context()).Times(4)
	mt.EXPECT().UnpublishedSegmentMembers(mock.Anything, int64(1)).Return(typeutil.NewUniqueSet(10)).Twice()
	mt.EXPECT().SelectSegments(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, filters ...meta.SegmentFilter) []*meta.SegmentInfo {
			var selected []*meta.SegmentInfo
			for _, id := range []int64{10, 11} {
				segment := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: 1, PartitionID: 2, InsertChannel: "ch", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, Stats: &datapb.Statistics{StatsBinlogSize: 128 << 20}})
				if filters[0].Match(segment) && filters[1].Match(segment) {
					selected = append(selected, segment)
				}
			}
			return selected
		}).Twice()
	task := NewL0CompactionTask(&datapb.CompactionTask{CollectionID: 1, PartitionID: 2, Channel: "ch", Pos: &msgpb.MsgPosition{Timestamp: 100}}, nil, mt, nil)
	selected, _, err := task.SelectFlushedSegment()
	require.NoError(t, err)
	require.Len(t, selected, 1)
	require.Equal(t, int64(11), selected[0].GetID())
	resource := task.GetTaskResource()

	require.EqualValues(t, 2*(128<<20), resource.Memory, "pricing must exclude the same unpublished target as dispatch")
}

func TestL0CompactionCommitsDeltalogsToV3Manifest(t *testing.T) {
	meta.MockManifestUpdateSubmissions(t)
	basePath := "/tmp/milvus/insert_log/1/10/200"
	oldManifest := packed.MarshalManifestPath(basePath, 7)
	newManifest := packed.MarshalManifestPath(basePath, 8)
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             200,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   oldManifest,
	})))

	deltaPath := basePath + "/_delta/9001"
	deltalogs := []*datapb.FieldBinlog{{
		Binlogs: []*datapb.Binlog{{LogID: 9001, LogPath: deltaPath, EntriesNum: 3, MemorySize: 128}},
	}}
	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, updates *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			require.Equal(t, oldManifest, baseManifest)
			require.Equal(t, []packed.DeltaLogEntry{{Path: deltaPath, NumEntries: 3}}, updates.DeltaLogs)
			return meta.MockManifestUpdateResult(newManifest, updates), nil
		},
	).Build()
	defer commit.UnPatch()

	// An old worker ignores the capability flag and supplies legacy fields.
	task := NewL0CompactionTask(&datapb.CompactionTask{Type: datapb.CompactionType_Level0DeleteCompaction}, nil, mt, nil)
	require.NoError(t, task.SaveSegmentMeta([]*datapb.CompactionSegment{{SegmentID: 200, Deltalogs: deltalogs}}))

	updated := mt.GetSegment(context.Background(), 200)
	require.Equal(t, newManifest, updated.GetManifestPath())
	require.EqualValues(t, 3, updated.GetStats().GetDeleteNumRows())
	require.Empty(t, updated.GetDeltalogs())
	require.Equal(t, deltaPath, deltalogs[0].GetBinlogs()[0].GetLogPath(), "the worker result remains safe to retry")
}

func TestL0CompactionV3ManifestCommitIsIdempotentOnRetry(t *testing.T) {
	ctx := t.Context()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	createConfig := mockey.Mock(compaction.CreateStorageConfig).Return(cfg).Build()
	defer createConfig.UnPatch()
	base := cfg.RootPath + "/insert_log/1/10/201"
	mkLog := func(id, rows, size int64, from, to uint64) *datapb.ManifestDeltaLog {
		return &datapb.ManifestDeltaLog{
			LogId: id, Path: fmt.Sprintf("%s/_delta/%d", base, id),
			NumEntries: rows, MemorySize: size, TimestampFrom: from, TimestampTo: to,
		}
	}
	old := mkLog(9000, 2, 80, 20, 30)
	first := mkLog(9001, 3, 128, 10, 80)
	second := mkLog(9002, 5, 64, 40, 100)
	initial, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), cfg,
		&packed.ManifestUpdates{DeltaLogs: []packed.DeltaLogEntry{{Path: old.Path, NumEntries: old.NumEntries}}})
	require.NoError(t, err)
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 201, CollectionID: 1, PartitionID: 10, NumOfRows: 100,
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3, ManifestPath: initial,
		Stats: &datapb.Statistics{
			InsertBinlogSize: 4096, DeleteNumRows: 2, DeltaBinlogSize: 80,
			DeltaBinlogCount: 1, DeltaTimestampFrom: 20, DeltaTimestampTo: 30,
		},
	})))

	publish := func(mt *meta.Meta, logs ...*datapb.ManifestDeltaLog) *meta.SegmentInfo {
		task := NewL0CompactionTask(&datapb.CompactionTask{Type: datapb.CompactionType_Level0DeleteCompaction}, nil, mt, nil)
		require.NoError(t, task.SaveSegmentMeta([]*datapb.CompactionSegment{{
			SegmentID: 201, ManifestDelta: &datapb.SegmentManifestDelta{DeltaLogs: logs},
		}}))
		seg := mt.GetSegment(ctx, 201)
		require.Empty(t, seg.GetDeltalogs())
		require.EqualValues(t, 4096, seg.GetStats().GetInsertBinlogSize())
		return seg
	}
	updated := publish(mt, old, first, first)
	require.EqualValues(t, 5, updated.GetStats().GetDeleteNumRows())
	require.EqualValues(t, 208, updated.GetStats().GetDeltaBinlogSize())
	require.EqualValues(t, 2, updated.GetStats().GetDeltaBinlogCount())
	require.Equal(t, updated.GetManifestPath(), publish(mt, first).GetManifestPath())

	// Recover from the actual segment record without any worker/task cache.
	recovered := meta.BootMetaWithLoader(t, mt.Catalog, 1, func(metastore.GenericCatalog, storage.ChunkManager) meta.DomainMetaLoader {
		return meta.NoDomainMetas
	})
	replay := publish(recovered, first, old)
	require.Equal(t, updated.GetManifestPath(), replay.GetManifestPath())
	require.EqualValues(t, 5, replay.GetStats().GetDeleteNumRows())

	mixed := publish(recovered, first, second)
	require.NotEqual(t, replay.GetManifestPath(), mixed.GetManifestPath())
	require.EqualValues(t, 10, mixed.GetStats().GetDeleteNumRows())
	require.EqualValues(t, 272, mixed.GetStats().GetDeltaBinlogSize())
	require.EqualValues(t, 3, mixed.GetStats().GetDeltaBinlogCount())
	require.EqualValues(t, 10, mixed.GetStats().GetDeltaTimestampFrom())
	require.EqualValues(t, 100, mixed.GetStats().GetDeltaTimestampTo())
	paths, err := packed.GetDeltaLogPathsFromManifest(mixed.GetManifestPath(), cfg)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{old.Path, first.Path, second.Path}, paths)
}

func TestL0CompactionMixedManifestAndLegacyResults(t *testing.T) {
	ctx := t.Context()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	defer mockey.Mock(compaction.CreateStorageConfig).Return(cfg).Build().UnPatch()
	base := cfg.RootPath + "/insert_log/1/10/201"
	initial, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), cfg,
		&packed.ManifestUpdates{DeltaLogs: []packed.DeltaLogEntry{{Path: base + "/_delta/marker"}}})
	require.NoError(t, err)
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	for _, id := range []int64{100, 101, 200, 201} {
		seg := &datapb.SegmentInfo{
			ID: id, CollectionID: 1, PartitionID: 10, InsertChannel: "ch", State: commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV2,
		}
		if id%2 != 0 {
			seg.StorageVersion = storage.StorageV3
			seg.ManifestPath = initial
		}
		if id < 200 {
			seg.Level = datapb.SegmentLevel_L0
			seg.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: id, EntriesNum: 3, MemorySize: 128}}}}
		} else {
			seg.Level = datapb.SegmentLevel_L1
			seg.Statslogs = []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: id, MemorySize: 80}}}}
		}
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(seg)))
	}
	inputs := []int64{100, 101}
	task := NewL0CompactionTask(&datapb.CompactionTask{
		PlanID: 1, NodeID: 22, CollectionID: 1, PartitionID: 10, Channel: "ch", InputSegments: inputs,
		Type: datapb.CompactionType_Level0DeleteCompaction, Pos: &msgpb.MsgPosition{Timestamp: 100},
	}, meta.NewMockAllocator(t), mt, nil)

	plan, err := task.BuildCompactionRequest()
	require.NoError(t, err)
	require.True(t, plan.GetEnableManifestDeltaLogs())
	byID := make(map[int64]*datapb.CompactionSegmentBinlogs)
	for _, seg := range plan.GetSegmentBinlogs() {
		byID[seg.GetSegmentID()] = seg
	}
	require.Len(t, byID, 4)
	require.NotEmpty(t, byID[100].GetDeltalogs())
	require.Empty(t, byID[101].GetDeltalogs())
	require.NotEmpty(t, byID[200].GetField2StatslogPaths())
	require.Empty(t, byID[201].GetField2StatslogPaths())
	require.EqualValues(t, storage.StorageV3, byID[201].GetStorageVersion())
	require.Equal(t, initial, byID[201].GetManifest())
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QueryCompaction(int64(22), mock.MatchedBy(func(req *datapb.CompactionStateRequest) bool {
		return req.GetPlanID() == 1 && req.GetAcceptManifestDeltaLogs()
	})).Return(&datapb.CompactionPlanResult{State: datapb.CompactionTaskState_executing}, nil).Once()
	task.QueryTaskOnWorker(cluster)

	v3 := l0DeltaOutput(201, base)
	v3.Stats = &datapb.Statistics{DeltaBinlogCount: 1, DeleteNumRows: 3, DeltaBinlogSize: 128}
	v2 := &datapb.CompactionSegment{
		SegmentID: 200, Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{
			LogID: 9002, EntriesNum: 5, MemorySize: 96, LogPath: cfg.RootPath + "/delta_log/1/10/200/9002",
		}}}},
	}
	outputs := []*datapb.CompactionSegment{v3, v2}
	require.EqualValues(t, 224, l0CompactedSize(outputs))
	require.NoError(t, task.SaveSegmentMeta(outputs))
	requireL0InputsRetired(t, mt, inputs)
	require.EqualValues(t, 5, mt.GetSegment(ctx, 200).GetStats().GetDeleteNumRows())
	require.NotEmpty(t, mt.GetSegment(ctx, 200).GetDeltalogs())
	committed := mt.GetSegment(ctx, 201)
	require.EqualValues(t, 3, committed.GetStats().GetDeleteNumRows())
	require.Empty(t, committed.GetDeltalogs())
	paths, err := packed.GetDeltaLogPathsFromManifest(committed.GetManifestPath(), cfg)
	require.NoError(t, err)
	require.Equal(t, []string{base + "/_delta/9001"}, paths)

	// The worker may downgrade its response if another coordinator polls.
	legacy := &datapb.CompactionSegment{
		SegmentID: 201, Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{
			LogID: 9001, EntriesNum: 3, MemorySize: 128, LogPath: paths[0],
		}}}},
	}
	require.NoError(t, task.SaveSegmentMeta([]*datapb.CompactionSegment{legacy}))
	require.Equal(t, committed.GetManifestPath(), mt.GetSegment(ctx, 201).GetManifestPath())
	require.EqualValues(t, 3, mt.GetSegment(ctx, 201).GetStats().GetDeleteNumRows())
	v3.ManifestDelta.DeltaLogs[0].NumEntries++
	require.ErrorIs(t, task.SaveSegmentMeta([]*datapb.CompactionSegment{v3}), merr.ErrDataIntegrity)
	require.Equal(t, committed.GetManifestPath(), mt.GetSegment(ctx, 201).GetManifestPath())
	require.EqualValues(t, 3, mt.GetSegment(ctx, 201).GetStats().GetDeleteNumRows())

	// A chunked catalog retry may find the legacy file already installed
	// while the manifest-backed target still needs its pointer published.
	fresh := l0DeltaOutput(201, base)
	fresh.ManifestDelta.DeltaLogs[0].LogId = 9003
	fresh.ManifestDelta.DeltaLogs[0].Path = base + "/_delta/9003"
	require.NoError(t, task.SaveSegmentMeta([]*datapb.CompactionSegment{v2, fresh}))
	require.EqualValues(t, 5, mt.GetSegment(ctx, 200).GetStats().GetDeleteNumRows())
	require.EqualValues(t, 6, mt.GetSegment(ctx, 201).GetStats().GetDeleteNumRows())
	require.NotEqual(t, committed.GetManifestPath(), mt.GetSegment(ctx, 201).GetManifestPath())
}

func TestL0CompactionInvalidManifestDeltaDoesNotRetireInputs(t *testing.T) {
	base := "/tmp/insert_log/1/10/201"
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	inputs := []int64{100}
	initial := packed.MarshalManifestPath(base, 7)
	addL0SaveMetaFixture(t, mt, inputs,
		&datapb.SegmentInfo{ID: 200, State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV2},
		&datapb.SegmentInfo{ID: 201, State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3, ManifestPath: initial},
		&datapb.SegmentInfo{ID: 202, State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath(base, 0)})
	task := NewL0CompactionTask(&datapb.CompactionTask{Type: datapb.CompactionType_Level0DeleteCompaction, InputSegments: inputs}, nil, mt, nil)
	for _, tc := range []struct {
		name    string
		corrupt func(*datapb.CompactionSegment)
	}{
		{"v2 target", func(s *datapb.CompactionSegment) { s.SegmentID = 200 }},
		{"uncommitted target", func(s *datapb.CompactionSegment) { s.SegmentID = 202 }},
		{"empty delta", func(s *datapb.CompactionSegment) { s.ManifestDelta.DeltaLogs = nil }},
		{"missing files", func(s *datapb.CompactionSegment) {
			s.ManifestDelta = nil
			s.Stats = &datapb.Statistics{DeltaBinlogCount: 1, DeleteNumRows: 3}
		}},
		{"missing partial result", func(s *datapb.CompactionSegment) {
			s.Stats = &datapb.Statistics{DeltaBinlogCount: 2}
		}},
		{"nil file", func(s *datapb.CompactionSegment) { s.ManifestDelta.DeltaLogs[0] = nil }},
		{"missing path", func(s *datapb.CompactionSegment) { s.ManifestDelta.DeltaLogs[0].Path = "" }},
		{"other base", func(s *datapb.CompactionSegment) { s.ManifestDelta.DeltaLogs[0].Path = "/other/_delta/9001" }},
		{"missing rows", func(s *datapb.CompactionSegment) { s.ManifestDelta.DeltaLogs[0].NumEntries = 0 }},
		{"ambiguous", func(s *datapb.CompactionSegment) { s.Deltalogs = []*datapb.FieldBinlog{{}} }},
		{"wrong delta type", func(s *datapb.CompactionSegment) { s.ManifestDelta.Stats = []*datapb.ManifestStatEntry{{}} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := l0DeltaOutput(201, base)
			tc.corrupt(bad)
			require.ErrorIs(t, task.SaveSegmentMeta([]*datapb.CompactionSegment{bad}), merr.ErrDataIntegrity)
			require.Equal(t, commonpb.SegmentState_Flushed, mt.GetSegment(t.Context(), 100).GetState())
			require.Equal(t, initial, mt.GetSegment(t.Context(), 201).GetManifestPath())
		})
	}
}

func addL0SaveMetaFixture(t *testing.T, mt *meta.Meta, inputIDs []int64, targets ...*datapb.SegmentInfo) {
	t.Helper()
	for _, id := range inputIDs {
		require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:    id,
			State: commonpb.SegmentState_Flushed,
			Level: datapb.SegmentLevel_L0,
		})))
	}
	for _, target := range targets {
		require.NoError(t, mt.AddSegment(context.Background(), meta.NewSegmentInfo(target)))
	}
}

func l0DeltaOutput(segmentID int64, basePath string) *datapb.CompactionSegment {
	return &datapb.CompactionSegment{
		SegmentID: segmentID,
		ManifestDelta: &datapb.SegmentManifestDelta{
			DeltaLogs: []*datapb.ManifestDeltaLog{{LogId: 9001, Path: basePath + "/_delta/9001", NumEntries: 3, MemorySize: 128}},
		},
	}
}

func requireL0InputsRetired(t *testing.T, mt *meta.Meta, inputIDs []int64) {
	t.Helper()
	for _, id := range inputIDs {
		seg := mt.GetSegment(context.Background(), id)
		require.Equal(t, commonpb.SegmentState_Dropped, seg.GetState())
		require.True(t, seg.GetCompacted())
	}
}

// A V3 delta target retired (dropped) by a concurrent compaction while the L0
// plan was executing must not wedge the task: saveSegmentMeta skips it before
// any manifest I/O, and the input L0 segments are still retired so the task
// reaches meta_saved instead of re-polling a permanent error forever.
func TestL0CompactionSaveSegmentMetaSkipsDroppedV3Target(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/240"
	manifest7 := packed.MarshalManifestPath(basePath, 7)
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	inputs := []int64{140, 141}
	addL0SaveMetaFixture(t, mt, inputs, &datapb.SegmentInfo{
		ID:             240,
		State:          commonpb.SegmentState_Dropped,
		StorageVersion: storage.StorageV3,
		ManifestPath:   manifest7,
	})

	var commitCount atomic.Int32
	mockCommit := mockey.Mock((*meta.Meta).CommitSegmentManifests).To(
		func(m *meta.Meta, ctx context.Context, commits []meta.SegmentManifestCommit, extraOps ...meta.UpdateOperator) error {
			commitCount.Add(int32(len(commits)))
			return nil
		}).Build()
	defer mockCommit.UnPatch()

	task := NewL0CompactionTask(&datapb.CompactionTask{
		PlanID:        1,
		Type:          datapb.CompactionType_Level0DeleteCompaction,
		InputSegments: inputs,
	}, nil, mt, nil)

	require.NoError(t, task.SaveSegmentMeta([]*datapb.CompactionSegment{l0DeltaOutput(240, basePath)}))

	require.Zero(t, commitCount.Load(), "dropped target must not reach CommitSegmentManifests")
	require.Equal(t, manifest7, mt.GetSegment(context.Background(), 240).GetManifestPath())
	requireL0InputsRetired(t, mt, inputs)
}

// A target that passes the saveSegmentMeta health check but drops before the
// commit lands is skipped inside CommitSegmentManifests as a benign terminal
// outcome, so the batch still returns success. saveSegmentMeta must invoke the
// batch for the healthy target and let the input segments retire on its success;
// the per-target ErrSegmentNotFound swallow now lives in the primitive
// (TestCommitSegmentManifestsSkipsDroppedSegment).
func TestL0CompactionSaveSegmentMetaSwallowsNotFoundFromManifestCommit(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/241"
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	inputs := []int64{142, 143}
	addL0SaveMetaFixture(t, mt, inputs, &datapb.SegmentInfo{
		ID:             241,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath(basePath, 7),
	})

	var batchCalls atomic.Int32
	mockCommit := mockey.Mock((*meta.Meta).CommitSegmentManifests).To(
		func(m *meta.Meta, ctx context.Context, commits []meta.SegmentManifestCommit, extraOps ...meta.UpdateOperator) error {
			batchCalls.Add(1)
			// The primitive skips a target that vanished during manifest I/O and
			// still returns success, but the input-segment retirement folded into
			// the same batch (extraOps) still commits — simulate both.
			return m.UpdateSegmentsInfo(ctx, extraOps...)
		}).Build()
	defer mockCommit.UnPatch()

	task := NewL0CompactionTask(&datapb.CompactionTask{
		PlanID:        1,
		Type:          datapb.CompactionType_Level0DeleteCompaction,
		InputSegments: inputs,
	}, nil, mt, nil)

	require.NoError(t, task.SaveSegmentMeta([]*datapb.CompactionSegment{l0DeltaOutput(241, basePath)}))

	require.EqualValues(t, 1, batchCalls.Load())
	requireL0InputsRetired(t, mt, inputs)
}

// Any manifest commit failure other than a vanished segment must keep failing
// the save so the scheduler retries: the input segments stay live and the task
// does not reach meta_saved on a partially published result.
func TestL0CompactionSaveSegmentMetaFailsOnManifestCommitError(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/242"
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	inputs := []int64{144}
	addL0SaveMetaFixture(t, mt, inputs, &datapb.SegmentInfo{
		ID:             242,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath(basePath, 7),
	})

	mockCommit := mockey.Mock((*meta.Meta).CommitSegmentManifests).To(
		func(m *meta.Meta, ctx context.Context, commits []meta.SegmentManifestCommit, extraOps ...meta.UpdateOperator) error {
			return merr.WrapErrServiceInternalMsg("manifest commit failed")
		}).Build()
	defer mockCommit.UnPatch()

	task := NewL0CompactionTask(&datapb.CompactionTask{
		PlanID:        1,
		Type:          datapb.CompactionType_Level0DeleteCompaction,
		InputSegments: inputs,
	}, nil, mt, nil)

	require.Error(t, task.SaveSegmentMeta([]*datapb.CompactionSegment{l0DeltaOutput(242, basePath)}))

	seg := mt.GetSegment(context.Background(), 144)
	require.Equal(t, commonpb.SegmentState_Flushed, seg.GetState(), "inputs must not retire on a failed save")
	require.False(t, seg.GetCompacted())
}

// The batch's manifest generation must overlap rather than run serially: each
// mocked loon transaction (CommitSegmentManifests stage 2) blocks until all
// targets have entered, so a serial implementation stalls on the first and fails
// via the timeout error instead of hanging. This drives the real primitive end to
// end — atomic multi-lock acquisition, then the parallel per-target manifest I/O.
func TestL0CompactionSaveSegmentMetaCommitsV3TargetsInParallel(t *testing.T) {
	meta.MockManifestUpdateSubmissions(t)
	const targets = 3
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.ManifestCommitConcurrency.Key, "16")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.ManifestCommitConcurrency.Key)

	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	inputs := []int64{145}
	basePaths := make(map[int64]string, targets)
	targetInfos := make([]*datapb.SegmentInfo, 0, targets)
	output := make([]*datapb.CompactionSegment, 0, targets)
	for i := int64(0); i < targets; i++ {
		segID := 243 + i
		basePath := fmt.Sprintf("/tmp/milvus/insert_log/1/10/%d", segID)
		basePaths[segID] = basePath
		targetInfos = append(targetInfos, &datapb.SegmentInfo{
			ID:             segID,
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 7),
		})
		output = append(output, l0DeltaOutput(segID, basePath))
	}
	addL0SaveMetaFixture(t, mt, inputs, targetInfos...)

	release := make(chan struct{})
	var entered atomic.Int32
	mockCommit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, _ *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			if entered.Add(1) == targets {
				close(release)
			}
			select {
			case <-release:
				published, err := meta.AdvanceManifest(baseManifest, 1)
				return meta.MockManifestUpdateResult(published, nil), err
			case <-time.After(30 * time.Second):
				return meta.MockManifestUpdateResult("", nil), errors.New("v3 manifest commits did not overlap; batch fan-out is serial")
			}
		}).Build()
	defer mockCommit.UnPatch()

	task := NewL0CompactionTask(&datapb.CompactionTask{
		PlanID:        1,
		Type:          datapb.CompactionType_Level0DeleteCompaction,
		InputSegments: inputs,
	}, nil, mt, nil)

	require.NoError(t, task.SaveSegmentMeta(output))

	require.EqualValues(t, targets, entered.Load())
	requireL0InputsRetired(t, mt, inputs)
}

// TestSelectFlushedSegment_RespectsCommitTimestamp verifies that import segments
// with a commit_timestamp are excluded from L0 compaction when the trigger
// position is before the commit_timestamp.
func TestSelectFlushedSegment_RespectsCommitTimestamp(t *testing.T) {
	channel := "ch-1"

	// Import segment: start_position.ts=1000, commit_ts=5000.
	// Its effective timestamp is 5000 (controlled by segmentEffectiveTs).
	importSeg := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:              777,
		CollectionID:    1,
		PartitionID:     10,
		InsertChannel:   channel,
		State:           commonpb.SegmentState_Flushed,
		Level:           datapb.SegmentLevel_L1,
		CommitTimestamp: 5000,
		StartPosition:   &msgpb.MsgPosition{Timestamp: 1000},
	}}

	// applyFilters applies a SegmentFilter slice to a candidate list,
	// mirroring what meta.SelectSegments does internally.
	applyFilters := func(candidates []*meta.SegmentInfo, filters ...meta.SegmentFilter) []*meta.SegmentInfo {
		var result []*meta.SegmentInfo
		for _, seg := range candidates {
			pass := true
			for _, f := range filters {
				if !f.Match(seg) {
					pass = false
					break
				}
			}
			if pass {
				result = append(result, seg)
			}
		}
		return result
	}

	makeTask := func(triggerTs uint64) *L0CompactionTask {
		mockAlloc := allocator.NewMockAllocator(t)
		mockMeta := newTestCompactionMeta(t)
		mockMeta.EXPECT().SelectSegments(mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(ctx context.Context, filters ...meta.SegmentFilter) []*meta.SegmentInfo {
				return applyFilters([]*meta.SegmentInfo{importSeg}, filters...)
			})
		return NewL0CompactionTask(&datapb.CompactionTask{
			PlanID:       1,
			TriggerID:    19530,
			CollectionID: 1,
			PartitionID:  10,
			Type:         datapb.CompactionType_Level0DeleteCompaction,
			Channel:      channel,
			Pos:          &msgpb.MsgPosition{Timestamp: triggerTs},
		}, mockAlloc, mockMeta, nil)
	}

	t.Run("import segment not selected when trigger pos < commit_timestamp", func(t *testing.T) {
		// triggerTs=3000 < commit_ts=5000 → segment must NOT be selected
		task := makeTask(3000)
		selected, _, err := task.SelectFlushedSegment()
		assert.NoError(t, err)
		assert.Empty(t, selected, "import segment with commit_ts=5000 must not be selected at triggerTs=3000")
	})

	t.Run("import segment selected when trigger pos > commit_timestamp", func(t *testing.T) {
		// triggerTs=6000 > commit_ts=5000 → segment must be selected
		task := makeTask(6000)
		selected, _, err := task.SelectFlushedSegment()
		assert.NoError(t, err)
		assert.Len(t, selected, 1, "import segment with commit_ts=5000 must be selected at triggerTs=6000")
		assert.Equal(t, int64(777), selected[0].GetID())
	})
}
