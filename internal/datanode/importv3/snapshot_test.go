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

package importv3

import (
	"context"
	"path"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/internal/util/importutilv2/binlog"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPreImportV3SnapshotExpansionAndRetryRunID(t *testing.T) {
	paramtable.Init()
	instPatch := mockey.Mock(snapshotstorage.InstanceConfigFromParamtable).To(func(*paramtable.ComponentParam) *objectstorage.Config {
		return &objectstorage.Config{Address: "localhost:9000", BucketName: "source", CloudProvider: "aws"}
	}).Build()
	defer instPatch.UnPatch()

	schema := &schemapb.CollectionSchema{
		Name: "target",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
	m1 := packed.MarshalManifestPath("root/insert_log/1/10/101", 1)
	m2 := packed.MarshalManifestPath("root/insert_log/1/20/102", 1)
	snapshot := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Id: 2, CollectionId: 1},
		Collection: &datapb.CollectionDescription{
			Schema:     schema,
			Partitions: map[string]int64{"p1": 10, "p2": 20},
		},
		Segments: []*datapb.SegmentDescription{
			{
				SegmentId: 102, PartitionId: 20, ChannelName: "ch1",
				SegmentLevel: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
				ManifestPath: m2, CommitTimestamp: 200, NumOfRows: 800,
				Stats: &datapb.Statistics{InsertBinlogSize: 2048},
			},
			{
				SegmentId: 101, PartitionId: 10, ChannelName: "ch0",
				SegmentLevel: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
				ManifestPath: m1, CommitTimestamp: 100, NumOfRows: 500,
				Stats: &datapb.Statistics{InsertBinlogSize: 1024},
			},
			{
				SegmentId: 900, PartitionId: common.AllPartitionsID, ChannelName: "ch0",
				SegmentLevel: datapb.SegmentLevel_L0, StorageVersion: storage.StorageV2,
				Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "root/delta_log/1/0/900/1"}}}},
			},
		},
		Layout: datapb.SnapshotLayout_SnapshotLayoutReferenced,
	}
	metadata := &datapb.SnapshotMetadata{
		FormatVersion: int32(snapshotstorage.SnapshotFormatVersion),
		SnapshotInfo:  snapshot.SnapshotInfo,
		Collection:    snapshot.Collection,
		Layout:        snapshot.Layout,
	}
	readMeta := mockey.Mock((*snapshotstorage.SnapshotReader).ReadMetadata).Return(metadata, nil).Build()
	defer readMeta.UnPatch()
	readSnap := mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshotFromMetadata).Return(snapshot, nil).Build()
	defer readSnap.UnPatch()

	uri := "s3://source/root/snapshots/1/metadata/2.json"
	options := []*commonpb.KeyValuePair{
		{Key: importutilv2.BackupFlag, Value: "true"},
		{Key: importutilv2.SourceType, Value: importutilv2.SourceTypeSnapshot},
		{Key: importutilv2.SnapshotSourceURI, Value: uri},
		{Key: importutilv2.SnapshotLayout, Value: "referenced"},
		{Key: importutilv2.PartitionMapping, Value: `{"p1":"dst1","p2":"dst2"}`},
		{Key: importutilv2.SnapshotPChannelEndTs, Value: `{"ch0":"450000000000000150","ch1":"450000000000000250"}`},
	}

	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	makeReq := func(runID int64) *datapb.PreImportRequest {
		return &datapb.PreImportRequest{
			JobID: 10, TaskID: 20, RunId: runID, CollectionID: 1,
			PartitionIDs: []int64{100, 200},
			Schema:       schema,
			ImportFiles: []*internalpb.ImportFile{{
				SnapshotSource: &internalpb.SnapshotImportSource{Version: importutilv2.SnapshotPreparationVersion},
			}},
			Options:       options,
			StorageConfig: &indexpb.StorageConfig{},
		}
	}

	// Attempt 1 writes to import_v3/10/preimport/20/1.pb.
	task1 := NewPreImportTask(makeReq(1), cm, taskcommon.Resource{})
	require.Equal(t, int64(1), task1.RunID())
	res1, err := task1.Execute(context.Background())
	require.NoError(t, err)
	snapRes1, ok := res1.(*SnapshotPreImportResult)
	require.True(t, ok)
	require.Equal(t, metautil.BuildImportSnapshotPlanPath(10, 20, 1), snapRes1.PlanPath)

	raw, err := cm.Read(context.Background(), path.Join(cm.RootPath(), snapRes1.PlanPath))
	require.NoError(t, err)
	plan := &importv3pb.SnapshotImportPlan{}
	require.NoError(t, proto.Unmarshal(raw, plan))
	require.Equal(t, int64(1), plan.GetRunId())
	require.Len(t, plan.GetEntries(), 2)
	// Sorted by ascending segment_id (101 then 102) with deterministic 1-based file IDs.
	require.Equal(t, int64(1), plan.GetEntries()[0].GetFile().GetId())
	require.Equal(t, m1, plan.GetEntries()[0].GetFile().GetSnapshotSource().GetManifestPath())
	require.Equal(t, int64(100), plan.GetEntries()[0].GetFile().GetSnapshotSource().GetTargetPartitionId())
	require.Equal(t, int64(1024), plan.GetEntries()[0].GetPackingBytes())
	require.Equal(t, int64(500), plan.GetEntries()[0].GetNumRows())

	require.Equal(t, int64(2), plan.GetEntries()[1].GetFile().GetId())
	require.Equal(t, m2, plan.GetEntries()[1].GetFile().GetSnapshotSource().GetManifestPath())
	require.Equal(t, int64(200), plan.GetEntries()[1].GetFile().GetSnapshotSource().GetTargetPartitionId())
	require.Equal(t, int64(2048), plan.GetEntries()[1].GetPackingBytes())
	require.Equal(t, int64(800), plan.GetEntries()[1].GetNumRows())
	require.Len(t, plan.GetL0Sources(), 3) // (ch0, -1), (ch0, 10), (ch1, 20)

	// Retry attempt 2 writes to a disjoint path .../2.pb with run_id=2.
	task2 := NewPreImportTask(makeReq(2), cm, taskcommon.Resource{})
	require.Equal(t, int64(2), task2.RunID())
	res2, err := task2.Execute(context.Background())
	require.NoError(t, err)
	require.Equal(t, metautil.BuildImportSnapshotPlanPath(10, 20, 2), res2.(*SnapshotPreImportResult).PlanPath)
}

func TestExecuteReshardPlanSnapshotMultiScopeBoundedL0AndPartitionMapping(t *testing.T) {
	initReshardPipelineParams(t)
	fix := newReshardPipelineFixture()

	ver := importutilv2.EncodeSnapshotSourceVersion(importutilv2.SnapshotSourceCapabilities{
		SharedL0:         true,
		PartitionMapping: true,
		Bounded:          true,
	})
	m1 := packed.MarshalManifestPath("root/insert_log/1/10/1", 1)
	m2 := packed.MarshalManifestPath("root/insert_log/1/10/2", 1)
	m3 := packed.MarshalManifestPath("root/insert_log/1/20/3", 1)
	files := []*internalpb.ImportFile{
		{
			Id: 1,
			SnapshotSource: &internalpb.SnapshotImportSource{
				Version: ver, ManifestPath: m1, SourceCommitTimestamp: 50,
				SourceChannel: "ch0", SourcePartitionId: 10, TargetPartitionId: 100,
			},
		},
		{
			Id: 2,
			SnapshotSource: &internalpb.SnapshotImportSource{
				Version: ver, ManifestPath: m2, SourceCommitTimestamp: 60,
				SourceChannel: "ch0", SourcePartitionId: 10, TargetPartitionId: 100,
			},
		},
		{
			Id: 3,
			SnapshotSource: &internalpb.SnapshotImportSource{
				Version: ver, ManifestPath: m3, SourceCommitTimestamp: 70,
				SourceChannel: "ch1", SourcePartitionId: 20, TargetPartitionId: 200,
			},
		},
	}
	l0Sources := []*internalpb.SnapshotImportL0Source{
		{SourceChannel: "ch0", SourcePartitionId: common.AllPartitionsID, LegacyL0Deltalogs: []string{"root/delta/ch0_all"}},
		{SourceChannel: "ch0", SourcePartitionId: 10, LegacyL0Deltalogs: []string{"root/delta/ch0_p10"}},
		{SourceChannel: "ch1", SourcePartitionId: 20, LegacyL0Deltalogs: []string{"root/delta/ch1_p20"}},
	}
	options := []*commonpb.KeyValuePair{
		{Key: importutilv2.BackupFlag, Value: "true"},
		{Key: importutilv2.SourceType, Value: importutilv2.SourceTypeSnapshot},
		{Key: importutilv2.SnapshotSourceURI, Value: "s3://source/root/snapshots/1/metadata/2.json"},
		{Key: importutilv2.SnapshotLayout, Value: "referenced"},
		{Key: importutilv2.PartitionMapping, Value: `{"p1":"dst1","p2":"dst2"}`},
		{Key: importutilv2.SnapshotPChannelEndTs, Value: `{"ch0":"450000000000000150","ch1":"450000000000000250"}`},
	}

	deleteBudget := paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.GetAsInt64()
	plan := &importv3pb.ReshardTaskPlan{
		CollectionSchema:    fix.schema,
		Vchannels:           []string{"vch0"},
		PartitionIds:        []int64{100, 200},
		Files:               files,
		Options:             options,
		FragmentSize:        128 << 20,
		SnapshotL0Sources:   l0Sources,
		SnapshotDeleteBytes: deleteBudget * 3,
	}
	req := fix.request(plan, 1)

	backupBatch := func(ids ...int64) *storage.InsertData {
		ts := make([]int64, len(ids))
		for i := range ts {
			ts[i] = 100 + int64(i)
		}
		return &storage.InsertData{Data: map[int64]storage.FieldData{
			common.RowIDField:     &storage.Int64FieldData{Data: append([]int64(nil), ids...)},
			common.TimeStampField: &storage.Int64FieldData{Data: ts},
			100:                   &storage.Int64FieldData{Data: append([]int64(nil), ids...)},
		}}
	}

	var preparedScopes []string
	var preparedMergedPaths [][]string
	scopeHandles := map[string]*binlog.SnapshotL0Deletes{
		"ch0:10": {},
		"ch1:20": {},
	}
	preparePatch := mockey.Mock((*importutilv2.ReaderFactory).PrepareSnapshotDeletes).To(
		func(_ *importutilv2.ReaderFactory, _ context.Context, _ *schemapb.CollectionSchema,
			scopeFiles []*internalpb.ImportFile, merged *internalpb.SnapshotImportL0Source, gotDelBudget, gotBitmapBudget int64,
		) (*binlog.SnapshotL0Deletes, error) {
			require.Equal(t, deleteBudget, gotDelBudget)
			require.Equal(t, deleteBudget*2, gotBitmapBudget)
			key := merged.GetSourceChannel() + ":" + string(rune('0'+merged.GetSourcePartitionId()/10)) + "0"
			preparedScopes = append(preparedScopes, key)
			preparedMergedPaths = append(preparedMergedPaths, append([]string(nil), merged.GetLegacyL0Deltalogs()...))
			if merged.GetSourceChannel() == "ch0" {
				require.Len(t, scopeFiles, 2)
				return scopeHandles["ch0:10"], nil
			}
			require.Len(t, scopeFiles, 1)
			return scopeHandles["ch1:20"], nil
		}).Build()
	defer preparePatch.UnPatch()

	batchesByFile := map[int64]*storage.InsertData{
		1: backupBatch(1, 2),
		2: backupBatch(3),
		3: backupBatch(4, 5, 6, 7),
	}
	readerPatch := mockey.Mock((*importutilv2.ReaderFactory).NewReader).To(
		func(_ *importutilv2.ReaderFactory, _ context.Context, _ *schemapb.CollectionSchema, file *internalpb.ImportFile,
			_ int, gotDelBudget int64, shared *binlog.SnapshotL0Deletes,
		) (importutilv2.Reader, error) {
			require.Equal(t, deleteBudget, gotDelBudget)
			if file.GetSnapshotSource().GetSourceChannel() == "ch0" {
				require.Same(t, scopeHandles["ch0:10"], shared)
			} else {
				require.Same(t, scopeHandles["ch1:20"], shared)
			}
			return &scriptReader{batches: []*storage.InsertData{batchesByFile[file.GetId()]}}, nil
		}).Build()
	defer readerPatch.UnPatch()

	recorder := &reshardCallRecorder{}
	mockReshardBoundaries(t, nil, recorder)

	progress := NewReshardProgress()
	require.NoError(t, executeReshardPlan(context.Background(), storage.NewLocalChunkManager(), req, plan, nil, nil, NewMetrics(1), progress, 1<<30))

	// Verified scope-by-scope L0 preparation with channel-wide + partition-local merge.
	require.Equal(t, []string{"ch0:10", "ch1:20"}, preparedScopes)
	require.Equal(t, [][]string{
		{"root/delta/ch0_all", "root/delta/ch0_p10"},
		{"root/delta/ch1_p20"},
	}, preparedMergedPaths)

	// Verified exact partition_mapping routing: 3 rows -> partition 100, 4 rows -> partition 200.
	require.Len(t, recorder.published, 1)
	rowsByPart := make(map[int64]int64)
	for _, frag := range recorder.published[0].GetFragments() {
		rowsByPart[frag.GetPartitionId()] += frag.GetRows()
	}
	require.Equal(t, map[int64]int64{100: 3, 200: 4}, rowsByPart)

	// Verified per-file progress tracking.
	hashed := make(map[int64]int64)
	for _, sp := range progress.SourceProgresses() {
		hashed[sp.GetFileId()] = sp.GetHashedRows()
	}
	require.Equal(t, map[int64]int64{1: 2, 2: 1, 3: 4}, hashed)
}

func TestExecuteReshardPlanSnapshotNoSharedL0AndZeroRows(t *testing.T) {
	initReshardPipelineParams(t)
	fix := newReshardPipelineFixture()

	ver := importutilv2.EncodeSnapshotSourceVersion(importutilv2.SnapshotSourceCapabilities{})
	m1 := packed.MarshalManifestPath("root/insert_log/1/10/1", 1)
	plan := &importv3pb.ReshardTaskPlan{
		CollectionSchema: fix.schema,
		Vchannels:        []string{"vch0"},
		PartitionIds:     []int64{10},
		Files: []*internalpb.ImportFile{{
			Id: 1,
			SnapshotSource: &internalpb.SnapshotImportSource{
				Version: ver, ManifestPath: m1, SourceCommitTimestamp: 50,
			},
		}},
		Options: []*commonpb.KeyValuePair{
			{Key: importutilv2.BackupFlag, Value: "true"},
			{Key: importutilv2.SourceType, Value: importutilv2.SourceTypeSnapshot},
			{Key: importutilv2.SnapshotSourceURI, Value: "s3://source/root/snapshots/1/metadata/2.json"},
			{Key: importutilv2.SnapshotLayout, Value: "referenced"},
		},
		FragmentSize:        128 << 20,
		SnapshotDeleteBytes: paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.GetAsInt64(),
	}
	req := fix.request(plan, 1)

	preparePatch := mockey.Mock((*importutilv2.ReaderFactory).PrepareSnapshotDeletes).To(
		func(*importutilv2.ReaderFactory, context.Context, *schemapb.CollectionSchema, []*internalpb.ImportFile, *internalpb.SnapshotImportL0Source, int64, int64) (*binlog.SnapshotL0Deletes, error) {
			t.Fatal("PrepareSnapshotDeletes must not be called when SnapshotL0Sources is empty")
			return nil, nil
		}).Build()
	defer preparePatch.UnPatch()

	readerPatch := mockey.Mock((*importutilv2.ReaderFactory).NewReader).To(
		func(_ *importutilv2.ReaderFactory, _ context.Context, _ *schemapb.CollectionSchema, _ *internalpb.ImportFile,
			_ int, gotDelBudget int64, shared *binlog.SnapshotL0Deletes,
		) (importutilv2.Reader, error) {
			require.Positive(t, gotDelBudget)
			require.Nil(t, shared)
			return &scriptReader{batches: nil}, nil // 0 surviving rows
		}).Build()
	defer readerPatch.UnPatch()

	recorder := &reshardCallRecorder{}
	mockReshardBoundaries(t, nil, recorder)

	require.NoError(t, executeReshardPlan(context.Background(), storage.NewLocalChunkManager(), req, plan, nil, nil, NewMetrics(1), NewReshardProgress(), 1<<30))
	require.Len(t, recorder.published, 1)
	require.Equal(t, req.GetRunId(), recorder.published[0].GetRunId())
	require.Empty(t, recorder.published[0].GetFragments())
}

func TestExecuteReshardPlanSnapshotValidationRejections(t *testing.T) {
	initReshardPipelineParams(t)
	fix := newReshardPipelineFixture()

	baseOpts := []*commonpb.KeyValuePair{
		{Key: importutilv2.BackupFlag, Value: "true"},
		{Key: importutilv2.SourceType, Value: importutilv2.SourceTypeSnapshot},
		{Key: importutilv2.SnapshotSourceURI, Value: "s3://source/root/snapshots/1/metadata/2.json"},
		{Key: importutilv2.SnapshotLayout, Value: "referenced"},
	}

	t.Run("unexpanded_preparation_descriptor", func(t *testing.T) {
		plan := &importv3pb.ReshardTaskPlan{
			CollectionSchema: fix.schema,
			Vchannels:        []string{"vch0"},
			PartitionIds:     []int64{10},
			Files: []*internalpb.ImportFile{{
				SnapshotSource: &internalpb.SnapshotImportSource{Version: importutilv2.SnapshotPreparationVersion},
			}},
			Options:      baseOpts,
			FragmentSize: 128 << 20,
		}
		err := executeReshardPlan(context.Background(), storage.NewLocalChunkManager(), fix.request(plan, 1), plan, nil, nil, NewMetrics(1), NewReshardProgress(), 1<<30)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	})

	t.Run("missing_mapped_target_partition", func(t *testing.T) {
		ver := importutilv2.EncodeSnapshotSourceVersion(importutilv2.SnapshotSourceCapabilities{PartitionMapping: true})
		plan := &importv3pb.ReshardTaskPlan{
			CollectionSchema: fix.schema,
			Vchannels:        []string{"vch0"},
			PartitionIds:     []int64{100},
			Files: []*internalpb.ImportFile{{
				Id: 1,
				SnapshotSource: &internalpb.SnapshotImportSource{
					Version:           ver,
					ManifestPath:      packed.MarshalManifestPath("root/insert_log/1/10/1", 1),
					TargetPartitionId: 200,
				},
			}},
			Options:      append(append([]*commonpb.KeyValuePair(nil), baseOpts...), &commonpb.KeyValuePair{Key: importutilv2.PartitionMapping, Value: `{"p1":"dst2"}`}),
			FragmentSize: 128 << 20,
		}
		err := executeReshardPlan(context.Background(), storage.NewLocalChunkManager(), fix.request(plan, 1), plan, nil, nil, NewMetrics(1), NewReshardProgress(), 1<<30)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	})
}
