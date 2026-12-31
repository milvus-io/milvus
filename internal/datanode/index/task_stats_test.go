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
	"context"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/datanode/testutil"
	"github.com/milvus-io/milvus/internal/datanode/util"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/flushcommon/mock_util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/indexcgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/cgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func captureStatsTaskLogs(t *testing.T) *mlog.TestSink {
	t.Helper()

	return mlog.CaptureGlobalLogs(t, &mlog.Config{
		Level:             "debug",
		Format:            "text",
		DisableCaller:     true,
		DisableTimestamp:  true,
		DisableStacktrace: true,
	})
}

func statsLogSentinel(parts ...string) string {
	return strings.Join(parts, "_")
}

func statsLogCredentialJSON(value string) string {
	return `{"private_key":"` + value + `"}`
}

func TestTaskStatsSuite(t *testing.T) {
	suite.Run(t, new(TaskStatsSuite))
}

type TaskStatsSuite struct {
	suite.Suite

	collectionID int64
	partitionID  int64
	clusterID    string
	schema       *schemapb.CollectionSchema

	mockBinlogIO     *mock_util.MockBinlogIO
	mockChunkManager *mocks.ChunkManager
	segWriter        *testutil.SegmentWriter
}

func (s *TaskStatsSuite) SetupSuite() {
	s.collectionID = 100
	s.partitionID = 101
	s.clusterID = "102"
}

func (s *TaskStatsSuite) SetupSubTest() {
	paramtable.Init()
	s.mockBinlogIO = mock_util.NewMockBinlogIO(s.T())
	s.mockChunkManager = mocks.NewChunkManager(s.T())
}

func (s *TaskStatsSuite) GenSegmentWriterWithBM25(magic int64) {
	segWriter, err := testutil.NewSegmentWriter(s.schema, 100, statsBatchSize, magic, s.partitionID, s.collectionID, []int64{102})
	s.Require().NoError(err)

	v := storage.Value{
		PK:        storage.NewInt64PrimaryKey(magic),
		Timestamp: int64(tsoutil.ComposeTSByTime(getMilvusBirthday())),
		Value:     genRowWithBM25(magic),
	}
	err = segWriter.Write(&v)
	s.Require().NoError(err)
	segWriter.RootPath = "root_path"

	s.segWriter = segWriter
}

func (s *TaskStatsSuite) TestSortSegmentWithBM25() {
	s.Run("normal case", func() {
		s.schema = genCollectionSchemaWithBM25()
		field := s.schema.Fields[3]
		field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"})
		s.GenSegmentWriterWithBM25(0)
		kvs, fBinlogs, err := s.segWriter.Serialize(allocator.NewLocalAllocator(0, math.MaxInt64))
		s.NoError(err)
		s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, paths []string) ([][]byte, error) {
			result := make([][]byte, len(paths))
			for i, path := range paths {
				result[i] = kvs[path]
			}
			return result, nil
		})
		s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil)

		ctx, cancel := context.WithCancel(context.Background())

		testTaskKey := Key{ClusterID: s.clusterID, TaskID: 100}
		manager := NewTaskManager(ctx)
		attempt := &StatsTaskInfo{SegID: 1}
		manager.LoadOrStoreStatsTask(s.clusterID, testTaskKey.TaskID, attempt)
		task := NewStatsTask(ctx, cancel, &workerpb.CreateStatsRequest{
			SubJobType:      indexpb.StatsSubJob_Sort,
			CollectionID:    s.collectionID,
			PartitionID:     s.partitionID,
			ClusterID:       s.clusterID,
			TaskID:          testTaskKey.TaskID,
			TargetSegmentID: 1,
			InsertLogs:      lo.Values(fBinlogs),
			Schema:          s.schema,
			NumRows:         2, // The output contains only one row.
			StartLogID:      0,
			EndLogID:        7,
			BinlogMaxSize:   64 * 1024 * 1024,
			StorageConfig: &indexpb.StorageConfig{
				RootPath: "root_path",
			},
		}, manager, attempt, s.mockChunkManager, nil, taskcommon.Resource{})
		task.binlogIO = s.mockBinlogIO

		err = task.PreExecute(ctx)
		s.Require().NoError(err)
		var captured *indexcgopb.BuildIndexInfo
		build := mockey.Mock(indexcgowrapper.CreateTextIndexFromArrow).To(
			func(_ context.Context, info *indexcgopb.BuildIndexInfo, reader array.RecordReader) (indexcgowrapper.CodecIndex, error) {
				defer reader.Release()
				captured = info
				if !reader.Next() || reader.Record().NumRows() != 1 {
					return nil, errors.New("expected one sorted row")
				}
				return manifestStatsTextIndex{}, nil
			}).Build()
		defer build.UnPatch()
		s.Require().NoError(task.Execute(ctx))
		s.Require().NotNil(captured)
		s.EqualValues(1, captured.GetNumRows())
		s.EqualValues(2, task.req.GetNumRows())
		s.Len(attempt.InsertLogs, 5)
		s.Contains(attempt.TextStatsLogs, int64(101))

		// check bm25 log
		s.Equal(1, len(manager.statsTasks))
		for key, task := range manager.statsTasks {
			s.Equal(testTaskKey.ClusterID, key.ClusterID)
			s.Equal(testTaskKey.TaskID, key.TaskID)
			s.Equal(1, len(task.Bm25Logs))
		}
	})

	s.Run("upload bm25 binlog failed", func() {
		s.schema = genCollectionSchemaWithBM25()
		field := s.schema.Fields[3]
		field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"})
		s.GenSegmentWriterWithBM25(0)
		kvs, fBinlogs, err := s.segWriter.Serialize(allocator.NewLocalAllocator(0, math.MaxInt64))
		s.NoError(err)
		s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, paths []string) ([][]byte, error) {
			result := make([][]byte, len(paths))
			for i, path := range paths {
				result[i] = kvs[path]
			}
			return result, nil
		})
		s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(errors.New("mock error")).Once()

		ctx, cancel := context.WithCancel(context.Background())

		testTaskKey := Key{ClusterID: s.clusterID, TaskID: 100}
		manager := NewTaskManager(ctx)
		attempt := &StatsTaskInfo{SegID: 1}
		manager.LoadOrStoreStatsTask(s.clusterID, testTaskKey.TaskID, attempt)
		task := NewStatsTask(ctx, cancel, &workerpb.CreateStatsRequest{
			SubJobType:      indexpb.StatsSubJob_Sort,
			CollectionID:    s.collectionID,
			PartitionID:     s.partitionID,
			ClusterID:       s.clusterID,
			TaskID:          testTaskKey.TaskID,
			TargetSegmentID: 1,
			InsertLogs:      lo.Values(fBinlogs),
			Schema:          s.schema,
			NumRows:         1,
			StartLogID:      0,
			EndLogID:        7,
			BinlogMaxSize:   64 * 1024 * 1024,
			StorageConfig: &indexpb.StorageConfig{
				RootPath: "root_path",
			},
		}, manager, attempt, s.mockChunkManager, nil, taskcommon.Resource{})
		task.binlogIO = s.mockBinlogIO

		err = task.PreExecute(ctx)
		s.Require().NoError(err)
		build := mockey.Mock(indexcgowrapper.CreateTextIndexFromArrow).Return(nil, errors.New("unexpected index build")).Build()
		defer build.UnPatch()
		err = task.Execute(ctx)
		s.ErrorContains(err, "mock error")
		s.Zero(build.Times())
	})
}

func (s *TaskStatsSuite) TestPreExecuteDoesNotLogStorageCredentials() {
	logs := captureStatsTaskLogs(s.T())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	accessKey := statsLogSentinel("STORAGE", "ACCESS", "KEY", "SENTINEL")
	secretKey := statsLogSentinel("STORAGE", "SECRET", "KEY", "SENTINEL")
	caCert := statsLogSentinel("STORAGE", "CA", "CERT", "SENTINEL")
	gcpCredential := statsLogSentinel("GCP", "CREDENTIAL", "JSON", "SENTINEL")

	manager := NewTaskManager(ctx)
	task := NewStatsTask(ctx, cancel, &workerpb.CreateStatsRequest{
		ClusterID:    s.clusterID,
		TaskID:       100,
		CollectionID: s.collectionID,
		PartitionID:  s.partitionID,
		SegmentID:    102,
		StorageConfig: &indexpb.StorageConfig{
			Address:           "storage.example.test",
			StorageType:       "s3",
			BucketName:        "stats-bucket",
			RootPath:          "stats/root",
			AccessKeyID:       accessKey,
			SecretAccessKey:   secretKey,
			SslCACert:         caCert,
			GcpCredentialJSON: statsLogCredentialJSON(gcpCredential),
		},
	}, manager, nil, s.mockChunkManager, nil, taskcommon.Resource{})

	err := task.PreExecute(ctx)
	s.Require().NoError(err)
	output := logs.String()
	s.NotContains(output, accessKey)
	s.NotContains(output, secretKey)
	s.NotContains(output, caCert)
	s.NotContains(output, gcpCredential)
	s.Contains(output, "storageConfig")
	s.Contains(output, "storage.example.test")
	s.Contains(output, "stats-bucket")
	s.Contains(output, "stats/root")
	s.Contains(output, "s3")
	s.Contains(output, "<redacted>")
}

func (s *TaskStatsSuite) TestBuildIndexParams() {
	s.Run("test storage v2 index params", func() {
		req := &workerpb.CreateStatsRequest{
			TaskID:                    1,
			CollectionID:              2,
			PartitionID:               3,
			TargetSegmentID:           4,
			TaskVersion:               5,
			CurrentScalarIndexVersion: int32(1),
			StorageVersion:            storage.StorageV2,
			InsertLogs:                []*datapb.FieldBinlog{},
			StorageConfig:             &indexpb.StorageConfig{RootPath: "/test/path"},
		}

		st := &statsTask{req: req}
		build := st.fieldIndexBuild()
		requests, err := build.Requests(context.Background(), []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_JSON}}, nil)
		s.Require().NoError(err)
		params := requests[0]
		s.Equal(storage.StorageV2, params.StorageVersion)
		s.NotNil(params.SegmentInsertFiles)
		s.Nil(params.GetStoragePluginContext())
	})

	s.Run("test external source spec params", func() {
		pluginContext := &indexcgopb.StoragePluginContext{
			EncryptionZoneId: 17,
			CollectionId:     2,
			EncryptionKey:    "unsafe-key",
		}
		req := &workerpb.CreateStatsRequest{
			TaskID:                    1,
			CollectionID:              2,
			PartitionID:               3,
			TargetSegmentID:           4,
			TaskVersion:               5,
			CurrentScalarIndexVersion: int32(1),
			StorageVersion:            storage.StorageV3,
			ManifestPath:              packed.MarshalManifestPath("source", 1),
			InsertLogs:                []*datapb.FieldBinlog{},
			StorageConfig:             &indexpb.StorageConfig{RootPath: "/test/path"},
			Schema: &schemapb.CollectionSchema{
				ExternalSource: "minio://localhost:9000/a-bucket/external",
				ExternalSpec:   `{"format":"parquet"}`,
			},
		}

		st := &statsTask{req: req, pluginContext: pluginContext}
		build := st.fieldIndexBuild()
		requests, err := build.Requests(context.Background(), []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_JSON}}, nil)
		s.Require().NoError(err)
		params := requests[0]
		s.Equal(req.GetSchema().GetExternalSource(), params.GetExternalSource())
		s.Equal(req.GetSchema().GetExternalSpec(), params.GetExternalSpec())
		s.Equal(req.GetManifestPath(), params.GetManifest())
		s.Equal("source/_stats/json_stats.101", params.GetStatsBasePath())
		s.Equal(pluginContext, params.GetStoragePluginContext())
	})
}

func (s *TaskStatsSuite) TestJSONKeyStatsPropagatesPluginContext() {
	const fieldID = int64(101)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pluginContext := &indexcgopb.StoragePluginContext{
		EncryptionZoneId: 17,
		CollectionId:     s.collectionID,
		EncryptionKey:    "unsafe-key",
	}
	req := &workerpb.CreateStatsRequest{
		ClusterID:       s.clusterID,
		TaskID:          100,
		CollectionID:    s.collectionID,
		PartitionID:     s.partitionID,
		TargetSegmentID: 102,
		TaskVersion:     1,
		NumRows:         10,
		StorageVersion:  storage.StorageV2,
		StorageConfig: &indexpb.StorageConfig{
			RootPath:    s.T().TempDir(),
			StorageType: "local",
		},
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{
				FieldID:  fieldID,
				Name:     "json",
				DataType: schemapb.DataType_JSON,
			},
		}},
		InsertLogs: []*datapb.FieldBinlog{{FieldID: fieldID}},
	}
	manager := NewTaskManager(ctx)
	attempt := &StatsTaskInfo{}
	manager.LoadOrStoreStatsTask(s.clusterID, req.GetTaskID(), attempt)
	task := NewStatsTask(ctx, cancel, req, manager, attempt, nil, pluginContext, taskcommon.Resource{})

	var captured *indexcgopb.BuildIndexInfo
	buildMock := mockey.Mock(indexcgowrapper.CreateJSONKeyStats).To(
		func(_ context.Context, info *indexcgopb.BuildIndexInfo) (*indexcgowrapper.JSONKeyStatsResult, error) {
			captured = info
			return &indexcgowrapper.JSONKeyStatsResult{
				MemSize: 10,
				Files:   map[string]int64{"json-stats": 10},
			}, nil
		}).Build()
	defer buildMock.UnPatch()

	req.JsonKeyStatsDataFormat = common.JSONStatsDataFormatVersion
	req.JsonStatsMaxShreddingColumns = 256
	req.JsonStatsShreddingRatioThreshold = 0.3
	req.JsonStatsWriteBatchSize = 81920
	err := task.createJSONKeyStats(ctx, task.fieldIndexBuild())
	s.Require().NoError(err)
	s.Require().NotNil(captured)
	s.Equal(pluginContext, captured.GetStoragePluginContext())
}

type manifestStatsTextIndex struct{ statsFakeTextIndex }

func (manifestStatsTextIndex) UpLoad() (*cgopb.IndexStats, error) {
	return &cgopb.IndexStats{SerializedIndexInfos: []*cgopb.SerializedIndexFileInfo{
		{FileName: "milvus_packed_inverted_index.v3", FileSize: 10},
	}}, nil
}

// TestStandaloneJSONKeyJobNegotiatesManifestCommit verifies the worker side of the
// request capability: only an opted-in JsonKeyIndexJob ships raw stats and
// leaves the manifest pointer at its base (DataCoord runs the manifest
// transaction), while the Sort sub-job still bakes stats into the target-segment
// manifest inline.
func TestStandaloneJSONKeyJobNegotiatesManifestCommit(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	const (
		clusterID = "c1"
		taskID    = int64(1)
		fieldID   = int64(500)
	)
	run := func(sub indexpb.StatsSubJob, enableDelta, failCommit bool) {
		cfg := &indexpb.StorageConfig{RootPath: t.TempDir(), StorageType: "local"}
		basePath := cfg.RootPath + "/insert_log/1/2/103"
		baseManifest, err := packed.CreateManifestForSegment(basePath, []string{"100"}, "parquet",
			[]packed.Fragment{{FilePath: basePath + "/source.parquet", EndRow: 10, RowCount: 10}}, cfg)
		require.NoError(t, err)
		mgr := NewTaskManager(ctx)
		attempt := &StatsTaskInfo{}
		mgr.LoadOrStoreStatsTask(clusterID, taskID, attempt)
		req := &workerpb.CreateStatsRequest{
			EnableManifestDelta:    enableDelta,
			ClusterID:              clusterID,
			TaskID:                 taskID,
			CollectionID:           1,
			PartitionID:            2,
			SegmentID:              103,
			TargetSegmentID:        103,
			TaskVersion:            1,
			NumRows:                10,
			StorageVersion:         storage.StorageV3,
			SubJobType:             sub,
			ManifestPath:           baseManifest,
			EnableJsonKeyStats:     true,
			JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion,
			StorageConfig:          cfg,
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: fieldID, Name: "json", DataType: schemapb.DataType_JSON},
			}},
			InsertLogs: []*datapb.FieldBinlog{{FieldID: fieldID}},
		}
		st := NewStatsTask(ctx, nil, req, mgr, attempt, nil, nil, taskcommon.Resource{})
		output := st.fieldIndexBuild()

		buildMock := mockey.Mock(indexcgowrapper.CreateJSONKeyStats).To(
			func(_ context.Context, _ *indexcgopb.BuildIndexInfo) (*indexcgowrapper.JSONKeyStatsResult, error) {
				return &indexcgowrapper.JSONKeyStatsResult{MemSize: 10, Files: map[string]int64{"json-stats": 10}, VoeFiles: []string{basePath + "/_voe/json.voe"}}, nil
			}).Build()
		defer buildMock.UnPatch()
		commitErr := errors.New("injected manifest commit failure")
		if failCommit {
			patch := mockey.Mock(packed.CommitManifestUpdates).Return("", commitErr).Build()
			defer patch.UnPatch()
		}

		err = st.createJSONKeyStats(ctx, output)
		if failCommit {
			require.ErrorIs(t, err, commitErr)
			require.Equal(t, baseManifest, output.Manifest)
			require.Empty(t, mgr.GetStatsTaskInfo(clusterID, taskID).Manifest,
				"failed manifest commits must not publish a successful worker result")
			return
		}
		require.NoError(t, err)
		info := mgr.GetStatsTaskInfo(clusterID, taskID)
		require.Equal(t, baseManifest, info.BaseManifest)
		require.NotEmpty(t, info.JSONKeyStatsLogs[fieldID].GetFiles())
		groups, err := packed.GetManifestVoeGroups(info.Manifest, cfg)
		require.NoError(t, err)
		if !enableDelta || sub == indexpb.StatsSubJob_Sort {
			require.Empty(t, info.JSONVoeGroups)
			require.Len(t, groups, 1)
			require.Equal(t, []string{basePath + "/_voe/json.voe"}, groups[0].Files)
		} else {
			require.Empty(t, groups)
			require.Len(t, info.JSONVoeGroups, 1)
			require.Equal(t, []string{basePath + "/_voe/json.voe"}, info.JSONVoeGroups[0].GetFiles())
		}
		_, stats, err := packed.NewStatsResolver(info.Manifest, cfg).WithJSONKeyStats(info.JSONKeyStatsLogs).TextAndJSONIndexStats()
		require.NoError(t, err)
		if !enableDelta || sub == indexpb.StatsSubJob_Sort {
			require.NotEqual(t, baseManifest, info.Manifest)
			require.NotNil(t, stats[fieldID], "worker must commit stats for legacy requests and Sort")
			require.Equal(t, taskID, stats[fieldID].GetBuildID())
			require.Equal(t, info.JSONKeyStatsLogs[fieldID].GetFiles(), stats[fieldID].GetFiles())
		} else {
			require.Equal(t, baseManifest, info.Manifest)
			require.Empty(t, stats, "opted-in standalone jobs leave the manifest commit to DataCoord")
		}
	}

	for _, enableDelta := range []bool{false, true} {
		run(indexpb.StatsSubJob_JsonKeyIndexJob, enableDelta, false)
		run(indexpb.StatsSubJob_Sort, enableDelta, false)
	}
	run(indexpb.StatsSubJob_JsonKeyIndexJob, false, true)
}

// TestStandaloneTextIndexJobNegotiatesManifestCommit is the text-index analog of
// TestStandaloneJSONKeyJobNegotiatesManifestCommit: a standalone TextIndexJob ships raw
// stats without baking only when opted in; legacy requests and Sort bake inline.
func TestStandaloneTextIndexJobNegotiatesManifestCommit(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	const (
		clusterID = "c1"
		taskID    = int64(1)
		fieldID   = int64(101)
	)
	run := func(sub indexpb.StatsSubJob, enableDelta, failCommit bool) {
		cfg := &indexpb.StorageConfig{RootPath: t.TempDir(), StorageType: "local"}
		basePath := cfg.RootPath + "/insert_log/1/2/103"
		baseManifest, err := packed.CreateManifestForSegment(basePath, []string{"100"}, "parquet",
			[]packed.Fragment{{FilePath: basePath + "/source.parquet", EndRow: 10, RowCount: 10}}, cfg)
		require.NoError(t, err)
		mgr := NewTaskManager(ctx)
		attempt := &StatsTaskInfo{}
		mgr.LoadOrStoreStatsTask(clusterID, taskID, attempt)
		req := &workerpb.CreateStatsRequest{
			EnableManifestDelta: enableDelta,
			ClusterID:           clusterID,
			TaskID:              taskID,
			CollectionID:        1,
			PartitionID:         2,
			SegmentID:           103,
			TargetSegmentID:     103,
			TaskVersion:         1,
			NumRows:             10,
			StorageVersion:      storage.StorageV3,
			SubJobType:          sub,
			ManifestPath:        baseManifest,
			StorageConfig:       cfg,
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{
					FieldID:    fieldID,
					Name:       "text",
					DataType:   schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{{Key: "enable_match", Value: "true"}},
				},
			}},
			InsertLogs: []*datapb.FieldBinlog{{FieldID: fieldID}},
		}
		st := NewStatsTask(ctx, nil, req, mgr, attempt, nil, nil, taskcommon.Resource{})
		output := st.fieldIndexBuild()

		buildMock := mockey.Mock(indexcgowrapper.CreateIndex).To(
			func(_ context.Context, _ *indexcgopb.BuildIndexInfo) (indexcgowrapper.CodecIndex, error) {
				return manifestStatsTextIndex{}, nil
			}).Build()
		defer buildMock.UnPatch()
		commitErr := errors.New("injected manifest commit failure")
		if failCommit {
			patch := mockey.Mock(packed.AddStatsToManifest).Return("", commitErr).Build()
			defer patch.UnPatch()
		}

		err = st.createTextIndex(ctx, output, nil)
		if failCommit {
			require.ErrorIs(t, err, commitErr)
			require.Equal(t, baseManifest, output.Manifest)
			require.Empty(t, mgr.GetStatsTaskInfo(clusterID, taskID).Manifest,
				"failed manifest commits must not publish a successful worker result")
			return
		}
		require.NoError(t, err)
		info := mgr.GetStatsTaskInfo(clusterID, taskID)
		require.Equal(t, baseManifest, info.BaseManifest)
		require.NotEmpty(t, info.TextStatsLogs[fieldID].GetFiles())
		stats, _, err := packed.NewStatsResolver(info.Manifest, cfg).WithJSONKeyStats(info.JSONKeyStatsLogs).TextAndJSONIndexStats()
		require.NoError(t, err)
		if !enableDelta || sub == indexpb.StatsSubJob_Sort {
			require.NotEqual(t, baseManifest, info.Manifest)
			require.NotNil(t, stats[fieldID], "worker must commit stats for legacy requests and Sort")
			require.Equal(t, taskID, stats[fieldID].GetBuildID())
			require.NotEmpty(t, stats[fieldID].GetFiles())
		} else {
			require.Equal(t, baseManifest, info.Manifest)
			require.Empty(t, stats, "opted-in standalone jobs leave the manifest commit to DataCoord")
		}
	}

	for _, enableDelta := range []bool{false, true} {
		run(indexpb.StatsSubJob_TextIndexJob, enableDelta, false)
		run(indexpb.StatsSubJob_Sort, enableDelta, false)
	}
	run(indexpb.StatsSubJob_TextIndexJob, false, true)
}

func statsStructTextBuildSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{{
		FieldID: 200, Name: "s", Fields: []*schemapb.FieldSchema{{
			FieldID: 201, Name: "s[text]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, ElementNullable: true,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.EnableMatchKey, Value: "true"},
				{Key: common.EnableAnalyzerKey, Value: "true"},
				{Key: common.ArrayTextMatchKey, Value: "true"},
				{Key: common.StructSubFieldAddedKey, Value: "true"},
			},
		}, {
			FieldID: 202, Name: "s[id]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
		}},
	}}}
}

func TestStructTextStatsBuildsStoredAndMissingChildren(t *testing.T) {
	paramtable.Init()
	for _, version := range []int64{storage.StorageV1, storage.StorageV3} {
		for _, present := range []bool{false, true} {
			for _, sub := range []indexpb.StatsSubJob{indexpb.StatsSubJob_TextIndexJob, indexpb.StatsSubJob_Sort} {
				t.Run(fmt.Sprintf("storage=%d/present=%t/sub=%s", version, present, sub), func(t *testing.T) {
					ctx := context.Background()
					cfg := &indexpb.StorageConfig{RootPath: t.TempDir(), StorageType: "local"}
					base := cfg.GetRootPath() + "/insert_log/1/2/3"
					var manifest string
					var logs []*datapb.FieldBinlog
					if version == storage.StorageV3 {
						columns := []string{"202"}
						if present {
							columns = append(columns, "201")
						}
						var err error
						manifest, err = packed.CreateManifestForSegment(base, columns, "parquet", []packed.Fragment{{FilePath: base + "/input.parquet", RowCount: 2, EndRow: 2}}, cfg)
						require.NoError(t, err)
					} else {
						logs = []*datapb.FieldBinlog{{FieldID: 202, Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: base + "/sibling.parquet"}}}}
						if present {
							logs = append(logs, &datapb.FieldBinlog{FieldID: 201, Binlogs: []*datapb.Binlog{{LogID: 2, LogPath: base + "/target.parquet"}}})
						}
					}
					mgr := NewTaskManager(ctx)
					info := &StatsTaskInfo{}
					mgr.LoadOrStoreStatsTask("c1", 10, info)
					req := &workerpb.CreateStatsRequest{
						ClusterID: "c1", TaskID: 10, CollectionID: 1, PartitionID: 2, SegmentID: 3, TargetSegmentID: 3,
						TaskVersion: 1, NumRows: 2, StorageVersion: version, SubJobType: sub, InsertLogs: logs,
						ManifestPath: manifest, StorageConfig: cfg, Schema: statsStructTextBuildSchema(), EnableManifestDelta: true,
					}
					st := NewStatsTask(ctx, nil, req, mgr, info, nil, nil, taskcommon.Resource{})
					output := st.fieldIndexBuild()
					build := mockey.Mock(indexcgowrapper.CreateIndex).To(func(_ context.Context, params *indexcgopb.BuildIndexInfo) (indexcgowrapper.CodecIndex, error) {
						require.Equal(t, int64(201), params.GetFieldSchema().GetFieldID())
						if version == storage.StorageV3 {
							require.NotNil(t, params.GetStructTextSource())
							require.Nil(t, params.GetStructTextSource().GetSiblingFieldSchema())
							require.Len(t, params.GetStructTextSource().GetCandidateSiblingSchemas(), 1)
							require.Equal(t, int64(202), params.GetStructTextSource().GetCandidateSiblingSchemas()[0].GetFieldID())
						} else if present {
							require.Nil(t, params.GetStructTextSource())
						} else {
							require.NotNil(t, params.GetStructTextSource())
							require.Equal(t, int64(202), params.GetStructTextSource().GetSiblingFieldSchema().GetFieldID())
							require.Empty(t, params.GetInsertFiles())
							require.Equal(t, []string{base + "/sibling.parquet"}, params.GetStructTextSource().GetSiblingInsertFiles())
						}
						return manifestStatsTextIndex{}, nil
					}).Build()
					defer build.UnPatch()
					require.NoError(t, st.createTextIndex(ctx, output, nil))
					stats := mgr.GetStatsTaskInfo("c1", 10).TextStatsLogs[201]
					require.NotNil(t, stats)
					require.EqualValues(t, 1, build.Times())
					require.NotEmpty(t, stats.GetFiles(), "stored and reconstructed children both produce ordinary persistent indexes")
					if manifest != "" && sub == indexpb.StatsSubJob_Sort {
						persisted, _, err := packed.NewStatsResolver(output.Manifest, cfg).TextAndJSONIndexStats()
						require.NoError(t, err)
						require.NotEmpty(t, persisted[201].GetFiles())
					}
				})
			}
		}
	}
}

func genCollectionSchemaWithBM25() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name:        "schema",
		Description: "schema",
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:  common.RowIDField,
				Name:     "row_id",
				DataType: schemapb.DataType_Int64,
			},
			{
				FieldID:  common.TimeStampField,
				Name:     "Timestamp",
				DataType: schemapb.DataType_Int64,
			},
			{
				FieldID:      100,
				Name:         "pk",
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
			},
			{
				FieldID:  101,
				Name:     "text",
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.MaxLengthKey,
						Value: "8",
					},
				},
			},
			{
				FieldID:  102,
				Name:     "sparse",
				DataType: schemapb.DataType_SparseFloatVector,
			},
		},
		Functions: []*schemapb.FunctionSchema{{
			Name:             "BM25",
			Id:               100,
			Type:             schemapb.FunctionType_BM25,
			InputFieldNames:  []string{"text"},
			InputFieldIds:    []int64{101},
			OutputFieldNames: []string{"sparse"},
			OutputFieldIds:   []int64{102},
		}},
	}
}

func genRowWithBM25(magic int64) map[int64]interface{} {
	ts := tsoutil.ComposeTSByTime(getMilvusBirthday())
	return map[int64]interface{}{
		common.RowIDField:     magic,
		common.TimeStampField: int64(ts),
		100:                   magic,
		101:                   "varchar",
		102:                   typeutil.CreateAndSortSparseFloatRow(map[uint32]float32{1: 1}),
	}
}

func getMilvusBirthday() time.Time {
	return time.Date(2019, time.Month(5), 30, 0, 0, 0, 0, time.UTC)
}

// nullable JSON may have no insert column binlog; getInsertFiles should allow empty paths (aligned with text index).
func TestCreateJSONKeyStats_NullableJSONMissingFieldBinlog(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	mgr := NewTaskManager(ctx)
	attempt := &StatsTaskInfo{SegID: 10}
	mgr.LoadOrStoreStatsTask("c1", 1, attempt)

	req := &workerpb.CreateStatsRequest{
		ClusterID:              "c1",
		TaskID:                 1,
		CollectionID:           100,
		PartitionID:            101,
		TargetSegmentID:        102,
		SegmentID:              103,
		InsertChannel:          "ch",
		TaskVersion:            1,
		JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion,
		StorageConfig:          &indexpb.StorageConfig{RootPath: "/root"},
		SubJobType:             indexpb.StatsSubJob_JsonKeyIndexJob,
		StorageVersion:         1,
		NumRows:                10,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64},
				{FieldID: 201, Name: "j", DataType: schemapb.DataType_JSON, Nullable: true},
			},
		},
	}
	ctx2, cancel := context.WithCancel(ctx)
	defer cancel()
	st := NewStatsTask(ctx2, cancel, req, mgr, attempt, nil, nil, taskcommon.Resource{})

	insertBinlogs := []*datapb.FieldBinlog{
		{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1}}},
	}

	var gotInsertFiles []string
	var gotNumRows int64
	m := mockey.Mock(indexcgowrapper.CreateJSONKeyStats).To(func(_ context.Context, info *indexcgopb.BuildIndexInfo) (*indexcgowrapper.JSONKeyStatsResult, error) {
		gotInsertFiles = info.InsertFiles
		gotNumRows = info.GetNumRows()
		return &indexcgowrapper.JSONKeyStatsResult{Files: map[string]int64{}}, nil
	}).Build()
	defer m.UnPatch()

	req.InsertLogs = insertBinlogs
	err := st.createJSONKeyStats(ctx, st.fieldIndexBuild())
	require.NoError(t, err)
	require.Empty(t, gotInsertFiles)
	require.Equal(t, int64(10), gotNumRows)
}

func TestCreateJSONKeyStats_NonNullableJSONMissingFieldBinlog(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	mgr := NewTaskManager(ctx)
	attempt := &StatsTaskInfo{SegID: 10}
	mgr.LoadOrStoreStatsTask("c1", 2, attempt)

	req := &workerpb.CreateStatsRequest{
		ClusterID:              "c1",
		TaskID:                 2,
		CollectionID:           100,
		PartitionID:            101,
		TargetSegmentID:        102,
		SegmentID:              103,
		InsertChannel:          "ch",
		TaskVersion:            1,
		JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion,
		StorageConfig:          &indexpb.StorageConfig{RootPath: "/root"},
		SubJobType:             indexpb.StatsSubJob_JsonKeyIndexJob,
		StorageVersion:         1,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64},
				{FieldID: 201, Name: "j", DataType: schemapb.DataType_JSON, Nullable: false},
			},
		},
	}
	ctx2, cancel := context.WithCancel(ctx)
	defer cancel()
	st := NewStatsTask(ctx2, cancel, req, mgr, attempt, nil, nil, taskcommon.Resource{})

	insertBinlogs := []*datapb.FieldBinlog{
		{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1}}},
	}

	req.InsertLogs = insertBinlogs
	err := st.createJSONKeyStats(ctx, st.fieldIndexBuild())
	require.Error(t, err)
	require.Contains(t, err.Error(), "field binlog not found for field 201")
}

// A recovered StorageV3 segment reloads with empty InsertLogs but an
// authoritative ManifestPath. The empty-InsertLogs guard must not skip the
// text-index build: the V3 build path reads the manifest, so gating only on an
// empty ManifestPath lets the manifest-aware build proceed.
func TestStatsExecute_EmptyInsertLogsProceedsWhenManifestSet(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	mgr := NewTaskManager(ctx)
	attempt := &StatsTaskInfo{SegID: 10}
	mgr.LoadOrStoreStatsTask("c1", 1, attempt)

	req := &workerpb.CreateStatsRequest{
		ClusterID:       "c1",
		TaskID:          1,
		CollectionID:    100,
		PartitionID:     101,
		TargetSegmentID: 102,
		SegmentID:       103,
		InsertChannel:   "ch",
		TaskVersion:     1,
		StorageConfig:   &indexpb.StorageConfig{RootPath: "/root"},
		SubJobType:      indexpb.StatsSubJob_TextIndexJob,
		StorageVersion:  storage.StorageV3,
		ManifestPath:    "files/manifest/103/1", // manifest is authoritative for V3
		InsertLogs:      nil,                    // empty after a DataCoord restart
		NumRows:         10,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64},
			},
		},
	}
	ctx2, cancel := context.WithCancel(ctx)
	defer cancel()
	st := NewStatsTask(ctx2, cancel, req, mgr, attempt, nil, nil, taskcommon.Resource{})

	var called bool
	m := mockey.Mock((*statsTask).createTextIndex).To(
		func(_ *statsTask, _ context.Context, _ *util.FieldIndexBuild, _ util.SortedTextColumns) error {
			called = true
			return nil
		}).Build()
	defer m.UnPatch()

	err := st.Execute(ctx)
	require.NoError(t, err)
	require.True(t, called, "text index build must proceed for a manifest-backed V3 segment with empty InsertLogs")
}
