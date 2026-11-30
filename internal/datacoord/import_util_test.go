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
	"encoding/base64"
	"fmt"
	"math/rand"
	"net"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v2/hook"
	"github.com/milvus-io/milvus-proto/go-api/v2/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v2/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	mocks2 "github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v2/common"
	"github.com/milvus-io/milvus/pkg/v2/mocks/github.com/milvus-io/milvus-proto/go-api/v2/mock_hook"
	"github.com/milvus-io/milvus/pkg/v2/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v2/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v2/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v2/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v2/util/timerecord"
)

func TestImportUtil_NewPreImportTasks(t *testing.T) {
	fileGroups := [][]*internalpb.ImportFile{
		{
			{Id: 0, Paths: []string{"a.json"}},
			{Id: 1, Paths: []string{"b.json"}},
		},
		{
			{Id: 2, Paths: []string{"c.npy", "d.npy"}},
			{Id: 3, Paths: []string{"e.npy", "f.npy"}},
		},
	}
	job := &importJob{
		ImportJob: &datapb.ImportJob{JobID: 1, CollectionID: 2},
	}
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	})
	tasks, err := NewPreImportTasks(fileGroups, job, alloc, nil)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(tasks))
	for _, task := range tasks {
		assert.Equal(t, int64(NullNodeID), task.GetNodeID())
	}
}

func TestImportUtil_NewImportTasks(t *testing.T) {
	dataSize := paramtable.Get().DataCoordCfg.SegmentMaxSize.GetAsInt64() * 1024 * 1024
	fileGroups := [][]*datapb.ImportFileStats{
		{
			{
				ImportFile:  &internalpb.ImportFile{Id: 0, Paths: []string{"a.json"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize}}},
			},
			{
				ImportFile:  &internalpb.ImportFile{Id: 1, Paths: []string{"b.json"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize * 2}}},
			},
		},
		{
			{
				ImportFile:  &internalpb.ImportFile{Id: 2, Paths: []string{"c.npy", "d.npy"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize}}},
			},
			{
				ImportFile:  &internalpb.ImportFile{Id: 3, Paths: []string{"e.npy", "f.npy"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize * 2}}},
			},
		},
	}
	job := &importJob{
		ImportJob: &datapb.ImportJob{
			JobID:        1,
			CollectionID: 2,
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      100,
						Name:         "pk",
						DataType:     schemapb.DataType_Int64,
						IsPrimaryKey: true,
					},
				},
			},
		},
	}
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	})
	alloc.EXPECT().AllocID(mock.Anything).Return(rand.Int63(), nil)
	alloc.EXPECT().AllocTimestamp(mock.Anything).Return(rand.Uint64(), nil)

	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListIndexes(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListSegmentIndexes(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().AddSegment(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().ListAnalyzeTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListCompactionTask(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPartitionStatsInfos(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListStatsTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListFileResource(mock.Anything).Return(nil, nil)

	broker := broker.NewMockBroker(t)
	broker.EXPECT().ShowCollectionIDs(mock.Anything).Return(nil, nil)
	meta, err := newMeta(context.TODO(), catalog, nil, broker)
	assert.NoError(t, err)

	tasks, err := NewImportTasks(fileGroups, job, alloc, meta, nil, 1*1024*1024*1024)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(tasks))
	for _, task := range tasks {
		segmentIDs := task.(*importTask).GetSegmentIDs()
		assert.Equal(t, 3, len(segmentIDs))
	}
}

func TestImportUtil_NewImportTasksWithDataTt(t *testing.T) {
	dataSize := paramtable.Get().DataCoordCfg.SegmentMaxSize.GetAsInt64() * 1024 * 1024
	fileGroups := [][]*datapb.ImportFileStats{
		{
			{
				ImportFile:  &internalpb.ImportFile{Id: 0, Paths: []string{"a.json"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize}}},
			},
			{
				ImportFile:  &internalpb.ImportFile{Id: 1, Paths: []string{"b.json"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize * 2}}},
			},
		},
		{
			{
				ImportFile:  &internalpb.ImportFile{Id: 2, Paths: []string{"c.npy", "d.npy"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize}}},
			},
			{
				ImportFile:  &internalpb.ImportFile{Id: 3, Paths: []string{"e.npy", "f.npy"}},
				HashedStats: map[string]*datapb.PartitionImportStats{"c0": {PartitionDataSize: map[int64]int64{100: dataSize * 2}}},
			},
		},
	}
	job := &importJob{
		ImportJob: &datapb.ImportJob{
			JobID:        1,
			CollectionID: 2,
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      100,
						Name:         "pk",
						DataType:     schemapb.DataType_Int64,
						IsPrimaryKey: true,
					},
				},
			},
			DataTs: 100,
		},
	}
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	})
	alloc.EXPECT().AllocID(mock.Anything).Return(rand.Int63(), nil)

	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListAnalyzeTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListIndexes(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListSegmentIndexes(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().AddSegment(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().ListCompactionTask(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPartitionStatsInfos(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListStatsTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListFileResource(mock.Anything).Return(nil, nil)

	broker := broker.NewMockBroker(t)
	broker.EXPECT().ShowCollectionIDs(mock.Anything).Return(&rootcoordpb.ShowCollectionIDsResponse{}, nil)
	meta, err := newMeta(context.TODO(), catalog, nil, broker)
	assert.NoError(t, err)

	tasks, err := NewImportTasks(fileGroups, job, alloc, meta, nil, 1*1024*1024*1024)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(tasks))
	for _, task := range tasks {
		segmentIDs := task.(*importTask).GetSegmentIDs()
		assert.Equal(t, 3, len(segmentIDs))
	}
}

func TestImportUtil_AssembleRequest(t *testing.T) {
	var job ImportJob = &importJob{
		ImportJob: &datapb.ImportJob{
			JobID:        0,
			CollectionID: 1,
			PartitionIDs: []int64{2},
			Vchannels:    []string{"v0"},
		},
	}
	importMeta := NewMockImportMeta(t)
	importMeta.EXPECT().GetJob(mock.Anything, mock.Anything).Return(job)

	preImportTaskProto := &datapb.PreImportTask{
		JobID:        0,
		TaskID:       3,
		CollectionID: 1,
		State:        datapb.ImportTaskStateV2_Pending,
	}

	var pt ImportTask = &preImportTask{
		importMeta: importMeta,
	}
	pt.(*preImportTask).task.Store(preImportTaskProto)
	preimportReq, err := AssemblePreImportRequest(pt, job)
	require.NoError(t, err)
	assert.Equal(t, pt.GetJobID(), preimportReq.GetJobID())
	assert.Equal(t, pt.GetTaskID(), preimportReq.GetTaskID())
	assert.Equal(t, pt.GetCollectionID(), preimportReq.GetCollectionID())
	assert.Equal(t, job.GetPartitionIDs(), preimportReq.GetPartitionIDs())
	assert.Equal(t, job.GetVchannels(), preimportReq.GetVchannels())

	importTaskProto := &datapb.ImportTaskV2{
		JobID:        0,
		TaskID:       4,
		CollectionID: 1,
		SegmentIDs:   []int64{5, 6},
	}
	var task ImportTask = &importTask{
		importMeta: importMeta,
	}
	task.(*importTask).task.Store(importTaskProto)

	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListIndexes(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListSegmentIndexes(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().AddSegment(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().ListAnalyzeTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListCompactionTask(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPartitionStatsInfos(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListStatsTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListFileResource(mock.Anything).Return(nil, nil)

	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	})
	alloc.EXPECT().AllocTimestamp(mock.Anything).Return(800, nil)

	broker := broker.NewMockBroker(t)
	broker.EXPECT().ShowCollectionIDs(mock.Anything).Return(nil, nil)
	meta, err := newMeta(context.TODO(), catalog, nil, broker)
	assert.NoError(t, err)
	segment := &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 5, IsImporting: true},
	}
	err = meta.AddSegment(context.Background(), segment)
	assert.NoError(t, err)
	segment.ID = 6
	err = meta.AddSegment(context.Background(), segment)
	assert.NoError(t, err)

	importReq, err := AssembleImportRequest(task, job, meta, alloc)
	assert.NoError(t, err)
	assert.Equal(t, task.GetJobID(), importReq.GetJobID())
	assert.Equal(t, task.GetTaskID(), importReq.GetTaskID())
	assert.Equal(t, task.GetCollectionID(), importReq.GetCollectionID())
	assert.Equal(t, job.GetPartitionIDs(), importReq.GetPartitionIDs())
	assert.Equal(t, job.GetVchannels(), importReq.GetVchannels())
}

func TestImportUtil_AssembleRequestWithDataTt(t *testing.T) {
	var job ImportJob = &importJob{
		ImportJob: &datapb.ImportJob{JobID: 0, CollectionID: 1, PartitionIDs: []int64{2}, Vchannels: []string{"v0"}, DataTs: 100},
	}
	importMeta := NewMockImportMeta(t)
	importMeta.EXPECT().GetJob(mock.Anything, mock.Anything).Return(job)

	preImportTaskProto := &datapb.PreImportTask{
		JobID:        0,
		TaskID:       3,
		CollectionID: 1,
		State:        datapb.ImportTaskStateV2_Pending,
	}

	var pt ImportTask = &preImportTask{
		importMeta: importMeta,
	}
	pt.(*preImportTask).task.Store(preImportTaskProto)
	preimportReq, err := AssemblePreImportRequest(pt, job)
	require.NoError(t, err)
	assert.Equal(t, pt.GetJobID(), preimportReq.GetJobID())
	assert.Equal(t, pt.GetTaskID(), preimportReq.GetTaskID())
	assert.Equal(t, pt.GetCollectionID(), preimportReq.GetCollectionID())
	assert.Equal(t, job.GetPartitionIDs(), preimportReq.GetPartitionIDs())
	assert.Equal(t, job.GetVchannels(), preimportReq.GetVchannels())

	importTaskProto := &datapb.ImportTaskV2{
		JobID:        0,
		TaskID:       4,
		CollectionID: 1,
		SegmentIDs:   []int64{5, 6},
	}
	var task ImportTask = &importTask{
		importMeta: importMeta,
	}
	task.(*importTask).task.Store(importTaskProto)

	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListIndexes(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListSegmentIndexes(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().AddSegment(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().ListAnalyzeTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListCompactionTask(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPartitionStatsInfos(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListStatsTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListFileResource(mock.Anything).Return(nil, nil)

	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	})

	broker := broker.NewMockBroker(t)
	broker.EXPECT().ShowCollectionIDs(mock.Anything).Return(&rootcoordpb.ShowCollectionIDsResponse{}, nil)
	meta, err := newMeta(context.TODO(), catalog, nil, broker)
	assert.NoError(t, err)
	segment := &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 5, IsImporting: true},
	}
	err = meta.AddSegment(context.Background(), segment)
	assert.NoError(t, err)
	segment.ID = 6
	err = meta.AddSegment(context.Background(), segment)
	assert.NoError(t, err)

	importReq, err := AssembleImportRequest(task, job, meta, alloc)
	assert.NoError(t, err)
	assert.Equal(t, task.GetJobID(), importReq.GetJobID())
	assert.Equal(t, task.GetTaskID(), importReq.GetTaskID())
	assert.Equal(t, task.GetCollectionID(), importReq.GetCollectionID())
	assert.Equal(t, job.GetPartitionIDs(), importReq.GetPartitionIDs())
	assert.Equal(t, job.GetVchannels(), importReq.GetVchannels())
}

func TestImportUtil_RegroupImportFiles(t *testing.T) {
	fileNum := 4096
	dataSize := paramtable.Get().DataCoordCfg.SegmentMaxSize.GetAsInt64() * 1024 * 1024
	threshold := paramtable.Get().DataCoordCfg.MaxSizeInMBPerImportTask.GetAsInt64() * 1024 * 1024

	files := make([]*datapb.ImportFileStats, 0, fileNum)
	for i := 0; i < fileNum; i++ {
		files = append(files, &datapb.ImportFileStats{
			ImportFile: &internalpb.ImportFile{
				Id:    int64(i),
				Paths: []string{fmt.Sprintf("%d.json", i)},
			},
			TotalMemorySize: dataSize * (rand.Int63n(99) + 1) / 100,
		})
	}
	job := &importJob{
		ImportJob: &datapb.ImportJob{
			JobID:        1,
			CollectionID: 2,
			PartitionIDs: []int64{3, 4, 5, 6, 7},
			Vchannels:    []string{"v0", "v1", "v2", "v3"},
		},
	}

	groups := RegroupImportFiles(job, files, 1*1024*1024*1024)
	total := 0
	for i, fs := range groups {
		sum := lo.SumBy(fs, func(f *datapb.ImportFileStats) int64 {
			return f.GetTotalMemorySize()
		})
		assert.True(t, sum <= threshold)
		if i != len(groups)-1 {
			assert.True(t, len(fs) >= int(threshold/dataSize))
			assert.True(t, sum >= threshold-dataSize)
		}
		total += len(fs)
	}
	assert.Equal(t, fileNum, total)
}

func TestImportUtil_CheckDiskQuota(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListImportJobs(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListImportTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPreImportTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().ListIndexes(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListSegmentIndexes(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).Return(nil, nil)
	catalog.EXPECT().AddSegment(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().ListAnalyzeTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListCompactionTask(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPartitionStatsInfos(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListStatsTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListFileResource(mock.Anything).Return(nil, nil)

	importMeta, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	broker := broker.NewMockBroker(t)
	broker.EXPECT().ShowCollectionIDs(mock.Anything).Return(nil, nil)
	meta, err := newMeta(context.TODO(), catalog, nil, broker)
	assert.NoError(t, err)

	job := &importJob{
		ImportJob: &datapb.ImportJob{
			JobID:        0,
			CollectionID: 100,
		},
	}
	err = importMeta.AddJob(context.TODO(), job)
	assert.NoError(t, err)

	preImportTaskProto := &datapb.PreImportTask{
		JobID:  job.GetJobID(),
		TaskID: 1,
		FileStats: []*datapb.ImportFileStats{
			{TotalMemorySize: 1000 * 1024 * 1024},
			{TotalMemorySize: 2000 * 1024 * 1024},
		},
	}
	pit := &preImportTask{}
	pit.task.Store(preImportTaskProto)
	err = importMeta.AddTask(context.TODO(), pit)
	assert.NoError(t, err)

	Params.Save(Params.QuotaConfig.DiskProtectionEnabled.Key, "false")
	defer Params.Reset(Params.QuotaConfig.DiskProtectionEnabled.Key)
	_, err = CheckDiskQuota(context.TODO(), job, meta, importMeta)
	assert.NoError(t, err)

	segment := &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 5, CollectionID: 100, State: commonpb.SegmentState_Flushed},
		size:        *atomic.NewInt64(3000 * 1024 * 1024),
	}
	err = meta.AddSegment(context.Background(), segment)
	assert.NoError(t, err)

	Params.Save(Params.QuotaConfig.DiskProtectionEnabled.Key, "true")
	job.Options = []*commonpb.KeyValuePair{
		{Key: importutilv2.BackupFlag, Value: "true"},
		{Key: importutilv2.SkipDQC, Value: "true"},
	}
	_, err = CheckDiskQuota(context.TODO(), job, meta, importMeta)
	assert.NoError(t, err)

	job.Options = nil
	Params.Save(Params.QuotaConfig.DiskQuota.Key, "10000")
	Params.Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, "10000")
	defer Params.Reset(Params.QuotaConfig.DiskQuota.Key)
	defer Params.Reset(Params.QuotaConfig.DiskQuotaPerCollection.Key)
	requestSize, err := CheckDiskQuota(context.TODO(), job, meta, importMeta)
	assert.NoError(t, err)
	assert.Equal(t, int64(3000*1024*1024), requestSize)

	Params.Save(Params.QuotaConfig.DiskQuota.Key, "5000")
	_, err = CheckDiskQuota(context.TODO(), job, meta, importMeta)
	assert.True(t, errors.Is(err, merr.ErrServiceQuotaExceeded))

	Params.Save(Params.QuotaConfig.DiskQuota.Key, "10000")
	Params.Save(Params.QuotaConfig.DiskQuotaPerCollection.Key, "5000")
	_, err = CheckDiskQuota(context.TODO(), job, meta, importMeta)
	assert.True(t, errors.Is(err, merr.ErrServiceQuotaExceeded))
}

func TestImportUtil_DropImportTask(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().DropImport(mock.Anything, mock.Anything).Return(nil)

	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListImportJobs(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPreImportTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListImportTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil)

	importMeta, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	taskProto := &datapb.ImportTaskV2{
		JobID:  0,
		TaskID: 1,
	}
	task := &importTask{}
	task.task.Store(taskProto)
	err = importMeta.AddTask(context.TODO(), task)
	assert.NoError(t, err)

	err = DropImportTask(task, cluster, importMeta)
	assert.NoError(t, err)
}

func TestImportUtil_ListBinlogsAndGroupBySegment(t *testing.T) {
	const (
		insertPrefix = "mock-insert-binlog-prefix"
		deltaPrefix  = "mock-delta-binlog-prefix"
	)

	t.Run("normal case", func(t *testing.T) {
		segmentInsertPaths := []string{
			// segment 435978159261483008
			"backup/bak1/data/insert_log/435978159196147009/435978159196147010/435978159261483008",
			// segment 435978159261483009
			"backup/bak1/data/insert_log/435978159196147009/435978159196147010/435978159261483009",
		}

		segmentDeltaPaths := []string{
			"backup/bak1/data/delta_log/435978159196147009/435978159196147010/435978159261483008",
			"backup/bak1/data/delta_log/435978159196147009/435978159196147010/435978159261483009",
		}

		cm := mocks2.NewChunkManager(t)
		cm.EXPECT().WalkWithPrefix(mock.Anything, insertPrefix, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, s string, b bool, cowf storage.ChunkObjectWalkFunc) error {
				for _, p := range segmentInsertPaths {
					if !cowf(&storage.ChunkObjectInfo{FilePath: p}) {
						return nil
					}
				}
				return nil
			})
		cm.EXPECT().WalkWithPrefix(mock.Anything, deltaPrefix, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, s string, b bool, cowf storage.ChunkObjectWalkFunc) error {
				for _, p := range segmentDeltaPaths {
					if !cowf(&storage.ChunkObjectInfo{FilePath: p}) {
						return nil
					}
				}
				return nil
			})

		file := &internalpb.ImportFile{
			Id:    1,
			Paths: []string{insertPrefix, deltaPrefix},
		}

		files, err := ListBinlogsAndGroupBySegment(context.Background(), cm, file)
		assert.NoError(t, err)
		assert.Equal(t, 2, len(files))
		for _, f := range files {
			assert.Equal(t, 2, len(f.GetPaths()))
			for _, p := range f.GetPaths() {
				segmentID := path.Base(p)
				assert.True(t, segmentID == "435978159261483008" || segmentID == "435978159261483009")
			}
		}
	})

	t.Run("invalid input", func(t *testing.T) {
		file := &internalpb.ImportFile{
			Paths: []string{},
		}
		_, err := ListBinlogsAndGroupBySegment(context.Background(), nil, file)
		assert.Error(t, err)
		t.Logf("%s", err)

		file.Paths = []string{insertPrefix, deltaPrefix, "dummy_prefix"}
		_, err = ListBinlogsAndGroupBySegment(context.Background(), nil, file)
		assert.Error(t, err)
		t.Logf("%s", err)
	})
}

func TestImportUtil_GetImportProgress(t *testing.T) {
	ctx := context.Background()
	mockErr := "mock err"

	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListImportJobs(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPreImportTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListImportTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListIndexes(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListSegmentIndexes(mock.Anything, mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().SavePreImportTask(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().SaveImportTask(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().AddSegment(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().AlterSegments(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().ListAnalyzeTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListCompactionTask(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListPartitionStatsInfos(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListStatsTasks(mock.Anything).Return(nil, nil)
	catalog.EXPECT().ListFileResource(mock.Anything).Return(nil, nil)

	importMeta, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	broker := broker.NewMockBroker(t)
	broker.EXPECT().ShowCollectionIDs(mock.Anything).Return(nil, nil)
	meta, err := newMeta(context.TODO(), catalog, nil, broker)
	assert.NoError(t, err)

	file1 := &internalpb.ImportFile{
		Id:    1,
		Paths: []string{"a.json"},
	}
	file2 := &internalpb.ImportFile{
		Id:    2,
		Paths: []string{"b.json"},
	}
	file3 := &internalpb.ImportFile{
		Id:    3,
		Paths: []string{"c.json"},
	}
	job := &importJob{
		ImportJob: &datapb.ImportJob{
			JobID: 0,
			Files: []*internalpb.ImportFile{file1, file2, file3},
		},
	}
	err = importMeta.AddJob(context.TODO(), job)
	assert.NoError(t, err)

	preImportTaskProto := &datapb.PreImportTask{
		JobID:  job.GetJobID(),
		TaskID: 1,
		State:  datapb.ImportTaskStateV2_Completed,
		Reason: mockErr,
		FileStats: []*datapb.ImportFileStats{
			{
				ImportFile: file1,
			},
			{
				ImportFile: file2,
			},
		},
	}

	pit1 := &preImportTask{}
	pit1.task.Store(preImportTaskProto)
	err = importMeta.AddTask(context.TODO(), pit1)
	assert.NoError(t, err)

	preImportTaskProto2 := &datapb.PreImportTask{
		JobID:  job.GetJobID(),
		TaskID: 2,
		State:  datapb.ImportTaskStateV2_Completed,
		FileStats: []*datapb.ImportFileStats{
			{
				ImportFile: file3,
			},
		},
	}
	pit2 := &preImportTask{}
	pit2.task.Store(preImportTaskProto2)
	err = importMeta.AddTask(context.TODO(), pit2)
	assert.NoError(t, err)

	taskProto1 := &datapb.ImportTaskV2{
		JobID:      job.GetJobID(),
		TaskID:     3,
		SegmentIDs: []int64{10, 11, 12},
		State:      datapb.ImportTaskStateV2_Pending,
		FileStats: []*datapb.ImportFileStats{
			{
				ImportFile: file1,
				TotalRows:  100,
			},
			{
				ImportFile: file2,
				TotalRows:  200,
			},
		},
		SortedSegmentIDs: []int64{100, 110, 120},
	}
	it1 := &importTask{}
	it1.task.Store(taskProto1)
	err = importMeta.AddTask(context.TODO(), it1)
	assert.NoError(t, err)
	err = meta.AddSegment(ctx, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 10, IsImporting: true, State: commonpb.SegmentState_Flushed, NumOfRows: 50},
	})
	assert.NoError(t, err)
	err = meta.AddSegment(ctx, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 11, IsImporting: true, State: commonpb.SegmentState_Flushed, NumOfRows: 50},
	})
	assert.NoError(t, err)
	err = meta.AddSegment(ctx, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 12, IsImporting: true, State: commonpb.SegmentState_Flushed, NumOfRows: 50},
	})
	assert.NoError(t, err)

	taskProto2 := &datapb.ImportTaskV2{
		JobID:      job.GetJobID(),
		TaskID:     4,
		SegmentIDs: []int64{20, 21, 22},
		State:      datapb.ImportTaskStateV2_Pending,
		FileStats: []*datapb.ImportFileStats{
			{
				ImportFile: file3,
				TotalRows:  300,
			},
		},
		SortedSegmentIDs: []int64{200, 210, 220},
	}
	it2 := &importTask{}
	it2.task.Store(taskProto2)
	err = importMeta.AddTask(context.TODO(), it2)
	assert.NoError(t, err)
	err = meta.AddSegment(ctx, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 20, IsImporting: true, State: commonpb.SegmentState_Flushed, NumOfRows: 50},
	})
	assert.NoError(t, err)
	err = meta.AddSegment(ctx, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 21, IsImporting: true, State: commonpb.SegmentState_Flushed, NumOfRows: 50},
	})
	assert.NoError(t, err)
	err = meta.AddSegment(ctx, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{ID: 22, IsImporting: true, State: commonpb.SegmentState_Flushed, NumOfRows: 50},
	})
	assert.NoError(t, err)

	// job does not exist
	progress, state, _, _, reason := GetJobProgress(ctx, -1, importMeta, meta)
	assert.Equal(t, int64(0), progress)
	assert.Equal(t, internalpb.ImportJobState_Failed, state)
	assert.NotEqual(t, "", reason)

	// pending state
	err = importMeta.UpdateJob(context.TODO(), job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Pending))
	assert.NoError(t, err)
	progress, state, _, _, reason = GetJobProgress(ctx, job.GetJobID(), importMeta, meta)
	assert.Equal(t, int64(10), progress)
	assert.Equal(t, internalpb.ImportJobState_Pending, state)
	assert.Equal(t, "", reason)

	// preImporting state
	err = importMeta.UpdateJob(context.TODO(), job.GetJobID(), UpdateJobState(internalpb.ImportJobState_PreImporting))
	assert.NoError(t, err)
	progress, state, _, _, reason = GetJobProgress(ctx, job.GetJobID(), importMeta, meta)
	assert.Equal(t, int64(10+30), progress)
	assert.Equal(t, internalpb.ImportJobState_Importing, state)
	assert.Equal(t, "", reason)

	// importing state, segmentImportedRows/totalRows = 0.5
	err = importMeta.UpdateJob(context.TODO(), job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Importing))
	assert.NoError(t, err)
	progress, state, _, _, reason = GetJobProgress(ctx, job.GetJobID(), importMeta, meta)
	assert.Equal(t, int64(10+30+30*0.5), progress)
	assert.Equal(t, internalpb.ImportJobState_Importing, state)
	assert.Equal(t, "", reason)

	// importing state, segmentImportedRows/totalRows = 1
	err = meta.UpdateSegmentsInfo(context.TODO(), UpdateImportedRows(10, 100))
	assert.NoError(t, err)
	err = meta.UpdateSegmentsInfo(context.TODO(), UpdateImportedRows(20, 100))
	assert.NoError(t, err)
	err = meta.UpdateSegmentsInfo(context.TODO(), UpdateImportedRows(11, 100))
	assert.NoError(t, err)
	err = meta.UpdateSegmentsInfo(context.TODO(), UpdateImportedRows(12, 100))
	assert.NoError(t, err)
	err = meta.UpdateSegmentsInfo(context.TODO(), UpdateImportedRows(21, 100))
	assert.NoError(t, err)
	err = meta.UpdateSegmentsInfo(context.TODO(), UpdateImportedRows(22, 100))
	assert.NoError(t, err)
	progress, state, _, _, reason = GetJobProgress(ctx, job.GetJobID(), importMeta, meta)
	assert.Equal(t, int64(float32(10+30+30)), progress)
	assert.Equal(t, internalpb.ImportJobState_Importing, state)
	assert.Equal(t, "", reason)

	// stats state, len(statsSegmentIDs) / (len(originalSegmentIDs) = 0.5
	err = importMeta.UpdateJob(context.TODO(), job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Sorting))
	assert.NoError(t, err)

	_ = meta.AddSegment(ctx, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             100,
			IsImporting:    true,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      100,
			IsSorted:       true,
			CompactionFrom: []int64{10},
		},
	})
	_ = meta.AddSegment(ctx, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             110,
			IsImporting:    true,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      100,
			IsSorted:       true,
			CompactionFrom: []int64{11},
		},
	})
	_ = meta.AddSegment(ctx, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             120,
			IsImporting:    true,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      100,
			IsSorted:       true,
			CompactionFrom: []int64{12},
		},
	})
	progress, state, _, _, reason = GetJobProgress(ctx, job.GetJobID(), importMeta, meta)
	assert.Equal(t, int64(10+30+30+10*0.5), progress)
	assert.Equal(t, internalpb.ImportJobState_Importing, state)
	assert.Equal(t, "", reason)

	_ = meta.AddSegment(ctx, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             200,
			IsImporting:    true,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      100,
			IsSorted:       true,
			CompactionFrom: []int64{20},
		},
	})
	_ = meta.AddSegment(ctx, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             210,
			IsImporting:    true,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      100,
			IsSorted:       true,
			CompactionFrom: []int64{21},
		},
	})
	_ = meta.AddSegment(ctx, &SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             220,
			IsImporting:    true,
			State:          commonpb.SegmentState_Flushed,
			NumOfRows:      100,
			IsSorted:       true,
			CompactionFrom: []int64{22},
		},
	})
	progress, state, _, _, reason = GetJobProgress(ctx, job.GetJobID(), importMeta, meta)
	assert.Equal(t, int64(10+30+30+10), progress)
	assert.Equal(t, internalpb.ImportJobState_Importing, state)
	assert.Equal(t, "", reason)

	// completed state
	err = importMeta.UpdateJob(context.TODO(), job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Completed))
	assert.NoError(t, err)
	progress, state, _, _, reason = GetJobProgress(ctx, job.GetJobID(), importMeta, meta)
	assert.Equal(t, int64(100), progress)
	assert.Equal(t, internalpb.ImportJobState_Completed, state)
	assert.Equal(t, "", reason)
}

func TestPreImportTask_MarshalJSON(t *testing.T) {
	taskProto := &datapb.PreImportTask{
		JobID:        1,
		TaskID:       2,
		CollectionID: 3,
		NodeID:       4,
		State:        datapb.ImportTaskStateV2_Pending,
		Reason:       "test reason",
		CreatedTime:  time.Now().Format(time.RFC3339),
		CompleteTime: time.Now().Add(time.Hour).Format(time.RFC3339),
	}
	task := &preImportTask{
		tr: timerecord.NewTimeRecorder("test"),
	}
	task.task.Store(taskProto)
	jsonData, err := task.MarshalJSON()
	assert.NoError(t, err)

	var importTask metricsinfo.ImportTask
	err = json.Unmarshal(jsonData, &importTask)
	assert.NoError(t, err)

	assert.Equal(t, task.GetJobID(), importTask.JobID)
	assert.Equal(t, task.GetTaskID(), importTask.TaskID)
	assert.Equal(t, task.GetCollectionID(), importTask.CollectionID)
	assert.Equal(t, task.GetNodeID(), importTask.NodeID)
	assert.Equal(t, task.GetState().String(), importTask.State)
	assert.Equal(t, task.GetReason(), importTask.Reason)
	assert.Equal(t, "PreImportTask", importTask.TaskType)
	assert.Equal(t, task.GetCreatedTime(), importTask.CreatedTime)
	assert.Equal(t, task.GetCompleteTime(), importTask.CompleteTime)
}

func TestImportTask_MarshalJSON(t *testing.T) {
	taskProto := &datapb.ImportTaskV2{
		JobID:        1,
		TaskID:       2,
		CollectionID: 3,
		NodeID:       4,
		State:        datapb.ImportTaskStateV2_Pending,
		Reason:       "test reason",
		CreatedTime:  time.Now().Format(time.RFC3339),
		CompleteTime: time.Now().Add(time.Hour).Format(time.RFC3339),
	}
	task := &importTask{
		tr: timerecord.NewTimeRecorder("test"),
	}
	task.task.Store(taskProto)
	jsonData, err := task.MarshalJSON()
	assert.NoError(t, err)

	var importTask metricsinfo.ImportTask
	err = json.Unmarshal(jsonData, &importTask)
	assert.NoError(t, err)

	assert.Equal(t, task.GetJobID(), importTask.JobID)
	assert.Equal(t, task.GetTaskID(), importTask.TaskID)
	assert.Equal(t, task.GetCollectionID(), importTask.CollectionID)
	assert.Equal(t, task.GetNodeID(), importTask.NodeID)
	assert.Equal(t, task.GetState().String(), importTask.State)
	assert.Equal(t, task.GetReason(), importTask.Reason)
	assert.Equal(t, "ImportTask", importTask.TaskType)
	assert.Equal(t, task.GetCreatedTime(), importTask.CreatedTime)
	assert.Equal(t, task.GetCompleteTime(), importTask.CompleteTime)
}

func TestLogResultSegmentsInfo(t *testing.T) {
	// Create mock catalog and broker
	mockCatalog := mocks.NewDataCoordCatalog(t)
	meta := &meta{
		segments: NewSegmentsInfo(),
		catalog:  mockCatalog,
	}

	// Create test segments
	segments := []*SegmentInfo{
		{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            1,
				CollectionID:  1,
				PartitionID:   1,
				InsertChannel: "ch1",
				NumOfRows:     100,
				State:         commonpb.SegmentState_Flushed,
			},
		},
		{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            2,
				CollectionID:  1,
				PartitionID:   1,
				InsertChannel: "ch1",
				NumOfRows:     200,
				State:         commonpb.SegmentState_Flushed,
			},
		},
		{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            3,
				CollectionID:  1,
				PartitionID:   2,
				InsertChannel: "ch2",
				NumOfRows:     300,
				State:         commonpb.SegmentState_Flushed,
			},
		},
	}

	// Add segments to meta
	for _, segment := range segments {
		meta.segments.SetSegment(segment.ID, segment)
	}

	jobID := int64(2)
	segmentIDs := []int64{1, 2, 3}

	// Call the function
	LogResultSegmentsInfo(jobID, meta, segmentIDs)
}

// TestImportUtil_ValidateBinlogImportRequest tests the validation of binlog import request
func TestImportUtil_ValidateBinlogImportRequest(t *testing.T) {
	ctx := context.Background()
	mockCM := mocks2.NewChunkManager(t)

	t.Run("empty files", func(t *testing.T) {
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		err := ValidateBinlogImportRequest(ctx, mockCM, nil, options)
		assert.Error(t, err)
	})

	t.Run("valid files - not backup", func(t *testing.T) {
		files := []*msgpb.ImportFile{
			{
				Id:    1,
				Paths: []string{"path1"},
			},
		}
		err := ValidateBinlogImportRequest(ctx, mockCM, files, nil)
		assert.NoError(t, err)
	})

	t.Run("invalid files - too many paths", func(t *testing.T) {
		files := []*msgpb.ImportFile{
			{
				Id:    1,
				Paths: []string{"path1", "path2", "path3"},
			},
		}
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		err := ValidateBinlogImportRequest(ctx, mockCM, files, options)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "too many input paths")
	})
}

// TestImportUtil_ListBinlogImportRequestFiles tests listing binlog files from import request
func TestImportUtil_ListBinlogImportRequestFiles(t *testing.T) {
	ctx := context.Background()

	t.Run("empty files", func(t *testing.T) {
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		files, err := ListBinlogImportRequestFiles(ctx, nil, nil, options)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "no binlog to import")
		assert.Nil(t, files)
	})

	t.Run("not backup files", func(t *testing.T) {
		reqFiles := []*internalpb.ImportFile{
			{
				Paths: []string{"path1"},
			},
		}
		files, err := ListBinlogImportRequestFiles(ctx, nil, reqFiles, nil)
		assert.NoError(t, err)
		assert.Equal(t, reqFiles, files)
	})

	t.Run("backup files - list error", func(t *testing.T) {
		reqFiles := []*internalpb.ImportFile{
			{
				Paths: []string{"path1"},
			},
		}
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		mockCM := mocks2.NewChunkManager(t)
		mockCM.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Return(errors.New("mock error"))
		files, err := ListBinlogImportRequestFiles(ctx, mockCM, reqFiles, options)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "list binlogs failed")
		assert.Nil(t, files)
	})

	t.Run("backup files - invalid paths take precedence over storage errors", func(t *testing.T) {
		for _, invalidPaths := range [][]string{nil, {"insert", "delta", "extra"}} {
			for _, invalidFirst := range []bool{false, true} {
				t.Run(fmt.Sprintf("paths_%d/invalid_first_%t", len(invalidPaths), invalidFirst), func(t *testing.T) {
					mockCM := mocks2.NewChunkManager(t)
					mockCM.EXPECT().WalkWithPrefix(mock.Anything, "valid", false, mock.Anything).
						Return(merr.WrapErrIoTooManyRequests("valid", errors.New("SlowDown"))).Maybe()
					reqFiles := []*internalpb.ImportFile{
						{Paths: []string{"valid"}},
						{Paths: invalidPaths},
					}
					if invalidFirst {
						reqFiles[0], reqFiles[1] = reqFiles[1], reqFiles[0]
					}

					files, err := ListBinlogImportRequestFiles(ctx, mockCM, reqFiles,
						[]*commonpb.KeyValuePair{{Key: importutilv2.BackupFlag, Value: "true"}})
					require.Error(t, err)
					assert.Nil(t, files)
					assert.ErrorIs(t, err, merr.ErrImportFailed)
					status := merr.Status(err)
					assert.Equal(t, merr.Code(merr.ErrImportFailed), status.GetCode())
					assert.False(t, status.GetRetriable())
					assert.Equal(t, merr.InputError, merr.GetErrorType(merr.Error(status)))
					mockCM.AssertNotCalled(t, "WalkWithPrefix", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
				})
			}
		}
	})

	t.Run("backup files - storage errors remain retryable", func(t *testing.T) {
		for _, test := range []struct {
			name string
			err  error
		}{
			{"untyped", errors.New("object storage unavailable")},
			{"throttled", merr.WrapErrIoTooManyRequests("insert", errors.New("SlowDown"))},
			{"missing object", merr.WrapErrIoKeyNotFound("insert")},
		} {
			t.Run(test.name, func(t *testing.T) {
				mockCM := mocks2.NewChunkManager(t)
				mockCM.EXPECT().WalkWithPrefix(mock.Anything, "insert", false, mock.Anything).
					Return(test.err).Once()
				files, err := ListBinlogImportRequestFiles(ctx, mockCM,
					[]*internalpb.ImportFile{{Paths: []string{"insert"}}},
					[]*commonpb.KeyValuePair{{Key: importutilv2.BackupFlag, Value: "true"}})
				require.Error(t, err)
				assert.Nil(t, files)
				assert.ErrorIs(t, err, test.err)
				status := merr.Status(err)
				assert.Equal(t, merr.Code(merr.ErrServiceUnavailable), status.GetCode())
				assert.True(t, status.GetRetriable())
				assert.Equal(t, merr.SystemError, merr.GetErrorType(merr.Error(status)))
				assert.True(t, merr.IsRetryableErr(merr.Error(status)))
			})
		}
	})

	t.Run("backup files - success", func(t *testing.T) {
		reqFiles := []*internalpb.ImportFile{
			{
				Paths: []string{"path1"},
			},
		}
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		mockCM := mocks2.NewChunkManager(t)
		mockCM.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, prefix string, recursive bool, walkFunc storage.ChunkObjectWalkFunc) error {
				walkFunc(&storage.ChunkObjectInfo{
					FilePath: "path1",
				})
				return nil
			})
		files, err := ListBinlogImportRequestFiles(ctx, mockCM, reqFiles, options)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(files))
		assert.Equal(t, "path1", files[0].GetPaths()[0])
	})

	t.Run("backup files - empty result", func(t *testing.T) {
		reqFiles := []*internalpb.ImportFile{
			{
				Paths: []string{"path1"},
			},
		}
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		mockCM := mocks2.NewChunkManager(t)
		mockCM.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, prefix string, recursive bool, walkFunc storage.ChunkObjectWalkFunc) error {
				return nil
			})
		files, err := ListBinlogImportRequestFiles(ctx, mockCM, reqFiles, options)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "no binlog to import")
		assert.Nil(t, files)
	})

	t.Run("backup files - too many files", func(t *testing.T) {
		maxFiles := paramtable.Get().DataCoordCfg.MaxFilesPerImportReq.GetAsInt()
		reqFiles := make([]*internalpb.ImportFile, maxFiles+1)
		for i := 0; i < maxFiles+1; i++ {
			reqFiles[i] = &internalpb.ImportFile{
				Paths: []string{fmt.Sprintf("path%d", i)},
			}
		}
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		mockCM := mocks2.NewChunkManager(t)
		mockCM.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, prefix string, recursive bool, walkFunc storage.ChunkObjectWalkFunc) error {
				for i := 0; i < maxFiles+1; i++ {
					walkFunc(&storage.ChunkObjectInfo{
						FilePath: fmt.Sprintf("path%d", i),
					})
				}
				return nil
			})
		files, err := ListBinlogImportRequestFiles(ctx, mockCM, reqFiles, options)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), fmt.Sprintf("The max number of import files should not exceed %d", maxFiles))
		assert.Nil(t, files)
	})

	t.Run("backup files - multiple files with delta", func(t *testing.T) {
		reqFiles := []*internalpb.ImportFile{
			{
				Paths: []string{"insert/path1", "delta/path1"},
			},
		}
		options := []*commonpb.KeyValuePair{
			{
				Key:   importutilv2.BackupFlag,
				Value: "true",
			},
		}
		mockCM := mocks2.NewChunkManager(t)
		mockCM.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, prefix string, recursive bool, walkFunc storage.ChunkObjectWalkFunc) error {
				if strings.Contains(prefix, "insert") {
					walkFunc(&storage.ChunkObjectInfo{
						FilePath: "insert/path1",
					})
				} else if strings.Contains(prefix, "delta") {
					walkFunc(&storage.ChunkObjectInfo{
						FilePath: "delta/path1",
					})
				}
				return nil
			}).Times(2)
		files, err := ListBinlogImportRequestFiles(ctx, mockCM, reqFiles, options)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(files))
		assert.Equal(t, 2, len(files[0].GetPaths()))
		assert.Equal(t, "insert/path1", files[0].GetPaths()[0])
		assert.Equal(t, "delta/path1", files[0].GetPaths()[1])
	})
}

// TestImportUtil_ValidateMaxImportJobExceed tests validation of maximum import jobs
func TestImportUtil_ValidateMaxImportJobExceed(t *testing.T) {
	ctx := context.Background()

	t.Run("job count within limit", func(t *testing.T) {
		mockImportMeta := NewMockImportMeta(t)
		mockImportMeta.EXPECT().CountJobBy(mock.Anything, mock.Anything).Return(1)
		err := ValidateMaxImportJobExceed(ctx, mockImportMeta)
		assert.NoError(t, err)
	})

	t.Run("job count exceeds limit", func(t *testing.T) {
		mockImportMeta := NewMockImportMeta(t)
		mockImportMeta.EXPECT().CountJobBy(mock.Anything, mock.Anything).
			Return(paramtable.Get().DataCoordCfg.MaxImportJobNum.GetAsInt() + 1)
		err := ValidateMaxImportJobExceed(ctx, mockImportMeta)
		assert.Error(t, err)
		// Job-count backpressure is a server-side condition -> ErrImportSysFailed
		// (must not be bucketed as a user-caused failure).
		assert.ErrorIs(t, err, merr.ErrImportSysFailed)
		assert.Contains(t, err.Error(), "The number of jobs has reached the limit")
	})
}

func TestValidateImportFilePaths(t *testing.T) {
	backupOptions := []*commonpb.KeyValuePair{{Key: "backup", Value: "true"}}
	l0Options := []*commonpb.KeyValuePair{{Key: "l0_import", Value: "true"}}

	tests := []struct {
		name        string
		rootPath    string
		path        string
		options     []*commonpb.KeyValuePair
		wantReject  bool
		storageType string // "" means leave the configured default (remote)
	}{
		{"plain internal insert_log", "files", "files/insert_log/1/2/3/100/4", nil, true, ""},
		{"dot dot escape back into insert_log", "files", "files/../files/insert_log/1/2/3/100/4", nil, true, ""},
		{"leading slash", "files", "/files/insert_log/1/2/3/100/4", nil, true, ""},
		{"single dot segment", "files", "files/./insert_log/1/2/3/100/4", nil, true, ""},
		{"delta_log", "files", "files/delta_log/1/2/3/4", nil, true, ""},
		// Woodpecker's WAL lives under the same root; its segment reached the
		// registry only after the milvus#51894 review flagged the omission.
		{"woodpecker wal", "files", "files/wp/0/1/2.log", nil, true, ""},

		// The node-local cache subtree is at the storage root under
		// storageType=local, so it is denied there.
		{"local cache dir", "/var/lib/milvus/data", "/var/lib/milvus/data/cache/1/local_chunk/x", nil, true, "local"},

		// Everything segcore writes lives INSIDE that subtree, because its
		// ChunkManager is initialized with pathutil.GetPath(LocalChunkPath, nodeID)
		// = {localStorage.path}/cache/{nodeID}/local_chunk. The cache entry
		// therefore already covers raw_datas / ngram_log / tmp / rtree-index; they
		// must not be registered at the root as well.
		{"segcore raw_datas under the cache subtree", "/var/lib/milvus/data", "/var/lib/milvus/data/cache/1/local_chunk/raw_datas/449_100/0", nil, true, "local"},
		{"segcore temp index under the cache subtree", "/var/lib/milvus/data", "/var/lib/milvus/data/cache/1/local_chunk/tmp/HNSW/1", nil, true, "local"},

		// ...and the root-level names must stay ALLOWED, since Milvus never writes
		// them there. Denying <root>/tmp/ would break a caller staging imports in
		// a directory of that name while claiming it is Milvus-internal.
		{"local root, tmp is not internal", "/var/lib/milvus/data", "/var/lib/milvus/data/tmp/data.parquet", nil, false, "local"},
		{"local root, raw_datas is not internal", "/var/lib/milvus/data", "/var/lib/milvus/data/raw_datas/a.json", nil, false, "local"},
		{"remote root, tmp staging", "files", "files/tmp/data.parquet", nil, false, "remote"},

		// The cache entry itself is local-only: on a remote root Milvus does not
		// write it, so a caller directory of that name must pass.
		{"remote root, cache-named dir", "files", "files/cache/mine.json", nil, false, "remote"},

		// A relative key is resolved by os.Open against the datanode working
		// directory, not against the storage root the deny entries are anchored
		// at, so it could never match one. With WORKDIR /milvus and
		// localStorage.path=/milvus/data this reads the insert_log dir while
		// comparing as "/data/insert_log/...".
		{"local root, relative path refused", "/milvus/data", "data/insert_log/1/2/3/100/4", nil, true, "local"},
		{"local root, relative staging path refused too", "/milvus/data", "staging/a.json", nil, true, "local"},

		// Remote keys are relative by nature and are used literally by S3, so the
		// rule must not leak outside local storage.
		{"remote root, relative path is normal", "files", "staging/a.json", nil, false, "remote"},

		// Woodpecker writes under BOTH roots, so it stays denied on remote.
		{"remote root, woodpecker still denied", "files", "files/wp/0/1/2.log", nil, true, "remote"},
		{"exact directory with no trailing content", "files", "files/insert_log", nil, true, ""},
		{"empty root path", "", "insert_log/1/2/3/100/4", nil, true, ""},

		// An absolute storage root is what storageType=local uses
		// (localStorage.path). The candidate path and the deny list must be
		// normalized into one namespace or none of these can ever match.
		{"absolute root", "/var/lib/milvus/data", "/var/lib/milvus/data/insert_log/1/2/3/100/4", nil, true, ""},
		{"absolute root, doubled slash", "/var/lib/milvus/data", "//var/lib/milvus/data/insert_log/1/2/3/100/4", nil, true, ""},

		// path.Clean collapses repeated slashes only once the key is rooted;
		// stripping a single leading slash by hand leaves "//x" as "/x".
		{"doubled leading slash", "files", "//files/insert_log/1/2/3/100/4", nil, true, ""},
		{"tripled leading slash", "files", "///files/insert_log/1/2/3/100/4", nil, true, ""},

		// LocalChunkManager passes the key straight to os.Open, where a leading
		// ".." resolves against the process working directory.
		{"leading dot dot", "files", "../files/insert_log/1/2/3/100/4", nil, true, ""},
		{"two leading dot dots", "files", "../../files/insert_log/1/2/3/100/4", nil, true, ""},

		// Must NOT be rejected: prefix collision on a non-boundary.
		{"user directory sharing a prefix", "files", "files/insert_logs_2026/a.json", nil, false, ""},
		{"ordinary staging path", "files", "staging/a.json", nil, false, ""},
		{"user file named centroids", "files", "staging/centroids", nil, false, ""},
		{"absolute root, unrelated path", "/var/lib/milvus/data", "/home/user/data.json", nil, false, ""},
		{"absolute root, prefix collision", "/var/lib/milvus/data", "/var/lib/milvus/data/insert_logs_2026/a.json", nil, false, ""},
		{"dot dot into an unrelated directory", "files", "../staging/a.json", nil, false, ""},
		{"caller top-level dir sharing the segment name", "files", "insert_log/mine.json", nil, false, ""},

		// Must NOT be rejected: backup and L0 import legitimately read binlogs.
		{"backup import into insert_log", "files", "files/insert_log/1/2/3", backupOptions, false, ""},
		{"l0 import into delta_log", "files", "files/delta_log/1/2/3", l0Options, false, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.storageType != "" {
				key := paramtable.Get().CommonCfg.StorageType.Key
				paramtable.Get().Save(key, tt.storageType)
				defer paramtable.Get().Reset(key)
			}
			rootPath, filePath := tt.rootPath, tt.path
			if tt.storageType == "local" {
				// Local keys are resolved on disk, so the root and the file must exist.
				rootPath, filePath = materializeLocalImportPath(t, tt.rootPath, tt.path)
			}

			cm := mocks2.NewChunkManager(t)
			cm.EXPECT().RootPath().Return(rootPath).Maybe()

			files := []*msgpb.ImportFile{{Paths: []string{filePath}}}
			err := ValidateImportFilePaths(cm, files, tt.options)

			if tt.wantReject {
				assert.Error(t, err)
				assert.ErrorIs(t, err, merr.ErrImportFailed)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// materializeLocalImportPath moves rootPath under a temp directory and creates
// filePath there when it is absolute. A relative filePath is returned as is.
func materializeLocalImportPath(t *testing.T, rootPath, filePath string) (string, string) {
	base := t.TempDir()
	localRoot := filepath.Join(base, rootPath)
	require.NoError(t, os.MkdirAll(localRoot, 0o755))
	if !filepath.IsAbs(filePath) {
		return localRoot, filePath
	}
	localFile := filepath.Join(base, filePath)
	require.NoError(t, os.MkdirAll(filepath.Dir(localFile), 0o755))
	require.NoError(t, os.WriteFile(localFile, []byte("{}"), 0o600))
	return localRoot, localFile
}

// Under storageType=local the datanode reads with os.Open, which follows
// symlinks and /proc magic links. An alias of an internal directory must be
// denied like the directory itself.
// An internal directory can itself be a symlink -- moving the cache subtree
// onto another disk is the ordinary reason. Both spellings must be denied: the
// one under the storage root, and the directory it resolves to.
func TestValidateImportFilePaths_SymlinkedInternalDir(t *testing.T) {
	key := paramtable.Get().CommonCfg.StorageType.Key
	paramtable.Get().Save(key, "local")
	defer paramtable.Get().Reset(key)

	base := t.TempDir()
	root := filepath.Join(base, "data")
	require.NoError(t, os.MkdirAll(root, 0o755))

	// <root>/cache -> <base>/nvme-cache, holding one segcore chunk file.
	elsewhere := filepath.Join(base, "nvme-cache")
	chunk := filepath.Join(elsewhere, "1", "local_chunk", "x.parquet")
	require.NoError(t, os.MkdirAll(filepath.Dir(chunk), 0o755))
	require.NoError(t, os.WriteFile(chunk, []byte("x"), 0o600))
	require.NoError(t, os.Symlink(elsewhere, filepath.Join(root, common.LocalCacheRootPath)))

	staging := filepath.Join(base, "ordinary.json")
	require.NoError(t, os.WriteFile(staging, []byte("{}"), 0o600))

	// A registered segment that is an ordinary directory, with a symlink one
	// level below it: <root>/insert_log/449 -> <base>/nvme-insert-log.
	insertLogDir := filepath.Join(root, common.SegmentInsertLogPath)
	require.NoError(t, os.MkdirAll(insertLogDir, 0o755))
	sub := filepath.Join(base, "nvme-insert-log")
	require.NoError(t, os.MkdirAll(filepath.Join(sub, "metadata"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(sub, "metadata", "12.json"), []byte("{}"), 0o600))
	require.NoError(t, os.Symlink(sub, filepath.Join(insertLogDir, "449")))

	tests := []struct {
		name       string
		path       string
		wantReject bool
	}{
		{"through the root spelling", filepath.Join(root, common.LocalCacheRootPath, "1", "local_chunk", "x.parquet"), true},
		{"through the resolved directory", chunk, true},
		{"ordinary staging file", staging, false},
		// The link can also sit BELOW the registered segment, where the resolved
		// form leaves the root's namespace and no root-anchored entry matches it.
		{"symlink below the segment", filepath.Join(root, common.SegmentInsertLogPath, "449", "metadata", "12.json"), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cm := mocks2.NewChunkManager(t)
			cm.EXPECT().RootPath().Return(root).Maybe()

			err := ValidateImportFilePaths(cm, []*msgpb.ImportFile{{Paths: []string{tt.path}}}, nil)
			if tt.wantReject {
				assert.ErrorIs(t, err, merr.ErrImportFailed)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// An unresolvable storage root is an operator-side fault, not a bad caller
// path: it must not be bucketed as an InputError, which also stops retry.
func TestValidateImportFilePaths_UnresolvableRootIsSystemError(t *testing.T) {
	key := paramtable.Get().CommonCfg.StorageType.Key
	paramtable.Get().Save(key, "local")
	defer paramtable.Get().Reset(key)

	missing := filepath.Join(t.TempDir(), "mount-dropped")
	cm := mocks2.NewChunkManager(t)
	cm.EXPECT().RootPath().Return(missing).Maybe()

	err := ValidateImportFilePaths(cm,
		[]*msgpb.ImportFile{{Paths: []string{filepath.Join(missing, "a.json")}}}, nil)
	assert.ErrorIs(t, err, merr.ErrImportSysFailed)
	assert.NotErrorIs(t, err, merr.ErrImportFailed)
}

func TestValidateImportFilePaths_LocalAliases(t *testing.T) {
	key := paramtable.Get().CommonCfg.StorageType.Key
	paramtable.Get().Save(key, "local")
	defer paramtable.Get().Reset(key)

	base := t.TempDir()
	root := filepath.Join(base, "data")
	internalFile := filepath.Join(root, common.SegmentInsertLogPath, "449", "metadata", "12.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(internalFile), 0o755))
	require.NoError(t, os.WriteFile(internalFile, []byte("{}"), 0o600))

	staging := filepath.Join(base, "staging")
	require.NoError(t, os.MkdirAll(staging, 0o755))
	link := filepath.Join(staging, "a.json")
	require.NoError(t, os.Symlink(internalFile, link))

	rootLink := filepath.Join(base, "data-link")
	require.NoError(t, os.Symlink(root, rootLink))

	tests := []struct {
		name       string
		rootPath   string
		path       string
		wantReject bool
	}{
		{"proc self root alias", root, "/proc/self/root" + internalFile, true},
		{"staging symlink into the root", root, link, true},
		{"symlinked root, resolved path", rootLink, internalFile, true},
		{"missing file", root, filepath.Join(staging, "missing.json"), true},
		{"ordinary staging file", root, filepath.Join(base, "ordinary.json"), false},
	}
	require.NoError(t, os.WriteFile(filepath.Join(base, "ordinary.json"), []byte("{}"), 0o600))

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cm := mocks2.NewChunkManager(t)
			cm.EXPECT().RootPath().Return(tt.rootPath).Maybe()

			err := ValidateImportFilePaths(cm, []*msgpb.ImportFile{{Paths: []string{tt.path}}}, nil)
			if tt.wantReject {
				assert.ErrorIs(t, err, merr.ErrImportFailed)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidateImportFilePaths_ChecksEveryPathOfEveryFile(t *testing.T) {
	cm := mocks2.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("files").Maybe()

	// The offending path is neither the first file nor the first path.
	files := []*msgpb.ImportFile{
		{Paths: []string{"staging/a.json"}},
		{Paths: []string{"staging/b.json", "files/stats_log/1/2/3/100/4"}},
	}

	err := ValidateImportFilePaths(cm, files, nil)
	assert.ErrorIs(t, err, merr.ErrImportFailed)
}

type importRequestCipher struct {
	*mock_hook.MockCipher
	resolve func(artifact string) (int64, []byte, error)
}

func (c *importRequestCipher) ResolveImportEZ(artifact string) (int64, []byte, error) {
	return c.resolve(artifact)
}

func TestImportRequestsCarrySourceAndTargetEZKs(t *testing.T) {
	backup := base64.StdEncoding.EncodeToString([]byte(`{"ez_id":73}`))
	for _, tc := range []struct {
		name     string
		source   bool
		targetID int64
		want     []string
	}{
		{"plaintext", false, 0, nil},
		{"source only", true, 0, []string{"73:b2xk"}},
		{"target only", false, 91, []string{"91:bmV3"}},
		{"different zones", true, 91, []string{"73:b2xk", "91:bmV3"}},
		{"same zone", true, 73, []string{"73:b2xk", "73:bmV3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cipher := &importRequestCipher{MockCipher: mock_hook.NewMockCipher(t)}
			t.Cleanup(hookutil.SetTestCipher(cipher))
			job := &importJob{ImportJob: &datapb.ImportJob{
				JobID: 1, CollectionID: 7, DataTs: 100, Schema: &schemapb.CollectionSchema{},
			}}
			if tc.source {
				job.Options = []*commonpb.KeyValuePair{{Key: importutilv2.EZK, Value: backup}}
				cipher.resolve = func(artifact string) (int64, []byte, error) {
					require.Equal(t, backup, artifact)
					return 73, []byte("old"), nil
				}
			}
			if tc.targetID != 0 {
				job.Schema.Properties = []*commonpb.KeyValuePair{{
					Key: common.EncryptionEzIDKey, Value: strconv.FormatInt(tc.targetID, 10),
				}}
				cipher.EXPECT().GetUnsafeKey(tc.targetID, int64(7)).Return([]byte("new")).Twice()
			}
			im := NewMockImportMeta(t)
			im.EXPECT().GetJob(mock.Anything, int64(1)).Return(job)
			pre := &preImportTask{importMeta: im}
			pre.task.Store(&datapb.PreImportTask{JobID: 1, CollectionID: 7})
			preReq, err := AssemblePreImportRequest(pre, job)
			require.NoError(t, err)

			imp := &importTask{importMeta: im}
			imp.task.Store(&datapb.ImportTaskV2{JobID: 1, CollectionID: 7})
			alloc := allocator.NewMockAllocator(t)
			alloc.EXPECT().AllocN(mock.Anything).Return(10, 20, nil)
			impReq, err := AssembleImportRequest(imp, job, nil, alloc)
			require.NoError(t, err)

			for _, entries := range [][]*commonpb.KeyValuePair{preReq.GetPluginContext(), impReq.GetPluginContext()} {
				var values []string
				for _, entry := range entries {
					require.Equal(t, hookutil.CipherConfigUnsafeEZK, entry.GetKey())
					values = append(values, entry.GetValue())
				}
				require.Equal(t, tc.want, values)
			}
		})
	}
}

type temporaryImportError struct {
	msg       string
	temporary bool
}

func (e temporaryImportError) Error() string   { return e.msg }
func (e temporaryImportError) Temporary() bool { return e.temporary }

func newDispatchTestTask(
	t *testing.T,
	state internalpb.ImportJobState,
	schema *schemapb.CollectionSchema,
	options []*commonpb.KeyValuePair,
	dataTs uint64,
	alloc allocator.Allocator,
) (ImportTask, ImportMeta, *mocks.DataCoordCatalog) {
	t.Helper()
	ctx := context.Background()
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().ListImportJobs(mock.Anything).Return([]*datapb.ImportJob{{
		JobID: 1, CollectionID: 7, Schema: schema, State: state, DataTs: dataTs, Options: options,
	}}, nil)
	if state == internalpb.ImportJobState_PreImporting {
		catalog.EXPECT().ListPreImportTasks(mock.Anything).Return([]*datapb.PreImportTask{{
			JobID: 1, TaskID: 2, CollectionID: 7, State: datapb.ImportTaskStateV2_Pending,
		}}, nil)
		catalog.EXPECT().ListImportTasks(mock.Anything).Return(nil, nil)
	} else {
		catalog.EXPECT().ListPreImportTasks(mock.Anything).Return(nil, nil)
		catalog.EXPECT().ListImportTasks(mock.Anything).Return([]*datapb.ImportTaskV2{{
			JobID: 1, TaskID: 2, CollectionID: 7, State: datapb.ImportTaskStateV2_Pending,
		}}, nil)
	}
	im, err := NewImportMeta(ctx, catalog, alloc, nil)
	require.NoError(t, err)
	return im.GetTask(ctx, 2), im, catalog
}

func TestImportDispatchRetriesTransientAssembleAndRPCErrors(t *testing.T) {
	ctx := context.Background()
	backup := base64.StdEncoding.EncodeToString([]byte(`{"ez_id":73}`))
	options := []*commonpb.KeyValuePair{{Key: importutilv2.EZK, Value: backup}}
	schema := &schemapb.CollectionSchema{Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "91"}}}

	transientCases := []struct {
		name      string
		makeState func(t *testing.T) hook.Cipher
	}{
		{
			name: "service unavailable",
			makeState: func(t *testing.T) hook.Cipher {
				return &importRequestCipher{
					MockCipher: mock_hook.NewMockCipher(t),
					resolve:    func(string) (int64, []byte, error) { return 0, nil, merr.ErrServiceUnavailable },
				}
			},
		},
		{
			name: "temporary plugin error",
			makeState: func(t *testing.T) hook.Cipher {
				return &importRequestCipher{
					MockCipher: mock_hook.NewMockCipher(t),
					resolve: func(string) (int64, []byte, error) {
						return 0, nil, temporaryImportError{msg: "source KMS throttled", temporary: true}
					},
				}
			},
		},
		{
			name: "deadline exceeded",
			makeState: func(t *testing.T) hook.Cipher {
				return &importRequestCipher{
					MockCipher: mock_hook.NewMockCipher(t),
					resolve:    func(string) (int64, []byte, error) { return 0, nil, context.DeadlineExceeded },
				}
			},
		},
		{
			name: "context canceled",
			makeState: func(t *testing.T) hook.Cipher {
				return &importRequestCipher{
					MockCipher: mock_hook.NewMockCipher(t),
					resolve:    func(string) (int64, []byte, error) { return 0, nil, context.Canceled },
				}
			},
		},
		{
			name: "network timeout",
			makeState: func(t *testing.T) hook.Cipher {
				return &importRequestCipher{
					MockCipher: mock_hook.NewMockCipher(t),
					resolve: func(string) (int64, []byte, error) {
						return 0, nil, &net.DNSError{Err: "timeout", IsTimeout: true}
					},
				}
			},
		},
		{
			name: "target key temporarily unavailable",
			makeState: func(t *testing.T) hook.Cipher {
				c := &importRequestCipher{
					MockCipher: mock_hook.NewMockCipher(t),
					resolve:    func(string) (int64, []byte, error) { return 73, []byte("old"), nil },
				}
				c.EXPECT().GetUnsafeKey(int64(91), int64(7)).Return(nil).Once()
				return c
			},
		},
	}

	for _, state := range []internalpb.ImportJobState{internalpb.ImportJobState_PreImporting, internalpb.ImportJobState_Importing} {
		t.Run(state.String(), func(t *testing.T) {
			for _, tc := range transientCases {
				t.Run(tc.name, func(t *testing.T) {
					t.Cleanup(hookutil.SetTestCipher(tc.makeState(t)))
					alloc := allocator.NewMockAllocator(t)
					task, im, catalog := newDispatchTestTask(t, state, schema, options, 100, alloc)
					cluster := session.NewMockCluster(t)

					task.CreateTaskOnWorker(10, cluster)
					require.Equal(t, state, im.GetJob(ctx, 1).GetState())
					require.Equal(t, datapb.ImportTaskStateV2_Pending, task.GetState())
					require.Equal(t, int64(1), task.GetTaskVersion())
					alloc.AssertNotCalled(t, "AllocTimestamp", mock.Anything)
					alloc.AssertNotCalled(t, "AllocN", mock.Anything)
					catalog.AssertNotCalled(t, "SaveImportJob", mock.Anything, mock.Anything)
				})
			}

			t.Run("target only missing cipher plugin retries", func(t *testing.T) {
				t.Cleanup(hookutil.SetTestCipher(nil))
				alloc := allocator.NewMockAllocator(t)
				task, im, catalog := newDispatchTestTask(t, state, schema, nil, 100, alloc)
				cluster := session.NewMockCluster(t)

				task.CreateTaskOnWorker(10, cluster)
				require.Equal(t, state, im.GetJob(ctx, 1).GetState())
				require.Equal(t, datapb.ImportTaskStateV2_Pending, task.GetState())
				require.Equal(t, int64(1), task.GetTaskVersion())
				alloc.AssertNotCalled(t, "AllocTimestamp", mock.Anything)
				alloc.AssertNotCalled(t, "AllocN", mock.Anything)
				catalog.AssertNotCalled(t, "SaveImportJob", mock.Anything, mock.Anything)
			})

			t.Run("dispatch rpc error retries", func(t *testing.T) {
				cipher := &importRequestCipher{
					MockCipher: mock_hook.NewMockCipher(t),
					resolve: func(artifact string) (int64, []byte, error) {
						require.Equal(t, backup, artifact)
						return 73, []byte("old"), nil
					},
				}
				cipher.EXPECT().GetUnsafeKey(int64(91), int64(7)).Return([]byte("target-key")).Once()
				t.Cleanup(hookutil.SetTestCipher(cipher))

				alloc := allocator.NewMockAllocator(t)
				task, im, catalog := newDispatchTestTask(t, state, schema, options, 100, alloc)
				cluster := session.NewMockCluster(t)
				rpcErr := merr.WrapErrNodeNotFound(10)
				if state == internalpb.ImportJobState_PreImporting {
					cluster.EXPECT().CreatePreImport(int64(10), mock.Anything, mock.Anything).Return(rpcErr).Once()
				} else {
					alloc.EXPECT().AllocN(mock.Anything).Return(int64(10000), int64(20000), nil).Once()
					cluster.EXPECT().CreateImport(int64(10), mock.Anything, mock.Anything).Return(rpcErr).Once()
				}

				task.CreateTaskOnWorker(10, cluster)
				require.Equal(t, state, im.GetJob(ctx, 1).GetState())
				require.Equal(t, datapb.ImportTaskStateV2_Pending, task.GetState())
				require.Equal(t, int64(1), task.GetTaskVersion())
				catalog.AssertNotCalled(t, "SaveImportJob", mock.Anything, mock.Anything)
			})
		})
	}
}

func TestImportDispatchFailsFastOnNonRetryableAssembleErrors(t *testing.T) {
	ctx := context.Background()
	backup := base64.StdEncoding.EncodeToString([]byte(`{"ez_id":73}`))
	validOptions := []*commonpb.KeyValuePair{{Key: importutilv2.EZK, Value: backup}}
	validProps := []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "91"}}

	cases := []struct {
		name           string
		options        []*commonpb.KeyValuePair
		props          []*commonpb.KeyValuePair
		makeCipher     func(t *testing.T) hook.Cipher
		wantReasonPart string
	}{
		{
			name:    "malformed EZK",
			options: []*commonpb.KeyValuePair{{Key: importutilv2.EZK, Value: "!not-base64"}},
			props:   validProps,
			makeCipher: func(t *testing.T) hook.Cipher {
				return &importRequestCipher{MockCipher: mock_hook.NewMockCipher(t)}
			},
			wantReasonPart: "decode EZK",
		},
		{
			name:    "invalid target ezID",
			options: validOptions,
			props:   []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "bad"}},
			makeCipher: func(t *testing.T) hook.Cipher {
				return &importRequestCipher{MockCipher: mock_hook.NewMockCipher(t)}
			},
			wantReasonPart: "invalid target",
		},
		{
			name:    "permanent KMS denial",
			options: validOptions,
			props:   validProps,
			makeCipher: func(t *testing.T) hook.Cipher {
				return &importRequestCipher{
					MockCipher: mock_hook.NewMockCipher(t),
					resolve: func(string) (int64, []byte, error) {
						return 0, nil, errors.New("source KMS denied Decrypt")
					},
				}
			},
			wantReasonPart: "source KMS denied Decrypt",
		},
		{
			name:    "plugin does not implement ResolveImportEZ",
			options: validOptions,
			props:   validProps,
			makeCipher: func(t *testing.T) hook.Cipher {
				return mock_hook.NewMockCipher(t)
			},
			wantReasonPart: "ResolveImportEZ",
		},
		{
			name:           "missing cipher plugin with ezk and encrypted target",
			options:        validOptions,
			props:          validProps,
			makeCipher:     func(*testing.T) hook.Cipher { return nil },
			wantReasonPart: "cipher plugin",
		},
		{
			name:           "missing cipher plugin with ezk and plaintext target",
			options:        validOptions,
			props:          nil,
			makeCipher:     func(*testing.T) hook.Cipher { return nil },
			wantReasonPart: "cipher plugin",
		},
	}

	for _, state := range []internalpb.ImportJobState{internalpb.ImportJobState_PreImporting, internalpb.ImportJobState_Importing} {
		t.Run(state.String(), func(t *testing.T) {
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					t.Cleanup(hookutil.SetTestCipher(tc.makeCipher(t)))
					alloc := allocator.NewMockAllocator(t)
					schema := &schemapb.CollectionSchema{Properties: tc.props}
					task, im, catalog := newDispatchTestTask(t, state, schema, tc.options, 100, alloc)
					catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil).Once()
					cluster := session.NewMockCluster(t)

					task.CreateTaskOnWorker(10, cluster)
					got := im.GetJob(ctx, 1)
					require.Equal(t, internalpb.ImportJobState_Failed, got.GetState())
					require.Contains(t, got.GetReason(), tc.wantReasonPart)
					require.Zero(t, task.GetTaskVersion())
					alloc.AssertNotCalled(t, "AllocTimestamp", mock.Anything)
					alloc.AssertNotCalled(t, "AllocN", mock.Anything)
					cluster.AssertNotCalled(t, "CreatePreImport", mock.Anything, mock.Anything, mock.Anything)
					cluster.AssertNotCalled(t, "CreateImport", mock.Anything, mock.Anything, mock.Anything)
				})
			}
		})
	}
}

func TestAssembleImportRequestAllocErrorClassification(t *testing.T) {
	ctx := context.Background()
	schema := &schemapb.CollectionSchema{}

	t.Run("transient AllocTimestamp failure retries", func(t *testing.T) {
		for _, allocErr := range []error{errors.New("tso rpc failed"), context.DeadlineExceeded} {
			alloc := allocator.NewMockAllocator(t)
			alloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(0), allocErr).Once()
			task, im, catalog := newDispatchTestTask(t, internalpb.ImportJobState_Importing, schema, nil, 0, alloc)
			cluster := session.NewMockCluster(t)

			task.CreateTaskOnWorker(10, cluster)
			require.Equal(t, internalpb.ImportJobState_Importing, im.GetJob(ctx, 1).GetState())
			require.Equal(t, datapb.ImportTaskStateV2_Pending, task.GetState())
			require.Equal(t, int64(1), task.GetTaskVersion())
			catalog.AssertNotCalled(t, "SaveImportJob", mock.Anything, mock.Anything)
			cluster.AssertNotCalled(t, "CreateImport", mock.Anything, mock.Anything, mock.Anything)
		}
	})

	t.Run("transient AllocN failure retries", func(t *testing.T) {
		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocN(mock.Anything).Return(int64(0), int64(0), errors.New("alloc id rpc failed")).Once()
		task, im, catalog := newDispatchTestTask(t, internalpb.ImportJobState_Importing, schema, nil, 100, alloc)
		cluster := session.NewMockCluster(t)

		task.CreateTaskOnWorker(10, cluster)
		require.Equal(t, internalpb.ImportJobState_Importing, im.GetJob(ctx, 1).GetState())
		require.Equal(t, datapb.ImportTaskStateV2_Pending, task.GetState())
		require.Equal(t, int64(1), task.GetTaskVersion())
		catalog.AssertNotCalled(t, "SaveImportJob", mock.Anything, mock.Anything)
		cluster.AssertNotCalled(t, "CreateImport", mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("ErrParameterInvalid from AllocN fails immediately", func(t *testing.T) {
		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocN(mock.Anything).Return(int64(0), int64(0), merr.WrapErrParameterInvalidMsg("too large to allocate IDs")).Once()
		task, im, catalog := newDispatchTestTask(t, internalpb.ImportJobState_Importing, schema, nil, 100, alloc)
		catalog.EXPECT().SaveImportJob(mock.Anything, mock.Anything).Return(nil).Once()
		cluster := session.NewMockCluster(t)

		task.CreateTaskOnWorker(10, cluster)
		got := im.GetJob(ctx, 1)
		require.Equal(t, internalpb.ImportJobState_Failed, got.GetState())
		require.Contains(t, got.GetReason(), "too large to allocate IDs")
		require.Zero(t, task.GetTaskVersion())
		cluster.AssertNotCalled(t, "CreateImport", mock.Anything, mock.Anything, mock.Anything)
	})
}

func TestAssembleImportRequestSkipsAllocOnPluginContextError(t *testing.T) {
	backup := base64.StdEncoding.EncodeToString([]byte(`{"ez_id":73}`))
	schema := &schemapb.CollectionSchema{Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "91"}}}
	job := &importJob{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 7, Schema: schema,
		Options: []*commonpb.KeyValuePair{{Key: importutilv2.EZK, Value: backup}},
	}}

	t.Run("source_resolve_error", func(t *testing.T) {
		cipher := &importRequestCipher{
			MockCipher: mock_hook.NewMockCipher(t),
			resolve: func(string) (int64, []byte, error) {
				return 0, nil, temporaryImportError{msg: "source KMS throttled", temporary: true}
			},
		}
		t.Cleanup(hookutil.SetTestCipher(cipher))

		im := NewMockImportMeta(t)
		im.EXPECT().GetJob(mock.Anything, int64(1)).Return(job)
		imp := &importTask{importMeta: im}
		imp.task.Store(&datapb.ImportTaskV2{JobID: 1, CollectionID: 7})
		alloc := allocator.NewMockAllocator(t)

		req, err := AssembleImportRequest(imp, job, nil, alloc)
		require.Nil(t, req)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.True(t, merr.IsRetryableErr(err))
		alloc.AssertNotCalled(t, "AllocTimestamp", mock.Anything)
		alloc.AssertNotCalled(t, "AllocN", mock.Anything)
	})

	t.Run("target_key_unavailable", func(t *testing.T) {
		cipher := &importRequestCipher{
			MockCipher: mock_hook.NewMockCipher(t),
			resolve: func(string) (int64, []byte, error) {
				return 73, []byte("old"), nil
			},
		}
		t.Cleanup(hookutil.SetTestCipher(cipher))
		cipher.EXPECT().GetUnsafeKey(int64(91), int64(7)).Return(nil).Once()

		im := NewMockImportMeta(t)
		im.EXPECT().GetJob(mock.Anything, int64(1)).Return(job)
		imp := &importTask{importMeta: im}
		imp.task.Store(&datapb.ImportTaskV2{JobID: 1, CollectionID: 7})
		alloc := allocator.NewMockAllocator(t)

		req, err := AssembleImportRequest(imp, job, nil, alloc)
		require.Nil(t, req)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		alloc.AssertNotCalled(t, "AllocTimestamp", mock.Anything)
		alloc.AssertNotCalled(t, "AllocN", mock.Anything)
	})
}

func TestWrapStoragePluginContext(t *testing.T) {
	const collectionID = 7
	properties := []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "91"}}
	for _, req := range []interface {
		proto.Message
		GetPluginContext() []*commonpb.KeyValuePair
	}{
		&datapb.CompactionPlan{}, &workerpb.CreateJobRequest{}, &workerpb.AnalyzeRequest{}, &workerpb.CreateStatsRequest{},
	} {
		t.Run(string(req.ProtoReflect().Descriptor().Name()), func(t *testing.T) {
			cipher := mock_hook.NewMockCipher(t)
			t.Cleanup(hookutil.SetTestCipher(cipher))
			cipher.EXPECT().GetUnsafeKey(int64(91), int64(collectionID)).Return(nil).Once()
			require.ErrorIs(t, WrapPluginContext(collectionID, properties, req), merr.ErrServiceUnavailable)
			require.Empty(t, req.GetPluginContext())

			cipher.EXPECT().GetUnsafeKey(int64(91), int64(collectionID)).Return([]byte("new")).Once()
			require.NoError(t, WrapPluginContext(collectionID, properties, req))
			require.Equal(t, []*commonpb.KeyValuePair{{Key: hookutil.CipherConfigUnsafeEZK, Value: "91:bmV3"}}, req.GetPluginContext())
		})
	}
}

func TestCompactionTasksFailWithoutAllocOnPluginContextError(t *testing.T) {
	const collectionID = 7
	const ezID = 91
	schema := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: strconv.Itoa(ezID)}},
	}

	t.Run("mix_compaction", func(t *testing.T) {
		cipher := mock_hook.NewMockCipher(t)
		t.Cleanup(hookutil.SetTestCipher(cipher))
		cipher.EXPECT().GetUnsafeKey(int64(ezID), int64(collectionID)).Return(nil).Once()

		compMeta := NewMockCompactionMeta(t)
		compMeta.EXPECT().GetHealthySegment(mock.Anything, int64(200)).Return(&SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:            200,
			CollectionID:  collectionID,
			Level:         datapb.SegmentLevel_L1,
			InsertChannel: "ch-1",
			State:         commonpb.SegmentState_Flushed,
			Binlogs:       []*datapb.FieldBinlog{getFieldBinlogIDs(101, 1)},
		}}).Once()
		compMeta.EXPECT().SaveCompactionTask(mock.Anything, mock.Anything).Return(nil).Once()
		alloc := allocator.NewMockAllocator(t)

		task := newMixCompactionTask(&datapb.CompactionTask{
			PlanID:        1,
			TriggerID:     2,
			CollectionID:  collectionID,
			PartitionID:   10,
			Channel:       "ch-1",
			Type:          datapb.CompactionType_MixCompaction,
			State:         datapb.CompactionTaskState_pipelining,
			InputSegments: []int64{200},
			Schema:        schema,
		}, alloc, compMeta, newMockVersionManager())

		cluster := session.NewMockCluster(t)
		task.CreateTaskOnWorker(11, cluster)
		require.Equal(t, datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
		alloc.AssertNotCalled(t, "AllocN", mock.Anything)
	})

	t.Run("l0_compaction", func(t *testing.T) {
		cipher := mock_hook.NewMockCipher(t)
		t.Cleanup(hookutil.SetTestCipher(cipher))
		cipher.EXPECT().GetUnsafeKey(int64(ezID), int64(collectionID)).Return(nil).Once()

		compMeta := NewMockCompactionMeta(t)
		compMeta.EXPECT().GetHealthySegment(mock.Anything, int64(300)).Return(&SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:            300,
			CollectionID:  collectionID,
			Level:         datapb.SegmentLevel_L0,
			InsertChannel: "ch-1",
			State:         commonpb.SegmentState_Flushed,
			Deltalogs:     []*datapb.FieldBinlog{getFieldBinlogIDs(101, 1)},
		}}).Once()
		compMeta.EXPECT().SelectSegments(mock.Anything, mock.Anything, mock.Anything).Return([]*SegmentInfo{{SegmentInfo: &datapb.SegmentInfo{
			ID:            301,
			CollectionID:  collectionID,
			Level:         datapb.SegmentLevel_L1,
			InsertChannel: "ch-1",
			State:         commonpb.SegmentState_Flushed,
		}}}).Once()
		compMeta.EXPECT().SaveCompactionTask(mock.Anything, mock.Anything).Return(nil).Once()
		alloc := allocator.NewMockAllocator(t)

		task := newL0CompactionTask(&datapb.CompactionTask{
			PlanID:        2,
			TriggerID:     3,
			CollectionID:  collectionID,
			PartitionID:   10,
			Channel:       "ch-1",
			Type:          datapb.CompactionType_Level0DeleteCompaction,
			State:         datapb.CompactionTaskState_pipelining,
			InputSegments: []int64{300},
			Schema:        schema,
		}, alloc, compMeta)

		cluster := session.NewMockCluster(t)
		task.CreateTaskOnWorker(11, cluster)
		require.Equal(t, datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
		alloc.AssertNotCalled(t, "AllocN", mock.Anything)
	})
}
