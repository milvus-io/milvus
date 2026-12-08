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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func assignedJSONFlatSchedulerTask(t *testing.T) (*indexBuildTask, *IndexMeta, *catalogmocks.DataCoordCatalog) {
	catalog := catalogmocks.NewDataCoordCatalog(t)
	im := NewSegmentIndexMeta(catalog)
	im.SetCollectionSchemaGetter(func(int64) *schemapb.CollectionSchema { return jsonFlatTestSchema() })
	im.updateCollectionIndex(jsonFlatDefinition())
	record := &model.SegmentIndex{
		CollectionID: 1, SegmentID: 100, IndexID: 10, BuildID: 1000, NodeID: 20,
		IndexState: commonpb.IndexState_Unissued,
	}
	im.updateSegmentIndex(model.CloneSegmentIndex(record))
	mt := &meta.Meta{IndexCatalog: im, Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](), Segments: meta.NewSegmentsInfo()}
	mt.Segments.SetSegment(100, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 100, CollectionID: 1, State: commonpb.SegmentState_Flushed,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 101, Binlogs: []*datapb.Binlog{{MemorySize: 256 << 20}}}},
	}))
	return newIndexBuildTask(record, 100, mt, im, nil, nil, nil), im, catalog
}

func TestJSONFlatAssignedRetirementDoesNotBlockWorkerDispatch(t *testing.T) {
	paramtable.Init()
	build, im, catalog := assignedJSONFlatSchedulerTask(t)
	require.Greater(t, build.GetTaskResource().Memory, int64(32<<20))
	catalog.EXPECT().DropSegmentIndex(mock.Anything, int64(1), int64(0), int64(100), int64(1000)).Return(nil).Once()
	cluster := session.NewMockCluster(t)
	var round atomic.Int32
	cluster.EXPECT().QuerySlot().RunAndReturn(func() map[int64]*session.WorkerSlots {
		round.Add(1)
		return map[int64]*session.WorkerSlots{
			21: {NodeID: 21, AvailableSlots: 0, TotalMemory: 1 << 30, AvailableMemory: 32 << 20},
		}
	}).Maybe()
	allowCancel, releaseCancel := context.WithCancel(context.Background())
	var cancelStarted atomic.Bool
	cluster.EXPECT().DropIndex(int64(20), int64(1000)).RunAndReturn(func(int64, int64) error {
		cancelStarted.Store(true)
		<-allowCancel.Done()
		return nil
	}).Once()

	var dispatched atomic.Bool
	follower := task.NewMockTask(t)
	follower.EXPECT().GetTaskID().Return(int64(1001)).Maybe()
	follower.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
	follower.EXPECT().GetTaskSlot().Return(int64(1)).Once()
	resource := taskcommon.Resource{CPU: 1, Memory: 8 << 20}
	follower.EXPECT().GetTaskResource().Return(resource).Once()
	follower.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
		if dispatched.Load() {
			return taskcommon.Finished
		}
		return taskcommon.Init
	}).Maybe()
	follower.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
	follower.EXPECT().CreateTaskOnWorker(int64(21), cluster, resource).Run(func(int64, session.Cluster, taskcommon.Resource) {
		assert.Equal(t, int32(1), round.Load(), "the smaller build must dispatch in the first scheduling round")
		dispatched.Store(true)
	}).Once()
	scheduler := task.NewGlobalTaskScheduler(context.Background(), cluster)
	scheduler.Enqueue(build)
	scheduler.Enqueue(follower)
	scheduler.Start()
	defer scheduler.Stop()
	defer releaseCancel()
	require.Eventually(t, func() bool { return cancelStarted.Load() && dispatched.Load() }, 5*time.Second, 10*time.Millisecond)
	_, exists := im.GetIndexJob(1000)
	require.True(t, exists, "cancellation must finish before deleting the pending record")
	releaseCancel()
	require.Eventually(t, func() bool {
		_, exists := im.GetIndexJob(1000)
		return !exists
	}, 5*time.Second, 10*time.Millisecond)
	cluster.AssertNotCalled(t, "CreateIndex", mock.Anything, mock.Anything, mock.Anything)
}

func TestJSONFlatAssignedCoordinatorRetirementRetriesWithoutWorkers(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.TaskRetryBackoffInterval.Key, "0")
	defer pt.Reset(pt.DataCoordCfg.TaskRetryBackoffInterval.Key)
	for _, failure := range []string{"cancellation", "catalog"} {
		t.Run(failure, func(t *testing.T) {
			build, im, catalog := assignedJSONFlatSchedulerTask(t)
			original, _ := im.GetIndexJob(1000)
			var catalogAttempts atomic.Int32
			catalogCalls := 1
			if failure == "catalog" {
				catalogCalls = 2
			}
			catalog.EXPECT().DropSegmentIndex(mock.Anything, int64(1), int64(0), int64(100), int64(1000)).RunAndReturn(
				func(context.Context, int64, int64, int64, int64) error {
					if catalogAttempts.Add(1) == 1 && failure == "catalog" {
						return merr.ErrServiceUnavailable
					}
					return nil
				}).Times(catalogCalls)
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
			var cancelAttempts atomic.Int32
			cluster.EXPECT().DropIndex(int64(20), int64(1000)).RunAndReturn(func(int64, int64) error {
				attempt := cancelAttempts.Add(1)
				if attempt == 1 && failure == "cancellation" {
					return merr.ErrServiceUnavailable
				}
				persisted, exists := im.GetIndexJob(1000)
				assert.True(t, exists)
				assert.Equal(t, original, persisted, "a failed attempt must preserve the durable task identity")
				if failure == "cancellation" {
					assert.Zero(t, catalogAttempts.Load(), "failed cancellation must not delete metadata")
				}
				return nil
			}).Times(2)
			scheduler := task.NewGlobalTaskScheduler(context.Background(), cluster)
			scheduler.Enqueue(build)
			scheduler.Start()
			defer scheduler.Stop()
			require.Eventually(t, func() bool {
				_, exists := im.GetIndexJob(1000)
				return !exists
			}, 5*time.Second, 10*time.Millisecond)
			assert.Equal(t, int32(2), cancelAttempts.Load())
			cluster.AssertNotCalled(t, "CreateIndex", mock.Anything, mock.Anything, mock.Anything)
		})
	}
}
