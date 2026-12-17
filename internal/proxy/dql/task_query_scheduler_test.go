// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package dql

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type queryPhaseRecorder struct{ phases []string }

func (o *queryPhaseRecorder) BeginAttempt() func()         { return func() {} }
func (o *queryPhaseRecorder) SetRequestPhase(phase string) { o.phases = append(o.phases, phase) }

func TestQueryTaskReportsSchedulerPhases(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	observer := &queryPhaseRecorder{}
	ctx = extension.WithDQLObserver(ctx, observer)
	sched, err := scheduler.NewTaskScheduler(ctx, &mockTsoAllocator{})
	require.NoError(t, err)
	require.NoError(t, sched.Start())
	defer sched.Close()

	// An empty collection name stops the task after dispatch, before it needs a backend.
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: createTestSchema()}, nil)
	mockTest(t, (*metacache.MetaCache).AllocID, int64(1), nil)
	task := NewQueryTask(ctx, &namespaceRequeryMockNode{}, &milvuspb.QueryRequest{}, nil, &internalpb.RetrieveRequest{}, newTestCache(), false)
	require.NoError(t, sched.DqQueue.Enqueue(task))
	require.ErrorContains(t, task.WaitToFinish(), "collection name should not be empty")
	require.Equal(t, []string{"queue", "execute"}, observer.phases)
}

func TestDQLSchedulerTimestampAllocation(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	node := &namespaceRequeryMockNode{}
	iterator := []*commonpb.KeyValuePair{{Key: IteratorField, Value: "true"}}
	for _, tc := range []struct {
		name      string
		params    []*commonpb.KeyValuePair
		guarantee uint64
		ttl       uint64
		wantTSO   bool
	}{
		{name: "strong"},
		{name: "strong with TTL", ttl: 1, wantTSO: true},
		{name: "first iterator page", params: iterator, wantTSO: true},
		{name: "iterator continuation", params: iterator, guarantee: 123},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sched, err := scheduler.NewTaskScheduler(ctx, &mockTsoAllocator{})
			require.NoError(t, err)
			defer sched.Close()

			mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: createTestSchema(), CollectionTTL: tc.ttl}, nil)
			query := NewQueryTask(ctx, node, &milvuspb.QueryRequest{
				ConsistencyLevel:   commonpb.ConsistencyLevel_Strong,
				QueryParams:        tc.params,
				GuaranteeTimestamp: tc.guarantee,
			}, nil, &internalpb.RetrieveRequest{}, node.GetMetaCache(), false)
			search := NewSearchTask(ctx, node, sched, &milvuspb.SearchRequest{
				ConsistencyLevel:   commonpb.ConsistencyLevel_Strong,
				SearchParams:       tc.params,
				GuaranteeTimestamp: tc.guarantee,
			}, false, false, nil)
			for _, task := range []taskmodel.Task{query, search} {
				t.Run(task.Name(), func(t *testing.T) {
					const clusterTS, localID = uint64(456), int64(789)
					allocTS := mockTest(t, (*mockTsoAllocator).AllocOne, clusterTS, nil)
					allocID := mockTest(t, (*metacache.MetaCache).AllocID, localID, nil)
					require.NoError(t, sched.DqQueue.BaseTaskQueue.Enqueue(task))
					if tc.wantTSO {
						require.Equal(t, 1, allocTS.Times())
						require.Zero(t, allocID.Times())
						require.Equal(t, clusterTS, task.BeginTs())
						require.EqualValues(t, clusterTS, task.ID())
					} else {
						require.Zero(t, allocTS.Times())
						require.Equal(t, 1, allocID.Times())
						require.NotZero(t, task.BeginTs())
						require.Equal(t, localID, task.ID())
					}
				})
			}
		})
	}
}

func TestStandaloneQueryAdmission(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	client := queryclient.NewViewQueryClient(queryclient.ViewQueryClientConfig{}, nil, nil, nil)
	defer client.Close()
	node := &namespaceRequeryMockNode{client: client}
	newTask := func(r *milvuspb.QueryRequest) *QueryTask {
		return NewQueryTask(ctx, node, r, nil, &internalpb.RetrieveRequest{}, node.GetMetaCache(), false)
	}
	ns := "tenant"
	for _, r := range []*milvuspb.QueryRequest{
		{},
		{CollectionName: "books", Namespace: &ns},
		{CollectionName: "books", PartitionNames: []string{""}},
		{CollectionName: "books", QueryParams: []*commonpb.KeyValuePair{{Key: IgnoreGrowingKey, Value: "not-a-bool"}}},
		{CollectionName: "books", QueryParams: []*commonpb.KeyValuePair{{Key: LimitKey, Value: "-1"}}},
		{CollectionName: "books", QueryParams: []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: "id:sideways"}}},
	} {
		err := newTask(r).Run(ctx, func(taskmodel.Task) error {
			t.Error("invalid parameters reached the queue")
			return nil
		})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
	request := &milvuspb.QueryRequest{
		DbName: "db", CollectionName: "books", Expr: "id > 10", OutputFields: []string{"id"},
		QueryParams: []*commonpb.KeyValuePair{
			{Key: LimitKey, Value: "20"},
			{Key: OffsetKey, Value: "4"},
			{Key: OrderByFieldsKey, Value: "id:desc:nulls_last"},
			{Key: common.TimezoneKey, Value: "UTC"},
			{Key: TimefieldsKey, Value: "year, month"},
			{Key: CollectionID, Value: "55"},
		},
	}
	task := newTask(request)
	require.NoError(t, task.PreExecute(ctx))
	require.EqualValues(t, 55, task.input.CollectionID)
	require.EqualValues(t, 20, task.input.Limit)
	require.EqualValues(t, 4, task.input.Offset)
	require.Equal(t, "UTC", task.input.Timezone)
	require.Equal(t, []string{"year", "month"}, task.input.Wire.TimeFields)
	require.Equal(t, []queryclient.OrderByField{{Name: "id", Descending: true}}, task.input.OrderBy)
	require.Nil(t, task.schema)
	require.Nil(t, task.plan)
	require.Nil(t, task.SerializedExprPlan)
}
