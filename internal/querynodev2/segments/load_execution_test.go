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

package segments

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/state"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSealedLoadDirectWithinSingleWorker(t *testing.T) {
	paramtable.Init()
	pool := conc.NewPool[any](1)
	defer pool.Release()
	defer mockey.Mock(GetLoadPool).Return(pool).Build().UnPatch()
	defer mockey.Mock((*LocalSegment).syncFieldJSONStatsFromLoadInfo).Return().Build().UnPatch()
	defer mockey.Mock((*segmentLoader).patchEntryNumber).Return(nil).Build().UnPatch()
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newPhysicalTestSegment(&schemapb.CollectionSchema{}, info)
	segment.ptrLock = state.NewLoadStateLock(state.LoadStateOnlyMeta)
	called := false
	defer mockey.Mock((*segcore.SegmentLoadPlan).Execute).To(func(_ *segcore.SegmentLoadPlan, _ context.Context) error {
		called = true
		return nil
	}).Build().UnPatch()
	loader := &segmentLoader{}
	done := make(chan error, 1)
	pool.Submit(func() (any, error) {
		err := loader.loadSealedSegmentWithExecutor(context.Background(), info, segment, &segcore.SegmentLoadPlan{}, executeLoadTask)
		done <- err
		return nil, err
	})
	select {
	case err := <-done:
		require.NoError(t, err)
		require.True(t, called)
	case <-time.After(5 * time.Second):
		t.Fatal("direct sealed load nested a submission into the occupied pool")
	}
}

func TestLoadTaskExecutionPreservesErrors(t *testing.T) {
	pool := conc.NewPool[any](1)
	defer pool.Release()
	defer mockey.Mock(GetLoadPool).Return(pool).Build().UnPatch()
	injected := merr.WrapErrServiceUnavailableMsg("load failed")
	for _, execute := range []loadTaskExecutor{executeLoadTask, submitLoadTask} {
		value, err := execute(func() (any, error) { return 42, injected })
		require.Equal(t, 42, value)
		require.ErrorIs(t, err, injected)
	}
}

func TestSealedLoadExecutionFailureRollsBackState(t *testing.T) {
	paramtable.Init()
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newPhysicalTestSegment(&schemapb.CollectionSchema{}, info)
	segment.ptrLock = state.NewLoadStateLock(state.LoadStateOnlyMeta)
	released := false
	defer mockey.Mock((*LocalSegment).ReleaseSegmentData).To(func(*LocalSegment) {
		released = true
	}).Build().UnPatch()
	injected := merr.WrapErrServiceUnavailableMsg("load execution rejected")
	defer mockey.Mock((*segmentLoader).loadSealedSegmentWithExecutor).Return(injected).Build().UnPatch()
	claim, err := segment.StartLoadData()
	require.NoError(t, err)
	p := &PreparedPhysicalLoad{preparedLoad: preparedLoad{&physicalLoadState{guard: claim, loader: &segmentLoader{}, info: info, plan: &segcore.SegmentLoadPlan{}}}, segment: segment}
	err = p.Execute(context.Background())
	require.ErrorIs(t, err, injected)
	require.True(t, released)
	guard, err := segment.StartLoadData()
	require.NoError(t, err)
	require.NotNil(t, guard, "failed execution must restore the unloaded state")
	guard.Done(injected)
}

func TestDeltaLoadExecutionFailurePreservesWatermark(t *testing.T) {
	segment := newPhysicalTestSegment(&schemapb.CollectionSchema{}, &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2})
	segment.lastDeltaTimestamp.Store(100)
	pks := storage.NewInt64PrimaryKeys(1)
	pks.AppendRaw(1)
	delta, err := storage.NewDeltaDataWithData(pks, []uint64{200})
	require.NoError(t, err)
	injected := merr.WrapErrServiceUnavailableMsg("load execution rejected")
	called, executor := newFailingLoadExecutor(injected)
	err = segment.loadDeltaData(context.Background(), delta, executor)
	require.True(t, *called)
	require.ErrorIs(t, err, injected)
	require.EqualValues(t, 100, segment.LastDeltaTimestamp())
}

func newFailingLoadExecutor(err error) (*bool, loadTaskExecutor) {
	called := false
	return &called, func(func() (any, error)) (any, error) {
		called = true
		return nil, err
	}
}

func TestLegacyDeltaLoadRejectsClosedPool(t *testing.T) {
	pool := conc.NewPool[any](1)
	pool.Release()
	defer mockey.Mock(GetLoadPool).Return(pool).Build().UnPatch()
	segment := newPhysicalTestSegment(&schemapb.CollectionSchema{}, &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2})
	segment.lastDeltaTimestamp.Store(100)
	pks := storage.NewInt64PrimaryKeys(1)
	pks.AppendRaw(1)
	delta, err := storage.NewDeltaDataWithData(pks, []uint64{200})
	require.NoError(t, err)
	require.Error(t, segment.LoadDeltaData(context.Background(), delta))
	require.EqualValues(t, 100, segment.LastDeltaTimestamp())
}

func TestDeltaLoadWaitsForPoolBeforeLockingSegment(t *testing.T) {
	pool := conc.NewPool[any](1)
	defer pool.Release()
	defer mockey.Mock(GetLoadPool).Return(pool).Build().UnPatch()
	segment := newPhysicalTestSegment(&schemapb.CollectionSchema{}, &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2})
	pks := storage.NewInt64PrimaryKeys(1)
	pks.AppendRaw(1)
	delta, err := storage.NewDeltaDataWithData(pks, []uint64{200})
	require.NoError(t, err)

	checkLock := make(chan struct{})
	finishWorker := make(chan struct{})
	defer close(finishWorker)
	locked := make(chan bool, 1)
	pool.Submit(func() (any, error) {
		<-checkLock
		// The admitted direct path already owns this slot before taking deltaMut.
		ok := segment.deltaMut.TryLock()
		if ok {
			segment.deltaMut.Unlock()
		}
		locked <- ok
		<-finishWorker
		return nil, nil
	})
	result := make(chan error, 1)
	go func() { result <- segment.LoadDeltaData(context.Background(), delta) }()
	require.Eventually(t, func() bool { return pool.Waiting() == 1 }, 5*time.Second, time.Millisecond)
	close(checkLock)
	lockAvailable := <-locked
	// Reject the waiting task before it reaches the fake native segment.
	pool.Release()
	require.Error(t, <-result)
	require.True(t, lockAvailable, "legacy Delta must not hold deltaMut while waiting for the direct worker's pool slot")
}
