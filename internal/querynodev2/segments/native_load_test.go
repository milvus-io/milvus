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
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/state"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func newNativeTestSegment(schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo) *LocalSegment {
	return &LocalSegment{
		baseSegment:        baseSegment{collection: NewCollectionWithoutSegcoreForTest(info.GetCollectionID(), schema), loadInfo: atomic.NewPointer(info)},
		ptrLock:            state.NewLoadStateLock(state.LoadStateDataLoaded),
		csegment:           &readinessNativeSegment{},
		lastDeltaTimestamp: atomic.NewUint64(0),
		fieldIndexes:       typeutil.NewConcurrentMap[int64, *IndexedFieldInfo](),
	}
}

func TestPinInitialReadStateValidationPanicReleasesFork(t *testing.T) {
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newNativeTestSegment(&schemapb.CollectionSchema{}, info)
	segment.segmentType = SegmentTypeSealed
	releases := 0
	native := &readinessNativeSegment{onRelease: func() { releases++ }}
	defer mockey.Mock(segcore.PinSealedReadState).Return(native, nil).Build().UnPatch()
	defer mockey.Mock((*sealedReadState).validateLoad).To(func(*sealedReadState, context.Context, *querypb.SegmentLoadInfo, *Collection) error {
		panic("validation panic")
	}).Build().UnPatch()

	require.PanicsWithValue(t, "validation panic", func() {
		_, _ = segment.PinInitialReadState(t.Context(), info, segment.collection)
	})
	done := make(chan struct{})
	go func() {
		segment.ptrLock.StartReleaseAll().Done(nil)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("failed validation leaked the parent segment pin")
	}
	require.Equal(t, 1, releases)
}

func TestSealedLoadExecutesPreparedPlan(t *testing.T) {
	paramtable.Init()
	defer mockey.Mock((*LocalSegment).syncFieldJSONStatsFromLoadInfo).Return().Build().UnPatch()
	defer mockey.Mock((*LocalSegment).patchEntryNumber).Return(nil).Build().UnPatch()
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newNativeTestSegment(&schemapb.CollectionSchema{}, info)
	segment.ptrLock = state.NewLoadStateLock(state.LoadStateOnlyMeta)
	called := false
	defer mockey.Mock((*segcore.SegmentLoadPlan).Execute).To(func(_ *segcore.SegmentLoadPlan, _ context.Context) error {
		called = true
		return nil
	}).Build().UnPatch()
	require.NoError(t, segment.loadSealed(t.Context(), info, &segcore.SegmentLoadPlan{}, nil))
	require.True(t, called)
}

func TestSealedLoadExecutionFailureRollsBackState(t *testing.T) {
	paramtable.Init()
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newNativeTestSegment(&schemapb.CollectionSchema{}, info)
	segment.ptrLock = state.NewLoadStateLock(state.LoadStateOnlyMeta)
	released := false
	defer mockey.Mock((*LocalSegment).ReleaseSegmentData).To(func(*LocalSegment) {
		released = true
	}).Build().UnPatch()
	injected := merr.WrapErrServiceUnavailableMsg("load execution rejected")
	defer mockey.Mock((*segcore.SegmentLoadPlan).Execute).Return(injected).Build().UnPatch()
	claim, err := segment.StartLoadData()
	require.NoError(t, err)
	p := &NativeLoad{guard: claim, info: info, plan: &segcore.SegmentLoadPlan{}, pinned: segment}
	err = p.Execute(context.Background(), nil, func(context.Context, *LocalSegment) error {
		t.Fatal("failed native load must not replay deltas")
		return nil
	})
	require.ErrorIs(t, err, injected)
	require.True(t, released)
	guard, err := segment.StartLoadData()
	require.NoError(t, err)
	require.NotNil(t, guard, "failed execution must restore the unloaded state")
	guard.Done(injected)
}

func TestLoadSealedSegmentRequiresPlan(t *testing.T) {
	info := &querypb.SegmentLoadInfo{SegmentID: 20}
	local := &LocalSegment{baseSegment: baseSegment{loadInfo: atomic.NewPointer(info)}}
	err := local.loadSealed(t.Context(), info, nil, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}
