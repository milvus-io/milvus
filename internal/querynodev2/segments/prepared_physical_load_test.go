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
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func newPhysicalTestSegment(schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo) *LocalSegment {
	return &LocalSegment{
		baseSegment: baseSegment{collection: NewCollectionWithoutSegcoreForTest(info.GetCollectionID(), schema), loadInfo: atomic.NewPointer(info)},
		ptrLock:     state.NewLoadStateLock(state.LoadStateDataLoaded), csegment: &preparedReadTestCore{}, lastDeltaTimestamp: atomic.NewUint64(0), fieldIndexes: typeutil.NewConcurrentMap[int64, *IndexedFieldInfo](),
	}
}

func TestPreparedPhysicalLoadAdmissionOwnsSummary(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newPhysicalTestSegment(&schemapb.CollectionSchema{}, info)
	segment.segmentType = SegmentTypeSealed
	segment.ptrLock = state.NewLoadStateLock(state.LoadStateOnlyMeta)
	defer mockey.Mock(recordLoadedSegmentSize).Return().Build().UnPatch()
	plan := &segcore.SegmentLoadPlan{NativeLoading: loadresource.SegmentResourceUsage{MemoryBytes: 100, DiskBytes: 10}}
	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(plan, nil).Build().UnPatch()
	defer mockey.Mock(loadresource.EstimateAncillaryLoadingResource).Return(loadresource.SegmentResourceUsage{MemoryBytes: 25, DiskBytes: 0}).Build().UnPatch()
	prepared, err := PreparePhysicalLoad(context.Background(), loader, segment, info)
	require.NoError(t, err)
	require.Same(t, info, prepared.state.info)
	require.Zero(t, loader.pacer.ledger.reserved(), "preparation must not reserve resources")
	plan.NativeLoading.MemoryBytes = 999
	admission, _, err := prepared.TryReserve(context.Background())
	require.NoError(t, err)
	require.Equal(t, LoadResource{MemorySize: 125, DiskSize: 10}, loader.pacer.ledger.reserved())
	copied := prepared
	prepared.Close()
	copied.Close()
	_, retry, err := copied.TryReserve(t.Context())
	require.Error(t, err)
	require.False(t, retry)
	require.EqualValues(t, 125, loader.pacer.ledger.reserved().MemorySize, "caller owns admission independently of the plan")
	admission.Release()
	require.Zero(t, loader.pacer.ledger.reserved())
	assertPreparedSegmentUnpinned(t, segment)
}

func TestPreparedPhysicalLoadPrepareFailureUnpins(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newPhysicalTestSegment(&schemapb.CollectionSchema{}, info)
	segment.segmentType = SegmentTypeSealed
	segment.ptrLock = state.NewLoadStateLock(state.LoadStateOnlyMeta)
	defer mockey.Mock(recordLoadedSegmentSize).Return().Build().UnPatch()
	injected := merr.WrapErrServiceUnavailableMsg("prepare failed")
	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(nil, injected).Build().UnPatch()
	prepared, err := PreparePhysicalLoad(context.Background(), loader, segment, info)
	require.Zero(t, prepared)
	require.ErrorIs(t, err, injected)
	assertPreparedSegmentUnpinned(t, segment)
}

func TestSynchronousPhysicalLoadReservesAncillaryOnce(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newPhysicalTestSegment(&schemapb.CollectionSchema{}, info)
	segment.segmentType = SegmentTypeSealed
	segment.ptrLock = state.NewLoadStateLock(state.LoadStateOnlyMeta)
	defer mockey.Mock(recordLoadedSegmentSize).Return().Build().UnPatch()
	plan := &segcore.SegmentLoadPlan{NativeLoading: loadresource.SegmentResourceUsage{MemoryBytes: 100}}
	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(plan, nil).Build().UnPatch()
	defer mockey.Mock((*segmentLoader).loadSealedSegment).Return(nil).Build().UnPatch()
	extras := mockey.Mock(loadresource.EstimateAncillaryLoadingResource).Return(loadresource.SegmentResourceUsage{MemoryBytes: 25}).Build()
	defer extras.UnPatch()
	admission, err := loader.LoadSegment(context.Background(), segment, info, nil)
	require.NoError(t, err)
	require.EqualValues(t, 125, loader.pacer.ledger.reserved().MemorySize)
	require.Equal(t, 1, extras.Times())
	admission.Release()
	assertPreparedSegmentUnpinned(t, segment)
}

type preparedReadTestCore struct {
	segcore.CSegment
	releases int
}

func (s *preparedReadTestCore) Release() { s.releases++ }

func TestPreparedPhysicalReadTransferAndFailureCleanup(t *testing.T) {
	for _, scenario := range []string{"success", "execution_failure", "discard_after_load"} {
		t.Run(scenario, func(t *testing.T) {
			fail := scenario == "execution_failure"
			loader := newResourceTestLoader(t, false)
			info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
			segment := newPhysicalTestSegment(&schemapb.CollectionSchema{}, info)
			segment.segmentType = SegmentTypeSealed
			native := &preparedReadTestCore{}
			plan := &segcore.SegmentLoadPlan{}
			defer mockey.Mock(segcore.PinSealedReadState).Return(native, nil).Build().UnPatch()
			defer mockey.Mock(segcore.PrepareReadStateLoadPlan).Return(plan, nil).Build().UnPatch()
			defer mockey.Mock(loadresource.EstimateAncillaryLoadingResource).Return(loadresource.SegmentResourceUsage{}).Build().UnPatch()
			var order []string
			defer mockey.Mock((*segmentLoader).loadDeltalogsWithApply).To(func(*segmentLoader, context.Context, Segment, *querypb.SegmentLoadInfo, uint64, func(context.Context, *storage.DeltaData) error) error {
				order = append(order, "delta")
				return nil
			}).Build().UnPatch()
			injected := merr.WrapErrServiceUnavailableMsg("execute failed")
			defer mockey.Mock((*segcore.SegmentLoadPlan).Execute).To(func(*segcore.SegmentLoadPlan, context.Context) error {
				order = append(order, "execute")
				if fail {
					return injected
				}
				return nil
			}).Build().UnPatch()
			prepared, err := PreparePhysicalRead(context.Background(), loader, segment, nil, info, segment.collection, false)
			require.NoError(t, err)
			copied := prepared
			_, err = prepared.TakeReadState(t.Context())
			require.Error(t, err)
			err = prepared.Load(t.Context())
			require.Equal(t, []string{"delta", "execute"}, order)
			var read ReadState
			if fail {
				require.ErrorIs(t, err, injected)
				_, err = copied.TakeReadState(t.Context())
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				if scenario == "success" {
					read, err = copied.TakeReadState(t.Context())
					require.NoError(t, err)
					require.NotNil(t, read)
					_, err = prepared.TakeReadState(t.Context())
					require.Error(t, err)
				}
			}
			require.Error(t, prepared.Load(t.Context()), "native plans must not execute twice, even after failure")
			copied.Close()
			prepared.Close()
			_, err = prepared.TakeReadState(t.Context())
			require.Error(t, err)
			if scenario != "success" {
				require.Equal(t, 1, native.releases)
			} else {
				require.Zero(t, native.releases, "successful result belongs to caller")
				read.ReleaseReadState()
				require.Equal(t, 1, native.releases)
			}
			assertPreparedSegmentUnpinned(t, segment)
		})
	}
}

func TestLoadResourcesZeroValue(t *testing.T) {
	var resources LoadResources
	resources.Close()
	_, retry, err := resources.TryReserve(t.Context())
	require.Error(t, err)
	require.False(t, retry)
	require.Error(t, resources.Load(t.Context()))
	_, err = resources.TakeReadState(t.Context())
	require.Error(t, err)
}

func TestPreparedPhysicalLoadRejectsUnsupportedLoader(t *testing.T) {
	_, err := PreparePhysicalLoad(context.Background(), nil, nil, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	_, err = PreparePhysicalRead(context.Background(), nil, nil, nil, nil, nil, false)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func assertPreparedSegmentUnpinned(t *testing.T, segment *LocalSegment) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		segment.ptrLock.StartReleaseAll().Done(nil)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("prepared operation leaked the parent segment pin")
	}
}

func TestPreparedPhysicalReadPrepareFailureClosesFork(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newPhysicalTestSegment(&schemapb.CollectionSchema{}, info)
	segment.segmentType = SegmentTypeSealed
	native := &preparedReadTestCore{}
	injected := merr.WrapErrServiceUnavailableMsg("prepare failed")
	defer mockey.Mock(segcore.PinSealedReadState).Return(native, nil).Build().UnPatch()
	defer mockey.Mock(segcore.PrepareReadStateLoadPlan).Return(nil, injected).Build().UnPatch()
	prepared, err := PreparePhysicalRead(context.Background(), loader, segment, nil, info, segment.collection, false)
	require.Zero(t, prepared)
	require.ErrorIs(t, err, injected)
	require.Equal(t, 1, native.releases)
	assertPreparedSegmentUnpinned(t, segment)
}

func TestPreparedPhysicalReadCloseWithoutExecution(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newPhysicalTestSegment(&schemapb.CollectionSchema{}, info)
	segment.segmentType = SegmentTypeSealed
	native := &preparedReadTestCore{}
	defer mockey.Mock(segcore.PinSealedReadState).Return(native, nil).Build().UnPatch()
	defer mockey.Mock(segcore.PrepareReadStateLoadPlan).Return(&segcore.SegmentLoadPlan{}, nil).Build().UnPatch()
	defer mockey.Mock(loadresource.EstimateAncillaryLoadingResource).Return(loadresource.SegmentResourceUsage{}).Build().UnPatch()
	prepared, err := PreparePhysicalRead(context.Background(), loader, segment, nil, info, segment.collection, false)
	require.NoError(t, err)
	prepared.Close()
	prepared.Close()
	require.Equal(t, 1, native.releases)
	require.Error(t, prepared.Load(context.Background()))
	assertPreparedSegmentUnpinned(t, segment)
}

func TestPreparedPhysicalAdmissionCancellationRollsBack(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	prepared := LoadResources{state: &loadState{loader: loader, info: info, usage: &ResourceUsage{MemorySize: 100}}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	admission, _, err := prepared.TryReserve(ctx)
	require.Nil(t, admission)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, loader.pacer.ledger.active)

	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	defer mockey.Mock((*diskUsageFetcher).GetDiskUsage).To(func(*diskUsageFetcher) (int64, error) { cancel(); return 0, nil }).Build().UnPatch()
	admission, _, err = prepared.TryReserve(ctx)
	require.Nil(t, admission)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, loader.pacer.ledger.active)
	require.Zero(t, loader.pacer.ledger.reserved())
}

func TestPreparedPhysicalLoadExecuteOrderAndSingleUse(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newPhysicalTestSegment(&schemapb.CollectionSchema{}, info)
	segment.segmentType = SegmentTypeSealed
	segment.ptrLock = state.NewLoadStateLock(state.LoadStateOnlyMeta)
	defer mockey.Mock(recordLoadedSegmentSize).Return().Build().UnPatch()
	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(&segcore.SegmentLoadPlan{}, nil).Build().UnPatch()
	defer mockey.Mock(loadresource.EstimateAncillaryLoadingResource).Return(loadresource.SegmentResourceUsage{}).Build().UnPatch()
	var order []string
	defer mockey.Mock((*segmentLoader).loadSealedSegmentWithExecutor).To(func(*segmentLoader, context.Context, *querypb.SegmentLoadInfo, *LocalSegment, *segcore.SegmentLoadPlan, loadTaskExecutor) error {
		order = append(order, "load")
		return nil
	}).Build().UnPatch()
	defer mockey.Mock((*LocalSegment).ValidateQueryViewFields).To(func(*LocalSegment, *Collection) error {
		order = append(order, "validate")
		return nil
	}).Build().UnPatch()
	defer mockey.Mock((*segmentLoader).loadDeltalogsWithApply).To(func(*segmentLoader, context.Context, Segment, *querypb.SegmentLoadInfo, uint64, func(context.Context, *storage.DeltaData) error) error {
		order = append(order, "delta")
		return nil
	}).Build().UnPatch()
	prepared, err := PreparePhysicalLoad(context.Background(), loader, segment, info)
	require.NoError(t, err)
	native := &preparedReadTestCore{}
	defer mockey.Mock(segcore.PinSealedReadState).Return(native, nil).Build().UnPatch()
	copied := prepared
	_, err = copied.TakeReadState(t.Context())
	require.Error(t, err)
	require.NoError(t, prepared.Load(t.Context()))
	require.Error(t, copied.Load(t.Context()))
	require.Equal(t, []string{"load", "validate", "delta"}, order)
	// Finalization detaches the collection before the initial read is pinned.
	segment.collection = nil
	read, err := prepared.TakeReadState(t.Context())
	require.NoError(t, err)
	require.NotNil(t, read)
	_, err = copied.TakeReadState(t.Context())
	require.Error(t, err)
	copied.Close()
	prepared.Close()
	require.Zero(t, native.releases)
	read.ReleaseReadState()
	require.Equal(t, 1, native.releases)
	assertPreparedSegmentUnpinned(t, segment)
}

func TestPreparedInitialL0AdmitsPKWithRead(t *testing.T) {
	defer mockey.Mock(newBasePKMode).Return(eagerPK).Build().UnPatch()
	defer mockey.Mock(eagerBloomPeak).Return(uint64(50), nil).Build().UnPatch()
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L0, SegmentID: 1, Statslogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 25}}}}}
	seg := newPhysicalTestSegment(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64}}}, info)
	seg.segmentType = SegmentTypeSealed
	native := &preparedReadTestCore{}
	defer mockey.Mock(segcore.PinSealedReadState).Return(native, nil).Build().UnPatch()
	defer mockey.Mock(segcore.PrepareReadStateLoadPlan).Return(&segcore.SegmentLoadPlan{}, nil).Build().UnPatch()
	p, err := PreparePhysicalRead(t.Context(), loader, seg, nil, info, seg.collection, true)
	require.NoError(t, err)
	admission, _, err := p.TryReserve(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 50, loader.pacer.ledger.reserved().MemorySize)
	p.Close()
	admission.Release()
	require.Equal(t, 1, native.releases)
	require.Zero(t, loader.pacer.ledger)
}

func TestPreparedPhysicalAdmissionCapacityRetryPreservesPlan(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	prepared := LoadResources{state: &loadState{loader: loader, usage: &ResourceUsage{MemorySize: 1}, info: &querypb.SegmentLoadInfo{SegmentID: 1}}}
	capacityErr := merr.WrapErrSegmentRequestResourceFailed("memory")
	defer mockey.Mock((*segmentLoader).admitUsage).Return(nil, true, capacityErr).Build().UnPatch()
	for i := 0; i < 2; i++ {
		admission, retry, err := prepared.TryReserve(context.Background())
		require.Nil(t, admission)
		require.True(t, retry)
		require.ErrorIs(t, err, capacityErr)
		require.Equal(t, loadPrepared, prepared.state.phase)
	}
}

func TestPreparedInflightSummarySeparatesReadAndInitial(t *testing.T) {
	info := &querypb.SegmentLoadInfo{
		Statslogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 100}}}},
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 20, LogSize: 10}}}},
	}
	plan := &segcore.SegmentLoadPlan{NativeLoading: loadresource.SegmentResourceUsage{InflightBytes: 50, MemoryBytes: 1000}}
	for _, tc := range []struct {
		mode                    pkLoadMode
		watermark, weight, peak uint64
	}{
		{skipPK, 0, 170, 1140}, {reusePK, 0, 70, 1040}, {reusePK, 100, 70, 1040}, {reusePK, 101, 50, 1000},
	} {
		info.Deltalogs[0].Binlogs[0].TimestampTo = 100
		usage, err := estimatePhysicalLoad(t.Context(), &schemapb.CollectionSchema{}, info, plan, tc.mode, tc.watermark)
		require.NoError(t, err)
		require.Equal(t, tc.weight, usage.InflightBytes)
		require.Equal(t, tc.peak, usage.MemorySize)
	}
}

func TestPreparedPhysicalLoadPanicReleasesOwnership(t *testing.T) {
	for _, stage := range []string{"plan", "estimate"} {
		t.Run(stage, func(t *testing.T) {
			info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
			segment := newPhysicalTestSegment(&schemapb.CollectionSchema{}, info)
			segment.segmentType = SegmentTypeSealed
			segment.ptrLock = state.NewLoadStateLock(state.LoadStateOnlyMeta)
			defer mockey.Mock(recordLoadedSegmentSize).Return().Build().UnPatch()
			plan := &segcore.SegmentLoadPlan{}
			closed := 0
			defer mockey.Mock((*segcore.SegmentLoadPlan).Close).To(func(*segcore.SegmentLoadPlan) { closed++ }).Build().UnPatch()
			defer mockey.Mock(segcore.PrepareSegmentLoadPlan).To(func(context.Context, segcore.CSegment) (*segcore.SegmentLoadPlan, error) {
				if stage == "plan" {
					panic("plan panic")
				}
				return plan, nil
			}).Build().UnPatch()
			defer mockey.Mock(estimatePhysicalLoad).To(func(context.Context, *schemapb.CollectionSchema, *querypb.SegmentLoadInfo, *segcore.SegmentLoadPlan, pkLoadMode, uint64) (*ResourceUsage, error) {
				panic("estimate panic")
			}).Build().UnPatch()
			require.PanicsWithValue(t, stage+" panic", func() { _, _ = PreparePhysicalLoad(context.Background(), &segmentLoader{}, segment, info) })
			if stage == "estimate" {
				require.Equal(t, 1, closed)
			} else {
				require.Zero(t, closed)
			}
			assertPreparedSegmentUnpinned(t, segment)
		})
	}
}

func TestPreparedPhysicalReadPanicReleasesOwnership(t *testing.T) {
	for _, stage := range []string{"fork", "plan", "estimate"} {
		t.Run(stage, func(t *testing.T) {
			info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
			segment := newPhysicalTestSegment(&schemapb.CollectionSchema{}, info)
			segment.segmentType = SegmentTypeSealed
			native := &preparedReadTestCore{}
			plan := &segcore.SegmentLoadPlan{}
			closed := 0
			defer mockey.Mock((*segcore.SegmentLoadPlan).Close).To(func(*segcore.SegmentLoadPlan) { closed++ }).Build().UnPatch()
			defer mockey.Mock(segcore.PinSealedReadState).To(func(segcore.CSegment) (segcore.CSegment, error) {
				if stage == "fork" {
					panic("fork panic")
				}
				return native, nil
			}).Build().UnPatch()
			defer mockey.Mock(segcore.PrepareReadStateLoadPlan).To(func(context.Context, segcore.CSegment, *segcore.ReopenRequest) (*segcore.SegmentLoadPlan, error) {
				if stage == "plan" {
					panic("plan panic")
				}
				return plan, nil
			}).Build().UnPatch()
			defer mockey.Mock(estimatePhysicalLoad).To(func(context.Context, *schemapb.CollectionSchema, *querypb.SegmentLoadInfo, *segcore.SegmentLoadPlan, pkLoadMode, uint64) (*ResourceUsage, error) {
				panic("estimate panic")
			}).Build().UnPatch()
			require.PanicsWithValue(t, stage+" panic", func() {
				_, _ = PreparePhysicalRead(context.Background(), &segmentLoader{}, segment, nil, info, segment.collection, false)
			})
			if stage == "fork" {
				require.Zero(t, native.releases)
			} else {
				require.Equal(t, 1, native.releases)
			}
			if stage == "estimate" {
				require.Equal(t, 1, closed)
			} else {
				require.Zero(t, closed)
			}
			assertPreparedSegmentUnpinned(t, segment)
		})
	}
}

func TestPreparedInflightOnlyAdmission(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	setInflightRatio(t, "0.1")
	first, err := admitInflight(t.Context(), loader, 60)
	require.NoError(t, err)
	defer first.admission.Release()
	schema := &schemapb.CollectionSchema{}
	info := &querypb.SegmentLoadInfo{SegmentID: 2}
	plan := &segcore.SegmentLoadPlan{}
	usage, err := estimatePhysicalLoad(t.Context(), schema, info, plan, reusePK, 0)
	require.NoError(t, err)
	require.Nil(t, usage)
	// Tiered eviction can filter the entire RSS estimate while the build
	// still consumes scheduling capacity.
	plan.NativeLoading = loadresource.PreparedNativeLoadingResource(LoadResource{}, LoadResource{}, 0, 41, LoadResource{}, 0, loadresource.SegmentLoadingEstimateOptions{TieredEvictionEnabled: true})
	usage, err = estimatePhysicalLoad(t.Context(), schema, info, plan, reusePK, 0)
	require.NoError(t, err)
	require.NotNil(t, usage)
	require.Zero(t, usage.MemorySize)
	p := LoadResources{state: &loadState{loader: loader, info: info, usage: usage}}
	admission, retry, err := p.TryReserve(t.Context())
	require.Error(t, err)
	require.True(t, retry)
	require.Nil(t, admission)
	require.EqualValues(t, 60, loader.pacer.inflight.bytes)
}
