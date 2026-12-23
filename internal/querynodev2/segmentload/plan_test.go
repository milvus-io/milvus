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

package segmentload

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func newPhysicalTestSegment(t *testing.T, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo) *segments.LocalSegment {
	t.Helper()
	paramtable.Init()
	info.InsertChannel = "by-dev-rootcoord-dml_0_1v0"
	collection := segments.NewCollectionWithoutSegcoreForTest(info.GetCollectionID(), schema)
	defer mockey.Mock((*segments.Collection).CreateCSegment).Return(&preparedReadTestCore{}, nil).Build().UnPatch()
	segment, err := segments.NewSegment(t.Context(), collection, segments.NewSegmentManager(), segments.SegmentTypeSealed, 0, info)
	require.NoError(t, err)
	t.Cleanup(func() { assertPreparedSegmentUnpinned(t, segment) })
	return segment
}

func newLoadedTestSegment(t *testing.T, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo) *segments.LocalSegment {
	t.Helper()
	segment := newPhysicalTestSegment(t, schema, info)
	guard, err := segment.StartLoadData()
	require.NoError(t, err)
	guard.Done(nil)
	return segment
}

func TestPreparedPhysicalLoadAdmissionOwnsSummary(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newPhysicalTestSegment(t, &schemapb.CollectionSchema{}, info)

	plan := &segcore.SegmentLoadPlan{}
	plan.NativeLoading = loadresource.SegmentResourceUsage{MemoryBytes: 100, DiskBytes: 10}
	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(plan, nil).Build().UnPatch()
	extras := mockey.Mock(loadresource.EstimateAncillaryLoadingResource).Return(loadresource.SegmentResourceUsage{MemoryBytes: 25}).Build()
	defer extras.UnPatch()
	prepared, err := loader.PrepareBase(context.Background(), segment, info)
	require.NoError(t, err)
	require.Same(t, info, prepared.info)
	require.Zero(t, loader.pacer.ledger.reserved(), "preparation must not reserve resources")
	plan.NativeLoading.MemoryBytes = 999
	admission, _, err := prepared.Admit(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, extras.Times())
	require.Equal(t, LoadResource{MemorySize: 125, DiskSize: 10}, loader.pacer.ledger.reserved())
	copied := prepared
	prepared.Close()
	copied.Close()
	_, retry, err := copied.Admit(t.Context())
	require.Error(t, err)
	require.False(t, retry)
	require.EqualValues(t, 125, loader.pacer.ledger.reserved().MemorySize, "caller owns admission independently of the plan")
	admission.Release()
	require.Zero(t, loader.pacer.ledger.reserved())
}

func TestPreparedPhysicalLoadPrepareFailureUnpins(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newPhysicalTestSegment(t, &schemapb.CollectionSchema{}, info)

	injected := merr.WrapErrServiceUnavailableMsg("prepare failed")
	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(nil, injected).Build().UnPatch()
	prepared, err := loader.PrepareBase(context.Background(), segment, info)
	require.Zero(t, prepared)
	require.ErrorIs(t, err, injected)
}

type preparedReadTestCore struct {
	segcore.CSegment
	releases  int
	onRelease func()
}

func (*preparedReadTestCore) RawPointer() segcore.CSegmentInterface { return nil }
func (s *preparedReadTestCore) Release() {
	s.releases++
	if s.onRelease != nil {
		s.onRelease()
	}
}

func TestPreparedPhysicalReadTransferAndFailureCleanup(t *testing.T) {
	for _, scenario := range []string{"success", "execution_failure", "discard_after_load"} {
		t.Run(scenario, func(t *testing.T) {
			fail := scenario == "execution_failure"
			loader := newResourceTestLoader(t, false)
			info := &querypb.SegmentLoadInfo{
				CollectionID: 1, SegmentID: 2, Level: datapb.SegmentLevel_L1,
				Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 3}}}},
			}
			segment := newLoadedTestSegment(t, &schemapb.CollectionSchema{}, info)
			native := &preparedReadTestCore{}
			plan := &segcore.SegmentLoadPlan{}
			defer mockey.Mock(segcore.PinSealedReadState).Return(native, nil).Build().UnPatch()
			defer mockey.Mock(segcore.PrepareReadStateLoadPlan).Return(plan, nil).Build().UnPatch()
			defer mockey.Mock(loadresource.EstimateAncillaryLoadingResource).Return(loadresource.SegmentResourceUsage{}).Build().UnPatch()
			var order []string
			defer mockey.Mock((*Loader).loadDeltalogs).To(func(*Loader, context.Context, *segments.LocalSegment, *querypb.SegmentLoadInfo, uint64) error {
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
			prepared, err := loader.PrepareRead(context.Background(), segment, nil, info, segment.GetCollection())
			require.NoError(t, err)
			copied := prepared
			_, err = prepared.TakeReadState(t.Context())
			require.Error(t, err)
			err = prepared.Execute(t.Context())
			require.Equal(t, []string{"execute"}, order)
			var read segments.ReadState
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
			require.Error(t, prepared.Execute(t.Context()), "native plans must not execute twice, even after failure")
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
		})
	}
}

func TestNilPlan(t *testing.T) {
	var resources *Plan
	resources.Close()
	_, retry, err := resources.Admit(t.Context())
	require.Error(t, err)
	require.False(t, retry)
	require.Error(t, resources.Execute(t.Context()))
	_, err = resources.TakeReadState(t.Context())
	require.Error(t, err)
}

func TestPreparedPhysicalLoadRejectsUnsupportedLoader(t *testing.T) {
	_, err := (*Loader)(nil).PrepareBase(context.Background(), nil, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	_, err = (*Loader)(nil).PrepareRead(context.Background(), nil, nil, nil, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func assertPreparedSegmentUnpinned(t *testing.T, segment *segments.LocalSegment) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		segment.Release(context.Background())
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
	segment := newLoadedTestSegment(t, &schemapb.CollectionSchema{}, info)
	native := &preparedReadTestCore{}
	injected := merr.WrapErrServiceUnavailableMsg("prepare failed")
	defer mockey.Mock(segcore.PinSealedReadState).Return(native, nil).Build().UnPatch()
	defer mockey.Mock(segcore.PrepareReadStateLoadPlan).Return(nil, injected).Build().UnPatch()
	prepared, err := loader.PrepareRead(context.Background(), segment, nil, info, segment.GetCollection())
	require.Zero(t, prepared)
	require.ErrorIs(t, err, injected)
	require.Equal(t, 1, native.releases)
}

func TestPreparedPhysicalReadCloseWithoutExecution(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newLoadedTestSegment(t, &schemapb.CollectionSchema{}, info)
	native := &preparedReadTestCore{}
	defer mockey.Mock(segcore.PinSealedReadState).Return(native, nil).Build().UnPatch()
	defer mockey.Mock(segcore.PrepareReadStateLoadPlan).Return(&segcore.SegmentLoadPlan{}, nil).Build().UnPatch()
	defer mockey.Mock(loadresource.EstimateAncillaryLoadingResource).Return(loadresource.SegmentResourceUsage{}).Build().UnPatch()
	prepared, err := loader.PrepareRead(context.Background(), segment, nil, info, segment.GetCollection())
	require.NoError(t, err)
	prepared.Close()
	prepared.Close()
	require.Equal(t, 1, native.releases)
	require.Error(t, prepared.Execute(context.Background()))
}

func TestPreparedPhysicalAdmissionCancellationRollsBack(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	prepared := &Plan{native: newTestNativeLoad(t), loader: loader, info: info, usage: &loadEstimate{MemorySize: 100}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	admission, _, err := prepared.Admit(ctx)
	require.Nil(t, admission)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, loader.pacer.inflight.count)

	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	defer mockey.Mock((*diskUsageFetcher).GetDiskUsage).To(func(*diskUsageFetcher) (int64, error) { cancel(); return 0, nil }).Build().UnPatch()
	admission, _, err = prepared.Admit(ctx)
	require.Nil(t, admission)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, loader.pacer.inflight.count)
	require.Zero(t, loader.pacer.ledger.reserved())
}

func TestCanceledExecutionConsumesPreparedPlan(t *testing.T) {
	p := &Plan{loader: &Loader{}, native: newTestNativeLoad(t)}
	defer p.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, p.Execute(ctx), context.Canceled)
	require.False(t, p.native.Prepared())
	require.Error(t, p.Execute(t.Context()))
	_, _, err := p.Admit(t.Context())
	require.Error(t, err)
}

func TestPreparedPhysicalLoadExecuteOrderAndSingleUse(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{
		CollectionID: 1, SegmentID: 2, Level: datapb.SegmentLevel_L1,
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 3}}}},
	}
	segment := newPhysicalTestSegment(t, &schemapb.CollectionSchema{}, info)

	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(&segcore.SegmentLoadPlan{}, nil).Build().UnPatch()
	defer mockey.Mock(loadresource.EstimateAncillaryLoadingResource).Return(loadresource.SegmentResourceUsage{}).Build().UnPatch()
	var order []string
	defer mockey.Mock((*segcore.SegmentLoadPlan).Execute).To(func(*segcore.SegmentLoadPlan, context.Context) error {
		order = append(order, "load")
		return nil
	}).Build().UnPatch()
	defer mockey.Mock((*segments.LocalSegment).ValidateQueryViewFields).To(func(*segments.LocalSegment, *segments.Collection) error {
		order = append(order, "validate")
		return nil
	}).Build().UnPatch()
	defer mockey.Mock((*Loader).loadDeltalogs).To(func(*Loader, context.Context, *segments.LocalSegment, *querypb.SegmentLoadInfo, uint64) error {
		order = append(order, "delta")
		return nil
	}).Build().UnPatch()
	prepared, err := loader.PrepareBase(context.Background(), segment, info)
	require.NoError(t, err)
	native := &preparedReadTestCore{}
	defer mockey.Mock(segcore.PinSealedReadState).Return(native, nil).Build().UnPatch()
	copied := prepared
	_, err = copied.TakeReadState(t.Context())
	require.Error(t, err)
	require.NoError(t, prepared.Execute(t.Context()))
	require.Error(t, copied.Execute(t.Context()))
	require.Equal(t, []string{"load", "validate", "delta"}, order)
	// Finalization detaches the collection before the initial read is pinned.
	require.NoError(t, segment.FinalizeLoad(t.Context()))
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
}

func TestPreparedInitialL0AdmitsPKWithRead(t *testing.T) {
	defer mockey.Mock(newBasePKMode).Return(eagerPK).Build().UnPatch()
	defer mockey.Mock(eagerBloomPeak).Return(uint64(50), nil).Build().UnPatch()
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L0, SegmentID: 1, Statslogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 25}}}}}
	seg := newLoadedTestSegment(t, &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64}}}, info)
	native := &preparedReadTestCore{}
	defer mockey.Mock(segcore.PinSealedReadState).Return(native, nil).Build().UnPatch()
	defer mockey.Mock(segcore.PrepareReadStateLoadPlan).Return(&segcore.SegmentLoadPlan{}, nil).Build().UnPatch()
	p, err := loader.PrepareBase(t.Context(), seg, info)
	require.NoError(t, err)
	admission, _, err := p.Admit(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 50, loader.pacer.ledger.reserved().MemorySize)
	p.Close()
	admission.Release()
	require.Equal(t, 1, native.releases)
	require.Zero(t, loader.pacer.ledger)
}

func TestPreparedPhysicalAdmissionReplansAfterExecutorGrowth(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	prepared := &Plan{native: newTestNativeLoad(t), loader: loader, usage: &loadEstimate{MemorySize: 1}}
	defer mockey.Mock(segcore.SegmentLoadEstimate.ScratchEstimateStale).Return(true).Build().UnPatch()
	first := initcore.BeginLoadScratchUpdate()
	second := initcore.BeginLoadScratchUpdate()
	first()
	admission, retry, err := prepared.Admit(t.Context())
	second()
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.True(t, retry, "back off while another config update is draining workers")
	require.Nil(t, admission)
	admission, retry, err = prepared.Admit(t.Context())
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	var stale *scheduler.StaleEstimateError
	require.ErrorAs(t, err, &stale)
	require.Equal(t, merr.SystemError, merr.GetErrorType(err))
	require.False(t, retry, "the manager must prepare a new plan")
	require.Nil(t, admission)
	require.Zero(t, loader.pacer.ledger)
	require.Zero(t, loader.pacer.inflight.bytes)
}

func TestSharedLimitChangeRetriesSamePlan(t *testing.T) {
	for name, old := range map[string]uint64{"rollback": 20, "discard refusal": 1000} {
		t.Run(name, func(t *testing.T) {
			loader := newResourceTestLoader(t, false)
			p := &Plan{native: newTestNativeLoad(t), loader: loader, usage: profileUsage(10, 1000)}
			p.usage.InflightBytes = 10
			samples := 0
			defer mockey.Mock(loadresource.GetSharedLoadOverheadLimit).To(func() (LoadResource, error) {
				samples++
				if samples == 1 {
					initcore.BeginLoadScratchUpdate()()
					return LoadResource{MemorySize: old}, nil
				}
				return LoadResource{MemorySize: 80}, nil
			}).Build().UnPatch()

			endUpdate := initcore.BeginLoadScratchUpdate()
			admission, retry, err := p.Admit(t.Context())
			endUpdate()
			require.Nil(t, admission)
			require.True(t, retry)
			require.ErrorIs(t, err, merr.ErrServiceNotReady)
			require.Zero(t, samples)

			admission, retry, err = p.Admit(t.Context())
			require.Nil(t, admission)
			require.True(t, retry)
			require.ErrorIs(t, err, merr.ErrServiceNotReady)
			require.Zero(t, loader.pacer.ledger)
			require.Zero(t, loader.pacer.inflight)

			admission, _, err = p.Admit(t.Context())
			require.NoError(t, err)
			require.EqualValues(t, 90, loader.pacer.ledger.reserved().MemorySize)
			admission.Release()
		})
	}
}

func TestPreparedPhysicalAdmissionReleasesStaleReservation(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	prepared := &Plan{native: newTestNativeLoad(t), loader: loader, usage: &loadEstimate{MemorySize: 1, InflightBytes: 1}}
	defer mockey.Mock(segcore.SegmentLoadEstimate.ScratchEstimateStale).To(func(segcore.SegmentLoadEstimate) bool {
		return loader.pacer.ledger.reserved().MemorySize != 0
	}).Build().UnPatch()
	admission, retry, err := prepared.Admit(t.Context())
	var stale *scheduler.StaleEstimateError
	require.ErrorAs(t, err, &stale)
	var rollback *admissionRollback
	require.ErrorAs(t, err, &rollback)
	require.True(t, rollback.InflightAfterRollback().CheckBytes)
	require.Zero(t, rollback.InflightAfterRollback().UsedBytes)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.False(t, retry)
	require.Nil(t, admission)
	require.Zero(t, loader.pacer.ledger)
	require.Zero(t, loader.pacer.inflight)
}

func TestScratchChangeDuringRefusal(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		stale bool
	}{
		{"standalone", merr.WrapErrSegmentRequestResourceFailed("Memory"), true},
		{"memory", merr.ErrServiceMemoryLimitExceeded, true},
		{"disk", merr.ErrServiceDiskLimitExceeded, true},
		{"canceled", context.Canceled, false},
		{"sampling failure", merr.ErrServiceInternal, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &Plan{native: newTestNativeLoad(t), loader: newResourceTestLoader(t, false), usage: &loadEstimate{MemorySize: 1}}
			hint := scheduler.InflightHint{CheckBytes: true, UsedBytes: 7}
			checks := 0
			defer mockey.Mock(segcore.SegmentLoadEstimate.ScratchEstimateStale).To(func(segcore.SegmentLoadEstimate) bool {
				checks++
				return checks > 1
			}).Build().UnPatch()
			defer mockey.Mock((*Loader).admitUsage).Return(nil, false, withRollback(tc.cause, hint)).Build().UnPatch()
			admission, retry, err := p.Admit(t.Context())
			require.Nil(t, admission)
			require.False(t, retry)
			var rollback *admissionRollback
			require.ErrorAs(t, err, &rollback)
			require.Equal(t, hint, rollback.InflightAfterRollback())
			if tc.stale {
				var stale *scheduler.StaleEstimateError
				require.ErrorAs(t, err, &stale)
			} else {
				require.ErrorIs(t, err, tc.cause)
			}
		})
	}
}

func TestPreparedPhysicalAdmissionCapacityRetryPreservesPlan(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	prepared := &Plan{native: newTestNativeLoad(t), loader: loader, usage: &loadEstimate{MemorySize: 1}, info: &querypb.SegmentLoadInfo{SegmentID: 1}}
	capacityErr := merr.WrapErrSegmentRequestResourceFailed("memory")
	defer mockey.Mock((*Loader).admitUsage).Return(nil, true, capacityErr).Build().UnPatch()
	for i := 0; i < 2; i++ {
		admission, retry, err := prepared.Admit(context.Background())
		require.Nil(t, admission)
		require.True(t, retry)
		require.ErrorIs(t, err, capacityErr)
		require.True(t, prepared.native.Prepared())
	}
}

func TestPreparedInflightSummarySeparatesReadAndInitial(t *testing.T) {
	info := &querypb.SegmentLoadInfo{
		Statslogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 100}}}},
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 20, LogSize: 10}}}},
	}
	plan := segcore.SegmentLoadEstimate{NativeLoading: loadresource.SegmentResourceUsage{InflightBytes: 50, MemoryBytes: 1000}}
	for _, tc := range []struct {
		mode         pkLoadMode
		weight, peak uint64
	}{
		{skipPK, 70, 1140}, {reusePK, 50, 1000},
	} {
		info.Deltalogs[0].Binlogs[0].TimestampTo = 100
		usage, err := estimatePhysicalLoad(t.Context(), &schemapb.CollectionSchema{}, info, plan, tc.mode)
		require.NoError(t, err)
		require.Equal(t, tc.weight, usage.InflightBytes)
		require.Equal(t, tc.peak, usage.MemorySize)
	}
}

func TestPreparedPhysicalLoadPanicReleasesOwnership(t *testing.T) {
	for _, stage := range []string{"plan", "estimate"} {
		t.Run(stage, func(t *testing.T) {
			info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
			segment := newPhysicalTestSegment(t, &schemapb.CollectionSchema{}, info)

			plan := &segcore.SegmentLoadPlan{}
			closed := 0
			defer mockey.Mock((*segcore.SegmentLoadPlan).Close).To(func(*segcore.SegmentLoadPlan) { closed++ }).Build().UnPatch()
			defer mockey.Mock(segcore.PrepareSegmentLoadPlan).To(func(context.Context, segcore.CSegment) (*segcore.SegmentLoadPlan, error) {
				if stage == "plan" {
					panic("plan panic")
				}
				return plan, nil
			}).Build().UnPatch()
			defer mockey.Mock(estimatePhysicalLoad).To(func(context.Context, *schemapb.CollectionSchema, *querypb.SegmentLoadInfo, segcore.SegmentLoadEstimate, pkLoadMode) (*loadEstimate, error) {
				panic("estimate panic")
			}).Build().UnPatch()
			require.PanicsWithValue(t, stage+" panic", func() { _, _ = (&Loader{}).PrepareBase(context.Background(), segment, info) })
			if stage == "estimate" {
				require.Equal(t, 1, closed)
			} else {
				require.Zero(t, closed)
			}
		})
	}
}

func TestPreparedPhysicalReadPanicReleasesOwnership(t *testing.T) {
	for _, stage := range []string{"fork", "plan", "estimate"} {
		t.Run(stage, func(t *testing.T) {
			info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
			segment := newLoadedTestSegment(t, &schemapb.CollectionSchema{}, info)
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
			defer mockey.Mock(estimatePhysicalLoad).To(func(context.Context, *schemapb.CollectionSchema, *querypb.SegmentLoadInfo, segcore.SegmentLoadEstimate, pkLoadMode) (*loadEstimate, error) {
				panic("estimate panic")
			}).Build().UnPatch()
			require.PanicsWithValue(t, stage+" panic", func() {
				_, _ = (&Loader{}).PrepareRead(context.Background(), segment, nil, info, segment.GetCollection())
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
	plan := segcore.SegmentLoadEstimate{}
	usage, err := estimatePhysicalLoad(t.Context(), schema, info, plan, reusePK)
	require.NoError(t, err)
	require.Nil(t, usage)
	// Tiered eviction can filter the entire RSS estimate while the build
	// still consumes scheduling capacity.
	plan.NativeLoading = loadresource.PreparedNativeLoadingResource(LoadResource{}, LoadResource{}, 0, 41, LoadResource{}, 0, loadresource.SegmentLoadingEstimateOptions{TieredEvictionEnabled: true})
	usage, err = estimatePhysicalLoad(t.Context(), schema, info, plan, reusePK)
	require.NoError(t, err)
	require.NotNil(t, usage)
	require.Zero(t, usage.MemorySize)
	p := &Plan{native: newTestNativeLoad(t), loader: loader, info: info, usage: usage}
	admission, retry, err := p.Admit(t.Context())
	require.Error(t, err)
	require.True(t, retry)
	require.Nil(t, admission)
	require.EqualValues(t, 60, loader.pacer.inflight.bytes)
}

func newTestNativeLoad(t *testing.T) *segments.NativeLoad {
	t.Helper()
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 2}
	segment := newPhysicalTestSegment(t, &schemapb.CollectionSchema{}, info)
	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(&segcore.SegmentLoadPlan{}, nil).Build().UnPatch()
	native, err := segment.PrepareInitialLoad(t.Context(), info)
	require.NoError(t, err)
	t.Cleanup(native.Close)
	return native
}
