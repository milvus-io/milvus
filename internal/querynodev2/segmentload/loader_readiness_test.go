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

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestLoaderPrepareReadStateAdmissionAndCleanup(t *testing.T) {
	for _, tc := range []struct {
		name    string
		initial bool
		outcome string
	}{
		{"reopen", false, "success"},
		{"reopen_zero", false, "zero"},
		{"reopen_execute_error", false, "execute_error"},
		{"initial", true, "success"},
		{"initial_zero", true, "zero"},
		{"initial_rejected", true, "rejected"},
		{"initial_pk_error", true, "pk_error"},
		{"initial_delta_error", true, "delta_error"},
		{"initial_execute_error", true, "execute_error"},
		{"initial_canceled", true, "canceled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outcome := tc.outcome
			loader := newResourceTestLoader(t, false)
			collection := segments.NewCollectionWithoutSegcoreForTest(1, &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			}})
			collection = collection.WithLoadScope(nil, []int64{100}, []int64{100})
			native := &preparedReadTestCore{}
			local := newLoadedTestSegment(t, collection.Schema(), &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10})
			defer mockey.Mock((*segments.LocalSegment).LastDeltaTimestamp).Return(uint64(20)).Build().UnPatch()
			plan := &segcore.SegmentLoadPlan{}
			plan.NativeLoading = loadresource.SegmentResourceUsage{MemoryBytes: 10}
			want := uint64(10)
			var wantPK, wantDelta int
			if outcome == "zero" {
				plan.NativeLoading.MemoryBytes = 0
				want = 0
			}
			if outcome == "rejected" {
				plan.NativeLoading.MemoryBytes = 1000
			}
			if tc.initial {
				want += 2*7 + 2*3 // PK stats and historical deletes.
				if outcome != "rejected" {
					wantPK = 1
					if outcome != "pk_error" {
						wantDelta = 1
					}
				}
				defer mockey.Mock(newBasePKMode).Return(eagerPK).Build().UnPatch()
				defer mockey.Mock(eagerBloomPeak).Return(uint64(14), nil).Build().UnPatch()
			}
			pk := mockey.Mock((*Plan).loadPKCandidate).To(func(p *Plan, _ context.Context) error {
				require.Equal(t, eagerPK, p.pk)
				require.Equal(t, want, loader.pacer.ledger.reserved().MemorySize)
				if outcome == "pk_error" {
					return context.Canceled
				}
				return nil
			}).Build()
			defer pk.UnPatch()
			defer mockey.Mock(segcore.PinSealedReadState).Return(segcore.CSegment(native), nil).Build().UnPatch()
			defer mockey.Mock(segcore.PrepareReadStateLoadPlan).To(func(_ context.Context, source segcore.CSegment, req *segcore.ReopenRequest) (*segcore.SegmentLoadPlan, error) {
				require.Same(t, native, source)
				if !tc.initial {
					require.Equal(t, []int64{100}, req.LoadFields)
					require.Equal(t, []int64{100}, req.FieldHints)
				}
				return plan, nil
			}).Build().UnPatch()
			delta := mockey.Mock((*Loader).loadDeltalogs).To(func(_ *Loader, _ context.Context, s *segments.LocalSegment, info *querypb.SegmentLoadInfo, watermark uint64) error {
				require.Equal(t, 1, pk.Times())
				require.EqualValues(t, 20, watermark)
				require.Same(t, local, s)
				require.Equal(t, want, loader.pacer.ledger.reserved().MemorySize)
				if outcome == "delta_error" {
					return context.Canceled
				}
				return nil
			}).Build()
			defer delta.UnPatch()
			executed := false
			defer mockey.Mock((*segcore.SegmentLoadPlan).Execute).To(func(actual *segcore.SegmentLoadPlan, _ context.Context) error {
				executed = true
				require.Same(t, plan, actual)
				require.Equal(t, wantDelta, delta.Times())
				require.Equal(t, want, loader.pacer.ledger.reserved().MemorySize)
				switch outcome {
				case "execute_error":
					return merr.WrapErrServiceNotReadyMsg("test execution")
				case "canceled":
					return context.Canceled
				default:
					return nil
				}
			}).Build().UnPatch()
			released := false
			native.onRelease = func() {
				released = true
				if outcome != "success" && outcome != "zero" && outcome != "rejected" {
					require.Equal(t, want, loader.pacer.ledger.reserved().MemorySize, "destroy private state before releasing admission")
				}
			}
			prepareParams := mockey.Mock(indexparams.AppendPrepareLoadParams).Return(nil).Build()
			defer prepareParams.UnPatch()
			info, err := segments.PrepareSegmentLoadInfo(&querypb.SegmentLoadInfo{SegmentID: 10, IndexInfos: []*querypb.FieldIndexInfo{{FieldID: 100}}}, collection.Schema())
			require.NoError(t, err)
			info.Statslogs = []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 7}}}}
			info.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{TimestampTo: 21, MemorySize: 3}}}}
			var prepared *Plan
			if tc.initial {
				info.Level = datapb.SegmentLevel_L0
				prepared, err = loader.PrepareBase(t.Context(), local, info)
			} else {
				prepared, err = loader.PrepareRead(t.Context(), local, nil, info, collection)
			}
			require.NoError(t, err)
			admission, _, err := prepared.Admit(t.Context())
			var read segments.ReadState
			if err == nil {
				if err = prepared.Execute(t.Context()); err == nil {
					read, err = prepared.TakeReadState(t.Context())
				}
			}
			prepared.Close()
			if admission != nil {
				admission.Release()
			}
			require.Equal(t, 1, prepareParams.Times())
			require.Equal(t, wantPK, pk.Times())
			require.Equal(t, wantDelta, delta.Times())
			require.Equal(t, outcome != "rejected" && outcome != "delta_error" && outcome != "pk_error", executed)
			require.Zero(t, loader.pacer.ledger.reserved().MemorySize)
			if outcome == "success" || outcome == "zero" {
				require.NoError(t, err)
				require.False(t, released)
				read.ReleaseReadState()
			} else {
				require.Error(t, err)
				require.Nil(t, read)
			}
			require.True(t, released)
		})
	}
}

func TestLoaderInitialPlanFailureRetainsAdmissionForCleanup(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10}
	local := newPhysicalTestSegment(t, &schemapb.CollectionSchema{}, info)
	plan := &segcore.SegmentLoadPlan{}
	plan.NativeLoading = loadresource.SegmentResourceUsage{MemoryBytes: 10}
	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(plan, nil).Build().UnPatch()
	defer mockey.Mock((*segcore.SegmentLoadPlan).Execute).To(func(actual *segcore.SegmentLoadPlan, _ context.Context) error {
		require.Same(t, plan, actual)
		require.EqualValues(t, 10, loader.pacer.ledger.reserved().MemorySize)
		return context.Canceled
	}).Build().UnPatch()
	cleanup := mockey.Mock((*segments.LocalSegment).ReleaseSegmentData).Return().Build()
	defer cleanup.UnPatch()
	prepared, err := loader.PrepareBase(t.Context(), local, info)
	require.NoError(t, err)
	admission, _, err := prepared.Admit(t.Context())
	require.NoError(t, err)
	err = prepared.Execute(t.Context())
	prepared.Close()
	require.Equal(t, 1, cleanup.Times())
	require.ErrorIs(t, err, context.Canceled)
	require.NotNil(t, admission)
	require.EqualValues(t, 10, loader.pacer.ledger.reserved().MemorySize)
	admission.Release()
	require.Zero(t, loader.pacer.ledger.reserved())
}

func TestLoaderInitialPlanClaimsLoadBeforePrepare(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10}
	local := newPhysicalTestSegment(t, &schemapb.CollectionSchema{}, info)
	prepare := mockey.Mock(segcore.PrepareSegmentLoadPlan).To(func(context.Context, segcore.CSegment) (*segcore.SegmentLoadPlan, error) {
		_, err := local.StartLoadData()
		require.Error(t, err)
		return nil, context.Canceled
	}).Build()
	defer prepare.UnPatch()
	_, err := loader.PrepareBase(t.Context(), local, info)
	require.ErrorIs(t, err, context.Canceled)
	guard, err := local.StartLoadData()
	require.NoError(t, err)
	require.NotNil(t, guard)
	guard.Done(nil)
	prepared, err := loader.PrepareBase(t.Context(), local, info)
	require.Error(t, err)
	require.Zero(t, prepared)
	require.Equal(t, 1, prepare.Times())
}

func TestLoaderSingleAdmission(t *testing.T) {
	loader := newResourceTestLoader(t, true)
	var reserved, released []LoadResource
	defer mockey.Mock(loadresource.TryReserve).To(func(_ context.Context, r LoadResource) (bool, error) {
		reserved = append(reserved, r)
		return true, nil
	}).Build().UnPatch()
	defer mockey.Mock(loadresource.Release).To(func(r LoadResource) {
		released = append(released, r)
	}).Build().UnPatch()
	info := &querypb.SegmentLoadInfo{
		Statslogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 7}}}},
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 3}}}},
	}
	plan := segcore.SegmentLoadEstimate{NativeLoading: loadresource.SegmentResourceUsage{MemoryBytes: 10, DiskBytes: 1}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, IsPrimaryKey: true}}}
	for _, mode := range []pkLoadMode{eagerPK, milvusTablePK, lazyPK, skipPK, externalPK, reusePK} {
		a, err := loader.admitTestPlan(t.Context(), schema, info, plan, mode)
		require.NoError(t, err)
		require.Equal(t, 1, loader.pacer.inflight.count)
		a.Release()
		require.Zero(t, loader.pacer.ledger.reserved())
	}
	zero := segcore.SegmentLoadEstimate{}
	a, err := loader.admitTestPlan(t.Context(), nil, &querypb.SegmentLoadInfo{}, zero, reusePK)
	require.NoError(t, err)
	require.Nil(t, a)
	require.Equal(t, []LoadResource{
		{MemorySize: 30, DiskSize: 1},
		{MemorySize: 30, DiskSize: 1},
		{MemorySize: 16, DiskSize: 1},
		{MemorySize: 16, DiskSize: 1},
		{MemorySize: 16, DiskSize: 1},
		{MemorySize: 10, DiskSize: 1},
	}, reserved)
	zero.DeltaDataExpansionFactor = 5
	info.Deltalogs[0].Binlogs = []*datapb.Binlog{{LogSize: 4}}
	a, err = loader.admitTestPlan(t.Context(), schema, info, zero, reusePK)
	require.NoError(t, err)
	require.Nil(t, a, "reopen shares historical deletes even when the delta has no timestamp")
	require.Zero(t, loader.pacer.ledger.reserved())
	info.Deltalogs[0].Binlogs = append(info.Deltalogs[0].Binlogs, &datapb.Binlog{MemorySize: 3, LogSize: 1})
	a, err = loader.admitTestPlan(t.Context(), schema, info, zero, skipPK)
	require.NoError(t, err)
	require.NotNil(t, a)
	require.EqualValues(t, 26, loader.pacer.ledger.reserved().MemorySize)
	a.Release()
	require.Equal(t, reserved, released)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = loader.admitTestPlan(ctx, nil, info, zero, reusePK)
	require.ErrorIs(t, err, context.Canceled)
}

func TestLoadDeltasAfterDetachingPreparingCollection(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	local := newLoadedTestSegment(t, schema, &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10})
	require.NoError(t, local.FinalizeLoad(t.Context()))
	schema.Fields[0].DataType = schemapb.DataType_VarChar
	require.Equal(t, schemapb.DataType_Int64, local.DeltaStorage().PrimaryKeyType)
	called := false
	mockey.PatchConvey("load deletes after detaching the preparing owner", t, func() {
		mockey.Mock((*segments.LocalSegment).LoadDeltaData).To(func(_ *segments.LocalSegment, _ context.Context, data *storage.DeltaData) error {
			called = true
			require.Zero(t, data.DeleteRowCount())
			return nil
		}).Build()
		require.NoError(t, (&Loader{}).loadTestDeltalogs(context.Background(), local, &querypb.SegmentLoadInfo{}))
	})
	require.True(t, called)
}
