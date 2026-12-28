//go:build test && dynamic

package segmentload

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPlanSkipsDisabledPKWork(t *testing.T) {
	ctx := t.Context()
	pk := mockey.Mock((*Plan).loadPKCandidate).Return(nil).Build()
	defer pk.UnPatch()
	defer mockey.Mock((*Plan).executeNative).To(func(_ *Plan, got context.Context) error {
		require.Same(t, ctx, got)
		return assert.AnError
	}).Build().UnPatch()
	for _, level := range []datapb.SegmentLevel{datapb.SegmentLevel_L0, datapb.SegmentLevel_L1} {
		plan := &Plan{native: newTestNativeLoad(t), base: &segments.LocalSegment{}, info: &querypb.SegmentLoadInfo{Level: level}, pk: skipPK}
		require.ErrorIs(t, plan.Execute(ctx), assert.AnError)
	}
	require.Zero(t, pk.Times())
}

func TestSkippedPKCannotPublishAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	plan := &Plan{native: newTestNativeLoad(t), base: &segments.LocalSegment{}, info: &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L1}, pk: skipPK}
	defer mockey.Mock((*Plan).executeNative).To(func(_ *Plan, _ context.Context) error {
		cancel(assert.AnError)
		return nil
	}).Build().UnPatch()
	require.ErrorIs(t, plan.Execute(ctx), assert.AnError)
	require.False(t, plan.native.Prepared())
}

func TestPlanJoinsPKAndPreservesFirstFailure(t *testing.T) {
	for _, mode := range []string{"success", "payload_failure", "payload_panic", "pk_failure", "pk_panic"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			plan := &Plan{native: newTestNativeLoad(t), base: &segments.LocalSegment{}, info: &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L1}, pk: eagerPK}
			failure := merr.WrapErrServiceInternalMsg("first physical failure")
			started := make(chan struct{})
			var joined atomic.Bool
			defer mockey.Mock((*Plan).loadPKCandidate).To(func(_ *Plan, ctx context.Context) error {
				defer joined.Store(true)
				close(started)
				switch mode {
				case "pk_failure":
					return failure
				case "pk_panic":
					panic("PK panic")
				case "payload_failure", "payload_panic":
					<-ctx.Done()
					return ctx.Err()
				}
				return nil
			}).Build().UnPatch()
			defer mockey.Mock((*Plan).executeNative).To(func(_ *Plan, ctx context.Context) error {
				select {
				case <-started:
				case <-ctx.Done():
					return ctx.Err()
				}
				switch mode {
				case "pk_failure", "pk_panic":
					<-ctx.Done()
					return ctx.Err()
				case "payload_panic":
					panic("payload panic")
				case "payload_failure":
					return failure
				}
				return nil
			}).Build().UnPatch()
			err := plan.Execute(ctx)
			require.NoError(t, ctx.Err())
			require.True(t, joined.Load())
			switch mode {
			case "success":
				require.NoError(t, err)
			case "pk_failure", "payload_failure":
				require.ErrorIs(t, err, failure)
			default:
				require.ErrorIs(t, err, merr.ErrServiceInternal)
				require.ErrorContains(t, err, "panic")
			}
		})
	}
}

func TestPlanL0LoadsPKBeforeRead(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{true: "pk_failure", false: "success"}[fail], func(t *testing.T) {
			plan := &Plan{native: newTestNativeLoad(t), base: &segments.LocalSegment{}, info: &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L0}, pk: eagerPK}
			var order []string
			defer mockey.Mock((*Plan).loadPKCandidate).To(func(*Plan, context.Context) error {
				order = append(order, "pk")
				if fail {
					return assert.AnError
				}
				return nil
			}).Build().UnPatch()
			defer mockey.Mock((*Plan).executeNative).To(func(*Plan, context.Context) error {
				order = append(order, "read")
				return nil
			}).Build().UnPatch()
			err := plan.Execute(t.Context())
			if fail {
				require.ErrorIs(t, err, assert.AnError)
				require.Error(t, plan.Execute(t.Context()))
				require.Equal(t, []string{"pk"}, order)
			} else {
				require.NoError(t, err)
				require.Equal(t, []string{"pk", "read"}, order)
			}
		})
	}
}

func TestPlanPKReadPanicDiscardsSuccessfulNativeLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	loader := newResourceTestLoader(t, false)
	lazy := &paramtable.Get().QueryNodeCfg.TieredLazyBloomFilterEnabled
	original := lazy.SwapTempValue("false")
	defer lazy.SwapTempValue(original)
	info := &querypb.SegmentLoadInfo{
		CollectionID: 1, SegmentID: 2, Level: datapb.SegmentLevel_L1,
		Statslogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogPath: "stats/100", MemorySize: 10}}}},
	}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
	}}
	local := newPhysicalTestSegment(t, schema, info)
	defer mockey.Mock(segcore.PrepareSegmentLoadPlan).Return(&segcore.SegmentLoadPlan{}, nil).Build().UnPatch()
	defer mockey.Mock((*segcore.SegmentLoadPlan).Execute).Return(nil).Build().UnPatch()
	plan, err := loader.PrepareBase(ctx, local, info)
	require.NoError(t, err)
	defer plan.Close()
	require.Equal(t, eagerPK, plan.pk)
	lazy.SwapTempValue("true") // Execution must keep the admitted strategy.

	nativeDone := make(chan struct{})
	defer mockey.Mock((*Loader).loadDeltalogs).To(func(*Loader, context.Context, *segments.LocalSegment, *querypb.SegmentLoadInfo, uint64) error {
		close(nativeDone)
		return nil
	}).Build().UnPatch()
	defer mockey.Mock((*storage.LocalChunkManager).MultiRead).To(func(_ *storage.LocalChunkManager, ctx context.Context, _ []string) ([][]byte, error) {
		select {
		case <-nativeDone:
			panic("read PK stats")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}).Build().UnPatch()
	pin := mockey.Mock(segcore.PinSealedReadState).Return(&preparedReadTestCore{}, nil).Build()
	defer pin.UnPatch()
	require.ErrorContains(t, plan.Execute(ctx), "read PK stats")
	read, err := plan.TakeReadState(ctx)
	require.Error(t, err)
	require.Nil(t, read)
	require.Zero(t, pin.Times())
	require.Error(t, plan.Execute(ctx))
}
