//go:build test && dynamic

package qvresource

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func preparedQVRuntime() fakeQVCollectionRuntime {
	schema := &schemapb.CollectionSchema{Name: "prepared"}
	return fakeQVCollectionRuntime{collection: segments.NewCollectionWithoutSegcoreForTest(1, schema), schema: schema, collectionID: 1}
}

func TestPreparedQVBaseHandoff(t *testing.T) {
	for _, mode := range []string{"success", "canceled", "payload_failure", "finalize_failure", "pin_failure"} {
		failure := mode != "success"
		loadFailed := mode == "payload_failure" || mode == "canceled"
		t.Run(mode, func(t *testing.T) {
			mockey.PatchConvey("", t, func() {
				runtime := preparedQVRuntime()
				local := &segments.LocalSegment{}
				plan := &segmentload.Plan{}
				var executed, finalized atomic.Int32
				failureCause := merr.WrapErrServiceInternalMsg("first physical failure")
				mockey.Mock(segments.NewSegment).Return(local, nil).Build()
				mockey.Mock((*segmentload.Loader).PrepareBase).Return(plan, nil).Build()
				release := mockey.Mock((*segments.LocalSegment).Release).Return().Build()
				closePlan := mockey.Mock((*segmentload.Plan).Close).To(func(*segmentload.Plan) {
					assert.Zero(t, release.Times(), "close the plan before releasing its segment")
				}).Build()
				execute := mockey.Mock((*segmentload.Plan).Execute).To(func(_ *segmentload.Plan, ctx context.Context) error {
					if err := ctx.Err(); err != nil {
						return err
					}
					executed.Add(1)
					if loadFailed {
						return failureCause
					}
					return nil
				}).Build()
				var pinErr error
				if mode == "pin_failure" {
					pinErr = failureCause
				}
				initial := &preparedQVRead{}
				take := mockey.Mock((*segmentload.Plan).TakeReadState).To(func(*segmentload.Plan, context.Context) (segments.ReadState, error) {
					assert.EqualValues(t, 1, finalized.Load())
					if pinErr != nil {
						return nil, pinErr
					}
					return initial, nil
				}).Build()
				mockey.Mock((*segments.LocalSegment).FinalizeLoad).To(func(target *segments.LocalSegment, ctx context.Context) error {
					assert.NoError(t, ctx.Err())
					assert.Same(t, local, target)
					assert.EqualValues(t, 1, executed.Load())
					finalized.Add(1)
					if mode == "finalize_failure" {
						return failureCause
					}
					return nil
				}).Build()
				physical := physicalSegmentLoader{}
				var result qnview.LoadResult
				task, err := physical.PrepareLoad(context.Background(), qnview.LoadRequest{
					Collection: runtime,
					LoadInfo:   &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L1, InsertChannel: "v1", TransformStartAfterTimetick: 10},
				}, &result)
				require.NoError(t, err)
				require.Zero(t, executed.Load())
				pool := conc.NewPool[any](1)
				defer pool.Release()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if mode == "canceled" {
					cancel()
				}
				_, err = pool.Submit(func() (any, error) { return nil, task.Execute(ctx) }).Await()
				require.Equal(t, 1, execute.Times(), "the inner plan consumes canceled execution too")
				execute.UnPatch()
				if failure {
					if mode == "canceled" {
						require.ErrorIs(t, err, context.Canceled)
						require.Zero(t, executed.Load())
					} else {
						require.ErrorIs(t, err, failureCause)
					}
					require.Zero(t, result)
				} else {
					require.NoError(t, err)
					require.Same(t, initial, result.Read)
					require.Equal(t, "v1", result.Base.VChannel())
					require.Equal(t, uint64(10), result.Base.TransformStartAfterTimeTick())
				}
				if loadFailed || mode == "finalize_failure" {
					require.Zero(t, take.Times())
				} else {
					require.Equal(t, 1, take.Times())
				}
				if loadFailed {
					require.Zero(t, finalized.Load())
				} else {
					require.Equal(t, int32(1), finalized.Load())
				}
				err = task.Execute(context.Background())
				require.Error(t, err)
				task.Close()
				task.Close()
				require.Equal(t, 1, closePlan.Times())
				if !failure {
					require.Zero(t, release.Times())
					require.Same(t, local, result.Base.(qnview.ReadableSealedSegment).QuerySegment())
					require.NoError(t, result.Base.Release(t.Context()))
					require.NoError(t, result.Base.Release(t.Context()))
				}
				require.Equal(t, 1, release.Times())
			})
		})
	}
}

func TestPreparedQVBasePrepareFailureClosesSegment(t *testing.T) {
	mockey.PatchConvey("", t, func() {
		runtime := preparedQVRuntime()
		local := &segments.LocalSegment{}
		mockey.Mock(segments.NewSegment).Return(local, nil).Build()
		mockey.Mock((*segmentload.Loader).PrepareBase).Return(nil, merr.WrapErrServiceInternalMsg("prepare failed")).Build()
		release := mockey.Mock((*segments.LocalSegment).Release).Return().Build()
		task, err := physicalSegmentLoader{}.PrepareLoad(context.Background(), qnview.LoadRequest{
			Collection: runtime,
			LoadInfo:   &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L1},
		}, &qnview.LoadResult{})
		require.Error(t, err)
		require.Nil(t, task)
		require.Equal(t, 1, release.Times())
	})
}

type preparedQVRead struct{ segments.ReadState }

func TestPreparedQVReadHandoff(t *testing.T) {
	mockey.PatchConvey("", t, func() {
		runtime := preparedQVRuntime()
		local := &segments.LocalSegment{}
		transform := newQueryViewTransformSegment(local, "v1", 10)
		dir := t.TempDir()
		config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
		path, err := packed.CreateManifestForSegment(filepath.Join(dir, "segment"), []string{"100"}, "parquet",
			[]packed.Fragment{{FilePath: filepath.Join(dir, "data.parquet"), EndRow: 10}}, config)
		require.NoError(t, err)
		manifest, err := packed.OpenLoadManifest(t.Context(), path, config)
		require.NoError(t, err)
		defer manifest.Close()
		plan := &segmentload.Plan{}
		result := &preparedQVRead{}
		executions, closed := 0, 0
		mockey.Mock((*segmentload.Loader).PrepareRead).Return(plan, nil).Build()
		mockey.Mock((*segmentload.Plan).Execute).To(func(_ *segmentload.Plan, ctx context.Context) error {
			require.Same(t, manifest, packed.LoadManifestFromContext(ctx, path))
			executions++
			return nil
		}).Build()
		mockey.Mock((*segmentload.Plan).TakeReadState).To(func(_ *segmentload.Plan, ctx context.Context) (segments.ReadState, error) {
			require.Same(t, manifest, packed.LoadManifestFromContext(ctx, path))
			return result, nil
		}).Build()
		mockey.Mock((*segmentload.Plan).Close).To(func(*segmentload.Plan) { closed++ }).Build()
		physical := physicalSegmentLoader{}
		var loaded qnview.LoadResult
		task, err := physical.PrepareLoad(packed.WithLoadManifest(t.Context(), manifest), qnview.LoadRequest{
			Collection: runtime, Base: transform,
			LoadInfo: &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L1, ManifestPath: path},
		}, &loaded)
		require.NoError(t, err)
		require.Zero(t, executions)
		err = task.Execute(context.Background())
		require.NoError(t, err)
		require.Nil(t, loaded.Base)
		require.Same(t, result, loaded.Read)
		task.Close()
		require.Equal(t, 1, closed)
		require.NotNil(t, manifest.Native(), "the manager owns the manifest through completion")
	})
}

func TestPreparedQVL0UsesReadPlan(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{true: "finalize_failure", false: "success"}[fail], func(t *testing.T) {
			mockey.PatchConvey("", t, func() {
				runtime := preparedQVRuntime()
				local := &segments.LocalSegment{}
				read := &preparedQVRead{}
				var order []string
				mockey.Mock(segments.NewSegment).Return(local, nil).Build()
				mockey.Mock((*segmentload.Loader).PrepareBase).Return(&segmentload.Plan{}, nil).Build()
				mockey.Mock((*segmentload.Plan).Execute).To(func(*segmentload.Plan, context.Context) error { order = append(order, "load"); return nil }).Build()
				mockey.Mock((*segments.LocalSegment).FinalizeLoad).To(func(target *segments.LocalSegment, ctx context.Context) error {
					assert.NoError(t, ctx.Err())
					assert.Same(t, local, target)
					order = append(order, "finalize")
					if fail {
						return assert.AnError
					}
					return nil
				}).Build()
				mockey.Mock((*segmentload.Plan).TakeReadState).To(func(*segmentload.Plan, context.Context) (segments.ReadState, error) {
					order = append(order, "take")
					return read, nil
				}).Build()
				release := mockey.Mock((*segments.LocalSegment).Release).Return().Build()
				mockey.Mock((*segmentload.Plan).Close).To(func(*segmentload.Plan) {
					assert.Zero(t, release.Times())
					order = append(order, "close")
				}).Build()
				var loaded qnview.LoadResult
				p, err := physicalSegmentLoader{}.PrepareLoad(t.Context(), qnview.LoadRequest{
					Collection: runtime, LoadInfo: &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L0},
				}, &loaded)
				require.NoError(t, err)
				err = p.Execute(t.Context())
				p.Close()
				if fail {
					require.ErrorIs(t, err, assert.AnError)
					require.Zero(t, loaded)
					require.Equal(t, []string{"load", "finalize", "close"}, order)
					require.Equal(t, 1, release.Times())
				} else {
					require.NoError(t, err)
					require.NotNil(t, loaded.Base)
					require.Same(t, read, loaded.Read)
					require.Equal(t, []string{"load", "finalize", "take", "close"}, order)
					require.Zero(t, release.Times())
				}
			})
		})
	}
}

type preparedQVReservation struct{ released int }

func (*preparedQVReservation) InflightAtAdmission() scheduler.InflightHint {
	return scheduler.InflightHint{}
}

func (r *preparedQVReservation) Release() scheduler.InflightHint {
	r.released++
	return scheduler.InflightHint{}
}

func TestPreparedQVAdmissionAndQueuedClose(t *testing.T) {
	mockey.PatchConvey("", t, func() {
		runtime := preparedQVRuntime()
		local := &segments.LocalSegment{}
		plan := &segmentload.Plan{}
		reservation := &preparedQVReservation{}
		mockey.Mock(segments.NewSegment).Return(local, nil).Build()
		mockey.Mock((*segmentload.Loader).PrepareBase).Return(plan, nil).Build()
		admit := mockey.Mock((*segmentload.Plan).Admit).Return(reservation, false, nil).Build()
		release := mockey.Mock((*segments.LocalSegment).Release).Return().Build()
		closePlan := mockey.Mock((*segmentload.Plan).Close).To(func(*segmentload.Plan) {
			assert.Zero(t, release.Times())
		}).Build()
		task, err := physicalSegmentLoader{}.PrepareLoad(context.Background(), qnview.LoadRequest{
			Collection: runtime,
			LoadInfo:   &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L1},
		}, &qnview.LoadResult{})
		require.NoError(t, err)
		admission, retry, err := task.Admit(context.Background())
		require.NoError(t, err)
		require.False(t, retry)
		require.Same(t, reservation, admission)
		admit.UnPatch()
		task.Close()
		task.Close()
		require.Equal(t, 1, closePlan.Times())
		require.Equal(t, 1, release.Times())
		require.Zero(t, reservation.released)
		admission.Release()
		require.Equal(t, 1, reservation.released)
		_, _, err = task.Admit(context.Background())
		require.Error(t, err)
	})
}

func TestPreparedQVReadAdmissionFailureAndClose(t *testing.T) {
	mockey.PatchConvey("", t, func() {
		runtime := preparedQVRuntime()
		local := &segments.LocalSegment{}
		plan := &segmentload.Plan{}
		failure := merr.WrapErrServiceNotReadyMsg("capacity unavailable")
		closes := 0
		release := mockey.Mock((*segments.LocalSegment).Release).Return().Build()
		mockey.Mock((*segmentload.Loader).PrepareRead).Return(plan, nil).Build()
		mockey.Mock((*segmentload.Plan).Admit).Return(nil, true, failure).Build()
		mockey.Mock((*segmentload.Plan).Close).To(func(*segmentload.Plan) { closes++ }).Build()
		task, err := physicalSegmentLoader{}.PrepareLoad(context.Background(), qnview.LoadRequest{
			Collection: runtime, Base: newQueryViewTransformSegment(local, "", 0),
			LoadInfo: &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L1},
		}, &qnview.LoadResult{})
		require.NoError(t, err)
		admission, retry, err := task.Admit(context.Background())
		require.ErrorIs(t, err, failure)
		require.True(t, retry)
		require.Nil(t, admission)
		task.Close()
		require.Equal(t, 1, closes)
		require.Zero(t, release.Times(), "the manager retains a reused base")
	})
}

func TestPreparedQVBasePreparePanicClosesSegment(t *testing.T) {
	mockey.PatchConvey("", t, func() {
		runtime := preparedQVRuntime()
		local := &segments.LocalSegment{}
		mockey.Mock(segments.NewSegment).Return(local, nil).Build()
		mockey.Mock((*segmentload.Loader).PrepareBase).To(func(*segmentload.Loader, context.Context, *segments.LocalSegment, *querypb.SegmentLoadInfo) (*segmentload.Plan, error) {
			panic("prepare panic")
		}).Build()
		release := mockey.Mock((*segments.LocalSegment).Release).Return().Build()
		require.PanicsWithValue(t, "prepare panic", func() {
			_, _ = physicalSegmentLoader{}.PrepareLoad(context.Background(), qnview.LoadRequest{
				Collection: runtime,
				LoadInfo:   &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L1},
			}, &qnview.LoadResult{})
		})
		require.Equal(t, 1, release.Times())
	})
}
