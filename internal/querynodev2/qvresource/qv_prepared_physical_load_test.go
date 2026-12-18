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
	for _, mode := range []string{"success", "payload_failure", "payload_panic", "pk_failure", "finalize_failure", "pin_failure"} {
		failure := mode != "success"
		loadFailed := failure && mode != "finalize_failure" && mode != "pin_failure"
		t.Run(mode, func(t *testing.T) {
			mockey.PatchConvey("", t, func() {
				runtime := preparedQVRuntime()
				local := &qvLocalSegment{segment: &segments.LocalSegment{}, collection: runtime.collection}
				plan := &segments.PreparedPhysicalLoad{}
				var pk, executed, closed, released, finalized atomic.Int32
				pkStarted := make(chan struct{})
				var pkJoined atomic.Bool
				failureCause := merr.WrapErrServiceInternalMsg("first physical failure")
				mockey.Mock(realQVSegmentLoader.NewSegment).Return(local, nil).Build()
				mockey.Mock(segments.PreparePhysicalLoad).Return(plan, nil).Build()
				mockey.Mock((*segments.PreparedPhysicalLoad).Close).To(func(*segments.PreparedPhysicalLoad) { closed.Add(1) }).Build()
				mockey.Mock((*qvLocalSegment).Release).To(func(_ *qvLocalSegment, _ context.Context) error {
					require.Equal(t, int32(1), closed.Load())
					released.Add(1)
					return nil
				}).Build()
				mockey.Mock(realQVSegmentLoader.LoadPKCandidate).To(func(_ realQVSegmentLoader, ctx context.Context, _ qvLoadedSegment, _ *querypb.SegmentLoadInfo, _ bool) error {
					pk.Add(1)
					defer pkJoined.Store(true)
					close(pkStarted)
					if mode == "pk_failure" {
						return failureCause
					}
					if loadFailed {
						<-ctx.Done()
					}
					return nil
				}).Build()
				mockey.Mock((*segments.PreparedPhysicalLoad).Execute).To(func(_ *segments.PreparedPhysicalLoad, ctx context.Context) error {
					<-pkStarted
					executed.Add(1)
					if mode == "pk_failure" {
						<-ctx.Done()
						return ctx.Err()
					}
					if mode == "payload_panic" {
						panic("payload panic")
					}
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
				take := mockey.Mock((*segments.PreparedPhysicalLoad).TakeReadState).To(func(*segments.PreparedPhysicalLoad, context.Context) (segments.ReadState, error) {
					assert.EqualValues(t, 1, finalized.Load())
					if pinErr != nil {
						return nil, pinErr
					}
					return initial, nil
				}).Build()
				mockey.Mock(realQVSegmentLoader.FinalizeLoad).To(func(realQVSegmentLoader, qvLoadedSegment) error {
					assert.True(t, pkJoined.Load())
					assert.EqualValues(t, 1, executed.Load())
					finalized.Add(1)
					if mode == "finalize_failure" {
						return failureCause
					}
					return nil
				}).Build()
				physical := realQVSegmentLoader{}
				var result qnview.LoadResult
				task, err := physical.PrepareLoad(context.Background(), qnview.LoadRequest{
					Collection: runtime,
					LoadInfo:   &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L1, InsertChannel: "v1", TransformStartAfterTimetick: 10},
				}, &result)
				require.NoError(t, err)
				require.Zero(t, pk.Load())
				require.Zero(t, executed.Load())
				pool := conc.NewPool[any](1)
				defer pool.Release()
				_, err = pool.Submit(func() (any, error) { return nil, task.Execute(context.Background()) }).Await()
				require.True(t, pkJoined.Load())
				if failure && mode != "payload_panic" {
					require.ErrorIs(t, err, failureCause)
				}
				if failure {
					require.Error(t, err)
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
				require.Equal(t, int32(1), closed.Load())
				if failure {
					require.Equal(t, int32(1), released.Load())
				} else {
					require.Zero(t, released.Load())
				}
			})
		})
	}
}

func TestPreparedQVBasePrepareFailureClosesSegment(t *testing.T) {
	mockey.PatchConvey("", t, func() {
		runtime := preparedQVRuntime()
		local := &qvLocalSegment{segment: &segments.LocalSegment{}, collection: runtime.collection}
		released := 0
		mockey.Mock(realQVSegmentLoader.NewSegment).Return(local, nil).Build()
		mockey.Mock(segments.PreparePhysicalLoad).Return(nil, merr.WrapErrServiceInternalMsg("prepare failed")).Build()
		mockey.Mock((*qvLocalSegment).Release).To(func(_ *qvLocalSegment, _ context.Context) error { released++; return nil }).Build()
		task, err := realQVSegmentLoader{}.PrepareLoad(context.Background(), qnview.LoadRequest{
			Collection: runtime,
			LoadInfo:   &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L1},
		}, &qnview.LoadResult{})
		require.Error(t, err)
		require.Nil(t, task)
		require.Equal(t, 1, released)
	})
}

type preparedQVRead struct{ segments.ReadState }

func TestPreparedQVReadHandoff(t *testing.T) {
	mockey.PatchConvey("", t, func() {
		runtime := preparedQVRuntime()
		local := &qvLocalSegment{segment: &segments.LocalSegment{}, collection: runtime.collection}
		transform := newQueryViewTransformSegment(local, "v1", 10)
		dir := t.TempDir()
		config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
		path, err := packed.CreateManifestForSegment(filepath.Join(dir, "segment"), []string{"100"}, "parquet",
			[]packed.Fragment{{FilePath: filepath.Join(dir, "data.parquet"), EndRow: 10}}, config)
		require.NoError(t, err)
		manifest, err := packed.OpenLoadManifest(t.Context(), path, config)
		require.NoError(t, err)
		defer manifest.Close()
		plan := &segments.PreparedPhysicalRead{}
		result := &preparedQVRead{}
		executions, closed := 0, 0
		mockey.Mock(segments.PreparePhysicalRead).Return(plan, nil).Build()
		mockey.Mock((*segments.PreparedPhysicalRead).Execute).To(func(_ *segments.PreparedPhysicalRead, ctx context.Context) error {
			require.Same(t, manifest, packed.LoadManifestFromContext(ctx, path))
			executions++
			return nil
		}).Build()
		mockey.Mock((*segments.PreparedPhysicalRead).TakeReadState).To(func(_ *segments.PreparedPhysicalRead, ctx context.Context) (segments.ReadState, error) {
			require.Same(t, manifest, packed.LoadManifestFromContext(ctx, path))
			return result, nil
		}).Build()
		mockey.Mock((*segments.PreparedPhysicalRead).Close).To(func(*segments.PreparedPhysicalRead) { closed++ }).Build()
		physical := realQVSegmentLoader{}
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
				local := &qvLocalSegment{segment: &segments.LocalSegment{}, collection: runtime.collection}
				read := &preparedQVRead{}
				var order []string
				mockey.Mock(realQVSegmentLoader.NewSegment).Return(local, nil).Build()
				mockey.Mock(segments.PreparePhysicalRead).Return(&segments.PreparedPhysicalRead{}, nil).Build()
				mockey.Mock(realQVSegmentLoader.LoadPKCandidate).To(func(realQVSegmentLoader, context.Context, qvLoadedSegment, *querypb.SegmentLoadInfo, bool) error {
					order = append(order, "pk")
					return nil
				}).Build()
				mockey.Mock((*segments.PreparedPhysicalRead).Execute).To(func(*segments.PreparedPhysicalRead, context.Context) error { order = append(order, "load"); return nil }).Build()
				mockey.Mock(realQVSegmentLoader.FinalizeLoad).To(func(realQVSegmentLoader, qvLoadedSegment) error {
					order = append(order, "finalize")
					if fail {
						return assert.AnError
					}
					return nil
				}).Build()
				mockey.Mock((*segments.PreparedPhysicalRead).TakeReadState).To(func(*segments.PreparedPhysicalRead, context.Context) (segments.ReadState, error) {
					order = append(order, "take")
					return read, nil
				}).Build()
				mockey.Mock((*segments.PreparedPhysicalRead).Close).To(func(*segments.PreparedPhysicalRead) { order = append(order, "close") }).Build()
				mockey.Mock((*qvLocalSegment).Release).To(func(*qvLocalSegment, context.Context) error { order = append(order, "release"); return nil }).Build()
				var loaded qnview.LoadResult
				p, err := realQVSegmentLoader{}.PrepareLoad(t.Context(), qnview.LoadRequest{
					Collection: runtime, LoadInfo: &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L0},
				}, &loaded)
				require.NoError(t, err)
				err = p.Execute(t.Context())
				p.Close()
				if fail {
					require.ErrorIs(t, err, assert.AnError)
					require.Zero(t, loaded)
					require.Equal(t, []string{"pk", "load", "finalize", "close", "release"}, order)
				} else {
					require.NoError(t, err)
					require.NotNil(t, loaded.Base)
					require.Same(t, read, loaded.Read)
					require.Equal(t, []string{"pk", "load", "finalize", "take", "close"}, order)
				}
			})
		})
	}
}

type preparedQVReservation struct{ released int }

func (r *preparedQVReservation) Release() { r.released++ }

func TestPreparedQVAdmissionAndQueuedClose(t *testing.T) {
	mockey.PatchConvey("", t, func() {
		runtime := preparedQVRuntime()
		local := &qvLocalSegment{segment: &segments.LocalSegment{}, collection: runtime.collection}
		plan := &segments.PreparedPhysicalLoad{}
		reservation := &preparedQVReservation{}
		var order []string
		mockey.Mock(realQVSegmentLoader.NewSegment).Return(local, nil).Build()
		mockey.Mock(segments.PreparePhysicalLoad).Return(plan, nil).Build()
		mockey.Mock(mockey.GetNestedMethod(plan, "Admit")).Return(reservation, false, nil).Build()
		mockey.Mock((*segments.PreparedPhysicalLoad).Close).To(func(*segments.PreparedPhysicalLoad) { order = append(order, "plan") }).Build()
		mockey.Mock((*qvLocalSegment).Release).To(func(_ *qvLocalSegment, _ context.Context) error { order = append(order, "segment"); return nil }).Build()
		task, err := realQVSegmentLoader{}.PrepareLoad(context.Background(), qnview.LoadRequest{
			Collection: runtime,
			LoadInfo:   &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L1},
		}, &qnview.LoadResult{})
		require.NoError(t, err)
		admission, retry, err := task.Admit(context.Background())
		require.NoError(t, err)
		require.False(t, retry)
		require.Same(t, reservation, admission)
		task.Close()
		task.Close()
		require.Equal(t, []string{"plan", "segment"}, order)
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
		local := &qvLocalSegment{segment: &segments.LocalSegment{}, collection: runtime.collection}
		plan := &segments.PreparedPhysicalRead{}
		failure := merr.WrapErrServiceNotReadyMsg("capacity unavailable")
		closes := 0
		mockey.Mock(segments.PreparePhysicalRead).Return(plan, nil).Build()
		mockey.Mock(mockey.GetNestedMethod(plan, "Admit")).Return(nil, true, failure).Build()
		mockey.Mock((*segments.PreparedPhysicalRead).Close).To(func(*segments.PreparedPhysicalRead) { closes++ }).Build()
		task, err := realQVSegmentLoader{}.PrepareLoad(context.Background(), qnview.LoadRequest{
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
	})
}

func TestPreparedQVBasePreparePanicClosesSegment(t *testing.T) {
	mockey.PatchConvey("", t, func() {
		runtime := preparedQVRuntime()
		local := &qvLocalSegment{segment: &segments.LocalSegment{}, collection: runtime.collection}
		released := 0
		mockey.Mock(realQVSegmentLoader.NewSegment).Return(local, nil).Build()
		mockey.Mock(segments.PreparePhysicalLoad).To(func(context.Context, segments.Loader, segments.Segment, *querypb.SegmentLoadInfo) (*segments.PreparedPhysicalLoad, error) {
			panic("prepare panic")
		}).Build()
		mockey.Mock((*qvLocalSegment).Release).To(func(_ *qvLocalSegment, _ context.Context) error { released++; return nil }).Build()
		require.PanicsWithValue(t, "prepare panic", func() {
			_, _ = realQVSegmentLoader{}.PrepareLoad(context.Background(), qnview.LoadRequest{
				Collection: runtime,
				LoadInfo:   &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L1},
			}, &qnview.LoadResult{})
		})
		require.Equal(t, 1, released)
	})
}
