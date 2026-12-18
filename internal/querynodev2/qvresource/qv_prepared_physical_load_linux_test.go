//go:build linux && test && dynamic

package qvresource

import (
	"context"
	"runtime"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
)

func TestPreparedQVNativeExecutesOnLoadWorkerThread(t *testing.T) {
	mockey.PatchConvey("", t, func() {
		collection := preparedQVRuntime()
		local := &qvLocalSegment{segment: &segments.LocalSegment{}, collection: collection.collection}
		plan := &segments.PreparedPhysicalLoad{}
		workerThread, nativeThread := 0, 0
		mockey.Mock(realQVSegmentLoader.NewSegment).Return(local, nil).Build()
		mockey.Mock(segments.PreparePhysicalLoad).Return(plan, nil).Build()
		mockey.Mock((*segments.PreparedPhysicalLoad).Close).Return().Build()
		mockey.Mock(realQVSegmentLoader.LoadPKCandidate).Return(nil).Build()
		mockey.Mock((*segments.PreparedPhysicalLoad).TakeReadState).Return(nil, nil).Build()
		mockey.Mock(realQVSegmentLoader.FinalizeLoad).Return(nil).Build()
		mockey.Mock((*segments.PreparedPhysicalLoad).Execute).To(func(_ *segments.PreparedPhysicalLoad, _ context.Context) error {
			nativeThread = unix.Gettid()
			return nil
		}).Build()
		task, err := realQVSegmentLoader{}.PrepareLoad(context.Background(), qnview.LoadRequest{
			Collection: collection,
			LoadInfo:   &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L1},
		}, &qnview.LoadResult{})
		require.NoError(t, err)
		pool := conc.NewPool[any](1)
		defer pool.Release()
		_, err = pool.Submit(func() (any, error) {
			runtime.LockOSThread()
			defer runtime.UnlockOSThread()
			workerThread = unix.Gettid()
			err := task.Execute(context.Background())
			return nil, err
		}).Await()
		require.NoError(t, err)
		require.NotZero(t, workerThread)
		require.Equal(t, workerThread, nativeThread)
		task.Close()
	})
}
