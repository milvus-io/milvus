//go:build linux && test && dynamic

package segmentload

import (
	"context"
	"runtime"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
)

func TestPreparedQVNativeExecutesOnLoadWorkerThread(t *testing.T) {
	mockey.PatchConvey("", t, func() {
		var workerThread, nativeThread, pkThread int
		mockey.Mock((*Plan).loadPKCandidate).To(func(*Plan, context.Context) error {
			pkThread = unix.Gettid()
			return nil
		}).Build()
		mockey.Mock((*Plan).executeNative).To(func(_ *Plan, _ context.Context) error {
			nativeThread = unix.Gettid()
			return nil
		}).Build()
		pool := conc.NewPool[any](1)
		defer pool.Release()
		for _, mode := range []pkLoadMode{externalPK, lazyPK, eagerPK, milvusTablePK} {
			plan := &Plan{native: newTestNativeLoad(t), base: &segments.LocalSegment{}, info: &querypb.SegmentLoadInfo{Level: datapb.SegmentLevel_L1}, pk: mode}
			nativeThread, pkThread = 0, 0
			_, err := pool.Submit(func() (any, error) {
				runtime.LockOSThread()
				defer runtime.UnlockOSThread()
				workerThread = unix.Gettid()
				return nil, plan.Execute(t.Context())
			}).Await()
			plan.Close()
			require.NoError(t, err)
			require.NotZero(t, workerThread)
			require.Equal(t, workerThread, nativeThread)
			require.NotZero(t, pkThread)
			require.Equal(t, mode == externalPK || mode == lazyPK, workerThread == pkThread, "PK mode %d", mode)
		}
	})
}
