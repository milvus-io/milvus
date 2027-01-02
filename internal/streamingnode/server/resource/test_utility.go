//go:build test
// +build test

package resource

import (
	"testing"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/stats"
	tinspector "github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/inspector"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/idalloc"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

// OptTimeTickInspector overrides the TimeTickSyncInspector for tests.
func OptTimeTickInspector(inspector tinspector.TimeTickSyncInspector) optResourceInit {
	return func(r *resourceImpl) {
		r.timeTickInspector = inspector
	}
}

// InitForTest initializes the singleton of resources for test.
func InitForTest(t *testing.T, opts ...optResourceInit) {
	r = &resourceImpl{
		logger: mlog.With(),
	}
	for _, opt := range opts {
		opt(r)
	}
	if r.mixCoordClient != nil {
		r.timestampAllocator = idalloc.NewTSOAllocator(r.mixCoordClient)
		r.idAllocator = idalloc.NewIDAllocator(r.mixCoordClient)
	} else {
		f := syncutil.NewFuture[types.MixCoordClient]()
		f.Set(idalloc.NewMockRootCoordClient(t))
		r.mixCoordClient = f
		r.timestampAllocator = idalloc.NewTSOAllocator(r.mixCoordClient)
		r.idAllocator = idalloc.NewIDAllocator(r.mixCoordClient)
	}
	r.segmentStatsManager = stats.NewStatsManager()
	if r.timeTickInspector == nil {
		r.timeTickInspector = tinspector.NewTimeTickSyncInspector()
	}
}
