//go:build test && dynamic

package qvresource

import (
	"context"
	"reflect"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type factoryTestWAL struct{ streaming.WALAccesser }

func (factoryTestWAL) SchemaClient() streaming.SchemaClient { return nil }

func TestQueryViewManagerFactoryEnablesPhysicalScheduler(t *testing.T) {
	mockey.PatchConvey("production factory owns an async scheduler on the shared load pool", t, func() {
		mockey.Mock(streaming.WAL).Return(factoryTestWAL{}).Build()
		manager := NewQueryViewSegmentManager(context.Background(), &segments.Manager{},
			&struct{ segments.Loader }{}, &struct {
				qnview.QueryViewLoadMetadataProvider
			}{},
			&struct{ wal.TransformLogStreamManager }{}, &struct{ qnview.SegmentLoadInfoProvider }{})
		require.NotNil(t, manager)
		defer manager.Close()
		// Inspect construction without replacing NewSegmentResourceManager or its
		// option: the factory must install the real scheduler and native preparer.
		fields := reflect.ValueOf(manager).Elem()
		scheduler := fields.FieldByName("physicalLoadScheduler")
		require.False(t, scheduler.IsNil())
		require.Equal(t, reflect.TypeOf((*queryViewPhysicalSegmentLoader)(nil)), fields.FieldByName("preparer").Elem().Type())
		pool := segments.GetLoadPool()
		require.NotNil(t, pool.Changes())
		manager.Close()
		require.False(t, pool.IsClosed())
		_, err := pool.Submit(func() (any, error) { return nil, nil }).Await()
		require.NoError(t, err)
	})
}

func TestPhysicalLoadSchedulerLivePendingLimit(t *testing.T) {
	params := paramtable.Get()
	key := params.QueryNodeCfg.LoadMaxPendingPlans.Key
	defer params.Reset(key)
	require.NoError(t, params.Save(key, "1"))
	s := newPhysicalLoadScheduler()
	defer s.Close()
	try := func(want bool) {
		t.Helper()
		permit, ok := s.TryPrepare(t.Context())
		if ok {
			permit.Release()
		}
		require.Equal(t, want, ok)
	}
	first, ok := s.TryPrepare(t.Context())
	require.True(t, ok)
	defer first.Release()
	try(false)
	require.NoError(t, params.Save(key, "2"))
	try(true)
	require.NoError(t, params.Save(key, "-1"))
	second, ok := s.TryPrepare(t.Context())
	require.True(t, ok)
	defer second.Release()
	try(true)
	require.NoError(t, params.Save(key, "1"))
	try(false)
	require.NoError(t, first.Context().Err())
	require.NoError(t, second.Context().Err())
	second.Release()
	try(false)
	first.Release()
	try(true)
}
