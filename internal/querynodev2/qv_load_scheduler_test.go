//go:build test && dynamic

package querynodev2

import (
	"reflect"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/qvresource"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestQueryViewManagerFactoryEnablesPhysicalScheduler(t *testing.T) {
	node := &QueryNode{manager: &segments.Manager{}, loader: &segmentload.Loader{}}
	manager := newTestQueryViewManager(t, node)
	fields := reflect.ValueOf(manager).Elem()
	require.False(t, fields.FieldByName("physicalLoadScheduler").IsNil())
	loader := qvresource.NewPhysicalSegmentLoader(node.manager.Segment, node.loader)
	require.Equal(t, reflect.TypeOf(loader), fields.FieldByName("loader").Elem().Type())
	pool := segmentload.GetLoadPool()
	require.Positive(t, pool.Cap())
	manager.Close()
	require.False(t, pool.IsClosed())
	require.Same(t, pool, segmentload.GetLoadPool())
}

func TestPhysicalLoadSchedulerLivePendingLimit(t *testing.T) {
	params := paramtable.Get()
	key := params.QueryNodeCfg.LoadMaxPendingPlans.Key
	defer params.Reset(key)
	require.NoError(t, params.Save(key, "1"))

	// Exercise the scheduler wired by QueryNode, including its live config getter.
	var s *scheduler.Scheduler
	var create func(*scheduler.Pool, func() int) *scheduler.Scheduler
	patch := mockey.Mock(scheduler.New).Origin(&create).To(func(pool *scheduler.Pool, limit func() int) *scheduler.Scheduler {
		require.Same(t, segmentload.GetLoadPool(), pool)
		s = create(pool, limit)
		return s
	}).Build()
	defer patch.UnPatch()
	node := &QueryNode{manager: &segments.Manager{}, loader: &segmentload.Loader{}}
	manager := newTestQueryViewManager(t, node)
	require.NotNil(t, s)
	try := func(want bool) {
		t.Helper()
		permit, ok := s.TryPrepare(t.Context())
		if ok {
			permit.Release(nil)
		}
		require.Equal(t, want, ok)
	}
	first, ok := s.TryPrepare(t.Context())
	require.True(t, ok)
	defer first.Release(nil)
	try(false)
	require.NoError(t, params.Save(key, "2"))
	try(true)
	require.NoError(t, params.Save(key, "-1"))
	second, ok := s.TryPrepare(t.Context())
	require.True(t, ok)
	defer second.Release(nil)
	try(true)
	require.NoError(t, params.Save(key, "1"))
	try(false)
	require.NoError(t, first.Context().Err())
	require.NoError(t, second.Context().Err())
	second.Release(nil)
	try(false)
	first.Release(nil)
	try(true)
	manager.Close()
	try(false)
}
