package querynodev2

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
)

type factoryTestWAL struct{ streaming.WALAccesser }

func (factoryTestWAL) SchemaClient() streaming.SchemaClient { return nil }

func newTestQueryViewManager(t *testing.T, node *QueryNode) qnview.SegmentManager {
	t.Helper()
	patch := mockey.Mock(streaming.WAL).Return(factoryTestWAL{}).Build()
	defer patch.UnPatch()
	manager := node.NewQueryViewSegmentManager(t.Context(),
		&struct {
			qnview.QueryViewLoadMetadataProvider
		}{},
		&struct{ wal.TransformLogStreamManager }{},
		&struct{ qnview.SegmentLoadInfoProvider }{})
	require.NotNil(t, manager)
	t.Cleanup(manager.Close)
	return manager
}

func TestQueryViewSegmentMetricsRegistration(t *testing.T) {
	node := &QueryNode{serverID: 5, manager: &segments.Manager{Segment: segments.NewSegmentManager()}, loader: &segmentload.Loader{}}
	// An unavailable factory must return a nil interface, not a typed nil.
	if manager := node.NewQueryViewSegmentManager(t.Context(), nil, nil, nil); manager != nil {
		t.Fatalf("expected nil with missing dependencies, got %T", manager)
	}
	require.Nil(t, node.queryViewSegments.Load())

	mockey.PatchConvey("metrics reads the same resource manager used by QueryViews", t, func() {
		resources := newTestQueryViewManager(t, node)
		require.Same(t, resources, node.queryViewSegments.Load())

		mockey.Mock((*qnview.SegmentResourceManager).SegmentMetrics).To(func(m *qnview.SegmentResourceManager, collectionID, nodeID int64) []*metricsinfo.Segment {
			require.Same(t, resources, m)
			require.EqualValues(t, 1, collectionID)
			require.EqualValues(t, 5, nodeID)
			return []*metricsinfo.Segment{{SegmentID: 10, CollectionID: collectionID, NodeID: nodeID, MemSize: 50}}
		}).Build()

		var result []*metricsinfo.Segment
		require.NoError(t, json.Unmarshal([]byte(getSegmentJSON(node, 1)), &result))
		require.Len(t, result, 1, "QV resources must be visible even when the legacy segment manager is empty")
		require.EqualValues(t, 10, result[0].SegmentID)
		require.EqualValues(t, 50, result[0].MemSize)
		resources.Close()
	})

	// The published manager remains readable after all physical resources retire.
	var result []*metricsinfo.Segment
	require.NoError(t, json.Unmarshal([]byte(getSegmentJSON(node, 1)), &result))
	require.Empty(t, result)
	var absent *QueryNode
	require.Nil(t, absent.NewQueryViewSegmentManager(context.Background(), nil, nil, nil))
}
