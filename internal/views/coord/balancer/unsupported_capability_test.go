package balancer

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/resourcewatermark"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestUnsupportedCapabilityIgnoresWatermarkRecovery(t *testing.T) {
	c := replicaCache(1, 2)
	id := cacheShard(1, 10)
	p := newPlanningContext(c)
	store := resourcewatermark.New()
	p.resourceWatermarks = store
	store.Start(1)(&viewpb.NodeResourceWatermarks{Memory: 0, Disk: 0})
	store.Start(2)(&viewpb.NodeResourceWatermarks{Memory: 100, Disk: 100})
	key := coordview.FailureKey(1, 1000, 0, 0, c.GetCollection(1).ConfigVersion(), qviews.DataVersion{StreamingVersion: 1})
	failures := map[int64]map[coordview.FailedResourceKey]coordview.ResourceFailure{1: {key: {
		Reason:     viewpb.SegmentPerparingFailure_UnsupportedCapability,
		ObservedAt: time.Now().Add(-2 * capacityProbeInterval),
		Version:    *ver(1, 0, 1),
		Watermarks: resourcewatermark.Sample{Memory: 100, Disk: 100, ReceivedAt: time.Now()},
	}}}
	segments := map[int64]*SegmentDataView{1000: {SegmentID: 1000, PartitionID: 1}}
	placement := newCapacityPlacement(p, id, segments, failures)
	require.NotNil(t, placement)
	blocked, selfFailed, cost, version := placement.state(1000, 1)
	require.True(t, selfFailed)
	require.True(t, blocked, "falling watermarks and the capacity probe interval do not restore capabilities")
	require.Zero(t, cost)
	require.Equal(t, *ver(1, 0, 1), version)
	blocked, selfFailed, cost, _ = placement.state(1000, 2)
	require.False(t, selfFailed)
	require.False(t, blocked, "capability failure alone does not introduce a resource pressure filter")
	require.Zero(t, cost)
	require.Nil(t, p.resourceSamples, "capability-only placement does not sample watermarks")
}

func TestUnsupportedCapabilityExpiresIndependentlyPerNode(t *testing.T) {
	p := newPlanningContext(replicaCache(1, 2))
	id := cacheShard(1, 10)
	key := coordview.FailureKey(1, 1000, 0, 0, 1, qviews.DataVersion{StreamingVersion: 1})
	expired := p.priorityNow.Add(-coordview.CapacityFailureHistoryTTL - time.Second)
	failures := map[int64]map[coordview.FailedResourceKey]coordview.ResourceFailure{
		1: {key: {Reason: viewpb.SegmentPerparingFailure_UnsupportedCapability, ObservedAt: expired, Version: *ver(1, 0, 1)}},
		2: {key: {Reason: viewpb.SegmentPerparingFailure_UnsupportedCapability, ObservedAt: p.priorityNow, Version: *ver(1, 0, 2)}},
	}
	segments := map[int64]*SegmentDataView{1000: {SegmentID: 1000, PartitionID: 1}}
	placement := newCapacityPlacement(p, id, segments, failures)
	require.NotNil(t, placement)
	blocked, selfFailed, _, version := placement.state(1000, 1)
	require.False(t, blocked)
	require.False(t, selfFailed)
	require.Zero(t, version)
	blocked, selfFailed, _, _ = placement.state(1000, 2)
	require.True(t, blocked)
	require.True(t, selfFailed)
}

func TestUnsupportedCapabilityPlacement(t *testing.T) {
	testCapacityFailurePlacement(t, viewpb.SegmentPerparingFailure_UnsupportedCapability)
}

func TestUnsupportedCapabilitiesTryEveryEligibleNode(t *testing.T) {
	testCapacityFailuresTryEveryEligibleNode(t, viewpb.SegmentPerparingFailure_UnsupportedCapability)
}
