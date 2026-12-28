package querycoordv2

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func splitReleaseHistogramSamples(t *testing.T, label string) (uint64, []float64) {
	t.Helper()
	observer := metrics.QueryCoordSplitReleaseDurationSeconds.WithLabelValues(label)
	metric, ok := observer.(prometheus.Metric)
	require.True(t, ok)
	var out dto.Metric
	require.NoError(t, metric.Write(&out))
	var bounds []float64
	for _, b := range out.GetHistogram().GetBucket() {
		bounds = append(bounds, b.GetUpperBound())
	}
	return out.GetHistogram().GetSampleCount(), bounds
}

func TestReleaseSplitShardBoundsWaitTimeoutAndSucceedsWhenDrained(t *testing.T) {
	origTimeout := splitReleaseWaitTimeout
	splitReleaseWaitTimeout = 50 * time.Millisecond
	t.Cleanup(func() { splitReleaseWaitTimeout = origTimeout })

	const channel = "by-dev-rootcoord-dml_0_100v0"
	view := &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{
			CollectionId: 100,
			ReplicaId:    1000,
			Vchannel:     channel,
			State:        viewpb.QueryViewState_QueryViewStateUp,
			Version:      &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}},
		},
	}
	s, _, _ := newReadinessTestServer(t, view)

	// Releasing a channel or unloaded collection with no active views returns
	// immediately BEFORE arming QueryCoordSplitReleaseDurationSeconds.Observe.
	successBefore, bounds := splitReleaseHistogramSamples(t, metrics.SuccessLabel)
	require.NotEmpty(t, bounds)
	require.InDelta(t, 60.0, bounds[len(bounds)-1], 1e-6, "QueryCoordSplitReleaseDurationSeconds must use handoverDurationBuckets up to 60s")
	require.NoError(t, s.ReleaseSplitShard(t.Context(), 100, "by-dev-rootcoord-dml_1_100v1"))
	require.NoError(t, s.ReleaseSplitShard(t.Context(), 999, channel))
	successAfter, _ := splitReleaseHistogramSamples(t, metrics.SuccessLabel)
	require.Equal(t, successBefore, successAfter, "no-op ReleaseSplitShard with pending==0 must not observe duration")

	// Without worker release acks, ReleaseSplitShard bounds the wait, records timeout,
	// and returns retriable ErrServiceNotReady instead of hanging DataCoord's cleaning loop.
	timeoutBefore, _ := splitReleaseHistogramSamples(t, "timeout")
	err := s.ReleaseSplitShard(t.Context(), 100, channel)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	timeoutAfter, _ := splitReleaseHistogramSamples(t, "timeout")
	require.Equal(t, timeoutBefore+1, timeoutAfter)
}
