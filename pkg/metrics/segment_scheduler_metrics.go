package metrics

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var (
	QueryNodeSegmentScheduler     = newSegmentSchedulerMetrics(typeutil.QueryNodeRole)
	StreamingNodeSegmentScheduler = newSegmentSchedulerMetrics(typeutil.StreamingNodeRole)
)

// SegmentSchedulerMetrics tracks one role independently even when both run in one process.
type SegmentSchedulerMetrics struct {
	PendingSegments  *prometheus.GaugeVec
	ActiveSegments   *prometheus.GaugeVec
	ResidentRequests *prometheus.GaugeVec
	SegmentQueueWait *prometheus.HistogramVec
	RequestQueueWait *prometheus.HistogramVec
	SegmentExecution *prometheus.HistogramVec
	SearchGroupNQ    *prometheus.HistogramVec
	SearchGroupSize  *prometheus.HistogramVec
}

func newSegmentSchedulerMetrics(role string) *SegmentSchedulerMetrics {
	return &SegmentSchedulerMetrics{
		PendingSegments: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: milvusNamespace, Subsystem: role,
			Name: "view_pending_segments", Help: "Logical segment tasks waiting for dispatch.",
		}, []string{nodeIDLabelName}),

		ActiveSegments: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: milvusNamespace, Subsystem: role,
			Name: "view_active_segments", Help: "Occupied physical segment execution slots.",
		}, []string{nodeIDLabelName}),

		ResidentRequests: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: milvusNamespace, Subsystem: role,
			Name: "view_resident_requests", Help: "Admitted requests waiting for completion.",
		}, []string{nodeIDLabelName}),

		SegmentQueueWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: milvusNamespace, Subsystem: role,
			Name: "view_segment_queue_wait_ms", Help: "Time from admission to queue exit for each logical segment, in milliseconds.",
			Buckets: subMsBuckets,
		}, []string{nodeIDLabelName, queryTypeLabelName, "outcome"}),

		RequestQueueWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: milvusNamespace, Subsystem: role,
			Name: "view_request_queue_wait_ms", Help: "Maximum segment wait per admitted request, in milliseconds.",
			Buckets: subMsBuckets,
		}, []string{nodeIDLabelName, queryTypeLabelName}),

		SegmentExecution: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: milvusNamespace, Subsystem: role,
			Name: "view_segment_execution_ms", Help: "Physical segment execution duration in milliseconds.",
			Buckets: subMsBuckets,
		}, []string{nodeIDLabelName, queryTypeLabelName}),

		SearchGroupNQ: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: milvusNamespace,
				Subsystem: role,
				Name:      "search_group_nq",
				Help:      "the number of queries of each grouped search task",
				Buckets:   buckets,
			}, []string{
				nodeIDLabelName,
			}),

		SearchGroupSize: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: milvusNamespace,
				Subsystem: role,
				Name:      "search_group_size",
				Help:      "the number of tasks of each grouped search task",
				Buckets:   buckets,
			}, []string{
				nodeIDLabelName,
			}),
	}
}

func (m *SegmentSchedulerMetrics) register(registry *prometheus.Registry) {
	registry.MustRegister(m.PendingSegments, m.ActiveSegments, m.ResidentRequests, m.SegmentQueueWait, m.RequestQueueWait, m.SegmentExecution, m.SearchGroupNQ, m.SearchGroupSize)
}
