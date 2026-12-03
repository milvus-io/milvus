package metrics

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var (
	QueryNodeSQScheduler     = newSQSchedulerMetrics(typeutil.QueryNodeRole)
	StreamingNodeSQScheduler = newSQSchedulerMetrics(typeutil.StreamingNodeRole)
)

// SQSchedulerMetrics records stage and task activity separately for each worker role.
type SQSchedulerMetrics struct {
	PendingTasks      *prometheus.GaugeVec
	ActiveSlots       *prometheus.GaugeVec
	OpenHandles       *prometheus.GaugeVec
	TaskQueueWait     *prometheus.HistogramVec
	StageQueueWait    *prometheus.HistogramVec
	TaskExecution     *prometheus.HistogramVec
	SearchGroupNQ     *prometheus.HistogramVec
	SearchGroupSize   *prometheus.HistogramVec
	SearchGroupProbes *prometheus.HistogramVec
}

func newSQSchedulerMetrics(role string) *SQSchedulerMetrics {
	return &SQSchedulerMetrics{
		PendingTasks: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: milvusNamespace, Subsystem: role,
			Name: "view_pending_segments", Help: "Logical Search and Query tasks waiting for dispatch.",
		}, []string{nodeIDLabelName}),

		ActiveSlots: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: milvusNamespace, Subsystem: role,
			Name: "view_active_segments", Help: "Execution slots occupied by physical tasks.",
		}, []string{nodeIDLabelName}),

		OpenHandles: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: milvusNamespace, Subsystem: role,
			Name: "view_resident_requests", Help: "Open Search and Query handles.",
		}, []string{nodeIDLabelName}),

		TaskQueueWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: milvusNamespace, Subsystem: role,
			Name: "view_segment_queue_wait_ms", Help: "Time from admission to queue exit for each logical task, in milliseconds.",
			Buckets: subMsBuckets,
		}, []string{nodeIDLabelName, queryTypeLabelName, "outcome"}),

		StageQueueWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: milvusNamespace, Subsystem: role,
			Name: "view_request_queue_wait_ms", Help: "Maximum task queue wait per submitted stage, in milliseconds.",
			Buckets: subMsBuckets,
		}, []string{nodeIDLabelName, queryTypeLabelName}),

		TaskExecution: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: milvusNamespace, Subsystem: role,
			Name: "view_segment_execution_ms", Help: "Physical task execution duration in milliseconds.",
			Buckets: subMsBuckets,
		}, []string{nodeIDLabelName, queryTypeLabelName}),

		SearchGroupNQ: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: milvusNamespace,
				Subsystem: role,
				Name:      "search_group_nq",
				Help:      "Number of query vectors per search group. Legacy QueryNode samples once per request group; QueryView samples once per physical segment scan.",
				Buckets:   buckets,
			}, []string{
				nodeIDLabelName,
			}),

		SearchGroupProbes: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: milvusNamespace, Subsystem: role, Name: "view_search_group_probes",
			Help: "Pending search groups probed per physical segment dispatch.", Buckets: buckets,
		}, []string{nodeIDLabelName}),

		SearchGroupSize: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: milvusNamespace,
				Subsystem: role,
				Name:      "search_group_size",
				Help:      "Number of member searches per group. Legacy QueryNode samples once per request group; QueryView samples once per physical segment scan.",
				Buckets:   buckets,
			}, []string{
				nodeIDLabelName,
			}),
	}
}

func (m *SQSchedulerMetrics) register(registry *prometheus.Registry) {
	registry.MustRegister(m.PendingTasks, m.ActiveSlots, m.OpenHandles, m.TaskQueueWait, m.StageQueueWait, m.TaskExecution, m.SearchGroupNQ, m.SearchGroupSize, m.SearchGroupProbes)
}
