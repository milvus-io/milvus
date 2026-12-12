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
	FirstDispatch     *prometheus.HistogramVec
	HandleStall       *prometheus.HistogramVec
	Dispatch          *prometheus.CounterVec
	Rejections        *prometheus.CounterVec
	Live              *SQSchedulerGauges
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
		Live: newSQSchedulerGauges(role),
		FirstDispatch: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: milvusNamespace, Subsystem: role, Name: "view_handle_first_dispatch_ms",
			Help: "Milliseconds from first enqueue to first dispatch or earlier exit per handle.", Buckets: subMsBuckets,
		}, []string{nodeIDLabelName, "outcome"}),

		HandleStall: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: milvusNamespace, Subsystem: role, Name: "view_handle_stall_ms",
			Help: "Cumulative milliseconds ready with no members in flight per started handle.", Buckets: subMsBuckets,
		}, []string{nodeIDLabelName}),

		Dispatch: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: milvusNamespace, Subsystem: role, Name: "view_scheduler_dispatch_total",
			Help: "Physical dispatches by primary resource and selection reason.",
		}, []string{nodeIDLabelName, "resource", "reason"}),

		Rejections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: milvusNamespace, Subsystem: role, Name: "view_request_rejections_total",
			Help: "Requests rejected at admission or on queue budget exhaustion.",
		}, []string{nodeIDLabelName, "reason"}),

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
	registry.MustRegister(m.Live, m.FirstDispatch, m.HandleStall, m.Dispatch, m.Rejections)
	registry.MustRegister(m.PendingTasks, m.ActiveSlots, m.OpenHandles, m.TaskQueueWait, m.StageQueueWait, m.TaskExecution, m.SearchGroupNQ, m.SearchGroupSize, m.SearchGroupProbes)
}

// SQSchedulerSnapshot holds one worker's live gauges. Resource arrays use CPU, GPU order.
type SQSchedulerSnapshot struct {
	NodeID                          string
	TotalLimit, GPULimit, GPUActive int
	Waiting, Started                [2]int
	OldestStallSeconds              [2]float64
}

type SQSchedulerSource interface {
	SchedulerSnapshot() SQSchedulerSnapshot
}

// SQSchedulerGauges is registered once per role, independently of scheduler lifetimes.
type SQSchedulerGauges struct {
	Sources              typeutil.ConcurrentSet[SQSchedulerSource]
	slots, ready, oldest *prometheus.Desc
}

func newSQSchedulerGauges(role string) *SQSchedulerGauges {
	desc := func(name, help string, labels ...string) *prometheus.Desc {
		return prometheus.NewDesc(prometheus.BuildFQName(milvusNamespace, role, name), help, append([]string{nodeIDLabelName}, labels...), nil)
	}
	return &SQSchedulerGauges{
		slots:  desc("view_scheduler_slots", "Effective execution limits and occupied GPU slots.", "pool", "state"),
		ready:  desc("view_ready_handles", "Handles with ready work in each dispatch heap.", "resource", "state"),
		oldest: desc("view_oldest_stall_seconds", "Age of the oldest ongoing handle stall by ready resource.", "resource"),
	}
}

func (g *SQSchedulerGauges) Describe(ch chan<- *prometheus.Desc) {
	ch <- g.slots
	ch <- g.ready
	ch <- g.oldest
}

func (g *SQSchedulerGauges) Collect(ch chan<- prometheus.Metric) {
	// Resolve IDs at scrape time. Coalesce overlapping lifetimes during replacement.
	// No scheduler lock is held while sending to Prometheus.
	nodes := make(map[string]SQSchedulerSnapshot)
	for _, source := range g.Sources.Collect() {
		s := source.SchedulerSnapshot()
		n := nodes[s.NodeID]
		n.TotalLimit += s.TotalLimit
		n.GPULimit += s.GPULimit
		n.GPUActive += s.GPUActive
		for i := range s.Waiting {
			n.Waiting[i] += s.Waiting[i]
			n.Started[i] += s.Started[i]
			n.OldestStallSeconds[i] = max(n.OldestStallSeconds[i], s.OldestStallSeconds[i])
		}
		nodes[s.NodeID] = n
	}
	for id, n := range nodes {
		ch <- prometheus.MustNewConstMetric(g.slots, prometheus.GaugeValue, float64(n.TotalLimit), id, "total", "limit")
		ch <- prometheus.MustNewConstMetric(g.slots, prometheus.GaugeValue, float64(n.GPULimit), id, "gpu", "limit")
		ch <- prometheus.MustNewConstMetric(g.slots, prometheus.GaugeValue, float64(n.GPUActive), id, "gpu", "active")
		for i, resource := range [...]string{"cpu", "gpu"} {
			ch <- prometheus.MustNewConstMetric(g.ready, prometheus.GaugeValue, float64(n.Waiting[i]), id, resource, "waiting")
			ch <- prometheus.MustNewConstMetric(g.ready, prometheus.GaugeValue, float64(n.Started[i]), id, resource, "started")
			ch <- prometheus.MustNewConstMetric(g.oldest, prometheus.GaugeValue, n.OldestStallSeconds[i], id, resource)
		}
	}
}
