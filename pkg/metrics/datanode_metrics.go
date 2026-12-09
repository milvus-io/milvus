// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package metrics

import (
	"fmt"
	"sync"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var (
	DataNodeNumFlowGraphs = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "flowgraph_num",
			Help:      "number of flowgraphs",
		}, []string{
			nodeIDLabelName,
		})

	DataNodeConsumeMsgRowsCount = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "msg_rows_count",
			Help:      "count of rows consumed from msgStream",
		}, []string{
			nodeIDLabelName,
			msgTypeLabelName,
		})

	DataNodeFlushedSize = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "flushed_data_size",
			Help:      "byte size of data flushed to storage",
		}, []string{
			nodeIDLabelName,
			dataSourceLabelName,
			segmentLevelLabelName,
		})

	DataNodeWriteDataCount = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "write_data_count",
			Help:      "Number of insert rows or delete entries written by flush and compaction",
		}, []string{
			nodeIDLabelName,
			dataSourceLabelName,
			dataTypeLabelName,
			collectionIDLabelName,
		})

	DataNodeFlushedRows = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "flushed_data_rows",
			Help:      "num of rows flushed to storage",
		}, []string{
			nodeIDLabelName,
			dataSourceLabelName,
		})

	DataNodeNumProducers = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "producer_num",
			Help:      "number of producers",
		}, []string{
			nodeIDLabelName,
		})

	DataNodeConsumeTimeTickLag = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "consume_tt_lag_ms",
			Help:      "now time minus tt per physical channel",
		}, []string{
			nodeIDLabelName,
			msgTypeLabelName,
			collectionIDLabelName,
		}, collectionGaugeAggregateDisabled)

	DataNodeConsumeMsgCount = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "consume_msg_count",
			Help:      "count of consumed msg",
		}, []string{
			nodeIDLabelName,
			msgTypeLabelName,
			collectionIDLabelName,
		})

	DataNodeSave2StorageLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "save_latency",
			Help:      "latency of saving flush data to storage",
			Buckets:   []float64{0, 10, 100, 200, 400, 1000, 10000},
		}, []string{
			nodeIDLabelName,
			msgTypeLabelName,
		})

	DataNodeFlushBufferCount = prometheus.NewCounterVec( // TODO: arguably
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "flush_buffer_op_count",
			Help:      "count of flush buffer operations",
		}, []string{
			nodeIDLabelName,
			statusLabelName,
			segmentLevelLabelName,
		})

	DataNodeGrowingSourceSyncFailureCount = newCollectionVChannelGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "growing_source_sync_failure_count",
			Help:      "consecutive failure count of growing-source source sync",
		}, []string{
			nodeIDLabelName,
			collectionIDLabelName,
			channelNameLabelName,
		}, collectionGaugeAggregateDisabled)

	DataNodeAutoFlushBufferCount = prometheus.NewCounterVec( // TODO: arguably
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "autoflush_buffer_op_count",
			Help:      "count of auto flush buffer operations",
		}, []string{
			nodeIDLabelName,
			statusLabelName,
			segmentLevelLabelName,
		})

	DataNodeCompactionLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "compaction_latency",
			Help:      "Wall time of the complete Compact call in milliseconds by outcome",
			Buckets:   longTaskBuckets,
		}, []string{
			nodeIDLabelName,
			compactionTypeLabelName,
			statusLabelName,
		})

	DataNodeCompactionLatencyInQueue = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "compaction_latency_in_queue",
			Help:      "Milliseconds from compaction admission to worker start or queued cancellation",
			Buckets:   buckets,
		}, []string{
			nodeIDLabelName,
			compactionTypeLabelName,
			statusLabelName,
		})

	// DataNodeFlushReqCounter counts the num of calls of FlushSegments
	DataNodeFlushReqCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "flush_req_count",
			Help:      "count of flush request",
		}, []string{
			nodeIDLabelName,
			statusLabelName,
		})

	// DataNodeConsumeBytesCount counts the bytes DataNode consumed from message storage.
	DataNodeConsumeBytesCount = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "consume_bytes_count",
			Help:      "",
		}, []string{nodeIDLabelName, msgTypeLabelName})

	DataNodeForwardDeleteMsgTimeTaken = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "forward_delete_msg_time_taken_ms",
			Help:      "forward delete message time taken",
			Buckets:   buckets, // unit: ms
		}, []string{nodeIDLabelName})

	DataNodeFlowGraphBufferDataSize = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "fg_buffer_size",
			Help:      "the buffered data size of flow graph",
		}, []string{
			nodeIDLabelName,
			collectionIDLabelName,
		}, collectionGaugeAggregateSum)

	DataNodeMsgDispatcherTtLag = newVChannelGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "msg_dispatcher_tt_lag_ms",
			Help:      "time.Now() sub dispatcher's current consume time",
		}, []string{
			nodeIDLabelName,
			channelNameLabelName,
		}, collectionGaugeAggregateDisabled)

	DataNodeCompactionDeleteCount = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "compaction_delete_count",
			Help:      "Number of delete entries in compaction",
		}, []string{collectionIDLabelName})

	DataNodeCompactionMissingDeleteCount = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "compaction_missing_delete_count",
			Help:      "Number of missing deletes in compaction",
		}, []string{collectionIDLabelName})

	DataNodeCompactionStageLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "compaction_stage_latency",
			Help:      "latency of each compaction stage",
			Buckets:   longTaskBuckets,
		}, []string{
			nodeIDLabelName,
			compactionTypeLabelName,
			stageLabelName,
		})

	// index service metrics
	// unit second, from 1ms to 2hrs
	indexBucket = []float64{0.001, 0.1, 0.5, 1, 5, 10, 20, 50, 100, 250, 500, 1000, 3600, 5000, 10000}

	DataNodeBuildIndexTaskCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.IndexNodeRole,
			Name:      "index_task_count",
			Help:      "number of tasks that index node received",
		}, []string{nodeIDLabelName, statusLabelName})

	DataNodeLoadFieldLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.IndexNodeRole,
			Name:      "load_field_latency",
			Help:      "latency of loading the field data",
			Buckets:   indexBucket,
		}, []string{nodeIDLabelName})

	DataNodeDecodeFieldLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.IndexNodeRole,
			Name:      "decode_field_latency",
			Help:      "latency of decode field data",
			Buckets:   indexBucket,
		}, []string{nodeIDLabelName})

	DataNodeKnowhereBuildIndexLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.IndexNodeRole,
			Name:      "knowhere_build_index_latency",
			Help:      "latency of building the index by knowhere",
			Buckets:   indexBucket,
		}, []string{nodeIDLabelName})

	DataNodeEncodeIndexFileLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.IndexNodeRole,
			Name:      "encode_index_latency",
			Help:      "Index serialization and upload duration in seconds",
			Buckets:   indexBucket,
		}, []string{nodeIDLabelName})

	DataNodeSaveIndexFileLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.IndexNodeRole,
			Name:      "save_index_latency",
			Help:      "Post-upload index cleanup and file and task bookkeeping duration in seconds",
			Buckets:   indexBucket,
		}, []string{nodeIDLabelName})

	DataNodeIndexTaskLatencyInQueue = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.IndexNodeRole,
			Name:      "index_task_latency_in_queue",
			Help:      "Index build task queue wait in milliseconds",
			Buckets:   buckets,
		}, []string{nodeIDLabelName, statusLabelName})

	DataNodeBuildIndexLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.IndexNodeRole,
			Name:      "build_index_latency",
			Help:      "Elapsed seconds from index task construction to the end of the reported attempt, including queue time",
			Buckets:   indexBucket,
		}, []string{nodeIDLabelName, statusLabelName})

	DataNodeBuildJSONStatsLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.IndexNodeRole,
			Name:      "task_build_json_stats_latency",
			Help:      "JSON statistics build duration in seconds",
			Buckets:   indexBucket,
		}, []string{nodeIDLabelName})

	DataNodeBuildIndexExecutionSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace, Subsystem: typeutil.IndexNodeRole,
			Name:    "build_index_execution_seconds",
			Help:    "Time spent in index task Execute in seconds by build-step outcome, excluding queueing, input preparation and upload",
			Buckets: indexBucket,
		}, []string{nodeIDLabelName, statusLabelName})

	DataNodeSlot = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "slot",
			Help:      "number of available and used slot",
		}, []string{nodeIDLabelName, "type"})

	// DataNodeImportV3Tasks is the per-kind state distribution of the importv3
	// task manager (reshard, import, preimport), the node-level counterpart of
	// the V2 import task stats.
	DataNodeImportV3Tasks = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "import_v3_tasks",
			Help:      "number of import v3 tasks by kind and state",
		}, []string{nodeIDLabelName, "kind", "state"})

	// DataNodeImportV3TaskLatency splits a task's lifetime into the queue phase
	// (waiting for a free slot, the same shape as index_task_latency_in_queue)
	// and the run phase (Execute wall time).
	DataNodeImportV3TaskLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "import_v3_task_latency",
			Help:      "latency of import v3 tasks by kind and phase (queue/run)",
			Buckets:   indexBucket,
		}, []string{nodeIDLabelName, "kind", "phase"})

	// DataNodeImportV3SchedulerQueue reports the import V3 scheduler's backlog:
	// tasks waiting for a free slot and the slots they reserve. Queued slots
	// count toward used slots in QuerySlot, giving DataCoord backpressure.
	DataNodeImportV3SchedulerQueue = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "import_v3_scheduler_queue",
			Help:      "import v3 slot scheduler queue depth (tasks) and queued slots",
		}, []string{nodeIDLabelName, "type"})

	// DataNodeImportV3ReshardBytes counts the bytes one reshard run produces and
	// spills. type splits the logical (normalized decoded) input, the packed
	// writer's uncompressed output and the local spill volume, so write
	// amplification and spill pressure are readable from rate().
	DataNodeImportV3ReshardBytes = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "import_v3_reshard_bytes_count",
			Help:      "import v3 reshard bytes by kind (logical/written/spill)",
		}, []string{nodeIDLabelName, "type"})

	// DataNodeImportV3ReshardRows counts the rows one reshard run hashes, so
	// reshard throughput in rows is readable from rate(). It is node-level only:
	// a per-task or per-file label would be unbounded.
	DataNodeImportV3ReshardRows = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "import_v3_reshard_rows_count",
			Help:      "import v3 reshard rows hashed",
		}, []string{nodeIDLabelName})

	// DataNodeImportV3ReshardStageLatency splits a reshard run into its phases:
	// the routing side (read wait, routing cost, flush slot block), the detached
	// write side, the prepare stages and the per-fragment sort. The phases
	// overlap, so they are distributions to read individually, not a wall-clock
	// breakdown.
	DataNodeImportV3ReshardStageLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "import_v3_reshard_stage_latency",
			Help:      "latency of import v3 reshard phases",
			Buckets:   indexBucket,
		}, []string{nodeIDLabelName, "stage"})

	DataNodePKIndexCompactionRunning = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "pkindex_compaction_running",
			Help:      "number of primary key index compaction tasks running on the node",
		}, []string{nodeIDLabelName})

	DataNodeTaskResource = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataNodeRole,
			Name:      "task_resource",
			Help:      "total and available cpu (cores) and memory (bytes) for coordinator-dispatched tasks",
		}, []string{nodeIDLabelName, "type", "state"})
)

// DataNode pool metric descriptors (used by dataNodePoolMetricsCollector).
var (
	DataNodePoolCapacityDesc = prometheus.NewDesc(
		prometheus.BuildFQName(milvusNamespace, typeutil.DataNodeRole, "pool_capacity"),
		"Configured capacity (max goroutines) of the pool",
		[]string{nodeIDLabelName, poolNameLabelName}, nil)

	DataNodePoolActiveThreadsDesc = prometheus.NewDesc(
		prometheus.BuildFQName(milvusNamespace, typeutil.DataNodeRole, "pool_active_threads"),
		"Number of currently running goroutines in the pool",
		[]string{nodeIDLabelName, poolNameLabelName}, nil)

	DataNodePoolQueueDepthDesc = prometheus.NewDesc(
		prometheus.BuildFQName(milvusNamespace, typeutil.DataNodeRole, "pool_queue_depth"),
		"Number of tasks waiting in the pool queue",
		[]string{nodeIDLabelName, poolNameLabelName}, nil)
)

var (
	dataNodePoolCollectorNodeID    string
	dataNodePoolCollectorCollectFn func() []PoolStats
	dataNodePoolCollectorMu        sync.Mutex
)

// SetDataNodePoolCollectFn sets the callback used by the dataNodePoolMetricsCollector.
// Called from DataNode.Start() so pool thread-count is exported the same way as QueryNode.
func SetDataNodePoolCollectFn(nodeID string, fn func() []PoolStats) {
	dataNodePoolCollectorMu.Lock()
	defer dataNodePoolCollectorMu.Unlock()
	dataNodePoolCollectorNodeID = nodeID
	dataNodePoolCollectorCollectFn = fn
}

// dataNodePoolMetricsCollector implements prometheus.Collector using the pull model.
type dataNodePoolMetricsCollector struct{}

func (c *dataNodePoolMetricsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- DataNodePoolCapacityDesc
	ch <- DataNodePoolActiveThreadsDesc
	ch <- DataNodePoolQueueDepthDesc
}

func (c *dataNodePoolMetricsCollector) Collect(ch chan<- prometheus.Metric) {
	dataNodePoolCollectorMu.Lock()
	fn := dataNodePoolCollectorCollectFn
	nodeID := dataNodePoolCollectorNodeID
	dataNodePoolCollectorMu.Unlock()

	if fn == nil {
		return
	}
	for _, s := range fn() {
		ch <- prometheus.MustNewConstMetric(DataNodePoolCapacityDesc, prometheus.GaugeValue, float64(s.Cap), nodeID, s.Name)
		ch <- prometheus.MustNewConstMetric(DataNodePoolActiveThreadsDesc, prometheus.GaugeValue, float64(s.Running), nodeID, s.Name)
		ch <- prometheus.MustNewConstMetric(DataNodePoolQueueDepthDesc, prometheus.GaugeValue, float64(s.Waiting), nodeID, s.Name)
	}
}

var registerDNOnce sync.Once

// RegisterDataNode registers DataNode metrics
func RegisterDataNode(registry *prometheus.Registry) {
	registerDNOnce.Do(func() {
		registerDataNodeOnce(registry)
	})
}

// registerDataNodeOnce registers DataNode metrics
func registerDataNodeOnce(registry *prometheus.Registry) {
	registry.MustRegister(DataNodeNumFlowGraphs)
	// input related
	registry.MustRegister(DataNodeConsumeMsgRowsCount)
	registry.MustRegister(DataNodeConsumeTimeTickLag)
	registry.MustRegister(DataNodeMsgDispatcherTtLag)
	registry.MustRegister(DataNodeConsumeMsgCount)
	registry.MustRegister(DataNodeConsumeBytesCount)
	// in memory
	registry.MustRegister(DataNodeFlowGraphBufferDataSize)
	// output related
	registry.MustRegister(DataNodeAutoFlushBufferCount)
	registry.MustRegister(DataNodeSave2StorageLatency)
	registry.MustRegister(DataNodeFlushBufferCount)
	registry.MustRegister(DataNodeGrowingSourceSyncFailureCount)
	registry.MustRegister(DataNodeFlushReqCounter)
	registry.MustRegister(DataNodeFlushedSize)
	registry.MustRegister(DataNodeFlushedRows)
	registry.MustRegister(DataNodeWriteDataCount)
	// compaction related
	registry.MustRegister(DataNodeCompactionLatency)
	registry.MustRegister(DataNodeCompactionLatencyInQueue)
	registry.MustRegister(DataNodeCompactionDeleteCount)
	registry.MustRegister(DataNodeCompactionMissingDeleteCount)
	registry.MustRegister(DataNodeCompactionStageLatency)
	// deprecated metrics
	registry.MustRegister(DataNodeForwardDeleteMsgTimeTaken)
	registry.MustRegister(DataNodeNumProducers)

	// index metrics
	registry.MustRegister(DataNodeBuildIndexTaskCounter)
	registry.MustRegister(DataNodeLoadFieldLatency)
	registry.MustRegister(DataNodeDecodeFieldLatency)
	registry.MustRegister(DataNodeKnowhereBuildIndexLatency)
	registry.MustRegister(DataNodeEncodeIndexFileLatency)
	registry.MustRegister(DataNodeSaveIndexFileLatency)
	registry.MustRegister(DataNodeIndexTaskLatencyInQueue)
	registry.MustRegister(DataNodeBuildIndexLatency)
	registry.MustRegister(DataNodeBuildIndexExecutionSeconds)
	registry.MustRegister(DataNodeBuildJSONStatsLatency)
	registry.MustRegister(DataNodeSlot)
	registry.MustRegister(DataNodeImportV3Tasks)
	registry.MustRegister(DataNodeImportV3TaskLatency)
	registry.MustRegister(DataNodeImportV3SchedulerQueue)
	registry.MustRegister(DataNodeImportV3ReshardBytes)
	registry.MustRegister(DataNodeImportV3ReshardRows)
	registry.MustRegister(DataNodeImportV3ReshardStageLatency)
	registry.MustRegister(DataNodePKIndexCompactionRunning)

	registry.MustRegister(DataNodeTaskResource)
	registry.MustRegister(&dataNodePoolMetricsCollector{})
	// DataNode runs the C++ core (index build / analyze via cgo), so it produces
	// segcore errors too; register the cgo metrics here so UnmappedSegcoreCodeTotal
	// (and the other cgo metrics) are scrapeable on a dedicated DataNode, not only
	// on QueryNode. RegisterCGOMetrics is guarded by sync.Once, so a shared-registry
	// process (standalone) registers them exactly once.
	RegisterCGOMetrics(registry)
	RegisterLoggingMetrics(registry)
}

func CleanupDataNodeCollectionMetrics(nodeID int64, collectionID int64, channel string) {
	// The InputNode owns the collection-level AllLabel metrics. They are
	// deleted when the last InputNode using the cached handles is closed.
	for _, label := range []string{DeleteLabel, InsertLabel} {
		DataNodeConsumeMsgCount.
			Delete(
				prometheus.Labels{
					nodeIDLabelName:       fmt.Sprint(nodeID),
					msgTypeLabelName:      label,
					collectionIDLabelName: fmt.Sprint(collectionID),
				})
	}

	DataNodeFlowGraphBufferDataSize.Delete(prometheus.Labels{
		nodeIDLabelName:       fmt.Sprint(nodeID),
		collectionIDLabelName: fmt.Sprint(collectionID),
	})

	DataNodeCompactionDeleteCount.Delete(prometheus.Labels{
		collectionIDLabelName: fmt.Sprint(collectionID),
	})

	DataNodeCompactionMissingDeleteCount.Delete(prometheus.Labels{
		collectionIDLabelName: fmt.Sprint(collectionID),
	})
}

// CleanupDataNodeWriteMetrics removes this node's write counters for a dropped collection.
func CleanupDataNodeWriteMetrics(nodeID, collectionID int64) {
	DataNodeWriteDataCount.DeletePartialMatch(prometheus.Labels{
		nodeIDLabelName:       fmt.Sprint(nodeID),
		collectionIDLabelName: fmt.Sprint(collectionID),
	})
}

func CleanupDataNodeCompactionMetrics(nodeID int64) {
	nodeIDLabel := fmt.Sprint(nodeID)
	DataNodeWriteDataCount.DeletePartialMatch(prometheus.Labels{
		nodeIDLabelName:     nodeIDLabel,
		dataSourceLabelName: CompactionDataSourceLabel,
	})
	DataNodeCompactionLatency.DeletePartialMatch(prometheus.Labels{
		nodeIDLabelName: nodeIDLabel,
	})
	DataNodeCompactionLatencyInQueue.DeletePartialMatch(prometheus.Labels{
		nodeIDLabelName: nodeIDLabel,
	})
	DataNodeCompactionStageLatency.DeletePartialMatch(prometheus.Labels{
		nodeIDLabelName: nodeIDLabel,
	})
}
