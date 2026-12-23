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

	"github.com/prometheus/client_golang/prometheus"

	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	InsertFileLabel          = "insert_file"
	DeleteFileLabel          = "delete_file"
	StatFileLabel            = "stat_file"
	IndexFileLabel           = "index_file"
	segmentFileTypeLabelName = "segment_file_type"
	quantileLabelName        = "quantile"
)

var (
	// DataCoordNumDataNodes records the num of data nodes managed by DataCoord.
	DataCoordNumDataNodes = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "datanode_num",
			Help:      "number of data nodes",
		}, []string{})

	DataCoordNumSegments = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "segment_num",
			Help:      "number of segments",
		}, []string{
			segmentStateLabelName,
			segmentLevelLabelName,
			segmentIsSortedLabelName,
			segmentStorageVersionLabelName,
			segmentFormatLabelName,
		})

	// DataCoordCollectionNum records the num of collections managed by DataCoord.
	DataCoordNumCollections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "collection_num",
			Help:      "number of collections",
		}, []string{})

	DataCoordSizeStoredL0Segment = newCollectionHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "store_level0_segment_size",
			Help:      "stored l0 segment size",
			Buckets:   buckets,
		}, []string{
			collectionIDLabelName,
		})

	DataCoordL0DeleteEntriesNum = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "l0_delete_entries_num",
			Help:      "Delete entries number of Level zero segment",
		}, []string{
			databaseLabelName,
			collectionIDLabelName,
		}, collectionGaugeAggregateSum)

	DataCoordL0DeltalogFileNum = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "l0_deltalog_file_num",
			Help:      "total deltalog file count of Level zero segments",
		}, []string{
			databaseLabelName,
			collectionIDLabelName,
		}, collectionGaugeAggregateSum)

	// DataCoordSegmentDeltalogFileCount publishes summary-style quantiles
	// (0.5/0.9/0.99/1.0) of the per-segment deltalog file count over healthy
	// FLUSHED non-L0 segments, split by segment_level, recomputed exactly on
	// each metrics refresh round. The two single-compaction paths that call
	// hasTooManyDeletions each cover one level (auto-compaction filters to L2,
	// manual filters to L1), so the distributions are kept per level rather than
	// blended. It approximates — not exactly equals — the candidate population:
	// transient/stable candidacy predicates (isCompacting, IsSorted, IsInvisible,
	// compaction-protected) are not applied here.
	// Compare against dataCoord.compaction.single.deltalog.maxnum: the 1.0
	// quantile shows how close the dirtiest segment is to triggering a
	// delete-driven compaction, while p50/p90 rising toward the threshold
	// reveals a same-batch cohort building up toward a synchronized
	// compaction wave (a lone dirty segment leaves them unmoved).
	// Quantiles do not add up across collections, so aggregate mode suppresses
	// this gauge and the two below.
	DataCoordSegmentDeltalogFileCount = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "segment_deltalog_file_count",
			Help: "quantiles (0.5/0.9/0.99/1.0) of deltalog file count over healthy flushed " +
				"non-L0 segments, by segment_level; compare against dataCoord.compaction.single.deltalog.maxnum",
		}, []string{
			databaseLabelName,
			collectionIDLabelName,
			segmentLevelLabelName,
			quantileLabelName,
		}, collectionGaugeAggregateDisabled)

	DataCoordSegmentDeltalogSize = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "segment_deltalog_size",
			Help: "quantiles (0.5/0.9/0.99/1.0) of accumulated deltalog size in bytes over " +
				"healthy flushed non-L0 segments, by segment_level; compare against " +
				"dataCoord.compaction.single.deltalog.maxsize (the varchar-PK trigger dimension)",
		}, []string{
			databaseLabelName,
			collectionIDLabelName,
			segmentLevelLabelName,
			quantileLabelName,
		}, collectionGaugeAggregateDisabled)

	DataCoordSegmentDeletedRowsRatio = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "segment_deleted_rows_ratio",
			Help: "quantiles (0.5/0.9/0.99/1.0) of deleted-rows/total-rows ratio over healthy " +
				"flushed non-L0 segments, by segment_level; compare against dataCoord.compaction.single.ratio.threshold. " +
				"May exceed 1.0 (deltalog entries count repeated deletes of the same PK); " +
				"zero-row segments are excluded",
		}, []string{
			databaseLabelName,
			collectionIDLabelName,
			segmentLevelLabelName,
			quantileLabelName,
		}, collectionGaugeAggregateDisabled)

	// DataCoordNumStoredRows all metrics will be cleaned up after removing matched collectionID and
	// segment state labels in CleanupDataCoordNumStoredRows method.
	DataCoordNumStoredRows = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "stored_rows_num",
			Help:      "number of stored rows of healthy segment",
		}, []string{
			databaseLabelName,
			collectionIDLabelName,
			collectionName,
			segmentStateLabelName,
		}, collectionGaugeAggregateSum)

	DataCoordBulkVectors = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "bulk_insert_vectors_count",
			Help:      "counter of vectors successfully bulk inserted",
		}, []string{
			databaseLabelName,
			collectionIDLabelName,
		})

	DataCoordConsumeDataNodeTimeTickLag = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "consume_datanode_tt_lag_ms",
			Help:      "now time minus tt per physical channel",
		}, []string{
			nodeIDLabelName,
			channelNameLabelName,
		})

	DataCoordCheckpointUnixSeconds = newVChannelGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "channel_checkpoint_unix_seconds",
			Help:      "channel checkpoint timestamp in unix seconds",
		}, []string{
			nodeIDLabelName,
			channelNameLabelName,
		}, collectionGaugeAggregateDisabled)

	DataCoordStoredBinlogSize = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "stored_binlog_size",
			Help:      "binlog size of healthy segments",
		}, []string{
			databaseLabelName,
			collectionIDLabelName,
			segmentStateLabelName,
		}, collectionGaugeAggregateSum)
	DataCoordSegmentBinLogFileCount = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "segment_binlog_file_count",
			Help:      "number of binlog files for each segment",
		}, []string{
			collectionIDLabelName,
		}, collectionGaugeAggregateSum)

	DataCoordStoredIndexFilesSize = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "stored_index_files_size",
			Help:      "index files size of the segments",
		}, []string{
			databaseLabelName,
			collectionName,
			collectionIDLabelName,
		}, collectionGaugeAggregateDisabled)

	DataCoordDmlChannelNum = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "watched_dml_chanel_num",
			Help:      "the num of dml channel watched by datanode",
		}, []string{
			nodeIDLabelName,
		})

	DataCoordCompactedSegmentSize = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "compacted_segment_size",
			Help:      "the segment size of compacted segment",
			Buckets:   sizeBuckets,
		}, []string{})

	DataCoordCompactionTaskNum = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "compaction_task_num",
			Help:      "Number of compaction tasks currently",
		}, []string{
			nodeIDLabelName,
			compactionTypeLabelName,
			statusLabelName,
		})

	DataCoordPKIndexCompactionTaskNum = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "pkindex_compaction_task_num",
			Help:      "number of primary key index compaction tasks in flight",
		})

	DataCoordPKIndexCompactionTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "pkindex_compaction_total",
			Help:      "number of primary key index compactions that ended, by rule and result",
		}, []string{"rule", "result"})

	DataCoordPKIndexCompactionBytes = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "pkindex_compaction_bytes_total",
			Help:      "bytes of primary key index tables that compactions read (in) and wrote (out)",
		}, []string{"direction"})

	DataCoordCompactionLatency = newVChannelHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "compaction_latency",
			Help:      "latency of compaction operation",
			Buckets:   longTaskBuckets,
		}, []string{
			isVectorFieldLabelName,
			channelNameLabelName,
			compactionTypeLabelName,
			stageLabelName,
		})

	ImportLogicalWriteBytesFallbacks = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "import_logical_write_bytes_fallbacks_total",
			Help:      "number of imports that persisted zero logical bytes due to unavailable sizes",
		}, []string{reasonLabelName, jobVersionLabelName})

	ImportJobLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "import_job_latency",
			Help:      "latency of import job",
			Buckets:   longTaskBuckets,
		}, []string{
			importStageLabelName,
			jobVersionLabelName,
		})

	ImportTaskLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "import_task_latency",
			Help:      "latency of import task",
			Buckets:   longTaskBuckets,
		}, []string{
			importStageLabelName,
			TaskTypeLabel,
		})

	FlushedSegmentFileNum = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "flushed_segment_file_num",
			Help:      "the num of files for flushed segment",
			Buckets:   buckets,
		}, []string{segmentFileTypeLabelName})

	/* garbage collector related metrics */

	// GarbageCollectorFileScanDuration metrics for gc scan storage files.
	GarbageCollectorFileScanDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "gc_file_scan_duration",
			Help:      "duration of scan file in storage while garbage collecting (in milliseconds)",
			Buckets:   longTaskBuckets,
		}, []string{nodeIDLabelName, segmentFileTypeLabelName})

	GarbageCollectorRunCount = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "gc_run_count",
			Help:      "garbage collection running count",
		}, []string{nodeIDLabelName})

	GarbageCollectorInvalidManifestCount = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "gc_invalid_manifest_count",
			Help:      "number of times garbage collection is blocked by an invalid segment manifest index entry",
		}, []string{nodeIDLabelName})

	/* hard to implement, commented now
	DataCoordSegmentSizeRatio = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "segment_size_ratio",
			Help:      "size ratio compared to the configuration size",
			Buckets:   prometheus.LinearBuckets(0.0, 0.1, 15),
		}, []string{})

	DataCoordSegmentFlushDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "segment_flush_duration",
			Help:      "time spent on each segment flush",
			Buckets:   []float64{0.1, 0.5, 1, 5, 10, 20, 50, 100, 250, 500, 1000, 3600, 5000, 10000}, // unit seconds
		}, []string{})

	DataCoordCompactDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "segment_compact_duration",
			Help:      "time spent on each segment flush",
			Buckets:   []float64{0.1, 0.5, 1, 5, 10, 20, 50, 100, 250, 500, 1000, 3600, 5000, 10000}, // unit seconds
		}, []string{})

	DataCoordCompactLoad = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "compaction_load",
			Help:      "Information on the input and output of compaction",
		}, []string{})

	*/

	// IndexRequestCounter records the number of the index requests.
	IndexRequestCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "index_req_count",
			Help:      "number of building index requests ",
		}, []string{statusLabelName})

	// IndexTaskNum records the number of index tasks of each type.
	// Deprecated: please ues TaskNum after v2.5.5.
	IndexTaskNum = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "index_task_count",
			Help:      "number of index tasks of each type",
		}, []string{collectionIDLabelName, indexTaskStatusLabelName}, collectionGaugeAggregateDisabled)

	// IndexNodeNum records the number of IndexNodes managed by IndexCoord.
	IndexNodeNum = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "index_node_num",
			Help:      "number of IndexNodes managed by IndexCoord",
		}, []string{})

	ImportJobs = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "import_jobs",
			Help:      "the import jobs grouping by state",
		}, []string{"import_state", jobVersionLabelName})

	ImportTasks = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "import_tasks",
			Help:      "the import tasks grouping by type and state",
		}, []string{"task_type", "import_state"})

	CopySegmentJobs = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "copy_segment_jobs",
			Help:      "the copy segment jobs grouping by state",
		}, []string{TaskStateLabel})

	CopySegmentTasks = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "copy_segment_tasks",
			Help:      "the copy segment tasks grouping by type and state",
		}, []string{TaskStateLabel})

	CopySegmentTaskLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "copy_segment_task_latency",
			Help:      "latency of copy segment task by stage (pending, copying)",
			Buckets:   longTaskBuckets,
		}, []string{
			stageLabelName,
		})

	CopySegmentJobLatency = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "copy_segment_job_latency",
			Help:      "total latency of copy segment job from creation to completion",
			Buckets:   longTaskBuckets,
		})

	DataCoordTaskExecuteLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "task_execute_max_latency",
			Help:      "latency of task execute operation",
			Buckets:   longTaskBuckets,
		}, []string{
			TaskTypeLabel,
			statusLabelName,
		})

	// IndexStatsTaskNum records the number of tasks of each type.
	IndexStatsTaskNum = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "task_count",
			Help:      "number of index tasks of each type",
		}, []string{TaskTypeLabel, TaskStateLabel})

	// TaskVersion records the version of task(retry times of task).
	TaskVersion = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "task_version",
			Help:      "version of task",
			Buckets:   buckets,
		}, []string{
			TaskTypeLabel,
		})

	TaskNumInGlobalScheduler = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "task_num_in_scheduler",
			Help:      "number of tasks in global scheduler",
		}, []string{TaskTypeLabel, TaskStateLabel})

	DataCoordSnapshotCount = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "snapshot_count",
			Help:      "number of snapshots visible to ListSnapshots",
		}, []string{collectionIDLabelName}, collectionGaugeAggregateSum)

	DataCoordSnapshotCreateDuration = newCollectionHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "snapshot_create_duration_seconds",
			Help:      "duration of DataCoord CreateSnapshot requests for valid collections, in seconds",
			Buckets:   prometheus.ExponentialBuckets(0.001, 2, 22),
		}, []string{collectionIDLabelName, statusLabelName})

	// DataCoordSnapshotActivePins records the number of active (un-expired) pins
	// held on source snapshots — primarily by restore jobs. Lets operators see
	// which snapshots are currently protected from drop, flag drift vs. active
	// CopySegmentJob count, and spot TTL expiry approaching for long-running restores.
	DataCoordSnapshotActivePins = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "snapshot_active_pins",
			Help:      "number of active (un-expired) pins on a given source snapshot",
		}, []string{collectionIDLabelName, "snapshot_name"}, collectionGaugeAggregateDisabled)

	DataCoordSnapshotExportActiveJobs = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "snapshot_export_active_jobs",
			Help:      "number of snapshot export jobs currently executing",
		})

	DataCoordSnapshotExportTerminalJobs = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "snapshot_export_terminal_jobs_total",
			Help:      "number of snapshot export jobs that reached a terminal state",
		}, []string{statusLabelName})

	// DataCoordManifestIndexBackfillPending is the number of historical
	// finished StorageV3 SegmentIndex catalog rows still eligible to move into
	// segment manifests. The scan recomputes it from in-memory durable-placement
	// state on every tick.
	DataCoordManifestIndexBackfillPending = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "manifest_index_backfill_pending_records",
			Help:      "number of finished StorageV3 segment index catalog records waiting to move into segment manifests",
		})

	// DataCoordManifestIndexBackfillRecords counts individual record migration
	// attempts. A persistently increasing failed label means the optional
	// migration is not converging; stale and skipped are self-healing races.
	DataCoordManifestIndexBackfillRecords = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "manifest_index_backfill_records_total",
			Help:      "number of segment index catalog records handled by manifest backfill, by outcome",
		}, []string{statusLabelName})

	DataCoordSnapshotExportJobLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "snapshot_export_job_latency",
			Help:      "total latency of snapshot export jobs in milliseconds",
			Buckets:   longTaskBuckets,
		}, []string{statusLabelName})

	/* cluster index ledger, dual-queue shuffle, 4-step refresh & GC metrics */

	ClusterOpenBatchDeltaFiles = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_open_batch_delta_files",
			Help:      "number of pending CompactionDelta Parquet files in open_batch across cluster scopes",
		}, []string{})

	ClusterOpenBatchChangedRows = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_open_batch_changed_rows",
			Help:      "number of accumulated changed physical rows in open_batch across cluster scopes",
		}, []string{})

	ClusterRefreshAccumulatedFilesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_refresh_accumulated_files_total",
			Help:      "total number of CompactionDelta Parquet files consumed by ClusterStatsRefresh",
		}, []string{})

	ClusterRefreshCutoverLockDurationUs = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_refresh_cutover_lock_duration_us",
			Help:      "duration in microseconds of the open_batch -> sealed_batch cutover lock",
			Buckets:   []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000},
		}, []string{})

	ClusterInflightMinVersion = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_inflight_min_version",
			Help:      "minimum in-flight cluster snapshot version across active scopes",
		}, []string{})

	ClusterL1ShuffleInflightTasks = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_l1_shuffle_inflight_tasks",
			Help:      "number of in-flight L1 ClusterShuffleCompaction tasks",
		}, []string{})

	ClusterL1ShuffleIngestedRowsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_l1_shuffle_ingested_rows_total",
			Help:      "total rows ingested from L1 into L2 by L1 ClusterShuffleCompaction",
		}, []string{})

	ClusterL2ShuffleInflightTasks = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_l2_shuffle_inflight_tasks",
			Help:      "number of in-flight L2 ClusterShuffleCompaction tasks",
		}, []string{})

	ClusterL2ShufflePendingGroups = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_l2_shuffle_pending_groups",
			Help:      "number of cluster groups pending L2 ClusterShuffleCompaction",
		}, []string{})

	ClusterL2ShuffleSwitchedRowsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_l2_shuffle_switched_rows_total",
			Help:      "total rows switched by L2 ClusterShuffleCompaction",
		}, []string{})

	ClusterRefreshTriggerTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_refresh_trigger_total",
			Help:      "total number of ClusterStatsRefresh triggers by reason",
		}, []string{"reason"})

	ClusterRefreshPublishTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_refresh_publish_total",
			Help:      "total number of published ClusterStatsRefresh operations by op type",
		}, []string{"op"})

	ClusterDrainingGroupsCount = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_draining_groups_count",
			Help:      "number of cluster groups currently draining (disable_version > 0)",
		}, []string{})

	ClusterProtectedLineageItemsCount = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_protected_lineage_items_count",
			Help:      "number of cluster groups carrying active lineage protection (from_group_ids non-empty)",
		}, []string{})

	ClusterGCReclaimedObjectsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.DataCoordRole,
			Name:      "cluster_gc_reclaimed_objects_total",
			Help:      "total number of reclaimed cluster storage objects by domain (snapshot|delta)",
		}, []string{"domain"})
)

// RegisterDataCoord registers DataCoord metrics
func RegisterDataCoord(registry *prometheus.Registry) {
	registry.MustRegister(DataCoordQuotaCacheWork, DataCoordQuotaCachePending)
	registry.MustRegister(DataCoordNumDataNodes)
	registry.MustRegister(DataCoordNumSegments)
	registry.MustRegister(DataCoordNumCollections)
	registry.MustRegister(DataCoordNumStoredRows)
	registry.MustRegister(DataCoordBulkVectors)
	registry.MustRegister(DataCoordConsumeDataNodeTimeTickLag)
	registry.MustRegister(DataCoordCheckpointUnixSeconds)
	registry.MustRegister(DataCoordStoredBinlogSize)
	registry.MustRegister(DataCoordStoredIndexFilesSize)
	registry.MustRegister(DataCoordSegmentBinLogFileCount)
	registry.MustRegister(DataCoordDmlChannelNum)
	registry.MustRegister(DataCoordCompactedSegmentSize)
	registry.MustRegister(DataCoordCompactionTaskNum)
	registry.MustRegister(DataCoordCompactionLatency)
	registry.MustRegister(DataCoordPKIndexCompactionTaskNum)
	registry.MustRegister(DataCoordPKIndexCompactionTotal)
	registry.MustRegister(DataCoordPKIndexCompactionBytes)
	registry.MustRegister(ImportLogicalWriteBytesFallbacks)
	registry.MustRegister(ImportJobLatency)
	registry.MustRegister(ImportTaskLatency)
	registry.MustRegister(DataCoordSizeStoredL0Segment)
	registry.MustRegister(DataCoordL0DeleteEntriesNum)
	registry.MustRegister(DataCoordL0DeltalogFileNum)
	registry.MustRegister(DataCoordSegmentDeltalogFileCount)
	registry.MustRegister(DataCoordSegmentDeltalogSize)
	registry.MustRegister(DataCoordSegmentDeletedRowsRatio)
	registry.MustRegister(FlushedSegmentFileNum)
	registry.MustRegister(IndexRequestCounter)
	registry.MustRegister(IndexTaskNum)
	registry.MustRegister(IndexNodeNum)
	registry.MustRegister(ImportJobs)
	registry.MustRegister(ImportTasks)
	registry.MustRegister(CopySegmentJobs)
	registry.MustRegister(CopySegmentTasks)
	registry.MustRegister(CopySegmentTaskLatency)
	registry.MustRegister(CopySegmentJobLatency)
	registry.MustRegister(GarbageCollectorFileScanDuration)
	registry.MustRegister(GarbageCollectorRunCount)
	registry.MustRegister(GarbageCollectorInvalidManifestCount)
	registry.MustRegister(DataCoordTaskExecuteLatency)
	registry.MustRegister(IndexStatsTaskNum)
	registry.MustRegister(TaskVersion)
	registry.MustRegister(TaskNumInGlobalScheduler)
	registry.MustRegister(DataCoordSnapshotCount)
	registry.MustRegister(DataCoordSnapshotCreateDuration)
	registry.MustRegister(DataCoordSnapshotActivePins)
	registry.MustRegister(DataCoordSnapshotExportActiveJobs)
	registry.MustRegister(DataCoordSnapshotExportTerminalJobs)
	registry.MustRegister(DataCoordSnapshotExportJobLatency)
	registry.MustRegister(DataCoordManifestIndexBackfillPending)
	registry.MustRegister(DataCoordManifestIndexBackfillRecords)
	registry.MustRegister(ClusterOpenBatchDeltaFiles)
	registry.MustRegister(ClusterOpenBatchChangedRows)
	registry.MustRegister(ClusterRefreshAccumulatedFilesTotal)
	registry.MustRegister(ClusterRefreshCutoverLockDurationUs)
	registry.MustRegister(ClusterInflightMinVersion)
	registry.MustRegister(ClusterL1ShuffleInflightTasks)
	registry.MustRegister(ClusterL1ShuffleIngestedRowsTotal)
	registry.MustRegister(ClusterL2ShuffleInflightTasks)
	registry.MustRegister(ClusterL2ShufflePendingGroups)
	registry.MustRegister(ClusterL2ShuffleSwitchedRowsTotal)
	registry.MustRegister(ClusterRefreshTriggerTotal)
	registry.MustRegister(ClusterRefreshPublishTotal)
	registry.MustRegister(ClusterDrainingGroupsCount)
	registry.MustRegister(ClusterProtectedLineageItemsCount)
	registry.MustRegister(ClusterGCReclaimedObjectsTotal)
	registerStreamingCoord(registry)
}

func CleanupDataCoordWithCollectionID(collectionID int64) {
	IndexTaskNum.DeletePartialMatch(prometheus.Labels{
		collectionIDLabelName: fmt.Sprint(collectionID),
	})
	DataCoordNumStoredRows.DeletePartialMatch(prometheus.Labels{
		collectionIDLabelName: fmt.Sprint(collectionID),
	})
	DataCoordBulkVectors.DeletePartialMatch(prometheus.Labels{
		collectionIDLabelName: fmt.Sprint(collectionID),
	})
	DataCoordSegmentBinLogFileCount.DeletePartialMatch(prometheus.Labels{
		collectionIDLabelName: fmt.Sprint(collectionID),
	})
	DataCoordStoredBinlogSize.DeletePartialMatch(prometheus.Labels{
		collectionIDLabelName: fmt.Sprint(collectionID),
	})
	DataCoordStoredIndexFilesSize.DeletePartialMatch(prometheus.Labels{
		collectionIDLabelName: fmt.Sprint(collectionID),
	})
	DataCoordSizeStoredL0Segment.Delete(prometheus.Labels{
		collectionIDLabelName: fmt.Sprint(collectionID),
	})
	DataCoordL0DeleteEntriesNum.DeletePartialMatch(prometheus.Labels{
		collectionIDLabelName: fmt.Sprint(collectionID),
	})
	DataCoordSnapshotCreateDuration.DeletePartialMatch(prometheus.Labels{
		collectionIDLabelName: fmt.Sprint(collectionID),
	})
	CleanupDataCoordDeltalogMetrics(fmt.Sprint(collectionID))
}

// CleanupDataCoordDeltalogMetrics removes one collection's deltalog
// observability series; called on DropCollection and when a metrics refresh
// round no longer observes the collection.
func CleanupDataCoordDeltalogMetrics(collectionID string) {
	DataCoordSegmentDeltalogFileCount.DeletePartialMatch(prometheus.Labels{
		collectionIDLabelName: collectionID,
	})
	DataCoordSegmentDeltalogSize.DeletePartialMatch(prometheus.Labels{
		collectionIDLabelName: collectionID,
	})
	DataCoordSegmentDeletedRowsRatio.DeletePartialMatch(prometheus.Labels{
		collectionIDLabelName: collectionID,
	})
	DataCoordL0DeltalogFileNum.DeletePartialMatch(prometheus.Labels{
		collectionIDLabelName: collectionID,
	})
}

// CleanupDataCoordDeltalogLevelMetrics removes the per-level quantile series of
// one (collection, segment level) pair; called when a metrics refresh round
// observes the collection but no flushed segment of that level any more, so the
// series do not freeze at their last published values.
func CleanupDataCoordDeltalogLevelMetrics(collectionID, segmentLevel string) {
	labels := prometheus.Labels{
		collectionIDLabelName: collectionID,
		segmentLevelLabelName: segmentLevel,
	}
	DataCoordSegmentDeltalogFileCount.DeletePartialMatch(labels)
	DataCoordSegmentDeltalogSize.DeletePartialMatch(labels)
	DataCoordSegmentDeletedRowsRatio.DeletePartialMatch(labels)
}
