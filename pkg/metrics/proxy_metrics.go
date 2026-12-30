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
	"strconv"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var (
	ProxyUpsertWriteConditionRows = newCollectionCounterVec(prometheus.CounterOpts{
		Namespace: milvusNamespace, Subsystem: typeutil.ProxyRole, Name: "upsert_write_condition_rows_total",
		Help: "Confirmed row-level outcomes of conditional upserts, including failed RPCs; unknown outcomes are excluded.",
	}, []string{nodeIDLabelName, databaseLabelName, collectionName, outcomeLabelName})

	ProxyReceivedNQ = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "received_nq",
			Help:      "counter of nq of received search and query requests",
		}, []string{nodeIDLabelName, queryTypeLabelName, databaseLabelName, collectionName})

	// ProxySearchVectors records the number of vectors searched successfully.
	// rg is empty for requests not scoped by a hook.
	ProxySearchVectors = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "search_vectors_count",
			Help:      "counter of vectors successfully searched",
		}, []string{nodeIDLabelName, databaseLabelName, collectionName, ResourceGroupLabelName})

	// ProxyInsertVectors record the number of vectors insert successfully.
	ProxyInsertVectors = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "insert_vectors_count",
			Help:      "counter of vectors successfully inserted",
		}, []string{nodeIDLabelName, databaseLabelName, collectionName})

	// ProxyUpsertVectors record the number of vectors upsert successfully.
	ProxyUpsertVectors = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "upsert_vectors_count",
			Help:      "counter of vectors successfully upserted",
		}, []string{nodeIDLabelName, databaseLabelName, collectionName})

	ProxyUpdateKeys = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "update_keys_count",
			Help:      "Number of primary keys submitted in successful Update requests, including duplicates.",
		}, []string{nodeIDLabelName})

	ProxyDeleteVectors = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "delete_vectors_count",
			Help:      "counter of vectors successfully deleted",
		}, []string{nodeIDLabelName, databaseLabelName, collectionName})

	ProxyPathReplaceParentOperations = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "path_replace_parent_operations_total",
			Help:      "number of successfully resolved positional partial-update parent operations by category",
		}, []string{nodeIDLabelName, databaseLabelName, collectionName, "parent_type"})

	ProxyPathReplaceMergeLatency = newCollectionHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "path_replace_merge_latency",
			Help:      "latency of materializing positional partial updates",
			Buckets:   buckets, // unit: ms
		}, []string{nodeIDLabelName, databaseLabelName, collectionName})

	// ProxySQLatency records successful search/query latency; rg is empty for unscoped requests.
	ProxySQLatency = newCollectionHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "sq_latency",
			Help:      "latency of search or query successfully",
			Buckets:   buckets,
		}, []string{nodeIDLabelName, queryTypeLabelName, databaseLabelName, collectionName, ResourceGroupLabelName})

	// ProxyMutationLatency record the latency that mutate successfully.
	ProxyMutationLatency = newCollectionHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "mutation_latency",
			Help:      "latency of insert or delete successfully",
			Buckets:   buckets, // unit: ms
		}, []string{nodeIDLabelName, msgTypeLabelName, databaseLabelName, collectionName})

	// ProxyWaitForSearchResultLatency record the time that the proxy waits for the search result.
	ProxyWaitForSearchResultLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "sq_wait_result_latency",
			Help:      "latency that proxy waits for the result",
			Buckets:   buckets, // unit: ms
		}, []string{nodeIDLabelName, queryTypeLabelName})
	// ProxyReduceResultLatency record the time that the proxy reduces search result.
	ProxyReduceResultLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "sq_reduce_result_latency",
			Help:      "latency that proxy reduces search result",
			Buckets:   subMsBuckets, // unit: ms
		}, []string{nodeIDLabelName, queryTypeLabelName})

	// ProxyDecodeResultLatency record the time that the proxy decodes the search result.
	ProxyDecodeResultLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "sq_decode_result_latency",
			Help:      "latency that proxy decodes the search result",
			Buckets:   buckets, // unit: ms
		}, []string{nodeIDLabelName, queryTypeLabelName})

	// ProxySendMutationReqLatency record the latency that Proxy send insert request to MsgStream.
	ProxySendMutationReqLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "mutation_send_latency",
			Help:      "latency that proxy send insert request to MsgStream",
			Buckets:   longTaskBuckets, // unit: ms
		}, []string{nodeIDLabelName, msgTypeLabelName})

	// ProxyCacheStatsCounter record the number of Proxy cache hits or miss.
	ProxyCacheStatsCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "cache_hit_count",
			Help:      "count of cache hits/miss",
		}, []string{nodeIDLabelName, cacheNameLabelName, cacheStateLabelName})

	// ProxyUpdateCacheLatency record the time that proxy update cache when cache miss.
	ProxyUpdateCacheLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "cache_update_latency",
			Help:      "latency that proxy update cache when cache miss",
			Buckets:   buckets, // unit: ms
		}, []string{nodeIDLabelName, cacheNameLabelName})

	// ProxyMetaCacheEntries records the current number of entries cached in Proxy MetaCache.
	ProxyMetaCacheEntries = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "metacache_entries",
			Help:      "current number of entries cached in Proxy MetaCache",
		}, []string{nodeIDLabelName, cacheTypeLabelName})

	// ProxyMetaCacheEvictionsTotal records the total number of Proxy MetaCache evictions by cache type and reason.
	ProxyMetaCacheEvictionsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "metacache_evictions_total",
			Help:      "total number of Proxy MetaCache evictions",
		}, []string{nodeIDLabelName, cacheTypeLabelName, reasonLabelName})

	// ProxySyncTimeTickLag record Proxy synchronization timestamp statistics, differentiated by Channel.
	ProxySyncTimeTickLag = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "tt_lag_ms",
			Help:      "now time minus tt per physical channel",
		}, []string{nodeIDLabelName, channelNameLabelName})

	// ProxyApplyPrimaryKeyLatency record the latency that apply primary key.
	ProxyApplyPrimaryKeyLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "apply_pk_latency",
			Help:      "latency that apply primary key",
			Buckets:   subMsBuckets, // unit: ms
		}, []string{nodeIDLabelName})

	// ProxyApplyTimestampLatency record the latency that proxy apply timestamp.
	ProxyApplyTimestampLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "apply_timestamp_latency",
			Help:      "latency that proxy apply timestamp",
			Buckets:   subMsBuckets, // unit: ms
		}, []string{nodeIDLabelName})

	// ProxyFunctionCall records the number of times the function of the DDL operation was executed, like `CreateCollection`.
	ProxyFunctionCall = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "req_count",
			Help:      "count of operation executed",
		}, []string{nodeIDLabelName, functionLabelName, statusLabelName, causeLabelName, databaseLabelName, collectionName, ResourceGroupLabelName})

	// ProxyReqLatency records the latency for each grpc request.
	ProxyGRPCLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "grpc_latency",
			Help:      "latency of each grpc request",
			Buckets:   buckets, // unit: ms
		}, []string{nodeIDLabelName, functionLabelName, statusLabelName, causeLabelName})

	// ProxyReqLatency records the latency that for all requests, like "CreateCollection".
	ProxyReqLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "req_latency",
			Help:      "latency of each request",
			Buckets:   buckets, // unit: ms
		}, []string{nodeIDLabelName, functionLabelName})

	// ProxyReceiveBytes record the received bytes of messages in Proxy
	ProxyReceiveBytes = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "receive_bytes_count",
			Help:      "count of bytes received  from sdk",
		}, []string{nodeIDLabelName, msgTypeLabelName, databaseLabelName, collectionName})

	// ProxyReadReqSendBytes record the bytes sent back to client by Proxy
	ProxyReadReqSendBytes = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "send_bytes_count",
			Help:      "count of bytes sent back to sdk",
		}, []string{nodeIDLabelName})

	// RestfulFunctionCall records the number of times the restful apis was called.
	RestfulFunctionCall = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "restful_api_req_count",
			Help:      "count of operation executed",
		}, []string{nodeIDLabelName, pathLabelName})

	// RestfulReqLatency records the latency that for all requests.
	RestfulReqLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "restful_api_req_latency",
			Help:      "latency of each request",
			Buckets:   buckets, // unit: ms
		}, []string{nodeIDLabelName, pathLabelName})

	// RestfulReceiveBytes record the received bytes of messages in Proxy
	RestfulReceiveBytes = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "restful_api_receive_bytes_count",
			Help:      "count of bytes received  from sdk",
		}, []string{nodeIDLabelName, pathLabelName})

	// RestfulSendBytes record the bytes sent back to client by Proxy
	RestfulSendBytes = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "restful_api_send_bytes_count",
			Help:      "count of bytes sent back to sdk",
		}, []string{nodeIDLabelName, pathLabelName})

	// ProxyReportValue records value about the request
	ProxyReportValue = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "report_value",
			Help:      "report value about the request",
		}, []string{nodeIDLabelName, msgTypeLabelName, databaseLabelName, usernameLabelName})

	ProxyReadUsageBytes = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "read_usage_bytes_total",
			Help:      "Total queried or client-returned bytes for successful metered requests.",
		}, []string{nodeIDLabelName, msgTypeLabelName, databaseLabelName, "read_type"})

	ProxyWriteUsageBytes = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "write_usage_bytes_total",
			Help:      "Total write bytes for successful metered mutations.",
		}, []string{nodeIDLabelName, msgTypeLabelName, databaseLabelName})

	// ProxyLimiterRate records rates of rateLimiter in Proxy.
	ProxyLimiterRate = newCollectionGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "limiter_rate",
			Help:      "",
		}, []string{nodeIDLabelName, collectionIDLabelName, msgTypeLabelName}, collectionGaugeAggregateDisabled)

	ProxyHookFunc = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "hook_func_count",
			Help:      "the hook function count",
		}, []string{functionLabelName, fullMethodLabelName})

	UserRPCCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "user_rpc_count",
			Help:      "the rpc count of a user",
		}, []string{usernameLabelName})

	// ProxyWorkLoadScore record the score that measured query node's workload.
	ProxyWorkLoadScore = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "workload_score",
			Help:      "score that measured query node's workload",
		}, []string{
			nodeIDLabelName,
		})

	ProxyExecutingTotalNq = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "executing_total_nq",
			Help:      "total nq of executing search/query",
		}, []string{
			nodeIDLabelName,
		})

	// ProxyShardLeaderPreferredNodeCount records preferred shard leader selection results.
	ProxyShardLeaderPreferredNodeCount = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "shard_leader_preferred_node_count",
			Help:      "counter of preferred shard leader selection results",
		}, []string{
			statusLabelName,
		})

	// ProxyRateLimitReqCount integrates a counter monitoring metric for the rate-limit rpc requests.
	ProxyRateLimitReqCount = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "rate_limit_req_count",
			Help:      "count of operation executed",
		}, []string{nodeIDLabelName, msgTypeLabelName, statusLabelName})

	ProxySlowQueryCount = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "slow_query_count",
			Help:      "count of slow query executed",
		}, []string{nodeIDLabelName, msgTypeLabelName})

	// ProxyReqInQueueLatency records the latency that requests wait in the queue, like "CreateCollection".
	ProxyReqInQueueLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "req_in_queue_latency",
			Help:      "latency which request waits in the queue",
			Buckets:   subMsBuckets, // unit: ms
		}, []string{nodeIDLabelName, functionLabelName})

	MaxInsertRate = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "max_insert_rate",
			Help:      "max insert rate",
		}, []string{"node_id", "scope"})

	// ProxyRetrySearchCount records the retry search count when result count does not meet limit and topk reduce is on
	ProxyRetrySearchCount = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "retry_search_cnt",
			Help:      "counter of retry search",
		}, []string{nodeIDLabelName, queryTypeLabelName, databaseLabelName, collectionName})

	// ProxyMaterializeFallbackTotal counts requests that went back to Query
	// because a node could not serve Materialize.
	ProxyMaterializeFallbackTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "materialize_fallback_total",
			Help:      "counter of Materialize requests rerun with Query",
		}, []string{nodeIDLabelName, "reason"})

	// ProxyMaterializeShardTotal counts shard replies the proxy reduced from
	// Materialize. Replies a whole-request fallback discarded are not counted.
	ProxyMaterializeShardTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "materialize_shard_total",
			Help:      "counter of shard results reduced from Materialize replies",
		}, []string{nodeIDLabelName})

	// ProxyQueryExecuteLatency is the latency of a query task's fan-out by the
	// path that served it, so that Materialize and Query can be compared.
	ProxyQueryExecuteLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "query_execute_latency",
			Help: "latency of a query task from its fan-out to the delegators to its reduced result in ms, " +
				"by the path that served it; compare paths with query_type=\"requery\", path=\"query\" covers every query",
			Buckets: subMsBuckets, // unit: ms
		}, []string{nodeIDLabelName, queryTypeLabelName, "path"})

	// ProxyReplicaHedgeCount counts hedged read decisions without per-channel labels.
	ProxyReplicaHedgeCount = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "replica_hedge_total",
			Help:      "hedged read attempts on proxy, by decision",
		}, []string{nodeIDLabelName, "decision"})

	// ProxyRetrySearchResultInsufficientCount records the retry search without reducing topk that still not meet result limit
	// there are more likely some non-index-related reasons like we do not have enough entities for very big k, duplicate pks, etc
	ProxyRetrySearchResultInsufficientCount = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "retry_search_result_insufficient_cnt",
			Help:      "counter of retry search which does not have enough results",
		}, []string{nodeIDLabelName, queryTypeLabelName, databaseLabelName, collectionName})

	ProxyExecuteDQLBatchesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "execute_dql_batches_total",
			Help:      "number of ExecuteDQL batches by result",
		}, []string{nodeIDLabelName, "result"})

	ProxyExecuteDQLSubrequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "execute_dql_subrequests_total",
			Help:      "number of ExecuteDQL subrequests by terminal result",
		}, []string{nodeIDLabelName, "result"})

	ProxyExecuteDQLAttemptsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "execute_dql_attempts_total",
			Help:      "number of ExecuteDQL subrequest attempts started",
		}, []string{nodeIDLabelName})

	ProxyExecuteDQLRetriesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "execute_dql_retries_total",
			Help:      "number of additional ExecuteDQL attempts by retry reason",
		}, []string{nodeIDLabelName, "reason"})

	// ProxyRecallSearchCount records the counter that users issue recall evaluation requests, which are cpu-intensive
	ProxyRecallSearchCount = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "recall_search_cnt",
			Help:      "counter of recall search",
		}, []string{nodeIDLabelName, queryTypeLabelName, databaseLabelName, collectionName})

	// ProxyRequestCanceledTotal counts requests actually canceled by an
	// operator through CancelRequests, by request type. This is not the number
	// of CancelRequests calls: one call may name several ids, or none that
	// this proxy holds.
	ProxyRequestCanceledTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "request_canceled_total",
			Help:      "count of requests canceled by an operator",
		}, []string{nodeIDLabelName, queryTypeLabelName})

	// ProxySearchSparseNumNonZeros records the estimated number of non-zeros in each sparse search task
	ProxySearchSparseNumNonZeros = newCollectionHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "search_sparse_num_non_zeros",
			Help:      "the number of non-zeros in each sparse search task",
			Buckets:   buckets,
		}, []string{nodeIDLabelName, databaseLabelName, collectionName, queryTypeLabelName, fieldIDLabelName})

	// ProxyQueueTaskNum records task number of queue in Proxy.
	ProxyQueueTaskNum = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "queue_task_num",
			Help:      "",
		}, []string{nodeIDLabelName, queueTypeLabelName, TaskStateLabel})

	ProxyParseExpressionLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "parse_expr_latency",
			Help:      "the latency of parse expression",
			Buckets:   subMsBuckets,
		}, []string{nodeIDLabelName, functionLabelName, statusLabelName})
	// ProxyFunctionlatency records the latency of function
	ProxyFunctionlatency = newCollectionHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "function_udf_call_latency",
			Help:      "latency of function call",
			Buckets:   buckets,
		}, []string{nodeIDLabelName, databaseLabelName, collectionName, functionTypeName, functionProvider, functionLabelName})

	ProxyScannedRemoteMB = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "scanned_remote_mb",
			Help:      "the scanned remote megabytes",
		}, []string{nodeIDLabelName, msgTypeLabelName, databaseLabelName, collectionName})

	ProxyScannedTotalMB = newCollectionCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "scanned_total_mb",
			Help:      "the scanned total megabytes",
		}, []string{nodeIDLabelName, msgTypeLabelName, databaseLabelName, collectionName})

	ProxyShardSplitWriteRetryTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "shard_split_write_retry_total",
			Help:      "Total number of proxy write route refreshes triggered by shard split fencing",
		}, []string{nodeIDLabelName, "type"})

	ProxyShardSplitWriteUnavailableLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "shard_split_write_unavailable_latency",
			Help:      "Per-request write unavailable duration across shard split fencing retries in milliseconds",
			Buckets:   buckets,
		}, []string{nodeIDLabelName, "type"})

	ProxyShardSplitReadRetryTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "shard_split_read_retry_total",
			Help:      "Total number of proxy read replans triggered by shard split topology change",
		}, []string{nodeIDLabelName, "type"})

	ProxyShardSplitReadUnavailableLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: milvusNamespace,
			Subsystem: typeutil.ProxyRole,
			Name:      "shard_split_read_unavailable_latency",
			Help:      "Per-request read unavailable duration across shard split topology cutover retries in milliseconds",
			Buckets:   buckets,
		}, []string{nodeIDLabelName, "type"})
)

// RegisterProxy registers Proxy metrics
func RegisterProxy(registry *prometheus.Registry) {
	registry.MustRegister(ProxyReceivedNQ)
	registry.MustRegister(ProxySearchVectors)
	registry.MustRegister(ProxyInsertVectors)
	registry.MustRegister(ProxyUpsertVectors)
	registry.MustRegister(ProxyUpsertWriteConditionRows)
	registry.MustRegister(ProxyUpdateKeys)
	registry.MustRegister(ProxyDeleteVectors)
	registry.MustRegister(ProxyPathReplaceParentOperations)
	registry.MustRegister(ProxyPathReplaceMergeLatency)

	registry.MustRegister(ProxySQLatency)
	registry.MustRegister(ProxyMutationLatency)

	registry.MustRegister(ProxyWaitForSearchResultLatency)
	registry.MustRegister(ProxyReduceResultLatency)
	registry.MustRegister(ProxyDecodeResultLatency)

	registry.MustRegister(ProxySendMutationReqLatency)

	registry.MustRegister(ProxyCacheStatsCounter)
	registry.MustRegister(ProxyUpdateCacheLatency)
	registry.MustRegister(ProxyMetaCacheEntries)
	registry.MustRegister(ProxyMetaCacheEvictionsTotal)

	registry.MustRegister(ProxySyncTimeTickLag)
	registry.MustRegister(ProxyApplyPrimaryKeyLatency)
	registry.MustRegister(ProxyApplyTimestampLatency)

	registry.MustRegister(ProxyFunctionCall)
	registry.MustRegister(ProxyGRPCLatency)
	registry.MustRegister(ProxyReqLatency)

	registry.MustRegister(ProxyReceiveBytes)
	registry.MustRegister(ProxyReadReqSendBytes)

	registry.MustRegister(RestfulFunctionCall)
	registry.MustRegister(RestfulReqLatency)

	registry.MustRegister(RestfulReceiveBytes)
	registry.MustRegister(RestfulSendBytes)

	registry.MustRegister(ProxyLimiterRate)
	registry.MustRegister(ProxyHookFunc)
	registry.MustRegister(UserRPCCounter)

	registry.MustRegister(ProxyWorkLoadScore)
	registry.MustRegister(ProxyExecutingTotalNq)
	registry.MustRegister(ProxyShardLeaderPreferredNodeCount)
	registry.MustRegister(ProxyRateLimitReqCount)

	registry.MustRegister(ProxySlowQueryCount)
	registry.MustRegister(ProxyReportValue)
	registry.MustRegister(ProxyReadUsageBytes)
	registry.MustRegister(ProxyWriteUsageBytes)
	registry.MustRegister(ProxyReqInQueueLatency)

	registry.MustRegister(MaxInsertRate)
	registry.MustRegister(ProxyRetrySearchCount)
	registry.MustRegister(ProxyExecuteDQLBatchesTotal)
	registry.MustRegister(ProxyExecuteDQLSubrequestsTotal)
	registry.MustRegister(ProxyExecuteDQLAttemptsTotal)
	registry.MustRegister(ProxyExecuteDQLRetriesTotal)
	registry.MustRegister(ProxyReplicaHedgeCount)
	registry.MustRegister(ProxyMaterializeFallbackTotal)
	registry.MustRegister(ProxyMaterializeShardTotal)
	registry.MustRegister(ProxyQueryExecuteLatency)
	registry.MustRegister(ProxyRetrySearchResultInsufficientCount)
	registry.MustRegister(ProxyRecallSearchCount)
	registry.MustRegister(ProxyRequestCanceledTotal)

	registry.MustRegister(ProxySearchSparseNumNonZeros)
	registry.MustRegister(ProxyQueueTaskNum)

	registry.MustRegister(ProxyParseExpressionLatency)

	registry.MustRegister(ProxyFunctionlatency)

	registry.MustRegister(ProxyScannedRemoteMB)
	registry.MustRegister(ProxyScannedTotalMB)
	registry.MustRegister(ProxyShardSplitWriteRetryTotal)
	registry.MustRegister(ProxyShardSplitWriteUnavailableLatency)
	registry.MustRegister(ProxyShardSplitReadRetryTotal)
	registry.MustRegister(ProxyShardSplitReadUnavailableLatency)
	RegisterStreamingServiceClient(registry)
	RegisterLoggingMetrics(registry)
}

// partialMatchDeleter is implemented by every prometheus *Vec type; it lets the
// cleanup helpers below drop series without enumerating the remaining labels.
type partialMatchDeleter interface {
	DeletePartialMatch(labels prometheus.Labels) int
}

// proxyCollectionScopedMetrics lists every proxy metric that carries both a
// db_name and a collection_name label, so a dropped database or collection can
// be cleaned from one place.
//
// Cleanup deliberately goes through DeletePartialMatch on (node_id, db_name[,
// collection_name]) instead of Delete() with a fully specified label set:
// enumerating the msg_type/query_type values a metric may hold silently leaks
// series as soon as a new value is emitted (hybrid search and upsert used to
// leak this way). Keep this list in sync when adding a collection labeled proxy
// metric -- TestCollectionScopedMetricsAreComplete guards it.
func proxyCollectionScopedMetrics() []partialMatchDeleter {
	return []partialMatchDeleter{
		ProxySearchVectors,
		ProxyInsertVectors,
		ProxyUpsertVectors,
		ProxyUpsertWriteConditionRows,
		ProxyDeleteVectors,
		ProxyPathReplaceParentOperations,
		ProxyPathReplaceMergeLatency,
		ProxySQLatency,
		ProxyMutationLatency,
		ProxyFunctionCall,
		ProxyFunctionlatency,
		ProxyReceivedNQ,
		ProxyReceiveBytes,
		ProxyRetrySearchCount,
		ProxyRetrySearchResultInsufficientCount,
		ProxyRecallSearchCount,
		ProxySearchSparseNumNonZeros,
		ProxyScannedRemoteMB,
		ProxyScannedTotalMB,
	}
}

func CleanupProxyDBMetrics(nodeID int64, dbName string) {
	labels := prometheus.Labels{
		nodeIDLabelName:   strconv.FormatInt(nodeID, 10),
		databaseLabelName: dbName,
	}
	for _, m := range proxyCollectionScopedMetrics() {
		m.DeletePartialMatch(labels)
	}
	// Usage report series are scoped to the database.
	ProxyReportValue.DeletePartialMatch(labels)
	ProxyReadUsageBytes.DeletePartialMatch(labels)
	ProxyWriteUsageBytes.DeletePartialMatch(labels)
}

func CleanupProxyCollectionMetrics(nodeID int64, dbName string, collection string) {
	labels := prometheus.Labels{
		nodeIDLabelName:   strconv.FormatInt(nodeID, 10),
		databaseLabelName: dbName,
		collectionName:    collection,
	}
	for _, m := range proxyCollectionScopedMetrics() {
		m.DeletePartialMatch(labels)
	}
}
