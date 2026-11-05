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
	"github.com/prometheus/client_golang/prometheus"
)

// Note: this package no longer blank-imports net/http/pprof. Exposing profiling
// handlers as a side effect of importing a metrics package hid the decision from
// every registration site; internal/http now registers them explicitly, with an
// auth posture visible at the registration site.

const (
	milvusNamespace = "milvus"

	AbandonLabel  = "abandon"
	SuccessLabel  = "success"
	FailLabel     = "fail"
	CancelLabel   = "cancel"
	TotalLabel    = "total"
	RetryLabel    = "retry"
	RejectedLabel = "rejected"

	// Values of the "cause" label, a dimension orthogonal to "status" that names
	// the responsible party for a failed request, so monitoring can tell a
	// user-input error (the caller must fix the request) apart from an internal
	// system error (operators must intervene). It is a separate label rather
	// than extra "status" values on purpose: the coarse status stays a valid
	// query on its own ("fail" is still every hard failure, aggregated over
	// cause by Prometheus), so dashboards written against it keep working.
	// Cause is functionally dependent on the outcome, so the realized
	// (status, cause) pairs are additive, not the product of both domains.
	CauseUser   = "user"   // the request itself is at fault: bad arguments, missing auth, no such collection
	CauseSystem = "system" // Milvus is at fault: component failure, IO error, internal bug
	CauseCancel = "cancel" // neither party: the client gave up before the request completed
	// CauseNA is the empty string on purpose: Prometheus treats an empty label
	// value as equivalent to the label being absent, so success/total/retry/
	// abandon series carry no meaningful cause and stay byte-identical to what
	// pre-2.6.19 emitted -- only fail/rejected actually carry user/system/cancel.
	CauseNA = "" // no cause applies: the request did not hard-fail

	HybridSearchLabel = "hybrid_search"

	InsertLabel      = "insert"
	DeleteLabel      = "delete"
	UpsertLabel      = "upsert"
	SearchLabel      = "search"
	QueryLabel       = "query"
	UpsertQueryLabel = "upsert_query"
	DeleteQueryLabel = "delete_query"
	ReQueryLabel     = "requery"
	CacheHitLabel    = "hit"
	CacheMissLabel   = "miss"
	TimetickLabel    = "timetick"
	AllLabel         = "all"
)

const (
	PreferredNodeHitLabel         = "hit"
	PreferredNodeMissLabel        = "miss"
	PreferredNodeUnavailableLabel = "unavailable"
	PreferredNodeRejectedLabel    = "rejected"
)

const (
	UnissuedIndexTaskLabel   = "unissued"
	InProgressIndexTaskLabel = "in-progress"
	FinishedIndexTaskLabel   = "finished"
	FailedIndexTaskLabel     = "failed"
	RecycledIndexTaskLabel   = "recycled"

	// Note: below must matchcommonpb.SegmentState_name fields.
	SealedSegmentLabel   = "Sealed"
	GrowingSegmentLabel  = "Growing"
	FlushedSegmentLabel  = "Flushed"
	FlushingSegmentLabel = "Flushing"
	DroppedSegmentLabel  = "Dropped"

	StreamingDataSourceLabel  = "streaming"
	BulkinsertDataSourceLabel = "bulkinsert"
	CompactionDataSourceLabel = "compaction"

	Leader     = "OnLeader"
	FromLeader = "FromLeader"

	HookBefore = "before"
	HookAfter  = "after"
	HookMock   = "mock"

	ReduceSegments = "segments"
	ReduceShards   = "shards"

	BatchReduce = "batch_reduce"

	FunctionChainLevelL0        = "l0"
	FunctionChainLevelL1        = "l1"
	FunctionChainLevelQueryScan = "query_scan"

	Pending   = "pending"
	Executing = "executing"

	// outcome of the single compaction admission limiter for a candidate
	SingleCompactionAdmitted = "admitted"
	SingleCompactionDeferred = "deferred"
	Done                     = "done"

	ImportStagePending      = "pending"
	ImportStagePreImport    = "preimport"
	ImportStageImport       = "import"
	ImportStageStats        = "stats"
	ImportStageBuildIndex   = "build_index"
	ImportStageReshard      = "reshard"
	ImportStagePlanning     = "planning"
	ImportStageWaitL0Import = "wait_l0_import"

	compactionTypeLabelName        = "compaction_type"
	isVectorFieldLabelName         = "is_vector_field"
	segmentPruneLabelName          = "segment_prune_label"
	stageLabelName                 = "compaction_stage"
	nodeIDLabelName                = "node_id"
	admissionSourceLabelName       = "source"
	nodeHostLabelName              = "node_host"
	statusLabelName                = "status"
	causeLabelName                 = "cause"
	indexTaskStatusLabelName       = "index_task_status"
	msgTypeLabelName               = "msg_type"
	collectionIDLabelName          = "collection_id"
	fieldIDLabelName               = "field_id"
	channelNameLabelName           = "channel_name"
	functionLabelName              = "function_name"
	queryTypeLabelName             = "query_type"
	chainLevelLabelName            = "chain_level"
	collectionName                 = "collection_name"
	databaseLabelName              = "db_name"
	ResourceGroupLabelName         = "rg"
	indexName                      = "index_name"
	isVectorIndex                  = "is_vector_index"
	segmentStateLabelName          = "segment_state"
	segmentLevelLabelName          = "segment_level"
	segmentIsSortedLabelName       = "segment_is_sorted"
	segmentStorageVersionLabelName = "segment_storage_version"
	segmentFormatLabelName         = "segment_format"
	usernameLabelName              = "username"
	roleNameLabelName              = "role_name"
	cacheNameLabelName             = "cache_name"
	cacheStateLabelName            = "cache_state"
	dataSourceLabelName            = "data_source"
	dataTypeLabelName              = "data_type"
	importStageLabelName           = "import_stage"
	jobVersionLabelName            = "job_version"
	requestScope                   = "scope"
	fullMethodLabelName            = "full_method"
	reduceLevelName                = "reduce_level"
	reduceType                     = "reduce_type"
	lockName                       = "lock_name"
	lockSource                     = "lock_source"
	lockType                       = "lock_type"
	lockOp                         = "lock_op"
	loadTypeName                   = "load_type"
	pathLabelName                  = "path"
	cgoNameLabelName               = `cgo_name`
	cgoTypeLabelName               = `cgo_type`
	queueTypeLabelName             = `queue_type`
	poolNameLabelName              = "pool_name"
	outcomeLabelName               = "outcome"

	// model function/UDF labels
	functionTypeName = "function_type_name"
	functionProvider = "function_provider"

	// entities label
	LoadedLabel         = "loaded"
	NumEntitiesAllLabel = "all"

	TaskTypeLabel  = "task_type"
	TaskStateLabel = "task_state"

	filesystemKeyLabelName    = "fs"
	filesystemSourceLabelName = "source"
	reasonLabelName           = "reason"
)

var (
	// buckets involves durations in milliseconds,
	// [1 2 4 8 16 32 64 128 256 512 1024 2048 4096 8192 16384 32768 65536 1.31072e+05]
	buckets = prometheus.ExponentialBuckets(1, 2, 18)

	// subMsBuckets extends buckets with sub-millisecond boundaries for histograms
	// whose observations can fall below 1ms (e.g. in-memory or queue-wait paths).
	// [0.1 0.25 0.5 1 2 4 8 16 32 64 128 256 512 1024 2048 4096 8192 16384 32768 65536 1.31072e+05]
	subMsBuckets = append([]float64{0.1, 0.25, 0.5}, prometheus.ExponentialBuckets(1, 2, 18)...)

	// longTaskBuckets provides long task duration in milliseconds
	longTaskBuckets = []float64{1, 100, 500, 1000, 5000, 10000, 20000, 50000, 100000, 250000, 500000, 1000000, 3600000, 5000000, 10000000} // unit milliseconds

	// size provides size in byte
	sizeBuckets = []float64{10000, 100000, 1000000, 100000000, 500000000, 1024000000, 2048000000, 4096000000, 10000000000, 50000000000} // unit byte

	NumNodes = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Name:      "num_node",
			Help:      "number of nodes and coordinates",
		}, []string{nodeIDLabelName, roleNameLabelName})

	LockCosts = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: milvusNamespace,
			Name:      "lock_time_cost",
			Help:      "time cost for various kinds of locks",
		}, []string{
			lockName,
			lockSource,
			lockType,
			lockOp,
		})

	metricRegisterer prometheus.Registerer
)

// GetRegisterer returns the global prometheus registerer
// metricsRegistry must be call after Register is called or no Register is called.
func GetRegisterer() prometheus.Registerer {
	if metricRegisterer == nil {
		return prometheus.DefaultRegisterer
	}
	return metricRegisterer
}

// Register serves prometheus http service
// Should be called by init function.
func Register(r prometheus.Registerer) {
	r.MustRegister(NumNodes)
	r.MustRegister(LockCosts)
	r.MustRegister(BuildInfo)
	r.MustRegister(RuntimeInfo)
	r.MustRegister(ThreadNum)
	r.MustRegister(ThreadCPUActiveNumByPool)
	r.MustRegister(AdminAuthTotal)
	registerNodeScheduler(r)
	registerQueryStages(r)
	r.MustRegister(ThreadPoolCPUSeconds)
	metricRegisterer = r
}

// Values of AdminAuthTotal's "result" label.
const (
	AdminAuthAllowed         = "allowed"
	AdminAuthUnauthenticated = "unauthenticated" // 401: no credentials, or the root password is wrong
	AdminAuthForbidden       = "forbidden"       // 403: a non-root username
	AdminAuthUnavailable     = "unavailable"     // 503: the credential could not be checked
	AdminAuthCrossSite       = "cross_site"      // 403: a browser reported another site as the initiator
	AdminAuthError           = "error"
)

// AdminAuthTotal counts management-plane authentication outcomes.
//
// The gate fails closed, so without this an operator cannot tell a node that is
// rejecting credentials from one that cannot reach its credential store, nor
// see a credential-stuffing run at all -- the log lines for both are rate
// limited. The endpoint label is the registered route pattern, never the raw
// request path, which is caller-controlled under the subtree patterns.
var AdminAuthTotal = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Namespace: milvusNamespace,
		Name:      "admin_auth_total",
		Help:      "Total number of management-plane authentication decisions",
	}, []string{"endpoint", "result"})
