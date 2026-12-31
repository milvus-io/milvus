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

// delegator package contains the logic of shard delegator.
package delegator

import (
	"context"
	"fmt"
	"path"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v2/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v2/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/querynodev2/cluster"
	"github.com/milvus-io/milvus/internal/querynodev2/delegator/deletebuffer"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/util/grpcclient"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
	"github.com/milvus-io/milvus/internal/util/streamrpc"
	"github.com/milvus-io/milvus/pkg/v2/common"
	"github.com/milvus-io/milvus/pkg/v2/config"
	"github.com/milvus-io/milvus/pkg/v2/log"
	"github.com/milvus-io/milvus/pkg/v2/metrics"
	"github.com/milvus-io/milvus/pkg/v2/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v2/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v2/util/conc"
	"github.com/milvus-io/milvus/pkg/v2/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v2/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v2/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/metautil"
	"github.com/milvus-io/milvus/pkg/v2/util/metric"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v2/util/retry"
	"github.com/milvus-io/milvus/pkg/v2/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v2/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v2/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

// ShardDelegator is the interface definition.
type ShardDelegator interface {
	Collection() int64
	Version() int64
	GetSegmentInfo(readable bool) (sealed []SnapshotItem, growing []SegmentEntry)
	SyncDistribution(ctx context.Context, entries ...SegmentEntry)
	SyncPartitionStats(ctx context.Context, partVersions map[int64]int64)
	GetPartitionStatsVersions(ctx context.Context) map[int64]int64
	Search(ctx context.Context, req *querypb.SearchRequest) ([]*internalpb.SearchResults, error)
	Query(ctx context.Context, req *querypb.QueryRequest) ([]*internalpb.RetrieveResults, error)
	QueryStream(ctx context.Context, req *querypb.QueryRequest, srv streamrpc.QueryStreamServer) error
	GetStatistics(ctx context.Context, req *querypb.GetStatisticsRequest) ([]*internalpb.GetStatisticsResponse, error)
	UpdateSchema(ctx context.Context, sch *schemapb.CollectionSchema, version uint64) error
	SyncIndexMeta(ctx context.Context, indexInfos []*indexpb.IndexInfo, version int64) error

	// data
	ProcessInsert(insertRecords map[int64]*InsertData)
	ProcessDelete(deleteData []*DeleteData, ts uint64)
	ProcessDeleteBatches(batches []DeleteBatch)
	LoadGrowing(ctx context.Context, infos []*querypb.SegmentLoadInfo, version int64) error
	LoadL0(ctx context.Context, infos []*querypb.SegmentLoadInfo, version int64) error
	LoadSegments(ctx context.Context, req *querypb.LoadSegmentsRequest) error
	ReleaseSegments(ctx context.Context, req *querypb.ReleaseSegmentsRequest, force bool) error
	SyncTargetVersion(action *querypb.SyncAction, partitions []int64)
	GetChannelQueryView() *channelQueryView
	GetDeleteBufferSize() (entryNum int64, memorySize int64)
	DropIndex(ctx context.Context, req *querypb.DropIndexRequest) error

	// manage exclude segments
	AddExcludedSegments(excludeInfo map[int64]uint64)
	VerifyExcludedSegments(segmentID int64, ts uint64) bool
	TryCleanExcludedSegments(ts uint64)

	// tsafe
	GetLatestRequiredMVCCTimeTick() uint64
	UpdateTSafe(ts uint64)
	GetTSafe() uint64

	// analyzer
	RunAnalyzer(ctx context.Context, req *querypb.RunAnalyzerRequest) ([]*milvuspb.AnalyzerResult, error)
	GetHighlight(ctx context.Context, req *querypb.GetHighlightRequest) ([]*querypb.HighlightResult, error)

	// control
	Serviceable() bool
	CatchingUpStreamingData() bool
	Start()
	Close()
}

var _ ShardDelegator = (*shardDelegator)(nil)

// ShardDelegatorOption customizes shard delegator creation.
type ShardDelegatorOption func(*shardDelegator)

// WithGrowingTombstones protects retired segments before channel replay starts.
func WithGrowingTombstones(ctx context.Context, allocate func(context.Context) (uint64, error), flushed, dropped []int64) ShardDelegatorOption {
	return func(sd *shardDelegator) {
		sd.tombstones.retireTarget(flushed, dropped)
		if allocate != nil {
			sd.stopTombstones = sd.tombstones.start(ctx, sd.vchannelName, sd.excludedSegments.cleanInterval, sd.GetTSafe, allocate)
		}
	}
}

// WithInitialIndexMeta seeds the shard requirement from the successful local
// collection load in WatchDmChannels, before its first worker route is visible.
func WithInitialIndexMeta(infos []*indexpb.IndexInfo, version int64) ShardDelegatorOption {
	return func(sd *shardDelegator) {
		if version > 0 {
			sd.indexMeta = publishedIndexMeta{infos: infos, version: version, workers: typeutil.NewUniqueSet(paramtable.GetNodeID())}
		}
	}
}

// WithLeaderViewUpdatedCallback registers a callback for leader view changes.
func WithLeaderViewUpdatedCallback(callback func(channel string)) ShardDelegatorOption {
	return func(sd *shardDelegator) {
		sd.leaderViewUpdatedCallback = callback
		if sd.distribution != nil {
			sd.distribution.leaderViewUpdatedCallback = callback
		}
	}
}

// shardDelegator maintains the shard distribution and streaming part of the data.
type shardDelegator struct {
	// shard information attributes
	collectionID int64
	replicaID    int64
	vchannelName string
	version      int64
	// collection schema
	collection *segments.Collection

	workerManager cluster.Manager

	lifetime lifetime.Lifetime[lifetime.State]

	distribution *distribution
	idfOracle    IDFOracle

	segmentManager segments.SegmentManager
	// stream delete buffer
	deleteMut    sync.RWMutex
	deleteBuffer deletebuffer.DeleteBuffer[*deletebuffer.Item]

	sf            conc.Singleflight[int64]
	loader        segments.Loader
	tsafeNotifier syncutil.WatermarkNotifier
	// queryHook
	queryHook      optimizers.QueryHook
	partitionStats map[UniqueID]*storage.PartitionStatsSnapshot
	chunkManager   storage.ChunkManager

	excludedSegments *ExcludedSegments
	tombstones       growingTombstones
	stopTombstones   func()
	// cause growing segment meta has been stored in segmentManager/distribution/excludeSegments
	// in order to make add/remove growing be atomic, need lock before modify these meta info
	growingSegmentLock sync.RWMutex
	partitionStatsMut  sync.RWMutex

	// 2.6 does not update the delegator's function lifecycle after schema changes,
	// so execution eligibility stays fixed to the schema used during creation.
	isBM25Field    map[UniqueID]bool
	analyzerFields map[UniqueID]bool

	// current forward policy
	l0ForwardPolicy string

	// schema version
	schemaChangeMutex sync.RWMutex
	schemaVersion     uint64

	// indexMeta is the collection index list last published to the workers.
	indexMetaMu sync.Mutex
	indexMeta   publishedIndexMeta

	// limits delegator-side post-load work after worker LoadSegments returns.
	postLoadSem           *syncutil.Semaphore
	postLoadConfigHandler config.EventHandler

	// streaming data catch-up state
	catchingUpStreamingData *atomic.Bool

	// latest required mvcc timestamp for the delegator
	// for slow down the delegator consumption and reduce the timetick dispatch frequency.
	latestRequiredMVCCTimeTick *atomic.Uint64

	leaderViewUpdatedCallback func(channel string)
}

// getLogger returns the zap logger with pre-defined shard attributes.
func (sd *shardDelegator) getLogger(ctx context.Context) *log.MLogger {
	return log.Ctx(ctx).With(
		zap.Int64("collectionID", sd.collectionID),
		zap.String("channel", sd.vchannelName),
		zap.Int64("replicaID", sd.replicaID),
	)
}

func (sd *shardDelegator) notifyLeaderViewUpdated() {
	if sd.leaderViewUpdatedCallback != nil {
		sd.leaderViewUpdatedCallback(sd.vchannelName)
	}
}

func (sd *shardDelegator) NotStopped(state lifetime.State) error {
	if state != lifetime.Stopped {
		return nil
	}
	return merr.WrapErrChannelNotAvailable(sd.vchannelName, fmt.Sprintf("delegator is not ready, state: %s", state.String()))
}

func (sd *shardDelegator) IsWorking(state lifetime.State) error {
	if state == lifetime.Working {
		return nil
	}
	return merr.WrapErrChannelNotAvailable(sd.vchannelName, fmt.Sprintf("delegator is not ready, state: %s", state.String()))
}

// Serviceable returns whether delegator is serviceable now.
func (sd *shardDelegator) Serviceable() bool {
	return sd.IsWorking(sd.lifetime.GetState()) == nil
}

func (sd *shardDelegator) Stopped() bool {
	return sd.NotStopped(sd.lifetime.GetState()) != nil
}

func (sd *shardDelegator) prepareSearchFunction(ctx context.Context, req *internalpb.SearchRequest) (float64, bool, error) {
	if !sd.isBM25Field[req.GetFieldId()] {
		return 0, false, nil
	}

	var avgdl float64
	isBM25 := false
	ok, err := function.GetManager().RunWithRunner(ctx, sd.collectionID, delegatorFunctionRunnerKey(sd.vchannelName), req.GetFieldId(), func(runner function.FunctionRunner) error {
		functionType := runner.GetSchema().GetType()
		switch functionType {
		case schemapb.FunctionType_BM25:
			isBM25 = true
			if req.GetMetricType() != metric.BM25 && req.GetMetricType() != metric.EMPTY {
				return merr.WrapErrParameterInvalid("BM25", req.GetMetricType(), "must use BM25 metric type when searching against BM25 Function output field")
			}
			var runErr error
			avgdl, runErr = sd.buildBM25IDF(req, runner)
			return runErr
		default:
			return merr.WrapErrServiceInternalMsg("unsupported managed function type %s", functionType.String())
		}
	})
	if err != nil {
		return 0, false, err
	}
	if !ok {
		// isBM25Field and the managed runner snapshot are derived from the
		// same creation-time schema on 2.6. A missing runner here violates
		// that internal invariant and must not silently bypass IDF weighting.
		return 0, false, merr.WrapErrServiceInternalMsg("functionRunner not found for field: %d", req.GetFieldId())
	}
	return avgdl, isBM25 && avgdl <= 0, nil
}

// Start sets delegator to working state.
func (sd *shardDelegator) Start() {
	sd.lifetime.SetState(lifetime.Working)
}

// Collection returns delegator collection id.
func (sd *shardDelegator) Collection() int64 {
	return sd.collectionID
}

// Version returns delegator version.
func (sd *shardDelegator) Version() int64 {
	return sd.version
}

// GetSegmentInfo returns current segment distribution snapshot.
func (sd *shardDelegator) GetSegmentInfo(readable bool) ([]SnapshotItem, []SegmentEntry) {
	return sd.distribution.PeekSegments(readable)
}

// SyncDistribution revises distribution.
func (sd *shardDelegator) SyncDistribution(ctx context.Context, entries ...SegmentEntry) {
	sd.distribution.AddDistributions(entries...)
}

// SyncDistribution revises distribution.
func (sd *shardDelegator) SyncPartitionStats(ctx context.Context, partVersions map[int64]int64) {
	log := sd.getLogger(ctx)
	log.RatedInfo(60, "update partition stats versions")
	sd.loadPartitionStats(ctx, partVersions)
}

func (sd *shardDelegator) GetPartitionStatsVersions(ctx context.Context) map[int64]int64 {
	sd.partitionStatsMut.RLock()
	defer sd.partitionStatsMut.RUnlock()
	partStatMap := make(map[int64]int64)
	for partID, partStats := range sd.partitionStats {
		partStatMap[partID] = partStats.GetVersion()
	}
	return partStatMap
}

func (sd *shardDelegator) modifySearchRequest(req *querypb.SearchRequest, scope querypb.DataScope, segmentIDs []int64, targetID int64) *querypb.SearchRequest {
	nodeReq := &querypb.SearchRequest{
		DmlChannels:     []string{sd.vchannelName},
		SegmentIDs:      segmentIDs,
		Scope:           scope,
		Req:             shallowcopy.ShallowCopySearchRequest(req.GetReq(), targetID),
		FromShardLeader: req.FromShardLeader,
		TotalChannelNum: req.TotalChannelNum,
	}
	return nodeReq
}

func (sd *shardDelegator) modifyQueryRequest(req *querypb.QueryRequest, scope querypb.DataScope, segmentIDs []int64, targetID int64) *querypb.QueryRequest {
	return &querypb.QueryRequest{
		Req:             shallowcopy.ShallowCopyRetrieveRequest(req.GetReq(), targetID),
		DmlChannels:     []string{sd.vchannelName},
		SegmentIDs:      segmentIDs,
		FromShardLeader: req.FromShardLeader,
		Scope:           scope,
	}
}

// workerReadContext retries one transient RPC error on a pinned worker, but
// returns immediately on a failed connection so Proxy can try another replica,
// and on a worker that refuses the request as overloaded. It also forwards any
// single-replica queue-wait marker onto outgoing gRPC metadata.
func workerReadContext(ctx context.Context) context.Context {
	return contextutil.PropagateSingleReplica(grpcclient.WithFailFastOnOverload(grpcclient.WithFailFastOnConnectionError(retry.WithMaxAttemptsContext(ctx, 2))))
}

const (
	updateSchemaWorkerRetryCount          = 5
	updateSchemaWorkerRetryInitialBackoff = 500 * time.Millisecond
	updateSchemaWorkerRetryMaxBackoff     = time.Minute
)

// shouldProbeWorkerOffline reports whether err is a transport/timeout/missing-node
// failure that warrants an asynchronous session check for the target worker.
// Explicit remote transport/dial/missing-node failures always trigger a probe
// even if the caller context was concurrently canceled (for example, by Proxy
// hedged reads succeeding on another replica). Pure caller cancellations and
// worker-returned Milvus application errors never trigger a session probe.
func shouldProbeWorkerOffline(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, grpcclient.ErrConnect) ||
		errors.Is(err, merr.ErrNodeNotFound) ||
		grpcclient.IsConnectionClosingErr(err) ||
		funcutil.IsGrpcErr(err, codes.Unavailable) {
		return true
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return false
	}
	return errors.Is(err, context.DeadlineExceeded) ||
		funcutil.IsGrpcErr(err, codes.DeadlineExceeded)
}

func (sd *shardDelegator) markNodeOffline(nodeID int64) {
	sd.distribution.MarkOfflineNode(nodeID)
}

func (sd *shardDelegator) evictWorker(nodeID int64) {
	sd.markNodeOffline(nodeID)
	if notifier, ok := sd.workerManager.(cluster.WorkerOfflineNotifier); ok {
		notifier.RemoveWorker(nodeID)
	}
}

// handleWorkerReadError marks segments offline immediately on ServerID mismatch,
// and triggers a non-blocking async session probe on transport/timeout errors so
// dead workers do not remain cached and serviceable after their etcd lease expires.
func (sd *shardDelegator) handleWorkerReadError(ctx context.Context, scope querypb.DataScope, targetID int64, err error) {
	if err == nil || scope != querypb.DataScope_Historical || targetID == paramtable.GetNodeID() {
		return
	}
	if grpcclient.IsServerIDMismatchErr(err) {
		sd.evictWorker(targetID)
		return
	}
	if shouldProbeWorkerOffline(ctx, err) {
		if notifier, ok := sd.workerManager.(cluster.WorkerOfflineNotifier); ok {
			notifier.ProbeWorkerOffline(targetID, sd, sd.markNodeOffline)
		}
	}
}

// Search preforms search operation on shard.
func (sd *shardDelegator) search(ctx context.Context, req *querypb.SearchRequest, sealed []SnapshotItem, growing []SegmentEntry, sealedRowCount map[int64]int64) ([]*internalpb.SearchResults, error) {
	log := sd.getLogger(ctx)
	if req.Req.IgnoreGrowing {
		growing = []SegmentEntry{}
	}

	if paramtable.Get().QueryNodeCfg.EnableSegmentPrune.GetAsBool() {
		func() {
			sd.partitionStatsMut.RLock()
			defer sd.partitionStatsMut.RUnlock()
			PruneSegments(ctx, sd.partitionStats, req.GetReq(), nil, sd.collection.Schema(), sealed,
				PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		}()
	}

	if paramtable.Get().QueryNodeCfg.EnableSegmentFilter.GetAsBool() {
		PruneSealedSegmentsByPKFilter(ctx,
			req.GetReq().GetSerializedExprPlan(),
			req.GetReq().GetPkFilter(),
			sealed,
			req.GetReq().GetCollectionID(),
			metrics.SearchLabel,
		)
	}

	avgdl, skipSearch, err := sd.prepareSearchFunction(ctx, req.GetReq())
	if err != nil {
		return nil, err
	}
	if skipSearch {
		log.Warn("search bm25 from empty data, skip search", zap.String("channel", sd.vchannelName), zap.Float64("avgdl", avgdl))
		return []*internalpb.SearchResults{}, nil
	}

	// get final sealedNum after possible segment prune
	sealedNum := lo.SumBy(sealed, func(item SnapshotItem) int { return len(item.Segments) })
	log.Debug("search segments...",
		zap.Int("sealedNum", sealedNum),
		zap.Int("growingNum", len(growing)),
	)

	indexType := sd.collection.GetIndexType(req.GetReq().GetFieldId())
	req, err = optimizers.OptimizeSearchParams(ctx, req, sd.queryHook, sealedNum, indexType)
	if err != nil {
		log.Warn("failed to optimize search params", zap.Error(err))
		return nil, err
	}
	tasks, err := organizeSubTask(ctx, req, sealed, growing, sd, true, sd.modifySearchRequest)
	if err != nil {
		log.Warn("Search organizeSubTask failed", zap.Error(err))
		return nil, err
	}
	// executeSubTasks only evaluates coverage after a task fails. Build the
	// scoped denominator there so successful searches do not allocate the map.
	evaluator := func(taskType string, successSegments typeutil.Set[int64], failureSegments []int64, errors []error) (bool, float64) {
		effectiveSealedRowCount := make(map[int64]int64)
		for _, item := range sealed {
			for _, seg := range item.Segments {
				if cnt, ok := sealedRowCount[seg.SegmentID]; ok {
					effectiveSealedRowCount[seg.SegmentID] = cnt
				}
			}
		}
		// Keep required offline/unloaded segments in scope. An empty map rejects
		// partial results, so a growing-only failure still fails the search.
		return NewRowCountBasedEvaluator(effectiveSealedRowCount)(taskType, successSegments, failureSegments, errors)
	}
	results, err := executeSubTasks(ctx, tasks, evaluator, func(ctx context.Context, req *querypb.SearchRequest, worker cluster.Worker) (*internalpb.SearchResults, error) {
		ctx = workerReadContext(ctx)
		resp, err := worker.SearchSegments(ctx, req)
		sd.handleWorkerReadError(ctx, req.GetScope(), req.GetReq().GetBase().GetTargetID(), err)
		return resp, err
	}, "Search", log)
	if err != nil {
		log.Warn("Delegator search failed", zap.Error(err))
		return nil, err
	}

	log.Debug("Delegator search done", zap.Int("results", len(results)))

	return results, nil
}

// Search preforms search operation on shard.
func (sd *shardDelegator) Search(ctx context.Context, req *querypb.SearchRequest) ([]*internalpb.SearchResults, error) {
	log := sd.getLogger(ctx)
	if err := sd.lifetime.Add(sd.IsWorking); err != nil {
		return nil, err
	}
	defer sd.lifetime.Done()

	if !funcutil.SliceContain(req.GetDmlChannels(), sd.vchannelName) {
		log.Warn("delegator received search request not belongs to it",
			zap.Strings("reqChannels", req.GetDmlChannels()),
		)
		return nil, merr.WrapErrChannelMisrouted(sd.vchannelName, fmt.Sprintf("request channels %v", req.GetDmlChannels()))
	}

	req.Req.GuaranteeTimestamp = sd.speedupGuranteeTS(
		ctx,
		req.Req.GetConsistencyLevel(),
		req.Req.GetGuaranteeTimestamp(),
		req.Req.GetMvccTimestamp(),
		req.Req.GetIsIterator(),
	)

	partialResultRequiredDataRatio := paramtable.Get().QueryNodeCfg.PartialResultRequiredDataRatio.GetAsFloat()
	// wait tsafe
	waitTr := timerecord.NewTimeRecorder("wait tSafe")
	var tSafe uint64
	var err error
	if partialResultRequiredDataRatio >= 1.0 {
		tSafe, err = sd.waitTSafe(ctx, req.Req.GuaranteeTimestamp)
	} else {
		// partial search enabled, could ignore streaming data
		tSafe = sd.GetTSafe()
	}

	metrics.QueryNodeSQLatencyWaitTSafe.WithLabelValues(
		fmt.Sprint(paramtable.GetNodeID()), metrics.SearchLabel).
		Observe(float64(waitTr.ElapseSpan().Milliseconds()))

	if err != nil {
		log.Warn("delegator search failed to wait tsafe", zap.Error(err))
		return nil, err
	}

	// use tsafe as mvcc timestamp if request not provide it
	if req.GetReq().GetMvccTimestamp() == 0 {
		req.Req.MvccTimestamp = tSafe
	}

	sealed, growing, sealedRowCount, version, err := sd.distribution.PinReadableSegments(partialResultRequiredDataRatio, req.GetReq().GetPartitionIDs()...)
	if err != nil {
		log.Warn("delegator failed to search, current distribution is not serviceable", zap.Error(err))
		return nil, err
	}
	defer sd.distribution.Unpin(version)

	if req.GetReq().GetIsAdvanced() {
		futures := make([]*conc.Future[*internalpb.SearchResults], len(req.GetReq().GetSubReqs()))
		for index, subReq := range req.GetReq().GetSubReqs() {
			newRequest := &internalpb.SearchRequest{
				Base:                    req.GetReq().GetBase(),
				ReqID:                   req.GetReq().GetReqID(),
				DbID:                    req.GetReq().GetDbID(),
				CollectionID:            req.GetReq().GetCollectionID(),
				PartitionIDs:            subReq.GetPartitionIDs(),
				Dsl:                     subReq.GetDsl(),
				PlaceholderGroup:        subReq.GetPlaceholderGroup(),
				DslType:                 subReq.GetDslType(),
				SerializedExprPlan:      subReq.GetSerializedExprPlan(),
				OutputFieldsId:          req.GetReq().GetOutputFieldsId(),
				MvccTimestamp:           req.GetReq().GetMvccTimestamp(),
				GuaranteeTimestamp:      req.GetReq().GetGuaranteeTimestamp(),
				TimeoutTimestamp:        req.GetReq().GetTimeoutTimestamp(),
				Nq:                      subReq.GetNq(),
				Topk:                    subReq.GetTopk(),
				MetricType:              subReq.GetMetricType(),
				IgnoreGrowing:           subReq.GetIgnoreGrowing(),
				Username:                req.GetReq().GetUsername(),
				IsAdvanced:              false,
				GroupByFieldId:          subReq.GetGroupByFieldId(),
				GroupSize:               subReq.GetGroupSize(),
				FieldId:                 subReq.GetFieldId(),
				IsTopkReduce:            req.GetReq().GetIsTopkReduce(),
				IsIterator:              req.GetReq().GetIsIterator(),
				CollectionTtlTimestamps: req.GetReq().GetCollectionTtlTimestamps(),
				AnalyzerName:            subReq.GetAnalyzerName(),
				PkFilter:                common.PkFilterNoPkFilter, // hybrid search sub-requests rarely have PK predicates, skip unmarshal
			}
			future := conc.Go(func() (*internalpb.SearchResults, error) {
				searchReq := &querypb.SearchRequest{
					Req:             newRequest,
					DmlChannels:     req.GetDmlChannels(),
					TotalChannelNum: req.GetTotalChannelNum(),
				}
				searchReq.Req.GuaranteeTimestamp = req.GetReq().GetGuaranteeTimestamp()
				searchReq.Req.TimeoutTimestamp = req.GetReq().GetTimeoutTimestamp()
				if searchReq.GetReq().GetMvccTimestamp() == 0 {
					searchReq.GetReq().MvccTimestamp = tSafe
				}
				searchReq.Req.CollectionTtlTimestamps = req.GetReq().GetCollectionTtlTimestamps()
				subSealed, subGrowing := filterSegmentsByPartition(sealed, growing, subReq.GetPartitionIDs())
				results, err := sd.search(ctx, searchReq, subSealed, subGrowing, sealedRowCount)
				if err != nil {
					return nil, err
				}

				return segments.ReduceSearchOnQueryNode(ctx,
					results,
					reduce.NewReduceSearchResultInfo(searchReq.GetReq().GetNq(),
						searchReq.GetReq().GetTopk()).WithMetricType(searchReq.GetReq().GetMetricType()).
						WithGroupByField(searchReq.GetReq().GetGroupByFieldId()).
						WithGroupSize(searchReq.GetReq().GetGroupSize()))
			})
			futures[index] = future
		}

		err = conc.AwaitAll(futures...)
		if err != nil {
			return nil, err
		}
		results := make([]*internalpb.SearchResults, len(futures))
		for i, future := range futures {
			result := future.Value()
			if result.GetStatus().GetErrorCode() != commonpb.ErrorCode_Success {
				log.Debug("delegator hybrid search failed",
					zap.String("reason", result.GetStatus().GetReason()))
				return nil, merr.Error(result.GetStatus())
			}
			results[i] = result
		}
		return results, nil
	}
	return sd.search(ctx, req, sealed, growing, sealedRowCount)
}

func (sd *shardDelegator) QueryStream(ctx context.Context, req *querypb.QueryRequest, srv streamrpc.QueryStreamServer) error {
	log := sd.getLogger(ctx)
	if !sd.Serviceable() {
		return merr.WrapErrServiceUnavailable("delegator", "not serviceable")
	}

	if !funcutil.SliceContain(req.GetDmlChannels(), sd.vchannelName) {
		log.Warn("deletgator received query request not belongs to it",
			zap.Strings("reqChannels", req.GetDmlChannels()),
		)
		return merr.WrapErrChannelMisrouted(sd.vchannelName, fmt.Sprintf("request channels %v", req.GetDmlChannels()))
	}

	req.Req.GuaranteeTimestamp = sd.speedupGuranteeTS(
		ctx,
		req.Req.GetConsistencyLevel(),
		req.Req.GetGuaranteeTimestamp(),
		req.Req.GetMvccTimestamp(),
		req.Req.GetIsIterator(),
	)

	// wait tsafe
	waitTr := timerecord.NewTimeRecorder("wait tSafe")
	tSafe, err := sd.waitTSafe(ctx, req.Req.GetGuaranteeTimestamp())
	metrics.QueryNodeSQLatencyWaitTSafe.WithLabelValues(
		fmt.Sprint(paramtable.GetNodeID()), contextutil.GetQueryLabel(ctx)).
		Observe(float64(waitTr.ElapseSpan().Milliseconds()))
	if err != nil {
		log.Warn("delegator query failed to wait tsafe", zap.Error(err))
		return err
	}

	// use tsafe as mvcc timestamp if request not provide it
	if req.GetReq().GetMvccTimestamp() == 0 {
		req.Req.MvccTimestamp = tSafe
	}

	sealed, growing, sealedRowCount, version, err := sd.distribution.PinReadableSegments(float64(1.0), req.GetReq().GetPartitionIDs()...)
	if err != nil {
		log.Warn("delegator failed to query, current distribution is not serviceable", zap.Error(err))
		return err
	}
	defer sd.distribution.Unpin(version)

	if req.Req.IgnoreGrowing {
		growing = []SegmentEntry{}
	}

	if paramtable.Get().QueryNodeCfg.EnableSegmentFilter.GetAsBool() {
		PruneSealedSegmentsByPKFilter(ctx,
			req.GetReq().GetSerializedExprPlan(),
			req.GetReq().GetPkFilter(),
			sealed,
			req.GetReq().GetCollectionID(),
			metrics.QueryLabel,
		)
	}

	log.Info("query stream segments...",
		zap.Int("sealedNum", len(sealed)),
		zap.Int("growingNum", len(growing)),
	)
	tasks, err := organizeSubTask(ctx, req, sealed, growing, sd, true, sd.modifyQueryRequest)
	if err != nil {
		log.Warn("query organizeSubTask failed", zap.Error(err))
		return err
	}

	_, err = executeSubTasks(ctx, tasks, NewRowCountBasedEvaluator(sealedRowCount), func(ctx context.Context, req *querypb.QueryRequest, worker cluster.Worker) (*internalpb.RetrieveResults, error) {
		// ClientBase only retries stream creation; it never replays received data.
		ctx = workerReadContext(ctx)
		err := worker.QueryStreamSegments(ctx, req, srv)
		sd.handleWorkerReadError(ctx, req.GetScope(), req.GetReq().GetBase().GetTargetID(), err)
		return nil, err
	}, "QueryStream", log)
	if err != nil {
		log.Warn("Delegator query stream failed", zap.Error(err))
		return err
	}

	log.Info("Delegator QueryStream done")

	return nil
}

// Query performs query operation on shard.
func (sd *shardDelegator) Query(ctx context.Context, req *querypb.QueryRequest) ([]*internalpb.RetrieveResults, error) {
	log := sd.getLogger(ctx)
	if err := sd.lifetime.Add(sd.IsWorking); err != nil {
		return nil, err
	}
	defer sd.lifetime.Done()

	if !funcutil.SliceContain(req.GetDmlChannels(), sd.vchannelName) {
		log.Warn("delegator received query request not belongs to it",
			zap.Strings("reqChannels", req.GetDmlChannels()),
		)
		return nil, merr.WrapErrChannelMisrouted(sd.vchannelName, fmt.Sprintf("request channels %v", req.GetDmlChannels()))
	}

	req.Req.GuaranteeTimestamp = sd.speedupGuranteeTS(
		ctx,
		req.Req.GetConsistencyLevel(),
		req.Req.GetGuaranteeTimestamp(),
		req.Req.GetMvccTimestamp(),
		req.Req.GetIsIterator(),
	)

	// wait tsafe
	waitTr := timerecord.NewTimeRecorder("wait tSafe")
	tSafe, err := sd.waitTSafe(ctx, req.Req.GuaranteeTimestamp)

	metrics.QueryNodeSQLatencyWaitTSafe.WithLabelValues(
		fmt.Sprint(paramtable.GetNodeID()), contextutil.GetQueryLabel(ctx)).
		Observe(float64(waitTr.ElapseSpan().Milliseconds()))

	if err != nil {
		log.Warn("delegator query failed to wait tsafe", zap.Error(err))
		return nil, err
	}

	// use tsafe as mvcc timestamp if request not provide it
	if req.GetReq().GetMvccTimestamp() == 0 {
		req.Req.MvccTimestamp = tSafe
	}

	sealed, growing, sealedRowCount, version, err := sd.distribution.PinReadableSegments(float64(1.0), req.GetReq().GetPartitionIDs()...)
	if err != nil {
		log.Warn("delegator failed to query, current distribution is not serviceable", zap.Error(err))
		return nil, err
	}
	defer sd.distribution.Unpin(version)

	if req.Req.IgnoreGrowing {
		growing = []SegmentEntry{}
	}

	if paramtable.Get().QueryNodeCfg.EnableSegmentPrune.GetAsBool() {
		func() {
			sd.partitionStatsMut.RLock()
			defer sd.partitionStatsMut.RUnlock()
			PruneSegments(ctx, sd.partitionStats, nil, req.GetReq(), sd.collection.Schema(), sealed, PruneInfo{paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		}()
	}

	if paramtable.Get().QueryNodeCfg.EnableSegmentFilter.GetAsBool() {
		PruneSealedSegmentsByPKFilter(ctx,
			req.GetReq().GetSerializedExprPlan(),
			req.GetReq().GetPkFilter(),
			sealed,
			req.GetReq().GetCollectionID(),
			metrics.QueryLabel,
		)
	}

	sealedNum := lo.SumBy(sealed, func(item SnapshotItem) int { return len(item.Segments) })
	log.Debug("query segments...",
		zap.Uint64("mvcc", req.GetReq().GetMvccTimestamp()),
		zap.Int("sealedNum", sealedNum),
		zap.Int("growingNum", len(growing)),
	)
	tasks, err := organizeSubTask(ctx, req, sealed, growing, sd, true, sd.modifyQueryRequest)
	if err != nil {
		log.Warn("query organizeSubTask failed", zap.Error(err))
		return nil, err
	}

	results, err := executeSubTasks(ctx, tasks, NewRowCountBasedEvaluator(sealedRowCount), func(ctx context.Context, req *querypb.QueryRequest, worker cluster.Worker) (*internalpb.RetrieveResults, error) {
		ctx = workerReadContext(ctx)
		resp, err := worker.QuerySegments(ctx, req)
		sd.handleWorkerReadError(ctx, req.GetScope(), req.GetReq().GetBase().GetTargetID(), err)
		return resp, err
	}, "Query", log)
	if err != nil {
		log.Warn("Delegator query failed", zap.Error(err))
		return nil, err
	}

	log.Debug("Delegator Query done")
	if log.Core().Enabled(zap.DebugLevel) {
		sealedIDs := lo.FlatMap(sealed, func(item SnapshotItem, _ int) []int64 {
			return lo.Map(item.Segments, func(segment SegmentEntry, _ int) int64 {
				return segment.SegmentID
			})
		})
		slices.Sort(sealedIDs)
		growingIDs := lo.Map(growing, func(item SegmentEntry, _ int) int64 {
			return item.SegmentID
		})
		slices.Sort(growingIDs)
		log.Debug("execute count on segments...",
			zap.Int64s("sealedIDs", sealedIDs),
			zap.Int64s("growingIDs", growingIDs),
		)
	}

	return results, nil
}

// GetStatistics returns statistics aggregated by delegator.
func (sd *shardDelegator) GetStatistics(ctx context.Context, req *querypb.GetStatisticsRequest) ([]*internalpb.GetStatisticsResponse, error) {
	log := sd.getLogger(ctx)
	if err := sd.lifetime.Add(sd.IsWorking); err != nil {
		return nil, err
	}
	defer sd.lifetime.Done()

	if !funcutil.SliceContain(req.GetDmlChannels(), sd.vchannelName) {
		log.Warn("delegator received GetStatistics request not belongs to it",
			zap.Strings("reqChannels", req.GetDmlChannels()),
		)
		return nil, merr.WrapErrChannelMisrouted(sd.vchannelName, fmt.Sprintf("GetStatistics channels %v", req.GetDmlChannels()))
	}

	// wait tsafe
	sd.updateLatestRequiredMVCCTimestamp(req.Req.GuaranteeTimestamp)
	_, err := sd.waitTSafe(ctx, req.Req.GuaranteeTimestamp)
	if err != nil {
		log.Warn("delegator GetStatistics failed to wait tsafe", zap.Error(err))
		return nil, err
	}

	sealed, growing, sealedRowCount, version, err := sd.distribution.PinReadableSegments(1.0, req.Req.GetPartitionIDs()...)
	if err != nil {
		log.Warn("delegator failed to GetStatistics, current distribution is not servicable")
		return nil, merr.WrapErrChannelNotAvailable(sd.vchannelName, "distribution is not serviceable")
	}
	defer sd.distribution.Unpin(version)

	tasks, err := organizeSubTask(ctx, req, sealed, growing, sd, true, func(req *querypb.GetStatisticsRequest, scope querypb.DataScope, segmentIDs []int64, targetID int64) *querypb.GetStatisticsRequest {
		// Shallow copy inner request with new Base (each copy needs different TargetID)
		innerReq := req.GetReq()
		return &querypb.GetStatisticsRequest{
			Req: &internalpb.GetStatisticsRequest{
				Base:               &commonpb.MsgBase{TargetID: targetID},
				DbID:               innerReq.GetDbID(),
				CollectionID:       innerReq.GetCollectionID(),
				PartitionIDs:       innerReq.GetPartitionIDs(), // Shallow copy: Same underlying slice
				TravelTimestamp:    innerReq.GetTravelTimestamp(),
				GuaranteeTimestamp: innerReq.GetGuaranteeTimestamp(),
				TimeoutTimestamp:   innerReq.GetTimeoutTimestamp(),
			},
			DmlChannels:     req.GetDmlChannels(), // Shallow copy: Same underlying slice
			SegmentIDs:      segmentIDs,
			FromShardLeader: true,
			Scope:           scope,
		}
	})
	if err != nil {
		log.Warn("Get statistics organizeSubTask failed", zap.Error(err))
		return nil, err
	}

	results, err := executeSubTasks(ctx, tasks, NewRowCountBasedEvaluator(sealedRowCount), func(ctx context.Context, req *querypb.GetStatisticsRequest, worker cluster.Worker) (*internalpb.GetStatisticsResponse, error) {
		ctx = retry.WithMaxAttemptsContext(ctx, 1)
		resp, err := worker.GetStatistics(ctx, req)
		sd.handleWorkerReadError(ctx, req.GetScope(), req.GetReq().GetBase().GetTargetID(), err)
		return resp, err
	}, "GetStatistics", log)
	if err != nil {
		log.Warn("Delegator get statistics failed", zap.Error(err))
		return nil, err
	}

	return results, nil
}

func (sd *shardDelegator) GetDeleteBufferSize() (entryNum int64, memorySize int64) {
	return sd.deleteBuffer.Size()
}

type subTask[T any] struct {
	req          T
	targetID     int64
	worker       cluster.Worker
	nodeNotFound bool
}

func organizeSubTask[T any](ctx context.Context,
	req T,
	sealed []SnapshotItem,
	growing []SegmentEntry,
	sd *shardDelegator,
	skipEmpty bool,
	modify func(T, querypb.DataScope, []int64, int64) T,
) ([]subTask[T], error) {
	log := sd.getLogger(ctx)
	result := make([]subTask[T], 0, len(sealed)+1)

	packSubTask := func(segments []SegmentEntry, workerID int64, scope querypb.DataScope) error {
		segmentIDs := lo.Map(segments, func(item SegmentEntry, _ int) int64 {
			return item.SegmentID
		})
		if skipEmpty && len(segmentIDs) == 0 {
			return nil
		}
		// update request
		req := modify(req, scope, segmentIDs, workerID)

		// Unavailable-segment placeholders have no worker. Looking up node -1
		// would unnecessarily query the session registry before failing.
		var worker cluster.Worker
		var nodeNotFound bool
		if workerID != -1 {
			var err error
			worker, err = sd.workerManager.GetWorker(ctx, workerID)
			if err != nil {
				log.Warn("failed to get worker for sub task",
					zap.Int64("nodeID", workerID),
					zap.Int64s("segments", segmentIDs),
					zap.Error(err),
				)
				if scope == querypb.DataScope_Historical && workerID != paramtable.GetNodeID() && errors.Is(err, merr.ErrNodeNotFound) {
					sd.markNodeOffline(workerID)
					nodeNotFound = true
				}
			}
		}

		result = append(result, subTask[T]{
			req:          req,
			targetID:     workerID,
			worker:       worker,
			nodeNotFound: nodeNotFound,
		})
		return nil
	}

	for _, entry := range sealed {
		err := packSubTask(entry.Segments, entry.NodeID, querypb.DataScope_Historical)
		if err != nil {
			return nil, err
		}
	}

	packSubTask(growing, paramtable.GetNodeID(), querypb.DataScope_Streaming)

	return result, nil
}

func executeSubTasks[T any, R interface {
	GetStatus() *commonpb.Status
}](ctx context.Context, tasks []subTask[T], evaluator PartialResultEvaluator, execute func(context.Context, T, cluster.Worker) (R, error), taskType string, log *log.MLogger,
) ([]R, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var partialResultRequiredDataRatio float64
	if taskType == "Search" {
		partialResultRequiredDataRatio = paramtable.Get().QueryNodeCfg.PartialResultRequiredDataRatio.GetAsFloat()
	} else {
		partialResultRequiredDataRatio = 1.0
	}

	wg, ctx := errgroup.WithContext(ctx)
	type channelResult struct {
		nodeID   int64
		segments []int64
		result   R
		err      error
	}
	// Buffered channel to collect results from all goroutines
	resultCh := make(chan channelResult, len(tasks))
	for _, task := range tasks {
		task := task // capture loop variable
		wg.Go(func() error {
			var result R
			var err error
			if task.targetID == -1 || task.worker == nil {
				var segments []int64
				if req, ok := any(task.req).(interface{ GetSegmentIDs() []int64 }); ok {
					segments = req.GetSegmentIDs()
				} else {
					segments = []int64{}
				}
				if task.targetID == -1 {
					// Loading or target sync can make these segments readable again.
					err = merr.WrapErrServiceUnavailableMsg("segments not ready for query: %v", segments[:min(len(segments), 10)])
				} else {
					err = merr.WrapErrServiceInternalMsg("segments not loaded in any worker: %v", segments[:min(len(segments), 10)])
				}
			} else {
				result, err = execute(ctx, task.req, task.worker)
				if result.GetStatus().GetErrorCode() != commonpb.ErrorCode_Success {
					err = merr.Wrapf(merr.Error(result.GetStatus()), "worker(%d) query failed", task.targetID)
				}
			}

			if err != nil {
				log.Warn("failed to execute sub task",
					zap.String("taskType", taskType),
					zap.Int64("nodeID", task.targetID),
					zap.Error(err),
				)
				// check if partial result is disabled, if so, let all sub tasks fail fast
				if partialResultRequiredDataRatio == 1 {
					return err
				}
			}

			taskResult := channelResult{
				nodeID: task.targetID,
				result: result,
				err:    err,
			}
			if req, ok := any(task.req).(interface{ GetSegmentIDs() []int64 }); ok {
				taskResult.segments = req.GetSegmentIDs()
			}
			resultCh <- taskResult
			return nil
		})
	}

	// Wait for all tasks to complete
	if err := wg.Wait(); err != nil {
		log.Warn("some tasks failed to complete",
			zap.String("taskType", taskType),
			zap.Error(err),
		)
		return nil, err
	}
	close(resultCh)

	successSegmentList := typeutil.NewSet[int64]()
	failureSegmentList := make([]int64, 0)
	var errors []error

	// Collect results
	results := make([]R, 0, len(tasks))
	for item := range resultCh {
		if item.err == nil {
			successSegmentList.Insert(item.segments...)
			results = append(results, item.result)
		} else {
			failureSegmentList = append(failureSegmentList, item.segments...)
			errors = append(errors, item.err)
		}
	}

	if len(errors) == 0 {
		return results, nil
	}

	// Use evaluator to determine if partial results should be returned
	if evaluator != nil {
		shouldReturnPartial, accessedDataRatio := evaluator(taskType, successSegmentList, failureSegmentList, errors)
		if shouldReturnPartial {
			log.Info("partial result executed successfully",
				zap.String("taskType", taskType),
				zap.Float64("accessedDataRatio", accessedDataRatio),
				zap.Int64s("failureSegmentList", failureSegmentList),
			)
			return results, nil
		}
	}

	return nil, merr.Combine(errors...)
}

// speedupGuranteeTS returns the guarantee timestamp for strong consistency search.
// TODO: we just make a speedup right now, but in the future, we will make the mvcc and guarantee timestamp same.
func (sd *shardDelegator) speedupGuranteeTS(
	ctx context.Context,
	cl commonpb.ConsistencyLevel,
	guaranteeTS uint64,
	mvccTS uint64,
	isIterator bool,
) uint64 {
	// because the mvcc speed up will make the guarantee timestamp smaller.
	// and the update latest required mvcc timestamp and mvcc speed up are executed concurrently.
	// so we update the latest required mvcc timestamp first, then the mvcc speed up will not affect the latest required mvcc timestamp.
	// to make the new incoming mvcc can be seen by the timetick_slowdowner.
	sd.updateLatestRequiredMVCCTimestamp(guaranteeTS)

	// when 1. streaming service is disable,
	// 2. consistency level is not strong,
	// 3. cannot speed iterator, because current client of milvus doesn't support shard level mvcc.
	if isIterator || cl != commonpb.ConsistencyLevel_Strong || mvccTS != 0 {
		return guaranteeTS
	}
	// use the mvcc timestamp of the wal as the guarantee timestamp to make fast strong consistency search.
	if mvcc, err := streaming.WAL().Local().GetLatestMVCCTimestampIfLocal(ctx, sd.vchannelName); err == nil && mvcc < guaranteeTS {
		return mvcc
	}
	return guaranteeTS
}

// waitTSafe returns when tsafe listener notifies a timestamp which meet the guarantee ts.
func (sd *shardDelegator) waitTSafe(ctx context.Context, ts uint64) (uint64, error) {
	ctx, sp := otel.Tracer(typeutil.QueryNodeRole).Start(ctx, "Delegator-waitTSafe")
	defer sp.End()
	log := sd.getLogger(ctx)

	// Fast path: tSafe already meets the guarantee timestamp.
	latestTSafe := sd.tsafeNotifier.Current()
	if latestTSafe >= ts {
		return latestTSafe, nil
	}

	// Slow path: tSafe has not yet reached the guarantee timestamp,
	// wait for tSafe to advance.

	// check whether tsafe downgraded
	if paramtable.Get().QueryNodeCfg.DowngradeTsafe.GetAsBool() {
		log.WithRateGroup("downgradeTsafe", 1, 60).RatedWarn(10, "downgrade tsafe", zap.Uint64("latestTSafe", latestTSafe), zap.Uint64("ts", ts))
		return latestTSafe, nil
	}
	// check lag duration too large
	st, _ := tsoutil.ParseTS(latestTSafe)
	gt, _ := tsoutil.ParseTS(ts)
	lag := gt.Sub(st)
	maxLag := paramtable.Get().QueryNodeCfg.MaxTimestampLag.GetAsDuration(time.Second)
	if lag > maxLag {
		log.Warn("guarantee and serviceable ts larger than MaxLag",
			zap.Time("guaranteeTime", gt),
			zap.Time("serviceableTime", st),
			zap.Duration("lag", lag),
			zap.Duration("maxTsLag", maxLag),
		)
		return 0, WrapErrTsLagTooLarge(sd.vchannelName, lag, maxLag)
	}

	// Stall detection: if tSafe does not advance within stallTimeout, return
	// a retryable error so the proxy can failover to another replica.
	// This handles cases where the WAL consumption pipeline is blocked
	// (e.g. forward delete retrying against a dead QueryNode).
	stallTimeout := paramtable.Get().QueryNodeCfg.WaitTsafeStallTimeout.GetAsDurationByParse()

	if !sd.Serviceable() {
		return 0, merr.WrapErrChannelNotAvailable(sd.vchannelName, "delegator closed during wait tsafe")
	}
	var err error
	current := sd.tsafeNotifier.Current()
	if stallTimeout <= 0 && current < ts {
		// The legacy configuration treats a nonpositive timeout as already expired.
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		err = syncutil.ErrWatermarkStalled
	} else {
		current, err = sd.tsafeNotifier.WaitWithStallTimeout(ctx, ts, stallTimeout)
	}
	if errors.Is(err, syncutil.ErrWatermarkStalled) {
		log.Warn("tsafe stall detected, fast-fail to allow proxy failover",
			zap.Uint64("currentTsafe", current),
			zap.Uint64("targetTs", ts),
			zap.Duration("stallTimeout", stallTimeout),
		)
		return 0, WrapErrTsLagTooLarge(sd.vchannelName, gt.Sub(st), stallTimeout)
	}
	if err != nil {
		return 0, err
	}
	if !sd.Serviceable() {
		return 0, merr.WrapErrChannelNotAvailable(sd.vchannelName, "delegator closed during wait tsafe")
	}
	return current, nil
}

// GetLatestRequiredMVCCTimeTick returns the latest required mvcc timestamp for the delegator.
func (sd *shardDelegator) GetLatestRequiredMVCCTimeTick() uint64 {
	if sd.catchingUpStreamingData.Load() {
		// delegator need to catch up the streaming data when startup,
		// If the empty timetick is filtered, the load operation will be blocked.
		// We want the delegator to catch up the streaming data, and load done as soon as possible,
		// so we always return the current time as the latest required mvcc timestamp.
		return tsoutil.GetCurrentTime()
	}
	return sd.latestRequiredMVCCTimeTick.Load()
}

// updateLatestRequiredMVCCTimestamp updates the latest required mvcc timestamp for the delegator.
func (sd *shardDelegator) updateLatestRequiredMVCCTimestamp(ts uint64) {
	for {
		previousTs := sd.latestRequiredMVCCTimeTick.Load()
		if ts <= previousTs {
			return
		}
		if sd.latestRequiredMVCCTimeTick.CompareAndSwap(previousTs, ts) {
			return
		}
	}
}

// updateTSafe read current tsafe value from tsafeManager.
func (sd *shardDelegator) UpdateTSafe(tsafe uint64) {
	log := sd.getLogger(context.Background()).WithRateGroup(fmt.Sprintf("UpdateTSafe-%s", sd.vchannelName), 1, 60)
	if !sd.tsafeNotifier.Advance(tsafe) {
		return
	}

	// Check if caught up with streaming data (all fields are atomic, no lock needed)
	if sd.catchingUpStreamingData.Load() {
		lagThreshold := paramtable.Get().QueryNodeCfg.CatchUpStreamingDataTsLag.GetAsDurationByParse()
		if lagThreshold > 0 {
			tsafeTime := tsoutil.PhysicalTime(tsafe)
			lag := time.Since(tsafeTime)
			caughtUp := lag <= lagThreshold
			log.RatedInfo(10, "delegator catching up streaming data progress",
				zap.String("channel", sd.vchannelName),
				zap.Duration("lag", lag),
				zap.Duration("threshold", lagThreshold),
				zap.Bool("caughtUp", caughtUp))
			if caughtUp {
				sd.catchingUpStreamingData.Store(false)
				sd.notifyLeaderViewUpdated()
			}
		}
	}
}

func (sd *shardDelegator) GetTSafe() uint64 {
	return sd.tsafeNotifier.Current()
}

// CatchingUpStreamingData returns true if delegator is still catching up with streaming data.
func (sd *shardDelegator) CatchingUpStreamingData() bool {
	return sd.catchingUpStreamingData.Load()
}

func (sd *shardDelegator) UpdateSchema(ctx context.Context, schema *schemapb.CollectionSchema, schVersion uint64) error {
	log := sd.getLogger(ctx)
	if err := sd.lifetime.Add(sd.IsWorking); err != nil {
		return err
	}
	defer sd.lifetime.Done()

	log.Info("delegator received update schema event")

	sd.schemaChangeMutex.Lock()
	defer sd.schemaChangeMutex.Unlock()

	// set updated schema version as load barrier
	// prevent concurrent load segment with old schema
	sd.schemaVersion = schVersion

	sealed, growing, version := sd.distribution.PinOnlineSegments()
	defer sd.distribution.Unpin(version)

	// PinOnlineSegments can leave an empty group for an offline sealed worker.
	// Keep the local streaming worker as a target even when it has no segments.
	sealed = lo.Filter(sealed, func(item SnapshotItem, _ int) bool { return len(item.Segments) > 0 && item.NodeID > 0 })

	log.Info("update schema targets...",
		zap.Int("sealedNum", len(sealed)),
		zap.Int("growingNum", len(growing)),
	)

	tasks, err := organizeSubTask(ctx, &querypb.UpdateSchemaRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithSourceID(paramtable.GetNodeID()),
		),
		CollectionID: sd.collectionID,
		Schema:       schema,
		Version:      schVersion,
	},
		sealed,
		growing,
		sd,
		false, // don't skip empty
		func(req *querypb.UpdateSchemaRequest, scope querypb.DataScope, segmentIDs []int64, targetID int64) *querypb.UpdateSchemaRequest {
			nodeReq := typeutil.Clone(req)
			nodeReq.GetBase().TargetID = targetID
			return nodeReq
		})
	if err != nil {
		return err
	}
	// Skip gone historical workers that were just marked offline above; their
	// segments will reload with the new schema on a live worker.
	tasks = lo.Filter(tasks, func(task subTask[*querypb.UpdateSchemaRequest], _ int) bool {
		return !task.nodeNotFound
	})

	_, err = executeSubTasks(ctx, tasks, nil, func(ctx context.Context, req *querypb.UpdateSchemaRequest, worker cluster.Worker) (*StatusWrapper, error) {
		targetID := req.GetBase().GetTargetID()
		var status *commonpb.Status
		refreshWorker := false
		err := retry.Do(ctx, func() error {
			if refreshWorker && targetID != paramtable.GetNodeID() {
				freshWorker, getErr := sd.workerManager.GetWorker(ctx, targetID)
				if getErr != nil {
					if errors.Is(getErr, merr.ErrNodeNotFound) {
						sd.markNodeOffline(targetID)
						status = merr.Success()
						return nil
					}
					return getErr
				}
				worker = freshWorker
				refreshWorker = false
			}
			rpcCtx := retry.WithMaxAttemptsContext(ctx, 1)
			var err error
			status, err = worker.UpdateSchema(rpcCtx, req)
			err = merr.CheckRPCCall(status, err)
			if err == nil || targetID == paramtable.GetNodeID() {
				return err
			}
			if grpcclient.IsConnectionClosingErr(err) && ctx.Err() == nil {
				freshWorker, getErr := sd.workerManager.GetWorker(ctx, targetID)
				if getErr == nil {
					worker = freshWorker
					return err
				}
				err = getErr
			}
			switch {
			case grpcclient.IsServerIDMismatchErr(err):
				sd.evictWorker(targetID)
			case errors.Is(err, merr.ErrNodeNotFound):
				sd.markNodeOffline(targetID)
			default:
				if shouldProbeWorkerOffline(ctx, err) {
					// Probe the worker session asynchronously and re-fetch on the next retry.
					// Once etcd confirms the session is gone, GetWorker returns ErrNodeNotFound
					// and this worker is marked offline and skipped; while its lease is still
					// alive it cannot be distinguished from a live partitioned node and keeps
					// retrying per existing contract.
					sd.handleWorkerReadError(ctx, querypb.DataScope_Historical, targetID, err)
					refreshWorker = true
				}
				return err
			}
			status = merr.Success()
			return nil
		},
			retry.Attempts(updateSchemaWorkerRetryCount+1),
			retry.Sleep(updateSchemaWorkerRetryInitialBackoff),
			retry.MaxSleepTime(updateSchemaWorkerRetryMaxBackoff),
		)
		return (*StatusWrapper)(status), err
	}, "UpdateSchema", log)

	return err
}

type publishedIndexMeta struct {
	infos   []*indexpb.IndexInfo
	version int64
	// workers holds the nodes known to have applied infos.
	workers typeutil.UniqueSet
	// epoch changes when infos changes, when nodes leave workers and when a
	// load may have given a node an older list. SyncIndexMeta sends its RPCs
	// without holding indexMetaMu, so it adds the nodes it reached to workers
	// only if epoch did not change meanwhile.
	epoch uint64
	// unsupported holds the nodes whose QueryNode has no SyncIndexMeta RPC: an
	// older version during a rolling upgrade.
	unsupported typeutil.UniqueSet
}

// SyncIndexMeta publishes a collection index list to every node that serves
// this shard: the nodes of the online sealed segments and the delegator node,
// which serves the growing ones. A node that already has the same list is
// skipped, so a target sync with an unchanged list sends no RPC.
//
// A node of an older version that has no SyncIndexMeta RPC does not fail the
// sync. It keeps the index lists that come with its loads, as before this RPC
// existed, and is not asked again: the call failed with Unimplemented, which
// makes the client reset its connection to the node, and an upgraded node
// comes back as a new process with a new node ID.
//
// A node that is gone does not fail the sync either: it has no session any
// more, or its address now serves another node. Its process has exited or
// exits once it sees that its session is lost, and node IDs are not reused,
// so it serves nothing with any list. Its segments stay in this shard until
// QueryCoord loads them elsewhere or the target drops them, and QueryCoord
// does not load the ones that only the current target has: failing the sync
// would keep both the target and those segments where they are. The node is
// not recorded as having the list. A node that does not answer in time still
// fails the sync, as it may be alive and serve the new target.
func (sd *shardDelegator) SyncIndexMeta(ctx context.Context, indexInfos []*indexpb.IndexInfo, version int64) error {
	if version <= 0 {
		return merr.WrapErrServiceInternal("index publication requires a positive definition version")
	}
	log := sd.getLogger(ctx).With(zap.Int64("indexInfoVersion", version))
	if err := sd.lifetime.Add(sd.NotStopped); err != nil {
		return err
	}
	defer sd.lifetime.Done()

	req := &querypb.SyncIndexMetaRequest{
		Base:             commonpbutil.NewMsgBase(commonpbutil.WithSourceID(paramtable.GetNodeID())),
		CollectionID:     sd.collectionID,
		IndexInfoList:    indexInfos,
		IndexInfoVersion: version,
	}
	targets, epoch := sd.indexMetaSyncTargets(req)
	if len(targets) == 0 {
		return nil
	}

	synced := make([]bool, len(targets))
	unsupported := make([]bool, len(targets))
	gone := make([]bool, len(targets))
	group, gctx := errgroup.WithContext(ctx)
	for i, nodeID := range targets {
		group.Go(func() error {
			worker, err := sd.workerManager.GetWorker(gctx, nodeID)
			if err != nil {
				if errors.Is(err, merr.ErrNodeNotFound) {
					gone[i] = true
					return nil
				}
				return err
			}
			nodeReq := typeutil.Clone(req)
			nodeReq.GetBase().TargetID = nodeID
			if err := merr.CheckRPCCall(worker.SyncIndexMeta(gctx, nodeReq)); err != nil {
				switch {
				case errors.Is(err, merr.ErrServiceUnimplemented):
					unsupported[i] = true
					return nil
				case errors.Is(err, merr.ErrNodeNotFound) || grpcclient.IsServerIDMismatchErr(err):
					gone[i] = true
					return nil
				case grpcclient.IsConnectionClosingErr(err) && gctx.Err() == nil:
					if _, getErr := sd.workerManager.GetWorker(gctx, nodeID); errors.Is(getErr, merr.ErrNodeNotFound) {
						gone[i] = true
						return nil
					}
				}
				return merr.Wrapf(err, "failed to sync index meta to node %d", nodeID)
			}
			synced[i] = true
			return nil
		})
	}
	err := group.Wait()

	var syncedNodes, unsupportedNodes, goneNodes []int64
	sd.indexMetaMu.Lock()
	for i, nodeID := range targets {
		if gone[i] {
			goneNodes = append(goneNodes, nodeID)
		}
		if unsupported[i] {
			sd.indexMeta.unsupported.Insert(nodeID)
			unsupportedNodes = append(unsupportedNodes, nodeID)
		}
		if synced[i] {
			if sd.indexMeta.epoch == epoch {
				sd.indexMeta.workers.Insert(nodeID)
			}
			syncedNodes = append(syncedNodes, nodeID)
		}
	}
	changed := epoch != sd.indexMeta.epoch
	sd.indexMetaMu.Unlock()

	if len(unsupportedNodes) > 0 {
		log.Warn("nodes do not support SyncIndexMeta, they keep the index meta of their loads until they are upgraded",
			zap.Int64s("nodes", unsupportedNodes))
	}
	if len(goneNodes) > 0 {
		log.Warn("nodes are gone, skip syncing index meta to them", zap.Int64s("nodes", goneNodes))
	}
	if err != nil {
		log.Warn("failed to sync index meta", zap.Int64s("nodes", targets), zap.Error(err))
		return err
	}
	if changed {
		return merr.WrapErrServiceNotReadyMsg("index definitions or worker membership changed during publication")
	}
	log.Info("synced index meta", zap.Int64s("nodes", syncedNodes), zap.Int("indexNum", len(indexInfos)))
	return nil
}

// indexMetaSyncTargets records indexInfos as the published list and returns
// the nodes that serve this shard but are not known to have it, together with
// the epoch to check before they are recorded as having it.
func (sd *shardDelegator) indexMetaSyncTargets(req *querypb.SyncIndexMetaRequest) ([]int64, uint64) {
	sd.indexMetaMu.Lock()
	defer sd.indexMetaMu.Unlock()

	if req.GetIndexInfoVersion() < sd.indexMeta.version {
		req.IndexInfoVersion = sd.indexMeta.version
		req.IndexInfoList = sd.indexMeta.infos
	}
	if sd.indexMeta.unsupported == nil {
		sd.indexMeta.unsupported = typeutil.NewUniqueSet()
	}
	if sd.indexMeta.workers == nil || sd.indexMeta.version < req.GetIndexInfoVersion() {
		sd.indexMeta.infos = req.GetIndexInfoList()
		sd.indexMeta.workers = typeutil.NewUniqueSet()
		sd.indexMeta.epoch++
	}
	sd.indexMeta.version = req.GetIndexInfoVersion()

	sealed, _, distVersion := sd.distribution.PinOnlineSegments()
	sd.distribution.Unpin(distVersion)
	nodes := typeutil.NewUniqueSet(paramtable.GetNodeID())
	for _, item := range sealed {
		if len(item.Segments) > 0 {
			nodes.Insert(item.NodeID)
		}
	}
	// Forget the nodes that left the shard. A node that left may release the
	// collection, and WatchDmChannels can then create it there again with an
	// older list (see QueryNode.WatchDmChannels), so the node gets the list
	// again when it comes back.
	if workers := sd.indexMeta.workers.Intersection(nodes); workers.Len() < sd.indexMeta.workers.Len() {
		sd.indexMeta.workers = workers
		sd.indexMeta.epoch++
	}
	targets := nodes.Complement(sd.indexMeta.workers).Complement(sd.indexMeta.unsupported).Collect()
	return targets, sd.indexMeta.epoch
}

// forgetIndexMetaWorker drops a node from the published set after it applied
// an index list older than the published one through a load: if the load
// created the collection on that node, the node does not have the published
// list, so the next SyncIndexMeta sends it again.
func (sd *shardDelegator) forgetIndexMetaWorker(nodeID int64, indexInfos []*indexpb.IndexInfo, version int64) {
	sd.indexMetaMu.Lock()
	defer sd.indexMetaMu.Unlock()
	if sd.indexMeta.workers != nil && version < sd.indexMeta.version && !sameIndexInfos(sd.indexMeta.infos, indexInfos) {
		sd.indexMeta.workers.Remove(nodeID)
		// A SyncIndexMeta in flight may have reached the node before this load.
		sd.indexMeta.epoch++
	}
}

func sameIndexInfos(a, b []*indexpb.IndexInfo) bool {
	if len(a) != len(b) {
		return false
	}
	byID := lo.SliceToMap(a, func(info *indexpb.IndexInfo) (int64, *indexpb.IndexInfo) {
		return info.GetIndexID(), info
	})
	return lo.EveryBy(b, func(info *indexpb.IndexInfo) bool {
		other, ok := byID[info.GetIndexID()]
		return ok && proto.Equal(info, other)
	})
}

type StatusWrapper commonpb.Status

func (w *StatusWrapper) GetStatus() *commonpb.Status {
	return (*commonpb.Status)(w)
}

// Close closes the delegator.
func (sd *shardDelegator) Close() {
	if sd.stopTombstones != nil {
		sd.stopTombstones()
	}
	sd.lifetime.SetState(lifetime.Stopped)
	sd.lifetime.Close()
	// wake all waitTSafe callers so they observe the closed delegator
	sd.tsafeNotifier.Close(merr.WrapErrChannelNotAvailable(sd.vchannelName, "delegator closed during wait tsafe"))
	sd.lifetime.Wait()

	// Mark distribution closed before refunding candidates so stale updates are ignored.
	sd.distribution.Close()

	// Refund all sealed segment candidates in distribution
	sd.distribution.RefundAllCandidates()

	// clean idf oracle
	if sd.idfOracle != nil {
		sd.idfOracle.Close()
	}

	if sd.postLoadConfigHandler != nil {
		paramtable.Get().Unwatch(paramtable.Get().QueryNodeCfg.DelegatorPostLoadConcurrencyFactor.Key, sd.postLoadConfigHandler)
	}

	function.GetManager().Release(sd.collectionID, delegatorFunctionRunnerKey(sd.vchannelName))

	// clean up l0 segment in delete buffer
	start := time.Now()
	sd.deleteBuffer.Clear()
	log.Info("unregister all l0 segments", zap.Duration("cost", time.Since(start)))

	metrics.QueryNodeDeleteBufferSize.DeleteLabelValues(fmt.Sprint(paramtable.GetNodeID()), sd.vchannelName)
	metrics.QueryNodeDeleteBufferRowNum.DeleteLabelValues(fmt.Sprint(paramtable.GetNodeID()), sd.vchannelName)
}

func delegatorFunctionRunnerKey(vchannel string) string {
	return "DELEGATOR-" + vchannel
}

// As partition stats is an optimization for search/query which is not mandatory for milvus instance,
// loading partitionStats will be a try-best process and will skip+logError when running across errors rather than
// return an error status
func (sd *shardDelegator) loadPartitionStats(ctx context.Context, partStatsVersions map[int64]int64) {
	colID := sd.Collection()
	log := log.Ctx(ctx)
	for partID, newVersion := range partStatsVersions {
		var curStats *storage.PartitionStatsSnapshot
		var exist bool
		func() {
			sd.partitionStatsMut.RLock()
			defer sd.partitionStatsMut.RUnlock()
			curStats, exist = sd.partitionStats[partID]
		}()
		if exist && curStats != nil && curStats.Version >= newVersion {
			log.RatedWarn(60, "Input partition stats' version is less or equal than current partition stats, skip",
				zap.Int64("partID", partID),
				zap.Int64("curVersion", curStats.Version),
				zap.Int64("inputVersion", newVersion),
			)
			continue
		}
		idPath := metautil.JoinIDPath(colID, partID)
		idPath = path.Join(idPath, sd.vchannelName)
		statsFilePath := path.Join(sd.chunkManager.RootPath(), common.PartitionStatsPath, idPath, strconv.FormatInt(newVersion, 10))
		statsBytes, err := sd.chunkManager.Read(ctx, statsFilePath)
		if err != nil {
			log.Error("failed to read stats file from object storage", zap.String("path", statsFilePath))
			continue
		}
		partStats, err := storage.DeserializePartitionsStatsSnapshot(statsBytes)
		if err != nil {
			log.Error("failed to parse partition stats from bytes",
				zap.Int("bytes_length", len(statsBytes)), zap.Error(err))
			continue
		}
		partStats.SetVersion(newVersion)
		func() {
			sd.partitionStatsMut.Lock()
			defer sd.partitionStatsMut.Unlock()
			sd.partitionStats[partID] = partStats
		}()
		log.Info("Updated partitionStats for partition", zap.Int64("collectionID", sd.collectionID), zap.Int64("partitionID", partID),
			zap.Int64("newVersion", newVersion), zap.Int64("oldVersion", curStats.GetVersion()))
	}
}

// NewShardDelegator creates a new ShardDelegator instance with all fields initialized.
func NewShardDelegator(ctx context.Context, collectionID UniqueID, replicaID UniqueID, channel string, version int64,
	workerManager cluster.Manager, manager *segments.Manager, loader segments.Loader, startTs uint64, queryHook optimizers.QueryHook, chunkManager storage.ChunkManager,
	queryView *channelQueryView,
	opts ...ShardDelegatorOption,
) (ShardDelegator, error) {
	log := log.Ctx(ctx).With(zap.Int64("collectionID", collectionID),
		zap.Int64("replicaID", replicaID),
		zap.String("channel", channel),
		zap.Int64("version", version),
		zap.Uint64("startTs", startTs),
	)

	collection := manager.Collection.Get(collectionID)
	if collection == nil {
		return nil, merr.WrapErrCollectionNotFound(collectionID, "not in delegator manager")
	}
	schema := collection.Schema()
	if err := function.GetManager().Alloc(collectionID, delegatorFunctionRunnerKey(channel), schema); err != nil {
		return nil, err
	}

	sizePerBlock := paramtable.Get().QueryNodeCfg.DeleteBufferBlockSize.GetAsInt64()
	log.Info("Init delete cache with list delete buffer", zap.Int64("sizePerBlock", sizePerBlock), zap.Time("startTime", tsoutil.PhysicalTime(startTs)))

	excludedSegments := NewExcludedSegments(paramtable.Get().QueryNodeCfg.CleanExcludeSegInterval.GetAsDuration(time.Second))

	policy := paramtable.Get().QueryNodeCfg.LevelZeroForwardPolicy.GetValue()
	log.Info("shard delegator setup l0 forward policy", zap.String("policy", policy))
	postLoadSem := syncutil.NewSemaphore(paramtable.Get().QueryNodeCfg.DelegatorPostLoadConcurrencyFactor.GetAsInt())
	postLoadConfigHandler := config.NewHandler(fmt.Sprintf("qn.delegator.postload.%s.%p", channel, postLoadSem), func(event *config.Event) {
		if event.HasUpdated {
			concurrency := paramtable.Get().QueryNodeCfg.DelegatorPostLoadConcurrencyFactor.GetAsInt()
			postLoadSem.SetCapacity(concurrency)
			log.Info("resize delegator post-load concurrency", zap.Int("concurrency", concurrency))
		}
	})

	sd := &shardDelegator{
		collectionID:   collectionID,
		replicaID:      replicaID,
		vchannelName:   channel,
		version:        version,
		collection:     collection,
		segmentManager: manager.Segment,
		workerManager:  workerManager,
		lifetime:       lifetime.NewLifetime(lifetime.Initializing),
		distribution:   NewDistribution(channel, queryView),
		deleteBuffer: deletebuffer.NewListDeleteBuffer[*deletebuffer.Item](startTs, sizePerBlock,
			[]string{fmt.Sprint(paramtable.GetNodeID()), channel}),
		loader:                     loader,
		queryHook:                  queryHook,
		chunkManager:               chunkManager,
		partitionStats:             make(map[UniqueID]*storage.PartitionStatsSnapshot),
		excludedSegments:           excludedSegments,
		isBM25Field:                make(map[UniqueID]bool),
		analyzerFields:             make(map[UniqueID]bool),
		l0ForwardPolicy:            policy,
		postLoadSem:                postLoadSem,
		postLoadConfigHandler:      postLoadConfigHandler,
		catchingUpStreamingData:    atomic.NewBool(true),
		latestRequiredMVCCTimeTick: atomic.NewUint64(0),
	}
	for _, opt := range opts {
		opt(sd)
	}

	for _, functionSchema := range schema.GetFunctions() {
		if functionSchema.GetType() != schemapb.FunctionType_BM25 {
			continue
		}
		for _, outputFieldID := range functionSchema.GetOutputFieldIds() {
			sd.isBM25Field[outputFieldID] = true
		}
		for _, inputFieldID := range functionSchema.GetInputFieldIds() {
			sd.analyzerFields[inputFieldID] = true
		}
	}
	for _, field := range schema.GetFields() {
		if typeutil.CreateFieldSchemaHelper(field).EnableAnalyzer() {
			sd.analyzerFields[field.GetFieldID()] = true
		}
	}

	if len(sd.isBM25Field) > 0 {
		sd.idfOracle = NewIDFOracle(sd.vchannelName, schema.GetFunctions())
		sd.distribution.SetIDFOracle(sd.idfOracle)
		sd.idfOracle.Start()
	}

	sd.tsafeNotifier.Advance(startTs)
	paramtable.Get().Watch(paramtable.Get().QueryNodeCfg.DelegatorPostLoadConcurrencyFactor.Key, postLoadConfigHandler)
	log.Info("finish build new shardDelegator")
	return sd, nil
}

func (sd *shardDelegator) runWithAnalyzer(ctx context.Context, fieldID int64, run func(function.Analyzer) error) (bool, error) {
	if !sd.analyzerFields[fieldID] {
		return false, nil
	}
	return function.GetManager().RunWithAnalyzer(ctx, sd.collectionID, delegatorFunctionRunnerKey(sd.vchannelName), fieldID, run)
}

func (sd *shardDelegator) RunAnalyzer(ctx context.Context, req *querypb.RunAnalyzerRequest) ([]*milvuspb.AnalyzerResult, error) {
	var result [][]*milvuspb.AnalyzerToken
	var analyzeErr error
	texts := lo.Map(req.GetPlaceholder(), func(bytes []byte, _ int) string {
		return string(bytes)
	})

	ok, err := sd.runWithAnalyzer(ctx, req.GetFieldId(), func(analyzer function.Analyzer) error {
		if len(analyzer.GetInputFields()) == 1 {
			result, analyzeErr = analyzer.BatchAnalyze(req.WithDetail, req.WithHash, texts)
			return analyzeErr
		}

		analyzerNames := req.GetAnalyzerNames()
		if len(analyzerNames) == 0 {
			return merr.WrapErrParameterMissingMsg("analyzer names must be set for multi analyzer")
		}

		if len(analyzerNames) == 1 && len(texts) > 1 {
			analyzerNames = make([]string, len(texts))
			for i := range analyzerNames {
				analyzerNames[i] = req.AnalyzerNames[0]
			}
		}
		result, analyzeErr = analyzer.BatchAnalyze(req.WithDetail, req.WithHash, texts, analyzerNames)
		return analyzeErr
	})
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, merr.WrapErrParameterInvalidMsg("analyzer runner for field %d not exist, now only support run analyzer by field if field was bm25 input field", req.GetFieldId())
	}

	return lo.Map(result, func(tokens []*milvuspb.AnalyzerToken, _ int) *milvuspb.AnalyzerResult {
		return &milvuspb.AnalyzerResult{
			Tokens: tokens,
		}
	}), nil
}

// PartialResultEvaluator evaluates whether partial results should be returned
// Parameters:
//   - taskType: the type of task being executed (Search, Query, etc.)
//   - successSegments: list of segments that were successfully processed
//   - failureSegments: list of segments that failed to process
//   - errors: list of errors that occurred
//
// Returns:
//   - bool: whether to return partial results
//   - float64: actual accessed data ratio (for logging)
type PartialResultEvaluator func(taskType string, successSegments typeutil.Set[int64], failureSegments []int64, errors []error) (bool, float64)

// NewRowCountBasedEvaluator creates a PartialResultEvaluator based on row count
func NewRowCountBasedEvaluator(sealedRowCount map[int64]int64) PartialResultEvaluator {
	return func(taskType string, successSegments typeutil.Set[int64], failureSegments []int64, errors []error) (bool, float64) {
		var partialResultRequiredDataRatio float64
		if taskType == "Search" {
			partialResultRequiredDataRatio = paramtable.Get().QueryNodeCfg.PartialResultRequiredDataRatio.GetAsFloat()
		} else {
			partialResultRequiredDataRatio = 1.0
		}

		if partialResultRequiredDataRatio >= 1.0 || len(sealedRowCount) == 0 {
			return false, 0.0
		}

		// Calculate accessed data ratio for partial result
		successRowCount := int64(0)
		totalRowCount := int64(0)
		for sid, rowCount := range sealedRowCount {
			if successSegments.Contain(sid) {
				successRowCount += rowCount
			}
			totalRowCount += rowCount
		}

		if totalRowCount == 0 {
			return false, 1.0
		}

		accessedDataRatio := float64(successRowCount) / float64(totalRowCount)
		return accessedDataRatio >= partialResultRequiredDataRatio, accessedDataRatio
	}
}
