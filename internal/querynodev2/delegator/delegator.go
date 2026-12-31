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
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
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
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	updateSchemaWorkerRetryCount          = 5
	updateSchemaWorkerRetryInitialBackoff = 500 * time.Millisecond
	updateSchemaWorkerRetryMaxBackoff     = time.Minute
)

// ShardDelegator is the interface definition.
type ShardDelegator interface {
	Collection() int64
	Version() int64
	UpdateVersion(version int64) bool
	GetSegmentInfo(readable bool) (sealed []SnapshotItem, growing []SegmentEntry)
	SyncDistribution(ctx context.Context, entries ...SegmentEntry)
	SyncPartitionStats(ctx context.Context, partVersions map[int64]int64)
	GetPartitionStatsVersions(ctx context.Context) map[int64]int64
	Search(ctx context.Context, req *querypb.SearchRequest) ([]*internalpb.SearchResults, error)
	SearchReduceStream(ctx context.Context, req *querypb.SearchRequest, chunkBytes int32, send func(*internalpb.SearchResults) error) error
	Query(ctx context.Context, req *querypb.QueryRequest) ([]*internalpb.RetrieveResults, error)
	QueryReduceStream(ctx context.Context, req *querypb.QueryRequest, chunkBytes int32, send func(*internalpb.RetrieveResults) error) error
	QueryStream(ctx context.Context, req *querypb.QueryRequest, srv streamrpc.QueryStreamServer) error
	GetStatistics(ctx context.Context, req *querypb.GetStatisticsRequest) ([]*internalpb.GetStatisticsResponse, error)
	UpdateSchema(ctx context.Context, sch *schemapb.CollectionSchema, schemaBarrierTs uint64) error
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

type idfOracleHolder struct {
	oracle IDFOracle
}

// shardDelegator maintains the shard distribution and streaming part of the data.
type shardDelegator struct {
	// shard information attributes
	collectionID int64
	replicaID    int64
	vchannelName string
	version      atomic.Int64
	// collection schema
	collection *segments.Collection

	collectionManager segments.CollectionManager

	workerManager cluster.Manager

	lifetime lifetime.Lifetime[lifetime.State]

	distribution *distribution
	// idfOracle is published once after full initialization and is never replaced.
	idfOracle atomic.Pointer[idfOracleHolder]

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

	// current forward policy
	l0ForwardPolicy string

	// schemaChangeMutex serializes schema updates with load publication.
	schemaChangeMutex sync.RWMutex
	// schemaBarrierTs orders same-version snapshots, including legacy TTL DDLs.
	schemaBarrierTs uint64
	// collectionVersion is the collection schema version applied to this delegator's
	// channel-local FunctionRunner and IDF runtime.
	collectionVersion atomic.Uint64
	// bm25Functions is the BM25 function set applied to the channel-local IDF runtime.
	bm25Functions bm25FunctionSet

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

	// growingSourceRegistration is the process-local registry lease for this
	// delegator's optional growing-source source.
	growingSourceRegistration *syncmgr.GrowingSourceRegistration
	growingSourceProvider     *delegatorGrowingSourceProvider

	leaderViewUpdatedCallback func(channel string)
}

// getLogger returns the logger with pre-defined shard attributes.
func (sd *shardDelegator) getLogger(ctx context.Context) *mlog.Logger {
	return mlog.With(
		mlog.Int64("collectionID", sd.collectionID),
		mlog.String("channel", sd.vchannelName),
		mlog.Int64("replicaID", sd.replicaID),
	)
}

func (sd *shardDelegator) getIDFOracle() IDFOracle {
	holder := sd.idfOracle.Load()
	if holder == nil {
		return nil
	}
	return holder.oracle
}

func (sd *shardDelegator) publishIDFOracle(idfOracle IDFOracle) {
	sd.idfOracle.Store(&idfOracleHolder{oracle: idfOracle})
}

// UpdateDelegatorSchema synchronizes this delegator's channel-local FunctionRunner,
// IDF runtime, schema version, and load barrier with the shared Collection snapshot.
func (sd *shardDelegator) UpdateDelegatorSchema(ctx context.Context) error {
	if err := sd.lifetime.Add(sd.NotStopped); err != nil {
		return err
	}
	defer sd.lifetime.Done()

	_, collectionVersion, schemaBarrierTs := sd.collection.SchemaSnapshot()
	sd.schemaChangeMutex.RLock()
	upToDate := sd.collectionVersion.Load() >= collectionVersion && sd.schemaBarrierTs >= schemaBarrierTs
	sd.schemaChangeMutex.RUnlock()
	if upToDate {
		return nil
	}

	sd.schemaChangeMutex.Lock()
	defer sd.schemaChangeMutex.Unlock()

	return sd.updateDelegatorSchemaLocked(ctx)
}

// updateDelegatorSchemaLocked requires schemaChangeMutex to be held for writing.
func (sd *shardDelegator) updateDelegatorSchemaLocked(ctx context.Context) error {
	schema, collectionVersion, schemaBarrierTs := sd.collection.SchemaSnapshot()
	currentVersion := sd.collectionVersion.Load()
	if currentVersion > collectionVersion {
		return nil
	}
	if currentVersion == collectionVersion {
		if sd.schemaBarrierTs < schemaBarrierTs {
			sd.schemaBarrierTs = schemaBarrierTs
		}
		return nil
	}

	newSet := newBM25FunctionSet(schema)
	if newSet.HasIncompatibleCommonFunction(sd.bm25Functions) {
		return merr.WrapErrServiceInternal("unsupported incompatible BM25 function schema change on loaded collection")
	}
	if err := function.GetManager().Update(sd.collectionID, delegatorFunctionRunnerKey(sd.vchannelName), schema); err != nil {
		return err
	}

	idfOracle := sd.getIDFOracle()
	if idfOracle == nil {
		if len(newSet) > 0 {
			idfOracle = NewIDFOracle(sd.vchannelName, schema.GetFunctions())
			idfOracle.Start()
			sd.distribution.SetIDFOracle(idfOracle)
			if current := sd.distribution.current.Load(); current != nil {
				idfOracle.SetNext(current)
			}
			sd.publishIDFOracle(idfOracle)
		}
	} else if !newSet.Equal(sd.bm25Functions) {
		if err := idfOracle.SyncFunctions(schema.GetFunctions()); err != nil {
			return err
		}
	}

	sd.bm25Functions = newSet
	sd.collectionVersion.Store(collectionVersion)
	if sd.schemaBarrierTs < schemaBarrierTs {
		sd.schemaBarrierTs = schemaBarrierTs
	}
	sd.getLogger(ctx).Info(ctx, "delegator runtime schema updated",
		mlog.Uint64("schemaVersion", collectionVersion),
		mlog.Uint64("schemaBarrierTs", schemaBarrierTs),
	)
	return nil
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
		case schemapb.FunctionType_MinHash:
			if req.GetMetricType() != metric.MHJACCARD && req.GetMetricType() != metric.EMPTY {
				return merr.WrapErrParameterInvalid("MHJACCARD", req.GetMetricType(), "must use MHJACCARD metric type when searching against MinHash Function output field")
			}
			return sd.parseMinHash(req, runner)
		default:
			return merr.WrapErrServiceInternalMsg("unsupported managed function type %s", functionType.String())
		}
	})
	if err != nil {
		return 0, false, err
	}
	if !ok {
		return 0, false, nil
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
	return sd.version.Load()
}

// UpdateVersion advances the channel generation acknowledged by WatchDmChannels.
// Repeated or delayed watches must never move a live delegator backwards.
// This does not change the query view's target version or serviceability.
func (sd *shardDelegator) UpdateVersion(version int64) bool {
	for current := sd.version.Load(); version > current; current = sd.version.Load() {
		if sd.version.CompareAndSwap(current, version) {
			return true
		}
	}
	return false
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
	log.RatedInfo(ctx, rate.Limit(60), "update partition stats versions")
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
		FilterOnly:      req.FilterOnly,
		EnableExprCache: req.EnableExprCache,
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

// executeSearchSubTasks is a helper that encapsulates the common pattern of
// organizeSubTask + executeSubTasks for search operations.
// Used by both normal search and two-stage search to reduce code duplication.
func (sd *shardDelegator) executeSearchSubTasks(
	ctx context.Context,
	req *querypb.SearchRequest,
	sealed []SnapshotItem,
	growing []SegmentEntry,
	sealedRowCount map[int64]int64,
	chunkBytes int32,
	send func(*internalpb.SearchResults) error,
) ([]*internalpb.SearchResults, error) {
	log := sd.getLogger(ctx)
	tasks, err := organizeSubTask(ctx, req, sealed, growing, sd, true, sd.modifySearchRequest)
	if err != nil {
		mlog.Warn(ctx, "Search organizeSubTask failed", mlog.Err(err))
		return nil, err
	}
	if chunkBytes > 0 && !req.GetFilterOnly() {
		return sd.reduceSearchStreams(ctx, req, chunkBytes, tasks, send)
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
	results, err := executeSubTasks(ctx, tasks, evaluator,
		func(ctx context.Context, req *querypb.SearchRequest, worker cluster.Worker) (*internalpb.SearchResults, error) {
			ctx = workerReadContext(ctx)
			resp, err := worker.SearchSegments(ctx, req)
			sd.handleWorkerReadError(ctx, req.GetScope(), req.GetReq().GetBase().GetTargetID(), err)
			return resp, err
		}, "Search", log)
	if err != nil {
		mlog.Warn(ctx, "Delegator search failed", mlog.Err(err))
		return nil, err
	}

	mlog.Debug(ctx, "Delegator search done", mlog.Int("results", len(results)))
	return results, nil
}

// Search preforms search operation on shard.
func (sd *shardDelegator) search(ctx context.Context, req *querypb.SearchRequest, sealed []SnapshotItem, growing []SegmentEntry, sealedRowCount map[int64]int64, chunkBytes int32, send func(*internalpb.SearchResults) error) ([]*internalpb.SearchResults, error) {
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
		mlog.Warn(ctx, "search bm25 from empty data, skip search", mlog.String("channel", sd.vchannelName), mlog.Float64("avgdl", avgdl))
		return []*internalpb.SearchResults{}, nil
	}

	// get final sealedNum after possible segment prune
	sealedNum := lo.SumBy(sealed, func(item SnapshotItem) int { return len(item.Segments) })

	rowCounts := make([]int64, 0, sealedNum)
	for _, item := range sealed {
		for _, seg := range item.Segments {
			rowCounts = append(rowCounts, sealedRowCount[seg.SegmentID])
		}
	}
	effectiveSegmentNum := optimizers.CalculateEffectiveSegmentNum(sd.queryHook, rowCounts, req.GetReq().GetTopk())

	log.Debug(ctx, "search segments...",
		mlog.Int("sealedNum", sealedNum),
		mlog.Int("growingNum", len(growing)),
		mlog.Int("effectiveSegmentNum", effectiveSegmentNum),
	)

	indexType := sd.collection.GetIndexType(req.GetReq().GetFieldId())
	skipTwoStage, err := optimizers.ResolveSearchFilterStrategy(ctx, req, sd.queryHook, indexType, sd.collection.GetFieldIndexTypes)
	if err != nil {
		mlog.Warn(ctx, "failed to resolve search filter strategy", mlog.Err(err))
		return nil, err
	}

	if !skipTwoStage && optimizers.ShouldUseTwoStageSearch(req, effectiveSegmentNum) {
		results, fallback, err := sd.twoStageSearch(ctx, req, sealed, growing, sealedRowCount, chunkBytes, send)
		if err != nil {
			return nil, err
		}
		if !fallback {
			return results, nil
		}
		// fallback: continue with normal single-stage search below
		mlog.Debug(ctx, "Two-stage search requested fallback, continuing with normal search")
	}

	const isSecondStageSearch = false
	req, err = optimizers.OptimizeSearchParams(ctx, req, sd.queryHook, effectiveSegmentNum, isSecondStageSearch, sd.getVectorFieldDim, indexType)
	if err != nil {
		mlog.Warn(ctx, "failed to optimize search params", mlog.Err(err))
		return nil, err
	}
	return sd.executeSearchSubTasks(ctx, req, sealed, growing, sealedRowCount, chunkBytes, send)
}

// getVectorFieldDim returns the dimension of the vector field with the given field ID.
// Returns 0 if the field is not found or dim cannot be determined.
func (sd *shardDelegator) getVectorFieldDim(fieldID int64) int64 {
	field := typeutil.GetFieldByID(sd.collection.Schema(), fieldID)
	if field == nil {
		return 0
	}
	dim, err := typeutil.GetDim(field)
	if err != nil {
		return 0
	}
	return dim
}

// Search preforms search operation on shard.
func (sd *shardDelegator) Search(ctx context.Context, req *querypb.SearchRequest) ([]*internalpb.SearchResults, error) {
	return sd.searchWithSnapshot(ctx, req, 0, nil)
}

func (sd *shardDelegator) searchWithSnapshot(ctx context.Context, req *querypb.SearchRequest, chunkBytes int32, send func(*internalpb.SearchResults) error) ([]*internalpb.SearchResults, error) {
	log := sd.getLogger(ctx)
	if err := sd.lifetime.Add(sd.IsWorking); err != nil {
		return nil, err
	}
	defer sd.lifetime.Done()

	if !funcutil.SliceContain(req.GetDmlChannels(), sd.vchannelName) {
		log.Warn(ctx, "delegator received search request not belongs to it",
			mlog.Strings("reqChannels", req.GetDmlChannels()),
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

	// Streaming entry (QueryNode.searchStream) already checked
	// PartialResultRequiredDataRatio >= 1; keep the committed full-data mode
	// across snapshot pinning, Hybrid cancellation, and worker dispatch even
	// if the refreshable parameter changes mid-request.
	partialResultRequiredDataRatio := 1.0
	if send == nil {
		partialResultRequiredDataRatio = paramtable.Get().QueryNodeCfg.PartialResultRequiredDataRatio.GetAsFloat()
	}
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
		paramtable.GetStringNodeID(), metrics.SearchLabel).
		Observe(float64(waitTr.ElapseSpan().Milliseconds()))

	if err != nil {
		mlog.Warn(ctx, "delegator search failed to wait tsafe", mlog.Err(err))
		return nil, err
	}

	// use tsafe as mvcc timestamp if request not provide it
	if req.GetReq().GetMvccTimestamp() == 0 {
		req.Req.MvccTimestamp = tSafe
	}

	sealed, growing, sealedRowCount, version, err := sd.distribution.PinReadableSegments(partialResultRequiredDataRatio, req.GetReq().GetPartitionIDs()...)
	if err != nil {
		mlog.Warn(ctx, "delegator failed to search, current distribution is not serviceable", mlog.Err(err))
		return nil, err
	}
	defer sd.distribution.Unpin(version)

	if req.GetReq().GetIsAdvanced() {
		var cancel context.CancelCauseFunc
		if send != nil {
			// The vchannel fails as a unit. Join sibling sub-searches before
			// releasing their shared pinned snapshot.
			ctx, cancel = context.WithCancelCause(ctx)
			defer cancel(nil)
		}
		futures := make([]*conc.Future[*internalpb.SearchResults], len(req.GetReq().GetSubReqs()))
		var sendHybrid func(*internalpb.SearchResults) error
		if send != nil {
			// Batch Hybrid Search never streams (send == nil); skip allocating the
			// mutex and wrapper closure when not streaming. On the streaming path,
			// all sub-searches share this pin and gRPC stream, so serialize only
			// Send, never worker Recv: a blocked A must not delay a ready B's EOF.
			var sendMu sync.Mutex
			sendHybrid = func(chunk *internalpb.SearchResults) error {
				sendMu.Lock()
				defer sendMu.Unlock()
				if err := context.Cause(ctx); err != nil {
					return err
				}
				return send(chunk)
			}
		}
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
				ConsistencyLevel:        req.GetReq().GetConsistencyLevel(),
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
				GroupByFieldIds:         req.GetReq().GetGroupByFieldIds(),
				IsTopkReduce:            req.GetReq().GetIsTopkReduce(),
				IsIterator:              req.GetReq().GetIsIterator(),
				CollectionTtlTimestamps: req.GetReq().GetCollectionTtlTimestamps(),
				EntityTtlPhysicalTime:   req.GetReq().GetEntityTtlPhysicalTime(),
				AnalyzerName:            subReq.GetAnalyzerName(),
				PkFilter:                common.PkFilterNoPkFilter, // hybrid search sub-requests rarely have PK predicates, skip unmarshal
				SearchType:              subReq.GetSearchType(),
			}
			future := conc.Go(func() (_ *internalpb.SearchResults, err error) {
				if cancel != nil {
					defer func() {
						if err != nil {
							cancel(err)
						}
					}()
				}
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
				if sendHybrid != nil {
					return sd.streamHybridSubSearch(ctx, index, searchReq, subSealed, subGrowing, sealedRowCount, chunkBytes, sendHybrid)
				}
				results, err := sd.search(ctx, searchReq, subSealed, subGrowing, sealedRowCount, chunkBytes, nil)
				if err != nil {
					return nil, err
				}
				return segments.ReduceSearchOnQueryNode(ctx,
					results,
					reduce.NewReduceSearchResultInfo(searchReq.GetReq().GetNq(),
						searchReq.GetReq().GetTopk()).WithMetricType(searchReq.GetReq().GetMetricType()).
						WithGroupSize(searchReq.GetReq().GetGroupSize()).
						WithGroupByFieldIdsFromProto(searchReq.GetReq().GetGroupByFieldId(), searchReq.GetReq().GetGroupByFieldIds()))
			})
			futures[index] = future
		}

		if cancel != nil {
			// Wait for canceled workers too, before the deferred Unpin.
			err = conc.BlockOnAll(futures...)
		} else {
			err = conc.AwaitAll(futures...)
		}
		if err != nil {
			if cancel != nil {
				return nil, context.Cause(ctx)
			}
			return nil, err
		}
		results := make([]*internalpb.SearchResults, len(futures))
		for i, future := range futures {
			result := future.Value()
			if result.GetStatus().GetErrorCode() != commonpb.ErrorCode_Success {
				mlog.Debug(ctx, "delegator hybrid search failed",
					mlog.String("reason", result.GetStatus().GetReason()))
				return nil, merr.Error(result.GetStatus())
			}
			results[i] = result
		}
		if send != nil {
			// Only metadata remains here. Send it once after every sub-search
			// finishes; waiting for it before the first Chunk would couple A to B.
			summary, err := segments.ReduceAdvancedSearchResults(ctx, results)
			if err != nil {
				return nil, err
			}
			summary.SubResults = nil
			summary.Status = merr.Success()
			return nil, send(summary)
		}
		return results, nil
	}

	results, err := sd.search(ctx, req, sealed, growing, sealedRowCount, chunkBytes, send)
	if err != nil {
		mlog.Warn(ctx, "delegator common search failed", mlog.Err(err))
		return nil, err
	}
	return results, nil
}

func (sd *shardDelegator) QueryStream(ctx context.Context, req *querypb.QueryRequest, srv streamrpc.QueryStreamServer) error {
	log := sd.getLogger(ctx)
	if !sd.Serviceable() {
		return merr.WrapErrServiceUnavailable("delegator", "not serviceable")
	}

	if !funcutil.SliceContain(req.GetDmlChannels(), sd.vchannelName) {
		mlog.Warn(ctx, "deletgator received query request not belongs to it",
			mlog.Strings("reqChannels", req.GetDmlChannels()),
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
		paramtable.GetStringNodeID(), contextutil.GetQueryLabel(ctx)).
		Observe(float64(waitTr.ElapseSpan().Milliseconds()))
	if err != nil {
		mlog.Warn(ctx, "delegator query failed to wait tsafe", mlog.Err(err))
		return err
	}

	// use tsafe as mvcc timestamp if request not provide it
	if req.GetReq().GetMvccTimestamp() == 0 {
		req.Req.MvccTimestamp = tSafe
	}

	sealed, growing, sealedRowCount, version, err := sd.distribution.PinReadableSegments(float64(1.0), req.GetReq().GetPartitionIDs()...)
	if err != nil {
		mlog.Warn(ctx, "delegator failed to query, current distribution is not serviceable", mlog.Err(err))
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

	mlog.Info(ctx, "query stream segments...",
		mlog.Int("sealedNum", len(sealed)),
		mlog.Int("growingNum", len(growing)),
	)
	tasks, err := organizeSubTask(ctx, req, sealed, growing, sd, true, sd.modifyQueryRequest)
	if err != nil {
		mlog.Warn(ctx, "query organizeSubTask failed", mlog.Err(err))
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
		mlog.Warn(ctx, "Delegator query stream failed", mlog.Err(err))
		return err
	}

	mlog.Info(ctx, "Delegator QueryStream done")

	return nil
}

// Query performs query operation on shard.
func (sd *shardDelegator) Query(ctx context.Context, req *querypb.QueryRequest) ([]*internalpb.RetrieveResults, error) {
	return sd.queryWithSnapshot(ctx, req, 0, nil)
}

func (sd *shardDelegator) queryWithSnapshot(ctx context.Context, req *querypb.QueryRequest, chunkBytes int32, send func(*internalpb.RetrieveResults) error) ([]*internalpb.RetrieveResults, error) {
	log := sd.getLogger(ctx)
	if err := sd.lifetime.Add(sd.IsWorking); err != nil {
		return nil, err
	}
	defer sd.lifetime.Done()

	if !funcutil.SliceContain(req.GetDmlChannels(), sd.vchannelName) {
		mlog.Warn(ctx, "delegator received query request not belongs to it",
			mlog.Strings("reqChannels", req.GetDmlChannels()),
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
		paramtable.GetStringNodeID(), contextutil.GetQueryLabel(ctx)).
		Observe(float64(waitTr.ElapseSpan().Milliseconds()))

	if err != nil {
		mlog.Warn(ctx, "delegator query failed to wait tsafe", mlog.Err(err))
		return nil, err
	}

	// use tsafe as mvcc timestamp if request not provide it
	if req.GetReq().GetMvccTimestamp() == 0 {
		req.Req.MvccTimestamp = tSafe
	}

	sealed, growing, sealedRowCount, version, err := sd.distribution.PinReadableSegments(float64(1.0), req.GetReq().GetPartitionIDs()...)
	if err != nil {
		mlog.Warn(ctx, "delegator failed to query, current distribution is not serviceable", mlog.Err(err))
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
	mlog.Debug(ctx, "query segments...",
		mlog.Uint64("mvcc", req.GetReq().GetMvccTimestamp()),
		mlog.Int("sealedNum", sealedNum),
		mlog.Int("growingNum", len(growing)),
	)
	tasks, err := organizeSubTask(ctx, req, sealed, growing, sd, true, sd.modifyQueryRequest)
	if err != nil {
		mlog.Warn(ctx, "query organizeSubTask failed", mlog.Err(err))
		return nil, err
	}

	if chunkBytes > 0 {
		return sd.reduceQueryStreams(ctx, req, chunkBytes, tasks, send)
	}

	results, err := executeSubTasks(ctx, tasks, NewRowCountBasedEvaluator(sealedRowCount), func(ctx context.Context, req *querypb.QueryRequest, worker cluster.Worker) (*internalpb.RetrieveResults, error) {
		ctx = workerReadContext(ctx)
		resp, err := worker.QuerySegments(ctx, req)
		sd.handleWorkerReadError(ctx, req.GetScope(), req.GetReq().GetBase().GetTargetID(), err)
		return resp, err
	}, "Query", log)
	if err != nil {
		mlog.Warn(ctx, "Delegator query failed", mlog.Err(err))
		return nil, err
	}

	mlog.Debug(ctx, "Delegator Query done")
	if mlog.LevelEnabled(mlog.DebugLevel) {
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
		mlog.Debug(ctx, "execute count on segments...",
			mlog.Int64s("sealedIDs", sealedIDs),
			mlog.Int64s("growingIDs", growingIDs),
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
		mlog.Warn(ctx, "delegator received GetStatistics request not belongs to it",
			mlog.Strings("reqChannels", req.GetDmlChannels()),
		)
		return nil, merr.WrapErrChannelMisrouted(sd.vchannelName, fmt.Sprintf("GetStatistics channels %v", req.GetDmlChannels()))
	}

	// wait tsafe
	sd.updateLatestRequiredMVCCTimestamp(req.Req.GuaranteeTimestamp)
	_, err := sd.waitTSafe(ctx, req.Req.GuaranteeTimestamp)
	if err != nil {
		mlog.Warn(ctx, "delegator GetStatistics failed to wait tsafe", mlog.Err(err))
		return nil, err
	}

	sealed, growing, sealedRowCount, version, err := sd.distribution.PinReadableSegments(1.0, req.Req.GetPartitionIDs()...)
	if err != nil {
		mlog.Warn(ctx, "delegator failed to GetStatistics, current distribution is not servicable")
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
		mlog.Warn(ctx, "Get statistics organizeSubTask failed", mlog.Err(err))
		return nil, err
	}

	results, err := executeSubTasks(ctx, tasks, NewRowCountBasedEvaluator(sealedRowCount), func(ctx context.Context, req *querypb.GetStatisticsRequest, worker cluster.Worker) (*internalpb.GetStatisticsResponse, error) {
		ctx = retry.WithMaxAttemptsContext(ctx, 1)
		resp, err := worker.GetStatistics(ctx, req)
		sd.handleWorkerReadError(ctx, req.GetScope(), req.GetReq().GetBase().GetTargetID(), err)
		return resp, err
	}, "GetStatistics", log)
	if err != nil {
		mlog.Warn(ctx, "Delegator get statistics failed", mlog.Err(err))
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
				log.Warn(ctx, "failed to get worker for sub task",
					mlog.Int64("nodeID", workerID),
					mlog.Int64s("segments", segmentIDs),
					mlog.Err(err),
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
}](ctx context.Context, tasks []subTask[T], evaluator PartialResultEvaluator, execute func(context.Context, T, cluster.Worker) (R, error), taskType string, log *mlog.Logger,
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
				mlog.Warn(ctx, "failed to execute sub task",
					mlog.String("taskType", taskType),
					mlog.Int64("nodeID", task.targetID),
					mlog.Err(err),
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
		mlog.Warn(ctx, "some tasks failed to complete",
			mlog.String("taskType", taskType),
			mlog.Err(err),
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
			mlog.Info(ctx, "partial result executed successfully",
				mlog.String("taskType", taskType),
				mlog.Float64("accessedDataRatio", accessedDataRatio),
				mlog.Int64s("failureSegmentList", failureSegmentList),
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
		log.RatedWarn(ctx, rate.Limit(10), "downgrade tsafe", mlog.Uint64("latestTSafe", latestTSafe), mlog.Uint64("ts", ts))
		return latestTSafe, nil
	}
	// check lag duration too large
	st, _ := tsoutil.ParseTS(latestTSafe)
	gt, _ := tsoutil.ParseTS(ts)
	lag := gt.Sub(st)
	maxLag := paramtable.Get().QueryNodeCfg.MaxTimestampLag.GetAsDuration(time.Second)
	if lag > maxLag {
		log.Warn(ctx, "guarantee and serviceable ts larger than MaxLag",
			mlog.Time("guaranteeTime", gt),
			mlog.Time("serviceableTime", st),
			mlog.Duration("lag", lag),
			mlog.Duration("maxTsLag", maxLag),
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
		log.Warn(ctx, "tsafe stall detected, fast-fail to allow proxy failover",
			mlog.Uint64("currentTsafe", current),
			mlog.Uint64("targetTs", ts),
			mlog.Duration("stallTimeout", stallTimeout),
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
		return tsoutil.ComposeTSByTime(time.Now())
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
	ctx := context.TODO()
	log := sd.getLogger(ctx)
	log.RatedInfo(ctx, rate.Limit(10), "update tsafe",
		mlog.Int64("collectionID", sd.collectionID),
		mlog.String("vchannel", sd.vchannelName),
		mlog.Time("tsafe", tsoutil.PhysicalTime(tsafe)),
		mlog.Time("latestTSafe", tsoutil.PhysicalTime(sd.tsafeNotifier.Current())))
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
			log.RatedInfo(ctx, rate.Limit(10), "delegator catching up streaming data progress",
				mlog.String("channel", sd.vchannelName),
				mlog.Duration("lag", lag),
				mlog.Duration("threshold", lagThreshold),
				mlog.Bool("caughtUp", caughtUp))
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

func (sd *shardDelegator) UpdateSchema(ctx context.Context, schema *schemapb.CollectionSchema, schemaBarrierTs uint64) error {
	log := sd.getLogger(ctx)
	if err := sd.lifetime.Add(sd.IsWorking); err != nil {
		return err
	}
	defer sd.lifetime.Done()

	schemaVersion := uint64(schema.GetVersion())
	mlog.Info(ctx, "delegator received update schema event",
		mlog.Uint64("schemaVersion", schemaVersion),
		mlog.Uint64("schemaBarrierTs", schemaBarrierTs),
	)

	sd.schemaChangeMutex.Lock()
	defer sd.schemaChangeMutex.Unlock()

	// A load or a sibling shard may have updated our shared collection without
	// reaching this shard's workers. Each worker checks freshness on receipt.
	sealed, growing, version := sd.distribution.PinOnlineSegments()
	defer sd.distribution.Unpin(version)

	// PinOnlineSegments can leave an empty group for an offline sealed worker.
	// Keep the local streaming worker as a target even when it has no segments.
	sealed = lo.Filter(sealed, func(item SnapshotItem, _ int) bool { return len(item.Segments) > 0 && item.NodeID > 0 })

	mlog.Info(ctx, "update schema targets...",
		mlog.Int("sealedNum", len(sealed)),
		mlog.Int("growingNum", len(growing)),
	)

	tasks, err := organizeSubTask(ctx, &querypb.UpdateSchemaRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithSourceID(paramtable.GetNodeID()),
		),
		CollectionID: sd.collectionID,
		Schema:       schema,
		// Retain timestamp ordering for legacy TTL updates with the same schema
		// version. Load publication checks schema version and TTL state instead.
		SchemaBarrierTs: schemaBarrierTs,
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
	if err != nil {
		return err
	}

	// Apply the local collection update with the same barrier used for remote
	// workers. collectionManager keeps schema.Version as the logical freshness key.
	if err := sd.collectionManager.UpdateSchema(sd.collectionID, schema, schemaBarrierTs); err != nil {
		return err
	}
	if err := sd.updateDelegatorSchemaLocked(ctx); err != nil {
		return err
	}

	mlog.Info(ctx, "delegator finished update schema event",
		mlog.Uint64("schemaVersion", schemaVersion),
		mlog.Uint64("schemaBarrierTs", schemaBarrierTs),
		mlog.Int("sealedNum", len(sealed)),
		mlog.Int("growingNum", len(growing)),
		mlog.Int("bm25FunctionNum", len(newBM25FunctionSet(schema))),
	)
	return nil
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
	log := sd.getLogger(ctx).With(mlog.Int64("indexInfoVersion", version))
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
		log.Warn(ctx, "nodes do not support SyncIndexMeta, they keep the index meta of their loads until they are upgraded",
			mlog.Int64s("nodes", unsupportedNodes))
	}
	if len(goneNodes) > 0 {
		log.Warn(ctx, "nodes are gone, skip syncing index meta to them", mlog.Int64s("nodes", goneNodes))
	}
	if err != nil {
		log.Warn(ctx, "failed to sync index meta", mlog.Int64s("nodes", targets), mlog.Err(err))
		return err
	}
	if changed {
		return merr.WrapErrServiceNotReadyMsg("index definitions or worker membership changed during publication")
	}
	log.Info(ctx, "synced index meta", mlog.Int64s("nodes", syncedNodes), mlog.Int("indexNum", len(indexInfos)))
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

	if sd.growingSourceProvider != nil {
		sd.growingSourceProvider.Deactivate()
	}

	sd.distribution.Close()

	// clean idf oracle
	if idfOracle := sd.getIDFOracle(); idfOracle != nil {
		idfOracle.Close()
	}

	function.GetManager().Release(sd.collectionID, delegatorFunctionRunnerKey(sd.vchannelName))

	// clean up l0 segment in delete buffer
	start := time.Now()
	sd.deleteBuffer.Clear()
	mlog.Info(context.TODO(), "unregister all l0 segments", mlog.Duration("cost", time.Since(start)))

	metrics.QueryNodeDeleteBufferSize.DeleteLabelValues(paramtable.GetStringNodeID(), sd.vchannelName)
	metrics.QueryNodeDeleteBufferRowNum.DeleteLabelValues(paramtable.GetStringNodeID(), sd.vchannelName)
	if sd.postLoadConfigHandler != nil {
		paramtable.Get().Unwatch(paramtable.Get().QueryNodeCfg.DelegatorPostLoadConcurrencyFactor.Key, sd.postLoadConfigHandler)
	}
}

func delegatorFunctionRunnerKey(vchannel string) string {
	return "DELEGATOR-" + vchannel
}

// As partition stats is an optimization for search/query which is not mandatory for milvus instance,
// loading partitionStats will be a try-best process and will skip+logError when running across errors rather than
// return an error status
func (sd *shardDelegator) loadPartitionStats(ctx context.Context, partStatsVersions map[int64]int64) {
	colID := sd.Collection()
	for partID, newVersion := range partStatsVersions {
		var curStats *storage.PartitionStatsSnapshot
		var exist bool
		func() {
			sd.partitionStatsMut.RLock()
			defer sd.partitionStatsMut.RUnlock()
			curStats, exist = sd.partitionStats[partID]
		}()
		if exist && curStats != nil && curStats.Version >= newVersion {
			mlog.RatedWarn(ctx, rate.Limit(60), "Input partition stats' version is less or equal than current partition stats, skip",
				mlog.Int64("partID", partID),
				mlog.Int64("curVersion", curStats.Version),
				mlog.Int64("inputVersion", newVersion),
			)
			continue
		}
		idPath := metautil.JoinIDPath(colID, partID)
		idPath = path.Join(idPath, sd.vchannelName)
		statsFilePath := path.Join(sd.chunkManager.RootPath(), common.PartitionStatsPath, idPath, strconv.FormatInt(newVersion, 10))
		statsBytes, err := sd.chunkManager.Read(ctx, statsFilePath)
		if err != nil {
			mlog.Error(ctx, "failed to read stats file from object storage", mlog.String("path", statsFilePath))
			continue
		}
		partStats, err := storage.DeserializePartitionsStatsSnapshot(statsBytes)
		if err != nil {
			mlog.Error(ctx, "failed to parse partition stats from bytes",
				mlog.Int("bytes_length", len(statsBytes)), mlog.Err(err))
			continue
		}
		partStats.SetVersion(newVersion)
		func() {
			sd.partitionStatsMut.Lock()
			defer sd.partitionStatsMut.Unlock()
			sd.partitionStats[partID] = partStats
		}()
		mlog.Info(ctx, "Updated partitionStats for partition", mlog.Int64("collectionID", sd.collectionID), mlog.Int64("partitionID", partID),
			mlog.Int64("newVersion", newVersion), mlog.Int64("oldVersion", curStats.GetVersion()))
	}
}

// NewShardDelegator creates a new ShardDelegator instance with all fields initialized.
func NewShardDelegator(ctx context.Context, collectionID UniqueID, replicaID UniqueID, channel string, version int64,
	workerManager cluster.Manager, manager *segments.Manager, loader segments.Loader, startTs uint64, queryHook optimizers.QueryHook, chunkManager storage.ChunkManager,
	queryView *channelQueryView,
	binlogSaver segments.BinlogSaver,
	opts ...ShardDelegatorOption,
) (ShardDelegator, error) {
	log := mlog.With(mlog.Int64("collectionID", collectionID),
		mlog.Int64("replicaID", replicaID),
		mlog.String("channel", channel),
		mlog.Int64("version", version),
		mlog.Uint64("startTs", startTs),
	)

	collection := manager.Collection.Get(collectionID)
	if collection == nil {
		return nil, merr.WrapErrCollectionNotFound(collectionID, "not in delegator manager")
	}
	schema, schemaVersion, schemaBarrierTs := collection.SchemaSnapshot()
	if err := function.GetManager().Alloc(collectionID, delegatorFunctionRunnerKey(channel), schema); err != nil {
		return nil, err
	}

	sizePerBlock := paramtable.Get().QueryNodeCfg.DeleteBufferBlockSize.GetAsInt64()
	log.Info(ctx, "Init delete cache with list delete buffer", mlog.Int64("sizePerBlock", sizePerBlock), mlog.Time("startTime", tsoutil.PhysicalTime(startTs)))

	excludedSegments := NewExcludedSegments(paramtable.Get().QueryNodeCfg.CleanExcludeSegInterval.GetAsDuration(time.Second))

	policy := paramtable.Get().QueryNodeCfg.LevelZeroForwardPolicy.GetValue()
	log.Info(ctx, "shard delegator setup l0 forward policy", mlog.String("policy", policy))
	postLoadSem := syncutil.NewSemaphore(paramtable.Get().QueryNodeCfg.DelegatorPostLoadConcurrencyFactor.GetAsInt())
	postLoadConfigHandler := config.NewHandler(fmt.Sprintf("qn.delegator.postload.%s.%p", channel, postLoadSem), func(event *config.Event) {
		if event.HasUpdated {
			concurrency := paramtable.Get().QueryNodeCfg.DelegatorPostLoadConcurrencyFactor.GetAsInt()
			postLoadSem.SetCapacity(concurrency)
			log.Info(ctx, "resize delegator post-load concurrency", mlog.Int("concurrency", concurrency))
		}
	})

	sd := &shardDelegator{
		collectionID:      collectionID,
		replicaID:         replicaID,
		vchannelName:      channel,
		collection:        collection,
		collectionManager: manager.Collection,
		segmentManager:    manager.Segment,
		workerManager:     workerManager,
		lifetime:          lifetime.NewLifetime(lifetime.Initializing),
		distribution:      NewDistribution(channel, queryView),
		deleteBuffer: deletebuffer.NewListDeleteBuffer[*deletebuffer.Item](startTs, sizePerBlock,
			[]string{paramtable.GetStringNodeID(), channel}),
		loader:                     loader,
		queryHook:                  queryHook,
		chunkManager:               chunkManager,
		partitionStats:             make(map[UniqueID]*storage.PartitionStatsSnapshot),
		excludedSegments:           excludedSegments,
		l0ForwardPolicy:            policy,
		postLoadSem:                postLoadSem,
		postLoadConfigHandler:      postLoadConfigHandler,
		catchingUpStreamingData:    atomic.NewBool(true),
		latestRequiredMVCCTimeTick: atomic.NewUint64(0),
		schemaBarrierTs:            schemaBarrierTs,
	}
	sd.version.Store(version)
	sd.tsafeNotifier.Advance(startTs)
	for _, opt := range opts {
		opt(sd)
	}
	sd.bm25Functions = newBM25FunctionSet(schema)

	if len(sd.bm25Functions) > 0 {
		idfOracle := NewIDFOracle(sd.vchannelName, schema.GetFunctions())
		idfOracle.Start()
		sd.distribution.SetIDFOracle(idfOracle)
		sd.publishIDFOracle(idfOracle)
	}
	sd.collectionVersion.Store(schemaVersion)

	// Register growing-source segments as optional local flush sources. Metadata
	// commit is still owned by WAL flusher / WriteBuffer.
	if sd.allowGrowingSourceFlush() {
		sd.growingSourceProvider = newDelegatorGrowingSourceProvider(manager.Segment, func(ctx context.Context, fenceTs uint64) error {
			_, err := sd.waitTSafe(ctx, fenceTs)
			return err
		}, sd.GetTSafe)
		sd.growingSourceProvider.SetChannelName(sd.vchannelName)
		sd.growingSourceRegistration = syncmgr.DefaultGrowingSourceRegistry().Register(sd.vchannelName, sd.growingSourceProvider)
		sd.growingSourceProvider.SetRegistration(sd.growingSourceRegistration)
		log.Info(ctx, "registered growing-source source support")
	}

	paramtable.Get().Watch(paramtable.Get().QueryNodeCfg.DelegatorPostLoadConcurrencyFactor.Key, postLoadConfigHandler)
	log.Info(ctx, "finish build new shardDelegator")
	return sd, nil
}

// allowGrowingSourceFlush returns true when the collection may expose growing segments as a flush source.
func (sd *shardDelegator) allowGrowingSourceFlush() bool {
	if sd == nil || sd.collection == nil {
		return false
	}
	return typeutil.AllowGrowingSourceFlush(sd.collection.Schema(),
		paramtable.Get().CommonCfg.UseLoonFFI.GetAsBool(),
		paramtable.Get().CommonCfg.EnableGrowingSourceFlush.GetAsBool())
}

func (sd *shardDelegator) runWithAnalyzer(ctx context.Context, fieldID int64, run func(function.Analyzer) error) (bool, error) {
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

		analyzerNames, err := normalizeAnalyzerNames(req.GetAnalyzerNames(), len(texts))
		if err != nil {
			return err
		}
		result, analyzeErr = analyzer.BatchAnalyze(req.WithDetail, req.WithHash, texts, analyzerNames)
		return analyzeErr
	})
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, merr.WrapErrParameterInvalidMsg("analyzer runner for field %d not exist, now only support run analyzer by field if field was bm25/minhash input field", req.GetFieldId())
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
