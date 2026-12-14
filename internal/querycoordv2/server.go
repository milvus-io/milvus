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

package querycoordv2

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/samber/lo"
	"github.com/tidwall/gjson"
	"github.com/tikv/client-go/v2/txnkv"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/atomic"
	"golang.org/x/sync/singleflight"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/json"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/kv/tikv"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	"github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/observers"
	"github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/tsoutil"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Only for re-export
var Params = params.Params

type Server struct {
	ctx                 context.Context
	cancel              context.CancelFunc
	wg                  sync.WaitGroup
	lifecycleMu         sync.Mutex
	started             bool
	stopped             bool
	status              atomic.Int32
	etcdCli             *clientv3.Client
	metaPrefetch        *metaPrefetchKV
	tikvCli             *txnkv.Client
	address             string
	session             sessionutil.SessionInterface
	nodeSessions        nodeSessions
	kv                  kv.MetaKv
	idAllocator         func() (int64, error)
	metricsCacheManager *metricsinfo.MetricsCacheManager

	// Coordinators
	mixCoord types.MixCoord

	// Meta
	store  metastore.QueryCoordCatalog
	meta   *meta.Meta
	broker meta.Broker

	// metaView is the shared metacache.MetaView injected by MixCoord.
	metaView metacache.MetaView

	// Session
	cluster          session.Cluster
	nodeMgr          *session.NodeManager
	queryNodeCreator session.QueryNodeCreator

	// Observers
	resourceObserver     *observers.ResourceObserver
	fileResourceObserver FileResourceObserver

	// Active-standby
	enableActiveStandBy bool

	metricsRequest *metricsinfo.MetricsRequest

	// for balance streaming node request
	// now only used for run analyzer and validate analyzer
	nodeIdx atomic.Uint32

	// load config watcher
	loadConfigWatcher *LoadConfigWatcher

	// query view runtime
	qviewsRuntime *qviewsRuntime

	// DQL activity tracking and TTL-based collection release.
	collectionUsage *collectionUsageManager

	// One shared automatic load and readiness wait per collection across Proxies.
	autoLoadCollectionGroup singleflight.Group
}

type FileResourceObserver interface {
	InitQueryCoord(manager *session.NodeManager, cluster session.Cluster)
	IsEmpty() bool
	Notify()
}

func NewQueryCoord(ctx context.Context) (*Server, error) {
	ctx, cancel := context.WithCancel(ctx)
	server := &Server{
		ctx:            ctx,
		cancel:         cancel,
		metricsRequest: metricsinfo.NewMetricsRequest(),
	}
	server.UpdateStateCode(commonpb.StateCode_Abnormal)
	server.queryNodeCreator = session.DefaultQueryNodeCreator
	return server, nil
}

func (s *Server) Register() error {
	return nil
}

func (s *Server) SetSession(session sessionutil.SessionInterface) error {
	s.session = session
	if s.session == nil {
		return merr.WrapErrServiceNotReadyMsg("session is nil, the etcd client connection may have failed")
	}
	return nil
}

func (s *Server) ServerExist(serverID int64) bool {
	sessions, _, err := s.session.GetSessions(s.ctx, typeutil.QueryNodeRole)
	if err != nil {
		mlog.Warn(s.ctx, "failed to get sessions", mlog.Err(err))
		return false
	}
	sessionMap := lo.MapKeys(sessions, func(s *sessionutil.Session, _ string) int64 {
		return s.ServerID
	})
	_, exists := sessionMap[serverID]
	return exists
}

func (s *Server) registerMetricsRequest() {
	getSystemInfoAction := func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
		return s.getSystemInfoMetrics(ctx, req)
	}

	QueryTasksAction := func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
		// Retain the legacy task-list response now that QueryView owns scheduling.
		return "[]", nil
	}

	QueryDistAction := func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
		bs, err := json.Marshal(metricsinfo.QueryCoordDist{})
		return string(bs), err
	}

	QueryTargetAction := func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
		return "[]", nil
	}

	QueryReplicasAction := func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
		return s.qviewsReplicasJSON(ctx)
	}

	QueryResourceGroupsAction := func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
		return s.meta.GetResourceGroupsJSON(ctx), nil
	}

	QuerySegmentsAction := func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
		return s.getSegmentsJSON(ctx, req, jsonReq)
	}

	QueryChannelsAction := func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
		return s.getChannelsFromQueryNode(ctx, req)
	}

	// register actions that requests are processed in querycoord
	s.metricsRequest.RegisterMetricsRequest(metricsinfo.SystemInfoMetrics, getSystemInfoAction)
	s.metricsRequest.RegisterMetricsRequest(metricsinfo.AllTaskKey, QueryTasksAction)
	s.metricsRequest.RegisterMetricsRequest(metricsinfo.DistKey, QueryDistAction)
	s.metricsRequest.RegisterMetricsRequest(metricsinfo.TargetKey, QueryTargetAction)
	s.metricsRequest.RegisterMetricsRequest(metricsinfo.ReplicaKey, QueryReplicasAction)
	s.metricsRequest.RegisterMetricsRequest(metricsinfo.ResourceGroupKey, QueryResourceGroupsAction)

	// register actions that requests are processed in querynode
	s.metricsRequest.RegisterMetricsRequest(metricsinfo.SegmentKey, QuerySegmentsAction)
	s.metricsRequest.RegisterMetricsRequest(metricsinfo.ChannelKey, QueryChannelsAction)
	mlog.Info(s.ctx, "register metrics actions finished")
}

func (s *Server) SetFileResourceObserver(observer FileResourceObserver) {
	s.fileResourceObserver = observer
}

func (s *Server) Init() error {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if err := s.ctx.Err(); err != nil {
		return err
	}
	mlog.Info(s.ctx, "QueryCoord start init",
		mlog.String("meta-root-path", Params.EtcdCfg.MetaRootPath.GetValue()),
		mlog.String("address", s.address))

	s.registerMetricsRequest()
	if err := s.initSession(); err != nil {
		return err
	}

	return s.initQueryCoord()
}

func (s *Server) initSession() error {
	// Init QueryCoord session
	if s.session == nil {
		s.session = sessionutil.NewSession(s.ctx)
		if err := s.session.Init(typeutil.QueryCoordRole, s.address, true); err != nil {
			return err
		}
		s.enableActiveStandBy = Params.QueryCoordCfg.EnableActiveStandby.GetAsBool()
		s.session.SetEnableActiveStandBy(s.enableActiveStandBy)
	}
	return nil
}

func (s *Server) initQueryCoord() error {
	s.UpdateStateCode(commonpb.StateCode_Initializing)
	mlog.Info(s.ctx, "start init querycoord", mlog.Any("State", commonpb.StateCode_Initializing))
	// Init KV and ID allocator
	metaType := Params.MetaStoreCfg.MetaStoreType.GetValue()
	var idAllocatorKV kv.TxnKV
	mlog.Info(s.ctx,
		fmt.Sprintf("query coordinator connecting to %s.", metaType))
	switch metaType {
	case util.MetaStoreTypeTiKV:
		s.kv = tikv.NewTiKV(s.tikvCli, Params.TiKVCfg.MetaRootPath.GetValue(),
			tikv.WithRequestTimeout(paramtable.Get().TiKVCfg.RequestTimeout.GetAsDuration(time.Millisecond)))
		idAllocatorKV = tsoutil.NewTSOTiKVBase(s.tikvCli, Params.TiKVCfg.KvRootPath.GetValue(), "querycoord-id-allocator")
	case util.MetaStoreTypeEtcd:
		s.kv = s.newEtcdMetaKV()
		if s.metaPrefetch != nil {
			s.kv = s.metaPrefetch
			defer s.metaPrefetch.release()
		}
		idAllocatorKV = tsoutil.NewTSOKVBase(s.etcdCli, Params.EtcdCfg.KvRootPath.GetValue(), "querycoord-id-allocator")
	default:
		return merr.WrapErrServiceInternalMsg("unsupported meta store: %s", metaType)
	}
	mlog.Info(s.ctx,
		fmt.Sprintf("query coordinator successfully connected to %s.", metaType))

	idAllocator := allocator.NewGlobalIDAllocator("idTimestamp", idAllocatorKV)
	err := idAllocator.Initialize()
	if err != nil {
		mlog.Error(s.ctx, "query coordinator id allocator initialize failed", mlog.Err(err))
		return err
	}
	s.idAllocator = func() (int64, error) {
		return idAllocator.AllocOne()
	}
	mlog.Info(s.ctx, "init ID allocator done")

	// Init metrics cache manager
	s.metricsCacheManager = metricsinfo.NewMetricsCacheManager()

	// Init meta
	s.nodeMgr = session.NewNodeManager()
	// List QueryViews while the meta below recovers. Their only writer is the
	// flush scheduler that registry recovery creates after consuming the list.
	queryViewCatalog := newPrefetchedQueryViewCatalog(s.ctx, queryview.NewQueryViewCatalog(s.kv, "coord"))
	err = s.initMeta()
	if err != nil {
		return err
	}
	// Init session
	mlog.Info(s.ctx, "init session")
	s.cluster = session.NewCluster(s.nodeMgr, s.queryNodeCreator)

	// Init observers
	s.initObserver()

	if err := s.initQViewsRuntime(queryViewCatalog); err != nil {
		return err
	}
	mlog.Info(s.ctx, "init querycoord done", mlog.FieldNodeID(paramtable.GetNodeID()), mlog.String("Address", s.address))
	return err
}

func (s *Server) initQViewsRuntime(queryViewCatalog queryview.QueryViewCatalog) error {
	mlog.Info(s.ctx, "init query view runtime")
	deps := newDefaultQViewsRuntimeDependencies(
		s.kv,
		queryViewCatalog,
		s.etcdCli,
		s.meta.ResourceManager,
		s.mixCoord,
	)
	deps.replicaResources = qviewsReplicaResources{ResourceManager: s.meta.ResourceManager, allocateID: s.idAllocator}
	deps.getCollectionInfo = s.meta.GetCollectionInfo
	runtime, err := newQViewsRuntime(s.ctx, deps)
	if err != nil {
		return err
	}
	s.qviewsRuntime = runtime
	qvresource.Init(runtime.resources)
	s.collectionUsage = newCollectionUsageManager(s)
	return nil
}

func (s *Server) initMeta() error {
	record := timerecord.NewTimeRecorder("querycoord")

	mlog.Info(s.ctx, "init meta")
	// Targets and collection schemas resolve through the shared MetaView,
	// which MixCoord injects via SetMetaView. Fail here rather than panic on
	// the first resolution.
	if s.metaView == nil {
		return merr.WrapErrServiceInternal("querycoord meta view is not set")
	}
	s.store = querycoord.NewCatalog(s.kv)
	s.meta = meta.NewMeta(s.store, s.nodeMgr, s.metaView)

	s.broker = meta.NewCoordinatorBroker(
		s.mixCoord,
	)

	// QueryView load intent is recovered by initQViewsRuntime's versioned catalog.
	// Legacy load metadata is independent and is not used by this runtime.
	// TODO: integrate legacy migration and crash recovery in a separate change.
	// TODO(3.0->3.1 upgrade): clean up legacy etcd keys under prefix "queryCoord-Collection-Target".
	metrics.QueryCoordNumCollections.WithLabelValues().Set(0)
	metrics.QueryCoordNumPartitions.WithLabelValues().Set(0)

	err := s.meta.Recover(s.ctx)
	if err != nil {
		mlog.Warn(s.ctx, "failed to recover resource groups", mlog.Err(err))
		return err
	}

	mlog.Info(s.ctx, "QueryCoord server initMeta done", mlog.Duration("duration", record.ElapseSpan()))
	return nil
}

func (s *Server) initObserver() {
	mlog.Info(s.ctx, "init observers")
	s.resourceObserver = observers.NewResourceObserver(s.meta)

	if s.fileResourceObserver != nil {
		s.fileResourceObserver.InitQueryCoord(s.nodeMgr, s.cluster)
	}
}

func (s *Server) Start() error {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if s.started {
		return nil
	}
	if err := s.startQueryCoord(); err != nil {
		return err
	}
	s.started = true
	mlog.Info(s.ctx, "QueryCoord started")

	return nil
}

func (s *Server) startQueryCoord() error {
	mlog.Info(s.ctx, "start querycoord in query view mode")
	batches, stop, err := sessionutil.WatchServiceBatches(s.ctx, s.etcdCli, Params.EtcdCfg.MetaRootPath.GetValue(), typeutil.QueryNodeRole)
	if err != nil {
		return err
	}
	// The first list is already queued. Finish installing it before starting
	// the balancer, then hand sole ownership of the stream to watchNodes.
	s.applySessionBatch(<-batches)
	if err := s.ctx.Err(); err != nil {
		stop()
		return err
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer stop()
		s.watchNodes(batches)
	}()

	s.startServerLoop()
	s.UpdateStateCode(commonpb.StateCode_Healthy)
	sessionutil.SaveServerInfo(typeutil.MixCoordRole, s.session.GetServerID())
	return nil
}

func (s *Server) startServerLoop() {
	s.cluster.Start()
	mlog.Info(s.ctx, "start resource observer...")
	if s.resourceObserver != nil {
		s.resourceObserver.Start()
	}

	mlog.Info(s.ctx, "start query view runtime...")
	s.qviewsRuntime.start(s.ctx)
	s.watchLoadConfigChanges()
	if s.collectionUsage != nil {
		s.collectionUsage.start(s.ctx)
	}
}

func (s *Server) Stop() error {
	// Interrupt an initial list or recovery before waiting for ownership of
	// the runtime. No more session batches may arrive after its sources close.
	s.cancel()
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.stopped {
		return nil
	}
	s.stopped = true
	s.UpdateStateCode(commonpb.StateCode_Abnormal)
	s.wg.Wait()
	if s.cluster != nil {
		s.cluster.Stop()
	}
	if s.resourceObserver != nil {
		s.resourceObserver.Stop()
	}

	if s.collectionUsage != nil {
		mlog.Info(s.ctx, "stop collection usage manager...")
		s.collectionUsage.close()
	}

	if s.loadConfigWatcher != nil {
		mlog.Info(s.ctx, "stop load config watcher...")
		s.loadConfigWatcher.Close()
	}

	if s.qviewsRuntime != nil {
		mlog.Info(s.ctx, "stop query view runtime...")
		s.qviewsRuntime.stop()
	}

	if s.session != nil {
		s.session.Stop()
	}

	mlog.Info(s.ctx, "QueryCoord stop successfully")
	return nil
}

// UpdateStateCode updates the status of the coord, including healthy, unhealthy
func (s *Server) UpdateStateCode(code commonpb.StateCode) {
	s.status.Store(int32(code))
	mlog.Info(s.ctx, "update querycoord state", mlog.String("state", code.String()))
}

func (s *Server) State() commonpb.StateCode {
	return commonpb.StateCode(s.status.Load())
}

func (s *Server) SetAddress(address string) {
	s.address = address
}

// StartMetaPrefetch starts reading the metadata Init recovers, so that
// MixCoord overlaps those cold etcd reads with DataCoord recovery. It only
// reads; Init serves its walks of that metadata from it. Call it before Init.
func (s *Server) StartMetaPrefetch() {
	if Params.MetaStoreCfg.MetaStoreType.GetValue() != util.MetaStoreTypeEtcd || s.etcdCli == nil {
		return
	}
	s.metaPrefetch = newMetaPrefetchKV(s.ctx, s.newEtcdMetaKV())
}

func (s *Server) newEtcdMetaKV() kv.MetaKv {
	return etcdkv.NewEtcdKV(s.etcdCli, Params.EtcdCfg.MetaRootPath.GetValue(),
		etcdkv.WithRequestTimeout(paramtable.Get().EtcdCfg.RequestTimeout.GetAsDuration(time.Millisecond)))
}

// SetEtcdClient sets the etcd client.
func (s *Server) SetEtcdClient(etcdClient *clientv3.Client) {
	s.etcdCli = etcdClient
}

func (s *Server) SetTiKVClient(client *txnkv.Client) {
	s.tikvCli = client
}

func (s *Server) SetMixCoord(mixCoord types.MixCoord) {
	s.mixCoord = mixCoord
}

// SetMetaView sets the shared metacache.MetaView for QueryCoord to resolve
// segment details from. Must be called before initMeta.
func (s *Server) SetMetaView(view metacache.MetaView) {
	s.metaView = view
}

func (s *Server) SetQueryNodeCreator(f func(ctx context.Context, addr string, nodeID int64) (types.QueryNodeClient, error)) {
	s.queryNodeCreator = f
}

func (s *Server) watchNodes(batches <-chan sessionutil.SessionBatch) {
	for {
		select {
		case <-s.ctx.Done():
			mlog.Info(s.ctx, "stop watching nodes, QueryCoord stopped")
			return

		case batch, ok := <-batches:
			if s.ctx.Err() != nil {
				return
			}
			if !ok {
				// SessionWatcher handles recoverable failures internally.
				mlog.Error(s.ctx, "force exit due to unexpected session watcher failure", mlog.Int64("serverID", paramtable.GetNodeID()))
				mlog.Cleanup()
				os.Exit(sessionutil.ExitCodeEtcd)
				return
			}

			s.applySessionBatch(batch)
		}
	}
}

func (s *Server) handleNodeUp(node int64) {
	nodeInfo := s.nodeMgr.Get(node)
	if nodeInfo == nil {
		mlog.Warn(s.ctx, "node already down", mlog.FieldNodeID(node))
		return
	}

	s.meta.HandleNodeUp(s.ctx, node)
	s.metricsCacheManager.InvalidateSystemInfoMetrics()
}

func (s *Server) handleNodeDown(node int64) {
	s.meta.HandleNodeDown(context.Background(), node)
	metrics.QueryCoordLastHeartbeatTimeStamp.DeleteLabelValues(fmt.Sprint(node))
	s.metricsCacheManager.InvalidateSystemInfoMetrics()
}

func (s *Server) handleNodeStopping(node int64) {
	// mark node as stopping in node manager
	s.nodeMgr.Stopping(node)

	// mark node as stopping in resource manager
	s.meta.HandleNodeStopping(context.Background(), node)
}

func (s *Server) watchLoadConfigChanges() {
	w := NewLoadConfigWatcher(s)
	s.loadConfigWatcher = w
	w.handlers = make(map[string]config.EventHandler)
	for _, key := range []string{
		paramtable.Get().QueryCoordCfg.ClusterLevelLoadReplicaNumber.Key,
		paramtable.Get().QueryCoordCfg.ClusterLevelLoadResourceGroups.Key,
		paramtable.Get().QueryCoordCfg.ClusterLevelLoadForceOverrideUserReplicaMode.Key,
	} {
		handler := config.NewHandler("queryviewLoadConfigChanges", func(e *config.Event) { w.Trigger() })
		w.handlers[key] = handler
		paramtable.Get().Watch(key, handler)
	}
	w.Trigger()
}

// GetInternalReplicasByCollection returns replicas for a collection from internal meta.
// This method provides access to internal replica information including resource groups.
func (s *Server) GetInternalReplicasByCollection(ctx context.Context, collectionID int64) []*meta.Replica {
	return s.qviewsReplicaSnapshot(collectionID)
}

// IsCollectionUserSpecifiedReplicaMode returns whether the collection load config
// was created from a request with an explicit replica number.
func (s *Server) IsCollectionUserSpecifiedReplicaMode(ctx context.Context, collectionID int64) bool {
	cfg := s.qviewsRuntime.loadConfigStore.GetConfig(collectionID)
	return cfg != nil && cfg.UserSpecifiedReplicaMode
}

// CheckReplicasServiceable checks every replica of the collection and returns a map of replica ID
// to error for each non-serviceable one, instead of failing fast on the first bad replica. This
// allows per-resource-group compliance reporting to attribute each failure to the replica's own
// resource group. An empty map with no error means every replica is serviceable.
func (s *Server) CheckReplicasServiceable(ctx context.Context, collectionID int64) map[int64]error {
	return s.qviewsReplicaErrors(ctx, collectionID)
}

// GetLeakedResourcesByCollectionPerRG retains the legacy empty distribution response.
func (s *Server) GetLeakedResourcesByCollectionPerRG(ctx context.Context, collectionID int64, streamingNodeRGs map[int64]string) map[string]int {
	return map[string]int{}
}
