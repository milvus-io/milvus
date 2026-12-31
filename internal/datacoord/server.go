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

package datacoord

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/samber/lo"
	"github.com/tidwall/gjson"
	"github.com/tikv/client-go/v2/txnkv"
	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	globalIDAllocator "github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/targets"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/externalrefresh"
	"github.com/milvus-io/milvus/internal/datacoord/gc"
	"github.com/milvus-io/milvus/internal/datacoord/globalstats"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	pkcompaction "github.com/milvus-io/milvus/internal/datacoord/pkindex/compaction"
	pkindexgc "github.com/milvus-io/milvus/internal/datacoord/pkindex/gc"
	pkindexservice "github.com/milvus-io/milvus/internal/datacoord/pkindex/service"
	"github.com/milvus-io/milvus/internal/datacoord/segment"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/datacoord/stats"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/dataview"
	datanodeclient "github.com/milvus-io/milvus/internal/distributed/datanode/client"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/kv/tikv"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	kvstreamingnode "github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/dependency"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/logutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	connMetaMaxRetryTime = 100
	allPartitionID       = 0 // partitionID means no filtering
)

var (
	// TODO: sunby put to config
	enableTtChecker           = true
	ttCheckerName             = "dataTtChecker"
	ttMaxInterval             = 2 * time.Minute
	ttCheckerWarnMsg          = fmt.Sprintf("Datacoord haven't received tt for %f minutes", ttMaxInterval.Minutes())
	segmentTimedFlushDuration = 10.0
)

type (
	// UniqueID shortcut for typeutil.UniqueID
	UniqueID = typeutil.UniqueID
	// Timestamp shortcurt for typeutil.Timestamp
	Timestamp = typeutil.Timestamp
)

type mixCoordCreatorFunc func(ctx context.Context) (types.MixCoord, error)

// makes sure Server implements `DataCoord`
var _ types.DataCoord = (*Server)(nil)

var Params = paramtable.Get()

// Server implements `types.DataCoord`
// handles Data Coordinator related jobs
type Server struct {
	ctx              context.Context
	serverLoopCtx    context.Context
	serverLoopCancel context.CancelFunc
	serverLoopWg     sync.WaitGroup
	quitCh           chan struct{}
	stateCode        atomic.Value

	etcdCli                             *clientv3.Client
	tikvCli                             *txnkv.Client
	address                             string
	watchClient                         kv.WatchKV
	kv                                  kv.MetaKv
	metaRootPath                        string
	meta                                *meta.Meta
	dataViewManager                     DataViewManager
	metaStore                           metacache.MetaStore
	catalog                             metastore.GenericCatalog
	dataViewCollectionRecoveryValidator dataview.CollectionRecoveryValidator
	collectionDropped                   func(context.Context, int64) (bool, error)
	segmentManager                      segment.Manager
	allocator                           allocator.Allocator
	// self host id allocator, to avoid get unique id from rootcoord
	idAllocator       *globalIDAllocator.GlobalIDAllocator
	nodeManager       session.NodeManager
	cluster2          session.Cluster
	mixCoord          types.MixCoord
	garbageCollector  *gc.GarbageCollector
	gcOpt             gc.GcOption
	pkindexService    *pkindexservice.Service
	pkindexGC         *pkindexgc.GC
	handler           meta.Handler
	importMeta        bulkimport.ImportMeta
	importInspector   bulkimport.ImportInspector
	importChecker     bulkimport.ImportChecker
	importCheckerV3   bulkimport.ImportChecker
	importJobLock     *lock.KeyLock[int64]
	pkindexCompaction *pkcompaction.Inspector

	indexInfo indexInfoCache

	domainMetas

	copySegmentMeta          copysegment.CopySegmentMeta
	copySegmentInspector     copysegment.CopySegmentInspector
	copySegmentChecker       copysegment.CopySegmentChecker
	restoreCollectionManager snapshot.RestoreCollectionManager

	snapshotManager       snapshot.SnapshotManager
	snapshotExportManager *snapshot.SnapshotExportManager

	compactionTrigger        compaction.Trigger
	compactionInspector      compaction.CompactionInspector
	compactionTriggerManager compaction.TriggerManager

	metricsCacheManager *metricsinfo.MetricsCacheManager

	flushCh             chan UniqueID
	notifyIndexChan     chan UniqueID
	notifyStatsChan     chan UniqueID
	pkIndexCompensateCh chan UniqueID
	factory             dependency.Factory

	session          sessionutil.SessionInterface
	icSession        sessionutil.SessionInterface
	dnSessionWatcher sessionutil.SessionWatcher
	qnSessionWatcher sessionutil.SessionWatcher

	enableActiveStandBy bool
	activateFunc        func() error

	dataNodeCreator session.DataNodeCreatorFunc
	mixCoordCreator mixCoordCreatorFunc
	// indexCoord             types.IndexCoord

	// segReferManager  *SegmentReferenceManager
	indexEngineVersionManager index.IndexEngineVersionManager

	statsInspector                   *stats.Inspector
	indexInspector                   *index.IndexInspector
	manifestIndexBackfillInspector   *index.ManifestIndexBackfillInspector
	analyzeInspector                 *analyze.AnalyzeInspector
	talonPrewarmInspector            *TalonPrewarmInspector
	segmentChangeInspector           *segmentChangeInspector
	externalCollectionRefreshManager externalrefresh.ExternalCollectionRefreshManager
	globalScheduler                  task.GlobalScheduler

	// manage ways that data coord access other coord
	broker broker.Broker

	ddl *ddl.Callbacks

	getImportLoadDemandRecorder func(context.Context, int64) func([]int64)

	metricsRequest *metricsinfo.MetricsRequest

	// file resource
	fileResourceObserver FileResourceObserver

	metaPrefetch atomic.Pointer[metaPrefetch]
}

type FileResourceObserver interface {
	InitDataCoord(manager session.NodeManager)
	IsEmpty() bool
	Notify()
}

type CollectionNameInfo struct {
	CollectionName string
	DBName         string
}

// Option utility function signature to set DataCoord server attributes
type Option func(svr *Server)

func WithMixCoordCreator(creator mixCoordCreatorFunc) Option {
	return func(svr *Server) {
		svr.mixCoordCreator = creator
	}
}

// WithDataNodeCreator returns an `Option` setting DataNode create function
func WithDataNodeCreator(creator session.DataNodeCreatorFunc) Option {
	return func(svr *Server) {
		svr.dataNodeCreator = creator
	}
}

// WithSegmentManager returns an Option to set SegmentManager
func WithSegmentManager(manager segment.Manager) Option {
	return func(svr *Server) {
		svr.segmentManager = manager
	}
}

// WithMetaStore returns an Option to set the shared MetaStore for datacoord
// to use as the primary segment and collection storage.
func WithMetaStore(store metacache.MetaStore) Option {
	return func(svr *Server) {
		svr.metaStore = store
	}
}

// WithCatalog returns an Option to set the GenericCatalog for sub-meta
// initialization (indexMeta, analyzeMeta, importMeta, etc.).
func WithCatalog(catalog metastore.GenericCatalog) Option {
	return func(svr *Server) {
		svr.catalog = catalog
	}
}

// WithPKIndexService returns an Option to set the primary key index manifest
// service that datacoord gives its manager to. The caller registers the
// service on its gRPC server.
func WithPKIndexService(svc *pkindexservice.Service) Option {
	return func(svr *Server) {
		svr.pkindexService = svc
	}
}

// WithImportLoadDemandRecorder supplies a recorder for a loaded collection.
func WithImportLoadDemandRecorder(getRecorder func(context.Context, int64) func([]int64)) Option {
	return func(svr *Server) {
		svr.getImportLoadDemandRecorder = getRecorder
	}
}

// CreateServer creates a `Server` instance
func CreateServer(ctx context.Context, factory dependency.Factory, opts ...Option) *Server {
	rand.Seed(time.Now().UnixNano())
	s := &Server{
		ctx:                 ctx,
		quitCh:              make(chan struct{}),
		factory:             factory,
		flushCh:             make(chan UniqueID, 1024),
		notifyIndexChan:     make(chan UniqueID, 1024),
		notifyStatsChan:     make(chan UniqueID, 1024),
		pkIndexCompensateCh: make(chan UniqueID, 1024),
		dataNodeCreator:     defaultDataNodeCreatorFunc,
		importJobLock:       lock.NewKeyLock[int64](),
		metricsCacheManager: metricsinfo.NewMetricsCacheManager(),
		metricsRequest:      metricsinfo.NewMetricsRequest(),
		pkindexService:      pkindexservice.New(),
	}

	for _, opt := range opts {
		opt(s)
	}
	return s
}

func defaultDataNodeCreatorFunc(ctx context.Context, addr string, nodeID int64) (types.DataNodeClient, error) {
	return datanodeclient.NewClient(ctx, addr, nodeID, Params.DataCoordCfg.WithCredential.GetAsBool())
}

func (s *Server) SetFileResourceObserver(observer FileResourceObserver) {
	s.fileResourceObserver = observer
}

// QuitSignal returns signal when server quits
func (s *Server) QuitSignal() <-chan struct{} {
	return s.quitCh
}

// Register registers data service at etcd
func (s *Server) Register() error {
	return nil
}

func (s *Server) ServerExist(serverID int64) bool {
	sessions, _, err := s.session.GetSessions(s.ctx, typeutil.DataNodeRole)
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

// Init change server state to Initializing
func (s *Server) Init() error {
	if item := &Params.DataCoordCfg.IndexTaskSlotUsage; item.GetValue() != item.DefaultValue {
		mlog.Warn(s.ctx, "deprecated configuration has no effect; vector task slots are estimated from memory usage",
			mlog.String("key", item.Key), mlog.String("value", item.GetValue()))
	}
	s.registerMetricsRequest()
	s.factory.Init(Params)
	if err := s.initSession(); err != nil {
		return err
	}
	if err := s.initKV(); err != nil {
		return err
	}

	return s.initDataCoord()
}

func (s *Server) initDataCoord() (initErr error) {
	defer func() {
		if initErr != nil && s.meta != nil {
			s.meta.CloseManifestCommitExecutor()
		}
	}()
	mlog.Info(s.ctx, "DataCoord try to wait for MixCoord ready")
	if err := s.initMixCoord(); err != nil {
		return err
	}

	s.UpdateStateCode(commonpb.StateCode_Initializing)

	s.broker = broker.NewCoordinatorBroker(s.mixCoord)
	s.allocator = allocator.NewRootCoordAllocator(s.mixCoord)

	storageCli, err := s.newChunkManagerFactory()
	if err != nil {
		return err
	}
	mlog.Info(s.ctx, "init chunk manager factory done")

	if err = s.initMeta(storageCli); err != nil {
		return err
	}

	// init id allocator after init meta
	s.idAllocator = globalIDAllocator.NewGlobalIDAllocator("idTimestamp", s.kv)
	err = s.idAllocator.Initialize()
	if err != nil {
		mlog.Error(s.ctx, "data coordinator id allocator initialize failed", mlog.Err(err))
		return err
	}

	s.handler = newServerHandler(s)

	if err = s.initCluster(); err != nil {
		return err
	}
	mlog.Info(s.ctx, "init datanode cluster done")

	if err = s.initServiceDiscovery(); err != nil {
		return err
	}
	mlog.Info(s.ctx, "init service discovery done")

	s.globalScheduler = task.NewGlobalTaskScheduler(s.ctx, s.cluster2)

	// Load durable copy jobs before compaction recovery derives restore targets.
	var snapshotSource copysegment.SnapshotSource
	if s.snapshotMeta != nil {
		snapshotSource = s.snapshotMeta
	}
	s.copySegmentMeta, err = copysegment.NewCopySegmentMeta(s.ctx, s.meta.Catalog, s.meta, s.indexMeta, snapshotSource, s.allocator)
	if err != nil {
		return err
	}
	if err = s.initCompaction(); err != nil {
		return err
	}
	mlog.Info(s.ctx, "init compaction done")

	s.initAnalyzeInspector()
	mlog.Info(s.ctx, "init analyze inspector done")

	s.initIndexInspector(storageCli)
	mlog.Info(s.ctx, "init task scheduler done")

	s.initManifestIndexBackfillInspector()
	mlog.Info(s.ctx, "init manifest index backfill inspector done")

	s.initStatsInspector()
	mlog.Info(s.ctx, "init statsJobManager done")

	s.initSegmentChangeInspector()
	mlog.Info(s.ctx, "init segment change inspector done")

	s.initExternalCollectionInspector(storageCli)
	mlog.Info(s.ctx, "init external collection inspector done")

	if err = s.initSegmentManager(); err != nil {
		return err
	}
	mlog.Info(s.ctx, "init segment manager done")

	s.initGarbageCollection(storageCli)

	s.initPKIndex(storageCli)
	mlog.Info(s.ctx, "init primary key index manifest service done")

	s.importChecker = bulkimport.NewImportChecker(s.ctx, s.meta, s.indexMeta, s.allocator, s.importMeta, s.compactionInspector, s.handler, s.cluster2, s.globalScheduler, bulkimport.ImportCheckerHooks{
		CommitImport:        s.broadcastCommitImportMessage,
		RollbackImport:      s.broadcastRollbackImportMessage,
		AssignImportIDRange: s.broadcastUpdateImportMessage,
		GetReplicationRole:  ddl.GetReplicationRole,
	})
	s.importCheckerV3 = bulkimport.NewImportCheckerV3(s.ctx, s.meta, s.indexMeta, s.allocator, s.importMeta, s.cluster2, bulkimport.ImportCheckerHooks{
		CommitImport:        s.broadcastCommitImportMessage,
		RollbackImport:      s.broadcastRollbackImportMessage,
		AssignImportIDRange: s.broadcastUpdateImportMessage,
		GetReplicationRole:  ddl.GetReplicationRole,
	})

	// init file resource observer
	if s.fileResourceObserver != nil {
		s.fileResourceObserver.InitDataCoord(s.nodeManager)
	}

	s.initSegmentChangeCleaner()
	s.importInspector = bulkimport.NewImportInspector(s.ctx, s.meta, s.importMeta, s.globalScheduler, s.copySegmentMeta)
	s.copySegmentInspector = copysegment.NewCopySegmentInspector(
		s.ctx,
		s.meta,
		s.copySegmentMeta,
		s.globalScheduler,
	)

	s.copySegmentChecker = copysegment.NewCopySegmentChecker(
		s.ctx,
		s.meta,
		s.broker,
		s.allocator,
		s.copySegmentMeta,
	)
	mlog.Info(s.ctx, "init copy segment inspector and checker done")

	// Initialize snapshot manager
	snapshotManager := snapshot.NewSnapshotManager(
		s.meta,
		s.snapshotMeta,
		s.copySegmentMeta,
		s.allocator,
		s.handler,
		s.broker,
		s.getChannelsByCollectionID,
		s.indexEngineVersionManager,
	)
	snapshotManager.CollectionRestorer = s.restoreCollectionManager
	snapshotManager.IsReplicatingCluster = func(ctx context.Context) (bool, error) {
		_, replicating, err := ddl.GetReplicationRole(ctx)
		return replicating, err
	}
	snapshotManager.IndexMeta = s.indexMeta
	s.copySegmentChecker.(*copysegment.Checker).CollectionRestorer = s.restoreCollectionManager
	s.copySegmentChecker.(*copysegment.Checker).ReleaseCopyTask = func(t copysegment.CopySegmentTask) {
		// RemoveTask drains any scheduler callback before the versioned drop.
		// Retry an unconfirmed drop even after scheduler removal or recovery.
		s.globalScheduler.RemoveTask(t.GetTaskId())
		t.DropTaskOnWorker(s.cluster2)
	}
	s.copySegmentChecker.(*copysegment.Checker).Compactions = s.compactionInspector.(*compaction.Inspector)
	s.copySegmentChecker.(*copysegment.Checker).CompactionTasks = s.compactionTaskMeta
	s.copySegmentChecker.(*copysegment.Checker).SnapshotSource = s.snapshotMeta
	s.snapshotManager = snapshotManager
	snapshotExportMeta, err := snapshot.NewSnapshotExportMeta(s.ctx, s.meta.Catalog)
	if err != nil {
		return err
	}
	exportCluster, _ := s.cluster2.(session.SnapshotExportCluster)
	s.snapshotExportManager = snapshot.NewSnapshotExportManager(s.ctx, snapshotExportMeta, snapshotManager, s.globalScheduler, exportCluster)
	snapshotManager.ExportManager = s.snapshotExportManager
	mlog.Info(s.ctx, "init snapshot manager done")

	// s.ddl must be built after every ddl.Deps source field is set and before RegisterDDLCallbacks.
	s.ddl = newDDLCallbacks(s)

	s.serverLoopCtx, s.serverLoopCancel = context.WithCancel(s.ctx)
	if err := s.initTalonPrewarm(); err != nil {
		return err
	}

	mlog.Info(s.ctx, "init datacoord done", mlog.FieldNodeID(paramtable.GetNodeID()), mlog.String("Address", s.address))

	return nil
}

func (s *Server) initSegmentChangeCleaner() {
	s.segmentChangeInspector.cleaner = &segmentChangeCleaner{
		mt: s.meta, importMeta: s.importMeta, copyMeta: s.copySegmentMeta,
		refreshMeta: s.externalCollectionRefreshMeta, compactionMeta: s.compactionTaskMeta,
	}
}

// Start initialize `Server` members and start loops, follow steps are taken:
//  1. initialize message factory parameters
//  2. initialize root coord client, meta, datanode cluster, segment info channel,
//     allocator, segment manager
//  3. start service discovery and server loops, which includes message stream handler (segment statistics,datanode tt)
//     datanodes etcd watch, etcd alive check and flush completed status check
//  4. set server state to Healthy
func (s *Server) Start() error {
	s.startDataCoord()
	mlog.Info(s.ctx, "DataCoord startup successfully")

	return nil
}

func (s *Server) startDataCoord() {
	s.startTaskScheduler()
	// Reconcile orphan import segments and re-enqueue in-flight import tasks
	// before the checkers start and before the state turns Healthy: the scan
	// must not race producers that persist a segment before its owner record
	// (snapshot restore pre-registration, V2 import segment allocation).
	s.importInspector.Reload()
	s.startServerLoop()
	s.UpdateStateCode(commonpb.StateCode_Healthy)
	// The first prewarm round reads the recovered metadata through a healthy
	// DataCoord; starting it earlier could skip that round as not ready.
	if s.talonPrewarmInspector != nil {
		s.talonPrewarmInspector.Start()
	}
	sessionutil.SaveServerInfo(typeutil.MixCoordRole, s.session.GetServerID())
}

func (s *Server) GetServerID() int64 {
	if s.session != nil {
		return s.session.GetServerID()
	}
	return paramtable.GetNodeID()
}

func (s *Server) initCluster() error {
	if s.nodeManager == nil {
		s.nodeManager = session.NewNodeManager(s.dataNodeCreator)
	}
	if s.cluster2 == nil {
		s.cluster2 = session.NewCluster(s.nodeManager, session.WithCollectionLabels(s.collectionLabelsForTask))
	}
	return nil
}

// collectionLabelsForTask names a task's collection from the local collection
// cache only: dispatch must not wait on RootCoord, and a task whose collection
// is not cached is dispatched without the names, as before.
func (s *Server) collectionLabelsForTask(collectionID int64) (session.CollectionLabels, bool) {
	if s.meta == nil {
		return session.CollectionLabels{}, false
	}
	collection := s.meta.GetCollection(collectionID)
	if collection == nil {
		return session.CollectionLabels{}, false
	}
	return session.CollectionLabels{
		CollectionName: collection.Schema.GetName(),
		DatabaseID:     collection.DatabaseID,
		DatabaseName:   collection.DatabaseName,
	}, true
}

func (s *Server) SetAddress(address string) {
	s.address = address
}

// SetEtcdClient sets etcd client for datacoord.
func (s *Server) SetEtcdClient(client *clientv3.Client) {
	s.etcdCli = client
}

func (s *Server) SetTiKVClient(client *txnkv.Client) {
	s.tikvCli = client
}

func (s *Server) SetMixCoord(mixCoord types.MixCoord) {
	s.mixCoord = mixCoord
}

func (s *Server) SetDataViewCollectionRecoveryValidator(validator dataview.CollectionRecoveryValidator) {
	s.dataViewCollectionRecoveryValidator = validator
}

func (s *Server) SetCollectionDroppedChecker(checker func(context.Context, int64) (bool, error)) {
	s.collectionDropped = checker
}

func (s *Server) SetDataNodeCreator(f func(context.Context, string, int64) (types.DataNodeClient, error)) {
	s.dataNodeCreator = f
}

func (s *Server) SetSession(session sessionutil.SessionInterface) error {
	s.session = session
	s.icSession = session
	if s.session == nil {
		return merr.WrapErrServiceNotReadyMsg("session is nil, the etcd client connection may have failed")
	}
	return nil
}

func (s *Server) newChunkManagerFactory() (storage.ChunkManager, error) {
	chunkManagerFactory := storage.NewChunkManagerFactoryWithParam(Params)
	cli, err := chunkManagerFactory.NewPersistentStorageChunkManager(s.ctx)
	if err != nil {
		mlog.Error(s.ctx, "chunk manager init failed", mlog.Err(err))
		return nil, err
	}
	return cli, err
}

func (s *Server) initGarbageCollection(cli storage.ChunkManager) {
	s.garbageCollector = gc.NewGarbageCollector(s.meta, s.handler, gc.GcOption{
		StreamingNodeCatalog: kvstreamingnode.NewCataLog(s.kv),
		Cli:                  cli,
		Enabled:              Params.DataCoordCfg.EnableGarbageCollection.GetAsBool(),
		CheckInterval:        Params.DataCoordCfg.GCInterval.GetAsDuration(time.Second),
		ScanInterval:         Params.DataCoordCfg.GCScanIntervalInHour.GetAsDuration(time.Hour),
		MissingTolerance:     Params.DataCoordCfg.GCMissingTolerance.GetAsDuration(time.Second),
		DropTolerance:        Params.DataCoordCfg.GCDropTolerance.GetAsDuration(time.Second),
		DataViewGC:           s.dataViewManager,
		ActiveGlobalStats:    s.compactionTaskMeta.ActiveGlobalStatsTasks,
		IndexMeta:            s.indexMeta,
		AnalyzeMeta:          s.analyzeMeta,
		SnapshotMeta:         s.snapshotMeta,
		CopyMeta:             s.copySegmentMeta,
		ImportJobAlive: func(ctx context.Context, jobID int64) bool {
			return s.importMeta.GetJob(ctx, jobID) != nil
		},
	})
}

func (s *Server) initServiceDiscovery() error {
	if s.indexEngineVersionManager == nil {
		s.indexEngineVersionManager = index.NewIndexEngineVersionManager()
	}
	sessions, rev, err := s.session.GetSessions(s.ctx, typeutil.DataNodeRole)
	if err != nil {
		mlog.Warn(s.ctx, "DataCoord failed to init service discovery", mlog.Err(err))
		return err
	}
	mlog.Info(s.ctx, "DataCoord success to get DataNode sessions", mlog.Any("sessions", sessions))

	if Params.DataCoordCfg.BindIndexNodeMode.GetAsBool() {
		mlog.Info(s.ctx, "initServiceDiscovery adding datanode with bind mode",
			mlog.FieldNodeID(Params.DataCoordCfg.IndexNodeID.GetAsInt64()),
			mlog.String("address", Params.DataCoordCfg.IndexNodeAddress.GetValue()))
		if err := s.nodeManager.AddNode(Params.DataCoordCfg.IndexNodeID.GetAsInt64(),
			Params.DataCoordCfg.IndexNodeAddress.GetValue()); err != nil {
			mlog.Warn(s.ctx, "DataCoord failed to add datanode", mlog.Err(err))
			return err
		}
		s.dnSessionWatcher = sessionutil.EmptySessionWatcher()
	} else {
		err := s.rewatchDataNodes(sessions)
		if err != nil {
			mlog.Warn(s.ctx, "DataCoord failed to rewatch datanode", mlog.Err(err))
			return err
		}
		mlog.Info(s.ctx, "DataCoord Cluster Manager start up successfully")

		s.dnSessionWatcher = s.session.WatchServices(typeutil.DataNodeRole, rev+1, s.rewatchDataNodes)
	}

	qnSessions, qnRevision, err := s.session.GetSessions(s.ctx, typeutil.QueryNodeRole)
	if err != nil {
		mlog.Warn(s.ctx, "DataCoord get QueryNode sessions failed", mlog.Err(err))
		return err
	}
	s.rewatchQueryNodes(qnSessions)
	s.qnSessionWatcher = s.session.WatchServices(typeutil.QueryNodeRole, qnRevision+1, s.rewatchQueryNodes)

	return nil
}

// rewatchQueryNodes is used to rewatch query nodes when datacoord is started or reconnected to etcd
// Note: may apply same node multiple times, so rewatchQueryNodes must be idempotent
func (s *Server) rewatchQueryNodes(sessions map[string]*sessionutil.Session) error {
	s.indexEngineVersionManager.Startup(sessions)
	return nil
}

// rewatchDataNodes is used to rewatch data nodes when datacoord is started or reconnected to etcd
// Note: may apply same node multiple times, so rewatchDataNodes must be idempotent
func (s *Server) rewatchDataNodes(sessions map[string]*sessionutil.Session) error {
	if s.indexEngineVersionManager == nil {
		s.indexEngineVersionManager = index.NewIndexEngineVersionManager()
	}
	datanodes := make([]*session.NodeInfo, 0, len(sessions))
	for _, ss := range sessions {
		info := &session.NodeInfo{
			NodeID:  ss.ServerID,
			Address: ss.Address,
		}

		datanodes = append(datanodes, info)
	}

	if err := s.nodeManager.Startup(s.ctx, datanodes); err != nil {
		mlog.Warn(s.ctx, "DataCoord failed to add datanode", mlog.Err(err))
		return err
	}
	return nil
}

func (s *Server) initSegmentManager() error {
	if s.segmentManager == nil {
		s.segmentManager = segment.NewSegmentManager(s.meta)
	}
	return nil
}

func (s *Server) initSession() error {
	if s.icSession == nil {
		s.icSession = sessionutil.NewSession(s.ctx)
		if err := s.icSession.Init(typeutil.IndexCoordRole, s.address, true); err != nil {
			return err
		}
		s.icSession.SetEnableActiveStandBy(s.enableActiveStandBy)
	}
	if s.session == nil {
		s.session = sessionutil.NewSession(s.ctx)
		if err := s.session.Init(typeutil.DataCoordRole, s.address, true); err != nil {
			return err
		}
		s.session.SetEnableActiveStandBy(s.enableActiveStandBy)
	}
	return nil
}

func (s *Server) initKV() error {
	if s.kv != nil {
		return nil
	}
	s.watchClient = etcdkv.NewEtcdKV(s.etcdCli, Params.EtcdCfg.MetaRootPath.GetValue(),
		etcdkv.WithRequestTimeout(paramtable.Get().EtcdCfg.RequestTimeout.GetAsDuration(time.Millisecond)))
	metaType := Params.MetaStoreCfg.MetaStoreType.GetValue()
	mlog.Info(s.ctx, "data coordinator connecting to metadata store", mlog.String("metaType", metaType))
	switch metaType {
	case util.MetaStoreTypeTiKV:
		s.metaRootPath = Params.TiKVCfg.MetaRootPath.GetValue()
		s.kv = tikv.NewTiKV(s.tikvCli, s.metaRootPath,
			tikv.WithRequestTimeout(paramtable.Get().TiKVCfg.RequestTimeout.GetAsDuration(time.Millisecond)))
	case util.MetaStoreTypeEtcd:
		s.metaRootPath = Params.EtcdCfg.MetaRootPath.GetValue()
		s.kv = etcdkv.NewEtcdKV(s.etcdCli, s.metaRootPath,
			etcdkv.WithRequestTimeout(paramtable.Get().EtcdCfg.RequestTimeout.GetAsDuration(time.Millisecond)))
	default:
		return retry.Unrecoverable(merr.WrapErrServiceInternalMsg("unsupported meta store: %s", metaType))
	}
	mlog.Info(s.ctx, "data coordinator successfully connected to metadata store", mlog.String("metaType", metaType))
	return nil
}

// domainMetas holds the per-domain metas that Server owns.
type domainMetas struct {
	indexMeta                     *index.IndexMeta
	analyzeMeta                   *analyze.AnalyzeMeta
	partitionStatsMeta            *partitionstats.PartitionStatsMeta
	compactionTaskMeta            *ctask.CompactionTaskMeta
	compactionTargetMeta          *targets.CompactionTargetMeta
	statsTaskMeta                 *stats.StatsTaskMeta
	externalCollectionRefreshMeta *externalrefresh.ExternalCollectionRefreshMeta
	snapshotMeta                  *snapshot.SnapshotMeta
}

// loadDomainMetas returns a DomainMetaLoader that builds every domain meta in parallel into out and returns the index catalog and the compaction protection.
func loadDomainMetas(catalog metastore.GenericCatalog, chunkManager storage.ChunkManager, out *domainMetas, prefetched ...*conc.Future[*index.IndexMeta]) meta.DomainMetaLoader {
	return func(ctx context.Context, collectionIDs []int64) (meta.SegmentIndexCatalog, meta.CompactionProtection, error) {
		g, _ := errgroup.WithContext(ctx)

		g.Go(func() error {
			var err error
			if len(prefetched) == 1 && prefetched[0] != nil {
				out.indexMeta, err = prefetched[0].Await()
			} else {
				out.indexMeta, err = index.NewIndexMeta(ctx, catalog, collectionIDs)
			}
			return err
		})

		g.Go(func() error {
			var err error
			out.analyzeMeta, err = analyze.NewAnalyzeMeta(ctx, catalog)
			return err
		})

		g.Go(func() error {
			var err error
			out.partitionStatsMeta, err = partitionstats.NewPartitionStatsMeta(ctx, catalog)
			return err
		})

		g.Go(func() error {
			var err error
			out.compactionTaskMeta, err = ctask.NewCompactionTaskMeta(ctx, catalog)
			return err
		})

		if Params.DataCoordCfg.EnableTargetBasedCompaction.GetAsBool() {
			g.Go(func() error {
				var err error
				out.compactionTargetMeta, err = targets.NewCompactionTargetMeta(ctx, catalog)
				return err
			})
		}

		g.Go(func() error {
			var err error
			out.statsTaskMeta, err = stats.NewStatsTaskMeta(ctx, catalog)
			return err
		})

		g.Go(func() error {
			var err error
			out.externalCollectionRefreshMeta, err = externalrefresh.NewExternalCollectionRefreshMeta(
				ctx,
				catalog,
				externalrefresh.WithExternalCollectionRefreshResultStore(
					externalrefresh.NewExternalCollectionRefreshResultStore(chunkManager),
				),
			)
			return err
		})

		g.Go(func() error {
			var err error
			out.snapshotMeta, err = snapshot.NewSnapshotMeta(ctx, catalog, chunkManager)
			return err
		})

		if err := g.Wait(); err != nil {
			return nil, nil, err
		}
		var protection meta.CompactionProtection
		if out.snapshotMeta != nil {
			protection = out.snapshotMeta
		}
		return out.indexMeta, protection, nil
	}
}

func (s *Server) initMeta(chunkManager storage.ChunkManager) error {
	// MixCoord injects the shared catalog and MetaStore. A standalone
	// DataCoord (e.g. in tests) builds its own over the local KV.
	if s.catalog == nil {
		s.catalog = datacoord.NewCatalog(s.kv, s.metaRootPath)
	}
	if s.metaStore == nil {
		s.metaStore = metacache.NewMetaStore(s.catalog, metacache.WithChunkManagerRootPath(chunkManager.RootPath()))
	}
	if s.meta != nil {
		return nil
	}
	// List the persisted DataViews while the phases below recover SegmentMeta
	// and Collections. No DataView key can change before RecoverManager: every
	// writer goes through the DataViewManager it builds, the DDL callbacks that
	// reach the manager are registered only after recovery, and external RPCs
	// wait for the recovery barrier. A failed RecoverManager attempt may have
	// dropped or written keys, so only the first attempt uses this listing.
	listCtx, cancelList := context.WithCancel(s.ctx)
	var (
		listed      = make(chan struct{})
		listedErr   error
		listedViews []*viewpb.DataViewOfCollection
	)
	go func() {
		defer close(listed)
		listedViews, listedErr = metastore.ListDataViews(listCtx, s.catalog)
	}()
	defer func() {
		cancelList()
		<-listed
	}()
	var (
		recoveredMeta        *meta.Meta
		recoveredDomainMetas domainMetas
	)
	prefetched := s.metaPrefetch.Swap(nil)
	defer func() { prefetched.close() }()
	if prefetched != nil && !prefetched.matches(s.metaStore.GetCollectionIDs()) {
		prefetched.close()
		prefetched = nil
	}
	reloadEtcdFn := func() error {
		var (
			err error
			dm  domainMetas
		)
		var reads *metacache.RecoveryRead
		var indexRead *conc.Future[*index.IndexMeta]
		if prefetched != nil {
			defer prefetched.close()
			reads = prefetched.segments
			indexRead = prefetched.index
			prefetched = nil
		}
		recoveredMeta, err = meta.NewMetaWithPrefetch(s.ctx, s.catalog, chunkManager, s.metaStore, s.broker,
			loadDomainMetas(s.catalog, chunkManager, &dm, indexRead), reads, coordinatorPreparationSchema)
		recoveredDomainMetas = dm
		if err == nil {
			recoveredMeta.StreamingNodeCatalog = kvstreamingnode.NewCataLog(s.kv)
		}
		return err
	}
	if err := retry.Do(s.ctx, reloadEtcdFn, retry.Attempts(connMetaMaxRetryTime)); err != nil {
		return err
	}
	recoveredMeta.PartitionStats = recoveredDomainMetas.partitionStatsMeta
	defer func() {
		if s.meta != recoveredMeta {
			recoveredMeta.CloseManifestCommitExecutor()
		}
	}()
	var recoveredImports bulkimport.ImportMeta
	if err := retry.Do(s.ctx, func() error {
		var err error
		recoveredImports, err = bulkimport.NewImportMeta(s.ctx, s.catalog, s.allocator, recoveredMeta)
		return err
	}, retry.Attempts(connMetaMaxRetryTime)); err != nil {
		return err
	}

	recoveredMeta.PendingImportChannels = func(ctx context.Context) typeutil.Set[string] {
		return pendingImportChannels(ctx, recoveredImports)
	}

	// Collections come from RootCoord's MetaTable through the shared
	// CollectionSource. Recover DataViews for live collections only, as the
	// ShowCollections walk this replaced did.
	// Resolve interrupted group writes before RecoverManager projects any
	// SegmentMeta or starts its asynchronous recompute worker.
	if err := meta.RetrySegmentChangeRecovery(s.ctx, func() error {
		return recoveredMeta.ReconcileSegmentChangeGroups(s.ctx, s.allocator, s.dataViewCollectionRecoveryValidator)
	}); err != nil {
		return err
	}

	collections := recoveredMeta.GetCollections()
	collectionIDs := lo.Map(collections, func(c *meta.CollectionInfo, _ int) int64 { return c.ID })
	collectionVChannels := lo.SliceToMap(collections, func(c *meta.CollectionInfo) (int64, []string) {
		return c.ID, c.VChannelNames
	})
	var manager dataview.Manager
	firstAttempt := true
	if err := retry.Do(s.ctx, func() error {
		options := []dataview.Option{
			dataview.WithRecoveryConcurrency(paramtable.Get().MetaStoreCfg.ReadConcurrency.GetAsInt()),
			dataview.WithGlobalStatsProjector(recoveredMeta.LoadableProjectionWithGlobalStats),
			dataview.WithFrontierProjector(func(ctx context.Context, collectionID int64) (map[string]uint64, error) {
				return transformFrontierBounds(ctx, recoveredMeta, recoveredImports, collectionID)
			}),
			dataview.WithPendingTransformProjector(func(ctx context.Context, view *viewpb.DataViewOfCollection) (map[string]uint64, error) {
				return pendingTransformBounds(ctx, recoveredMeta, recoveredImports, view)
			}),
		}
		if firstAttempt {
			firstAttempt = false
			<-listed
			if listedErr != nil {
				return listedErr
			}
			options = append(options, dataview.WithListedDataViews(listedViews))
			listedViews = nil
		}
		var err error
		recoveryCtx, cancel := context.WithCancel(s.ctx)
		recovered := false
		defer func() {
			if !recovered {
				cancel()
			}
		}()
		manager, err = dataview.RecoverManager(
			recoveryCtx,
			s.catalog,
			s.dataViewCollectionRecoveryValidator,
			recoveredMeta.LoadableProjection,
			collectionIDs,
			collectionVChannels,
			options...,
		)
		if err != nil {
			return err
		}
		// RecoverManager's general rebuild is best-effort. Group recovery
		// requires a confirmed snapshot before exposing the recovered meta.
		if err := recoveredMeta.ReconcileSegmentChangeDataViews(s.ctx, manager); err != nil {
			return err
		}
		// The successfully recovered manager lives until s.ctx is canceled.
		recovered = true
		return nil
	}, retry.Attempts(connMetaMaxRetryTime)); err != nil {
		return err
	}
	// Publish only fully recovered metadata. A failed later phase must not
	// make a subsequent initMeta call return early with partial state.
	recoveredMeta.DataViewManager = manager
	recoveredDomainMetas.snapshotMeta.SetManifestIndexReader(recoveredMeta.ReadManifestIndexesWithIO)
	recoveredDomainMetas.snapshotMeta.SetManifestSnapshotMetaReader(recoveredMeta.ReadManifestSnapshotMetaWithIO)
	s.meta = recoveredMeta
	s.domainMetas = recoveredDomainMetas
	s.importMeta = recoveredImports
	s.dataViewManager = manager
	s.watchCollectionMetrics()
	s.watchCollectionAlters()
	return nil
}

// watchCollectionMetrics keeps DataCoordNumCollections, the number of
// Created collections, in step with the shared collections and drops a
// collection's DataCoord series once RootCoord removes it.
func (s *Server) watchCollectionMetrics() {
	// created holds the Created collection IDs. Each event is idempotent for
	// its collection and RootCoord orders a collection's events, so updating
	// the set per event keeps it exact without rescanning every collection.
	// mu also holds back events until the seed below is in place. The set
	// is seeded once: MixCoord installs RootCoord's source before DataCoord
	// starts.
	var mu sync.Mutex
	created := typeutil.NewUniqueSet()
	update := func(fn func()) {
		mu.Lock()
		defer mu.Unlock()
		fn()
		metrics.DataCoordNumCollections.WithLabelValues().Set(float64(created.Len()))
	}
	mu.Lock()
	s.metaStore.OnCollectionAdded(func(collectionID int64) {
		update(func() {
			if coll, _ := s.metaStore.GetCollection(collectionID); coll.IsCreated() {
				created.Insert(collectionID)
			}
		})
	})
	s.metaStore.OnCollectionDropping(func(collectionID int64) {
		update(func() { created.Remove(collectionID) })
	})
	s.metaStore.OnCollectionRemoved(func(collectionID int64) {
		update(func() { created.Remove(collectionID) })
		metrics.CleanupDataCoordWithCollectionID(collectionID)
	})
	for _, coll := range s.metaStore.GetCollections() {
		if coll.IsCreated() {
			created.Insert(coll.ID)
		}
	}
	metrics.DataCoordNumCollections.WithLabelValues().Set(float64(created.Len()))
	mu.Unlock()
}

// watchCollectionAlters enqueues the builds an alter can make due. An added
// field may need text or JSON key stats on existing segments. A refresh of
// an external collection applies its segments before it publishes the
// source/spec they were read from, and an index or stats build reads the
// source/spec when it is dispatched.
func (s *Server) watchCollectionAlters() {
	s.metaStore.OnCollectionAltered(func(old, updated *meta.CollectionInfo) {
		if externalrefresh.ExternalSourceChanged(old.Schema, updated.Schema) {
			meta.NotifyCollectionIndexBuild(s.notifyIndexChan, updated.ID)
		}
		meta.NotifyCollectionStatsBuild(s.notifyStatsChan, updated.ID)
		// A logical DROP can clone the previous DataView without another index or segment event.
		for _, fn := range old.Schema.GetFunctions() {
			if fn.GetType() != schemapb.FunctionType_BM25 {
				continue
			}
			for _, field := range fn.GetOutputFieldIds() {
				if typeutil.GetField(updated.Schema, field) == nil {
					s.meta.RecomputeDataView(s.ctx, updated.ID)
					return
				}
			}
		}
	})
}

func (s *Server) initAnalyzeInspector() {
	if s.analyzeInspector == nil {
		s.analyzeInspector = analyze.NewAnalyzeInspector(s.ctx, s.meta, s.analyzeMeta, s.globalScheduler)
	}
}

func (s *Server) initIndexInspector(storageCli storage.ChunkManager) {
	if s.indexInspector == nil {
		s.indexInspector = index.NewIndexInspector(s.ctx, s.notifyIndexChan, s.meta, s.indexMeta, s.globalScheduler, s.allocator, s.handler, storageCli, s.indexEngineVersionManager)
		s.indexInspector.SetPKIndexCompensation(s.pkIndexCompensateCh, s.dropFailedPKIndex)
	}
}

func (s *Server) initManifestIndexBackfillInspector() {
	if s.manifestIndexBackfillInspector == nil {
		s.manifestIndexBackfillInspector = index.NewManifestIndexBackfillInspector(s.ctx, s.meta, s.indexMeta)
	}
}

func (s *Server) initStatsInspector() {
	if s.statsInspector == nil {
		s.statsInspector = stats.NewStatsInspector(s.ctx, s.notifyStatsChan, s.meta, s.statsTaskMeta, s.globalScheduler, s.allocator, s.handler, s.compactionInspector, s.indexEngineVersionManager)
	}
}

func (s *Server) initSegmentChangeInspector() {
	if s.segmentChangeInspector == nil {
		s.segmentChangeInspector = newSegmentChangeInspector(s.ctx, s.meta, s.allocator)
	}
}

func (s *Server) initExternalCollectionInspector(storageCli storage.ChunkManager) {
	// Initialize Manager (handles job submission, query, and internal inspector/checker)
	if s.externalCollectionRefreshManager == nil {
		s.externalCollectionRefreshManager = externalrefresh.NewExternalCollectionRefreshManager(
			s.ctx, s.meta, s.indexMeta, s.globalScheduler, s.allocator, s.externalCollectionRefreshMeta, s.cluster2, s.handler.GetCollection, s.updateExternalSchemaViaWAL, storageCli, s.notifyIndexChan)
	}
}

func (s *Server) initCompaction() error {
	partitionStatsCleaner := partitionstats.NewPartitionStatsCleaner(s.meta.ChunkManager, s.catalog, s.analyzeMeta, s.partitionStatsMeta)
	cph := compaction.NewCompactionInspector(s.meta, s.compactionTaskMeta, s.indexMeta, s.analyzeMeta, s.partitionStatsMeta, s.compactionTargetMeta, partitionStatsCleaner, s.allocator, s.handler, s.globalScheduler, s.globalScheduler, s.indexEngineVersionManager)
	cph.LookupRestoreJob = func(ctx context.Context, id int64) *datapb.CopySegmentJob {
		job := s.copySegmentMeta.GetJob(ctx, id)
		if job == nil {
			return nil
		}
		return job.(*copysegment.Job).CopySegmentJob
	}
	cph.SetCopySegmentMeta(s.copySegmentMeta)
	if err := cph.LoadMeta(); err != nil {
		cph.Stop()
		return err
	}
	s.compactionInspector = cph
	s.compactionTriggerManager = compaction.NewCompactionTriggerManager(s.allocator, s.handler, s.compactionInspector, s.meta, s.indexMeta, s.compactionTaskMeta, s.partitionStatsMeta, s.compactionTargetMeta, s.indexEngineVersionManager)
	s.compactionTriggerManager.InitForceMergeMemoryQuerier(s.nodeManager, s.mixCoord, s.session)
	s.compactionTrigger = compaction.NewCompactionTrigger(s.meta, s.indexMeta, s.compactionInspector, s.allocator, s.handler, s.indexEngineVersionManager)
	return nil
}

func (s *Server) stopCompaction() {
	if s.compactionTrigger != nil {
		s.compactionTrigger.Stop()
	}
	if s.compactionTriggerManager != nil {
		s.compactionTriggerManager.Stop()
	}

	if s.compactionInspector != nil {
		s.compactionInspector.Stop()
	}
}

func (s *Server) startCompaction() {
	if s.compactionInspector != nil {
		s.compactionInspector.Start()
	}

	if s.compactionTrigger != nil {
		s.compactionTrigger.Start()
	}

	if s.compactionTriggerManager != nil {
		s.compactionTriggerManager.Start()
	}
}

func (s *Server) startServerLoop() {
	if Params.DataCoordCfg.EnableCompaction.GetAsBool() {
		s.startCompaction()
	}

	s.serverLoopWg.Add(2)
	s.startWatchService(s.serverLoopCtx)
	s.startFlushLoop(s.serverLoopCtx)
	s.serverLoopWg.Go(func() { s.activateGlobalStats(s.serverLoopCtx) })
	s.globalScheduler.Start()
	s.serverLoopWg.Go(func() {
		globalstats.NewInspector(s.meta, s.compactionTaskMeta, s.allocator, s.globalScheduler).Run(s.serverLoopCtx)
	})
	go s.importInspector.Start()
	go s.importChecker.Start()
	go s.importCheckerV3.Start()

	// Start copy segment inspector and checker
	go s.copySegmentInspector.Start()
	go s.copySegmentChecker.Start()

	// Start external collection refresh manager (includes inspector and checker)
	s.externalCollectionRefreshManager.Start()
	if s.snapshotExportManager != nil {
		s.snapshotExportManager.Start()
	}

	// The DataView recompute worker was already started at RecoverManager
	// construction (bounded by s.ctx); nothing to do here.

	s.garbageCollector.Start()
	if s.pkindexGC != nil {
		s.pkindexGC.Start(s.serverLoopCtx)
	}
	if s.pkindexCompaction != nil {
		s.pkindexCompaction.Start()
	}

	s.statsTaskMeta.StartCleanupDeprecatedSortTasks(s.serverLoopCtx, &s.serverLoopWg)
}

func pendingImportChannels(ctx context.Context, imports bulkimport.ImportMeta) typeutil.Set[string] {
	channels := typeutil.NewSet[string]()
	for _, job := range imports.GetJobBy(ctx, bulkimport.WithoutJobStates(internalpb.ImportJobState_Completed, internalpb.ImportJobState_Failed)) {
		channels.Insert(job.GetVchannels()...)
	}
	return channels
}

// DDL callbacks hold the collection lock. Reconcile after publication so
// registration retries and recovered collections use the same path.
func (s *Server) activateGlobalStats(ctx context.Context) {
	defer logutil.LogPanic()
	pending := typeutil.NewConcurrentSet[int64]()
	wake := make(chan struct{}, 1)
	notify := func() {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
	enqueue := func(id int64) {
		pending.Insert(id)
		notify()
	}
	s.metaStore.OnCollectionAdded(enqueue)
	s.metaStore.OnCollectionAltered(func(old, current *meta.CollectionInfo) {
		if old.Schema.GetVersion() != current.Schema.GetVersion() && typeutil.HasBM25Function(current.Schema) {
			enqueue(current.ID)
		}
	})

	// Only initialization interprets the gate. A config change also wakes idle collections.
	var rescan atomic.Bool
	scan := func() {
		rescan.Store(true)
		notify()
	}
	key := Params.DataCoordCfg.EnableGlobalStats.Key
	handler := config.NewHandler("datacoord.globalStats", func(*config.Event) { scan() })
	Params.Watch(key, handler)
	defer Params.Unwatch(key, handler)
	scan()

	// A collection can wait on its own DDL lock or WAL acknowledgement.
	// Keep one attempt per collection across wakes and retry ticks.
	running := typeutil.NewConcurrentSet[int64]()
	var workers errgroup.Group
	workers.SetLimit(max(1, paramtable.Get().MetaStoreCfg.ReadConcurrency.GetAsInt()))
	defer workers.Wait()
	retryTicker := time.NewTicker(10 * time.Second)
	defer retryTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-retryTicker.C:
		}
		if rescan.Swap(false) {
			for _, coll := range s.meta.GetCollections() {
				if typeutil.HasBM25Function(coll.Schema) {
					pending.Insert(coll.ID)
				}
			}
		}
		for _, id := range pending.Collect() {
			if ctx.Err() != nil {
				return
			}
			if !running.Insert(id) {
				continue
			}
			pending.Remove(id)
			workers.Go(func() error {
				defer logutil.LogPanic()
				defer running.Remove(id)
				coll := s.meta.GetCollection(id)
				if ctx.Err() != nil || !coll.IsCreated() || !typeutil.HasBM25Function(coll.Schema) {
					return nil
				}
				if err := s.registerGlobalStats(ctx, coll); err != nil {
					mlog.Warn(ctx, "retry Global Stats initialization", mlog.FieldCollectionID(id), mlog.Err(err))
					pending.Insert(id)
				}
				return nil
			})
		}
	}
}

func (s *Server) registerGlobalStats(ctx context.Context, coll *meta.CollectionInfo) error {
	heads, err := s.meta.EnsureGlobalStats(coll.ID, coll.VChannelNames, coll.Schema)
	if err != nil || len(heads) == 0 {
		return err
	}
	// Publishing can fail after registration. Retry only the missing projection.
	if !s.dataViewManager.HasGlobalStats(coll.ID, heads) {
		if _, err := s.dataViewManager.RecomputeNow(ctx, coll.ID, s.meta.LoadableProjection); err != nil {
			return err
		}
	}
	targets, err := s.meta.GlobalStatsWriteTargets(coll.ID, coll.VChannelNames, coll.Schema)
	if err != nil || len(targets) == 0 {
		return err
	}
	// The local VChannel record proves that the format was observed. It does
	// not certify completion of the flush or coverage of historical segments.
	for _, channel := range coll.VChannelNames {
		base, err := s.meta.StreamingNodeCatalog.GetVChannelBase(ctx, funcutil.ToPhysicalChannel(channel), channel)
		if err != nil {
			return err
		}
		for _, target := range targets {
			if slices.ContainsFunc(base.GetGlobalStatsStarts(), func(start *streamingpb.GlobalStatsStart) bool {
				return start.FieldId == target.FieldId && start.Format == target.Format
			}) {
				continue
			}
			bc, err := s.ddl.StartLocalFlushBroadcast(ctx, coll.ID)
			if err != nil {
				return err
			}
			defer bc.Close()
			// A concurrent schema change will enqueue its own reconciliation.
			current := s.meta.GetCollection(coll.ID)
			if !current.IsCreated() || current.Schema.GetVersion() != coll.Schema.GetVersion() {
				return nil
			}
			return s.broadcastManualFlush(ctx, bc, current, 0, targets...)
		}
	}
	return nil
}

func (s *Server) startCollectMetaMetrics(ctx context.Context) {
	s.serverLoopWg.Add(1)
	go s.collectMetaMetrics(ctx)
}

func (s *Server) collectMetaMetrics(ctx context.Context) {
	defer s.serverLoopWg.Done()

	ticker := time.NewTicker(time.Second * 120)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			mlog.Warn(s.ctx, "collectMetaMetrics ctx done")
			return
		case <-ticker.C:
			s.statsTaskMeta.UpdateMetrics()
			s.indexMeta.UpdateIndexTasksMetrics()
		}
	}
}

func (s *Server) startTaskScheduler() {
	s.statsInspector.Start()
	s.indexInspector.Start()
	if s.manifestIndexBackfillInspector != nil {
		s.manifestIndexBackfillInspector.Start()
	}
	s.analyzeInspector.Start()
	s.segmentChangeInspector.Start()
	// Note: externalCollectionInspector.Start() is called in startServerLoop as a goroutine
	s.startCollectMetaMetrics(s.serverLoopCtx)
}

// start a goroutine wto watch services
func (s *Server) startWatchService(ctx context.Context) {
	go s.watchService(ctx)
}

func (s *Server) stopServiceWatch() {
	// ErrCompacted is handled inside SessionWatcher, which means there is some other error occurred, closing server.
	mlog.Error(s.ctx, "watch service channel closed", mlog.Int64("serverID", paramtable.GetNodeID()))
	if s.ctx.Err() == nil {
		// ctx is still active, meaning this is not a normal shutdown but a genuine watch failure.
		// Force exit so the process can be restarted by the orchestrator (e.g. K8s).
		mlog.Error(s.ctx, "force exit due to unexpected watch service failure")
		mlog.Cleanup()
		os.Exit(sessionutil.ExitCodeEtcd)
	}
}

// watchService watches services.
func (s *Server) watchService(ctx context.Context) {
	defer logutil.LogPanic()
	defer s.serverLoopWg.Done()
	for {
		select {
		case <-ctx.Done():
			mlog.Info(ctx, "watch service shutdown")
			return
		case event, ok := <-s.dnSessionWatcher.EventChannel():
			if !ok {
				s.stopServiceWatch()
				return
			}
			if err := s.handleSessionEvent(ctx, typeutil.DataNodeRole, event); err != nil {
				go func() {
					if err := s.Stop(); err != nil {
						mlog.Warn(ctx, "DataCoord server stop error", mlog.Err(err))
					}
				}()
				return
			}
		case event, ok := <-s.qnSessionWatcher.EventChannel():
			if !ok {
				s.stopServiceWatch()
				return
			}
			if err := s.handleSessionEvent(ctx, typeutil.QueryNodeRole, event); err != nil {
				go func() {
					if err := s.Stop(); err != nil {
						mlog.Warn(ctx, "DataCoord server stop error", mlog.Err(err))
					}
				}()
				return
			}
		}
	}
}

// handles session events - DataNodes Add/Del
func (s *Server) handleSessionEvent(ctx context.Context, role string, event *sessionutil.SessionEvent) error {
	if event == nil {
		return nil
	}

	switch role {
	case typeutil.DataNodeRole:
		info := &datapb.DataNodeInfo{
			Address:  event.Session.Address,
			Version:  event.Session.ServerID,
			Channels: []*datapb.ChannelStatus{},
		}
		switch event.EventType {
		case sessionutil.SessionAddEvent:
			mlog.Info(ctx, "received datanode register",
				mlog.String("address", info.Address),
				mlog.Int64("serverID", info.Version))
			s.metricsCacheManager.InvalidateSystemInfoMetrics()
			if Params.DataCoordCfg.BindIndexNodeMode.GetAsBool() {
				mlog.Info(ctx, "receive datanode session event, but adding datanode by bind mode, skip it",
					mlog.String("address", event.Session.Address),
					mlog.Int64("serverID", event.Session.ServerID),
					mlog.String("event type", event.EventType.String()))
				return nil
			}
			err := s.nodeManager.AddNode(event.Session.ServerID, event.Session.Address)
			if err != nil {
				return err
			}

			// notify file manager sync file resource to new node
			if s.fileResourceObserver != nil && !s.fileResourceObserver.IsEmpty() {
				s.fileResourceObserver.Notify()
			}
		case sessionutil.SessionDelEvent:
			mlog.Info(ctx, "received datanode unregister",
				mlog.String("address", info.Address),
				mlog.Int64("serverID", info.Version))
			s.metricsCacheManager.InvalidateSystemInfoMetrics()
			if Params.DataCoordCfg.BindIndexNodeMode.GetAsBool() {
				mlog.Info(ctx, "receive datanode session event, but adding datanode by bind mode, skip it",
					mlog.String("address", event.Session.Address),
					mlog.Int64("serverID", event.Session.ServerID),
					mlog.String("event type", event.EventType.String()))
				return nil
			}
			s.nodeManager.RemoveNode(event.Session.ServerID)
		case sessionutil.SessionUpdateEvent:
			mlog.Info(ctx, "received datanode SessionUpdateEvent",
				mlog.String("address", info.Address),
				mlog.Int64("serverID", info.Version))
		default:
			mlog.Warn(ctx, "receive unknown service event type",
				mlog.Any("type", event.EventType))
		}
	case typeutil.QueryNodeRole:
		switch event.EventType {
		case sessionutil.SessionAddEvent:
			mlog.Info(ctx, "received querynode register",
				mlog.String("address", event.Session.Address),
				mlog.Int64("serverID", event.Session.ServerID),
				mlog.Bool("indexNonEncoding", event.Session.IndexNonEncoding))
			s.indexEngineVersionManager.AddNode(event.Session)
		case sessionutil.SessionDelEvent:
			mlog.Info(ctx, "received querynode unregister",
				mlog.String("address", event.Session.Address),
				mlog.Int64("serverID", event.Session.ServerID))
			s.indexEngineVersionManager.RemoveNode(event.Session)
		case sessionutil.SessionUpdateEvent:
			serverID := event.Session.ServerID
			mlog.Info(ctx, "received querynode SessionUpdateEvent", mlog.Int64("serverID", serverID))
			s.indexEngineVersionManager.Update(event.Session)
		default:
			mlog.Warn(ctx, "receive unknown service event type",
				mlog.Any("type", event.EventType))
		}
	}

	return nil
}

// startFlushLoop starts a goroutine to handle post func process
// which is to notify `RootCoord` that this segment is flushed
func (s *Server) startFlushLoop(ctx context.Context) {
	go func() {
		defer logutil.LogPanic()
		defer s.serverLoopWg.Done()
		ctx2, cancel := context.WithCancel(ctx)
		defer cancel()
		// send `Flushing` segments
		go s.handleFlushingSegments(ctx2)
		for {
			select {
			case <-ctx.Done():
				mlog.Info(s.ctx, "flush loop shutdown")
				return
			case segmentID := <-s.flushCh:
				// Ignore return error
				mlog.Info(ctx, "flush successfully", mlog.Any("segmentID", segmentID))
				err := s.postFlush(ctx, segmentID)
				if err != nil {
					mlog.Warn(ctx, "failed to do post flush", mlog.FieldSegmentID(segmentID), mlog.Err(err))
				}
			}
		}
	}()
}

// postFlush schedules work for a flushed segment and records file counts.
func (s *Server) postFlush(ctx context.Context, segmentID UniqueID) error {
	seg := s.meta.GetHealthySegment(ctx, segmentID)
	if seg == nil {
		return merr.WrapErrSegmentNotFound(segmentID, "segment not found, might be a faked segment, ignore post flush")
	}

	collection := s.meta.GetCollection(seg.GetCollectionID())
	buildPK := meta.NewPKLookupPolicy(collection).Builds(seg)
	if meta.EnableSortCompaction() && !collection.IsExternal() && !buildPK {
		select {
		case meta.GetStatsTaskChSingleton() <- segmentID:
		default:
		}
	} else {
		meta.NotifySegmentIndexBuild(segmentID)
		if buildPK {
			// No sort output will trigger text and JSON stats for this segment.
			meta.NotifySegmentStatsBuild(segmentID)
		}
	}

	// Insert / delta counts come from Statistics. Stats array is iterated
	// because Statistics doesn't carry a per-segment stat-file count — V3
	// reports 0, matching the manifest-driven layout.
	st := seg.EnsureStats()
	metrics.FlushedSegmentFileNum.WithLabelValues(metrics.InsertFileLabel).Observe(float64(st.GetInsertBinlogCount()))
	statFileNum := 0
	for _, fieldBinlog := range seg.GetStatslogs() {
		statFileNum += len(fieldBinlog.GetBinlogs())
	}
	metrics.FlushedSegmentFileNum.WithLabelValues(metrics.StatFileLabel).Observe(float64(statFileNum))
	metrics.FlushedSegmentFileNum.WithLabelValues(metrics.DeleteFileLabel).Observe(float64(st.GetDeltaBinlogCount()))

	mlog.Info(ctx, "flush segment complete", mlog.Int64("id", segmentID))
	return nil
}

// recovery logic, fetch all Segment in `Flushing` state and do Flush notification logic
func (s *Server) handleFlushingSegments(ctx context.Context) {
	segments := s.meta.GetFlushingSegments()
	for _, seg := range segments {
		// The old flushing segment may not be flushed, so we need to flush it again.
		// It should be retry until success
		if err := s.flushFlushingSegment(ctx, seg.ID); err != nil {
			mlog.Warn(ctx, "flush flushing segment failed", mlog.FieldSegmentID(seg.ID), mlog.Err(err))
			return
		}
		mlog.Info(ctx, "flush flushing segment success", mlog.FieldSegmentID(seg.ID))
		select {
		case <-ctx.Done():
			return
		case s.flushCh <- seg.ID:
		}
	}
}

// flushFlushingSegment flushes a segment to `Flushed` state
func (s *Server) flushFlushingSegment(ctx context.Context, segmentID UniqueID) error {
	return retry.Do(ctx, func() error {
		// set segment to SegmentState_Flushed
		var operators []meta.UpdateOperator
		if seg := s.meta.GetSegment(ctx, segmentID); seg != nil && meta.NeedsFlushSort(s.meta.GetCollection(seg.GetCollectionID()), seg.GetLevel()) {
			operators = append(operators, meta.SetSegmentIsInvisible(segmentID, true))
		}
		operators = append(operators, meta.UpdateStatusOperator(segmentID, commonpb.SegmentState_Flushed))
		if err := s.meta.UpdateSegmentsInfo(ctx, operators...); err != nil {
			mlog.Warn(ctx, "flush segment complete failed", mlog.FieldSegmentID(segmentID), mlog.Err(err))
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// underlying etcd may return context canceled, so we need to return a error to retry.
			return merr.WrapErrServiceInternalMsg("flush segment complete failed")
		}
		return nil
	}, retry.AttemptAlways())
}

func (s *Server) initMixCoord() error {
	var err error
	if s.mixCoord == nil {
		if s.mixCoord, err = s.mixCoordCreator(s.ctx); err != nil {
			return err
		}
	}
	return nil
}

// Stop do the Server finalize processes
// it checks the server status is healthy, if not, just quit
// if Server is healthy, set server state to stopped, release etcd session,
//
//	stop message stream client and stop server loops
func (s *Server) Stop() error {
	// Init can create the client without reaching Start. Release it even when
	// the state guard below skips the rest of component shutdown.
	if s.talonPrewarmInspector != nil {
		s.talonPrewarmInspector.Stop()
	}
	if !s.stateCode.CompareAndSwap(commonpb.StateCode_Healthy, commonpb.StateCode_Abnormal) {
		if s.garbageCollector != nil {
			s.garbageCollector.Close()
		}
		if s.snapshotExportManager != nil {
			s.snapshotExportManager.Close()
		}
		return nil
	}
	mlog.Info(s.ctx, "datacoord server shutdown")
	s.garbageCollector.Close()
	mlog.Info(s.ctx, "datacoord garbage collector stopped")
	if s.pkindexGC != nil {
		s.pkindexGC.Close()
		mlog.Info(s.ctx, "datacoord primary key index gc stopped")
	}
	if s.pkindexCompaction != nil {
		s.pkindexCompaction.Close()
		mlog.Info(s.ctx, "datacoord primary key index compaction inspector stopped")
	}
	if s.snapshotExportManager != nil {
		s.snapshotExportManager.Close()
		mlog.Info(s.ctx, "datacoord snapshot export manager stopped")
	}

	if s.snapshotMeta != nil {
		s.snapshotMeta.Close()
		mlog.Info(s.ctx, "datacoord snapshot meta closed")
	}

	s.stopServerLoop()
	mlog.Info(s.ctx, "datacoord stopServerLoop stopped")

	s.globalScheduler.Stop()
	s.importInspector.Close()
	s.importChecker.Close()
	s.importCheckerV3.Close()

	// Stop copy segment components
	s.copySegmentInspector.Close()
	s.copySegmentChecker.Close()
	mlog.Info(s.ctx, "datacoord copy segment inspector and checker stopped")

	s.stopCompaction()
	mlog.Info(s.ctx, "datacoord compaction stopped")

	s.statsInspector.Stop()
	mlog.Info(s.ctx, "datacoord stats inspector stopped")

	s.segmentChangeInspector.Stop()
	mlog.Info(s.ctx, "datacoord segment change inspector stopped")

	s.indexInspector.Stop()
	mlog.Info(s.ctx, "datacoord index inspector stopped")

	if s.manifestIndexBackfillInspector != nil {
		s.manifestIndexBackfillInspector.Stop()
	}
	mlog.Info(s.ctx, "datacoord manifest index backfill inspector stopped")

	s.analyzeInspector.Stop()
	mlog.Info(s.ctx, "datacoord analyze inspector stopped")

	if s.dnSessionWatcher != nil {
		s.dnSessionWatcher.Stop()
	}

	if s.qnSessionWatcher != nil {
		s.qnSessionWatcher.Stop()
	}
	s.externalCollectionRefreshManager.Stop()
	mlog.Info(s.ctx, "datacoord external collection refresh manager stopped")

	if s.session != nil {
		s.session.Stop()
	}

	if s.icSession != nil {
		s.icSession.Stop()
	}

	s.stopServerLoop()
	mlog.Info(s.ctx, "datacoord serverloop stopped")
	if s.meta != nil {
		s.meta.CloseManifestCommitExecutor()
	}
	mlog.Warn(s.ctx, "datacoord stop successful")
	return nil
}

// CleanMeta only for test
func (s *Server) CleanMeta() error {
	mlog.Debug(s.ctx, "clean meta", mlog.Any("kv", s.kv))
	err := s.kv.RemoveWithPrefix(s.ctx, "")
	err2 := s.watchClient.RemoveWithPrefix(s.ctx, "")
	if err2 != nil {
		if err != nil {
			err = merr.Wrapf(err, "failed to clean meta (watchdata cleanup error: %v)", err2)
		} else {
			err = err2
		}
	}
	return err
}

func (s *Server) stopServerLoop() {
	s.serverLoopCancel()
	s.serverLoopWg.Wait()
}

func (s *Server) registerMetricsRequest() {
	s.metricsRequest.RegisterMetricsRequest(metricsinfo.SystemInfoMetrics,
		func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
			return s.getSystemInfoMetrics(ctx, req)
		})

	s.metricsRequest.RegisterMetricsRequest(metricsinfo.DistKey,
		func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
			return s.getDistJSON(ctx, req), nil
		})

	s.metricsRequest.RegisterMetricsRequest(metricsinfo.ImportTaskKey,
		func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
			return s.importMeta.TaskStatsJSON(ctx), nil
		})

	s.metricsRequest.RegisterMetricsRequest(metricsinfo.CompactionTaskKey,
		func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
			return s.compactionTaskMeta.TaskStatsJSON(), nil
		})

	s.metricsRequest.RegisterMetricsRequest(metricsinfo.BuildIndexTaskKey,
		func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
			return s.indexMeta.TaskStatsJSON(), nil
		})

	s.metricsRequest.RegisterMetricsRequest(metricsinfo.SyncTaskKey,
		func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
			return s.getSyncTaskJSON(ctx, req)
		})

	s.metricsRequest.RegisterMetricsRequest(metricsinfo.SegmentKey,
		func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
			return s.getSegmentsJSON(ctx, req, jsonReq)
		})

	s.metricsRequest.RegisterMetricsRequest(metricsinfo.ChannelKey,
		func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
			return s.getChannelsJSON(ctx, req)
		})

	s.metricsRequest.RegisterMetricsRequest(metricsinfo.IndexKey,
		func(ctx context.Context, req *milvuspb.GetMetricsRequest, jsonReq gjson.Result) (string, error) {
			collectionID := metricsinfo.GetCollectionIDFromRequest(jsonReq)
			return s.indexMeta.GetIndexJSON(collectionID), nil
		})
	mlog.Info(s.ctx, "register metrics actions finished")
}

func (s *Server) listLoadedSegments(ctx context.Context) ([]int64, error) {
	req := &querypb.ListLoadedSegmentsRequest{}
	resp, err := s.mixCoord.ListLoadedSegments(ctx, req)
	if err := merr.CheckRPCCall(resp, err); err != nil {
		return nil, err
	}

	return resp.SegmentIDs, nil
}
