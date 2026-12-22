package cluster

import (
	"context"
	"fmt"
	"math"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	grpc_retry "github.com/grpc-ecosystem/go-grpc-middleware/retry"
	"github.com/samber/lo"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/types"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration/cluster/process"
)

const (
	MilvusWorkDirEnvKey = "MILVUS_WORK_DIR"
)

type (
	MiniClusterV3Option func(*MiniClusterV3)
	ClusterOperationOpt func(*clusterOperationOpt)
)

// clusterOperationOpt is the option for the mini cluster v3.
type clusterOperationOpt struct {
	waitReady bool
}

// WithoutWaitForReady sets the wait ready option for the cluster operation.
func WithoutWaitForReady() ClusterOperationOpt {
	return func(opt *clusterOperationOpt) {
		opt.waitReady = false
	}
}

func WithRootPath(rootPath string) MiniClusterV3Option {
	return func(c *MiniClusterV3) {
		c.rootPath = rootPath
	}
}

func WithWorkDir(workDir string) MiniClusterV3Option {
	return func(c *MiniClusterV3) {
		c.workDir = workDir
	}
}

func WithEtcdCli(etcdCli *clientv3.Client) MiniClusterV3Option {
	return func(c *MiniClusterV3) {
		c.EtcdCli = etcdCli
	}
}

func WithExtraEnv(env map[string]string) MiniClusterV3Option {
	return func(c *MiniClusterV3) {
		c.extraEnv = env
	}
}

// WithProcessEnv supplies additional environment for each new process incarnation.
func WithProcessEnv(env func(role string, nodeID int64) map[string]string) MiniClusterV3Option {
	return func(c *MiniClusterV3) { c.processEnv = env }
}

// WithQueryAndStreamingOnProxy reduces the number of processes in dual-cluster
// tests. Only the Proxy has a separate client for these three colocated roles.
// MixCoord and DataNode can still be stopped and restarted independently.
func WithQueryAndStreamingOnProxy() MiniClusterV3Option {
	return func(c *MiniClusterV3) { c.queryAndStreamingOnProxy = true }
}

// WithMetricsPorts gives every process its own metrics/HTTP port, a free
// one picked when the process is created, so a test can scrape one
// (MilvusProcess.GetMetricsAddr).
func WithMetricsPorts() MiniClusterV3Option {
	return func(c *MiniClusterV3) {
		c.metricsPorts = true
	}
}

// NewMiniClusterV3 creates a new mini cluster v3.
func NewMiniClusterV3(
	ctx context.Context,
	opts ...MiniClusterV3Option,
) *MiniClusterV3 {
	client := &MiniClusterV3{
		ctx:                   ctx,
		mu:                    sync.Mutex{},
		nodeID:                0,
		workDir:               os.Getenv(MilvusWorkDirEnvKey),
		configRefreshInterval: 100 * time.Millisecond,
		extraEnv:              make(map[string]string),
		mixcoord:              make(map[int64]*process.MixcoordProcess),
		proxy:                 make(map[int64]*process.ProxyProcess),
		datanode:              make(map[int64]*process.DataNodeProcess),
		querynode:             make(map[int64]*process.QueryNodeProcess),
		streamingnode:         make(map[int64]*process.StreamingNodeProcess),
	}
	for _, opt := range opts {
		opt(client)
	}
	// SetupSuite cannot tear down a cluster whose constructor did not return.
	// In particular, a readiness timeout must not leave nodes occupying the
	// fixed integration-test ports for the next suite.
	defer func() {
		if failure := recover(); failure != nil {
			client.Stop()
			panic(failure)
		}
	}()
	client.init()
	client.Logger().Info(ctx,

		"init mini cluster v3 done")
	return client
}

type MiniClusterV3 struct {
	mlog.Binder

	queryAndStreamingOnProxy bool

	ctx                   context.Context
	mu                    sync.Mutex
	rootPath              string
	configRefreshInterval time.Duration
	extraEnv              map[string]string
	processEnv            func(role string, nodeID int64) map[string]string
	metricsPorts          bool

	defaultMixCoord      *process.MixcoordProcess
	defaultProxy         *process.ProxyProcess
	defaultDataNode      *process.DataNodeProcess
	defaultQueryNode     *process.QueryNodeProcess
	defaultStreamingNode *process.StreamingNodeProcess

	nodeID        int64
	workDir       string
	mixcoord      map[int64]*process.MixcoordProcess
	proxy         map[int64]*process.ProxyProcess
	datanode      map[int64]*process.DataNodeProcess
	querynode     map[int64]*process.QueryNodeProcess
	streamingnode map[int64]*process.StreamingNodeProcess

	metaWatcher      MetaWatcher
	milvusClientConn *grpc.ClientConn

	EtcdCli             *clientv3.Client
	ChunkManager        storage.ChunkManager
	MilvusClient        milvuspb.MilvusServiceClient
	MixCoordClient      types.MixCoordClient
	ProxyClient         types.ProxyClient
	DataNodeClient      types.DataNodeClient
	QueryNodeClient     types.QueryNodeClient
	StreamingNodeClient types.QueryNodeClient
}

func (c *MiniClusterV3) init() {
	if c.workDir == "" {
		panic("work dir is not set")
	}
	if c.rootPath == "" {
		c.rootPath = fmt.Sprintf("integration-%s", uuid.New())
	}
	if c.EtcdCli == nil {
		c.EtcdCli, _ = kvfactory.GetEtcdAndPath()
	}
	c.SetLogger(c.Logger().With(
		mlog.FieldComponent(process.MilvusClusterComponent),
		mlog.String("rootPath", c.rootPath)))

	logger := c.Logger().With(mlog.String("operation", "Init"))
	logger.Info(c.ctx, "init mini cluster v3...", mlog.Any("extraEnv", c.extraEnv))
	now := time.Now()

	c.defaultMixCoord = c.AddMixCoord(WithoutWaitForReady())
	c.defaultProxy = c.AddProxy(WithoutWaitForReady())
	c.defaultDataNode = c.AddDataNode(WithoutWaitForReady())
	if !c.queryAndStreamingOnProxy {
		c.defaultQueryNode = c.AddQueryNode(WithoutWaitForReady())
		c.defaultStreamingNode = c.AddStreamingNode(WithoutWaitForReady())
	}
	c.Logger().Info(c.ctx,

		"set default node for mini cluster v3 done", mlog.Duration("cost", time.Since(now)))
	now = time.Now()

	c.initClients()
	logger.Info(c.ctx, "wait for all client ready", mlog.Duration("cost", time.Since(now)))
	now = time.Now()

	c.metaWatcher = &EtcdMetaWatcher{
		rootPath: c.rootPath,
		etcdCli:  c.EtcdCli,
	}

	// init chunk manager
	chunkManagerFactory := storage.NewChunkManagerFactoryWithParam(paramtable.Get())
	cli, err := chunkManagerFactory.NewPersistentStorageChunkManager(c.ctx)
	if err != nil {
		panic(err)
	}
	c.ChunkManager = cli
	logger.Info(c.ctx, "init mini cluster v3 done", mlog.Duration("cost", time.Since(now)))
}

// initClients initializes the clients.
func (c *MiniClusterV3) initClients() {
	// Observe a failed coordinator before waiting for dependent Proxy readiness.
	c.initInternalClient()
	c.initMilvusClient()
}

// initMilvusClient initializes the milvus client.
func (c *MiniClusterV3) initMilvusClient() {
	if c.milvusClientConn != nil {
		return
	}

	_, err := c.defaultProxy.GetAddress(c.ctx)
	if err != nil {
		panic(err)
	}

	// Multi-cluster tests bind independent Proxy endpoints.
	port := c.extraEnv["PROXY_PORT"]
	if port == "" {
		port = "19530"
	}
	clientConn, err := grpc.DialContext(c.ctx, "localhost:"+port, getGrpcDialOpt()...)
	if err != nil {
		panic(err)
	}
	c.MilvusClient = milvuspb.NewMilvusServiceClient(clientConn)
	c.milvusClientConn = clientConn
}

// initInternalClient initializes the internal client.
func (c *MiniClusterV3) initInternalClient() {
	if c.MixCoordClient == nil {
		c.MixCoordClient = c.defaultMixCoord.MustGetClient(c.ctx)
	}
	if c.DataNodeClient == nil {
		c.DataNodeClient = c.defaultDataNode.MustGetClient(c.ctx)
	}
	if !c.queryAndStreamingOnProxy && c.StreamingNodeClient == nil {
		c.StreamingNodeClient = c.defaultStreamingNode.MustGetClient(c.ctx)
	}
	if !c.queryAndStreamingOnProxy && c.QueryNodeClient == nil {
		c.QueryNodeClient = c.defaultQueryNode.MustGetClient(c.ctx)
	}
	if c.ProxyClient == nil {
		c.ProxyClient = c.defaultProxy.MustGetClient(c.ctx)
	}
}

// ModifyMilvusConfig modifies the milvus config.
// Meanwhile it will return a guard function to revert the config into default.
// It doesn't promise that the configuration will be applied immediately,
// milvus may not support the dynamic configuration change for some configurations or some configuration may be applied slowly.
// If you want to ensure the config is applied, you should restart the target component or wait it to be ready.
func (c *MiniClusterV3) MustModifyMilvusConfig(kvs map[string]string) func() {
	keys := make([]string, 0, len(kvs))
	for key, value := range kvs {
		key = path.Join(c.rootPath, "config", strings.ToUpper(strings.ReplaceAll(key, ".", "_")))
		if _, err := c.EtcdCli.Put(c.ctx, key, value); err != nil {
			panic(fmt.Sprintf("failed to modify milvus config: %v", err))
		}
		c.Logger().Info(c.ctx,

			"modify milvus config done", mlog.String("key", key), mlog.String("value", value))
		keys = append(keys, key)
	}
	// wait for the config to be refreshed.
	time.Sleep(c.configRefreshInterval * 2)

	return func() {
		for _, key := range keys {
			if _, err := c.EtcdCli.Delete(c.ctx, key); err != nil {
				panic(fmt.Sprintf("failed to revert milvus config: %v", err))
			}
			c.Logger().Info(c.ctx,

				"revert milvus config done", mlog.String("key", key))
		}
		// wait for the config to be reverted.
		time.Sleep(c.configRefreshInterval * 2)
	}
}

func (c *MiniClusterV3) RootPath() string {
	return c.rootPath
}

func (c *MiniClusterV3) ShowSessions() ([]*sessionutil.SessionRaw, error) {
	return c.metaWatcher.ShowSessions()
}

func (c *MiniClusterV3) ShowReplicas() ([]*querypb.Replica, error) {
	return c.metaWatcher.ShowReplicas()
}

// ShowSegments shows the segments of a collection.
func (c *MiniClusterV3) ShowSegments(collectionName string) ([]*datapb.SegmentInfo, error) {
	return c.showSegmentsWithContext(c.ctx, "", collectionName)
}

// ShowSegmentsWithDB shows the segments of a collection in the given database.
func (c *MiniClusterV3) ShowSegmentsWithDB(dbName, collectionName string) ([]*datapb.SegmentInfo, error) {
	ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
	defer cancel()
	return c.showSegmentsWithContext(ctx, dbName, collectionName)
}

func (c *MiniClusterV3) showSegmentsWithContext(ctx context.Context, dbName, collectionName string) ([]*datapb.SegmentInfo, error) {
	return showSegmentsWithContext(ctx, dbName, collectionName,
		func(ctx context.Context, req *milvuspb.ShowCollectionsRequest) (*milvuspb.ShowCollectionsResponse, error) {
			return c.MilvusClient.ShowCollections(ctx, req)
		}, c.metaWatcher.ShowSegments)
}

func showSegmentsWithContext(
	ctx context.Context,
	dbName string,
	collectionName string,
	showCollections func(context.Context, *milvuspb.ShowCollectionsRequest) (*milvuspb.ShowCollectionsResponse, error),
	showSegments func(int64) ([]*datapb.SegmentInfo, error),
) ([]*datapb.SegmentInfo, error) {
	resp, err := showCollections(ctx, &milvuspb.ShowCollectionsRequest{
		DbName:          dbName,
		CollectionNames: []string{collectionName},
	})
	if err := merr.CheckRPCCall(resp, err); err != nil {
		return nil, err
	}
	if len(resp.GetCollectionIds()) == 0 {
		return nil, fmt.Errorf("collection %q not found in database %q", collectionName, dbName)
	}
	return showSegments(resp.CollectionIds[0])
}

func (c *MiniClusterV3) GetContext() context.Context {
	return c.ctx
}

func (c *MiniClusterV3) Reset() {
	logger := c.Logger().With(mlog.String("operation", "Reset"))

	logger.Info(c.ctx, "reset mini cluster v3...")
	now := time.Now()

	c.clearRedundantNodes()
	logger.Info(c.ctx, "clear redundant nodes done", mlog.Duration("cost", time.Since(now)))
	now = time.Now()

	c.resetDefaultNodes()
	logger.Info(c.ctx, "reset default nodes done", mlog.Duration("cost", time.Since(now)))
	now = time.Now()

	c.initClients()
	// wait for all client ready.
	logger.Info(c.ctx, "wait for all client ready", mlog.Duration("cost", time.Since(now)))
}

// clearRedundantNodes clears redundant nodes, only keep one working node for each role.
func (c *MiniClusterV3) clearRedundantNodes() {
	wg := sync.WaitGroup{}
	clearNodes := func(defaultNode *process.MilvusProcess, nodes []*process.MilvusProcess, new func()) {
		defer wg.Done()

		workingNode := int64(-1)
		// clear redundant nodes, only keep one working node for each role.
		c.mu.Lock()
		if defaultNode.IsWorking() {
			// use the old default node as the working node at highest priority.
			workingNode = defaultNode.GetNodeID()
		}
		for _, node := range nodes {
			if node.IsWorking() {
				if workingNode == -1 {
					// if there's no default working node, use the first working node as the working node.
					workingNode = node.GetNodeID()
					continue
				}

				// stop all redundant nodes.
				if workingNode != node.GetNodeID() {
					wg.Add(1)
					go func() {
						defer wg.Done()
						node.Stop(time.Second * 10)
					}()
				}
			}
		}
		c.mu.Unlock()

		// if no working node, add a new node.
		if workingNode == -1 {
			new()
		}
	}

	// Snapshot the node maps while holding the lock. A node that exits on its
	// own runs clearProcess from its watcher goroutine, which deletes from these
	// maps under c.mu; reading them as call arguments below is an
	// unsynchronized map read against that delete. clearNodes takes the lock
	// itself, so the snapshot is taken before the goroutines start.
	c.mu.Lock()
	mixcoords := lo.MapToSlice(c.mixcoord, func(_ int64, node *process.MixcoordProcess) *process.MilvusProcess {
		return node.MilvusProcess
	})
	datanodes := lo.MapToSlice(c.datanode, func(_ int64, node *process.DataNodeProcess) *process.MilvusProcess {
		return node.MilvusProcess
	})
	querynodes := lo.MapToSlice(c.querynode, func(_ int64, node *process.QueryNodeProcess) *process.MilvusProcess {
		return node.MilvusProcess
	})
	streamingnodes := lo.MapToSlice(c.streamingnode, func(_ int64, node *process.StreamingNodeProcess) *process.MilvusProcess {
		return node.MilvusProcess
	})
	proxies := lo.MapToSlice(c.proxy, func(_ int64, node *process.ProxyProcess) *process.MilvusProcess {
		return node.MilvusProcess
	})
	c.mu.Unlock()

	wg.Add(3)
	go clearNodes(c.defaultMixCoord.MilvusProcess, mixcoords, func() { c.AddMixCoord(WithoutWaitForReady()) })
	go clearNodes(c.defaultDataNode.MilvusProcess, datanodes, func() { c.AddDataNode(WithoutWaitForReady()) })
	if c.queryAndStreamingOnProxy {
		// Reset keeps these roles in the Proxy. Any standalone workers are redundant.
		for _, node := range append(querynodes, streamingnodes...) {
			node.Stop()
		}
	} else {
		wg.Add(2)
		go clearNodes(c.defaultQueryNode.MilvusProcess, querynodes, func() { c.AddQueryNode(WithoutWaitForReady()) })
		go clearNodes(c.defaultStreamingNode.MilvusProcess, streamingnodes, func() { c.AddStreamingNode(WithoutWaitForReady()) })
	}
	go clearNodes(c.defaultProxy.MilvusProcess, proxies, func() { c.AddProxy(WithoutWaitForReady()) })
	wg.Wait()
}

func (c *MiniClusterV3) resetDefaultNodes() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.defaultMixCoord.IsWorking() {
		for _, node := range c.mixcoord {
			if node.IsWorking() {
				c.defaultMixCoord = node
				break
			}
		}
		c.MixCoordClient = nil
	}

	if !c.defaultDataNode.IsWorking() {
		for _, node := range c.datanode {
			if node.IsWorking() {
				c.defaultDataNode = node
				break
			}
		}
		c.DataNodeClient = nil
	}

	if !c.queryAndStreamingOnProxy && !c.defaultQueryNode.IsWorking() {
		for _, node := range c.querynode {
			if node.IsWorking() {
				c.defaultQueryNode = node
				break
			}
		}
		c.QueryNodeClient = nil
	}

	if !c.queryAndStreamingOnProxy && !c.defaultStreamingNode.IsWorking() {
		for _, node := range c.streamingnode {
			if node.IsWorking() {
				c.defaultStreamingNode = node
				break
			}
		}
		c.StreamingNodeClient = nil
	}

	if !c.defaultProxy.IsWorking() {
		for _, node := range c.proxy {
			if node.IsWorking() {
				c.defaultProxy = node
				break
			}
		}
		c.milvusClientConn.Close()
		c.MilvusClient = nil
		c.milvusClientConn = nil
		c.ProxyClient = nil
	}
}

func (c *MiniClusterV3) DefaultMixCoord() *process.MixcoordProcess {
	return c.defaultMixCoord
}

func (c *MiniClusterV3) DefaultProxy() *process.ProxyProcess {
	return c.defaultProxy
}

func (c *MiniClusterV3) DefaultDataNode() *process.DataNodeProcess {
	return c.defaultDataNode
}

func (c *MiniClusterV3) DefaultQueryNode() *process.QueryNodeProcess {
	return c.defaultQueryNode
}

func (c *MiniClusterV3) DefaultStreamingNode() *process.StreamingNodeProcess {
	return c.defaultStreamingNode
}

func (c *MiniClusterV3) GetAllStreamingAndQueryNodesClient() []types.QueryNodeClient {
	qns := c.GetAllQueryNodes()
	sns := c.GetAllStreamingNodes()
	clients := make([]types.QueryNodeClient, 0, len(qns)+len(sns))
	for _, qn := range qns {
		clients = append(clients, qn.MustGetClient(c.ctx))
	}
	for _, sn := range sns {
		clients = append(clients, sn.MustGetClient(c.ctx))
	}
	return clients
}

func (c *MiniClusterV3) GetAllStreamingNodes() []*process.StreamingNodeProcess {
	c.mu.Lock()
	defer c.mu.Unlock()

	nodes := make([]*process.StreamingNodeProcess, 0, len(c.streamingnode))
	for _, sn := range c.streamingnode {
		if sn.IsWorking() {
			nodes = append(nodes, sn)
		}
	}
	return nodes
}

func (c *MiniClusterV3) GetAllQueryNodes() []*process.QueryNodeProcess {
	c.mu.Lock()
	defer c.mu.Unlock()

	nodes := make([]*process.QueryNodeProcess, 0, len(c.querynode))
	for _, qn := range c.querynode {
		if qn.IsWorking() {
			nodes = append(nodes, qn)
		}
	}
	return nodes
}

func (c *MiniClusterV3) GetAllDataNodes() []*process.DataNodeProcess {
	c.mu.Lock()
	defer c.mu.Unlock()

	nodes := make([]*process.DataNodeProcess, 0, len(c.datanode))
	for _, dn := range c.datanode {
		if dn.IsWorking() {
			nodes = append(nodes, dn)
		}
	}
	return nodes
}

// AddMixCoord adds a mixcoord to the cluster.
// Use WithoutWaitForReady to avoid waiting for the node to be ready.
func (c *MiniClusterV3) AddMixCoord(opts ...ClusterOperationOpt) (mp *process.MixcoordProcess) {
	c.Logger().Info(c.ctx,

		"add mixcoord to the cluster")

	opt := c.getClusterOperationOpt(opts...)
	defer func() {
		if opt.waitReady {
			mp.MustWaitForReady(c.ctx)
		}
	}()

	c.mu.Lock()
	defer c.mu.Unlock()

	mc := process.NewMixCoordProcess(c.getOptions("mixcoord")...)
	c.mixcoord[mc.GetNodeID()] = mc
	return mc
}

// AddQueryNodes adds multiple query nodes to the cluster.
// Use WithoutWaitForReady to avoid waiting for the node to be ready.
func (c *MiniClusterV3) AddQueryNodes(num int, opts ...ClusterOperationOpt) (mps []*process.QueryNodeProcess) {
	c.Logger().Info(c.ctx,

		"add query nodes to the cluster", mlog.Int("num", num))

	opt := c.getClusterOperationOpt(opts...)
	defer func() {
		if opt.waitReady {
			for _, mp := range mps {
				mp.MustWaitForReady(c.ctx)
			}
		}
	}()

	c.mu.Lock()
	defer c.mu.Unlock()

	qns := make([]*process.QueryNodeProcess, 0, num)
	for i := 0; i < num; i++ {
		qn := process.NewQueryNodeProcess(c.getOptions("querynode")...)
		c.querynode[qn.GetNodeID()] = qn
		qns = append(qns, qn)
	}
	return qns
}

// AddQueryNode adds a query node to the cluster.
// Use WithoutWaitForReady to avoid waiting for the node to be ready.
func (c *MiniClusterV3) AddQueryNode(opts ...ClusterOperationOpt) (mp *process.QueryNodeProcess) {
	c.Logger().Info(c.ctx,

		"add query node to the cluster")

	opt := c.getClusterOperationOpt(opts...)
	defer func() {
		if opt.waitReady {
			mp.MustWaitForReady(c.ctx)
		}
	}()

	c.mu.Lock()
	defer c.mu.Unlock()

	qn := process.NewQueryNodeProcess(c.getOptions("querynode")...)
	c.querynode[qn.GetNodeID()] = qn
	return qn
}

// StopAllQueryNode stops all query nodes.
func (c *MiniClusterV3) StopAllQueryNode(timeout ...time.Duration) {
	wg := sync.WaitGroup{}
	for _, qn := range c.GetAllQueryNodes() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			qn.Stop(timeout...)
		}()
	}
	wg.Wait()
}

// AddDataNode adds a data node to the cluster.
// Use WithoutWaitForReady to avoid waiting for the node to be ready.
func (c *MiniClusterV3) AddDataNode(opts ...ClusterOperationOpt) (mp *process.DataNodeProcess) {
	c.Logger().Info(c.ctx,

		"add data node to the cluster")

	opt := c.getClusterOperationOpt(opts...)
	defer func() {
		if opt.waitReady {
			mp.MustWaitForReady(c.ctx)
		}
	}()

	c.mu.Lock()
	defer c.mu.Unlock()

	dn := process.NewDataNodeProcess(c.getOptions("datanode")...)
	c.datanode[dn.GetNodeID()] = dn
	return dn
}

// AddStreamingNode adds a streaming node to the cluster.
// Use WithoutWaitForReady to avoid waiting for the node to be ready.
func (c *MiniClusterV3) AddStreamingNode(opts ...ClusterOperationOpt) (mp *process.StreamingNodeProcess) {
	c.Logger().Info(c.ctx,

		"add streaming node to the cluster")

	opt := c.getClusterOperationOpt(opts...)
	defer func() {
		if opt.waitReady {
			mp.MustWaitForReady(c.ctx)
		}
	}()

	c.mu.Lock()
	defer c.mu.Unlock()

	sn := process.NewStreamingNodeProcess(c.getOptions("streamingnode")...)
	c.streamingnode[sn.GetNodeID()] = sn
	return sn
}

// AddProxy adds a proxy to the cluster.
// Use WithoutWaitForReady to avoid waiting for the node to be ready.
func (c *MiniClusterV3) AddProxy(opts ...ClusterOperationOpt) (mp *process.ProxyProcess) {
	c.Logger().Info(c.ctx,

		"add proxy to the cluster")

	opt := c.getClusterOperationOpt(opts...)
	defer func() {
		if opt.waitReady {
			mp.MustWaitForReady(c.ctx)
		}
	}()

	c.mu.Lock()
	defer c.mu.Unlock()

	options := c.getOptions("proxy")
	if c.queryAndStreamingOnProxy {
		options = append(options, process.WithQueryAndStreamingOnProxy())
	}
	pn := process.NewProxyProcess(options...)
	c.proxy[pn.GetNodeID()] = pn
	return pn
}

// getClusterOperationOpt gets the cluster operation option.
func (c *MiniClusterV3) getClusterOperationOpt(opts ...ClusterOperationOpt) *clusterOperationOpt {
	coo := &clusterOperationOpt{
		waitReady: true,
	}
	for _, opt := range opts {
		opt(coo)
	}
	return coo
}

func (c *MiniClusterV3) getOptions(role string) []process.Option {
	c.nodeID++
	env := map[string]string{
		// QueryView resource preparation requires StorageV3 data and manifest
		// index publication. Explicit format-specific suites may override these.
		"COMMON_STORAGE_USELOONFFI":                   "true",
		"DATACOORD_INDEX_WRITESEGMENTINDEXTOMANIFEST": "true",
		"QUOTAANDLIMITS_ENABLED":                      "false", // disable the quota limits by default to avoid rpc failure.
		"PROXY_IP":                                    "localhost",
		"STREAMINGNODE_IP":                            "localhost",
		"QUERYNODE_IP":                                "localhost",
		"DATANODE_IP":                                 "localhost",
		"ROOTCOORD_IP":                                "localhost",
		"PROXY_PORT":                                  "19530",
		"ROOTCOORD_DMLCHANNELNUM":                     "2",                              // set smaller dml channel num to speed up the test.
		paramtable.MilvusConfigRefreshIntervalEnvKey:  c.configRefreshInterval.String(), // set smaller config refresh interval to speed up the test.
	}
	if c.metricsPorts {
		env["METRICS_PORT"] = strconv.Itoa(funcutil.GetAvailablePort())
	}
	for k, v := range c.extraEnv {
		env[k] = v
	}
	if c.processEnv != nil {
		for k, v := range c.processEnv(role, c.nodeID) {
			env[k] = v
		}
	}
	return []process.Option{
		process.WithWorkDir(c.workDir),
		process.WithServerID(c.nodeID),
		process.WithRootPath(c.rootPath),
		process.WithETCDClient(c.EtcdCli),
		process.WithEnvironment(env),
		process.WithStopCallback(func(p *process.MilvusProcess) {
			c.clearProcess(p)
		}),
	}
}

func (c *MiniClusterV3) clearProcess(process *process.MilvusProcess) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, mc := range c.mixcoord {
		if mc.GetNodeID() == process.GetNodeID() {
			delete(c.mixcoord, process.GetNodeID())
		}
	}
	for _, dn := range c.datanode {
		if dn.GetNodeID() == process.GetNodeID() {
			delete(c.datanode, process.GetNodeID())
		}
	}
	for _, qn := range c.querynode {
		if qn.GetNodeID() == process.GetNodeID() {
			delete(c.querynode, process.GetNodeID())
		}
	}
	for _, sn := range c.streamingnode {
		if sn.GetNodeID() == process.GetNodeID() {
			delete(c.streamingnode, process.GetNodeID())
		}
	}
	for _, pn := range c.proxy {
		if pn.GetNodeID() == process.GetNodeID() {
			delete(c.proxy, process.GetNodeID())
		}
	}
}

// Stop stops the cluster.
func (c *MiniClusterV3) Stop() {
	wg := sync.WaitGroup{}
	timeout := time.Second * 10

	type stoppable interface {
		Stop(timeout ...time.Duration) error
	}

	stop := func(p stoppable) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.Stop(timeout)
		}()
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	for _, dn := range c.datanode {
		stop(dn)
	}
	for _, sn := range c.streamingnode {
		stop(sn)
	}
	for _, qn := range c.querynode {
		stop(qn)
	}
	for _, pn := range c.proxy {
		stop(pn)
	}
	wg.Wait()

	for _, mc := range c.mixcoord {
		stop(mc)
	}
	wg.Wait()
}

func getGrpcDialOpt() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithBlock(),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                5 * time.Second,
			Timeout:             10 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{
				BaseDelay:  100 * time.Millisecond,
				Multiplier: 1.6,
				Jitter:     0.2,
				MaxDelay:   3 * time.Second,
			},
			MinConnectTimeout: 3 * time.Second,
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(grpc_retry.UnaryClientInterceptor(
			grpc_retry.WithMax(6),
			grpc_retry.WithBackoff(func(attempt uint) time.Duration {
				return 60 * time.Millisecond * time.Duration(math.Pow(3, float64(attempt)))
			}),
			grpc_retry.WithCodes(codes.Unavailable, codes.ResourceExhausted)),
		),
	}
}
