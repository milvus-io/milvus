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

package session

import (
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	grpcquerynodeclient "github.com/milvus-io/milvus/internal/distributed/querynode/client"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type Cluster interface {
	GetMetrics(ctx context.Context, nodeID int64, req *milvuspb.GetMetricsRequest) (*milvuspb.GetMetricsResponse, error)
	GetFeatureUsage(ctx context.Context, nodeID int64, req *internalpb.GetFeatureUsageRequest) (*internalpb.GetFeatureUsageResponse, error)
	GetComponentStates(ctx context.Context, nodeID int64) (*milvuspb.ComponentStates, error)
	RunAnalyzer(ctx context.Context, nodeID int64, req *querypb.RunAnalyzerRequest) (*milvuspb.RunAnalyzerResponse, error)
	SyncFileResource(ctx context.Context, nodeID int64, req *internalpb.SyncFileResourceRequest) (*commonpb.Status, error)
	ComputePhraseMatchSlop(ctx context.Context, nodeID int64, req *querypb.ComputePhraseMatchSlopRequest) (*querypb.ComputePhraseMatchSlopResponse, error)
	Start()
	Stop()
}

// QueryCluster is used to send requests to QueryNodes and manage connections
type QueryCluster struct {
	nodeManager      *NodeManager
	queryNodeCreator QueryNodeCreator
	ctx              context.Context
	cancel           context.CancelFunc
	mu               sync.Mutex
	clients          map[int64]*nodeClient
	started          bool
	wg               sync.WaitGroup
	stopOnce         sync.Once
}

// Each NodeManager installation gets its own client. The last user of a
// retired entry closes it, so the cluster lock never covers creation or RPCs.
type nodeClient struct {
	node   *NodeInfo
	users  int
	once   sync.Once
	client types.QueryNodeClient
	err    error
}

type QueryNodeCreator func(ctx context.Context, addr string, nodeID int64) (types.QueryNodeClient, error)

func DefaultQueryNodeCreator(ctx context.Context, addr string, nodeID int64) (types.QueryNodeClient, error) {
	return grpcquerynodeclient.NewClient(ctx, addr, nodeID)
}

func NewCluster(nodeManager *NodeManager, queryNodeCreator QueryNodeCreator) *QueryCluster {
	ctx, cancel := context.WithCancel(context.Background()) // #nosec G118 -- QueryCluster.Stop cancels and joins the collector and active calls.
	return &QueryCluster{
		nodeManager:      nodeManager,
		queryNodeCreator: queryNodeCreator,
		ctx:              ctx,
		cancel:           cancel,
		clients:          make(map[int64]*nodeClient),
	}
}

func (c *QueryCluster) Start() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.started && c.ctx.Err() == nil {
		c.started = true
		c.wg.Go(c.updateLoop)
	}
}

func (c *QueryCluster) Stop() {
	c.stopOnce.Do(func() {
		// Fence delayed file-resource calls before joining requests and GC.
		c.mu.Lock()
		c.cancel()
		c.mu.Unlock()
		c.wg.Wait()
		for _, entry := range c.clients {
			entry.close()
		}
		clear(c.clients)
	})
}

func nodeSessionInterval() time.Duration {
	param := &paramtable.Get().QueryCoordCfg.CheckNodeSessionInterval
	if interval := param.GetAsDuration(time.Second); interval > 0 {
		return interval
	}
	// The configured default is expressed in seconds, just like the override.
	fallback, _ := time.ParseDuration(param.DefaultValue + "s")
	return fallback
}

func (c *QueryCluster) updateLoop() {
	interval := nodeSessionInterval()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			c.closeStale()
			if newInterval := nodeSessionInterval(); newInterval != interval {
				interval = newInterval
				ticker.Reset(interval)
			}
		}
	}
}

func (c *QueryCluster) GetFeatureUsage(ctx context.Context, nodeID int64, req *internalpb.GetFeatureUsageRequest) (*internalpb.GetFeatureUsageResponse, error) {
	var (
		resp *internalpb.GetFeatureUsageResponse
		err  error
	)
	err1 := c.send(ctx, nodeID, func(ctx context.Context, cli types.QueryNodeClient) {
		resp, err = cli.GetFeatureUsage(ctx, req)
	})
	if err1 != nil {
		return nil, err1
	}
	return resp, err
}

func (c *QueryCluster) GetMetrics(ctx context.Context, nodeID int64, req *milvuspb.GetMetricsRequest) (*milvuspb.GetMetricsResponse, error) {
	var (
		resp *milvuspb.GetMetricsResponse
		err  error
	)
	err1 := c.send(ctx, nodeID, func(ctx context.Context, cli types.QueryNodeClient) {
		resp, err = cli.GetMetrics(ctx, req)
	})
	if err1 != nil {
		return nil, err1
	}
	return resp, err
}

func (c *QueryCluster) GetComponentStates(ctx context.Context, nodeID int64) (*milvuspb.ComponentStates, error) {
	var (
		resp *milvuspb.ComponentStates
		err  error
	)
	err1 := c.send(ctx, nodeID, func(ctx context.Context, cli types.QueryNodeClient) {
		resp, err = cli.GetComponentStates(ctx, &milvuspb.GetComponentStatesRequest{})
	})
	if err1 != nil {
		return nil, err1
	}
	return resp, err
}

func (c *QueryCluster) RunAnalyzer(ctx context.Context, nodeID int64, req *querypb.RunAnalyzerRequest) (*milvuspb.RunAnalyzerResponse, error) {
	var (
		resp *milvuspb.RunAnalyzerResponse
		err  error
	)

	sendErr := c.send(ctx, nodeID, func(ctx context.Context, cli types.QueryNodeClient) {
		resp, err = cli.RunAnalyzer(ctx, req)
	})
	if sendErr != nil {
		return nil, sendErr
	}
	return resp, err
}

func (c *QueryCluster) SyncFileResource(ctx context.Context, nodeID int64, req *internalpb.SyncFileResourceRequest) (*commonpb.Status, error) {
	var (
		resp *commonpb.Status
		err  error
	)

	err1 := c.send(ctx, nodeID, func(ctx context.Context, cli types.QueryNodeClient) {
		resp, err = cli.SyncFileResource(ctx, req)
	})
	if err1 != nil {
		return nil, err1
	}
	return resp, err
}

func (c *QueryCluster) ComputePhraseMatchSlop(ctx context.Context, nodeID int64, req *querypb.ComputePhraseMatchSlopRequest) (*querypb.ComputePhraseMatchSlopResponse, error) {
	var (
		resp *querypb.ComputePhraseMatchSlopResponse
		err  error
	)

	sendErr := c.send(ctx, nodeID, func(ctx context.Context, cli types.QueryNodeClient) {
		resp, err = cli.ComputePhraseMatchSlop(ctx, req)
	})
	if sendErr != nil {
		return nil, sendErr
	}
	return resp, err
}

func (c *QueryCluster) send(ctx context.Context, nodeID int64, fn func(context.Context, types.QueryNodeClient)) error {
	c.mu.Lock()
	if c.ctx.Err() != nil {
		c.mu.Unlock()
		return merr.WrapErrServiceUnavailableMsg("query cluster closed")
	}
	node := c.nodeManager.Get(nodeID)
	if node == nil {
		c.mu.Unlock()
		return merr.WrapErrNodeNotFound(nodeID)
	}
	entry := c.clients[nodeID]
	var stale *nodeClient
	if entry == nil || entry.node != node {
		if entry != nil && entry.users == 0 {
			stale = entry
		}
		entry = &nodeClient{node: node}
		c.clients[nodeID] = entry
	}
	entry.users++
	c.wg.Add(1)
	c.mu.Unlock()
	defer c.wg.Done()
	defer c.release(entry)
	if stale != nil {
		stale.close()
	}

	entry.once.Do(func() {
		// Closing a retired connection can overlap Stop. A canceled cluster
		// must not start a fresh connection even for a previously admitted call.
		if c.ctx.Err() == nil {
			entry.client, entry.err = c.queryNodeCreator(c.ctx, node.Addr(), nodeID)
		}
	})
	if entry.err != nil {
		return entry.err
	}
	if c.ctx.Err() != nil || c.nodeManager.Get(nodeID) != node {
		return merr.WrapErrServiceUnavailableMsg("query node %d changed while acquiring client", nodeID)
	}
	ctx, cancel := contextutil.MergeContext(ctx, c.ctx)
	defer cancel()
	fn(ctx, entry.client)
	return nil
}

func (c *QueryCluster) release(entry *nodeClient) {
	id := entry.node.ID()
	c.mu.Lock()
	entry.users--
	retired := c.clients[id] != entry
	if !retired && (entry.err != nil || c.nodeManager.Get(id) != entry.node) {
		delete(c.clients, id)
		retired = true
	}
	closeClient := retired && entry.users == 0
	c.mu.Unlock()
	if closeClient {
		entry.close()
	}
}

func (c *QueryCluster) closeStale() {
	var stale []*nodeClient
	c.mu.Lock()
	for id, entry := range c.clients {
		if entry.users == 0 && c.nodeManager.Get(id) != entry.node {
			delete(c.clients, id)
			stale = append(stale, entry)
		}
	}
	c.mu.Unlock()
	for _, entry := range stale {
		entry.close()
	}
}

func (e *nodeClient) close() {
	if e.client != nil {
		if err := e.client.Close(); err != nil {
			mlog.Warn(context.TODO(), "error occurred during stopping client", mlog.Int64("nodeID", e.node.ID()), mlog.Err(err))
		}
	}
}
