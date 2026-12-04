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

package coordinator

import (
	"context"
	"maps"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	dcsession "github.com/milvus-io/milvus/internal/datacoord/session"
	qcsession "github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/rootcoord"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type NodeType int

const (
	QueryNode NodeType = 0 + iota
	DataNode
	Proxy
)

type NodeInfo struct {
	NodeID   int64
	NodeType NodeType
	Version  uint64
}

type FileResourceMeta interface {
	GetResources() ([]*internalpb.FileResourceInfo, uint64)
}

type fileResourceSyncResult struct {
	targetVersion uint64
	targetNodes   map[int64]struct{}
}

type fileResourceCoordStates struct {
	root, query, data func() commonpb.StateCode
}

type FileResourceObserver struct {
	ctx    context.Context
	meta   rootcoord.IMetaTable
	states fileResourceCoordStates

	distribution *typeutil.ConcurrentMap[int64, *NodeInfo]

	// node manager
	qnManager    *qcsession.NodeManager
	dnManager    dcsession.NodeManager
	cluster      qcsession.Cluster
	proxyManager proxyutil.ProxyClientManagerInterface

	// mode
	qnMode    fileresource.Mode // tips: streaming node used as query node now
	dnMode    fileresource.Mode
	proxyMode fileresource.Mode

	notifyCh  chan struct{}
	closeCh   chan struct{}
	wg        sync.WaitGroup
	sf        conc.Singleflight[fileResourceSyncResult]
	startonce sync.Once
	closeOnce sync.Once
}

func NewFileResourceObserver(ctx context.Context, rootState, queryState, dataState func() commonpb.StateCode) *FileResourceObserver {
	return &FileResourceObserver{
		ctx:          ctx,
		states:       fileResourceCoordStates{root: rootState, query: queryState, data: dataState},
		distribution: typeutil.NewConcurrentMap[int64, *NodeInfo](),

		notifyCh:  make(chan struct{}, 1),
		closeCh:   make(chan struct{}),
		sf:        conc.Singleflight[fileResourceSyncResult]{},
		dnMode:    fileresource.ParseMode(paramtable.Get().CommonCfg.DNFileResourceMode.GetValue()),
		qnMode:    fileresource.ParseMode(paramtable.Get().CommonCfg.QNFileResourceMode.GetValue()),
		proxyMode: fileresource.ParseMode(paramtable.Get().CommonCfg.ProxyFileResourceMode.GetValue()),
	}
}

// sleep and notify to sync
func (m *FileResourceObserver) RetryNotify() {
	go func() {
		m.sf.Do("retry", func() (fileResourceSyncResult, error) {
			time.Sleep(3 * time.Second)
			m.Notify()
			return fileResourceSyncResult{}, nil
		})
	}()
}

func (m *FileResourceObserver) syncLoop() {
	defer m.wg.Done()
	for {
		select {
		case <-m.notifyCh:
			err := m.Sync()
			if err != nil {
				// retry if error exist
				m.RetryNotify()
			}
		case <-m.closeCh:
			mlog.Info(m.ctx, "file resource observer close")
			return
		case <-m.ctx.Done():
			mlog.Info(m.ctx, "file resource observer context done")
			return
		}
	}
}

func (m *FileResourceObserver) Start() {
	if m.qnMode == fileresource.SyncMode || m.dnMode == fileresource.SyncMode || m.proxyMode == fileresource.SyncMode {
		m.startonce.Do(func() {
			m.wg.Add(1)
			go m.syncLoop()
			if !m.IsEmpty() {
				m.Notify()
			}
		})
	}
}

func (m *FileResourceObserver) Stop() {
	m.closeOnce.Do(func() {
		close(m.closeCh)
		m.wg.Wait()
	})
}

func (m *FileResourceObserver) Notify() {
	select {
	case m.notifyCh <- struct{}{}:
	default:
	}
}

func (m *FileResourceObserver) IsEmpty() bool {
	if m.states.root() != commonpb.StateCode_Healthy || m.meta == nil {
		return true
	}
	return !m.meta.HasFileResource(m.ctx)
}

// if node sync at least once, it will be a valid node.
func (m *FileResourceObserver) CheckNodeSynced(nodeID int64) bool {
	// return false if meta is not ready
	if m.states.root() != commonpb.StateCode_Healthy || m.meta == nil {
		return false
	}

	resources, version := m.meta.ListFileResource(m.ctx)
	// skip check if no any resource
	if version == 0 || len(resources) == 0 {
		return true
	}
	_, ok := m.distribution.Get(nodeID)
	return ok
}

// check if all valid nodes sync the resource to current version
func (m *FileResourceObserver) CheckAllQnReady() error {
	if err := merr.CheckHealthy(m.states.root()); err != nil {
		return merr.Wrap(err, typeutil.RootCoordRole)
	}
	// return error if meta is not ready
	if m.meta == nil {
		return merr.WrapErrServiceUnavailable("rootcoord meta is not ready")
	}

	resources, version := m.meta.ListFileResource(m.ctx)
	// skip check if no any resource
	if version == 0 || len(resources) == 0 {
		return nil
	}

	var err error
	m.distribution.Range(func(_ int64, node *NodeInfo) bool {
		if node.NodeType == QueryNode && node.Version < version {
			err = merr.WrapErrServiceUnavailableMsg("file resource not synced, node-%d", node.NodeID)
			return false
		}
		return true
	})
	return err
}

func (m *FileResourceObserver) Sync() error {
	if err := merr.CheckHealthy(m.states.root()); err != nil {
		return merr.Wrap(err, typeutil.RootCoordRole)
	}
	_, targetVersion := m.meta.ListFileResource(m.ctx)
	if targetVersion == 0 {
		return nil
	}
	if m.qnMode == fileresource.SyncMode {
		if err := merr.CheckHealthy(m.states.query()); err != nil {
			return merr.Wrap(err, typeutil.QueryCoordRole)
		}
	}
	if m.dnMode == fileresource.SyncMode {
		if err := merr.CheckHealthy(m.states.data()); err != nil {
			return merr.Wrap(err, typeutil.DataCoordRole)
		}
	}
	targetNodes := m.syncNodeIDs()
	started := false
	result, err, _ := m.sf.Do("sync", func() (fileResourceSyncResult, error) {
		started = true
		return m.syncOnce()
	})
	if !started && (result.targetVersion < targetVersion || !maps.Equal(result.targetNodes, targetNodes)) {
		// A prior flight may predate this mutation or a node registration.
		_, err, _ = m.sf.Do("sync", m.syncOnce)
	}
	return err
}

func (m *FileResourceObserver) syncNodeIDs() map[int64]struct{} {
	nodes := make(map[int64]struct{})
	if m.qnMode == fileresource.SyncMode {
		for _, node := range m.qnManager.GetAll() {
			nodes[node.ID()] = struct{}{}
		}
	}
	if m.dnMode == fileresource.SyncMode {
		for _, nodeID := range m.dnManager.GetClientIDs() {
			nodes[nodeID] = struct{}{}
		}
	}
	if m.proxyMode == fileresource.SyncMode && m.proxyManager != nil {
		m.proxyManager.GetProxyClients().Range(func(nodeID int64, _ types.ProxyClient) bool {
			nodes[nodeID] = struct{}{}
			return true
		})
	}
	return nodes
}

// syncOnce is serialized by the "sync" singleflight key.
func (m *FileResourceObserver) syncOnce() (fileResourceSyncResult, error) {
	var syncErr error
	activeNodes := make(map[int64]struct{})
	resources, targetVersion := m.meta.ListFileResource(m.ctx)
	// Version 0 means no file resource has ever been added successfully.
	if targetVersion == 0 {
		return fileResourceSyncResult{}, nil
	}

	// sync file resource to query node if file resource mode was Sync
	if m.qnMode == fileresource.SyncMode {
		qnnodes := m.qnManager.GetAll()
		for _, node := range qnnodes {
			activeNodes[node.ID()] = struct{}{}
			if info, ok := m.distribution.Get(node.ID()); !ok || info.Version < targetVersion {
				status, err := m.cluster.SyncFileResource(m.ctx, node.ID(), &internalpb.SyncFileResourceRequest{
					Resources: resources,
					Version:   targetVersion,
				})
				if err != nil {
					mlog.Warn(m.ctx, "sync file resource failed", mlog.FieldNodeID(node.ID()), mlog.Err(err))
					syncErr = err
					continue
				}

				if err = merr.Error(status); err != nil {
					mlog.Warn(m.ctx, "sync file resource failed", mlog.FieldNodeID(node.ID()), mlog.Err(err))
					syncErr = err
					continue
				}

				m.distribution.Insert(node.ID(), &NodeInfo{
					NodeID:   node.ID(),
					NodeType: QueryNode,
					Version:  targetVersion,
				})
				mlog.Info(m.ctx, "finish sync file resource to query node", mlog.Int64("node", node.ID()), mlog.Uint64("version", targetVersion))
			}
		}
	}

	// sync file resource to data node if file resource mode was Sync
	if m.dnMode == fileresource.SyncMode {
		dnnodes := m.dnManager.GetClientIDs()

		for _, nodeID := range dnnodes {
			activeNodes[nodeID] = struct{}{}
			if info, ok := m.distribution.Get(nodeID); !ok || info.Version < targetVersion {
				c, err := m.dnManager.GetClient(nodeID)
				if err != nil {
					mlog.Warn(m.ctx, "sync file resource failed, fetch client failed", mlog.Err(err))
					syncErr = err
					continue
				}
				status, err := c.SyncFileResource(m.ctx, &internalpb.SyncFileResourceRequest{
					Resources: resources,
					Version:   targetVersion,
				})
				if err != nil {
					syncErr = err
					mlog.Warn(m.ctx, "sync file resource failed", mlog.FieldNodeID(nodeID), mlog.Err(err))
					continue
				}

				if err = merr.Error(status); err != nil {
					mlog.Warn(m.ctx, "sync file resource failed", mlog.FieldNodeID(nodeID), mlog.Err(err))
					syncErr = err
					continue
				}

				m.distribution.Insert(nodeID, &NodeInfo{
					NodeID:   nodeID,
					NodeType: DataNode,
					Version:  targetVersion,
				})
				mlog.Info(m.ctx, "finish sync file resource to data node", mlog.FieldNodeID(nodeID), mlog.Uint64("version", targetVersion))
			}
		}
	}

	syncNodes := activeNodes
	// sync file resource to proxy if file resource mode was Sync
	if m.proxyMode == fileresource.SyncMode && m.proxyManager != nil {
		// Attempted targets can differ from the live proxy set used for cleanup.
		syncNodes = maps.Clone(activeNodes)
		proxyClients := m.proxyManager.GetProxyClients()
		proxyClients.Range(func(nodeID int64, client types.ProxyClient) bool {
			syncNodes[nodeID] = struct{}{}
			if info, ok := m.distribution.Get(nodeID); !ok || info.Version < targetVersion {
				status, err := client.SyncFileResource(m.ctx, &internalpb.SyncFileResourceRequest{
					Resources: resources,
					Version:   targetVersion,
				})
				if errors.Is(err, merr.ErrServiceUnimplemented) {
					err = nil
				} else if err == nil {
					err = merr.Error(status)
				}
				if err != nil {
					mlog.Warn(m.ctx, "sync file resource failed", mlog.FieldNodeID(nodeID), mlog.String("nodeType", "proxy"), mlog.Err(err))
					syncErr = err
					return true
				}
				m.distribution.Insert(nodeID, &NodeInfo{
					NodeID:   nodeID,
					NodeType: Proxy,
					Version:  targetVersion,
				})
				mlog.Info(m.ctx, "finish sync file resource to proxy", mlog.FieldNodeID(nodeID), mlog.Uint64("version", targetVersion))
			}
			return true
		})
		proxyClients.Range(func(nodeID int64, _ types.ProxyClient) bool {
			activeNodes[nodeID] = struct{}{}
			return true
		})
	}

	// delete node from distribution if node is not in manager
	m.distribution.Range(func(nodeID int64, _ *NodeInfo) bool {
		if _, ok := activeNodes[nodeID]; !ok {
			m.distribution.Remove(nodeID)
		}
		return true
	})

	return fileResourceSyncResult{targetVersion: targetVersion, targetNodes: syncNodes}, syncErr
}

func (m *FileResourceObserver) InitMeta(meta rootcoord.IMetaTable) {
	m.meta = meta
}

func (m *FileResourceObserver) InitQueryCoord(manager *qcsession.NodeManager, cluster qcsession.Cluster) {
	m.qnManager = manager
	m.cluster = cluster
}

func (m *FileResourceObserver) InitDataCoord(manager dcsession.NodeManager) {
	m.dnManager = manager
}

func (m *FileResourceObserver) InitProxy(manager proxyutil.ProxyClientManagerInterface) {
	m.proxyManager = manager
}
