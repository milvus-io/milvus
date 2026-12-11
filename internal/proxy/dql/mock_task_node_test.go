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

package dql

import (
	"context"

	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/proxy/channelmgr"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/shardclient"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/segcore"
)

type namespaceRequeryMockNode struct{}

func (n *namespaceRequeryMockNode) GetMetaCache() metacache.Cache        { return newTestCache() }
func (n *namespaceRequeryMockNode) MixCoord() types.MixCoordClient       { return nil }
func (n *namespaceRequeryMockNode) LBPolicy() shardclient.LBPolicy       { return nil }
func (n *namespaceRequeryMockNode) ShardMgr() shardclient.ShardClientMgr { return nil }
func (n *namespaceRequeryMockNode) ChMgr() channelmgr.ChannelsMgr        { return nil }
func (n *namespaceRequeryMockNode) TsoAllocator() taskmodel.TsoAllocator { return &mockTsoAllocator{} }

func (n *namespaceRequeryMockNode) CheckClusterPrivilege(_ context.Context, _ interface{}, _, _ string) error {
	return nil
}

func (n *namespaceRequeryMockNode) ExecuteQuery(ctx context.Context, qt taskmodel.Task, sp trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
	panic("ExecuteQuery must be patched by mockey")
}

func (n *namespaceRequeryMockNode) RetryRead(ctx context.Context, _, _ string, read func(context.Context) error) error {
	return read(ctx)
}

var (
	_ taskmodel.TaskNode    = (*namespaceRequeryMockNode)(nil)
	_ taskmodel.QueryRunner = (*namespaceRequeryMockNode)(nil)
)
