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

package taskmodel

import (
	"context"

	"github.com/milvus-io/milvus/internal/proxy/channelmgr"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/views/queryclient"
)

// TaskNode is the contract a concrete task needs from its host proxy node.
// It is implemented by the proxy composition root and consumed by the concrete
// task structs (dql/dml/ddl packages). It deliberately has no Query or Sched
// methods — those would reference DQL types or the scheduler package and create
// an import cycle with the model layer.
type TaskNode interface {
	GetMetaCache() metacache.Cache
	MixCoord() types.MixCoordClient
	ChMgr() channelmgr.ChannelsMgr
	TsoAllocator() TsoAllocator
	CheckClusterPrivilege(ctx context.Context, req interface{}, fullMethod string, objectPrivilege string) error
}

// QueryTaskNode supplies the read client to tasks that query loaded data.
type QueryTaskNode interface {
	TaskNode
	ViewQueryClient() queryclient.ViewQueryClient
}
