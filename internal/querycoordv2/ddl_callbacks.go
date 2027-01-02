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

	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// RegisterDDLCallbacks registers the ddl callbacks.
func RegisterDDLCallbacks(s *Server) {
	ddlCallback := &DDLCallbacks{
		Server: s,
	}
	ddlCallback.registerLoadConfigCallbacks()
	ddlCallback.registerResourceGroupCallbacks()
}

type DDLCallbacks struct {
	*Server
}

// registerLoadConfigCallbacks registers the load config callbacks.
func (c *DDLCallbacks) registerLoadConfigCallbacks() {
	registry.RegisterAlterLoadConfigV2AckCallback(c.alterLoadConfigV2AckCallback)
	registry.RegisterDropLoadConfigV2AckCallback(c.dropLoadConfigV2AckCallback)
}

func (c *DDLCallbacks) registerResourceGroupCallbacks() {
	registry.RegisterAlterResourceGroupV2AckCallback(c.alterResourceGroupV2AckCallback)
	registry.RegisterDropResourceGroupV2AckCallback(c.dropResourceGroupV2AckCallback)
}

// startBroadcastWithCollectionIDLock starts a broadcast with collection id lock.
func (c *Server) startBroadcastWithCollectionIDLock(ctx context.Context, collectionID int64) (broadcaster.BroadcastAPI, error) {
	bc, _, err := c.startBroadcastWithCollectionIDLockAndGetCollection(ctx, collectionID)
	return bc, err
}

// startBroadcastWithCollectionIDLockAndGetCollection starts a broadcast with
// the collection lock for collectionID and returns the collection metadata
// resolved under that lock. If a concurrent RenameCollection changes the
// collection's database or name before the lock is acquired, it releases the
// stale lock and retries until the locked resource keys match.
func (c *Server) startBroadcastWithCollectionIDLockAndGetCollection(
	ctx context.Context,
	collectionID int64,
) (broadcaster.BroadcastAPI, *metacache.CollectionInfo, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		preColl, err := c.meta.GetCollectionInfo(collectionID)
		if err != nil {
			return nil, nil, err
		}
		bc, err := broadcast.StartBroadcastWithResourceKeys(ctx,
			message.NewSharedDBNameResourceKey(preColl.DatabaseName),
			message.NewExclusiveCollectionNameResourceKey(preColl.DatabaseName, preColl.Schema.GetName()),
		)
		if err != nil {
			return nil, nil, merr.Wrap(err, "failed to start broadcast with collection lock")
		}
		coll, err := c.meta.GetCollectionInfo(collectionID)
		if err != nil {
			bc.Close()
			return nil, nil, err
		}
		if coll.DatabaseName == preColl.DatabaseName && coll.Schema.GetName() == preColl.Schema.GetName() {
			return bc, coll, nil
		}
		bc.Close()
	}
}
