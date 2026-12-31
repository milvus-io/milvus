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

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util"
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

const maxBroadcastLockRetries = 5

func normalizeDBName(dbName string) string {
	if dbName == "" {
		return util.DefaultDBName
	}
	return dbName
}

// startBroadcastWithCollectionIDLock starts a broadcast with collection id lock
// and verifies under the lock that the collection's (db, name, id) did not change
// concurrently (for example due to RenameCollection).
func (c *Server) startBroadcastWithCollectionIDLock(ctx context.Context, collectionID int64) (broadcaster.BroadcastAPI, *milvuspb.DescribeCollectionResponse, error) {
	for attempt := 0; attempt < maxBroadcastLockRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		collBefore, err := c.broker.DescribeCollection(ctx, collectionID)
		if err != nil {
			return nil, nil, err
		}
		lockedDB := normalizeDBName(collBefore.GetDbName())
		lockedName := collBefore.GetCollectionName()
		lockedID := collBefore.GetCollectionID()

		bapi, err := broadcast.StartBroadcastWithResourceKeys(ctx,
			message.NewSharedDBNameResourceKey(lockedDB),
			message.NewExclusiveCollectionNameResourceKey(lockedDB, lockedName),
		)
		if err != nil {
			return nil, nil, merr.Wrap(err, "failed to start broadcast with collection lock")
		}

		// Re-read under the lock to detect a concurrent DropCollection or RenameCollection.
		collAfter, err := c.broker.DescribeCollection(ctx, collectionID)
		if err != nil {
			bapi.Close()
			return nil, nil, err
		}
		if normalizeDBName(collAfter.GetDbName()) == lockedDB &&
			collAfter.GetCollectionName() == lockedName &&
			collAfter.GetCollectionID() == lockedID {
			return bapi, collAfter, nil
		}

		// Collection name or database changed while waiting for the lock; release stale lock and retry.
		bapi.Close()
	}
	return nil, nil, merr.WrapErrServiceUnavailable("collection name changed concurrently while acquiring broadcast lock, please retry")
}
