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
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const maxCollectionLockRetries = 5

func normalizeBroadcastDBName(dbName string) string {
	if dbName == "" {
		return util.DefaultDBName
	}
	return dbName
}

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

// startBroadcastWithCollectionIDLock starts a broadcast with collection id lock
// and returns the verified read-only CollectionInfo read under the lock.
// Because a concurrent RenameCollection may change the collection's database or
// name between metadata lookup and lock acquisition, we re-read the collection
// after acquiring the lock and retry on the updated key if its identity drifted.
func (c *Server) startBroadcastWithCollectionIDLock(ctx context.Context, collectionID int64) (broadcaster.BroadcastAPI, *metacache.CollectionInfo, error) {
	for attempt := 0; attempt < maxCollectionLockRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		coll, err := c.meta.GetCollectionInfo(collectionID)
		if err != nil {
			return nil, nil, err
		}
		lockedDB := normalizeBroadcastDBName(coll.DatabaseName)
		lockedName := coll.Schema.GetName()
		lockedID := coll.ID

		bapi, err := broadcast.StartBroadcastWithResourceKeys(ctx,
			message.NewSharedDBNameResourceKey(lockedDB),
			message.NewExclusiveCollectionNameResourceKey(lockedDB, lockedName),
		)
		if err != nil {
			return nil, nil, merr.Wrap(err, "failed to start broadcast with collection lock")
		}

		// Re-verify collection identity under the acquired lock. Holding
		// SharedDBName(lockedDB) + ExclusiveCollectionName(lockedDB, lockedName)
		// blocks further RenameCollection (which needs ExclusiveDBName) once matched.
		recheck, err := c.meta.GetCollectionInfo(collectionID)
		if err != nil {
			bapi.Close()
			return nil, nil, err
		}
		if normalizeBroadcastDBName(recheck.DatabaseName) == lockedDB &&
			recheck.Schema.GetName() == lockedName &&
			recheck.ID == lockedID {
			return bapi, recheck, nil
		}
		bapi.Close()
	}
	return nil, nil, merr.WrapErrServiceUnavailableMsg("collection %d metadata changed concurrently while acquiring broadcast lock, please retry", collectionID)
}
