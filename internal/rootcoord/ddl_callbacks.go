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

package rootcoord

import (
	"context"
	"fmt"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/ce"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const maxCollectionLockRetries = 5

// resolveBroadcastDBName derives the authoritative database name for broadcast
// locking and DDL message headers using the same DBID lookup as
// MetaTable.collectionDBNameLocked (which populates QueryCoord's
// CollectionInfo.DatabaseName). This prevents RootCoord and QueryCoord from
// locking divergent DB keys when coll.DBName carries a stale nonempty value.
func (c *Core) resolveBroadcastDBName(ctx context.Context, reqDBName string, coll *model.Collection) string {
	if coll != nil {
		if c != nil && c.meta != nil {
			if db, err := c.meta.GetDatabaseByID(ctx, normalizeCollectionDBID(coll.DBID), 0); err == nil && db != nil && db.Name != "" {
				return db.Name
			}
		}
		if coll.DBName != "" {
			return coll.DBName
		}
	}
	if reqDBName == "" {
		return util.DefaultDBName
	}
	return reqDBName
}

// Missing collections can still need idempotent cleanup on replay.
func (c *DDLCallback) checkRestoreDDL(ctx context.Context, collectionID int64, msgType message.MessageType) (bool, error) {
	return c.checkRestoreDDLState(ctx, collectionID, msgType, false)
}

// Namespace changes must still reach a failed target to avoid retaining
// stale names, aliases and grants. The bool reports a failed restore.
func (c *DDLCallback) checkRestoreDDLState(ctx context.Context, collectionID int64, msgType message.MessageType, namespace bool) (bool, error) {
	coll, err := c.meta.GetCollectionByID(ctx, "", collectionID, typeutil.MaxTimestamp, true)
	if errors.Is(err, merr.ErrCollectionNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if namespace && coll.State == etcdpb.CollectionState_CollectionRestoreFailed {
		return true, nil
	}
	return metacache.CheckRestoreDDL(ctx, collectionID, coll.State, msgType)
}

// RegisterDDLCallbacks registers the ddl callbacks.
func RegisterDDLCallbacks(core *Core) {
	ddlCallback := &DDLCallback{
		Core: core,
	}

	ddlCallback.registerCollectionCallbacks()
	ddlCallback.registerPartitionCallbacks()
	ddlCallback.registerRBACCallbacks()
	ddlCallback.registerDatabaseCallbacks()
	ddlCallback.registerAliasCallbacks()
	registry.RegisterAddFileResourceV2AckCallback(ddlCallback.addFileResourceV2AckCallback)
	registry.RegisterRemoveFileResourceV2AckCallback(ddlCallback.removeFileResourceV2AckCallback)
}

// registerRBACCallbacks registers the rbac callbacks.
func (c *DDLCallback) registerRBACCallbacks() {
	registry.RegisterAlterUserV2AckCallback(c.alterUserV2AckCallback)
	registry.RegisterDropUserV2AckCallback(c.dropUserV2AckCallback)
	registry.RegisterAlterRoleV2AckCallback(c.alterRoleV2AckCallback)
	registry.RegisterDropRoleV2AckCallback(c.dropRoleV2AckCallback)
	registry.RegisterAlterUserRoleV2AckCallback(c.alterUserRoleV2AckCallback)
	registry.RegisterDropUserRoleV2AckCallback(c.dropUserRoleV2AckCallback)
	registry.RegisterAlterPrivilegeV2AckCallback(c.alterPrivilegeV2AckCallback)
	registry.RegisterDropPrivilegeV2AckCallback(c.dropPrivilegeV2AckCallback)
	registry.RegisterAlterPrivilegeGroupV2AckCallback(c.alterPrivilegeGroupV2AckCallback)
	registry.RegisterDropPrivilegeGroupV2AckCallback(c.dropPrivilegeGroupV2AckCallback)
	registry.RegisterRestoreRBACV2AckCallback(c.restoreRBACV2AckCallback)
}

// registerDatabaseCallbacks registers the database callbacks.
func (c *DDLCallback) registerDatabaseCallbacks() {
	registry.RegisterCreateDatabaseV2AckCallback(c.createDatabaseV1AckCallback)
	registry.RegisterAlterDatabaseV2AckCallback(c.alterDatabaseV1AckCallback)
	registry.RegisterDropDatabaseV2AckCallback(c.dropDatabaseV1AckCallback)
}

// registerAliasCallbacks registers the alias callbacks.
func (c *DDLCallback) registerAliasCallbacks() {
	registry.RegisterAlterAliasV2AckCallback(c.alterAliasV2AckCallback)
	registry.RegisterDropAliasV2AckCallback(c.dropAliasV2AckCallback)
}

// registerCollectionCallbacks registers the collection callbacks.
func (c *DDLCallback) registerCollectionCallbacks() {
	registry.RegisterCreateCollectionV1AckCallback(c.createCollectionV1AckCallback)
	registry.RegisterAlterCollectionV2AckCallback(c.alterCollectionV2AckCallback)
	registry.RegisterDropCollectionV1AckCallback(c.dropCollectionV1AckCallback)

	registry.RegisterTruncateCollectionV2AckCallback(c.truncateCollectionV2AckCallback)
}

// registerPartitionCallbacks registers the partition callbacks.
func (c *DDLCallback) registerPartitionCallbacks() {
	registry.RegisterCreatePartitionV1AckCallback(c.createPartitionV1AckCallback)
	registry.RegisterDropPartitionV1AckCallback(c.dropPartitionV1AckCallback)
}

// DDLCallback is the callback of ddl.
type DDLCallback struct {
	*Core
}

// CacheExpirationsGetter is the getter of cache expirations.
type CacheExpirationsGetter interface {
	GetCacheExpirations() *message.CacheExpirations
}

// ExpireCaches handles the cache
func (c *DDLCallback) ExpireCaches(ctx context.Context, expirations any) error {
	return c.expireCaches(ctx, expirations, 0)
}

func (c *DDLCallback) expireCaches(ctx context.Context, expirations any, ts typeutil.Timestamp) error {
	var cacheExpirations *message.CacheExpirations
	if g, ok := expirations.(CacheExpirationsGetter); ok {
		cacheExpirations = g.GetCacheExpirations()
	} else if g, ok := expirations.(*message.CacheExpirations); ok {
		cacheExpirations = g
	} else if g, ok := expirations.(*ce.CacheExpirationsBuilder); ok {
		cacheExpirations = g.Build()
	} else {
		panic(fmt.Sprintf("invalid getter type: %T", expirations))
	}
	for _, cacheExpiration := range cacheExpirations.CacheExpirations {
		if err := c.expireCache(ctx, cacheExpiration, ts); err != nil {
			return err
		}
	}
	return nil
}

func (c *DDLCallback) expireCache(ctx context.Context, cacheExpiration *message.CacheExpiration, ts typeutil.Timestamp) error {
	if ts == 0 {
		var err error
		ts, err = c.tsoAllocator.GenerateTSO(1)
		if err != nil {
			return merr.Wrap(err, "failed to generate timestamp")
		}
	}
	switch cacheExpiration.Cache.(type) {
	case *messagespb.CacheExpiration_LegacyProxyCollectionMetaCache:
		legacyProxyCollectionMetaCache := cacheExpiration.GetLegacyProxyCollectionMetaCache()
		return c.ExpireMetaCache(
			ctx,
			legacyProxyCollectionMetaCache.DbName,
			[]string{legacyProxyCollectionMetaCache.CollectionName},
			legacyProxyCollectionMetaCache.CollectionId,
			legacyProxyCollectionMetaCache.PartitionName,
			ts,
			proxyutil.SetMsgType(legacyProxyCollectionMetaCache.MsgType))
	}
	return nil
}

// startBroadcastWithRBACLock starts a broadcast for rbac.
func startBroadcastWithRBACLock(ctx context.Context) (broadcaster.BroadcastAPI, error) {
	api, err := broadcast.StartBroadcastWithResourceKeys(ctx, message.NewExclusivePrivilegeResourceKey())
	if err != nil {
		return nil, merr.Wrap(err, "failed to start broadcast with rbac lock")
	}
	return api, nil
}

// startBroadcastWithDatabaseLock starts a broadcast with database lock.
func startBroadcastWithDatabaseLock(ctx context.Context, dbName string) (broadcaster.BroadcastAPI, error) {
	broadcaster, err := broadcast.StartBroadcastWithResourceKeys(ctx, message.NewExclusiveDBNameResourceKey(dbName))
	if err != nil {
		return nil, merr.Wrap(err, "failed to start broadcast with database lock")
	}
	return broadcaster, nil
}

// startBroadcastWithCollectionLock starts a broadcast with collection lock.
// CreateCollection and DropCollection can only be called with collection name itself, not alias.
// So it's safe to use collection name directly for those API.
func (*Core) startBroadcastWithCollectionLock(ctx context.Context, dbName string, collectionName string) (broadcaster.BroadcastAPI, error) {
	broadcaster, err := broadcast.StartBroadcastWithResourceKeys(ctx,
		message.NewSharedDBNameResourceKey(dbName),
		message.NewExclusiveCollectionNameResourceKey(dbName, collectionName),
	)
	if err != nil {
		return nil, merr.Wrap(err, "failed to start broadcast with collection lock")
	}
	return broadcaster, nil
}

func waitUntilSchemaDropReady(ctx context.Context) error {
	balancer, err := balance.GetWithContext(ctx)
	if err != nil {
		return err
	}
	if err := balancer.WaitUntilSchemaDropReady(ctx); err != nil {
		return errors.Wrap(err, "failed to wait until schema drop ready")
	}
	return nil
}

// startBroadcastWithAliasOrCollectionLock starts a broadcast with alias or collection lock.
// Some API like AlterCollection can be called with alias or collection name,
// so we need to get the real collection name to add resource key lock.
// Because a concurrent AlterAlias or RenameCollection may change the resolved
// target between metadata lookup and lock acquisition, we re-read under the lock:
//   - If the target collection ID changed (e.g. AlterAlias retargeted the alias or
//     the collection was dropped and recreated), release the stale lock and abort
//     with a non-retriable error so grpcclient.ReCall never replays the name-based
//     RPC against the new target.
//   - If the same collection ID was renamed, release the stale lock and retry
//     acquiring the lock on the updated (db, name) up to maxCollectionLockRetries;
//     exhaustion also returns a non-retriable error for the same reason.
func (c *Core) startBroadcastWithAliasOrCollectionLock(ctx context.Context, dbName string, collectionNameOrAlias string) (broadcaster.BroadcastAPI, error) {
	var expectedCollID int64
	for attempt := 0; attempt < maxCollectionLockRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		coll, err := c.meta.GetCollectionByName(ctx, dbName, collectionNameOrAlias, typeutil.MaxTimestamp, true)
		if err != nil {
			return nil, merr.Wrap(err, "failed to get collection by name")
		}
		if attempt == 0 {
			expectedCollID = coll.CollectionID
		} else if coll.CollectionID != expectedCollID {
			return nil, merr.WrapErrCollectionDDLConflictMsg("collection or alias %s target changed while acquiring broadcast lock", collectionNameOrAlias)
		}

		lockedDB := c.resolveBroadcastDBName(ctx, dbName, coll)
		lockedName := coll.Name

		bapi, err := c.startBroadcastWithCollectionLock(ctx, lockedDB, lockedName)
		if err != nil {
			return nil, err
		}

		// Re-verify resolved target under the acquired lock. Holding
		// SharedDBName(lockedDB) + ExclusiveCollectionName(lockedDB, lockedName)
		// blocks further AlterAlias and RenameCollection (both need ExclusiveDBName)
		// once the resolved identity matches the locked key.
		recheck, err := c.meta.GetCollectionByName(ctx, dbName, collectionNameOrAlias, typeutil.MaxTimestamp, true)
		if err != nil {
			bapi.Close()
			return nil, merr.Wrap(err, "failed to get collection by name")
		}
		if recheck.CollectionID != expectedCollID {
			bapi.Close()
			return nil, merr.WrapErrCollectionDDLConflictMsg("collection or alias %s target changed while acquiring broadcast lock", collectionNameOrAlias)
		}
		if c.resolveBroadcastDBName(ctx, dbName, recheck) == lockedDB && recheck.Name == lockedName {
			return bapi, nil
		}
		bapi.Close()
	}
	return nil, merr.WrapErrCollectionDDLConflictMsg("collection or alias %s changed concurrently while acquiring broadcast lock after %d retries", collectionNameOrAlias, maxCollectionLockRetries)
}
