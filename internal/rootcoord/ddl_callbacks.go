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

	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/ce"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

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
	registry.RegisterTruncateCollectionV2AckOnceCallback(c.truncateCollectionV2AckOnceCallback)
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

const maxBroadcastLockRetries = 5

func normalizeCollectionDBName(collDBName, reqDBName string) string {
	if collDBName != "" {
		return collDBName
	}
	if reqDBName != "" {
		return reqDBName
	}
	return util.DefaultDBName
}

// startBroadcastWithAliasOrCollectionLock starts a broadcast with alias or collection lock.
// Some API like AlterCollection can be called with alias or collection name,
// so we need to get the real collection name to add resource key lock.
func (c *Core) startBroadcastWithAliasOrCollectionLock(ctx context.Context, dbName string, collectionNameOrAlias string) (broadcaster.BroadcastAPI, error) {
	bapi, _, err := c.startBroadcastWithAliasOrCollectionLockVerified(ctx, dbName, collectionNameOrAlias, true)
	return bapi, err
}

// startBroadcastWithAliasOrCollectionLockVerified resolves collectionNameOrAlias,
// acquires the collection broadcast lock on the resolved (db, realCollectionName),
// and re-reads collection metadata under the lock to verify the target has not changed.
//
// If AlterAlias retargets the alias (or a collection is dropped and recreated) to a
// different CollectionID, it releases the lock and returns a non-retriable error so
// gRPC client ReCall loops do not transparently replay the name/alias-based request
// against the new target. If RenameCollection moves/renames the same CollectionID,
// it releases the stale lock and retries up to maxBroadcastLockRetries times, returning
// a non-retriable error on exhaustion for the same reason.
func (c *Core) startBroadcastWithAliasOrCollectionLockVerified(
	ctx context.Context,
	dbName string,
	collectionNameOrAlias string,
	allowUnavailable bool,
) (broadcaster.BroadcastAPI, *model.Collection, error) {
	var expectedCollID int64
	for attempt := 0; attempt < maxBroadcastLockRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		collBefore, err := c.meta.GetCollectionByName(ctx, dbName, collectionNameOrAlias, typeutil.MaxTimestamp, allowUnavailable)
		if err != nil {
			return nil, nil, merr.Wrap(err, "failed to get collection by name")
		}
		if attempt == 0 {
			expectedCollID = collBefore.CollectionID
		} else if collBefore.CollectionID != expectedCollID {
			return nil, nil, merr.WrapErrServiceInternalMsg("collection or alias target changed while acquiring broadcast lock")
		}

		lockedDB := normalizeCollectionDBName(collBefore.DBName, dbName)
		lockedName := collBefore.Name

		bapi, err := c.startBroadcastWithCollectionLock(ctx, lockedDB, lockedName)
		if err != nil {
			return nil, nil, err
		}

		collAfter, err := c.meta.GetCollectionByName(ctx, dbName, collectionNameOrAlias, typeutil.MaxTimestamp, allowUnavailable)
		if err != nil {
			bapi.Close()
			return nil, nil, err
		}
		if collAfter.CollectionID != expectedCollID {
			bapi.Close()
			return nil, nil, merr.WrapErrServiceInternalMsg("collection or alias target changed while acquiring broadcast lock")
		}
		if normalizeCollectionDBName(collAfter.DBName, dbName) == lockedDB && collAfter.Name == lockedName {
			return bapi, collAfter, nil
		}

		// Same CollectionID was renamed or moved database while waiting for the lock; release stale lock and retry.
		bapi.Close()
	}
	return nil, nil, merr.WrapErrServiceInternalMsg("collection name changed concurrently while acquiring broadcast lock")
}
