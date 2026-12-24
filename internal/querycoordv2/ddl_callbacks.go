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

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v2/milvuspb"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/pkg/v2/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v2/util"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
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

// shouldApplyLocallyOnNonPrimary checks if the error from broadcaster indicates a non-primary cluster
// and the message type is configured to be skipped via streaming.replication.skipMessageTypes.
// If true, the caller should bypass the broadcaster and apply the operation locally.
func shouldApplyLocallyOnNonPrimary(err error, msgType message.MessageType) bool {
	if !errors.Is(err, broadcast.ErrNotPrimary) {
		return false
	}
	for _, t := range paramtable.Get().StreamingCfg.ReplicationSkipMessageTypes.GetAsStrings() {
		if t == msgType.String() {
			return true
		}
	}
	return false
}

const maxBroadcastLockRetries = 5

func normalizeDBName(dbName string) string {
	if dbName == "" {
		return util.DefaultDBName
	}
	return dbName
}

// startBroadcastWithCollectionIDLock starts a broadcast with collection id lock
// and verifies under the lock that the collection's (dbName, collectionName, collectionID)
// did not change across lock acquisition (for example, due to a concurrent RenameCollection).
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

		// Re-read metadata under the lock to confirm the lock key still matches
		// the collection's current (dbName, collectionName, collectionID).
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

		// Collection name or database changed while waiting for the lock; release
		// the stale lock and retry with fresh metadata.
		bapi.Close()
	}
	return nil, nil, merr.WrapErrServiceUnavailable("collection metadata changed while acquiring broadcast lock, please retry")
}
