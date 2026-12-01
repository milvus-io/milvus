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

package broadcast

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

var (
	singleton       = syncutil.NewFuture[broadcaster.Broadcaster]()
	ErrNotPrimary   = broadcaster.ErrNotPrimary
	ErrNotSecondary = broadcaster.ErrNotSecondary
)

// Register registers the broadcaster.
func Register(broadcaster broadcaster.Broadcaster) {
	singleton.Set(broadcaster)
}

// GetWithContext gets the broadcaster with context.
func GetWithContext(ctx context.Context) (broadcaster.Broadcaster, error) {
	return singleton.GetWithContext(ctx)
}

// TryLockResourceKeys shares the recovered broadcaster's locks with local
// work. It leaves both WAL and broadcast state unchanged.
func TryLockResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (func(), error) {
	if !singleton.Ready() {
		return nil, merr.WrapErrServiceNotReadyMsg("broadcaster recovery is not ready")
	}
	return singleton.Get().TryLockResourceKeys(ctx, resourceKeys...)
}

// StartBroadcastWithResourceKeys starts a broadcast with resource keys.
// Return ErrNotPrimary if the cluster is not primary, so no DDL message can be broadcasted.
func StartBroadcastWithResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
	broadcaster, err := singleton.GetWithContext(ctx)
	if err != nil {
		return nil, err
	}
	b, err := balance.GetWithContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := b.WaitUntilWALbasedDDLReady(ctx); err != nil {
		return nil, merr.Wrap(err, "failed to wait until WAL based DDL ready")
	}
	return broadcaster.WithResourceKeys(ctx, resourceKeys...)
}

// StartUnreplicableBroadcastWithResourceKeys starts a broadcast that stays in this cluster.
// It is accepted on any replicate role. The message passed to Broadcast must be unreplicable.
func StartUnreplicableBroadcastWithResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
	broadcaster, err := singleton.GetWithContext(ctx)
	if err != nil {
		return nil, err
	}
	b, err := balance.GetWithContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := b.WaitUntilWALbasedDDLReady(ctx); err != nil {
		return nil, merr.Wrap(err, "failed to wait until WAL based DDL ready")
	}
	return broadcaster.WithUnreplicableResourceKeys(ctx, resourceKeys...)
}

// StartBroadcastWithSecondaryClusterResourceKey starts a broadcast with exclusive cluster resource key
// and verifies the cluster is secondary. Returns error if the cluster is primary.
// This is used for force promote operations that should only be executed on secondary clusters.
func StartBroadcastWithSecondaryClusterResourceKey(ctx context.Context) (broadcaster.BroadcastAPI, error) {
	broadcaster, err := singleton.GetWithContext(ctx)
	if err != nil {
		return nil, err
	}
	b, err := balance.GetWithContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := b.WaitUntilWALbasedDDLReady(ctx); err != nil {
		return nil, merr.Wrap(err, "failed to wait until WAL based DDL ready")
	}
	return broadcaster.WithSecondaryClusterResourceKey(ctx)
}

// GetPendingSchemaFileResources returns pending schema file resource IDs
// from the broadcaster. Must be called after Register.
func GetPendingSchemaFileResources() map[int64][]int64 {
	if !singleton.Ready() {
		return nil
	}
	return singleton.Get().GetPendingSchemaFileResources()
}

// GetPendingSchemaTarget reads the earliest unfinished durable schema ALTER.
// Recovery must complete first; WAL append and ACK completion are not required.
func GetPendingSchemaTarget(collectionID int64) (*broadcaster.SchemaTarget, error) {
	if !singleton.Ready() {
		return nil, merr.WrapErrServiceNotReadyMsg("schema target recovery is not ready")
	}
	return singleton.Get().GetPendingSchemaTarget(collectionID)
}

// Release releases the broadcaster.
func Release() {
	if !singleton.Ready() {
		return
	}
	singleton.Get().Close()
}
