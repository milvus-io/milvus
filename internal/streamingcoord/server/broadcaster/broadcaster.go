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

package broadcaster

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

var (
	ErrNotPrimary   = errors.New("cluster is not primary, cannot do any DDL/DCL")
	ErrNotSecondary = errors.New("cluster is not secondary, cannot perform force promote")

	// ErrBroadcastTaskNotCreated marks a Broadcast error returned before the task is registered in the manager.
	ErrBroadcastTaskNotCreated = errors.New("broadcast task not created")
)

func IsBroadcastTaskNotCreated(err error) bool {
	return errors.Is(err, ErrBroadcastTaskNotCreated)
}

type Broadcaster interface {
	// WithResourceKeys sets the resource keys of the broadcast operation.
	// It will acquire locks of the resource keys and return the broadcast api.
	// Once the broadcast api is returned, the Close() method of the broadcast api should be called to release the resource safely.
	// Return ErrNotPrimary if the cluster is not primary, so no DDL message can be broadcasted.
	WithResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (BroadcastAPI, error)

	// WithUnreplicableResourceKeys acquires the resource keys for a broadcast that stays in this cluster.
	// It is accepted on any replicate role, and the message passed to Broadcast must be unreplicable.
	WithUnreplicableResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (BroadcastAPI, error)

	// WithSecondaryClusterResourceKey acquires an exclusive cluster-level resource key
	// and verifies the cluster is secondary. Returns error if the cluster is primary.
	// This is used for force promote operations that should only be executed on secondary clusters.
	WithSecondaryClusterResourceKey(ctx context.Context) (BroadcastAPI, error)

	// LegacyAck is the legacy ack interface for the 2.6.0 import message.
	LegacyAck(ctx context.Context, broadcastID uint64, vchannel string) error

	// Ack acknowledges the message at the specified vchannel.
	Ack(ctx context.Context, msg message.ImmutableMessage) error

	// GetPendingSchemaFileResources returns collection ID -> file resource IDs
	// for all pending schema broadcast tasks that haven't completed their ack
	// callback yet. Used during recovery to rebuild file resource refCnt.
	GetPendingSchemaFileResources() map[int64][]int64

	// GetPendingSchemaTarget returns the earliest unfinished persisted schema
	// ALTER, or nil if none exists. It does not wait for WAL append or ACKs.
	GetPendingSchemaTarget(collectionID int64) (*SchemaTarget, error)

	// TryLockResourceKeys orders local work against broadcasts without starting
	// one. A nil release with no error means the requested keys are busy.
	TryLockResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (release func(), err error)

	// Close closes the broadcaster.
	Close()
}

type BroadcastAPI interface {
	// Broadcast broadcasts the message to all channels.
	Broadcast(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error)

	// Close releases the resource keys that broadcast api holds.
	Close()
}

// AppendOperator is used to append messages, there's only two implement of this interface:
// 1. streaming.WAL()
// 2. old msgstream interface [deprecated]
type AppendOperator interface {
	AppendMessages(ctx context.Context, msgs ...message.MutableMessage) types.AppendResponses
}
