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

package allocator

import (
	"context"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v2/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v2/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

// Allocator is the interface that allocating `UniqueID` or `Timestamp`
type Allocator interface {
	AllocTimestamp(context.Context) (typeutil.Timestamp, error)
	AllocID(context.Context) (typeutil.UniqueID, error)
	AllocN(n int64) (typeutil.UniqueID, typeutil.UniqueID, error)
}

// ContextBatchAllocator extends Allocator with context-aware batch ID allocation.
type ContextBatchAllocator interface {
	AllocNWithContext(ctx context.Context, n int64) (typeutil.UniqueID, typeutil.UniqueID, error)
}

// AllocNWithContext allocates n UniqueIDs while honoring ctx cancellation/deadlines.
func AllocNWithContext(ctx context.Context, alloc Allocator, n int64) (typeutil.UniqueID, typeutil.UniqueID, error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	if ca, ok := alloc.(ContextBatchAllocator); ok {
		return ca.AllocNWithContext(ctx, n)
	}
	return alloc.AllocN(n)
}

// make sure rootCoordAllocator implements allocator interface
var _ Allocator = (*rootCoordAllocator)(nil)

// rootCoordAllocator use RootCoord as allocator
type rootCoordAllocator struct {
	mixCoord types.MixCoord
}

// NewRootCoordAllocator gets an allocator from RootCoord
func NewRootCoordAllocator(mixCoord types.MixCoord) Allocator {
	return &rootCoordAllocator{
		mixCoord: mixCoord,
	}
}

// AllocTimestamp allocates a Timestamp
// invoking RootCoord `AllocTimestamp`
func (alloc *rootCoordAllocator) AllocTimestamp(ctx context.Context) (typeutil.Timestamp, error) {
	resp, err := alloc.mixCoord.AllocTimestamp(ctx, &rootcoordpb.AllocTimestampRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_RequestTSO),
			commonpbutil.WithSourceID(paramtable.GetNodeID()),
		),
		Count: 1,
	})
	if err = merr.CheckRPCCall(resp, err); err != nil {
		return 0, err
	}
	return resp.Timestamp, nil
}

// AllocID allocates an `UniqueID` from RootCoord, invoking AllocID grpc
func (alloc *rootCoordAllocator) AllocID(ctx context.Context) (typeutil.UniqueID, error) {
	resp, err := alloc.mixCoord.AllocID(ctx, &rootcoordpb.AllocIDRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_RequestID),
			commonpbutil.WithSourceID(paramtable.GetNodeID()),
		),
		Count: 1,
	})

	if err = merr.CheckRPCCall(resp, err); err != nil {
		return 0, err
	}

	return resp.ID, nil
}

// AllocID allocates an `UniqueID` from RootCoord, invoking AllocID grpc
func (alloc *rootCoordAllocator) AllocN(n int64) (typeutil.UniqueID, typeutil.UniqueID, error) {
	return alloc.AllocNWithContext(context.Background(), n)
}

func (alloc *rootCoordAllocator) AllocNWithContext(ctx context.Context, n int64) (typeutil.UniqueID, typeutil.UniqueID, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if n <= 0 {
		n = 1
	}
	resp, err := alloc.mixCoord.AllocID(ctx, &rootcoordpb.AllocIDRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_RequestID),
			commonpbutil.WithSourceID(paramtable.GetNodeID()),
		),
		Count: uint32(n),
	})

	if err = merr.CheckRPCCall(resp, err); err != nil {
		return 0, 0, err
	}
	start, count := resp.GetID(), resp.GetCount()
	return start, start + int64(count), nil
}
