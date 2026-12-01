// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package shardclient

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/pkg/v2/util/merr"
)

// routeInvalidatedError carries local routing evidence without changing the
// original business code, retryability, text or error identity.
type routeInvalidatedError struct{ cause error }

func (e *routeInvalidatedError) Error() string { return e.cause.Error() }
func (e *routeInvalidatedError) Unwrap() error { return e.cause }

// RouteInvalidated marks a failed RPC whose NotShardLeader/CollectionNotLoaded
// response already caused the caller to invalidate the shard leader cache.
// The weighted retry loop grants at most one fast refresh per request.
func RouteInvalidated(err error) error { return &routeInvalidatedError{cause: err} }

func isCallerCancellation(ctx context.Context, err error) bool {
	return ctx.Err() != nil && (merr.IsCanceledOrTimeout(err) || status.Code(err) == codes.Canceled || status.Code(err) == codes.DeadlineExceeded)
}
