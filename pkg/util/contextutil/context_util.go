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

package contextutil

import (
	"context"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc/metadata"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/crypto"
	"github.com/milvus-io/milvus/pkg/v3/util/interceptor"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type localSnapshotRestoreKey struct{}

// WithLocalSnapshotRestore carries snapshot provenance on the in-process DataCoord to RootCoord call.
func WithLocalSnapshotRestore(ctx context.Context, local bool) context.Context {
	return context.WithValue(ctx, localSnapshotRestoreKey{}, local)
}

func IsLocalSnapshotRestore(ctx context.Context) bool {
	local, _ := ctx.Value(localSnapshotRestoreKey{}).(bool)
	return local
}

type ctxTenantKey struct{}

// WithTenantID creates a new context that has tenantID injected.
func WithTenantID(ctx context.Context, tenantID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ctxTenantKey{}, tenantID)
}

// TenantID tries to retrieve tenantID from the given context.
// If it doesn't exist, an empty string is returned.
func TenantID(ctx context.Context) string {
	if requestID, ok := ctx.Value(ctxTenantKey{}).(string); ok {
		return requestID
	}

	return ""
}

func AppendToIncomingContext(ctx context.Context, kv ...string) context.Context {
	if len(kv)%2 == 1 {
		panic(fmt.Sprintf("metadata: AppendToIncomingContext got an odd number of input pairs for metadata: %d", len(kv)))
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		md = metadata.New(make(map[string]string, len(kv)/2))
	}
	for i, s := range kv {
		if i%2 == 0 {
			md.Append(s, kv[i+1]) //nolint:gosec // G602: bounds guaranteed by even-length check above
		}
	}
	return metadata.NewIncomingContext(ctx, md)
}

// SetToIncomingContext sets the metadata to the incoming context.
func SetToIncomingContext(ctx context.Context, kv ...string) context.Context {
	if len(kv)%2 == 1 {
		panic(fmt.Sprintf("metadata: SetToIncomingContext got an odd number of input pairs for metadata: %d", len(kv)))
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		md = metadata.New(make(map[string]string, len(kv)/2))
	}
	for i, s := range kv {
		if i%2 == 0 {
			md.Set(s, kv[i+1]) //nolint:gosec // G602: bounds guaranteed by even-length check above
		}
	}
	return metadata.NewIncomingContext(ctx, md)
}

// IsIntraClusterRequest reports whether the request comes from another Milvus
// component rather than a user request forwarded by proxy, judged by the shape
// of the incoming metadata:
//   - no incoming metadata at all: an in-process call inside the same process;
//   - metadata carries the ServerID/Cluster keys (injected by the grpcclient
//     interceptors on every intra-cluster RPC) but no authorization key.
//
// A user request forwarded by proxy always carries the authorization key
// (appended by proxy after authentication), so it never matches.
func IsIntraClusterRequest(ctx context.Context) bool {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return true
	}
	if len(md.Get(util.HeaderAuthorize)) > 0 {
		return false
	}
	return len(md.Get(interceptor.ServerIDKey)) > 0 || len(md.Get(interceptor.ClusterKey)) > 0
}

func GetCurUserFromContext(ctx context.Context) (string, error) {
	username, _, err := GetAuthInfoFromContext(ctx)
	return username, err
}

func GetAuthInfoFromContext(ctx context.Context) (string, string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", "", merr.WrapErrParameterInvalidMsg("fail to get md from the context")
	}
	authorization, ok := md[strings.ToLower(util.HeaderAuthorize)]
	if !ok || len(authorization) < 1 {
		return "", "", merr.WrapErrParameterInvalidMsg("fail to get authorization from the md, %s:[token]", strings.ToLower(util.HeaderAuthorize))
	}
	token := authorization[0]
	rawToken, err := crypto.Base64Decode(token)
	if err != nil {
		return "", "", merr.WrapErrParameterInvalidMsg("fail to decode the token, token: %s", token)
	}
	secrets := strings.SplitN(rawToken, util.CredentialSeparator, 2)
	if len(secrets) < 2 {
		return "", "", merr.WrapErrParameterInvalidMsg("fail to get user info from the raw token, raw token: %s", rawToken)
	}
	// username: secrets[0]
	// password: secrets[1]
	return secrets[0], secrets[1], nil
}

// TODO: use context.WithTimeoutCause instead in go 1.21.0, then deprecated this function
// !!! We cannot keep same implementation with context.WithDeadlineCause.
// if cancel happens, context.WithTimeoutCause will return context.Err() == context.Timeout and context.Cause(ctx) == err.
// if cancel happens, WithTimeoutCause will return context.Err() == context.Canceled and context.Cause(ctx) == err.
func WithTimeoutCause(parent context.Context, timeout time.Duration, err error) (context.Context, context.CancelFunc) {
	return WithDeadlineCause(parent, time.Now().Add(timeout), err)
}

// TODO: use context.WithDeadlineCause instead in go 1.21.0, then deprecated this function
// !!! We cannot keep same implementation with context.WithDeadlineCause.
// if cancel happens, context.WithDeadlineCause will return context.Err() == context.DeadlineExceeded and context.Cause(ctx) == err.
// if cancel happens, WithDeadlineCause will return context.Err() == context.Canceled and context.Cause(ctx) == err.
func WithDeadlineCause(parent context.Context, deadline time.Time, err error) (context.Context, context.CancelFunc) {
	if parent == nil {
		panic("cannot create context from nil parent")
	}
	if parentDeadline, ok := parent.Deadline(); ok && parentDeadline.Before(deadline) {
		// The current deadline is already sooner than the new one.
		return context.WithCancel(parent)
	}
	ctx, cancel := context.WithCancelCause(parent)
	time.AfterFunc(time.Until(deadline), func() {
		cancel(err)
	})

	return ctx, func() {
		cancel(context.Canceled)
	}
}

// MergeContext create a cancellation context that cancels when any of the given contexts are canceled.
func MergeContext(ctx1 context.Context, ctx2 context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(ctx1)
	stop := context.AfterFunc(ctx2, func() {
		cancel(context.Cause(ctx2))
	})
	return ctx, func() {
		stop()
		cancel(context.Canceled)
	}
}

// ErrOrDeadlineExceeded checks the deadline even if the context's timer has
// not run yet. Use it when completion can race with the deadline.
func ErrOrDeadlineExceeded(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

type queryLabelKey struct{}

// WithQueryLabel sets the query label in context for metrics differentiation.
func WithQueryLabel(ctx context.Context, label string) context.Context {
	return context.WithValue(ctx, queryLabelKey{}, label)
}

// GetQueryLabel returns the query label from context, defaulting to "query".
func GetQueryLabel(ctx context.Context) string {
	if v, ok := ctx.Value(queryLabelKey{}).(string); ok && v != "" {
		return v
	}
	return metrics.QueryLabel
}

type singleReplicaKey struct{}

const singleReplicaMetadataKey = "milvus-single-replica"

// WithSingleReplica marks whether the target channel currently has at most one
// live replica. In-process callers read the context value directly (overriding
// any spoofed incoming metadata); cross-process gRPC calls propagate the flag
// via outgoing metadata.
func WithSingleReplica(ctx context.Context, single bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = context.WithValue(ctx, singleReplicaKey{}, single)
	if single {
		return appendSingleReplicaOutgoing(ctx)
	}
	return stripSingleReplicaOutgoing(ctx)
}

// IsSingleReplica reports whether ctx is marked as targeting a single live
// replica. An explicit in-process context value takes precedence over incoming
// gRPC metadata.
func IsSingleReplica(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	if single, ok := ctx.Value(singleReplicaKey{}).(bool); ok {
		return single
	}
	for _, v := range metadata.ValueFromIncomingContext(ctx, singleReplicaMetadataKey) {
		if v == "1" {
			return true
		}
	}
	return false
}

// PropagateSingleReplica forwards an incoming single-replica marker onto
// outgoing gRPC metadata for downstream worker RPCs. It is a no-op when ctx is
// not marked single-replica.
func PropagateSingleReplica(ctx context.Context) context.Context {
	if !IsSingleReplica(ctx) {
		return ctx
	}
	return appendSingleReplicaOutgoing(ctx)
}

func appendSingleReplicaOutgoing(ctx context.Context) context.Context {
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		for _, v := range md.Get(singleReplicaMetadataKey) {
			if v == "1" {
				return ctx
			}
		}
	}
	return metadata.AppendToOutgoingContext(ctx, singleReplicaMetadataKey, "1")
}

func stripSingleReplicaOutgoing(ctx context.Context) context.Context {
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok || len(md.Get(singleReplicaMetadataKey)) == 0 {
		return ctx
	}
	cloned := md.Copy()
	delete(cloned, singleReplicaMetadataKey)
	return metadata.NewOutgoingContext(ctx, cloned)
}
