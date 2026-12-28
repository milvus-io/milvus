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

package proxy

import (
	"context"
	"fmt"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/proxy/privilege"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// These legacy requests have no protobuf privilege annotation. Reuse the
// existing collection privileges: segment diagnostics expose statistics, while
// replica diagnostics describe collection loading. Both belong to ReadOnly.
// Other unannotated methods keep their own public/result-filtered contracts.
func collectionMetadataPrivilegeRequest(req interface{}) interface{} {
	switch req := req.(type) {
	case *milvuspb.GetPersistentSegmentInfoRequest:
		return &milvuspb.GetCollectionStatisticsRequest{DbName: req.GetDbName(), CollectionName: req.GetCollectionName()}
	case *milvuspb.GetQuerySegmentInfoRequest:
		return &milvuspb.GetCollectionStatisticsRequest{DbName: req.GetDbName(), CollectionName: req.GetCollectionName()}
	case *milvuspb.GetReplicasRequest:
		return &milvuspb.GetLoadStateRequest{DbName: req.GetDbName(), CollectionName: req.GetCollectionName()}
	default:
		return req
	}
}

func replicaPrivilegeRequestByID(ctx context.Context, cache Cache, req *milvuspb.GetReplicasRequest) (*milvuspb.GetLoadStateRequest, error) {
	if req.GetCollectionID() <= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("collection name or a positive collection ID is required")
	}
	dbName, collectionName, err := collectionIdentityByID(ctx, cache, req, req.GetCollectionID(), replicaPrivilegeDenied)
	if err != nil {
		return nil, err
	}
	return &milvuspb.GetLoadStateRequest{DbName: dbName, CollectionName: collectionName}, nil
}

// manualCompactionPrivilegeRequestByID authorizes a ManualCompaction that names
// its collection only by ID against the database and name that own the ID.
// Released SDKs still send such requests, e.g. the Java SDK v1 client and
// milvus-sdk-go.
func manualCompactionPrivilegeRequestByID(ctx context.Context, cache Cache, req *milvuspb.ManualCompactionRequest) (*milvuspb.ManualCompactionRequest, error) {
	dbName, collectionName, err := collectionIdentityByID(ctx, cache, req, req.GetCollectionID(), manualCompactionPrivilegeDenied)
	if err != nil {
		return nil, err
	}
	return &milvuspb.ManualCompactionRequest{DbName: dbName, CollectionName: collectionName}, nil
}

// authorizeClusterWideCompaction authorizes a ManualCompaction that names no
// collection. For an ordinary request DataCoord then selects segments across
// all databases, and segment, partition and channel filters do not tie them to
// one database; major, L0, target-size and rewrite requests fail without a
// valid collection. Allow it only to a caller holding Compaction on all
// collections in all databases (or the built-in admin role); root without a
// bound role never gets here.
func authorizeClusterWideCompaction(ctx context.Context, subject rbacSubject) error {
	objectPrivilege := commonpb.ObjectPrivilege_PrivilegeCompaction.String()
	allowed, err := privilege.HasGlobalCollectionPrivilege(subject.roleNames, objectPrivilege)
	if err != nil {
		return err
	}
	if allowed {
		return nil
	}
	username := subject.username
	if subject.password == util.PasswordHolder {
		username = "apikey user"
	}
	mlog.Info(ctx, "permission deny for a compaction that names no collection",
		mlog.String("username", subject.username), mlog.Strings("roles", subject.roleNames))
	return status.Error(codes.PermissionDenied,
		fmt.Sprintf("%s: permission deny to %s in the `%s` database", objectPrivilege, username, util.AnyWord))
}

// collectionIdentityByID returns the database and name that own a collection
// ID, for authorizing a request that names its collection only by ID. denied
// is returned when the ID or its database does not exist.
func collectionIdentityByID(ctx context.Context, cache Cache, req interface{}, collectionID int64, denied func() error) (string, string, error) {
	if cache == nil {
		return "", "", merr.WrapErrServiceUnavailable("collection metadata cache is not ready")
	}
	info, err := cache.GetCollectionInfo(ctx, GetCurDBNameFromRequestOrContext(ctx, req), "", collectionID)
	if err != nil {
		// Identity resolution runs before authorization. An absent collection or
		// database must be indistinguishable from an existing, forbidden ID.
		// Other failures are returned as they are, not relabeled as a denial.
		if errors.Is(err, merr.ErrCollectionNotFound) || errors.Is(err, merr.ErrDatabaseNotFound) {
			return "", "", denied()
		}
		return "", "", err
	}
	// IDs are cluster-wide: neither the connection database nor a caller-supplied
	// DbName establishes which database owns this collection. Older coordinators
	// can omit the real database; never authorize such an ID against a guessed DB.
	if info == nil || info.CollID != collectionID || info.DBName == "" || info.Schema == nil || info.Schema.GetName() == "" {
		return "", "", merr.WrapErrServiceUnavailable("cannot resolve collection identity for authorization")
	}
	return info.DBName, info.Schema.GetName(), nil
}

// Do not include the resolved database, collection name, or lookup error in
// these denials: none of that identity has been authorized for the caller to see.
func replicaPrivilegeDenied() error {
	return status.Error(codes.PermissionDenied, "GetReplicas: permission deny")
}

func manualCompactionPrivilegeDenied() error {
	return status.Error(codes.PermissionDenied, "ManualCompaction: permission deny")
}

// Guard the Proxy methods as well as gRPC dispatch: in-process HTTP handlers
// call these methods directly. Internal coordinator RPCs use a separate service
// and do not enter these user-facing Proxy methods.
func (node *Proxy) authorizeCollectionMetadata(ctx context.Context, req interface{}) (context.Context, error) {
	nextCtx, err := PrivilegeInterceptorWithMetaCache(node.GetMetaCache)(ctx, req)
	if status.Code(err) == codes.PermissionDenied {
		return ctx, merr.WrapErrPrivilegeNotPermitted("%s", status.Convert(err).Message())
	}
	return nextCtx, err
}

// getQuotaMetricsFullMethod is the method GetQuotaMetrics reports under. It is
// served to users over HTTP only, under the MilvusService name.
const getQuotaMetricsFullMethod = "/milvus.proto.milvus.MilvusService/GetQuotaMetrics"

// authorizeClusterDiagnostics guards diagnostics that describe the whole
// cluster: node addresses and hardware, and the size and row count of every
// collection in every database. They need the grant DumpMessages needs: root,
// the built-in admin role, or the global ManageOwnership privilege that the
// ClusterAdmin privilege group carries.
func authorizeClusterDiagnostics(ctx context.Context, req interface{}, fullMethod string) error {
	return CheckClusterPrivilege(ctx, req, fullMethod, commonpb.ObjectPrivilege_PrivilegeManageOwnership.String())
}

// authorizeShardSplitPrecondition guards cross-cluster shard split readiness
// probes. Cluster administrators (PrivilegeManageOwnership) and dedicated CDC
// replication credentials (PrivilegeUpdateReplicateConfiguration) are both
// permitted so replicated clusters do not require full cluster-admin tokens.
func authorizeShardSplitPrecondition(ctx context.Context, req interface{}, fullMethod string) error {
	err := authorizeClusterDiagnostics(ctx, req, fullMethod)
	if err == nil || !errors.Is(err, merr.ErrPrivilegeNotPermitted) {
		return err
	}
	return CheckClusterPrivilege(ctx, req, fullMethod, commonpb.ObjectPrivilege_PrivilegeUpdateReplicateConfiguration.String())
}
