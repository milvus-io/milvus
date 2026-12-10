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
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/privilege"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The fixture's collection 41 is tenant_b.records. Collection "records" also
// exists in tenant_a (ID 43) and in the default database (ID 42).
type compactionGrant struct {
	db, collection string
	action         string
}

type manualCompactionCoordinator struct {
	*metadataPrivilegeCoordinator
	grants    []compactionGrant
	compacted []*milvuspb.ManualCompactionRequest
}

func (c *manualCompactionCoordinator) ListPolicy(context.Context, *internalpb.ListPolicyRequest, ...grpc.CallOption) (*internalpb.ListPolicyResponse, error) {
	policies := make([]string, 0, len(c.grants))
	for _, g := range c.grants {
		policies = append(policies, funcutil.PolicyForPrivilege("compactor", commonpb.ObjectType_Collection.String(), g.collection, g.action, g.db))
	}
	return &internalpb.ListPolicyResponse{
		Status:      merr.Success(),
		PolicyInfos: policies,
		UserRoles: []string{
			funcutil.EncodeUserRoleCache("reader", "compactor"),
			funcutil.EncodeUserRoleCache("operator", util.RoleAdmin),
		},
	}, nil
}

func (c *manualCompactionCoordinator) ManualCompaction(_ context.Context, req *milvuspb.ManualCompactionRequest, _ ...grpc.CallOption) (*milvuspb.ManualCompactionResponse, error) {
	c.compacted = append(c.compacted, proto.Clone(req).(*milvuspb.ManualCompactionRequest))
	return &milvuspb.ManualCompactionResponse{Status: merr.Success(), CompactionID: 7}, nil
}

type manualCompactionFixture struct {
	coord *manualCompactionCoordinator
	node  *Proxy
	check PrivilegeFunc
}

func newManualCompactionFixture(t *testing.T) *manualCompactionFixture {
	base, _ := setupMetadataPrivileges(t)
	coord := &manualCompactionCoordinator{metadataPrivilegeCoordinator: base}
	cache, err := metacache.NewMetaCache(coord)
	require.NoError(t, err)
	t.Cleanup(cache.Close)
	node := &Proxy{metaCache: cache, mixCoord: coord}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	f := &manualCompactionFixture{coord: coord, node: node, check: PrivilegeInterceptorWithMetaCache(node.GetMetaCache)}
	f.grant(t)
	return f
}

func (f *manualCompactionFixture) grant(t *testing.T, grants ...compactionGrant) {
	f.coord.grants = grants
	require.NoError(t, privilege.InitPrivilegeCache(context.Background(), f.coord))
}

// call runs a request the way the gRPC server does: DatabaseInterceptor fills
// db_name from the connection, PrivilegeInterceptor authorizes, then the handler.
func (f *manualCompactionFixture) call(user, connectionDB string, req *milvuspb.ManualCompactionRequest) (*milvuspb.ManualCompactionResponse, error) {
	f.coord.compacted = nil
	ctx := NewContextWithMetadata(context.Background(), user, connectionDB)
	if req.GetDbName() == "" {
		req.DbName = connectionDB
	}
	ctx, err := f.check(ctx, req)
	if err != nil {
		return nil, err
	}
	return f.node.ManualCompaction(ctx, req)
}

var compactAction = commonpb.ObjectPrivilege_PrivilegeCompaction.String()

func TestManualCompactionByIDAuthorizesOwningCollection(t *testing.T) {
	for _, tc := range []struct {
		name         string
		connectionDB string
		grants       []compactionGrant
		allowed      bool
	}{
		// A grant that covers every collection in the connection database must
		// not reach a collection of another database by its ID.
		{"database_wide_grant_elsewhere", "tenant_a", []compactionGrant{{"tenant_a", util.AnyWord, compactAction}}, false},
		{"read_write_group_elsewhere", "tenant_a", []compactionGrant{{"tenant_a", util.AnyWord, commonpb.ObjectPrivilege_PrivilegeGroupReadWrite.String()}}, false},
		{"same_name_elsewhere", "tenant_a", []compactionGrant{{"tenant_a", "records", compactAction}}, false},
		{"no_grant", "tenant_a", nil, false},
		// The usual ID-only SDK call: connected to the owning database.
		{"database_wide_grant_connected_to_owner", "tenant_b", []compactionGrant{{"tenant_b", util.AnyWord, compactAction}}, true},
		{"database_wide_grant_on_owner", "tenant_a", []compactionGrant{{"tenant_b", util.AnyWord, compactAction}}, true},
		{"read_write_group_on_owner", "tenant_a", []compactionGrant{{"tenant_b", util.AnyWord, commonpb.ObjectPrivilege_PrivilegeGroupReadWrite.String()}}, true},
		// A grant on the collection itself now covers ID-only requests instead
		// of being matched against an empty name.
		{"collection_grant_on_owner", "tenant_b", []compactionGrant{{"tenant_b", "records", compactAction}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newManualCompactionFixture(t)
			f.grant(t, tc.grants...)
			for range 2 { // cold and warm identity cache
				resp, err := f.call("reader", tc.connectionDB, &milvuspb.ManualCompactionRequest{CollectionID: 41})
				if !tc.allowed {
					require.Equal(t, codes.PermissionDenied, status.Code(err))
					require.Empty(t, f.coord.compacted, "a denied request must not reach the coordinator")
					continue
				}
				require.NoError(t, err)
				require.NoError(t, merr.Error(resp.GetStatus()))
				require.Len(t, f.coord.compacted, 1)
				assert.Equal(t, int64(41), f.coord.compacted[0].GetCollectionID())
				assert.Equal(t, tc.connectionDB, f.coord.compacted[0].GetDbName(), "authorization must not rewrite the request")
				assert.Empty(t, f.coord.compacted[0].GetCollectionName())
			}
		})
	}
}

func TestManualCompactionByIDWithFiltersAuthorizesOwningCollection(t *testing.T) {
	// With a positive ID, DataCoord compacts only that collection, whatever
	// segment, partition, channel or compaction type the request adds.
	requests := map[string]*milvuspb.ManualCompactionRequest{
		"segments":  {CollectionID: 41, SegmentIds: []int64{1002}},
		"partition": {CollectionID: 41, PartitionId: 5},
		"channel":   {CollectionID: 41, Channel: "dml_0"},
		"major":     {CollectionID: 41, MajorCompaction: true},
	}
	for reqName, template := range requests {
		t.Run(reqName, func(t *testing.T) {
			f := newManualCompactionFixture(t)
			f.grant(t, compactionGrant{"tenant_a", util.AnyWord, compactAction})
			_, err := f.call("reader", "tenant_a", proto.Clone(template).(*milvuspb.ManualCompactionRequest))
			require.Equal(t, codes.PermissionDenied, status.Code(err))
			require.Empty(t, f.coord.compacted, "a denied request must not reach the coordinator")

			f.grant(t, compactionGrant{"tenant_b", util.AnyWord, compactAction})
			resp, err := f.call("reader", "tenant_a", proto.Clone(template).(*milvuspb.ManualCompactionRequest))
			require.NoError(t, err)
			require.NoError(t, merr.Error(resp.GetStatus()))
			require.Len(t, f.coord.compacted, 1)
			want := proto.Clone(template).(*milvuspb.ManualCompactionRequest)
			want.DbName = "tenant_a" // filled from the connection
			assert.True(t, proto.Equal(want, f.coord.compacted[0]), "authorization must not rewrite the request")
		})
	}
}

func TestManualCompactionWithAliasResolution(t *testing.T) {
	// Aliases are resolved for privilege checks by default in production.
	byID := &milvuspb.ManualCompactionRequest{CollectionID: 41}
	byAlias := &milvuspb.ManualCompactionRequest{DbName: "tenant_b", CollectionName: "records_alias"}
	for _, tc := range []struct {
		name    string
		req     *milvuspb.ManualCompactionRequest
		grants  []compactionGrant
		allowed bool
	}{
		{"by_id_collection_grant_on_owner", byID, []compactionGrant{{"tenant_b", "records", compactAction}}, true},
		{"by_id_database_wide_grant_on_owner", byID, []compactionGrant{{"tenant_b", util.AnyWord, compactAction}}, true},
		{"by_id_same_name_elsewhere", byID, []compactionGrant{{"tenant_a", "records", compactAction}}, false},
		{"by_id_database_wide_grant_elsewhere", byID, []compactionGrant{{"tenant_a", util.AnyWord, compactAction}}, false},
		{"by_alias_collection_grant", byAlias, []compactionGrant{{"tenant_b", "records", compactAction}}, true},
		{"by_alias_same_name_elsewhere", byAlias, []compactionGrant{{"tenant_a", "records", compactAction}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newManualCompactionFixture(t)
			require.NoError(t, Params.Save(Params.ProxyCfg.ResolveAliasForPrivilege.Key, "true"))
			f.grant(t, tc.grants...)
			for range 2 { // cold and warm identity cache
				resp, err := f.call("reader", "tenant_a", proto.Clone(tc.req).(*milvuspb.ManualCompactionRequest))
				if !tc.allowed {
					require.Equal(t, codes.PermissionDenied, status.Code(err))
					require.Empty(t, f.coord.compacted, "a denied request must not reach the coordinator")
					continue
				}
				require.NoError(t, err)
				require.NoError(t, merr.Error(resp.GetStatus()))
				require.Len(t, f.coord.compacted, 1)
				assert.Equal(t, int64(41), f.coord.compacted[0].GetCollectionID())
			}
		})
	}
}

// renamingCoordinator serves the collections of tenant_b from a map that a
// test changes to model DDL committed at RootCoord.
type renamingCoordinator struct {
	*manualCompactionCoordinator
	collections map[int64]*renamingCollection
}

type renamingCollection struct {
	name    string
	aliases []string
}

func (c *renamingCoordinator) DescribeCollection(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
	id := req.GetCollectionID()
	if id == 0 && req.GetDbName() == "tenant_b" {
		for collectionID, coll := range c.collections {
			if coll.name == req.GetCollectionName() || slices.Contains(coll.aliases, req.GetCollectionName()) {
				id = collectionID
			}
		}
	}
	coll, ok := c.collections[id]
	if !ok {
		return &milvuspb.DescribeCollectionResponse{Status: merr.Status(merr.WrapErrCollectionNotFound(req.GetCollectionName()))}, nil
	}
	return &milvuspb.DescribeCollectionResponse{
		Status: merr.Success(), CollectionID: id, DbName: "tenant_b",
		Schema: &schemapb.CollectionSchema{Name: coll.name}, Aliases: slices.Clone(coll.aliases),
	}, nil
}

// ddlAfterLookupByID runs ddl once, right after the first lookup by ID returns.
type ddlAfterLookupByID struct {
	Cache
	ddl func()
}

func (c *ddlAfterLookupByID) GetCollectionInfo(ctx context.Context, database, collectionName string, collectionID int64) (*collectionInfo, error) {
	info, err := c.Cache.GetCollectionInfo(ctx, database, collectionName, collectionID)
	if collectionName == "" && collectionID > 0 && c.ddl != nil {
		ddl := c.ddl
		c.ddl = nil
		ddl()
	}
	return info, err
}

func TestManualCompactionByIDSkipsAliasResolution(t *testing.T) {
	// The name resolved from an ID is not looked up again as an alias. Between
	// the two lookups, collection 41 is renamed and its old name becomes an
	// alias of collection 77, the only collection the caller may use.
	getLoadState := commonpb.ObjectPrivilege_PrivilegeGetLoadState.String()
	for _, resolveAlias := range []string{"true", "false"} {
		for _, method := range []string{"ManualCompaction", "GetReplicas"} {
			t.Run(method+"/resolve_alias_"+resolveAlias, func(t *testing.T) {
				base, _ := setupMetadataPrivileges(t)
				coord := &renamingCoordinator{
					manualCompactionCoordinator: &manualCompactionCoordinator{
						metadataPrivilegeCoordinator: base,
						grants:                       []compactionGrant{{"tenant_b", "other", compactAction}, {"tenant_b", "other", getLoadState}},
					},
					collections: map[int64]*renamingCollection{41: {name: "records"}, 77: {name: "other"}},
				}
				require.NoError(t, Params.Save(Params.ProxyCfg.ResolveAliasForPrivilege.Key, resolveAlias))
				require.NoError(t, privilege.InitPrivilegeCache(context.Background(), coord))
				metaCache, err := metacache.NewMetaCache(coord)
				require.NoError(t, err)
				t.Cleanup(metaCache.Close)
				cache := &ddlAfterLookupByID{Cache: metaCache, ddl: func() {
					coord.collections[41].name = "records_old"
					coord.collections[77].aliases = []string{"records"}
					metaCache.RemoveCollectionsByID(context.Background(), 41)
				}}
				node := &Proxy{metaCache: cache, mixCoord: coord}
				node.UpdateStateCode(commonpb.StateCode_Healthy)
				check := PrivilegeInterceptorWithMetaCache(node.GetMetaCache)
				ctx := NewContextWithMetadata(context.Background(), "reader", "tenant_b")

				var req interface{} = &milvuspb.ManualCompactionRequest{CollectionID: 41, DbName: "tenant_b"}
				if method == "GetReplicas" {
					req = &milvuspb.GetReplicasRequest{CollectionID: 41, DbName: "tenant_b"}
				}
				ctx, err = check(ctx, req)
				if err == nil {
					if compaction, ok := req.(*milvuspb.ManualCompactionRequest); ok {
						_, err = node.ManualCompaction(ctx, compaction)
					}
				}
				require.Equal(t, codes.PermissionDenied, status.Code(err))
				assert.Empty(t, coord.compacted)
			})
		}
	}
}

func TestManualCompactionByIDHidesCollectionIdentity(t *testing.T) {
	f := newManualCompactionFixture(t)
	f.grant(t, compactionGrant{"tenant_a", util.AnyWord, compactAction})
	for _, user := range []string{"reader", "no_roles"} {
		for range 2 {
			_, existingErr := f.call(user, "tenant_a", &milvuspb.ManualCompactionRequest{CollectionID: 41})
			_, missingErr := f.call(user, "tenant_a", &milvuspb.ManualCompactionRequest{CollectionID: 999})
			require.Equal(t, codes.PermissionDenied, status.Code(existingErr))
			require.Equal(t, codes.PermissionDenied, status.Code(missingErr))
			assert.True(t, proto.Equal(status.Convert(existingErr).Proto(), status.Convert(missingErr).Proto()),
				"existing and missing IDs must be indistinguishable: %v / %v", existingErr, missingErr)
			assert.NotContains(t, existingErr.Error(), "tenant_b")
			assert.NotContains(t, existingErr.Error(), "records")
		}
	}
	// Root is not authorized per collection; the handler reports a missing ID.
	resp, err := f.call(util.UserRoot, "tenant_a", &milvuspb.ManualCompactionRequest{CollectionID: 999})
	require.NoError(t, err)
	assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrCollectionNotFound)
	assert.Empty(t, f.coord.compacted)
}

func TestManualCompactionByIDLookupErrors(t *testing.T) {
	setupMetadataPrivileges(t)
	ctx := NewContextWithMetadata(context.Background(), "no_roles", "tenant_a")
	req := &milvuspb.ManualCompactionRequest{CollectionID: 41, DbName: "tenant_a"}
	for _, tc := range []struct {
		name  string
		cache Cache
		err   error // nil: reported as a denial
	}{
		{"collection_missing", incompleteMetadataCache{err: merr.WrapErrCollectionNotFound(41)}, nil},
		{"database_missing", incompleteMetadataCache{err: merr.WrapErrDatabaseNotFound("tenant_b")}, nil},
		{"unavailable", incompleteMetadataCache{err: merr.WrapErrServiceUnavailable("coordinator unavailable")}, merr.ErrServiceUnavailable},
		{"canceled", incompleteMetadataCache{err: context.Canceled}, context.Canceled},
		{"no_cache", nil, merr.ErrServiceUnavailable},
		{"no_database", incompleteMetadataCache{info: &collectionInfo{CollID: 41, Schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{Name: "records"}}}}, merr.ErrServiceUnavailable},
		{"other_id", incompleteMetadataCache{info: &collectionInfo{CollID: 42, DBName: "tenant_b", Schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{Name: "records"}}}}, merr.ErrServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := PrivilegeInterceptorWithMetaCache(func() Cache { return tc.cache })(ctx, proto.Clone(req))
			require.Error(t, err)
			if tc.err == nil {
				assert.Equal(t, codes.PermissionDenied, status.Code(err))
				assert.Equal(t, "ManualCompaction: permission deny", status.Convert(err).Message())
				return
			}
			assert.ErrorIs(t, err, tc.err, "operational failures must not be relabeled as missing privileges")
		})
	}
}

func TestManualCompactionWithoutCollectionNeedsGlobalGrant(t *testing.T) {
	// Without a collection, DataCoord selects segments across all databases for
	// an ordinary request, and none of these filters ties it to one database;
	// major, L0 and target-size requests fail without a valid collection.
	requests := map[string]*milvuspb.ManualCompactionRequest{
		"empty":       {},
		"segments":    {SegmentIds: []int64{1002}},
		"partition":   {PartitionId: 5},
		"channel":     {Channel: "dml_0"},
		"negative_id": {CollectionID: -1},
		"major":       {MajorCompaction: true},
		"l0":          {L0Compaction: true},
		"target_size": {TargetSize: 1 << 30},
	}
	for _, tc := range []struct {
		name    string
		user    string
		grants  []compactionGrant
		allowed bool
	}{
		{"database_wide_grant", "reader", []compactionGrant{{"tenant_a", util.AnyWord, compactAction}}, false},
		{"read_write_group_database_wide", "reader", []compactionGrant{{"tenant_a", util.AnyWord, commonpb.ObjectPrivilege_PrivilegeGroupReadWrite.String()}}, false},
		// A wildcard request matches a group grant on one collection in the
		// ordinary matcher; the cluster-wide check must not.
		{"read_write_group_one_collection_all_databases", "reader", []compactionGrant{{util.AnyWord, "records", commonpb.ObjectPrivilege_PrivilegeGroupReadWrite.String()}}, false},
		{"one_collection_all_databases", "reader", []compactionGrant{{util.AnyWord, "records", compactAction}}, false},
		{"no_roles", "no_roles", nil, false},
		{"all_collections_all_databases", "reader", []compactionGrant{{util.AnyWord, util.AnyWord, compactAction}}, true},
		{"all_privileges_all_collections_all_databases", "reader", []compactionGrant{{util.AnyWord, util.AnyWord, util.AnyWord}}, true},
		{"builtin_admin_role", "operator", nil, true},
		{"root", util.UserRoot, nil, true},
	} {
		for reqName, template := range requests {
			t.Run(tc.name+"/"+reqName, func(t *testing.T) {
				f := newManualCompactionFixture(t)
				f.grant(t, tc.grants...)
				resp, err := f.call(tc.user, "tenant_a", proto.Clone(template).(*milvuspb.ManualCompactionRequest))
				if !tc.allowed {
					require.Equal(t, codes.PermissionDenied, status.Code(err))
					require.Empty(t, f.coord.compacted, "a denied request must not reach the coordinator")
					return
				}
				require.NoError(t, err)
				require.NoError(t, merr.Error(resp.GetStatus()))
				require.Len(t, f.coord.compacted, 1)
				want := proto.Clone(template).(*milvuspb.ManualCompactionRequest)
				want.DbName = "tenant_a" // filled from the connection
				assert.True(t, proto.Equal(want, f.coord.compacted[0]), "authorization must not rewrite the request")
			})
		}
	}
}

func TestManualCompactionWithoutCollectionWhenAuthorizationDisabled(t *testing.T) {
	f := newManualCompactionFixture(t)
	require.NoError(t, Params.Save(Params.CommonCfg.AuthorizationEnabled.Key, "false"))
	resp, err := f.call("no_roles", "tenant_a", &milvuspb.ManualCompactionRequest{})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Len(t, f.coord.compacted, 1)
	resp, err = f.call("no_roles", "tenant_a", &milvuspb.ManualCompactionRequest{CollectionID: 41})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Equal(t, int64(41), f.coord.compacted[0].GetCollectionID())
}

func TestManualCompactionByNameKeepsNameAuthorization(t *testing.T) {
	f := newManualCompactionFixture(t)
	f.grant(t, compactionGrant{"tenant_a", "records", compactAction})
	// The handler compacts the named collection and ignores the ID, so the
	// name is what gets authorized.
	resp, err := f.call("reader", "tenant_a", &milvuspb.ManualCompactionRequest{CollectionName: "records", CollectionID: 41})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Len(t, f.coord.compacted, 1)
	assert.Equal(t, int64(43), f.coord.compacted[0].GetCollectionID())

	_, err = f.call("reader", "tenant_a", &milvuspb.ManualCompactionRequest{DbName: "tenant_b", CollectionName: "records"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	assert.Contains(t, err.Error(), "tenant_b", "a by-name denial keeps its existing message")
	require.Empty(t, f.coord.compacted)
}
