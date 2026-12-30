package httpserver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/proxy"
	"github.com/milvus-io/milvus/internal/util/ddlrequest"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestDDLV1DropRequiresAuthorizationBeforeLookup(t *testing.T) {
	paramtable.Init()
	auth := &paramtable.Get().CommonCfg.AuthorizationEnabled
	previous := auth.SwapTempValue("true")
	defer auth.SwapTempValue(previous)
	// Leave the Proxy nil so the test fails if the handler tries a receipt
	// lookup or any database or collection check before authorization.
	router := gin.New()
	router.Use(IdempotencyKeyHandlerFunc, func(c *gin.Context) { c.Set(ContextUsername, "") })
	NewHandlersV1(nil).RegisterRoutesToV1(router.Group(URIPrefixV1))
	req := httptest.NewRequest(http.MethodPost, versional(VectorCollectionsDropPath), strings.NewReader(`{"dbName":"gone","collectionName":"books"}`))
	req.Header.Set(HTTPHeaderIdempotencyKey, "drop")
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, req)
	require.Equal(t, http.StatusUnauthorized, recorder.Code)
}

func TestDDLRESTDatabaseScope(t *testing.T) {
	key := func(db, method, rpc string, req any) string {
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(util.HeaderDBName, db, util.HeaderIdempotencyKey, "same"))
		out, err := ddlrequest.Outgoing(ddlrequest.Ingress(ctx, method, req), rpc, nil, true)
		require.NoError(t, err)
		md, _ := metadata.FromOutgoingContext(out)
		id, _, err := ddlrequest.Incoming(metadata.NewIncomingContext(ctx, md))
		require.NoError(t, err)
		require.True(t, id.Valid())
		return id.Key
	}
	create := func(db string) string {
		return key("default", "v1/CreateCollection", rootcoordpb.RootCoord_CreateCollection_FullMethodName, CreateCollectionReq{DbName: db})
	}
	drop := func(db string) string {
		return key("default", "v1/DropCollection", rootcoordpb.RootCoord_DropCollection_FullMethodName, DropCollectionReq{DbName: db})
	}
	require.NotEqual(t, create("a"), create("b"))
	require.NotEqual(t, drop("a"), drop("b"))
	role := &DropRoleReq{RoleName: "reader"}
	const rpc = rootcoordpb.RootCoord_DropRole_FullMethodName
	require.Equal(t, key("a", "v2/DropRole", rpc, role), key("b", "v2/DropRole", rpc, role))
}

func TestDDLRESTRestoreDestination(t *testing.T) {
	paramtable.Init()
	var call context.Context
	var restore *milvuspb.RestoreSnapshotRequest
	defer mockey.Mock(CheckLimiter).Return(nil, nil).Build().UnPatch()
	defer mockey.Mock((*proxy.Proxy).RestoreSnapshot).To(func(_ *proxy.Proxy, ctx context.Context, req *milvuspb.RestoreSnapshotRequest) (*milvuspb.RestoreSnapshotResponse, error) {
		call, restore = ctx, req
		return &milvuspb.RestoreSnapshotResponse{Status: merr.Success(), JobId: 12}, nil
	}).Build().UnPatch()
	router := initHTTPServerV2(&proxy.Proxy{}, false)
	run := func(db, explicit, want string) ddlrequest.Identity {
		call, restore = nil, nil
		body := `{"sourceDbName":"archive","sourceCollectionName":"books","targetCollectionName":"new_books","snapshotName":"snapshot"` + explicit + `}`
		req := httptest.NewRequest(http.MethodPost, versionalV2(SnapshotCategory, RestoreAction), strings.NewReader(body))
		req.Header.Set(HTTPHeaderDBName, db)
		req.Header.Set(HTTPHeaderIdempotencyKey, "restore")
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, req)
		require.Equal(t, http.StatusOK, recorder.Code)
		require.Equal(t, "archive", restore.GetDbName(), recorder.Body.String())
		require.Equal(t, want, restore.GetTargetDbName())
		out, err := ddlrequest.Outgoing(call, datapb.DataCoord_RestoreSnapshot_FullMethodName, &datapb.RestoreSnapshotRequest{
			SourceCollectionId: 21, TargetDbName: restore.GetTargetDbName(), TargetCollectionName: restore.GetTargetCollectionName(),
		}, true)
		require.NoError(t, err)
		md, _ := metadata.FromOutgoingContext(out)
		id, _, err := ddlrequest.Incoming(metadata.NewIncomingContext(call, md))
		require.NoError(t, err)
		require.True(t, id.Valid())
		return id
	}
	a := run("a", "", "a")
	b := run("b", "", "b")
	require.Equal(t, a.Key, b.Key)
	require.NotEqual(t, a.Digest, b.Digest)
	require.Equal(t, a, run("b", `,"targetDbName":"a"`, "a"))
	require.Equal(t, run("", "", "default"), run("default", "", "default"))
}

func TestDDLRESTIdentity(t *testing.T) {
	identity := func(ctx context.Context) ddlrequest.Identity {
		out, err := ddlrequest.Outgoing(ctx, datapb.DataCoord_CreateIndex_FullMethodName, nil, true)
		require.NoError(t, err)
		md, _ := metadata.FromOutgoingContext(out)
		id, _, err := ddlrequest.Incoming(metadata.NewIncomingContext(ctx, md))
		require.NoError(t, err)
		return id
	}
	var steps []ddlrequest.Identity
	defer mockey.Mock(CheckLimiter).Return(nil, nil).Build().UnPatch()
	defer mockey.Mock((*proxy.Proxy).CreateIndex).To(func(_ *proxy.Proxy, ctx context.Context, _ *milvuspb.CreateIndexRequest) (*commonpb.Status, error) {
		id := identity(ctx)
		require.True(t, id.Valid())
		require.Equal(t, id, identity(ctx))
		steps = append(steps, id)
		return merr.Success(), nil
	}).Build().UnPatch()
	handler := &HandlersV2{proxy: &proxy.Proxy{}}
	const route = "/v2/vectordb/indexes/create"
	router := gin.New()
	router.Use(IdempotencyKeyHandlerFunc)
	// Even a second definition of the same index must reach validation.
	req := &IndexParamReq{CollectionName: "c", IndexParams: []IndexParam{
		{FieldName: "a", IndexName: "v", MetricType: "L2"},
		{FieldName: "a", IndexName: "v", MetricType: "IP"},
	}}
	router.POST(route, func(c *gin.Context) {
		c.Set(ContextUsername, "alice")
		handleBoundRESTPost(c, req, handler.createIndex)
		steps = append(steps, identity(legacyDDLContext(c, "CreateIndex", &milvuspb.CreateIndexRequest{CollectionName: req.CollectionName})))
	})
	run := func(key string) []ddlrequest.Identity {
		steps = nil
		recorder := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, route, nil)
		if key != "" {
			r.Header.Set(HTTPHeaderIdempotencyKey, key)
		}
		router.ServeHTTP(recorder, r)
		require.Equal(t, http.StatusOK, recorder.Code)
		require.Len(t, steps, 3)
		require.True(t, steps[2].Valid())
		require.NotEqual(t, steps[0].Key, steps[1].Key)
		require.NotEqual(t, steps[0].Key, steps[2].Key)
		return steps
	}
	first := run("batch")
	require.Equal(t, first, run("batch"))
	require.NotEqual(t, run(""), run(""))
	req.CollectionName = "other"
	changed := run("batch")
	for i, id := range first {
		require.Equal(t, id.Key, changed[i].Key)
		require.NotEqual(t, id.Digest, changed[i].Digest)
	}
}
