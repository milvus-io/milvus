package httpserver

import (
	"context"
	"net/http"
	"net/http/httptest"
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
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestDDLRESTIdentity(t *testing.T) {
	identity := func(ctx context.Context) ddlrequest.Identity {
		out, err := ddlrequest.Outgoing(ctx, datapb.DataCoord_CreateIndex_FullMethodName, nil, true)
		require.NoError(t, err)
		md, _ := metadata.FromOutgoingContext(out)
		id, err := ddlrequest.Incoming(metadata.NewIncomingContext(ctx, md))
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
