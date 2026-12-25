package proxy

import (
	"context"
	"strings"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v2/milvuspb"
	"github.com/milvus-io/milvus/internal/proxy/privilege"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v2/util"
	"github.com/milvus-io/milvus/pkg/v2/util/crypto"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

// validAuth validates the authentication
func TestValidAuth(t *testing.T) {
	validAuth := func(ctx context.Context, authorization []string) bool {
		if len(authorization) < 1 {
			return false
		}
		token := authorization[0]
		rawToken, _ := crypto.Base64Decode(token)
		username, password := parseMD(rawToken)
		if username == "" || password == "" {
			return false
		}
		return passwordVerify(ctx, username, password, privilege.GetPrivilegeCache())
	}

	ctx := context.Background()
	// no metadata
	res := validAuth(ctx, nil)
	assert.False(t, res)
	// illegal metadata
	res = validAuth(ctx, []string{"xxx"})
	assert.False(t, res)
	// normal metadata
	mix := &MockMixCoordClientInterface{}
	err := InitMetaCache(ctx, mix)
	assert.NoError(t, err)
	res = validAuth(ctx, []string{crypto.Base64Encode("mockUser:mockPass")})
	assert.True(t, res)

	res = validAuth(ctx, []string{crypto.Base64Encode("mock")})
	assert.False(t, res)
}

func TestAuthenticationInterceptor(t *testing.T) {
	ctx := context.Background()
	paramtable.Get().Save(Params.CommonCfg.AuthorizationEnabled.Key, "true") // mock authorization is turned on
	defer paramtable.Get().Reset(Params.CommonCfg.AuthorizationEnabled.Key)  // mock authorization is turned on
	// no metadata
	_, err := AuthenticationInterceptor(ctx)
	assert.Error(t, err)
	// mock metacache
	queryCoord := &MockMixCoordClientInterface{}
	err = InitMetaCache(ctx, queryCoord)
	assert.NoError(t, err)
	// with invalid metadata
	md := metadata.Pairs("xxx", "yyy")
	ctx = metadata.NewIncomingContext(ctx, md)
	_, err = AuthenticationInterceptor(ctx)
	assert.Error(t, err)
	// with valid username/password
	md = metadata.Pairs(util.HeaderAuthorize, crypto.Base64Encode("mockUser:mockPass"))
	ctx = metadata.NewIncomingContext(ctx, md)
	_, err = AuthenticationInterceptor(ctx)
	assert.NoError(t, err)

	{
		// wrong authorization style
		md = metadata.Pairs(util.HeaderAuthorize, "123456")
		ctx = metadata.NewIncomingContext(ctx, md)
		_, err = AuthenticationInterceptor(ctx)
		assert.Error(t, err)
	}

	{
		// invalid user
		md = metadata.Pairs(util.HeaderAuthorize, crypto.Base64Encode("mockUser2:mockPass"))
		ctx = metadata.NewIncomingContext(ctx, md)
		_, err = AuthenticationInterceptor(ctx)
		assert.Error(t, err)
	}

	{
		// default hook
		md = metadata.Pairs(util.HeaderAuthorize, crypto.Base64Encode("mockapikey"))
		ctx = metadata.NewIncomingContext(ctx, md)
		_, err = AuthenticationInterceptor(ctx)
		assert.Error(t, err)
	}

	{
		// verify apikey error
		hookutil.SetMockAPIHook("", errors.New("err"))
		md = metadata.Pairs(util.HeaderAuthorize, crypto.Base64Encode("mockapikey"))
		ctx = metadata.NewIncomingContext(ctx, md)
		_, err = AuthenticationInterceptor(ctx)
		assert.Error(t, err)
	}

	{
		hookutil.SetMockAPIHook("mockUser", nil)
		md = metadata.Pairs(util.HeaderAuthorize, crypto.Base64Encode("mockapikey"))
		ctx = metadata.NewIncomingContext(ctx, md)
		authCtx, err := AuthenticationInterceptor(ctx)
		assert.NoError(t, err)
		md, ok := metadata.FromIncomingContext(authCtx)
		assert.True(t, ok)
		authStrArr := md[strings.ToLower(util.HeaderAuthorize)]
		token := authStrArr[0]
		rawToken, err := crypto.Base64Decode(token)
		assert.NoError(t, err)
		user, _ := parseMD(rawToken)
		assert.Equal(t, "mockUser", user)
	}
	hookutil.SetTestHook(hookutil.DefaultHook{})
}

// streamForAuth is a minimal ServerStream carrying only the context the
// interceptor reads.
type streamForAuth struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *streamForAuth) Context() context.Context { return s.ctx }

type authReportExtension struct {
	hookutil.DefaultExtension
	contexts []context.Context
}

func (e *authReportExtension) ReportAction(ctx context.Context, _ interface{}, _ interface{}, _ error, _ string, action string) error {
	if action == hookutil.ActionAuthorize {
		e.contexts = append(e.contexts, ctx)
	}
	return nil
}

// The report of a refused credential carries the request context: it is where
// the hook extension reads the claimed user and the peer address from. An empty
// context leaves the audit record of a failed login without either.
func TestGrpcAuthFailureIsReportedWithRequestContext(t *testing.T) {
	original := hookutil.GetExtension()
	t.Cleanup(func() { hookutil.SetTestExtension(original) })
	extension := &authReportExtension{}
	hookutil.SetTestExtension(extension)

	refuse := func(ctx context.Context) (context.Context, error) {
		return nil, status.Error(codes.Unauthenticated, "no")
	}
	requestCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "YWxpY2U6d3Jvbmc="))

	_, err := GrpcAuthInterceptor(refuse)(requestCtx, &milvuspb.SearchRequest{},
		&grpc.UnaryServerInfo{FullMethod: "/milvus.proto.milvus.MilvusService/Search"},
		func(context.Context, any) (any, error) { return nil, nil })
	assert.Error(t, err)

	err = GrpcAuthStreamInterceptor(refuse)(struct{}{}, &streamForAuth{ctx: requestCtx},
		&grpc.StreamServerInfo{FullMethod: "/milvus.proto.milvus.MilvusService/CreateReplicateStream"},
		func(any, grpc.ServerStream) error { return nil })
	assert.Error(t, err)

	require.Len(t, extension.contexts, 2)
	for _, reported := range extension.contexts {
		md, ok := metadata.FromIncomingContext(reported)
		require.True(t, ok)
		assert.Equal(t, []string{"YWxpY2U6d3Jvbmc="}, md.Get("authorization"))
	}
}
