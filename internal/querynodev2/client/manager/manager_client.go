package manager

import (
	"context"
	"time"

	"github.com/blang/semver/v4"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/discoverer"
	streamingserviceinterceptor "github.com/milvus-io/milvus/internal/util/streamingutil/service/interceptor"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/lazygrpc"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/tracer"
	"github.com/milvus-io/milvus/pkg/v3/util/interceptor"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ManagerClient provides service discovery and gRPC connections to QueryNodes.
// It wraps etcd session service discovery, following the same pattern as
// StreamingNode's ManagerClient.
type ManagerClient interface {
	// RegisterQueryNodeListener waits for discovery, then atomically replays and subscribes.
	// Callbacks must not re-enter the client or perform I/O.
	RegisterQueryNodeListener(context.Context, func(int64, *NodeInfo)) (func(), error)

	// RegisterNodeChangedNotifier registers a callback for QueryNode membership changes.
	// The notifier must be non-blocking.
	RegisterNodeChangedNotifier(notifier func())

	// GetAllQueryNodes fetches all discovered QueryNode info.
	// The result is fetched from service discovery, so there's no RPC call.
	GetAllQueryNodes(ctx context.Context) (map[int64]*NodeInfo, error)

	// CreateViewSyncClient returns a ViewSyncServiceClient routed to the given QueryNode.
	CreateViewSyncClient(ctx context.Context, queryNodeID int64) (viewpb.ViewSyncServiceClient, error)

	// Close closes the manager client and releases resources.
	Close()
}

// NodeInfo is the basic QueryNode identity discovered from session service discovery.
type NodeInfo struct {
	ServerID     int64
	LeaseID      int64
	Address      string
	Stopping     bool
	ServerLabels map[string]string
}

const workerVersionRange = ">=2.6.0-dev"

var supportsWorker = semver.MustParseRange(workerVersionRange)

// IsWorkerSession applies the same version and embedding rules as discovery
// to QueryCoord's raw session. Stopping workers may still serve an UpView.
func IsWorkerSession(s *sessionutil.Session) bool {
	return s.ServerName == typeutil.QueryNodeRole && supportsWorker(s.Version) && isQueryableQueryNodeSession(&s.SessionRaw)
}

// NewManagerClient creates a new QueryNode manager client using etcd session discovery.
func NewManagerClient(etcdCli *clientv3.Client) ManagerClient {
	role := sessionutil.GetSessionPrefixByRole(typeutil.QueryNodeRole)
	rb := resolver.NewSessionBuilder(
		etcdCli,
		discoverer.OptSDPrefix(role),
		discoverer.OptSDVersionRange(workerVersionRange),
		discoverer.OptSDSessionFilter(isQueryableQueryNodeSession),
	)
	dialTimeout := paramtable.Get().QueryNodeGrpcClientCfg.DialTimeout.GetAsDuration(time.Millisecond)
	dialOptions := getDialOptions(rb)
	conn := lazygrpc.NewConn(func(ctx context.Context) (*grpc.ClientConn, error) {
		ctx, cancel := context.WithTimeout(ctx, dialTimeout)
		defer cancel()
		return grpc.DialContext(
			ctx,
			resolver.SessionResolverScheme+":///"+typeutil.QueryNodeRole,
			dialOptions...,
		)
	})
	return &managerClientImpl{
		lifetime: typeutil.NewLifetime(),
		stopped:  make(chan struct{}),
		rb:       rb,
		service:  lazygrpc.WithServiceCreator(conn, viewpb.NewViewSyncServiceClient),
	}
}

func isQueryableQueryNodeSession(session *sessionutil.SessionRaw) bool {
	if session == nil {
		return false
	}
	labels := session.GetServerLabel()
	return labels[sessionutil.LabelStreamingNodeEmbeddedQueryNode] != "1" &&
		labels[sessionutil.LegacyLabelStreamingNodeEmbeddedQueryNode] != "1"
}

// getDialOptions returns grpc dial options.
func getDialOptions(rb resolver.Builder) []grpc.DialOption {
	cfg := &paramtable.Get().QueryNodeGrpcClientCfg
	tlsCfg := &paramtable.Get().InternalTLSCfg
	retryPolicy := cfg.GetDefaultRetryPolicy()
	retryPolicy["retryableStatusCodes"] = []string{"UNAVAILABLE"}
	defaultServiceConfig := map[string]interface{}{
		"loadBalancingConfig": []map[string]interface{}{
			{picker.ServerIDPickerBalancerName: map[string]interface{}{}},
		},
		"methodConfig": []map[string]interface{}{
			{
				"name": []map[string]string{
					{"service": "milvus.proto.view.ViewSyncService"},
				},
				"waitForReady": true,
				"retryPolicy":  retryPolicy,
			},
		},
	}
	defaultServiceConfigJSON, err := json.Marshal(defaultServiceConfig)
	if err != nil {
		panic(err)
	}
	creds, err := tlsCfg.GetClientCreds(context.Background())
	if err != nil {
		panic(err)
	}
	dialOptions := cfg.GetDialOptionsFromConfig()
	dialOptions = append(dialOptions,
		grpc.WithBlock(),
		grpc.WithResolvers(rb),
		grpc.WithTransportCredentials(creds),
		grpc.WithChainUnaryInterceptor(
			otelgrpc.UnaryClientInterceptor(tracer.GetInterceptorOpts()...),
			interceptor.ClusterInjectionUnaryClientInterceptor(),
			streamingserviceinterceptor.NewServiceUnaryClientInterceptor(typeutil.QueryNodeRole),
		),
		grpc.WithChainStreamInterceptor(
			otelgrpc.StreamClientInterceptor(tracer.GetInterceptorOpts()...),
			interceptor.ClusterInjectionStreamClientInterceptor(),
			streamingserviceinterceptor.NewServiceStreamClientInterceptor(typeutil.QueryNodeRole),
		),
		grpc.WithReturnConnectionError(),
		grpc.WithDefaultServiceConfig(string(defaultServiceConfigJSON)),
	)
	return dialOptions
}
