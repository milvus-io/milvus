package queryclient

import (
	"context"
	"strconv"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	querynode "github.com/milvus-io/milvus/internal/querynodev2/client/handler"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

// StandaloneConfig contains shared cluster handles borrowed for the client's lifetime.
type StandaloneConfig struct {
	Config
	EtcdClient     *clientv3.Client
	MixCoordClient types.MixCoordClient
	WALAccesser    streaming.WALAccesser
}
type standaloneOptions struct {
	Dependencies
	hookSupplied     bool
	autoLoadSupplied bool
}
type StandaloneOption func(*standaloneOptions)

func WithMetadataProvider(p MetadataProvider) StandaloneOption {
	return func(o *standaloneOptions) { o.Metadata = p }
}

func WithTimestampAllocator(a TimestampAllocator) StandaloneOption {
	return func(o *standaloneOptions) { o.TimestampAllocator = a }
}

func WithAutoLoadPolicy(p AutoLoadPolicy) StandaloneOption {
	return func(o *standaloneOptions) { o.AutoLoad = p; o.autoLoadSupplied = true }
}

func WithQueryHook(h optimizers.QueryHook) StandaloneOption {
	return func(o *standaloneOptions) { o.QueryHook = h; o.hookSupplied = true }
}

func WithObserver(obs QueryObserver) StandaloneOption {
	return func(o *standaloneOptions) { o.Observer = obs }
}

var nextWatcherID atomic.Uint64

func NewStandaloneClient(cfg StandaloneConfig, opts ...StandaloneOption) (ViewQueryClient, error) {
	client, err := newStandaloneClient(cfg, opts...)
	if err != nil {
		return nil, err
	}
	return client, nil
}

func newStandaloneClient(cfg StandaloneConfig, opts ...StandaloneOption) (*viewQueryClientImpl, error) {
	if cfg.EtcdClient == nil || cfg.MixCoordClient == nil || cfg.WALAccesser == nil {
		return nil, merr.WrapErrServiceInternalMsg("standalone query client requires etcd, MixCoord and WAL handles")
	}
	var o standaloneOptions
	for _, opt := range opts {
		opt(&o)
	}
	plan := cfg.WALAccesser.QueryViewClient()
	if plan == nil {
		return nil, merr.WrapErrServiceInternalMsg("WAL has no QueryView client")
	}
	o.QueryPlanClient = plan
	o.AnalyzerClient = cfg.WALAccesser.AnalyzerClient()
	o.LoadInfoClient = cfg.MixCoordClient
	var metadata *clusterMetadata
	if o.Metadata == nil {
		schemas := cfg.WALAccesser.SchemaClient()
		if schemas == nil {
			return nil, merr.WrapErrServiceInternalMsg("WAL has no schema client")
		}
		metadata = newClusterMetadata(cfg.MixCoordClient, cfg.WALAccesser)
		o.Metadata = metadata
	}
	coord := coordinatorReads{cfg.MixCoordClient, cfg.NodeID}
	if o.TimestampAllocator == nil {
		o.TimestampAllocator = coord
	}
	if !o.autoLoadSupplied {
		o.AutoLoad = coord
	}

	var stopHook func()
	if !o.hookSupplied {
		hook, err := optimizers.LoadQueryHook()
		if err == nil && hook != nil {
			err = optimizers.InitQueryHook(hook)
		}
		if err != nil && paramtable.Get().AutoIndexConfig.Enable.GetAsBool() {
			return nil, err
		}
		if err == nil && hook != nil {
			o.QueryHook = hook
			stopHook = optimizers.WatchQueryHook(context.Background(), hook, "standaloneQueryView-"+strconv.FormatUint(nextWatcherID.Add(1), 10))
		}
	}
	qn := querynode.NewClient(cfg.EtcdClient)
	release := func() {
		qn.Close()
		if stopHook != nil {
			stopHook()
		}
		if metadata != nil {
			metadata.clear()
		}
	}
	o.QueryServiceClient = NewCompositeViewQueryServiceClient(plan, qn.QueryViewClient())
	client, err := newViewQueryClient(cfg.Config, o.Dependencies)
	if err != nil {
		release()
		return nil, err
	}
	client.release = release
	return client, nil
}

type coordinatorReads struct {
	mix    types.MixCoordClient
	nodeID int64
}

func (c coordinatorReads) AllocOne(ctx context.Context) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rsp, err := c.mix.AllocTimestamp(ctx, &rootcoordpb.AllocTimestampRequest{
		Base:  commonpbutil.NewMsgBase(commonpbutil.WithSourceID(c.nodeID), commonpbutil.WithMsgType(commonpb.MsgType_RequestTSO)),
		Count: 1,
	})
	if err := merr.CheckRPCCall(rsp, err); err != nil {
		return 0, err
	}
	if rsp.GetCount() != 1 {
		return 0, merr.WrapErrServiceInternalMsg("expected one allocated timestamp, got %d", rsp.GetCount())
	}
	return rsp.GetTimestamp(), nil
}

func (coordinatorReads) Enabled() bool { return paramtable.Get().ProxyCfg.EnableAutoLoad.GetAsBool() }

func (c coordinatorReads) EnsureCollectionReady(ctx context.Context, meta *CollectionMeta) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, paramtable.Get().QueryCoordCfg.LoadTimeoutSeconds.GetAsDuration(time.Second))
	defer cancel()
	status, err := c.mix.EnsureCollectionReady(ctx, &querypb.EnsureCollectionReadyRequest{
		CollectionID:      meta.CollectionID,
		ExpectedVchannels: meta.VChannels,
	})
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	return status.GetExtraInfo()[stage.ReadinessPathKey], merr.CheckRPCCall(status, err)
}
