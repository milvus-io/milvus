package queryclient

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const defaultMaxRetries = 3

type ViewQueryClientConfig struct {
	ReplicaSelection func() ReplicaSelectionConfig
	QueryHook        optimizers.QueryHook
	LoadInfoClient   LoadInfoClient
	MaxRetries       int
}

type viewQueryClientImpl struct {
	cfg          Config
	deps         Dependencies
	legacyClient *legacyClient
	closeOnce    sync.Once
	release      func()
}

func NewViewQueryClient(cfg Config, deps Dependencies) (ViewQueryClient, error) {
	client, err := newViewQueryClient(cfg, deps)
	if err != nil {
		return nil, err
	}
	return client, nil
}

func newViewQueryClient(cfg Config, deps Dependencies) (*viewQueryClientImpl, error) {
	switch {
	case deps.Metadata == nil:
		return nil, merr.WrapErrServiceInternalMsg("missing MetadataProvider")
	case deps.TimestampAllocator == nil:
		return nil, merr.WrapErrServiceInternalMsg("missing TimestampAllocator")
	case deps.QueryPlanClient == nil:
		return nil, merr.WrapErrServiceInternalMsg("missing QueryPlanClient")
	case deps.QueryServiceClient == nil:
		return nil, merr.WrapErrServiceInternalMsg("missing ViewQueryServiceClient")
	case deps.LoadInfoClient == nil:
		return nil, merr.WrapErrServiceInternalMsg("missing LoadInfoClient")
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = defaultMaxRetries
	}
	if cfg.MaxViewRefreshes <= 0 {
		cfg.MaxViewRefreshes = 3
	}
	if cfg.RuntimeConfig == nil {
		defaults := CurrentRuntimeConfig()
		cfg.RuntimeConfig = func() RuntimeConfig { return defaults }
	}
	if deps.ShardResolver == nil {
		deps.ShardResolver = metadataResolver{deps.Metadata}
	}
	legacy := newLegacyClient(ViewQueryClientConfig{
		ReplicaSelection: func() ReplicaSelectionConfig { return cfg.RuntimeConfig().ReplicaSelection },
		MaxRetries:       cfg.MaxRetries,
		QueryHook:        deps.QueryHook,
		LoadInfoClient:   deps.LoadInfoClient,
	}, deps.QueryPlanClient, deps.QueryServiceClient, deps.ShardResolver)
	return &viewQueryClientImpl{
		cfg:          cfg,
		deps:         deps,
		legacyClient: legacy,
	}, nil
}

// CurrentRuntimeConfig samples the host's live query settings.
func CurrentRuntimeConfig() RuntimeConfig {
	p := paramtable.Get()
	return RuntimeConfig{
		ReplicaSelection: ReplicaSelectionConfig{
			LatencyWeighted: p.ProxyCfg.ReplicaSelectionPolicy.GetValue() == "latency_weighted",
			Decay:           p.ProxyCfg.LatencyWeightedDecay.GetAsDurationByParse(),
			MinShare:        p.ProxyCfg.LatencyWeightedMinShare.GetAsFloat(),
			HedgeEnabled:    p.ProxyCfg.HedgingEnabled.GetAsBool(),
			HedgeMinDelay:   p.ProxyCfg.HedgingMinDelay.GetAsDurationByParse(),
		},
		EnableReduceStream:     p.ProxyCfg.EnableReduceStream.GetAsBool(),
		ReduceStreamChunkBytes: p.ProxyCfg.ReduceStreamChunkBytes.GetAsInt(),
		EnableResultLimitCheck: p.AutoIndexConfig.EnableResultLimitCheck.GetAsBool(),
		PartitionNameRegexp:    p.ProxyCfg.PartitionNameRegexp.GetAsBool(),
		MustUsePartitionKey:    p.ProxyCfg.MustUsePartitionKey.GetAsBool(),
		UseLoonFFI:             p.CommonCfg.UseLoonFFI.GetAsBool(),
		TopKLimit:              p.QuotaConfig.TopKLimit.GetAsInt64(),
		LargeTopKLimit:         p.QuotaConfig.LargeTopKLimit.GetAsInt64(),
		MaxOutputSize:          p.QuotaConfig.MaxOutputSize.GetAsInt64(),
	}
}

type metadataResolver struct{ MetadataProvider }

func (r metadataResolver) ResolveVChannels(ctx context.Context, id int64) ([]string, error) {
	m, err := r.GetCollectionMeta(ctx, "", "", id)
	if err != nil {
		return nil, err
	}
	return m.VChannels, nil
}

func (c *viewQueryClientImpl) Legacy() LegacyClient { return c.legacyClient }

func (c *viewQueryClientImpl) Close() {
	c.closeOnce.Do(func() {
		c.legacyClient.shardClient.replicas.Close()
		if c.release != nil {
			c.release()
		}
	})
}

func (c *viewQueryClientImpl) Statistics(ctx context.Context, req *StatisticsRequest) (*StatisticsResponse, error) {
	if req == nil {
		return nil, merr.WrapErrParameterMissingMsg("statistics request")
	}
	n, err := c.legacyClient.Statistics(ctx, req.CollectionID, &viewpb.StatisticsRequest{PartitionIds: req.PartitionIDs}, req.BarrierMVCC)
	if err != nil {
		return nil, err
	}
	return &StatisticsResponse{RowCount: n}, nil
}
