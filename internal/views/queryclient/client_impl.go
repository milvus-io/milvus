package queryclient

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const defaultMaxRetries = 3

type viewQueryClientImpl struct {
	cfg         Config
	deps        Dependencies
	shardClient *shardViewQueryClient
	closeOnce   sync.Once
	release     func()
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
	shards := newShardViewQueryClient(cfg.MaxRetries, deps.QueryPlanClient, deps.QueryServiceClient)
	shards.queryHook = deps.QueryHook
	shards.selectionConfig = func() ReplicaSelectionConfig { return cfg.RuntimeConfig().ReplicaSelection }
	shards.loadChecks = newCollectionLoadChecks(deps.LoadInfoClient)
	return &viewQueryClientImpl{cfg: cfg, deps: deps, shardClient: shards}, nil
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

func (c *viewQueryClientImpl) Close() {
	c.closeOnce.Do(func() {
		c.shardClient.replicas.Close()
		if c.release != nil {
			c.release()
		}
	})
}
