package shard

import (
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
)

func NewInterceptorBuilder() interceptors.InterceptorBuilder {
	return &interceptorBuilder{}
}

type interceptorBuilder struct{}

func (b *interceptorBuilder) Build(param *interceptors.InterceptorBuildParam) interceptors.Interceptor {
	pkIndex := newPKIndexAdapter(param)
	if pkIndex != nil && param != nil {
		// Builders run in chain order; the lock interceptor reads PKIndexGuard at append time.
		param.PKIndexGuard = pkIndex
	}
	shardInterceptor := &shardInterceptor{
		shardManager: param.ShardManager,
		pkIndex:      pkIndex,
	}
	if schemaProvider, ok := param.ShardManager.(collectionSchemaProvider); ok {
		for collectionID, schemaInfo := range schemaProvider.GetAllCollectionSchemaInfos() {
			shardInterceptor.allocFunctionRunners(collectionID, schemaInfo.VChannel, schemaInfo.Schema)
		}
	}
	if snapshot := param.InitialRecoverSnapshot; snapshot != nil && snapshot.WritePathRecovery != nil {
		for target, state := range snapshot.WritePathRecovery.VChannels {
			if mv := state.MaterializedView; mv != nil {
				src, err := messageutil.MaterializedViewChannel(target, mv.GetSourceCollectionId())
				if err != nil {
					panic(err)
				}
				shardInterceptor.bindTarget(src, target, state.CollectionID, mv.GetPartitioning().GetInheritSource())
			}
		}
	}
	param.MaterializedViewSource = func(channel string) string {
		if source, ok := shardInterceptor.sourceChannels.Load(channel); ok {
			return source.(string)
		}
		return ""
	}
	shardInterceptor.initOpTable()
	return shardInterceptor
}
