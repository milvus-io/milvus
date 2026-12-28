package shard

import (
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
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
	shardInterceptor.initOpTable()
	return shardInterceptor
}
