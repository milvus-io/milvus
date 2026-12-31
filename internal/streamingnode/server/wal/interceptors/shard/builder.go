package shard

import (
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

func NewInterceptorBuilder() interceptors.InterceptorBuilder {
	return &interceptorBuilder{}
}

type interceptorBuilder struct{}

func (b *interceptorBuilder) Build(param *interceptors.InterceptorBuildParam) interceptors.Interceptor {
	pkIndex := newPKIndexAdapter(param)
	if param != nil {
		// Builders run in chain order; the lock interceptor reads SplitAdmission
		// and PKIndexGuard at append time under the VChannel lock.
		if param.ShardManager != nil {
			param.SplitAdmission = func(msg message.MutableMessage) error {
				if funcutil.IsControlChannel(msg.VChannel()) {
					return nil
				}
				return splitstate.ValidateAdmission(msg, param.ShardManager.SplitState(msg.VChannel()))
			}
		}
		if pkIndex != nil {
			param.PKIndexGuard = pkIndex
		}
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
