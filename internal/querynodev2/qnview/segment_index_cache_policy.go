package qnview

import (
	"slices"
	"strconv"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// applyQueryViewIndexCachePolicy updates private segment metadata before resource
// reservation, physical loading, and staged read-state preparation use it.
func applyQueryViewIndexCachePolicy(indexes []*querypb.FieldIndexInfo, selected map[int64]*indexpb.IndexInfo, schema *schemapb.CollectionSchema) {
	for _, index := range indexes {
		field := typeutil.GetFieldByID(schema, index.GetFieldID())
		if field == nil {
			continue
		}
		warmupKey, evictableKey := common.WarmupScalarIndexKey, common.EvictableScalarIndexKey
		if typeutil.IsVectorType(field.GetDataType()) {
			warmupKey, evictableKey = common.WarmupVectorIndexKey, common.EvictableVectorIndexKey
		}
		if _, explicit := common.GetWarmupPolicy(index.GetIndexParams()...); !explicit {
			if warmup, ok := common.GetWarmupPolicyByKey(warmupKey, schema.GetProperties()...); ok {
				index.IndexParams = append(index.IndexParams, &commonpb.KeyValuePair{Key: common.WarmupKey, Value: warmup})
			}
		}

		definition := selected[index.GetIndexID()]
		current, hasCurrent := common.IsEvictableEnabled(index.GetIndexParams()...)
		userParams := definition.GetUserIndexParams()
		evictable, explicit := common.IsEvictableEnabled(userParams...)
		if slices.ContainsFunc(userParams, func(kv *commonpb.KeyValuePair) bool {
			return kv.GetKey() == common.ParamsKey
		}) {
			if params, err := indexparamcheck.ExpandIndexParams(userParams); err == nil {
				if value, ok := params[common.EvictableKey]; ok {
					evictable, explicit = common.IsEvictableValueEnabled(value), true
				}
			}
		}
		if !explicit && hasCurrent {
			continue
		}
		if !explicit {
			evictable, explicit = common.IsEvictableEnabled(definition.GetIndexParams()...)
		}
		if !explicit {
			evictable, explicit = common.GetEvictableByKey(evictableKey, schema.GetProperties()...)
		}
		if explicit && (!hasCurrent || current != evictable) {
			index.IndexParams = slices.DeleteFunc(index.IndexParams, func(kv *commonpb.KeyValuePair) bool {
				return kv.GetKey() == common.EvictableKey
			})
			index.IndexParams = append(index.IndexParams, &commonpb.KeyValuePair{Key: common.EvictableKey, Value: strconv.FormatBool(evictable)})
		}
	}
}
