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

// A view owns one schema and one set of index definitions. Only the
// segment's existing parameters need to be considered during preparation.
type indexCachePolicy struct {
	warmup       string
	evictable    bool
	hasEviction  bool
	userOverride bool
}

func queryViewIndexCachePolicies(definitions []*indexpb.IndexInfo, schema *schemapb.CollectionSchema) map[int64]indexCachePolicy {
	policies := make(map[int64]indexCachePolicy, len(definitions))
	for _, definition := range definitions {
		field := typeutil.GetFieldByID(schema, definition.GetFieldID())
		if field == nil {
			continue
		}
		warmupKey, evictionKey := common.WarmupScalarIndexKey, common.EvictableScalarIndexKey
		if typeutil.IsVectorType(field.GetDataType()) {
			warmupKey, evictionKey = common.WarmupVectorIndexKey, common.EvictableVectorIndexKey
		}
		var policy indexCachePolicy
		policy.warmup, _ = common.GetWarmupPolicyByKey(warmupKey, schema.GetProperties()...)
		userParams := definition.GetUserIndexParams()
		policy.evictable, policy.userOverride = common.IsEvictableEnabled(userParams...)
		if !policy.userOverride && slices.ContainsFunc(userParams, func(kv *commonpb.KeyValuePair) bool { return kv.GetKey() == common.ParamsKey }) {
			if params, err := indexparamcheck.ExpandIndexParams(userParams); err == nil {
				if value, ok := params[common.EvictableKey]; ok {
					policy.evictable, policy.userOverride = common.IsEvictableValueEnabled(value), true
				}
			}
		}
		policy.hasEviction = policy.userOverride
		if !policy.hasEviction {
			policy.evictable, policy.hasEviction = common.IsEvictableEnabled(definition.GetIndexParams()...)
		}
		if !policy.hasEviction {
			policy.evictable, policy.hasEviction = common.GetEvictableByKey(evictionKey, schema.GetProperties()...)
		}
		policies[definition.GetIndexID()] = policy
	}
	return policies
}

func applyQueryViewIndexCachePolicy(indexes []*querypb.FieldIndexInfo, policies map[int64]indexCachePolicy) {
	for _, index := range indexes {
		policy, ok := policies[index.GetIndexID()]
		if !ok {
			continue
		}
		if policy.warmup != "" {
			if _, explicit := common.GetWarmupPolicy(index.GetIndexParams()...); !explicit {
				index.IndexParams = append(index.IndexParams, &commonpb.KeyValuePair{Key: common.WarmupKey, Value: policy.warmup})
			}
		}
		if !policy.hasEviction {
			continue
		}
		current, hasCurrent := common.IsEvictableEnabled(index.GetIndexParams()...)
		if hasCurrent && (!policy.userOverride || current == policy.evictable) {
			continue
		}
		if hasCurrent {
			index.IndexParams = slices.DeleteFunc(index.IndexParams, func(kv *commonpb.KeyValuePair) bool { return kv.GetKey() == common.EvictableKey })
		}
		index.IndexParams = append(index.IndexParams, &commonpb.KeyValuePair{Key: common.EvictableKey, Value: strconv.FormatBool(policy.evictable)})
	}
}
