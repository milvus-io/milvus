package qnview

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

func TestQueryViewIndexCachePolicyUsesSelectedDefinition(t *testing.T) {
	field := &schemapb.FieldSchema{FieldID: 100, DataType: schemapb.DataType_FloatVector}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{field},
		Properties: []*commonpb.KeyValuePair{
			{Key: common.EvictableVectorIndexKey, Value: "true"},
			{Key: common.WarmupVectorIndexKey, Value: "sync"},
		},
	}
	legacy := []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "true"}}
	explicit := &indexpb.IndexInfo{
		IndexID: 5, FieldID: field.FieldID,
		UserIndexParams: []*commonpb.KeyValuePair{{Key: common.ParamsKey, Value: `{"evictable":false}`}},
	}
	inherited := &indexpb.IndexInfo{IndexID: 6, FieldID: field.FieldID}
	indexes := []*querypb.FieldIndexInfo{
		{IndexID: 5, FieldID: field.FieldID, IndexParams: common.CloneKeyValuePairs(legacy)},
		{IndexID: 6, FieldID: field.FieldID},
	}
	policies := queryViewIndexCachePolicies([]*indexpb.IndexInfo{explicit, inherited}, schema)
	applyQueryViewIndexCachePolicy(indexes, policies)
	local := &querypb.FieldIndexInfo{IndexID: 6, FieldID: field.FieldID, IndexParams: []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "false"}, {Key: common.WarmupKey, Value: "disable"}}}
	applyQueryViewIndexCachePolicy([]*querypb.FieldIndexInfo{local}, policies)
	require.Equal(t, map[string]string{common.EvictableKey: "false", common.WarmupKey: "disable"}, funcutil.KeyValuePair2Map(local.IndexParams))
	require.Equal(t, map[string]string{common.EvictableKey: "false", common.WarmupKey: "sync"}, funcutil.KeyValuePair2Map(indexes[0].GetIndexParams()))
	require.Equal(t, map[string]string{common.EvictableKey: "true", common.WarmupKey: "sync"}, funcutil.KeyValuePair2Map(indexes[1].GetIndexParams()))
	require.Equal(t, "true", legacy[0].GetValue())
}
