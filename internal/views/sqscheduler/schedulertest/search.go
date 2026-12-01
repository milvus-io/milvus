//go:build test && dynamic

package schedulertest

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func FloatANN(t *testing.T, value float32) *internalpb.SearchRequest {
	t.Helper()
	plan, err := proto.Marshal(&planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{
			FieldId: 101, VectorType: planpb.VectorType_FloatVector, PlaceholderTag: "$0",
			QueryInfo: &planpb.QueryInfo{Topk: 1, MetricType: "L2", SearchParams: "{}", RoundDecimal: -1},
		}},
		OutputFieldIds: []int64{100},
	})
	require.NoError(t, err)
	data, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{
		Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{typeutil.Float32ArrayToBytes([]float32{value, value})},
	}}})
	require.NoError(t, err)
	return &internalpb.SearchRequest{CollectionID: 1, DslType: commonpb.DslType_BoolExprV1, Topk: 1, Nq: 1, SerializedExprPlan: plan, PlaceholderGroup: data, OutputFieldsId: []int64{100}}
}

func VectorSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{Name: "batch", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}}},
		{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
	}}
}
