package frontend

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestQueryTimezoneRendering(t *testing.T) {
	stamp := time.Date(2025, 3, 25, 18, 3, 6, 12345000, time.UTC)
	column := &schemapb.FieldData{
		Type: schemapb.DataType_Timestamptz, FieldName: "datetime",
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{stamp.UnixMicro()}}}}},
	}
	fields := []string{"year", "month", "day", "hour", "minute", "second", "microsecond"}
	t.Run("extract projection", func(t *testing.T) {
		req := &QueryPlan{schema: mustNewSchemaInfo(testSchema()), queryParams: &queryParams{extractTimeFields: fields}, request: &milvuspb.QueryRequest{CollectionName: "dates"}, resolvedTimezoneStr: "Asia/Shanghai", retained: false}
		// The projection has been reduced already and is retained unmodified.
		in := &milvuspb.QueryResults{FieldsData: []*schemapb.FieldData{column}}
		out, err := req.Finalize(t.Context(), in)
		require.NoError(t, err)
		require.Equal(t, []int64{2025, 3, 26, 2, 3, 6, 12345}, out.FieldsData[0].GetScalars().GetArrayData().Data[0].GetLongData().Data)
		require.Equal(t, schemapb.DataType_Timestamptz, column.Type)
	})
	t.Run("iso string", func(t *testing.T) {
		cloned := proto.CloneOf(column)
		require.NoError(t, FormatTimestamptzFields([]*schemapb.FieldData{cloned}, "Asia/Shanghai"))
		require.Equal(t, []string{"2025-03-26T02:03:06.012345+08:00"}, cloned.GetScalars().GetStringData().GetData())
	})
	badColumn := makeTestInt64Field(5, "bad", []int64{1})
	badColumn.Type = schemapb.DataType_Timestamptz
	empty := []*schemapb.FieldData{{Type: schemapb.DataType_Timestamptz}}
	require.NoError(t, ExtractFieldsFromResults(empty, "UTC", fields))
	require.NoError(t, FormatTimestamptzFields(empty, "UTC"))
	require.ErrorIs(t, ExtractFieldsFromResults([]*schemapb.FieldData{badColumn}, "UTC", fields), merr.ErrParameterInvalid)
	require.ErrorIs(t, FormatTimestamptzFields([]*schemapb.FieldData{badColumn}, "UTC"), merr.ErrParameterInvalid)
	require.ErrorIs(t, ExtractFieldsFromResults([]*schemapb.FieldData{column}, "UTC", []string{"unknown"}), merr.ErrParameterInvalid)
	for _, name := range []string{"missing", "a[b", "[b]", "a[]"} {
		_, err := ExtractOriginalFieldName(name)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
	for _, name := range []string{"*", "ok@", strings.Repeat("a", 1024)} {
		require.ErrorIs(t, ValidatePartitionTag(name, true), merr.ErrParameterInvalid)
		require.ErrorIs(t, ValidateCollectionName(name), merr.ErrParameterInvalid)
	}
	require.NoError(t, ValidatePartitionTag("01_OK-ok", true))
}

func TestQueryStreamMalformedAndMetadata(t *testing.T) {
	plan := streamQueryPlan(-1)
	complete := newFinalQueryChunk([]int64{1}, 10)
	complete.Base = &commonpb.MsgBase{MsgID: 7}
	complete.ReqID = 13
	complete.CostAggregation = &internalpb.CostAggregation{ResponseTime: 5, TotalRelatedDataSize: 12}
	second := proto.CloneOf(complete)
	second.CostAggregation = &internalpb.CostAggregation{ResponseTime: 10, TotalRelatedDataSize: 20}
	for _, tc := range []struct {
		name   string
		chunks []*internalpb.RetrieveResults
		valid  bool
	}{
		{"nil", []*internalpb.RetrieveResults{nil}, false},
		{"bad status", []*internalpb.RetrieveResults{{Status: merr.Status(merr.ErrServiceInternal)}}, false},
		{"rows without fields", []*internalpb.RetrieveResults{{Status: merr.Success(), Ids: makeTestIntIDs([]int64{1})}}, false},
		{"different fields", []*internalpb.RetrieveResults{complete, {Status: merr.Success(), Ids: makeTestIntIDs([]int64{1}), FieldsData: append([]*schemapb.FieldData{complete.FieldsData[0]}, complete.FieldsData[0])}}, false},
		{"merge cost", []*internalpb.RetrieveResults{complete, second}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream := &sliceQueryStream{}
			for _, chunk := range tc.chunks {
				stream.recv = append(stream.recv, streamQueryChunk{chunk: chunk})
			}
			out, err := plan.ConsumeStream(stream, 1<<20)
			if !tc.valid {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, 7, out.GetBase().GetMsgID())
			require.EqualValues(t, 13, out.GetReqID())
			require.EqualValues(t, 10, out.GetCostAggregation().GetResponseTime())
			require.EqualValues(t, 32, out.GetCostAggregation().GetTotalRelatedDataSize())
		})
	}
}
