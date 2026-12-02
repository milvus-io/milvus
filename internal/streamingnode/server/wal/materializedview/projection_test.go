package materializedview

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	mv "github.com/milvus-io/milvus/pkg/v3/proto/materializedviewpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestNullableVectorProjection(t *testing.T) {
	pk := &schemapb.FieldSchema{FieldID: 100, Name: "key", DataType: schemapb.DataType_VarChar, IsPrimaryKey: true}
	vec := &schemapb.FieldSchema{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, Nullable: true}
	target := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{proto.CloneOf(pk), proto.CloneOf(vec)}}
	target.Fields[0].FieldID = 111
	target.Fields[1].FieldID = 110
	p, err := NewProjection(&mv.ShardState{ProjectedSourceFieldIds: []int64{100, 101}}, target)
	require.NoError(t, err)
	k := &schemapb.FieldData{FieldId: 100, Type: pk.DataType, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"a", "b", "c"}}}}}}
	v := &schemapb.FieldData{FieldId: 101, Type: vec.DataType, ValidData: []bool{true, false, true}, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4}}}}}}
	source := &message.InsertRequest{NumRows: 3, RowIDs: []int64{10, 20, 30}, FieldsData: []*schemapb.FieldData{k, v}}
	before := proto.CloneOf(source)
	fields, err := p.projectedFields(inputColumns(source))
	require.NoError(t, err)
	row := p.insert(source, fields, []int{1, 2}, "target", 1, 2, 3, 100)
	require.Equal(t, []int64{20, 30}, row.RowIDs)
	require.Equal(t, []uint64{100, 100}, row.Timestamps)
	require.Equal(t, []string{"b", "c"}, row.FieldsData[0].GetScalars().GetStringData().GetData())
	require.Equal(t, []bool{false, true}, typeutil.GetFieldDataValidData(row.FieldsData[1]))
	require.Equal(t, []float32{3, 4}, row.FieldsData[1].GetVectors().GetFloatVector().GetData())
	require.EqualValues(t, 110, row.FieldsData[1].FieldId)
	require.True(t, proto.Equal(source, before))

	source.FieldsData = source.FieldsData[:1]
	_, err = p.projectedFields(inputColumns(source))
	require.Error(t, err)
}

func TestRejectInvalidMaterializedViewDefinitions(t *testing.T) {
	pk := &schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}
	tag := &schemapb.FieldSchema{FieldID: 101, Name: "tag", DataType: schemapb.DataType_VarChar, Nullable: true}
	source := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk, tag}}
	info := &etcdpb.MaterializedViewInfo{
		Schema:          proto.CloneOf(source),
		QueryDefinition: &mv.QueryDefinition{Filter: "tag == 'x'", OutputFields: []string{"id", "tag"}},
		Meta:            &etcdpb.MaterializedViewMeta{SourceBinding: &mv.SourceBinding{SourceCollectionId: 10, SourceFieldIds: map[string]int64{"id": 100, "tag": 101}}, Partitioning: &mv.MaterializedViewPartitioning{Strategy: &mv.MaterializedViewPartitioning_InheritSource{InheritSource: &mv.InheritedPartitions{}}}},
	}
	_, err := Bind(info, source)
	require.NoError(t, err)
	for _, mutate := range []func(*etcdpb.MaterializedViewInfo){
		func(d *etcdpb.MaterializedViewInfo) { d.Schema = nil },
		func(d *etcdpb.MaterializedViewInfo) { d.Meta = nil },
		func(d *etcdpb.MaterializedViewInfo) { d.Meta.SourceBinding.SourceFieldIds["tag"] = 999 },
		func(d *etcdpb.MaterializedViewInfo) { delete(d.Meta.SourceBinding.SourceFieldIds, "tag") },
		func(d *etcdpb.MaterializedViewInfo) { d.Schema.Fields[1].FieldID = 100 },
		func(d *etcdpb.MaterializedViewInfo) { d.Schema.Fields[1].Nullable = false },
		func(d *etcdpb.MaterializedViewInfo) { d.QueryDefinition.Filter = "missing == 99" },
		func(d *etcdpb.MaterializedViewInfo) { d.QueryDefinition.Filter = "tag like 'a%'" },
		func(d *etcdpb.MaterializedViewInfo) {
			d.QueryDefinition.OutputFields = []string{"tag"}
			d.Schema.Fields = d.Schema.Fields[1:]
		},
	} {
		d := proto.CloneOf(info)
		mutate(d)
		_, err := Bind(d, source)
		require.Error(t, err)
	}
	source.Fields[1].IsPartitionKey = true
	_, err = Bind(info, source)
	require.Error(t, err)
}

func TestPredicateScalarComparisons(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "n", Nullable: true, DataType: schemapb.DataType_Int32},
		{FieldID: 102, Name: "s", DataType: schemapb.DataType_VarChar},
		{FieldID: 103, Name: "b", DataType: schemapb.DataType_Bool},
		{FieldID: 104, Name: "f", DataType: schemapb.DataType_Float},
		{FieldID: 105, Name: "d", DataType: schemapb.DataType_Double},
	}}
	batch := &message.InsertRequest{NumRows: 3, FieldsData: []*schemapb.FieldData{
		{FieldId: 101, ValidData: []bool{true, true, false}, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{1, 4, 0}}}}}},
		{FieldId: 102, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"a", "b", "c"}}}}}},
		{FieldId: 103, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: []bool{true, false, true}}}}}},
		{FieldId: 104, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: []float32{1.1, 4.2, float32(math.NaN())}}}}}},
		{FieldId: 105, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: []float64{1, 4, 9}}}}}},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	for _, tc := range []struct {
		expr string
		rows []int
	}{
		{"n < 2", []int{0}},
		{"n <= 4", []int{0, 1}},
		{"0 < n < 3", []int{0}},
		{"1 <= n <= 4", []int{0, 1}},
		{"n != 1", []int{1}},
		{"n is not null", []int{0, 1}},
		{"n > 2 and b == false", []int{1}},
		{"n > 2 and b == true", nil},
		{"n > 2 or b == false", []int{1}},
		{"s == 'b'", []int{1}},
		{"f == 1.1", []int{0}},
		{"f != 1.1", []int{1, 2}},
		{"d > 2.0", []int{1, 2}},
		{"b != true", []int{1}},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			plan, err := planparserv2.ParseExpr(helper, tc.expr, nil)
			require.NoError(t, err)
			match, err := compilePredicate(plan)
			require.NoError(t, err)
			p := &Projection{match: match}
			require.Equal(t, tc.rows, p.matchingRows(inputColumns(batch), batch.NumRows))
		})
	}
}

// Restored bindings use the persisted plan tree, including unary NOT when the
// original planner has not rewritten it to a range or a comparison.
func TestRestoredMaterializedPredicate(t *testing.T) {
	field := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}
	value := &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 3}}
	term := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: field, Values: []*planpb.GenericValue{value}}}}
	not := func(child *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: child}}}
	}
	match, err := compilePredicate(not(term))
	require.NoError(t, err)
	c := columns{100: {ValidData: []bool{true, true, false}, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{3, 4, 0}}}}}}}
	require.Equal(t, no, match(c, 0))
	require.Equal(t, yes, match(c, 1))
	require.Equal(t, unknown, match(c, 2))

	and := func(left, right *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: left, Right: right}}}
	}
	nested := proto.CloneOf(term)
	nested.GetTermExpr().ColumnInfo.NestedPath = []string{"sub"}
	for _, expr := range []*planpb.Expr{not(nested), and(term, nested), and(nested, term)} {
		_, err := compilePredicate(expr)
		require.Error(t, err)
	}
}
