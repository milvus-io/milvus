package materializedview

import (
	"cmp"
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// truth uses SQL three-valued logic. Only true rows are materialized.
type truth int

const (
	unknown truth = iota
	no
	yes
)

func boolean(v bool) truth {
	if v {
		return yes
	}
	return no
}

func negate(v truth) truth {
	if v == unknown {
		return unknown
	}
	return boolean(v == no)
}

type (
	columns       map[int64]*schemapb.FieldData
	evaluator     func(columns, int) truth
	scalarCompare func(*schemapb.FieldData, int) int
)

// Comparison results use 2 for unordered (NaN).
func comparison(col *planpb.ColumnInfo, v *planpb.GenericValue) (scalarCompare, error) {
	switch col.GetDataType() {
	case schemapb.DataType_Bool:
		if _, ok := v.GetVal().(*planpb.GenericValue_BoolVal); ok {
			return func(f *schemapb.FieldData, i int) int {
				a, b := f.GetScalars().GetBoolData().GetData()[i], v.GetBoolVal()
				if a == b {
					return 0
				}
				if a {
					return 1
				}
				return -1
			}, nil
		}
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64:
		if _, ok := v.GetVal().(*planpb.GenericValue_Int64Val); ok {
			return func(f *schemapb.FieldData, i int) int {
				if col.DataType == schemapb.DataType_Int64 {
					return cmp.Compare(f.GetScalars().GetLongData().GetData()[i], v.GetInt64Val())
				}
				return cmp.Compare(int64(f.GetScalars().GetIntData().GetData()[i]), v.GetInt64Val())
			}, nil
		}
	case schemapb.DataType_Float, schemapb.DataType_Double:
		if _, ok := v.GetVal().(*planpb.GenericValue_FloatVal); ok {
			return func(f *schemapb.FieldData, i int) int {
				var a float64
				if col.DataType == schemapb.DataType_Float {
					a = float64(f.GetScalars().GetFloatData().GetData()[i])
				} else {
					a = f.GetScalars().GetDoubleData().GetData()[i]
				}
				b := v.GetFloatVal()
				if col.DataType == schemapb.DataType_Float {
					b = float64(float32(b))
				}
				if math.IsNaN(a) || math.IsNaN(b) {
					return 2
				}
				return cmp.Compare(a, b)
			}, nil
		}
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		if _, ok := v.GetVal().(*planpb.GenericValue_StringVal); ok {
			return func(f *schemapb.FieldData, i int) int {
				return cmp.Compare(f.GetScalars().GetStringData().GetData()[i], v.GetStringVal())
			}, nil
		}
	}
	return nil, merr.WrapErrParameterInvalidMsg("unsupported materialized view literal for field %d (%s)", col.GetFieldId(), col.GetDataType())
}

func valid(f *schemapb.FieldData, i int) bool {
	bits := typeutil.GetFieldDataValidData(f)
	return f != nil && (len(bits) == 0 || bits[i])
}

func compilePredicate(e *planpb.Expr) (evaluator, error) {
	if e == nil || e.GetAlwaysTrueExpr() != nil {
		return func(columns, int) truth { return yes }, nil
	}
	switch n := e.GetExpr().(type) {
	case *planpb.Expr_BinaryExpr:
		x := n.BinaryExpr
		left, err := compilePredicate(x.GetLeft())
		if err != nil {
			return nil, err
		}
		right, err := compilePredicate(x.GetRight())
		if err != nil {
			return nil, err
		}
		switch x.GetOp() {
		case planpb.BinaryExpr_LogicalAnd:
			return func(c columns, i int) truth {
				a, b := left(c, i), right(c, i)
				if a == no || b == no {
					return no
				}
				if a == unknown || b == unknown {
					return unknown
				}
				return yes
			}, nil
		case planpb.BinaryExpr_LogicalOr:
			return func(c columns, i int) truth {
				a, b := left(c, i), right(c, i)
				if a == yes || b == yes {
					return yes
				}
				if a == unknown || b == unknown {
					return unknown
				}
				return no
			}, nil
		}
	case *planpb.Expr_UnaryExpr:
		if n.UnaryExpr.GetOp() == planpb.UnaryExpr_Not {
			child, err := compilePredicate(n.UnaryExpr.GetChild())
			if err != nil {
				return nil, err
			}
			return func(c columns, i int) truth { return negate(child(c, i)) }, nil
		}
	case *planpb.Expr_BinaryRangeExpr:
		x := n.BinaryRangeExpr
		col := x.GetColumnInfo()
		if len(col.GetNestedPath()) != 0 {
			break
		}
		lower, err := comparison(col, x.GetLowerValue())
		if err != nil {
			return nil, err
		}
		upper, err := comparison(col, x.GetUpperValue())
		if err != nil {
			return nil, err
		}
		return func(c columns, i int) truth {
			f := c[col.GetFieldId()]
			if !valid(f, i) {
				return unknown
			}
			lo, hi := lower(f, i), upper(f, i)
			return boolean((lo == 1 || lo == 0 && x.LowerInclusive) && (hi == -1 || hi == 0 && x.UpperInclusive))
		}, nil
	case *planpb.Expr_NullExpr:
		x := n.NullExpr
		col := x.GetColumnInfo()
		if len(col.GetNestedPath()) == 0 && (x.GetOp() == planpb.NullExpr_IsNull || x.GetOp() == planpb.NullExpr_IsNotNull) {
			return func(c columns, i int) truth {
				return boolean(valid(c[col.GetFieldId()], i) == (x.GetOp() == planpb.NullExpr_IsNotNull))
			}, nil
		}
	case *planpb.Expr_TermExpr:
		x := n.TermExpr
		col := x.GetColumnInfo()
		if len(col.GetNestedPath()) != 0 || x.GetIsInField() {
			break
		}
		tests := make([]scalarCompare, 0, len(x.GetValues()))
		for _, v := range x.GetValues() {
			eq, err := comparison(col, v)
			if err != nil {
				return nil, err
			}
			tests = append(tests, eq)
		}
		return func(c columns, i int) truth {
			f := c[col.GetFieldId()]
			if !valid(f, i) {
				return unknown
			}
			for _, eq := range tests {
				if eq(f, i) == 0 {
					return yes
				}
			}
			return no
		}, nil
	case *planpb.Expr_UnaryRangeExpr:
		x := n.UnaryRangeExpr
		col := x.GetColumnInfo()
		if len(col.GetNestedPath()) != 0 || x.GetOp() < planpb.OpType_GreaterThan || x.GetOp() > planpb.OpType_NotEqual {
			break
		}
		compare, err := comparison(col, x.GetValue())
		if err != nil {
			return nil, err
		}
		return func(c columns, i int) truth {
			f := c[col.GetFieldId()]
			if !valid(f, i) {
				return unknown
			}
			d := compare(f, i)
			switch x.GetOp() {
			case planpb.OpType_Equal:
				return boolean(d == 0)
			case planpb.OpType_NotEqual:
				return boolean(d != 0)
			case planpb.OpType_GreaterThan:
				return boolean(d == 1)
			case planpb.OpType_GreaterEqual:
				return boolean(d == 0 || d == 1)
			case planpb.OpType_LessThan:
				return boolean(d < 0)
			default:
				return boolean(d <= 0)
			}
		}, nil
	}
	return nil, merr.WrapErrParameterInvalidMsg("unsupported materialized view filter %T", e.GetExpr())
}
