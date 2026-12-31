package storage

import (
	"strings"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// pickStructSibling selects a stored child whose physical representation gives
// the struct's per-row element counts. List columns avoid decoding legacy rows.
func pickStructSibling(structSchema *schemapb.StructArrayFieldSchema, present func(int64) bool) *schemapb.FieldSchema {
	var legacy *schemapb.FieldSchema
	for _, child := range structSchema.GetFields() {
		if !present(child.GetFieldID()) {
			continue
		}
		if child.GetDataType() == schemapb.DataType_ArrayOfVector || typeutil.IsNativeListArrayField(child) {
			return child
		}
		if legacy == nil && child.GetDataType() == schemapb.DataType_Array {
			legacy = child
		}
	}
	return legacy
}

// checkStructProviderNotDropped is called when a struct child must be filled
// and no sibling column can provide its element counts and row validity.
// stored is the set of field IDs the segment physically stores.
//
// If the segment stores a sub-field of st that is still in the schema, the
// sibling is only not part of this read; nothing is decided here. Otherwise
// the field IDs tell two cases apart. Field IDs are allocated in increasing
// order and the sub-fields of a struct get IDs above the struct's own ID, so
// a segment written (or rewritten) after st appeared stores the sub-fields st
// had then, all with IDs above st's ID:
//   - the segment stores a field ID above st's ID: it holds rows written after
//     st appeared, but every sub-field it stores has been dropped. Its rows
//     may be non-null with elements, and filling them with null rows or empty
//     arrays would be wrong data, so this returns a data-integrity error;
//   - otherwise the segment predates st, its rows are null struct rows, and
//     the caller fills whole-row nulls as before.
//
// The drop rule (schemautil.CheckStructKeepsOriginalSubField) keeps an
// original sub-field in every struct, so the error only fires for data whose
// sub-fields were dropped without that rule.
func checkStructProviderNotDropped(st *schemapb.StructArrayFieldSchema, field *schemapb.FieldSchema, stored map[FieldID]struct{}) error {
	for _, child := range st.GetFields() {
		if _, ok := stored[child.GetFieldID()]; ok {
			return nil
		}
	}
	for id := range stored {
		if id > st.GetFieldID() {
			return merr.WrapErrDataIntegrityMsg(
				"cannot fill struct sub-field %s: the segment stores field %d, written after struct field %s (id %d) was created, but none of the struct's current sub-fields; the stored sub-fields that give its element counts were dropped",
				field.GetName(), id, st.GetName(), st.GetFieldID())
		}
	}
	return nil
}

// GenerateNullElementsArrayFromSibling backfills a newly added struct child.
// A null struct row has no child elements; a valid row inherits the sibling's
// logical element count, with each new element null.
func GenerateNullElementsArrayFromSibling(field *schemapb.FieldSchema, sibling arrow.Array, siblingSchema *schemapb.FieldSchema, numRows int) (arrow.Array, error) {
	if sibling == nil {
		return nil, merr.WrapErrDataIntegrityMsg("struct sibling for %s is missing", field.GetName())
	}
	if sibling.Len() != numRows {
		return nil, merr.WrapErrDataIntegrityMsg("struct sibling for %s has %d rows, expected %d", field.GetName(), sibling.Len(), numRows)
	}
	arrowType, err := ArrowTypeForField(field)
	if err != nil {
		return nil, err
	}
	baseBuilder := array.NewBuilder(memory.DefaultAllocator, arrowType)
	defer baseBuilder.Release()
	builder, ok := baseBuilder.(*array.ListBuilder)
	if !ok {
		return nil, merr.WrapErrDataIntegrityMsg("struct sub-field %s is not an Arrow list", field.GetName())
	}
	for i := 0; i < numRows; i++ {
		if sibling.IsNull(i) {
			if !field.GetNullable() {
				return nil, merr.WrapErrDataIntegrityMsg("non-nullable struct sub-field %s has null sibling row %d", field.GetName(), i)
			}
			builder.AppendNull()
			continue
		}
		var n int
		switch source := sibling.(type) {
		case *array.List:
			start, end := source.ValueOffsets(i)
			n = int(end - start)
		case *array.Binary:
			if siblingSchema == nil || siblingSchema.GetDataType() != schemapb.DataType_Array {
				return nil, merr.WrapErrDataIntegrityMsg("binary struct sibling has no Array schema")
			}
			row := &schemapb.ScalarField{}
			if err := proto.Unmarshal(source.Value(i), row); err != nil {
				return nil, merr.WrapErrDataIntegrity(err, "decode struct sibling %s row %d", siblingSchema.GetName(), i)
			}
			if typeutil.IsNestedArrayTypeSchema(siblingSchema.GetTypeSchema()) && row.GetArrayData() == nil {
				return nil, merr.WrapErrDataIntegrityMsg("nested struct sibling %s row %d has no ArrayData", siblingSchema.GetName(), i)
			}
			if siblingSchema.GetElementNullable() {
				n = len(typeutil.GetArrayElementValidData(row))
			} else if typeutil.IsNestedArrayTypeSchema(siblingSchema.GetTypeSchema()) {
				n = len(row.GetArrayData().GetData())
			} else {
				var err error
				n, err = nativeArrayLength(row, siblingSchema.GetElementType())
				if err != nil {
					return nil, err
				}
			}
		default:
			return nil, merr.WrapErrDataIntegrityMsg("unsupported struct sibling Arrow type %T", sibling)
		}
		builder.Append(true)
		builder.ValueBuilder().AppendNulls(n)
	}
	return builder.NewArray(), nil
}

// nativeArrayLeaf returns the leaf type and leaf nullability of a native-list
// scalar Array column and whether it has two list levels. Storage writes at
// most two levels. The schema was validated at DDL time, so a chain that does
// not resolve is a Milvus bug and is relabeled as an internal error.
func nativeArrayLeaf(field *schemapb.FieldSchema) (schemapb.DataType, bool, bool, error) {
	leaf, leafNullable, depth, err := typeutil.GetFieldArrayLeaf(field)
	if err != nil {
		return schemapb.DataType_None, false, false, merr.WrapErrServiceInternalErr(err, "resolve Array leaf of field %s", field.GetName())
	}
	if depth > 2 {
		return schemapb.DataType_None, false, false, merr.WrapErrServiceInternalMsg(
			"nested Array field %s supports exactly two list levels, got %d", field.GetName(), depth)
	}
	return leaf, leafNullable, depth == 2, nil
}

func nativeArrayLeafArrowType(dt schemapb.DataType) (arrow.DataType, error) {
	switch dt {
	case schemapb.DataType_Bool:
		return arrow.FixedWidthTypes.Boolean, nil
	case schemapb.DataType_Int8:
		return arrow.PrimitiveTypes.Int8, nil
	case schemapb.DataType_Int16:
		return arrow.PrimitiveTypes.Int16, nil
	case schemapb.DataType_Int32:
		return arrow.PrimitiveTypes.Int32, nil
	case schemapb.DataType_Int64:
		return arrow.PrimitiveTypes.Int64, nil
	case schemapb.DataType_Float:
		return arrow.PrimitiveTypes.Float32, nil
	case schemapb.DataType_Double:
		return arrow.PrimitiveTypes.Float64, nil
	case schemapb.DataType_VarChar:
		return arrow.BinaryTypes.String, nil
	default:
		return nil, merr.WrapErrServiceInternalMsg("unsupported native Array leaf type %s", dt)
	}
}

// ArrowTypeForField returns the physical Arrow type selected by the complete field schema.
func ArrowTypeForField(field *schemapb.FieldSchema) (arrow.DataType, error) {
	if field == nil {
		return nil, merr.WrapErrServiceInternalMsg("nil field schema")
	}
	entry, ok := serdeMap[field.GetDataType()]
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("unsupported Arrow field type %s", field.GetDataType())
	}
	return entry.arrowType(field)
}

// arrowType selects the physical type with all schema levels available.
func (entry serdeEntry) arrowType(field *schemapb.FieldSchema) (arrow.DataType, error) {
	if field.GetDataType() == schemapb.DataType_Array && typeutil.IsNativeListArrayField(field) {
		leaf, nullable, nested, err := nativeArrayLeaf(field)
		if err != nil {
			return nil, err
		}
		if nested && (field.GetTypeSchema().GetNullable() != field.GetNullable() ||
			field.GetTypeSchema().GetArrayElement().GetNullable() != field.GetElementNullable()) {
			return nil, merr.WrapErrServiceInternalMsg("nested Array TypeSchema nullable flags differ from FieldSchema")
		}
		leafType, err := nativeArrayLeafArrowType(leaf)
		if err != nil {
			return nil, err
		}
		child := arrow.ListOfField(arrow.Field{Name: "item", Type: leafType, Nullable: nullable})
		if nested {
			return arrow.ListOfField(arrow.Field{Name: "item", Type: child, Nullable: field.GetElementNullable()}), nil
		}
		return child, nil
	}
	if entry.legacyArrowType == nil {
		return nil, merr.WrapErrServiceInternalMsg("unsupported Arrow field type %s", field.GetDataType())
	}
	dim := 0
	if typeutil.IsVectorType(field.GetDataType()) && !typeutil.IsSparseFloatVectorType(field.GetDataType()) {
		value, err := typeutil.GetDim(field)
		if err != nil {
			return nil, merr.WrapErrAsSysError(merr.Wrapf(err, "get dimension for field %s", field.GetName()))
		}
		dim = int(value)
	}
	return entry.legacyArrowType(dim, field.GetElementType(), field.GetElementNullable()), nil
}

func nativeArrayLength(row *schemapb.ScalarField, leaf schemapb.DataType) (int, error) {
	if row == nil {
		return 0, merr.WrapErrDataIntegrityMsg("nil native Array element")
	}
	switch leaf {
	case schemapb.DataType_Bool:
		if row.GetBoolData() == nil {
			break
		}
		return len(row.GetBoolData().GetData()), nil
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		if row.GetIntData() == nil {
			break
		}
		return len(row.GetIntData().GetData()), nil
	case schemapb.DataType_Int64:
		if row.GetLongData() == nil {
			break
		}
		return len(row.GetLongData().GetData()), nil
	case schemapb.DataType_Float:
		if row.GetFloatData() == nil {
			break
		}
		return len(row.GetFloatData().GetData()), nil
	case schemapb.DataType_Double:
		if row.GetDoubleData() == nil {
			break
		}
		return len(row.GetDoubleData().GetData()), nil
	case schemapb.DataType_VarChar:
		if row.GetStringData() == nil {
			break
		}
		return len(row.GetStringData().GetData()), nil
	}
	return 0, merr.WrapErrDataIntegrityMsg("native Array payload does not match leaf type %s", leaf)
}

func appendNativeLeaf(b array.Builder, row *schemapb.ScalarField, leaf schemapb.DataType, nullable bool) error {
	n, err := nativeArrayLength(row, leaf)
	if err != nil {
		return err
	}
	valid := typeutil.GetArrayElementValidData(row)
	if err := checkArrowOffset(b.Len(), max(n, len(valid))); err != nil {
		return err
	}
	if nullable && n == 0 && len(valid) > 0 {
		for _, isValid := range valid {
			if isValid {
				return merr.WrapErrDataIntegrityMsg("compact native Array row has a valid element without payload")
			}
		}
		b.AppendNulls(len(valid))
		return nil
	}
	if nullable && len(valid) != n || !nullable && len(valid) != 0 {
		return merr.WrapErrDataIntegrityMsg("native Array validity length %d does not match payload length %d and nullable=%t", len(valid), n, nullable)
	}
	for i := 0; i < n; i++ {
		if nullable && !valid[i] {
			b.AppendNull()
			continue
		}
		switch leaf {
		case schemapb.DataType_Bool:
			b.(*array.BooleanBuilder).Append(row.GetBoolData().GetData()[i])
		case schemapb.DataType_Int8:
			b.(*array.Int8Builder).Append(int8(row.GetIntData().GetData()[i]))
		case schemapb.DataType_Int16:
			b.(*array.Int16Builder).Append(int16(row.GetIntData().GetData()[i]))
		case schemapb.DataType_Int32:
			b.(*array.Int32Builder).Append(row.GetIntData().GetData()[i])
		case schemapb.DataType_Int64:
			b.(*array.Int64Builder).Append(row.GetLongData().GetData()[i])
		case schemapb.DataType_Float:
			b.(*array.Float32Builder).Append(row.GetFloatData().GetData()[i])
		case schemapb.DataType_Double:
			b.(*array.Float64Builder).Append(row.GetDoubleData().GetData()[i])
		case schemapb.DataType_VarChar:
			builder := b.(*array.StringBuilder)
			value := row.GetStringData().GetData()[i]
			if err := checkArrowOffset(builder.DataLen(), len(value)); err != nil {
				return err
			}
			builder.Append(value)
		}
	}
	return nil
}

// SerializeNativeArrayRow writes a dense ScalarField row as a native Arrow list.
func SerializeNativeArrayRow(b array.Builder, value any, field *schemapb.FieldSchema) error {
	list, ok := b.(*array.ListBuilder)
	if !ok {
		return merr.WrapErrServiceInternalMsg("expected ListBuilder, got %T", b)
	}
	if value == nil {
		list.AppendNull()
		return nil
	}
	row, ok := value.(*schemapb.ScalarField)
	if !ok {
		return merr.WrapErrDataIntegrityMsg("expected ScalarField, got %T", value)
	}
	if row == nil {
		list.AppendNull()
		return nil
	}
	leaf, leafNullable, nested, err := nativeArrayLeaf(field)
	if err != nil {
		return err
	}
	if !nested {
		if _, err := nativeArrayLength(row, leaf); err != nil {
			return err
		}
		list.Append(true)
		return appendNativeLeaf(list.ValueBuilder(), row, leaf, leafNullable)
	}
	outer := row.GetArrayData()
	if outer == nil || outer.GetElementType() != leaf {
		return merr.WrapErrDataIntegrityMsg("nested Array payload missing or leaf type differs from %s", leaf)
	}
	children := outer.GetData()
	valid := typeutil.GetArrayElementValidData(row)
	if field.GetElementNullable() && len(valid) != len(children) || !field.GetElementNullable() && len(valid) != 0 {
		return merr.WrapErrDataIntegrityMsg("nested Array validity length %d does not match child count %d", len(valid), len(children))
	}
	list.Append(true)
	inner := list.ValueBuilder().(*array.ListBuilder)
	if err := checkArrowOffset(inner.Len(), len(children)); err != nil {
		return err
	}
	for i, child := range children {
		if field.GetElementNullable() && !valid[i] {
			if n, err := nativeArrayLength(child, leaf); err != nil || n != 0 || len(typeutil.GetArrayElementValidData(child)) != 0 {
				return merr.WrapErrDataIntegrityMsg("null nested Array child %d must have empty typed payload", i)
			}
			inner.AppendNull()
			continue
		}
		if _, err := nativeArrayLength(child, leaf); err != nil {
			return err
		}
		inner.Append(true)
		if err := appendNativeLeaf(inner.ValueBuilder(), child, leaf, leafNullable); err != nil {
			return err
		}
	}
	return nil
}

func emptyNativeScalar(leaf schemapb.DataType) *schemapb.ScalarField {
	row := &schemapb.ScalarField{}
	switch leaf {
	case schemapb.DataType_Bool:
		row.Data = &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{}}
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		row.Data = &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{}}
	case schemapb.DataType_Int64:
		row.Data = &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{}}
	case schemapb.DataType_Float:
		row.Data = &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{}}
	case schemapb.DataType_Double:
		row.Data = &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{}}
	case schemapb.DataType_VarChar:
		row.Data = &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{}}
	}
	return row
}

// zeroNativeScalar returns a typed leaf payload of n zero values.
func zeroNativeScalar(leaf schemapb.DataType, n int) *schemapb.ScalarField {
	row := emptyNativeScalar(leaf)
	switch leaf {
	case schemapb.DataType_Bool:
		row.GetBoolData().Data = make([]bool, n)
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		row.GetIntData().Data = make([]int32, n)
	case schemapb.DataType_Int64:
		row.GetLongData().Data = make([]int64, n)
	case schemapb.DataType_Float:
		row.GetFloatData().Data = make([]float32, n)
	case schemapb.DataType_Double:
		row.GetDoubleData().Data = make([]float64, n)
	case schemapb.DataType_VarChar:
		row.GetStringData().Data = make([]string, n)
	}
	return row
}

// NullElementsArrayRow builds a valid row of n null elements for an
// element-nullable scalar Array struct sub-field, in the dense layout
// SerializeNativeArrayRow accepts: a single-level Array gets n zero
// placeholders, a nested Array gets n typed empty leaf children, and both get
// an all-false element valid_data of length n. The schema was validated at
// DDL time, so any other field is a caller bug.
func NullElementsArrayRow(field *schemapb.FieldSchema, n int) (*schemapb.ScalarField, error) {
	if field.GetDataType() != schemapb.DataType_Array || !field.GetElementNullable() {
		return nil, merr.WrapErrServiceInternalMsg("field %s is not an element-nullable Array", field.GetName())
	}
	leaf, _, nested, err := nativeArrayLeaf(field)
	if err != nil {
		return nil, err
	}
	if _, err := nativeArrayLeafArrowType(leaf); err != nil {
		return nil, err
	}
	var row *schemapb.ScalarField
	if nested {
		children := make([]*schemapb.ScalarField, n)
		for i := range children {
			children[i] = emptyNativeScalar(leaf)
		}
		row = &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{ElementType: leaf, Data: children}}}
	} else {
		row = zeroNativeScalar(leaf, n)
	}
	typeutil.SetArrayElementValidData(row, make([]bool, n))
	return row, nil
}

// NullElementsVectorArrayRow builds a valid row of n null vectors for an
// element-nullable ArrayOfVector struct sub-field: a typed empty payload with
// an all-false element valid_data of length n.
func NullElementsVectorArrayRow(field *schemapb.FieldSchema, dim int64, n int) (*schemapb.VectorField, error) {
	if field.GetDataType() != schemapb.DataType_ArrayOfVector || !field.GetElementNullable() {
		return nil, merr.WrapErrServiceInternalMsg("field %s is not an element-nullable ArrayOfVector", field.GetName())
	}
	row, err := typeutil.NewEmptyArrayOfVectorRow(dim, field.GetElementType())
	if err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "build null ArrayOfVector row of field %s", field.GetName())
	}
	typeutil.SetVectorArrayElementValidData(row, make([]bool, n))
	return row, nil
}

func readNativeLeaf(values arrow.Array, start, end int64, leaf schemapb.DataType, nullable bool) (*schemapb.ScalarField, error) {
	leafType, err := nativeArrayLeafArrowType(leaf)
	if err != nil {
		return nil, err
	}
	if !arrow.TypeEqual(values.DataType(), leafType) {
		return nil, merr.WrapErrDataIntegrityMsg("native Array leaf Arrow type %s does not match %s", values.DataType(), leafType)
	}
	if start < 0 || end < start || end > int64(values.Len()) {
		return nil, merr.WrapErrDataIntegrityMsg("native Array leaf span [%d,%d) exceeds length %d", start, end, values.Len())
	}
	row := emptyNativeScalar(leaf)
	for i := start; i < end; i++ {
		idx := int(i)
		valid := values.IsValid(idx)
		if !nullable && !valid {
			return nil, merr.WrapErrDataIntegrityMsg("non-nullable Array leaf is null at %d", idx)
		}
		if nullable {
			typeutil.SetArrayElementValidData(row, append(typeutil.GetArrayElementValidData(row), valid))
		}
		switch leaf {
		case schemapb.DataType_Bool:
			row.GetBoolData().Data = append(row.GetBoolData().Data, valid && values.(*array.Boolean).Value(idx))
		case schemapb.DataType_Int8:
			if valid {
				row.GetIntData().Data = append(row.GetIntData().Data, int32(values.(*array.Int8).Value(idx)))
			} else {
				row.GetIntData().Data = append(row.GetIntData().Data, 0)
			}
		case schemapb.DataType_Int16:
			if valid {
				row.GetIntData().Data = append(row.GetIntData().Data, int32(values.(*array.Int16).Value(idx)))
			} else {
				row.GetIntData().Data = append(row.GetIntData().Data, 0)
			}
		case schemapb.DataType_Int32:
			if valid {
				row.GetIntData().Data = append(row.GetIntData().Data, values.(*array.Int32).Value(idx))
			} else {
				row.GetIntData().Data = append(row.GetIntData().Data, 0)
			}
		case schemapb.DataType_Int64:
			if valid {
				row.GetLongData().Data = append(row.GetLongData().Data, values.(*array.Int64).Value(idx))
			} else {
				row.GetLongData().Data = append(row.GetLongData().Data, 0)
			}
		case schemapb.DataType_Float:
			if valid {
				row.GetFloatData().Data = append(row.GetFloatData().Data, values.(*array.Float32).Value(idx))
			} else {
				row.GetFloatData().Data = append(row.GetFloatData().Data, 0)
			}
		case schemapb.DataType_Double:
			if valid {
				row.GetDoubleData().Data = append(row.GetDoubleData().Data, values.(*array.Float64).Value(idx))
			} else {
				row.GetDoubleData().Data = append(row.GetDoubleData().Data, 0)
			}
		case schemapb.DataType_VarChar:
			if valid {
				row.GetStringData().Data = append(row.GetStringData().Data, strings.Clone(values.(*array.String).Value(idx)))
			} else {
				row.GetStringData().Data = append(row.GetStringData().Data, "")
			}
		}
	}
	return row, nil
}

// DeserializeNativeArrayRow rebuilds the dense proto form of one Arrow list row.
func DeserializeNativeArrayRow(a arrow.Array, i int, field *schemapb.FieldSchema) (*schemapb.ScalarField, error) {
	list, ok := a.(*array.List)
	if !ok {
		return nil, merr.WrapErrDataIntegrityMsg("expected Array List, got %T", a)
	}
	if i < 0 || i >= list.Len() {
		return nil, merr.WrapErrDataIntegrityMsg("Array row %d out of bounds", i)
	}
	if list.IsNull(i) {
		start, end := list.ValueOffsets(i)
		if start != end {
			return nil, merr.WrapErrDataIntegrityMsg("null Array row %d owns %d child values", i, end-start)
		}
		return nil, nil
	}
	leaf, leafNullable, nested, err := nativeArrayLeaf(field)
	if err != nil {
		return nil, err
	}
	start, end := list.ValueOffsets(i)
	if !nested {
		return readNativeLeaf(list.ListValues(), start, end, leaf, leafNullable)
	}
	inner, ok := list.ListValues().(*array.List)
	if !ok {
		return nil, merr.WrapErrDataIntegrityMsg("expected nested Array List, got %T", list.ListValues())
	}
	if start < 0 || end < start || end > int64(inner.Len()) {
		return nil, merr.WrapErrDataIntegrityMsg("nested Array row %d span [%d,%d) exceeds child length %d", i, start, end, inner.Len())
	}
	row := &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{ElementType: leaf}}}
	for j := start; j < end; j++ {
		valid := inner.IsValid(int(j))
		if !field.GetElementNullable() && !valid {
			return nil, merr.WrapErrDataIntegrityMsg("non-nullable nested Array child is null at %d", j)
		}
		if field.GetElementNullable() {
			typeutil.SetArrayElementValidData(row, append(typeutil.GetArrayElementValidData(row), valid))
		}
		if !valid {
			childStart, childEnd := inner.ValueOffsets(int(j))
			if childStart != childEnd {
				return nil, merr.WrapErrDataIntegrityMsg("null nested Array child %d owns %d leaf values", j, childEnd-childStart)
			}
			row.GetArrayData().Data = append(row.GetArrayData().Data, emptyNativeScalar(leaf))
			continue
		}
		childStart, childEnd := inner.ValueOffsets(int(j))
		child, err := readNativeLeaf(inner.ListValues(), childStart, childEnd, leaf, leafNullable)
		if err != nil {
			return nil, err
		}
		row.GetArrayData().Data = append(row.GetArrayData().Data, child)
	}
	return row, nil
}
