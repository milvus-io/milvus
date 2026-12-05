// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package milvusclient

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

type ColumnBasedDataOptionSuite struct {
	MockSuiteBase
}

func (s *ColumnBasedDataOptionSuite) NullableCompatible() {
	intCol := column.NewColumnInt64("rbdo_field", []int64{1, 2, 3})
	rbdo := NewColumnBasedInsertOption("rbdo_nullable", intCol)

	coll := &entity.Collection{
		Schema: entity.NewSchema().WithField(entity.NewField().WithName("rbdo_field").WithDataType(entity.FieldTypeInt64).WithNullable(true)),
	}
	req, err := rbdo.InsertRequest(coll)
	s.NoError(err)

	s.Require().Len(req.GetFieldsData(), 1)
	fd := req.GetFieldsData()[0]
	s.ElementsMatch([]int64{1, 2, 3}, fd.GetScalars().GetLongData())
	s.ElementsMatch([]bool{true, true, true}, fd.GetScalars().GetValidData())
}

func (s *ColumnBasedDataOptionSuite) TestWithIdempotencyKey() {
	opt := NewColumnBasedInsertOption("c", column.NewColumnInt64("id", []int64{1})).
		WithIdempotencyKey("key-1")
	s.Equal("key-1", opt.IdempotencyKey())

	rowOpt := NewRowBasedInsertOption("c", map[string]any{"id": int64(1)}).
		WithIdempotencyKey("key-1")
	s.Equal("key-1", rowOpt.IdempotencyKey())

	s.Empty(NewColumnBasedInsertOption("c", column.NewColumnInt64("id", []int64{1})).IdempotencyKey())
}

func (s *ColumnBasedDataOptionSuite) TestWithRLSContext() {
	const principal = "alice"
	coll := &entity.Collection{
		Schema: entity.NewSchema().WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64)),
	}

	columnOpt := NewColumnBasedInsertOption("c", column.NewColumnInt64("id", []int64{1})).
		WithRLSPrincipal(principal).
		WithSkipRLS(true)
	insertReq, err := columnOpt.InsertRequest(coll)
	s.Require().NoError(err)
	s.Equal(principal, insertReq.GetRlsPrincipal())
	s.True(insertReq.GetSkipRls())

	upsertReq, err := columnOpt.UpsertRequest(coll)
	s.Require().NoError(err)
	s.Equal(principal, upsertReq.GetRlsPrincipal())
	s.True(upsertReq.GetSkipRls())

	rowOpt := NewRowBasedInsertOption("c", map[string]any{"id": int64(1)}).
		WithRLSPrincipal(principal).
		WithSkipRLS(true).
		WithPartialUpdate(true)
	insertReq, err = rowOpt.InsertRequest(coll)
	s.Require().NoError(err)
	s.Equal(principal, insertReq.GetRlsPrincipal())
	s.True(insertReq.GetSkipRls())

	upsertReq, err = rowOpt.UpsertRequest(coll)
	s.Require().NoError(err)
	s.Equal(principal, upsertReq.GetRlsPrincipal())
	s.True(upsertReq.GetSkipRls())
}

func (s *ColumnBasedDataOptionSuite) TestUpsertRejectsIdempotencyKey() {
	coll := &entity.Collection{
		Schema: entity.NewSchema().WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64)),
	}

	_, err := NewColumnBasedInsertOption("c", column.NewColumnInt64("id", []int64{1})).
		WithIdempotencyKey("key-1").
		UpsertRequest(coll)
	s.ErrorIs(err, merr.ErrParameterInvalid)
	s.ErrorContains(err, "only supported for Insert")

	_, err = NewRowBasedInsertOption("c", map[string]any{"id": int64(1)}).
		WithIdempotencyKey("key-1").
		UpsertRequest(coll)
	s.ErrorIs(err, merr.ErrParameterInvalid)
	s.ErrorContains(err, "only supported for Insert")
}

func (s *ColumnBasedDataOptionSuite) TestWithStructArrayColumn() {
	dim := 4
	structSchema := entity.NewStructSchema().
		WithField(entity.NewField().WithName("clip_str").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64)).
		WithField(entity.NewField().WithName("clip_emb").WithDataType(entity.FieldTypeFloatVector).WithDim(int64(dim)))

	collSchema := entity.NewSchema().WithName("c").
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(int64(dim))).
		WithField(entity.NewField().
			WithName("clips").
			WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).
			WithMaxCapacity(16).
			WithStructSchema(structSchema))

	rows := []map[string]any{
		{"clip_str": []string{"a", "b"}, "clip_emb": [][]float32{{0.1, 0.2, 0.3, 0.4}, {0.5, 0.6, 0.7, 0.8}}},
		{"clip_str": []string{"c"}, "clip_emb": [][]float32{{1.0, 1.0, 1.0, 1.0}}},
	}

	opt := NewColumnBasedInsertOption("c").
		WithInt64Column("id", []int64{1, 2}).
		WithFloatVectorColumn("vec", dim, [][]float32{{0, 0, 0, 0}, {1, 1, 1, 1}}).
		WithStructArrayColumn("clips", structSchema, rows)

	coll := &entity.Collection{Schema: collSchema}
	req, err := opt.InsertRequest(coll)
	s.Require().NoError(err)
	s.EqualValues(2, req.GetNumRows())

	var clipsFD *schemapb.FieldData
	for _, fd := range req.GetFieldsData() {
		if fd.GetFieldName() == "clips" {
			clipsFD = fd
			break
		}
	}
	s.Require().NotNil(clipsFD)
	s.Equal(schemapb.DataType_ArrayOfStruct, clipsFD.GetType())

	subs := clipsFD.GetStructArrays().GetFields()
	s.Require().Equal(2, len(subs))

	// Find each sub by name (order is not guaranteed by builder).
	var strSub, embSub *schemapb.FieldData
	for _, sub := range subs {
		switch sub.GetFieldName() {
		case "clip_str":
			strSub = sub
		case "clip_emb":
			embSub = sub
		}
	}
	s.Require().NotNil(strSub)
	s.Require().NotNil(embSub)

	s.Equal(schemapb.DataType_Array, strSub.GetType())
	arr := strSub.GetScalars().GetArrayData().GetData()
	s.Require().Equal(2, len(arr))
	s.Equal([]string{"a", "b"}, arr[0].GetStringData().GetData())
	s.Equal([]string{"c"}, arr[1].GetStringData().GetData())

	s.Equal(schemapb.DataType_ArrayOfVector, embSub.GetType())
	va := embSub.GetVectors().GetVectorArray()
	s.Require().NotNil(va)
	s.EqualValues(dim, va.GetDim())
	s.Equal(schemapb.DataType_FloatVector, va.GetElementType())
	s.Require().Equal(2, len(va.GetData()))
	s.EqualValues(2*dim, len(va.GetData()[0].GetFloatVector().GetData()))
	s.EqualValues(1*dim, len(va.GetData()[1].GetFloatVector().GetData()))
}

func (s *ColumnBasedDataOptionSuite) TestWithNullableStructArrayColumn() {
	dim := 2
	structSchema := entity.NewStructSchema().
		WithField(entity.NewField().WithName("clip_str").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64)).
		WithField(entity.NewField().WithName("clip_emb").WithDataType(entity.FieldTypeFloatVector).WithDim(int64(dim)))
	collSchema := entity.NewSchema().WithName("c").
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().
			WithName("clips").
			WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).
			WithMaxCapacity(16).
			WithStructSchema(structSchema).
			WithNullable(true))

	rows := []map[string]any{
		{"clip_str": []string{"a"}, "clip_emb": [][]float32{{0.1, 0.2}}},
		nil,
		{"clip_str": []string{}, "clip_emb": [][]float32{}},
	}
	opt := NewColumnBasedInsertOption("c").
		WithInt64Column("id", []int64{1, 2, 3}).
		WithStructArrayColumn("clips", structSchema, rows)

	req, err := opt.InsertRequest(&entity.Collection{Schema: collSchema})
	s.Require().NoError(err)
	s.EqualValues(3, req.GetNumRows())

	var clipsFD *schemapb.FieldData
	for _, fd := range req.GetFieldsData() {
		if fd.GetFieldName() == "clips" {
			clipsFD = fd
			break
		}
	}
	s.Require().NotNil(clipsFD)
	subs := clipsFD.GetStructArrays().GetFields()
	s.Require().Len(subs, 2)
	for _, sub := range subs {
		if sub.GetScalars() != nil {
			s.Equal([]bool{true, false, true}, sub.GetScalars().GetValidData())
		} else {
			s.Equal([]bool{true, false, true}, sub.GetVectors().GetValidData())
		}
	}
	s.Len(subs[0].GetScalars().GetArrayData().GetData(), 2)
	s.Len(subs[1].GetVectors().GetVectorArray().GetData(), 2)
}

func (s *ColumnBasedDataOptionSuite) TestWithNullableStructArrayColumnRejectsNilSubField() {
	structSchema := entity.NewStructSchema().
		WithField(entity.NewField().WithName("clip_str").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64)).
		WithField(entity.NewField().WithName("clip_emb").WithDataType(entity.FieldTypeFloatVector).WithDim(2))
	collSchema := entity.NewSchema().WithName("c").
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().
			WithName("clips").
			WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).
			WithMaxCapacity(16).
			WithStructSchema(structSchema).
			WithNullable(true))

	opt := NewColumnBasedInsertOption("c").
		WithInt64Column("id", []int64{1, 2}).
		WithStructArrayColumn("clips", structSchema, []map[string]any{
			nil,
			{"clip_str": nil, "clip_emb": [][]float32{{0.1, 0.2}}},
		})

	_, err := opt.InsertRequest(&entity.Collection{Schema: collSchema})
	s.Require().Error(err)
	s.Contains(err.Error(), "clip_str")
}

func (s *ColumnBasedDataOptionSuite) TestWithStructArrayColumnDeferredError() {
	structSchema := entity.NewStructSchema().
		WithField(entity.NewField().WithName("clip_str").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64))

	// Pass rows with missing sub-field — builder must NOT panic; error surfaces on InsertRequest.
	s.NotPanics(func() {
		opt := NewColumnBasedInsertOption("c").
			WithInt64Column("id", []int64{1}).
			WithStructArrayColumn("clips", structSchema, []map[string]any{{"wrong_key": []string{"a"}}})

		coll := &entity.Collection{Schema: entity.NewSchema().WithName("c").
			WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true))}
		_, err := opt.InsertRequest(coll)
		s.Require().Error(err)

		// UpsertRequest must also surface the deferred error instead of panicking.
		_, upsertErr := opt.UpsertRequest(coll)
		s.Require().Error(upsertErr)
	})
}

func (s *ColumnBasedDataOptionSuite) TestWithStructArrayColumnNilSchema() {
	// nil schema must be rejected at build time (deferred).
	opt := NewColumnBasedInsertOption("c").
		WithStructArrayColumn("clips", nil, nil)
	coll := &entity.Collection{Schema: entity.NewSchema().WithName("c")}
	_, err := opt.InsertRequest(coll)
	s.Error(err)
}

func (s *ColumnBasedDataOptionSuite) TestWithNamespace() {
	collName := "namespace_write_option"
	namespace := "tenant_a"
	coll := &entity.Collection{
		Schema: entity.NewSchema().WithName(collName).
			WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64)),
	}

	insertOpt := NewColumnBasedInsertOption(collName, column.NewColumnInt64("id", []int64{1})).
		WithNamespace(namespace)
	insertReq, err := insertOpt.InsertRequest(coll)
	s.Require().NoError(err)
	s.Equal(namespace, insertReq.GetNamespace())

	upsertOpt := NewColumnBasedInsertOption(collName, column.NewColumnInt64("id", []int64{1})).
		WithNamespace(namespace)
	upsertReq, err := upsertOpt.UpsertRequest(coll)
	s.Require().NoError(err)
	s.Equal(namespace, upsertReq.GetNamespace())
}

func (s *ColumnBasedDataOptionSuite) TestTextColumnInsertAndUpsertRequests() {
	const collectionName = "text_write_option"
	values := []string{"short text", "长文本", "large payload"}
	coll := &entity.Collection{
		Schema: entity.NewSchema().WithName(collectionName).
			WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
			WithField(entity.NewField().WithName("content").WithDataType(entity.FieldTypeText)),
	}

	opt := NewColumnBasedInsertOption(collectionName).
		WithInt64Column("id", []int64{1, 2, 3}).
		WithTextColumn("content", values)

	insertReq, err := opt.InsertRequest(coll)
	s.Require().NoError(err)
	s.EqualValues(3, insertReq.GetNumRows())

	upsertReq, err := opt.UpsertRequest(coll)
	s.Require().NoError(err)
	s.EqualValues(3, upsertReq.GetNumRows())

	for _, fieldsData := range [][]*schemapb.FieldData{insertReq.GetFieldsData(), upsertReq.GetFieldsData()} {
		var textData *schemapb.FieldData
		for _, fd := range fieldsData {
			if fd.GetFieldName() == "content" {
				textData = fd
				break
			}
		}
		s.Require().NotNil(textData)
		s.Equal(schemapb.DataType_Text, textData.GetType())
		s.Equal(values, textData.GetScalars().GetStringData().GetData())
	}
}

func (s *ColumnBasedDataOptionSuite) TestTimestamptzColumnInsertAndUpsertRequests() {
	const collectionName = "timestamptz_write_option"
	values := []time.Time{
		time.Date(2026, time.November, 16, 12, 30, 0, 0, time.UTC),
		time.Date(2026, time.November, 16, 20, 30, 0, 123456789, time.FixedZone("UTC+8", 8*60*60)),
	}
	expected := []string{"2026-11-16T12:30:00Z", "2026-11-16T12:30:00.123456Z"}
	coll := &entity.Collection{
		Schema: entity.NewSchema().WithName(collectionName).
			WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
			WithField(entity.NewField().WithName("created_at").WithDataType(entity.FieldTypeTimestamptz)),
	}

	opt := NewColumnBasedInsertOption(collectionName).
		WithTimestamptzColumn("created_at", values).
		WithInt64Column("id", []int64{1, 2})

	insertReq, err := opt.InsertRequest(coll)
	s.Require().NoError(err)
	s.EqualValues(2, insertReq.GetNumRows())

	upsertReq, err := opt.UpsertRequest(coll)
	s.Require().NoError(err)
	s.EqualValues(2, upsertReq.GetNumRows())

	for _, fieldsData := range [][]*schemapb.FieldData{insertReq.GetFieldsData(), upsertReq.GetFieldsData()} {
		s.Require().Len(fieldsData, 2)
		var timestampData *schemapb.FieldData
		for _, fd := range fieldsData {
			if fd.GetFieldName() == "created_at" {
				timestampData = fd
				break
			}
		}
		s.Require().NotNil(timestampData)
		s.Equal(schemapb.DataType_Timestamptz, timestampData.GetType())
		s.Equal(expected, timestampData.GetScalars().GetStringData().GetData())
	}
}

func (s *ColumnBasedDataOptionSuite) TestDecimalColumnInsertAndUpsertRequests() {
	const collectionName = "decimal_write_option"
	newColl := func(precision, scale int) *entity.Collection {
		return &entity.Collection{
			Schema: entity.NewSchema().WithName(collectionName).
				WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
				WithField(entity.NewField().WithName("price").WithDataType(entity.FieldTypeDecimal).WithDecimal(precision, scale)),
		}
	}

	s.Run("decimal64", func() {
		price, err := column.NewNullableColumnDecimal("price", entity.DecimalSpec{Precision: 10, Scale: 2},
			[]string{"19.99", "-0.01"}, []bool{true, false, true})
		s.Require().NoError(err)
		opt := NewColumnBasedInsertOption(collectionName).
			WithColumns(price).
			WithInt64Column("id", []int64{1, 2, 3})

		insertReq, err := opt.InsertRequest(newColl(10, 2))
		s.Require().NoError(err)
		upsertReq, err := opt.UpsertRequest(newColl(10, 2))
		s.Require().NoError(err)
		for _, fieldsData := range [][]*schemapb.FieldData{insertReq.GetFieldsData(), upsertReq.GetFieldsData()} {
			var priceData *schemapb.FieldData
			for _, fd := range fieldsData {
				if fd.GetFieldName() == "price" {
					priceData = fd
				}
			}
			s.Require().NotNil(priceData)
			s.Equal(schemapb.DataType_Decimal, priceData.GetType())
			data := priceData.GetScalars().GetBytesData().GetData()
			s.Require().Len(data, 3)
			s.Equal([]byte{0xcf, 0x07, 0, 0, 0, 0, 0, 0}, data[0])
			s.Empty(data[1])
			s.Equal([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, data[2])
			s.Equal([]bool{true, false, true}, priceData.GetValidData())
		}
	})

	s.Run("decimal128_with_opt_in", func() {
		price, err := column.NewColumnDecimal("price", entity.DecimalSpec{Precision: 38, Scale: 0},
			[]string{"99999999999999999999999999999999999999"}, column.WithExperimentalDecimal128())
		s.Require().NoError(err)
		req, err := NewColumnBasedInsertOption(collectionName).WithColumns(price).WithInt64Column("id", []int64{1}).
			InsertRequest(newColl(38, 0))
		s.Require().NoError(err)
		for _, fd := range req.GetFieldsData() {
			if fd.GetFieldName() == "price" {
				s.Len(fd.GetScalars().GetBytesData().GetData()[0], 16)
			}
		}
	})

	s.Run("spec_mismatch_fails_before_insertion", func() {
		price, err := column.NewColumnDecimal("price", entity.DecimalSpec{Precision: 10, Scale: 3}, []string{"1.5"})
		s.Require().NoError(err)
		_, err = NewColumnBasedInsertOption(collectionName).WithColumns(price).WithInt64Column("id", []int64{1}).
			InsertRequest(newColl(10, 2))
		s.ErrorContains(err, "Decimal(10, 3) but collection field definition is Decimal(10, 2)")
	})

	s.Run("schema_without_precision_fails", func() {
		price, err := column.NewColumnDecimal("price", entity.DecimalSpec{Precision: 10, Scale: 2}, []string{"1.5"})
		s.Require().NoError(err)
		coll := &entity.Collection{
			Schema: entity.NewSchema().WithName(collectionName).
				WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
				WithField(entity.NewField().WithName("price").WithDataType(entity.FieldTypeDecimal)),
		}
		_, err = NewColumnBasedInsertOption(collectionName).WithColumns(price).WithInt64Column("id", []int64{1}).
			InsertRequest(coll)
		s.ErrorContains(err, "no precision type param")
	})
}

func (s *ColumnBasedDataOptionSuite) TestRowBasedWithNamespaceKeepsRows() {
	collName := "namespace_row_write_option"
	namespace := "tenant_a"
	partition := "partition_a"
	coll := &entity.Collection{
		Schema: entity.NewSchema().WithName(collName).
			WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
			WithField(entity.NewField().WithName("name").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64)),
	}
	rows := []any{map[string]any{"id": int64(1), "name": "alice"}}

	var insertOpt InsertOption = NewRowBasedInsertOption(collName, rows...).
		WithPartition(partition).
		WithNamespace(namespace)
	insertReq, err := insertOpt.InsertRequest(coll)
	s.Require().NoError(err)
	s.Equal(partition, insertReq.GetPartitionName())
	s.Equal(namespace, insertReq.GetNamespace())
	s.EqualValues(1, insertReq.GetNumRows())
	s.Len(insertReq.GetFieldsData(), 2)

	var upsertOpt UpsertOption = NewRowBasedInsertOption(collName, rows...).
		WithPartition(partition).
		WithNamespace(namespace)
	upsertReq, err := upsertOpt.UpsertRequest(coll)
	s.Require().NoError(err)
	s.Equal(partition, upsertReq.GetPartitionName())
	s.Equal(namespace, upsertReq.GetNamespace())
	s.EqualValues(1, upsertReq.GetNumRows())
	s.Len(upsertReq.GetFieldsData(), 2)
}

func (s *ColumnBasedDataOptionSuite) TestRowBasedAutoIDUpsertKeepsLookupPrimaryKey() {
	collName := "auto_id_row_upsert"
	coll := &entity.Collection{
		Schema: entity.NewSchema().WithName(collName).
			WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true).WithIsAutoID(true)).
			WithField(entity.NewField().WithName("vector").WithDataType(entity.FieldTypeFloatVector).WithDim(2)),
	}
	rows := []any{map[string]any{
		"id":     int64(7),
		"vector": []float32{0.1, 0.2},
	}}
	opt := NewRowBasedInsertOption(collName, rows...)

	insertReq, err := opt.InsertRequest(coll)
	s.Require().NoError(err)
	for _, field := range insertReq.GetFieldsData() {
		s.NotEqual("id", field.GetFieldName())
	}

	upsertReq, err := opt.UpsertRequest(coll)
	s.Require().NoError(err)
	var primaryKey *schemapb.FieldData
	for _, field := range upsertReq.GetFieldsData() {
		if field.GetFieldName() == "id" {
			primaryKey = field
			break
		}
	}
	s.Require().NotNil(primaryKey)
	s.Equal([]int64{7}, primaryKey.GetScalars().GetLongData().GetData())
}

func TestRowBasedDataOption(t *testing.T) {
	suite.Run(t, new(ColumnBasedDataOptionSuite))
}

type DeleteOptionSuite struct {
	MockSuiteBase
}

func (s *DeleteOptionSuite) TestBasic() {
	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	opt := NewDeleteOption(collectionName)

	req, err := opt.Request()
	s.Require().NoError(err)
	s.Equal(collectionName, req.GetCollectionName())
}

func (s *DeleteOptionSuite) TestWithNamespace() {
	collectionName := fmt.Sprintf("coll_%s", s.randString(6))
	namespace := "tenant_a"

	req, err := NewDeleteOption(collectionName).WithNamespace(namespace).Request()
	s.Require().NoError(err)
	s.Equal(namespace, req.GetNamespace())
}

func (s *DeleteOptionSuite) TestWithRLSContext() {
	req, err := NewDeleteOption("collection").
		WithRLSPrincipal("alice").
		WithSkipRLS(true).
		Request()
	s.Require().NoError(err)
	s.Equal("alice", req.GetRlsPrincipal())
	s.True(req.GetSkipRls())
}

func (s *DeleteOptionSuite) TestWithTemplateParam() {
	blob, err := NewRoaringBitmapBlob([]int64{-1, 0, 42})
	s.Require().NoError(err)

	req, err := NewDeleteOption("collection").
		WithExpr("membership_match(id, {ids}, type=roaring)").
		WithTemplateParam("ids", blob).
		Request()
	s.Require().NoError(err)
	value := req.GetExprTemplateValues()["ids"]
	s.Require().NotNil(value)
	bytesValue, ok := value.GetVal().(*schemapb.TemplateValue_BytesVal)
	s.Require().True(ok)
	s.Equal([]byte(blob), bytesValue.BytesVal)
}

func (s *DeleteOptionSuite) TestTemplateParamConversionError() {
	// Request() surfaces the conversion failure instead of returning a request
	// that silently lacks the template value. Before DeleteOption gained the
	// error return this was dropped, and a caller building the protobuf
	// directly would send an expression whose placeholder was never bound.
	_, err := NewDeleteOption("collection").
		WithExpr("membership_match(id, {ids}, type=roaring)").
		WithTemplateParam("ids", struct{ Unsupported bool }{}).
		Request()
	s.Require().Error(err)
	s.Contains(err.Error(), "ids")
}

func TestDeleteOption(t *testing.T) {
	suite.Run(t, new(DeleteOptionSuite))
}
