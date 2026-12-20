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
		WithStructArrayColumn("invalid", nil, nil).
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

func (s *ColumnBasedDataOptionSuite) TestRowBasedWithNamespaceKeepsRows() {
	collName := "namespace_row_write_option"
	namespace := "tenant_a"
	partition := "partition_a"
	coll := &entity.Collection{
		UpdateTimestamp: 42,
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
	s.Equal(coll.UpdateTimestamp, insertReq.GetSchemaTimestamp())
	s.Equal(partition, insertReq.GetPartitionName())
	s.Equal(namespace, insertReq.GetNamespace())
	s.EqualValues(1, insertReq.GetNumRows())
	s.Len(insertReq.GetFieldsData(), 2)

	var upsertOpt UpsertOption = NewRowBasedInsertOption(collName, rows...).
		WithPartition(partition).
		WithNamespace(namespace)
	upsertReq, err := upsertOpt.UpsertRequest(coll)
	s.Require().NoError(err)
	s.Equal(coll.UpdateTimestamp, upsertReq.GetSchemaTimestamp())
	s.Equal(partition, upsertReq.GetPartitionName())
	s.Equal(namespace, upsertReq.GetNamespace())
	s.EqualValues(1, upsertReq.GetNumRows())
	s.Len(upsertReq.GetFieldsData(), 2)
}

func (s *ColumnBasedDataOptionSuite) TestRowBasedRejectsMixedColumns() {
	schema := entity.NewStructSchema().WithField(entity.NewField().WithName("age").WithDataType(entity.FieldTypeInt64))
	coll := &entity.Collection{Schema: entity.NewSchema().
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true).WithIsAutoID(true)).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(2).WithNullable(true)).
		WithField(entity.NewField().WithName("clips").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeStruct).WithStructSchema(schema))}

	s.Run("invalid deferred struct column rejected as mixed options", func() {
		opt := NewRowBasedInsertOption("c", map[string]any{"id": int64(1)})
		opt.WithStructArrayColumn("clips", nil, nil)
		req, err := opt.InsertRequest(coll)
		s.ErrorIs(err, merr.ErrParameterInvalid)
		s.ErrorContains(err, "column-based helpers cannot be combined with row-based write options")
		s.Nil(req)
	})

	s.Run("explicit vector column rejected on insert and upsert", func() {
		opt := NewRowBasedInsertOption("c", map[string]any{})
		opt.WithFloatVectorColumn("vec", 2, [][]float32{{1, 2}})
		req, err := opt.InsertRequest(coll)
		s.Nil(req)
		s.ErrorIs(err, merr.ErrParameterInvalid)
		s.ErrorContains(err, "column-based helpers cannot be combined with row-based write options")

		ureq, err := opt.UpsertRequest(coll)
		s.Nil(ureq)
		s.ErrorIs(err, merr.ErrParameterInvalid)
	})

	s.Run("valid struct column rejected on insert and upsert", func() {
		opt := NewRowBasedInsertOption("c", map[string]any{})
		opt.WithStructArrayColumn("clips", schema, []map[string]any{{"age": []int64{1}}})
		req, err := opt.InsertRequest(coll)
		s.Nil(req)
		s.ErrorIs(err, merr.ErrParameterInvalid)

		ureq, err := opt.UpsertRequest(coll)
		s.Nil(ureq)
		s.ErrorIs(err, merr.ErrParameterInvalid)
	})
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

func (s *ColumnBasedDataOptionSuite) TestDefaultValueColumnValidity() {
	coll := &entity.Collection{Schema: entity.NewSchema().
		WithField(entity.NewField().WithName("point").WithDataType(entity.FieldTypeGeometry).WithDefaultValueString("POINT (0 0)")).
		WithField(entity.NewField().WithName("rank").WithDataType(entity.FieldTypeInt64).WithDefaultValueLong(10))}
	point := column.NewColumnGeometryWKT("point", []string{"POINT (1 2)"})
	rank := column.NewColumnInt64("rank", []int64{0})
	valid := map[string]any{"point": "POINT (1 2)", "rank": int64(0)}
	for _, opt := range []UpsertOption{
		NewColumnBasedInsertOption("c").WithColumns(point, rank).WithPartialUpdate(true),
		NewRowBasedInsertOption("c", valid).WithPartialUpdate(true),
	} {
		req, err := opt.UpsertRequest(coll)
		s.Require().NoError(err)
		s.Require().Len(req.GetFieldsData(), 2)
		for _, fd := range req.GetFieldsData() {
			s.Empty(fd.GetValidData())
			s.Empty(fd.GetScalars().GetValidData())
		}
		s.Equal([]string{"POINT (1 2)"}, req.GetFieldsData()[0].GetScalars().GetGeometryWktData().GetData())
		s.Equal([]int64{0}, req.GetFieldsData()[1].GetScalars().GetLongData().GetData())
	}
	s.False(point.Nullable())
	s.False(rank.Nullable())
	null := map[string]any{"point": nil, "rank": nil}
	for _, missing := range []map[string]any{{}, null} {
		for _, tc := range []struct {
			rows []any
			mask []bool
		}{
			{[]any{valid, missing}, []bool{true, false}},
			{[]any{missing, valid}, []bool{false, true}},
		} {
			req, err := NewRowBasedInsertOption("c", tc.rows...).InsertRequest(coll)
			s.Require().NoError(err)
			s.Require().Len(req.GetFieldsData(), 2)
			for _, fd := range req.GetFieldsData() {
				s.Equal(tc.mask, fd.GetScalars().GetValidData())
			}
		}
	}
}

func (s *ColumnBasedDataOptionSuite) TestInsertKeepsOptionalAutoIDPk() {
	coll := &entity.Collection{Schema: entity.NewSchema().
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true).WithIsAutoID(true)).
		WithField(entity.NewField().WithName("n").WithDataType(entity.FieldTypeInt64))}
	absent := map[string]any{"n": int64(1)}
	present := map[string]any{"n": int64(2), "id": int64(7)}
	opt := NewRowBasedInsertOption("c", absent, absent).WithKeepAutoIDPk(true)
	req, err := opt.InsertRequest(coll)
	s.Require().NoError(err)
	s.EqualValues(2, req.GetNumRows())
	s.Require().Len(req.GetFieldsData(), 1)
	s.Equal("n", req.GetFieldsData()[0].GetFieldName())
	// Upsert omits an all-absent AutoID PK so Proxy returns the authoritative error,
	// while still rejecting mixed presence across rows.
	upsertReq, err := opt.UpsertRequest(coll)
	s.Require().NoError(err)
	s.EqualValues(2, upsertReq.GetNumRows())
	s.Require().Len(upsertReq.GetFieldsData(), 1)
	s.Equal("n", upsertReq.GetFieldsData()[0].GetFieldName())
	for _, rows := range [][]any{{present, absent}, {absent, present}} {
		_, err := NewRowBasedInsertOption("c", rows...).UpsertRequest(coll)
		s.ErrorContains(err, "row 1")
		s.ErrorContains(err, `"id"`)
	}
	req, err = NewRowBasedInsertOption("c", present, present).WithKeepAutoIDPk(true).InsertRequest(coll)
	s.Require().NoError(err)
	s.Require().Len(req.GetFieldsData(), 2)
	s.Equal("id", req.GetFieldsData()[0].GetFieldName())
	s.Equal([]int64{7, 7}, req.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	for _, rows := range [][]any{{present, absent}, {absent, present}} {
		_, err := NewRowBasedInsertOption("c", rows...).WithKeepAutoIDPk(true).InsertRequest(coll)
		s.ErrorContains(err, "row 1")
		s.ErrorContains(err, `"id"`)
	}

	// Partial upsert with AutoID PK allows all-omitted (left to Proxy) and rejects mixed presence.
	partialReq, err := NewRowBasedInsertOption("c", absent, absent).WithPartialUpdate(true).UpsertRequest(coll)
	s.Require().NoError(err)
	s.EqualValues(2, partialReq.GetNumRows())
	s.Require().Len(partialReq.GetFieldsData(), 1)
	s.Equal("n", partialReq.GetFieldsData()[0].GetFieldName())
	for _, rows := range [][]any{{present, absent}, {absent, present}} {
		_, err := NewRowBasedInsertOption("c", rows...).WithPartialUpdate(true).UpsertRequest(coll)
		s.ErrorContains(err, "row 1")
		s.ErrorContains(err, `"id"`)
	}
}

func (s *ColumnBasedDataOptionSuite) TestStructArrayOptionSnapshotsInputs() {
	schema := entity.NewStructSchema().
		WithField(entity.NewField().WithName("a").WithDataType(entity.FieldTypeFloatVector).WithDim(2)).
		WithField(entity.NewField().WithName("n").WithDataType(entity.FieldTypeInt64).WithNullable(true)).
		WithField(entity.NewField().WithName("tags").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeInt64).WithNullable(true))
	coll := &entity.Collection{Schema: entity.NewSchema().WithField(entity.NewField().WithName("s").
		WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeStruct).WithStructSchema(schema))}
	declared := entity.NewStructSchema().
		WithField(entity.NewField().WithName("a").WithDataType(entity.FieldTypeFloatVector).WithDim(2)).
		WithField(entity.NewField().WithName("n").WithDataType(entity.FieldTypeInt64).WithNullable(true)).
		WithField(entity.NewField().WithName("tags").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeInt64).WithNullable(true))
	v0, v1 := []float32{1, 2}, []float32{3, 4}
	n0 := int64(11)
	tag0 := []int64{7}
	rows := []map[string]any{
		{"a": [][]float32{v0}, "n": []*int64{&n0}, "tags": [][]int64{tag0}},
		{"a": [][]float32{v1}, "n": []*int64{nil}, "tags": [][]int64{nil}},
	}
	opt := NewColumnBasedInsertOption("c").WithStructArrayColumn("s", declared, rows).WithPathReplace("s", "[0]")
	v0[0] = 99
	v1[1] = 88
	n0 = 999
	tag0[0] = 777
	rows[0]["a"] = nil
	rows[1] = nil
	declared.Fields[0].WithName("changed").WithDim(9)
	declared.Fields[0] = nil
	insert, err := opt.InsertRequest(coll)
	s.Require().NoError(err)
	upsert, err := opt.UpsertRequest(coll)
	s.Require().NoError(err)
	for _, fields := range [][]*schemapb.FieldData{insert.GetFieldsData(), upsert.GetFieldsData()} {
		s.Require().Len(fields, 1)
		children := fields[0].GetStructArrays().GetFields()
		s.Require().Len(children, 3)
		s.Equal("a", children[0].GetFieldName())
		values := children[0].GetVectors().GetVectorArray().GetData()
		s.Require().Len(values, 2)
		s.EqualValues(2, values[0].GetDim())
		s.Equal([]float32{1, 2}, values[0].GetFloatVector().GetData())
		s.Equal([]float32{3, 4}, values[1].GetFloatVector().GetData())

		s.Equal("n", children[1].GetFieldName())
		nRows := children[1].GetScalars().GetArrayData().GetData()
		s.Require().Len(nRows, 2)
		s.Equal([]bool{true}, nRows[0].GetValidData())
		s.Equal([]int64{11}, nRows[0].GetLongData().GetData())
		s.Equal([]bool{false}, nRows[1].GetValidData())
		s.Empty(nRows[1].GetLongData().GetData())

		s.Equal("tags", children[2].GetFieldName())
		tagRows := children[2].GetScalars().GetArrayData().GetData()
		s.Require().Len(tagRows, 2)
		s.Equal([]bool{true}, tagRows[0].GetValidData())
		s.Equal([]int64{7}, tagRows[0].GetArrayData().GetData()[0].GetLongData().GetData())
		s.Equal([]bool{false}, tagRows[1].GetValidData())
		s.Empty(tagRows[1].GetArrayData().GetData())
	}

	// Self-referential invalid values must return a type error rather than overflowing the stack.
	cyclicAny := make([]any, 1)
	cyclicAny[0] = cyclicAny
	type recSlice []recSlice
	cyclicSlice := make(recSlice, 1)
	cyclicSlice[0] = cyclicSlice
	type recPtr *recPtr
	var cyclicPtr recPtr
	cyclicPtr = &cyclicPtr
	for _, bad := range []any{cyclicAny, cyclicSlice, cyclicPtr} {
		_, err := NewColumnBasedInsertOption("c").
			WithStructArrayColumn("s", schema, []map[string]any{{"a": bad, "n": []int64{1}, "tags": [][]int64{{1}}}}).
			InsertRequest(coll)
		s.ErrorContains(err, "unexpected append value type")
	}
}

func (s *ColumnBasedDataOptionSuite) TestRowBasedInsertAllFieldsOmitted() {
	coll := &entity.Collection{Schema: entity.NewSchema().
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true).WithIsAutoID(true)).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(2).WithNullable(true)).
		WithField(entity.NewField().WithName("rank").WithDataType(entity.FieldTypeInt64).WithDefaultValueLong(10))}
	req, err := NewRowBasedInsertOption("c", map[string]any{}, map[string]any{}).InsertRequest(coll)
	s.Require().NoError(err)
	s.Empty(req.GetFieldsData())
	s.EqualValues(2, req.GetNumRows())
}

func (s *ColumnBasedDataOptionSuite) TestRowBasedPartialUpsertAllFieldsOmitted() {
	coll := &entity.Collection{Schema: entity.NewSchema().
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true))}
	req, err := NewRowBasedInsertOption("c", map[string]any{}, map[string]any{}).
		WithPartialUpdate(true).UpsertRequest(coll)
	s.Require().NoError(err)
	s.Empty(req.GetFieldsData())
	s.EqualValues(2, req.GetNumRows())
}

func (s *ColumnBasedDataOptionSuite) TestRowBasedNullableFieldValidity() {
	for _, tc := range []struct {
		field  *entity.Field
		values []any
		check  func(fd *schemapb.FieldData, value any)
	}{
		{
			entity.NewField().WithDataType(entity.FieldTypeJSON),
			[]any{map[string]any{"key": "value"}},
			func(fd *schemapb.FieldData, _ any) {
				s.Equal([][]byte{[]byte(`{"key":"value"}`)}, fd.GetScalars().GetJsonData().GetData())
			},
		},
		{
			entity.NewField().WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeInt64),
			[]any{[]int64{1, 2}},
			func(fd *schemapb.FieldData, _ any) {
				arr := fd.GetScalars().GetArrayData().GetData()
				s.Require().Len(arr, 1)
				s.Equal([]int64{1, 2}, arr[0].GetLongData().GetData())
			},
		},
		{
			entity.NewField().WithDataType(entity.FieldTypeTimestamptz),
			[]any{time.Unix(0, 0).UTC()},
			func(fd *schemapb.FieldData, _ any) {
				s.Equal([]string{"1970-01-01T00:00:00Z"}, fd.GetScalars().GetStringData().GetData())
			},
		},
		{
			entity.NewField().WithDataType(entity.FieldTypeGeometry),
			[]any{"POINT (1 2)"},
			func(fd *schemapb.FieldData, _ any) {
				s.Equal([]string{"POINT (1 2)"}, fd.GetScalars().GetGeometryWktData().GetData())
			},
		},
		{
			entity.NewField().WithDataType(entity.FieldTypeText),
			[]any{"content"},
			func(fd *schemapb.FieldData, _ any) {
				s.Equal([]string{"content"}, fd.GetScalars().GetStringData().GetData())
			},
		},
		{
			entity.NewField().WithDataType(entity.FieldTypeFloatVector).WithDim(2),
			[]any{[]float32{1, 2}, entity.FloatVector{3, 4}},
			func(fd *schemapb.FieldData, value any) {
				var want []float32
				switch v := value.(type) {
				case []float32:
					want = v
				case entity.FloatVector:
					want = []float32(v)
				}
				s.Equal(want, fd.GetVectors().GetFloatVector().GetData())
			},
		},
		{
			entity.NewField().WithDataType(entity.FieldTypeBinaryVector).WithDim(8),
			[]any{[]byte{3}, entity.BinaryVector{4}},
			func(fd *schemapb.FieldData, value any) {
				var want []byte
				switch v := value.(type) {
				case []byte:
					want = v
				case entity.BinaryVector:
					want = []byte(v)
				}
				s.Equal(want, fd.GetVectors().GetBinaryVector())
			},
		},
		{
			entity.NewField().WithDataType(entity.FieldTypeFloat16Vector).WithDim(2),
			[]any{[]float32{1, 2}, entity.FloatVector{3, 4}, []byte{1, 2, 3, 4}, entity.Float16Vector{5, 6, 7, 8}},
			func(fd *schemapb.FieldData, value any) {
				var want []byte
				switch v := value.(type) {
				case []float32:
					want = entity.FloatVector(v).ToFloat16Vector()
				case entity.FloatVector:
					want = v.ToFloat16Vector()
				case []byte:
					want = v
				case entity.Float16Vector:
					want = []byte(v)
				}
				s.Equal(want, fd.GetVectors().GetFloat16Vector())
			},
		},
		{
			entity.NewField().WithDataType(entity.FieldTypeBFloat16Vector).WithDim(2),
			[]any{[]float32{1, 2}, entity.FloatVector{3, 4}, []byte{1, 2, 3, 4}, entity.BFloat16Vector{5, 6, 7, 8}},
			func(fd *schemapb.FieldData, value any) {
				var want []byte
				switch v := value.(type) {
				case []float32:
					want = entity.FloatVector(v).ToBFloat16Vector()
				case entity.FloatVector:
					want = v.ToBFloat16Vector()
				case []byte:
					want = v
				case entity.BFloat16Vector:
					want = []byte(v)
				}
				s.Equal(want, fd.GetVectors().GetBfloat16Vector())
			},
		},
		{
			entity.NewField().WithDataType(entity.FieldTypeInt8Vector).WithDim(2),
			[]any{[]int8{1, 2}, entity.Int8Vector{3, 4}},
			func(fd *schemapb.FieldData, value any) {
				var want []byte
				switch v := value.(type) {
				case []int8:
					want = []byte{byte(v[0]), byte(v[1])}
				case entity.Int8Vector:
					want = []byte{byte(v[0]), byte(v[1])}
				}
				s.Equal(want, fd.GetVectors().GetInt8Vector())
			},
		},
	} {
		s.Run(tc.field.DataType.Name(), func() {
			coll := &entity.Collection{Schema: entity.NewSchema().
				WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
				WithField(tc.field.WithName("value").WithNullable(true))}
			for _, value := range tc.values {
				req, err := NewRowBasedInsertOption("c",
					map[string]any{"id": int64(1)},
					map[string]any{"id": int64(2), "value": value},
					map[string]any{"id": int64(3), "value": nil},
				).InsertRequest(coll)
				s.Require().NoError(err)
				s.EqualValues(3, req.GetNumRows())
				s.Require().Len(req.GetFieldsData(), 2)
				fd := req.GetFieldsData()[1]
				if scalars := fd.GetScalars(); scalars != nil {
					s.Equal([]bool{false, true, false}, scalars.GetValidData())
				} else {
					s.Equal([]bool{false, true, false}, fd.GetVectors().GetValidData())
				}
				tc.check(fd, value)
			}
		})
	}
}

func (s *ColumnBasedDataOptionSuite) TestRowBasedPartialUpdateOmittedFields() {
	coll := &entity.Collection{Schema: entity.NewSchema().
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("tags").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("label").WithDataType(entity.FieldTypeVarChar).WithNullable(true)).
		WithField(entity.NewField().WithName("required").WithDataType(entity.FieldTypeInt64))}
	withLabel := map[string]any{"id": int64(1), "tags": []int64{4}, "label": "one"}
	withoutLabel := map[string]any{"id": int64(2), "tags": []int64{5}}
	for _, tc := range []struct {
		name      string
		configure func(*rowBasedDataOption) *rowBasedDataOption
	}{
		{"explicit", func(o *rowBasedDataOption) *rowBasedDataOption { return o.WithPartialUpdate(true) }},
		{"path replace", func(o *rowBasedDataOption) *rowBasedDataOption { return o.WithPathReplace("tags", "[0]") }},
	} {
		s.Run(tc.name, func() {
			req, err := tc.configure(NewRowBasedInsertOption("c", withoutLabel, withoutLabel)).UpsertRequest(coll)
			s.Require().NoError(err)
			s.True(req.GetPartialUpdate())
			s.EqualValues(2, req.GetNumRows())
			s.Require().Len(req.GetFieldsData(), 2)
			s.Equal("id", req.GetFieldsData()[0].GetFieldName())
			s.Equal("tags", req.GetFieldsData()[1].GetFieldName())

			for _, rows := range [][]any{{withLabel, withoutLabel}, {withoutLabel, withLabel}} {
				req, err := tc.configure(NewRowBasedInsertOption("c", rows...)).UpsertRequest(coll)
				s.Nil(req)
				s.ErrorContains(err, "row 1")
				s.ErrorContains(err, `"label"`)
			}
		})
	}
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
