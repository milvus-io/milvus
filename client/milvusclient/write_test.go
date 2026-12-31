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
	"context"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc/metadata"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

type WriteSuite struct {
	MockSuiteBase

	schema    *entity.Schema
	schemaDyn *entity.Schema
}

func (s *WriteSuite) SetupSuite() {
	s.MockSuiteBase.SetupSuite()
	s.schema = entity.NewSchema().
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("vector").WithDataType(entity.FieldTypeFloatVector).WithDim(128)).
		WithField(entity.NewField().WithName("fp16_vector").WithDataType(entity.FieldTypeFloat16Vector).WithDim(128)).
		WithField(entity.NewField().WithName("bf16_vector").WithDataType(entity.FieldTypeBFloat16Vector).WithDim(128)).
		WithField(entity.NewField().WithName("int8_vector").WithDataType(entity.FieldTypeInt8Vector).WithDim(128))

	s.schemaDyn = entity.NewSchema().WithDynamicFieldEnabled(true).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("vector").WithDataType(entity.FieldTypeFloatVector).WithDim(128)).
		WithField(entity.NewField().WithName("fp16_vector").WithDataType(entity.FieldTypeFloat16Vector).WithDim(128)).
		WithField(entity.NewField().WithName("bf16_vector").WithDataType(entity.FieldTypeBFloat16Vector).WithDim(128)).
		WithField(entity.NewField().WithName("int8_vector").WithDataType(entity.FieldTypeInt8Vector).WithDim(128))
}

func (s *WriteSuite) TestInsert() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		partName := fmt.Sprintf("part_%s", s.randString(6))
		s.setupCache(collName, s.schema)

		s.mock.EXPECT().Insert(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, ir *milvuspb.InsertRequest) (*milvuspb.MutationResult, error) {
			s.Equal(collName, ir.GetCollectionName())
			s.Equal(partName, ir.GetPartitionName())
			s.Require().Len(ir.GetFieldsData(), 5)
			s.EqualValues(3, ir.GetNumRows())
			return &milvuspb.MutationResult{
				Status:    merr.Success(),
				InsertCnt: 3,
				IDs: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1, 2, 3},
						},
					},
				},
			}, nil
		}).Once()

		result, err := s.client.Insert(ctx, NewColumnBasedInsertOption(collName).
			WithFloatVectorColumn("vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithFloat16VectorColumn("fp16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithBFloat16VectorColumn("bf16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithInt8VectorColumn("int8_vector", 128, lo.RepeatBy(3, func(i int) []int8 {
				return lo.RepeatBy(128, func(i int) int8 { return int8(rand.Intn(math.MaxUint8) - 128) })
			})).
			WithInt64Column("id", []int64{1, 2, 3}).WithPartition(partName))
		s.NoError(err)
		s.EqualValues(3, result.InsertCount)
	})

	s.Run("with_idempotency_key", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)

		s.mock.EXPECT().Insert(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, ir *milvuspb.InsertRequest) (*milvuspb.MutationResult, error) {
			md, ok := metadata.FromIncomingContext(ctx)
			s.Require().True(ok)
			s.Equal([]string{"key-1"}, md.Get(idempotencyKeyHeader))
			return &milvuspb.MutationResult{
				Status:    merr.Success(),
				InsertCnt: 3,
				IDs: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1, 2, 3},
						},
					},
				},
			}, nil
		}).Once()

		ctxWithStaleKey := metadata.AppendToOutgoingContext(ctx, idempotencyKeyHeader, "ctx-key")
		result, err := s.client.Insert(ctxWithStaleKey, NewColumnBasedInsertOption(collName).
			WithIdempotencyKey("key-1").
			WithFloatVectorColumn("vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithFloat16VectorColumn("fp16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithBFloat16VectorColumn("bf16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithInt8VectorColumn("int8_vector", 128, lo.RepeatBy(3, func(i int) []int8 {
				return lo.RepeatBy(128, func(i int) int8 { return int8(rand.Intn(math.MaxUint8) - 128) })
			})).
			WithInt64Column("id", []int64{1, 2, 3}))
		s.NoError(err)
		s.EqualValues(3, result.InsertCount)
	})

	s.Run("preserve_context_idempotency_key_without_option", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)

		s.mock.EXPECT().Insert(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, ir *milvuspb.InsertRequest) (*milvuspb.MutationResult, error) {
			md, ok := metadata.FromIncomingContext(ctx)
			s.Require().True(ok)
			s.Equal([]string{"ctx-key"}, md.Get(idempotencyKeyHeader))
			return &milvuspb.MutationResult{
				Status:    merr.Success(),
				InsertCnt: 3,
				IDs: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1, 2, 3},
						},
					},
				},
			}, nil
		}).Once()

		ctxWithKey := metadata.AppendToOutgoingContext(ctx, idempotencyKeyHeader, "ctx-key")
		result, err := s.client.Insert(ctxWithKey, NewColumnBasedInsertOption(collName).
			WithFloatVectorColumn("vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithFloat16VectorColumn("fp16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithBFloat16VectorColumn("bf16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithInt8VectorColumn("int8_vector", 128, lo.RepeatBy(3, func(i int) []int8 {
				return lo.RepeatBy(128, func(i int) int8 { return int8(rand.Intn(math.MaxUint8) - 128) })
			})).
			WithInt64Column("id", []int64{1, 2, 3}))
		s.NoError(err)
		s.EqualValues(3, result.InsertCount)
	})

	s.Run("dynamic_schema", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		partName := fmt.Sprintf("part_%s", s.randString(6))
		s.setupCache(collName, s.schemaDyn)

		s.mock.EXPECT().Insert(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, ir *milvuspb.InsertRequest) (*milvuspb.MutationResult, error) {
			s.Equal(collName, ir.GetCollectionName())
			s.Equal(partName, ir.GetPartitionName())
			s.Require().Len(ir.GetFieldsData(), 6)
			s.EqualValues(3, ir.GetNumRows())
			return &milvuspb.MutationResult{
				Status:    merr.Success(),
				InsertCnt: 3,
				IDs: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1, 2, 3},
						},
					},
				},
			}, nil
		}).Once()

		result, err := s.client.Insert(ctx, NewColumnBasedInsertOption(collName).
			WithFloatVectorColumn("vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithFloat16VectorColumn("fp16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithBFloat16VectorColumn("bf16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithInt8VectorColumn("int8_vector", 128, lo.RepeatBy(3, func(i int) []int8 {
				return lo.RepeatBy(128, func(i int) int8 { return int8(rand.Intn(math.MaxUint8) - 128) })
			})).
			WithVarcharColumn("extra", []string{"a", "b", "c"}).
			WithInt64Column("id", []int64{1, 2, 3}).WithPartition(partName))
		s.NoError(err)
		s.EqualValues(3, result.InsertCount)
	})

	s.Run("bad_input", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)
		// bs, err := proto.Marshal(s.schema.ProtoMessage())
		// s.Require().NoError(err)
		s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
			CollectionName: collName,
			Schema:         s.schema.ProtoMessage(),
		}, nil)

		type badCase struct {
			tag   string
			input InsertOption
		}

		cases := []badCase{
			{
				tag: "row_count_not_match",
				input: NewColumnBasedInsertOption(collName).WithInt64Column("id", []int64{1}).
					WithFloatVectorColumn("vector", 128, lo.RepeatBy(3, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})),
			},
			{
				tag: "duplicated_columns",
				input: NewColumnBasedInsertOption(collName).
					WithInt64Column("id", []int64{1}).
					WithInt64Column("id", []int64{2}).
					WithFloatVectorColumn("vector", 128, lo.RepeatBy(1, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithFloat16VectorColumn("fp16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithBFloat16VectorColumn("bf16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithInt8VectorColumn("int8_vector", 128, lo.RepeatBy(3, func(i int) []int8 {
						return lo.RepeatBy(128, func(i int) int8 { return int8(rand.Intn(math.MaxUint8) - 128) })
					})),
			},
			{
				tag: "different_data_type",
				input: NewColumnBasedInsertOption(collName).
					WithVarcharColumn("id", []string{"1"}).
					WithFloatVectorColumn("vector", 128, lo.RepeatBy(1, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithFloat16VectorColumn("fp16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithBFloat16VectorColumn("bf16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithInt8VectorColumn("int8_vector", 128, lo.RepeatBy(3, func(i int) []int8 {
						return lo.RepeatBy(128, func(i int) int8 { return int8(rand.Intn(math.MaxUint8) - 128) })
					})),
			},
		}

		for _, tc := range cases {
			s.Run(tc.tag, func() {
				_, err := s.client.Insert(ctx, tc.input)
				s.Error(err)
			})
		}
	})

	s.Run("failure", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)

		s.mock.EXPECT().Insert(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.Insert(ctx, NewColumnBasedInsertOption(collName).
			WithFloatVectorColumn("vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithFloat16VectorColumn("fp16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithBFloat16VectorColumn("bf16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithInt8VectorColumn("int8_vector", 128, lo.RepeatBy(3, func(i int) []int8 {
				return lo.RepeatBy(128, func(i int) int8 { return int8(rand.Intn(math.MaxUint8) - 128) })
			})).
			WithInt64Column("id", []int64{1, 2, 3}))
		s.Error(err)
	})
}

func (s *WriteSuite) TestRowWriteRetriesWithNewStructField() {
	defer s.resetMock()
	const (
		collName = "row_schema_retry"
		staleTS  = uint64(10)
		freshTS  = uint64(20)
	)
	sub := entity.NewStructSchema().WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeInt64))
	schema := entity.NewSchema().WithName(collName).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("clips").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithMaxCapacity(4).WithStructSchema(sub))
	stale := entity.NewSchema().ReadProto(schema.ProtoMessage())
	sub.WithField(entity.NewField().WithName("d").WithDataType(entity.FieldTypeInt64).WithNullable(true))

	for _, tc := range []struct {
		name     string
		upsert   bool
		newChild bool
	}{
		{"Insert/new_child", false, true},
		{"Upsert/new_child", true, true},
		{"Insert/known_child", false, false},
		{"Upsert/known_child", true, false},
	} {
		s.Run(tc.name, func() {
			s.client.collCache.collections.Insert(newCollectionCacheKey(s.client.getCurrentDB(), collName),
				&entity.Collection{Name: collName, Schema: stale, UpdateTimestamp: staleTS})
			s.resetMock()
			s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
				Status: merr.Success(), Schema: schema.ProtoMessage(), UpdateTimestamp: freshTS,
			}, nil).Once()

			type writeRequest interface {
				GetSchemaTimestamp() uint64
				GetFieldsData() []*schemapb.FieldData
			}
			var requests []writeRequest
			write := func(req writeRequest) (*milvuspb.MutationResult, error) {
				requests = append(requests, req)
				if req.GetSchemaTimestamp() == staleTS {
					return &milvuspb.MutationResult{Status: merr.Status(merr.ErrCollectionSchemaMismatch)}, nil
				}
				return &milvuspb.MutationResult{Status: merr.Success(), IDs: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}},
				}}, nil
			}
			clips := map[string]any{"score": []int64{2}}
			if tc.newChild {
				clips["d"] = []int64{73}
			}
			opt := NewRowBasedInsertOption(collName, map[string]any{"id": int64(1), "clips": clips})
			ctx := context.Background()
			var err error
			if tc.upsert {
				s.mock.EXPECT().Upsert(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, req *milvuspb.UpsertRequest) (*milvuspb.MutationResult, error) {
					return write(req)
				})
				_, err = s.client.Upsert(ctx, opt)
			} else {
				s.mock.EXPECT().Insert(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, req *milvuspb.InsertRequest) (*milvuspb.MutationResult, error) {
					return write(req)
				})
				_, err = s.client.Insert(ctx, opt)
			}
			s.Require().NoError(err)
			s.mock.AssertNumberOfCalls(s.T(), "DescribeCollection", 1)
			if tc.newChild {
				s.Require().Len(requests, 1)
			} else {
				s.Require().Len(requests, 2)
				s.Equal(staleTS, requests[0].GetSchemaTimestamp())
			}
			fresh := requests[len(requests)-1]
			s.Equal(freshTS, fresh.GetSchemaTimestamp())
			fields := lo.KeyBy(fresh.GetFieldsData(), (*schemapb.FieldData).GetFieldName)
			children := lo.KeyBy(fields["clips"].GetStructArrays().GetFields(), (*schemapb.FieldData).GetFieldName)
			child, want := "score", int64(2)
			if tc.newChild {
				child, want = "d", 73
			}
			values := children[child].GetScalars().GetArrayData().GetData()
			s.Require().Len(values, 1)
			s.Equal([]int64{want}, values[0].GetLongData().GetData())
		})
	}
}

func (s *WriteSuite) TestUpsertRejectsStructSubFieldReplaceWithoutRetry() {
	defer s.resetMock()
	const collName = "replace_subfield_short_circuit"
	sub := entity.NewStructSchema().WithField(entity.NewField().WithName("age").WithDataType(entity.FieldTypeInt64))
	schema := entity.NewSchema().WithName(collName).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("profile").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithStructSchema(sub))

	for _, tc := range []struct {
		name string
		opt  UpsertOption
	}{
		{
			name: "column",
			opt: NewColumnBasedInsertOption(collName).
				WithInt64Column("id", []int64{1}).
				WithFieldPartialOp("profile[age]", schemapb.FieldPartialUpdateOp_REPLACE),
		},
		{
			name: "row",
			opt: NewRowBasedInsertOption(collName, map[string]any{"id": int64(1)}).
				WithFieldPartialOp("profile[age]", schemapb.FieldPartialUpdateOp_REPLACE),
		},
	} {
		s.Run(tc.name, func() {
			s.resetMock()
			s.client.collCache.collections.Insert(newCollectionCacheKey(s.client.getCurrentDB(), collName),
				&entity.Collection{Name: collName, Schema: schema, UpdateTimestamp: 10})

			_, err := s.client.Upsert(context.Background(), tc.opt)
			s.ErrorIs(err, merr.ErrParameterInvalid)
			s.NotErrorIs(err, merr.ErrCollectionSchemaMismatch)
			s.ErrorContains(err, `partial struct update is not supported for struct sub-field "profile[age]"`)
			s.mock.AssertNotCalled(s.T(), "DescribeCollection", mock.Anything, mock.Anything)
			s.mock.AssertNotCalled(s.T(), "Upsert", mock.Anything, mock.Anything)
		})
	}
}

func (s *WriteSuite) TestWriteRejectsMixedRowAndColumnOptionsWithoutRetry() {
	defer s.resetMock()
	const collName = "mixed_row_column_short_circuit"
	schema := entity.NewSchema().WithName(collName).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true).WithIsAutoID(true)).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(2).WithNullable(true))

	for _, tc := range []struct {
		name   string
		upsert bool
		addCol func(opt *rowBasedDataOption)
	}{
		{
			name:   "Insert/vector_column",
			upsert: false,
			addCol: func(opt *rowBasedDataOption) { opt.WithFloatVectorColumn("vec", 2, [][]float32{{1, 2}}) },
		},
		{
			name:   "Upsert/vector_column",
			upsert: true,
			addCol: func(opt *rowBasedDataOption) { opt.WithFloatVectorColumn("vec", 2, [][]float32{{1, 2}}) },
		},
		{
			name:   "Insert/invalid_struct_column",
			upsert: false,
			addCol: func(opt *rowBasedDataOption) { opt.WithStructArrayColumn("clips", nil, []map[string]any{{}}) },
		},
		{
			name:   "Upsert/invalid_struct_column",
			upsert: true,
			addCol: func(opt *rowBasedDataOption) { opt.WithStructArrayColumn("clips", nil, []map[string]any{{}}) },
		},
	} {
		s.Run(tc.name, func() {
			s.resetMock()
			s.client.collCache.collections.Insert(newCollectionCacheKey(s.client.getCurrentDB(), collName),
				&entity.Collection{Name: collName, Schema: schema, UpdateTimestamp: 10})

			opt := NewRowBasedInsertOption(collName, map[string]any{})
			tc.addCol(opt)

			var err error
			if tc.upsert {
				_, err = s.client.Upsert(context.Background(), opt)
			} else {
				_, err = s.client.Insert(context.Background(), opt)
			}
			s.ErrorIs(err, merr.ErrParameterInvalid)
			s.NotErrorIs(err, merr.ErrCollectionSchemaMismatch)
			s.ErrorContains(err, "column-based helpers cannot be combined with row-based write options")
			s.mock.AssertNotCalled(s.T(), "DescribeCollection", mock.Anything, mock.Anything)
			s.mock.AssertNotCalled(s.T(), "Insert", mock.Anything, mock.Anything)
			s.mock.AssertNotCalled(s.T(), "Upsert", mock.Anything, mock.Anything)
		})
	}
}

func (s *WriteSuite) TestInsertRowBasedAutoID() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	schema := entity.NewSchema().
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true).WithIsAutoID(true)).
		WithField(entity.NewField().WithName("vector").WithDataType(entity.FieldTypeFloatVector).WithDim(4))

	newRows := func() []any {
		return []any{
			&autoIDRow{Vector: []float32{1, 2, 3, 4}},
			&autoIDRow{Vector: []float32{5, 6, 7, 8}},
			&autoIDRow{Vector: []float32{9, 10, 11, 12}},
		}
	}

	s.Run("write_back_success", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, schema)

		s.mock.EXPECT().Insert(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, ir *milvuspb.InsertRequest) (*milvuspb.MutationResult, error) {
			return &milvuspb.MutationResult{
				Status:    merr.Success(),
				InsertCnt: 3,
				IDs: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{Data: []int64{100, 101, 102}},
					},
				},
			}, nil
		}).Once()

		rows := newRows()
		result, err := s.client.Insert(ctx, NewRowBasedInsertOption(collName, rows...))
		s.NoError(err)
		s.EqualValues(3, result.InsertCount)
		// auto-ID pks are written back into the receiver rows
		s.EqualValues(100, rows[0].(*autoIDRow).ID)
		s.EqualValues(102, rows[2].(*autoIDRow).ID)
	})

	s.Run("write_back_failure_is_not_reported_as_insert_failure", func() {
		// The Insert RPC succeeds and the rows are committed server-side, but
		// the response carries fewer PKs than the number of rows. Reporting an
		// error would make callers retry a committed insert and create
		// duplicates, so post-commit response processing must not fail the call.
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, schema)

		s.mock.EXPECT().Insert(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, ir *milvuspb.InsertRequest) (*milvuspb.MutationResult, error) {
			return &milvuspb.MutationResult{
				Status:    merr.Success(),
				InsertCnt: 3,
				IDs: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{Data: []int64{100, 101}},
					},
				},
			}, nil
		}).Once()

		rows := newRows()
		result, err := s.client.Insert(ctx, NewRowBasedInsertOption(collName, rows...))
		s.NoError(err)
		// server-acknowledged count is authoritative
		s.EqualValues(3, result.InsertCount)
		// IDs are best-effort: the two returned PKs are surfaced, the anomaly
		// is observable as len(result.IDs) < result.InsertCount
		s.EqualValues(2, result.IDs.Len())
		// rows are left without the auto-ID pk filled
		s.EqualValues(0, rows[0].(*autoIDRow).ID)
	})
}

type autoIDRow struct {
	ID     int64     `milvus:"name:id"`
	Vector []float32 `milvus:"name:vector"`
}

func (s *WriteSuite) TestUpsert() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		partName := fmt.Sprintf("part_%s", s.randString(6))
		s.setupCache(collName, s.schema)

		s.mock.EXPECT().Upsert(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, ur *milvuspb.UpsertRequest) (*milvuspb.MutationResult, error) {
			s.Equal(collName, ur.GetCollectionName())
			s.Equal(partName, ur.GetPartitionName())
			s.Require().Len(ur.GetFieldsData(), 5)
			s.EqualValues(3, ur.GetNumRows())
			return &milvuspb.MutationResult{
				Status:    merr.Success(),
				UpsertCnt: 3,
				IDs: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1, 2, 3},
						},
					},
				},
			}, nil
		}).Once()

		result, err := s.client.Upsert(ctx, NewColumnBasedInsertOption(collName).
			WithFloatVectorColumn("vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithFloat16VectorColumn("fp16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithBFloat16VectorColumn("bf16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithInt8VectorColumn("int8_vector", 128, lo.RepeatBy(3, func(i int) []int8 {
				return lo.RepeatBy(128, func(i int) int8 { return int8(rand.Intn(math.MaxUint8) - 128) })
			})).
			WithInt64Column("id", []int64{1, 2, 3}).WithPartition(partName))
		s.NoError(err)
		s.EqualValues(3, result.UpsertCount)
	})

	s.Run("dynamic_schema", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		partName := fmt.Sprintf("part_%s", s.randString(6))
		s.setupCache(collName, s.schemaDyn)

		s.mock.EXPECT().Upsert(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, ur *milvuspb.UpsertRequest) (*milvuspb.MutationResult, error) {
			s.Equal(collName, ur.GetCollectionName())
			s.Equal(partName, ur.GetPartitionName())
			s.Require().Len(ur.GetFieldsData(), 6)
			s.EqualValues(3, ur.GetNumRows())
			return &milvuspb.MutationResult{
				Status:    merr.Success(),
				UpsertCnt: 3,
				IDs: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1, 2, 3},
						},
					},
				},
			}, nil
		}).Once()

		result, err := s.client.Upsert(ctx, NewColumnBasedInsertOption(collName).
			WithFloatVectorColumn("vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithFloat16VectorColumn("fp16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithBFloat16VectorColumn("bf16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithInt8VectorColumn("int8_vector", 128, lo.RepeatBy(3, func(i int) []int8 {
				return lo.RepeatBy(128, func(i int) int8 { return int8(rand.Intn(math.MaxUint8) - 128) })
			})).
			WithVarcharColumn("extra", []string{"a", "b", "c"}).
			WithInt64Column("id", []int64{1, 2, 3}).WithPartition(partName))
		s.NoError(err)
		s.EqualValues(3, result.UpsertCount)
	})

	s.Run("bad_input", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)
		s.mock.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
			CollectionName: collName,
			Schema:         s.schema.ProtoMessage(),
		}, nil)

		type badCase struct {
			tag   string
			input UpsertOption
		}

		cases := []badCase{
			{
				tag: "row_count_not_match",
				input: NewColumnBasedInsertOption(collName).WithInt64Column("id", []int64{1}).
					WithFloatVectorColumn("vector", 128, lo.RepeatBy(3, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithFloat16VectorColumn("fp16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithBFloat16VectorColumn("bf16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithInt8VectorColumn("int8_vector", 128, lo.RepeatBy(3, func(i int) []int8 {
						return lo.RepeatBy(128, func(i int) int8 { return int8(rand.Intn(math.MaxUint8) - 128) })
					})),
			},
			{
				tag: "duplicated_columns",
				input: NewColumnBasedInsertOption(collName).
					WithInt64Column("id", []int64{1}).
					WithInt64Column("id", []int64{2}).
					WithFloatVectorColumn("vector", 128, lo.RepeatBy(1, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithFloat16VectorColumn("fp16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithBFloat16VectorColumn("bf16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithInt8VectorColumn("int8_vector", 128, lo.RepeatBy(3, func(i int) []int8 {
						return lo.RepeatBy(128, func(i int) int8 { return int8(rand.Intn(math.MaxUint8) - 128) })
					})),
			},
			{
				tag: "different_data_type",
				input: NewColumnBasedInsertOption(collName).
					WithVarcharColumn("id", []string{"1"}).
					WithFloatVectorColumn("vector", 128, lo.RepeatBy(1, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithFloat16VectorColumn("fp16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithBFloat16VectorColumn("bf16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
						return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
					})).
					WithInt8VectorColumn("int8_vector", 128, lo.RepeatBy(3, func(i int) []int8 {
						return lo.RepeatBy(128, func(i int) int8 { return int8(rand.Intn(math.MaxUint8) - 128) })
					})),
			},
		}

		for _, tc := range cases {
			s.Run(tc.tag, func() {
				_, err := s.client.Upsert(ctx, tc.input)
				s.Error(err)
			})
		}
	})

	s.Run("idempotency_key_not_supported", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)

		_, err := s.client.Upsert(ctx, NewColumnBasedInsertOption(collName).
			WithInt64Column("id", []int64{1}).
			WithIdempotencyKey("key-1"))
		s.ErrorIs(err, merr.ErrParameterInvalid)
		s.ErrorContains(err, "only supported for Insert")
	})

	s.Run("failure", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		s.setupCache(collName, s.schema)

		s.mock.EXPECT().Upsert(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternal("mocked")).Once()

		_, err := s.client.Upsert(ctx, NewColumnBasedInsertOption(collName).
			WithFloatVectorColumn("vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithFloat16VectorColumn("fp16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithBFloat16VectorColumn("bf16_vector", 128, lo.RepeatBy(3, func(i int) []float32 {
				return lo.RepeatBy(128, func(i int) float32 { return rand.Float32() })
			})).
			WithInt8VectorColumn("int8_vector", 128, lo.RepeatBy(3, func(i int) []int8 {
				return lo.RepeatBy(128, func(i int) int8 { return int8(rand.Intn(math.MaxUint8) - 128) })
			})).
			WithInt64Column("id", []int64{1, 2, 3}))
		s.Error(err)
	})
}

func (s *WriteSuite) TestDelete() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		partName := fmt.Sprintf("part_%s", s.randString(6))

		type testCase struct {
			tag        string
			input      DeleteOption
			expectExpr string
		}

		cases := []testCase{
			{
				tag:        "raw_expr",
				input:      NewDeleteOption(collName).WithPartition(partName).WithExpr("id > 100"),
				expectExpr: "id > 100",
			},
			{
				tag:        "int_ids",
				input:      NewDeleteOption(collName).WithPartition(partName).WithInt64IDs("id", []int64{1, 2, 3}),
				expectExpr: "id in [1,2,3]",
			},
			{
				tag:        "str_ids",
				input:      NewDeleteOption(collName).WithPartition(partName).WithStringIDs("id", []string{"a", "b", "c"}),
				expectExpr: `id in ["a","b","c"]`,
			},
		}

		for _, tc := range cases {
			s.Run(tc.tag, func() {
				s.mock.EXPECT().Delete(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, dr *milvuspb.DeleteRequest) (*milvuspb.MutationResult, error) {
					s.Equal(collName, dr.GetCollectionName())
					s.Equal(partName, dr.GetPartitionName())
					s.Equal(tc.expectExpr, dr.GetExpr())
					return &milvuspb.MutationResult{
						Status:    merr.Success(),
						DeleteCnt: 100,
					}, nil
				}).Once()
				result, err := s.client.Delete(ctx, tc.input)
				s.NoError(err)
				s.EqualValues(100, result.DeleteCount)
			})
		}
	})

	s.Run("roaring template", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		blob, err := NewRoaringBitmapBlob([]int64{-1, 0, 42})
		s.Require().NoError(err)

		s.mock.EXPECT().Delete(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, dr *milvuspb.DeleteRequest) (*milvuspb.MutationResult, error) {
				s.Equal(collName, dr.GetCollectionName())
				s.Equal("membership_match(id, {ids}, type=roaring)", dr.GetExpr())
				value := dr.GetExprTemplateValues()["ids"]
				s.Require().NotNil(value)
				bytesValue, ok := value.GetVal().(*schemapb.TemplateValue_BytesVal)
				s.Require().True(ok)
				s.Equal([]byte(blob), bytesValue.BytesVal)
				return &milvuspb.MutationResult{
					Status:    merr.Success(),
					DeleteCnt: 3,
				}, nil
			}).Once()

		result, err := s.client.Delete(ctx, NewDeleteOption(collName).
			WithExpr("membership_match(id, {ids}, type=roaring)").
			WithTemplateParam("ids", blob))
		s.NoError(err)
		s.EqualValues(3, result.DeleteCount)
	})

	s.Run("invalid template value", func() {
		collName := fmt.Sprintf("coll_%s", s.randString(6))
		_, err := s.client.Delete(ctx, NewDeleteOption(collName).
			WithExpr("id == {id}").
			WithTemplateParam("id", struct{}{}))
		s.ErrorContains(err, "invalid delete expression template parameter")

		_, err = s.client.Delete(ctx, NewDeleteOption(collName).
			WithExpr("id == {id}").
			WithTemplateParam("id", nil))
		s.ErrorContains(err, "invalid delete expression template parameter")
	})
}

func (s *WriteSuite) TestDeleteEscapesVarCharIDs() {
	for _, tc := range []struct {
		name string
		pk   string
		expr string
	}{
		{"plain", "abc", `id in ["abc","other"]`},
		{"double_quote", `a"b`, `id in ["a\"b","other"]`},
		{"trailing_backslash", `a\`, `id in ["a\\","other"]`},
		{"literal_escape", `a\n`, `id in ["a\\n","other"]`},
		{"newline", "a\nb", `id in ["a\nb","other"]`},
		{"unicode", "a中文", `id in ["a中文","other"]`},
		{"single_quote", "a'b", `id in ["a'b","other"]`},
		{"backslash_quote", `a\"b`, `id in ["a\\\"b","other"]`},
		{"empty_string", "", `id in ["","other"]`},
	} {
		s.Run(tc.name, func() {
			ctx := context.Background()
			collectionName := s.randString(6)
			ids := []string{tc.pk, "other"}
			s.mock.EXPECT().Delete(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.DeleteRequest) (*milvuspb.MutationResult, error) {
				s.Equal(tc.expr, req.GetExpr())
				return &milvuspb.MutationResult{
					Status:    merr.Success(),
					DeleteCnt: 2,
				}, nil
			}).Once()

			result, err := s.client.Delete(ctx, NewDeleteOption(collectionName).WithStringIDs("id", ids))
			s.Require().NoError(err)
			s.EqualValues(2, result.DeleteCount)
			s.Equal([]string{tc.pk, "other"}, ids)
		})
	}
}

func TestWithIdempotencyKeyContext(t *testing.T) {
	parent := context.Background()
	ctx := withIdempotencyKey(parent, "key-1")
	md, ok := metadata.FromOutgoingContext(ctx)
	assert.True(t, ok)
	assert.Equal(t, []string{"key-1"}, md.Get(idempotencyKeyHeader))

	// the parent context is never mutated — the key lives on the child only
	_, ok = metadata.FromOutgoingContext(parent)
	assert.False(t, ok)

	// setting again overwrites instead of appending
	ctx = withIdempotencyKey(ctx, "key-2")
	md, _ = metadata.FromOutgoingContext(ctx)
	assert.Equal(t, []string{"key-2"}, md.Get(idempotencyKeyHeader))

	// empty key clears it without touching other metadata
	ctx = metadata.AppendToOutgoingContext(ctx, "other-key", "other-value")
	ctx = withIdempotencyKey(ctx, "")
	md, _ = metadata.FromOutgoingContext(ctx)
	assert.Empty(t, md.Get(idempotencyKeyHeader))
	assert.Equal(t, []string{"other-value"}, md.Get("other-key"))
}

func TestWrite(t *testing.T) {
	suite.Run(t, new(WriteSuite))
}
