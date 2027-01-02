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

package rootcoord

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	imocks "github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_balancer"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/tso"
	mocktso "github.com/milvus-io/milvus/internal/tso/mocks"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/cchannel"
	balancercache "github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timestamptz"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// buildAlterSchemaReq constructs a valid AlterCollectionSchemaRequest with an add operation.
func buildAlterSchemaReq(dbName, collName, inputField, outputField, funcName string) *milvuspb.AlterCollectionSchemaRequest {
	outputFieldSchema := &schemapb.FieldSchema{
		Name:             outputField,
		DataType:         schemapb.DataType_SparseFloatVector,
		IsFunctionOutput: true,
	}
	functionSchema := &schemapb.FunctionSchema{
		Name:             funcName,
		Type:             schemapb.FunctionType_BM25,
		InputFieldNames:  []string{inputField},
		OutputFieldNames: []string{outputField},
	}
	return &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
						{
							FieldSchema: outputFieldSchema,
							ExtraParams: []*commonpb.KeyValuePair{
								{Key: common.IndexTypeKey, Value: "SPARSE_INVERTED_INDEX"},
								{Key: common.MetricTypeKey, Value: "BM25"},
							},
						},
					},
					FuncSchema: []*schemapb.FunctionSchema{functionSchema},
				},
			},
		},
	}
}

func buildAlterSchemaAddFieldReq(dbName, collName, fieldName string, doBackfill bool) *milvuspb.AlterCollectionSchemaRequest {
	return buildAlterSchemaAddFieldSchemaReq(dbName, collName, &schemapb.FieldSchema{
		Name:     fieldName,
		DataType: schemapb.DataType_VarChar,
		Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "128"},
		},
	}, doBackfill)
}

func buildAlterSchemaAddFieldSchemaReq(dbName, collName string, fieldSchema *schemapb.FieldSchema, doBackfill bool) *milvuspb.AlterCollectionSchemaRequest {
	return &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
						{FieldSchema: fieldSchema},
					},
					DoPhysicalBackfill: doBackfill,
				},
			},
		},
	}
}

func buildAlterSchemaAddFunctionReq(dbName, collName string, functionSchema *schemapb.FunctionSchema) *milvuspb.AlterCollectionSchemaRequest {
	return &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FuncSchema: []*schemapb.FunctionSchema{functionSchema},
				},
			},
		},
	}
}

func TestDDLCallbacksBroadcastAlterCollectionSchema(t *testing.T) {
	enableFunctionBackfillForTest(t)
	core := initStreamingSystemAndCore(t)

	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)

	createCollectionWithVectorForTest(t, ctx, core, dbName, collectionName)
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 0)

	// case 1: action == nil
	resp, err := core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action:         nil,
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)

	// case 2: add_request == nil (action present but no Op set)
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action:         &milvuspb.AlterCollectionSchemaRequest_Action{},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)

	// case 3: add a plain field without funcSchema.
	resp, err = core.AlterCollectionSchema(ctx, buildAlterSchemaAddFieldReq(dbName, collectionName, "plain_text", false))
	require.NoError(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 1)
	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.Len(t, coll.Functions, 0)
	plainFieldFound := false
	for _, field := range coll.Fields {
		if field.Name == "plain_text" {
			plainFieldFound = true
			require.False(t, field.IsFunctionOutput)
		}
	}
	require.True(t, plainFieldFound)

	// case 3.1: DoPhysicalBackfill is ignored by alter schema.
	resp, err = core.AlterCollectionSchema(ctx, buildAlterSchemaAddFieldReq(dbName, collectionName, "plain_text_backfill", true))
	require.NoError(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 2)
	coll, err = core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.False(t, coll.ToCollectionSchemaPB().GetDoPhysicalBackfill())

	status, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.TimezoneKey, Value: "Asia/Shanghai"},
		},
	})
	require.NoError(t, merr.CheckRPCCall(status, err))

	// case 3.2: field-only TIMESTAMPTZ add rewrites string default value with collection timezone.
	defaultTimeString := "2024-01-02T03:04:05"
	resp, err = core.AlterCollectionSchema(ctx, buildAlterSchemaAddFieldSchemaReq(dbName, collectionName, &schemapb.FieldSchema{
		Name:     "created_at_tz",
		DataType: schemapb.DataType_Timestamptz,
		Nullable: true,
		DefaultValue: &schemapb.ValueField{
			Data: &schemapb.ValueField_StringData{StringData: defaultTimeString},
		},
	}, false))
	require.NoError(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 3)
	coll, err = core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	expectedTimestamptzDefault, err := timestamptz.ValidateAndReturnUnixMicroTz(defaultTimeString, "Asia/Shanghai")
	require.NoError(t, err)
	timestamptzDefaultFound := false
	for _, field := range coll.Fields {
		if field.Name == "created_at_tz" {
			timestamptzDefaultFound = true
			require.Equal(t, expectedTimestamptzDefault, field.DefaultValue.GetTimestamptzData())
			require.Empty(t, field.DefaultValue.GetStringData())
		}
	}
	require.True(t, timestamptzDefaultFound)

	// case 3.3: field-only TIMESTAMPTZ add rejects invalid string default value.
	resp, err = core.AlterCollectionSchema(ctx, buildAlterSchemaAddFieldSchemaReq(dbName, collectionName, &schemapb.FieldSchema{
		Name:     "invalid_created_at_tz",
		DataType: schemapb.DataType_Timestamptz,
		Nullable: true,
		DefaultValue: &schemapb.ValueField{
			Data: &schemapb.ValueField_StringData{StringData: "1234"},
		},
	}, false))
	invalidTimestampErr := merr.CheckRPCCall(resp.GetAlterStatus(), err)
	require.ErrorIs(t, invalidTimestampErr, merr.ErrParameterInvalid)
	require.ErrorContains(t, invalidTimestampErr, "invalid default value of field, name: invalid_created_at_tz")
	require.ErrorContains(t, invalidTimestampErr, "invalid timestamp string: '1234'. Does not match any known format")
	require.NotContains(t, invalidTimestampErr.Error(), "%!w")

	// case 3.4: multiple function schemas remain unsupported.
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FuncSchema: []*schemapb.FunctionSchema{
						{Name: "fn_multi_1", Type: schemapb.FunctionType_BM25},
						{Name: "fn_multi_2", Type: schemapb.FunctionType_BM25},
					},
					FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
						{FieldSchema: &schemapb.FieldSchema{Name: "sparse1", DataType: schemapb.DataType_SparseFloatVector}},
					},
				},
			},
		},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)

	// case 3.5: nil function schema is rejected.
	resp, err = core.AlterCollectionSchema(ctx, buildAlterSchemaAddFunctionReq(dbName, collectionName, nil))
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)
	require.Contains(t, resp.GetAlterStatus().GetReason(), "function schema is nil")

	// case 3.6: multiple fieldInfos remain unsupported.
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
						{FieldSchema: &schemapb.FieldSchema{Name: "plain_text_multi_1", DataType: schemapb.DataType_Int64}},
						{FieldSchema: &schemapb.FieldSchema{Name: "plain_text_multi_2", DataType: schemapb.DataType_Int64}},
					},
				},
			},
		},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)

	// case 3.7: invalid field schema is rejected by RootCoord schema checks.
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
						{FieldSchema: &schemapb.FieldSchema{
							Name:         "invalid_primary",
							DataType:     schemapb.DataType_Int64,
							IsPrimaryKey: true,
							Nullable:     true,
						}},
					},
				},
			},
		},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)

	// case 4: both fieldInfos and funcSchema are empty.
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{},
			},
		},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)

	// case 4.1: BM25 function must add its output field in the same request.
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FuncSchema: []*schemapb.FunctionSchema{
						{Name: "fn1", Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"field1"}, OutputFieldNames: []string{"sparse1"}},
					},
					FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{},
				},
			},
		},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)
	require.Contains(t, resp.GetAlterStatus().GetReason(), "add_function_field")

	// case 4.2: function-only output field must exist.
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FuncSchema: []*schemapb.FunctionSchema{
						{
							Name:             "minhash_missing_output",
							Type:             schemapb.FunctionType_MinHash,
							InputFieldNames:  []string{"field1"},
							OutputFieldNames: []string{"missing_minhash_output"},
							Params: []*commonpb.KeyValuePair{
								{Key: "num_hashes", Value: "128"},
								{Key: "shingle_size", Value: "3"},
								{Key: "hash_function", Value: "xxhash64"},
								{Key: "seed", Value: "42"},
							},
						},
					},
				},
			},
		},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)
	require.Contains(t, resp.GetAlterStatus().GetReason(), "adding a function over existing fields is not supported")

	// case 4.3: BM25 function with multiple output fields is rejected.
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FuncSchema: []*schemapb.FunctionSchema{
						{
							Name:             "bm25_multi_output",
							Type:             schemapb.FunctionType_BM25,
							InputFieldNames:  []string{"field1"},
							OutputFieldNames: []string{"sparse_multi_output", "sparse_multi_output_extra"},
						},
					},
					FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
						{FieldSchema: &schemapb.FieldSchema{
							Name:     "sparse_multi_output",
							DataType: schemapb.DataType_SparseFloatVector,
						}},
					},
				},
			},
		},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)
	require.Contains(t, resp.GetAlterStatus().GetReason(), "exactly one output field")

	// case 5: BM25 arity invalid
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FuncSchema: []*schemapb.FunctionSchema{
						{
							Name:             "fn_bad_arity",
							Type:             schemapb.FunctionType_BM25,
							InputFieldNames:  []string{"field1", "field2", "field3"},
							OutputFieldNames: []string{"sparse_bad_arity"},
						},
					},
					FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
						{FieldSchema: &schemapb.FieldSchema{Name: "sparse_bad_arity", DataType: schemapb.DataType_SparseFloatVector}},
					},
				},
			},
		},
	})
	arityErr := merr.CheckRPCCall(resp.GetAlterStatus(), err)
	require.ErrorIs(t, arityErr, merr.ErrParameterInvalid)
	require.ErrorContains(t, arityErr, "exactly one input field and exactly one output field")

	// case 6: fieldSchema nil in fieldInfos
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FuncSchema: []*schemapb.FunctionSchema{
						{Name: "fn1", Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"field1"}, OutputFieldNames: []string{"sparse_nil_field"}},
					},
					FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
						{FieldSchema: nil},
					},
				},
			},
		},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)

	// case 7: output field already exists (field1 created by createCollectionForTest)
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FuncSchema: []*schemapb.FunctionSchema{
						{Name: "fn_dup_field", Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"field1"}, OutputFieldNames: []string{"field1"}},
					},
					FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
						{
							FieldSchema: &schemapb.FieldSchema{Name: "field1", DataType: schemapb.DataType_SparseFloatVector},
							ExtraParams: []*commonpb.KeyValuePair{
								{Key: common.IndexTypeKey, Value: "SPARSE_INVERTED_INDEX"},
								{Key: common.MetricTypeKey, Value: "BM25"},
							},
						},
					},
				},
			},
		},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)

	// case 8: output field points to an existing field while FieldInfos adds a different field
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FuncSchema: []*schemapb.FunctionSchema{
						{Name: "fn_output_existing_field", Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"field1"}, OutputFieldNames: []string{"field1"}},
					},
					FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
						{FieldSchema: &schemapb.FieldSchema{Name: "sparse_output_existing_bypass", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true}},
					},
				},
			},
		},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)

	// Add a VARCHAR input field so that the happy-path call below can succeed.
	varcharFieldSchema := &schemapb.FieldSchema{
		Name:     "text_input",
		DataType: schemapb.DataType_VarChar,
		Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "256"},
			{Key: common.EnableAnalyzerKey, Value: "true"},
		},
	}
	varcharBytes, err := proto.Marshal(varcharFieldSchema)
	require.NoError(t, err)
	addFieldResp, err := core.AddCollectionField(ctx, &milvuspb.AddCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         varcharBytes,
	})
	require.NoError(t, merr.CheckRPCCall(addFieldResp, err))

	// case 7.2: AUTOINDEX only tolerates an additional metric_type; any other
	// build param is rejected (rejected at rootcoord prepare, after function
	// validation passes), mirroring the create_index AUTOINDEX restriction.
	autoIndexReq := buildAlterSchemaReq(dbName, collectionName, "text_input", "sparse_auto_index", "fn_auto_index")
	autoIndexReq.GetAction().GetAddRequest().GetFieldInfos()[0].ExtraParams = []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: common.AutoIndexName},
		{Key: "nlist", Value: "128"},
	}
	resp, err = core.AlterCollectionSchema(ctx, autoIndexReq)
	autoIndexErr := merr.CheckRPCCall(resp.GetAlterStatus(), err)
	require.ErrorIs(t, autoIndexErr, merr.ErrParameterInvalid)
	require.ErrorContains(t, autoIndexErr, "only metric type can be passed")

	// case 7.3: an index type without a registered checker is rejected at prepare —
	// it would otherwise be persisted via the ack callback and never build.
	unknownIndexReq := buildAlterSchemaReq(dbName, collectionName, "text_input", "sparse_unknown_index", "fn_unknown_index")
	unknownIndexReq.GetAction().GetAddRequest().GetFieldInfos()[0].ExtraParams = []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: "NOT_A_REAL_INDEX"},
		{Key: common.MetricTypeKey, Value: "BM25"},
	}
	resp, err = core.AlterCollectionSchema(ctx, unknownIndexReq)
	unknownIndexErr := merr.CheckRPCCall(resp.GetAlterStatus(), err)
	require.ErrorIs(t, unknownIndexErr, merr.ErrParameterInvalid)
	require.ErrorContains(t, unknownIndexErr, "invalid index type")

	// happy path: add binary vector output field + MinHash function.
	minHashReq := buildAlterSchemaReq(dbName, collectionName, "text_input", "binary_minhash_output", "minhash_fn")
	minHashFieldSchema := minHashReq.GetAction().GetAddRequest().GetFieldInfos()[0].GetFieldSchema()
	minHashFieldSchema.DataType = schemapb.DataType_BinaryVector
	minHashFieldSchema.TypeParams = []*commonpb.KeyValuePair{
		{Key: common.DimKey, Value: "4096"},
	}
	minHashReq.GetAction().GetAddRequest().GetFieldInfos()[0].ExtraParams = []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: "MINHASH_LSH"},
		{Key: common.MetricTypeKey, Value: "MHJACCARD"},
	}
	minHashFunction := minHashReq.GetAction().GetAddRequest().GetFuncSchema()[0]
	minHashFunction.Type = schemapb.FunctionType_MinHash
	minHashFunction.Params = []*commonpb.KeyValuePair{
		{Key: "num_hashes", Value: "128"},
		{Key: "shingle_size", Value: "3"},
		{Key: "hash_function", Value: "xxhash64"},
		{Key: "seed", Value: "42"},
	}
	resp, err = core.AlterCollectionSchema(ctx, minHashReq)
	require.NoError(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 5)

	// The bound index meta must have been applied through the CreateIndex ack
	// callback within the same DDL, fully materialized at prepare time.
	coll, err = core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	var minHashFieldID int64
	for _, field := range coll.Fields {
		if field.Name == "binary_minhash_output" {
			minHashFieldID = field.FieldID
		}
	}
	require.Positive(t, minHashFieldID)
	boundIndexes := recordedBoundIndexes()
	require.Len(t, boundIndexes, 1)
	boundIndexInfo := boundIndexes[0].GetIndexInfo()
	require.Equal(t, "binary_minhash_output", boundIndexInfo.GetIndexName())
	require.Equal(t, minHashFieldID, boundIndexInfo.GetFieldID())
	require.Positive(t, boundIndexInfo.GetIndexID())
	boundIndexParams := funcutil.KeyValuePair2Map(boundIndexInfo.GetIndexParams())
	require.Equal(t, "MINHASH_LSH", boundIndexParams[common.IndexTypeKey])
	require.Equal(t, "MHJACCARD", boundIndexParams[common.MetricTypeKey])

	minHashBadArityReq := buildAlterSchemaReq(dbName, collectionName, "text_input", "minhash_bad_arity", "minhash_bad_arity_fn")
	minHashBadArityReq.GetAction().GetAddRequest().GetFuncSchema()[0].Type = schemapb.FunctionType_MinHash
	minHashBadArityReq.GetAction().GetAddRequest().GetFuncSchema()[0].InputFieldNames = []string{"text_input", "field1"}
	minHashBadArityReq.GetAction().GetAddRequest().GetFieldInfos()[0].GetFieldSchema().DataType = schemapb.DataType_BinaryVector
	minHashBadArityReq.GetAction().GetAddRequest().GetFieldInfos()[0].GetFieldSchema().TypeParams = []*commonpb.KeyValuePair{
		{Key: common.DimKey, Value: "4096"},
	}
	resp, err = core.AlterCollectionSchema(ctx, minHashBadArityReq)
	alterErr := merr.CheckRPCCall(resp.GetAlterStatus(), err)
	require.ErrorIs(t, alterErr, merr.ErrParameterInvalid)
	require.ErrorContains(t, alterErr, "MinHash function should have exactly one input field and exactly one output field")

	nullableOutputReq := buildAlterSchemaReq(dbName, collectionName, "text_input", "sparse_output_nullable", "bm25_nullable_output")
	nullableOutputReq.GetAction().GetAddRequest().GetFieldInfos()[0].GetFieldSchema().Nullable = true
	resp, err = core.AlterCollectionSchema(ctx, nullableOutputReq)
	alterErr = merr.CheckRPCCall(resp.GetAlterStatus(), err)
	require.ErrorIs(t, alterErr, merr.ErrParameterInvalid)
	require.ErrorContains(t, alterErr, "function output field cannot be nullable")

	existingOutputFieldSchema := &schemapb.FieldSchema{
		Name:     "existing_minhash_output",
		DataType: schemapb.DataType_BinaryVector,
		Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "4096"},
		},
	}
	existingOutputBytes, err := proto.Marshal(existingOutputFieldSchema)
	require.NoError(t, err)
	addFieldResp, err = core.AddCollectionField(ctx, &milvuspb.AddCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         existingOutputBytes,
	})
	require.NoError(t, merr.CheckRPCCall(addFieldResp, err))

	resp, err = core.AlterCollectionSchema(ctx, buildAlterSchemaAddFunctionReq(dbName, collectionName, &schemapb.FunctionSchema{
		Name:             "minhash_missing_output_late",
		Type:             schemapb.FunctionType_MinHash,
		InputFieldNames:  []string{"text_input"},
		OutputFieldNames: []string{"missing_minhash_output_late"},
		Params: []*commonpb.KeyValuePair{
			{Key: "num_hashes", Value: "128"},
			{Key: "shingle_size", Value: "3"},
			{Key: "hash_function", Value: "xxhash64"},
			{Key: "seed", Value: "42"},
		},
	}))
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)
	require.Contains(t, resp.GetAlterStatus().GetReason(), "adding a function over existing fields is not supported")

	// function-only add (marking an existing field as output) is no longer supported.
	functionOnlyReq := buildAlterSchemaAddFunctionReq(dbName, collectionName, &schemapb.FunctionSchema{
		Name:             "minhash_existing_fn",
		Type:             schemapb.FunctionType_MinHash,
		InputFieldNames:  []string{"text_input"},
		OutputFieldNames: []string{"existing_minhash_output"},
		Params: []*commonpb.KeyValuePair{
			{Key: "num_hashes", Value: "128"},
			{Key: "shingle_size", Value: "3"},
			{Key: "hash_function", Value: "xxhash64"},
			{Key: "seed", Value: "42"},
		},
	})
	resp, err = core.AlterCollectionSchema(ctx, functionOnlyReq)
	functionOnlyErr := merr.CheckRPCCall(resp.GetAlterStatus(), err)
	require.ErrorIs(t, functionOnlyErr, merr.ErrParameterInvalid)
	require.ErrorContains(t, functionOnlyErr, "adding a function over existing fields is not supported")

	// happy path: add sparse vector output field + BM25 function.
	firstAlterReq := buildAlterSchemaReq(dbName, collectionName, "text_input", "sparse_output", "bm25_fn")
	resp, err = core.AlterCollectionSchema(ctx, firstAlterReq)
	require.NoError(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 7)

	// second happy path with DoPhysicalBackfill=true: the flag is ignored by alter schema.
	secondAlterReq := buildAlterSchemaReq(dbName, collectionName, "text_input", "sparse_output2", "bm25_fn2")
	secondAlterReq.GetAction().GetAddRequest().DoPhysicalBackfill = true
	resp, err = core.AlterCollectionSchema(ctx, secondAlterReq)
	require.NoError(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 8)
	updated, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	schema := updated.ToCollectionSchemaPB()
	require.False(t, schema.GetDoPhysicalBackfill())
	require.EqualValues(t, 8, schema.GetVersion())

	// case 9: function already exists (same name "bm25_fn")
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FuncSchema: []*schemapb.FunctionSchema{
						{Name: "bm25_fn", Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"text_input"}, OutputFieldNames: []string{"sparse_output2"}},
					},
					FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
						{FieldSchema: &schemapb.FieldSchema{Name: "sparse_output2", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true}},
					},
				},
			},
		},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)

	// case 10: input field not found
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FuncSchema: []*schemapb.FunctionSchema{
						{Name: "fn_missing_input", Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"nonexistent_input"}, OutputFieldNames: []string{"sparse_output3"}},
					},
					FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
						{FieldSchema: &schemapb.FieldSchema{Name: "sparse_output3", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true}},
					},
				},
			},
		},
	})
	require.Error(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))

	// case 11: output field not found (function references "ghost_output" but FieldInfos has "sparse_output4")
	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
				AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
					FuncSchema: []*schemapb.FunctionSchema{
						{Name: "fn_missing_output", Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"text_input"}, OutputFieldNames: []string{"ghost_output"}},
					},
					FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
						{FieldSchema: &schemapb.FieldSchema{Name: "sparse_output4", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true}},
					},
				},
			},
		},
	})
	require.Error(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))

	// case 12: no index params at all — the bound index resolves via AutoIndex:
	// the sparse config supplies the index type, the BM25 function forces the
	// metric (config default IP is not a user choice), and the persisted user
	// params take the canonical AUTOINDEX shape so a later
	// create_index(AUTOINDEX) dedupes as idempotent.
	autoBoundReq := buildAlterSchemaReq(dbName, collectionName, "text_input", "sparse_auto_bound", "fn_auto_bound")
	autoBoundReq.GetAction().GetAddRequest().GetFieldInfos()[0].ExtraParams = nil
	resp, err = core.AlterCollectionSchema(ctx, autoBoundReq)
	require.NoError(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 9)
	boundIndexes = recordedBoundIndexes()
	autoBoundIndexInfo := boundIndexes[len(boundIndexes)-1].GetIndexInfo()
	require.Equal(t, "sparse_auto_bound", autoBoundIndexInfo.GetIndexName())
	autoBoundParams := funcutil.KeyValuePair2Map(autoBoundIndexInfo.GetIndexParams())
	require.Equal(t, "SPARSE_INVERTED_INDEX", autoBoundParams[common.IndexTypeKey])
	require.Equal(t, "BM25", autoBoundParams[common.MetricTypeKey])
	require.Equal(t, "1.2", autoBoundParams["bm25_k1"])
	require.Equal(t, []*commonpb.KeyValuePair{
		{Key: common.IndexTypeKey, Value: common.AutoIndexName},
		{Key: common.MetricTypeKey, Value: "BM25"},
	}, autoBoundIndexInfo.GetUserIndexParams())
	require.False(t, autoBoundIndexInfo.GetIsAutoIndex())
}

func TestMinHashMultiAnalyzerAdmission(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	task := &createCollectionTask{Core: &Core{}}
	const valid = `{"by_field":"lang","analyzers":{"default":{"type":"standard"}}}`
	coll := &model.Collection{
		Fields: []*model.Field{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "128"}}},
			{FieldID: 101, Name: "lang", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "16"}}},
		},
		Properties: updateMaxFieldIDProperty(nil, 101),
	}
	add := func(coll *model.Collection, kind schemapb.FunctionType, name, input string) (*schemapb.CollectionSchema, error) {
		output := &schemapb.FieldSchema{Name: name + "_out", DataType: schemapb.DataType_SparseFloatVector}
		if kind == schemapb.FunctionType_MinHash {
			output.DataType = schemapb.DataType_BinaryVector
			output.TypeParams = []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4096"}}
		}
		schema, _, err := buildAlterSchemaAddSchema(coll, &schemautil.AlterSchemaAddPlan{
			Kind: schemautil.AlterSchemaAddFunctionField, Field: output,
			Function: &schemapb.FunctionSchema{Name: name, Type: kind, InputFieldNames: []string{input}, OutputFieldNames: []string{output.Name}},
		})
		return schema, err
	}
	conflict := func(err error) {
		t.Helper()
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "MinHash input field text cannot use multi_analyzer_params")
	}
	signature, err := add(coll, schemapb.FunctionType_MinHash, "signature", "text")
	require.NoError(t, err)
	require.NoError(t, task.admitCollectionAnalyzers(ctx, signature))
	legacy := &model.Collection{Fields: signature.Fields, Functions: model.UnmarshalFunctionModels(signature.Functions), Properties: signature.Properties}
	multi := &commonpb.KeyValuePair{Key: common.MultiAnalyzerParamKey, Value: valid}
	_, err = buildAlterCollectionFieldSchema(legacy, &milvuspb.AlterCollectionFieldRequest{
		FieldName: "text", Properties: []*commonpb.KeyValuePair{multi},
	})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "MinHash")

	// Key presence conflicts even for character shingles without enable_analyzer.
	for _, raw := range []string{"", "{", valid} {
		schema := legacy.ToCollectionSchemaPB()
		schema.Fields[0].TypeParams = append(schema.Fields[0].TypeParams, &commonpb.KeyValuePair{Key: common.MultiAnalyzerParamKey, Value: raw})
		schema.Functions[0].Params = []*commonpb.KeyValuePair{{Key: "token_level", Value: "char"}}
		conflict(task.admitCollectionAnalyzers(ctx, schema))
	}

	// A preset allows BM25 and a MinHash on another field.
	coll.Fields[0].TypeParams = append(coll.Fields[0].TypeParams, multi, &commonpb.KeyValuePair{Key: common.EnableAnalyzerKey, Value: "true"})
	require.NoError(t, task.admitCollectionAnalyzers(ctx, coll.ToCollectionSchemaPB()))
	_, err = add(coll, schemapb.FunctionType_MinHash, "signature", "text")
	conflict(err)
	bm25, err := add(coll, schemapb.FunctionType_BM25, "bm25", "text")
	require.NoError(t, err)
	active := &model.Collection{Fields: bm25.Fields, Functions: model.UnmarshalFunctionModels(bm25.Functions), Properties: bm25.Properties}
	_, err = add(active, schemapb.FunctionType_MinHash, "signature", "text")
	conflict(err)
	both, err := add(active, schemapb.FunctionType_MinHash, "signature", "lang")
	require.NoError(t, err)
	infos, err := collectAnalyzerInfos(both, false)
	require.NoError(t, err)
	require.Len(t, infos, 1)
	require.Equal(t, "default", infos[0].GetName())
	both.Functions[1].InputFieldNames[0] = "text"
	require.NoError(t, task.assignFieldAndFunctionID(both))
	conflict(task.admitCollectionAnalyzers(ctx, both))

	// A direct RootCoord request can bind the last of two same-name fields.
	duplicate := legacy.ToCollectionSchemaPB()
	bound := model.CloneField(coll.Fields[0])
	duplicate.Fields = append(duplicate.Fields, bound)
	require.NoError(t, task.assignFieldAndFunctionID(duplicate))
	require.Equal(t, []int64{bound.FieldID}, duplicate.Functions[0].InputFieldIds)
	conflict(task.admitCollectionAnalyzers(ctx, duplicate))

	// Existing bindings survive unrelated DDL and local restore, but cannot gain new consumers.
	legacy.Fields[0] = model.CloneField(coll.Fields[0])
	_, err = add(legacy, schemapb.FunctionType_MinHash, "second", "text")
	conflict(err)
	_, err = add(legacy, schemapb.FunctionType_BM25, "bm25", "text")
	conflict(err)
	_, err = buildAlterCollectionFieldSchema(legacy, &milvuspb.AlterCollectionFieldRequest{
		FieldName: "text", Properties: []*commonpb.KeyValuePair{{Key: common.FieldDescriptionKey, Value: "updated"}},
	})
	require.NoError(t, err)
	task.fromSnapshot, task.preserveFieldID = true, true
	conflict(task.admitCollectionAnalyzers(ctx, legacy.ToCollectionSchemaPB()))
	task.restoreAnalyzerDefinitions = true
	require.NoError(t, task.admitCollectionAnalyzers(ctx, legacy.ToCollectionSchemaPB()))
}

func TestDDLCallbacksAlterCollectionSchemaAnalyzerFileResourceRefs(t *testing.T) {
	core := initStreamingSystemAndCore(t)

	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)
	fieldName := "schema_text_with_dict"

	createCollectionForTest(t, ctx, core, dbName, collectionName)

	meta := core.meta.(*MetaTable)
	resourceID := int64(10002)
	meta.fileResourceName2Meta = map[string]*internalpb.FileResourceInfo{
		"schema_dict": {Id: resourceID, Name: "schema_dict", Path: "schema_dict.txt"},
	}
	meta.fileResourceID2Meta = map[int64]*internalpb.FileResourceInfo{
		resourceID: {Id: resourceID, Name: "schema_dict", Path: "schema_dict.txt"},
	}
	meta.fileResourceRefCnt = map[int64]int{}

	setValidateAnalyzer := mockAnalyzerValidation(t)
	setValidateAnalyzer(func(_ context.Context, infos []*querypb.AnalyzerInfo) ([]int64, error) {
		require.True(t, len(infos) == 1 &&
			infos[0].GetField() == fieldName &&
			infos[0].GetParams() == `{"tokenizer":"standard"}`)
		return []int64{resourceID}, nil
	})

	resp, err := core.AlterCollectionSchema(ctx, buildAlterSchemaAddFieldSchemaReq(dbName, collectionName, &schemapb.FieldSchema{
		Name:     fieldName,
		DataType: schemapb.DataType_VarChar,
		Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "128"},
			{Key: common.EnableAnalyzerKey, Value: "true"},
			{Key: common.AnalyzerParamKey, Value: `{"tokenizer":"standard"}`},
		},
	}, false))
	require.NoError(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))
	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{resourceID}, coll.FileResourceIds)
	require.Equal(t, 1, meta.fileResourceRefCnt[resourceID])

	resp, err = core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
				DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
					Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldName{FieldName: fieldName},
				},
			},
		},
	})
	require.NoError(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))
	coll, err = core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.Empty(t, coll.FileResourceIds)
	require.Equal(t, 0, meta.fileResourceRefCnt[resourceID])
	assertFieldNotExists(t, ctx, core, dbName, collectionName, fieldName)
}

func TestDDLCallbacksAlterCollectionSchemaActivatesDormantMultiAnalyzer(t *testing.T) {
	enableFunctionBackfillForTest(t)
	core := initStreamingSystemAndCore(t)
	ctx := context.Background()
	meta := core.meta.(*MetaTable)
	const resourceID int64 = 10003
	resource := &internalpb.FileResourceInfo{Id: resourceID, Name: "bm25_dict", Path: "bm25_dict.txt"}
	meta.fileResourceName2Meta = map[string]*internalpb.FileResourceInfo{resource.GetName(): resource}
	meta.fileResourceID2Meta = map[int64]*internalpb.FileResourceInfo{resourceID: resource}
	meta.fileResourceRefCnt = map[int64]int{}

	const (
		input        = "body"
		output       = "body_sparse"
		function     = "body_bm25"
		goodAnalyzer = `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"remote","resource_name":"bm25_dict","file_name":"stop.txt"}}]}`
		corrected    = `{"by_field":"lang","analyzers":{"default":` + goodAnalyzer + `}}`
	)

	for _, tc := range []struct {
		name   string
		params string
		want   string
	}{
		{name: "malformed", params: "{", want: "invalid multi analyzer parameters"},
		{
			name: "missing by_field", params: `{"analyzers":{"default":{"type":"standard"}}}`,
			want: "must set by_field",
		},
		{
			name: "non VarChar by_field", params: `{"by_field":"field1","analyzers":{"default":{"type":"standard"}}}`,
			want: "only support by string field",
		},
		{
			name: "missing default", params: `{"by_field":"lang","analyzers":{"other":{"type":"standard"}}}`,
			want: "must set default analyzer",
		},
		{
			name: "invalid alias", params: `{"by_field":"lang","alias":{"en":5},"analyzers":{"default":{"type":"standard"}}}`,
			want: "alias must be string map",
		},
		{
			name: "native rejection", params: `{"by_field":"lang","analyzers":{"default":{"tokenizer":"unknown"}}}`,
			want: "native analyzer rejected unknown tokenizer",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setValidateAnalyzer := mockAnalyzerValidation(t)
			setValidateAnalyzer(func(_ context.Context, infos []*querypb.AnalyzerInfo) ([]int64, error) {
				require.Len(t, infos, 1)
				require.Equal(t, input, infos[0].GetField())
				require.Equal(t, "default", infos[0].GetName())
				if infos[0].GetParams() == `{"tokenizer":"unknown"}` {
					return nil, merr.WrapErrParameterInvalidMsg("native analyzer rejected unknown tokenizer")
				}
				require.JSONEq(t, goodAnalyzer, infos[0].GetParams())
				return []int64{resourceID}, nil
			})

			dbName := "testDB" + funcutil.RandomString(10)
			collectionName := "testCollection" + funcutil.RandomString(10)
			createCollectionWithVectorForTest(t, ctx, core, dbName, collectionName)
			for _, field := range []*schemapb.FieldSchema{
				{
					Name: "lang", DataType: schemapb.DataType_VarChar, Nullable: true,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "16"}},
				},
				{
					Name: input, DataType: schemapb.DataType_VarChar, Nullable: true,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.MaxLengthKey, Value: "256"},
						{Key: common.EnableAnalyzerKey, Value: "true"},
						{Key: common.MultiAnalyzerParamKey, Value: tc.params},
					},
				},
			} {
				encoded, err := proto.Marshal(field)
				require.NoError(t, err)
				resp, err := core.AddCollectionField(ctx, &milvuspb.AddCollectionFieldRequest{
					DbName: dbName, CollectionName: collectionName, Schema: encoded,
				})
				require.NoError(t, merr.CheckRPCCall(resp, err))
			}
			getCollection := func() *model.Collection {
				coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
				require.NoError(t, err)
				return coll
			}
			before := getCollection()
			refCount := meta.fileResourceRefCnt[resourceID]
			req := buildAlterSchemaReq(dbName, collectionName, input, output, function)
			// The mock has no Broadcast expectation. Any WAL broadcast fails the test.
			err := core.broadcastAlterCollectionSchemaAdd(ctx, mock_broadcaster.NewMockBroadcastAPI(t), before, req)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, tc.want)
			after := getCollection()
			require.Equal(t, before.SchemaVersion, after.SchemaVersion)
			require.Empty(t, after.FileResourceIds)
			require.Empty(t, after.Functions)
			require.Equal(t, refCount, meta.fileResourceRefCnt[resourceID])
			assertFieldNotExists(t, ctx, core, dbName, collectionName, output)
			stored, present := common.GetStringValue(getAlterCollectionField(after.ToCollectionSchemaPB(), input).GetTypeParams(), common.MultiAnalyzerParamKey)
			require.True(t, present)
			require.Equal(t, tc.params, stored)

			alter := &milvuspb.AlterCollectionFieldRequest{
				DbName: dbName, CollectionName: collectionName, FieldName: input,
				Properties: []*commonpb.KeyValuePair{{Key: common.MultiAnalyzerParamKey, Value: corrected}},
			}
			status, err := core.AlterCollectionField(ctx, alter)
			require.NoError(t, merr.CheckRPCCall(status, err))
			require.Empty(t, getCollection().FileResourceIds)
			require.Equal(t, refCount, meta.fileResourceRefCnt[resourceID])

			resp, err := core.AlterCollectionSchema(ctx, req)
			require.NoError(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))
			after = getCollection()
			require.Equal(t, before.SchemaVersion+2, after.SchemaVersion)
			require.Len(t, after.Functions, 1)
			require.Equal(t, function, after.Functions[0].Name)
			outputField := getAlterCollectionField(after.ToCollectionSchemaPB(), output)
			require.True(t, outputField.GetIsFunctionOutput())
			require.Equal(t, []int64{resourceID}, after.FileResourceIds)
			require.Equal(t, refCount+1, meta.fileResourceRefCnt[resourceID])

			// Repeat the add and try same-value and deletion mutations after activation.
			resp, err = core.AlterCollectionSchema(ctx, req)
			require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)
			alter.Properties[0].Value, _ = common.GetStringValue(getAlterCollectionField(after.ToCollectionSchemaPB(), input).GetTypeParams(), common.MultiAnalyzerParamKey)
			status, err = core.AlterCollectionField(ctx, alter)
			require.ErrorIs(t, merr.CheckRPCCall(status, err), merr.ErrParameterInvalid)
			alter.Properties = nil
			alter.DeleteKeys = []string{common.MultiAnalyzerParamKey}
			status, err = core.AlterCollectionField(ctx, alter)
			require.ErrorIs(t, merr.CheckRPCCall(status, err), merr.ErrParameterInvalid)
			require.Equal(t, after.SchemaVersion, getCollection().SchemaVersion)
			require.Equal(t, refCount+1, meta.fileResourceRefCnt[resourceID])
		})
	}
}

func TestDDLCallbacksAlterCollectionSchemaRejectsFunctionOnlyAdd(t *testing.T) {
	core := initStreamingSystemAndCore(t)

	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)

	createCollectionWithVectorForTest(t, ctx, core, dbName, collectionName)

	inputFieldBytes, err := proto.Marshal(&schemapb.FieldSchema{
		Name:     "text_input",
		DataType: schemapb.DataType_VarChar,
		Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "256"},
		},
	})
	require.NoError(t, err)
	addFieldResp, err := core.AddCollectionField(ctx, &milvuspb.AddCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         inputFieldBytes,
	})
	require.NoError(t, merr.CheckRPCCall(addFieldResp, err))

	invalidOutputBytes, err := proto.Marshal(&schemapb.FieldSchema{
		Name:     "invalid_minhash_output",
		DataType: schemapb.DataType_FloatVector,
		Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "128"},
		},
	})
	require.NoError(t, err)
	addFieldResp, err = core.AddCollectionField(ctx, &milvuspb.AddCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         invalidOutputBytes,
	})
	require.NoError(t, merr.CheckRPCCall(addFieldResp, err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 2)

	resp, err := core.AlterCollectionSchema(ctx, buildAlterSchemaAddFunctionReq(dbName, collectionName, &schemapb.FunctionSchema{
		Name:             "minhash_invalid_output",
		Type:             schemapb.FunctionType_MinHash,
		InputFieldNames:  []string{"text_input"},
		OutputFieldNames: []string{"invalid_minhash_output"},
		Params: []*commonpb.KeyValuePair{
			{Key: "num_hashes", Value: "128"},
			{Key: "shingle_size", Value: "3"},
			{Key: "hash_function", Value: "xxhash64"},
			{Key: "seed", Value: "42"},
		},
	}))
	alterErr := merr.CheckRPCCall(resp.GetAlterStatus(), err)
	require.ErrorIs(t, alterErr, merr.ErrParameterInvalid)
	require.ErrorContains(t, alterErr, "adding a function over existing fields is not supported")
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 2)
}

func TestDDLCallbacksAlterCollectionSchemaAddRejectsStructFieldNameConflicts(t *testing.T) {
	core := initStreamingSystemAndCore(t)

	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)
	createCollectionWithVectorForTest(t, ctx, core, dbName, collectionName)

	resp, err := core.AddCollectionStructField(ctx, &milvuspb.AddCollectionStructFieldRequest{
		DbName:                 dbName,
		CollectionName:         collectionName,
		StructArrayFieldSchema: newRootAddStructFieldSchema("profile"),
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 1)

	// A top-level name can clash with the struct; a name s[b] is a sub-field
	// add and clashes with an existing sub-field of s.
	subField := &schemapb.FieldSchema{
		Name: "profile[ints]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
		ElementNullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
	}
	for _, req := range []*milvuspb.AlterCollectionSchemaRequest{
		buildAlterSchemaAddFieldReq(dbName, collectionName, "profile", false),
		buildAlterSchemaAddFieldSchemaReq(dbName, collectionName, subField, false),
	} {
		t.Run(req.GetAction().GetAddRequest().GetFieldInfos()[0].GetFieldSchema().GetName(), func(t *testing.T) {
			resp, err := core.AlterCollectionSchema(ctx, req)
			require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)
			require.Contains(t, resp.GetAlterStatus().GetReason(), "field already exists")
			assertSchemaVersion(t, ctx, core, dbName, collectionName, 1)
		})
	}
}

func TestDDLCallbacksAlterCollectionDropField(t *testing.T) {
	core := initStreamingSystemAndCore(t)

	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)

	// database not found
	resp, err := core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
				DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
					Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldName{FieldName: "field1"},
				},
			},
		},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrDatabaseNotFound)

	// create collection with field1
	createCollectionForTest(t, ctx, core, dbName, collectionName)

	// add field2 and field3
	addResp, err := core.AddCollectionField(ctx, &milvuspb.AddCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         getFieldSchema("field2"),
	})
	require.NoError(t, merr.CheckRPCCall(addResp, err))
	assertFieldExists(t, ctx, core, dbName, collectionName, "field2", 101)

	addResp, err = core.AddCollectionField(ctx, &milvuspb.AddCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         getFieldSchema("field3"),
	})
	require.NoError(t, merr.CheckRPCCall(addResp, err))
	assertFieldExists(t, ctx, core, dbName, collectionName, "field3", 102)
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 2)

	// helper to build drop-field request
	dropFieldReq := func(fieldName string) *milvuspb.AlterCollectionSchemaRequest {
		return &milvuspb.AlterCollectionSchemaRequest{
			DbName:         dbName,
			CollectionName: collectionName,
			Action: &milvuspb.AlterCollectionSchemaRequest_Action{
				Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
					DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
						Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldName{FieldName: fieldName},
					},
				},
			},
		}
	}

	// field not found
	resp, err = core.AlterCollectionSchema(ctx, dropFieldReq("nonexistent"))
	require.ErrorIs(t, merr.CheckRPCCall(resp.GetAlterStatus(), err), merr.ErrParameterInvalid)

	// drop field2 successfully
	resp, err = core.AlterCollectionSchema(ctx, dropFieldReq("field2"))
	require.NoError(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))
	assertFieldNotExists(t, ctx, core, dbName, collectionName, "field2")
	assertFieldExists(t, ctx, core, dbName, collectionName, "field1", 100)
	assertFieldExists(t, ctx, core, dbName, collectionName, "field3", 102)
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 3)
	assertMaxFieldIDProperty(t, ctx, core, dbName, collectionName, 102)

	// add field4 after drop: fieldID should not reuse 101 (the dropped field2's ID)
	addResp, err = core.AddCollectionField(ctx, &milvuspb.AddCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         getFieldSchema("field4"),
	})
	require.NoError(t, merr.CheckRPCCall(addResp, err))
	assertFieldExists(t, ctx, core, dbName, collectionName, "field4", 103)
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 4)
	assertMaxFieldIDProperty(t, ctx, core, dbName, collectionName, 103)

	// drop field3 successfully
	resp, err = core.AlterCollectionSchema(ctx, dropFieldReq("field3"))
	require.NoError(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))
	assertFieldNotExists(t, ctx, core, dbName, collectionName, "field3")
	assertFieldExists(t, ctx, core, dbName, collectionName, "field1", 100)
	assertFieldExists(t, ctx, core, dbName, collectionName, "field4", 103)
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 5)
	assertMaxFieldIDProperty(t, ctx, core, dbName, collectionName, 103)
}

func TestDDLCallbacksAlterCollectionDropFieldWaitsForSchemaDropReady(t *testing.T) {
	core := initStreamingSystemAndCore(t)

	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)

	createCollectionForTest(t, ctx, core, dbName, collectionName)
	addResp, err := core.AddCollectionField(ctx, &milvuspb.AddCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         getFieldSchema("field2"),
	})
	require.NoError(t, merr.CheckRPCCall(addResp, err))
	assertFieldExists(t, ctx, core, dbName, collectionName, "field2", 101)
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 1)

	barrierErr := errors.New("proxy version barrier")
	b := mock_balancer.NewMockBalancer(t)
	b.EXPECT().WaitUntilSchemaDropReady(mock.Anything).Return(barrierErr).Once()
	b.EXPECT().Close().Return().Maybe()
	balance.ResetBalancer()
	balance.Register(b)

	resp, err := core.AlterCollectionSchema(ctx, &milvuspb.AlterCollectionSchemaRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
				DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
					Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldName{FieldName: "field2"},
				},
			},
		},
	})
	require.Error(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))
	require.Contains(t, resp.GetAlterStatus().GetDetail(), "failed to wait until schema drop ready")
	assertFieldExists(t, ctx, core, dbName, collectionName, "field2", 101)
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 1)
}

func TestDDLCallbacksAlterCollectionSchemaAddSkipsSchemaDropReady(t *testing.T) {
	enableFunctionBackfillForTest(t)
	core := initStreamingSystemAndCore(t)

	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)

	createCollectionWithVectorForTest(t, ctx, core, dbName, collectionName)
	varcharFieldSchema := &schemapb.FieldSchema{
		Name:     "text_input",
		DataType: schemapb.DataType_VarChar,
		Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "256"},
			{Key: common.EnableAnalyzerKey, Value: "true"},
		},
	}
	varcharBytes, err := proto.Marshal(varcharFieldSchema)
	require.NoError(t, err)
	addFieldResp, err := core.AddCollectionField(ctx, &milvuspb.AddCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         varcharBytes,
	})
	require.NoError(t, merr.CheckRPCCall(addFieldResp, err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 1)

	b := mock_balancer.NewMockBalancer(t)
	b.EXPECT().Close().Return().Maybe()
	balance.ResetBalancer()
	balance.Register(b)

	resp, err := core.AlterCollectionSchema(ctx, buildAlterSchemaReq(dbName, collectionName, "text_input", "sparse_output", "bm25_fn"))
	require.NoError(t, merr.CheckRPCCall(resp.GetAlterStatus(), err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 2)
}

func assertFieldNotExists(t *testing.T, ctx context.Context, core *Core, dbName string, collectionName string, fieldName string) {
	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	for _, field := range coll.Fields {
		if field.Name == fieldName {
			require.Fail(t, "field should not exist", "field %s still exists", fieldName)
		}
	}
}

func assertMaxFieldIDProperty(t *testing.T, ctx context.Context, core *Core, dbName string, collectionName string, expectedMaxFieldID int64) {
	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	for _, kv := range coll.Properties {
		if kv.Key == common.MaxFieldIDKey {
			require.Equal(t, expectedMaxFieldID, mustParseInt64(kv.Value))
			return
		}
	}
	require.Fail(t, "max_field_id property not found")
}

func mustParseInt64(s string) int64 {
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		panic(err)
	}
	return v
}

func TestBuildSchemaForDropFunctionField(t *testing.T) {
	t.Run("function not found", func(t *testing.T) {
		coll := &model.Collection{
			Functions: []*model.Function{
				{Name: "func1", OutputFieldIDs: []int64{103}},
			},
		}
		_, _, _, err := buildSchemaForDropFunctionField(coll, "nonexistent")
		require.Error(t, err)
		require.Contains(t, err.Error(), "function not found")
	})

	t.Run("dropping the last vector field follows the creation switch", func(t *testing.T) {
		coll := &model.Collection{
			Fields: []*model.Field{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "only_vec", DataType: schemapb.DataType_FloatVector, IsFunctionOutput: true},
			},
			Functions: []*model.Function{
				{Name: "embed_func", Type: schemapb.FunctionType_TextEmbedding, InputFieldIDs: []int64{101}, OutputFieldIDs: []int64{102}, OutputFieldNames: []string{"only_vec"}},
			},
			SchemaVersion: 1,
		}
		_, _, _, err := buildSchemaForDropFunctionField(coll, "embed_func")
		require.NoError(t, err)

		key := paramtable.Get().CommonCfg.EnableCollectionWithoutVector.Key
		paramtable.Get().Save(key, "false")
		defer paramtable.Get().Reset(key)
		_, _, _, err = buildSchemaForDropFunctionField(coll, "embed_func")
		require.ErrorContains(t, err, "leave no vector field")
	})

	t.Run("text embedding function can be dropped", func(t *testing.T) {
		coll := &model.Collection{
			Name: "test_coll",
			Fields: []*model.Field{
				{FieldID: 100, Name: "pk"},
				{FieldID: 101, Name: "text"},
				{FieldID: 102, Name: "keep_vec"},
				{FieldID: 103, Name: "dense_vec", IsFunctionOutput: true},
			},
			Functions: []*model.Function{
				{Name: "embed_func", Type: schemapb.FunctionType_TextEmbedding, InputFieldIDs: []int64{101}, OutputFieldIDs: []int64{103}, OutputFieldNames: []string{"dense_vec"}},
			},
			SchemaVersion: 2,
		}
		schema, _, droppedFieldIDs, err := buildSchemaForDropFunctionField(coll, "embed_func")
		require.NoError(t, err)
		require.Equal(t, []int64{103}, droppedFieldIDs)
		require.Equal(t, 0, len(schema.Functions))
		for _, f := range schema.Fields {
			require.NotEqual(t, "dense_vec", f.Name)
		}
	})

	t.Run("drop function removes function and output fields", func(t *testing.T) {
		coll := &model.Collection{
			Name: "test_coll",
			Fields: []*model.Field{
				{FieldID: 100, Name: "pk"},
				{FieldID: 101, Name: "text"},
				{FieldID: 102, Name: "vec"},
				{FieldID: 103, Name: "embedding_vec"},
			},
			Functions: []*model.Function{
				{
					Name:             "embedding_func",
					Type:             schemapb.FunctionType_BM25,
					InputFieldIDs:    []int64{101},
					InputFieldNames:  []string{"text"},
					OutputFieldIDs:   []int64{103},
					OutputFieldNames: []string{"embedding_vec"},
				},
			},
			SchemaVersion: 5,
		}

		schema, properties, droppedFieldIDs, err := buildSchemaForDropFunctionField(coll, "embedding_func")
		require.NoError(t, err)
		require.Equal(t, []int64{103}, droppedFieldIDs)

		// output field removed
		require.Equal(t, 3, len(schema.Fields))
		for _, f := range schema.Fields {
			require.NotEqual(t, "embedding_vec", f.Name)
		}

		// function removed
		require.Equal(t, 0, len(schema.Functions))

		// max_field_id updated
		require.NotNil(t, properties)

		// schema version incremented
		require.Equal(t, int32(6), schema.Version)
	})

	t.Run("preserves input fields and other functions", func(t *testing.T) {
		coll := &model.Collection{
			Name: "test_coll",
			Fields: []*model.Field{
				{FieldID: 100, Name: "pk"},
				{FieldID: 101, Name: "text"},
				{FieldID: 102, Name: "sparse_vec"},
				{FieldID: 103, Name: "dense_vec"},
			},
			Functions: []*model.Function{
				{
					Name:             "bm25_func",
					Type:             schemapb.FunctionType_BM25,
					InputFieldIDs:    []int64{101},
					OutputFieldIDs:   []int64{102},
					OutputFieldNames: []string{"sparse_vec"},
				},
				{
					Name:             "embed_func",
					Type:             schemapb.FunctionType_TextEmbedding,
					InputFieldIDs:    []int64{101},
					OutputFieldIDs:   []int64{103},
					OutputFieldNames: []string{"dense_vec"},
				},
			},
			SchemaVersion: 3,
		}

		schema, _, droppedFieldIDs, err := buildSchemaForDropFunctionField(coll, "bm25_func")
		require.NoError(t, err)
		require.Equal(t, []int64{102}, droppedFieldIDs)

		// only sparse_vec removed, text and dense_vec preserved
		fieldNames := make([]string, 0, len(schema.Fields))
		for _, f := range schema.Fields {
			fieldNames = append(fieldNames, f.Name)
		}
		require.Contains(t, fieldNames, "pk")
		require.Contains(t, fieldNames, "text")
		require.Contains(t, fieldNames, "dense_vec")
		require.NotContains(t, fieldNames, "sparse_vec")

		// only bm25_func removed, embed_func preserved
		require.Equal(t, 1, len(schema.Functions))
		require.Equal(t, "embed_func", schema.Functions[0].Name)
	})

	t.Run("corrupt persisted output ids rejected (primary key protection)", func(t *testing.T) {
		// Stored with output name "sparse_vec" (id 102) but a stale/injected pk id
		// (100) in OutputFieldIDs; drop must re-resolve from the name and reject the
		// mismatch instead of deleting the primary key past the name-based guard.
		coll := &model.Collection{
			Name: "test_coll",
			Fields: []*model.Field{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "sparse_vec", DataType: schemapb.DataType_SparseFloatVector},
				{FieldID: 103, Name: "keep_vec", DataType: schemapb.DataType_FloatVector},
			},
			Functions: []*model.Function{
				{
					Name: "bm25_func", Type: schemapb.FunctionType_BM25,
					InputFieldIDs:    []int64{101},
					OutputFieldIDs:   []int64{100, 102}, // 100 = pk injected
					OutputFieldNames: []string{"sparse_vec"},
				},
			},
			SchemaVersion: 3,
		}
		_, _, _, err := buildSchemaForDropFunctionField(coll, "bm25_func")
		require.ErrorContains(t, err, "do not align with output field names")
	})
}

func TestBuildSchemaForDropField(t *testing.T) {
	baseColl := func() *model.Collection {
		return &model.Collection{
			Name: "test_coll",
			Fields: []*model.Field{
				{FieldID: 100, Name: "pk"},
				{FieldID: 101, Name: "vec"},
				{FieldID: 102, Name: "extra"},
			},
			SchemaVersion: 3,
		}
	}

	t.Run("drop by field name", func(t *testing.T) {
		schema, properties, droppedFieldIDs, err := buildSchemaForDropField(baseColl(), "extra", 0)
		require.NoError(t, err)
		require.Equal(t, 2, len(schema.Fields))
		require.NotNil(t, properties)
		require.Equal(t, []int64{102}, droppedFieldIDs)
		require.Equal(t, int32(4), schema.Version)
	})

	t.Run("field referenced by function rejected", func(t *testing.T) {
		coll := baseColl()
		coll.Functions = []*model.Function{
			{Name: "bm25", InputFieldNames: []string{"extra"}, OutputFieldNames: []string{"vec"}},
		}
		_, _, _, err := buildSchemaForDropField(coll, "extra", 0)
		require.ErrorContains(t, err, "referenced by function bm25 as input, drop function first")

		_, _, _, err = buildSchemaForDropField(coll, "vec", 0)
		require.ErrorContains(t, err, "referenced by function bm25 as output, drop function first")
	})

	t.Run("drop by field id", func(t *testing.T) {
		schema, _, droppedFieldIDs, err := buildSchemaForDropField(baseColl(), "", 101)
		require.NoError(t, err)
		require.Equal(t, []int64{101}, droppedFieldIDs)
		require.Equal(t, 2, len(schema.Fields))
		// remaining fields should be pk and extra
		fieldNames := make([]string, 0, len(schema.Fields))
		for _, f := range schema.Fields {
			fieldNames = append(fieldNames, f.Name)
		}
		require.Contains(t, fieldNames, "pk")
		require.Contains(t, fieldNames, "extra")
	})

	t.Run("field not found by name", func(t *testing.T) {
		_, _, _, err := buildSchemaForDropField(baseColl(), "nonexistent", 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "field not found: nonexistent")
	})

	t.Run("field not found by id", func(t *testing.T) {
		_, _, _, err := buildSchemaForDropField(baseColl(), "", 999)
		require.Error(t, err)
		require.Contains(t, err.Error(), "field not found with id: 999")
	})

	t.Run("max_field_id property updated", func(t *testing.T) {
		coll := baseColl()
		coll.Properties = []*commonpb.KeyValuePair{
			{Key: common.MaxFieldIDKey, Value: "102"},
		}
		_, properties, _, err := buildSchemaForDropField(coll, "extra", 0)
		require.NoError(t, err)
		var found bool
		for _, kv := range properties {
			if kv.Key == common.MaxFieldIDKey {
				require.Equal(t, "102", kv.Value)
				found = true
			}
		}
		require.True(t, found)
	})

	collWithStruct := func() *model.Collection {
		return &model.Collection{
			Name: "test_coll",
			Fields: []*model.Field{
				{FieldID: 100, Name: "pk"},
				{FieldID: 101, Name: "vec"},
			},
			StructArrayFields: []*model.StructArrayField{
				{
					FieldID: 102, Name: "paragraphs",
					Fields: []*model.Field{
						{FieldID: 103, Name: "para_text"},
						{FieldID: 104, Name: "para_embed"},
					},
				},
			},
			SchemaVersion: 3,
		}
	}

	t.Run("drop whole struct array field by name", func(t *testing.T) {
		schema, _, droppedFieldIDs, err := buildSchemaForDropField(collWithStruct(), "paragraphs", 0)
		require.NoError(t, err)
		require.Equal(t, 2, len(schema.Fields))            // pk + vec unchanged
		require.Equal(t, 0, len(schema.StructArrayFields)) // struct removed
		require.Equal(t, []int64{102, 103, 104}, droppedFieldIDs)
		require.Equal(t, int32(4), schema.Version)
	})

	t.Run("drop whole struct array field by id", func(t *testing.T) {
		schema, _, droppedFieldIDs, err := buildSchemaForDropField(collWithStruct(), "", 102)
		require.NoError(t, err)
		require.Equal(t, 0, len(schema.StructArrayFields))
		require.Equal(t, []int64{102, 103, 104}, droppedFieldIDs)
	})
}

func TestCascadeDropFieldIndexesInline(t *testing.T) {
	buildResult := func(droppedFieldIDs []int64) message.BroadcastResultAlterCollectionMessageV2 {
		raw := message.NewAlterCollectionMessageBuilderV2().
			WithHeader(&messagespb.AlterCollectionMessageHeader{
				CollectionId:    1,
				DroppedFieldIds: droppedFieldIDs,
			}).
			WithBody(&messagespb.AlterCollectionMessageBody{
				Updates: &messagespb.AlterCollectionMessageUpdates{},
			}).
			WithBroadcast([]string{funcutil.GetControlChannel("test")}).
			MustBuildBroadcast()
		msg := message.MustAsBroadcastAlterCollectionMessageV2(raw)
		return message.BroadcastResultAlterCollectionMessageV2{
			Message: msg,
			Results: map[string]*message.AppendResult{},
		}
	}

	t.Run("no dropped fields short circuits", func(t *testing.T) {
		c := newTestCore()
		cb := &DDLCallback{Core: c}
		err := cb.cascadeDropFieldIndexesInline(context.Background(), buildResult(nil))
		require.NoError(t, err)
	})

	t.Run("DescribeIndex returns ErrIndexNotFound", func(t *testing.T) {
		mixc := imocks.NewMixCoord(t)
		mixc.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(
			&indexpb.DescribeIndexResponse{Status: merr.Status(merr.WrapErrIndexNotFound("idx"))}, nil,
		)
		c := newTestCore(withMixCoord(mixc))
		cb := &DDLCallback{Core: c}
		err := cb.cascadeDropFieldIndexesInline(context.Background(), buildResult([]int64{101}))
		require.NoError(t, err)
	})

	t.Run("DescribeIndex returns other error", func(t *testing.T) {
		mixc := imocks.NewMixCoord(t)
		mixc.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(
			nil, errors.New("rpc unavailable"),
		)
		c := newTestCore(withMixCoord(mixc))
		cb := &DDLCallback{Core: c}
		err := cb.cascadeDropFieldIndexesInline(context.Background(), buildResult([]int64{101}))
		require.Error(t, err)
		// Match the stable prefix of the DescribeIndex failure path. The
		// "for cascade drop" suffix is incidental and may be reworded without
		// changing behavior, so we don't assert on it.
		require.Contains(t, err.Error(), "failed to describe indexes")
		require.ErrorContains(t, err, "rpc unavailable")
	})

	t.Run("no matching indexes for dropped field", func(t *testing.T) {
		mixc := imocks.NewMixCoord(t)
		mixc.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(
			&indexpb.DescribeIndexResponse{
				Status: merr.Success(),
				IndexInfos: []*indexpb.IndexInfo{
					{FieldID: 200, IndexID: 1, IndexName: "idx_other"},
				},
			}, nil,
		)
		c := newTestCore(withMixCoord(mixc))
		cb := &DDLCallback{Core: c}
		err := cb.cascadeDropFieldIndexesInline(context.Background(), buildResult([]int64{101}))
		require.NoError(t, err)
	})
}

func TestAlterCollectionV2AckCallbackUsesHeaderDroppedFieldIDs(t *testing.T) {
	raw := message.NewAlterCollectionMessageBuilderV2().
		WithHeader(&messagespb.AlterCollectionMessageHeader{
			CollectionId: 1,
			UpdateMask: &fieldmaskpb.FieldMask{
				Paths: []string{message.FieldMaskCollectionSchema},
			},
			CacheExpirations: &messagespb.CacheExpirations{},
			DroppedFieldIds:  []int64{101},
		}).
		WithBody(&messagespb.AlterCollectionMessageBody{
			Updates: &messagespb.AlterCollectionMessageUpdates{
				Schema: &schemapb.CollectionSchema{
					Name:    "test",
					Version: 2,
				},
			},
		}).
		WithBroadcast([]string{funcutil.GetControlChannel("test")}).
		MustBuildBroadcast()

	published, waited := false, false
	meta := &MetaTable{}
	read := mockey.Mock((*MetaTable).GetCollectionByIDWithMaxTs).Return(&model.Collection{CollectionID: 1, SchemaVersion: 1}, nil).Build()
	defer read.UnPatch()
	publish := mockey.Mock((*MetaTable).AlterCollection).To(func(_ *MetaTable, ctx context.Context, result message.BroadcastResultAlterCollectionMessageV2) error {
		require.True(t, waited)
		published = true
		return nil
	}).Build()
	defer publish.UnPatch()
	previous := qvresource.Resource()
	qvresource.Init(&qvresource.Resources{
		BalanceCache: balancercache.New(nil),
		ShardViews:   &coordview.ShardViewRegistry{},
	})
	defer qvresource.Init(previous)
	mixc := imocks.NewMixCoord(t)
	handoff := mockey.Mock((*qvresource.Resources).PrepareSchema).To(func(_ *qvresource.Resources, _ context.Context, id int64, old, target *schemapb.CollectionSchema) error {
		require.False(t, published, "public metadata must stay old during preparation")
		require.EqualValues(t, 1, id)
		require.EqualValues(t, 1, old.GetVersion())
		require.EqualValues(t, 2, target.GetVersion())
		waited = true
		return nil
	}).Build()
	defer handoff.UnPatch()
	mixc.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(
		&indexpb.DescribeIndexResponse{
			Status: merr.Success(),
			IndexInfos: []*indexpb.IndexInfo{
				{FieldID: 200, IndexID: 1, IndexName: "idx_other"},
			},
		}, nil,
	)

	broker := newValidMockBroker()
	c := newTestCore(withMeta(meta), withMixCoord(mixc), withBroker(broker))
	cb := &DDLCallback{Core: c}
	err := cb.alterCollectionV2AckCallback(context.Background(), message.BroadcastResultAlterCollectionMessageV2{
		Message: message.MustAsBroadcastAlterCollectionMessageV2(raw),
		Results: map[string]*message.AppendResult{
			funcutil.GetControlChannel("test"): {TimeTick: 100},
		},
	})
	require.NoError(t, err)
	require.True(t, waited)
}

func newBoundIndexTestPlan() (*model.Collection, *schemautil.AlterSchemaAddPlan) {
	coll := &model.Collection{CollectionID: 1, DBID: 1, Name: "coll"}
	plan := &schemautil.AlterSchemaAddPlan{
		Kind: schemautil.AlterSchemaAddFunctionField,
		Field: &schemapb.FieldSchema{
			FieldID:  101,
			Name:     "sparse",
			DataType: schemapb.DataType_SparseFloatVector,
		},
		Function: &schemapb.FunctionSchema{Name: "bm25_fn", Type: schemapb.FunctionType_BM25},
		IndexExtraParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "SPARSE_INVERTED_INDEX"},
			{Key: common.MetricTypeKey, Value: "BM25"},
		},
	}
	return coll, plan
}

func withNoIndexMixCoord(t *testing.T) *imocks.MixCoord {
	mixc := imocks.NewMixCoord(t)
	mixc.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(
		&indexpb.DescribeIndexResponse{Status: merr.Status(merr.WrapErrIndexNotFound("sparse"))}, nil,
	).Maybe()
	return mixc
}

func withOkTso(t *testing.T) tso.Allocator {
	alloc := mocktso.NewAllocator(t)
	alloc.EXPECT().GenerateTSO(mock.Anything).Return(uint64(100), nil).Maybe()
	return alloc
}

func TestPrepareBoundFieldIndex(t *testing.T) {
	t.Run("configured eviction is not a user override", func(t *testing.T) {
		cfg := &paramtable.Get().AutoIndexConfig.SparseBM25IndexParams
		old := cfg.SwapTempValue(`{"index_type":"SPARSE_INVERTED_INDEX","metric_type":"BM25","evictable":"false"}`)
		defer cfg.SwapTempValue(old)
		coll, plan := newBoundIndexTestPlan()
		plan.IndexExtraParams = nil
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		idx, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.NoError(t, err)
		info := idx.GetIndexInfo()
		require.Equal(t, "false", funcutil.KeyValuePair2Map(info.GetIndexParams())[common.EvictableKey])
		require.NotContains(t, funcutil.KeyValuePair2Map(info.GetUserIndexParams()), common.EvictableKey)
	})
	t.Run("bound AutoIndex preserves runtime eviction policy", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		plan.IndexExtraParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: common.AutoIndexName}, {Key: common.ParamsKey, Value: `{"evictable":false}`}}
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		idx, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.NoError(t, err)
		info := idx.GetIndexInfo()
		require.Equal(t, "false", funcutil.KeyValuePair2Map(info.GetIndexParams())[common.EvictableKey])
		require.Equal(t, "false", funcutil.KeyValuePair2Map(info.GetUserIndexParams())[common.EvictableKey])
	})
	t.Run("happy path materializes replay-deterministic index", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		fieldCacheParams := []*commonpb.KeyValuePair{
			{Key: common.MmapEnabledKey, Value: "true"},
			{Key: common.WarmupKey, Value: common.WarmupSync},
			{Key: common.EvictableKey, Value: "false"},
		}
		plan.Field.TypeParams = fieldCacheParams
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		fieldIndex, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.NoError(t, err)
		info := fieldIndex.GetIndexInfo()
		require.Equal(t, int64(101), info.GetFieldID())
		require.Equal(t, "sparse", info.GetIndexName())
		require.Positive(t, info.GetIndexID())
		params := funcutil.KeyValuePair2Map(info.GetIndexParams())
		require.Equal(t, "SPARSE_INVERTED_INDEX", params[common.IndexTypeKey])
		require.Equal(t, "1.2", params["bm25_k1"])
		require.Empty(t, info.GetTypeParams())
		require.NotContains(t, params, common.EvictableKey)
		require.Equal(t, fieldCacheParams, plan.Field.GetTypeParams())
		// UserIndexParams keep the user's ORIGINAL params (create_index
		// convention), so a later create_index with identical params is
		// treated as idempotent instead of a distinct index.
		require.Equal(t, plan.IndexExtraParams, info.GetUserIndexParams())
	})

	t.Run("empty params resolve via AutoIndex with BM25 metric forced", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		plan.IndexExtraParams = nil
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		fieldIndex, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.NoError(t, err)
		info := fieldIndex.GetIndexInfo()
		params := funcutil.KeyValuePair2Map(info.GetIndexParams())
		require.Equal(t, "SPARSE_INVERTED_INDEX", params[common.IndexTypeKey])
		// The sparse autoindex config defaults to IP; the BM25 function type
		// authoritatively overrides a non-user-specified metric.
		require.Equal(t, "BM25", params[common.MetricTypeKey])
		require.Equal(t, "1.2", params["bm25_k1"])
		require.Equal(t, "0.75", params["bm25_b"])
		require.Equal(t, "100", params["bm25_avgdl"])
		require.Equal(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "BM25"},
		}, info.GetUserIndexParams())
		require.False(t, info.GetIsAutoIndex())
	})

	t.Run("explicit AUTOINDEX with metric resolves identically", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		plan.IndexExtraParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "BM25"},
		}
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		fieldIndex, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.NoError(t, err)
		info := fieldIndex.GetIndexInfo()
		params := funcutil.KeyValuePair2Map(info.GetIndexParams())
		require.Equal(t, "SPARSE_INVERTED_INDEX", params[common.IndexTypeKey])
		require.Equal(t, "BM25", params[common.MetricTypeKey])
		require.Equal(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "BM25"},
		}, info.GetUserIndexParams())
	})

	t.Run("AUTOINDEX with non-metric build param rejected", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		plan.IndexExtraParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: "nlist", Value: "128"},
		}
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		_, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "only metric type can be passed")
	})

	t.Run("explicit empty index type rejected, not auto-resolved", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		plan.IndexExtraParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: ""},
		}
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		_, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "invalid index type")
	})

	t.Run("MinHash AutoIndex with dedup metric picks deduplicate config", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		plan.Field = &schemapb.FieldSchema{
			FieldID:  102,
			Name:     "binary_mh",
			DataType: schemapb.DataType_BinaryVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "512"},
			},
		}
		plan.Function = &schemapb.FunctionSchema{Name: "mh_fn", Type: schemapb.FunctionType_MinHash}
		plan.IndexExtraParams = []*commonpb.KeyValuePair{
			{Key: common.MetricTypeKey, Value: "MHJACCARD"},
		}
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		fieldIndex, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.NoError(t, err)
		info := fieldIndex.GetIndexInfo()
		params := funcutil.KeyValuePair2Map(info.GetIndexParams())
		require.Equal(t, "MINHASH_LSH", params[common.IndexTypeKey])
		require.Equal(t, "MHJACCARD", params[common.MetricTypeKey])
		require.Equal(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "MHJACCARD"},
		}, info.GetUserIndexParams())
	})

	t.Run("MinHash AutoIndex with non-dedup metric rejected", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		plan.Field = &schemapb.FieldSchema{
			FieldID:  102,
			Name:     "binary_mh",
			DataType: schemapb.DataType_BinaryVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "512"},
			},
		}
		plan.Function = &schemapb.FunctionSchema{Name: "mh_fn", Type: schemapb.FunctionType_MinHash}
		plan.IndexExtraParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "HAMMING"},
		}
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		_, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "must be MHJACCARD")
	})

	t.Run("MinHash empty params resolve to deduplicate config", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		plan.Field = &schemapb.FieldSchema{
			FieldID:  102,
			Name:     "binary_mh",
			DataType: schemapb.DataType_BinaryVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "512"},
			},
		}
		plan.Function = &schemapb.FunctionSchema{Name: "mh_fn", Type: schemapb.FunctionType_MinHash}
		plan.IndexExtraParams = nil
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		fieldIndex, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.NoError(t, err)
		info := fieldIndex.GetIndexInfo()
		params := funcutil.KeyValuePair2Map(info.GetIndexParams())
		// The function type authoritatively selects the dedup config; the
		// generic binary config cannot serve MinHash searches.
		require.Equal(t, "MINHASH_LSH", params[common.IndexTypeKey])
		require.Equal(t, "MHJACCARD", params[common.MetricTypeKey])
		require.Equal(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "MHJACCARD"},
		}, info.GetUserIndexParams())
	})

	t.Run("cloud mode persists raw user params for auto-resolved index", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)

		coll, plan := newBoundIndexTestPlan()
		plan.IndexExtraParams = nil
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		fieldIndex, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.NoError(t, err)
		info := fieldIndex.GetIndexInfo()
		params := funcutil.KeyValuePair2Map(info.GetIndexParams())
		require.Equal(t, "SPARSE_INVERTED_INDEX", params[common.IndexTypeKey])
		require.Equal(t, "BM25", params[common.MetricTypeKey])
		// The cloud create_index branch does not canonicalize user params, so the
		// bound index must not either — otherwise a later create_index would hit a
		// UserIndexParams length mismatch in checkParams instead of deduping.
		require.Empty(t, info.GetUserIndexParams())
	})

	t.Run("knowhere build defaults merged into persisted index params", func(t *testing.T) {
		// Operator-configured build params must be persisted the same way
		// create_index does, so QueryNode's brute-force fallback and the built
		// index agree on MinHash settings.
		paramtable.Get().Save("knowhere.MINHASH_LSH.build.mh_lsh_band", "6")
		defer paramtable.Get().Reset("knowhere.MINHASH_LSH.build.mh_lsh_band")

		coll, plan := newBoundIndexTestPlan()
		plan.Field = &schemapb.FieldSchema{
			FieldID:  102,
			Name:     "binary_mh",
			DataType: schemapb.DataType_BinaryVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "512"},
			},
		}
		plan.Function = &schemapb.FunctionSchema{Name: "mh_fn", Type: schemapb.FunctionType_MinHash}
		plan.IndexExtraParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "MINHASH_LSH"},
			{Key: common.MetricTypeKey, Value: "MHJACCARD"},
		}
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		fieldIndex, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.NoError(t, err)
		params := funcutil.KeyValuePair2Map(fieldIndex.GetIndexInfo().GetIndexParams())
		require.Equal(t, "6", params["mh_lsh_band"])
	})

	t.Run("oversized knowhere build default rejected after merge", func(t *testing.T) {
		// The merged defaults must be validated (size, train), matching
		// create_index, so an invalid operator default rejects the DDL instead
		// of persisting an index that cannot build.
		paramtable.Get().Save("knowhere.MINHASH_LSH.build.mh_lsh_band",
			strings.Repeat("x", paramtable.Get().ProxyCfg.MaxIndexParamsSize.GetAsInt()+1))
		defer paramtable.Get().Reset("knowhere.MINHASH_LSH.build.mh_lsh_band")

		coll, plan := newBoundIndexTestPlan()
		plan.Field = &schemapb.FieldSchema{
			FieldID:  102,
			Name:     "binary_mh",
			DataType: schemapb.DataType_BinaryVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "512"},
			},
		}
		plan.Function = &schemapb.FunctionSchema{Name: "mh_fn", Type: schemapb.FunctionType_MinHash}
		plan.IndexExtraParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "MINHASH_LSH"},
			{Key: common.MetricTypeKey, Value: "MHJACCARD"},
		}
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		_, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "exceeds limit")
	})

	t.Run("index name conflict rejected", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		mixc := imocks.NewMixCoord(t)
		mixc.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(
			&indexpb.DescribeIndexResponse{
				Status:     merr.Success(),
				IndexInfos: []*indexpb.IndexInfo{{FieldID: 100, IndexID: 1, IndexName: "sparse"}},
			}, nil,
		)
		c := newTestCore(withMixCoord(mixc), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		_, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "already exists")
	})

	t.Run("describe index transient error rejects the DDL", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		mixc := imocks.NewMixCoord(t)
		mixc.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(nil, errors.New("rpc unavailable"))
		c := newTestCore(withMixCoord(mixc), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		_, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.Error(t, err)
		require.ErrorContains(t, err, "failed to list existing indexes")
	})

	t.Run("index id allocation failure", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withInvalidIDAllocator(), withTsoAllocator(withOkTso(t)))
		_, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.Error(t, err)
		require.ErrorContains(t, err, "failed to allocate index id")
	})

	t.Run("incompatible index type for field data type rejected", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		plan.Field = &schemapb.FieldSchema{
			FieldID:  102,
			Name:     "binary_mh",
			DataType: schemapb.DataType_BinaryVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "512"},
			},
		}
		plan.Function = &schemapb.FunctionSchema{Name: "mh_fn", Type: schemapb.FunctionType_MinHash}
		// SPARSE index on a binary vector field: must be rejected pre-broadcast.
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		_, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.Error(t, err)
	})

	t.Run("dimension mismatch rejected", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		plan.Field = &schemapb.FieldSchema{
			FieldID:  102,
			Name:     "binary_mh",
			DataType: schemapb.DataType_BinaryVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "512"},
			},
		}
		plan.Function = &schemapb.FunctionSchema{Name: "mh_fn", Type: schemapb.FunctionType_MinHash}
		plan.IndexExtraParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "MINHASH_LSH"},
			{Key: common.MetricTypeKey, Value: "MHJACCARD"},
			{Key: common.DimKey, Value: "1024"},
		}
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		_, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.Error(t, err)
		require.ErrorContains(t, err, "dimension mismatch")
	})

	t.Run("bogus warmup policy rejected", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		plan.IndexExtraParams = append(plan.IndexExtraParams, &commonpb.KeyValuePair{
			Key: common.WarmupKey, Value: "bogus",
		})
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		_, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.Error(t, err)
		require.ErrorContains(t, err, "warmup")
	})

	t.Run("malformed index name rejected", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		plan.IndexName = "1bad-name"
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		_, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.Error(t, err)
		require.ErrorContains(t, err, "Invalid index name")
	})

	t.Run("oversized index params rejected", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		plan.IndexExtraParams = append(plan.IndexExtraParams, &commonpb.KeyValuePair{
			Key:   "huge",
			Value: strings.Repeat("x", paramtable.Get().ProxyCfg.MaxIndexParamsSize.GetAsInt()+1),
		})
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(withOkTso(t)))
		_, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.Error(t, err)
		require.ErrorContains(t, err, "exceeds limit")
	})

	t.Run("tso allocation failure", func(t *testing.T) {
		coll, plan := newBoundIndexTestPlan()
		alloc := mocktso.NewAllocator(t)
		alloc.EXPECT().GenerateTSO(mock.Anything).Return(uint64(0), errors.New("tso unavailable"))
		c := newTestCore(withMixCoord(withNoIndexMixCoord(t)), withValidIDAllocator(), withTsoAllocator(alloc))
		_, err := c.prepareBoundFieldIndex(context.Background(), coll, plan)
		require.Error(t, err)
		require.ErrorContains(t, err, "failed to allocate timestamp")
	})
}

func TestApplyBoundFieldIndexesInline(t *testing.T) {
	defer mockey.Mock(cchannel.Get).Return("by-dev-rootcoord-dml_0_vcchan", nil).Build().UnPatch()
	boundFieldIndex := &indexpb.FieldIndex{
		IndexInfo: &indexpb.IndexInfo{
			CollectionID: 1,
			FieldID:      101,
			IndexID:      201,
			IndexName:    "sparse",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "SPARSE_INVERTED_INDEX"},
			},
		},
	}

	buildResult := func(bound []*indexpb.FieldIndex) message.BroadcastResultAlterCollectionMessageV2 {
		raw := message.NewAlterCollectionMessageBuilderV2().
			WithHeader(&messagespb.AlterCollectionMessageHeader{
				DbId:         1,
				CollectionId: 1,
			}).
			WithBody(&messagespb.AlterCollectionMessageBody{
				Updates: &messagespb.AlterCollectionMessageUpdates{
					BoundFieldIndexes: bound,
				},
			}).
			WithBroadcast([]string{funcutil.GetControlChannel("by-dev-rootcoord-dml_0")}).
			MustBuildBroadcast()
		msg := message.MustAsBroadcastAlterCollectionMessageV2(raw.WithBroadcastID(1))
		return message.BroadcastResultAlterCollectionMessageV2{
			Message: msg,
			Results: map[string]*message.AppendResult{},
		}
	}

	t.Run("no bound indexes short circuits", func(t *testing.T) {
		registry.ResetRegistration()
		cb := &DDLCallback{Core: newTestCore()}
		require.NoError(t, cb.applyBoundFieldIndexesInline(context.Background(), buildResult(nil)))
	})

	t.Run("dispatches synthetic create index message", func(t *testing.T) {
		registry.ResetRegistration()
		var applied []*indexpb.FieldIndex
		registry.RegisterCreateIndexV2AckCallback(func(ctx context.Context, result message.BroadcastResultCreateIndexMessageV2) error {
			applied = append(applied, result.Message.MustBody().GetFieldIndex())
			return nil
		})
		cb := &DDLCallback{Core: newTestCore()}
		require.NoError(t, cb.applyBoundFieldIndexesInline(context.Background(), buildResult([]*indexpb.FieldIndex{boundFieldIndex})))
		require.Len(t, applied, 1)
		require.Equal(t, int64(201), applied[0].GetIndexInfo().GetIndexID())
		require.Equal(t, "sparse", applied[0].GetIndexInfo().GetIndexName())
	})

	t.Run("dispatch failure propagates so the ack callback retries", func(t *testing.T) {
		registry.ResetRegistration()
		registry.RegisterCreateIndexV2AckCallback(func(ctx context.Context, result message.BroadcastResultCreateIndexMessageV2) error {
			return errors.New("catalog write failed")
		})
		cb := &DDLCallback{Core: newTestCore()}
		err := cb.applyBoundFieldIndexesInline(context.Background(), buildResult([]*indexpb.FieldIndex{boundFieldIndex}))
		require.Error(t, err)
		require.ErrorContains(t, err, "failed to apply bound field index")
	})
}

func rootStructSubFieldTestCollection(nullable bool) *model.Collection {
	return &model.Collection{
		Name:          "test_coll",
		SchemaVersion: 2,
		Fields: []*model.Field{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "base_vec", DataType: schemapb.DataType_FloatVector},
		},
		StructArrayFields: []*model.StructArrayField{{
			FieldID: 102, Name: "items", Nullable: nullable,
			Fields: []*model.Field{{
				FieldID: 103, Name: "items[old]", DataType: schemapb.DataType_Array,
				ElementType: schemapb.DataType_Int64, Nullable: nullable,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
			}},
		}},
		Properties: []*commonpb.KeyValuePair{{Key: common.MaxFieldIDKey, Value: "103"}},
	}
}

func TestPrepareAndBuildAlterSchemaAddStructSubField(t *testing.T) {
	newNestedField := func() *schemapb.FieldSchema {
		return &schemapb.FieldSchema{
			Name: "items[nested]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array,
			ElementNullable: true,
			TypeSchema: &schemapb.TypeSchema{
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
				Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
					Nullable:   true,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "8"}},
					Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
						Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64},
					}},
				}},
			},
		}
	}
	for _, nullable := range []bool{false, true} {
		for _, tc := range []struct {
			name  string
			field *schemapb.FieldSchema
		}{
			{"scalar", &schemapb.FieldSchema{Name: "items[scalar]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}}}},
			{"varchar", &schemapb.FieldSchema{Name: "items[varchar]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, ElementNullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}, {Key: common.MaxLengthKey, Value: "64"}, {Key: common.EnableAnalyzerKey, Value: "true"}, {Key: common.EnableMatchKey, Value: "true"}}}},
			{"vector", &schemapb.FieldSchema{Name: "items[vector]", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, ElementNullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}, {Key: common.DimKey, Value: "8"}}}},
			{"nested", newNestedField()},
		} {
			t.Run(tc.name+"_parent_nullable="+strconv.FormatBool(nullable), func(t *testing.T) {
				coll := rootStructSubFieldTestCollection(nullable)
				field := proto.Clone(tc.field).(*schemapb.FieldSchema)
				field.FieldID = 9999 // Client-supplied IDs must be ignored.
				plan := &schemautil.AlterSchemaAddPlan{Kind: schemautil.AlterSchemaAddStructSubField, StructPath: "items", Field: field}
				require.NoError(t, prepareAlterSchemaAddStructSubField(coll, plan))
				schema, properties, err := buildAlterSchemaAddSchema(coll, plan)
				require.NoError(t, err)
				require.NoError(t, validateSchemaEvolution(coll, schema))
				require.Equal(t, int32(3), schema.GetVersion())
				require.Len(t, schema.GetStructArrayFields()[0].GetFields(), 2)
				require.Len(t, schema.GetFields(), 2)
				added := schema.GetStructArrayFields()[0].GetFields()[1]
				require.Equal(t, int64(104), added.GetFieldID())
				require.Equal(t, "items["+tc.name+"]", added.GetName())
				require.Equal(t, nullable, added.GetNullable())
				if tc.name == "varchar" {
					require.True(t, typeutil.IsTextMatchEnabled(added))
				}
				maxFieldID, found := funcutil.TryGetAttrByKeyFromRepeatedKV(common.MaxFieldIDKey, properties)
				require.True(t, found)
				require.Equal(t, "104", maxFieldID)
				if tc.name == "nested" {
					require.Equal(t, nullable, added.GetTypeSchema().GetNullable())
					require.True(t, added.GetTypeSchema().GetArrayElement().GetNullable())
				}
				// Preparing and building must not change the original collection.
				require.Len(t, coll.StructArrayFields[0].Fields, 1)
			})
		}
	}
}

func TestPrepareAlterSchemaAddStructSubFieldRejectsInvalid(t *testing.T) {
	validField := func() *schemapb.FieldSchema {
		return &schemapb.FieldSchema{
			Name: "added", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
			ElementNullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
		}
	}
	for _, tc := range []struct {
		name, path, want string
		change           func(*schemapb.FieldSchema)
	}{
		{"missing struct", "absent", `struct field "absent" not found`, nil},
		{"element nullable required", "items", `must set element_nullable=true`, func(f *schemapb.FieldSchema) { f.ElementNullable = false }},
		{"default value", "items", "default value is not supported for struct field", func(f *schemapb.FieldSchema) {
			f.DefaultValue = &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 1}}
		}},
		{"protected role", "items", "primary key is not supported for struct field", func(f *schemapb.FieldSchema) { f.IsPrimaryKey = true }},
		{"auto ID", "items", "autoID is not supported for struct field", func(f *schemapb.FieldSchema) { f.AutoID = true }},
		{"partition key", "items", "partition key is not supported for struct field", func(f *schemapb.FieldSchema) { f.IsPartitionKey = true }},
		{"clustering key", "items", "clustering key is not supported for struct field", func(f *schemapb.FieldSchema) { f.IsClusteringKey = true }},
		{"function output", "items", "function output is not supported for struct field", func(f *schemapb.FieldSchema) { f.IsFunctionOutput = true }},
		{"dynamic role", "items", "dynamic field is not supported for struct field", func(f *schemapb.FieldSchema) { f.IsDynamic = true }},
		{"external", "items", "does not support external field mapping", func(f *schemapb.FieldSchema) { f.ExternalField = "source" }},
		{"invalid local format", "items", "invalid local_format", func(f *schemapb.FieldSchema) {
			f.TypeParams = append(f.TypeParams, &commonpb.KeyValuePair{Key: common.LocalFormatKey, Value: "bogus"})
		}},
		{"vortex vector", "items", "local_format vortex is not supported for vector field", func(f *schemapb.FieldSchema) {
			f.DataType, f.ElementType = schemapb.DataType_ArrayOfVector, schemapb.DataType_FloatVector
			f.TypeParams = append(f.TypeParams,
				&commonpb.KeyValuePair{Key: common.DimKey, Value: "4"},
				&commonpb.KeyValuePair{Key: common.LocalFormatKey, Value: common.LocalFormatVortex})
		}},
		{"capacity mismatch", "items", "but struct field items uses 16", func(f *schemapb.FieldSchema) { f.TypeParams[0].Value = "8" }},
		{"enable_match", "items", "enable_match is not supported on struct sub-field", func(f *schemapb.FieldSchema) {
			f.TypeParams = append(f.TypeParams, &commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"})
		}},
		{"enable_analyzer", "items", "enable_analyzer is not supported on struct sub-field", func(f *schemapb.FieldSchema) {
			f.TypeParams = append(f.TypeParams, &commonpb.KeyValuePair{Key: common.EnableAnalyzerKey, Value: "true"})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			field := validField()
			if tc.change != nil {
				tc.change(field)
			}
			field.Name = tc.path + "[added]"
			plan := &schemautil.AlterSchemaAddPlan{Kind: schemautil.AlterSchemaAddStructSubField, StructPath: tc.path, Field: field}
			err := prepareAlterSchemaAddStructSubField(rootStructSubFieldTestCollection(false), plan)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestPrepareAlterSchemaAddStructSubFieldFillsMaxCapacity(t *testing.T) {
	t.Run("single level", func(t *testing.T) {
		field := &schemapb.FieldSchema{Name: "items[added]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true}
		plan := &schemautil.AlterSchemaAddPlan{Kind: schemautil.AlterSchemaAddStructSubField, StructPath: "items", Field: field}
		require.NoError(t, prepareAlterSchemaAddStructSubField(rootStructSubFieldTestCollection(false), plan))
		value, ok := common.GetStringValue(field.GetTypeParams(), common.MaxCapacityKey)
		require.True(t, ok)
		require.Equal(t, "16", value)
	})

	newNested := func() *schemapb.FieldSchema {
		return &schemapb.FieldSchema{
			Name: "items[nested]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array, ElementNullable: true,
			TypeSchema: &schemapb.TypeSchema{
				Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
					Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "8"}},
					Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
						Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64},
					}},
				}},
			},
		}
	}
	t.Run("nested fills the type_schema root only", func(t *testing.T) {
		field := newNested()
		plan := &schemautil.AlterSchemaAddPlan{Kind: schemautil.AlterSchemaAddStructSubField, StructPath: "items", Field: field}
		require.NoError(t, prepareAlterSchemaAddStructSubField(rootStructSubFieldTestCollection(false), plan))
		value, ok := common.GetStringValue(field.GetTypeSchema().GetTypeParams(), common.MaxCapacityKey)
		require.True(t, ok)
		require.Equal(t, "16", value)
		inner, _ := common.GetStringValue(field.GetTypeSchema().GetArrayElement().GetTypeParams(), common.MaxCapacityKey)
		require.Equal(t, "8", inner)
	})
	t.Run("nested mirror must match", func(t *testing.T) {
		field := newNested()
		field.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}}
		plan := &schemautil.AlterSchemaAddPlan{Kind: schemautil.AlterSchemaAddStructSubField, StructPath: "items", Field: field}
		require.ErrorContains(t, prepareAlterSchemaAddStructSubField(rootStructSubFieldTestCollection(false), plan), "but struct field items uses 16")
	})
}

// An existing sub-field may carry enable_match or enable_analyzer: earlier
// versions accepted them. Adding a sub-field to its struct must still succeed;
// the params are only rejected on the added sub-field.
func TestPrepareAlterSchemaAddStructSubFieldAllowsStoredTextMatch(t *testing.T) {
	for _, key := range []string{common.EnableMatchKey, common.EnableAnalyzerKey} {
		t.Run(key, func(t *testing.T) {
			coll := rootStructSubFieldTestCollection(false)
			coll.StructArrayFields[0].Fields[0].TypeParams = append(coll.StructArrayFields[0].Fields[0].TypeParams,
				&commonpb.KeyValuePair{Key: key, Value: "true"})
			newField := func(params ...*commonpb.KeyValuePair) *schemapb.FieldSchema {
				return &schemapb.FieldSchema{
					Name: "items[added]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true,
					TypeParams: append([]*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}}, params...),
				}
			}

			plan := &schemautil.AlterSchemaAddPlan{Kind: schemautil.AlterSchemaAddStructSubField, StructPath: "items", Field: newField()}
			require.NoError(t, prepareAlterSchemaAddStructSubField(coll, plan))

			plan = &schemautil.AlterSchemaAddPlan{
				Kind: schemautil.AlterSchemaAddStructSubField, StructPath: "items",
				Field: newField(&commonpb.KeyValuePair{Key: key, Value: "true"}),
			}
			err := prepareAlterSchemaAddStructSubField(coll, plan)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, key+" is not supported on struct sub-field")
		})
	}
	t.Run("admit new child without migrating stored siblings", func(t *testing.T) {
		coll := rootStructSubFieldTestCollection(false)
		sibling := coll.StructArrayFields[0].Fields[0]
		sibling.ElementType = schemapb.DataType_VarChar
		sibling.TypeParams = append(sibling.TypeParams,
			&commonpb.KeyValuePair{Key: common.MaxLengthKey, Value: "64"},
			&commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"},
			&commonpb.KeyValuePair{Key: common.EnableAnalyzerKey, Value: "true"},
			&commonpb.KeyValuePair{Key: common.AnalyzerParamKey, Value: "invalid legacy analyzer"})
		field := &schemapb.FieldSchema{
			Name: "items[body]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, ElementNullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}, {Key: common.MaxLengthKey, Value: "64"}, {Key: common.EnableMatchKey, Value: "true"}, {Key: common.EnableAnalyzerKey, Value: "true"}},
		}
		plan := &schemautil.AlterSchemaAddPlan{Kind: schemautil.AlterSchemaAddStructSubField, StructPath: "items", Field: field}
		require.NoError(t, prepareAlterSchemaAddStructSubField(coll, plan))
		schema, _, err := buildAlterSchemaAddSchema(coll, plan)
		require.NoError(t, err)
		require.False(t, typeutil.IsTextMatchEnabled(schema.StructArrayFields[0].Fields[0]))
		require.True(t, typeutil.IsTextMatchEnabled(schema.StructArrayFields[0].Fields[1]))
		infos, err := collectAnalyzerInfos(schema, false)
		require.NoError(t, err, "legacy sibling analyzer parameters are ignored")
		require.Empty(t, infos)
	})
}

func TestDDLCallbacksAlterCollectionSchemaAddStructSubField(t *testing.T) {
	core := initStreamingSystemAndCore(t)
	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)
	// The fixture vector field takes field ID 101, so the struct field and its
	// sub-fields start at 102.
	createCollectionWithVectorForTest(t, ctx, core, dbName, collectionName)

	resp, err := core.AddCollectionStructField(ctx, &milvuspb.AddCollectionStructFieldRequest{
		DbName: dbName, CollectionName: collectionName,
		StructArrayFieldSchema: newRootAddStructFieldSchema("profile"),
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 1)

	add := func(field *schemapb.FieldSchema) error {
		req := buildAlterSchemaAddFieldSchemaReq(dbName, collectionName, field, false)
		resp, err := core.AlterCollectionSchema(ctx, req)
		return merr.CheckRPCCall(resp.GetAlterStatus(), err)
	}
	newScalar := func(name string) *schemapb.FieldSchema {
		return &schemapb.FieldSchema{
			Name: name, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
			ElementNullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
		}
	}

	require.NoError(t, add(newScalar("profile[new_scalar]")))
	require.NoError(t, add(&schemapb.FieldSchema{
		Name: "profile[new_vector]", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector,
		ElementNullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}, {Key: common.DimKey, Value: "8"}},
	}))
	require.NoError(t, add(&schemapb.FieldSchema{
		Name: "profile[new_nested]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array,
		ElementNullable: true,
		TypeSchema: &schemapb.TypeSchema{
			TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
			Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
				Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "8"}},
				Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
					Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64},
				}},
			}},
		},
	}))

	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.Equal(t, int32(4), coll.SchemaVersion)
	require.Len(t, coll.StructArrayFields, 1)
	subFields := coll.StructArrayFields[0].Fields
	require.Len(t, subFields, 5)
	for i, name := range []string{"profile[new_scalar]", "profile[new_vector]", "profile[new_nested]"} {
		require.Equal(t, name, subFields[i+2].Name)
		require.Equal(t, int64(105+i), subFields[i+2].FieldID)
		require.True(t, subFields[i+2].Nullable)
		require.True(t, subFields[i+2].ElementNullable)
	}
	require.True(t, subFields[4].TypeSchema.GetNullable())
	require.True(t, subFields[4].TypeSchema.GetArrayElement().GetNullable())
	assertMaxFieldIDProperty(t, ctx, core, dbName, collectionName, 107)

	for _, tc := range []struct {
		field *schemapb.FieldSchema
		want  string
	}{
		{newScalar("missing[another]"), `struct field "missing" not found`},
		{newScalar("profile[inner][another]"), "nested struct is not supported"},
		{newScalar("profile[]"), "invalid struct sub-field name"},
		{newScalar("[another]"), "invalid struct sub-field name"},
		{newScalar("profile[another"), "invalid struct sub-field name"},
		{newScalar("profile[ints]"), "field already exists"},
		{&schemapb.FieldSchema{Name: "profile[not_nullable]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}}}, "must set element_nullable=true"},
		{func() *schemapb.FieldSchema {
			f := newScalar("profile[defaulted]")
			f.DefaultValue = &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 1}}
			return f
		}(), "default value is not supported"},
	} {
		err := add(tc.field)
		require.ErrorIs(t, err, merr.ErrParameterInvalid, tc.field.GetName())
		require.ErrorContains(t, err, tc.want, tc.field.GetName())
	}
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 4)

	dropByName := &milvuspb.AlterCollectionSchemaRequest{
		DbName: dbName, CollectionName: collectionName,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{
			Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
				DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
					Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldName{FieldName: "profile[new_scalar]"},
				},
			},
		},
	}
	alterResp, err := core.AlterCollectionSchema(ctx, dropByName)
	require.NoError(t, merr.CheckRPCCall(alterResp.GetAlterStatus(), err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 5)
	dropByID := proto.Clone(dropByName).(*milvuspb.AlterCollectionSchemaRequest)
	dropByID.GetAction().Op = &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
		DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
			Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldId{FieldId: 106},
		},
	}
	alterResp, err = core.AlterCollectionSchema(ctx, dropByID)
	require.NoError(t, merr.CheckRPCCall(alterResp.GetAlterStatus(), err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 6)
	coll, err = core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.Len(t, coll.StructArrayFields[0].Fields, 3)
	assertMaxFieldIDProperty(t, ctx, core, dbName, collectionName, 107)

	// A sub-field name equal to a top-level field or to the struct itself
	// is valid, since the sub-field is stored as profile[x].
	require.NoError(t, add(newScalar("profile[field1]")))
	require.NoError(t, add(newScalar("profile[profile]")))
	coll, err = core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	subFields = coll.StructArrayFields[0].Fields
	require.Equal(t, "profile[field1]", subFields[len(subFields)-2].Name)
	require.Equal(t, "profile[profile]", subFields[len(subFields)-1].Name)
}

func TestBuildSchemaForDropStructSubField(t *testing.T) {
	newCollection := func() *model.Collection {
		coll := rootStructSubFieldTestCollection(false)
		coll.StructArrayFields[0].Fields = append(coll.StructArrayFields[0].Fields,
			&model.Field{FieldID: 104, Name: "middle", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			&model.Field{FieldID: 105, Name: "items[vector]", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector},
		)
		return coll
	}
	for _, tc := range []struct {
		name      string
		fieldName string
		fieldID   int64
		wantID    int64
	}{
		{"first by stored name", "items[old]", 0, 103},
		{"middle legacy raw name by stored name", "items[middle]", 0, 104},
		{"middle by id", "", 104, 104},
		{"vector by id", "", 105, 105},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coll := newCollection()
			schema, properties, droppedIDs, err := buildSchemaForDropField(coll, tc.fieldName, tc.fieldID)
			require.NoError(t, err)
			require.Equal(t, []int64{tc.wantID}, droppedIDs)
			require.Equal(t, int32(3), schema.GetVersion())
			require.Len(t, schema.GetStructArrayFields()[0].GetFields(), 2)
			require.Len(t, coll.StructArrayFields[0].Fields, 3)
			for _, field := range schema.GetStructArrayFields()[0].GetFields() {
				require.NotEqual(t, tc.wantID, field.GetFieldID())
			}
			maxFieldID, found := funcutil.TryGetAttrByKeyFromRepeatedKV(common.MaxFieldIDKey, properties)
			require.True(t, found)
			require.Equal(t, "105", maxFieldID)
		})
	}

	_, _, _, err := buildSchemaForDropField(newCollection(), "middle", 0)
	require.ErrorContains(t, err, "field not found: middle")

	lastChild := newCollection()
	lastChild.StructArrayFields[0].Fields = lastChild.StructArrayFields[0].Fields[:1]
	_, _, _, err = buildSchemaForDropField(lastChild, "items[old]", 0)
	require.ErrorContains(t, err, `cannot drop the last sub-field "items[old]" of struct field "items"`)

	for _, tc := range []struct {
		name    string
		protect func(*model.Field)
	}{
		{"primary key", func(f *model.Field) { f.IsPrimaryKey = true }},
		{"auto ID", func(f *model.Field) { f.AutoID = true }},
		{"partition key", func(f *model.Field) { f.IsPartitionKey = true }},
		{"clustering key", func(f *model.Field) { f.IsClusteringKey = true }},
		{"dynamic", func(f *model.Field) { f.IsDynamic = true }},
		{"function output", func(f *model.Field) { f.IsFunctionOutput = true }},
		{"external", func(f *model.Field) { f.ExternalField = "source" }},
	} {
		t.Run("protected "+tc.name, func(t *testing.T) {
			coll := newCollection()
			tc.protect(coll.StructArrayFields[0].Fields[1])
			_, _, _, err := buildSchemaForDropField(coll, "items[middle]", 0)
			require.ErrorContains(t, err, "with a protected role")
		})
	}

	newLastVector := func() *model.Collection {
		coll := newCollection()
		coll.Fields = coll.Fields[:1]
		return coll
	}
	lastVector := newLastVector()
	_, _, _, err = buildSchemaForDropField(lastVector, "items[vector]", 0)
	require.NoError(t, err)
	func() {
		key := paramtable.Get().CommonCfg.EnableCollectionWithoutVector.Key
		paramtable.Get().Save(key, "false")
		defer paramtable.Get().Reset(key)
		_, _, _, err = buildSchemaForDropField(newLastVector(), "items[vector]", 0)
		require.ErrorContains(t, err, "would leave no vector field")
	}()

	for _, role := range []string{"input", "output"} {
		t.Run("function "+role, func(t *testing.T) {
			coll := newCollection()
			fn := &model.Function{Name: "fn"}
			if role == "input" {
				fn.InputFieldNames = []string{"items[middle]"}
			} else {
				fn.OutputFieldNames = []string{"items[middle]"}
			}
			coll.Functions = []*model.Function{fn}
			_, _, _, err := buildSchemaForDropField(coll, "items[middle]", 0)
			require.ErrorContains(t, err, "referenced by function fn as "+role)
		})
	}
}

// A sub-field added to an existing struct is marked, and a struct must keep
// an original (unmarked) sub-field: dropping the last original one would
// leave segments written before the add without a stored sibling for the
// added sub-field.
func TestAlterCollectionSchemaDropKeepsOriginalStructSubField(t *testing.T) {
	coll := rootStructSubFieldTestCollection(true)
	field := &schemapb.FieldSchema{
		Name: "items[added]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
		ElementNullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
	}
	plan := &schemautil.AlterSchemaAddPlan{Kind: schemautil.AlterSchemaAddStructSubField, StructPath: "items", Field: field}
	require.NoError(t, prepareAlterSchemaAddStructSubField(coll, plan))
	schema, properties, err := buildAlterSchemaAddSchema(coll, plan)
	require.NoError(t, err)
	require.NoError(t, validateSchemaEvolution(coll, schema))
	subFields := schema.GetStructArrayFields()[0].GetFields()
	require.False(t, schemautil.IsAddedStructSubField(subFields[0]))
	require.True(t, schemautil.IsAddedStructSubField(subFields[1]))

	afterAdd := coll.Clone()
	afterAdd.SchemaVersion = schema.GetVersion()
	afterAdd.Properties = properties
	afterAdd.StructArrayFields[0].Fields = append(afterAdd.StructArrayFields[0].Fields, model.CloneField(subFields[1]))

	// Dropping the original sub-field passes the drop builder, which only
	// rejects the last sub-field, and is then rejected by schema evolution.
	dropped, _, _, err := buildSchemaForDropField(afterAdd, "items[old]", 0)
	require.NoError(t, err)
	err = validateSchemaEvolution(afterAdd, dropped)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, `cannot drop sub-field "items[old]" of struct field "items"`)

	// Dropping the added sub-field keeps the original one.
	dropped, _, _, err = buildSchemaForDropField(afterAdd, "items[added]", 0)
	require.NoError(t, err)
	require.NoError(t, validateSchemaEvolution(afterAdd, dropped))

	// Dropping the whole struct is always allowed.
	dropped, _, _, err = buildSchemaForDropField(afterAdd, "items", 0)
	require.NoError(t, err)
	require.NoError(t, validateSchemaEvolution(afterAdd, dropped))
}

// Users cannot supply the internal origin marker when they create a
// collection, add a field, a struct or a struct sub-field, or alter a field.
func TestRootCoordRejectsStructSubFieldOriginMarker(t *testing.T) {
	marked := func(field *schemapb.FieldSchema) *schemapb.FieldSchema {
		field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.StructSubFieldAddedKey, Value: "true"})
		return field
	}

	err := checkFieldSchema([]*schemapb.FieldSchema{marked(&schemapb.FieldSchema{Name: "f", DataType: schemapb.DataType_Int64})})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "is reserved")

	structs := []*schemapb.StructArrayFieldSchema{newRootAddStructFieldSchema("profile")}
	require.NoError(t, rejectInternalStructSubFieldParams(structs))
	marked(structs[0].Fields[0])
	require.ErrorIs(t, rejectInternalStructSubFieldParams(structs), merr.ErrParameterInvalid)

	field := marked(&schemapb.FieldSchema{
		Name: "items[added]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
		ElementNullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
	})
	plan := &schemautil.AlterSchemaAddPlan{Kind: schemautil.AlterSchemaAddStructSubField, StructPath: "items", Field: field}
	err = prepareAlterSchemaAddStructSubField(rootStructSubFieldTestCollection(true), plan)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "is reserved")
}

func TestAlterCollectionV2AckCallbackCascadesDroppedStructSubFieldIndex(t *testing.T) {
	// Install the real callback dispatch and WAL control channel used by the
	// inline index cascade, then capture the synthetic DropIndex callback.
	initStreamingSystemAndCore(t)
	registry.ResetRegistration()
	published := false
	var droppedIndexIDs []int64
	registry.RegisterDropIndexV2AckCallback(func(ctx context.Context, result message.BroadcastResultDropIndexMessageV2) error {
		require.True(t, published, "schema publication must precede index cleanup")
		droppedIndexIDs = append(droppedIndexIDs, result.Message.Header().IndexIds...)
		return nil
	})

	// The schema callback reads the published version before preparing the
	// target. Keep the real unloaded-collection preparation path from the fixture.
	meta := &MetaTable{}
	read := mockey.Mock((*MetaTable).GetCollectionByIDWithMaxTs).Return(&model.Collection{
		CollectionID: 1, Name: "test", SchemaVersion: 1, UpdateTimestamp: 50,
	}, nil).Build()
	defer read.UnPatch()
	publish := mockey.Mock((*MetaTable).AlterCollection).To(func(_ *MetaTable, _ context.Context, result message.BroadcastResultAlterCollectionMessageV2) error {
		require.EqualValues(t, 2, result.Message.MustBody().GetUpdates().GetSchema().GetVersion())
		published = true
		return nil
	}).Build()
	defer publish.UnPatch()
	mixc := &imocks.MixCoord{}
	describe := mockey.Mock((*imocks.MixCoord).DescribeIndex).Return(&indexpb.DescribeIndexResponse{
		Status: merr.Success(),
		IndexInfos: []*indexpb.IndexInfo{
			{FieldID: 104, IndexID: 201, IndexName: "items_middle_idx"},
			{FieldID: 200, IndexID: 202, IndexName: "other_idx"},
		},
	}, nil).Build()
	defer describe.UnPatch()
	core := newTestCore(withMeta(meta), withMixCoord(mixc), withBroker(newValidMockBroker()))
	controlChannel := funcutil.GetControlChannel("test")
	raw := message.NewAlterCollectionMessageBuilderV2().
		WithHeader(&messagespb.AlterCollectionMessageHeader{
			CollectionId:     1,
			UpdateMask:       &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionSchema}},
			CacheExpirations: &messagespb.CacheExpirations{},
			DroppedFieldIds:  []int64{104},
		}).
		WithBody(&messagespb.AlterCollectionMessageBody{
			Updates: &messagespb.AlterCollectionMessageUpdates{
				Schema: &schemapb.CollectionSchema{Name: "test", Version: 2},
			},
		}).
		WithBroadcast([]string{controlChannel}).
		MustBuildBroadcast()
	cb := &DDLCallback{Core: core}
	require.NoError(t, cb.alterCollectionV2AckCallback(context.Background(), message.BroadcastResultAlterCollectionMessageV2{
		Message: message.MustAsBroadcastAlterCollectionMessageV2(raw),
		Results: map[string]*message.AppendResult{controlChannel: {TimeTick: 100}},
	}))
	require.Equal(t, 1, describe.Times())
	require.Equal(t, []int64{201}, droppedIndexIDs)
}

func TestDDLCallbacksOrdinaryExternalAddStructSubField(t *testing.T) {
	core := initStreamingSystemAndCore(t)
	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	name := "externalStruct" + funcutil.RandomString(10)
	status, err := core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{DbName: dbName})
	require.NoError(t, merr.CheckRPCCall(status, err))
	profileStruct := newRootAddStructFieldSchema("profile")
	profileStruct.ExternalField = "source"
	schema := &schemapb.CollectionSchema{
		Name:           name,
		ExternalSource: "s3://bucket/data", ExternalSpec: `{"format":"parquet","extfs":{"anonymous":"true","region":"us-east-1","cloud_provider":"aws"}}`,
		StructArrayFields: []*schemapb.StructArrayFieldSchema{profileStruct},
	}
	for _, field := range schema.StructArrayFields[0].Fields {
		field.Nullable = true
	}
	encoded, err := proto.Marshal(schema)
	require.NoError(t, err)
	status, err = core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{DbName: dbName, CollectionName: name, Schema: encoded})
	require.NoError(t, merr.CheckRPCCall(status, err))
	before, err := core.meta.GetCollectionByName(ctx, dbName, name, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	beforeCount := len(before.StructArrayFields[0].Fields)
	field := &schemapb.FieldSchema{
		ExternalField: "new_scalar", Name: "profile[new_scalar]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
		ElementNullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
	}
	response, err := core.AlterCollectionSchema(ctx, buildAlterSchemaAddFieldSchemaReq(dbName, name, field, false))
	require.NoError(t, merr.CheckRPCCall(response.GetAlterStatus(), err))
	after, err := core.meta.GetCollectionByName(ctx, dbName, name, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	children := after.ToCollectionSchemaPB().GetStructArrayFields()[0].GetFields()
	require.Len(t, children, beforeCount+1)
	added := children[beforeCount]
	require.Equal(t, "source[new_scalar]", added.GetExternalField())
	require.Greater(t, added.GetFieldID(), children[beforeCount-1].GetFieldID())
	require.True(t, schemautil.IsAddedStructSubField(added))
}
