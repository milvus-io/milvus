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
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/metastore/model"
	mockrootcoord "github.com/milvus-io/milvus/internal/rootcoord/mocks"
	"github.com/milvus-io/milvus/internal/util/analyzer"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	builtin "github.com/milvus-io/milvus/pkg/v3/util/analyzer"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestBuiltinAnalyzerPersistence(t *testing.T) {
	paramtable.Init()
	const raw = `{"type":"standard","stop_words":["cat"]}`
	const pinned = `{"tokenizer":"standard","filter":["lowercase",{"type":"stop","stop_words":["cat"]}]}`
	schema := &schemapb.CollectionSchema{
		Name: "docs",
		Properties: []*commonpb.KeyValuePair{
			{Key: common.ConsistencyLevel, Value: "Strong"},
			{Key: common.MaxFieldIDKey, Value: "100"},
		},
		Fields: []*schemapb.FieldSchema{{
			FieldID: 100, Name: "body", DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.EnableAnalyzerKey, Value: "true"}, {Key: common.AnalyzerParamKey, Value: raw}},
		}},
	}
	candidate := proto.Clone(schema).(*schemapb.CollectionSchema)
	require.NoError(t, builtin.ExpandFields(candidate.Fields...))
	infos, err := collectAnalyzerInfos(candidate, false)
	require.NoError(t, err)
	require.Len(t, infos, 1)
	require.JSONEq(t, pinned, infos[0].Params)
	require.Equal(t, infos[0].Params, candidate.Fields[0].TypeParams[1].Value)

	meta := mockrootcoord.NewIMetaTable(t)
	task := &createCollectionTask{
		Core: &Core{meta: meta}, Req: &milvuspb.CreateCollectionRequest{CollectionName: schema.Name},
		header: &message.CreateCollectionMessageHeader{}, body: &message.CreateCollectionRequest{CollectionSchema: candidate},
	}
	stored := newCollectionModel(task.header, task.body, 0)
	meta.EXPECT().DescribeAlias(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return("", merr.ErrCollectionNotFound)
	meta.EXPECT().GetCollectionByName(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(stored, nil)
	for _, previous := range []string{pinned, raw} {
		stored.Fields[0].TypeParams[1].Value = previous
		task.body.CollectionSchema = proto.Clone(schema).(*schemapb.CollectionSchema)
		require.NoError(t, builtin.ExpandFields(task.body.CollectionSchema.Fields...))
		require.ErrorIs(t, task.validateIfCollectionExists(t.Context()), errIgnoredCreateCollection)
		req := &milvuspb.AlterCollectionFieldRequest{FieldName: "body", Properties: []*commonpb.KeyValuePair{{Key: common.AnalyzerParamKey, Value: raw}}}
		require.NoError(t, builtin.ExpandParams(req.Properties))
		_, err = buildAlterCollectionFieldSchema(stored, req)
		require.ErrorIs(t, err, errIgnoredAlterCollection)
		req.Properties[0].Value = `{"type":"chinese"}`
		require.NoError(t, builtin.ExpandParams(req.Properties))
		updated, err := buildAlterCollectionFieldSchema(stored, req)
		require.NoError(t, err)
		value, _ := common.GetStringValue(updated.Fields[0].TypeParams, common.AnalyzerParamKey)
		require.JSONEq(t, `{"tokenizer":"jieba","filter":["cnalphanumonly"]}`, value)
		require.Equal(t, previous, stored.Fields[0].TypeParams[1].Value)
	}
	task.body.CollectionSchema.Fields[0].TypeParams[1].Value = `{"type":"standard"}`
	require.ErrorIs(t, task.validateIfCollectionExists(t.Context()), merr.ErrParameterInvalid)

	stored.ExternalSource = "s3://bucket/snapshot-a.json"
	stored.ExternalSpec = `{"format":"milvus-table","snapshot_id":42}`
	task.body.CollectionSchema = proto.Clone(candidate).(*schemapb.CollectionSchema)
	task.body.CollectionSchema.Fields[0].TypeParams[1].Value = pinned
	task.body.CollectionSchema.ExternalSource = "s3://bucket/snapshot-b.json"
	task.body.CollectionSchema.ExternalSpec = stored.ExternalSpec
	require.ErrorIs(t, task.validateIfCollectionExists(t.Context()), merr.ErrParameterInvalid)
	task.body.CollectionSchema.ExternalSource = stored.ExternalSource
	task.body.CollectionSchema.ExternalSpec = `{"format":"milvus-table","snapshot_id":43}`
	require.ErrorIs(t, task.validateIfCollectionExists(t.Context()), merr.ErrParameterInvalid)
	task.body.CollectionSchema.ExternalSpec = `{ "snapshot_id": "42", "format": "milvus-table" }`
	require.ErrorIs(t, task.validateIfCollectionExists(t.Context()), errIgnoredCreateCollection)
	task.body.CollectionSchema.ExternalSpec = stored.ExternalSpec
	require.ErrorIs(t, task.validateIfCollectionExists(t.Context()), errIgnoredCreateCollection)
	stored.ExternalSpec = `{"format":"milvus-table","Cloud_Extra":{"id":9007199254740993,"name":"a"}}`
	task.body.CollectionSchema.ExternalSpec = `{"format":"milvus-table","cloud_extra":{"name":"a","id":9007199254740993}}`
	require.ErrorIs(t, task.validateIfCollectionExists(t.Context()), errIgnoredCreateCollection)
	task.body.CollectionSchema.ExternalSpec = `{"format":"milvus-table","cloud_extra":{"name":"a","id":9007199254740992}}`
	require.ErrorIs(t, task.validateIfCollectionExists(t.Context()), merr.ErrParameterInvalid)
	task.body.CollectionSchema.ExternalSpec = `{"format":"milvus-table","cloud_extra":{"Name":"a","id":9007199254740993}}`
	require.ErrorIs(t, task.validateIfCollectionExists(t.Context()), merr.ErrParameterInvalid)
}

func TestCollectAnalyzerInfosMultiAnalyzerAdmission(t *testing.T) {
	paramtable.Init()
	const valid = `{"by_field":"lang","analyzers":{"default":{"type":"standard"}}}`
	for _, tc := range []struct {
		name     string
		params   string
		dataType schemapb.DataType
		child    bool
		marked   bool
		analyzer bool
		match    bool
		bm25     bool
		scalar   bool
		want     string
	}{
		{name: "struct child valid JSON", params: valid, child: true, analyzer: true, marked: true, want: "top-level"},
		{name: "unmarked struct child malformed JSON", params: "{", child: true, want: "top-level"},
		{name: "struct child empty value", child: true, marked: true, want: "top-level"},
		{name: "struct child shares a name with the BM25 input", params: valid, child: true, marked: true, analyzer: true, bm25: true, want: "top-level"},
		{name: "match without BM25", params: valid, analyzer: true, match: true, want: "only support for bm25"},
		{name: "match without analyzer", match: true, want: "only support for bm25"},
		{name: "BM25 with match", params: valid, analyzer: true, match: true, bm25: true, want: "only support for bm25"},
		{name: "BM25 with match and empty config", analyzer: true, match: true, bm25: true, want: "only support for bm25"},
		{name: "BM25 with match and malformed config", params: "{", analyzer: true, match: true, bm25: true, want: "only support for bm25"},
		{name: "unsupported numeric field", params: valid, dataType: schemapb.DataType_Int64, want: "VARCHAR/TEXT"},
		{name: "unsupported legacy String field", dataType: schemapb.DataType_String, want: "VARCHAR/TEXT"},
		{name: "scalar and named conflict with BM25", params: valid, analyzer: true, bm25: true, scalar: true, want: "analyzer params should be none"},
		{name: "valid BM25", params: valid, analyzer: true, bm25: true},
		{name: "BM25 alias with lone surrogate", params: `{"by_field":"lang","alias":{"\ud800":"default"},"analyzers":{"default":{"type":"standard"}}}`, analyzer: true, bm25: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataType := tc.dataType
			if dataType == schemapb.DataType_None {
				dataType = schemapb.DataType_VarChar
			}
			field := &schemapb.FieldSchema{
				Name: "body", DataType: dataType,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.EnableAnalyzerKey, Value: strconv.FormatBool(tc.analyzer)},
					{Key: common.EnableMatchKey, Value: strconv.FormatBool(tc.match)},
					{Key: common.MultiAnalyzerParamKey, Value: tc.params},
				},
			}
			if tc.scalar {
				field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.AnalyzerParamKey, Value: `{"type":"standard"}`})
			}

			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{Name: "lang", DataType: schemapb.DataType_VarChar}}}
			if !tc.child || tc.bm25 {
				schema.Fields = append(schema.Fields, proto.Clone(field).(*schemapb.FieldSchema))
			}
			if tc.child {
				field.DataType = schemapb.DataType_Array
				field.ElementType = schemapb.DataType_VarChar
				if tc.marked {
					field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: "true"})
				}
				schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{Name: "items", Fields: []*schemapb.FieldSchema{field}}}
			}
			if tc.bm25 {
				schema.Functions = []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25, InputFieldNames: []string{field.GetName()}}}
			}
			require.NoError(t, builtin.ExpandFields(schema.GetFields()...))
			infos, err := collectAnalyzerInfos(schema, false)
			if tc.want != "" {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, tc.want)
				require.Nil(t, infos)
				return
			}
			require.NoError(t, err)
			require.Len(t, infos, 1)
			require.Equal(t, field.GetName(), infos[0].GetField())
			require.Equal(t, "default", infos[0].GetName())
			require.JSONEq(t, `{"tokenizer":"standard","filter":["lowercase"]}`, infos[0].GetParams())
		})
	}
}

func TestDormantMultiAnalyzerDefinitions(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name   string
		params string
	}{
		{name: "valid", params: ` { "by_field": "lang", "analyzers": { "default": {"type":"standard"} } } `},
		{name: "malformed", params: "{invalid"},
		{name: "empty"},
	} {
		for _, enabled := range []bool{false, true} {
			t.Run(tc.name+"/enabled="+strconv.FormatBool(enabled), func(t *testing.T) {
				for _, dataType := range []schemapb.DataType{schemapb.DataType_VarChar, schemapb.DataType_Text} {
					field := &schemapb.FieldSchema{
						Name: "body", DataType: dataType,
						TypeParams: []*commonpb.KeyValuePair{
							{Key: common.EnableAnalyzerKey, Value: strconv.FormatBool(enabled)},
							{Key: common.MultiAnalyzerParamKey, Value: tc.params},
						},
					}
					schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
					core := &Core{}
					task := &createCollectionTask{Core: core}
					// With no streaming or resource client configured, only dormant definitions can pass.
					require.NoError(t, builtin.ExpandFields(schema.Fields...))
					require.NoError(t, task.admitCollectionAnalyzers(context.Background(), schema))
					require.Empty(t, schema.GetFileResourceIds())
					if tc.name == "valid" {
						require.JSONEq(t, `{"by_field":"lang","analyzers":{"default":{"tokenizer":"standard","filter":["lowercase"]}}}`, field.TypeParams[1].Value)
					} else {
						require.Equal(t, tc.params, field.TypeParams[1].Value)
					}
					before := proto.Clone(field)
					ids, err := core.rebuildSchemaAnalyzers(context.Background(), &model.Collection{}, schema)
					require.NoError(t, err)
					require.Empty(t, ids)
					require.True(t, proto.Equal(before, field))
				}
			})
		}
	}
}

func TestDormantScalarAnalyzerDuplicateCreateComparison(t *testing.T) {
	for _, stored := range []string{`{"type":"standard"}`, `{"filter":["lowercase"],"tokenizer":"standard"}`} {
		previous := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
			Name: "body", DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.AnalyzerParamKey, Value: stored}},
		}}}
		retry := proto.Clone(previous).(*schemapb.CollectionSchema)
		retry.Fields[0].TypeParams[0].Value = `{"tokenizer":"standard","filter":["lowercase"]}`
		require.NoError(t, resolveSchemaAnalyzerPaths(retry, previous))
		require.True(t, proto.Equal(previous, retry))
		retry.Fields[0].TypeParams[0].Value = `{"tokenizer":"standard","filter":["uppercase"]}`
		require.NoError(t, resolveSchemaAnalyzerPaths(retry, previous))
		require.False(t, proto.Equal(previous, retry))
	}
}

func TestDormantMultiAnalyzerDuplicateCreateComparison(t *testing.T) {
	paramtable.Init()
	const stored = `{"by_field":"lang","analyzers":{"default":{"type":"standard"}}}`
	const equivalent = ` { "analyzers": { "default":{"type":"standard"} }, "by_field":"lang" } `
	for _, enabled := range []bool{false, true} {
		t.Run("enabled="+strconv.FormatBool(enabled), func(t *testing.T) {
			field := &model.Field{
				Name: "body", DataType: schemapb.DataType_VarChar,
				TypeParams: common.NewKeyValuePairs(map[string]string{
					common.EnableAnalyzerKey: strconv.FormatBool(enabled), common.MultiAnalyzerParamKey: stored,
				}),
			}
			coll := &model.Collection{Fields: []*model.Field{field}}
			schema := coll.ToCollectionSchemaPB()
			setDefinition := func(schema *schemapb.CollectionSchema, value string) {
				for _, kv := range schema.Fields[0].TypeParams {
					if kv.GetKey() == common.MultiAnalyzerParamKey {
						kv.Value = value
					}
				}
			}
			for _, tc := range []struct{ updated, compared string }{
				{updated: equivalent, compared: stored},
				{updated: `{"by_field":"another"}`, compared: `{"by_field":"another"}`},
				{updated: "{invalid", compared: "{invalid"},
			} {
				setDefinition(schema, tc.updated)
				require.NoError(t, resolveSchemaAnalyzerPaths(schema, coll.ToCollectionSchemaPB()))
				got, present := common.GetStringValue(schema.Fields[0].TypeParams, common.MultiAnalyzerParamKey)
				require.True(t, present)
				require.Equal(t, tc.compared, got)
			}
			_, err := buildAlterCollectionFieldSchema(coll, &milvuspb.AlterCollectionFieldRequest{
				FieldName: field.Name, Properties: []*commonpb.KeyValuePair{{Key: common.MultiAnalyzerParamKey, Value: equivalent}},
			})
			require.ErrorIs(t, err, errIgnoredAlterCollection)

			setDefinition(schema, equivalent)
			ids, err := (&Core{}).rebuildSchemaAnalyzers(context.Background(), coll, schema)
			require.NoError(t, err)
			require.Empty(t, ids)
			got, present := common.GetStringValue(schema.Fields[0].TypeParams, common.MultiAnalyzerParamKey)
			require.True(t, present)
			require.Equal(t, equivalent, got)
		})
	}
}

func TestRebuildPrefersMultiAnalyzerMatchRejection(t *testing.T) {
	paramtable.Init()
	for _, definition := range []string{"", "{invalid"} {
		field := &model.Field{
			Name: "body", DataType: schemapb.DataType_VarChar,
			TypeParams: common.NewKeyValuePairs(map[string]string{
				common.EnableAnalyzerKey: "true", common.EnableMatchKey: "true", common.MultiAnalyzerParamKey: definition,
			}),
		}
		coll := &model.Collection{Fields: []*model.Field{field}}
		schema := coll.ToCollectionSchemaPB()
		schema.Functions = []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"body"}}}
		ids, err := (&Core{}).rebuildSchemaAnalyzers(context.Background(), coll, schema)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "only support for bm25")
		require.Empty(t, ids)
	}
}

func TestAdmitCollectionAnalyzersSnapshotMultiAnalyzerAdmission(t *testing.T) {
	for _, tc := range []struct {
		name            string
		fromSnapshot    bool
		preserveFieldID bool
		marked          bool
		want            string
	}{
		{name: "external snapshot keeps unmarked child inactive", fromSnapshot: true, preserveFieldID: true},
		{name: "public create rejects the same child", want: "top-level"},
		{name: "public create with preserved IDs rejects the same child", preserveFieldID: true, want: "top-level"},
		{name: "external snapshot rejects active child", fromSnapshot: true, preserveFieldID: true, marked: true, want: "top-level"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			child := &schemapb.FieldSchema{
				Name: "items[body]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.EnableAnalyzerKey, Value: "true"},
					{Key: common.MultiAnalyzerParamKey, Value: "{invalid"},
				},
			}
			if tc.marked {
				child.TypeParams = append(child.TypeParams, &commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: "true"})
			}
			schema := &schemapb.CollectionSchema{
				StructArrayFields: []*schemapb.StructArrayFieldSchema{{Name: "items", Fields: []*schemapb.FieldSchema{child}}},
			}
			task := &createCollectionTask{Core: &Core{}, fromSnapshot: tc.fromSnapshot, preserveFieldID: tc.preserveFieldID}
			before := proto.Clone(child)
			err := task.admitCollectionAnalyzers(context.Background(), schema)
			if tc.want != "" {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, tc.want)
			} else {
				require.NoError(t, err)
			}
			require.True(t, proto.Equal(before, child))
		})
	}
}

func TestRebuildSchemaAnalyzersMultiAnalyzerAdmissionForNewStructChild(t *testing.T) {
	paramtable.Init()
	sibling := &schemapb.FieldSchema{FieldID: 101, Name: "items[id]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	child := &schemapb.FieldSchema{
		FieldID:     102,
		Name:        "items[body]",
		DataType:    schemapb.DataType_Array,
		ElementType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.EnableAnalyzerKey, Value: "true"},
			{Key: common.ArrayTextMatchKey, Value: "true"},
			{Key: common.MultiAnalyzerParamKey, Value: "{invalid"},
		},
	}
	structSchema := &schemapb.StructArrayFieldSchema{FieldID: 100, Name: "items", Fields: []*schemapb.FieldSchema{sibling}}
	coll := &model.Collection{
		Fields:            []*model.Field{{FieldID: 104, Name: child.GetName(), DataType: schemapb.DataType_VarChar}},
		StructArrayFields: model.UnmarshalStructArrayFieldModels([]*schemapb.StructArrayFieldSchema{structSchema}),
	}
	core := &Core{}
	target := coll.ToCollectionSchemaPB()
	target.StructArrayFields[0].Fields = append(target.StructArrayFields[0].Fields, child)
	_, err := core.rebuildSchemaAnalyzers(context.Background(), coll, target)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "top-level")

	coll.StructArrayFields = model.UnmarshalStructArrayFieldModels(target.GetStructArrayFields())
	target = coll.ToCollectionSchemaPB()
	target.Fields = append(target.Fields, &schemapb.FieldSchema{FieldID: 103, Name: "unrelated", DataType: schemapb.DataType_Int64})
	_, err = core.rebuildSchemaAnalyzers(context.Background(), coll, target)
	require.NoError(t, err)
	require.True(t, proto.Equal(child, target.StructArrayFields[0].Fields[1]))
}

// Resource-lifecycle tests replace only native validation; reservation and DDL
// publication continue through their real implementation.
func mockAnalyzerValidation(t *testing.T) func(func(context.Context, []*querypb.AnalyzerInfo) ([]int64, error)) {
	var validate func(context.Context, []*querypb.AnalyzerInfo) ([]int64, error)
	patch := mockey.Mock((*Core).validateAnalyzerInfos).To(func(_ *Core, ctx context.Context, changed, retained []*querypb.AnalyzerInfo, _ []*internalpb.FileResourceInfo) ([]int64, error) {
		infos := append(changed, retained...)
		if len(infos) == 0 {
			return nil, nil
		}
		return validate(ctx, infos)
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	return func(f func(context.Context, []*querypb.AnalyzerInfo) ([]int64, error)) { validate = f }
}

type validationWAL struct{ streaming.WALAccesser }

func (*validationWAL) AnalyzerClient() streaming.AnalyzerClient { panic("unpatched") }

type validationClient struct{ streaming.AnalyzerClient }

func (*validationClient) ValidateAnalyzer(context.Context, *streamingpb.StreamingNodeValidateAnalyzerRequest) (*streamingpb.StreamingNodeValidateAnalyzerResponse, error) {
	panic("unpatched")
}

func TestValidateAnalyzerInfosUsesStreaming(t *testing.T) {
	mockey.PatchConvey("validation does not require QN inventory or a collection", t, func() {
		const params = `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"remote","resource_name":"dictionary","file_name":"stop.txt"}}]}`
		wal := mockey.Mock(streaming.WAL).Return(&validationWAL{}).Build()
		mockey.Mock((*validationWAL).AnalyzerClient).Return(&validationClient{}).Build()
		var validationErr error
		mockey.Mock((*validationClient).ValidateAnalyzer).To(func(_ *validationClient, _ context.Context, req *streamingpb.StreamingNodeValidateAnalyzerRequest) (*streamingpb.StreamingNodeValidateAnalyzerResponse, error) {
			require.Len(t, req.AnalyzerInfos, 2)
			info := req.AnalyzerInfos[0]
			require.Equal(t, "body", info.Field)
			require.Equal(t, "english", info.Name)
			require.Equal(t, params, info.Params)
			require.False(t, info.PreviouslyAdmitted)
			require.True(t, req.AnalyzerInfos[1].PreviouslyAdmitted)
			require.Equal(t, "old", req.AnalyzerInfos[1].Name)
			require.Equal(t, []*internalpb.FileResourceInfo{{Name: "dictionary", Id: 11}}, req.AdmittedResources)
			if validationErr != nil {
				return nil, validationErr
			}
			return &streamingpb.StreamingNodeValidateAnalyzerResponse{ResourceIds: []int64{11}}, nil
		}).Build()
		core := &Core{} // No metadata access: SN resolves resource_name from the forwarded params.
		ids, err := core.validateAnalyzerInfos(context.Background(), nil, nil, nil)
		require.NoError(t, err)
		require.Empty(t, ids)
		require.Zero(t, wal.Times())
		infos := []*querypb.AnalyzerInfo{{Field: "body", Name: "english", Params: params}}
		retained := []*querypb.AnalyzerInfo{{Field: "body", Name: "old", Params: params}}
		bindings := []*internalpb.FileResourceInfo{{Name: "dictionary", Id: 11}}
		ids, err = core.validateAnalyzerInfos(context.Background(), infos, retained, bindings)
		require.NoError(t, err)
		require.Equal(t, []int64{11}, ids)
		validationErr = merr.ErrServiceUnavailable
		_, err = core.validateAnalyzerInfos(context.Background(), infos, retained, bindings)
		require.ErrorIs(t, err, validationErr)
	})
}

func TestAnalyzerAdmissionOnlyChecksChangedDefinitions(t *testing.T) {
	paramtable.Init()
	previous := `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"local","path":"/legacy/stop.txt"}}]}`
	field := &schemapb.FieldSchema{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
		{Key: "enable_analyzer", Value: "true"}, {Key: "analyzer_params", Value: previous},
	}}
	coll := &model.Collection{Fields: []*schemapb.FieldSchema{field}}
	core := &Core{}
	checked, rebuilt := 0, 0
	patch := mockey.Mock((*Core).validateAnalyzerInfos).To(func(_ *Core, _ context.Context, changed, retained []*querypb.AnalyzerInfo, _ []*internalpb.FileResourceInfo) ([]int64, error) {
		rebuilt += len(retained)
		if len(changed) == 0 {
			require.Len(t, retained, 1)
			require.Equal(t, previous, retained[0].Params)
			return nil, nil
		}
		checked += len(changed)
		if changed[0].Field == "dormant" {
			require.Equal(t, "default", changed[0].Name)
		} else {
			require.Equal(t, "text", changed[0].Field)
		}
		return nil, merr.WrapErrParameterInvalidMsg("outside current policy")
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	// A dormant invalid field must not block dropping another one.
	coll.Fields = append(coll.Fields, &model.Field{Name: "dormant", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
		{Key: "enable_analyzer", Value: "true"}, {Key: "multi_analyzer_params", Value: `{}`},
	}})
	schema := coll.ToCollectionSchemaPB()
	obsolete := model.CloneField(coll.Fields[1])
	obsolete.Name = "obsolete"
	coll.Fields = append(coll.Fields, obsolete)
	_, err := core.rebuildSchemaAnalyzers(context.Background(), coll, schema)
	require.NoError(t, err)
	require.Equal(t, 1, rebuilt)
	require.Zero(t, checked)
	require.Equal(t, previous, schema.Fields[0].TypeParams[1].Value)
	schema.Fields[1].TypeParams[1].Value = `{"by_field":"text","analyzers":{"default":{"tokenizer":"unknown"}}}`
	_, err = core.rebuildSchemaAnalyzers(context.Background(), coll, schema)
	require.NoError(t, err)
	require.Zero(t, checked)
	coll.Fields[1].TypeParams[1].Value = schema.Fields[1].TypeParams[1].Value
	schema.Functions = []*schemapb.FunctionSchema{{Name: "bm25", Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"dormant"}}}
	_, err = core.rebuildSchemaAnalyzers(context.Background(), coll, schema)
	require.Error(t, err)
	require.Equal(t, 1, checked)
	schema.Functions = nil
	schema.Fields[0].TypeParams[1].Value = `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"local","path":"/different/stop.txt"}}]}`
	_, err = core.rebuildSchemaAnalyzers(context.Background(), coll, schema)
	require.Error(t, err)
	require.Equal(t, 2, checked)
}

func TestAnalyzerPresetAdmissionChecksEffectivePaths(t *testing.T) {
	paramtable.Init()
	const raw = `{"tokenizer":{"type":"language_identifier","analyzers":{"default":{"type":"standard"}}},"filter":[{"type":"stop","stop_words_file":{"type":"local","path":"../words.txt"}}]}`
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
		Name: "body", DataType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.EnableAnalyzerKey, Value: "true"}, {Key: common.AnalyzerParamKey, Value: raw}},
	}}}
	require.NoError(t, builtin.ExpandFields(schema.Fields...))
	_, err := collectAnalyzerInfos(schema, false)
	require.ErrorContains(t, err, "invalid relative analyzer file path")
	require.ErrorContains(t, resolveSchemaAnalyzerPaths(schema, &schemapb.CollectionSchema{}), "invalid relative analyzer file path")
	_, err = (&Core{}).rebuildSchemaAnalyzers(t.Context(), &model.Collection{}, schema)
	require.ErrorContains(t, err, "invalid relative analyzer file path")
}

func TestAlterAnalyzerActivationUsesSubmittedPreset(t *testing.T) {
	paramtable.Init()
	coll := &model.Collection{
		Properties: []*commonpb.KeyValuePair{{Key: common.MaxFieldIDKey, Value: "100"}},
		Fields: []*model.Field{{
			FieldID: 100, Name: "body", DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.AnalyzerParamKey, Value: `{"type":"standard","tokenizer":{"type":"local","path":"./old"}}`}},
		}},
	}
	req := &milvuspb.AlterCollectionFieldRequest{FieldName: "body", Properties: []*commonpb.KeyValuePair{
		{Key: common.EnableAnalyzerKey, Value: "true"}, {Key: common.AnalyzerParamKey, Value: `{"type":"standard"}`},
	}}
	require.NoError(t, builtin.ExpandParams(req.Properties))
	updated, err := buildAlterCollectionFieldSchema(coll, req)
	require.NoError(t, err)
	value, _ := common.GetStringValue(updated.GetFields()[0].GetTypeParams(), common.AnalyzerParamKey)
	require.JSONEq(t, `{"tokenizer":"standard","filter":["lowercase"]}`, value)
}

func TestAlterMultiAnalyzerLeavesLegacyScalarUntouched(t *testing.T) {
	paramtable.Init()
	const raw = `{"tokenizer":{"type":"language_identifier","analyzers":{"default":{"type":"standard"}}},"filter":[{"type":"stop","stop_words_file":{"type":"local","path":"legacy.txt"}}]}`
	coll := &model.Collection{
		Properties: []*commonpb.KeyValuePair{{Key: common.MaxFieldIDKey, Value: "100"}},
		Fields: []*model.Field{{
			FieldID: 100, Name: "body", DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.EnableAnalyzerKey, Value: "true"}, {Key: common.AnalyzerParamKey, Value: raw}},
		}},
	}
	_, err := buildAlterCollectionFieldSchema(coll, &milvuspb.AlterCollectionFieldRequest{FieldName: "body", DeleteKeys: []string{common.MultiAnalyzerParamKey}})
	require.ErrorIs(t, err, errIgnoredAlterCollection)
	updated, err := buildAlterCollectionFieldSchema(coll, &milvuspb.AlterCollectionFieldRequest{FieldName: "body", Properties: []*commonpb.KeyValuePair{
		{Key: common.MultiAnalyzerParamKey, Value: `{"by_field":"lang","analyzers":{"default":{"type":"thai"}}}`},
	}})
	require.NoError(t, err)
	value, _ := common.GetStringValue(updated.GetFields()[0].GetTypeParams(), common.AnalyzerParamKey)
	require.Equal(t, raw, value)
}

func TestDuplicateCreateMultiAnalyzerInvalidAlias(t *testing.T) {
	const stored = `{"by_field":"lang","alias":{"a":"default","x":"\ud800"},"analyzers":{"default":{"filter":["lowercase"],"tokenizer":"standard"}}}`
	const retry = `{"alias":{"x":"\ud800","\u0061":"\u0064efault"},"by_field":"l\u0061ng","analyzers":{"default":{"type":"standard"}}}`
	old := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
		Name: "body", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.MultiAnalyzerParamKey, Value: stored}, {Key: common.EnableAnalyzerKey, Value: "true"}},
	}}}
	for _, active := range []bool{false, true} {
		if active {
			old.Functions = []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"body"}}}
		}
		candidate := proto.Clone(old).(*schemapb.CollectionSchema)
		candidate.Fields[0].TypeParams[0].Value = retry
		require.NoError(t, builtin.ExpandFields(candidate.Fields...))
		require.NoError(t, resolveSchemaAnalyzerPaths(candidate, old))
		require.True(t, proto.Equal(old, candidate))
	}
}

func TestDuplicateCreateAnalyzerPresetWithRelativePath(t *testing.T) {
	paramtable.Init()
	const children = `"analyzers":{"default":{"type":"english"},"custom":{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"local","path":"words.txt"}}]}}`
	for _, tc := range []struct{ key, raw string }{
		{common.AnalyzerParamKey, `{"tokenizer":{"type":"language_identifier",` + children + `}}`},
		{common.MultiAnalyzerParamKey, `{"by_field":"lang",` + children + `}`},
	} {
		t.Run(tc.key, func(t *testing.T) {
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
				Name: "body", DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.EnableAnalyzerKey, Value: "true"}, {Key: tc.key, Value: tc.raw}},
			}}}
			if tc.key == common.MultiAnalyzerParamKey {
				schema.Functions = []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"body"}}}
			}
			stored := proto.Clone(schema).(*schemapb.CollectionSchema)
			require.NoError(t, resolveFieldAnalyzerPaths(stored, stored.Fields[0], nil, nil))
			require.Contains(t, stored.Fields[0].TypeParams[1].Value, "/words.txt")
			for _, legacy := range []bool{true, false} {
				if !legacy {
					require.NoError(t, builtin.ExpandFields(stored.Fields...))
				}
				retry := proto.Clone(schema).(*schemapb.CollectionSchema)
				require.NoError(t, builtin.ExpandFields(retry.Fields...))
				require.NoError(t, resolveSchemaAnalyzerPaths(retry, stored))
				require.True(t, proto.Equal(stored, retry))
				if tc.key == common.AnalyzerParamKey {
					coll := &model.Collection{Fields: stored.Fields}
					req := &milvuspb.AlterCollectionFieldRequest{FieldName: "body", Properties: []*commonpb.KeyValuePair{{Key: tc.key, Value: tc.raw}}}
					_, err := buildAlterCollectionFieldSchema(coll, req)
					require.ErrorIs(t, err, errIgnoredAlterCollection)
				}
				retry.Fields[0].TypeParams[1].Value = strings.Replace(tc.raw, "english", "chinese", 1)
				require.NoError(t, builtin.ExpandFields(retry.Fields...))
				require.NoError(t, resolveSchemaAnalyzerPaths(retry, stored))
				require.False(t, proto.Equal(stored, retry))
			}
		})
	}
}

func TestResolveMultiAnalyzerPreservesUnchangedLegacyRelativePath(t *testing.T) {
	paramtable.Init()
	field := func(value string) *schemapb.FieldSchema {
		return &schemapb.FieldSchema{Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
			{Key: "enable_analyzer", Value: "true"}, {Key: "multi_analyzer_params", Value: value},
		}}
	}
	old := `{"analyzers":{"default":{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"local","path":"legacy.txt"}}]}}}`
	changed := `{"analyzers":{"default":{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"local","path":"legacy.txt"}}]},"new":{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"local","path":"new.txt"}}]}}}`
	previous := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field(old)}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field(changed)}}
	require.NoError(t, resolveSchemaAnalyzerPaths(schema, previous))
	require.Equal(t, changed, schema.Fields[0].TypeParams[1].Value)
	bm25 := []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"text"}}}
	schema.Functions = bm25
	require.NoError(t, resolveSchemaAnalyzerPaths(schema, previous))
	require.Contains(t, schema.Fields[0].TypeParams[1].Value, "/legacy.txt")
	previous.Functions = bm25
	schema.Fields[0] = field(changed)
	require.NoError(t, resolveSchemaAnalyzerPaths(schema, previous))
	result := schema.Fields[0].TypeParams[1].Value
	require.Contains(t, result, `"path":"legacy.txt"`)
	require.NotContains(t, result, `"path":"new.txt"`)
	require.Contains(t, result, "/new.txt")
	require.False(t, sameJSONParams(`{"tokenizer":"standard"} trailing`, `{"tokenizer":"standard"}`))
	require.False(t, sameJSONParams(`{"alias":{"en":"\ud800"}}`, `{"alias":{"en":"\ufffd"}}`))
}

func TestMinHashAnalyzerAdmissionWithoutEnableAnalyzer(t *testing.T) {
	paramtable.Init()
	field := &schemapb.FieldSchema{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
		{Key: "analyzer_params", Value: `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"local","path":"dict.txt"}}]}`},
	}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}, Functions: []*schemapb.FunctionSchema{
		{Name: "minhash", Type: schemapb.FunctionType_MinHash, InputFieldNames: []string{"text"}, InputFieldIds: []int64{999}},
	}}
	calls := 0
	mockAnalyzerValidation(t)(func(_ context.Context, infos []*querypb.AnalyzerInfo) ([]int64, error) {
		calls++
		require.Len(t, infos, 1)
		require.Contains(t, infos[0].Params, "/dict.txt")
		return nil, merr.WrapErrParameterInvalidMsg("rejected by admission")
	})
	core := &Core{}
	_, err := core.validateSchemaAnalyzerFileResources(context.Background(), schema, false)
	require.NoError(t, err)
	require.Zero(t, calls)
	require.NoError(t, (&createCollectionTask{}).assignFieldAndFunctionID(schema))
	_, err = core.validateSchemaAnalyzerFileResources(context.Background(), schema, false)
	require.Error(t, err)
	require.Equal(t, 1, calls)
	// Adding a MinHash function makes a previously unused definition subject to admission.
	old := &model.Collection{Fields: []*schemapb.FieldSchema{field}}
	_, err = core.rebuildSchemaAnalyzers(context.Background(), old, schema)
	require.Error(t, err)
	require.Equal(t, 2, calls)
}

func TestAnalyzerRetentionIgnoresUnconsumedResourceCandidates(t *testing.T) {
	paramtable.Init()
	field := &schemapb.FieldSchema{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
		{Key: "enable_analyzer", Value: "true"},
		{Key: "analyzer_params", Value: `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"remote","resource_name":"dictionary","file_name":"stop.txt"}}],"unused":{"type":"remote","resource_name":"unused"}}`},
		{Key: "multi_analyzer_params", Value: `{}`},
	}}
	coll := &model.Collection{Fields: []*schemapb.FieldSchema{field}}
	meta := mockrootcoord.NewIMetaTable(t)
	dictionary := &internalpb.FileResourceInfo{Id: 7, Name: "dictionary"}
	unused := &internalpb.FileResourceInfo{Id: 8, Name: "unused"}
	meta.EXPECT().FindFileResource(mock.Anything, "unused").Return(unused)
	meta.EXPECT().FindFileResource(mock.Anything, "dictionary").Return(dictionary)
	core := &Core{meta: meta}
	wantBindings := []*internalpb.FileResourceInfo{dictionary, unused}
	patch := mockey.Mock((*Core).validateAnalyzerInfos).To(func(_ *Core, _ context.Context, changed, retained []*querypb.AnalyzerInfo, bindings []*internalpb.FileResourceInfo) ([]int64, error) {
		require.Empty(t, changed)
		require.Len(t, retained, 1)
		require.Equal(t, field.TypeParams[1].Value, retained[0].Params)
		require.ElementsMatch(t, wantBindings, bindings)
		return []int64{7}, nil
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	target := coll.ToCollectionSchemaPB()
	// Removing the last consumer of "unused" releases it even though another definition mentions it.
	coll.Fields = append(coll.Fields, &model.Field{Name: "removed", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
		{Key: "enable_analyzer", Value: "true"},
		{Key: "analyzer_params", Value: `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"remote","resource_name":"unused","file_name":"words.txt"}}]}`},
	}})
	check := func(recorded ...int64) {
		t.Helper()
		coll.FileResourceIds = recorded
		ids, err := core.rebuildSchemaAnalyzers(context.Background(), coll, target)
		require.NoError(t, err)
		require.Equal(t, []int64{7}, ids)
	}
	check()
	check(7, 8)
	// A pre-upgrade collection can have recorded only the removed field's ID.
	meta.EXPECT().GetFileResources(mock.Anything, int64(8)).Return([]*internalpb.FileResourceInfo{unused}, nil).Once()
	check(8)
	// A dangling old ID does not block dropping it or bind a replacement by name.
	wantBindings = []*internalpb.FileResourceInfo{dictionary}
	meta.EXPECT().GetFileResources(mock.Anything, int64(7), int64(99)).Return(nil, merr.ErrServiceInternal).Once()
	check(7, 99)
}

func TestAnalyzerAdmissionOnlyExemptsStoredSnapshots(t *testing.T) {
	paramtable.Init()
	const params = `{"tokenizer":{"type":"language_identifier","analyzers":{"default":{"type":"standard"}}},"filter":[{"type":"stop","stop_words_file":{"type":"local","path":"legacy.txt"}}]}`
	schema := &schemapb.CollectionSchema{Name: "restored", Fields: []*schemapb.FieldSchema{
		{
			FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "100"}, {Key: "enable_analyzer", Value: "true"}, {Key: "analyzer_params", Value: params}},
		},
		{FieldID: 101, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
	}}
	patch := mockey.Mock((*Core).validateAnalyzerInfos).To(func(_ *Core, _ context.Context, changed, retained []*querypb.AnalyzerInfo, _ []*internalpb.FileResourceInfo) ([]int64, error) {
		if len(changed) != 0 {
			require.Len(t, changed, 1)
			require.Empty(t, retained)
			return nil, merr.ErrParameterInvalid
		}
		require.Len(t, retained, 1)
		require.Equal(t, params, retained[0].Params)
		return nil, nil
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	task := &createCollectionTask{Core: &Core{}, Req: &milvuspb.CreateCollectionRequest{CollectionName: "restored"}, preserveFieldID: true, fromSnapshot: true, restoreAnalyzerDefinitions: true}
	restored := proto.Clone(schema).(*schemapb.CollectionSchema)
	task.body = &message.CreateCollectionRequest{CollectionSchema: restored}
	require.NoError(t, task.prepareSchema(t.Context()))
	require.NoError(t, task.admitCollectionAnalyzers(context.Background(), restored))
	require.Equal(t, params, restored.Fields[0].TypeParams[2].Value)
	require.Equal(t, 1, patch.Times())
	// External snapshots reuse existing tokens but must pass the local file policy.
	task.restoreAnalyzerDefinitions = false
	external := proto.Clone(schema).(*schemapb.CollectionSchema)
	task.body.CollectionSchema = external
	require.NoError(t, task.prepareSchema(t.Context()))
	require.ErrorIs(t, task.admitCollectionAnalyzers(t.Context(), external), merr.ErrParameterInvalid)
	require.Contains(t, external.Fields[0].TypeParams[2].Value, `"type":"standard"`)
	require.Contains(t, external.Fields[0].TypeParams[2].Value, "/legacy.txt")
	// A client-provided preserve_field_ids request is still new admission.
	task.fromSnapshot = false
	fresh := proto.Clone(schema).(*schemapb.CollectionSchema)
	task.body.CollectionSchema = fresh
	require.NoError(t, builtin.ExpandFields(fresh.Fields...))
	require.NoError(t, task.prepareSchema(t.Context()))
	require.ErrorIs(t, task.admitCollectionAnalyzers(t.Context(), fresh), merr.ErrParameterInvalid)
	require.Contains(t, fresh.Fields[0].TypeParams[2].Value, `"tokenizer":"standard"`)
	require.NotContains(t, fresh.Fields[0].TypeParams[2].Value, `"type":"standard"`)
	require.Equal(t, 3, patch.Times())
}

func TestResolveLocalPaths(t *testing.T) {
	params := `{"tokenizer":{"type":"language_identifier","analyzers":{"default":{"tokenizer":{"type":"grpc","endpoint":"https://host","tls":{"ca_cert":"ca.pem","client_cert":"/old/client.pem","client_key":"key.pem"}}}}},"filter":[{"type":"stop","stop_words_file":{"type":"local","path":"nested/stop.txt"}}],"large_integer":9007199254740993}`
	resolved, err := analyzer.ResolveLocalPaths(params, "/dictionary", "/credentials")
	require.NoError(t, err)
	require.Contains(t, resolved, `"path":"/dictionary/nested/stop.txt"`)
	require.Contains(t, resolved, `"ca_cert":"/credentials/ca.pem"`)
	require.Contains(t, resolved, `"client_cert":"/old/client.pem"`)
	require.Contains(t, resolved, `"client_key":"/credentials/key.pem"`)
	require.Contains(t, resolved, `9007199254740993`)
	again, err := analyzer.ResolveLocalPaths(resolved, "/new-dictionary", "/new-credentials")
	require.NoError(t, err)
	require.JSONEq(t, resolved, again)
	_, err = analyzer.ResolveLocalPaths(`{"filter":[{"stop_words_file":{"type":"local","path":"../secret"}}]}`, "/dictionary", "/credentials")
	require.Error(t, err)
	_, err = analyzer.ResolveLocalPaths(`{"tokenizer":"standard"} trailing`, "/dictionary", "/credentials")
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	_, err = analyzer.ResolveLocalPaths(`{"tokenizer":{"type":"language_identifier","analyzers":{"default":{"type":"standard","stop_words":["\ud800"]}}},"filter":[{"type":"stop","stop_words_file":{"type":"local","path":"stop.txt"}}]}`, "/dictionary", "/credentials")
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestResolveLocalPathsPreservesNestedUnchangedInput(t *testing.T) {
	params := strings.Repeat(`{"unused":`, 512) + `"` + strings.Repeat("x", 1<<20) + `"` + strings.Repeat("}", 512)
	resolved, err := analyzer.ResolveLocalPaths(params, "/dictionary", "/credentials")
	require.NoError(t, err)
	require.Equal(t, params, resolved)
}
