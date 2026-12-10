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

package httpserver

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/gin-gonic/gin"
	"github.com/gin-gonic/gin/binding"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/tidwall/gjson"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	mhttp "github.com/milvus-io/milvus/internal/http"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy"
	"github.com/milvus-io/milvus/internal/proxy/accesslog"
	"github.com/milvus-io/milvus/internal/proxy/accesslog/info"
	"github.com/milvus-io/milvus/internal/proxy/dml"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/privilege"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/crypto"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/requestutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	DefaultPartitionName = "_default"
)

type rawTestCase struct {
	path    string
	errMsg  string
	errCode int32
}

type requestBodyTestCase struct {
	path         string
	requestBody  []byte
	errMsg       string
	errMsgPrefix string
	errCode      int32
}

func (tc requestBodyTestCase) assertErrorMessage(t *testing.T, message string) {
	t.Helper()
	if tc.errMsgPrefix != "" {
		// JSON parsers have different syntax-error wording. Verify the API's
		// error context and a nonempty cause without fixing one parser's text.
		assert.True(t, strings.HasPrefix(message, tc.errMsgPrefix), "message: %s", message)
		assert.NotEmpty(t, strings.TrimPrefix(message, tc.errMsgPrefix))
		return
	}
	assert.Equal(t, tc.errMsg, message)
}

type DefaultReq struct {
	DbName string `json:"dbName"`
}

func (DefaultReq) GetBase() *commonpb.MsgBase {
	return &commonpb.MsgBase{}
}

func (req *DefaultReq) GetDbName() string { return req.DbName }

func init() {
	paramtable.Init()
	streaming.SetupNoopWALForTest()
}

func captureHTTPServerLogs(t *testing.T) *mlog.TestSink {
	t.Helper()

	return mlog.CaptureGlobalLogs(t, &mlog.Config{
		Level:             "debug",
		Format:            "text",
		DisableCaller:     true,
		DisableTimestamp:  true,
		DisableStacktrace: true,
	})
}

func TestRESTV2MutationFailureOmitsExplicitPayloadLogFields(t *testing.T) {
	require.NoError(t, paramtable.Get().Save(proxy.Params.CommonCfg.TraceLogMode.Key, "0"))
	t.Cleanup(func() {
		require.NoError(t, paramtable.Get().Reset(proxy.Params.CommonCfg.TraceLogMode.Key))
	})

	cases := []struct {
		name        string
		body        string
		schema      *schemapb.CollectionSchema
		rows        bool
		failColumns bool
	}{
		{
			name:   "row conversion",
			body:   `{"collectionName":"book","data":[0],"debug":"REST_BODY_SECRET_SENTINEL"}`,
			schema: &schemapb.CollectionSchema{Name: "book"},
		},
		{
			// A schema with only a primary key used to fail column conversion on
			// the "no vector field or functions" check; that check is gone, so
			// the column stage is made to fail explicitly.
			name: "column conversion",
			body: `{"collectionName":"book","data":[{"id":"REST_BODY_SECRET_SENTINEL"}]}`,
			schema: &schemapb.CollectionSchema{Name: "book", Fields: []*schemapb.FieldSchema{
				{FieldID: common.StartOfUserFieldID, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_VarChar},
			}},
			rows:        true,
			failColumns: true,
		},
	}
	for _, action := range []string{InsertAction, UpsertAction} {
		for _, test := range cases {
			t.Run(action+"/"+test.name, func(t *testing.T) {
				describePatch := mockey.Mock((*mockProxyComponent).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
					Schema: test.schema,
					Status: merr.Success(),
				}, nil).Build()
				defer describePatch.UnPatch()
				if test.failColumns {
					columnsPatch := mockey.Mock(anyToColumns).Return(nil, merr.WrapErrParameterInvalidMsg("column conversion failed")).Build()
					defer columnsPatch.UnPatch()
				}

				logs := captureHTTPServerLogs(t)
				body := []byte(test.body)
				engine := initHTTPServerV2(&mockProxyComponent{}, false)
				request := httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, action), bytes.NewReader(body))
				response := httptest.NewRecorder()
				engine.ServeHTTP(response, request)

				var result ReturnErrMsg
				require.NoError(t, json.Unmarshal(response.Body.Bytes(), &result))
				assert.Equal(t, merr.Code(merr.ErrInvalidInsertData), result.Code)
				if !test.rows {
					assert.Contains(t, result.Message, "data[0] must be a JSON object")
				}
				assert.Contains(t, logs.String(), "bodyBytes")
				if test.rows {
					assert.Contains(t, logs.String(), "rows")
				}
				assert.NotContains(t, logs.String(), "REST_BODY_SECRET_SENTINEL")
			})
		}
	}
}

func TestRESTV2PathReplaceRejectsNullOperandInCompatibilityMode(t *testing.T) {
	compatibilityModeKey := paramtable.Get().HTTPCfg.CompatibilityMode.Key
	paramtable.Get().Save(compatibilityModeKey, "true")
	defer paramtable.Get().Reset(compatibilityModeKey)

	schema := &schemapb.CollectionSchema{
		Name: DefaultCollectionName,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "scores", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Bool},
		},
	}
	describeResponse := &milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         schema,
		Status:         merr.Success(),
	}
	describePatch := mockey.Mock((*mockProxyComponent).DescribeCollection).
		Return(describeResponse, nil).
		Build()
	defer describePatch.UnPatch()

	body := []byte(`{
		"collectionName": "book",
		"data": [{"id": 1, "scores": [null]}],
		"fieldOps": [{"fieldName": "scores", "op": "PATH_REPLACE", "path": "[1]"}]
	}`)

	// mockProxyComponent has no Upsert implementation. Reaching the write
	// path would call its nil embedded interface and fail the test.
	testEngine := initHTTPServerV2(&mockProxyComponent{}, false)
	req := httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, UpsertAction), bytes.NewReader(body))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	returnBody := &ReturnErrMsg{}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), returnBody))
	assert.Equal(t, merr.Code(merr.ErrInvalidInsertData), returnBody.Code)
	assert.Contains(t, returnBody.Message, `PATH_REPLACE array field "scores" has a null operand element at index 0`)
}

func TestRESTV2PathReplaceScalarArrayRequest(t *testing.T) {
	limiterPatch := mockey.Mock(CheckLimiter).Return(nil, nil).Build()
	defer limiterPatch.UnPatch()
	schema := &schemapb.CollectionSchema{
		Name: DefaultCollectionName,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "scores", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
		},
	}
	describePatch := mockey.Mock((*mockProxyComponent).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName, Schema: schema, Status: merr.Success(),
	}, nil).Build()
	defer describePatch.UnPatch()
	var captured *milvuspb.UpsertRequest
	upsertPatch := mockey.Mock((*mockProxyComponent).Upsert).To(
		func(_ *mockProxyComponent, _ context.Context, req *milvuspb.UpsertRequest) (*milvuspb.MutationResult, error) {
			captured = proto.Clone(req).(*milvuspb.UpsertRequest)
			return &milvuspb.MutationResult{
				Status: merr.Success(), UpsertCnt: 1,
				IDs: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
			}, nil
		}).Build()
	defer upsertPatch.UnPatch()
	engine := initHTTPServerV2(&mockProxyComponent{}, false)
	body := []byte(`{"collectionName":"book","data":[{"id":1,"scores":[100]}],"fieldOps":[{"fieldName":"scores","op":"PATH_REPLACE","path":"[1]"}]}`)
	w := httptest.NewRecorder()
	engine.ServeHTTP(w, httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, UpsertAction), bytes.NewReader(body)))
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, int64(0), gjson.Get(w.Body.String(), "code").Int(), w.Body.String())
	require.NotNil(t, captured)
	assert.True(t, captured.GetPartialUpdate())
	assert.EqualValues(t, 1, captured.GetNumRows())
	require.Len(t, captured.GetFieldOps(), 1)
	assert.Equal(t, schemapb.FieldPartialUpdateOp_PATH_REPLACE, captured.GetFieldOps()[0].GetOp())
	assert.Equal(t, "[1]", captured.GetFieldOps()[0].GetPath())
	var array *schemapb.ArrayArray
	for _, field := range captured.GetFieldsData() {
		if field.GetFieldName() == "scores" {
			array = field.GetScalars().GetArrayData()
		}
	}
	require.NotNil(t, array)
	// This is the REST shape exercised by the Proxy resolver's omitted-type test.
	assert.Equal(t, schemapb.DataType_None, array.GetElementType())
	require.Len(t, array.GetData(), 1)
	assert.Equal(t, []int64{100}, array.GetData()[0].GetLongData().GetData())
}

func sendReqAndVerify(t *testing.T, testEngine http.Handler, testName, method string, testcase requestBodyTestCase) {
	t.Run(testName, func(t *testing.T) {
		req := httptest.NewRequest(method, testcase.path, bytes.NewReader(testcase.requestBody))
		w := httptest.NewRecorder()
		testEngine.ServeHTTP(w, req)
		assert.Equal(t, http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.Nil(t, err)
		assert.Equal(t, testcase.errCode, returnBody.Code)
		if testcase.errCode != 0 {
			assert.Contains(t, returnBody.Message, testcase.errMsg)
		}
	})
}

func TestTraceLogRequestFieldRedactsRESTSnapshotExternalSpec(t *testing.T) {
	externalSpec := `{"format":"parquet","extfs":{"cloud_provider":"aws","access_key_id":"AKIAEXAMPLE","access_key_value":"SUPERSECRET","future_password":"FUTURE_SECRET_SENTINEL","region":"us-west-2"}}`
	testCases := []struct {
		name string
		req  any
	}{
		{
			name: "restore external snapshot",
			req: &RestoreExternalSnapshotReq{
				DbName:               "db",
				TargetCollectionName: "restored",
				SnapshotMetadataURI:  "s3://bucket/export-root/snapshots/100/metadata/1.json",
				ExternalSpec:         externalSpec,
			},
		},
		{
			name: "export snapshot",
			req: &ExportSnapshotReq{
				DbName:         "db",
				CollectionName: "source",
				Name:           "snapshot",
				TargetS3Path:   "s3://bucket/export-root",
				ExternalSpec:   externalSpec,
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			field := getTraceLogRequestFieldWithoutSensitiveInfo(testCase.req)
			request := fmt.Sprint(field.Interface)
			assert.NotContains(t, request, "AKIAEXAMPLE")
			assert.NotContains(t, request, "SUPERSECRET")
			assert.NotContains(t, request, "FUTURE_SECRET_SENTINEL")
			assert.Contains(t, request, "***")
			assert.Contains(t, request, "parquet")
		})
	}
}

func TestTraceLogRequestFieldHandlesTypedNilRequests(t *testing.T) {
	for _, req := range []any{
		(*CollectionReq)(nil),
		(*RefreshExternalCollectionReq)(nil),
		(*ImportReq)(nil),
		(*PasswordReq)(nil),
		(*NewPasswordReq)(nil),
		(*RestoreExternalSnapshotReq)(nil),
		(*ExportSnapshotReq)(nil),
		(*QueryReqV2)(nil),
		(*CollectionFilterReq)(nil),
		(*SearchReqV2)(nil),
		(*HybridSearchReq)(nil),
	} {
		assert.Equal(t, req, getTraceLogRequestFieldWithoutSensitiveInfo(req).Interface)
	}
}

func TestTraceLogRequestFieldRedactsRESTImportCredentials(t *testing.T) {
	for _, req := range []*ImportReq{nil, {}, {Options: map[string]string{}}} {
		assert.Equal(t, req, getTraceLogRequestFieldWithoutSensitiveInfo(req).Interface)
	}

	for _, spec := range []string{
		`{"extfs":{"access_key_id":"IMPORT_ACCESS_SENTINEL","access_key_value":"IMPORT_SECRET_SENTINEL","future_password":"IMPORT_FUTURE_SENTINEL"}}`,
		`{"extfs":{"access_key_value":"IMPORT_SECRET_SENTINEL"`,
	} {
		req := &ImportReq{
			DbName:         "db",
			CollectionName: "target",
			PartitionName:  "p1",
			Files:          [][]string{{"s3://bucket/snapshot.json"}},
			Options: map[string]string{
				"backup":                  "true",
				"source_type":             "snapshot",
				"external_spec":           spec,
				"EXTERNAL_SPEC":           spec,
				"ezk":                     "IMPORT_EZK_SENTINEL",
				"storage.endpoint":        "ENDPOINT_SENTINEL",
				"storage.accessKeyID":     "ACCESS_SENTINEL",
				"storage.secretAccessKey": "SECRET_SENTINEL",
				"STORAGE.secretAccessKey": "MIXED_SECRET_SENTINEL",
				"EzK":                     "IMPORT_EZK_MIXED_SENTINEL",
			},
		}
		before, err := json.Marshal(req)
		require.NoError(t, err)

		field := getTraceLogRequestFieldWithoutSensitiveInfo(req)
		require.Equal(t, "request", field.Key)
		redacted, ok := field.Interface.(*ImportReq)
		require.True(t, ok)
		want := *req
		want.Options = map[string]string{
			"backup":                  "true",
			"source_type":             "snapshot",
			"external_spec":           "<redacted>",
			"EXTERNAL_SPEC":           "<redacted>",
			"ezk":                     "<redacted>",
			"storage.endpoint":        "<redacted>",
			"storage.accessKeyID":     "<redacted>",
			"storage.secretAccessKey": "<redacted>",
			"STORAGE.secretAccessKey": "<redacted>",
			"EzK":                     "<redacted>",
		}
		assert.Equal(t, &want, redacted)
		after, err := json.Marshal(req)
		require.NoError(t, err)
		assert.Equal(t, before, after, "logging must not change the live import request")
		redacted.Options["backup"] = "false"
		assert.Equal(t, "true", req.Options["backup"], "the log copy must not alias live options")
	}
}

func TestCreateImportJobTraceLogRedactsCredentials(t *testing.T) {
	type importProxy struct{ types.ProxyComponent }

	params := paramtable.Get()
	traceMode := params.CommonCfg.TraceLogMode.GetValue()
	authEnabled := params.CommonCfg.AuthorizationEnabled.GetValue()
	require.NoError(t, params.Save(params.CommonCfg.AuthorizationEnabled.Key, "false"))
	t.Cleanup(func() {
		require.NoError(t, params.Save(params.CommonCfg.TraceLogMode.Key, traceMode))
		require.NoError(t, params.Save(params.CommonCfg.AuthorizationEnabled.Key, authEnabled))
	})

	for _, mode := range []string{"2", "3"} {
		for _, importErr := range []error{nil, merr.ErrImportFailed} {
			t.Run(fmt.Sprintf("mode_%s/error_%v", mode, importErr != nil), func(t *testing.T) {
				require.NoError(t, params.Save(params.CommonCfg.TraceLogMode.Key, mode))
				logs := captureHTTPServerLogs(t)
				options := map[string]string{
					"backup":                  "true",
					"source_type":             "snapshot",
					"external_spec":           `{"extfs":{"access_key_id":"IMPORT_ACCESS_SENTINEL","access_key_value":"IMPORT_SECRET_SENTINEL","future_password":"IMPORT_FUTURE_SENTINEL"}}`,
					"ezk":                     "IMPORT_EZK_SENTINEL",
					"storage.endpoint":        "ENDPOINT_SENTINEL",
					"storage.accessKeyID":     "ACCESS_SENTINEL",
					"storage.secretAccessKey": "SECRET_SENTINEL",
					"STORAGE.secretAccessKey": "MIXED_SECRET_SENTINEL",
				}
				fakeProxy := &importProxy{}
				called := false
				patch := mockey.Mock((*importProxy).ImportV2).To(
					func(_ *importProxy, _ context.Context, req *internalpb.ImportRequest) (*internalpb.ImportResponse, error) {
						called = true
						assert.Equal(t, options, funcutil.KeyValuePair2Map(req.GetOptions()))
						return &internalpb.ImportResponse{Status: commonSuccessStatus, JobID: "123"}, importErr
					}).Build()
				defer patch.UnPatch()
				testEngine := initHTTPServerV2(fakeProxy, false)
				body, err := json.Marshal(&ImportReq{
					CollectionName: "import_trace_target",
					Files:          [][]string{{"s3://bucket/snapshot.json"}},
					Options:        options,
				})
				require.NoError(t, err)
				req := httptest.NewRequest(http.MethodPost, versionalV2(ImportJobCategory, CreateAction), bytes.NewReader(body))
				w := httptest.NewRecorder()
				testEngine.ServeHTTP(w, req)

				require.True(t, called, "the real REST import handler must forward the request")
				require.Equal(t, http.StatusOK, w.Code)
				var response ReturnErrMsg
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
				assert.Equal(t, merr.Code(importErr), response.Code)
				output := logs.String()
				assert.Contains(t, output, "trace info:")
				assert.Contains(t, output, "import_trace_target")
				assert.Contains(t, output, "redacted")
				for _, secret := range []string{"IMPORT_ACCESS_SENTINEL", "IMPORT_SECRET_SENTINEL", "IMPORT_FUTURE_SENTINEL", "IMPORT_EZK_SENTINEL", "ENDPOINT_SENTINEL", "ACCESS_SENTINEL", "SECRET_SENTINEL", "MIXED_SECRET_SENTINEL"} {
					assert.NotContains(t, output, secret)
				}
			})
		}
	}
}

func TestTraceLogRequestFieldRedactsRESTExternalCollectionCredentials(t *testing.T) {
	externalSpec := `{"format":"parquet","extfs":{"cloud_provider":"aws","access_key_id":"AKIA_EXTERNAL_SENTINEL","access_key_value":"SECRET_EXTERNAL_SENTINEL","future_password":"FUTURE_SPEC_REST_SENTINEL","region":"us-east-1"}}`
	externalSource := "s3://SOURCE_ACCESS_REST_SENTINEL:SOURCE_SECRET_REST_SENTINEL@bucket/path"
	testCases := []struct {
		name string
		req  any
	}{
		{
			name: "create external collection",
			req: &CollectionReq{
				CollectionName: "external_collection",
				Schema: CollectionSchema{
					ExternalSource: externalSource,
					ExternalSpec:   externalSpec,
				},
				TopLevelExternalSource: externalSource,
				TopLevelExternalSpec:   externalSpec,
			},
		},
		{
			name: "refresh external collection",
			req: &RefreshExternalCollectionReq{
				CollectionName: "external_collection",
				ExternalSource: externalSource,
				ExternalSpec:   externalSpec,
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			field := getTraceLogRequestFieldWithoutSensitiveInfo(testCase.req)
			request := fmt.Sprint(field.Interface)
			assert.NotContains(t, request, "SOURCE_ACCESS_REST_SENTINEL")
			assert.NotContains(t, request, "SOURCE_SECRET_REST_SENTINEL")
			assert.NotContains(t, request, "AKIA_EXTERNAL_SENTINEL")
			assert.NotContains(t, request, "SECRET_EXTERNAL_SENTINEL")
			assert.NotContains(t, request, "FUTURE_SPEC_REST_SENTINEL")
			assert.Contains(t, request, "<redacted>")
		})
	}
}

func TestCreateExternalCollectionValidationDoesNotLogExternalSpec(t *testing.T) {
	require.NoError(t, paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false"))
	t.Cleanup(func() {
		require.NoError(t, paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key))
	})
	require.NoError(t, paramtable.Get().Save(proxy.Params.CommonCfg.TraceLogMode.Key, "0"))
	t.Cleanup(func() {
		require.NoError(t, paramtable.Get().Reset(proxy.Params.CommonCfg.TraceLogMode.Key))
	})

	testCases := []struct {
		name string
		body string
	}{
		{
			name: "top-level config rejected",
			body: `{
				"collectionName": "external_books",
				"externalSource": "s3://bucket/books",
				"externalSpec": "{\"format\":\"parquet\",\"extfs\":{\"cloud_provider\":\"aws\",\"access_key_id\":\"AKIA_LOG_SENTINEL\",\"access_key_value\":\"SECRET_LOG_SENTINEL\",\"future_password\":\"FUTURE_LOG_SECRET_SENTINEL\",\"region\":\"us-east-1\"}}",
				"schema": {"fields": []}
			}`,
		},
		{
			name: "quick create rejected",
			body: `{
				"collectionName": "external_books",
				"dimension": 2,
				"schema": {
					"externalSource": "s3://bucket/books",
					"externalSpec": "{\"format\":\"parquet\",\"extfs\":{\"cloud_provider\":\"aws\",\"access_key_id\":\"AKIA_LOG_SENTINEL\",\"access_key_value\":\"SECRET_LOG_SENTINEL\",\"future_password\":\"FUTURE_LOG_SECRET_SENTINEL\",\"region\":\"us-east-1\"}}"
				}
			}`,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			logs := captureHTTPServerLogs(t)
			testEngine := initHTTPServerV2(&externalCollectionRESTProxy{}, false)
			req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionCategory, CreateAction), bytes.NewReader([]byte(testCase.body)))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)

			assert.Equal(t, http.StatusOK, w.Code)
			output := logs.String()
			assert.NotContains(t, output, "AKIA_LOG_SENTINEL")
			assert.NotContains(t, output, "SECRET_LOG_SENTINEL")
			assert.NotContains(t, output, "FUTURE_LOG_SECRET_SENTINEL")
			assert.Contains(t, output, "***")
		})
	}
}

func TestTraceLogRequestFieldRedactsRESTPasswords(t *testing.T) {
	description := "account description"
	testCases := []struct {
		name    string
		req     any
		secrets []string
	}{
		{
			name: "create user",
			req: &PasswordReq{
				UserName:    "alice",
				Password:    "CREATE_PASSWORD_SENTINEL_DO_NOT_LOG",
				Description: &description,
			},
			secrets: []string{"CREATE_PASSWORD_SENTINEL_DO_NOT_LOG"},
		},
		{
			name: "update password",
			req: &NewPasswordReq{
				UserName:    "alice",
				Password:    "OLD_PASSWORD_SENTINEL_DO_NOT_LOG",
				NewPassword: "NEW_PASSWORD_SENTINEL_DO_NOT_LOG",
				Description: &description,
			},
			secrets: []string{
				"OLD_PASSWORD_SENTINEL_DO_NOT_LOG",
				"NEW_PASSWORD_SENTINEL_DO_NOT_LOG",
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			field := getTraceLogRequestFieldWithoutSensitiveInfo(testCase.req)
			request := fmt.Sprint(field.Interface)
			assert.Contains(t, request, "alice")
			for _, secret := range testCase.secrets {
				assert.NotContains(t, request, secret)
			}
		})
	}
}

func TestHTTPWrapper(t *testing.T) {
	h := &HandlersV2{metaCache: func() proxy.Cache { return nil }}
	postTestCases := []requestBodyTestCase{}
	postTestCasesTrace := []requestBodyTestCase{}
	ginHandler := gin.Default()
	app := ginHandler.Group("", genAuthMiddleWare(false))
	path := "/wrapper/post"
	app.POST(path, wrapperPost(func() any { return &DefaultReq{} }, func(ctx context.Context, c *gin.Context, req any, dbName string) (interface{}, error) {
		return nil, nil
	}))
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{}`),
	})
	path = "/wrapper/post/param"
	app.POST(path, wrapperPost(func() any { return &CollectionNameReq{} }, func(ctx context.Context, c *gin.Context, req any, dbName string) (interface{}, error) {
		return nil, nil
	}))
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `"}`),
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{}`),
		errMsg:      "missing required parameters, error: Key: 'CollectionNameReq.CollectionName' Error:Field validation for 'CollectionName' failed on the 'required' tag",
		errCode:     1802, // ErrMissingRequiredParameters
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(``),
		errMsg:      "can only accept json format request, the request body should be nil, however {} is valid",
		errCode:     1801, // ErrIncorrectParameterFormat
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:         path,
		requestBody:  []byte(`{"collectionName": "book", "dbName"}`),
		errMsgPrefix: "can only accept json format request, error: ",
		errCode:      1801, // ErrIncorrectParameterFormat
	})
	path = "/wrapper/post/trace"
	app.POST(path, wrapperPost(func() any { return &DefaultReq{} }, wrapperTraceLog(func(ctx context.Context, c *gin.Context, req any, dbName string) (interface{}, error) {
		return nil, nil
	})))
	postTestCasesTrace = append(postTestCasesTrace, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `"}`),
	})
	path = "/wrapper/post/trace/wrong"
	app.POST(path, wrapperPost(func() any { return &DefaultReq{} }, wrapperTraceLog(func(ctx context.Context, c *gin.Context, req any, dbName string) (interface{}, error) {
		return nil, merr.ErrCollectionNotFound
	})))
	postTestCasesTrace = append(postTestCasesTrace, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `"}`),
	})
	path = "/wrapper/post/trace/call"
	app.POST(path, wrapperPost(func() any { return &DefaultReq{} }, wrapperTraceLog(func(ctx context.Context, c *gin.Context, req any, dbName string) (interface{}, error) {
		return h.wrapperProxy(ctx, c, req, false, false, "", func(reqctx context.Context, req any) (any, error) {
			return nil, nil
		})
	})))
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `"}`),
	})

	for _, testcase := range postTestCases {
		t.Run("post"+testcase.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, testcase.path, bytes.NewReader(testcase.requestBody))
			w := httptest.NewRecorder()
			ginHandler.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			if testcase.errCode != 0 {
				returnBody := &ReturnErrMsg{}
				err := json.Unmarshal(w.Body.Bytes(), returnBody)
				assert.Nil(t, err)
				assert.Equal(t, testcase.errCode, returnBody.Code)
				testcase.assertErrorMessage(t, returnBody.Message)
			}
			fmt.Println(w.Body.String())
		})
	}

	for _, i := range []string{"1", "2", "3"} {
		paramtable.Get().Save(proxy.Params.CommonCfg.TraceLogMode.Key, i)
		for _, testcase := range postTestCasesTrace {
			t.Run("post"+testcase.path+"["+i+"]", func(t *testing.T) {
				req := httptest.NewRequest(http.MethodPost, testcase.path, bytes.NewReader(testcase.requestBody))
				w := httptest.NewRecorder()
				ginHandler.ServeHTTP(w, req)
				assert.Equal(t, http.StatusOK, w.Code)
				if testcase.errCode != 0 {
					returnBody := &ReturnErrMsg{}
					err := json.Unmarshal(w.Body.Bytes(), returnBody)
					assert.Nil(t, err)
					assert.Equal(t, testcase.errCode, returnBody.Code)
					assert.Equal(t, testcase.errCode, returnBody.Code)
				}
				fmt.Println(w.Body.String())
			})
		}
	}
}

func TestGrpcWrapper(t *testing.T) {
	h := &HandlersV2{metaCache: func() proxy.Cache { return nil }}
	getTestCases := []rawTestCase{}
	getTestCasesNeedAuth := []rawTestCase{}
	needAuthPrefix := "/auth"
	ginHandler := gin.Default()
	app := ginHandler.Group("")
	appNeedAuth := ginHandler.Group(needAuthPrefix, genAuthMiddleWare(true))
	path := "/wrapper/grpc/-0"
	handle := func(reqctx context.Context, req any) (any, error) {
		return nil, nil
	}
	app.GET(path, func(c *gin.Context) {
		ctx := proxy.NewContextWithMetadata(c, "", DefaultDbName)
		h.wrapperProxy(ctx, c, &DefaultReq{}, false, false, "", handle)
	})
	appNeedAuth.GET(path, func(c *gin.Context) {
		username, _ := c.Get(ContextUsername)
		ctx := proxy.NewContextWithMetadata(c, username.(string), DefaultDbName)
		h.wrapperProxy(ctx, c, &milvuspb.DescribeCollectionRequest{}, true, false, "", handle)
	})
	getTestCases = append(getTestCases, rawTestCase{
		path: path,
	})
	getTestCasesNeedAuth = append(getTestCasesNeedAuth, rawTestCase{
		path: needAuthPrefix + path,
	})
	path = "/wrapper/grpc/01"
	handle = func(reqctx context.Context, req any) (any, error) {
		return nil, merr.ErrNeedAuthenticate // 1800
	}
	app.GET(path, func(c *gin.Context) {
		ctx := proxy.NewContextWithMetadata(c, "", DefaultDbName)
		h.wrapperProxy(ctx, c, &DefaultReq{}, false, false, "", handle)
	})
	appNeedAuth.GET(path, func(c *gin.Context) {
		username, _ := c.Get(ContextUsername)
		ctx := proxy.NewContextWithMetadata(c, username.(string), DefaultDbName)
		h.wrapperProxy(ctx, c, &milvuspb.DescribeCollectionRequest{}, true, false, "", handle)
	})
	getTestCases = append(getTestCases, rawTestCase{
		path:    path,
		errCode: 65535,
	})
	getTestCasesNeedAuth = append(getTestCasesNeedAuth, rawTestCase{
		path: needAuthPrefix + path,
	})
	path = "/wrapper/grpc/00"
	handle = func(reqctx context.Context, req any) (any, error) {
		return &milvuspb.BoolResponse{
			Status: commonSuccessStatus,
		}, nil
	}
	app.GET(path, func(c *gin.Context) {
		ctx := proxy.NewContextWithMetadata(c, "", DefaultDbName)
		h.wrapperProxy(ctx, c, &DefaultReq{}, false, false, "", handle)
	})
	appNeedAuth.GET(path, func(c *gin.Context) {
		username, _ := c.Get(ContextUsername)
		ctx := proxy.NewContextWithMetadata(c, username.(string), DefaultDbName)
		h.wrapperProxy(ctx, c, &milvuspb.DescribeCollectionRequest{}, true, false, "", handle)
	})
	getTestCases = append(getTestCases, rawTestCase{
		path: path,
	})
	getTestCasesNeedAuth = append(getTestCasesNeedAuth, rawTestCase{
		path: needAuthPrefix + path,
	})
	path = "/wrapper/grpc/10"
	handle = func(reqctx context.Context, req any) (any, error) {
		return &milvuspb.BoolResponse{
			Status: &commonpb.Status{
				ErrorCode: commonpb.ErrorCode_CollectionNameNotFound, // 28
				Reason:    "",
			},
		}, nil
	}
	app.GET(path, func(c *gin.Context) {
		ctx := proxy.NewContextWithMetadata(c, "", DefaultDbName)
		h.wrapperProxy(ctx, c, &DefaultReq{}, false, false, "", handle)
	})
	appNeedAuth.GET(path, func(c *gin.Context) {
		username, _ := c.Get(ContextUsername)
		ctx := proxy.NewContextWithMetadata(c, username.(string), DefaultDbName)
		h.wrapperProxy(ctx, c, &milvuspb.DescribeCollectionRequest{}, true, false, "", handle)
	})
	getTestCases = append(getTestCases, rawTestCase{
		path:    path,
		errCode: 65535,
	})
	getTestCasesNeedAuth = append(getTestCasesNeedAuth, rawTestCase{
		path: needAuthPrefix + path,
	})

	for _, testcase := range getTestCases {
		t.Run("get"+testcase.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, testcase.path, nil)
			w := httptest.NewRecorder()
			ginHandler.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			if testcase.errCode != 0 {
				returnBody := &ReturnErrMsg{}
				err := json.Unmarshal(w.Body.Bytes(), returnBody)
				assert.Nil(t, err)
				assert.Equal(t, testcase.errCode, returnBody.Code)
				assert.Equal(t, testcase.errMsg, returnBody.Message)
			}
			fmt.Println(w.Body.String())
		})
	}

	for _, testcase := range getTestCasesNeedAuth {
		t.Run("get"+testcase.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, testcase.path, nil)
			req.SetBasicAuth(util.UserRoot, getDefaultRootPassword())
			w := httptest.NewRecorder()
			ginHandler.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			if testcase.errCode != 0 {
				returnBody := &ReturnErrMsg{}
				err := json.Unmarshal(w.Body.Bytes(), returnBody)
				assert.Nil(t, err)
				assert.Equal(t, testcase.errCode, returnBody.Code)
				assert.Equal(t, testcase.errMsg, returnBody.Message)
			}
			fmt.Println(w.Body.String())
		})
	}

	path = "/wrapper/grpc/auth"
	app.GET(path, func(c *gin.Context) {
		h.wrapperProxy(context.Background(), c, &milvuspb.DescribeCollectionRequest{}, true, false, "", handle)
	})
	appNeedAuth.GET(path, func(c *gin.Context) {
		ctx := proxy.NewContextWithMetadata(c, "test", DefaultDbName)
		h.wrapperProxy(ctx, c, &milvuspb.LoadCollectionRequest{}, true, false, "", handle)
	})
	t.Run("check authorization", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		w := httptest.NewRecorder()
		ginHandler.ServeHTTP(w, req)
		assert.Equal(t, http.StatusUnauthorized, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.Nil(t, err)
		assert.Equal(t, int32(1800), returnBody.Code)
		assert.Equal(t, "user hasn't authenticated", returnBody.Message)
		fmt.Println(w.Body.String())

		paramtable.Get().Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "true")
		req = httptest.NewRequest(http.MethodGet, needAuthPrefix+path, nil)
		req.SetBasicAuth("test", getDefaultRootPassword())
		w = httptest.NewRecorder()
		ginHandler.ServeHTTP(w, req)
		assert.Equal(t, http.StatusForbidden, w.Code)
		err = json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.Nil(t, err)
		assert.Equal(t, int32(65535), returnBody.Code)
		assert.Equal(t, "rpc error: code = PermissionDenied desc = PrivilegeLoad: permission deny to test in the `default` database", returnBody.Message)
		fmt.Println(w.Body.String())
	})
}

type headerTestCase struct {
	path    string
	headers map[string]string
	status  int
}

func TestTimeout(t *testing.T) {
	headerTestCases := []headerTestCase{}
	ginHandler := gin.Default()
	app := ginHandler.Group("")
	path := "/middleware/timeout/5"
	app.POST(path, timeoutMiddleware(func(c *gin.Context) {
		time.Sleep(5 * time.Second)
	}))
	headerTestCases = append(headerTestCases, headerTestCase{
		path: path, // wait 5s
	})
	headerTestCases = append(headerTestCases, headerTestCase{
		path:    path, // timeout 3s
		headers: map[string]string{mhttp.HTTPHeaderRequestTimeout: "3"},
		status:  http.StatusRequestTimeout,
	})
	path = "/middleware/timeout/31"
	app.POST(path, timeoutMiddleware(func(c *gin.Context) {
		time.Sleep(31 * time.Second)
	}))
	headerTestCases = append(headerTestCases, headerTestCase{
		path:   path, // timeout 30s
		status: http.StatusRequestTimeout,
	})
	headerTestCases = append(headerTestCases, headerTestCase{
		path:    path, // wait 32s
		headers: map[string]string{mhttp.HTTPHeaderRequestTimeout: "32"},
	})

	for _, testcase := range headerTestCases {
		t.Run("post"+testcase.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, testcase.path, nil)
			for key, value := range testcase.headers {
				req.Header.Set(key, value)
			}
			w := httptest.NewRecorder()
			ginHandler.ServeHTTP(w, req)
			if testcase.status == 0 {
				assert.Equal(t, http.StatusOK, w.Code)
			} else {
				assert.Equal(t, testcase.status, w.Code)
			}
			fmt.Println(w.Body.String())
		})
	}
}

func TestTimeoutResponseRecorderIsolation(t *testing.T) {
	realResponse := httptest.NewRecorder()
	realCtx, _ := gin.CreateTestContext(realResponse)
	buffer := &bytes.Buffer{}
	recorder := newTimeoutResponseRecorder(buffer)

	recorder.Header().Set("X-Test", "value")
	recorder.WriteHeader(http.StatusAccepted)
	recorder.WriteHeaderNow()
	recorder.Flush()
	n, err := recorder.WriteString("body")
	assert.NoError(t, err)
	assert.Equal(t, 4, n)
	assert.Empty(t, realResponse.Body.String())
	assert.Empty(t, realResponse.Header().Get("X-Test"))
	assert.Equal(t, http.StatusAccepted, recorder.Status())
	assert.Equal(t, 4, recorder.Size())
	assert.True(t, recorder.Written())

	assert.NoError(t, recorder.CommitTo(realCtx.Writer))
	assert.Equal(t, http.StatusAccepted, realResponse.Code)
	assert.Equal(t, "value", realResponse.Header().Get("X-Test"))
	assert.Equal(t, "body", realResponse.Body.String())

	recorder.CloseForTimeout()
	n, err = recorder.Write([]byte("late"))
	assert.Error(t, err)
	assert.Equal(t, 0, n)
}

func TestTimeoutMiddlewareCommitsBufferedResponsesAndMetadata(t *testing.T) {
	testCases := []struct {
		name   string
		status int
		code   int32
		write  func(c *gin.Context, code int32, message string)
	}{
		{
			name:   "return",
			status: http.StatusCreated,
			code:   11,
			write: func(c *gin.Context, code int32, message string) {
				HTTPReturn(c, http.StatusCreated, gin.H{HTTPReturnCode: code, HTTPReturnMessage: message})
			},
		},
		{
			name:   "stream",
			status: http.StatusAccepted,
			code:   12,
			write: func(c *gin.Context, code int32, message string) {
				HTTPReturnStream(c, http.StatusAccepted, gin.H{HTTPReturnCode: code, HTTPReturnMessage: message})
			},
		},
		{
			name:   "abort",
			status: http.StatusNonAuthoritativeInfo,
			code:   13,
			write: func(c *gin.Context, code int32, message string) {
				HTTPAbortReturn(c, http.StatusNonAuthoritativeInfo, gin.H{HTTPReturnCode: code, HTTPReturnMessage: message})
			},
		},
	}

	for _, testcase := range testCases {
		t.Run(testcase.name, func(t *testing.T) {
			ginHandler := gin.New()
			originalCtx := make(chan *gin.Context, 1)
			path := "/middleware/timeout/commit/" + testcase.name

			ginHandler.Use(func(c *gin.Context) {
				c.Set(ContextUsername, "root")
				originalCtx <- c
				c.Next()
			})
			ginHandler.POST(path, timeoutMiddleware(func(c *gin.Context) {
				username, ok := c.Get(ContextUsername)
				assert.True(t, ok)
				assert.Equal(t, "root", username)
				c.Header("X-Test", testcase.name)
				c.Set(ContextRequest, "request-"+testcase.name)
				c.Set(ContextResponse, "response-"+testcase.name)
				c.Set(ContextErrorType, merr.InputError.String())
				c.Set("traceID", "trace-"+testcase.name)
				testcase.write(c, testcase.code, testcase.name)
			}))

			req := httptest.NewRequest(http.MethodPost, path, nil)
			w := httptest.NewRecorder()
			ginHandler.ServeHTTP(w, req)

			assert.Equal(t, testcase.status, w.Code)
			assert.Equal(t, testcase.name, w.Header().Get("X-Test"))
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.NoError(t, err)
			assert.Equal(t, testcase.code, returnBody.Code)
			assert.Equal(t, testcase.name, returnBody.Message)

			ctx := <-originalCtx
			value, ok := ctx.Get(HTTPReturnCode)
			assert.True(t, ok)
			assert.Equal(t, testcase.code, value)
			value, ok = ctx.Get(HTTPReturnMessage)
			assert.True(t, ok)
			assert.Equal(t, testcase.name, value)
			value, ok = ctx.Get(ContextRequest)
			assert.True(t, ok)
			assert.Equal(t, "request-"+testcase.name, value)
			value, ok = ctx.Get(ContextResponse)
			assert.True(t, ok)
			assert.Equal(t, "response-"+testcase.name, value)
			value, ok = ctx.Get(ContextErrorType)
			assert.True(t, ok)
			assert.Equal(t, merr.InputError.String(), value)
			value, ok = ctx.Get("traceID")
			assert.True(t, ok)
			assert.Equal(t, "trace-"+testcase.name, value)
		})
	}
}

func TestTimeoutMiddlewarePropagatesAbortToOriginalContext(t *testing.T) {
	ginHandler := gin.New()
	path := "/middleware/timeout/abort-propagation"
	nextCalled := false

	ginHandler.POST(path, timeoutMiddleware(func(c *gin.Context) {
		HTTPAbortReturn(c, http.StatusOK, gin.H{HTTPReturnCode: int32(100), HTTPReturnMessage: "aborted"})
	}), func(c *gin.Context) {
		nextCalled = true
		HTTPReturn(c, http.StatusOK, gin.H{HTTPReturnCode: int32(200), HTTPReturnMessage: "next"})
	})

	req := httptest.NewRequest(http.MethodPost, path, nil)
	w := httptest.NewRecorder()
	ginHandler.ServeHTTP(w, req)

	assert.False(t, nextCalled)
	returnBody := &ReturnErrMsg{}
	err := json.Unmarshal(w.Body.Bytes(), returnBody)
	assert.NoError(t, err)
	assert.Equal(t, int32(100), returnBody.Code)
	assert.Equal(t, "aborted", returnBody.Message)
}

func TestTimeoutMiddlewareLateHandlerWritesUseCopiedContext(t *testing.T) {
	paramtable.Get().Save(paramtable.Get().HTTPCfg.RequestTimeoutMs.Key, "10")
	t.Cleanup(func() {
		paramtable.Get().Reset(paramtable.Get().HTTPCfg.RequestTimeoutMs.Key)
	})

	ginHandler := gin.New()
	path := "/middleware/timeout/late-write"
	originalCtx := make(chan *gin.Context, 1)
	handlerCtx := make(chan *gin.Context, 1)
	lateWriteDone := make(chan struct{}, 1)

	ginHandler.Use(func(c *gin.Context) {
		originalCtx <- c
		c.Next()
	})
	ginHandler.POST(path, timeoutMiddleware(func(c *gin.Context) {
		assert.Nil(t, requestutil.ConditionalWriteStateFromContext(c.Request.Context()))
		handlerCtx <- c
		<-c.Request.Context().Done()
		HTTPAbortReturn(c, http.StatusOK, gin.H{HTTPReturnCode: int32(12345), HTTPReturnMessage: "late write"})
		lateWriteDone <- struct{}{}
	}))

	req := httptest.NewRequest(http.MethodPost, path, nil)
	w := httptest.NewRecorder()
	ginHandler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusRequestTimeout, w.Code)
	returnBody := &ReturnErrMsg{}
	err := json.Unmarshal(w.Body.Bytes(), returnBody)
	assert.NoError(t, err)
	assert.Equal(t, merr.TimeoutCode, returnBody.Code)
	assert.Equal(t, "request timeout", returnBody.Message)
	assert.NotContains(t, w.Body.String(), "late write")

	ctx := <-originalCtx
	copiedCtx := <-handlerCtx
	assert.False(t, ctx == copiedCtx)
	select {
	case <-lateWriteDone:
	case <-time.After(time.Second):
		t.Fatal("late handler write did not finish")
	}

	value, ok := ctx.Get(HTTPReturnCode)
	assert.True(t, ok)
	assert.Equal(t, merr.TimeoutCode, value)
	value, ok = ctx.Get(HTTPReturnMessage)
	assert.True(t, ok)
	assert.Equal(t, "request timeout", value)
}

func TestAccessLogConsistencyLevelAfterTimeout(t *testing.T) {
	// enable access log with a formatter that reads $consistency_level so the
	// write path formats the resolved consistency level
	paramtable.Get().Save(paramtable.Get().HTTPCfg.RequestTimeoutMs.Key, "10")
	paramtable.Get().Save("proxy.accessLog.enable", "true")
	paramtable.Get().Save("proxy.accessLog.formatters.base.format", "$consistency_level")
	t.Cleanup(func() {
		paramtable.Get().Reset(paramtable.Get().HTTPCfg.RequestTimeoutMs.Key)
		paramtable.Get().Reset("proxy.accessLog.enable")
		paramtable.Get().Reset("proxy.accessLog.formatters.base.format")
	})
	accesslog.InitAccessLogger(paramtable.Get())

	ginHandler := gin.New()
	path := "/middleware/accesslog-timeout"
	ginHandler.Use(accesslog.AccessLogMiddleware)
	ginHandler.POST(path, timeoutMiddleware(func(c *gin.Context) {
		// late task PreExecute: keep resolving the consistency level after the
		// client has already seen the timeout response. The access log is
		// written concurrently by AccessLogMiddleware, so actualConsistencyLevel
		// must be read/written in a race-free way.
		<-c.Request.Context().Done()
		for i := 0; i < 50; i++ {
			accesslog.SetActualConsistencyLevel(c.Request.Context(), commonpb.ConsistencyLevel_Bounded)
		}
	}))

	req := httptest.NewRequest(http.MethodPost, path, nil)
	w := httptest.NewRecorder()
	ginHandler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusRequestTimeout, w.Code)
}

func TestRestfulSizeMiddlewarePreservesRequestContextCancel(t *testing.T) {
	ginHandler := gin.New()
	app := ginHandler.Group("")
	path := "/middleware/restful-size/context-cancel"

	requestCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	observed := make(chan error, 1)

	app.POST(path, restfulSizeMiddleware(timeoutMiddleware(func(c *gin.Context) {
		ctx := c.Request.Context()
		cancel()
		select {
		case <-ctx.Done():
			observed <- ctx.Err()
		case <-time.After(100 * time.Millisecond):
			observed <- errors.New("request context was not canceled")
		}
	}), false))

	req := httptest.NewRequest(http.MethodPost, path, nil).WithContext(requestCtx)
	w := httptest.NewRecorder()
	ginHandler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.True(t, errors.Is(<-observed, context.Canceled))
}

func TestConditionalUpsertTimeoutResponse(t *testing.T) {
	paramtable.Init()
	for _, timerExit := range []bool{false, true} {
		for _, submitted := range []bool{false, true} {
			t.Run(fmt.Sprintf("timer=%t/submitted=%t", timerExit, submitted), func(t *testing.T) {
				key := paramtable.Get().HTTPCfg.RequestTimeoutMs.Key
				require.NoError(t, paramtable.Get().Save(key, "20"))
				t.Cleanup(func() { paramtable.Get().Reset(key) })
				timer := time.NewTimer(time.Hour)
				defer timer.Stop()
				patch := mockey.Mock(time.NewTimer).Return(timer).Build()
				defer patch.UnPatch()
				release, done := make(chan struct{}), make(chan struct{})
				defer func() {
					close(release)
					<-done
				}()
				router := gin.New()
				router.POST("/upsert", upsertTimeoutMiddleware(func(c *gin.Context) {
					defer close(done)
					state := requestutil.ConditionalWriteStateFromContext(c.Request.Context())
					if submitted {
						assert.True(t, state.TryAppend())
					}
					if timerExit {
						timer.Reset(0)
						<-release
						assert.Equal(t, submitted, state.TryAppend(), "a pre-submission timeout must close the append gate")
						return
					}
					task := dml.NewUpsertTask(c.Request.Context(), &proxy.Proxy{}, &milvuspb.UpsertRequest{
						WriteCondition: &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT},
					}, nil)
					err := task.WaitToFinish()
					HTTPAbortReturn(c, http.StatusOK, gin.H{HTTPReturnCode: merr.Code(err), HTTPReturnMessage: err.Error()})
				}))
				response := httptest.NewRecorder()
				router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/upsert", nil))
				var body ReturnErrMsg
				require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
				want := merr.TimeoutCode
				if submitted {
					want = 112
				}
				require.Equal(t, want, body.Code)
				if timerExit {
					require.Equal(t, http.StatusRequestTimeout, response.Code)
				} else {
					require.Equal(t, http.StatusOK, response.Code)
				}
			})
		}
	}
}

func TestTimeoutMiddlewarePassesDeadline(t *testing.T) {
	ginHandler := gin.Default()
	app := ginHandler.Group("")
	path := "/middleware/timeout/deadline"
	app.POST(path, timeoutMiddleware(func(c *gin.Context) {
		assert.Nil(t, requestutil.ConditionalWriteStateFromContext(c.Request.Context()))
		deadline, ok := c.Request.Context().Deadline()
		assert.True(t, ok)
		assert.LessOrEqual(t, time.Until(deadline), 3*time.Second)
		assert.Greater(t, time.Until(deadline), time.Second)
	}))

	req := httptest.NewRequest(http.MethodPost, path, nil)
	req.Header.Set(mhttp.HTTPHeaderRequestTimeout, "3")
	w := httptest.NewRecorder()

	ginHandler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
}

func TestTimeoutMiddlewareRejectsInvalidRequestTimeout(t *testing.T) {
	for _, requestTimeout := range []string{"3.5", "abc"} {
		t.Run(requestTimeout, func(t *testing.T) {
			ginHandler := gin.New()
			path := "/middleware/timeout/invalid"
			called := make(chan struct{}, 1)
			ginHandler.POST(path, timeoutMiddleware(func(c *gin.Context) {
				called <- struct{}{}
				HTTPReturn(c, http.StatusOK, gin.H{HTTPReturnCode: merr.Code(nil)})
			}))

			req := httptest.NewRequest(http.MethodPost, path, nil)
			req.Header.Set(mhttp.HTTPHeaderRequestTimeout, requestTimeout)
			w := httptest.NewRecorder()
			ginHandler.ServeHTTP(w, req)

			assert.Equal(t, http.StatusOK, w.Code)
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.NoError(t, err)
			assert.Equal(t, merr.Code(merr.ErrParameterInvalid), returnBody.Code)
			assert.Contains(t, returnBody.Message, mhttp.HTTPHeaderRequestTimeout)
			assert.Contains(t, returnBody.Message, requestTimeout)

			select {
			case <-called:
				t.Fatal("handler was invoked for invalid Request-Timeout")
			default:
			}
		})
	}
}

func TestDocInDocOutCreateCollection(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	postTestCases := []requestBodyTestCase{}
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().CreateCollection(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Times(1)
	testEngine := initHTTPServerV2(mp, false)
	path := versionalV2(CollectionCategory, CreateAction)

	const baseRequestBody = `{
		"collectionName": "doc_in_doc_out_demo",
		"schema": {
			"autoId": false,
			"enableDynamicField": false,
			"fields": [
				{
					"fieldName": "my_id",
					"dataType": "Int64",
					"isPrimary": true
				},
				{
					"fieldName": "document_content",
					"dataType": "VarChar",
					"elementTypeParams": {
						"max_length": "9000"
					}
				},
				{
					"fieldName": "sparse_vector_1",
					"dataType": "SparseFloatVector"
				}
			],
			"functions": %s
		}
	}`

	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(fmt.Sprintf(baseRequestBody, `[
			{
				"name": "bm25_fn_1",
				"type": "BM25",
				"inputFieldNames": ["document_content"],
				"outputFieldNames": ["sparse_vector_1"]
			}
		]`)),
	})

	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(fmt.Sprintf(baseRequestBody, `[
			{
				"name": "bm25_fn_1",
				"type": "BM25_",
				"inputFieldNames": ["document_content"],
				"outputFieldNames": ["sparse_vector_1"]
			}
		]`)),
		errMsg:  "Unsupported function type: BM25_",
		errCode: 1100,
	})

	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(fmt.Sprintf(baseRequestBody, `[
			{
				"name": "bm25_fn_1",
				"inputFieldNames": ["document_content"],
				"outputFieldNames": ["sparse_vector_1"]
			}
		]`)),
		errMsg:  "Unsupported function type:", // unprovided function type is empty string
		errCode: 1100,
	})

	for _, testcase := range postTestCases {
		sendReqAndVerify(t, testEngine, "post"+testcase.path, http.MethodPost, testcase)
	}
}

func TestDocInDocOutCreateCollectionQuickDisallowFunction(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	testEngine := initHTTPServerV2(mp, false)
	path := versionalV2(CollectionCategory, CreateAction)

	const baseRequestBody = `{
		"collectionName": "doc_in_doc_out_demo",
		"dimension": 2,
		"idType": "Varchar",
		"schema": {
			"autoId": false,
			"enableDynamicField": false,
			"functions": [
				{
					"name": "bm25_fn_1",
					"type": "BM25",
					"inputFieldNames": ["document_content"],
					"outputFieldNames": ["sparse_vector_1"]
				}
			]
		}
	}`

	testcase := requestBodyTestCase{
		path:        path,
		requestBody: []byte(baseRequestBody),
		errMsg:      "functions are not supported for quickly create collection",
		errCode:     1100,
	}

	sendReqAndVerify(t, testEngine, "post"+testcase.path, http.MethodPost, testcase)
}

func TestDocInDocOutDescribeCollection(t *testing.T) {
	paramtable.Init()
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateDocInDocOutCollectionSchema(schemapb.DataType_Int64),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Once()
	mp.EXPECT().GetLoadState(mock.Anything, mock.Anything).Return(&DefaultLoadStateResp, nil).Once()
	mp.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&DefaultDescIndexesReqp, nil).Once()
	mp.EXPECT().ListAliases(mock.Anything, mock.Anything).Return(&milvuspb.ListAliasesResponse{
		Status:  &StatusSuccess,
		Aliases: []string{DefaultAliasName},
	}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)
	testcase := requestBodyTestCase{
		path:        versionalV2(CollectionCategory, DescribeAction),
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `"}`),
	}
	sendReqAndVerify(t, testEngine, testcase.path, http.MethodPost, testcase)
}

func TestDocInDocOutInsert(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	testEngine := initHTTPServerV2(mp, false)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateDocInDocOutCollectionSchema(schemapb.DataType_Int64),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Once()
	mp.EXPECT().Insert(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{Status: commonSuccessStatus, InsertCnt: int64(0), IDs: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{}}}}}, nil).Once()

	testcase := requestBodyTestCase{
		path:        versionalV2(EntityCategory, InsertAction),
		requestBody: []byte(`{"collectionName": "book", "data": [{"book_id": 0, "word_count": 0, "varchar_field": "some text"}]}`),
	}

	sendReqAndVerify(t, testEngine, testcase.path, http.MethodPost, testcase)
}

func TestTextFieldDMLV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	collSchema := generateTextCollectionSchema(false)
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         collSchema,
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Twice()

	assertTextFieldData := func(fieldsData []*schemapb.FieldData) {
		textFieldData := getFieldDataByName(fieldsData, FieldText)
		require.NotNil(t, textFieldData)
		assert.Equal(t, schemapb.DataType_Text, textFieldData.GetType())
		assert.Equal(t, []string{"rest text value"}, textFieldData.GetScalars().GetStringData().GetData())
	}
	mp.EXPECT().Insert(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.InsertRequest) (*milvuspb.MutationResult, error) {
		assertTextFieldData(req.GetFieldsData())
		return &milvuspb.MutationResult{
			Status:    commonSuccessStatus,
			InsertCnt: 1,
			IDs:       generateIDs(schemapb.DataType_Int64, 1),
		}, nil
	}).Once()
	mp.EXPECT().Upsert(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.UpsertRequest) (*milvuspb.MutationResult, error) {
		assertTextFieldData(req.GetFieldsData())
		return &milvuspb.MutationResult{
			Status:    commonSuccessStatus,
			UpsertCnt: 1,
			IDs:       generateIDs(schemapb.DataType_Int64, 1),
		}, nil
	}).Once()

	testEngine := initHTTPServerV2(mp, false)
	requestBody := []byte(`{
		"collectionName": "book",
		"data": [{
			"book_id": 1,
			"word_count": 10,
			"book_intro": [0.1, 0.2],
			"text_field": "rest text value"
		}]
	}`)
	for _, action := range []string{InsertAction, UpsertAction} {
		testcase := requestBodyTestCase{
			path:        versionalV2(EntityCategory, action),
			requestBody: requestBody,
		}
		sendReqAndVerify(t, testEngine, action, http.MethodPost, testcase)
	}
}

type dqlWriteRecorder struct {
	*httptest.ResponseRecorder
	writes int
}

func (w *dqlWriteRecorder) Write(data []byte) (int, error) {
	w.writes++
	return w.ResponseRecorder.Write(data)
}

func TestTextFieldQueryV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	collSchema := generateTextCollectionSchema(false)
	texts := make([]string, dqlJSONBatchRows+1)
	for i := range texts {
		texts[i] = "rest query text"
	}
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         collSchema,
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Once()
	mp.EXPECT().Query(mock.Anything, mock.Anything).Return(&milvuspb.QueryResults{
		Status:       commonSuccessStatus,
		OutputFields: []string{FieldText},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Text,
				FieldName: FieldText,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: texts},
						},
					},
				},
			},
		},
	}, nil).Once()

	testEngine := initHTTPServerV2(mp, false)
	req := httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, QueryAction), bytes.NewReader([]byte(`{
		"collectionName": "book",
		"filter": "book_id > 0",
		"outputFields": ["text_field"],
		"limit": 1000
	}`)))
	w := &dqlWriteRecorder{ResponseRecorder: httptest.NewRecorder()}
	testEngine.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)
	require.Greater(t, w.writes, 1, "the real Query handler must use batched writes, not the buffered fallback")

	resp := map[string]interface{}{}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, float64(0), resp[HTTPReturnCode])
	data := resp[HTTPReturnData].([]interface{})
	require.Len(t, data, len(texts))
	for _, row := range data {
		assert.Equal(t, "rest query text", row.(map[string]interface{})[FieldText])
	}
}

func TestDQLRoutesBatchResponse(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	t.Cleanup(func() { paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key) })
	paramtable.Get().Save(proxy.Params.QueryNodeCfg.StorageUsageTrackingEnabled.Key, "true")
	t.Cleanup(func() { paramtable.Get().Reset(proxy.Params.QueryNodeCfg.StorageUsageTrackingEnabled.Key) })

	ids := make([]int64, 257)
	scores := make([]float32, len(ids))
	for i := range ids {
		ids[i], scores[i] = int64(i), 0.5
	}
	fields := []*schemapb.FieldData{{
		Type: schemapb.DataType_Int64, FieldName: FieldBookID,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}},
		}},
	}}
	status := &commonpb.Status{ExtraInfo: map[string]string{
		"scanned_remote_bytes": "11", "scanned_total_bytes": "22", "cache_hit_ratio": "0.5", "report_value": "7",
	}}
	for _, action := range []string{GetAction, SearchAction, AdvancedSearchAction, HybridSearchAction} {
		t.Run(action, func(t *testing.T) {
			mp := mocks.NewMockProxy(t)
			mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
				Status: commonSuccessStatus, Schema: generateCollectionSchema(schemapb.DataType_Int64, false, true),
			}, nil).Once()
			body := gin.H{"collectionName": "book", "outputFields": []string{FieldBookID}, "limit": 129}
			if action == GetAction {
				body["id"] = ids
				mp.EXPECT().Query(mock.Anything, mock.Anything).Return(&milvuspb.QueryResults{
					Status: status, OutputFields: []string{FieldBookID}, FieldsData: fields,
				}, nil).Once()
			} else {
				result := &milvuspb.SearchResults{Status: status, Results: &schemapb.SearchResultData{
					NumQueries: 2, TopK: 129, Topks: []int64{128, 129},
					OutputFields: []string{FieldBookID}, FieldsData: fields, Scores: scores,
					Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
				}}
				vectors := [][]float32{{0.1, 0.2}, {0.3, 0.4}}
				if action == SearchAction {
					body["data"] = vectors
					result.Results.Recalls = []float32{0.5, 0.75}
					mp.EXPECT().Search(mock.Anything, mock.Anything).Return(result, nil).Once()
				} else {
					body["search"] = []gin.H{{"data": vectors, "annsField": FieldBookIntro, "limit": 129}}
					body["rerank"] = gin.H{"strategy": "rrf", "params": gin.H{"k": 60}}
					mp.EXPECT().HybridSearch(mock.Anything, mock.Anything).Return(result, nil).Once()
				}
			}
			encoded, err := json.Marshal(body)
			require.NoError(t, err)
			req := httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, action), bytes.NewReader(encoded))
			req.Header.Set(HTTPHeaderAllowInt64, "true")
			w := &dqlWriteRecorder{ResponseRecorder: httptest.NewRecorder()}
			initHTTPServerV2(mp, false).ServeHTTP(w, req)
			require.Equal(t, http.StatusOK, w.Code)
			var result map[string]interface{}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
			require.Equal(t, float64(0), result[HTTPReturnCode], w.Body.String())
			rows := result[HTTPReturnData].([]interface{})
			require.Len(t, rows, 257)
			for i, row := range rows {
				assert.Equal(t, float64(i), row.(map[string]interface{})[FieldBookID])
				if action != GetAction {
					assert.Equal(t, 0.5, row.(map[string]interface{})[HTTPReturnDistance])
				}
			}
			assert.Equal(t, float64(11), result[HTTPReturnScannedRemoteBytes])
			assert.Equal(t, float64(7), result[HTTPReturnCost])
			assert.Equal(t, float64(22), result[HTTPReturnScannedTotalBytes])
			assert.Equal(t, 0.5, result[HTTPReturnCacheHitRatio])
			if action != GetAction {
				assert.Equal(t, []interface{}{float64(128), float64(129)}, result[HTTPReturnTopks])
			}
			if action == SearchAction {
				assert.Equal(t, []interface{}{0.5, 0.75}, result[HTTPReturnRecalls])
			}
			require.Greater(t, w.writes, 1, "DQL rows must use batched writes rather than the whole-response recorder")
		})
	}
}

func TestDocInDocOutInsertInvalid(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	testEngine := initHTTPServerV2(mp, false)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateDocInDocOutCollectionSchema(schemapb.DataType_Int64),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Once()
	// function output field data is now passed through to proxy for validation
	insertErr := errors.Wrap(merr.ErrInvalidInsertData, "not allowed to provide data for BM25 function output field")
	mp.EXPECT().Insert(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{
		Status: merr.Status(insertErr),
	}, nil).Once()

	testcase := requestBodyTestCase{
		path:        versionalV2(EntityCategory, InsertAction),
		requestBody: []byte(`{"collectionName": "book", "data": [{"book_id": 0, "word_count": 0, "book_intro": {"1": 0.1}, "varchar_field": "some text"}]}`),
		errCode:     1804,
		errMsg:      "not allowed to provide data for BM25 function output field",
	}

	sendReqAndVerify(t, testEngine, testcase.path, http.MethodPost, testcase)
}

func TestSearchWithRerank(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	testEngine := initHTTPServerV2(mp, false)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, true, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Once()
	mp.EXPECT().Search(mock.Anything, mock.Anything).Return(&milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{
		TopK:         int64(3),
		OutputFields: []string{FieldWordCount},
		FieldsData:   generateFieldData(),
		Ids:          generateIDs(schemapb.DataType_Int64, 3),
		Scores:       DefaultScores,
	}}, nil).Once()

	testcase := requestBodyTestCase{
		path: versionalV2(EntityCategory, SearchAction),
		requestBody: []byte(`{
                                         "collectionName": "book",
                                         "data": [[0.1, 0.2]],
                                         "limit": 4,
                                         "outputFields": ["word_count"],
                                         "functionScore": {
                                             "functions": [{
                                                  "name": "testRank",
                                                  "description": "",
                                                  "type": "Rerank",
                                                  "inputFieldNames": ["FieldWordCount"],
                                                  "params": {"name": "decay"}
                                          }]}}`),
	}
	sendReqAndVerify(t, testEngine, testcase.path, http.MethodPost, testcase)
}

func TestHybridSearchWithRerank(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	testEngine := initHTTPServerV2(mp, false)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, true, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Once()

	mp.EXPECT().HybridSearch(mock.Anything, mock.MatchedBy(func(req *milvuspb.HybridSearchRequest) bool {
		return assert.ObjectsAreEqual([]string{"part_a"}, req.GetPartitionNames())
	})).Return(&milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{
		TopK:         int64(3),
		OutputFields: []string{FieldWordCount},
		FieldsData:   generateFieldData(),
		Ids:          generateIDs(schemapb.DataType_Int64, 3),
		Scores:       DefaultScores,
	}}, nil).Once()

	queryTestCases := requestBodyTestCase{
		path:        versionalV2(EntityCategory, HybridSearchAction),
		requestBody: []byte(`{"collectionName": "hello_milvus", "partitionNames": ["part_a"], "search": [{"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3}, {"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3}], "functionScore": {"functions": [{"name": "testRank", "type": "Rerank", "inputFieldNames": ["FieldWordCount"], "params": {"name": "decay"}}]}}`),
	}
	sendReqAndVerify(t, testEngine, queryTestCases.path, http.MethodPost, queryTestCases)
}

// TestSearchCollectionWithoutVectorField: search, search by primary keys and
// hybrid search on a collection without a vector field return the error of the
// Proxy, not a request body error, and never reach the Proxy.
func TestSearchCollectionWithoutVectorField(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	schema := &schemapb.CollectionSchema{
		Name: DefaultCollectionName,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int32},
		},
	}
	mp := mocks.NewMockProxy(t)
	testEngine := initHTTPServerV2(mp, false)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         schema,
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Times(5)

	errCode := merr.Code(merr.ErrParameterInvalid)
	errMsg := "collection book has no vector field, search is not supported"
	for name, tc := range map[string]requestBodyTestCase{
		"search with annsField": {
			path:        versionalV2(EntityCategory, SearchAction),
			requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "vec", "limit": 3}`),
		},
		"search without annsField": {
			path:        versionalV2(EntityCategory, SearchAction),
			requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "limit": 3}`),
		},
		"search by ids": {
			path:        versionalV2(EntityCategory, SearchAction),
			requestBody: []byte(`{"collectionName": "book", "ids": [1, 2], "limit": 3}`),
		},
		"hybrid search": {
			path:        versionalV2(EntityCategory, HybridSearchAction),
			requestBody: []byte(`{"collectionName": "book", "search": [{"data": [[0.1, 0.2]], "annsField": "vec", "limit": 3}], "rerank": {"strategy": "rrf", "params": {"k": 1}}, "limit": 3}`),
		},
		"advanced search": {
			path:        versionalV2(EntityCategory, AdvancedSearchAction),
			requestBody: []byte(`{"collectionName": "book", "search": [{"data": [[0.1, 0.2]], "annsField": "vec", "limit": 3}], "rerank": {"strategy": "rrf", "params": {"k": 1}}, "limit": 3}`),
		},
	} {
		tc.errCode = errCode
		tc.errMsg = errMsg
		sendReqAndVerify(t, testEngine, name, http.MethodPost, tc)
	}
}

// TestSearchStructVectorOnlyWithoutAnnsField: on a collection whose only vector
// is a struct sub-field, search and hybrid sub-searches without annsField build
// the placeholder from that sub-field and leave anns_field empty, so the proxy
// picks the same default.
func TestSearchStructVectorOnlyWithoutAnnsField(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	isDefaultSubFieldSearch := func(params []*commonpb.KeyValuePair, placeholderGroup []byte) bool {
		annsField, err := funcutil.GetAttrByKeyFromRepeatedKV(proxy.AnnsFieldKey, params)
		if err != nil || annsField != "" {
			return false
		}
		group := &commonpb.PlaceholderGroup{}
		if proto.Unmarshal(placeholderGroup, group) != nil || len(group.GetPlaceholders()) != 1 {
			return false
		}
		placeholder := group.GetPlaceholders()[0]
		return placeholder.GetType() == commonpb.PlaceholderType_FloatVector &&
			len(placeholder.GetValues()) == 1 && len(placeholder.GetValues()[0]) == 16
	}
	emptyResults := &milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{
		Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{}}},
	}}

	mp := mocks.NewMockProxy(t)
	testEngine := initHTTPServerV2(mp, false)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         buildStructVectorOnlyTestSchema(),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Twice()
	mp.EXPECT().Search(mock.Anything, mock.MatchedBy(func(req *milvuspb.SearchRequest) bool {
		return isDefaultSubFieldSearch(req.GetSearchParams(), req.GetPlaceholderGroup())
	})).Return(emptyResults, nil).Once()
	mp.EXPECT().HybridSearch(mock.Anything, mock.MatchedBy(func(req *milvuspb.HybridSearchRequest) bool {
		if len(req.GetRequests()) != 2 {
			return false
		}
		for _, sub := range req.GetRequests() {
			if !isDefaultSubFieldSearch(sub.GetSearchParams(), sub.GetPlaceholderGroup()) {
				return false
			}
		}
		return true
	})).Return(emptyResults, nil).Once()

	sendReqAndVerify(t, testEngine, "search", http.MethodPost, requestBodyTestCase{
		path:        versionalV2(EntityCategory, SearchAction),
		requestBody: []byte(`{"collectionName": "c_test", "data": [[0.1, 0.2, 0.3, 0.4]], "limit": 3}`),
	})
	sendReqAndVerify(t, testEngine, "hybrid_search", http.MethodPost, requestBodyTestCase{
		path:        versionalV2(EntityCategory, HybridSearchAction),
		requestBody: []byte(`{"collectionName": "c_test", "search": [{"data": [[0.1, 0.2, 0.3, 0.4]], "metricType": "IP", "limit": 3}, {"data": [[0.4, 0.3, 0.2, 0.1]], "metricType": "IP", "limit": 3}], "rerank": {"strategy": "rrf", "params": {"k": 1}}}`),
	})
}

func TestHybridSearchWithFunctionChain(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	testEngine := initHTTPServerV2(mp, false)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, true, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Once()

	mp.EXPECT().HybridSearch(mock.Anything, mock.MatchedBy(func(req *milvuspb.HybridSearchRequest) bool {
		if len(req.GetFunctionChains()) != 1 {
			return false
		}
		if len(req.GetRequests()) != 2 || len(req.GetRequests()[0].GetFunctionChains()) != 2 ||
			len(req.GetRequests()[1].GetFunctionChains()) != 0 {
			return false
		}
		subL0ChainPB := req.GetRequests()[0].GetFunctionChains()[0]
		if subL0ChainPB.GetStage() != schemapb.FunctionChainStage_FunctionChainStageL0Rerank ||
			len(subL0ChainPB.GetOps()) != 1 || subL0ChainPB.GetOps()[0].GetOp() != "map" {
			return false
		}
		subL0Expr := subL0ChainPB.GetOps()[0].GetExpr()
		if subL0Expr.GetName() != "xgboost" || len(subL0Expr.GetArgs()) != 1 ||
			subL0Expr.GetArgs()[0].GetColumn().GetName() != "book_id" ||
			subL0Expr.GetParams()["model_resource"].GetStringValue() != "test-model" {
			return false
		}
		subL1ChainPB := req.GetRequests()[0].GetFunctionChains()[1]
		if subL1ChainPB.GetStage() != schemapb.FunctionChainStage_FunctionChainStageL1Rerank ||
			len(subL1ChainPB.GetOps()) != 1 || subL1ChainPB.GetOps()[0].GetOp() != "limit" ||
			subL1ChainPB.GetOps()[0].GetParams()["limit"].GetInt64Value() != 2 {
			return false
		}
		chainPB := req.GetFunctionChains()[0]
		if chainPB.GetStage() != schemapb.FunctionChainStage_FunctionChainStageL2Rerank ||
			len(chainPB.GetOps()) != 1 || chainPB.GetOps()[0].GetOp() != "merge" {
			return false
		}

		keys := make(map[string]string, len(req.GetRankParams()))
		for _, param := range req.GetRankParams() {
			keys[param.GetKey()] = param.GetValue()
		}
		_, hasStrategy := keys[proxy.RankTypeKey]
		_, hasParams := keys[proxy.ParamsKey]
		return hasStrategy && hasParams && keys[proxy.RankTypeKey] == "" && keys[proxy.ParamsKey] == "null" &&
			keys[proxy.LimitKey] == "2" && keys[proxy.OffsetKey] == "1" && keys[ParamRoundDecimal] == "-1"
	})).Return(&milvuspb.SearchResults{
		Status:  commonSuccessStatus,
		Results: &schemapb.SearchResultData{},
	}, nil).Once()

	testcase := requestBodyTestCase{
		path: versionalV2(EntityCategory, HybridSearchAction),
		requestBody: []byte(`{
			"collectionName": "hello_milvus",
			"search": [
				{
					"data": [[0.1, 0.2]],
					"annsField": "book_intro",
					"metricType": "L2",
					"limit": 3,
					"functionChains": [
						{
							"name": "sub_l0_rerank",
							"stage": "FunctionChainStageL0Rerank",
							"ops": [{
								"op": "map",
								"outputs": ["$score"],
								"expr": {
									"name": "xgboost",
									"args": [{"column": "book_id"}],
									"params": {"model_resource": "test-model"}
								}
							}]
						},
						{
							"name": "sub_l1_rerank",
							"stage": "FunctionChainStageL1Rerank",
							"ops": [{"op": "limit", "params": {"limit": 2}}]
						}
					]
				},
				{"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3}
			],
			"limit": 2,
			"offset": 1,
			"functionChains": [{
				"name": "hybrid_rerank",
				"stage": "FunctionChainStageL2Rerank",
				"ops": [{"op": "merge", "params": {"strategy": "rrf"}}]
			}]
		}`),
	}
	sendReqAndVerify(t, testEngine, testcase.path, http.MethodPost, testcase)
}

func TestHybridSearchRejectsInvalidSubSearchFunctionChain(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	testEngine := initHTTPServerV2(mp, false)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, true, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Once()

	testcase := requestBodyTestCase{
		path: versionalV2(EntityCategory, HybridSearchAction),
		requestBody: []byte(`{
			"collectionName": "hello_milvus",
			"search": [{
				"data": [[0.1, 0.2]],
				"annsField": "book_intro",
				"metricType": "L2",
				"limit": 3,
				"functionChains": [{"stage": "BadStage", "ops": [{"op": "limit"}]}]
			}]
		}`),
		errCode: 1100,
		errMsg:  "unsupported function chain stage",
	}
	sendReqAndVerify(t, testEngine, testcase.path, http.MethodPost, testcase)
}

func TestHybridSearchKeepsFunctionChainWithRerank(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
	mp := mocks.NewMockProxy(t)
	testEngine := initHTTPServerV2(mp, false)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, true, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Once()
	mp.EXPECT().HybridSearch(mock.Anything, mock.MatchedBy(func(req *milvuspb.HybridSearchRequest) bool {
		if len(req.GetFunctionChains()) != 1 {
			return false
		}
		params := make(map[string]string, len(req.GetRankParams()))
		for _, param := range req.GetRankParams() {
			params[param.GetKey()] = param.GetValue()
		}
		return params[proxy.RankTypeKey] == "rrf" && params[proxy.ParamsKey] == `{"k":60}`
	})).Return(&milvuspb.SearchResults{
		Status:  commonSuccessStatus,
		Results: &schemapb.SearchResultData{},
	}, nil).Once()

	testcase := requestBodyTestCase{
		path: versionalV2(EntityCategory, HybridSearchAction),
		requestBody: []byte(`{
			"collectionName": "hello_milvus",
			"search": [
				{"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3}
			],
			"limit": 2,
			"rerank": {"strategy": "rrf", "params": {"k": 60}},
			"functionChains": [{
				"name": "hybrid_rerank",
				"stage": "FunctionChainStageL2Rerank",
				"ops": [{"op": "merge", "params": {"strategy": "rrf"}}]
			}]
		}`),
	}
	sendReqAndVerify(t, testEngine, testcase.path, http.MethodPost, testcase)
}

func TestDocInDocOutSearch(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	testEngine := initHTTPServerV2(mp, false)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateDocInDocOutCollectionSchema(schemapb.DataType_Int64),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Once()
	mp.EXPECT().Search(mock.Anything, mock.Anything).Return(&milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{
		TopK:         int64(3),
		OutputFields: []string{FieldWordCount},
		FieldsData:   generateFieldData(),
		Ids:          generateIDs(schemapb.DataType_Int64, 3),
		Scores:       DefaultScores,
	}}, nil).Once()

	testcase := requestBodyTestCase{
		path:        versionalV2(EntityCategory, SearchAction),
		requestBody: []byte(`{"collectionName": "book", "data": ["query data"], "limit": 4, "outputFields": ["word_count"]}`),
	}

	sendReqAndVerify(t, testEngine, testcase.path, http.MethodPost, testcase)
}

func TestCreateIndex(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	postTestCases := []requestBodyTestCase{}
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().CreateIndex(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Twice()
	testEngine := initHTTPServerV2(mp, false)
	path := versionalV2(IndexCategory, CreateAction)
	// the previous format
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "indexParams": [{"fieldName": "book_intro", "indexName": "book_intro_vector", "metricType": "L2", "params": {"index_type": "L2", "nlist": 10}}]}`),
	})
	// the current format
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "indexParams": [{"fieldName": "book_intro", "indexName": "book_intro_vector", "metricType": "L2", "indexType": "L2", "params":{"nlist": 10}}]}`),
	})

	for _, testcase := range postTestCases {
		t.Run("post"+testcase.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, testcase.path, bytes.NewReader(testcase.requestBody))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			fmt.Println(w.Body.String())
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.Nil(t, err)
			assert.Equal(t, testcase.errCode, returnBody.Code)
			if testcase.errCode != 0 {
				assert.Equal(t, testcase.errMsg, returnBody.Message)
			}
		})
	}
}

func TestCreateIndexSuccessHints(t *testing.T) {
	paramtable.Init()
	require.NoError(t, paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false"))
	t.Cleanup(func() { paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key) })

	for _, collectionCreate := range []bool{false, true} {
		for _, withHints := range []bool{false, true} {
			t.Run(fmt.Sprintf("collection=%t/hints=%t", collectionCreate, withHints), func(t *testing.T) {
				mp := mocks.NewMockProxy(t)
				mp.EXPECT().CreateIndex(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, req *milvuspb.CreateIndexRequest) (*commonpb.Status, error) {
					if withHints {
						return merr.Success("JSON flat index ignored"), nil
					}
					return merr.Success(), nil
				}).Twice()
				body := map[string]interface{}{
					"collectionName": DefaultCollectionName,
					"indexParams": []map[string]interface{}{
						{"fieldName": "metadata", "indexName": "metadata_flat", "indexType": "INVERTED", "params": map[string]string{"json_cast_type": "JSON"}},
						{"fieldName": "attributes", "indexName": "attributes_flat", "indexType": "INVERTED", "params": map[string]string{"json_cast_type": "JSON"}},
					},
				}
				path := versionalV2(IndexCategory, CreateAction)
				if collectionCreate {
					path = versionalV2(CollectionCategory, CreateAction)
					mp.EXPECT().CreateCollection(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()
					mp.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()
					body["schema"] = map[string]interface{}{"fields": []map[string]interface{}{
						{"fieldName": "id", "dataType": "Int64", "isPrimary": true},
						{"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": map[string]int{"dim": 2}},
						{"fieldName": "metadata", "dataType": "JSON"},
						{"fieldName": "attributes", "dataType": "JSON"},
					}}
				}
				payload, err := json.Marshal(body)
				require.NoError(t, err)
				w := httptest.NewRecorder()
				initHTTPServerV2(mp, false).ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, bytes.NewReader(payload)))
				require.Equal(t, http.StatusOK, w.Code)
				require.Equal(t, int64(0), gjson.GetBytes(w.Body.Bytes(), HTTPReturnCode).Int())
				message := gjson.GetBytes(w.Body.Bytes(), HTTPReturnMessage)
				if withHints {
					assert.Equal(t, `field "metadata", index "metadata_flat": JSON flat index ignored; field "attributes", index "attributes_flat": JSON flat index ignored`, message.String())
				} else {
					assert.False(t, message.Exists())
				}
			})
		}
	}
}

func TestCompact(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	postTestCases := []requestBodyTestCase{}
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().ManualCompaction(mock.Anything, mock.Anything).Return(&milvuspb.ManualCompactionResponse{CompactionID: 1}, nil).Once()
	mp.EXPECT().ManualCompaction(mock.Anything, mock.Anything).Return(
		&milvuspb.ManualCompactionResponse{
			Status: &commonpb.Status{
				Code:   1100,
				Reason: "mock",
			},
		}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)
	path := versionalV2(CollectionCategory, CompactAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"test"}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"invalid_name"}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	mp.EXPECT().GetCompactionState(mock.Anything, mock.Anything).Return(&milvuspb.GetCompactionStateResponse{}, nil).Once()
	mp.EXPECT().GetCompactionState(mock.Anything, mock.Anything).Return(
		&milvuspb.GetCompactionStateResponse{
			Status: &commonpb.Status{
				Code:   1100,
				Reason: "mock",
			},
		}, nil).Once()
	path = versionalV2(CollectionCategory, CompactionStateAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"test"}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"invalid_name"}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	for _, testcase := range postTestCases {
		t.Run("post"+testcase.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, testcase.path, bytes.NewReader(testcase.requestBody))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			fmt.Println(w.Body.String())
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.Nil(t, err)
			assert.Equal(t, testcase.errCode, returnBody.Code)
			if testcase.errCode != 0 {
				assert.Equal(t, testcase.errMsg, returnBody.Message)
			}
		})
	}
}

func TestFlush(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	postTestCases := []requestBodyTestCase{}
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().Flush(mock.Anything, mock.Anything).Return(&milvuspb.FlushResponse{
		Status: merr.Success(),
		CollSegIDs: map[string]*schemapb.LongArray{
			"test": {Data: []int64{1}},
		},
		CollFlushTs: map[string]uint64{
			"test": 100,
		},
	}, nil).Once()
	mp.EXPECT().GetFlushState(mock.Anything, mock.MatchedBy(func(req *milvuspb.GetFlushStateRequest) bool {
		return req.GetCollectionName() == "test" && req.GetFlushTs() == 100 && assert.ObjectsAreEqual([]int64{1}, req.GetSegmentIDs())
	})).Return(&milvuspb.GetFlushStateResponse{
		Status:  merr.Success(),
		Flushed: true,
	}, nil).Once()
	mp.EXPECT().Flush(mock.Anything, mock.Anything).Return(
		&milvuspb.FlushResponse{
			Status: &commonpb.Status{
				Code:   1100,
				Reason: "mock",
			},
		}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)
	path := versionalV2(CollectionCategory, FlushAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"test"}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"invalid_name"}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	for _, testcase := range postTestCases {
		t.Run("post"+testcase.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, testcase.path, bytes.NewReader(testcase.requestBody))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			fmt.Println(w.Body.String())
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.Nil(t, err)
			assert.Equal(t, testcase.errCode, returnBody.Code)
			if testcase.errCode != 0 {
				assert.Equal(t, testcase.errMsg, returnBody.Message)
			}
		})
	}
}

func TestWaitForFlush(t *testing.T) {
	t.Run("missing flush timestamp", func(t *testing.T) {
		h := &HandlersV2{proxy: mocks.NewMockProxy(t)}
		err := h.waitForFlush(context.Background(), "", "test", &milvuspb.FlushResponse{
			CollSegIDs: map[string]*schemapb.LongArray{
				"test": {Data: []int64{1}},
			},
		})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "failed to get flush timestamp")
	})

	t.Run("get flush state rpc error", func(t *testing.T) {
		mp := mocks.NewMockProxy(t)
		mp.EXPECT().GetFlushState(mock.Anything, mock.Anything).Return(nil, errors.New("mock rpc")).Once()
		h := &HandlersV2{proxy: mp}
		err := h.waitForFlush(context.Background(), "", "test", &milvuspb.FlushResponse{
			CollSegIDs: map[string]*schemapb.LongArray{
				"test": {Data: []int64{1}},
			},
			CollFlushTs: map[string]uint64{
				"test": 100,
			},
		})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "mock rpc")
	})

	t.Run("context canceled before flush completes", func(t *testing.T) {
		mp := mocks.NewMockProxy(t)
		mp.EXPECT().GetFlushState(mock.Anything, mock.Anything).Return(&milvuspb.GetFlushStateResponse{
			Status: merr.Success(),
		}, nil).Once()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		h := &HandlersV2{proxy: mp}
		err := h.waitForFlush(ctx, "", "test", &milvuspb.FlushResponse{
			CollSegIDs: map[string]*schemapb.LongArray{
				"test": {Data: []int64{1}},
			},
			CollFlushTs: map[string]uint64{
				"test": 100,
			},
		})
		assert.ErrorIs(t, err, context.Canceled)
	})
}

func TestDatabase(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	postTestCases := []requestBodyTestCase{}
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().CreateDatabase(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().CreateDatabase(mock.Anything, mock.Anything).Return(
		&commonpb.Status{
			Code:   1100,
			Reason: "mock",
		}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)
	path := versionalV2(DataBaseCategory, CreateAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"dbName":"test"}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"dbName":"invalid_name"}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	mp.EXPECT().DropDatabase(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().DropDatabase(mock.Anything, mock.Anything).Return(
		&commonpb.Status{
			Code:   1100,
			Reason: "mock",
		}, nil).Once()
	path = versionalV2(DataBaseCategory, DropAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"dbName":"test"}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"dbName":"mock"}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	mp.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return(&milvuspb.ListDatabasesResponse{DbNames: []string{"a", "b", "c"}, DbIds: []int64{100, 101, 102}}, nil).Once()
	mp.EXPECT().ListDatabases(mock.Anything, mock.Anything).Return(&milvuspb.ListDatabasesResponse{
		Status: &commonpb.Status{
			Code:   1100,
			Reason: "mock",
		},
	}, nil).Once()
	path = versionalV2(DataBaseCategory, ListAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"dbName":"test"}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"dbName":"mock"}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	mp.EXPECT().DescribeDatabase(mock.Anything, mock.Anything).Return(&milvuspb.DescribeDatabaseResponse{DbName: "test", DbID: 100}, nil).Once()
	mp.EXPECT().DescribeDatabase(mock.Anything, mock.Anything).Return(&milvuspb.DescribeDatabaseResponse{
		Status: &commonpb.Status{
			Code:   1100,
			Reason: "mock",
		},
	}, nil).Once()
	path = versionalV2(DataBaseCategory, DescribeAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"dbName":"test"}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"dbName":"mock"}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	mp.EXPECT().AlterDatabase(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().AlterDatabase(mock.Anything, mock.Anything).Return(
		&commonpb.Status{
			Code:   1100,
			Reason: "mock",
		}, nil).Once()
	path = versionalV2(DataBaseCategory, AlterAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"dbName":"test"}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"dbName":"mock"}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	mp.EXPECT().AlterDatabase(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().AlterDatabase(mock.Anything, mock.Anything).Return(
		&commonpb.Status{
			Code:   1100,
			Reason: "mock",
		}, nil).Once()
	path = versionalV2(DataBaseCategory, DropPropertiesAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"dbName":"test"}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"dbName":"mock"}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	mp.EXPECT().AlterDatabase(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().AlterDatabase(mock.Anything, mock.Anything).Return(
		&commonpb.Status{
			Code:   1100,
			Reason: "mock",
		}, nil).Once()
	path = versionalV2(DataBaseCategory, AlterPropertiesAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"dbName":"test"}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"dbName":"mock"}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	for _, testcase := range postTestCases {
		t.Run("post"+testcase.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, testcase.path, bytes.NewReader(testcase.requestBody))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			fmt.Println(w.Body.String())
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.Nil(t, err)
			assert.Equal(t, testcase.errCode, returnBody.Code)
			if testcase.errCode != 0 {
				assert.Equal(t, testcase.errMsg, returnBody.Message)
			}
		})
	}
}

func TestColletcionProperties(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	postTestCases := []requestBodyTestCase{}
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().AlterCollection(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().AlterCollection(mock.Anything, mock.Anything).Return(
		&commonpb.Status{
			Code:   1100,
			Reason: "mock",
		}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)
	path := versionalV2(CollectionCategory, AlterPropertiesAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"test", "properties":{"mmap": true}}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"mock", "properties":{"mmap": true}}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	mp.EXPECT().AlterCollection(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().AlterCollection(mock.Anything, mock.Anything).Return(
		&commonpb.Status{
			Code:   1100,
			Reason: "mock",
		}, nil).Once()
	path = versionalV2(CollectionCategory, DropPropertiesAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"test", "propertyKeys":["mmap"]}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"mock", "propertyKeys":["mmap"]}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	for _, testcase := range postTestCases {
		t.Run("post"+testcase.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, testcase.path, bytes.NewReader(testcase.requestBody))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			fmt.Println(w.Body.String())
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.Nil(t, err)
			assert.Equal(t, testcase.errCode, returnBody.Code)
			if testcase.errCode != 0 {
				assert.Equal(t, testcase.errMsg, returnBody.Message)
			}
		})
	}
}

func TestIndexProperties(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	postTestCases := []requestBodyTestCase{}
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().AlterIndex(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().AlterIndex(mock.Anything, mock.Anything).Return(
		&commonpb.Status{
			Code:   1100,
			Reason: "mock",
		}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)
	path := versionalV2(IndexCategory, AlterPropertiesAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"test", "indexName":"test", "properties":{"mmap": true}}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"mock", "indexName":"test", "properties":{"mmap": true}}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	mp.EXPECT().AlterIndex(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().AlterIndex(mock.Anything, mock.Anything).Return(
		&commonpb.Status{
			Code:   1100,
			Reason: "mock",
		}, nil).Once()
	path = versionalV2(IndexCategory, DropPropertiesAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"test","indexName":"test", "propertyKeys":["test"]}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"mock","indexName":"test", "propertyKeys":["test"]}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	for _, testcase := range postTestCases {
		t.Run("post"+testcase.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, testcase.path, bytes.NewReader(testcase.requestBody))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			fmt.Println(w.Body.String())
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.Nil(t, err)
			assert.Equal(t, testcase.errCode, returnBody.Code)
			if testcase.errCode != 0 {
				assert.Equal(t, testcase.errMsg, returnBody.Message)
			}
		})
	}
}

func TestDescribeIndexWithWarmup(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&milvuspb.DescribeIndexResponse{
		Status: &StatusSuccess,
		IndexDescriptions: []*milvuspb.IndexDescription{
			{
				IndexName: DefaultIndexName,
				FieldName: FieldBookIntro,
				Params: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: DefaultMetricType},
					{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
					{Key: common.WarmupKey, Value: "sync"},
				},
				State: commonpb.IndexState_Finished,
			},
		},
	}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)

	req := httptest.NewRequest(http.MethodPost, versionalV2(IndexCategory, DescribeAction),
		bytes.NewReader([]byte(`{"collectionName": "`+DefaultCollectionName+`", "indexName": "`+DefaultIndexName+`"}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)

	var resp map[string]any
	err := json.Unmarshal(w.Body.Bytes(), &resp)
	assert.Nil(t, err)
	assert.Equal(t, float64(0), resp["code"])
	data := resp["data"].([]any)
	assert.Equal(t, 1, len(data))
	indexInfo := data[0].(map[string]any)
	assert.Equal(t, "sync", indexInfo["warmup"])
}

func TestIndexAPIsRequireIndexName(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	testEngine := initHTTPServerV2(mp, false)

	postJSON := func(path, body string) map[string]any {
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(body)))
		w := httptest.NewRecorder()
		testEngine.ServeHTTP(w, req)
		assert.Equal(t, http.StatusOK, w.Code)
		var out map[string]any
		assert.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
		return out
	}

	// REST v2 describe/drop/alter_properties/drop_properties all require explicit indexName.
	for _, tc := range []struct {
		action string
		body   string
	}{
		{action: DescribeAction, body: `{"collectionName":"coll_a"}`},
		{action: DropAction, body: `{"collectionName":"coll_a"}`},
		{action: AlterPropertiesAction, body: `{"collectionName":"coll_a","properties":{"visible":false}}`},
		{action: DropPropertiesAction, body: `{"collectionName":"coll_a","propertyKeys":["visible"]}`},
	} {
		resp := postJSON(versionalV2(IndexCategory, tc.action), tc.body)
		assert.NotEqual(t, float64(0), resp["code"], "action=%s", tc.action)
	}

	// Explicit indexName succeeds for alter_properties with visible=false.
	mp.EXPECT().AlterIndex(mock.Anything, mock.MatchedBy(func(req *milvuspb.AlterIndexRequest) bool {
		return req.GetCollectionName() == "coll_a" && req.GetIndexName() == "idx_age" &&
			len(req.GetExtraParams()) == 1 && req.GetExtraParams()[0].GetKey() == common.IndexVisibleKey &&
			req.GetExtraParams()[0].GetValue() == "false"
	})).Return(commonSuccessStatus, nil).Once()
	alterResp := postJSON(versionalV2(IndexCategory, AlterPropertiesAction),
		`{"collectionName":"coll_a","indexName":"idx_age","properties":{"visible":false}}`)
	assert.Equal(t, float64(0), alterResp["code"])
}

func TestLoadCollectionPriority(t *testing.T) {
	paramtable.Init()
	key := paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key
	require.NoError(t, paramtable.Get().Save(key, "false"))
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Reset(key)) })

	mp := mocks.NewMockProxy(t)
	server := initHTTPServerV2(mp, false)
	path := versionalV2(CollectionCategory, LoadAction)
	for _, tc := range []struct {
		name   string
		body   string
		params map[string]string
	}{
		{"default", `{"dbName":"db","collectionName":"items"}`, nil},
		{"low", `{"dbName":"db","collectionName":"items","priority":"low"}`, map[string]string{common.LoadPriorityKey: "low"}},
		{"high", `{"dbName":"db","collectionName":"items","priority":"high"}`, map[string]string{common.LoadPriorityKey: "high"}},
	} {
		mp.EXPECT().LoadCollection(mock.Anything, mock.MatchedBy(func(req *milvuspb.LoadCollectionRequest) bool {
			return req.GetDbName() == "db" && req.GetCollectionName() == "items" && maps.Equal(req.GetLoadParams(), tc.params)
		})).Return(commonSuccessStatus, nil).Once()
		sendReqAndVerify(t, server, tc.name, http.MethodPost, requestBodyTestCase{
			path: path, requestBody: []byte(tc.body),
		})
	}
	sendReqAndVerify(t, server, "invalid type", http.MethodPost, requestBodyTestCase{
		path: path, requestBody: []byte(`{"collectionName":"items","priority":1}`),
		errCode: merr.Code(merr.ErrIncorrectParameterFormat),
	})
}

func TestLoadPartitionsPriority(t *testing.T) {
	paramtable.Init()
	key := paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key
	require.NoError(t, paramtable.Get().Save(key, "false"))
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Reset(key)) })

	mp := mocks.NewMockProxy(t)
	server := initHTTPServerV2(mp, false)
	path := versionalV2(PartitionCategory, LoadAction)
	for _, tc := range []struct {
		name   string
		body   string
		params map[string]string
	}{
		{"default", `{"dbName":"db","collectionName":"items","partitionNames":["p"]}`, nil},
		{"low", `{"dbName":"db","collectionName":"items","partitionNames":["p"],"priority":"low"}`, map[string]string{common.LoadPriorityKey: "low"}},
		{"high", `{"dbName":"db","collectionName":"items","partitionNames":["p"],"priority":"high"}`, map[string]string{common.LoadPriorityKey: "high"}},
	} {
		mp.EXPECT().LoadPartitions(mock.Anything, mock.MatchedBy(func(req *milvuspb.LoadPartitionsRequest) bool {
			return req.GetDbName() == "db" && req.GetCollectionName() == "items" && maps.Equal(req.GetLoadParams(), tc.params)
		})).Return(commonSuccessStatus, nil).Once()
		sendReqAndVerify(t, server, tc.name, http.MethodPost, requestBodyTestCase{
			path: path, requestBody: []byte(tc.body),
		})
	}
	sendReqAndVerify(t, server, "invalid type", http.MethodPost, requestBodyTestCase{
		path: path, requestBody: []byte(`{"collectionName":"items","partitionNames":["p"],"priority":1}`),
		errCode: merr.Code(merr.ErrIncorrectParameterFormat),
	})
}

func TestCollectionFieldProperties(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	postTestCases := []requestBodyTestCase{}
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().AlterCollectionField(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().AlterCollectionField(mock.Anything, mock.Anything).Return(
		&commonpb.Status{
			Code:   1100,
			Reason: "mock",
		}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)
	path := versionalV2(CollectionFieldCategory, AlterPropertiesAction)
	// success
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"test", "fieldName":"test", "fieldParams":{"max_length": 100}}`),
	})
	// mock fail
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName":"mock", "fieldName":"test", "fieldParams":{"max_length": 100}}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})

	for _, testcase := range postTestCases {
		t.Run("post"+testcase.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, testcase.path, bytes.NewReader(testcase.requestBody))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			fmt.Println(w.Body.String())
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.Nil(t, err)
			assert.Equal(t, testcase.errCode, returnBody.Code)
			if testcase.errCode != 0 {
				assert.Equal(t, testcase.errMsg, returnBody.Message)
			}
		})
	}
}

func TestCreateCollection(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	postTestCases := []requestBodyTestCase{}
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().CreateCollection(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.CreateCollectionRequest) (*commonpb.Status, error) {
		hasNegativeTTL := false
		for _, prop := range req.GetProperties() {
			if prop.GetKey() == common.CollectionTTLConfigKey && prop.GetValue() == "-100" {
				hasNegativeTTL = true
				break
			}
		}
		if hasNegativeTTL {
			for _, prop := range req.GetProperties() {
				if prop.GetKey() == "ttl.seconds" && prop.GetValue() == "-100" {
					return merr.Status(merr.WrapErrParameterInvalidMsg("unexpected ttl.seconds property forwarded")), nil
				}
			}
			return merr.Status(merr.WrapErrParameterInvalidMsg("collection TTL is out of range, expect [-1, 3155760000], got -100")), nil
		}
		return commonSuccessStatus, nil
	}).Times(17)
	mp.EXPECT().CreateIndex(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Times(8)
	mp.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Times(7)
	mp.EXPECT().CreateIndex(mock.Anything, mock.Anything).Return(commonErrorStatus, nil).Twice()
	mp.EXPECT().CreateCollection(mock.Anything, mock.Anything).Return(commonErrorStatus, nil).Twice()
	testEngine := initHTTPServerV2(mp, false)
	path := versionalV2(CollectionCategory, CreateAction)
	// quickly create collection
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `"}`),
		errMsg:      "dimension is required for quickly create collection(default metric type: COSINE): invalid parameter[expected=collectionName & dimension][actual=collectionName]",
		errCode:     1100, // ErrParameterInvalid
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "dimension": 2, "idType": "Varchar",` +
			`"params": {"max_length": "256", "enableDynamicField": "false", "shardsNum": "2", "consistencyLevel": "Strong", "ttlSeconds": "3600"}}`),
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "dimension": 2, "idType": "Varchar",` +
			`"params": {"max_length": "256", "enableDynamicField": false, "shardsNum": "2", "consistencyLevel": "Strong", "ttlSeconds": "3600"}}`),
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "dimension": 2, "idType": "Varchar",` +
			`"params": {"max_length": 256, "enableDynamicField": false, "shardsNum": 2, "consistencyLevel": "Strong", "ttlSeconds": 3600}}`),
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "dimension": 2, "idType": "Varchar",` +
			`"params": {"max_length": 256, "enableDynamicField": false, "shardsNum": 2, "consistencyLevel": "unknown", "ttlSeconds": 3600}}`),
		errMsg:  "consistencyLevel can only be [Strong, Session, Bounded, Eventually, Customized], default: Bounded: invalid parameter[expected=Strong, Session, Bounded, Eventually, Customized][actual=unknown]",
		errCode: 1100, // ErrParameterInvalid
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "dimension": 2, "idType": "Varchar",` +
			`"params": {"max_length": 256}, "properties": {"collection.ttl.seconds": -100}}`),
		errMsg:  "collection TTL is out of range, expect [-1, 3155760000], got -100: invalid parameter",
		errCode: 1100, // ErrParameterInvalid
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "dimension": 2, "idType": "Varchar",` +
			`"params": {"max_length": 256}, "properties": {"ttl.seconds": -100}}`),
		errMsg:  "collection TTL is out of range, expect [-1, 3155760000], got -100: invalid parameter",
		errCode: 1100, // ErrParameterInvalid
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "dimension": 2, "idType": "Varchar",` +
			`"params": {"max_length": 256, "ttlSeconds": 3600}, "properties": {"collection.ttl.seconds": 3600}}`),
		errMsg:  "collection TTL is specified multiple times: invalid parameter",
		errCode: 1100, // ErrParameterInvalid
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "dimension": 2, "idType": "Varchar",` +
			`"params": {"max_length": 256}, "properties": {"collection.ttl.seconds": 3600, "ttl.seconds": 3600}}`),
		errMsg:  "collection TTL is specified multiple times: invalid parameter",
		errCode: 1100, // ErrParameterInvalid
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "dimension": 2, "idType": "unknown"}`),
		errMsg:      "idType can only be [Int64, VarChar], default: Int64: invalid parameter[expected=Int64, Varchar][actual=unknown]",
		errCode:     1100, // ErrParameterInvalid
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "dimension": 2}`),
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "dimension": 2, "metricType": "L2"}`),
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
            "fields": [
                {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
                {"fieldName": "word_count", "dataType": "Int64", "isPartitionKey": false, "elementTypeParams": {}},
                {"fieldName": "partition_field", "dataType": "VarChar", "isPartitionKey": true, "elementTypeParams": {"max_length": 256}},
                {"fieldName": "book_intro", "dataType": "FloatVector", "elementTypeParams": {"dim": 2}}
            ]
        }, "params": {"partitionsNum": "32"}}`),
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
            "fields": [
                {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
                {"fieldName": "word_count", "dataType": "Int64", "elementTypeParams": {}},
                {"fieldName": "book_intro", "dataType": "FloatVector", "elementTypeParams": {"dim": 2}}
            ]
        }, "indexParams": [{"fieldName": "book_intro", "indexName": "book_intro_vector", "metricType": "L2"}]}`),
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
            "fields": [
                {"fieldName": "book_id", "dataType": "int64", "isPrimary": true, "elementTypeParams": {}},
                {"fieldName": "word_count", "dataType": "Int64", "elementTypeParams": {}},
                {"fieldName": "book_intro", "dataType": "FloatVector", "elementTypeParams": {"dim": 2}}
            ]
        }}`),
		errMsg:  "invalid parameter, data type int64 is invalid(case sensitive).",
		errCode: 1100, // ErrParameterInvalid
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
            "fields": [
                {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
				{"fieldName": "null_fid", "dataType": "Int64", "nullable": true},
				{"fieldName": "default_fid_bool", "dataType": "Bool", "defaultValue": true},
				{"fieldName": "default_fid_int8", "dataType": "Int8", "defaultValue": 10},
				{"fieldName": "default_fid_int16", "dataType": "Int16", "defaultValue": 10},
				{"fieldName": "default_fid_int32", "dataType": "Int32", "defaultValue": 10},
				{"fieldName": "default_fid_int64", "dataType": "Int64", "defaultValue": 10},
				{"fieldName": "default_fid_float32", "dataType": "Float", "defaultValue": 10},
				{"fieldName": "default_fid_double", "dataType": "Double", "defaultValue": 10},
				{"fieldName": "default_fid_varchar", "dataType": "VarChar", "defaultValue": "a"},
                {"fieldName": "word_count", "dataType": "Array", "elementDataType": "Int64", "elementTypeParams": {"max_capacity": 2}},
                {"fieldName": "book_intro", "dataType": "FloatVector", "elementTypeParams": {"dim": 2}}
            ]
        }}`),
	})
	// dim should not be specified for SparseFloatVector field
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
            "fields": [
                {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
                {"fieldName": "word_count", "dataType": "Int64", "isPartitionKey": false, "elementTypeParams": {}},
                {"fieldName": "partition_field", "dataType": "VarChar", "isPartitionKey": true, "elementTypeParams": {"max_length": 256}},
                {"fieldName": "book_intro", "dataType": "SparseFloatVector", "elementTypeParams": {}}
            ]
        }, "params": {"partitionsNum": "32"}}`),
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
            "fields": [
                {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
                {"fieldName": "word_count", "dataType": "Array", "elementDataType": "int64", "elementTypeParams": {}},
                {"fieldName": "book_intro", "dataType": "FloatVector", "elementTypeParams": {"dim": 2}}
            ]
        }}`),
		errMsg:  "invalid parameter, element data type int64 is invalid(case sensitive).",
		errCode: 1100, // ErrParameterInvalid
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
            "fields": [
                {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
                {"fieldName": "word_count", "dataType": "Int64","isClusteringKey":true, "elementTypeParams": {}},
                {"fieldName": "book_intro", "dataType": "FloatVector", "elementTypeParams": {"dim": 2}}
            ]
        }, "indexParams": [{"fieldName": "book_xxx", "indexName": "book_intro_vector", "metricType": "L2"}]}`),
		errMsg:  "missing required parameters, error: `book_xxx` hasn't defined in schema",
		errCode: 1802,
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
			        "fields": [
			            {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "isPartitionKey": true, "elementTypeParams": {}},
			            {"fieldName": "book_intro", "dataType": "FloatVector", "elementTypeParams": {"dim": 2}}
			        ]
			    }, "params": {"partitionKeyIsolation": "true"}}`),
	})
	// Struct sub-vector index via collection_create indexParams: the
	// structName[subName] form is registered in fieldNames so users can
	// create the sub-vector index alongside top-level indexes in one call.
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
	        "fields": [
	            {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
	            {"fieldName": "book_intro", "dataType": "FloatVector", "elementTypeParams": {"dim": 2}}
	        ],
	        "structFields": [{
	            "fieldName": "my_struct",
	            "fields": [
	                {"fieldName": "sub_vec", "dataType": "ArrayOfVector", "elementDataType": "FloatVector", "elementTypeParams": {"dim": 2, "max_capacity": 4}}
	            ]
	        }]
	    }, "indexParams": [
	        {"fieldName": "book_intro", "indexName": "book_intro_vector", "metricType": "L2"},
	        {"fieldName": "my_struct[sub_vec]", "indexName": "sub_vec_idx", "metricType": "L2"}
	    ]}`),
	})

	// Struct sub-field qualified name that does not exist in schema is rejected.
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
	        "fields": [
	            {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
	            {"fieldName": "book_intro", "dataType": "FloatVector", "elementTypeParams": {"dim": 2}}
	        ],
	        "structFields": [{
	            "fieldName": "my_struct",
	            "fields": [
	                {"fieldName": "sub_vec", "dataType": "ArrayOfVector", "elementDataType": "FloatVector", "elementTypeParams": {"dim": 2, "max_capacity": 4}}
	            ]
	        }]
	    }, "indexParams": [
	        {"fieldName": "my_struct[nonexistent]", "indexName": "bad", "metricType": "L2"}
	    ]}`),
		errMsg:  "missing required parameters, error: `my_struct[nonexistent]` hasn't defined in schema",
		errCode: 1802,
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "dimension": 2, "metricType": "L2"}`),
		errMsg:      "",
		errCode:     65535,
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
            "fields": [
                {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
                {"fieldName": "word_count", "dataType": "Int64", "elementTypeParams": {}},
                {"fieldName": "book_intro", "dataType": "FloatVector", "elementTypeParams": {"dim": 2}}
            ]
        }, "indexParams": [{"fieldName": "book_intro", "indexName": "book_intro_vector", "metricType": "L2"}]}`),
		errMsg:  "",
		errCode: 65535,
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path:        path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "dimension": 2, "metricType": "L2"}`),
		errMsg:      "",
		errCode:     65535,
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
            "fields": [
                {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
                {"fieldName": "word_count", "dataType": "Int64", "elementTypeParams": {}},
                {"fieldName": "book_intro", "dataType": "SparseFloatVector", "elementTypeParams": {"dim": 2}}
            ]
        }, "indexParams": [{"fieldName": "book_intro", "indexName": "book_intro_vector", "metricType": "L2"}]}`),
		errMsg:  "",
		errCode: 65535,
	})

	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
	        "fields": [
	            {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
	            {"fieldName": "word_count", "dataType": "Int64", "elementTypeParams": {}},
				{"fieldName": "default_fid", "dataType": "Bool", "defaultValue":10, "elementTypeParams": {}},
	            {"fieldName": "book_intro", "dataType": "SparseFloatVector", "elementTypeParams": {"dim": 2}}
	        ]
	    }, "indexParams": [{"fieldName": "book_intro", "indexName": "book_intro_vector", "metricType": "L2"}]}`),
		errMsg:  "convert defaultValue fail, err:cannot use \"10\"(type: float64) as bool default value: invalid parameter",
		errCode: 1100,
	})

	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
	        "fields": [
	            {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
	            {"fieldName": "word_count", "dataType": "Int64", "elementTypeParams": {}},
				{"fieldName": "default_fid", "dataType": "VarChar", "defaultValue":true, "elementTypeParams": {}},
	            {"fieldName": "book_intro", "dataType": "SparseFloatVector", "elementTypeParams": {"dim": 2}}
	        ]
	    }, "indexParams": [{"fieldName": "book_intro", "indexName": "book_intro_vector", "metricType": "L2"}]}`),
		errMsg:  "convert defaultValue fail, err:cannot use \"true\"(type: bool) as string default value: invalid parameter",
		errCode: 1100,
	})

	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
	        "fields": [
	            {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
	            {"fieldName": "word_count", "dataType": "Int64", "elementTypeParams": {}},
				{"fieldName": "default_fid", "dataType": "Int8", "defaultValue":"10", "elementTypeParams": {}},
	            {"fieldName": "book_intro", "dataType": "SparseFloatVector", "elementTypeParams": {"dim": 2}}
	        ]
	    }, "indexParams": [{"fieldName": "book_intro", "indexName": "book_intro_vector", "metricType": "L2"}]}`),
		errMsg:  "convert defaultValue fail, err:cannot use \"\"10\"(type: string) as int default value: invalid parameter",
		errCode: 1100,
	})

	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
	        "fields": [
	            {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
	            {"fieldName": "word_count", "dataType": "Int64", "elementTypeParams": {}},
				{"fieldName": "default_fid", "dataType": "Int64", "defaultValue":"10", "elementTypeParams": {}},
	            {"fieldName": "book_intro", "dataType": "SparseFloatVector", "elementTypeParams": {"dim": 2}}
	        ]
	    }, "indexParams": [{"fieldName": "book_intro", "indexName": "book_intro_vector", "metricType": "L2"}]}`),
		errMsg:  "convert defaultValue fail, err:cannot use \"10\"(type: string) as long default value: invalid parameter",
		errCode: 1100,
	})

	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
	        "fields": [
	            {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
	            {"fieldName": "word_count", "dataType": "Int64", "elementTypeParams": {}},
				{"fieldName": "default_fid", "dataType": "Float", "defaultValue":"10", "elementTypeParams": {}},
	            {"fieldName": "book_intro", "dataType": "SparseFloatVector", "elementTypeParams": {"dim": 2}}
	        ]
	    }, "indexParams": [{"fieldName": "book_intro", "indexName": "book_intro_vector", "metricType": "L2"}]}`),
		errMsg:  "convert defaultValue fail, err:cannot use \"10\"(type: string) as float default value: invalid parameter",
		errCode: 1100,
	})

	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
	        "fields": [
	            {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
	            {"fieldName": "word_count", "dataType": "Int64", "elementTypeParams": {}},
				{"fieldName": "default_fid", "dataType": "Double", "defaultValue":"10", "elementTypeParams": {}},
	            {"fieldName": "book_intro", "dataType": "SparseFloatVector", "elementTypeParams": {"dim": 2}}
	        ]
	    }, "indexParams": [{"fieldName": "book_intro", "indexName": "book_intro_vector", "metricType": "L2"}]}`),
		errMsg:  "convert defaultValue fail, err:cannot use \"10\"(type: string) as float default value: invalid parameter",
		errCode: 1100,
	})
	postTestCases = append(postTestCases, requestBodyTestCase{
		path: path,
		requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `", "dimension": 2, "idType": "Varchar",` +
			`"params": {"max_length": 256, "enableDynamicField": 100, "shardsNum": 2, "consistencyLevel": "unknown", "ttlSeconds": 3600}}`),
		errMsg:  "the value for enableDynamicField must be a boolean: strconv.ParseBool: parsing \"100\": invalid syntax",
		errCode: 1100,
	})

	for _, testcase := range postTestCases {
		t.Run("post"+testcase.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, testcase.path, bytes.NewReader(testcase.requestBody))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			fmt.Println(w.Body.String())
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.Nil(t, err)
			assert.Equal(t, testcase.errCode, returnBody.Code)
			if testcase.errCode != 0 {
				assert.Equal(t, testcase.errMsg, returnBody.Message)
			}
		})
	}

	// collection-level warmup params: assert Properties contains the 4 warmup key-value pairs
	t.Run("warmup properties in CreateCollectionRequest", func(t *testing.T) {
		mp2 := mocks.NewMockProxy(t)
		mp2.EXPECT().CreateCollection(mock.Anything, mock.MatchedBy(func(req *milvuspb.CreateCollectionRequest) bool {
			warmupProps := make(map[string]string)
			for _, kv := range req.Properties {
				warmupProps[kv.Key] = kv.Value
			}
			return warmupProps[common.WarmupScalarFieldKey] == "sync" &&
				warmupProps[common.WarmupScalarIndexKey] == "sync" &&
				warmupProps[common.WarmupVectorFieldKey] == "sync" &&
				warmupProps[common.WarmupVectorIndexKey] == "disable"
		})).Return(commonSuccessStatus, nil).Once()
		mp2.EXPECT().CreateIndex(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
		mp2.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
		testEngine2 := initHTTPServerV2(mp2, false)

		reqBody := []byte(`{"collectionName": "` + DefaultCollectionName + `", "schema": {
		        "fields": [
		            {"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}},
		            {"fieldName": "book_intro", "dataType": "FloatVector", "elementTypeParams": {"dim": 2}}
		        ]
		    }, "indexParams": [{"fieldName": "book_intro", "indexName": "book_intro_vector", "metricType": "L2"}],
		    "params": {"warmup.scalarField": "sync", "warmup.scalarIndex": "sync", "warmup.vectorField": "sync", "warmup.vectorIndex": "disable"}}`)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(reqBody))
		w := httptest.NewRecorder()
		testEngine2.ServeHTTP(w, req)
		assert.Equal(t, http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.Nil(t, err)
		assert.Equal(t, int32(0), returnBody.Code)
	})
}

func TestBinaryMetricTypesForQuickCreate(t *testing.T) {
	params := paramtable.Get()
	key := params.AutoIndexConfig.BinaryIndexParams.Key

	testcases := []struct {
		name     string
		config   string
		expected []string
	}{
		{
			name:     "bin ivf flat uses ivf binary metrics",
			config:   `{"nlist": 1024, "index_type": "BIN_IVF_FLAT", "metric_type": "HAMMING"}`,
			expected: indexparamcheck.BinIvfMetrics,
		},
		{
			name:     "missing index type falls back to ivf binary metrics",
			config:   `{"metric_type": "HAMMING"}`,
			expected: indexparamcheck.BinIvfMetrics,
		},
		{
			name:     "unknown index type falls back to ivf binary metrics",
			config:   `{"index_type": "UNKNOWN", "metric_type": "HAMMING"}`,
			expected: indexparamcheck.BinIvfMetrics,
		},
		{
			name:     "bin flat uses id map binary metrics",
			config:   `{"index_type": "BIN_FLAT", "metric_type": "HAMMING"}`,
			expected: indexparamcheck.BinIDMapMetrics,
		},
	}

	for _, testcase := range testcases {
		t.Run(testcase.name, func(t *testing.T) {
			params.Save(key, testcase.config)
			t.Cleanup(func() {
				params.Reset(key)
			})

			assert.ElementsMatch(t, testcase.expected, binaryMetricTypesForQuickCreate())
		})
	}
}

func TestCreateCollectionQuickInvalidEnableDynamicField(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	proxy := &externalCollectionRESTProxy{}
	engine := initHTTPServerV2(proxy, false)
	req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionCategory, CreateAction),
		strings.NewReader(`{"collectionName":"invalid_dynamic","dimension":128,"params":{"enableDynamicField":"invalid_bool"}}`))
	w := httptest.NewRecorder()
	engine.ServeHTTP(w, req)

	require.Equal(t, http.StatusOK, w.Code)
	var response ReturnErrMsg
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
	assert.Equal(t, int32(1100), response.Code)
	assert.Contains(t, response.Message, "enableDynamicField")
	assert.Contains(t, response.Message, "invalid_bool")
	assert.Contains(t, response.Message, "invalid syntax")
	assert.Nil(t, proxy.createReq)
	assert.Empty(t, proxy.createIndexReqs)
}

func TestCreateCollectionQuickVectorFieldType(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	path := versionalV2(CollectionCategory, CreateAction)

	t.Run("reject invalid vector field type", func(t *testing.T) {
		proxy := &externalCollectionRESTProxy{}
		testEngine := initHTTPServerV2(proxy, false)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(`{
			"collectionName": "book",
			"dimension": 4,
			"vectorFieldType": "InvalidVectorType"
		}`)))
		w := httptest.NewRecorder()
		testEngine.ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.NoError(t, err)
		assert.Equal(t, int32(1100), returnBody.Code)
		assert.Equal(t, "vectorFieldType can only be [FloatVector, BinaryVector, Float16Vector, BFloat16Vector, SparseFloatVector], default: FloatVector: invalid parameter[expected=FloatVector, BinaryVector, Float16Vector, BFloat16Vector, SparseFloatVector][actual=InvalidVectorType]", returnBody.Message)
		assert.Nil(t, proxy.createReq)
		assert.Empty(t, proxy.createIndexReqs)
	})

	t.Run("reject sparse vector dimension", func(t *testing.T) {
		proxy := &externalCollectionRESTProxy{}
		testEngine := initHTTPServerV2(proxy, false)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(`{
			"collectionName": "book",
			"dimension": 4,
			"vectorFieldType": "SparseFloatVector"
		}`)))
		w := httptest.NewRecorder()
		testEngine.ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.NoError(t, err)
		assert.Equal(t, int32(1100), returnBody.Code)
		assert.Contains(t, returnBody.Message, "dimension should not be specified for SparseFloatVector quick create")
		assert.Nil(t, proxy.createReq)
		assert.Empty(t, proxy.createIndexReqs)
	})

	invalidMetricCases := []struct {
		name        string
		body        string
		expectedMsg string
	}{
		{
			name: "reject binary vector invalid metric",
			body: `{
				"collectionName": "book",
				"dimension": 8,
				"metricType": "COSINE",
				"vectorFieldType": "BinaryVector"
			}`,
			expectedMsg: "binary vector index does not support metric type: COSINE",
		},
		{
			name: "reject binary vector substructure metric",
			body: `{
				"collectionName": "book",
				"dimension": 8,
				"metricType": "SUBSTRUCTURE",
				"vectorFieldType": "BinaryVector"
			}`,
			expectedMsg: "binary vector index does not support metric type: SUBSTRUCTURE",
		},
		{
			name: "reject binary vector superstructure metric",
			body: `{
				"collectionName": "book",
				"dimension": 8,
				"metricType": "SUPERSTRUCTURE",
				"vectorFieldType": "BinaryVector"
			}`,
			expectedMsg: "binary vector index does not support metric type: SUPERSTRUCTURE",
		},
		{
			name: "reject binary vector mhjaccard metric",
			body: `{
				"collectionName": "book",
				"dimension": 8,
				"metricType": "MHJACCARD",
				"vectorFieldType": "BinaryVector"
			}`,
			expectedMsg: "binary vector index does not support metric type: MHJACCARD",
		},
		{
			name: "reject sparse float vector invalid metric",
			body: `{
				"collectionName": "book",
				"metricType": "COSINE",
				"vectorFieldType": "SparseFloatVector"
			}`,
			expectedMsg: "only IP&BM25 is the supported metric type for sparse index",
		},
		{
			name: "reject sparse float vector bm25 metric",
			body: `{
				"collectionName": "book",
				"metricType": "BM25",
				"vectorFieldType": "SparseFloatVector"
			}`,
			expectedMsg: "only BM25 Function output field support BM25 metric type",
		},
	}
	for _, testcase := range invalidMetricCases {
		t.Run(testcase.name, func(t *testing.T) {
			proxy := &externalCollectionRESTProxy{}
			testEngine := initHTTPServerV2(proxy, false)
			req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(testcase.body)))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)

			assert.Equal(t, http.StatusOK, w.Code)
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.NoError(t, err)
			assert.Equal(t, int32(1100), returnBody.Code)
			assert.Contains(t, returnBody.Message, testcase.expectedMsg)
			assert.Nil(t, proxy.createReq)
			assert.Empty(t, proxy.createIndexReqs)
		})
	}

	t.Run("binary vector metric follows configured binary auto index", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.BinaryIndexParams.Key, `{"index_type": "BIN_FLAT", "metric_type": "HAMMING"}`)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.BinaryIndexParams.Key)

		proxy := &externalCollectionRESTProxy{}
		testEngine := initHTTPServerV2(proxy, false)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(`{
			"collectionName": "book",
			"dimension": 8,
			"metricType": "SUBSTRUCTURE",
			"vectorFieldType": "BinaryVector"
		}`)))
		w := httptest.NewRecorder()
		testEngine.ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.NoError(t, err)
		assert.Equal(t, int32(0), returnBody.Code)
		require.NotNil(t, proxy.createReq)
		require.Len(t, proxy.createIndexReqs, 1)
		require.Len(t, proxy.createIndexReqs[0].GetExtraParams(), 1)
		assert.Equal(t, common.MetricTypeKey, proxy.createIndexReqs[0].GetExtraParams()[0].GetKey())
		assert.Equal(t, "SUBSTRUCTURE", proxy.createIndexReqs[0].GetExtraParams()[0].GetValue())
	})

	testcases := []struct {
		name             string
		body             string
		expectedType     schemapb.DataType
		expectedDimParam bool
		expectedMetric   string
	}{
		{
			name: "binary vector default metric",
			body: `{
				"collectionName": "book",
				"dimension": 8,
				"vectorFieldType": "BinaryVector"
			}`,
			expectedType:     schemapb.DataType_BinaryVector,
			expectedDimParam: true,
			expectedMetric:   paramtable.BinaryVectorDefaultMetricType,
		},
		{
			name: "float16 vector",
			body: `{
				"collectionName": "book",
				"dimension": 4,
				"vectorFieldType": "Float16Vector"
			}`,
			expectedType:     schemapb.DataType_Float16Vector,
			expectedDimParam: true,
			expectedMetric:   DefaultMetricType,
		},
		{
			name: "bfloat16 vector",
			body: `{
				"collectionName": "book",
				"dimension": 4,
				"vectorFieldType": "BFloat16Vector"
			}`,
			expectedType:     schemapb.DataType_BFloat16Vector,
			expectedDimParam: true,
			expectedMetric:   DefaultMetricType,
		},
		{
			name: "sparse float vector default metric",
			body: `{
				"collectionName": "book",
				"vectorFieldType": "SparseFloatVector"
			}`,
			expectedType:     schemapb.DataType_SparseFloatVector,
			expectedDimParam: false,
			expectedMetric:   paramtable.SparseFloatVectorDefaultMetricType,
		},
	}

	for _, testcase := range testcases {
		t.Run(testcase.name, func(t *testing.T) {
			proxy := &externalCollectionRESTProxy{}
			testEngine := initHTTPServerV2(proxy, false)
			req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(testcase.body)))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)

			assert.Equal(t, http.StatusOK, w.Code)
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.NoError(t, err)
			assert.Equal(t, int32(0), returnBody.Code)
			require.NotNil(t, proxy.createReq)

			collSchema := &schemapb.CollectionSchema{}
			require.NoError(t, proto.Unmarshal(proxy.createReq.GetSchema(), collSchema))
			require.Len(t, collSchema.GetFields(), 2)
			vectorField := collSchema.GetFields()[1]
			assert.Equal(t, testcase.expectedType, vectorField.GetDataType())

			dimFound := false
			for _, typeParam := range vectorField.GetTypeParams() {
				if typeParam.GetKey() == Dim {
					dimFound = true
				}
			}
			assert.Equal(t, testcase.expectedDimParam, dimFound)

			require.Len(t, proxy.createIndexReqs, 1)
			indexReq := proxy.createIndexReqs[0]
			assert.Equal(t, DefaultVectorFieldName, indexReq.GetFieldName())
			assert.Equal(t, DefaultVectorFieldName, indexReq.GetIndexName())
			require.Len(t, indexReq.GetExtraParams(), 1)
			assert.Equal(t, common.MetricTypeKey, indexReq.GetExtraParams()[0].GetKey())
			assert.Equal(t, testcase.expectedMetric, indexReq.GetExtraParams()[0].GetValue())
		})
	}
}

func TestCreateCollectionTopLevelConsistencyLevel(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	path := versionalV2(CollectionCategory, CreateAction)

	t.Run("reject invalid top-level consistency level", func(t *testing.T) {
		proxy := &externalCollectionRESTProxy{}
		testEngine := initHTTPServerV2(proxy, false)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(`{
			"collectionName": "book",
			"dimension": 4,
			"consistencyLevel": "Invalid"
		}`)))
		w := httptest.NewRecorder()
		testEngine.ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.NoError(t, err)
		assert.Equal(t, int32(1100), returnBody.Code)
		assert.Contains(t, returnBody.Message, "consistencyLevel can only be")
		assert.Nil(t, proxy.createReq)
		assert.Empty(t, proxy.createIndexReqs)
	})

	t.Run("accept valid top-level consistency level", func(t *testing.T) {
		proxy := &externalCollectionRESTProxy{}
		testEngine := initHTTPServerV2(proxy, false)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(`{
			"collectionName": "book",
			"dimension": 4,
			"consistencyLevel": "Strong"
		}`)))
		w := httptest.NewRecorder()
		testEngine.ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.NoError(t, err)
		assert.Equal(t, int32(0), returnBody.Code)
		require.NotNil(t, proxy.createReq)
		assert.Equal(t, commonpb.ConsistencyLevel_Strong, proxy.createReq.GetConsistencyLevel())
		require.Len(t, proxy.createIndexReqs, 1)
	})

	t.Run("reject conflicting consistency levels", func(t *testing.T) {
		proxy := &externalCollectionRESTProxy{}
		testEngine := initHTTPServerV2(proxy, false)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(`{
			"collectionName": "book",
			"dimension": 4,
			"consistencyLevel": "Strong",
			"params": {"consistencyLevel": "Bounded"}
		}`)))
		w := httptest.NewRecorder()
		testEngine.ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.NoError(t, err)
		assert.Equal(t, int32(1100), returnBody.Code)
		assert.Contains(t, returnBody.Message, "top-level consistencyLevel conflicts with params.consistencyLevel")
		assert.Nil(t, proxy.createReq)
		assert.Empty(t, proxy.createIndexReqs)
	})
}

func TestCreateCollectionStructArrayDuplicateName(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	testEngine := initHTTPServerV2(mocks.NewMockProxy(t), false)
	req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionCategory, CreateAction), bytes.NewReader([]byte(`{
		"collectionName": "test",
		"schema": {
			"fields": [
				{"fieldName": "book_id", "dataType": "Int64", "isPrimary": true, "elementTypeParams": {}}
			],
			"structFields": [{
				"fieldName": "book_id",
				"fields": [
					{"fieldName": "sub_int", "dataType": "Array", "elementDataType": "Int32"}
				]
			}]
		}
	}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)
	returnBody := &ReturnErrMsg{}
	err := json.Unmarshal(w.Body.Bytes(), returnBody)
	assert.Nil(t, err)
	assert.Equal(t, merr.Code(merr.ErrParameterInvalid), returnBody.Code)
	assert.Contains(t, returnBody.Message, "duplicated field name: book_id")
}

func versionalV2(category string, action string) string {
	return "/v2/vectordb" + category + action
}

func initHTTPServerV2(proxy types.ProxyComponent, needAuth bool) http.Handler {
	h := NewHandlersV2(proxy)
	ginHandler := gin.Default()
	// Mirror the middleware the real server installs, so tests exercise the same
	// chain rather than a handler-only subset of it.
	ginHandler.Use(IdempotencyKeyHandlerFunc)
	appV2 := ginHandler.Group("/v2/vectordb", genAuthMiddleWare(needAuth))
	h.RegisterRoutesToV2(appV2)

	return DQLStreamingHTTPHandler(ginHandler)
}

type externalCollectionRESTProxy struct {
	mockProxyComponent
	createReq                  *milvuspb.CreateCollectionRequest
	createIndexReqs            []*milvuspb.CreateIndexRequest
	describeResp               *milvuspb.DescribeCollectionResponse
	refreshReq                 *milvuspb.RefreshExternalCollectionRequest
	listReq                    *milvuspb.ListRefreshExternalCollectionJobsRequest
	progressReq                *milvuspb.GetRefreshExternalCollectionProgressRequest
	restoreReq                 *milvuspb.RestoreExternalSnapshotRequest
	exportReq                  *milvuspb.ExportSnapshotRequest
	getExportSnapshotStateReq  *milvuspb.GetExportSnapshotStateRequest
	getRestoreSnapshotStateReq *milvuspb.GetRestoreSnapshotStateRequest
	listRestoreSnapshotJobsReq *milvuspb.ListRestoreSnapshotJobsRequest
	createSnapshotReq          *milvuspb.CreateSnapshotRequest
	dropSnapshotReq            *milvuspb.DropSnapshotRequest
	listSnapshotsReq           *milvuspb.ListSnapshotsRequest
	describeSnapshotReq        *milvuspb.DescribeSnapshotRequest
	restoreSnapshotReq         *milvuspb.RestoreSnapshotRequest
	pinSnapshotDataReq         *milvuspb.PinSnapshotDataRequest
	unpinSnapshotDataReq       *milvuspb.UnpinSnapshotDataRequest
}

func (m *externalCollectionRESTProxy) CreateCollection(ctx context.Context, request *milvuspb.CreateCollectionRequest) (*commonpb.Status, error) {
	m.createReq = request
	return commonSuccessStatus, nil
}

func (m *externalCollectionRESTProxy) CreateIndex(ctx context.Context, request *milvuspb.CreateIndexRequest) (*commonpb.Status, error) {
	m.createIndexReqs = append(m.createIndexReqs, request)
	return commonSuccessStatus, nil
}

func (m *externalCollectionRESTProxy) DescribeCollection(ctx context.Context, request *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
	if m.describeResp != nil {
		return m.describeResp, nil
	}
	return m.mockProxyComponent.DescribeCollection(ctx, request)
}

func (m *externalCollectionRESTProxy) GetLoadState(ctx context.Context, request *milvuspb.GetLoadStateRequest) (*milvuspb.GetLoadStateResponse, error) {
	return &DefaultLoadStateResp, nil
}

func (m *externalCollectionRESTProxy) DescribeIndex(ctx context.Context, request *milvuspb.DescribeIndexRequest) (*milvuspb.DescribeIndexResponse, error) {
	return &DefaultDescIndexesReqp, nil
}

func (m *externalCollectionRESTProxy) ListAliases(ctx context.Context, request *milvuspb.ListAliasesRequest) (*milvuspb.ListAliasesResponse, error) {
	return &milvuspb.ListAliasesResponse{
		Status:  &StatusSuccess,
		Aliases: []string{DefaultAliasName},
	}, nil
}

func (m *externalCollectionRESTProxy) RefreshExternalCollection(ctx context.Context, request *milvuspb.RefreshExternalCollectionRequest) (*milvuspb.RefreshExternalCollectionResponse, error) {
	m.refreshReq = request
	return &milvuspb.RefreshExternalCollectionResponse{
		Status: commonSuccessStatus,
		JobId:  1001,
	}, nil
}

func (m *externalCollectionRESTProxy) GetRefreshExternalCollectionProgress(ctx context.Context, request *milvuspb.GetRefreshExternalCollectionProgressRequest) (*milvuspb.GetRefreshExternalCollectionProgressResponse, error) {
	m.progressReq = request
	return &milvuspb.GetRefreshExternalCollectionProgressResponse{
		Status: commonSuccessStatus,
		JobInfo: &milvuspb.RefreshExternalCollectionJobInfo{
			JobId:          request.GetJobId(),
			CollectionName: "external_books",
			State:          milvuspb.RefreshExternalCollectionState_RefreshInProgress,
			Progress:       42,
			ExternalSource: "s3://bucket/books",
			ExternalSpec:   `{"format":"parquet"}`,
			StartTime:      10,
		},
	}, nil
}

func (m *externalCollectionRESTProxy) ListRefreshExternalCollectionJobs(ctx context.Context, request *milvuspb.ListRefreshExternalCollectionJobsRequest) (*milvuspb.ListRefreshExternalCollectionJobsResponse, error) {
	m.listReq = request
	return &milvuspb.ListRefreshExternalCollectionJobsResponse{
		Status: commonSuccessStatus,
		Jobs: []*milvuspb.RefreshExternalCollectionJobInfo{
			{
				JobId:          1001,
				CollectionName: request.GetCollectionName(),
				State:          milvuspb.RefreshExternalCollectionState_RefreshCompleted,
				Progress:       100,
				ExternalSource: "s3://bucket/books",
				ExternalSpec:   `{"format":"parquet"}`,
				StartTime:      10,
				EndTime:        20,
			},
		},
	}, nil
}

func (m *externalCollectionRESTProxy) RestoreExternalSnapshot(ctx context.Context, request *milvuspb.RestoreExternalSnapshotRequest) (*milvuspb.RestoreExternalSnapshotResponse, error) {
	m.restoreReq = request
	return &milvuspb.RestoreExternalSnapshotResponse{
		Status: merr.Success(),
		JobId:  2001,
	}, nil
}

func (m *externalCollectionRESTProxy) ExportSnapshot(ctx context.Context, request *milvuspb.ExportSnapshotRequest) (*milvuspb.ExportSnapshotResponse, error) {
	m.exportReq = request
	return &milvuspb.ExportSnapshotResponse{
		Status: merr.Success(),
		JobId:  3001,
	}, nil
}

func (m *externalCollectionRESTProxy) GetExportSnapshotState(ctx context.Context, request *milvuspb.GetExportSnapshotStateRequest) (*milvuspb.GetExportSnapshotStateResponse, error) {
	m.getExportSnapshotStateReq = request
	return &milvuspb.GetExportSnapshotStateResponse{
		Status: merr.Success(),
		Info: &milvuspb.ExportSnapshotInfo{
			JobId:               request.GetJobId(),
			SnapshotName:        "snapshot_1",
			DbName:              "default",
			CollectionName:      "source_books",
			State:               milvuspb.ExportSnapshotState_ExportSnapshotCompleted,
			Progress:            100,
			TotalFiles:          10,
			CopiedFiles:         10,
			TotalBytes:          4096,
			SnapshotMetadataUri: "s3://foreign-bucket/export-root/snapshots/100/metadata/1.json",
		},
	}, nil
}

func (m *externalCollectionRESTProxy) GetRestoreSnapshotState(ctx context.Context, request *milvuspb.GetRestoreSnapshotStateRequest) (*milvuspb.GetRestoreSnapshotStateResponse, error) {
	m.getRestoreSnapshotStateReq = request
	return &milvuspb.GetRestoreSnapshotStateResponse{
		Status: merr.Success(),
		Info: &milvuspb.RestoreSnapshotInfo{
			JobId:          request.GetJobId(),
			SnapshotName:   "snapshot_1",
			DbName:         "default",
			CollectionName: "restored_collection",
			State:          milvuspb.RestoreSnapshotState_RestoreSnapshotCompleted,
			Progress:       100,
		},
	}, nil
}

func (m *externalCollectionRESTProxy) ListRestoreSnapshotJobs(ctx context.Context, request *milvuspb.ListRestoreSnapshotJobsRequest) (*milvuspb.ListRestoreSnapshotJobsResponse, error) {
	m.listRestoreSnapshotJobsReq = request
	return &milvuspb.ListRestoreSnapshotJobsResponse{
		Status: merr.Success(),
		Jobs: []*milvuspb.RestoreSnapshotInfo{{
			JobId:          2001,
			SnapshotName:   "snapshot_1",
			DbName:         request.GetDbName(),
			CollectionName: request.GetCollectionName(),
			State:          milvuspb.RestoreSnapshotState_RestoreSnapshotPending,
			Progress:       10,
		}},
	}, nil
}

func (m *externalCollectionRESTProxy) CreateSnapshot(ctx context.Context, request *milvuspb.CreateSnapshotRequest) (*commonpb.Status, error) {
	m.createSnapshotReq = request
	return merr.Success(), nil
}

func (m *externalCollectionRESTProxy) DropSnapshot(ctx context.Context, request *milvuspb.DropSnapshotRequest) (*commonpb.Status, error) {
	m.dropSnapshotReq = request
	return merr.Success(), nil
}

func (m *externalCollectionRESTProxy) ListSnapshots(ctx context.Context, request *milvuspb.ListSnapshotsRequest) (*milvuspb.ListSnapshotsResponse, error) {
	m.listSnapshotsReq = request
	return &milvuspb.ListSnapshotsResponse{
		Status:    merr.Success(),
		Snapshots: []string{"snapshot_1", "snapshot_2"},
	}, nil
}

func (m *externalCollectionRESTProxy) DescribeSnapshot(ctx context.Context, request *milvuspb.DescribeSnapshotRequest) (*milvuspb.DescribeSnapshotResponse, error) {
	m.describeSnapshotReq = request
	return &milvuspb.DescribeSnapshotResponse{
		Status:         merr.Success(),
		Name:           request.GetName(),
		Description:    "daily backup",
		CollectionName: request.GetCollectionName(),
		PartitionNames: []string{"_default"},
		CreateTs:       100,
		S3Location:     "s3://bucket/snapshot_1",
	}, nil
}

func (m *externalCollectionRESTProxy) RestoreSnapshot(ctx context.Context, request *milvuspb.RestoreSnapshotRequest) (*milvuspb.RestoreSnapshotResponse, error) {
	m.restoreSnapshotReq = request
	return &milvuspb.RestoreSnapshotResponse{
		Status: merr.Success(),
		JobId:  200,
	}, nil
}

func (m *externalCollectionRESTProxy) PinSnapshotData(ctx context.Context, request *milvuspb.PinSnapshotDataRequest) (*milvuspb.PinSnapshotDataResponse, error) {
	m.pinSnapshotDataReq = request
	return &milvuspb.PinSnapshotDataResponse{
		Status: merr.Success(),
		PinId:  300,
	}, nil
}

func (m *externalCollectionRESTProxy) UnpinSnapshotData(ctx context.Context, request *milvuspb.UnpinSnapshotDataRequest) (*commonpb.Status, error) {
	m.unpinSnapshotDataReq = request
	return merr.Success(), nil
}

func TestFieldSchemaGetProtoWithExternalField(t *testing.T) {
	field := &FieldSchema{
		FieldName:     "title",
		DataType:      "VarChar",
		ExternalField: "book_title",
		ElementTypeParams: map[string]interface{}{
			common.MaxLengthKey: 256,
		},
	}

	got, err := field.GetProto(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, "book_title", got.GetExternalField())
	assert.Equal(t, schemapb.DataType_VarChar, got.GetDataType())
}

func TestCreateExternalCollectionRESTV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	testcases := []struct {
		name   string
		body   string
		source string
		spec   string
	}{
		{
			name: "schema level external config",
			body: `{
				"dbName": "default",
				"collectionName": "external_books",
				"schema": {
					"externalSource": "s3://bucket/books",
					"externalSpec": "{\"format\":\"parquet\"}",
					"fields": [
						{"fieldName": "book_intro", "dataType": "FloatVector", "externalField": "embedding", "elementTypeParams": {"dim": 2}},
						{"fieldName": "title", "dataType": "VarChar", "externalField": "book_title", "elementTypeParams": {"max_length": 256}}
					]
				}
			}`,
			source: "s3://bucket/books",
			spec:   `{"format":"parquet"}`,
		},
	}

	for _, testcase := range testcases {
		t.Run(testcase.name, func(t *testing.T) {
			proxy := &externalCollectionRESTProxy{}
			testEngine := initHTTPServerV2(proxy, false)
			req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionCategory, CreateAction), bytes.NewReader([]byte(testcase.body)))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)

			assert.Equal(t, http.StatusOK, w.Code)
			assert.NotNil(t, proxy.createReq)
			collSchema := &schemapb.CollectionSchema{}
			assert.NoError(t, proto.Unmarshal(proxy.createReq.GetSchema(), collSchema))
			assert.Equal(t, testcase.source, collSchema.GetExternalSource())
			assert.Equal(t, testcase.spec, collSchema.GetExternalSpec())
			assert.Equal(t, "embedding", collSchema.GetFields()[0].GetExternalField())
			assert.Equal(t, "book_title", collSchema.GetFields()[1].GetExternalField())
		})
	}
}

func TestCreateExternalCollectionTopLevelConfigRejectedRESTV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	proxy := &externalCollectionRESTProxy{}
	testEngine := initHTTPServerV2(proxy, false)
	req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionCategory, CreateAction), bytes.NewReader([]byte(`{
		"collectionName": "external_books",
		"externalSource": "s3://bucket/books",
		"externalSpec": "{\"format\":\"parquet\"}",
		"schema": {
			"fields": [
				{"fieldName": "book_intro", "dataType": "FloatVector", "externalField": "embedding", "elementTypeParams": {"dim": 2}},
				{"fieldName": "title", "dataType": "VarChar", "externalField": "book_title", "elementTypeParams": {"max_length": 256}}
			]
		}
	}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Nil(t, proxy.createReq)
	returnBody := &ReturnErrMsg{}
	assert.NoError(t, json.Unmarshal(w.Body.Bytes(), returnBody))
	assert.NotZero(t, returnBody.Code)
	assert.Contains(t, returnBody.Message, "schema.externalSource/schema.externalSpec")
}

func TestCreateExternalCollectionQuickCreateRejectedRESTV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	proxy := &externalCollectionRESTProxy{}
	testEngine := initHTTPServerV2(proxy, false)
	req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionCategory, CreateAction), bytes.NewReader([]byte(`{
		"collectionName": "external_books",
		"dimension": 2,
		"schema": {
			"externalSource": "s3://bucket/books",
			"externalSpec": "{\"format\":\"parquet\"}"
		}
	}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Nil(t, proxy.createReq)
	returnBody := &ReturnErrMsg{}
	assert.NoError(t, json.Unmarshal(w.Body.Bytes(), returnBody))
	assert.NotZero(t, returnBody.Code)
	assert.Contains(t, returnBody.Message, "external collection is not supported by quick create")
}

func TestDescribeExternalCollectionRESTV2(t *testing.T) {
	paramtable.Init()
	schema := generateCollectionSchema(schemapb.DataType_Int64, false, false)
	schema.ExternalSource = "s3://bucket/books"
	schema.ExternalSpec = `{"format":"parquet"}`
	schema.Fields[1].ExternalField = "word_count_col"
	schema.Fields[2].ExternalField = "embedding"

	proxy := &externalCollectionRESTProxy{
		describeResp: &milvuspb.DescribeCollectionResponse{
			CollectionName: DefaultCollectionName,
			Schema:         schema,
			ShardsNum:      ShardNumDefault,
			Status:         &StatusSuccess,
		},
	}
	testEngine := initHTTPServerV2(proxy, false)
	req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionCategory, DescribeAction), bytes.NewReader([]byte(`{"collectionName": "`+DefaultCollectionName+`"}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)

	var resp map[string]interface{}
	assert.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, float64(0), resp[HTTPReturnCode])
	data := resp[HTTPReturnData].(map[string]interface{})
	assert.Equal(t, "s3://bucket/books", data["externalSource"])
	assert.Equal(t, `{"format":"parquet"}`, data["externalSpec"])
	fields := data["fields"].([]interface{})
	wordCount := fields[1].(map[string]interface{})
	vector := fields[2].(map[string]interface{})
	assert.Equal(t, "word_count_col", wordCount["externalField"])
	assert.Equal(t, "embedding", vector["externalField"])
}

func TestExternalCollectionJobRoutesRESTV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	proxy := &externalCollectionRESTProxy{}
	testEngine := initHTTPServerV2(proxy, false)

	req := httptest.NewRequest(http.MethodPost, versionalV2(ExternalCollectionJobCategory, RefreshAction), bytes.NewReader([]byte(`{
		"dbName": "default",
		"collectionName": "external_books",
		"externalSource": "s3://bucket/books_v2",
		"externalSpec": "{\"format\":\"parquet\"}"
	}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "external_books", proxy.refreshReq.GetCollectionName())
	assert.Equal(t, "s3://bucket/books_v2", proxy.refreshReq.GetExternalSource())

	req = httptest.NewRequest(http.MethodPost, versionalV2(ExternalCollectionJobCategory, DescribeAction), bytes.NewReader([]byte(`{"jobId": 1001}`)))
	w = httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, int64(1001), proxy.progressReq.GetJobId())
	assert.Contains(t, w.Body.String(), `"progress":42`)
	assert.Contains(t, w.Body.String(), `"externalSpec":"{\"format\":\"parquet\"}"`)

	req = httptest.NewRequest(http.MethodPost, versionalV2(ExternalCollectionJobCategory, ListAction), bytes.NewReader([]byte(`{"collectionName": "external_books"}`)))
	w = httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "external_books", proxy.listReq.GetCollectionName())
	assert.Contains(t, w.Body.String(), `"state":"RefreshCompleted"`)
	assert.Contains(t, w.Body.String(), `"externalSpec":"{\"format\":\"parquet\"}"`)
}

func TestSnapshotCRUDRESTV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	proxy := &externalCollectionRESTProxy{}
	testEngine := initHTTPServerV2(proxy, false)

	req := httptest.NewRequest(http.MethodPost, versionalV2(SnapshotCategory, CreateAction), bytes.NewReader([]byte(`{
		"dbName": "default",
		"collectionName": "source_books",
		"snapshotName": "snapshot_1",
		"description": "daily backup",
		"compactionProtectionSeconds": 3600
	}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, int64(0), gjson.Get(w.Body.String(), "code").Int())
	assert.Equal(t, "default", proxy.createSnapshotReq.GetDbName())
	assert.Equal(t, "source_books", proxy.createSnapshotReq.GetCollectionName())
	assert.Equal(t, "snapshot_1", proxy.createSnapshotReq.GetName())
	assert.Equal(t, "daily backup", proxy.createSnapshotReq.GetDescription())
	assert.Equal(t, int64(3600), proxy.createSnapshotReq.GetCompactionProtectionSeconds())

	req = httptest.NewRequest(http.MethodPost, versionalV2(SnapshotCategory, ListAction), bytes.NewReader([]byte(`{
		"dbName": "default",
		"collectionName": "source_books"
	}`)))
	w = httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "default", proxy.listSnapshotsReq.GetDbName())
	assert.Equal(t, "source_books", proxy.listSnapshotsReq.GetCollectionName())
	assert.Equal(t, "snapshot_1", gjson.Get(w.Body.String(), "data.0").String())
	assert.Equal(t, "snapshot_2", gjson.Get(w.Body.String(), "data.1").String())

	req = httptest.NewRequest(http.MethodPost, versionalV2(SnapshotCategory, DescribeAction), bytes.NewReader([]byte(`{
		"dbName": "default",
		"collectionName": "source_books",
		"snapshotName": "snapshot_1"
	}`)))
	w = httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "default", proxy.describeSnapshotReq.GetDbName())
	assert.Equal(t, "source_books", proxy.describeSnapshotReq.GetCollectionName())
	assert.Equal(t, "snapshot_1", proxy.describeSnapshotReq.GetName())
	assert.Equal(t, "snapshot_1", gjson.Get(w.Body.String(), "data.snapshotName").String())
	assert.Equal(t, "daily backup", gjson.Get(w.Body.String(), "data.description").String())
	assert.Equal(t, "source_books", gjson.Get(w.Body.String(), "data.collectionName").String())
	assert.Equal(t, "_default", gjson.Get(w.Body.String(), "data.partitionNames.0").String())
	assert.Equal(t, int64(100), gjson.Get(w.Body.String(), "data.createTs").Int())
	assert.Equal(t, "s3://bucket/snapshot_1", gjson.Get(w.Body.String(), "data.s3Location").String())

	req = httptest.NewRequest(http.MethodPost, versionalV2(SnapshotCategory, DropAction), bytes.NewReader([]byte(`{
		"dbName": "default",
		"collectionName": "source_books",
		"snapshotName": "snapshot_1"
	}`)))
	w = httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, int64(0), gjson.Get(w.Body.String(), "code").Int())
	assert.Equal(t, "default", proxy.dropSnapshotReq.GetDbName())
	assert.Equal(t, "source_books", proxy.dropSnapshotReq.GetCollectionName())
	assert.Equal(t, "snapshot_1", proxy.dropSnapshotReq.GetName())
}

func TestSnapshotRESTV2FormatsInt64Values(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	const largeInt64 int64 = 9007199254740993
	testCases := []struct {
		name                   string
		path                   string
		body                   string
		responsePath           string
		preserveReleasedNumber bool
		setup                  func(*mocks.MockProxy)
	}{
		{
			name:         "describe snapshot create timestamp",
			path:         versionalV2(SnapshotCategory, DescribeAction),
			body:         `{"collectionName":"source_books","snapshotName":"snapshot_1"}`,
			responsePath: "data.createTs",
			setup: func(proxy *mocks.MockProxy) {
				proxy.EXPECT().DescribeSnapshot(mock.Anything, mock.Anything).Return(&milvuspb.DescribeSnapshotResponse{
					Status:   merr.Success(),
					CreateTs: largeInt64,
				}, nil).Once()
			},
		},
		{
			name:         "restore snapshot job ID",
			path:         versionalV2(SnapshotCategory, RestoreAction),
			body:         `{"sourceCollectionName":"source_books","targetCollectionName":"restored_books","snapshotName":"snapshot_1"}`,
			responsePath: "data.jobId",
			setup: func(proxy *mocks.MockProxy) {
				proxy.EXPECT().RestoreSnapshot(mock.Anything, mock.Anything).Return(&milvuspb.RestoreSnapshotResponse{
					Status: merr.Success(),
					JobId:  largeInt64,
				}, nil).Once()
			},
		},
		{
			name:         "pin snapshot ID",
			path:         versionalV2(SnapshotCategory, PinAction),
			body:         `{"collectionName":"source_books","snapshotName":"snapshot_1"}`,
			responsePath: "data.pinId",
			setup: func(proxy *mocks.MockProxy) {
				proxy.EXPECT().PinSnapshotData(mock.Anything, mock.Anything).Return(&milvuspb.PinSnapshotDataResponse{
					Status: merr.Success(),
					PinId:  largeInt64,
				}, nil).Once()
			},
		},
		{
			name:                   "restore external snapshot job ID",
			path:                   versionalV2(SnapshotJobCategory, RestoreExternalAction),
			body:                   `{"targetCollectionName":"restored_books","snapshotMetadataURI":"s3://bucket/snapshot.json"}`,
			responsePath:           "data.jobId",
			preserveReleasedNumber: true,
			setup: func(proxy *mocks.MockProxy) {
				proxy.EXPECT().RestoreExternalSnapshot(mock.Anything, mock.Anything).Return(&milvuspb.RestoreExternalSnapshotResponse{
					Status: merr.Success(),
					JobId:  largeInt64,
				}, nil).Once()
			},
		},
		{
			name:                   "describe restore job ID",
			path:                   versionalV2(SnapshotJobCategory, DescribeAction),
			body:                   `{"jobId":"9007199254740993"}`,
			responsePath:           "data.jobId",
			preserveReleasedNumber: true,
			setup: func(proxy *mocks.MockProxy) {
				proxy.EXPECT().GetRestoreSnapshotState(mock.Anything, mock.Anything).Return(&milvuspb.GetRestoreSnapshotStateResponse{
					Status: merr.Success(),
					Info:   &milvuspb.RestoreSnapshotInfo{JobId: largeInt64},
				}, nil).Once()
			},
		},
		{
			name:                   "list restore job ID",
			path:                   versionalV2(SnapshotJobCategory, ListAction),
			body:                   `{}`,
			responsePath:           "data.records.0.jobId",
			preserveReleasedNumber: true,
			setup: func(proxy *mocks.MockProxy) {
				proxy.EXPECT().ListRestoreSnapshotJobs(mock.Anything, mock.Anything).Return(&milvuspb.ListRestoreSnapshotJobsResponse{
					Status: merr.Success(),
					Jobs:   []*milvuspb.RestoreSnapshotInfo{{JobId: largeInt64}},
				}, nil).Once()
			},
		},
	}

	for _, testCase := range testCases {
		for _, allowInt64 := range []bool{false, true} {
			name := fmt.Sprintf("%s/allow_int64_%t", testCase.name, allowInt64)
			t.Run(name, func(t *testing.T) {
				proxy := mocks.NewMockProxy(t)
				testCase.setup(proxy)
				server := initHTTPServerV2(proxy, false)

				req := httptest.NewRequest(http.MethodPost, testCase.path, bytes.NewBufferString(testCase.body))
				req.Header.Set(HTTPHeaderAllowInt64, fmt.Sprintf("%t", allowInt64))
				recorder := httptest.NewRecorder()
				server.ServeHTTP(recorder, req)

				require.Equal(t, http.StatusOK, recorder.Code)
				expectedRaw := `"9007199254740993"`
				if testCase.preserveReleasedNumber || allowInt64 {
					expectedRaw = "9007199254740993"
				}
				assert.Equal(t, expectedRaw, gjson.Get(recorder.Body.String(), testCase.responsePath).Raw)
			})
		}
	}
}

func TestRestoreSnapshotRESTV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	proxy := &externalCollectionRESTProxy{}
	testEngine := initHTTPServerV2(proxy, false)

	req := httptest.NewRequest(http.MethodPost, versionalV2(SnapshotCategory, RestoreAction), bytes.NewReader([]byte(`{
		"sourceDbName": "source_db",
		"sourceCollectionName": "source_books",
		"targetDbName": "target_db",
		"targetCollectionName": "restored_books",
		"snapshotName": "snapshot_1"
	}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, int64(0), gjson.Get(w.Body.String(), "code").Int())
	assert.Equal(t, int64(200), gjson.Get(w.Body.String(), "data.jobId").Int())
	assert.Equal(t, "source_db", proxy.restoreSnapshotReq.GetDbName())
	assert.Equal(t, "source_books", proxy.restoreSnapshotReq.GetCollectionName())
	assert.Equal(t, "target_db", proxy.restoreSnapshotReq.GetTargetDbName())
	assert.Equal(t, "restored_books", proxy.restoreSnapshotReq.GetTargetCollectionName())
	assert.Equal(t, "snapshot_1", proxy.restoreSnapshotReq.GetName())
	assert.False(t, proxy.restoreSnapshotReq.GetRewriteData())

	req = httptest.NewRequest(http.MethodPost, versionalV2(SnapshotCategory, RestoreAction), bytes.NewReader([]byte(`{
		"sourceDbName": "source_db",
		"sourceCollectionName": "source_books",
		"targetCollectionName": "restored_books",
		"snapshotName": "snapshot_1"
	}`)))
	w = httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "source_db", proxy.restoreSnapshotReq.GetDbName())
	assert.Equal(t, "default", proxy.restoreSnapshotReq.GetTargetDbName())

	req = httptest.NewRequest(http.MethodPost, versionalV2(SnapshotCategory, RestoreAction), bytes.NewReader([]byte(`{
		"sourceDbName": "archive",
		"sourceCollectionName": "source_books",
		"targetCollectionName": "restored_books",
		"snapshotName": "snapshot_1"
	}`)))
	req.Header.Set(HTTPHeaderDBName, "tenant_a")
	w = httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "archive", proxy.restoreSnapshotReq.GetDbName())
	assert.Equal(t, "tenant_a", proxy.restoreSnapshotReq.GetTargetDbName())
}

func TestPinSnapshotDataRESTV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	proxy := &externalCollectionRESTProxy{}
	testEngine := initHTTPServerV2(proxy, false)

	req := httptest.NewRequest(http.MethodPost, versionalV2(SnapshotCategory, PinAction), bytes.NewReader([]byte(`{
		"dbName": "default",
		"collectionName": "source_books",
		"snapshotName": "snapshot_1",
		"ttlSeconds": 3600
	}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, int64(0), gjson.Get(w.Body.String(), "code").Int())
	assert.Equal(t, int64(300), gjson.Get(w.Body.String(), "data.pinId").Int())
	assert.Equal(t, "default", proxy.pinSnapshotDataReq.GetDbName())
	assert.Equal(t, "source_books", proxy.pinSnapshotDataReq.GetCollectionName())
	assert.Equal(t, "snapshot_1", proxy.pinSnapshotDataReq.GetName())
	assert.Equal(t, int64(3600), proxy.pinSnapshotDataReq.GetTtlSeconds())

	req = httptest.NewRequest(http.MethodPost, versionalV2(SnapshotCategory, UnpinAction), bytes.NewReader([]byte(`{
		"pinId": "9007199254740993"
	}`)))
	w = httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, int64(0), gjson.Get(w.Body.String(), "code").Int())
	assert.Equal(t, int64(9007199254740993), proxy.unpinSnapshotDataReq.GetPinId())
}

func TestSnapshotRESTV2Validation(t *testing.T) {
	paramtable.Init()
	proxy := &externalCollectionRESTProxy{}
	testEngine := initHTTPServerV2(proxy, false)

	tests := []struct {
		name   string
		action string
		body   string
	}{
		{
			name:   "missing snapshot name",
			action: CreateAction,
			body:   `{"collectionName":"source_books"}`,
		},
		{
			name:   "missing collection name for list",
			action: ListAction,
			body:   `{}`,
		},
		{
			name:   "negative compaction protection",
			action: CreateAction,
			body:   `{"collectionName":"source_books","snapshotName":"snapshot_1","compactionProtectionSeconds":-1}`,
		},
		{
			name:   "negative pin TTL",
			action: PinAction,
			body:   `{"collectionName":"source_books","snapshotName":"snapshot_1","ttlSeconds":-1}`,
		},
		{
			name:   "invalid pin ID",
			action: UnpinAction,
			body:   `{"pinId":"0"}`,
		},
		{
			name:   "malformed pin ID",
			action: UnpinAction,
			body:   `{"pinId":"not-an-int64"}`,
		},
		{
			name:   "numeric pin ID",
			action: UnpinAction,
			body:   `{"pinId":300}`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, versionalV2(SnapshotCategory, test.action), bytes.NewReader([]byte(test.body)))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)

			assert.Equal(t, http.StatusOK, w.Code)
			assert.NotEqual(t, int64(0), gjson.Get(w.Body.String(), "code").Int())
		})
	}
}

func TestRestoreExternalSnapshotRESTV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	proxy := &externalCollectionRESTProxy{}
	testEngine := initHTTPServerV2(proxy, false)

	req := httptest.NewRequest(http.MethodPost, versionalV2(SnapshotJobCategory, RestoreExternalAction), bytes.NewReader([]byte(`{
		"dbName": "default",
		"targetCollectionName": "restored_books",
		"snapshotMetadataURI": "s3://bucket/files/snapshots/meta.json",
		"externalSpec": "{\"extfs\":{\"cloud_provider\":\"aws\",\"region\":\"us-west-2\",\"use_iam\":\"true\"}}"
	}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "default", proxy.restoreReq.GetDbName())
	assert.Equal(t, "restored_books", proxy.restoreReq.GetTargetCollectionName())
	assert.Equal(t, "s3://bucket/files/snapshots/meta.json", proxy.restoreReq.GetSnapshotMetadataUri())
	assert.Equal(t, `{"extfs":{"cloud_provider":"aws","region":"us-west-2","use_iam":"true"}}`, proxy.restoreReq.GetExternalSpec())
	assert.Contains(t, w.Body.String(), `"jobId":2001`)
}

func TestExportSnapshotRESTV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	proxy := &externalCollectionRESTProxy{}
	testEngine := initHTTPServerV2(proxy, false)

	req := httptest.NewRequest(http.MethodPost, versionalV2(SnapshotJobCategory, ExportAction), bytes.NewReader([]byte(`{
		"dbName": "default",
		"collectionName": "source_books",
		"snapshotName": "snapshot_1",
		"targetS3Path": "s3://foreign-bucket/export-root",
		"externalSpec": "{\"extfs\":{\"cloud_provider\":\"aws\",\"region\":\"us-west-2\",\"use_iam\":\"true\"}}"
	}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "default", proxy.exportReq.GetDbName())
	assert.Equal(t, "source_books", proxy.exportReq.GetCollectionName())
	assert.Equal(t, "snapshot_1", proxy.exportReq.GetName())
	assert.Equal(t, "s3://foreign-bucket/export-root", proxy.exportReq.GetTargetS3Path())
	assert.Equal(t, `{"extfs":{"cloud_provider":"aws","region":"us-west-2","use_iam":"true"}}`, proxy.exportReq.GetExternalSpec())
	assert.Contains(t, w.Body.String(), `"jobId":3001`)
}

func TestGetExportSnapshotStateRESTV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	proxy := &externalCollectionRESTProxy{}
	testEngine := initHTTPServerV2(proxy, false)
	req := httptest.NewRequest(http.MethodPost, versionalV2(SnapshotJobCategory, DescribeExportAction), bytes.NewReader([]byte(`{"jobId":"3001"}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, int64(3001), proxy.getExportSnapshotStateReq.GetJobId())
	assert.Contains(t, w.Body.String(), `"state":"ExportSnapshotCompleted"`)
	assert.Contains(t, w.Body.String(), `"progress":100`)
	assert.Contains(t, w.Body.String(), `"totalBytes":4096`)
	assert.Contains(t, w.Body.String(), `"snapshotMetadataURI":"s3://foreign-bucket/export-root/snapshots/100/metadata/1.json"`)
}

func TestRestoreSnapshotJobRESTV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	proxy := &externalCollectionRESTProxy{}
	testEngine := initHTTPServerV2(proxy, false)

	req := httptest.NewRequest(http.MethodPost, versionalV2(SnapshotJobCategory, DescribeAction), bytes.NewReader([]byte(`{"jobId":"2001"}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, int64(2001), proxy.getRestoreSnapshotStateReq.GetJobId())
	assert.Contains(t, w.Body.String(), `"jobId":2001`)
	assert.Contains(t, w.Body.String(), `"collectionName":"restored_collection"`)
	assert.Contains(t, w.Body.String(), `"state":"RestoreSnapshotCompleted"`)

	req = httptest.NewRequest(http.MethodPost, versionalV2(SnapshotJobCategory, ListAction), bytes.NewReader([]byte(`{
		"dbName": "default",
		"collectionName": "restored_collection"
	}`)))
	w = httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "default", proxy.listRestoreSnapshotJobsReq.GetDbName())
	assert.Equal(t, "restored_collection", proxy.listRestoreSnapshotJobsReq.GetCollectionName())
	assert.Contains(t, w.Body.String(), `"records":[`)
	assert.Contains(t, w.Body.String(), `"jobId":2001`)
	assert.Contains(t, w.Body.String(), `"state":"RestoreSnapshotPending"`)
}

func TestRestoreSnapshotJobRESTV2InvalidJobID(t *testing.T) {
	paramtable.Init()
	testEngine := initHTTPServerV2(&externalCollectionRESTProxy{}, false)

	req := httptest.NewRequest(http.MethodPost, versionalV2(SnapshotJobCategory, DescribeAction), bytes.NewReader([]byte(`{"jobId":"bad"}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	returnBody := &ReturnErrMsg{}
	assert.NoError(t, json.Unmarshal(w.Body.Bytes(), returnBody))
	assert.NotZero(t, returnBody.Code)
	assert.Contains(t, returnBody.Message, "int64 jobId")
}

func TestRestoreExternalSnapshotRESTV2RequiresMetadataURI(t *testing.T) {
	paramtable.Init()
	testEngine := initHTTPServerV2(&externalCollectionRESTProxy{}, false)

	req := httptest.NewRequest(http.MethodPost, versionalV2(SnapshotJobCategory, RestoreExternalAction), bytes.NewReader([]byte(`{
		"targetCollectionName": "restored_books"
	}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	returnBody := &ReturnErrMsg{}
	assert.NoError(t, json.Unmarshal(w.Body.Bytes(), returnBody))
	assert.NotZero(t, returnBody.Code)
	assert.Contains(t, returnBody.Message, "missing required parameters")
}

func TestExternalCollectionJobDescribeRequiresJobIDRESTV2(t *testing.T) {
	paramtable.Init()
	testEngine := initHTTPServerV2(&externalCollectionRESTProxy{}, false)

	req := httptest.NewRequest(http.MethodPost, versionalV2(ExternalCollectionJobCategory, DescribeAction), bytes.NewReader([]byte(`{}`)))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	returnBody := &ReturnErrMsg{}
	assert.NoError(t, json.Unmarshal(w.Body.Bytes(), returnBody))
	assert.NotZero(t, returnBody.Code)
	assert.Contains(t, returnBody.Message, "missing required parameters")
}

/**
|          path| ListDatabases | ShowCollections | HasCollection | DescribeCollection | GetLoadState | DescribeIndex | GetCollectionStatistics | GetLoadingProgress |
|collections   |			   |		1		 |				 |					  |				 |				 |						   |					|
|has?coll	   |			   |				 |		1		 |					  |				 |				 |						   |					|
|desc?coll	   |			   |				 |				 |			1		  |		1		 |		1		 |						   |					|
|stats?coll	   |			   |				 |				 |					  |				 |				 |			1			   |					|
|loadState?coll|			   |				 |				 |					  |		1		 |				 |						   |		1			|
|collections   |			   |		1		 |				 |					  |				 |				 |						   |					|
|has/coll/	   |			   |				 |		1		 |					  |				 |				 |						   |					|
|has/coll/default/|			   |				 |		1		 |					  |				 |				 |						   |					|
|has/coll/db/  |		1	   |				 |				 |					  |				 |				 |						   |					|
|desc/coll/	   |			   |				 |				 |			1		  |		1		 |		1		 |						   |					|
|stats/coll/   |			   |				 |				 |					  |				 |				 |			1			   |					|
|loadState/coll|			   |				 |				 |					  |		1		 |				 |						   |		1			|

|          		path| ShowPartitions | HasPartition | GetPartitionStatistics |
|partitions?coll	|		1		 |				|						 |
|has?coll&part		|				 |		1		|						 |
|stats?coll&part	|				 |				|			1			 |
|partitions/coll	|		1		 |				|						 |
|has/coll/part		|				 |		1		|						 |
|stats/coll/part	|				 |				|			1			 |

|		path| ListCredUsers | SelectUser |
|users		|		1		|			 |
|desc?user	|				|	  1		 |
|users		|		1		|			 |
|desc/user	|				|	  1		 |

|		path| SelectRole | SelectGrant |
|roles		|		1	 |			   |
|desc?role	|			 |	  1		   |
|roles		|		1	 |			   |
|desc/role	|			 |	  1		   |

|		path| DescribeCollection | DescribeIndex |
|indexes	|		0			 |		1		 |
|desc?index	|					 |		1		 |
|indexes	|		0			 |		1		 |
|desc/index	|					 |		1		 |

|		path| ListAliases | DescribeAlias |
|aliases	|		1	  |				  |
|desc?alias	|			  |		1		  |
|aliases	|		1	  |				  |
|desc/alias	|			  |		1		  |

*/

func TestMethodGet(t *testing.T) {
	paramtable.Init()
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().ShowCollections(mock.Anything, mock.Anything).Return(&milvuspb.ShowCollectionsResponse{
		Status: &StatusSuccess,
	}, nil).Once()
	mp.EXPECT().ShowCollections(mock.Anything, mock.Anything).Return(&milvuspb.ShowCollectionsResponse{
		Status:          &StatusSuccess,
		CollectionNames: []string{DefaultCollectionName},
	}, nil).Once()
	mp.EXPECT().HasCollection(mock.Anything, mock.Anything).Return(&milvuspb.BoolResponse{
		Status: &StatusSuccess,
		Value:  true,
	}, nil).Once()
	mp.EXPECT().HasCollection(mock.Anything, mock.Anything).Return(&milvuspb.BoolResponse{Status: commonErrorStatus}, nil).Once()
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Twice()
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{Status: commonErrorStatus}, nil).Once()
	mp.EXPECT().GetLoadState(mock.Anything, mock.Anything).Return(&milvuspb.GetLoadStateResponse{Status: commonErrorStatus}, nil).Once()
	mp.EXPECT().GetLoadState(mock.Anything, mock.Anything).Return(&DefaultLoadStateResp, nil).Times(4)
	mp.EXPECT().GetLoadState(mock.Anything, mock.Anything).Return(&milvuspb.GetLoadStateResponse{
		Status: &StatusSuccess,
		State:  commonpb.LoadState_LoadStateNotExist,
	}, nil).Once()
	mp.EXPECT().GetLoadState(mock.Anything, mock.Anything).Return(&milvuspb.GetLoadStateResponse{
		Status: &StatusSuccess,
		State:  commonpb.LoadState_LoadStateNotLoad,
	}, nil).Once()
	mp.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&milvuspb.DescribeIndexResponse{Status: commonErrorStatus}, nil).Once()
	mp.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&DefaultDescIndexesReqp, nil).Times(3)
	mp.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(nil, merr.WrapErrIndexNotFoundForCollection(DefaultCollectionName)).Once()
	mp.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&milvuspb.DescribeIndexResponse{
		Status: merr.Status(merr.WrapErrIndexNotFoundForCollection(DefaultCollectionName)),
	}, nil).Once()
	mp.EXPECT().GetCollectionStatistics(mock.Anything, mock.Anything).Return(&milvuspb.GetCollectionStatisticsResponse{
		Status: commonSuccessStatus,
		Stats: []*commonpb.KeyValuePair{
			{Key: "row_count", Value: "0"},
		},
	}, nil).Once()
	mp.EXPECT().GetCollectionStatistics(mock.Anything, mock.Anything).Return(&milvuspb.GetCollectionStatisticsResponse{
		Status: commonSuccessStatus,
		Stats: []*commonpb.KeyValuePair{
			{Key: "row_count", Value: "abc"},
		},
	}, nil).Once()
	mp.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).Return(&milvuspb.GetLoadingProgressResponse{
		Status:   commonSuccessStatus,
		Progress: int64(77),
	}, nil).Once()
	mp.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).Return(&milvuspb.GetLoadingProgressResponse{
		Status:   commonSuccessStatus,
		Progress: int64(100),
	}, nil).Once()
	mp.EXPECT().GetLoadingProgress(mock.Anything, mock.Anything).Return(&milvuspb.GetLoadingProgressResponse{Status: commonErrorStatus}, nil).Once()
	mp.EXPECT().ShowPartitions(mock.Anything, mock.Anything).Return(&milvuspb.ShowPartitionsResponse{
		Status:         &StatusSuccess,
		PartitionNames: []string{DefaultPartitionName},
	}, nil).Once()
	mp.EXPECT().HasPartition(mock.Anything, mock.Anything).Return(&milvuspb.BoolResponse{
		Status: &StatusSuccess,
		Value:  true,
	}, nil).Once()
	mp.EXPECT().GetPartitionStatistics(mock.Anything, mock.Anything).Return(&milvuspb.GetPartitionStatisticsResponse{
		Status: commonSuccessStatus,
		Stats: []*commonpb.KeyValuePair{
			{Key: "row_count", Value: "0"},
		},
	}, nil).Once()
	mp.EXPECT().ListCredUsers(mock.Anything, mock.Anything).Return(&milvuspb.ListCredUsersResponse{
		Status:    &StatusSuccess,
		Usernames: []string{util.UserRoot},
	}, nil).Once()
	mp.EXPECT().SelectUser(mock.Anything, mock.Anything).Return(&milvuspb.SelectUserResponse{
		Status: &StatusSuccess,
		Results: []*milvuspb.UserResult{
			{User: &milvuspb.UserEntity{Name: util.UserRoot}, Roles: []*milvuspb.RoleEntity{
				{Name: util.RoleAdmin},
			}},
		},
	}, nil).Once()
	mp.EXPECT().SelectRole(mock.Anything, mock.Anything).Return(&milvuspb.SelectRoleResponse{
		Status: &StatusSuccess,
		Results: []*milvuspb.RoleResult{
			{Role: &milvuspb.RoleEntity{Name: util.RoleAdmin}},
		},
	}, nil).Once()
	mp.EXPECT().SelectRole(mock.Anything, mock.Anything).Return(&milvuspb.SelectRoleResponse{
		Status: &StatusSuccess,
		Results: []*milvuspb.RoleResult{
			{Role: &milvuspb.RoleEntity{Name: util.RoleAdmin, Description: "admin role"}},
		},
	}, nil).Once()
	mp.EXPECT().SelectGrant(mock.Anything, mock.Anything).Return(&milvuspb.SelectGrantResponse{
		Status: &StatusSuccess,
		Entities: []*milvuspb.GrantEntity{
			{
				Role:       &milvuspb.RoleEntity{Name: util.RoleAdmin},
				Object:     &milvuspb.ObjectEntity{Name: "global"},
				ObjectName: "",
				DbName:     util.DefaultDBName,
				Grantor: &milvuspb.GrantorEntity{
					User:      &milvuspb.UserEntity{Name: util.UserRoot},
					Privilege: &milvuspb.PrivilegeEntity{Name: "*"},
				},
			},
		},
	}, nil).Once()
	mp.EXPECT().ListAliases(mock.Anything, mock.Anything).Return(&milvuspb.ListAliasesResponse{Status: commonErrorStatus}, nil).Once()
	mp.EXPECT().ListAliases(mock.Anything, mock.Anything).Return(&milvuspb.ListAliasesResponse{
		Status: &StatusSuccess,
	}, nil).Once()
	mp.EXPECT().ListAliases(mock.Anything, mock.Anything).Return(&milvuspb.ListAliasesResponse{
		Status:  &StatusSuccess,
		Aliases: []string{DefaultAliasName},
	}, nil).Once()
	mp.EXPECT().DescribeAlias(mock.Anything, mock.Anything).Return(&milvuspb.DescribeAliasResponse{
		Status: &StatusSuccess,
		Alias:  DefaultAliasName,
	}, nil).Once()
	mp.EXPECT().ListPrivilegeGroups(mock.Anything, mock.Anything).Return(&milvuspb.ListPrivilegeGroupsResponse{
		Status:          &StatusSuccess,
		PrivilegeGroups: []*milvuspb.PrivilegeGroupInfo{{GroupName: "group1", Privileges: []*milvuspb.PrivilegeEntity{{Name: "*"}}}},
	}, nil).Once()

	testEngine := initHTTPServerV2(mp, false)
	queryTestCases := []rawTestCase{}
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, ListAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, ListAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, HasAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path:    versionalV2(CollectionCategory, HasAction),
		errMsg:  "",
		errCode: 65535,
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, DescribeAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, DescribeAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path:    versionalV2(CollectionCategory, DescribeAction),
		errMsg:  "",
		errCode: 65535,
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, StatsAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, StatsAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, LoadStateAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, LoadStateAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, LoadStateAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path:    versionalV2(CollectionCategory, LoadStateAction),
		errCode: 100,
		errMsg:  "collection not found[collection=book]",
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, LoadStateAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(PartitionCategory, ListAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(PartitionCategory, HasAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(PartitionCategory, StatsAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(UserCategory, ListAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(UserCategory, DescribeAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(RoleCategory, ListAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(RoleCategory, DescribeAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(IndexCategory, ListAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(IndexCategory, DescribeAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(IndexCategory, ListAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(IndexCategory, ListAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(AliasCategory, ListAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(AliasCategory, DescribeAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(PrivilegeGroupCategory, ListAction),
	})

	for _, testcase := range queryTestCases {
		t.Run(testcase.path, func(t *testing.T) {
			bodyReader := bytes.NewReader([]byte(`{` +
				`"collectionName": "` + DefaultCollectionName + `",` +
				`"partitionName": "` + DefaultPartitionName + `",` +
				`"indexName": "` + DefaultIndexName + `",` +
				`"userName": "` + util.UserRoot + `",` +
				`"roleName": "` + util.RoleAdmin + `",` +
				`"aliasName": "` + DefaultAliasName + `",` +
				`"privilegeGroupName": "pg"` +
				`}`))
			req := httptest.NewRequest(http.MethodPost, testcase.path, bodyReader)
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.Nil(t, err)
			assert.Equal(t, testcase.errCode, returnBody.Code)
			if testcase.errCode != 0 {
				assert.Equal(t, testcase.errMsg, returnBody.Message)
			}
		})
	}
}

var commonSuccessStatus = &commonpb.Status{
	ErrorCode: commonpb.ErrorCode_Success,
	Code:      merr.Code(nil),
	Reason:    "",
}

var commonErrorStatus = &commonpb.Status{
	ErrorCode: commonpb.ErrorCode_CollectionNameNotFound, // 28
	Reason:    "",
}

func TestRoleDescriptionV2(t *testing.T) {
	paramtable.Init()
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().CreateRole(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.CreateRoleRequest) (*commonpb.Status, error) {
		assert.Equal(t, "test_role", req.GetEntity().GetName())
		assert.Equal(t, "role description", req.GetEntity().GetDescription())
		return commonSuccessStatus, nil
	}).Once()
	mp.EXPECT().AlterRole(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.AlterRoleRequest) (*commonpb.Status, error) {
		assert.Equal(t, "test_role", req.GetRoleName())
		assert.Equal(t, "updated description", req.GetDescription())
		return commonSuccessStatus, nil
	}).Once()
	mp.EXPECT().SelectRole(mock.Anything, mock.Anything).Return(&milvuspb.SelectRoleResponse{
		Status: &StatusSuccess,
		Results: []*milvuspb.RoleResult{
			{Role: &milvuspb.RoleEntity{Name: "test_role", Description: "updated description"}},
		},
	}, nil).Once()
	mp.EXPECT().SelectGrant(mock.Anything, mock.Anything).Return(&milvuspb.SelectGrantResponse{
		Status: &StatusSuccess,
	}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)

	post := func(path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(body)))
		w := httptest.NewRecorder()
		testEngine.ServeHTTP(w, req)
		return w
	}

	w := post(versionalV2(RoleCategory, CreateAction), `{"roleName": "test_role", "description": "role description"}`)
	assert.Equal(t, http.StatusOK, w.Code)

	w = post(versionalV2(RoleCategory, AlterAction), `{"roleName": "test_role", "description": "updated description"}`)
	assert.Equal(t, http.StatusOK, w.Code)

	w = post(versionalV2(RoleCategory, DescribeAction), `{"roleName": "test_role"}`)
	assert.Equal(t, http.StatusOK, w.Code)
	returnBody := map[string]any{}
	assert.Nil(t, json.Unmarshal(w.Body.Bytes(), &returnBody))
	assert.EqualValues(t, 0, returnBody[HTTPReturnCode])
	assert.Equal(t, "updated description", returnBody[HTTPReturnDescription])
}

func TestMethodDelete(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DropCollection(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().DropPartition(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().DeleteCredential(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().DropRole(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().DropIndex(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().DropAlias(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().DropPrivilegeGroup(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	testEngine := initHTTPServerV2(mp, false)
	queryTestCases := []rawTestCase{}
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, DropAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(PartitionCategory, DropAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(UserCategory, DropAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(RoleCategory, DropAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(IndexCategory, DropAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(AliasCategory, DropAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(PrivilegeGroupCategory, DropAction),
	})
	for _, testcase := range queryTestCases {
		t.Run(testcase.path, func(t *testing.T) {
			bodyReader := bytes.NewReader([]byte(`{"collectionName": "` + DefaultCollectionName + `", "partitionName": "` + DefaultPartitionName +
				`", "userName": "` + util.UserRoot + `", "roleName": "` + util.RoleAdmin + `", "indexName": "` + DefaultIndexName + `", "aliasName": "` + DefaultAliasName + `", "privilegeGroupName": "pg"}`))
			req := httptest.NewRequest(http.MethodPost, testcase.path, bodyReader)
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.Nil(t, err)
			assert.Equal(t, testcase.errCode, returnBody.Code)
			if testcase.errCode != 0 {
				assert.Equal(t, testcase.errMsg, returnBody.Message)
			}
			fmt.Println(w.Body.String())
		})
	}
}

func TestDropRoleForce(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	testCases := []struct {
		name      string
		body      string
		forceDrop bool
	}{
		{name: "default", body: `{"roleName": "r1"}`, forceDrop: false},
		{name: "force false", body: `{"roleName": "r1", "force": false}`, forceDrop: false},
		{name: "force true", body: `{"roleName": "r1", "force": true}`, forceDrop: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mp := mocks.NewMockProxy(t)
			mp.EXPECT().DropRole(mock.Anything, mock.MatchedBy(func(req *milvuspb.DropRoleRequest) bool {
				return req.GetRoleName() == "r1" && req.GetForceDrop() == tc.forceDrop
			})).Return(commonSuccessStatus, nil).Once()
			testEngine := initHTTPServerV2(mp, false)
			req := httptest.NewRequest(http.MethodPost, versionalV2(RoleCategory, DropAction), bytes.NewReader([]byte(tc.body)))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			returnBody := &ReturnErrMsg{}
			assert.NoError(t, json.Unmarshal(w.Body.Bytes(), returnBody))
			assert.EqualValues(t, 0, returnBody.Code)
		})
	}
}

func TestMethodPost(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().CreateCollection(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().RenameCollection(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Times(3)
	mp.EXPECT().ReleaseCollection(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().CreatePartition(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().LoadPartitions(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().ReleasePartitions(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().CreateCredential(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().UpdateCredential(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().OperateUserRole(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Twice()
	mp.EXPECT().CreateRole(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().OperatePrivilege(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Times(2)
	mp.EXPECT().OperatePrivilegeV2(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Times(2)
	mp.EXPECT().CreateIndex(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Twice()
	mp.EXPECT().CreateIndex(mock.Anything, mock.Anything).Return(commonErrorStatus, nil).Once()
	mp.EXPECT().CreateAlias(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().AlterAlias(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().CreatePrivilegeGroup(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
	mp.EXPECT().OperatePrivilegeGroup(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Twice()
	mp.EXPECT().ImportV2(mock.Anything, mock.Anything).Return(&internalpb.ImportResponse{
		Status: commonSuccessStatus, JobID: "1234567890",
	}, nil).Once()
	mp.EXPECT().ListImports(mock.Anything, mock.Anything).Return(&internalpb.ListImportsResponse{
		Status: &StatusSuccess,
		JobIDs: []string{"1", "2", "3", "4"},
		States: []internalpb.ImportJobState{
			internalpb.ImportJobState_Pending,
			internalpb.ImportJobState_Importing,
			internalpb.ImportJobState_Failed,
			internalpb.ImportJobState_Completed,
		},
		Reasons:         []string{"", "", "mock reason", ""},
		Progresses:      []int64{0, 30, 0, 100},
		CollectionNames: []string{"AAA", "BBB", "CCC", "DDD"},
	}, nil).Once()
	mp.EXPECT().GetImportProgress(mock.Anything, mock.Anything).Return(&internalpb.GetImportProgressResponse{
		Status:   &StatusSuccess,
		State:    internalpb.ImportJobState_Completed,
		Reason:   "",
		Progress: 100,
	}, nil).Twice()
	mp.EXPECT().GetSegmentsInfo(mock.Anything, mock.Anything).Return(&internalpb.GetSegmentsInfoResponse{
		Status: &StatusSuccess,
		SegmentInfos: []*internalpb.SegmentInfo{
			{
				SegmentID:    3,
				CollectionID: 1,
				PartitionID:  2,
				NumRows:      1000,
				VChannel:     "ch-1",
				State:        commonpb.SegmentState_Flushed,
				Level:        commonpb.SegmentLevel_L1,
				IsSorted:     true,
				InsertLogs: []*internalpb.FieldBinlog{
					{
						FieldID: 0,
						LogIDs:  []int64{1, 5, 9},
					},
					{
						FieldID: 1,
						LogIDs:  []int64{2, 6, 10},
					},
					{
						FieldID: 100,
						LogIDs:  []int64{3, 7, 11},
					},
					{
						FieldID: 101,
						LogIDs:  []int64{4, 8, 12},
					},
				},
				DeltaLogs: []*internalpb.FieldBinlog{
					{
						FieldID: 100,
						LogIDs:  []int64{13, 14, 15},
					},
				},
				StatsLogs: []*internalpb.FieldBinlog{
					{
						FieldID: 100,
						LogIDs:  []int64{16},
					},
				},
			},
		},
	}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)
	queryTestCases := []rawTestCase{}
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, CreateAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, RenameAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, LoadAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, RefreshLoadAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(CollectionCategory, ReleaseAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(PartitionCategory, CreateAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(PartitionCategory, LoadAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(PartitionCategory, ReleaseAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(UserCategory, CreateAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(UserCategory, UpdatePasswordAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(UserCategory, GrantRoleAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(UserCategory, RevokeRoleAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(RoleCategory, CreateAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(RoleCategory, GrantPrivilegeAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(RoleCategory, RevokePrivilegeAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(RoleCategory, GrantPrivilegeActionV2),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(RoleCategory, RevokePrivilegeActionV2),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(IndexCategory, CreateAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path:    versionalV2(IndexCategory, CreateAction),
		errMsg:  "",
		errCode: 65535,
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(AliasCategory, CreateAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(AliasCategory, AlterAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(ImportJobCategory, CreateAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(ImportJobCategory, ListAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(ImportJobCategory, GetProgressAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(ImportJobCategory, DescribeAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(PrivilegeGroupCategory, CreateAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(PrivilegeGroupCategory, AddPrivilegesToGroupAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(PrivilegeGroupCategory, RemovePrivilegesFromGroupAction),
	})
	queryTestCases = append(queryTestCases, rawTestCase{
		path: versionalV2(SegmentCategory, DescribeAction),
	})

	for _, testcase := range queryTestCases {
		t.Run(testcase.path, func(t *testing.T) {
			bodyReader := bytes.NewReader([]byte(`{` +
				`"collectionName": "` + DefaultCollectionName + `", "newCollectionName": "test", "newDbName": "",` +
				`"partitionName": "` + DefaultPartitionName + `", "partitionNames": ["` + DefaultPartitionName + `"],` +
				`"schema": {"fields": [{"fieldName": "book_id", "dataType": "Int64", "elementTypeParams": {}}, {"fieldName": "book_intro", "dataType": "FloatVector", "elementTypeParams": {"dim": 2}}]},` +
				`"indexParams": [{"indexName": "` + DefaultIndexName + `", "fieldName": "book_intro", "metricType": "L2", "params": {"nlist": 30, "index_type": "IVF_FLAT"}}],` +
				`"userName": "` + util.UserRoot + `", "password": "Milvus", "newPassword": "milvus", "roleName": "` + util.RoleAdmin + `",` +
				`"roleName": "` + util.RoleAdmin + `", "objectType": "Global", "objectName": "*", "privilege": "*",` +
				`"privilegeGroupName": "pg", "privileges": ["create", "drop"],` +
				`"aliasName": "` + DefaultAliasName + `",` +
				`"jobId": "1234567890",` +
				`"files": [["book.json"]]` +
				`}`))
			req := httptest.NewRequest(http.MethodPost, testcase.path, bodyReader)
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.Nil(t, err)
			assert.Equal(t, testcase.errCode, returnBody.Code)
			if testcase.errCode != 0 {
				assert.Equal(t, testcase.errMsg, returnBody.Message)
			}
			fmt.Println(w.Body.String())
		})
	}
}

func TestUserDescriptionV2(t *testing.T) {
	paramtable.Init()

	description := "用户描述"
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().
		CreateCredential(mock.Anything, mock.MatchedBy(func(req *milvuspb.CreateCredentialRequest) bool {
			return req.GetUsername() == util.UserRoot &&
				req.GetPassword() == crypto.Base64Encode("Milvus") &&
				req.Description != nil &&
				req.GetDescription() == description
		})).
		Return(commonSuccessStatus, nil).
		Once()
	mp.EXPECT().
		UpdateCredential(mock.Anything, mock.MatchedBy(func(req *milvuspb.UpdateCredentialRequest) bool {
			return req.GetUsername() == util.UserRoot &&
				req.GetOldPassword() == "" &&
				req.GetNewPassword() == "" &&
				req.Description != nil &&
				req.GetDescription() == description
		})).
		Return(commonSuccessStatus, nil).
		Once()
	mp.EXPECT().
		SelectUser(mock.Anything, mock.Anything).
		Return(&milvuspb.SelectUserResponse{
			Status: &StatusSuccess,
			Results: []*milvuspb.UserResult{
				{
					User:        &milvuspb.UserEntity{Name: util.UserRoot},
					Roles:       []*milvuspb.RoleEntity{{Name: util.RoleAdmin}},
					Description: description,
				},
			},
		}, nil).
		Once()

	testEngine := initHTTPServerV2(mp, false)
	for _, testcase := range []struct {
		path string
		body string
	}{
		{
			path: versionalV2(UserCategory, CreateAction),
			body: `{"userName":"` + util.UserRoot + `","password":"Milvus","description":"` + description + `"}`,
		},
		{
			path: versionalV2(UserCategory, UpdatePasswordAction),
			body: `{"userName":"` + util.UserRoot + `","description":"` + description + `"}`,
		},
		{
			path: versionalV2(UserCategory, DescribeAction),
			body: `{"userName":"` + util.UserRoot + `"}`,
		},
	} {
		t.Run(testcase.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, testcase.path, bytes.NewReader([]byte(testcase.body)))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)

			resp := map[string]interface{}{}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
			assert.Equal(t, float64(0), resp[HTTPReturnCode])
			if testcase.path == versionalV2(UserCategory, DescribeAction) {
				assert.Equal(t, description, resp[HTTPReturnDescription])
				assert.Equal(t, []interface{}{util.RoleAdmin}, resp[HTTPReturnData])
			}
		})
	}
}

func TestCreateImportJobPreservesRBACRoleContext(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "true")
	defer paramtable.Get().Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key)
	paramtable.Get().Save(proxy.Params.CommonCfg.RootShouldBindRole.Key, "true")
	defer paramtable.Get().Reset(proxy.Params.CommonCfg.RootShouldBindRole.Key)

	mp := mocks.NewMockProxy(t)
	mp.EXPECT().ImportV2(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, req *internalpb.ImportRequest) (*internalpb.ImportResponse, error) {
			roles, ok := ctx.Value(proxy.RBACRoleContextKey).([]string)
			assert.True(t, ok)
			assert.ElementsMatch(t, []string{util.RoleAdmin, util.RolePublic}, roles)
			return &internalpb.ImportResponse{
				Status: commonSuccessStatus,
				JobID:  "1234567890",
			}, nil
		}).Once()
	testEngine := initHTTPServerV2(mp, true)

	bodyReader := bytes.NewReader([]byte(`{"collectionName": "` + DefaultCollectionName + `", "files": [["book.json"]]}`))
	req := httptest.NewRequest(http.MethodPost, versionalV2(ImportJobCategory, CreateAction), bodyReader)
	req.SetBasicAuth(util.UserRoot, getDefaultRootPassword())
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	returnBody := &ReturnErrMsg{}
	err := json.Unmarshal(w.Body.Bytes(), returnBody)
	assert.NoError(t, err)
	assert.Equal(t, merr.Code(nil), returnBody.Code)
}

// newRESTV2ServerForRBACTest builds a v2 REST server whose auth middleware sets
// the parsed username directly, without re-initializing the proxy privilege
// cache (genAuthMiddleWare resets it, which would wipe test grants).
func newRESTV2ServerForRBACTest(t *testing.T, pxy types.ProxyComponent, middleware ...gin.HandlerFunc) http.Handler {
	t.Helper()
	h := NewHandlersV2(pxy)
	ginHandler := gin.Default()
	ginHandler.Use(middleware...)
	appV2 := ginHandler.Group("/v2/vectordb", func(c *gin.Context) {
		username, _, ok := ParseUsernamePassword(c)
		if !ok || username == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{HTTPReturnCode: merr.Code(merr.ErrNeedAuthenticate), HTTPReturnMessage: merr.ErrNeedAuthenticate.Error()})
			return
		}
		c.Set(ContextUsername, username)
	})
	h.RegisterRoutesToV2(appV2)
	return DQLStreamingHTTPHandler(ginHandler)
}

func TestRESTV2EntitySchemaAuthorization(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for _, key := range []string{params.CommonCfg.AuthorizationEnabled.Key, params.ProxyCfg.ResolveAliasForPrivilege.Key} {
		require.NoError(t, params.Save(key, "true"))
		t.Cleanup(func() { require.NoError(t, params.Reset(key)) })
	}

	const (
		username = "entity_user"
		role     = "entity_role"
		row      = `"data":[{"id":8,"score":8,"emb":[8,0]}]`
		missing  = `"data":[{"id":8}]`
	)
	t.Cleanup(proxy.InitEmptyMetaCacheForTest().Close)
	policy := privilege.GetPrivilegeCache()
	require.NoError(t, policy.RefreshPolicyInfo(t.Context(), typeutil.CacheOp{
		OpType: typeutil.CacheAddUserToRole,
		OpKey:  funcutil.EncodeUserRoleCache(username, role),
	}))
	// The default database allows only DescribeCollection. Each other
	// database grants exactly the operation under test on book.
	require.NoError(t, policy.RefreshPolicyInfo(t.Context(), typeutil.CacheOp{
		OpType: typeutil.CacheGrantPrivilege,
		OpKey:  funcutil.PolicyForPrivilege(role, commonpb.ObjectType_Global.String(), "*", commonpb.ObjectPrivilege_PrivilegeDescribeCollection.String(), DefaultDbName),
	}))
	schema, err := metacache.NewSchemaInfo(&schemapb.CollectionSchema{
		Name: DefaultCollectionName,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "score", DataType: schemapb.DataType_Int32},
			{FieldID: 102, Name: "emb", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}}},
		},
	})
	require.NoError(t, err)
	auth := func(req *http.Request) { req.SetBasicAuth(username, "pwd") }
	for _, tc := range []struct {
		action         string
		priv           commonpb.ObjectPrivilege
		valid, invalid string
		code           int32
	}{
		{InsertAction, commonpb.ObjectPrivilege_PrivilegeInsert, row, missing, merr.Code(merr.ErrInvalidInsertData)},
		{UpsertAction, commonpb.ObjectPrivilege_PrivilegeUpsert, row, missing, merr.Code(merr.ErrInvalidInsertData)},
		{GetAction, commonpb.ObjectPrivilege_PrivilegeQuery, `"id":[7]`, `"id":["abc"]`, merr.Code(merr.ErrCheckPrimaryKey)},
		{QueryAction, commonpb.ObjectPrivilege_PrivilegeQuery, `"filter":"id == 7"`, "", 0},
		{DeleteAction, commonpb.ObjectPrivilege_PrivilegeDelete, `"filter":"id == 7"`, "", 0},
	} {
		t.Run(tc.action, func(t *testing.T) {
			db := "db_" + tc.action
			require.NoError(t, policy.RefreshPolicyInfo(t.Context(), typeutil.CacheOp{
				OpType: typeutil.CacheGrantPrivilege,
				OpKey:  funcutil.PolicyForPrivilege(role, commonpb.ObjectType_Collection.String(), DefaultCollectionName, tc.priv.String(), db),
			}))
			cache := proxy.NewMockCache(t)
			cache.EXPECT().ResolveCollectionAlias(mock.Anything, mock.Anything, DefaultCollectionName).Return(DefaultCollectionName, nil).Maybe()
			cache.EXPECT().GetCollectionSchema(mock.Anything, DefaultDbName, DefaultCollectionName).Return(schema, nil).Maybe()
			var loggedDB, loggedCollection, loggedConsistency string
			captureTarget := func(c *gin.Context) {
				c.Next()
				entry := info.NewRestfulInfo(c)
				entry.InitReq()
				loggedDB, loggedCollection = entry.DbName(), entry.CollectionName()
				loggedConsistency = entry.ConsistencyLevel()
			}
			engine := newRESTV2ServerForRBACTest(t, proxyComponentWithMetaCache{ProxyComponent: mocks.NewMockProxy(t), metaCache: cache}, captureTarget)
			path := versionalV2(EntityCategory, tc.action)
			fields := tc.valid
			if tc.invalid != "" {
				fields = tc.invalid
			}
			if tc.priv == commonpb.ObjectPrivilege_PrivilegeQuery {
				fields += `,"consistencyLevel":"Eventually"`
			}
			body := `{"collectionName":"book",` + fields + `}`
			for _, user := range []string{"no_grants", username} {
				w, ret := postTo(t, engine, path, body, func(req *http.Request) { req.SetBasicAuth(user, "pwd") })
				assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
				assert.Contains(t, ret.Message, tc.priv.String())
				assert.Equal(t, DefaultDbName, loggedDB)
				assert.Equal(t, DefaultCollectionName, loggedCollection)
				if tc.priv == commonpb.ObjectPrivilege_PrivilegeQuery {
					assert.Equal(t, "Eventually", loggedConsistency)
				}
			}
			if tc.priv == commonpb.ObjectPrivilege_PrivilegeQuery {
				for _, level := range []struct{ input, logged string }{
					{"invalid", info.Unknown},
					{"Strong", "Strong"},
					{"", "Bounded"},
				} {
					w, ret := postTo(t, engine, path, strings.Replace(body, "Eventually", level.input, 1), auth)
					assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
					assert.Contains(t, ret.Message, tc.priv.String())
					assert.Equal(t, level.logged, loggedConsistency, "consistencyLevel=%q", level.input)
					assert.Equal(t, DefaultCollectionName, loggedCollection)
				}
			}
			cache.AssertNumberOfCalls(t, "GetCollectionSchema", 0)

			withDB := func(req *http.Request) {
				auth(req)
				req.Header.Set(HTTPHeaderDBName, db)
			}
			if tc.priv == commonpb.ObjectPrivilege_PrivilegeQuery {
				cache.EXPECT().GetCollectionSchema(mock.Anything, db, DefaultCollectionName).Return(schema, nil).Once()
				invalid := `{"collectionName":"book","consistencyLevel":"invalid",` + tc.valid + `}`
				w, ret := postTo(t, engine, path, invalid, withDB)
				assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
				assert.Equal(t, merr.Code(merr.ErrParameterInvalid), ret.Code, ret.Message)
				assert.Equal(t, info.Unknown, loggedConsistency)
				assert.Equal(t, db, loggedDB)
				assert.Equal(t, DefaultCollectionName, loggedCollection)
			}
			if tc.invalid != "" {
				cache.EXPECT().GetCollectionSchema(mock.Anything, db, DefaultCollectionName).Return(schema, nil).Once()
				w, ret := postTo(t, engine, path, body, withDB)
				assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
				assert.Equal(t, tc.code, ret.Code, ret.Message)
			}

			// A cache miss still requires the separate DescribeCollection privilege.
			cache.EXPECT().GetCollectionSchema(mock.Anything, db, DefaultCollectionName).Return(nil, merr.ErrCollectionNotFound).Once()
			w, ret := postTo(t, engine, path, body, withDB)
			assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
			assert.Contains(t, ret.Message, commonpb.ObjectPrivilege_PrivilegeDescribeCollection.String())

			// An alias can change between preparation and dispatch.
			target := DefaultCollectionName
			cache.EXPECT().ResolveCollectionAlias(mock.Anything, db, "current").RunAndReturn(
				func(context.Context, string, string) (string, error) { return target, nil },
			).Twice()
			cache.EXPECT().GetCollectionSchema(mock.Anything, db, "current").Run(
				func(context.Context, string, string) { target = "other_books" },
			).Return(schema, nil).Once()
			body = fmt.Sprintf(`{"dbName":%q,"collectionName":"current",%s}`, db, tc.valid)
			w, ret = postTo(t, engine, path, body, auth)
			assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
			assert.Contains(t, ret.Message, tc.priv.String())
		})
	}
}

// TestRESTV2AliasRBAC guards the alias-resolution wiring of the REST v2
// authorization path: the handlers must authorize through the injected
// MetaCache (PrivilegeInterceptorWithMetaCache), not a nil one, so a role
// granted on the real collection is honored when the request addresses the
// collection through an alias.
func TestRESTV2AliasRBAC(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "true")
	t.Cleanup(func() { paramtable.Get().Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key) })
	paramtable.Get().Save(proxy.Params.ProxyCfg.ResolveAliasForPrivilege.Key, "true")
	t.Cleanup(func() { paramtable.Get().Reset(proxy.Params.ProxyCfg.ResolveAliasForPrivilege.Key) })
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	t.Cleanup(func() { paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key) })
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	t.Cleanup(func() { paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key) })

	const (
		username = "alice"
		role     = "role_reader"
		alias    = "orders_current"
		realCol  = "orders"
	)

	cache := proxy.InitEmptyMetaCacheForTest()
	require.NotNil(t, cache)
	patch := mockey.Mock((*proxy.MetaCache).ResolveCollectionAlias).Return(realCol, nil).Build()
	t.Cleanup(func() { patch.UnPatch() })

	privCache := privilege.GetPrivilegeCache()
	require.NotNil(t, privCache)
	require.NoError(t, privCache.RefreshPolicyInfo(context.Background(), typeutil.CacheOp{
		OpType: typeutil.CacheGrantPrivilege,
		OpKey:  funcutil.PolicyForPrivilege(role, commonpb.ObjectType_Collection.String(), realCol, commonpb.ObjectPrivilege_PrivilegeLoad.String(), util.DefaultDBName),
	}))
	require.NoError(t, privCache.RefreshPolicyInfo(context.Background(), typeutil.CacheOp{
		OpType: typeutil.CacheAddUserToRole,
		OpKey:  funcutil.EncodeUserRoleCache(username, role),
	}))

	mp := mocks.NewMockProxy(t)
	mp.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Twice()
	testEngine := newRESTV2ServerForRBACTest(t, proxyComponentWithMetaCache{ProxyComponent: mp, metaCache: cache})

	loadPath := versionalV2(CollectionCategory, LoadAction)
	for _, tc := range []struct {
		name string
		coll string
	}{
		{"real collection name", realCol},
		{"alias resolves to the granted collection", alias},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := bytes.NewReader([]byte(`{"collectionName": "` + tc.coll + `"}`))
			req := httptest.NewRequest(http.MethodPost, loadPath, body)
			req.SetBasicAuth(username, "pwd")
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
			returnBody := &ReturnErrMsg{}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), returnBody))
			assert.Equal(t, merr.Code(nil), returnBody.Code, w.Body.String())
		})
	}
}

// TestRESTV2AliasRBAC_GrantOnAliasStringDenied verifies the inverse: a grant
// scoped to the alias string must NOT authorize access through the alias, since
// the alias is resolved to the real collection before enforcement.
func TestRESTV2AliasRBAC_GrantOnAliasStringDenied(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "true")
	t.Cleanup(func() { paramtable.Get().Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key) })
	paramtable.Get().Save(proxy.Params.ProxyCfg.ResolveAliasForPrivilege.Key, "true")
	t.Cleanup(func() { paramtable.Get().Reset(proxy.Params.ProxyCfg.ResolveAliasForPrivilege.Key) })
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	t.Cleanup(func() { paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key) })

	const (
		username = "alice"
		role     = "role_reader"
		alias    = "orders_current"
		realCol  = "orders"
	)

	cache := proxy.InitEmptyMetaCacheForTest()
	require.NotNil(t, cache)
	patch := mockey.Mock((*proxy.MetaCache).ResolveCollectionAlias).Return(realCol, nil).Build()
	t.Cleanup(func() { patch.UnPatch() })

	privCache := privilege.GetPrivilegeCache()
	require.NotNil(t, privCache)
	require.NoError(t, privCache.RefreshPolicyInfo(context.Background(), typeutil.CacheOp{
		OpType: typeutil.CacheGrantPrivilege,
		OpKey:  funcutil.PolicyForPrivilege(role, commonpb.ObjectType_Collection.String(), alias, commonpb.ObjectPrivilege_PrivilegeLoad.String(), util.DefaultDBName),
	}))
	require.NoError(t, privCache.RefreshPolicyInfo(context.Background(), typeutil.CacheOp{
		OpType: typeutil.CacheAddUserToRole,
		OpKey:  funcutil.EncodeUserRoleCache(username, role),
	}))

	mp := mocks.NewMockProxy(t)
	testEngine := newRESTV2ServerForRBACTest(t, proxyComponentWithMetaCache{ProxyComponent: mp, metaCache: cache})

	body := bytes.NewReader([]byte(`{"collectionName": "` + alias + `"}`))
	req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionCategory, LoadAction), body)
	req.SetBasicAuth(username, "pwd")
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	mp.AssertNotCalled(t, "LoadCollection", mock.Anything, mock.Anything)
}

func validateTestCases(t *testing.T, testEngine http.Handler, queryTestCases []requestBodyTestCase, allowInt64 bool) {
	for i, testcase := range queryTestCases {
		t.Run(testcase.path, func(t *testing.T) {
			bodyReader := bytes.NewReader(testcase.requestBody)
			req := httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, testcase.path), bodyReader)
			if allowInt64 {
				req.Header.Set(HTTPHeaderAllowInt64, "true")
			}
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code, "case %d: ", i, string(testcase.requestBody))
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.Nil(t, err, "case %d: ", i)
			assert.Equal(t, testcase.errCode, returnBody.Code, "case: %d, request body: %s ", i, string(testcase.requestBody))
			if testcase.errCode != 0 {
				assert.Contains(t, returnBody.Message, testcase.errMsg, "case: %d, request body: %s", i, string(testcase.requestBody))
			}
			fmt.Println(w.Body.String())
		})
	}
}

func TestDML(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Times(2)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Times(3)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Times(6)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{Status: commonErrorStatus}, nil).Times(4)
	mp.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		if proxy.MatchCountRule(req.OutputFields) {
			for _, pair := range req.QueryParams {
				if pair.GetKey() == proxy.LimitKey {
					return nil, errors.New("mock error")
				}
			}
		}
		return &milvuspb.QueryResults{Status: commonSuccessStatus, OutputFields: []string{}, FieldsData: []*schemapb.FieldData{}}, nil
	}).Times(4)
	mp.EXPECT().Insert(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{Status: commonSuccessStatus, InsertCnt: int64(0), IDs: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{}}}}}, nil).Once()
	mp.EXPECT().Insert(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{Status: commonSuccessStatus, InsertCnt: int64(0), IDs: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{}}}}}, nil).Once()
	mp.EXPECT().Upsert(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{Status: commonSuccessStatus, UpsertCnt: int64(0), IDs: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{}}}}}, nil).Once()
	mp.EXPECT().Upsert(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{Status: commonSuccessStatus, UpsertCnt: int64(0), IDs: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{}}}}}, nil).Once()
	mp.EXPECT().Delete(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{Status: commonSuccessStatus}, nil).Once()
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, true, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Once()
	mp.EXPECT().Upsert(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{Status: commonSuccessStatus, UpsertCnt: int64(0), IDs: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{}}}}}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)
	queryTestCases := []requestBodyTestCase{}
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        QueryAction,
		requestBody: []byte(`{"collectionName": "book", "filter": "book_id in [2, 4, 6, 8]", "outputFields": ["book_id",  "word_count", "book_intro"], "offset": 1}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        GetAction,
		requestBody: []byte(`{"collectionName": "book", "outputFields": ["book_id",  "word_count", "book_intro"]}`),
		errMsg:      "missing required parameters, error: Key: 'CollectionIDReq.ID' Error:Field validation for 'ID' failed on the 'required' tag",
		errCode:     1802, // ErrMissingRequiredParameters
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        QueryAction,
		requestBody: []byte(`{"collectionName": "book", "filter": "book_id in [2, 4, 6, 8]"}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        QueryAction,
		requestBody: []byte(`{"collectionName": "book", "filter": "", "outputFields": ["count(*)"], "limit": 10}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        QueryAction,
		requestBody: []byte(`{"collectionName": "book", "filter": "", "outputFields":  ["book_id",  "word_count", "book_intro"], "limit": 10, "consistencyLevel": "AAA"}`),
		errMsg:      "consistencyLevel can only be [Strong, Session, Bounded, Eventually, Customized], default: Bounded",
		errCode:     1100, // ErrParameterInvalid
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        GetAction,
		requestBody: []byte(`{"collectionName": "book", "id": [2, 4, 6, 8], "outputFields": ["book_id",  "word_count", "book_intro"], "consistencyLevel": "AAA"}`),
		errMsg:      "consistencyLevel can only be [Strong, Session, Bounded, Eventually, Customized], default: Bounded",
		errCode:     1100, // ErrParameterInvalid
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        InsertAction,
		requestBody: []byte(`{"collectionName": "book", "data": [{"book_id": 0, "word_count": 0, "book_intro": [0.11825, 0.6]}]}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        InsertAction,
		requestBody: []byte(`{"collectionName": "book", "data": [{"book_id": 0, "word_count": 0, "book_intro": [0.11825, 0.6]}]}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        UpsertAction,
		requestBody: []byte(`{"collectionName": "book", "data": [{"book_id": 0, "word_count": 0, "book_intro": [0.11825, 0.6]}]}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        UpsertAction,
		requestBody: []byte(`{"collectionName": "book", "data": [{"book_id": 0, "word_count": 0, "book_intro": [0.11825, 0.6]}]}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        DeleteAction,
		requestBody: []byte(`{"collectionName": "book", "filter": "book_id in [0]"}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        DeleteAction,
		requestBody: []byte(`{"collectionName": "book", "id" : [0]}`),
		errMsg:      "missing required parameters, error: Key: 'CollectionFilterReq.Filter' Error:Field validation for 'Filter' failed on the 'required' tag",
		errCode:     1802, // ErrMissingRequiredParameters
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        GetAction,
		requestBody: []byte(`{"collectionName": "book", "id": [2, 4, 6, 8, 0], "outputFields": ["book_id",  "word_count", "book_intro"]}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        GetAction,
		requestBody: []byte(`{"collectionName": "book", "id": [2, 4, 6, 8, "0"], "outputFields": ["book_id",  "word_count", "book_intro"]}`),
		errMsg:      "",
		errCode:     65535,
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        InsertAction,
		requestBody: []byte(`{"collectionName": "book", "data": [{"book_id": 0, "word_count": 0, "book_intro": [0.11825, 0.6]}]}`),
		errMsg:      "",
		errCode:     65535,
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        UpsertAction,
		requestBody: []byte(`{"collectionName": "book", "data": [{"book_id": 0, "word_count": 0, "book_intro": [0.11825, 0.6]}]}`),
		errMsg:      "",
		errCode:     65535,
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        DeleteAction,
		requestBody: []byte(`{"collectionName": "book", "filter": "book_id in [0]"}`),
		errMsg:      "",
		errCode:     65535,
	})
	// upsert when autoid==true
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        UpsertAction,
		requestBody: []byte(`{"collectionName": "book", "data": [{"book_id": 0, "word_count": 0, "book_intro": [0.11825, 0.6]}]}`),
	})

	validateTestCases(t, testEngine, queryTestCases, false)
}

func TestQueryOrderByFields(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Times(2)
	orderByValues := []string{}
	mp.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		for _, pair := range req.GetQueryParams() {
			if pair.GetKey() == proxy.OrderByFieldsKey {
				orderByValues = append(orderByValues, pair.GetValue())
			}
		}
		return &milvuspb.QueryResults{Status: commonSuccessStatus, OutputFields: []string{}, FieldsData: []*schemapb.FieldData{}}, nil
	}).Times(2)
	testEngine := initHTTPServerV2(mp, false)
	validateTestCases(t, testEngine, []requestBodyTestCase{
		{
			path:        QueryAction,
			requestBody: []byte(`{"collectionName": "book", "filter": "book_id > 0", "limit": 10, "orderByFields": ["word_count:desc", "book_id:asc"]}`),
		},
		{
			// no orderByFields -> no order_by_fields query param forwarded
			path:        QueryAction,
			requestBody: []byte(`{"collectionName": "book", "filter": "book_id > 0", "limit": 10}`),
		},
	}, false)
	assert.Equal(t, []string{"word_count:desc,book_id:asc"}, orderByValues)
}

func TestRESTV2QueryDefaultLimit(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	queryDefaultLimit := &params.HTTPCfg.QueryDefaultLimit
	quotaEnabled := &params.QuotaConfig.QuotaAndLimitsEnabled
	originalLimit, originalQuota := queryDefaultLimit.GetValue(), quotaEnabled.GetValue()
	t.Cleanup(func() {
		assert.NoError(t, params.Save(queryDefaultLimit.Key, originalLimit))
		assert.NoError(t, params.Save(quotaEnabled.Key, originalQuota))
	})
	require.NoError(t, params.Reset(queryDefaultLimit.Key))
	require.Equal(t, int32(-1), queryDefaultLimit.GetAsInt32())
	require.NoError(t, params.Save(quotaEnabled.Key, "false"))

	const omitted = `{"collectionName":"book","filter":"book_id > 0"}`
	const explicit = `{"collectionName":"book","filter":"book_id > 0","limit":10}`
	const grouped = `{"collectionName":"book","groupByFields":["word_count"],"orderByFields":["count(*):desc"],"offset":1`
	for _, tc := range []struct {
		name         string
		defaultLimit string
		body         string
		wantLimits   []string
	}{
		{name: "omitted by default", body: omitted},
		{name: "omitted with default 100", defaultLimit: "100", body: omitted, wantLimits: []string{"100"}},
		{name: "omitted with default 200", defaultLimit: "200", body: omitted, wantLimits: []string{"200"}},
		{name: "out-of-range default", defaultLimit: "4294967396", body: omitted},
		{name: "explicit by default", body: explicit, wantLimits: []string{"10"}},
		{name: "explicit with default 100", defaultLimit: "100", body: explicit, wantLimits: []string{"10"}},
		{name: "zero with default 100", defaultLimit: "100", body: `{"collectionName":"book","filter":"book_id > 0","limit":0}`},
		{name: "count with default 100", defaultLimit: "100", body: `{"collectionName":"book","outputFields":["count(*)"]}`},
		{name: "plain null", defaultLimit: "100", body: `{"collectionName":"book","limit":null}`, wantLimits: []string{"100"}},
		{name: "group key zero", defaultLimit: "100", body: `{"collectionName":"book","groupByFields":["word_count"],"orderByFields":["word_count"],"limit":0}`},
		{name: "grouped omitted", body: grouped + `}`},
		{name: "grouped omitted with default", defaultLimit: "100", body: grouped + `}`, wantLimits: []string{"100"}},
		{name: "grouped null with default", defaultLimit: "100", body: grouped + `,"limit":null}`, wantLimits: []string{"100"}},
		{name: "grouped positive", defaultLimit: "100", body: grouped + `,"limit":2}`, wantLimits: []string{"2"}},
		{name: "grouped zero", body: grouped + `,"limit":0}`, wantLimits: []string{"0"}},
		{name: "grouped zero with default", defaultLimit: "100", body: grouped + `,"limit":0}`, wantLimits: []string{"0"}},
		{name: "grouped negative with default", defaultLimit: "100", body: grouped + `,"limit":-1}`, wantLimits: []string{"-1"}},
		{
			name:         "percentile order forwards zero for validation",
			defaultLimit: "100",
			body:         `{"collectionName":"book","groupByFields":["book_id"],"orderByFields":["percentile_cont(word_count, 0.95):desc"],"limit":0}`,
			wantLimits:   []string{"0"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.defaultLimit != "" {
				require.NoError(t, params.Save(queryDefaultLimit.Key, tc.defaultLimit))
				t.Cleanup(func() { assert.NoError(t, params.Reset(queryDefaultLimit.Key)) })
			}
			mp := mocks.NewMockProxy(t)
			mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
				CollectionName: DefaultCollectionName,
				Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
				Status:         &StatusSuccess,
			}, nil).Once()
			var limits []string
			mp.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, req *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
				for _, param := range req.GetQueryParams() {
					if param.GetKey() == proxy.LimitKey {
						limits = append(limits, param.GetValue())
					}
				}
				return &milvuspb.QueryResults{Status: commonSuccessStatus}, nil
			}).Once()
			validateTestCases(t, initHTTPServerV2(mp, false), []requestBodyTestCase{{
				path:        QueryAction,
				requestBody: []byte(tc.body),
			}}, false)
			assert.Equal(t, tc.wantLimits, limits)
		})
	}
}

func TestRESTV2SearchDefaultLimit(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	searchDefaultLimit := &params.HTTPCfg.SearchDefaultLimit
	quotaEnabled := &params.QuotaConfig.QuotaAndLimitsEnabled
	originalLimit, originalQuota := searchDefaultLimit.GetValue(), quotaEnabled.GetValue()
	t.Cleanup(func() {
		assert.NoError(t, params.Save(searchDefaultLimit.Key, originalLimit))
		assert.NoError(t, params.Save(quotaEnabled.Key, originalQuota))
	})
	require.NoError(t, params.Reset(searchDefaultLimit.Key))
	require.Equal(t, -1, searchDefaultLimit.GetAsInt())
	require.NoError(t, params.Save(quotaEnabled.Key, "false"))

	checkLimit := func(t *testing.T, pairs []*commonpb.KeyValuePair, key, want string) {
		t.Helper()
		var values []string
		for _, pair := range pairs {
			if pair.GetKey() == key {
				values = append(values, pair.GetValue())
			}
		}
		if want == "" {
			assert.Empty(t, values, key)
			return
		}
		assert.Equal(t, []string{want}, values, key)
	}
	for _, tc := range []struct {
		name         string
		defaultLimit string
		limit        any
		subLimit     any
		flatTopK     int
		wantSearch   string
		wantRank     string
		wantSub      string
	}{
		{name: "omitted"},
		{name: "omitted with default 100", defaultLimit: "100", wantSearch: "100", wantRank: "100"},
		{name: "explicit with default 100", defaultLimit: "100", limit: 10, subLimit: 20, wantSearch: "10", wantRank: "10", wantSub: "20"},
		{name: "explicit zero", defaultLimit: "100", limit: 0, subLimit: 0, wantSearch: "0", wantRank: "0", wantSub: "0"},
		{name: "explicit negative", defaultLimit: "100", limit: -1, subLimit: -1, wantSearch: "-1", wantRank: "-1", wantSub: "-1"},
		{name: "flat topk with default 100", defaultLimit: "100", flatTopK: 7, wantSearch: "7", wantRank: "100", wantSub: "7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.defaultLimit != "" {
				require.NoError(t, params.Save(searchDefaultLimit.Key, tc.defaultLimit))
				t.Cleanup(func() { assert.NoError(t, params.Reset(searchDefaultLimit.Key)) })
			}
			for _, action := range []string{SearchAction, HybridSearchAction, AdvancedSearchAction} {
				t.Run(action, func(t *testing.T) {
					mp := mocks.NewMockProxy(t)
					mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
						Status: commonSuccessStatus,
						Schema: generateCollectionSchema(schemapb.DataType_Int64, false, true),
					}, nil).Once()
					body := gin.H{"collectionName": "book"}
					if tc.limit != nil {
						body["limit"] = tc.limit
					}
					vectors := [][]float32{{0.1, 0.2}}
					result := &milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{}}
					var search *milvuspb.SearchRequest
					var hybrid *milvuspb.HybridSearchRequest
					if action == SearchAction {
						body["data"] = vectors
						body["annsField"] = FieldBookIntro
						if tc.flatTopK != 0 {
							body["searchParams"] = gin.H{"topk": tc.flatTopK}
						}
						mp.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
							search = req
							return result, nil
						}).Once()
					} else {
						subSearch := gin.H{"data": vectors, "annsField": FieldBookIntro}
						if tc.subLimit != nil {
							subSearch["limit"] = tc.subLimit
						}
						if tc.flatTopK != 0 {
							subSearch["params"] = gin.H{"topk": tc.flatTopK}
						}
						body["search"] = []gin.H{subSearch}
						body["rerank"] = gin.H{"strategy": "rrf", "params": gin.H{"k": 60}}
						mp.EXPECT().HybridSearch(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, req *milvuspb.HybridSearchRequest) (*milvuspb.SearchResults, error) {
							hybrid = req
							return result, nil
						}).Once()
					}
					payload, err := json.Marshal(body)
					require.NoError(t, err)
					validateTestCases(t, initHTTPServerV2(mp, false), []requestBodyTestCase{{
						path:        action,
						requestBody: payload,
					}}, false)
					if action == SearchAction {
						require.NotNil(t, search)
						checkLimit(t, search.GetSearchParams(), common.TopKKey, tc.wantSearch)
						return
					}
					require.NotNil(t, hybrid)
					checkLimit(t, hybrid.GetRankParams(), proxy.LimitKey, tc.wantRank)
					require.Len(t, hybrid.GetRequests(), 1)
					checkLimit(t, hybrid.GetRequests()[0].GetSearchParams(), common.TopKKey, tc.wantSub)
				})
			}
		})
	}
}

func TestRESTV2GroupedAggregateOrderProjection(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	quota := &params.QuotaConfig.QuotaAndLimitsEnabled
	old := quota.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(quota.Key, old)) })
	require.NoError(t, params.Save(quota.Key, "false"))

	const grouped = `"groupByFields":["word_count"],"orderByFields":["word_count:asc","COUNT(*):desc"]`
	for _, tc := range []struct {
		name string
		args string
		want []string
	}{
		{"omitted", grouped, nil},
		{"omitted with percentile order", `"groupByFields":["book_id"],"orderByFields":["approx_percentile(word_count, 0.95, 512):desc","book_id"]`, nil},
		{"grouped null", grouped + `,"outputFields":null`, nil},
		{"empty", grouped + `,"outputFields":[]`, []string{}},
		{"explicit wildcard", grouped + `,"outputFields":["*"]`, []string{"*"}},
		{"uppercase wildcard", grouped + `,"OutputFields":["*"]`, []string{"*"}},
		{"explicit output", grouped + `,"outputFields":["count(*)"]`, []string{"count(*)"}},
		{"group key order", `"groupByFields":["word_count"],"orderByFields":["word_count:asc"]`, []string{"*"}},
		{"plain omitted", `"orderByFields":["word_count:asc"]`, []string{"*"}},
		{"plain empty", `"outputFields":[]`, []string{}},
		{"plain null", `"outputFields":null`, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mocks.NewMockProxy(t)
			mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
				CollectionName: DefaultCollectionName,
				Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
				Status:         &StatusSuccess,
			}, nil).Once()
			var output []string
			mp.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, req *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
				output = req.GetOutputFields()
				return &milvuspb.QueryResults{Status: commonSuccessStatus}, nil
			}).Once()
			validateTestCases(t, initHTTPServerV2(mp, false), []requestBodyTestCase{{
				path:        QueryAction,
				requestBody: []byte(`{"collectionName":"book","limit":1,` + tc.args + `}`),
			}}, false)
			require.Equal(t, tc.want, output)
		})
	}
}

func TestQueryGroupByFields(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Times(6)

	queryParams := make([]map[string]string, 0, 6)
	mp.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		params := make(map[string]string, len(req.GetQueryParams()))
		for _, pair := range req.GetQueryParams() {
			params[pair.GetKey()] = pair.GetValue()
		}
		queryParams = append(queryParams, params)
		return &milvuspb.QueryResults{Status: commonSuccessStatus, OutputFields: []string{}, FieldsData: []*schemapb.FieldData{}}, nil
	}).Times(6)

	testEngine := initHTTPServerV2(mp, false)
	validateTestCases(t, testEngine, []requestBodyTestCase{
		{
			path:        QueryAction,
			requestBody: []byte(`{"collectionName": "book", "filter": "book_id > 0", "outputFields": ["count(*)"], "groupByFields": ["word_count", "book_id"]}`),
		},
		{
			path:        QueryAction,
			requestBody: []byte(`{"collectionName": "book", "filter": "book_id > 0", "outputFields": ["count(*)"], "groupByFields": ["word_count"], "limit": 10, "offset": 2}`),
		},
		{
			// Preserve the master REST behavior for a global lone count(*).
			path:        QueryAction,
			requestBody: []byte(`{"collectionName": "book", "filter": "book_id > 0", "outputFields": ["count(*)"], "limit": 10}`),
		},
		{
			path:        QueryAction,
			requestBody: []byte(`{"collectionName": "book", "filter": "book_id > 0", "outputFields": ["count(*)", "sum(word_count)"]}`),
		},
		{
			path:        QueryAction,
			requestBody: []byte(`{"collectionName": "book", "filter": "book_id > 0", "outputFields": ["count(*)", "sum(word_count)"], "groupByFields": ["word_count"], "limit": 10}`),
		},
		{
			path:        QueryAction,
			requestBody: []byte(`{"collectionName": "book", "filter": "book_id > 0", "outputFields": ["count(*)"], "groupByFields": ["word_count"], "orderByFields": ["word_count:asc"]}`),
		},
	}, false)

	require.Len(t, queryParams, 6)
	assert.Equal(t, "word_count,book_id", queryParams[0][proxy.GroupByFieldsKey])
	assert.NotContains(t, queryParams[0], proxy.LimitKey)
	assert.Equal(t, "word_count", queryParams[1][proxy.GroupByFieldsKey])
	assert.Equal(t, "10", queryParams[1][proxy.LimitKey])
	assert.Equal(t, "2", queryParams[1][proxy.OffsetKey])
	assert.NotContains(t, queryParams[2], proxy.GroupByFieldsKey)
	assert.NotContains(t, queryParams[2], proxy.LimitKey)
	assert.NotContains(t, queryParams[3], proxy.GroupByFieldsKey)
	assert.NotContains(t, queryParams[3], proxy.LimitKey)
	assert.Equal(t, "word_count", queryParams[4][proxy.GroupByFieldsKey])
	assert.Equal(t, "10", queryParams[4][proxy.LimitKey])
	assert.Equal(t, "word_count", queryParams[5][proxy.GroupByFieldsKey])
	assert.Equal(t, "word_count:asc", queryParams[5][proxy.OrderByFieldsKey])
	assert.NotContains(t, queryParams[5], proxy.LimitKey)
}

func TestSearchOrderByFields(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Times(6)

	orderByValues := []string{}
	mp.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		for _, pair := range req.GetSearchParams() {
			if pair.GetKey() == proxy.OrderByFieldsKey {
				orderByValues = append(orderByValues, pair.GetValue())
			}
		}
		return &milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{TopK: int64(0)}}, nil
	}).Times(4)

	testEngine := initHTTPServerV2(mp, false)
	searchAggregation := `"searchAggregation": {"fields": ["word_count"], "size": 1}`
	validateTestCases(t, testEngine, []requestBodyTestCase{
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 4, "orderByFields": ["word_count:desc", "book_id:asc"]}`),
		},
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 4}`),
		},
		{
			// The legacy searchParams passthrough remains unchanged.
			path:        SearchAction,
			requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 4, "searchParams": {"order_by_fields": "book_id:asc"}}`),
		},
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 4, "orderByFields": ["word_count:desc"], "searchParams": {"order_by_fields": "book_id:asc"}}`),
			errCode:     1100,
			errMsg:      "ambiguous order by: use either orderByFields or searchParams.order_by_fields, not both",
		},
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 4, "orderByFields": ["word_count:desc"], ` + searchAggregation + `}`),
			errCode:     1100,
			errMsg:      "orderByFields and searchAggregation cannot be used simultaneously",
		},
		{
			// This legacy combination was accepted by master, so it must stay accepted.
			path:        SearchAction,
			requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 4, "searchParams": {"order_by_fields": "book_id:asc"}, ` + searchAggregation + `}`),
		},
	}, false)
	assert.Equal(t, []string{"word_count:desc,book_id:asc", "book_id:asc", "book_id:asc"}, orderByValues)
}

func TestIndexHintsRESTv2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Maybe()

	var capturedQuery map[string]string
	mp.EXPECT().Query(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		capturedQuery = make(map[string]string)
		for _, pair := range req.GetQueryParams() {
			capturedQuery[pair.GetKey()] = pair.GetValue()
		}
		return &milvuspb.QueryResults{Status: commonSuccessStatus, OutputFields: []string{}, FieldsData: []*schemapb.FieldData{}}, nil
	}).Once()

	var capturedSearch map[string]string
	mp.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		capturedSearch = make(map[string]string)
		for _, pair := range req.GetSearchParams() {
			capturedSearch[pair.GetKey()] = pair.GetValue()
		}
		return &milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{TopK: int64(0)}}, nil
	}).Times(2)

	var capturedOuter, capturedSub map[string]string
	mp.EXPECT().HybridSearch(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.HybridSearchRequest) (*milvuspb.SearchResults, error) {
		capturedOuter = make(map[string]string)
		for _, pair := range req.GetRankParams() {
			capturedOuter[pair.GetKey()] = pair.GetValue()
		}
		capturedSub = make(map[string]string)
		for _, pair := range req.GetRequests()[0].GetSearchParams() {
			capturedSub[pair.GetKey()] = pair.GetValue()
		}
		return &milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{TopK: int64(0)}}, nil
	}).Once()

	testEngine := initHTTPServerV2(mp, false)
	validateTestCases(t, testEngine, []requestBodyTestCase{
		{
			path:        QueryAction,
			requestBody: []byte(`{"collectionName": "book", "filter": "book_id > 0", "limit": 10, "indexHints": ["idx_a", "idx_b"], "indexHintStrict": true}`),
		},
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 4, "indexHints": ["idx_s"], "indexHintStrict": false}`),
		},
		{
			path:        HybridSearchAction,
			requestBody: []byte(`{"collectionName": "book", "search": [{"data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 4, "indexHints": ["idx_sub"]}], "rerank": {"strategy": "rrf", "params": {"k": 10}}, "limit": 4, "indexHints": ["idx_outer"], "indexHintStrict": true}`),
		},
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 4, "searchParams": {"index_hints": ["idx_dup"]}}`),
			errCode:     1100,
			errMsg:      "searchParams cannot contain",
		},
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 4, "searchParams": {"params": {"index_hint_strict": true}}}`),
			errCode:     1100,
			errMsg:      "searchParams cannot contain",
		},
		{
			path:        HybridSearchAction,
			requestBody: []byte(`{"collectionName": "book", "search": [{"data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 4, "params": {"index_hints": ["idx_sub"]}}], "rerank": {"strategy": "rrf", "params": {"k": 10}}, "limit": 4}`),
			errCode:     1100,
			errMsg:      "search.params cannot contain",
		},
		{
			path:        HybridSearchAction,
			requestBody: []byte(`{"collectionName": "book", "search": [{"data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 4}], "rerank": {"strategy": "rrf", "params": {"k": 10, "index_hints": ["idx_sneaky"]}}, "limit": 4}`),
			errCode:     1100,
			errMsg:      "rerank.params cannot contain",
		},
		{
			path:        QueryAction,
			requestBody: []byte(`{"collectionName": "book", "filter": "book_id > 0", "limit": 10, "indexHints": [null]}`),
			errCode:     1100,
			errMsg:      "indexHints elements must be strings",
		},
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 4, "indexHints": [123]}`),
			errCode:     1100,
			errMsg:      "indexHints elements must be strings",
		},
		{
			path:        QueryAction,
			requestBody: []byte(`{"collectionName": "book", "filter": "book_id > 0", "limit": 10, "indexHints": {"book_id": "idx_a"}}`),
			errCode:     1801,
			errMsg:      "cannot unmarshal",
		},
		{
			path:        QueryAction,
			requestBody: []byte(`{"collectionName": "book", "filter": "book_id > 0", "limit": 10, "indexHints": "idx_a"}`),
			errCode:     1801,
			errMsg:      "cannot unmarshal",
		},
	}, false)

	assert.Equal(t, `["idx_a","idx_b"]`, capturedQuery[proxy.IndexHintsKey])
	assert.Equal(t, "true", capturedQuery[proxy.IndexHintStrictKey])
	assert.Equal(t, `["idx_s"]`, capturedSearch[proxy.IndexHintsKey])
	assert.Equal(t, "false", capturedSearch[proxy.IndexHintStrictKey])
	assert.Equal(t, `["idx_outer"]`, capturedOuter[proxy.IndexHintsKey])
	assert.Equal(t, "true", capturedOuter[proxy.IndexHintStrictKey])
	assert.Equal(t, `["idx_sub"]`, capturedSub[proxy.IndexHintsKey])

	// Explicit empty indexHints array forwards "[]" so sub-requests can clear outer hints.
	validateTestCases(t, testEngine, []requestBodyTestCase{
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 4, "indexHints": []}`),
		},
	}, false)
	assert.Equal(t, `[]`, capturedSearch[proxy.IndexHintsKey])
}

func TestAllowInt64(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
	mp := mocks.NewMockProxy(t)
	testEngine := initHTTPServerV2(mp, false)
	queryTestCases := []requestBodyTestCase{}
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        InsertAction,
		requestBody: []byte(`{"collectionName": "book", "data": [{"book_id": 0, "word_count": 0, "book_intro": [0.11825, 0.6]}]}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        UpsertAction,
		requestBody: []byte(`{"collectionName": "book", "data": [{"book_id": 0, "word_count": 0, "book_intro": [0.11825, 0.6]}]}`),
	})
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Twice()
	mp.EXPECT().Insert(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{Status: commonSuccessStatus, InsertCnt: int64(0), IDs: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{}}}}}, nil).Once()
	mp.EXPECT().Upsert(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{Status: commonSuccessStatus, UpsertCnt: int64(0), IDs: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{}}}}}, nil).Once()

	validateTestCases(t, testEngine, queryTestCases, true)
}

func TestNarrowIntegerOverflowV2(t *testing.T) {
	paramtable.Init()
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateNarrowIntegerCollectionSchema(schemapb.DataType_Int8),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Twice()
	testEngine := initHTTPServerV2(mp, false)
	body := []byte(`{"collectionName":"book","data":[{"book_id":1,"book_intro":[0.1,0.2],"word_count":2,"narrow_int":128}]}`)

	for _, action := range []string{InsertAction, UpsertAction} {
		t.Run(action, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, action), bytes.NewReader(body))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)

			assert.Equal(t, http.StatusOK, w.Code)
			returnBody := &ReturnErrMsg{}
			assert.NoError(t, json.Unmarshal(w.Body.Bytes(), returnBody))
			assert.Equal(t, merr.Code(merr.ErrInvalidInsertData), returnBody.Code)
			assert.Contains(t, returnBody.Message, "actual=128")
			assert.Contains(t, returnBody.Message, "field narrow_int value must be an integer in range [-128, 127]")
		})
	}
}

func TestStructArrayIntegerExponentV2(t *testing.T) {
	paramtable.Init()
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         buildStructArrayTestSchema(),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Twice()
	testEngine := initHTTPServerV2(mp, false)
	body := []byte(`{"collectionName":"book","data":[{"id":1,"vec":[0.1,0.2,0.3,0.4],"my_struct":[{"sub_int":1e-999999,"sub_vec":[1.1,1.2,1.3,1.4]}]}]}`)

	for _, action := range []string{InsertAction, UpsertAction} {
		t.Run(action, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, action), bytes.NewReader(body))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)

			assert.Equal(t, http.StatusOK, w.Code)
			returnBody := &ReturnErrMsg{}
			assert.NoError(t, json.Unmarshal(w.Body.Bytes(), returnBody))
			assert.Equal(t, merr.Code(merr.ErrInvalidInsertData), returnBody.Code)
			assert.Contains(t, returnBody.Message, "sub-field sub_int")
			assert.Contains(t, returnBody.Message, "value=1e-999999")
		})
	}
}

func TestStructArrayExactInt64V2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
	schema := buildStructArrayTestSchema()
	schema.GetStructArrayFields()[0].GetFields()[0].ElementType = schemapb.DataType_Int64
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         schema,
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Once()
	mp.EXPECT().Insert(mock.Anything, mock.MatchedBy(func(req *milvuspb.InsertRequest) bool {
		return hasStructArrayInt64Value(req.GetFieldsData(), "my_struct", "sub_int", 9007199254740993)
	})).Return(&milvuspb.MutationResult{
		Status:    &StatusSuccess,
		InsertCnt: 1,
		IDs: &schemapb.IDs{IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{Data: []int64{1}},
		}},
	}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)
	body := []byte(`{"collectionName":"book","data":[{"id":1,"vec":[0.1,0.2,0.3,0.4],"my_struct":[{"sub_int":9007199254740993.0,"sub_vec":[1.1,1.2,1.3,1.4]}]}]}`)
	req := httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, InsertAction), bytes.NewReader(body))
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	returnBody := &ReturnErrMsg{}
	assert.NoError(t, json.Unmarshal(w.Body.Bytes(), returnBody))
	assert.Equal(t, merr.Code(nil), returnBody.Code)
}

func generateCollectionSchemaWithVectorFields() *schemapb.CollectionSchema {
	collSchema := generateCollectionSchema(schemapb.DataType_Int64, false, true)
	binaryVectorField := generateVectorFieldSchema(schemapb.DataType_BinaryVector)
	binaryVectorField.Name = "binaryVector"
	float16VectorField := generateVectorFieldSchema(schemapb.DataType_Float16Vector)
	float16VectorField.Name = "float16Vector"
	bfloat16VectorField := generateVectorFieldSchema(schemapb.DataType_BFloat16Vector)
	bfloat16VectorField.Name = "bfloat16Vector"
	sparseFloatVectorField := generateVectorFieldSchema(schemapb.DataType_SparseFloatVector)
	sparseFloatVectorField.Name = "sparseFloatVector"
	int8VectorField := generateVectorFieldSchema(schemapb.DataType_Int8Vector)
	int8VectorField.Name = "int8Vector"
	collSchema.Fields = append(collSchema.Fields, binaryVectorField)
	collSchema.Fields = append(collSchema.Fields, float16VectorField)
	collSchema.Fields = append(collSchema.Fields, bfloat16VectorField)
	collSchema.Fields = append(collSchema.Fields, sparseFloatVectorField)
	collSchema.Fields = append(collSchema.Fields, int8VectorField)
	return collSchema
}

func TestFp16Bf16VectorsV2(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
	mp := mocks.NewMockProxy(t)
	collSchema := generateCollectionSchemaWithVectorFields()
	testEngine := initHTTPServerV2(mp, false)
	queryTestCases := []requestBodyTestCase{}
	for _, path := range []string{InsertAction, UpsertAction} {
		queryTestCases = append(queryTestCases,
			requestBodyTestCase{
				path: path,
				requestBody: []byte(
					`{
					"collectionName": "book",
					"data": [
						{
							"book_id": 0,
							"word_count": 0,
							"book_intro": [0.11825, 0.6],
							"binaryVector": "AQ==",
							"float16Vector": [3.0],
							"bfloat16Vector": [4.4, 442],
							"sparseFloatVector": {"1": 0.1, "2": 0.44},
							"int8Vector": [1, 2]
						}
					]
				}`),
				errCode: 1804,
				errMsg:  "fail to deal the insert data, error: []byte size 2 doesn't equal to vector dimension 2 of Float16Vector",
			}, requestBodyTestCase{
				path: path,
				requestBody: []byte(
					`{
					"collectionName": "book",
					"data": [
						{
							"book_id": 0,
							"word_count": 0,
							"book_intro": [0.11825, 0.6],
							"binaryVector": "AQ==",
							"float16Vector": [3, 3.0],
							"bfloat16Vector": [4.4, 442],
							"sparseFloatVector": {"1": 0.1, "2": 0.44},
							"int8Vector": [1, 2]
						}
					]
				}`),
			}, requestBodyTestCase{
				path: path,
				// [3, 3] shouble be converted to [float(3), float(3)]
				requestBody: []byte(
					`{
					"collectionName": "book",
					"data": [
						{
							"book_id": 0,
							"word_count": 0,
							"book_intro": [0.11825, 0.6],
							"binaryVector": "AQ==",
							"float16Vector": [3, 3],
							"bfloat16Vector": [4.4, 442],
							"sparseFloatVector": {"1": 0.1, "2": 0.44},
							"int8Vector": [1, 2]
						}
					]
				}`),
			}, requestBodyTestCase{
				path: path,
				requestBody: []byte(
					`{
					"collectionName": "book",
					"data": [
						{
							"book_id": 0,
							"word_count": 0,
							"book_intro": [0.11825, 0.6],
							"binaryVector": "AQ==",
							"float16Vector": "AQIDBA==",
							"bfloat16Vector": "AQIDBA==",
							"sparseFloatVector": {"1": 0.1, "2": 0.44},
							"int8Vector": [1, 2]
						}
					]
				}`),
			}, requestBodyTestCase{
				path: path,
				requestBody: []byte(
					`{
					"collectionName": "book",
					"data": [
						{
							"book_id": 0,
							"word_count": 0,
							"book_intro": [0.11825, 0.6],
							"binaryVector": "AQ==",
							"float16Vector": [3, 3.0, 3],
							"bfloat16Vector": [4.4, 44],
							"sparseFloatVector": {"1": 0.1, "2": 0.44},
							"int8Vector": [1, 2]
						}
					]
				}`),
				errMsg:  "fail to deal the insert data, error: []byte size 6 doesn't equal to vector dimension 2 of Float16Vector",
				errCode: 1804,
			}, requestBodyTestCase{
				path: path,
				requestBody: []byte(
					`{
					"collectionName": "book",
					"data": [
						{
							"book_id": 0,
							"word_count": 0,
							"book_intro": [0.11825, 0.6],
							"binaryVector": "AQ==",
							"float16Vector": [3, 3.0],
							"bfloat16Vector": [4.4, 442, 44],
							"sparseFloatVector": {"1": 0.1, "2": 0.44},
							"int8Vector": [1, 2]
						}
					]
				}`),
				errMsg:  "fail to deal the insert data, error: []byte size 6 doesn't equal to vector dimension 2 of BFloat16Vector",
				errCode: 1804,
			}, requestBodyTestCase{
				path: path,
				requestBody: []byte(
					`{
					"collectionName": "book",
					"data": [
						{
							"book_id": 0,
							"word_count": 0,
							"book_intro": [0.11825, 0.6],
							"binaryVector": "AQ==",
							"float16Vector": "AQIDBA==",
							"bfloat16Vector": [4.4, 442],
							"sparseFloatVector": {"1": 0.1, "2": 0.44},
							"int8Vector": [1, 2]
						},
						{
							"book_id": 1,
							"word_count": 0,
							"book_intro": [0.11825, 0.6],
							"binaryVector": "AQ==",
							"float16Vector": [3.1, 3.1],
							"bfloat16Vector": "AQIDBA==",
							"sparseFloatVector": {"3": 1.1, "2": 0.44},
							"int8Vector": [1, 2]
						}
					]
				}`),
			})
	}
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         collSchema,
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Times(len(queryTestCases))
	mp.EXPECT().Insert(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{Status: commonSuccessStatus, InsertCnt: int64(0), IDs: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{}}}}}, nil).Times(4)
	mp.EXPECT().Upsert(mock.Anything, mock.Anything).Return(&milvuspb.MutationResult{Status: commonSuccessStatus, InsertCnt: int64(0), IDs: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{}}}}}, nil).Times(4)
	validateTestCases(t, testEngine, queryTestCases, false)
}

func TestSearchV2(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
	outputFields := []string{FieldBookID, FieldWordCount, "author", "date"}
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Times(11)
	mp.EXPECT().Search(mock.Anything, mock.Anything).Return(&milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{
		TopK:         int64(3),
		OutputFields: outputFields,
		FieldsData:   generateFieldData(),
		Ids:          generateIDs(schemapb.DataType_Int64, 3),
		Scores:       DefaultScores,
	}}, nil).Once()
	mp.EXPECT().Search(mock.Anything, mock.Anything).Return(&milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{TopK: int64(0)}}, nil).Times(3)
	mp.EXPECT().Search(mock.Anything, mock.Anything).Return(&milvuspb.SearchResults{Status: &commonpb.Status{
		ErrorCode: 1700, // ErrFieldNotFound
		Reason:    "groupBy field not found in schema: field not found[field=test]",
	}}, nil).Once()
	mp.EXPECT().HybridSearch(mock.Anything, mock.Anything).Return(&milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{
		TopK:         int64(3),
		OutputFields: outputFields,
		FieldsData:   generateFieldData(),
		Ids:          generateIDs(schemapb.DataType_Int64, 3),
		Scores:       DefaultScores,
	}}, nil).Once()
	mp.EXPECT().HybridSearch(mock.Anything, mock.Anything).Return(&milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{TopK: int64(0)}}, nil).Times(5)
	collSchema := generateCollectionSchemaWithVectorFields()
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         collSchema,
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Times(15)
	mp.EXPECT().Search(mock.Anything, mock.Anything).Return(&milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{TopK: int64(0)}}, nil).Times(3)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		Status: &commonpb.Status{
			Code:   1100,
			Reason: "mock",
		},
	}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)
	queryTestCases := []requestBodyTestCase{}
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "filter": "book_id in {list}", "exprParams":{"list": [2, 4, 6, 8]}, "limit": 4, "outputFields": ["word_count"]}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "filter": "book_id in [2, 4, 6, 8]", "limit": 4, "outputFields": ["word_count"],"consistencyLevel": "Strong"}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "filter": "book_id in [2, 4, 6, 8]", "limit": 4, "outputFields": ["word_count"], "params": {"radius":0.9}}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "filter": "book_id in [2, 4, 6, 8]", "limit": 4, "outputFields": ["word_count"], "params": {"radius":0.9, "range_filter": 0.1}, "groupingField": "word_count"}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "filter": "book_id in [2, 4, 6, 8]", "limit": 4, "outputFields": ["word_count"], "params": {"radius":0.9, "range_filter": 0.1}, "groupingField": "test"}`),
		errMsg:      "groupBy field not found in schema: field not found[field=test]",
		errCode:     65535,
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": [["0.1", "0.2"]], "filter": "book_id in [2, 4, 6, 8]", "limit": 4, "outputFields": ["word_count"], "params": {"radius":0.9, "range_filter": 0.1}, "groupingField": "test"}`),
		errMsg:      "can only accept json format request, error: Mismatch type float32 with value",
		errCode:     1801,
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        AdvancedSearchAction,
		requestBody: []byte(`{"collectionName": "hello_milvus", "search": [{"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3}, {"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3}], "rerank": {"strategy": "weighted", "params": {"weights":  [0.9, 0.8]}}}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        AdvancedSearchAction,
		requestBody: []byte(`{"collectionName": "hello_milvus", "search": [{"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3}, {"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3}], "rerank": {"strategy": "weighted", "params": {"weights":  [0.9, 0.8]}}}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        HybridSearchAction,
		requestBody: []byte(`{"collectionName": "hello_milvus", "search": [{"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3}, {"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3}], "rerank": {"strategy": "weighted", "params": {"weights":  [0.9, 0.8]}}}`),
	})
	// annsField
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "word_count", "filter": "book_id in [2, 4, 6, 8]", "limit": 4, "outputFields": ["word_count"], "params": {"radius":0.9, "range_filter": 0.1}, "groupingField": "test"}`),
		errMsg:      "cannot find a vector field",
		errCode:     1801,
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        AdvancedSearchAction,
		requestBody: []byte(`{"collectionName": "hello_milvus", "search": [{"data": [[0.1, 0.2]], "annsField": "float_vector1", "metricType": "L2", "limit": 3}, {"data": [[0.1, 0.2]], "annsField": "float_vector2", "metricType": "L2", "limit": 3}], "rerank": {"strategy": "rrf", "params": {"k":  1}}}`),
		errMsg:      "cannot find a vector field",
		errCode:     1801,
	})
	// multiple annsFields
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "filter": "book_id in [2, 4, 6, 8]", "limit": 4, "outputFields": ["word_count"]}`),
		errMsg:      "can only accept json format request, error: search without annsField, but already found multiple vector fields: [book_intro, binaryVector,,,]",
		errCode:     1801,
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "book_intro", "filter": "book_id in [2, 4, 6, 8]", "limit": 4, "outputFields": ["word_count"]}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "binaryVector", "filter": "book_id in [2, 4, 6, 8]", "limit": 4, "outputFields": ["word_count"]}`),
		// Do not pin the reported Go type here. sonic selects its decoder by
		// architecture (internal/decoder/api: jitdec on amd64, optdec on arm64) and
		// the two disagree on which type they blame for a []byte mismatch — jitdec
		// says "uint8", optdec says "[]uint8". Asserting either one turns this case
		// red on the other architecture.
		errMsg:  "can only accept json format request, error: Mismatch type",
		errCode: 1801,
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": ["AQ=="], "annsField": "binaryVector", "filter": "book_id in [2, 4, 6, 8]", "limit": 4, "outputFields": ["word_count"]}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path: AdvancedSearchAction,
		requestBody: []byte(`{"collectionName": "hello_milvus", "search": [` +
			`{"data": [[0.1, 0.2]], "annsField": "book_intro", "filter": "book_id in {list}", "exprParams":{"list": [2, 4, 6, 8]},"metricType": "L2", "limit": 3},` +
			`{"data": ["AQ=="], "annsField": "binaryVector", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQIDBA=="], "annsField": "float16Vector", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQIDBA=="], "annsField": "bfloat16Vector", "metricType": "L2", "limit": 3}` +
			`], "rerank": {"strategy": "weighted", "params": {"weights":  [0.9, 0.8]}}}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path: AdvancedSearchAction,
		requestBody: []byte(`{"collectionName": "hello_milvus", "search": [` +
			`{"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQ=="], "annsField": "binaryVector", "metricType": "L2", "limit": 3},` +
			`{"data": [[0.1, 0.23]], "annsField": "float16Vector", "metricType": "L2", "limit": 3},` +
			`{"data": [[0.1, 0.43]], "annsField": "bfloat16Vector", "metricType": "L2", "limit": 3}` +
			`], "rerank": {"strategy": "weighted", "params": {"weights":  [0.9, 0.8]}}}`),
	})

	// -2, -1, 1, 3 should be float32
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path: AdvancedSearchAction,
		requestBody: []byte(`{"collectionName": "hello_milvus", "search": [` +
			`{"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQ=="], "annsField": "binaryVector", "metricType": "L2", "limit": 3},` +
			`{"data": [[-2, -1]], "annsField": "float16Vector", "metricType": "L2", "limit": 3},` +
			`{"data": [[1, 3]], "annsField": "bfloat16Vector", "metricType": "L2", "limit": 3}` +
			`], "rerank": {"strategy": "weighted", "params": {"weights":  [0.9, 0.8]}}}`),
	})
	// invalid fp32 vectors for fp16/bf16
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path: AdvancedSearchAction,
		requestBody: []byte(`{"collectionName": "hello_milvus", "search": [` +
			`{"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQ=="], "annsField": "binaryVector", "metricType": "L2", "limit": 3},` +
			`{"data": [[0.23]], "annsField": "float16Vector", "metricType": "L2", "limit": 3},` +
			`{"data": [[0.1, 0.43]], "annsField": "bfloat16Vector", "metricType": "L2", "limit": 3}` +
			`], "rerank": {"strategy": "weighted", "params": {"weights":  [0.9, 0.8]}}}`),
		errCode: 1801,
		errMsg:  "can only accept json format request, error: dimension: 2, but length of []float: 1: invalid parameter[expected=Float16Vector][actual=[[0.23]]]",
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path: AdvancedSearchAction,
		requestBody: []byte(`{"collectionName": "hello_milvus", "search": [` +
			`{"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQ=="], "annsField": "binaryVector", "metricType": "L2", "limit": 3},` +
			`{"data": [[0.23, 4.4]], "annsField": "float16Vector", "metricType": "L2", "limit": 3},` +
			`{"data": [[0.1]], "annsField": "bfloat16Vector", "metricType": "L2", "limit": 3}` +
			`], "rerank": {"strategy": "weighted", "params": {"weights":  [0.9, 0.8]}}}`),
		errCode: 1801,
		errMsg:  "can only accept json format request, error: dimension: 2, but length of []float: 1: invalid parameter[expected=BFloat16Vector][actual=[[0.1]]]",
	})

	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path: AdvancedSearchAction,
		requestBody: []byte(`{"collectionName": "hello_milvus", "search": [` +
			`{"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQ=="], "annsField": "binaryVector", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQIDBA=="], "annsField": "float16Vector", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQIDBA=="], "annsField": "bfloat16Vector", "metricType": "L2", "limit": 3}` +
			`], "consistencyLevel":"unknown","rerank": {"strategy": "weighted", "params": {"weights":  [0.9, 0.8]}}}`),
		errMsg:  "consistencyLevel can only be [Strong, Session, Bounded, Eventually, Customized], default: Bounded, err:parameter:'unknown' is incorrect, please check it: invalid parameter",
		errCode: 1100, // ErrParameterInvalid
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path: AdvancedSearchAction,
		requestBody: []byte(`{"collectionName": "hello_milvus", "search": [` +
			`{"data": [[0.1, 0.2, 0.3]], "annsField": "book_intro", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQ=="], "annsField": "binaryVector", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQIDBA=="], "annsField": "float16Vector", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQIDBA=="], "annsField": "bfloat16Vector", "metricType": "L2", "limit": 3}` +
			`], "rerank": {"strategy": "weighted", "params": {"weights":  [0.9, 0.8]}}}`),
		errMsg:  "can only accept json format request, error: dimension: 2, but length of []float: 3: invalid parameter[expected=FloatVector][actual=[[0.1, 0.2, 0.3]]]",
		errCode: 1801,
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path: AdvancedSearchAction,
		requestBody: []byte(`{"collectionName": "hello_milvus", "search": [` +
			`{"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQID"], "annsField": "binaryVector", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQIDBA=="], "annsField": "float16Vector", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQIDBA=="], "annsField": "bfloat16Vector", "metricType": "L2", "limit": 3}` +
			`], "rerank": {"strategy": "weighted", "params": {"weights":  [0.9, 0.8]}}}`),
		errMsg:  "can only accept json format request, error: dimension: 8, bytesLen: 1, but length of []byte: 3: invalid parameter[expected=BinaryVector][actual=\x01\x02\x03]",
		errCode: 1801,
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path: AdvancedSearchAction,
		requestBody: []byte(`{"collectionName": "hello_milvus", "search": [` +
			`{"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQ=="], "annsField": "binaryVector", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQID"], "annsField": "float16Vector", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQIDBA=="], "annsField": "bfloat16Vector", "metricType": "L2", "limit": 3}` +
			`], "rerank": {"strategy": "weighted", "params": {"weights":  [0.9, 0.8]}}}`),
		errMsg:  "can only accept json format request, error: dimension: 2, bytesLen: 4, but length of []byte: 3: invalid parameter[expected=Float16Vector][actual=\x01\x02\x03]",
		errCode: 1801,
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path: AdvancedSearchAction,
		requestBody: []byte(`{"collectionName": "hello_milvus", "search": [` +
			`{"data": [[0.1, 0.2]], "annsField": "book_intro", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQ=="], "annsField": "binaryVector", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQIDBA=="], "annsField": "float16Vector", "metricType": "L2", "limit": 3},` +
			`{"data": ["AQID"], "annsField": "bfloat16Vector", "metricType": "L2", "limit": 3}` +
			`], "rerank": {"strategy": "weighted", "params": {"weights":  [0.9, 0.8]}}}`),
		errMsg:  "can only accept json format request, error: dimension: 2, bytesLen: 4, but length of []byte: 3: invalid parameter[expected=BFloat16Vector][actual=\x01\x02\x03]",
		errCode: 1801,
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": [{"1": 0.1}], "annsField": "sparseFloatVector", "filter": "book_id in [2, 4, 6, 8]", "limit": 4, "outputFields": ["word_count"]}`),
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "filter": "book_id in [2, 4, 6, 8]", "limit": 4, "outputFields": ["word_count"], "searchParams": {"params":"a"}}`),
		errMsg:      "searchParams.params must be a dict: invalid parameter",
		errCode:     1100, // ErrParameterInvalid
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.2]], "filter": "book_id in [2, 4, 6, 8]", "limit": 4, "outputFields": ["word_count"],"consistencyLevel": "unknown"}`),
		errMsg:      "consistencyLevel can only be [Strong, Session, Bounded, Eventually, Customized], default: Bounded, err:parameter:'unknown' is incorrect, please check it: invalid parameter",
		errCode:     1100, // ErrParameterInvalid
	})
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "data": ["AQ=="], "annsField": "binaryVector", "filter": "book_id in [2, 4, 6, 8]", "limit": 4, "outputFields": ["word_count"]}`),
		errMsg:      "mock",
		errCode:     1100, // ErrParameterInvalid
	})
	validateTestCases(t, testEngine, queryTestCases, false)
}

func TestGetQuotaMetrics(t *testing.T) {
	paramtable.Init()

	mp := mocks.NewMockProxy(t)
	mp.EXPECT().GetQuotaMetrics(mock.Anything, mock.Anything).Return(&internalpb.GetQuotaMetricsResponse{
		Status:      &StatusSuccess,
		MetricsInfo: `{"proxy1": "1000", "proxy2": "2000"}`,
	}, nil)
	testEngine := initHTTPServerV2(mp, false)
	testcase := requestBodyTestCase{
		path:        DescribeAction,
		requestBody: []byte(`{}`),
	}

	bodyReader := bytes.NewReader(testcase.requestBody)
	req := httptest.NewRequest(http.MethodPost, versionalV2(QuotaCenterCategory, testcase.path), bodyReader)
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code, "case %d: ", string(testcase.requestBody))
	returnBody := &ReturnErrMsg{}
	err := json.Unmarshal(w.Body.Bytes(), returnBody)
	assert.Nil(t, err)
	assert.Equal(t, testcase.errCode, returnBody.Code, "case: %d, request body: %s ", string(testcase.requestBody))
	if testcase.errCode != 0 {
		assert.Contains(t, returnBody.Message, testcase.errMsg, "case: %d, request body: %s", string(testcase.requestBody))
	}
	fmt.Println(w.Body.String())
}

func TestSearchAggregationV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
	paramtable.Get().Save(proxy.Params.QueryNodeCfg.StorageUsageTrackingEnabled.Key, "true")
	defer paramtable.Get().Reset(proxy.Params.QueryNodeCfg.StorageUsageTrackingEnabled.Key)

	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Once()
	mp.EXPECT().Search(mock.Anything, mock.MatchedBy(func(req *milvuspb.SearchRequest) bool {
		agg := req.GetSearchAggregation()
		return agg != nil &&
			len(agg.GetFields()) == 1 &&
			agg.GetFields()[0] == "brand" &&
			agg.GetSize() == 2 &&
			agg.GetSearchSize() == 4 &&
			agg.GetMetrics()["avg_price"].GetOp() == "avg" &&
			agg.GetMetrics()["avg_price"].GetFieldName() == "price" &&
			agg.GetOrder()[0].GetKey() == "avg_price" &&
			agg.GetOrder()[0].GetDirection() == "desc" &&
			agg.GetTopHits().GetSize() == 1 &&
			agg.GetTopHits().GetSort()[0].GetFieldName() == "_score" &&
			agg.GetTopHits().GetSort()[0].GetDirection() == "asc" &&
			agg.GetSubAggregation().GetFields()[0] == "color" &&
			req.GetIds() == nil
	})).Return(&milvuspb.SearchResults{
		Status: &commonpb.Status{
			ErrorCode: commonpb.ErrorCode_Success,
			Code:      merr.Code(nil),
			ExtraInfo: map[string]string{
				"scanned_remote_bytes": "11",
				"scanned_total_bytes":  "22",
				"cache_hit_ratio":      "0.5",
			},
		},
		Results: &schemapb.SearchResultData{
			TopK:       0,
			NumQueries: 1,
			AggTopks:   []int64{1},
			Recalls:    []float32{0.75},
			AggBuckets: []*schemapb.AggBucket{
				{
					Key:     []*schemapb.BucketKeyEntry{{FieldId: 101, FieldName: "brand", Value: &schemapb.BucketKeyEntry_StringVal{StringVal: "acme"}}},
					Count:   3,
					Metrics: map[string]*schemapb.MetricValue{"avg_price": {Value: &schemapb.MetricValue_DoubleVal{DoubleVal: 12.5}}},
					Hits: []*schemapb.AggHit{
						{
							Pk:    &schemapb.AggHit_IntPk{IntPk: 10},
							Score: 0.9,
							Fields: []*schemapb.AggHitField{
								{FieldId: 201, FieldName: "price", Value: &schemapb.AggHitField_IntVal{IntVal: 99}},
							},
						},
					},
				},
			},
		},
	}, nil).Once()

	testEngine := initHTTPServerV2(mp, false)
	req := httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, SearchAction), bytes.NewReader([]byte(`{
		"collectionName": "book",
		"data": [[0.1, 0.2]],
		"annsField": "book_intro",
		"limit": 10,
		"searchAggregation": {
			"fields": [" brand "],
			"size": 2,
			"searchSize": 4,
			"metrics": {" avg_price ": {"op": " avg ", "fieldName": " price "}},
			"order": [{"key": " avg_price ", "direction": " desc "}],
			"topHits": {"size": 1, "sort": [{"fieldName": " _score ", "direction": " asc "}]},
			"subAggregation": {"fields": ["color"], "size": 1}
		}
	}`)))
	req.Header.Set(HTTPHeaderAllowInt64, "true")
	w := &dqlWriteRecorder{ResponseRecorder: httptest.NewRecorder()}
	testEngine.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, 1, w.writes, "nested aggregation results must retain whole-response rendering")

	resp := map[string]interface{}{}
	err := json.Unmarshal(w.Body.Bytes(), &resp)
	assert.NoError(t, err)
	assert.Equal(t, float64(0), resp[HTTPReturnCode])
	assert.Equal(t, []interface{}{float64(1)}, resp[HTTPReturnAggTopks])
	assert.Equal(t, []interface{}{float64(0.75)}, resp[HTTPReturnRecalls])
	assert.Equal(t, float64(11), resp[HTTPReturnScannedRemoteBytes])
	assert.Equal(t, float64(22), resp[HTTPReturnScannedTotalBytes])
	assert.Equal(t, float64(0.5), resp[HTTPReturnCacheHitRatio])
	data := resp[HTTPReturnData].([]interface{})
	buckets := data[0].(map[string]interface{})["buckets"].([]interface{})
	bucket := buckets[0].(map[string]interface{})
	assert.Equal(t, float64(3), bucket["count"])
	assert.Equal(t, map[string]interface{}{"avg_price": float64(12.5)}, bucket["metrics"])
	hits := bucket["hits"].([]interface{})
	assert.Equal(t, float64(10), hits[0].(map[string]interface{})[FieldBookID])
	assert.Equal(t, float64(99), hits[0].(map[string]interface{})["price"])
}

func TestSearchAggregationV2UnsupportedCombinations(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Times(5)
	testEngine := initHTTPServerV2(mp, false)

	searchAggregation := `"searchAggregation": {"fields": ["brand"], "size": 1}`
	testCases := []requestBodyTestCase{
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName":"book","ids":[1],` + searchAggregation + `}`),
			errCode:     1100,
			errMsg:      "ids and searchAggregation cannot be used simultaneously",
		},
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName":"book","data":[[0.1,0.2]],"annsField":"book_intro","limit":10,"offset":1,` + searchAggregation + `}`),
			errCode:     1100,
			errMsg:      "offset is not supported with searchAggregation",
		},
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName":"book","data":[[0.1,0.2]],"annsField":"book_intro","limit":10,"groupingField":"brand",` + searchAggregation + `}`),
			errCode:     1100,
			errMsg:      "groupingField/groupSize/strictGroupSize and searchAggregation cannot be used simultaneously",
		},
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName":"book","data":[[0.1,0.2]],"annsField":"book_intro","limit":10,"searchParams":{"offset":1},` + searchAggregation + `}`),
			errCode:     1100,
			errMsg:      "searchParams.offset is not supported with searchAggregation",
		},
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName":"book","data":[[0.1,0.2]],"annsField":"book_intro","limit":10,"searchParams":{"params":{"group_by_fields":"[\"brand\"]"}},` + searchAggregation + `}`),
			errCode:     1100,
			errMsg:      "searchParams.group_by_field(s) and searchAggregation cannot be used simultaneously",
		},
		{
			path:        HybridSearchAction,
			requestBody: []byte(`{"collectionName":"book","search":[{"data":[[0.1,0.2]],"annsField":"book_intro","limit":10}],"rerank":{"strategy":"rrf","params":{}},` + searchAggregation + `}`),
			errCode:     1100,
			errMsg:      "searchAggregation is not supported for hybrid search",
		},
		{
			path:        AdvancedSearchAction,
			requestBody: []byte(`{"collectionName":"book","search":[{"data":[[0.1,0.2]],"annsField":"book_intro","limit":10,` + searchAggregation + `}],"rerank":{"strategy":"rrf","params":{}}}`),
			errCode:     1100,
			errMsg:      "searchAggregation is not supported for hybrid search",
		},
	}
	validateTestCases(t, testEngine, testCases, false)
}

type AddCollectionFieldSuite struct {
	suite.Suite
	testEngine http.Handler
	mp         *mocks.MockProxy
}

func (s *AddCollectionFieldSuite) SetupSuite() {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
}

func (s *AddCollectionFieldSuite) TearDownSuite() {
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
}

func (s *AddCollectionFieldSuite) SetupTest() {
	s.mp = mocks.NewMockProxy(s.T())
	s.testEngine = initHTTPServerV2(s.mp, false)
}

func (s *AddCollectionFieldSuite) TestAddCollectionFieldNormal() {
	addFieldTestCases := []requestBodyTestCase{
		{
			path:        versionalV2(CollectionFieldCategory, AddAction),
			requestBody: []byte(`{"collectionName": "book", "schema": {"fieldName": "new_field", "dataType": "Int64", "nullable": true, "elementTypeParams": {}}}`),
		},
		{
			path:        versionalV2(CollectionFieldCategory, AddAction),
			requestBody: []byte(`{"collectionName": "book", "schema": {"fieldName": "new_field", "dataType": "VarChar", "nullable": true, "elementTypeParams": {"max_length": "256"}}}`),
		},
		{
			path:        versionalV2(CollectionFieldCategory, AddAction),
			requestBody: []byte(`{"collectionName": "book", "schema": {"fieldName": "new_field", "dataType": "Int64", "nullable": true, "defaultValue": 42}}`),
		},
		{
			path:        versionalV2(CollectionFieldCategory, AddAction),
			requestBody: []byte(`{"collectionName": "book", "schema": {"fieldName": "new_field", "dataType": "Array", "elementDataType": "Int64", "nullable": true}}`),
		},
	}
	s.mp.EXPECT().AlterCollectionSchema(mock.Anything, mock.MatchedBy(func(req *milvuspb.AlterCollectionSchemaRequest) bool {
		addRequest := req.GetAction().GetAddRequest()
		return req.GetDbName() == DefaultDbName &&
			req.GetCollectionName() == "book" &&
			len(addRequest.GetFieldInfos()) == 1 &&
			addRequest.GetFieldInfos()[0].GetFieldSchema().GetName() == "new_field" &&
			len(addRequest.GetFuncSchema()) == 0
	})).Return(&milvuspb.AlterCollectionSchemaResponse{AlterStatus: merr.Success()}, nil).Times(len(addFieldTestCases))
	validateRequestBodyTestCases(s.T(), s.testEngine, addFieldTestCases, false)
}

func (s *AddCollectionFieldSuite) TestDropCollectionField() {
	s.Run("field_name", func() {
		s.mp.EXPECT().AlterCollectionSchema(mock.Anything, mock.MatchedBy(func(req *milvuspb.AlterCollectionSchemaRequest) bool {
			dropRequest := req.GetAction().GetDropRequest()
			return req.GetDbName() == "db" && req.GetCollectionName() == "book" && dropRequest.GetFieldName() == "old_field"
		})).Return(&milvuspb.AlterCollectionSchemaResponse{AlterStatus: merr.Success()}, nil).Once()
		validateRequestBodyTestCases(s.T(), s.testEngine, []requestBodyTestCase{
			{
				path:        versionalV2(CollectionFieldCategory, DropAction),
				requestBody: []byte(`{"dbName":"db","collectionName":"book","fieldName":"old_field"}`),
			},
		}, false)
	})

	s.Run("field_id", func() {
		s.mp.EXPECT().AlterCollectionSchema(mock.Anything, mock.MatchedBy(func(req *milvuspb.AlterCollectionSchemaRequest) bool {
			dropRequest := req.GetAction().GetDropRequest()
			return req.GetDbName() == "db" && req.GetCollectionName() == "book" && dropRequest.GetFieldId() == 101
		})).Return(&milvuspb.AlterCollectionSchemaResponse{AlterStatus: merr.Success()}, nil).Once()
		validateRequestBodyTestCases(s.T(), s.testEngine, []requestBodyTestCase{
			{
				path:        versionalV2(CollectionFieldCategory, DropAction),
				requestBody: []byte(`{"dbName":"db","collectionName":"book","fieldId":101}`),
			},
		}, false)
	})

	s.Run("bad_request", func() {
		dropFieldTestCases := []requestBodyTestCase{
			{
				path:        versionalV2(CollectionFieldCategory, DropAction),
				requestBody: []byte(`{"dbName":"db","collectionName":"book"}`),
				errCode:     1100,
				errMsg:      "exactly one of fieldName or fieldId is required: invalid parameter",
			},
			{
				path:        versionalV2(CollectionFieldCategory, DropAction),
				requestBody: []byte(`{"dbName":"db","collectionName":"book","fieldName":"old_field","fieldId":101}`),
				errCode:     1100,
				errMsg:      "exactly one of fieldName or fieldId is required: invalid parameter",
			},
			{
				path:        versionalV2(CollectionFieldCategory, DropAction),
				requestBody: []byte(`{"dbName":"db","collectionName":"book","fieldId":0}`),
				errCode:     1100,
				errMsg:      "fieldId must be greater than 0: invalid parameter",
			},
		}
		validateRequestBodyTestCases(s.T(), s.testEngine, dropFieldTestCases, false)
	})
}

func (s *AddCollectionFieldSuite) TestDropCollectionFieldAlterStatusError() {
	dropFieldTestCases := []requestBodyTestCase{
		{
			path:        versionalV2(CollectionFieldCategory, DropAction),
			requestBody: []byte(`{"dbName":"db","collectionName":"book","fieldName":"server_error"}`),
			errCode:     5,
			errMsg:      "service internal error: mock error",
		},
	}
	s.mp.EXPECT().AlterCollectionSchema(mock.Anything, mock.MatchedBy(func(req *milvuspb.AlterCollectionSchemaRequest) bool {
		return req.GetDbName() == "db" && req.GetCollectionName() == "book" && req.GetAction().GetDropRequest().GetFieldName() == "server_error"
	})).Return(&milvuspb.AlterCollectionSchemaResponse{
		AlterStatus: merr.Status(merr.WrapErrServiceInternal("mock error")),
	}, nil).Once()

	validateRequestBodyTestCases(s.T(), s.testEngine, dropFieldTestCases, false)
}

func (s *AddCollectionFieldSuite) TestAddCollectionStructFieldNormal() {
	testCases := []struct {
		name        string
		requestBody []byte
	}{
		{
			name: "array_with_struct_element",
			requestBody: []byte(`{"collectionName": "book", "schema": {
				"fieldName": "clips",
				"description": "clip metadata",
				"dataType": "Array",
				"elementDataType": "Struct",
				"nullable": true,
				"elementTypeParams": {"max_capacity": 16},
				"fields": [
					{"fieldName": "tag", "dataType": "Array", "elementDataType": "VarChar", "elementTypeParams": {"max_length": 64}},
					{"fieldName": "emb", "dataType": "ArrayOfVector", "elementDataType": "FloatVector", "elementTypeParams": {"dim": 8}}
				]
			}}`),
		},
		{
			name: "array_of_struct",
			requestBody: []byte(`{"collectionName": "book", "schema": {
				"fieldName": "clips",
				"dataType": "ArrayOfStruct",
				"nullable": true,
				"typeParams": {"max_capacity": 16},
				"fields": [
					{"fieldName": "tag", "dataType": "Array", "elementDataType": "VarChar", "elementTypeParams": {"max_length": 64}},
					{"fieldName": "emb", "dataType": "ArrayOfVector", "elementDataType": "FloatVector", "elementTypeParams": {"dim": 8}}
				]
			}}`),
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			s.mp.EXPECT().AddCollectionStructField(mock.Anything, mock.MatchedBy(func(req *milvuspb.AddCollectionStructFieldRequest) bool {
				if req.GetCollectionName() != "book" {
					return false
				}
				structSchema := req.GetStructArrayFieldSchema()
				if structSchema.GetName() != "clips" || !structSchema.GetNullable() || len(structSchema.GetFields()) != 2 {
					return false
				}
				if kvPairsToMap(structSchema.GetTypeParams())[common.MaxCapacityKey] != "16" {
					return false
				}
				tag := structSchema.GetFields()[0]
				tagParams := kvPairsToMap(tag.GetTypeParams())
				if tag.GetName() != "tag" || tag.GetDataType() != schemapb.DataType_Array || tag.GetElementType() != schemapb.DataType_VarChar {
					return false
				}
				if tagParams[common.MaxLengthKey] != "64" || tagParams[common.MaxCapacityKey] != "16" {
					return false
				}
				emb := structSchema.GetFields()[1]
				embParams := kvPairsToMap(emb.GetTypeParams())
				if emb.GetName() != "emb" || emb.GetDataType() != schemapb.DataType_ArrayOfVector || emb.GetElementType() != schemapb.DataType_FloatVector {
					return false
				}
				return embParams[common.DimKey] == "8" && embParams[common.MaxCapacityKey] == "16"
			})).Return(merr.Success(), nil).Once()

			req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionStructFieldCategory, AddAction), bytes.NewReader(tc.requestBody))
			w := httptest.NewRecorder()
			s.testEngine.ServeHTTP(w, req)
			s.Equal(http.StatusOK, w.Code)
			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			s.NoError(err)
			s.Equal(int32(0), returnBody.Code)
		})
	}
}

func (s *AddCollectionFieldSuite) TestAddCollectionStructFieldFail() {
	s.Run("reject_non_struct_array_schema", func() {
		requestBody := []byte(`{"collectionName": "book", "schema": {
			"fieldName": "bad_scalar",
			"dataType": "Int64",
			"fields": [
				{"fieldName": "tag", "dataType": "Array", "elementDataType": "VarChar", "elementTypeParams": {"max_length": 64}}
			]
		}}`)

		req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionStructFieldCategory, AddAction), bytes.NewReader(requestBody))
		w := httptest.NewRecorder()
		s.testEngine.ServeHTTP(w, req)
		s.Equal(http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		s.NoError(err)
		s.Equal(merr.Code(merr.ErrParameterInvalid), returnBody.Code)
		s.Contains(returnBody.Message, "must use ArrayOfStruct or Array with Struct element")
	})

	s.Run("invalid_struct_schema", func() {
		requestBody := []byte(`{"collectionName": "book", "schema": {
			"fieldName": "clips",
			"dataType": "ArrayOfStruct",
			"nullable": true,
			"typeParams": {"max_capacity": 16}
		}}`)

		req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionStructFieldCategory, AddAction), bytes.NewReader(requestBody))
		w := httptest.NewRecorder()
		s.testEngine.ServeHTTP(w, req)
		s.Equal(http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		s.NoError(err)
		s.Equal(merr.Code(merr.ErrParameterInvalid), returnBody.Code)
		s.Contains(returnBody.Message, "must contain at least one sub-field")
	})

	s.Run("server_error", func() {
		requestBody := []byte(`{"collectionName": "book", "schema": {
			"fieldName": "clips",
			"dataType": "ArrayOfStruct",
			"nullable": true,
			"typeParams": {"max_capacity": 16},
			"fields": [
				{"fieldName": "tag", "dataType": "Array", "elementDataType": "VarChar", "elementTypeParams": {"max_length": 64}}
			]
		}}`)

		s.mp.EXPECT().AddCollectionStructField(mock.Anything, mock.Anything).Return(merr.Status(merr.WrapErrServiceInternal("mock error")), nil).Once()

		req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionStructFieldCategory, AddAction), bytes.NewReader(requestBody))
		w := httptest.NewRecorder()
		s.testEngine.ServeHTTP(w, req)
		s.Equal(http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		s.NoError(err)
		s.Equal(merr.Code(merr.ErrServiceInternal), returnBody.Code)
		s.Contains(returnBody.Message, "mock error")
	})
}

func (s *AddCollectionFieldSuite) TestAddCollectionFieldRejectsStructArray() {
	requestBody := []byte(`{"collectionName": "book", "schema": {
		"fieldName": "clips",
		"dataType": "ArrayOfStruct",
		"nullable": true,
		"typeParams": {"max_capacity": 16},
		"fields": [
			{"fieldName": "tag", "dataType": "Array", "elementDataType": "VarChar", "elementTypeParams": {"max_length": 64}}
		]
	}}`)

	req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionFieldCategory, AddAction), bytes.NewReader(requestBody))
	w := httptest.NewRecorder()
	s.testEngine.ServeHTTP(w, req)
	s.Equal(http.StatusOK, w.Code)
	returnBody := &ReturnErrMsg{}
	err := json.Unmarshal(w.Body.Bytes(), returnBody)
	s.NoError(err)
	s.Equal(merr.Code(merr.ErrParameterInvalid), returnBody.Code)
	s.Contains(returnBody.Message, "/v2/vectordb/collections/struct_fields/add")
}

func (s *AddCollectionFieldSuite) TestAddCollectionFieldFail() {
	s.Run("bad_request", func() {
		addFieldTestCases := []requestBodyTestCase{
			{
				path:        versionalV2(CollectionFieldCategory, AddAction),
				requestBody: []byte(`{"collectionName": "book", "schema": {"fieldName": "new_field", "nullable": true, "elementTypeParams": {}}}`),
				errCode:     1802, // missing param
				errMsg:      "missing required parameters, error: Key: 'CollectionFieldReqWithSchema.Schema.DataType' Error:Field validation for 'DataType' failed on the 'required' tag",
			},
			{
				path:        versionalV2(CollectionFieldCategory, AddAction),
				requestBody: []byte(`{"collectionName": "book", "schema": {"fieldName": "new_field", "dataType": "Int64", "nullable": true, "defaultValue": "aaa"}}`),
				errCode:     1100, // invalid param
				errMsg:      "convert defaultValue fail, err: cannot use \"aaa\"(type: string) as long default value: invalid parameter: invalid parameter",
			},
			{
				path:        versionalV2(CollectionFieldCategory, AddAction),
				requestBody: []byte(`{"collectionName": "book", "schema": {"fieldName": "new_field", "dataType": "LONGLONGLONGLONGTEXT", "nullable": true}}`),
				errCode:     1100, // invalid param
				errMsg:      "data type LONGLONGLONGLONGTEXT is invalid(case sensitive): invalid parameter",
			},
			{
				path:        versionalV2(CollectionFieldCategory, AddAction),
				requestBody: []byte(`{"collectionName": "book", "schema": {"fieldName": "new_field", "dataType": "Array", "nullable": true}}`),
				errCode:     1100, // invalid param
				errMsg:      "element data type  is invalid(case sensitive): invalid parameter",
			},
			{
				path:        versionalV2(CollectionFieldCategory, AddAction),
				requestBody: []byte(`{"collectionName": "book", "schema": {"fieldName": "new_field", "dataType": "Array", "elementDataType": "MYBLOB", "nullable": true}}`),
				errCode:     1100, // missing param
				errMsg:      "element data type MYBLOB is invalid(case sensitive): invalid parameter",
			},
			{
				path:         versionalV2(CollectionFieldCategory, AddAction),
				requestBody:  []byte(`{"collectionName": "book", "schema": {"fieldName": "new_field"`),
				errCode:      1801, // bad request
				errMsgPrefix: "can only accept json format request, error: ",
			},
		}
		validateRequestBodyTestCases(s.T(), s.testEngine, addFieldTestCases, false)
	})

	s.Run("server_error", func() {
		addFieldTestCases := []requestBodyTestCase{
			{
				path:        versionalV2(CollectionFieldCategory, AddAction),
				requestBody: []byte(`{"collectionName": "book", "schema": {"fieldName": "new_field", "dataType": "Int64", "nullable": true, "elementTypeParams": {}}}`),
				errCode:     5,
				errMsg:      "service internal error: mock error",
			},
		}
		s.mp.EXPECT().AlterCollectionSchema(mock.Anything, mock.Anything).Return(&milvuspb.AlterCollectionSchemaResponse{
			AlterStatus: merr.Status(merr.WrapErrServiceInternal("mock error")),
		}, nil).Once()

		validateRequestBodyTestCases(s.T(), s.testEngine, addFieldTestCases, false)
	})
}

func TestAddCollectionFieldSuite(t *testing.T) {
	suite.Run(t, new(AddCollectionFieldSuite))
}

func kvPairsToMap(kvs []*commonpb.KeyValuePair) map[string]string {
	ret := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		ret[kv.GetKey()] = kv.GetValue()
	}
	return ret
}

func TestCollectionFunctionSuite(t *testing.T) {
	suite.Run(t, new(CollectionFunctionSuite))
}

type CollectionFunctionSuite struct {
	suite.Suite
	testEngine http.Handler
	mp         *mocks.MockProxy
}

func (s *CollectionFunctionSuite) SetupSuite() {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
}

func (s *CollectionFunctionSuite) TearDownSuite() {
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
}

func (s *CollectionFunctionSuite) SetupTest() {
	s.mp = mocks.NewMockProxy(s.T())
	s.testEngine = initHTTPServerV2(s.mp, false)
}

func (s *CollectionFunctionSuite) TestAddCollectionFunctionNormal() {
	s.Run("success", func() {
		addFunctionTestCases := []requestBodyTestCase{
			{
				path:        versionalV2(CollectionCategory, AddFunctionAction),
				requestBody: []byte(`{"dbName": "db", "collectionName": "coll", "function": {"name": "test_function", "type": "TextEmbedding", "inputFieldNames": [], "OutputFieldNames": []}}`),
				errCode:     0,
				errMsg:      "",
			},
		}
		s.mp.EXPECT().AddCollectionFunction(mock.Anything, mock.Anything).Return(&commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}, nil).Maybe()

		validateRequestBodyTestCases(s.T(), s.testEngine, addFunctionTestCases, false)
	})

	s.Run("bad_request", func() {
		addFunctionTestCases := []requestBodyTestCase{
			{
				path:        versionalV2(CollectionCategory, AddFunctionAction),
				requestBody: []byte(`{"dbName": "db", "collectionName": "", "function": {"name": "test_function", "type": "BM25", "inputFieldNames": [], "OutputFieldNames": []}}`),
				errCode:     1802,
				errMsg:      "missing required parameters, error: Key: 'CollectionAddFunction.CollectionName' Error:Field validation for 'CollectionName' failed on the 'required' tag",
			},
			{
				path:         versionalV2(CollectionCategory, AddFunctionAction),
				requestBody:  []byte(`invalid json`),
				errCode:      1801,
				errMsgPrefix: "can only accept json format request, error: ",
			},
		}
		validateRequestBodyTestCases(s.T(), s.testEngine, addFunctionTestCases, false)
	})
}

func (s *CollectionFunctionSuite) TestAddCollectionFunctionInvalidType() {
	// no expectation on s.mp: an invalid function type must be rejected
	// before any AddCollectionFunction RPC is issued
	addFunctionTestCases := []requestBodyTestCase{
		{
			path:        versionalV2(CollectionCategory, AddFunctionAction),
			requestBody: []byte(`{"dbName": "db", "collectionName": "coll", "function": {"name": "test_function", "type": "InvalidType", "inputFieldNames": [], "OutputFieldNames": []}}`),
			errCode:     1100,
			errMsg:      "Unsupported function type: InvalidType: invalid parameter",
		},
	}
	validateRequestBodyTestCases(s.T(), s.testEngine, addFunctionTestCases, false)
}

func (s *CollectionFunctionSuite) TestAlterCollectionFunctionNormal() {
	s.Run("success", func() {
		alterFunctionTestCases := []requestBodyTestCase{
			{
				path:        versionalV2(CollectionCategory, AlterFunctionAction),
				requestBody: []byte(`{"dbName": "db", "collectionName": "coll", "functionName": "test_function", "function": {"name": "test_function", "type": "TextEmbedding", "inputFieldNames": [], "OutputFieldNames": []}}`),
				errCode:     0,
				errMsg:      "",
			},
		}
		s.mp.EXPECT().AlterCollectionFunction(mock.Anything, mock.Anything).Return(&commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}, nil).Maybe()

		validateRequestBodyTestCases(s.T(), s.testEngine, alterFunctionTestCases, false)
	})

	s.Run("bad_request", func() {
		alterFunctionTestCases := []requestBodyTestCase{
			{
				path:        versionalV2(CollectionCategory, AlterFunctionAction),
				requestBody: []byte(`{"dbName": "db", "collectionName": "", "functionName": "test_function", "function": {"name": "test_function", "type": "BM25", "inputFieldNames": [], "OutputFieldNames": []}}`),
				errCode:     1802,
				errMsg:      "missing required parameters, error: Key: 'CollectionAlterFunction.CollectionName' Error:Field validation for 'CollectionName' failed on the 'required' tag",
			},
			{
				path:         versionalV2(CollectionCategory, AlterFunctionAction),
				requestBody:  []byte(`invalid json`),
				errCode:      1801,
				errMsgPrefix: "can only accept json format request, error: ",
			},
		}
		validateRequestBodyTestCases(s.T(), s.testEngine, alterFunctionTestCases, false)
	})
}

func (s *CollectionFunctionSuite) TestAlterCollectionFunctionInvalidType() {
	// no expectation on s.mp: an invalid function type must be rejected
	// before any AlterCollectionFunction RPC is issued
	alterFunctionTestCases := []requestBodyTestCase{
		{
			path:        versionalV2(CollectionCategory, AlterFunctionAction),
			requestBody: []byte(`{"dbName": "db", "collectionName": "coll", "functionName": "test_function", "function": {"name": "test_function", "type": "InvalidType", "inputFieldNames": [], "OutputFieldNames": []}}`),
			errCode:     1100,
			errMsg:      "Unsupported function type: InvalidType: invalid parameter",
		},
	}
	validateRequestBodyTestCases(s.T(), s.testEngine, alterFunctionTestCases, false)
}

func (s *CollectionFunctionSuite) TestDropCollectionFunctionNormal() {
	s.Run("success", func() {
		addFunctionTestCases := []requestBodyTestCase{
			{
				path:        versionalV2(CollectionCategory, DropFunctionAction),
				requestBody: []byte(`{"dbName": "db", "collectionName": "coll", "functionName": "test"}`),
				errCode:     0,
				errMsg:      "",
			},
		}
		s.mp.EXPECT().DropCollectionFunction(mock.Anything, mock.Anything).Return(&commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}, nil).Maybe()

		validateRequestBodyTestCases(s.T(), s.testEngine, addFunctionTestCases, false)
	})
}

func (s *CollectionFunctionSuite) TestAddCollectionFunctionFieldNormal() {
	s.Run("success", func() {
		addFunctionFieldTestCases := []requestBodyTestCase{
			{
				path:        versionalV2(CollectionCategory, AddFunctionFieldAction),
				requestBody: []byte(`{"dbName": "db", "collectionName": "coll", "function": {"name": "bm25_fn", "type": "BM25", "inputFieldNames": ["text"], "outputFieldNames": ["sparse"]}, "outputField": {"fieldName": "sparse", "dataType": "SparseFloatVector"}, "indexParams": {"fieldName": "sparse", "indexName": "sparse_idx", "metricType": "BM25", "indexType": "SPARSE_INVERTED_INDEX"}}`),
				errCode:     0,
				errMsg:      "",
			},
			{
				// indexParams omitted: the bound index resolves via AutoIndex on the server side.
				path:        versionalV2(CollectionCategory, AddFunctionFieldAction),
				requestBody: []byte(`{"dbName": "db", "collectionName": "coll", "function": {"name": "bm25_fn", "type": "BM25", "inputFieldNames": ["text"], "outputFieldNames": ["sparse"]}, "outputField": {"fieldName": "sparse", "dataType": "SparseFloatVector"}}`),
				errCode:     0,
				errMsg:      "",
			},
		}
		s.mp.EXPECT().AlterCollectionSchema(mock.Anything, mock.Anything).Return(&milvuspb.AlterCollectionSchemaResponse{AlterStatus: &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}}, nil).Maybe()

		validateRequestBodyTestCases(s.T(), s.testEngine, addFunctionFieldTestCases, false)
	})

	s.Run("bad_request", func() {
		addFunctionFieldTestCases := []requestBodyTestCase{
			{
				path:        versionalV2(CollectionCategory, AddFunctionFieldAction),
				requestBody: []byte(`{"dbName": "db", "collectionName": "", "function": {"name": "bm25_fn", "type": "BM25", "inputFieldNames": ["text"], "outputFieldNames": ["sparse"]}, "outputField": {"fieldName": "sparse", "dataType": "SparseFloatVector"}, "indexParams": {"fieldName": "sparse"}}`),
				errCode:     1802,
				errMsg:      "missing required parameters, error: Key: 'CollectionAddFunctionField.CollectionName' Error:Field validation for 'CollectionName' failed on the 'required' tag",
			},
			{
				path:        versionalV2(CollectionCategory, AddFunctionFieldAction),
				requestBody: []byte(`{"dbName": "db", "collectionName": "coll", "function": {"name": "bm25_fn", "type": "BM25", "inputFieldNames": ["text"], "outputFieldNames": ["sparse"]}, "outputField": {"fieldName": "sparse", "dataType": "SparseFloatVector"}, "indexParams": {"fieldName": "wrong_field", "indexName": "sparse_idx", "metricType": "BM25", "indexType": "SPARSE_INVERTED_INDEX"}}`),
				errCode:     1100,
				errMsg:      `indexParams.fieldName "wrong_field" must match outputField.fieldName "sparse": invalid parameter`,
			},
			{
				path:         versionalV2(CollectionCategory, AddFunctionFieldAction),
				requestBody:  []byte(`invalid json`),
				errCode:      1801,
				errMsgPrefix: "can only accept json format request, error: ",
			},
		}
		validateRequestBodyTestCases(s.T(), s.testEngine, addFunctionFieldTestCases, false)
	})
}

func (s *CollectionFunctionSuite) TestDropCollectionFunctionFieldNormal() {
	s.Run("success", func() {
		dropFunctionFieldTestCases := []requestBodyTestCase{
			{
				path:        versionalV2(CollectionCategory, DropFunctionFieldAction),
				requestBody: []byte(`{"dbName": "db", "collectionName": "coll", "functionName": "bm25_fn"}`),
				errCode:     0,
				errMsg:      "",
			},
		}
		s.mp.EXPECT().AlterCollectionSchema(mock.Anything, mock.Anything).Return(&milvuspb.AlterCollectionSchemaResponse{AlterStatus: &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}}, nil).Maybe()

		validateRequestBodyTestCases(s.T(), s.testEngine, dropFunctionFieldTestCases, false)
	})

	s.Run("bad_request", func() {
		dropFunctionFieldTestCases := []requestBodyTestCase{
			{
				path:        versionalV2(CollectionCategory, DropFunctionFieldAction),
				requestBody: []byte(`{"dbName": "db", "collectionName": "coll", "functionName": ""}`),
				errCode:     1802,
				errMsg:      "missing required parameters, error: Key: 'CollectionDropFunctionField.FunctionName' Error:Field validation for 'FunctionName' failed on the 'required' tag",
			},
			{
				path:         versionalV2(CollectionCategory, DropFunctionFieldAction),
				requestBody:  []byte(`invalid json`),
				errCode:      1801,
				errMsgPrefix: "can only accept json format request, error: ",
			},
		}
		validateRequestBodyTestCases(s.T(), s.testEngine, dropFunctionFieldTestCases, false)
	})
}

func TestTruncateCollection(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().TruncateCollection(mock.Anything, mock.Anything).Return(&milvuspb.TruncateCollectionResponse{
		Status: commonSuccessStatus,
	}, nil).Times(2)
	testEngine := initHTTPServerV2(mp, false)

	testCases := []requestBodyTestCase{
		{
			path:        versionalV2(CollectionCategory, TruncateAction),
			requestBody: []byte(`{"dbName": "default", "collectionName": "` + DefaultCollectionName + `"}`),
			errCode:     0,
			errMsg:      "",
		},
		{
			path:        versionalV2(CollectionCategory, TruncateAction),
			requestBody: []byte(`{"collectionName": "` + DefaultCollectionName + `"}`),
			errCode:     0,
			errMsg:      "",
		},
		{
			path:        versionalV2(CollectionCategory, TruncateAction),
			requestBody: []byte(`{"dbName": "db", "collectionName": ""}`),
			errCode:     1802,
			errMsg:      "missing required parameters",
		},
		{
			path:        versionalV2(CollectionCategory, TruncateAction),
			requestBody: []byte(`invalid json`),
			errCode:     1801,
			errMsg:      "can only accept json format request",
		},
	}

	for _, testcase := range testCases {
		sendReqAndVerify(t, testEngine, testcase.path, http.MethodPost, testcase)
	}
}

func TestSearchByPK(t *testing.T) {
	paramtable.Init()
	// disable rate limit
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	outputFields := []string{FieldBookID, FieldWordCount}
	mp := mocks.NewMockProxy(t)

	// Mock for successful search by PK with int64 IDs
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Times(5)

	mp.EXPECT().Search(mock.Anything, mock.MatchedBy(func(req *milvuspb.SearchRequest) bool {
		// Verify the SearchInput is set with IDs
		return req.GetIds() != nil
	})).Return(&milvuspb.SearchResults{
		Status: commonSuccessStatus,
		Results: &schemapb.SearchResultData{
			TopK:         int64(3),
			OutputFields: outputFields,
			FieldsData:   generateFieldData(),
			Ids:          generateIDs(schemapb.DataType_Int64, 3),
			Scores:       DefaultScores,
		},
	}, nil).Times(2)

	testEngine := initHTTPServerV2(mp, false)

	queryTestCases := []requestBodyTestCase{}

	// Test case 1: Search by PK with int64 IDs (JSON numbers decoded as float64)
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "ids": [1, 2, 3], "limit": 10, "outputFields": ["word_count"]}`),
	})

	// Test case 2: Search by PK with string IDs for int64 PK
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "ids": ["1", "2", "3"], "limit": 10, "outputFields": ["word_count"]}`),
	})

	// Test case 3: Search by PK with fractional float64 should fail
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "ids": [1.5, 2.9], "limit": 10, "outputFields": ["word_count"]}`),
		errMsg:      "is not an integer in the int64 range",
		errCode:     1100, // ErrParameterInvalid
	})

	// Test case 4: Search by PK with empty ids array should fail
	// Empty array is treated as "no ids provided" at request validation level
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "ids": [], "limit": 10, "outputFields": ["word_count"]}`),
		errMsg:      "either 'ids' (for primary key search) or 'data' (for vector search) must be provided",
		errCode:     1802, // ErrIncorrectParameterFormat
	})

	// Test case 5: Search by PK with invalid string value should fail
	queryTestCases = append(queryTestCases, requestBodyTestCase{
		path:        SearchAction,
		requestBody: []byte(`{"collectionName": "book", "ids": ["not_a_number"], "limit": 10, "outputFields": ["word_count"]}`),
		errMsg:      "invalid int64 id",
		errCode:     1100, // ErrParameterInvalid
	})

	validateTestCases(t, testEngine, queryTestCases, false)
}

func TestCommitImportJob(t *testing.T) {
	paramtable.Init()

	t.Run("authorization disabled", func(t *testing.T) {
		paramtable.Get().Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "false")
		defer paramtable.Get().Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key)

		mp := mocks.NewMockProxy(t)
		mp.EXPECT().CommitImport(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
		testEngine := initHTTPServerV2(mp, false)
		queryTestCases := []requestBodyTestCase{}
		queryTestCases = append(queryTestCases, requestBodyTestCase{
			path:        versionalV2(ImportJobCategory, CommitAction),
			requestBody: []byte(`{"jobId": "123"}`),
		})
		queryTestCases = append(queryTestCases, requestBodyTestCase{
			path:        versionalV2(ImportJobCategory, CommitAction),
			requestBody: []byte(`{"jobId": "not-a-number"}`),
			errCode:     1100, // ErrParameterInvalid
		})
		for _, testcase := range queryTestCases {
			t.Run(testcase.path, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodPost, testcase.path, bytes.NewReader(testcase.requestBody))
				w := httptest.NewRecorder()
				testEngine.ServeHTTP(w, req)
				assert.Equal(t, http.StatusOK, w.Code)
				returnBody := &ReturnErrMsg{}
				err := json.Unmarshal(w.Body.Bytes(), returnBody)
				assert.Nil(t, err)
				assert.Equal(t, testcase.errCode, returnBody.Code)
			})
		}
	})

	t.Run("authorization enabled denies user without import privilege", func(t *testing.T) {
		paramtable.Get().Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "true")
		defer paramtable.Get().Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key)

		mp := mocks.NewMockProxy(t)
		mp.EXPECT().CommitImport(mock.Anything, mock.Anything).Return(merr.Status(merr.WrapErrPrivilegeNotPermitted("not allowed to access import job")), nil).Once()
		testEngine := initHTTPServerV2(mp, true)
		req := httptest.NewRequest(http.MethodPost, versionalV2(ImportJobCategory, CommitAction), bytes.NewReader([]byte(`{"jobId": "123"}`)))
		req.SetBasicAuth("test", "test")
		w := httptest.NewRecorder()

		testEngine.ServeHTTP(w, req)

		assert.Equal(t, http.StatusForbidden, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.Nil(t, err)
		assert.Equal(t, merr.Code(merr.ErrPrivilegeNotPermitted), returnBody.Code)
		assert.Contains(t, returnBody.Message, "not allowed to access import job")
	})

	t.Run("authorization enabled returns coordinator error", func(t *testing.T) {
		paramtable.Get().Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "true")
		defer paramtable.Get().Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key)

		mp := mocks.NewMockProxy(t)
		mp.EXPECT().CommitImport(mock.Anything, mock.Anything).Return(nil, merr.ErrImportFailed).Once()
		testEngine := initHTTPServerV2(mp, true)
		req := httptest.NewRequest(http.MethodPost, versionalV2(ImportJobCategory, CommitAction), bytes.NewReader([]byte(`{"jobId": "123"}`)))
		req.SetBasicAuth(util.UserRoot, getDefaultRootPassword())
		w := httptest.NewRecorder()

		testEngine.ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.Nil(t, err)
		assert.Equal(t, merr.Code(merr.ErrImportFailed), returnBody.Code)
	})

	t.Run("authorization enabled allows root", func(t *testing.T) {
		paramtable.Get().Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "true")
		defer paramtable.Get().Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key)

		mp := mocks.NewMockProxy(t)
		mp.EXPECT().CommitImport(mock.MatchedBy(func(ctx context.Context) bool {
			user, err := proxy.GetCurUserFromContext(ctx)
			return err == nil && user == util.UserRoot
		}), mock.Anything).Return(commonSuccessStatus, nil).Once()
		testEngine := initHTTPServerV2(mp, true)
		req := httptest.NewRequest(http.MethodPost, versionalV2(ImportJobCategory, CommitAction), bytes.NewReader([]byte(`{"jobId": "123"}`)))
		req.SetBasicAuth(util.UserRoot, getDefaultRootPassword())
		w := httptest.NewRecorder()

		testEngine.ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.Nil(t, err)
		assert.Equal(t, int32(0), returnBody.Code)
	})
}

func TestCreateImportJobAutoCommitOptionValidation(t *testing.T) {
	paramtable.Init()

	t.Run("accepts omitted true and false strings", func(t *testing.T) {
		mp := mocks.NewMockProxy(t)
		mp.EXPECT().ImportV2(mock.Anything, mock.MatchedBy(func(req *internalpb.ImportRequest) bool {
			return len(req.GetOptions()) == 0
		})).Return(&internalpb.ImportResponse{Status: commonSuccessStatus, JobID: "0"}, nil).Once()
		mp.EXPECT().ImportV2(mock.Anything, mock.MatchedBy(func(req *internalpb.ImportRequest) bool {
			return kvPairsToMap(req.GetOptions())["auto_commit"] == "true"
		})).Return(&internalpb.ImportResponse{Status: commonSuccessStatus, JobID: "1"}, nil).Once()
		mp.EXPECT().ImportV2(mock.Anything, mock.MatchedBy(func(req *internalpb.ImportRequest) bool {
			return kvPairsToMap(req.GetOptions())["auto_commit"] == "false"
		})).Return(&internalpb.ImportResponse{Status: commonSuccessStatus, JobID: "2"}, nil).Once()
		mp.EXPECT().ImportV2(mock.Anything, mock.MatchedBy(func(req *internalpb.ImportRequest) bool {
			return kvPairsToMap(req.GetOptions())["auto_commit"] == "False"
		})).Return(&internalpb.ImportResponse{Status: commonSuccessStatus, JobID: "3"}, nil).Once()
		mp.EXPECT().ImportV2(mock.Anything, mock.MatchedBy(func(req *internalpb.ImportRequest) bool {
			return kvPairsToMap(req.GetOptions())["priority"] == ""
		})).Return(&internalpb.ImportResponse{Status: commonSuccessStatus, JobID: "4"}, nil).Once()
		testEngine := initHTTPServerV2(mp, false)

		for _, body := range []string{
			`{"collectionName": "book", "files": [["a.parquet"]]}`,
			`{"collectionName": "book", "files": [["a.parquet"]], "options": {"auto_commit": "true"}}`,
			`{"collectionName": "book", "files": [["a.parquet"]], "options": {"auto_commit": "false"}}`,
			`{"collectionName": "book", "files": [["a.parquet"]], "options": {"auto_commit": "False"}}`,
			`{"collectionName": "book", "files": [["a.parquet"]], "options": {"priority": null}}`,
		} {
			req := httptest.NewRequest(http.MethodPost, versionalV2(ImportJobCategory, CreateAction), bytes.NewReader([]byte(body)))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code)

			returnBody := &ReturnErrMsg{}
			err := json.Unmarshal(w.Body.Bytes(), returnBody)
			assert.Nil(t, err)
			assert.Equal(t, merr.Code(nil), returnBody.Code)
		}
	})

	for _, testcase := range []requestBodyTestCase{
		{
			path:        versionalV2(ImportJobCategory, CreateAction),
			requestBody: []byte(`{"collectionName": "book", "files": [["a.parquet"]], "options": {"auto_commit": null}}`),
			errCode:     merr.Code(merr.ErrIncorrectParameterFormat),
			errMsg:      "options.auto_commit must be one of \"true\" or \"false\"",
		},
		{
			path:        versionalV2(ImportJobCategory, CreateAction),
			requestBody: []byte(`{"collectionName": "book", "files": [["a.parquet"]], "options": {"auto_commit": ""}}`),
			errCode:     merr.Code(merr.ErrIncorrectParameterFormat),
			errMsg:      "options.auto_commit must be one of \"true\" or \"false\"",
		},
		{
			path:        versionalV2(ImportJobCategory, CreateAction),
			requestBody: []byte(`{"collectionName": "book", "files": [["a.parquet"]], "options": {"auto_commit": "yes"}}`),
			errCode:     merr.Code(merr.ErrIncorrectParameterFormat),
			errMsg:      "options.auto_commit must be one of \"true\" or \"false\"",
		},
	} {
		t.Run(string(testcase.requestBody), func(t *testing.T) {
			mp := mocks.NewMockProxy(t)
			testEngine := initHTTPServerV2(mp, false)
			sendReqAndVerify(t, testEngine, testcase.path, http.MethodPost, testcase)
		})
	}
}

func TestAbortImportJob(t *testing.T) {
	paramtable.Init()

	t.Run("authorization disabled", func(t *testing.T) {
		paramtable.Get().Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "false")
		defer paramtable.Get().Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key)

		mp := mocks.NewMockProxy(t)
		mp.EXPECT().AbortImport(mock.Anything, mock.Anything).Return(commonSuccessStatus, nil).Once()
		testEngine := initHTTPServerV2(mp, false)
		queryTestCases := []requestBodyTestCase{}
		queryTestCases = append(queryTestCases, requestBodyTestCase{
			path:        versionalV2(ImportJobCategory, AbortAction),
			requestBody: []byte(`{"jobId": "123"}`),
		})
		queryTestCases = append(queryTestCases, requestBodyTestCase{
			path:        versionalV2(ImportJobCategory, AbortAction),
			requestBody: []byte(`{"jobId": "not-a-number"}`),
			errCode:     1100, // ErrParameterInvalid
		})
		for _, testcase := range queryTestCases {
			t.Run(testcase.path, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodPost, testcase.path, bytes.NewReader(testcase.requestBody))
				w := httptest.NewRecorder()
				testEngine.ServeHTTP(w, req)
				assert.Equal(t, http.StatusOK, w.Code)
				returnBody := &ReturnErrMsg{}
				err := json.Unmarshal(w.Body.Bytes(), returnBody)
				assert.Nil(t, err)
				assert.Equal(t, testcase.errCode, returnBody.Code)
			})
		}
	})

	t.Run("authorization enabled denies user without import privilege", func(t *testing.T) {
		paramtable.Get().Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "true")
		defer paramtable.Get().Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key)

		mp := mocks.NewMockProxy(t)
		mp.EXPECT().AbortImport(mock.Anything, mock.Anything).Return(merr.Status(merr.WrapErrPrivilegeNotPermitted("not allowed to access import job")), nil).Once()
		testEngine := initHTTPServerV2(mp, true)
		req := httptest.NewRequest(http.MethodPost, versionalV2(ImportJobCategory, AbortAction), bytes.NewReader([]byte(`{"jobId": "123"}`)))
		req.SetBasicAuth("test", "test")
		w := httptest.NewRecorder()

		testEngine.ServeHTTP(w, req)

		assert.Equal(t, http.StatusForbidden, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.Nil(t, err)
		assert.Equal(t, merr.Code(merr.ErrPrivilegeNotPermitted), returnBody.Code)
		assert.Contains(t, returnBody.Message, "not allowed to access import job")
	})

	t.Run("authorization enabled returns coordinator error", func(t *testing.T) {
		paramtable.Get().Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "true")
		defer paramtable.Get().Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key)

		mp := mocks.NewMockProxy(t)
		mp.EXPECT().AbortImport(mock.Anything, mock.Anything).Return(nil, merr.ErrImportFailed).Once()
		testEngine := initHTTPServerV2(mp, true)
		req := httptest.NewRequest(http.MethodPost, versionalV2(ImportJobCategory, AbortAction), bytes.NewReader([]byte(`{"jobId": "123"}`)))
		req.SetBasicAuth(util.UserRoot, getDefaultRootPassword())
		w := httptest.NewRecorder()

		testEngine.ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.Nil(t, err)
		assert.Equal(t, merr.Code(merr.ErrImportFailed), returnBody.Code)
	})

	t.Run("authorization enabled allows root", func(t *testing.T) {
		paramtable.Get().Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "true")
		defer paramtable.Get().Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key)

		mp := mocks.NewMockProxy(t)
		mp.EXPECT().AbortImport(mock.MatchedBy(func(ctx context.Context) bool {
			user, err := proxy.GetCurUserFromContext(ctx)
			return err == nil && user == util.UserRoot
		}), mock.Anything).Return(commonSuccessStatus, nil).Once()
		testEngine := initHTTPServerV2(mp, true)
		req := httptest.NewRequest(http.MethodPost, versionalV2(ImportJobCategory, AbortAction), bytes.NewReader([]byte(`{"jobId": "123"}`)))
		req.SetBasicAuth(util.UserRoot, getDefaultRootPassword())
		w := httptest.NewRecorder()

		testEngine.ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		err := json.Unmarshal(w.Body.Bytes(), returnBody)
		assert.Nil(t, err)
		assert.Equal(t, int32(0), returnBody.Code)
	})
}

// The insert path stores a JSON or dynamic field from its original token
// without re-validating it, on the grounds that the binder has already parsed
// the whole body as JSON. That premise is what makes the passthrough safe, so
// pin it: a malformed body must be refused before any Insert RPC is issued.
//
// The mock carries no Insert expectation, so reaching the proxy fails the test.
// PostgreSQL's json.sql spends about twenty five cases on this shape of input;
// here it only has to be established that none of them get through.
func TestInsertMalformedBodyNeverReachesProxy(t *testing.T) {
	paramtable.Init()

	malformed := []struct {
		name string
		body string
	}{
		{"not json at all", `invalid json`},
		{"unclosed object", `{"collectionName":"book","data":[{"a":1}`},
		{"trailing comma", `{"collectionName":"book","data":[1,2,]}`},
		{"single quotes", `{'collectionName':'book'}`},
		{"unquoted key", `{collectionName:"book"}`},
		{"leading zero number", `{"collectionName":"book","data":[{"a":01}]}`},
		{"two values", `{"collectionName":"book"} {"a":1}`},
		{"empty body", ``},
		{"whitespace only", `   `},
	}

	for _, tt := range malformed {
		t.Run(tt.name, func(t *testing.T) {
			mp := mocks.NewMockProxy(t)
			testEngine := initHTTPServerV2(mp, false)

			req := httptest.NewRequest(http.MethodPost,
				versionalV2(EntityCategory, InsertAction), bytes.NewReader([]byte(tt.body)))
			w := httptest.NewRecorder()
			testEngine.ServeHTTP(w, req)

			assert.Equal(t, http.StatusOK, w.Code)
			returnBody := &ReturnErrMsg{}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), returnBody))
			assert.NotEqual(t, int32(0), returnBody.Code,
				"a malformed body must not be accepted: %s", tt.body)
		})
	}
}

func TestWrapperPostCollectionDataKeepsRowsRaw(t *testing.T) {
	paramtable.Init()
	body := []byte(`{"dbName":"db","collectionName":"book","partitionName":"part","data":[{"vector":[1.5,2.5]}]}`)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v2/vectordb/entities/insert", bytes.NewReader(body))
	c.Set(ContextUsername, "root")

	called := false
	wrapperPost(func() any { return &CollectionDataReq{} }, func(_ context.Context, c *gin.Context, req any, dbName string) (interface{}, error) {
		called = true
		dataReq := req.(*CollectionDataReq)
		assert.Equal(t, "db", dbName)
		assert.Equal(t, "book", dataReq.CollectionName)
		assert.Equal(t, "part", dataReq.PartitionName)
		assert.Nil(t, dataReq.Data, "row objects should not be materialized before schema-aware conversion")
		cachedBody, ok := c.Get(gin.BodyBytesKey)
		assert.True(t, ok)
		assert.Equal(t, body, cachedBody)
		return nil, nil
	})(c)
	require.True(t, called)
}

func TestBindCollectionDataMetadataRequiredData(t *testing.T) {
	for _, test := range []struct {
		name    string
		body    string
		wantErr bool
	}{
		{name: "missing data", body: `{"collectionName":"book"}`, wantErr: true},
		{name: "null data", body: `{"collectionName":"book","data":null}`, wantErr: true},
		{name: "object data", body: `{"collectionName":"book","data":{}}`, wantErr: true},
		{name: "empty array", body: `{"collectionName":"book","data":[]}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v2/vectordb/entities/insert", strings.NewReader(test.body))
			req := &CollectionDataReq{}
			err := bindCollectionDataMetadata(c, req)
			if test.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Nil(t, req.Data)
			}
		})
	}
}

// A middleware that already read the body leaves it under gin.BodyBytesKey:
// httpcompress.RequestBodyMiddleware does so for a decompressed one. Reading
// the request body again would hold a second copy of an insert that can be as
// large as proxy.grpc.serverMaxRecvSize.
func TestBindCollectionDataMetadataReusesCachedBody(t *testing.T) {
	body := []byte(`{"collectionName":"book","data":[{"id":1}]}`)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v2/vectordb/entities/insert",
		iotest.ErrReader(errors.New("the request body was read a second time")))
	c.Set(gin.BodyBytesKey, body)

	req := &CollectionDataReq{}
	require.NoError(t, bindCollectionDataMetadata(c, req))
	require.Equal(t, "book", req.CollectionName)
	cached, _ := c.Get(gin.BodyBytesKey)
	require.Same(t, &body[0], &cached.([]byte)[0], "the cached bytes are used as they are, not copied")
}

func BenchmarkCollectionDataBinding(b *testing.B) {
	vector := "[" + strings.TrimSuffix(strings.Repeat("0.125,", 768), ",") + "]"
	row := `{"v1":` + vector + `,"v2":` + vector + `,"v3":` + vector + `,"v4":` + vector + `,"v5":` + vector + `}`
	body := []byte(`{"collectionName":"book","data":[` + strings.TrimSuffix(strings.Repeat(row+",", 100), ",") + `]}`)
	for _, test := range []struct {
		name string
		bind func(*gin.Context, *CollectionDataReq) error
	}{
		{name: "generic", bind: func(c *gin.Context, req *CollectionDataReq) error {
			return c.ShouldBindBodyWith(req, binding.JSON)
		}},
		{name: "metadata", bind: bindCollectionDataMetadata},
	} {
		b.Run(test.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(body)))
			for i := 0; i < b.N; i++ {
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequest(http.MethodPost, "/v2/vectordb/entities/insert", bytes.NewReader(body))
				if err := test.bind(c, &CollectionDataReq{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// The old gate forwarded groupSize only when it was greater than zero, which
// conflated an absent knob (server default), an explicitly invalid one (the
// server rejects 0 and negatives, but never saw them), and strictGroupSize on
// its own (silently dropped behind the same gate).
func TestAppendGroupParamsValidatesTheKnobs(t *testing.T) {
	i32 := func(v int32) *int32 { return &v }
	b := func(v bool) *bool { return &v }
	kv := func(pairs []*commonpb.KeyValuePair) map[string]string {
		m := map[string]string{}
		for _, p := range pairs {
			m[p.Key] = p.Value
		}
		return m
	}

	t.Run("absent knobs mean the server default", func(t *testing.T) {
		params, err := appendGroupParams(nil, "cat", nil, nil)
		require.NoError(t, err)
		m := kv(params)
		assert.Equal(t, "cat", m[ParamGroupByField])
		_, hasSize := m[ParamGroupSize]
		assert.False(t, hasSize)
	})

	t.Run("explicit zero and negative are refused, not swallowed", func(t *testing.T) {
		for _, v := range []int32{0, -1} {
			_, err := appendGroupParams(nil, "cat", i32(v), nil)
			require.Error(t, err)
			assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		}
	})

	t.Run("a positive size is forwarded", func(t *testing.T) {
		params, err := appendGroupParams(nil, "cat", i32(3), b(true))
		require.NoError(t, err)
		m := kv(params)
		assert.Equal(t, "3", m[ParamGroupSize])
		assert.Equal(t, "true", m[ParamStrictGroupSize])
	})

	t.Run("strictGroupSize no longer rides behind groupSize", func(t *testing.T) {
		params, err := appendGroupParams(nil, "cat", nil, b(true))
		require.NoError(t, err)
		assert.Equal(t, "true", kv(params)[ParamStrictGroupSize])
	})

	t.Run("group knobs without a grouping field are refused", func(t *testing.T) {
		_, err := appendGroupParams(nil, "", i32(2), nil)
		require.Error(t, err)
		_, err = appendGroupParams(nil, "", nil, b(true))
		require.Error(t, err)
	})

	t.Run("a grouping field of blanks is absent, not provided", func(t *testing.T) {
		// the proxy trims the name before resolving it, so blanks must count
		// as absent here too or the knobs are swallowed downstream again
		_, err := appendGroupParams(nil, "  ", i32(2), nil)
		require.Error(t, err)

		params, err := appendGroupParams(nil, " cat ", i32(2), nil)
		require.NoError(t, err)
		assert.Equal(t, "cat", kv(params)[ParamGroupByField])
	})
}

// The group knobs have two spellings -- the top-level fields and the
// searchParams keys -- and the searchParams one was appended first, so it
// silently won any disagreement. The ambiguity is refused now, and the
// searchParams spelling can no longer smuggle group knobs past the
// searchAggregation conflict check either.
func TestGroupKnobSpellingsCannotDisagree(t *testing.T) {
	postReq := func(body string) (int, string) {
		paramtable.Init()
		// tolerated shapes travel the whole handler; keep the limiter out of it
		quotaKey := paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key
		paramtable.Get().Save(quotaKey, "false")
		t.Cleanup(func() { paramtable.Get().Reset(quotaKey) })
		mp := mocks.NewMockProxy(t)
		mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
			CollectionName: "book",
			Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
			ShardsNum:      ShardNumDefault,
			Status:         &StatusSuccess,
		}, nil).Maybe()
		// requests that pass validation reach the proxy; answer them so the
		// tolerated shapes complete instead of riding the timeout middleware
		mp.EXPECT().Search(mock.Anything, mock.Anything).Return(&milvuspb.SearchResults{
			Status:  &StatusSuccess,
			Results: &schemapb.SearchResultData{NumQueries: 1, TopK: 0, Topks: []int64{0}, Ids: &schemapb.IDs{}},
		}, nil).Maybe()
		testEngine := initHTTPServerV2(mp, false)
		req := httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, SearchAction), strings.NewReader(body))
		req.Header.Set(HTTPHeaderDBName, DefaultDbName)
		// requests that pass validation ride into the mocked proxy; a short
		// per-request timeout keeps the tolerated shapes from idling there
		req.Header.Set(HTTPHeaderRequestTimeout, "1")
		w := httptest.NewRecorder()
		testEngine.ServeHTTP(w, req)
		return w.Code, w.Body.String()
	}

	t.Run("both spellings at once is ambiguous", func(t *testing.T) {
		code, body := postReq(`{"collectionName": "book", "data": [[0.1, 0.2]],
			"groupingField": "cat",
			"searchParams": {"group_size": 5}}`)
		assert.Equal(t, http.StatusOK, code)
		assert.Contains(t, body, "ambiguous grouping")
	})

	t.Run("searchParams size knobs alone still need a group field", func(t *testing.T) {
		code, body := postReq(`{"collectionName": "book", "data": [[0.1, 0.2]],
			"searchParams": {"group_size": 5}}`)
		assert.Equal(t, http.StatusOK, code)
		assert.Contains(t, body, "require a group field")
	})

	t.Run("nested-only group keys are inert and refused", func(t *testing.T) {
		code, body := postReq(`{"collectionName": "book", "data": [[0.1, 0.2]],
			"searchParams": {"params": {"group_by_field": "cat", "group_size": 2}}}`)
		assert.Equal(t, http.StatusOK, code)
		assert.Contains(t, body, "cannot carry")
	})

	t.Run("nested copies beside a working root spelling are tolerated", func(t *testing.T) {
		// generateSearchParams itself duplicates root keys into the params
		// JSON, so this is the shape a previously-working client sends
		_, body := postReq(`{"collectionName": "book", "data": [[0.1, 0.2]],
			"searchParams": {"group_by_field": "cat", "group_size": 5,
				"params": {"group_by_field": "cat", "group_size": 5}}}`)
		assert.NotContains(t, body, "cannot carry")
		assert.NotContains(t, body, "ambiguous grouping")
	})

	t.Run("nested copies beside the top-level spelling are tolerated", func(t *testing.T) {
		_, body := postReq(`{"collectionName": "book", "data": [[0.1, 0.2]],
			"groupingField": "cat",
			"searchParams": {"params": {"group_size": 5}}}`)
		assert.NotContains(t, body, "cannot carry")
		assert.NotContains(t, body, "ambiguous grouping")
	})

	t.Run("searchParams group size cannot ride under searchAggregation", func(t *testing.T) {
		code, body := postReq(`{"collectionName": "book", "data": [[0.1, 0.2]],
			"searchParams": {"strict_group_size": true},
			"searchAggregation": {"fields": ["cat"], "size": 10}}`)
		assert.Equal(t, http.StatusOK, code)
		assert.Contains(t, body, "cannot be used simultaneously")
	})
}

func TestIdempotencyKeyHandlerFuncSetsIncomingMetadata(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v2/vectordb/jobs/import/create", nil)
	c.Request.Header.Set(HTTPHeaderIdempotencyKey, "run-1-batch-1")

	IdempotencyKeyHandlerFunc(c)

	md, ok := metadata.FromIncomingContext(c.Request.Context())
	assert.True(t, ok)
	assert.Equal(t, []string{"run-1-batch-1"}, md.Get(util.HeaderIdempotencyKey))
}

// TestIdempotencyKeyHandlerFuncRejectsUnsendableKey pins the REST door found open by
// the adversarial review on milvus#52544. Go's header parser accepts every byte
// >= 0x80, gRPC refuses anything outside printable ASCII before the stream exists,
// and ClientBase reads that codes.Internal as a broken connection -- so an unchecked
// key turns one request into repeated resets of a shared connection. The middleware is
// mounted on the whole engine, so this covers every v1 and v2 route.
func TestIdempotencyKeyHandlerFuncRejectsUnsendableKey(t *testing.T) {
	paramtable.Init()

	for _, key := range []string{"批次-1", "run\t1"} {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v2/vectordb/jobs/import/create", nil)
		c.Request.Header.Set(HTTPHeaderIdempotencyKey, key)

		IdempotencyKeyHandlerFunc(c)

		assert.True(t, c.IsAborted())
		assert.Contains(t, w.Body.String(), "printable ASCII")
		// The key must not have been copied onto the outgoing path.
		md, ok := metadata.FromIncomingContext(c.Request.Context())
		if ok {
			assert.Empty(t, md.Get(util.HeaderIdempotencyKey))
		}
	}
}

func TestIdempotencyKeyHandlerFuncRejectsOversizedKey(t *testing.T) {
	paramtable.Init()
	limit := paramtable.Get().StreamingCfg.IdempotencyMaxKeyLength.GetAsInt()

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v2/vectordb/jobs/import/create", nil)
	c.Request.Header.Set(HTTPHeaderIdempotencyKey, strings.Repeat("a", limit+1))

	IdempotencyKeyHandlerFunc(c)

	assert.True(t, c.IsAborted())
	assert.Contains(t, w.Body.String(), "exceeds limit")
}

func TestIdempotencyKeyHandlerFuncPreservesExistingMetadata(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	req := httptest.NewRequest(http.MethodPost, "/v2/vectordb/jobs/import/create", nil)
	req = req.WithContext(metadata.NewIncomingContext(req.Context(),
		metadata.Pairs(util.HeaderDBName, "db1")))
	req.Header.Set(HTTPHeaderIdempotencyKey, "run-1-batch-1")
	c.Request = req

	IdempotencyKeyHandlerFunc(c)

	md, _ := metadata.FromIncomingContext(c.Request.Context())
	assert.Equal(t, []string{"db1"}, md.Get(util.HeaderDBName))
	assert.Equal(t, []string{"run-1-batch-1"}, md.Get(util.HeaderIdempotencyKey))
}

// A request without the header must leave the context alone: an empty metadata value
// is not the same as an absent one for the components that read it, and every route in
// the cluster passes through this middleware.
func TestIdempotencyKeyHandlerFuncNoHeaderIsNoop(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v2/vectordb/collections/list", nil)
	before := c.Request.Context()

	IdempotencyKeyHandlerFunc(c)

	assert.Equal(t, before, c.Request.Context())
	md, ok := metadata.FromIncomingContext(c.Request.Context())
	if ok {
		_, present := md[util.HeaderIdempotencyKey]
		assert.False(t, present)
	}
}

func TestCreateImportJobForwardsIdempotencyKeyWithAuth(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "true")
	defer paramtable.Get().Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key)

	mp := mocks.NewMockProxy(t)
	mp.EXPECT().ImportV2(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, req *internalpb.ImportRequest) (*internalpb.ImportResponse, error) {
			md, ok := metadata.FromIncomingContext(ctx)
			assert.True(t, ok)
			assert.Equal(t, []string{"run-1-batch-1"}, md.Get(util.HeaderIdempotencyKey))
			return &internalpb.ImportResponse{
				Status: commonSuccessStatus,
				JobID:  "1234567890",
			}, nil
		}).Once()
	testEngine := initHTTPServerV2(mp, true)

	bodyReader := bytes.NewReader([]byte(`{"collectionName": "` + DefaultCollectionName + `", "files": [["book.json"]]}`))
	req := httptest.NewRequest(http.MethodPost, versionalV2(ImportJobCategory, CreateAction), bodyReader)
	req.SetBasicAuth(util.UserRoot, getDefaultRootPassword())
	req.Header.Set(HTTPHeaderIdempotencyKey, "run-1-batch-1")
	w := httptest.NewRecorder()
	testEngine.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	returnBody := &ReturnErrMsg{}
	err := json.Unmarshal(w.Body.Bytes(), returnBody)
	assert.NoError(t, err)
	assert.Equal(t, merr.Code(nil), returnBody.Code)
}

// A browser sends the Idempotency-Key header cross-origin only if the preflight
// response lists it in Access-Control-Allow-Headers; the header is otherwise blocked
// before the actual request is ever sent, making idempotent import unusable from a
// browser client.
func TestRequestHandlerFuncAllowsIdempotencyKeyHeaderInCORS(t *testing.T) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodOptions, "/v2/vectordb/jobs/import/create", nil)

	RequestHandlerFunc(c)

	assert.Contains(t, w.Header().Get("Access-Control-Allow-Headers"), HTTPHeaderIdempotencyKey)
}

// A FloatVector sent as base64 reaches the proxy bit for bit, on every write
// and search entry point, and mixes freely with the array spelling on insert.
func TestFloatVectorBase64V2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil)

	// book_intro has dim 2
	first, second := lossyFloat32s[:2], lossyFloat32s[2:]
	insertBody := []byte(fmt.Sprintf(`{"collectionName": "book", "data": [
		{"book_id": 0, "word_count": 0, "book_intro": %q},
		{"book_id": 1, "word_count": 1, "book_intro": [0.5, 2]},
		{"book_id": 2, "word_count": 2, "book_intro": %q}
	]}`, base64Float32(first...), base64Float32(second...)))
	wantColumn := float32Bits(append(append(append([]float32{}, first...), 0.5, 2), second...))
	assertColumn := func(fieldsData []*schemapb.FieldData) {
		column := getFieldDataByName(fieldsData, FieldBookIntro)
		require.NotNil(t, column)
		assert.Equal(t, wantColumn, float32Bits(column.GetVectors().GetFloatVector().GetData()))
	}
	mp.EXPECT().Insert(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.InsertRequest) (*milvuspb.MutationResult, error) {
		assertColumn(req.GetFieldsData())
		return &milvuspb.MutationResult{Status: commonSuccessStatus, InsertCnt: 3, IDs: generateIDs(schemapb.DataType_Int64, 3)}, nil
	}).Once()
	mp.EXPECT().Upsert(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.UpsertRequest) (*milvuspb.MutationResult, error) {
		assertColumn(req.GetFieldsData())
		return &milvuspb.MutationResult{Status: commonSuccessStatus, UpsertCnt: 3, IDs: generateIDs(schemapb.DataType_Int64, 3)}, nil
	}).Once()

	searchValues := [][]byte{}
	mp.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		group := &commonpb.PlaceholderGroup{}
		require.NoError(t, proto.Unmarshal(req.GetPlaceholderGroup(), group))
		require.Len(t, group.GetPlaceholders(), 1)
		assert.Equal(t, commonpb.PlaceholderType_FloatVector, group.GetPlaceholders()[0].GetType())
		searchValues = append(searchValues, group.GetPlaceholders()[0].GetValues()...)
		return &milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{TopK: int64(0)}}, nil
	}).Times(2)
	hybridValues := [][]byte{}
	mp.EXPECT().HybridSearch(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.HybridSearchRequest) (*milvuspb.SearchResults, error) {
		for _, sub := range req.GetRequests() {
			group := &commonpb.PlaceholderGroup{}
			require.NoError(t, proto.Unmarshal(sub.GetPlaceholderGroup(), group))
			hybridValues = append(hybridValues, group.GetPlaceholders()[0].GetValues()...)
		}
		return &milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{TopK: int64(0)}}, nil
	}).Once()

	testEngine := initHTTPServerV2(mp, false)
	searchData := fmt.Sprintf(`[%q]`, base64Float32(0.1, 1.0/3))
	validateTestCases(t, testEngine, []requestBodyTestCase{
		{path: InsertAction, requestBody: insertBody},
		{path: UpsertAction, requestBody: insertBody},
		{
			path: InsertAction,
			requestBody: []byte(fmt.Sprintf(`{"collectionName": "book", "data": [{"book_id": 0, "word_count": 0, "book_intro": %q}]}`,
				base64Float32(0.1, 0.2, 0.3))),
			errCode: 1804,
			errMsg:  "field book_intro: base64 float vector byte length mismatch: expect 8 (dim 2), got 12",
		},
		{
			path:        InsertAction,
			requestBody: []byte(`{"collectionName": "book", "data": [{"book_id": 0, "word_count": 0, "book_intro": "zczMPc3MTD4"}]}`),
			errCode:     1804,
			errMsg:      "field book_intro: float vector is not valid base64",
		},
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName": "book", "data": ` + searchData + `, "annsField": "book_intro", "limit": 4}`),
		},
		{
			path:        SearchAction,
			requestBody: []byte(`{"collectionName": "book", "data": [[0.1, 0.33333334]], "annsField": "book_intro", "limit": 4}`),
		},
		{
			path: HybridSearchAction,
			requestBody: []byte(`{"collectionName": "book", "search": [` +
				`{"data": ` + searchData + `, "annsField": "book_intro", "metricType": "L2", "limit": 3},` +
				`{"data": [[0.1, 0.33333334]], "annsField": "book_intro", "metricType": "L2", "limit": 3}` +
				`], "rerank": {"strategy": "rrf", "params": {"k": 1}}}`),
		},
		{
			path:        SearchAction,
			requestBody: []byte(fmt.Sprintf(`{"collectionName": "book", "data": [%q], "annsField": "book_intro", "limit": 4}`, base64Float32(0.1))),
			errCode:     1801,
			errMsg:      "dimension: 2, bytesLen: 8, but length of []byte: 4",
		},
	}, false)

	want := typeutil.Float32ArrayToBytes([]float32{0.1, 1.0 / 3})
	assert.Equal(t, [][]byte{want, want}, searchValues, "base64 and array search must build the same placeholder")
	assert.Equal(t, [][]byte{want, want}, hybridValues)
}

type snapshotSummaryRESTProxy struct {
	types.ProxyComponent
}

func TestSnapshotSummaryRESTV2UTCTimestamps(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
	const hybridTimestamp int64 = 445644800032243754
	for _, timestamp := range []struct{ tt, utc int64 }{{hybridTimestamp, 1700000000123}, {hybridTimestamp, 0}, {0, 0}} {
		for _, allowInt64 := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/%d/%t", timestamp.tt, timestamp.utc, allowInt64), func(t *testing.T) {
				proxy := &snapshotSummaryRESTProxy{}
				list := mockey.Mock((*snapshotSummaryRESTProxy).ListSnapshots).Return(&milvuspb.ListSnapshotsResponse{
					Status:            merr.Success(),
					Snapshots:         []string{"backup"},
					SnapshotSummaries: []*milvuspb.SnapshotSummary{{Name: "backup", CreateTs: timestamp.tt, CreateUtcTs: timestamp.utc}},
				}, nil).Build()
				defer list.UnPatch()
				server := initHTTPServerV2(proxy, false)
				req := httptest.NewRequest(http.MethodPost, versionalV2(SnapshotCategory, ListAction), bytes.NewBufferString(`{"collectionName":"books"}`))
				req.Header.Set(HTTPHeaderAllowInt64, fmt.Sprint(allowInt64))
				recorder := httptest.NewRecorder()
				server.ServeHTTP(recorder, req)
				require.Equal(t, http.StatusOK, recorder.Code)
				require.Zero(t, gjson.Get(recorder.Body.String(), "code").Int())
				for field, value := range map[string]int64{"createTs": timestamp.tt, "createUtcTs": timestamp.utc} {
					expected := fmt.Sprint(value)
					if !allowInt64 {
						expected = fmt.Sprintf("%q", expected)
					}
					assert.Equal(t, expected, gjson.Get(recorder.Body.String(), "snapshotSummaries.0."+field).Raw)
				}
			})
		}
	}
}

func TestListSnapshotSummariesRESTV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
	for _, mode := range []string{"metadata", "legacy", "empty", "error"} {
		for _, allowInt64 := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/%t", mode, allowInt64), func(t *testing.T) {
				proxy := &snapshotSummaryRESTProxy{}
				patch := mockey.Mock((*snapshotSummaryRESTProxy).ListSnapshots).To(func(_ *snapshotSummaryRESTProxy, _ context.Context, req *milvuspb.ListSnapshotsRequest) (*milvuspb.ListSnapshotsResponse, error) {
					require.Equal(t, "archive", req.GetDbName())
					require.Equal(t, "books", req.GetCollectionName())
					if mode == "error" {
						return &milvuspb.ListSnapshotsResponse{Status: merr.Status(merr.ErrServiceNotReady)}, nil
					}
					result := &milvuspb.ListSnapshotsResponse{Status: merr.Success()}
					if mode != "empty" {
						result.Snapshots = []string{"backup"}
					}
					if mode == "metadata" {
						result.SnapshotSummaries = []*milvuspb.SnapshotSummary{{Name: "backup", CreateTs: 9007199254740993, Description: "daily"}}
					}
					return result, nil
				}).Build()
				defer patch.UnPatch()
				server := initHTTPServerV2(proxy, false)
				req := httptest.NewRequest(http.MethodPost, versionalV2(SnapshotCategory, ListAction), bytes.NewBufferString(`{"dbName":"archive","collectionName":"books"}`))
				req.Header.Set(HTTPHeaderAllowInt64, fmt.Sprint(allowInt64))
				recorder := httptest.NewRecorder()
				server.ServeHTTP(recorder, req)
				require.Equal(t, http.StatusOK, recorder.Code)
				if mode == "error" {
					assert.NotZero(t, gjson.Get(recorder.Body.String(), "code").Int())
					return
				}
				assert.Zero(t, gjson.Get(recorder.Body.String(), "code").Int())
				if mode == "metadata" {
					assert.Equal(t, "backup", gjson.Get(recorder.Body.String(), "data.0").String())
					assert.Equal(t, "backup", gjson.Get(recorder.Body.String(), "snapshotSummaries.0.name").String())
					assert.Equal(t, "daily", gjson.Get(recorder.Body.String(), "snapshotSummaries.0.description").String())
					expected := `"9007199254740993"`
					if allowInt64 {
						expected = "9007199254740993"
					}
					assert.Equal(t, expected, gjson.Get(recorder.Body.String(), "snapshotSummaries.0.createTs").Raw)
				} else {
					assert.Equal(t, "[]", gjson.Get(recorder.Body.String(), "snapshotSummaries").Raw)
					if mode == "legacy" {
						assert.Equal(t, "backup", gjson.Get(recorder.Body.String(), "data.0").String())
					}
				}
			})
		}
	}
}

func (s *AddCollectionFieldSuite) TestAddCollectionStructSubField() {
	s.Run("scalar", func() {
		s.mp.EXPECT().AlterCollectionSchema(mock.Anything, mock.MatchedBy(func(req *milvuspb.AlterCollectionSchemaRequest) bool {
			infos := req.GetAction().GetAddRequest().GetFieldInfos()
			if len(infos) != 1 {
				return false
			}
			field := infos[0].GetFieldSchema()
			return field.GetName() == "clips[lang]" &&
				field.GetDataType() == schemapb.DataType_Array &&
				field.GetElementType() == schemapb.DataType_VarChar &&
				field.GetElementNullable() &&
				field.GetTypeSchema() == nil &&
				kvPairsToMap(field.GetTypeParams())[common.MaxLengthKey] == "16"
		})).Return(&milvuspb.AlterCollectionSchemaResponse{AlterStatus: merr.Success()}, nil).Once()
		validateRequestBodyTestCases(s.T(), s.testEngine, []requestBodyTestCase{{
			path: versionalV2(CollectionFieldCategory, AddAction),
			requestBody: []byte(`{"collectionName": "book", "schema": {"fieldName": "clips[lang]", "dataType": "Array",
				"elementDataType": "VarChar", "elementNullable": true, "elementTypeParams": {"max_length": 16}}}`),
		}}, false)
	})

	s.Run("vector", func() {
		s.mp.EXPECT().AlterCollectionSchema(mock.Anything, mock.MatchedBy(func(req *milvuspb.AlterCollectionSchemaRequest) bool {
			info := req.GetAction().GetAddRequest().GetFieldInfos()[0]
			return info.GetFieldSchema().GetName() == "clips[emb2]" &&
				info.GetFieldSchema().GetDataType() == schemapb.DataType_ArrayOfVector &&
				info.GetFieldSchema().GetElementNullable()
		})).Return(&milvuspb.AlterCollectionSchemaResponse{AlterStatus: merr.Success()}, nil).Once()
		validateRequestBodyTestCases(s.T(), s.testEngine, []requestBodyTestCase{{
			path: versionalV2(CollectionFieldCategory, AddAction),
			requestBody: []byte(`{"collectionName": "book", "schema": {"fieldName": "clips[emb2]", "dataType": "ArrayOfVector",
				"elementDataType": "FloatVector", "elementNullable": true, "elementTypeParams": {"dim": 4}}}`),
		}}, false)
	})

	s.Run("nested_array", func() {
		s.mp.EXPECT().AlterCollectionSchema(mock.Anything, mock.MatchedBy(func(req *milvuspb.AlterCollectionSchemaRequest) bool {
			info := req.GetAction().GetAddRequest().GetFieldInfos()[0]
			field := info.GetFieldSchema()
			root := field.GetTypeSchema()
			inner := root.GetArrayElement()
			leaf := inner.GetArrayElement()
			// The root capacity is left to the server, which takes the
			// struct's; the inner array's nullable follows elementNullable.
			return field.GetName() == "clips[tags]" &&
				field.GetElementType() == schemapb.DataType_Array &&
				field.GetElementNullable() &&
				kvPairsToMap(root.GetTypeParams())[common.MaxCapacityKey] == "" &&
				inner.GetNullable() &&
				kvPairsToMap(inner.GetTypeParams())[common.MaxCapacityKey] == "4" &&
				leaf.GetLeafType() == schemapb.DataType_VarChar &&
				leaf.GetNullable() &&
				kvPairsToMap(leaf.GetTypeParams())[common.MaxLengthKey] == "8"
		})).Return(&milvuspb.AlterCollectionSchemaResponse{AlterStatus: merr.Success()}, nil).Once()
		validateRequestBodyTestCases(s.T(), s.testEngine, []requestBodyTestCase{{
			path: versionalV2(CollectionFieldCategory, AddAction),
			requestBody: []byte(`{"collectionName": "book", "schema": {"fieldName": "clips[tags]", "dataType": "Array",
				"elementDataType": "Array", "elementNullable": true,
				"typeSchema": {"arrayElement": {"typeParams": {"max_capacity": 4},
					"arrayElement": {"leafType": "VarChar", "nullable": true, "typeParams": {"max_length": 8}}}}}}`),
		}}, false)
	})

	// The server parses and validates the name, so a malformed one is
	// forwarded as is and its error is returned.
	s.Run("name validated by server", func() {
		s.mp.EXPECT().AlterCollectionSchema(mock.Anything, mock.MatchedBy(func(req *milvuspb.AlterCollectionSchemaRequest) bool {
			return req.GetAction().GetAddRequest().GetFieldInfos()[0].GetFieldSchema().GetName() == "clips[a][b]"
		})).Return(&milvuspb.AlterCollectionSchemaResponse{
			AlterStatus: merr.Status(merr.WrapErrParameterInvalidMsg("nested struct is not supported")),
		}, nil).Once()
		requestBody := []byte(`{"collectionName": "book", "schema": {"fieldName": "clips[a][b]", "dataType": "Array",
			"elementDataType": "Int64", "elementNullable": true}}`)
		req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionFieldCategory, AddAction), bytes.NewReader(requestBody))
		w := httptest.NewRecorder()
		s.testEngine.ServeHTTP(w, req)
		s.Equal(http.StatusOK, w.Code)
		returnBody := &ReturnErrMsg{}
		s.NoError(json.Unmarshal(w.Body.Bytes(), returnBody))
		s.Equal(merr.Code(merr.ErrParameterInvalid), returnBody.Code)
		s.Contains(returnBody.Message, "nested struct is not supported")
	})

	s.Run("nested_inner_nullable_conflict", func() {
		requestBody := []byte(`{"collectionName": "book", "schema": {"fieldName": "clips[tags]", "dataType": "Array",
			"elementDataType": "Array", "elementNullable": false,
			"typeSchema": {"arrayElement": {"nullable": true, "arrayElement": {"leafType": "Int64"}}}}}`)
		req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionFieldCategory, AddAction), bytes.NewReader(requestBody))
		w := httptest.NewRecorder()
		s.testEngine.ServeHTTP(w, req)
		returnBody := &ReturnErrMsg{}
		s.NoError(json.Unmarshal(w.Body.Bytes(), returnBody))
		s.Equal(merr.Code(merr.ErrParameterInvalid), returnBody.Code)
		s.Contains(returnBody.Message, "must match elementNullable")
	})
}

func (s *AddCollectionFieldSuite) TestDropCollectionStructSubField() {
	s.mp.EXPECT().AlterCollectionSchema(mock.Anything, mock.MatchedBy(func(req *milvuspb.AlterCollectionSchemaRequest) bool {
		return req.GetAction().GetDropRequest().GetFieldName() == "clips[lang]"
	})).Return(&milvuspb.AlterCollectionSchemaResponse{AlterStatus: merr.Success()}, nil).Once()
	validateRequestBodyTestCases(s.T(), s.testEngine, []requestBodyTestCase{{
		path:        versionalV2(CollectionFieldCategory, DropAction),
		requestBody: []byte(`{"collectionName":"book","fieldName":"clips[lang]"}`),
	}}, false)
}

func (s *AddCollectionFieldSuite) TestAddCollectionStructFieldElementNullable() {
	s.mp.EXPECT().AddCollectionStructField(mock.Anything, mock.MatchedBy(func(req *milvuspb.AddCollectionStructFieldRequest) bool {
		fields := req.GetStructArrayFieldSchema().GetFields()
		if len(fields) != 2 {
			return false
		}
		tags := fields[1]
		root := tags.GetTypeSchema()
		return fields[0].GetElementNullable() &&
			tags.GetElementType() == schemapb.DataType_Array &&
			kvPairsToMap(root.GetTypeParams())[common.MaxCapacityKey] == "16" &&
			kvPairsToMap(tags.GetTypeParams())[common.MaxCapacityKey] == "" &&
			!root.GetArrayElement().GetNullable() &&
			root.GetArrayElement().GetArrayElement().GetLeafType() == schemapb.DataType_Int64
	})).Return(merr.Success(), nil).Once()

	requestBody := []byte(`{"collectionName": "book", "schema": {
		"fieldName": "clips",
		"dataType": "ArrayOfStruct",
		"typeParams": {"max_capacity": 16},
		"fields": [
			{"fieldName": "lang", "dataType": "Array", "elementDataType": "VarChar", "elementNullable": true, "elementTypeParams": {"max_length": 8}},
			{"fieldName": "tags", "dataType": "Array", "elementDataType": "Array",
			 "typeSchema": {"arrayElement": {"typeParams": {"max_capacity": 4}, "arrayElement": {"leafType": "Int64"}}}}
		]
	}}`)
	req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionStructFieldCategory, AddAction), bytes.NewReader(requestBody))
	w := httptest.NewRecorder()
	s.testEngine.ServeHTTP(w, req)
	returnBody := &ReturnErrMsg{}
	s.NoError(json.Unmarshal(w.Body.Bytes(), returnBody))
	s.Equal(int32(0), returnBody.Code, returnBody.Message)
}

// TestElementLevelOffsetsInResults: an element-level search gives each hit the
// matched element's "offset"; an element-level query keeps one row per entity
// and gives it the list of matched offsets. Results without element indices
// keep their shape.
func TestElementLevelOffsetsInResults(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil)
	ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7, 8}}}}
	searchResults := func(elementIndices *schemapb.LongArray) *milvuspb.SearchResults {
		return &milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{
			NumQueries:     1,
			TopK:           2,
			Topks:          []int64{2},
			Ids:            ids,
			Scores:         []float32{0.9, 0.8},
			ElementIndices: elementIndices,
		}}
	}
	mp.EXPECT().Search(mock.Anything, mock.Anything).Return(searchResults(&schemapb.LongArray{Data: []int64{3, 0}}), nil).Once()
	mp.EXPECT().Search(mock.Anything, mock.Anything).Return(searchResults(nil), nil).Once()
	mp.EXPECT().Search(mock.Anything, mock.Anything).Return(searchResults(&schemapb.LongArray{Data: []int64{3}}), nil).Once()
	mp.EXPECT().HybridSearch(mock.Anything, mock.Anything).Return(searchResults(&schemapb.LongArray{Data: []int64{1, 2}}), nil).Once()
	queryResults := func(elementIndices []*milvuspb.ElementIndices) *milvuspb.QueryResults {
		return &milvuspb.QueryResults{
			Status:       commonSuccessStatus,
			OutputFields: []string{FieldBookID},
			FieldsData: []*schemapb.FieldData{{
				Type:      schemapb.DataType_Int64,
				FieldName: FieldBookID,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{7, 8}}},
				}},
			}},
			ElementIndices: elementIndices,
		}
	}
	mp.EXPECT().Query(mock.Anything, mock.Anything).Return(queryResults([]*milvuspb.ElementIndices{
		{Indices: &schemapb.LongArray{Data: []int64{0, 2}}},
		{Indices: &schemapb.LongArray{Data: []int64{1}}},
	}), nil).Once()
	mp.EXPECT().Query(mock.Anything, mock.Anything).Return(queryResults(nil), nil).Once()
	mp.EXPECT().Query(mock.Anything, mock.Anything).Return(queryResults([]*milvuspb.ElementIndices{
		{Indices: &schemapb.LongArray{Data: []int64{0}}},
	}), nil).Once()
	testEngine := initHTTPServerV2(mp, false)

	send := func(action, body string) map[string]interface{} {
		w := httptest.NewRecorder()
		testEngine.ServeHTTP(w, httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, action), strings.NewReader(body)))
		require.Equal(t, http.StatusOK, w.Code)
		resp := map[string]interface{}{}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		return resp
	}
	rowsOf := func(resp map[string]interface{}) []map[string]interface{} {
		require.EqualValues(t, 0, resp[HTTPReturnCode], resp[HTTPReturnMessage])
		data := resp[HTTPReturnData].([]interface{})
		rows := make([]map[string]interface{}, 0, len(data))
		for _, row := range data {
			rows = append(rows, row.(map[string]interface{}))
		}
		return rows
	}
	searchBody := `{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 2}`

	rows := rowsOf(send(SearchAction, searchBody))
	require.Len(t, rows, 2)
	assert.EqualValues(t, 3, rows[0][HTTPReturnOffset])
	assert.EqualValues(t, 0, rows[1][HTTPReturnOffset])

	rows = rowsOf(send(SearchAction, searchBody))
	require.Len(t, rows, 2)
	assert.NotContains(t, rows[0], HTTPReturnOffset)

	resp := send(SearchAction, searchBody)
	assert.EqualValues(t, merr.Code(merr.ErrInvalidSearchResult), resp[HTTPReturnCode])

	rows = rowsOf(send(AdvancedSearchAction, `{"collectionName": "book", "search": [{"data": [[0.1, 0.2]], "annsField": "book_intro", "limit": 2}], "rerank": {"strategy": "rrf", "params": {}}, "limit": 2}`))
	require.Len(t, rows, 2)
	assert.EqualValues(t, 1, rows[0][HTTPReturnOffset])
	assert.EqualValues(t, 2, rows[1][HTTPReturnOffset])

	queryBody := `{"collectionName": "book", "filter": "element_filter(clips, $[lang] == \"en\")", "outputFields": ["book_id"]}`
	rows = rowsOf(send(QueryAction, queryBody))
	require.Len(t, rows, 2)
	assert.Equal(t, []interface{}{float64(0), float64(2)}, rows[0][HTTPReturnOffset])
	assert.Equal(t, []interface{}{float64(1)}, rows[1][HTTPReturnOffset])

	rows = rowsOf(send(QueryAction, queryBody))
	require.Len(t, rows, 2)
	assert.NotContains(t, rows[0], HTTPReturnOffset)

	resp = send(QueryAction, queryBody)
	assert.EqualValues(t, merr.Code(merr.ErrInvalidSearchResult), resp[HTTPReturnCode])
}

// TestStructResultShapeErrorResponse: a query or search result whose struct
// sub-fields disagree on the row count is a server fault. The handler answers
// with the generic result-parse code and names only the output field; the
// internal detail stays in the server log.
func TestStructResultShapeErrorResponse(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         buildElementNullableStructTestSchema(false),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil)
	mp.EXPECT().Query(mock.Anything, mock.Anything).Return(&milvuspb.QueryResults{
		Status:       commonSuccessStatus,
		OutputFields: []string{"clips"},
		FieldsData:   []*schemapb.FieldData{twoRowStructOutput(t, "clips[score]")},
	}, nil).Once()
	mp.EXPECT().Search(mock.Anything, mock.Anything).Return(&milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{
		NumQueries:   1,
		TopK:         2,
		Topks:        []int64{2},
		Ids:          &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7, 8}}}},
		Scores:       []float32{0.9, 0.8},
		OutputFields: []string{"clips"},
		FieldsData:   []*schemapb.FieldData{twoRowStructOutput(t, "clips[score]")},
	}}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)

	send := func(action, body string) map[string]interface{} {
		w := httptest.NewRecorder()
		testEngine.ServeHTTP(w, httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, action), strings.NewReader(body)))
		require.Equal(t, http.StatusOK, w.Code)
		resp := map[string]interface{}{}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		return resp
	}
	wantMessage := merr.ErrInvalidSearchResult.Error() + ", error: failed to serialize output field clips"

	resp := send(QueryAction, `{"collectionName": "book", "filter": "id > 0", "outputFields": ["clips"]}`)
	assert.EqualValues(t, merr.Code(merr.ErrInvalidSearchResult), resp[HTTPReturnCode])
	assert.Equal(t, wantMessage, resp[HTTPReturnMessage])
	assert.NotContains(t, resp, HTTPReturnData)

	resp = send(SearchAction, `{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "vec", "limit": 2, "outputFields": ["clips"]}`)
	assert.EqualValues(t, merr.Code(merr.ErrInvalidSearchResult), resp[HTTPReturnCode])
	assert.Equal(t, wantMessage, resp[HTTPReturnMessage])
	assert.NotContains(t, resp, HTTPReturnData)
}

// TestTopLevelResultShapeErrorResponse: a top-level result column whose shape
// breaks the server's own contract gets the same answer as a struct one: HTTP
// 200, the generic result-parse code, and a message naming only the output field.
func TestTopLevelResultShapeErrorResponse(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	shapeErrors := topLevelShapeErrorFields()
	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         buildElementNullableStructTestSchema(false),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil)
	mp.EXPECT().Query(mock.Anything, mock.Anything).Return(&milvuspb.QueryResults{
		Status:       commonSuccessStatus,
		OutputFields: []string{"vec"},
		FieldsData:   shapeErrors["invalid float vector dimension 0 for field vec"](),
	}, nil).Once()
	mp.EXPECT().Search(mock.Anything, mock.Anything).Return(&milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{
		NumQueries:   1,
		TopK:         2,
		Topks:        []int64{2},
		Ids:          &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7, 8}}}},
		Scores:       []float32{0.9, 0.8},
		OutputFields: []string{"vec"},
		FieldsData:   shapeErrors["field vec has 2 valid rows, but data length is 1"](),
	}}, nil).Once()
	testEngine := initHTTPServerV2(mp, false)

	send := func(action, body string) map[string]interface{} {
		w := httptest.NewRecorder()
		testEngine.ServeHTTP(w, httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, action), strings.NewReader(body)))
		require.Equal(t, http.StatusOK, w.Code)
		resp := map[string]interface{}{}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		return resp
	}
	wantMessage := merr.ErrInvalidSearchResult.Error() + ", error: failed to serialize output field vec"

	resp := send(QueryAction, `{"collectionName": "book", "filter": "id > 0", "outputFields": ["vec"]}`)
	assert.EqualValues(t, merr.Code(merr.ErrInvalidSearchResult), resp[HTTPReturnCode])
	assert.Equal(t, wantMessage, resp[HTTPReturnMessage])
	assert.NotContains(t, resp, HTTPReturnData)

	resp = send(SearchAction, `{"collectionName": "book", "data": [[0.1, 0.2]], "annsField": "vec", "limit": 2, "outputFields": ["vec"]}`)
	assert.EqualValues(t, merr.Code(merr.ErrInvalidSearchResult), resp[HTTPReturnCode])
	assert.Equal(t, wantMessage, resp[HTTPReturnMessage])
	assert.NotContains(t, resp, HTTPReturnData)
}

func TestInsertRejectsWriteCondition(t *testing.T) {
	mp := &mockProxyComponent{}
	testEngine := initHTTPServerV2(mp, false)

	w := httptest.NewRecorder()
	body := `{"collectionName": "book", "data": [{"id": 1, "version": 2}], "writeCondition": {"field": "version", "op": "gt"}}`
	testEngine.ServeHTTP(w, httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, InsertAction), strings.NewReader(body)))
	require.Equal(t, http.StatusOK, w.Code)

	var resp ReturnErrMsg
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, merr.Code(merr.ErrParameterInvalid), resp.Code)
	assert.Contains(t, resp.Message, "writeCondition is only supported for upsert")
}

func TestConditionalUpsertAllSkippedResponse(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	schema := &schemapb.CollectionSchema{
		Name: DefaultCollectionName,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "version", DataType: schemapb.DataType_Int64},
		},
	}

	mp := &mockProxyComponent{}
	describePatch := mockey.Mock((*mockProxyComponent).DescribeCollection).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         schema,
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil).Build()
	defer describePatch.UnPatch()
	upsertPatch := mockey.Mock((*mockProxyComponent).Upsert).To(func(_ *mockProxyComponent, _ context.Context, req *milvuspb.UpsertRequest) (*milvuspb.MutationResult, error) {
		require.True(t, req.GetPartialUpdate())
		require.NotNil(t, req.GetWriteCondition())
		assert.Equal(t, "version", req.GetWriteCondition().GetField())
		assert.Equal(t, milvuspb.WriteCondition_GT, req.GetWriteCondition().GetOp())
		return &milvuspb.MutationResult{
			Status:    commonSuccessStatus,
			UpsertCnt: 0,
			IDs: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{}}},
			},
		}, nil
	}).Build()
	defer upsertPatch.UnPatch()
	testEngine := initHTTPServerV2(mp, false)

	w := httptest.NewRecorder()
	body := `{"collectionName": "book", "data": [{"id": 1, "version": 2}], "writeCondition": {"field": "version", "op": "gt"}}`
	testEngine.ServeHTTP(w, httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, UpsertAction), strings.NewReader(body)))
	require.Equal(t, http.StatusOK, w.Code)

	var resp map[string]interface{}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.EqualValues(t, merr.Code(nil), resp[HTTPReturnCode])
	data, ok := resp[HTTPReturnData].(map[string]interface{})
	require.True(t, ok)
	assert.EqualValues(t, 0, data["upsertCount"])
	assert.Equal(t, []interface{}{}, data["upsertIds"])
	assert.Equal(t, []interface{}{}, data["succIndex"])
}

func TestImportJobProgressLogicalWriteBytesJSON(t *testing.T) {
	endpoints := []string{
		versionalV2(ImportJobCategory, GetProgressAction),
		versionalV2(ImportJobCategory, DescribeAction),
	}
	testCases := []struct {
		name              string
		state             internalpb.ImportJobState
		progress          int64
		logicalWriteBytes int64
	}{
		{
			name:              "completed reports logicalWriteBytes",
			state:             internalpb.ImportJobState_Completed,
			progress:          100,
			logicalWriteBytes: 123456,
		},
		{
			name:              "non-completed reports zero logicalWriteBytes",
			state:             internalpb.ImportJobState_Importing,
			progress:          60,
			logicalWriteBytes: 0,
		},
	}

	for _, tc := range testCases {
		for _, endpoint := range endpoints {
			t.Run(tc.name+" "+endpoint, func(t *testing.T) {
				mp := mocks.NewMockProxy(t)
				mp.EXPECT().GetImportProgress(mock.Anything, mock.Anything).Return(&internalpb.GetImportProgressResponse{
					Status:            &StatusSuccess,
					State:             tc.state,
					Progress:          tc.progress,
					CollectionName:    DefaultCollectionName,
					ImportedRows:      10,
					TotalRows:         10,
					LogicalWriteBytes: tc.logicalWriteBytes,
				}, nil).Once()

				testEngine := initHTTPServerV2(mp, false)
				req := httptest.NewRequest(http.MethodPost, endpoint, bytes.NewReader([]byte(`{"jobId": "42"}`)))
				w := httptest.NewRecorder()
				testEngine.ServeHTTP(w, req)

				require.Equal(t, http.StatusOK, w.Code)
				var resp map[string]interface{}
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
				assert.EqualValues(t, merr.Code(nil), resp[HTTPReturnCode])
				data, ok := resp[HTTPReturnData].(map[string]interface{})
				require.True(t, ok)
				rawBytes, exists := data["logicalWriteBytes"]
				require.True(t, exists, "response data must contain logicalWriteBytes")
				assert.EqualValues(t, tc.logicalWriteBytes, rawBytes)
				assert.Equal(t, tc.state.String(), data["state"])
			})
		}
	}
}

// A handler may tolerate the failure of an auxiliary call (ignoreErr) and still
// answer with code 0, as describe collection does when the collection has no
// index. The error type of that call must not reach the access log of the
// successful request. timeoutMiddleware copies the context keys back to the
// original context, which is the one the access log reads.
func TestIgnoredCallFailureLeavesNoErrorTypeInAccessLog(t *testing.T) {
	// The code of this error maps to system_error by default, and the error is
	// marked as an input error. A failed request must report input_error, which
	// only the classification of the error itself can give, not its code.
	callErr := merr.WrapErrAsInputError(merr.ErrCollectionNotFound)
	require.Equal(t, merr.SystemError, merr.ErrorTypeOfCode(merr.Code(callErr)))
	failing := func(context.Context, any) (any, error) {
		return nil, callErr
	}
	for _, tc := range []struct {
		name      string
		ignoreErr bool
		// handlerFails: the handler ends the request with the tolerated
		// error itself, as the import job handlers do.
		handlerFails bool
		wantCode     int32
		wantType     string
	}{
		{"tolerated failure, request succeeds", true, false, 0, ""},
		{"failure ends the request", false, false, merr.Code(callErr), merr.InputError.String()},
		{"handler ends the request with the tolerated failure", true, true, merr.Code(callErr), merr.InputError.String()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var outer *gin.Context
			ginHandler := gin.New()
			app := ginHandler.Group("/v2/vectordb", func(c *gin.Context) {
				outer = c
				c.Set(ContextUsername, util.UserRoot)
			})
			app.POST(CollectionCategory+DescribeAction, timeoutMiddleware(wrapperPost(
				func() any { return &DatabaseReq{} },
				func(ctx context.Context, c *gin.Context, req any, dbName string) (interface{}, error) {
					_, err := (&HandlersV2{}).wrapperProxy(ctx, c, &milvuspb.DescribeIndexRequest{}, false, tc.ignoreErr, "/milvus.proto.milvus.MilvusService/DescribeIndex", failing)
					if err != nil && !tc.ignoreErr {
						return nil, err
					}
					if err != nil && tc.handlerFails {
						writeImportJobError(c, err)
						return nil, err
					}
					HTTPReturn(c, http.StatusOK, gin.H{HTTPReturnCode: merr.Code(nil)})
					return merr.Success(), nil
				},
			)))

			req := httptest.NewRequest(http.MethodPost, versionalV2(CollectionCategory, DescribeAction), bytes.NewReader([]byte(`{}`)))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			ginHandler.ServeHTTP(w, req)

			require.Equal(t, http.StatusOK, w.Code)
			body := &ReturnErrMsg{}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), body))
			require.Equal(t, tc.wantCode, body.Code)
			require.Equal(t, tc.wantType, info.NewRestfulInfo(outer).ErrorType())
		})
	}
}

func TestRESTfulV2ExplainPassthrough(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	mp := mocks.NewMockProxy(t)
	mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
		CollectionName: DefaultCollectionName,
		Schema:         buildElementNullableStructTestSchema(false),
		ShardsNum:      ShardNumDefault,
		Status:         &StatusSuccess,
	}, nil)

	explainJSONStr := `{"level":"summary","segments":2,"rows_total":1000}`
	explainDetailJSONStr := `{"level":"detail","segments":1,"rows_total":500,"segments_detail":[{"segment_id":42,"state":"sealed","rows_total":500}]}`
	explainTextStr := "query (segments=2, rows_total=1000)\n"

	mp.EXPECT().Query(mock.Anything, mock.MatchedBy(func(req *milvuspb.QueryRequest) bool {
		v, err := funcutil.GetAttrByKeyFromRepeatedKV("explain", req.GetQueryParams())
		return err == nil && v == "summary"
	})).Return(&milvuspb.QueryResults{
		Status: &commonpb.Status{
			ErrorCode: commonpb.ErrorCode_Success,
			ExtraInfo: map[string]string{"report_value": "2"},
		},
		Explain: &milvuspb.ExplainResult{
			Format: "json",
			Text:   explainJSONStr,
		},
		OutputFields: []string{"id"},
		FieldsData: []*schemapb.FieldData{{
			FieldName: "id",
			FieldId:   100,
			Type:      schemapb.DataType_Int64,
			Field:     &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1}}}}},
		}},
	}, nil).Twice()

	mp.EXPECT().Query(mock.Anything, mock.MatchedBy(func(req *milvuspb.QueryRequest) bool {
		v, err := funcutil.GetAttrByKeyFromRepeatedKV("explain", req.GetQueryParams())
		return err == nil && v == "detail"
	})).Return(&milvuspb.QueryResults{
		Status: &commonpb.Status{
			ErrorCode: commonpb.ErrorCode_Success,
			ExtraInfo: map[string]string{"report_value": "2"},
		},
		Explain: &milvuspb.ExplainResult{
			Format: "json",
			Text:   explainDetailJSONStr,
		},
		OutputFields: []string{"id"},
		FieldsData: []*schemapb.FieldData{{
			FieldName: "id",
			FieldId:   100,
			Type:      schemapb.DataType_Int64,
			Field:     &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1}}}}},
		}},
	}, nil).Twice()

	mp.EXPECT().Search(mock.Anything, mock.MatchedBy(func(req *milvuspb.SearchRequest) bool {
		v, err := funcutil.GetAttrByKeyFromRepeatedKV("explain", req.GetSearchParams())
		return err == nil && (v == "default" || v == "true")
	})).Return(&milvuspb.SearchResults{
		Status: &commonpb.Status{
			ErrorCode: commonpb.ErrorCode_Success,
			ExtraInfo: map[string]string{"report_value": "1"},
		},
		Explain: &milvuspb.ExplainResult{
			Format: "text",
			Text:   explainTextStr,
		},
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       0,
			Topks:      []int64{0},
			Ids:        &schemapb.IDs{},
		},
	}, nil).Twice()

	mp.EXPECT().Search(mock.Anything, mock.MatchedBy(func(req *milvuspb.SearchRequest) bool {
		v, err := funcutil.GetAttrByKeyFromRepeatedKV("explain", req.GetSearchParams())
		fmtV, fmtErr := funcutil.GetAttrByKeyFromRepeatedKV("explain_format", req.GetSearchParams())
		return err == nil && v == "detail" && fmtErr == nil && fmtV == "json"
	})).Return(&milvuspb.SearchResults{
		Status: &commonpb.Status{
			ErrorCode: commonpb.ErrorCode_Success,
			ExtraInfo: map[string]string{"report_value": "1"},
		},
		Explain: &milvuspb.ExplainResult{
			Format: "json",
			Text:   explainDetailJSONStr,
		},
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       0,
			Topks:      []int64{0},
			Ids:        &schemapb.IDs{},
		},
	}, nil).Once()

	mp.EXPECT().HybridSearch(mock.Anything, mock.MatchedBy(func(req *milvuspb.HybridSearchRequest) bool {
		v, err := funcutil.GetAttrByKeyFromRepeatedKV("explain", req.GetRankParams())
		fmtV, fmtErr := funcutil.GetAttrByKeyFromRepeatedKV("explain_format", req.GetRankParams())
		return err == nil && v == "summary" && fmtErr == nil && fmtV == "json"
	})).Return(&milvuspb.SearchResults{
		Status: &commonpb.Status{
			ErrorCode: commonpb.ErrorCode_Success,
			ExtraInfo: map[string]string{"report_value": "3"},
		},
		Explain: &milvuspb.ExplainResult{
			Format: "json",
			Text:   explainJSONStr,
		},
		Results: &schemapb.SearchResultData{
			NumQueries:   1,
			TopK:         1,
			Topks:        []int64{1},
			Ids:          &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}},
			Scores:       []float32{0.9},
			OutputFields: []string{},
		},
	}, nil).Once()

	mp.EXPECT().HybridSearch(mock.Anything, mock.MatchedBy(func(req *milvuspb.HybridSearchRequest) bool {
		v, err := funcutil.GetAttrByKeyFromRepeatedKV("explain", req.GetRankParams())
		fmtV, fmtErr := funcutil.GetAttrByKeyFromRepeatedKV("explain_format", req.GetRankParams())
		return err == nil && v == "detail" && fmtErr == nil && fmtV == "json"
	})).Return(&milvuspb.SearchResults{
		Status: &commonpb.Status{
			ErrorCode: commonpb.ErrorCode_Success,
			ExtraInfo: map[string]string{"report_value": "3"},
		},
		Explain: &milvuspb.ExplainResult{
			Format: "json",
			Text:   explainDetailJSONStr,
		},
		Results: &schemapb.SearchResultData{
			NumQueries:   1,
			TopK:         1,
			Topks:        []int64{1},
			Ids:          &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}},
			Scores:       []float32{0.9},
			OutputFields: []string{},
		},
	}, nil).Once()

	testEngine := initHTTPServerV2(mp, false)
	send := func(action, body string) map[string]interface{} {
		w := httptest.NewRecorder()
		testEngine.ServeHTTP(w, httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, action), strings.NewReader(body)))
		require.Equal(t, http.StatusOK, w.Code)
		resp := map[string]interface{}{}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		return resp
	}

	// 1. query forwards top-level explain/explainFormat ("summary" and "detail") and embeds JSON explain as structured object.
	qResp := send(QueryAction, `{"collectionName":"book","filter":"id > 0","outputFields":["id"],"explain":"summary","explainFormat":"json"}`)
	assert.EqualValues(t, 0, qResp[HTTPReturnCode])
	explainMap, ok := qResp[HTTPReturnExplain].(map[string]interface{})
	require.True(t, ok)
	assert.Equal(t, "summary", explainMap["level"])
	assert.EqualValues(t, 2, explainMap["segments"])

	qDetailResp := send(QueryAction, `{"collectionName":"book","filter":"id > 0","outputFields":["id"],"explain":"detail","explainFormat":"json"}`)
	assert.EqualValues(t, 0, qDetailResp[HTTPReturnCode])
	detailMap, ok := qDetailResp[HTTPReturnExplain].(map[string]interface{})
	require.True(t, ok)
	assert.Equal(t, "detail", detailMap["level"])
	assert.Len(t, detailMap["segments_detail"], 1)

	// 2. get forwards top-level explain/explainFormat ("summary" and "detail") and embeds JSON explain.
	gResp := send(GetAction, `{"collectionName":"book","id":[1],"outputFields":["id"],"explain":"summary","explainFormat":"json"}`)
	assert.EqualValues(t, 0, gResp[HTTPReturnCode])
	_, ok = gResp[HTTPReturnExplain].(map[string]interface{})
	assert.True(t, ok)
	gDetailResp := send(GetAction, `{"collectionName":"book","id":[1],"outputFields":["id"],"explain":"detail","explainFormat":"json"}`)
	assert.EqualValues(t, 0, gDetailResp[HTTPReturnCode])
	gDetailMap, ok := gDetailResp[HTTPReturnExplain].(map[string]interface{})
	require.True(t, ok)
	assert.Equal(t, "detail", gDetailMap["level"])
	assert.Len(t, gDetailMap["segments_detail"], 1)

	// 3. search forwards top-level string or boolean explain ("default", true, "detail") and embeds text/JSON explain.
	sResp := send(SearchAction, `{"collectionName":"book","data":[[0.1,0.2]],"annsField":"vec","limit":2,"explain":"default"}`)
	assert.EqualValues(t, 0, sResp[HTTPReturnCode])
	assert.Equal(t, explainTextStr, sResp[HTTPReturnExplain])
	sBoolResp := send(SearchAction, `{"collectionName":"book","data":[[0.1,0.2]],"annsField":"vec","limit":2,"explain":true}`)
	assert.EqualValues(t, 0, sBoolResp[HTTPReturnCode])
	assert.Equal(t, explainTextStr, sBoolResp[HTTPReturnExplain])
	sDetailResp := send(SearchAction, `{"collectionName":"book","data":[[0.1,0.2]],"annsField":"vec","limit":2,"explain":"detail","explainFormat":"json"}`)
	assert.EqualValues(t, 0, sDetailResp[HTTPReturnCode])
	sDetailMap, ok := sDetailResp[HTTPReturnExplain].(map[string]interface{})
	require.True(t, ok)
	assert.Equal(t, "detail", sDetailMap["level"])
	assert.Len(t, sDetailMap["segments_detail"], 1)

	// 4. hybrid_search forwards top-level explain/explainFormat ("summary" and "detail") onto RankParams and embeds JSON explain.
	hResp := send(HybridSearchAction, `{"collectionName":"book","search":[{"data":[[0.1,0.2]],"annsField":"vec","limit":2}],"rerank":{"strategy":"rrf","params":{"k":60}},"limit":2,"explain":"summary","explainFormat":"json"}`)
	assert.EqualValues(t, 0, hResp[HTTPReturnCode])
	hExplain, ok := hResp[HTTPReturnExplain].(map[string]interface{})
	require.True(t, ok)
	assert.EqualValues(t, 1000, hExplain["rows_total"])
	hDetailResp := send(HybridSearchAction, `{"collectionName":"book","search":[{"data":[[0.1,0.2]],"annsField":"vec","limit":2}],"rerank":{"strategy":"rrf","params":{"k":60}},"limit":2,"explain":"detail","explainFormat":"json"}`)
	assert.EqualValues(t, 0, hDetailResp[HTTPReturnCode])
	hDetailMap, ok := hDetailResp[HTTPReturnExplain].(map[string]interface{})
	require.True(t, ok)
	assert.Equal(t, "detail", hDetailMap["level"])
	assert.Len(t, hDetailMap["segments_detail"], 1)

	// 5. Ambiguous top-level explain + searchParams.explain or rerank.params.explain is rejected.
	ambResp := send(SearchAction, `{"collectionName":"book","data":[[0.1,0.2]],"annsField":"vec","limit":2,"explain":true,"searchParams":{"explain":"summary"}}`)
	assert.NotEqualValues(t, 0, ambResp[HTTPReturnCode])
	assert.Contains(t, ambResp[HTTPReturnMessage], "ambiguous explain parameters")

	ambHybridResp := send(HybridSearchAction, `{"collectionName":"book","search":[{"data":[[0.1,0.2]],"annsField":"vec","limit":2}],"rerank":{"strategy":"rrf","params":{"k":60,"explain":"summary"}},"limit":2,"explain":"summary"}`)
	assert.NotEqualValues(t, 0, ambHybridResp[HTTPReturnCode])
	assert.Contains(t, ambHybridResp[HTTPReturnMessage], "ambiguous explain parameters")

	// 6. Top-level explain / explainFormat on hybrid_search sub-requests are rejected.
	subExplainResp := send(HybridSearchAction, `{"collectionName":"book","search":[{"data":[[0.1,0.2]],"annsField":"vec","limit":2,"explain":"summary"}],"rerank":{"strategy":"rrf","params":{"k":60}},"limit":2}`)
	assert.NotEqualValues(t, 0, subExplainResp[HTTPReturnCode])
	assert.Contains(t, subExplainResp[HTTPReturnMessage], "only supported on top-level hybrid search request")

	subExplainFmtResp := send(HybridSearchAction, `{"collectionName":"book","search":[{"data":[[0.1,0.2]],"annsField":"vec","limit":2,"explainFormat":"json"}],"rerank":{"strategy":"rrf","params":{"k":60}},"limit":2}`)
	assert.NotEqualValues(t, 0, subExplainFmtResp[HTTPReturnCode])
	assert.Contains(t, subExplainFmtResp[HTTPReturnMessage], "only supported on top-level hybrid search request")
}
