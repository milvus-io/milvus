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
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/proxy"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/privilege"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/proxypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/ratelimitutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// explainProxy adds the Go-only ExplainSearch the explain route asserts for
// on top of the generated mock, and keeps the request it was handed. The mock
// fails the test on any call it does not expect, Search included.
type explainProxy struct {
	*mocks.MockProxy
	explanation *planparserv2.PlanExplanation
	err         error
	// explain, when set, answers instead of explanation and err
	explain  func(ctx context.Context, request *milvuspb.SearchRequest) (*planparserv2.PlanExplanation, error)
	received *milvuspb.SearchRequest
}

func (p *explainProxy) ExplainSearch(ctx context.Context, request *milvuspb.SearchRequest) (*planparserv2.PlanExplanation, error) {
	p.received = request
	if p.explain != nil {
		return p.explain(ctx, request)
	}
	return p.explanation, p.err
}

// explainTestSearch is the search operation; two query vectors, so the
// limiter is charged two tokens.
const explainTestSearch = `{"collectionName": "book", "data": [[0.1, 0.2], [0.3, 0.4]], "filter": "book_id in {list}", "exprParams": {"list": [2, 4, 6, 8]}, "outputFields": ["word_count"]}`

const explainTestNq = 2

// explainTestBody is the explain_dql envelope around explainTestSearch.
var explainTestBody = `{"search": ` + explainTestSearch + `}`

// withSearchFields appends fields to the search object.
func withSearchFields(search, fields string) string {
	if fields == "" {
		return search
	}
	return strings.TrimSuffix(search, "}") + ", " + fields + "}"
}

func newExplainProxy(t *testing.T, describeTimes int) *explainProxy {
	mp := mocks.NewMockProxy(t)
	if describeTimes > 0 {
		mp.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
			CollectionName: DefaultCollectionName,
			Schema:         generateCollectionSchema(schemapb.DataType_Int64, false, true),
			ShardsNum:      ShardNumDefault,
			Status:         &StatusSuccess,
		}, nil).Times(describeTimes)
	}
	return &explainProxy{
		MockProxy: mp,
		explanation: &planparserv2.PlanExplanation{
			Version:  planparserv2.ExplainVersion,
			PlanType: planparserv2.PlanTypeVectorSearch,
			VectorSearch: &planparserv2.VectorSearchExplanation{
				Field:      planparserv2.FieldRef{ID: 102, Name: FieldBookIntro},
				MetricType: "COSINE",
				TopK:       4,
			},
		},
	}
}

type explainReturn struct {
	Code    int32           `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data"`
}

// refusingHook refuses the search request from Before, as a hook plugin may;
// the schema lookup before it goes through the same interceptor and passes.
type refusingHook struct{ hookutil.DefaultHook }

func (refusingHook) Before(ctx context.Context, req interface{}, _ string) (context.Context, error) {
	if _, ok := req.(*milvuspb.SearchRequest); ok {
		return ctx, errors.New("refused by the hook")
	}
	return ctx, nil
}

// mockingHook answers search requests itself with result, as a hook plugin
// may; keyed on the request type, it cannot tell explain from search.
type mockingHook struct {
	hookutil.DefaultHook
	result interface{}
}

func (h mockingHook) Mock(_ context.Context, req interface{}, _ string) (bool, interface{}, error) {
	if _, ok := req.(*milvuspb.SearchRequest); ok {
		return true, h.result, nil
	}
	return false, nil, nil
}

func postTo(t *testing.T, engine http.Handler, path, body string, edit func(*http.Request)) (*httptest.ResponseRecorder, explainReturn) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	if edit != nil {
		edit(req)
	}
	w := httptest.NewRecorder()
	engine.ServeHTTP(w, req)
	ret := explainReturn{}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &ret), w.Body.String())
	return w, ret
}

func postExplain(t *testing.T, engine http.Handler, body string, edit func(*http.Request)) (*httptest.ResponseRecorder, explainReturn) {
	t.Helper()
	return postTo(t, engine, versionalV2(EntityCategory, ExplainDQLAction), body, edit)
}

func withDBHeader(dbName string) func(*http.Request) {
	return func(req *http.Request) { req.Header.Set(HTTPHeaderDBName, dbName) }
}

func TestExplainV2(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)

	t.Run("explain hands the proxy the request search would", func(t *testing.T) {
		params := paramtable.Get()
		limit := &params.HTTPCfg.SearchDefaultLimit
		original := limit.GetValue()
		t.Cleanup(func() { assert.NoError(t, params.Save(limit.Key, original)) })
		for _, tc := range []struct {
			name, fallback, extra, header, wantDB, want string
		}{
			{"unset", "-1", `"dbName": "db1"`, "", "db1", ""},
			{"configured default", "17", `"dbName": "db1"`, "", "db1", "17"},
			{"explicit limit", "17", `"dbName": "db1", "limit": 3`, "", "db1", "3"},
			{"flat topk", "17", `"dbName": "db1", "limit": 3, "searchParams": {"topk": 7}`, "", "db1", "7"},
			{"database from the header", "17", "", "db1", "db1", "17"},
			{"search.dbName beats the header", "17", `"dbName": "db1"`, "db2", "db1", "17"},
			{"default database", "17", "", "", DefaultDbName, "17"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				require.NoError(t, params.Save(limit.Key, tc.fallback))
				p := newExplainProxy(t, 2)
				var searched *milvuspb.SearchRequest
				// the only Search: the one this test posts to /entities/search
				p.EXPECT().Search(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
					searched = req
					return &milvuspb.SearchResults{Status: commonSuccessStatus, Results: &schemapb.SearchResultData{TopK: 0}}, nil
				}).Once()
				engine := initHTTPServerV2(p, false)
				search := withSearchFields(explainTestSearch, tc.extra)
				var header func(*http.Request)
				if tc.header != "" {
					header = withDBHeader(tc.header)
				}

				w, _ := postTo(t, engine, versionalV2(EntityCategory, SearchAction), search, header)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.NotNil(t, searched)

				w, ret := postExplain(t, engine, `{"search": `+search+`}`, header)
				assert.Equal(t, http.StatusOK, w.Code)
				assert.Equal(t, merr.Code(nil), ret.Code, ret.Message)
				require.NotNil(t, p.received)
				// includes the placeholder group built from the nested data
				assert.True(t, proto.Equal(searched, p.received), "search sent %v, explain sent %v", searched, p.received)
				assert.Equal(t, "book_id in {list}", p.received.GetDsl())
				assert.Equal(t, tc.wantDB, p.received.GetDbName())
				assert.Equal(t, explainTestNq, countPlaceholderRows(t, p.received))
				topK, present := funcutil.TryGetAttrByKeyFromRepeatedKV(common.TopKKey, p.received.GetSearchParams())
				assert.Equal(t, tc.want != "", present)
				assert.Equal(t, tc.want, topK)

				// data is the explanation as PlanExplanation.JSON() renders it: same
				// keys, same presence rules
				want, err := p.explanation.JSON()
				require.NoError(t, err)
				assert.JSONEq(t, string(want), string(ret.Data))
			})
		}
	})

	t.Run("envelope", func(t *testing.T) {
		const missingCollection = `{"data": [[0.1, 0.2]]}`
		const wrongType = `{"collectionName": "book", "data": [[0.1, 0.2]], "limit": "three"}`
		invalid := merr.Code(merr.ErrParameterInvalid)
		for _, tc := range []struct {
			name string
			body string
			code int32
			// reached: the request got past the envelope to the proxy
			reached bool
			msg     string
		}{
			// positive controls: the same search in a well-formed envelope
			{"search alone", explainTestBody, 0, true, ""},
			{"json format", `{"format": "json", "search": ` + explainTestSearch + `}`, 0, true, ""},
			{"text format", `{"format": "text", "search": ` + explainTestSearch + `}`, 0, true, ""},
			{"empty format", `{"format": "", "search": ` + explainTestSearch + `}`, 0, true, ""},

			{"empty body object", `{}`, invalid, false, "got operations []"},
			{"json null", `null`, invalid, false, "got operations []"},
			{"format only", `{"format": "json"}`, invalid, false, "got operations []"},
			{"two operations", `{"search": ` + explainTestSearch + `, "query": {"collectionName": "book"}}`, invalid, false, "got operations [query, search]"},
			{"unsupported operation", `{"query": {"collectionName": "book"}}`, invalid, false, "got operations [query]"},
			{"case-variant Search key", `{"Search": ` + explainTestSearch + `}`, invalid, false, "got operations [Search]"},
			{"case-variant Format key", `{"Format": "text", "search": ` + explainTestSearch + `}`, invalid, false, "got operations [Format, search]"},
			{"top-level dbName", `{"dbName": "db1", "search": ` + explainTestSearch + `}`, invalid, false, "got operations [dbName, search]"},
			{"flat search body", explainTestSearch, invalid, false, "got operations [collectionName, data, exprParams, filter, outputFields]"},
			{"search is null", `{"search": null}`, invalid, false, `"search" must be a JSON object`},
			{"search is an array", `{"search": []}`, invalid, false, `"search" must be a JSON object`},
			{"search is a string", `{"search": "x"}`, invalid, false, `"search" must be a JSON object`},
			{"unsupported format", `{"format": "yaml", "search": ` + explainTestSearch + `}`, invalid, false, `format must be "json" or "text", got "yaml"`},
			{"format is a number", `{"format": 1, "search": ` + explainTestSearch + `}`, invalid, false, `format must be "json" or "text", got "1"`},
			// an explicit null is not an omitted format
			{"format is null", `{"format": null, "search": ` + explainTestSearch + `}`, invalid, false, `format must be "json" or "text", got "null"`},

			// an envelope error is reported in place of any error inside search
			{"two operations, search missing collectionName", `{"search": ` + missingCollection + `, "query": {}}`, invalid, false, "got operations [query, search]"},
			{"two operations, search wrongly typed", `{"search": ` + wrongType + `, "query": {}}`, invalid, false, "got operations [query, search]"},
			{"unsupported format, search missing collectionName", `{"format": "yaml", "search": ` + missingCollection + `}`, invalid, false, `got "yaml"`},

			// not a JSON object: a decode error, as /entities/search reports it
			{"body is an array", `[]`, merr.Code(merr.ErrIncorrectParameterFormat), false, ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				describe := 0
				if tc.reached {
					describe = 1
				}
				p := newExplainProxy(t, describe)
				w, ret := postExplain(t, initHTTPServerV2(p, false), tc.body, nil)
				assert.Equal(t, http.StatusOK, w.Code)
				assert.Equal(t, tc.code, ret.Code, ret.Message)
				if tc.msg != "" {
					assert.Contains(t, ret.Message, tc.msg)
				}
				if tc.code == invalid {
					assert.Contains(t, ret.Message, "invalid parameter")
				}
				if strings.HasPrefix(tc.msg, "got operations") {
					assert.Contains(t, ret.Message, `accepts "format" plus exactly one operation, and only "search" is supported`)
				}
				assert.Equal(t, tc.reached, p.received != nil)
			})
		}

		// inside search the object binds as /entities/search binds its body,
		// required fields and types included
		for _, tc := range []struct {
			name, search string
			want         error
		}{
			{"missing collectionName", missingCollection, merr.ErrMissingRequiredParameters},
			{"wrongly typed field", wrongType, merr.ErrIncorrectParameterFormat},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p := newExplainProxy(t, 0)
				engine := initHTTPServerV2(p, false)
				_, searchRet := postTo(t, engine, versionalV2(EntityCategory, SearchAction), tc.search, nil)
				w, ret := postExplain(t, engine, `{"search": `+tc.search+`}`, nil)
				assert.Equal(t, http.StatusOK, w.Code)
				assert.Equal(t, merr.Code(tc.want), searchRet.Code, searchRet.Message)
				assert.Equal(t, searchRet.Code, ret.Code, ret.Message)
				assert.Equal(t, searchRet.Message, ret.Message)
				assert.Nil(t, p.received)
			})
		}
	})

	t.Run("an empty format is json", func(t *testing.T) {
		p := newExplainProxy(t, 2)
		engine := initHTTPServerV2(p, false)
		_, asJSON := postExplain(t, engine, `{"format": "json", "search": `+explainTestSearch+`}`, nil)
		require.Equal(t, merr.Code(nil), asJSON.Code, asJSON.Message)
		w, ret := postExplain(t, engine, `{"format": "", "search": `+explainTestSearch+`}`, nil)
		assert.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, merr.Code(nil), ret.Code, ret.Message)
		assert.JSONEq(t, string(asJSON.Data), string(ret.Data))
		want, err := p.explanation.JSON()
		require.NoError(t, err)
		assert.JSONEq(t, string(want), string(ret.Data))
	})

	t.Run("text format returns the text rendering", func(t *testing.T) {
		p := newExplainProxy(t, 1)
		engine := initHTTPServerV2(p, false)
		w, ret := postExplain(t, engine, `{"format": "text", "search": `+explainTestSearch+`}`, nil)
		assert.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, merr.Code(nil), ret.Code, ret.Message)
		var text string
		require.NoError(t, json.Unmarshal(ret.Data, &text))
		assert.Equal(t, p.explanation.Text(), text)
	})

	t.Run("search by primary key is rejected", func(t *testing.T) {
		p := newExplainProxy(t, 1)
		// the real explain; it rejects ids before it touches the node
		p.explain = func(ctx context.Context, request *milvuspb.SearchRequest) (*planparserv2.PlanExplanation, error) {
			return proxy.ExplainSearch(ctx, nil, request)
		}
		w, ret := postExplain(t, initHTTPServerV2(p, false), `{"search": {"collectionName": "book", "ids": [1, 2]}}`, nil)
		assert.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, merr.Code(merr.ErrParameterInvalid), ret.Code, ret.Message)
		assert.Contains(t, ret.Message, "does not support search by primary key")
		// it was the proxy, handed the ids, that refused
		require.NotNil(t, p.received)
		assert.Equal(t, []int64{1, 2}, p.received.GetIds().GetIntId().GetData())
	})

	t.Run("the proxy's error keeps its code", func(t *testing.T) {
		p := newExplainProxy(t, 1)
		p.err = merr.WrapErrParameterInvalidMsg("cannot parse expression: book_id >")
		engine := initHTTPServerV2(p, false)
		w, ret := postExplain(t, engine, explainTestBody, nil)
		assert.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, merr.Code(merr.ErrParameterInvalid), ret.Code)
		assert.Contains(t, ret.Message, "cannot parse expression: book_id >")
	})

	t.Run("the route is counted like the other v2 routes, a failure as a failure", func(t *testing.T) {
		methodTag, ok := routeToMethod[versionalV2(EntityCategory, ExplainDQLAction)]
		require.True(t, ok, "explain_dql has no ProxyFunctionCall method tag")
		require.Equal(t, "ExplainSearch", methodTag)
		nodeID := strconv.FormatInt(paramtable.GetNodeID(), 10)
		series := func(label, cause string) float64 {
			return testutil.ToFloat64(metrics.ProxyFunctionCall.WithLabelValues(nodeID, methodTag, label, cause, DefaultDbName, DefaultCollectionName, ""))
		}
		total, success := series(metrics.TotalLabel, metrics.CauseNA), series(metrics.SuccessLabel, metrics.CauseNA)
		failed, rejected := series(metrics.FailLabel, metrics.CauseUser), series(metrics.RejectedLabel, metrics.CauseUser)

		p := newExplainProxy(t, 1)
		_, ret := postExplain(t, initHTTPServerV2(p, false), explainTestBody, nil)
		require.Equal(t, merr.Code(nil), ret.Code, ret.Message)
		assert.Equal(t, total+1, series(metrics.TotalLabel, metrics.CauseNA))
		assert.Equal(t, success+1, series(metrics.SuccessLabel, metrics.CauseNA))

		// the same body fails on /search as fail/user: the proxy's error was
		// processed, not rejected around processing
		p = newExplainProxy(t, 1)
		p.err = merr.WrapErrParameterInvalidMsg("cannot parse expression: book_id >")
		_, ret = postExplain(t, initHTTPServerV2(p, false), explainTestBody, nil)
		require.Equal(t, merr.Code(merr.ErrParameterInvalid), ret.Code)
		assert.Equal(t, total+2, series(metrics.TotalLabel, metrics.CauseNA))
		assert.Equal(t, failed+1, series(metrics.FailLabel, metrics.CauseUser))
		assert.Equal(t, rejected, series(metrics.RejectedLabel, metrics.CauseUser))
	})

	t.Run("payload sizes are recorded for this node, the request under the route's tag", func(t *testing.T) {
		previousNode := paramtable.GetNodeID()
		paramtable.SetNodeID(42)
		t.Cleanup(func() { paramtable.SetNodeID(previousNode) })
		received := func() float64 {
			return testutil.ToFloat64(metrics.ProxyReceiveBytes.WithLabelValues("42", "ExplainSearch", "", ""))
		}
		sent := func() float64 { return testutil.ToFloat64(metrics.ProxyReadReqSendBytes.WithLabelValues("42")) }
		receivedBefore, sentBefore := received(), sent()

		w, ret := postExplain(t, initHTTPServerV2(newExplainProxy(t, 1), false), explainTestBody, nil)
		require.Equal(t, merr.Code(nil), ret.Code, ret.Message)
		assert.Equal(t, receivedBefore+float64(len(explainTestBody)), received())
		assert.Equal(t, sentBefore+float64(w.Body.Len()), sent())
	})

	t.Run("a hook sees the ExplainSearch name, and its refusal is a rejection", func(t *testing.T) {
		hookutil.InitOnceHook()
		hookutil.SetTestHook(refusingHook{})
		t.Cleanup(func() { hookutil.SetTestHook(hookutil.DefaultHook{}) })
		methodTag := routeToMethod[versionalV2(EntityCategory, ExplainDQLAction)]
		nodeID := strconv.FormatInt(paramtable.GetNodeID(), 10)
		// ProxyHookFunc is labeled with the name the hook was called with
		refused := func() float64 {
			return testutil.ToFloat64(metrics.ProxyHookFunc.WithLabelValues(metrics.HookBefore, "/milvus.proto.milvus.MilvusService/"+methodTag))
		}
		rejected := func() float64 {
			return testutil.ToFloat64(metrics.ProxyFunctionCall.WithLabelValues(nodeID, methodTag, metrics.RejectedLabel, metrics.CauseUser, DefaultDbName, DefaultCollectionName, ""))
		}
		byHook, byRoute := refused(), rejected()

		p := newExplainProxy(t, 1)
		_, ret := postExplain(t, initHTTPServerV2(p, false), explainTestBody, nil)
		require.NotEqual(t, merr.Code(nil), ret.Code)
		assert.Contains(t, ret.Message, "refused by the hook")
		assert.Nil(t, p.received)
		assert.Equal(t, byHook+1, refused())
		assert.Equal(t, byRoute+1, rejected())
	})

	for _, tc := range []struct {
		name   string
		result interface{}
	}{
		{"mocked search results", &milvuspb.SearchResults{Status: &StatusSuccess}},
		{"a typed nil explanation", (*planparserv2.PlanExplanation)(nil)},
	} {
		t.Run("a hook answering with "+tc.name+" is an error, not a panic", func(t *testing.T) {
			hookutil.InitOnceHook()
			hookutil.SetTestHook(mockingHook{result: tc.result})
			t.Cleanup(func() { hookutil.SetTestHook(hookutil.DefaultHook{}) })

			p := newExplainProxy(t, 1)
			w, ret := postExplain(t, initHTTPServerV2(p, false), explainTestBody, nil)
			assert.Equal(t, http.StatusOK, w.Code)
			assert.Equal(t, merr.Code(merr.ErrServiceInternal), ret.Code, ret.Message)
			assert.Contains(t, ret.Message, "explain got no plan explanation")
			assert.Nil(t, p.received)
		})
	}

	t.Run("a nil explanation from the proxy is an error, not a panic", func(t *testing.T) {
		p := newExplainProxy(t, 1)
		p.explanation = nil
		w, ret := postExplain(t, initHTTPServerV2(p, false), explainTestBody, nil)
		assert.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, merr.Code(merr.ErrServiceInternal), ret.Code, ret.Message)
		assert.NotNil(t, p.received)
	})

	t.Run("a proxy without ExplainSearch is unimplemented", func(t *testing.T) {
		// the generated mock alone: no ExplainSearch
		engine := initHTTPServerV2(newExplainProxy(t, 1).MockProxy, false)
		w, ret := postExplain(t, engine, explainTestBody, nil)
		assert.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, merr.Code(merr.ErrServiceUnimplemented), ret.Code)
	})
}

// countPlaceholderRows is the number of query vectors in the request's
// placeholder group, the tokens the limiter charges a search.
func countPlaceholderRows(t *testing.T, req *milvuspb.SearchRequest) int {
	t.Helper()
	group := &commonpb.PlaceholderGroup{}
	require.NoError(t, proto.Unmarshal(req.GetPlaceholderGroup(), group))
	rows := 0
	for _, ph := range group.GetPlaceholders() {
		rows += len(ph.GetValues())
	}
	return rows
}

// explainProxyWithMetaCache resolves names through metaCache, as the real
// proxy does, so the limiter has a database and collection to charge.
type explainProxyWithMetaCache struct {
	*explainProxy
	metaCache proxy.Cache
}

func (p explainProxyWithMetaCache) GetMetaCache() proxy.Cache { return p.metaCache }

// recordingLimiter passes every check to the real limiter and keeps what it
// was asked.
type recordingLimiter struct {
	types.Limiter
	dbIDs     []int64
	rateTypes []internalpb.RateType
	tokens    []int
}

func (l *recordingLimiter) Check(dbID int64, collectionIDToPartIDs map[int64][]int64, rt internalpb.RateType, n int) error {
	l.dbIDs = append(l.dbIDs, dbID)
	l.rateTypes = append(l.rateTypes, rt)
	l.tokens = append(l.tokens, n)
	return l.Limiter.Check(dbID, collectionIDToPartIDs, rt, n)
}

// Explain is charged as the search it describes: CheckLimiter runs with the
// selected database and the search rate type, so a read denial or an
// exhausted search rate refuses it before the proxy prepares a plan.
func TestExplainV2RateLimit(t *testing.T) {
	paramtable.Init()
	quota := paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key
	paramtable.Get().Save(quota, "true")
	defer paramtable.Get().Reset(quota)

	const (
		db1ID        = int64(7)
		collectionID = int64(70)
		denyReason   = "explain test read denial"
	)
	// only db1 resolves: a request charged to any other database fails the
	// mock instead of silently skipping the limiter
	newEngine := func(t *testing.T, limiter *proxy.SimpleLimiter) (http.Handler, *explainProxy, *recordingLimiter) {
		p := newExplainProxy(t, 1)
		recorder := &recordingLimiter{Limiter: limiter}
		p.EXPECT().GetRateLimiter().Return(recorder, nil).Once()
		cache := proxy.NewMockCache(t)
		cache.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.New("not cached")).Maybe()
		cache.EXPECT().GetDatabaseInfo(mock.Anything, "db1").Return(&metacache.DatabaseInfo{DBID: db1ID}, nil).Once()
		cache.EXPECT().GetCollectionID(mock.Anything, "db1", DefaultCollectionName).Return(collectionID, nil).Once()
		return initHTTPServerV2(explainProxyWithMetaCache{explainProxy: p, metaCache: cache}, false), p, recorder
	}
	// db1's limiter node with the given rates and quota states
	newLimiter := func(t *testing.T, db *proxypb.Limiter) *proxy.SimpleLimiter {
		limiter := proxy.NewSimpleLimiter(0, 0)
		require.NoError(t, limiter.SetRates(&proxypb.LimiterNode{
			Limiter:  &proxypb.Limiter{},
			Children: map[int64]*proxypb.LimiterNode{db1ID: {Limiter: db, Children: map[int64]*proxypb.LimiterNode{}}},
		}))
		return limiter
	}
	// exhaust drains rt's tokens on db1; at the tiny rate set for it the
	// bucket does not refill within the test
	exhaust := func(t *testing.T, limiter *proxy.SimpleLimiter, rt internalpb.RateType) {
		require.NoError(t, limiter.Check(db1ID, nil, rt, 1))
		require.Error(t, limiter.Check(db1ID, nil, rt, 1))
	}
	const tinyRate = 1e-6
	assertChargedAsSearch := func(t *testing.T, recorder *recordingLimiter) {
		t.Helper()
		assert.Equal(t, []int64{db1ID}, recorder.dbIDs)
		assert.Equal(t, []internalpb.RateType{internalpb.RateType_DQLSearch}, recorder.rateTypes)
		assert.Equal(t, []int{explainTestNq}, recorder.tokens)
	}
	body := `{"search": ` + withSearchFields(explainTestSearch, `"dbName": "db1"`) + `}`

	t.Run("forced read denial", func(t *testing.T) {
		limiter := newLimiter(t, &proxypb.Limiter{
			Rates:   []*internalpb.Rate{{Rt: internalpb.RateType_DQLSearch, R: 0}, {Rt: internalpb.RateType_DQLQuery, R: 0}},
			States:  []milvuspb.QuotaState{milvuspb.QuotaState_DenyToRead},
			Codes:   []commonpb.ErrorCode{commonpb.ErrorCode_ForceDeny},
			Reasons: []string{denyReason},
		})
		engine, p, recorder := newEngine(t, limiter)
		w, ret := postExplain(t, engine, body, nil)
		assert.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, merr.Code(merr.ErrHTTPRateLimit), ret.Code, ret.Message)
		assert.Contains(t, ret.Message, ratelimitutil.GetQuotaErrorString(commonpb.ErrorCode_ForceDeny))
		assert.Contains(t, ret.Message, denyReason)
		assert.Nil(t, p.received)
		assertChargedAsSearch(t, recorder)
	})

	t.Run("search rate exhausted", func(t *testing.T) {
		limiter := newLimiter(t, &proxypb.Limiter{
			Rates: []*internalpb.Rate{{Rt: internalpb.RateType_DQLSearch, R: tinyRate}},
		})
		exhaust(t, limiter, internalpb.RateType_DQLSearch)
		engine, p, recorder := newEngine(t, limiter)
		w, ret := postExplain(t, engine, body, nil)
		assert.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, merr.Code(merr.ErrHTTPRateLimit), ret.Code, ret.Message)
		assert.Contains(t, ret.Message, "request is rejected by grpc RateLimiter middleware")
		assert.Nil(t, p.received)
		assertChargedAsSearch(t, recorder)
	})

	t.Run("writes denied and queries exhausted still explain", func(t *testing.T) {
		limiter := newLimiter(t, &proxypb.Limiter{
			Rates: []*internalpb.Rate{
				{Rt: internalpb.RateType_DMLInsert, R: 0},
				{Rt: internalpb.RateType_DQLQuery, R: tinyRate},
			},
			States: []milvuspb.QuotaState{milvuspb.QuotaState_DenyToWrite},
			Codes:  []commonpb.ErrorCode{commonpb.ErrorCode_DiskQuotaExhausted},
		})
		exhaust(t, limiter, internalpb.RateType_DQLQuery)
		engine, p, recorder := newEngine(t, limiter)
		w, ret := postExplain(t, engine, body, nil)
		assert.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, merr.Code(nil), ret.Code, ret.Message)
		assert.NotNil(t, p.received)
		assertChargedAsSearch(t, recorder)
	})
}

// Explain authorizes the SearchRequest it builds, so the Search privilege on
// the selected database decides, exactly as it does for a search.
func TestExplainV2Authorization(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "true")
	defer paramtable.Get().Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key)
	paramtable.Get().Save(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.Key)
	const (
		username = "explainer"
		role     = "explain_reader"
	)
	t.Cleanup(proxy.InitEmptyMetaCacheForTest().Close)
	privCache := privilege.GetPrivilegeCache()
	require.NotNil(t, privCache)
	grant := func(objectType commonpb.ObjectType, objectName string, priv commonpb.ObjectPrivilege, dbName string) {
		require.NoError(t, privCache.RefreshPolicyInfo(context.Background(), typeutil.CacheOp{
			OpType: typeutil.CacheGrantPrivilege,
			OpKey:  funcutil.PolicyForPrivilege(role, objectType.String(), objectName, priv.String(), dbName),
		}))
	}
	require.NoError(t, privCache.RefreshPolicyInfo(context.Background(), typeutil.CacheOp{
		OpType: typeutil.CacheAddUserToRole,
		OpKey:  funcutil.EncodeUserRoleCache(username, role),
	}))
	// Allow the schema fallback in the database where Search is granted.
	grant(commonpb.ObjectType_Global, "*", commonpb.ObjectPrivilege_PrivilegeDescribeCollection, "db1")
	grant(commonpb.ObjectType_Collection, DefaultCollectionName, commonpb.ObjectPrivilege_PrivilegeSearch, "db1")

	basicAuth := func(req *http.Request) { req.SetBasicAuth(username, "pwd") }
	withDB := func(dbName string) func(*http.Request) {
		return func(req *http.Request) {
			basicAuth(req)
			req.Header.Set(HTTPHeaderDBName, dbName)
		}
	}
	inDB := func(dbName string) string {
		return withSearchFields(explainTestSearch, `"dbName": "`+dbName+`"`)
	}

	const hybrid = `{"collectionName":"book","search":[{"data":[[0.1,0.2]]}],"rerank":{"strategy":"rrf","params":{"k":1}},"limit":3}`
	searches := []struct {
		name, action, body string
	}{
		{"search", SearchAction, explainTestSearch},
		{"search by ids", SearchAction, `{"collectionName":"book","ids":[1]}`},
		{"explain", ExplainDQLAction, explainTestBody},
		{"hybrid search", HybridSearchAction, hybrid},
		{"advanced search", AdvancedSearchAction, hybrid},
	}

	t.Run("authorize before reading the schema", func(t *testing.T) {
		schema, err := metacache.NewSchemaInfo(&schemapb.CollectionSchema{
			Name: DefaultCollectionName,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		})
		require.NoError(t, err)
		for _, tc := range searches {
			t.Run(tc.name, func(t *testing.T) {
				cache := proxy.NewMockCache(t)
				cache.EXPECT().ResolveCollectionAlias(mock.Anything, mock.Anything, DefaultCollectionName).Return(DefaultCollectionName, nil).Maybe()
				cache.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, DefaultCollectionName).Return(schema, nil).Once()
				p := newExplainProxy(t, 0)
				engine := newRESTV2ServerForRBACTest(t, explainProxyWithMetaCache{explainProxy: p, metaCache: cache})
				path := versionalV2(EntityCategory, tc.action)

				w, ret := postTo(t, engine, path, tc.body, basicAuth)
				require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
				assert.Contains(t, ret.Message, commonpb.ObjectPrivilege_PrivilegeSearch.String())
				cache.AssertNumberOfCalls(t, "GetCollectionSchema", 0)

				w, ret = postTo(t, engine, path, tc.body, withDB("db1"))
				assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
				assert.Equal(t, merr.Code(merr.ErrParameterInvalid), ret.Code)
				assert.Contains(t, ret.Message, "has no vector field")
				assert.Nil(t, p.received)
			})
		}
	})

	key := proxy.Params.ProxyCfg.ResolveAliasForPrivilege.Key
	require.NoError(t, paramtable.Get().Save(key, "true"))
	defer paramtable.Get().Reset(key)
	t.Run("stable alias passes both Search privilege checks", func(t *testing.T) {
		schema, err := metacache.NewSchemaInfo(generateCollectionSchema(schemapb.DataType_Int64, false, true))
		require.NoError(t, err)
		cache := proxy.NewMockCache(t)
		cache.EXPECT().ResolveCollectionAlias(mock.Anything, "db1", "books_alias").Return(DefaultCollectionName, nil).Twice()
		cache.EXPECT().GetCollectionSchema(mock.Anything, "db1", "books_alias").Return(schema, nil).Once()
		p := newExplainProxy(t, 0)
		engine := newRESTV2ServerForRBACTest(t, explainProxyWithMetaCache{explainProxy: p, metaCache: cache})
		body := strings.Replace(explainTestBody, `"book"`, `"books_alias"`, 1)
		_, ret := postExplain(t, engine, body, withDB("db1"))
		require.Equal(t, merr.Code(nil), ret.Code, ret.Message)
		require.NotNil(t, p.received)
		assert.Equal(t, "books_alias", p.received.GetCollectionName())
	})

	t.Run("recheck after an alias changes during preparation", func(t *testing.T) {
		schema, err := metacache.NewSchemaInfo(generateCollectionSchema(schemapb.DataType_Int64, false, true))
		require.NoError(t, err)
		for _, tc := range searches {
			t.Run(tc.name, func(t *testing.T) {
				const alias = "books_alias"
				target := DefaultCollectionName
				cache := proxy.NewMockCache(t)
				cache.EXPECT().ResolveCollectionAlias(mock.Anything, "db1", alias).RunAndReturn(
					func(context.Context, string, string) (string, error) { return target, nil },
				).Twice()
				cache.EXPECT().GetCollectionSchema(mock.Anything, "db1", alias).Run(
					func(context.Context, string, string) { target = "other_books" },
				).Return(schema, nil).Once()
				p := newExplainProxy(t, 0)
				engine := newRESTV2ServerForRBACTest(t, explainProxyWithMetaCache{explainProxy: p, metaCache: cache})
				body := strings.Replace(tc.body, `"book"`, `"`+alias+`"`, 1)
				w, ret := postTo(t, engine, versionalV2(EntityCategory, tc.action), body, withDB("db1"))
				assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
				assert.Contains(t, ret.Message, commonpb.ObjectPrivilege_PrivilegeSearch.String())
				assert.Nil(t, p.received)
			})
		}
	})

	// A request without credentials is answered 401 by the server's
	// authenticate middleware, which the RBAC fixture stands in for. One that
	// gets past it with no identity is refused by the handler's authorization
	// check, before the schema lookup reaches the proxy.
	t.Run("unauthenticated", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			engine func(p types.ProxyComponent) http.Handler
		}{
			{"no credentials", func(p types.ProxyComponent) http.Handler { return newRESTV2ServerForRBACTest(t, p) }},
			{"no identity", func(p types.ProxyComponent) http.Handler {
				engine := gin.New()
				NewHandlersV2(p).RegisterRoutesToV2(engine.Group("/v2/vectordb", func(c *gin.Context) {
					c.Set(ContextUsername, "")
				}))
				return DQLStreamingHTTPHandler(engine)
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				// no DescribeCollection expected: the mock fails on a schema lookup
				p := newExplainProxy(t, 0)
				w, ret := postExplain(t, tc.engine(p), `{"search": `+inDB("db1")+`}`, nil)
				assert.Equal(t, http.StatusUnauthorized, w.Code, w.Body.String())
				assert.Equal(t, merr.Code(merr.ErrNeedAuthenticate), ret.Code)
				assert.Nil(t, p.received)
			})
		}
	})

	for _, tc := range []struct {
		name   string
		search string
		edit   func(*http.Request)
		// deniedIn is the database the denial names; empty when allowed
		deniedIn string
	}{
		{"db1 in the body", inDB("db1"), basicAuth, ""},
		{"db1 in the header", explainTestSearch, withDB("db1"), ""},
		{"default database", explainTestSearch, basicAuth, DefaultDbName},
		{"db2 in the body", inDB("db2"), basicAuth, "db2"},
		{"db2 in the header", explainTestSearch, withDB("db2"), "db2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			describeTimes := 0
			if tc.deniedIn == "" {
				describeTimes = 1
			}
			p := newExplainProxy(t, describeTimes)
			p.explain = func(ctx context.Context, _ *milvuspb.SearchRequest) (*planparserv2.PlanExplanation, error) {
				assert.Contains(t, ctx.Value(proxy.RBACRoleContextKey), role)
				return p.explanation, nil
			}
			engine := newRESTV2ServerForRBACTest(t, p)
			w, ret := postExplain(t, engine, `{"search": `+tc.search+`}`, tc.edit)
			if tc.deniedIn == "" {
				assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
				assert.Equal(t, merr.Code(nil), ret.Code, ret.Message)
				assert.NotNil(t, p.received)
				return
			}
			assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
			// denied for Search in the selected database, not for the schema lookup
			assert.Contains(t, ret.Message, commonpb.ObjectPrivilege_PrivilegeSearch.String()+": permission deny to "+username+" in the `"+tc.deniedIn+"` database")
			assert.NotContains(t, ret.Message, commonpb.ObjectPrivilege_PrivilegeDescribeCollection.String())
			assert.Nil(t, p.received)

			// the same answer /entities/search gives for the same search
			searchW, searchRet := postTo(t, engine, versionalV2(EntityCategory, SearchAction), tc.search, tc.edit)
			assert.Equal(t, searchW.Code, w.Code)
			assert.Equal(t, searchRet.Code, ret.Code)
			assert.Equal(t, searchRet.Message, ret.Message)
		})
	}
}
