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

package info

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type RestfulAccessInfoSuite struct {
	suite.Suite

	username string
	traceID  string
	ctx      *gin.Context
	info     *RestfulInfo
}

func (s *RestfulAccessInfoSuite) SetupSuite() {
	paramtable.Init()
}

func (s *RestfulAccessInfoSuite) SetupTest() {
	s.username = "test-user"
	s.traceID = "test-trace"
	s.ctx = &gin.Context{}
	s.ctx.Keys = make(map[any]any)
	s.info = &RestfulInfo{ctx: s.ctx}
	s.info.SetParams(
		&gin.LogFormatterParams{
			Keys: make(map[any]any),
		})
}

func (s *RestfulAccessInfoSuite) TestTimeCost() {
	s.info.params.Latency = time.Second
	result := Get(s.info, "$time_cost")
	s.Equal(fmt.Sprint(time.Second), result[0])
}

func (s *RestfulAccessInfoSuite) TestTimeNow() {
	result := Get(s.info, "$time_now")
	s.NotEqual(Unknown, result[0])
}

func (s *RestfulAccessInfoSuite) TestTimeStart() {
	result := Get(s.info, "$time_start")
	s.Equal(Unknown, result[0])

	s.info.start = time.Now()
	result = Get(s.info, "$time_start")
	s.Equal(s.info.start.Format(timeFormat), result[0])
}

func (s *RestfulAccessInfoSuite) TestTimeEnd() {
	s.info.params.TimeStamp = time.Now()
	result := Get(s.info, "$time_end")
	s.Equal(s.info.params.TimeStamp.Format(timeFormat), result[0])
}

func (s *RestfulAccessInfoSuite) TestMethodName() {
	req, err := http.NewRequest(http.MethodPost, "/restful/test?cluster_id=123", nil)
	s.NoError(err)
	s.ctx.Request = req
	s.info.params.Path = req.URL.RequestURI()
	result := Get(s.info, "$method_name")
	s.Equal(s.info.params.Path, result[0])
	s.Equal("/restful/test", s.info.MethodNameForFormatter())
}

func (s *RestfulAccessInfoSuite) TestAddress() {
	s.info.params.ClientIP = "127.0.0.1"
	result := Get(s.info, "$user_addr")
	s.Equal(s.info.params.ClientIP, result[0])
}

func (s *RestfulAccessInfoSuite) TestTraceID() {
	result := Get(s.info, "$trace_id")
	s.Equal(Unknown, result[0])

	s.ctx.Set("traceID", "testtrace")
	result = Get(s.info, "$trace_id")
	s.Equal("testtrace", result[0])
}

func (s *RestfulAccessInfoSuite) TestStatus() {
	s.info.params.StatusCode = http.StatusBadRequest
	result := Get(s.info, "$method_status")
	s.Equal("HttpError400", result[0])

	s.info.params.StatusCode = http.StatusOK
	s.ctx.Set(ContextReturnCode, merr.Code(merr.ErrChannelLack))
	result = Get(s.info, "$method_status")
	s.Equal("Failed", result[0])

	s.info.params.StatusCode = http.StatusOK
	s.ctx.Set(ContextReturnCode, merr.Code(nil))
	result = Get(s.info, "$method_status")
	s.Equal("Successful", result[0])
}

func (s *RestfulAccessInfoSuite) TestErrorCode() {
	result := Get(s.info, "$error_code")
	s.Equal(Unknown, result[0])

	s.ctx.Set(ContextReturnCode, 200)
	result = Get(s.info, "$error_code")
	s.Equal(fmt.Sprint(200), result[0])
}

func (s *RestfulAccessInfoSuite) TestErrorMsg() {
	s.ctx.Set(ContextReturnMessage, merr.ErrChannelLack.Error())
	result := Get(s.info, "$error_msg")
	s.Equal(merr.ErrChannelLack.Error(), result[0])

	s.ctx.Set(ContextReturnMessage, "test error. stack: 1:\n 2:\n 3:\n")
	result = Get(s.info, "$error_msg")
	s.Equal("test error. stack: 1:\\n 2:\\n 3:\\n", result[0])
}

func (s *RestfulAccessInfoSuite) TestDbName() {
	result := Get(s.info, "$database_name")
	s.Equal(Unknown, result[0])

	req := &milvuspb.QueryRequest{
		DbName: "test",
	}
	s.info.req = req
	result = Get(s.info, "$database_name")
	s.Equal("test", result[0])
}

func (s *RestfulAccessInfoSuite) TestClientRequestTime() {
	// no request / header -> Unknown, consistent with the gRPC access log
	result := Get(s.info, "$client_request_time")
	s.Equal(Unknown, result[0])

	req, err := http.NewRequest(http.MethodPost, "/", nil)
	s.NoError(err)
	s.ctx.Request = req

	// missing header -> Unknown
	result = Get(s.info, "$client_request_time")
	s.Equal(Unknown, result[0])

	// header present -> formatted client time
	ts := time.Now().UnixMilli()
	req.Header.Set(common.ClientRequestMsecKey, fmt.Sprint(ts))
	result = Get(s.info, "$client_request_time")
	s.Equal(time.UnixMilli(ts).Format(timeFormat), result[0])
}

func (s *RestfulAccessInfoSuite) TestCollectionName() {
	result := Get(s.info, "$collection_name")
	s.Equal(Unknown, result[0])

	// singular collection name
	s.info.req = &milvuspb.QueryRequest{CollectionName: "test_collection"}
	result = Get(s.info, "$collection_name")
	s.Equal("test_collection", result[0])

	// requests carrying a list of collection names (e.g. Flush)
	s.info.req = &milvuspb.FlushRequest{CollectionNames: []string{"coll_a", "coll_b"}}
	result = Get(s.info, "$collection_name")
	s.Equal(fmt.Sprint([]string{"coll_a", "coll_b"}), result[0])

	// REST v2 rename builds a RenameCollectionRequest; log both source and target
	s.info.req = &milvuspb.RenameCollectionRequest{OldName: "old_coll", NewName: "new_coll"}
	result = Get(s.info, "$collection_name")
	s.Equal("old_coll->new_coll", result[0])

	// batch describe logs the names, or the IDs when described by ID
	s.info.req = &milvuspb.BatchDescribeCollectionRequest{CollectionName: []string{"coll_a", "coll_b"}}
	result = Get(s.info, "$collection_name")
	s.Equal(fmt.Sprint([]string{"coll_a", "coll_b"}), result[0])

	s.info.req = &milvuspb.BatchDescribeCollectionRequest{CollectionID: []int64{100, 200}}
	result = Get(s.info, "$collection_name")
	s.Equal(fmt.Sprint([]int64{100, 200}), result[0])
}

func (s *RestfulAccessInfoSuite) TestSdkInfo() {
	result := Get(s.info, "$sdk_version")
	s.Equal("Restful", result[0])
}

func (s *RestfulAccessInfoSuite) TestExpression() {
	result := Get(s.info, "$method_expr")
	s.Equal(Unknown, result[0])

	testExpr := "test"
	s.info.req = &milvuspb.QueryRequest{
		Expr: testExpr,
	}
	result = Get(s.info, "$method_expr")
	s.Equal(testExpr, result[0])

	s.info.req = &milvuspb.SearchRequest{
		Dsl: testExpr,
	}
	result = Get(s.info, "$method_expr")
	s.Equal(testExpr, result[0])
}

func (s *RestfulAccessInfoSuite) TestOutputFields() {
	result := Get(s.info, "$output_fields")
	s.Equal(Unknown, result[0])

	fields := []string{"pk"}
	s.ctx.Set(ContextRequest, &milvuspb.QueryRequest{
		OutputFields: fields,
	})
	s.info.InitReq()
	result = Get(s.info, "$output_fields")
	s.Equal(fmt.Sprint(fields), result[0])
}

func (s *RestfulAccessInfoSuite) TestPartialUpdate() {
	// non-Upsert request -> NotAny
	s.Equal(NotAny, Get(s.info, "$partial_update")[0])

	s.ctx.Set(ContextRequest, &milvuspb.UpsertRequest{PartialUpdate: false})
	s.info.InitReq()
	s.Equal("false", Get(s.info, "$partial_update")[0])

	s.ctx.Set(ContextRequest, &milvuspb.UpsertRequest{PartialUpdate: true})
	s.info.InitReq()
	s.Equal("true", Get(s.info, "$partial_update")[0])
}

func (s *RestfulAccessInfoSuite) TestConsistencyLevel() {
	result := Get(s.info, "$consistency_level")
	s.Equal(Unknown, result[0])

	s.ctx.Set(ContextRequest, &milvuspb.QueryRequest{
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
	})
	s.info.InitReq()
	result = Get(s.info, "$consistency_level")
	s.Equal(commonpb.ConsistencyLevel_Bounded.String(), result[0])

	s.ctx.Set(ContextRequest, &milvuspb.QueryRequest{ConsistencyLevel: -1})
	s.info.InitReq()
	s.Equal(Unknown, Get(s.info, "$consistency_level")[0])

	s.info.SetActualConsistencyLevel(commonpb.ConsistencyLevel_Strong)
	s.Equal("Strong", Get(s.info, "$consistency_level")[0])
}

func (s *RestfulAccessInfoSuite) TestClusterPrefix() {
	cluster := "instance-test"
	paramtable.Init()
	ClusterPrefix.Store(cluster)

	result := Get(s.info, "$cluster_prefix")
	s.Equal(cluster, result[0])
}

func (s *RestfulAccessInfoSuite) TestNQ() {
	nq := int64(10)
	s.Equal(Unknown, Get(s.info, "$nq")[0])

	s.info.req = &milvuspb.SearchRequest{
		Nq: nq,
	}
	s.Equal(fmt.Sprintf("%d", nq), Get(s.info, "$nq")[0])

	s.info.req = &milvuspb.HybridSearchRequest{
		Requests: []*milvuspb.SearchRequest{{
			Nq: nq,
		}, {
			Nq: nq,
		}},
	}
	s.Equal("[\"10\", \"10\"]", Get(s.info, "$nq")[0])

	// A request that does not declare nq is counted by what it carries, so the
	// line of a request refused before the search task still shows its rows.
	group, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{
		{Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{{0, 0, 0, 0}, {0, 0, 0, 0}, {0, 0, 0, 0}}},
	}})
	s.Require().NoError(err)
	s.info.req = &milvuspb.SearchRequest{SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: group}}
	s.Equal("3", Get(s.info, "$nq")[0])

	s.info.req = &milvuspb.HybridSearchRequest{
		Requests: []*milvuspb.SearchRequest{{SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: group}}, {Nq: nq}},
	}
	s.Equal("[\"3\", \"10\"]", Get(s.info, "$nq")[0])
}

func (s *RestfulAccessInfoSuite) TestSearchParams() {
	params := []*commonpb.KeyValuePair{{Key: "test_key", Value: "test_value"}}

	s.Equal(Unknown, Get(s.info, "$search_params")[0])

	s.info.req = &milvuspb.SearchRequest{
		SearchParams: params,
	}

	s.Equal(kvsToString(params), Get(s.info, "$search_params")[0])

	s.info.req = &milvuspb.HybridSearchRequest{
		Requests: []*milvuspb.SearchRequest{{SearchParams: params}, {SearchParams: params}},
	}

	s.Equal(listToString([]string{kvsToString(params), kvsToString(params)}), Get(s.info, "$search_params")[0])
}

func (s *RestfulAccessInfoSuite) TestQueryParams() {
	params := []*commonpb.KeyValuePair{{Key: "test_key", Value: "test_value"}}

	s.Equal(Unknown, Get(s.info, "$query_params")[0])

	s.info.req = &milvuspb.QueryRequest{
		QueryParams: params,
	}

	s.Equal(kvsToString(params), Get(s.info, "$query_params")[0])
}

func (s *RestfulAccessInfoSuite) TestTemplateValueLength() {
	exprTemplValues := map[string]*schemapb.TemplateValue{
		"store_id": {
			Val: &schemapb.TemplateValue_ArrayVal{
				ArrayVal: &schemapb.TemplateArrayValue{
					Data: &schemapb.TemplateArrayValue_LongData{
						LongData: &schemapb.LongArray{
							Data: []int64{0, 1},
						},
					},
				},
			},
		},
	}

	s.info.req = &milvuspb.SearchRequest{
		Dsl:                "store_id in {store_id}",
		ExprTemplateValues: exprTemplValues,
	}

	s.Equal(`map[store_id:2]`, Get(s.info, "$template_value_length")[0])
}

func TestRestfulAccessInfo(t *testing.T) {
	suite.Run(t, new(RestfulAccessInfoSuite))
}
