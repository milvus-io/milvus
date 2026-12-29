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
	"context"
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/connection"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/crypto"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type GrpcAccessInfoSuite struct {
	suite.Suite

	username string
	traceID  string
	info     *GrpcAccessInfo
}

func (s *GrpcAccessInfoSuite) SetupSuite() {
	paramtable.Init()
}

func (s *GrpcAccessInfoSuite) SetupTest() {
	s.username = "test-user"
	s.traceID = "test-trace"

	ctx := peer.NewContext(
		context.Background(),
		&peer.Peer{
			Addr: &net.IPAddr{
				IP:   net.IPv4(0, 0, 0, 0),
				Zone: "test",
			},
		})

	md := metadata.Pairs(util.HeaderAuthorize, crypto.Base64Encode("mockUser:mockPass"))
	ctx = metadata.NewIncomingContext(ctx, md)
	serverinfo := &grpc.UnaryServerInfo{
		FullMethod: "test",
	}

	s.info = &GrpcAccessInfo{
		ctx:      ctx,
		grpcInfo: serverinfo,
	}
}

func (s *GrpcAccessInfoSuite) TestMethodName() {
	s.info.grpcInfo.FullMethod = "/milvus.proto.milvus.MilvusService/Search"
	s.Equal("Search", s.info.MethodName())
	s.Equal("Search", s.info.MethodNameForFormatter())
}

func (s *GrpcAccessInfoSuite) TestErrorCode() {
	s.info.resp = &milvuspb.QueryResults{
		Status: merr.Status(nil),
	}
	result := Get(s.info, "$error_code")
	s.Equal(fmt.Sprint(0), result[0])

	s.info.resp = merr.Status(nil)
	result = Get(s.info, "$error_code")
	s.Equal(fmt.Sprint(0), result[0])
}

func (s *GrpcAccessInfoSuite) TestErrorMsg() {
	s.info.resp = &milvuspb.QueryResults{
		Status: merr.Status(merr.ErrChannelLack),
	}
	result := Get(s.info, "$error_msg")
	s.Equal(merr.ErrChannelLack.Error(), result[0])

	s.info.resp = merr.Status(merr.ErrChannelLack)
	result = Get(s.info, "$error_msg")
	s.Equal(merr.ErrChannelLack.Error(), result[0])

	// replace line breaks
	s.info.resp = merr.Status(errors.New("test error. stack: 1:\n 2:\n 3:\n"))
	result = Get(s.info, "$error_msg")
	s.Equal("test error. stack: 1:\\n 2:\\n 3:\\n", result[0])

	s.info.err = status.Errorf(codes.Unavailable, "mock")
	result = Get(s.info, "$error_msg")
	s.Equal("rpc error: code = Unavailable desc = mock", result[0])
}

func (s *GrpcAccessInfoSuite) TestErrorType() {
	s.info.resp = &milvuspb.QueryResults{
		Status: merr.Status(nil),
	}
	result := Get(s.info, "$error_type")
	s.Equal("", result[0])

	s.info.resp = merr.Status(merr.WrapErrAsInputError(merr.ErrParameterInvalid))
	result = Get(s.info, "$error_type")
	s.Equal(merr.InputError.String(), result[0])

	// ErrServiceInternal is a SystemError-typed sentinel.
	// (ErrParameterInvalid was previously SystemError but became InputError after
	// the 02-storage err-std PR; keep this branch on a still-SystemError sentinel
	// so the test still covers the "system_error" classification path.)
	s.info.err = merr.ErrServiceInternal
	result = Get(s.info, "$error_type")
	s.Equal(merr.SystemError.String(), result[0])
}

func (s *GrpcAccessInfoSuite) TestDbName() {
	s.info.req = nil
	result := Get(s.info, "$database_name")
	s.Equal(Unknown, result[0])

	s.info.req = &milvuspb.QueryRequest{
		DbName: "test",
	}
	result = Get(s.info, "$database_name")
	s.Equal("test", result[0])
}

func (s *GrpcAccessInfoSuite) TestCollectionName() {
	s.info.req = nil
	result := Get(s.info, "$collection_name")
	s.Equal(Unknown, result[0])

	// singular collection name
	s.info.req = &milvuspb.QueryRequest{
		CollectionName: "test_collection",
	}
	result = Get(s.info, "$collection_name")
	s.Equal("test_collection", result[0])

	// requests carrying a list of collection names (e.g. Flush) should not be Unknown
	s.info.req = &milvuspb.FlushRequest{
		CollectionNames: []string{"coll_a", "coll_b"},
	}
	result = Get(s.info, "$collection_name")
	s.Equal(fmt.Sprint([]string{"coll_a", "coll_b"}), result[0])
	s.NotEqual(Unknown, result[0])

	// rename logs both the source and target collection
	s.info.req = &milvuspb.RenameCollectionRequest{
		OldName: "old_coll",
		NewName: "new_coll",
	}
	result = Get(s.info, "$collection_name")
	s.Equal("old_coll->new_coll", result[0])

	// batch describe carries a list under the singular-named CollectionName field
	s.info.req = &milvuspb.BatchDescribeCollectionRequest{
		CollectionName: []string{"coll_a", "coll_b"},
	}
	result = Get(s.info, "$collection_name")
	s.Equal(fmt.Sprint([]string{"coll_a", "coll_b"}), result[0])
	s.NotEqual(Unknown, result[0])

	// a batch describe by ID logs the IDs
	s.info.req = &milvuspb.BatchDescribeCollectionRequest{
		CollectionID: []int64{100, 200},
	}
	result = Get(s.info, "$collection_name")
	s.Equal(fmt.Sprint([]int64{100, 200}), result[0])
}

func (s *GrpcAccessInfoSuite) TestSdkInfo() {
	ctx := context.Background()
	clientInfo := &commonpb.ClientInfo{
		SdkType:    "test",
		SdkVersion: "1.0",
	}

	s.info.ctx = ctx
	result := Get(s.info, "$sdk_version")
	s.Equal(Unknown, result[0])

	md := metadata.MD{}
	ctx = metadata.NewIncomingContext(ctx, md)
	s.info.ctx = ctx
	result = Get(s.info, "$sdk_version")
	s.Equal(Unknown, result[0])

	md = metadata.MD{util.HeaderUserAgent: []string{"invalid"}}
	ctx = metadata.NewIncomingContext(ctx, md)
	s.info.ctx = ctx
	result = Get(s.info, "$sdk_version")
	s.Equal(Unknown, result[0])

	md = metadata.MD{util.HeaderUserAgent: []string{"grpc-go.test"}}
	ctx = metadata.NewIncomingContext(ctx, md)
	s.info.ctx = ctx
	result = Get(s.info, "$sdk_version")
	s.Equal("Golang"+"-"+Unknown, result[0])

	s.info.req = &milvuspb.ConnectRequest{
		ClientInfo: clientInfo,
	}
	result = Get(s.info, "$sdk_version")
	s.Equal(clientInfo.SdkType+"-"+clientInfo.SdkVersion, result[0])

	identifier := 11111
	md = metadata.MD{util.IdentifierKey: []string{fmt.Sprint(identifier)}}
	ctx = metadata.NewIncomingContext(ctx, md)
	connection.GetManager().Register(ctx, int64(identifier), clientInfo)

	s.info.ctx = ctx
	result = Get(s.info, "$sdk_version")
	s.Equal(clientInfo.SdkType+"-"+clientInfo.SdkVersion, result[0])
}

func (s *GrpcAccessInfoSuite) TestExpression() {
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

func (s *GrpcAccessInfoSuite) TestOutputFields() {
	result := Get(s.info, "$output_fields")
	s.Equal(Unknown, result[0])

	fields := []string{"pk"}
	s.info.req = &milvuspb.QueryRequest{
		OutputFields: fields,
	}
	result = Get(s.info, "$output_fields")
	s.Equal(fmt.Sprint(fields), result[0])
}

func (s *GrpcAccessInfoSuite) TestPartialUpdate() {
	// non-Upsert request -> NotAny
	s.Equal(NotAny, Get(s.info, "$partial_update")[0])

	s.info.req = &milvuspb.UpsertRequest{PartialUpdate: false}
	s.Equal("false", Get(s.info, "$partial_update")[0])

	s.info.req = &milvuspb.UpsertRequest{PartialUpdate: true}
	s.Equal("true", Get(s.info, "$partial_update")[0])
}

func (s *GrpcAccessInfoSuite) TestConsistencyLevel() {
	result := Get(s.info, "$consistency_level")
	s.Equal(Unknown, result[0])

	s.info.req = &milvuspb.QueryRequest{
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
	}
	result = Get(s.info, "$consistency_level")
	s.Equal(commonpb.ConsistencyLevel_Bounded.String(), result[0])
}

func (s *GrpcAccessInfoSuite) TestClusterPrefix() {
	cluster := "instance-test"
	paramtable.Init()
	ClusterPrefix.Store(cluster)

	result := Get(s.info, "$cluster_prefix")
	s.Equal(cluster, result[0])
}

func (s *GrpcAccessInfoSuite) TestNQ() {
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

func (s *GrpcAccessInfoSuite) TestSearchParams() {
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

func (s *GrpcAccessInfoSuite) TestQueryParams() {
	params := []*commonpb.KeyValuePair{{Key: "test_key", Value: "test_value"}}

	s.Equal(Unknown, Get(s.info, "$query_params")[0])

	s.info.req = &milvuspb.QueryRequest{
		QueryParams: params,
	}

	s.Equal(kvsToString(params), Get(s.info, "$query_params")[0])
}

func (s *GrpcAccessInfoSuite) TestClientRequestTime() {
	result := Get(s.info, "$method_expr")
	s.Equal(Unknown, result[0])

	ctx := metadata.NewIncomingContext(context.Background(), metadata.MD{
		common.ClientRequestMsecKey: []string{strconv.FormatInt(time.Now().UnixMilli(), 10)},
	})
	s.info.ctx = ctx
	s.NotEqual(Unknown, Get(s.info, "$client_request_time")[0])
}

func (s *GrpcAccessInfoSuite) TestTemplateValueLength() {
	// params := []*commonpb.KeyValuePair{{Key: "test_key", Value: "test_value"}}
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

func TestGrpcAccssInfo(t *testing.T) {
	suite.Run(t, new(GrpcAccessInfoSuite))
}
