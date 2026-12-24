// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rbac

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/crypto"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/tests/integration"
)

func (s *RBACBasicTestSuite) TestQueryContext() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	root := GetContext(ctx, defaultAuth)
	user := GetContext(ctx, "context_user:context_password")
	c := s.Cluster.MilvusClient
	const name = "context_events"
	const pk = integration.Int64Field
	role := &milvuspb.RoleEntity{Name: "context_reader"}
	must := func(res *commonpb.Status, err error) { s.Require().NoError(merr.CheckRPCCall(res, err)) }
	schema := integration.ConstructSchema(name, 16, false)
	for _, field := range []string{"topic", "seq"} {
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{Name: field, DataType: schemapb.DataType_Int64})
	}
	wire, err := proto.Marshal(schema)
	s.Require().NoError(err)
	must(c.CreateCollection(root, &milvuspb.CreateCollectionRequest{CollectionName: name, Schema: wire}))
	must(c.CreateRole(root, &milvuspb.CreateRoleRequest{Entity: role}))
	must(c.CreateCredential(root, &milvuspb.CreateCredentialRequest{Username: "context_user", Password: crypto.Base64Encode("context_password")}))
	must(c.OperateUserRole(root, &milvuspb.OperateUserRoleRequest{Username: "context_user", RoleName: role.Name, Type: milvuspb.OperateUserRoleType_AddUserToRole}))
	change := func(op milvuspb.OperatePrivilegeType) {
		must(c.OperatePrivilegeV2(root, &milvuspb.OperatePrivilegeV2Request{
			Role: role, Type: op, DbName: "default", CollectionName: name,
			Grantor: &milvuspb.GrantorEntity{User: &milvuspb.UserEntity{Name: util.UserRoot}, Privilege: &milvuspb.PrivilegeEntity{Name: "Query"}},
		}))
	}
	req := &milvuspb.QueryContextRequest{
		CollectionName: name, ConsistencyLevel: commonpb.ConsistencyLevel_Strong.Enum(), AllowUnfiltered: true,
		AnchorIds:   &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{}}},
		PartitionBy: []string{"topic"}, OrderBy: []*milvuspb.ContextOrderKey{{Field: "seq"}, {Field: pk}}, Before: 1, After: 1, OutputFields: []string{pk},
	}
	denied := func() {
		res, err := c.QueryContext(user, req)
		s.Require().Equal(codes.PermissionDenied, status.Code(err), "%v %v", res, err)
		s.Require().Nil(res)
	}
	denied()
	change(milvuspb.OperatePrivilegeType_Grant)
	empty, err := c.QueryContext(user, req)
	s.Require().NoError(merr.CheckRPCCall(empty, err))
	s.Require().Empty(empty.Windows)
	topic := integration.NewInt64FieldDataWithStart("topic", 3, 0)
	topic.GetScalars().GetLongData().Data = []int64{1, 1, 1}
	inserted, err := c.Insert(root, &milvuspb.InsertRequest{
		CollectionName: name, NumRows: 3, HashKeys: integration.GenerateHashKeys(3),
		FieldsData: []*schemapb.FieldData{integration.NewInt64FieldDataWithStart(pk, 3, 1), topic, integration.NewInt64FieldDataWithStart("seq", 3, 1), integration.NewFloatVectorFieldData(integration.FloatVecField, 3, 16)},
	})
	s.Require().NoError(merr.CheckRPCCall(inserted, err))
	must(c.CreateIndex(root, &milvuspb.CreateIndexRequest{CollectionName: name, FieldName: integration.FloatVecField, IndexName: "_default", ExtraParams: integration.ConstructIndexParam(16, integration.IndexFaissIvfFlat, metric.IP)}))
	s.WaitForIndexBuilt(root, name, integration.FloatVecField)
	must(c.LoadCollection(root, &milvuspb.LoadCollectionRequest{CollectionName: name}))
	s.WaitForLoad(root, name)
	// Row 2 would be the nearest neighbor on both sides without the scope.
	req.AnchorIds.GetIntId().Data = []int64{1, 2, 3}
	req.AllowUnfiltered = false
	req.ScopeFilter = pk + " != 2"
	res, err := c.QueryContext(user, req)
	s.Require().NoError(merr.CheckRPCCall(res, err))
	s.Require().Len(res.Windows, 3)
	s.Require().False(res.Windows[1].Found)
	s.Require().Empty(res.Windows[1].Before)
	s.Require().Empty(res.Windows[1].After)
	s.Require().Len(res.FieldsData, 1)
	values := res.FieldsData[0].GetScalars().GetLongData().Data
	s.Require().ElementsMatch([]int64{1, 3}, values)
	s.Require().Len(res.Windows[0].After, 1)
	s.Require().Len(res.Windows[2].Before, 1)
	s.Require().EqualValues(3, values[res.Windows[0].After[0]])
	s.Require().EqualValues(1, values[res.Windows[2].Before[0]])
	change(milvuspb.OperatePrivilegeType_Revoke)
	denied()
}
