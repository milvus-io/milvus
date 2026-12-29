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

package proxy

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestQueryContextContract(t *testing.T) {
	s, err := schemautil.NewSchemaInfo(&schemapb.CollectionSchema{Name: "events", Fields: []*schemapb.FieldSchema{
		{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "topic", DataType: schemapb.DataType_VarChar},
		{FieldID: 102, Name: "ts", DataType: schemapb.DataType_Int64},
	}})
	require.NoError(t, err)
	req := &milvuspb.QueryContextRequest{CollectionName: "events", AnchorIds: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 1}}}}, AllowUnfiltered: true, ConsistencyLevel: commonpb.ConsistencyLevel_Strong.Enum(), PartitionBy: []string{"topic"}, OrderBy: []*milvuspb.ContextOrderKey{{Field: "ts"}, {Field: "id"}}, Before: 2, After: 2, OutputFields: []string{"id"}}
	ext, err := funcutil.GetPrivilegeExtObj(req)
	require.NoError(t, err)
	require.Equal(t, commonpb.ObjectPrivilege_PrivilegeQuery, ext.ObjectPrivilege)
	require.EqualValues(t, 3, ext.ObjectNameIndex)
	require.IsType(t, &milvuspb.QueryContextResults{}, GetFailedResponse(req, errors.New("throttled")))
	p, err := contextPlan(req, s)
	require.NoError(t, err)
	// Repeated IDs still consume one logical expansion budget per slot.
	full := proto.Clone(req).(*milvuspb.QueryContextRequest)
	full.AnchorIds.GetIntId().Data = make([]int64, 64)
	full.Before, full.After = 32, 32
	_, err = contextPlan(full, s)
	require.NoError(t, err)
	full.AnchorIds.GetIntId().Data = append(full.AnchorIds.GetIntId().Data, 0)
	_, err = contextPlan(full, s)
	require.ErrorIs(t, err, neighbors.ErrLimit)
	full.AnchorIds.GetIntId().Data = make([]int64, 100)
	full.Before, full.After = 32, 8
	_, err = contextPlan(full, s)
	require.NoError(t, err)
	full.Before = 33
	_, err = contextPlan(full, s)
	require.ErrorIs(t, err, neighbors.ErrLimit)
	denied := errors.New("denied")
	r := neighborReader{authorize: func(ctx context.Context, _ any) (context.Context, error) { return ctx, denied }}
	res, err := contextResponse(t.Context(), r, p, req.AnchorIds, req.AnchorIds.GetIntId().Data)
	require.ErrorIs(t, err, denied)
	require.Nil(t, res)
	for name, change := range map[string]func(*milvuspb.QueryContextRequest){
		"missing consistency": func(q *milvuspb.QueryContextRequest) { q.ConsistencyLevel = nil },
		"eventual": func(q *milvuspb.QueryContextRequest) {
			q.ConsistencyLevel = commonpb.ConsistencyLevel_Eventually.Enum()
		},
		"conflicting scope": func(q *milvuspb.QueryContextRequest) { q.ScopeFilter = "id > 1" },
		"reserved range binding": func(q *milvuspb.QueryContextRequest) {
			q.AllowUnfiltered = false
			q.ScopeFilter = "id > {neighbor_ts}"
			q.ExprTemplateValues = map[string]*schemapb.TemplateValue{"neighbor_ts": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 1}}}
		},
		"implicit all": func(q *milvuspb.QueryContextRequest) { q.AllowUnfiltered = false },
		"wrong key type": func(q *milvuspb.QueryContextRequest) {
			q.AnchorIds = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{}}}
		},
		"negative":     func(q *milvuspb.QueryContextRequest) { q.After = -1 },
		"excess slots": func(q *milvuspb.QueryContextRequest) { q.AnchorIds.GetIntId().Data = make([]int64, 101) },
		"occurrences": func(q *milvuspb.QueryContextRequest) {
			q.AnchorIds.GetIntId().Data = make([]int64, 100)
			q.Before = 32
			q.After = 32
		},
		"pk direction":    func(q *milvuspb.QueryContextRequest) { q.OrderBy[1].Descending = true },
		"duplicate group": func(q *milvuspb.QueryContextRequest) { q.PartitionBy = []string{"topic", "topic"} },
		"system group":    func(q *milvuspb.QueryContextRequest) { q.PartitionBy = []string{"Timestamp"} },
		"system order":    func(q *milvuspb.QueryContextRequest) { q.OrderBy[0].Field = "Timestamp" },
		"system output":   func(q *milvuspb.QueryContextRequest) { q.OutputFields = []string{"Timestamp"} },
		"unknown output":  func(q *milvuspb.QueryContextRequest) { q.OutputFields = []string{"bad"} },
		"reserved": func(q *milvuspb.QueryContextRequest) {
			q.AllowUnfiltered = false
			q.ScopeFilter = "id > {neighborIDs}"
			q.ExprTemplateValues = map[string]*schemapb.TemplateValue{"neighborIDs": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 1}}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			q := proto.Clone(req).(*milvuspb.QueryContextRequest)
			change(q)
			_, err := contextPlan(q, s)
			require.Error(t, err)
		})
	}
}

func TestQueryContextByteLimit(t *testing.T) {
	p, data := neighborFixture()
	anchors := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 1, 999}}}}
	r := fixtureReader(t, p, data)
	query := func() (*milvuspb.QueryContextResults, error) {
		return contextResponse(t.Context(), r, p, anchors, anchors.GetIntId().Data)
	}
	out, err := query()
	require.NoError(t, err)
	require.NoError(t, merr.Error(out.Status))
	require.Len(t, out.Windows, 3)
	require.True(t, proto.Equal(out.Windows[0], out.Windows[1]))
	require.False(t, out.Windows[2].Found)
	// A long collection name only appears in the internal projection.
	// It must not affect the public response budget.
	p.collection = strings.Repeat("x", 200)
	r = fixtureReader(t, p, data)
	p.limits.MaxBytes = proto.Size(out)
	_, err = query()
	require.NoError(t, err)
	p.limits.MaxBytes--
	out, err = query()
	require.Error(t, err)
	require.Nil(t, out)
}

func TestQueryContextCollectionPrivilege(t *testing.T) {
	key := Params.CommonCfg.AuthorizationEnabled.Key
	old := Params.CommonCfg.AuthorizationEnabled.GetValue()
	require.NoError(t, Params.Save(key, "true"))
	t.Cleanup(func() { Params.Save(key, old) })
	client := &MockMixCoordClientInterface{}
	client.listPolicy = func(context.Context, *internalpb.ListPolicyRequest) (*internalpb.ListPolicyResponse, error) {
		return &internalpb.ListPolicyResponse{
			Status:      merr.Success(),
			PolicyInfos: []string{funcutil.PolicyForPrivilege("trace_reader", commonpb.ObjectType_Collection.String(), "events", commonpb.ObjectPrivilege_PrivilegeQuery.String(), "traces")},
			UserRoles:   []string{funcutil.EncodeUserRoleCache("reader", "trace_reader")},
		}, nil
	}
	cache, err := initMetaCache(t.Context(), client)
	require.NoError(t, err)
	check := PrivilegeInterceptorWithMetaCache(func() Cache { return cache })
	for _, tc := range []struct {
		user, db, collection string
		allowed              bool
	}{
		{"reader", "traces", "events", true},
		{"reader", "default", "events", false},
		{"reader", "traces", "private", false},
		{"outsider", "traces", "events", false},
	} {
		ctx := GetContext(t.Context(), tc.user+":pwd")
		for _, req := range []any{
			&milvuspb.QueryContextRequest{DbName: tc.db, CollectionName: tc.collection, AllowUnfiltered: true},
			&milvuspb.QueryRequest{DbName: tc.db, CollectionName: tc.collection},
		} {
			_, err := check(ctx, req)
			require.Equal(t, tc.allowed, err == nil, "%+v %T: %v", tc, req, err)
		}
	}
}

func TestQueryContextFailureAtomicity(t *testing.T) {
	for _, phase := range []string{"snapshot", "revoked", "fetch", "canceled", "budget"} {
		t.Run(phase, func(t *testing.T) {
			p, data := neighborFixture()
			r := fixtureReader(t, p, data)
			ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fail := errors.New(phase)
			want, reads := fail, 0
			switch phase {
			case "snapshot":
				r.snapshot = func(context.Context) (uint64, error) { return 0, fail }
			case "revoked":
				reads = 3
				r.authorize = func(ctx context.Context, req any) (context.Context, error) {
					q := req.(*milvuspb.QueryRequest)
					if q.GuaranteeTimestamp != 0 && slices.Contains(q.OutputFields, "text") {
						return ctx, fail
					}
					return ctx, nil
				}
			case "fetch":
				reads = 4
			case "canceled":
				want = context.Canceled
				r.snapshot = func(context.Context) (uint64, error) { cancel(); return data.SessionTs, nil }
			case "budget":
				p.limits.MaxCandidates = 1
				want, reads = neighbors.ErrLimit, 3
			}
			query := r.query
			calls := 0
			r.query = func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
				calls++
				if phase == "fetch" && calls == 4 {
					return data, fail
				}
				return query(ctx, q)
			}
			out, err := contextResponse(ctx, r, p, ids, ids.GetIntId().Data)
			require.ErrorIs(t, err, want)
			require.Nil(t, out)
			require.Equal(t, reads, calls)
		})
	}
}
