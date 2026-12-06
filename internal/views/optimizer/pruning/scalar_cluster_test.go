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

package pruning

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func makeRetrieveWithExpr(t *testing.T, expr *planpb.Expr) *internalpb.RetrieveRequest {
	t.Helper()
	node := &planpb.PlanNode{
		Node: &planpb.PlanNode_Query{
			Query: &planpb.QueryPlanNode{
				Predicates: expr,
			},
		},
	}
	raw, err := proto.Marshal(node)
	require.NoError(t, err)
	return &internalpb.RetrieveRequest{SerializedExprPlan: raw}
}

func TestPruneScalarClusterGroups_Int64AndNull(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true, Nullable: true},
		},
	}
	// 3 groups:
	//   G1: (-inf, 100) + contains_null=true
	//   G2: [100, 200)
	//   G3: [200, +inf)
	snap := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:   1,
		Scope:           &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 101},
		Version:         5,
		TopologyVersion: 5,
		DataType:        schemapb.DataType_Int64,
		Spec: &clusteringpb.ClusterStatsSnapshot_Scalar{
			Scalar: &clusteringpb.ScalarClusterSpec{
				Ranges: []*clusteringpb.ScalarGroupRange{
					{GroupId: 1, UpperBound: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 100}}, IncludeUpper: false, ContainsNull: true},
					{GroupId: 2, LowerBound: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 100}}, IncludeLower: true, UpperBound: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 200}}, IncludeUpper: false},
					{GroupId: 3, LowerBound: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 200}}, IncludeLower: true},
				},
			},
		},
	}
	col := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64}

	// ck == 150 -> prunes G1 and G3, keeps G2
	eqExpr := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: col, Op: planpb.OpType_Equal, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 150}},
	}}}
	pruned := PruneScalarClusterGroups(schema, snap, nil, makeRetrieveWithExpr(t, eqExpr))
	require.Equal(t, map[int64]bool{1: true, 3: true}, pruned)

	// ck == 100 (exact split boundary) -> prunes G1 and G3, keeps G2 because G1 is (-inf, 100) and G2 is [100, 200)
	eqBoundary := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: col, Op: planpb.OpType_Equal, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 100}},
	}}}
	require.Equal(t, map[int64]bool{1: true, 3: true}, PruneScalarClusterGroups(schema, snap, nil, makeRetrieveWithExpr(t, eqBoundary)))

	// ck < 100 -> prunes G2 and G3, keeps G1
	ltExpr := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: col, Op: planpb.OpType_LessThan, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 100}},
	}}}
	require.Equal(t, map[int64]bool{2: true, 3: true}, PruneScalarClusterGroups(schema, snap, nil, makeRetrieveWithExpr(t, ltExpr)))

	// ck >= 200 -> prunes G1 and G2, keeps G3
	geExpr := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: col, Op: planpb.OpType_GreaterEqual, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 200}},
	}}}
	require.Equal(t, map[int64]bool{1: true, 2: true}, PruneScalarClusterGroups(schema, snap, nil, makeRetrieveWithExpr(t, geExpr)))

	// 120 <= ck < 180 (BinaryRangeExpr) -> prunes G1 and G3, keeps G2
	betweenExpr := &planpb.Expr{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{
		ColumnInfo:     col,
		LowerInclusive: true,
		UpperInclusive: false,
		LowerValue:     &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 120}},
		UpperValue:     &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 180}},
	}}}
	require.Equal(t, map[int64]bool{1: true, 3: true}, PruneScalarClusterGroups(schema, snap, nil, makeRetrieveWithExpr(t, betweenExpr)))

	// ck IN [50, 250] -> prunes G2, keeps G1 and G3
	inExpr := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{
		ColumnInfo: col,
		Values: []*planpb.GenericValue{
			{Val: &planpb.GenericValue_Int64Val{Int64Val: 50}},
			{Val: &planpb.GenericValue_Int64Val{Int64Val: 250}},
		},
	}}}
	require.Equal(t, map[int64]bool{2: true}, PruneScalarClusterGroups(schema, snap, nil, makeRetrieveWithExpr(t, inExpr)))

	// ck IS NULL -> prunes G2 and G3, keeps ONLY G1 (contains_null=true)
	isNullExpr := &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{
		ColumnInfo: col, Op: planpb.NullExpr_IsNull,
	}}}
	require.Equal(t, map[int64]bool{2: true, 3: true}, PruneScalarClusterGroups(schema, snap, nil, makeRetrieveWithExpr(t, isNullExpr)))

	// ck IS NOT NULL -> conservative, prunes nothing
	isNotNullExpr := &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{
		ColumnInfo: col, Op: planpb.NullExpr_IsNotNull,
	}}}
	require.Empty(t, PruneScalarClusterGroups(schema, snap, nil, makeRetrieveWithExpr(t, isNotNullExpr)))
}
