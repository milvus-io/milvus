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
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func marshalRetrievePlan(t *testing.T, expr *planpb.Expr) *internalpb.RetrieveRequest {
	t.Helper()
	b, err := proto.Marshal(&planpb.PlanNode{
		Node: &planpb.PlanNode_Query{
			Query: &planpb.QueryPlanNode{Predicates: expr},
		},
	})
	require.NoError(t, err)
	return &internalpb.RetrieveRequest{SerializedExprPlan: b}
}

func marshalSearchFilterPlan(t *testing.T, expr *planpb.Expr) *internalpb.SearchRequest {
	t.Helper()
	b, err := proto.Marshal(&planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				FieldId:    100,
				Predicates: expr,
				QueryInfo:  &planpb.QueryInfo{Topk: 10, MetricType: "L2"},
			},
		},
	})
	require.NoError(t, err)
	return &internalpb.SearchRequest{SerializedExprPlan: b}
}

func PruneScalarClusterGroups(
	schema *schemapb.CollectionSchema,
	snapshot *clusteringpb.ClusterStatsSnapshot,
	search *internalpb.SearchRequest,
	retrieve *internalpb.RetrieveRequest,
) map[int64]bool {
	var planBytes []byte
	if search != nil {
		planBytes = search.GetSerializedExprPlan()
	} else if retrieve != nil {
		planBytes = retrieve.GetSerializedExprPlan()
	}
	if len(planBytes) == 0 {
		return nil
	}
	plan := &planpb.PlanNode{}
	if proto.Unmarshal(planBytes, plan) != nil {
		return nil
	}
	return PruneScalarClusterGroupsWithPlan(schema, snapshot, plan)
}

func TestPruneScalarClusterGroupsActiveAndDrainingAndNulls(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int64, IsClusteringKey: true, Nullable: true},
			{FieldID: 102, Name: "other", DataType: schemapb.DataType_Int64},
		},
	}
	i64 := func(v int64) *schemapb.ValueField {
		return &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: v}}
	}
	gv64 := func(v int64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: v}}
	}
	col := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64}

	// Active groups (10, 11, 12) store ranges in Scalar.Ranges (with GroupState.ScalarRange purposely nil on active
	// groups to verify active ranges are indexed from Scalar.Ranges!), pure-NULL group 8 stores
	// is_null_group=true, while draining parent group 9 (disable_version=2)
	// stores its frozen range [0, 100) on GroupState.
	snap := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "v1", FieldId: 101},
		Version:        2,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Int64,
		Groups: []*clusteringpb.GroupState{
			{GroupId: 8, IsNullGroup: true},
			{
				GroupId: 9, DisableVersion: 2,
				CrossGroupRatio: 1.0, CrossClusterRatio: 1.0,
				ScalarRange: &clusteringpb.ScalarGroupRange{
					GroupId: 9, LowerBound: i64(0), UpperBound: i64(100), IncludeLower: true, IncludeUpper: false,
				},
			},
			{GroupId: 10},
			{GroupId: 11, FromGroupIds: []int64{9}},
			{GroupId: 12, FromGroupIds: []int64{9}},
		},
		Spec: &clusteringpb.ClusterStatsSnapshot_Scalar{
			Scalar: &clusteringpb.ScalarClusterSpec{
				Ranges: []*clusteringpb.ScalarGroupRange{
					{GroupId: 10, UpperBound: i64(0), IncludeUpper: false},
					{GroupId: 11, LowerBound: i64(0), UpperBound: i64(50), IncludeLower: true, IncludeUpper: false},
					{GroupId: 12, LowerBound: i64(50), IncludeLower: true},
				},
			},
		},
	}

	// 1. age == 25 -> keeps draining parent 9 ([0, 100)) and active child 11 ([0, 50)); prunes special 8, 10 and 12!
	pruned := PruneScalarClusterGroups(schema, snap, nil, marshalRetrievePlan(t, &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: col, Op: planpb.OpType_Equal, Value: gv64(25),
		}},
	}))
	require.Equal(t, map[int64]bool{8: true, 10: true, 12: true}, pruned)

	// 2. age < -5 -> keeps only active group 10 ((-inf, 0)); prunes special 8, draining 9, active 11, and active 12!
	pruned = PruneScalarClusterGroups(schema, snap, nil, marshalRetrievePlan(t, &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: col, Op: planpb.OpType_LessThan, Value: gv64(-5),
		}},
	}))
	require.Equal(t, map[int64]bool{8: true, 9: true, 11: true, 12: true}, pruned)

	// 3. age >= 100 -> draining 9 is [0, 100) exclusive upper bound, so 100 is outside 9! Keeps only 12 ([50, +inf))!
	pruned = PruneScalarClusterGroups(schema, snap, nil, marshalRetrievePlan(t, &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: col, Op: planpb.OpType_GreaterEqual, Value: gv64(100),
		}},
	}))
	require.Equal(t, map[int64]bool{8: true, 9: true, 10: true, 11: true}, pruned)

	// 4. age IS NULL -> keeps ONLY dedicated pure-NULL special group 8; prunes 9, 10, 11 & 12.
	pruned = PruneScalarClusterGroups(schema, snap, nil, marshalRetrievePlan(t, &planpb.Expr{
		Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{
			ColumnInfo: col, Op: planpb.NullExpr_IsNull,
		}},
	}))
	require.Equal(t, map[int64]bool{9: true, 10: true, 11: true, 12: true}, pruned)

	// 5. age IS NOT NULL on Scalar prunes dedicated pure-NULL special group 8 while keeping all range groups.
	pruned = PruneScalarClusterGroups(schema, snap, nil, marshalRetrievePlan(t, &planpb.Expr{
		Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{
			ColumnInfo: col, Op: planpb.NullExpr_IsNotNull,
		}},
	}))
	require.Equal(t, map[int64]bool{8: true}, pruned)

	// 6. Compound AND with non-clustering predicate (age == 25 AND other > 0) still prunes 8, 10 & 12,
	//    while OR with non-clustering predicate (age == 25 OR other > 0) retains all groups (Fail-Open).
	eq25 := &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: col, Op: planpb.OpType_Equal, Value: gv64(25),
		}},
	}
	otherPred := &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: &planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_Int64},
			Op:         planpb.OpType_GreaterThan,
			Value:      gv64(0),
		}},
	}
	pruned = PruneScalarClusterGroups(schema, snap, marshalSearchFilterPlan(t, &planpb.Expr{
		Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
			Op: planpb.BinaryExpr_LogicalAnd, Left: eq25, Right: otherPred,
		}},
	}), nil)
	require.Equal(t, map[int64]bool{8: true, 10: true, 12: true}, pruned)

	pruned = PruneScalarClusterGroups(schema, snap, marshalSearchFilterPlan(t, &planpb.Expr{
		Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
			Op: planpb.BinaryExpr_LogicalOr, Left: eq25, Right: otherPred,
		}},
	}), nil)
	require.Empty(t, pruned)
}

func TestPruneScalarClusterGroupsBoolEqualNotEqualAndColumnExpr(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 201, Name: "flag", DataType: schemapb.DataType_Bool, IsClusteringKey: true, Nullable: true},
		},
	}
	groups, ranges, err := clusterutil.BuildInitialScalarGroupsFromSamples(
		schemapb.DataType_Bool, []any{false, true}, 2, 30, true,
	)
	require.NoError(t, err)
	require.Len(t, ranges, 2) // group 30: pure-NULL special; group 31: (-inf, true) = {false}; group 32: [true, +inf) = {true}

	snap := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "v1", FieldId: 201},
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Bool,
		Groups:         groups,
		Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: ranges}},
	}
	col := &planpb.ColumnInfo{FieldId: 201, DataType: schemapb.DataType_Bool}
	boolVal := func(v bool) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: v}}
	}

	// flag == true -> prunes special group 30 (NULL) and group 31 (false)
	require.Equal(t, map[int64]bool{30: true, 31: true}, PruneScalarClusterGroups(schema, snap, nil, marshalRetrievePlan(t, &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: col, Op: planpb.OpType_Equal, Value: boolVal(true),
		}},
	})))

	// flag != true -> equivalent to flag == false -> prunes special group 30 (NULL) and group 32 (true)
	require.Equal(t, map[int64]bool{30: true, 32: true}, PruneScalarClusterGroups(schema, snap, nil, marshalRetrievePlan(t, &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: col, Op: planpb.OpType_NotEqual, Value: boolVal(true),
		}},
	})))

	// Bare ColumnExpr (`WHERE flag`) and `WHERE NOT flag`
	require.Equal(t, map[int64]bool{30: true, 31: true}, PruneScalarClusterGroups(schema, snap, nil, marshalRetrievePlan(t, &planpb.Expr{
		Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: col}},
	})))
	require.Equal(t, map[int64]bool{30: true, 32: true}, PruneScalarClusterGroups(schema, snap, nil, marshalRetrievePlan(t, &planpb.Expr{
		Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{
			Op:    planpb.UnaryExpr_Not,
			Child: &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: col}}},
		}},
	})))
}

func TestPruneScalarClusterGroupsVectorNullAndAllScalarTypesAndSwitch(t *testing.T) {
	paramtable.Init()

	// Vector IS NULL & IS NOT NULL
	vecSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 301, Name: "vec", DataType: schemapb.DataType_FloatVector, IsClusteringKey: true, Nullable: true},
		},
	}
	vecSnap := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "v1", FieldId: 301},
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_FloatVector,
		Groups: []*clusteringpb.GroupState{
			{GroupId: 1, TotalCentroids: 4},
			{GroupId: 2, TotalCentroids: 4},
			{GroupId: 3, IsNullGroup: true},
		},
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        "COSINE",
				Dim:               4,
				NumCentroids:      8,
				CentroidsFile:     "c.parquet",
				CentroidsFileSize: 128,
				HeadIndexFiles:    []string{"head/data"},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "HNSW"},
			},
		},
	}
	vecCol := &planpb.ColumnInfo{FieldId: 301, DataType: schemapb.DataType_FloatVector}

	// vec IS NULL -> prunes normal groups 1 and 2, keeps special group 3
	require.Equal(t, map[int64]bool{1: true, 2: true}, PruneScalarClusterGroups(vecSchema, vecSnap, nil, marshalRetrievePlan(t, &planpb.Expr{
		Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: vecCol, Op: planpb.NullExpr_IsNull}},
	})))
	// vec IS NOT NULL -> prunes pure-NULL special group 3 unconditionally
	require.Equal(t, map[int64]bool{3: true}, PruneScalarClusterGroups(vecSchema, vecSnap, nil, marshalRetrievePlan(t, &planpb.Expr{
		Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: vecCol, Op: planpb.NullExpr_IsNotNull}},
	})))

	// queryNode.enableClusterIndexPrune = false hot-disables Cluster Index pruning
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.EnableClusterIndexPrune.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.EnableClusterIndexPrune.Key)
	require.Empty(t, PruneScalarClusterGroups(vecSchema, vecSnap, nil, marshalRetrievePlan(t, &planpb.Expr{
		Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: vecCol, Op: planpb.NullExpr_IsNotNull}},
	})))
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.EnableClusterIndexPrune.Key, "true")

	// Int8 overflow and Float NaN fail open (prune nothing)
	i8Schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 401, Name: "tiny", DataType: schemapb.DataType_Int8, IsClusteringKey: true},
		},
	}
	i8Groups, i8Ranges, err := clusterutil.BuildInitialScalarGroupsFromSamples(
		schemapb.DataType_Int8, []any{int8(-10), int8(10)}, 2, 50, false,
	)
	require.NoError(t, err)
	i8Snap := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "v1", FieldId: 401},
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Int8,
		Groups:         i8Groups,
		Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: i8Ranges}},
	}
	i8Col := &planpb.ColumnInfo{FieldId: 401, DataType: schemapb.DataType_Int8}
	require.Empty(t, PruneScalarClusterGroups(i8Schema, i8Snap, nil, marshalRetrievePlan(t, &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: i8Col, Op: planpb.OpType_Equal,
			Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 999}},
		}},
	})))

	fSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 402, Name: "score", DataType: schemapb.DataType_Float, IsClusteringKey: true},
		},
	}
	fGroups, fRanges, err := clusterutil.BuildInitialScalarGroupsFromSamples(
		schemapb.DataType_Float, []any{float32(1.0), float32(10.0)}, 2, 60, false,
	)
	require.NoError(t, err)
	fSnap := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "v1", FieldId: 402},
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Float,
		Groups:         fGroups,
		Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: fRanges}},
	}
	fCol := &planpb.ColumnInfo{FieldId: 402, DataType: schemapb.DataType_Float}
	require.Empty(t, PruneScalarClusterGroups(fSchema, fSnap, nil, marshalRetrievePlan(t, &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: fCol, Op: planpb.OpType_Equal,
			Value: &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: math.NaN()}},
		}},
	})))

	// Direct PruneScalarClusterGroupsWithPlan reuses a single decoded PlanNode across partitions.
	preDecodedPlan := &planpb.PlanNode{
		Node: &planpb.PlanNode_Query{
			Query: &planpb.QueryPlanNode{
				Predicates: &planpb.Expr{
					Expr: &planpb.Expr_NullExpr{
						NullExpr: &planpb.NullExpr{
							ColumnInfo: &planpb.ColumnInfo{FieldId: 301, DataType: schemapb.DataType_FloatVector},
							Op:         planpb.NullExpr_IsNotNull,
						},
					},
				},
			},
		},
	}
	require.Equal(t, map[int64]bool{3: true}, PruneScalarClusterGroupsWithPlan(vecSchema, vecSnap, preDecodedPlan))
	require.Nil(t, PruneScalarClusterGroupsWithPlan(vecSchema, vecSnap, nil))
}
