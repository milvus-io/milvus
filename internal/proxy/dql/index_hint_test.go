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

package dql

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/shardclient"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

func kv(k, v string) *commonpb.KeyValuePair {
	return &commonpb.KeyValuePair{Key: k, Value: v}
}

func planWithCols(cols ...*planpb.ColumnInfo) *planpb.PlanNode {
	var expr *planpb.Expr
	for _, col := range cols {
		leaf := &planpb.Expr{
			Expr: &planpb.Expr_UnaryRangeExpr{
				UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo: col,
					Op:         planpb.OpType_Equal,
				},
			},
		}
		if expr == nil {
			expr = leaf
		} else {
			expr = &planpb.Expr{
				Expr: &planpb.Expr_BinaryExpr{
					BinaryExpr: &planpb.BinaryExpr{
						Op:    planpb.BinaryExpr_LogicalAnd,
						Left:  expr,
						Right: leaf,
					},
				},
			}
		}
	}
	return &planpb.PlanNode{
		Node: &planpb.PlanNode_Query{
			Query: &planpb.QueryPlanNode{Predicates: expr},
		},
	}
}

func TestIndexHintNames(t *testing.T) {
	t.Run("absent", func(t *testing.T) {
		names, strict, err := indexHintNames(nil)
		require.NoError(t, err)
		assert.Empty(t, names)
		assert.False(t, strict)
	})

	t.Run("empty JSON array", func(t *testing.T) {
		names, strict, err := indexHintNames([]*commonpb.KeyValuePair{kv(IndexHintsKey, "[]")})
		require.NoError(t, err)
		assert.Empty(t, names)
		assert.False(t, strict)

		names, strict, err = indexHintNames([]*commonpb.KeyValuePair{kv(IndexHintsKey, `["", "  "]`)})
		require.NoError(t, err)
		assert.Empty(t, names)
		assert.False(t, strict)
	})

	t.Run("JSON array preserves order and deduplicates", func(t *testing.T) {
		names, strict, err := indexHintNames([]*commonpb.KeyValuePair{
			kv(IndexHintsKey, `[" idx_a ", "idx_b", "idx_a"]`),
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"idx_a", "idx_b"}, names)
		assert.False(t, strict)
	})

	t.Run("boolean strict flag", func(t *testing.T) {
		names, strict, err := indexHintNames([]*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_a"]`), kv(IndexHintStrictKey, " TRUE "),
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"idx_a"}, names)
		assert.True(t, strict)

		_, strict, err = indexHintNames([]*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_a"]`), kv(IndexHintStrictKey, "false"),
		})
		require.NoError(t, err)
		assert.False(t, strict)
	})

	t.Run("non-array strings, CSV, JSON-in-string, objects, and non-string elements rejected", func(t *testing.T) {
		for _, bad := range []string{
			"",
			"   ",
			"idx_a",
			"idx_b,idx_a",
			`"[\"idx_a\"]"`,
			`{"field": "idx_a"}`,
			`[123]`,
			`["idx_a", true]`,
			`123`,
			`null`,
		} {
			_, _, err := indexHintNames([]*commonpb.KeyValuePair{kv(IndexHintsKey, bad)})
			assert.ErrorIs(t, err, merr.ErrParameterInvalid, "expected rejection for %q", bad)
		}

		for _, badStrict := range []string{"", "   ", "sometimes"} {
			_, _, err := indexHintNames([]*commonpb.KeyValuePair{
				kv(IndexHintsKey, `["idx_a"]`), kv(IndexHintStrictKey, badStrict),
			})
			assert.ErrorIs(t, err, merr.ErrParameterInvalid, "expected rejection for strict=%q", badStrict)
		}
	})

	t.Run("nested params JSON index_hints and index_hint_strict are rejected", func(t *testing.T) {
		_, _, err := indexHintNames([]*commonpb.KeyValuePair{
			kv(ParamsKey, `{"nprobe": 10, "index_hints": ["idx_a"]}`),
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		_, _, err = indexHintNames([]*commonpb.KeyValuePair{
			kv(ParamsKey, `{"nprobe": 10, "index_hint_strict": true}`),
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// Unrelated nested params values containing the key as substring are allowed.
		names, strict, err := indexHintNames([]*commonpb.KeyValuePair{
			kv(ParamsKey, `{"nprobe": 10, "tag": "index_hints"}`),
		})
		require.NoError(t, err)
		assert.Empty(t, names)
		assert.False(t, strict)
	})

	t.Run("hint count and name length upper bounds are enforced", func(t *testing.T) {
		tooMany := make([]string, maxIndexHintCount+1)
		for i := range tooMany {
			tooMany[i] = fmt.Sprintf("idx_%d", i)
		}
		rawTooMany, err := json.Marshal(tooMany)
		require.NoError(t, err)
		_, _, err = indexHintNames([]*commonpb.KeyValuePair{kv(IndexHintsKey, string(rawTooMany))})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		maxAllowed := tooMany[:maxIndexHintCount]
		rawMaxAllowed, err := json.Marshal(maxAllowed)
		require.NoError(t, err)
		names, _, err := indexHintNames([]*commonpb.KeyValuePair{kv(IndexHintsKey, string(rawMaxAllowed))})
		require.NoError(t, err)
		assert.Len(t, names, maxIndexHintCount)

		tooLong := strings.Repeat("a", maxIndexHintNameLength+1)
		rawTooLong, err := json.Marshal([]string{tooLong})
		require.NoError(t, err)
		_, _, err = indexHintNames([]*commonpb.KeyValuePair{kv(IndexHintsKey, string(rawTooLong))})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		exactLen := strings.Repeat("a", maxIndexHintNameLength)
		rawExactLen, err := json.Marshal([]string{exactLen})
		require.NoError(t, err)
		names, _, err = indexHintNames([]*commonpb.KeyValuePair{kv(IndexHintsKey, string(rawExactLen))})
		require.NoError(t, err)
		assert.Equal(t, []string{exactLen}, names)
	})

	t.Run("hybrid search mergeIndexHint merges sub over outer default", func(t *testing.T) {
		outer, err := parseIndexHintParams([]*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_outer"]`),
			kv(IndexHintStrictKey, "true"),
		})
		require.NoError(t, err)
		subInherit, err := parseIndexHintParams(nil)
		require.NoError(t, err)
		names, strict := mergeIndexHint(outer, subInherit)
		assert.Equal(t, []string{"idx_outer"}, names)
		assert.True(t, strict)

		subOverride, err := parseIndexHintParams([]*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_sub"]`),
			kv(IndexHintStrictKey, "false"),
		})
		require.NoError(t, err)
		names, strict = mergeIndexHint(outer, subOverride)
		assert.Equal(t, []string{"idx_sub"}, names)
		assert.False(t, strict)

		// Blank sub index_hints without explicit strict opts out of outer strict default.
		subBlank, err := parseIndexHintParams([]*commonpb.KeyValuePair{kv(IndexHintsKey, "[]")})
		require.NoError(t, err)
		names, strict = mergeIndexHint(outer, subBlank)
		assert.Empty(t, names)
		assert.False(t, strict)

		// Blank sub index_hints with explicit strict=true keeps strict=true so caller rejects it.
		subBlankStrict, err := parseIndexHintParams([]*commonpb.KeyValuePair{
			kv(IndexHintsKey, "[]"),
			kv(IndexHintStrictKey, "true"),
		})
		require.NoError(t, err)
		names, strict = mergeIndexHint(outer, subBlankStrict)
		assert.Empty(t, names)
		assert.True(t, strict)
	})
}

type fakeHintNode struct {
	taskmodel.TaskNode
	mix types.MixCoordClient
}

func (n *fakeHintNode) MixCoord() types.MixCoordClient { return n.mix }

func TestApplyIndexHint(t *testing.T) {
	const collID = int64(1)

	newNode := func(t *testing.T, infos ...*indexpb.IndexInfo) *fakeHintNode {
		t.Helper()
		mix := mocks.NewMockMixCoordClient(t)
		mix.EXPECT().ListIndexes(mock.Anything, mock.Anything).Return(&indexpb.ListIndexesResponse{
			Status:     merr.Success(),
			IndexInfos: infos,
		}, nil).Maybe()
		return &fakeHintNode{mix: mix}
	}

	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "scalar", DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "json_f", DataType: schemapb.DataType_JSON},
			{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
	}

	infos := []*indexpb.IndexInfo{
		{CollectionID: collID, FieldID: 100, IndexID: 1001, IndexName: "idx_a"},
		{CollectionID: collID, FieldID: 100, IndexID: 1002, IndexName: "idx_b"},
		{
			CollectionID: collID,
			FieldID:      101,
			IndexID:      1003,
			IndexName:    "idx_json_path",
			IndexParams: []*commonpb.KeyValuePair{
				kv(common.JSONPathKey, "/a/b"),
				kv(common.JSONCastTypeKey, "DOUBLE"),
			},
		},
		{
			CollectionID: collID,
			FieldID:      101,
			IndexID:      1004,
			IndexName:    "idx_json_flat",
			IndexParams: []*commonpb.KeyValuePair{
				kv(common.JSONPathKey, "/a"),
				kv(common.JSONCastTypeKey, "JSON"),
			},
		},
		{
			CollectionID: collID,
			FieldID:      100,
			IndexID:      1005,
			IndexName:    "idx_invisible",
			IndexParams: []*commonpb.KeyValuePair{
				kv(common.IndexVisibleKey, "false"),
			},
		},
		{
			CollectionID: collID,
			FieldID:      100,
			IndexID:      1007,
			IndexName:    "idx_scalar_stray_json_param",
			IndexParams: []*commonpb.KeyValuePair{
				kv(common.JSONPathKey, "/ignored"),
			},
		},
		{CollectionID: collID, FieldID: 102, IndexID: 1006, IndexName: "idx_vec"},
	}

	t.Run("names resolve to slim (field_id, index_id) hints in priority order", func(t *testing.T) {
		plan := &planpb.PlanNode{}
		params := []*commonpb.KeyValuePair{kv(IndexHintsKey, `["idx_b", "idx_json_path", "idx_a", "idx_b"]`)}
		require.NoError(t, applyIndexHint(context.Background(), newNode(t, infos...), collID, schema, plan, params))

		require.Len(t, plan.GetPlanOptions().GetIndexHints(), 3)
		assert.Equal(t, int64(100), plan.PlanOptions.IndexHints[0].GetFieldId())
		assert.Equal(t, int64(1002), plan.PlanOptions.IndexHints[0].GetIndexId())

		assert.Equal(t, int64(101), plan.PlanOptions.IndexHints[1].GetFieldId())
		assert.Equal(t, int64(1003), plan.PlanOptions.IndexHints[1].GetIndexId())

		assert.Equal(t, int64(100), plan.PlanOptions.IndexHints[2].GetFieldId())
		assert.Equal(t, int64(1001), plan.PlanOptions.IndexHints[2].GetIndexId())
		assert.False(t, plan.PlanOptions.GetIndexHintStrict())
	})

	t.Run("fallback drops unknown, invisible, vector, and flat JSON index names", func(t *testing.T) {
		plan := &planpb.PlanNode{}
		params := []*commonpb.KeyValuePair{kv(IndexHintsKey, `["idx_missing", "idx_invisible", "idx_vec", "idx_json_flat", "idx_a"]`)}
		require.NoError(t, applyIndexHint(context.Background(), newNode(t, infos...), collID, schema, plan, params))
		require.Len(t, plan.GetPlanOptions().GetIndexHints(), 1)
		assert.Equal(t, int64(1001), plan.PlanOptions.IndexHints[0].GetIndexId())
	})

	t.Run("strict rejects unknown, invisible, vector, flat JSON, and unreferenced targets with ParameterInvalid", func(t *testing.T) {
		plan := planWithCols(&planpb.ColumnInfo{FieldId: 100})
		err := applyIndexHint(context.Background(), newNode(t, infos...), collID, schema, plan, []*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_missing"]`), kv(IndexHintStrictKey, "true"),
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		err = applyIndexHint(context.Background(), newNode(t, infos...), collID, schema, plan, []*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_invisible"]`), kv(IndexHintStrictKey, "true"),
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		err = applyIndexHint(context.Background(), newNode(t, infos...), collID, schema, plan, []*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_vec"]`), kv(IndexHintStrictKey, "true"),
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// Unreferenced field/JSON path in strict mode must error.
		err = applyIndexHint(context.Background(), newNode(t, infos...), collID, schema, plan, []*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_json_path"]`), kv(IndexHintStrictKey, "true"),
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// Empty filter in strict mode must error.
		err = applyIndexHint(context.Background(), newNode(t, infos...), collID, schema, &planpb.PlanNode{}, []*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_a"]`), kv(IndexHintStrictKey, "true"),
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// Non-JSON scalar index carrying stray json_path param still matches scalar column.
		require.NoError(t, applyIndexHint(context.Background(), newNode(t, infos...), collID, schema, plan, []*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_scalar_stray_json_param"]`), kv(IndexHintStrictKey, "true"),
		}))

		// Flat JSON indexes are unsupported and rejected in strict mode;
		// typed JSON path index only matches its exact path.
		subPathPlan := planWithCols(&planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_JSON, NestedPath: []string{"a", "c"}})
		err = applyIndexHint(context.Background(), newNode(t, infos...), collID, schema, subPathPlan, []*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_json_flat"]`), kv(IndexHintStrictKey, "true"),
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		err = applyIndexHint(context.Background(), newNode(t, infos...), collID, schema, subPathPlan, []*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_json_path"]`), kv(IndexHintStrictKey, "true"),
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		exactPathPlan := planWithCols(&planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_JSON, NestedPath: []string{"a", "b"}})
		require.NoError(t, applyIndexHint(context.Background(), newNode(t, infos...), collID, schema, exactPathPlan, []*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_json_path"]`), kv(IndexHintStrictKey, "true"),
		}))
	})

	t.Run("empty index list returns ParameterInvalid in strict mode", func(t *testing.T) {
		err := applyIndexHint(context.Background(), newNode(t), collID, schema, planWithCols(&planpb.ColumnInfo{FieldId: 100}), []*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_a"]`), kv(IndexHintStrictKey, "true"),
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("nil node or mixCoord returns ErrServiceInternal in strict mode and falls back in non-strict", func(t *testing.T) {
		plan := planWithCols(&planpb.ColumnInfo{FieldId: 100})
		err := applyIndexHint(context.Background(), nil, collID, schema, plan, []*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_a"]`), kv(IndexHintStrictKey, "true"),
		})
		assert.ErrorIs(t, err, merr.ErrServiceInternal)

		require.NoError(t, applyIndexHint(context.Background(), &fakeHintNode{}, collID, schema, plan, []*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_a"]`),
		}))
	})

	t.Run("strict=true with missing, empty, or blank-only index_hints returns ParameterInvalid", func(t *testing.T) {
		plan := planWithCols(&planpb.ColumnInfo{FieldId: 100})
		for _, params := range [][]*commonpb.KeyValuePair{
			{kv(IndexHintStrictKey, "true")},
			{kv(IndexHintsKey, "[]"), kv(IndexHintStrictKey, "true")},
			{kv(IndexHintsKey, `["", "  "]`), kv(IndexHintStrictKey, "true")},
		} {
			err := applyIndexHint(context.Background(), newNode(t, infos...), collID, schema, plan, params)
			assert.ErrorIs(t, err, merr.ErrParameterInvalid)

			_, err = applySearchIndexHint(context.Background(), newNode(t, infos...), collID, schema, plan, params, false)
			assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		}
	})

	t.Run("collectIndexHintFeatures marks resolved hints and strict flag", func(t *testing.T) {
		plan := planWithCols(&planpb.ColumnInfo{FieldId: 100})
		require.NoError(t, applyIndexHint(context.Background(), newNode(t, infos...), collID, schema, plan, []*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_a"]`),
		}))
		var set featureusage.FeatureSet
		collectIndexHintFeatures(plan, &set)
		assert.True(t, set.Has(featureusage.FeatureIndexHints))
		assert.False(t, set.Has(featureusage.FeatureIndexHintStrict))

		strictPlan := planWithCols(&planpb.ColumnInfo{FieldId: 100})
		require.NoError(t, applyIndexHint(context.Background(), newNode(t, infos...), collID, schema, strictPlan, []*commonpb.KeyValuePair{
			kv(IndexHintsKey, `["idx_a"]`), kv(IndexHintStrictKey, "true"),
		}))
		var strictSet featureusage.FeatureSet
		collectIndexHintFeatures(strictPlan, &strictSet)
		assert.True(t, strictSet.Has(featureusage.FeatureIndexHints))
		assert.True(t, strictSet.Has(featureusage.FeatureIndexHintStrict))

		var emptySet featureusage.FeatureSet
		collectIndexHintFeatures(&planpb.PlanNode{}, &emptySet)
		assert.False(t, emptySet.Has(featureusage.FeatureIndexHints))
		assert.False(t, emptySet.Has(featureusage.FeatureIndexHintStrict))
	})

	t.Run("no hint leaves the plan alone without calling ListIndexes", func(t *testing.T) {
		mix := mocks.NewMockMixCoordClient(t)
		plan := &planpb.PlanNode{}
		require.NoError(t, applyIndexHint(context.Background(), &fakeHintNode{mix: mix}, collID, schema, plan, nil))
		assert.Nil(t, plan.GetPlanOptions())
	})
}

func TestResolveCollectionIndexesSingleflightAndCancelIsolation(t *testing.T) {
	const collID = int64(77)
	mix := mocks.NewMockMixCoordClient(t)
	node := &fakeHintNode{mix: mix}

	// 1. Concurrent callers coalesce into a single ListIndexes RPC.
	entered := make(chan struct{})
	release := make(chan struct{})
	mix.EXPECT().ListIndexes(mock.Anything, &indexpb.ListIndexesRequest{CollectionID: collID}).
		RunAndReturn(func(ctx context.Context, _ *indexpb.ListIndexesRequest, _ ...grpc.CallOption) (*indexpb.ListIndexesResponse, error) {
			close(entered)
			<-release
			return &indexpb.ListIndexesResponse{
				Status: merr.Success(),
				IndexInfos: []*indexpb.IndexInfo{
					{CollectionID: collID, FieldID: 100, IndexID: 2001, IndexName: "idx_vis"},
					{
						CollectionID: collID,
						FieldID:      100,
						IndexID:      2002,
						IndexName:    "idx_invis",
						IndexParams:  []*commonpb.KeyValuePair{kv(common.IndexVisibleKey, "false")},
					},
				},
			}, nil
		}).Once()

	type res struct {
		col *collectionIndexes
		err error
	}
	ch1 := make(chan res, 1)
	ch2 := make(chan res, 1)
	go func() {
		col, err := resolveCollectionIndexes(context.Background(), node, collID)
		ch1 <- res{col: col, err: err}
	}()
	<-entered
	go func() {
		col, err := resolveCollectionIndexes(context.Background(), node, collID)
		ch2 <- res{col: col, err: err}
	}()
	time.Sleep(10 * time.Millisecond)
	close(release)

	r1 := <-ch1
	r2 := <-ch2
	require.NoError(t, r1.err)
	require.NoError(t, r2.err)
	require.NotNil(t, r1.col.ByName["idx_vis"])
	require.NotNil(t, r1.col.ByName["idx_invis"])
	assert.Same(t, r1.col, r2.col)

	// 2. Leader cancellation and caller-specific retry/deadline options must NOT
	//    cancel rpcCtx (*status.Error(codes.Canceled)) or poison a concurrent follower.
	const collID2 = int64(78)
	leaderEntered := make(chan struct{})
	releaseRPC := make(chan struct{})
	followerDone := make(chan res, 1)
	mix.EXPECT().ListIndexes(mock.Anything, &indexpb.ListIndexesRequest{CollectionID: collID2}).
		RunAndReturn(func(rpcCtx context.Context, _ *indexpb.ListIndexesRequest, _ ...grpc.CallOption) (*indexpb.ListIndexesResponse, error) {
			close(leaderEntered)
			<-releaseRPC
			if rpcCtx.Err() != nil {
				return nil, status.Error(codes.Canceled, "leader cancellation leaked into singleflight RPC")
			}
			return &indexpb.ListIndexesResponse{
				Status: merr.Success(),
				IndexInfos: []*indexpb.IndexInfo{
					{CollectionID: collID2, FieldID: 100, IndexID: 3001, IndexName: "idx_isolated"},
				},
			}, nil
		}).Once()

	leaderCtx, cancelLeader := context.WithCancel(retry.WithMaxAttemptsContext(context.Background(), 1))
	leaderErrCh := make(chan error, 1)
	go func() {
		_, err := resolveCollectionIndexes(leaderCtx, node, collID2)
		leaderErrCh <- err
	}()
	<-leaderEntered
	go func() {
		col, err := resolveCollectionIndexes(context.Background(), node, collID2)
		followerDone <- res{col: col, err: err}
	}()
	time.Sleep(10 * time.Millisecond)
	cancelLeader()
	require.ErrorIs(t, <-leaderErrCh, context.Canceled)

	close(releaseRPC)
	gotFollower := <-followerDone
	require.NoError(t, gotFollower.err)
	require.NotNil(t, gotFollower.col.ByName["idx_isolated"])

	// 3. Short-deadline leader expiring also leaves concurrent follower unpoisoned.
	const collID3 = int64(79)
	shortEntered := make(chan struct{})
	shortRelease := make(chan struct{})
	followerDone2 := make(chan res, 1)
	mix.EXPECT().ListIndexes(mock.Anything, &indexpb.ListIndexesRequest{CollectionID: collID3}).
		RunAndReturn(func(rpcCtx context.Context, _ *indexpb.ListIndexesRequest, _ ...grpc.CallOption) (*indexpb.ListIndexesResponse, error) {
			close(shortEntered)
			<-shortRelease
			if rpcCtx.Err() != nil {
				return nil, status.Error(codes.DeadlineExceeded, "leader deadline leaked into singleflight RPC")
			}
			return &indexpb.ListIndexesResponse{
				Status: merr.Success(),
				IndexInfos: []*indexpb.IndexInfo{
					{CollectionID: collID3, FieldID: 100, IndexID: 3002, IndexName: "idx_short_isolated"},
				},
			}, nil
		}).Once()

	shortCtx, cancelShort := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancelShort()
	shortErrCh := make(chan error, 1)
	go func() {
		_, err := resolveCollectionIndexes(shortCtx, node, collID3)
		shortErrCh <- err
	}()
	<-shortEntered
	go func() {
		col, err := resolveCollectionIndexes(context.Background(), node, collID3)
		followerDone2 <- res{col: col, err: err}
	}()
	require.ErrorIs(t, <-shortErrCh, context.DeadlineExceeded)
	close(shortRelease)
	gotFollower2 := <-followerDone2
	require.NoError(t, gotFollower2.err)
	require.NotNil(t, gotFollower2.col.ByName["idx_short_isolated"])
}

func TestHintResolverHybridOverrideAndSingleFetch(t *testing.T) {
	const collID = int64(99)
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "f1", DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "f2", DataType: schemapb.DataType_Int64},
		},
	}
	mix := mocks.NewMockMixCoordClient(t)
	// ListIndexes must be called only ONCE across all sub-requests of one HybridSearch.
	mix.EXPECT().ListIndexes(mock.Anything, &indexpb.ListIndexesRequest{CollectionID: collID}).
		Return(&indexpb.ListIndexesResponse{
			Status: merr.Success(),
			IndexInfos: []*indexpb.IndexInfo{
				{CollectionID: collID, FieldID: 100, IndexID: 5001, IndexName: "idx_f1"},
				{CollectionID: collID, FieldID: 101, IndexID: 5002, IndexName: "idx_f2"},
				{CollectionID: collID, FieldID: 100, IndexID: 5003, IndexName: "idx_outer_valid"},
			},
		}, nil).Once()
	node := &fakeHintNode{mix: mix}

	outer, err := parseIndexHintParams([]*commonpb.KeyValuePair{
		kv(IndexHintsKey, `["idx_outer_valid"]`),
		kv(IndexHintStrictKey, "true"),
	})
	require.NoError(t, err)

	// Both sub-requests override index_hints, so the valid outer strict default
	// is validated for name existence without requiring column reference, and
	// all sub-requests + outer validation share 1 ListIndexes RPC.
	res := newHintResolver(schema)
	for i, hintJSON := range []string{`["idx_f1"]`, `["idx_f2"]`} {
		subParams := []*commonpb.KeyValuePair{kv(IndexHintsKey, hintJSON)}
		sub, subErr := parseIndexHintParams(subParams)
		require.NoError(t, subErr)
		plan := planWithCols(&planpb.ColumnInfo{FieldId: int64(100 + i)})
		require.NoError(t, res.applyHybridSubSearch(context.Background(), node, collID, plan, outer, sub, false))
		require.Len(t, plan.GetPlanOptions().GetIndexHints(), 1)
	}
	require.NoError(t, res.validateHybridOuterInherited(context.Background(), node, collID, outer))

	// A typo in a strict outer hint is still rejected even when every sub-request overrides it.
	outerTypo, err := parseIndexHintParams([]*commonpb.KeyValuePair{
		kv(IndexHintsKey, `["idx_typo_outer"]`),
		kv(IndexHintStrictKey, "true"),
	})
	require.NoError(t, err)
	resTypo := &hintResolver{
		schema:     schema,
		fetched:    true,
		colIndexes: res.colIndexes,
	}
	for i, hintJSON := range []string{`["idx_f1"]`, `["idx_f2"]`} {
		sub, subErr := parseIndexHintParams([]*commonpb.KeyValuePair{kv(IndexHintsKey, hintJSON)})
		require.NoError(t, subErr)
		plan := planWithCols(&planpb.ColumnInfo{FieldId: int64(100 + i)})
		require.NoError(t, resTypo.applyHybridSubSearch(context.Background(), node, collID, plan, outerTypo, sub, false))
	}
	err = resTypo.validateHybridOuterInherited(context.Background(), node, collID, outerTypo)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)

	// Explicit empty outer index_hints with strict=true is rejected even when sub-requests override it.
	outerEmptyStrict, err := parseIndexHintParams([]*commonpb.KeyValuePair{
		kv(IndexHintsKey, `[]`),
		kv(IndexHintStrictKey, "true"),
	})
	require.NoError(t, err)
	err = resTypo.validateHybridOuterInherited(context.Background(), node, collID, outerEmptyStrict)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)

	// Inheriting strict=true with no hint names fails in applyHybridSubSearch.
	outerStrictOnly, err := parseIndexHintParams([]*commonpb.KeyValuePair{kv(IndexHintStrictKey, "true")})
	require.NoError(t, err)
	subEmpty, err := parseIndexHintParams(nil)
	require.NoError(t, err)
	err = resTypo.applyHybridSubSearch(context.Background(), node, collID, planWithCols(&planpb.ColumnInfo{FieldId: 100}), outerStrictOnly, subEmpty, false)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)

	// A non-strict inheriting sub-request must NOT satisfy a strict sibling
	// sub-request's referenced-column check (otherwise C++ would skip strict
	// validation on both sub-requests).
	outerNonStrict, err := parseIndexHintParams([]*commonpb.KeyValuePair{
		kv(IndexHintsKey, `["idx_f2"]`),
		kv(IndexHintStrictKey, "false"),
	})
	require.NoError(t, err)
	sub0Strict, err := parseIndexHintParams([]*commonpb.KeyValuePair{
		kv(IndexHintStrictKey, "true"),
	})
	require.NoError(t, err)
	sub1InheritNonStrict, err := parseIndexHintParams(nil)
	require.NoError(t, err)

	resMixed := &hintResolver{
		schema:     schema,
		fetched:    true,
		colIndexes: res.colIndexes,
	}
	plan0 := planWithCols(&planpb.ColumnInfo{FieldId: 100})
	plan1 := planWithCols(&planpb.ColumnInfo{FieldId: 101})
	require.NoError(t, resMixed.applyHybridSubSearch(context.Background(), node, collID, plan0, outerNonStrict, sub0Strict, false))
	require.NoError(t, resMixed.applyHybridSubSearch(context.Background(), node, collID, plan1, outerNonStrict, sub1InheritNonStrict, false))
	err = resMixed.validateHybridOuterInherited(context.Background(), node, collID, outerNonStrict)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)

	// Two strict inheriting sub-requests union their referenced columns so
	// outer idx_f2 referenced by sub1 passes.
	resBothStrict := &hintResolver{
		schema:     schema,
		fetched:    true,
		colIndexes: res.colIndexes,
	}
	require.NoError(t, resBothStrict.applyHybridSubSearch(context.Background(), node, collID, plan0, outerNonStrict, sub0Strict, false))
	require.NoError(t, resBothStrict.applyHybridSubSearch(context.Background(), node, collID, plan1, outerNonStrict, sub0Strict, false))
	require.NoError(t, resBothStrict.validateHybridOuterInherited(context.Background(), node, collID, outerNonStrict))
}

func TestIterativeFilterAndIndexHintsConflict(t *testing.T) {
	paramtable.Init()
	const collID = int64(123)
	schema := &schemapb.CollectionSchema{
		Name: "test_hint_conflict_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "scalar", DataType: schemapb.DataType_Int64},
			{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}}},
		},
	}
	schemaInfo := mustNewSchemaInfo(schema)

	phBytes := func() []byte {
		vec := make([]byte, 8)
		binary.LittleEndian.PutUint32(vec[0:4], math.Float32bits(0.1))
		binary.LittleEndian.PutUint32(vec[4:8], math.Float32bits(0.2))
		phg := &commonpb.PlaceholderGroup{
			Placeholders: []*commonpb.PlaceholderValue{{
				Tag:    "$0",
				Type:   commonpb.PlaceholderType_FloatVector,
				Values: [][]byte{vec},
			}},
		}
		raw, err := proto.Marshal(phg)
		require.NoError(t, err)
		return raw
	}()

	mix := mocks.NewMockMixCoordClient(t)
	mix.EXPECT().ListIndexes(mock.Anything, mock.Anything).Return(&indexpb.ListIndexesResponse{
		Status: merr.Success(),
		IndexInfos: []*indexpb.IndexInfo{
			{CollectionID: collID, FieldID: 101, IndexID: 9001, IndexName: "idx_scalar"},
			{CollectionID: collID, FieldID: 101, IndexID: 9002, IndexName: "idx_iterative_filter"},
		},
	}, nil).Maybe()
	node := &fakeHintNode{mix: mix}

	newPlainSearchTask := func(searchParams []*commonpb.KeyValuePair) *SearchTask {
		return &SearchTask{
			ctx: context.Background(),
			SearchRequest: &internalpb.SearchRequest{
				Base:         &commonpb.MsgBase{MsgType: commonpb.MsgType_Search},
				CollectionID: collID,
				Nq:           1,
			},
			request: &milvuspb.SearchRequest{
				CollectionName: schema.Name,
				Dsl:            "scalar == 1",
				DslType:        commonpb.DslType_BoolExprV1,
				Nq:             1,
				SearchParams:   searchParams,
				SearchInput:    &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: phBytes},
			},
			schema: schemaInfo,
			node:   node,
			tr:     timerecord.NewTimeRecorder("test"),
		}
	}

	// 1. Plain search: top-level hints="iterative_filter" + index_hints -> rejected.
	err := newPlainSearchTask([]*commonpb.KeyValuePair{
		kv(AnnsFieldKey, "vec"),
		kv(TopKKey, "5"),
		kv(common.MetricTypeKey, metric.L2),
		kv(common.HintsKey, iterativeFilterKey),
		kv(IndexHintsKey, `["idx_scalar"]`),
	}).initSearchRequest(context.Background())
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "index_hints cannot be combined with iterative_filter hint")

	// 2. Plain search: nested params hints="iterative_filter" + top-level index_hints -> rejected.
	err = newPlainSearchTask([]*commonpb.KeyValuePair{
		kv(AnnsFieldKey, "vec"),
		kv(TopKKey, "5"),
		kv(common.MetricTypeKey, metric.L2),
		kv(ParamsKey, `{"nprobe": 8, "hints": "iterative_filter"}`),
		kv(IndexHintsKey, `["idx_scalar"]`),
	}).initSearchRequest(context.Background())
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "index_hints cannot be combined with iterative_filter hint")

	// 3. Index named "idx_iterative_filter" (or unrelated params containing substring)
	//    must NOT trigger iterativeFilter detection or degrade SearchType.
	okTask := newPlainSearchTask([]*commonpb.KeyValuePair{
		kv(AnnsFieldKey, "vec"),
		kv(TopKKey, "5"),
		kv(common.MetricTypeKey, metric.L2),
		kv(ParamsKey, `{"nprobe": 8, "tag": "idx_iterative_filter"}`),
		kv(IndexHintsKey, `["idx_iterative_filter"]`),
	})
	require.NoError(t, okTask.initSearchRequest(context.Background()))
	assert.False(t, isIterativeFilterSearch("", `{"nprobe": 8, "tag": "idx_iterative_filter"}`))
	assert.False(t, isIterativeFilterSearch("disable", `{"hints": "iterative_filter"}`))
	assert.True(t, isIterativeFilterSearch("", `{"hints": "iterative_filter"}`))

	// 4. HybridSearch: inherited outer index_hints + sub-request hints="iterative_filter" -> rejected;
	//    sub-request clearing index_hints=[] + hints="iterative_filter" -> succeeds.
	newHybridTask := func(subHintKV *commonpb.KeyValuePair) *SearchTask {
		subParams := []*commonpb.KeyValuePair{
			kv(AnnsFieldKey, "vec"),
			kv(TopKKey, "5"),
			kv(common.MetricTypeKey, metric.L2),
			kv(ParamsKey, `{"nprobe": 8}`),
			kv(common.HintsKey, iterativeFilterKey),
		}
		if subHintKV != nil {
			subParams = append(subParams, subHintKV)
		}
		return &SearchTask{
			ctx: context.Background(),
			SearchRequest: &internalpb.SearchRequest{
				Base:         &commonpb.MsgBase{MsgType: commonpb.MsgType_Search},
				CollectionID: collID,
				IsAdvanced:   true,
				Nq:           1,
			},
			request: &milvuspb.SearchRequest{
				CollectionName: schema.Name,
				Nq:             1,
				SearchParams: []*commonpb.KeyValuePair{
					kv(RankTypeKey, "rrf"),
					kv(ParamsKey, `{"k": 10}`),
					kv(LimitKey, "5"),
					kv(RoundDecimalKey, "-1"),
					kv(IndexHintsKey, `["idx_scalar"]`),
				},
				SubReqs: []*milvuspb.SubSearchRequest{{
					Dsl:              "scalar == 1",
					DslType:          commonpb.DslType_BoolExprV1,
					Nq:               1,
					PlaceholderGroup: phBytes,
					SearchParams:     subParams,
				}},
			},
			schema: schemaInfo,
			node:   node,
			tr:     timerecord.NewTimeRecorder("test"),
		}
	}

	err = newHybridTask(nil).initAdvancedSearchRequest(context.Background())
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "index_hints cannot be combined with iterative_filter hint")

	require.NoError(t, newHybridTask(kv(IndexHintsKey, "[]")).initAdvancedSearchRequest(context.Background()))
}

func TestApplyIndexHintCoordinatorFailure(t *testing.T) {
	plan := planWithCols(&planpb.ColumnInfo{FieldId: 100})
	params := []*commonpb.KeyValuePair{
		{Key: IndexHintsKey, Value: `["idx_a"]`},
		{Key: IndexHintStrictKey, Value: "true"},
	}
	mix := mocks.NewMockMixCoordClient(t)
	mix.EXPECT().ListIndexes(mock.Anything, mock.Anything).
		Return(nil, merr.ErrServiceNotReady).Once()
	node := &fakeHintNode{mix: mix}

	err := applyIndexHint(context.Background(), node, 1, nil, plan, params)
	require.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrServiceNotReady),
		"the coordinator's retriable code must survive")

	fallback := []*commonpb.KeyValuePair{{Key: IndexHintsKey, Value: `["idx_a"]`}}
	mix.EXPECT().ListIndexes(mock.Anything, mock.Anything).
		Return(nil, merr.ErrServiceNotReady).Once()
	assert.NoError(t, applyIndexHint(context.Background(), node, 1, nil, plan, fallback))

	// Caller cancellation propagates even in non-strict mode instead of planning a dead request.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	err = applyIndexHint(canceledCtx, node, 1, nil, plan, fallback)
	assert.ErrorIs(t, err, context.Canceled)

	// Malformed JSON array error preserves the underlying json.SyntaxError chain.
	_, _, err = indexHintNames([]*commonpb.KeyValuePair{kv(IndexHintsKey, `["unterminated`)})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	var syntaxErr *json.SyntaxError
	assert.ErrorAs(t, err, &syntaxErr)

	// Nil ListIndexes response returns ErrServiceInternal instead of an empty index map.
	mix.EXPECT().ListIndexes(mock.Anything, mock.Anything).
		Return((*indexpb.ListIndexesResponse)(nil), nil).Once()
	err = applyIndexHint(context.Background(), node, 2, nil, plan, params)
	assert.ErrorIs(t, err, merr.ErrServiceInternal)

	// Raw gRPC Unavailable from ListIndexes maps to retriable ErrServiceUnavailable.
	mix.EXPECT().ListIndexes(mock.Anything, mock.Anything).
		Return(nil, status.Error(codes.Unavailable, "coordinator restarting")).Once()
	err = applyIndexHint(context.Background(), node, 3, nil, plan, params)
	assert.ErrorIs(t, err, merr.ErrServiceUnavailable)

	// Internal MetaCacheFillTimeout expiry maps to retriable ErrServiceUnavailable
	// rather than leaking context.DeadlineExceeded as client TimeoutCode.
	rpcCtx, rpcCancel := context.WithTimeoutCause(context.Background(), time.Nanosecond, errIndexHintLookupTimeout)
	<-rpcCtx.Done()
	rpcCancel()
	classified := classifyIndexHintLookupError(rpcCtx, context.DeadlineExceeded)
	assert.ErrorIs(t, classified, merr.ErrServiceUnavailable)
	assert.ErrorIs(t, classified, context.DeadlineExceeded)
}

func TestTranslateStrictHintError(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "title", DataType: schemapb.DataType_VarChar},
			{FieldID: 101, Name: "meta", DataType: schemapb.DataType_JSON},
			{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 200,
			Name:    "reviews",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 201, Name: "reviews[body]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar},
			},
		}},
	}

	strictItems := map[int64]resolvedHintItem{
		5001: {name: "idx_title_ng4", fieldID: 100, indexID: 5001},
		5002: {name: "idx_meta_tag", fieldID: 101, indexID: 5002, isJSON: true, jsonPath: "/tag"},
		5003: {name: "idx_meta_quote", fieldID: 101, indexID: 5003, isJSON: true, jsonPath: "/a'b"},
		5004: {name: "idx_dyn_str", fieldID: 102, indexID: 5004, isJSON: true, jsonPath: "/dyn_str"},
		5005: {name: "idx_dyn_nested", fieldID: 102, indexID: 5005, isJSON: true, jsonPath: "/dyn_obj/k"},
		5006: {name: "idx_reviews_body", fieldID: 201, indexID: 5006},
	}

	cases := []struct {
		name    string
		rawErr  error
		wantSub string
	}{
		{
			name:    "scalar capability_mismatch maps to unsupported_op",
			rawErr:  merr.SegcoreError(int32(merr.CodeInvalidParameter), "[InvalidParameter] Assert \"\" at Expr.cpp:310 => index_hints cannot be satisfied on field 100 (index 5001, segment 987654, strict mode): capability_mismatch"),
			wantSub: `index_hints index "idx_title_ng4" on field "title" cannot be satisfied (strict mode): unsupported_op`,
		},
		{
			name:    "raw data scan fallback maps to unsupported_op",
			rawErr:  merr.SegcoreError(int32(merr.CodeInvalidParameter), "index_hints cannot be satisfied on field 100 (index 5001, segment 987654, strict mode): expression requires raw data scan"),
			wantSub: `index_hints index "idx_title_ng4" on field "title" cannot be satisfied (strict mode): unsupported_op`,
		},
		{
			name:    "JSON path literal_not_supported maps to unsupported_literal",
			rawErr:  merr.SegcoreError(int32(merr.CodeInvalidParameter), "index_hints cannot be satisfied on field 101 path '/tag' (index 5002, segment 987654, strict mode): literal_not_supported"),
			wantSub: `index_hints index "idx_meta_tag" on field "meta" path "/tag" cannot be satisfied (strict mode): unsupported_literal`,
		},
		{
			name:    "JSON path with single quote and value_type_mismatch",
			rawErr:  merr.SegcoreError(int32(merr.CodeInvalidParameter), "index_hints cannot be satisfied on field 101 path '/a'b' (index 5003, segment 987654, strict mode): value_type_mismatch"),
			wantSub: `index_hints index "idx_meta_quote" on field "meta" path "/a'b" cannot be satisfied (strict mode): type_mismatch`,
		},
		{
			name:    "dynamic top-level field hides $meta and maps index_unusable to unusable",
			rawErr:  merr.SegcoreError(int32(merr.CodeInvalidParameter), "index_hints cannot be satisfied on field 102 path '/dyn_str' (index 5004, segment 987654, strict mode): index_unusable"),
			wantSub: `index_hints index "idx_dyn_str" on field "dyn_str" cannot be satisfied (strict mode): unusable`,
		},
		{
			name:    "dynamic nested field formats root key and subpath",
			rawErr:  merr.SegcoreError(int32(merr.CodeInvalidParameter), "index_hints cannot be satisfied on field 102 path '/dyn_obj/k' (index 5005, segment 987654, strict mode): candidate_needs_refine"),
			wantSub: `index_hints index "idx_dyn_nested" on field "dyn_obj" path "/k" cannot be satisfied (strict mode): unusable`,
		},
		{
			name:    "StructArray subfield resolves full subfield name",
			rawErr:  merr.SegcoreError(int32(merr.CodeInvalidParameter), "index_hints cannot be satisfied on field 201 (index 5006, segment 987654, strict mode): literal_not_supported"),
			wantSub: `index_hints index "idx_reviews_body" on field "reviews[body]" cannot be satisfied (strict mode): unsupported_literal`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			translated, ok := translateStrictHintError(tc.rawErr, schema, strictItems)
			require.True(t, ok)
			require.ErrorIs(t, translated, merr.ErrParameterInvalid)
			assert.Equal(t, merr.InputError, merr.GetErrorType(translated))
			assert.Contains(t, translated.Error(), tc.wantSub)
			assert.NotContains(t, translated.Error(), "987654")
			assert.NotContains(t, translated.Error(), "5001")
			assert.NotContains(t, translated.Error(), "5002")
			assert.NotContains(t, translated.Error(), "$meta")
		})
	}

	t.Run("non-matching or non-strict errors pass through unchanged", func(t *testing.T) {
		other := merr.WrapErrServiceUnavailableMsg("node down")
		got, ok := translateStrictHintError(other, schema, strictItems)
		assert.False(t, ok)
		assert.Equal(t, other, got)

		got, ok = translateStrictHintError(cases[0].rawErr, schema, nil)
		assert.False(t, ok)
		assert.Equal(t, cases[0].rawErr, got)
	})

	t.Run("SearchTask and QueryTask Execute translate strict Segcore error", func(t *testing.T) {
		segErr := merr.SegcoreError(int32(merr.CodeInvalidParameter),
			"index_hints cannot be satisfied on field 100 (index 5001, segment 777777, strict mode): capability_mismatch")

		searchLB := shardclient.NewMockLBPolicy(t)
		searchLB.EXPECT().Execute(mock.Anything, mock.Anything).Return(segErr).Once()
		st := &SearchTask{
			SearchRequest:   &internalpb.SearchRequest{Base: &commonpb.MsgBase{MsgID: 1}, Nq: 1},
			request:         &milvuspb.SearchRequest{DbName: "default"},
			schema:          mustNewSchemaInfo(schema),
			lb:              searchLB,
			strictHintItems: strictItems,
		}
		err := st.Execute(context.Background())
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), `index_hints index "idx_title_ng4" on field "title" cannot be satisfied (strict mode): unsupported_op`)
		assert.NotContains(t, err.Error(), "777777")
		assert.NotContains(t, err.Error(), "failed to search")

		queryLB := shardclient.NewMockLBPolicy(t)
		queryLB.EXPECT().Execute(mock.Anything, mock.Anything).Return(segErr).Once()
		qt := &QueryTask{
			RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{MsgID: 2}},
			request:         &milvuspb.QueryRequest{DbName: "default"},
			queryParams:     &queryParams{},
			schema:          mustNewSchemaInfo(schema),
			lb:              queryLB,
			strictHintItems: strictItems,
		}
		err = qt.Execute(context.Background())
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), `index_hints index "idx_title_ng4" on field "title" cannot be satisfied (strict mode): unsupported_op`)
		assert.NotContains(t, err.Error(), "777777")
	})
}
