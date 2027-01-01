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

package planview

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func termPlan(n int) *planpb.PlanNode {
	terms := &planpb.TermExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100}}
	for i := 0; i < n; i++ {
		terms.Values = append(terms.Values, &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: fmt.Sprintf("c%08d.example", i)}})
	}
	anns := &planpb.VectorANNS{
		VectorType: planpb.VectorType_FloatVector, FieldId: 101,
		Predicates: &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: terms}},
		QueryInfo:  &planpb.QueryInfo{Topk: 20, MetricType: "IP"}, PlaceholderTag: "$0",
	}
	return &planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: anns}, OutputFieldIds: []int64{100, 101}}
}

func TestPlanViewRoundTrip(t *testing.T) {
	for _, n := range []int{1, 10_000} {
		p := termPlan(n)
		// Unknown metadata and filter fields must survive mixed-version forwarding.
		anns := p.GetVectorAnns()
		for _, msg := range []proto.Message{p, anns, anns.GetQueryInfo(), anns.GetPredicates()} {
			msg.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 127, protowire.BytesType), []byte("future")))
		}
		data, err := proto.Marshal(p)
		require.NoError(t, err)
		original := bytes.Clone(data)
		v, err := Decode(data)
		require.NoError(t, err)
		require.NotNil(t, v.Plan.GetVectorAnns().GetPredicates())
		require.Nil(t, v.Plan.GetVectorAnns().GetPredicates().GetExpr())
		raw, err := proto.Marshal(anns.GetPredicates())
		require.NoError(t, err)
		require.Equal(t, raw, v.predicate)
		filter, err := v.DecodePredicate()
		require.NoError(t, err)
		require.True(t, proto.Equal(anns.GetPredicates(), filter))
		require.Nil(t, v.Plan.GetVectorAnns().GetPredicates().GetExpr())
		// Exercise a change of the length prefix on both sides of 16 KiB.
		for _, size := range []int{0, 16384, 1} {
			params := strings.Repeat("x", size)
			v.Plan.GetVectorAnns().GetQueryInfo().SearchParams = params
			anns.GetQueryInfo().SearchParams = params
			got, err := v.Marshal()
			require.NoError(t, err)
			want, err := proto.Marshal(p)
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
		require.Equal(t, original, data)
	}
}

func TestPlanViewFallback(t *testing.T) {
	wrap := func(field protowire.Number, data []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, field, protowire.BytesType), data)
	}
	ann := func(data []byte) []byte { return wrap(1, data) }
	pred := wrap(3, wrap(12, nil))
	// Include non-canonical ordering, repeated embedded messages (merge)
	// and competing oneof members (last one wins).
	for _, data := range [][]byte{
		nil, wrap(4, nil), ann(nil), ann(wrap(3, nil)),
		ann(append(wrap(4, nil), pred...)),
		ann(append(bytes.Clone(pred), pred...)),
		append(ann(pred), ann(wrap(4, nil))...),
		append(ann(pred), wrap(4, nil)...),
		append(wrap(2, nil), ann(pred)...),
		ann([]byte{0x18, 1}), // wrong wire type is an unknown field
	} {
		var want, got planpb.PlanNode
		require.NoError(t, proto.Unmarshal(data, &want))
		v, err := Decode(data)
		require.NoError(t, err)
		filter, err := v.DecodePredicate()
		require.NoError(t, err)
		require.True(t, proto.Equal(want.GetVectorAnns().GetPredicates(), filter), "wire %x", data)
		out, err := v.Marshal()
		require.NoError(t, err)
		require.NoError(t, proto.Unmarshal(out, &got))
		require.True(t, proto.Equal(&want, &got), "wire %x", data)
	}
	for _, data := range [][]byte{{0xff}, ann([]byte{0xff}), ann(wrap(3, []byte{0xff})), append(ann(pred), 0xff)} {
		_, err := Decode(data)
		require.Error(t, err)
	}
}

func TestPlanViewRejectsPredicateReplacement(t *testing.T) {
	plan := termPlan(3)
	for _, pred := range []*planpb.Expr{plan.GetVectorAnns().GetPredicates(), {}} {
		plan.GetVectorAnns().Predicates = pred
		data, err := proto.Marshal(plan)
		require.NoError(t, err)
		v, err := Decode(data)
		require.NoError(t, err)
		v.Plan.GetVectorAnns().Predicates = nil
		_, err = v.Marshal()
		require.Error(t, err)
	}
}

func BenchmarkPlanMetadata(b *testing.B) {
	for _, n := range []int{1, 10000} {
		raw, err := proto.Marshal(termPlan(n))
		if err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("full/%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var plan planpb.PlanNode
				if err := proto.Unmarshal(raw, &plan); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("view/%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := Decode(raw); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
