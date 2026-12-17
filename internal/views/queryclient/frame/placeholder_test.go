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

package frame

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestPackedPlaceholderApplyToSearchRequest(t *testing.T) {
	req := &internalpb.SearchRequest{
		CollectionID: 71, SchemaVersion: 2, Nq: 4, PlaceholderGroup: []byte("input"),
		PartitionIDs: []int64{1, 3}, SerializedExprPlan: []byte("plan"), GuaranteeTimestamp: 520,
		IsIterator: true, CollectSearchReadUsage: true, SearchReadFieldIds: []int64{100, 101},
	}
	req.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 1})
	packed := &PackedPlaceholder{
		Source: PlaceholderFromPK, CollectionID: 71, SchemaVersion: 2,
		OrigNQ: 4, ValidNQ: 2, ValidData: []bool{true, false, false, true}, Nq: 2, PlaceholderGroup: []byte("rows"),
	}
	require.False(t, packed.AllNull())
	before := proto.CloneOf(req)
	got, err := packed.ApplyToSearchRequest(req)
	require.NoError(t, err)
	require.NotSame(t, req, got)
	require.True(t, proto.Equal(before, req))
	require.Same(t, &req.SerializedExprPlan[0], &got.SerializedExprPlan[0])
	before.Nq, before.PlaceholderGroup = 2, []byte("rows")
	require.True(t, proto.Equal(before, got))

	req.IsAdvanced = true
	req.SubReqs = []*internalpb.SubSearchRequest{
		{FieldId: 101, Nq: 3, PlaceholderGroup: []byte("first"), SerializedExprPlan: []byte("filter"), Offset: 2},
		{FieldId: 102, Nq: 4, PlaceholderGroup: []byte("second"), Skip: true, PartitionIDs: []int64{2}},
	}
	req.SubReqs[0].ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 2})
	before = proto.CloneOf(req)
	hybrid := &PackedPlaceholder{
		Source: PlaceholderFromEmbedding, CollectionID: 71, SchemaVersion: 2, Nq: 7,
		SubPlaceholders: []PackedPath{{Nq: 5, PlaceholderGroup: []byte("a")}, {Nq: 6, PlaceholderGroup: []byte("b")}},
	}
	got, err = hybrid.ApplyToSearchRequest(req)
	require.NoError(t, err)
	require.True(t, proto.Equal(before, req))
	before.Nq, before.PlaceholderGroup = 7, nil
	for i, sub := range hybrid.SubPlaceholders {
		require.NotSame(t, req.SubReqs[i], got.SubReqs[i])
		before.SubReqs[i].Nq, before.SubReqs[i].PlaceholderGroup = sub.Nq, sub.PlaceholderGroup
	}
	require.True(t, proto.Equal(before, got))
	require.Same(t, &req.SubReqs[0].SerializedExprPlan[0], &got.SubReqs[0].SerializedExprPlan[0])
}

func TestPackedPlaceholderRejectsDifferentBindingOrLayout(t *testing.T) {
	packed := &PackedPlaceholder{CollectionID: 3, SchemaVersion: 0}
	for _, req := range []*internalpb.SearchRequest{
		{CollectionID: 4},
		{CollectionID: 3, SchemaVersion: 1},
		{CollectionID: 3, SubReqs: []*internalpb.SubSearchRequest{{}}},
	} {
		out, err := packed.ApplyToSearchRequest(req)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.Nil(t, out)
	}
}
