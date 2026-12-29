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

//go:build test

package contextneighbors

import (
	"context"
	"slices"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/integration"
)

func checkContextRPC(ctx context.Context, s *contextSuite, name string, expected []int64) {
	t := s.T()
	const pk = integration.Int64Field
	client := s.Cluster.MilvusClient
	mid := len(expected) / 2
	key := expected[mid]
	req := &milvuspb.QueryContextRequest{
		CollectionName: name, AnchorIds: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{key, key, 42, 999999}}}},
		PartitionBy: []string{"topic"}, OrderBy: []*milvuspb.ContextOrderKey{{Field: "stamp"}, {Field: "priority", Descending: true}, {Field: pk}},
		Before: 2, After: 2, OutputFields: []string{pk}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong.Enum(),
		ScopeFilter: pk + " >= {floor}", ExprTemplateValues: map[string]*schemapb.TemplateValue{"floor": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 100}}},
	}
	read := func() *milvuspb.QueryContextResults {
		res, err := client.QueryContext(ctx, req)
		require.NoError(t, merr.CheckRPCCall(res, err))
		require.True(t, proto.Equal(req.AnchorIds, res.AnchorIds))
		require.Len(t, res.Windows, len(req.AnchorIds.GetIntId().Data))
		return res
	}
	check := func(rows []int64) {
		res := read()
		require.NotZero(t, res.SessionTs)
		require.Len(t, res.FieldsData, 1)
		require.True(t, proto.Equal(res.Windows[0], res.Windows[1]))
		require.True(t, res.Windows[0].Found)
		for _, w := range res.Windows[2:] {
			require.False(t, w.Found)
			require.Empty(t, w.Before)
			require.Empty(t, w.After)
		}
		pos := slices.Index(rows, key)
		values := res.FieldsData[0].GetScalars().GetLongData().Data
		require.Len(t, values, 4)
		require.Len(t, res.Windows[0].Before, 2)
		require.Len(t, res.Windows[0].After, 2)
		for i := 0; i < 2; i++ {
			require.Equal(t, rows[pos-2+i], values[res.Windows[0].Before[i]])
			require.Equal(t, rows[pos+1+i], values[res.Windows[0].After[i]])
		}
	}
	check(expected)

	// Adjacent visible anchors share two neighbors and also select each other.
	original := req.AnchorIds.GetIntId().Data
	req.AnchorIds.GetIntId().Data = []int64{key, expected[mid+1], key}
	shared := read()
	require.Len(t, shared.FieldsData, 1)
	values := shared.FieldsData[0].GetScalars().GetLongData().Data
	require.Len(t, values, 6)
	require.True(t, proto.Equal(shared.Windows[0], shared.Windows[2]))
	for i, w := range shared.Windows[:2] {
		require.True(t, w.Found)
		require.Len(t, w.Before, 2)
		require.Len(t, w.After, 2)
		for j := 0; j < 2; j++ {
			require.Equal(t, expected[mid+i-2+j], values[w.Before[j]])
			require.Equal(t, expected[mid+i+1+j], values[w.After[j]])
		}
	}
	require.Equal(t, shared.Windows[0].Before[1], shared.Windows[1].Before[0])
	require.Equal(t, shared.Windows[0].After[1], shared.Windows[1].After[0])
	req.AnchorIds.GetIntId().Data = []int64{42, 999999}
	missing := read()
	require.NotZero(t, missing.SessionTs)
	require.Len(t, missing.FieldsData, 1)
	require.Equal(t, pk, missing.FieldsData[0].FieldName)
	require.Empty(t, missing.FieldsData[0].GetScalars().GetLongData().Data)
	for _, w := range missing.Windows {
		require.False(t, w.Found)
		require.Empty(t, w.Before)
		require.Empty(t, w.After)
	}
	req.AnchorIds.GetIntId().Data = original
	req.PartitionBy = []string{"topic", "priority"}
	req.OrderBy = []*milvuspb.ContextOrderKey{{Field: "stamp"}, {Field: pk}}
	check(slices.DeleteFunc(slices.Clone(expected), func(id int64) bool { return id%3 != key%3 }))
	// This shape qualifies for native selection. A public RPC must still
	// work when a serving worker only understands ordinary Query plans.
	req.AnchorIds.GetIntId().Data = []int64{key, expected[mid+1], expected[mid+2]}
	multi := read()
	require.Len(t, multi.FieldsData, 1)
	values = multi.FieldsData[0].GetScalars().GetLongData().Data
	for i, w := range multi.Windows {
		require.True(t, w.Found)
		require.Len(t, w.Before, 2)
		require.Len(t, w.After, 2)
		id := req.AnchorIds.GetIntId().Data[i]
		group := slices.DeleteFunc(slices.Clone(expected), func(other int64) bool { return other%3 != id%3 })
		pos := slices.Index(group, id)
		require.GreaterOrEqual(t, pos, 2)
		require.Less(t, pos+2, len(group))
		for j := 0; j < 2; j++ {
			require.Equal(t, group[pos-2+j], values[w.Before[j]])
			require.Equal(t, group[pos+1+j], values[w.After[j]])
		}
	}
	req.AnchorIds.GetIntId().Data = nil
	require.Empty(t, read().FieldsData)
	req.Before = 33
	bad, err := client.QueryContext(ctx, req)
	require.NoError(t, err)
	require.Error(t, merr.Error(bad.Status))
	require.Empty(t, bad.Windows)
	require.Empty(t, bad.FieldsData)
}

func checkStringContextRPC(ctx context.Context, s *contextSuite, name, key, topic string) {
	t := s.T()
	req := &milvuspb.QueryContextRequest{
		CollectionName: name, ConsistencyLevel: commonpb.ConsistencyLevel_Strong.Enum(),
		AnchorIds:   &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{key, key, "missing"}}}},
		ScopeFilter: "topic == {visible}", ExprTemplateValues: map[string]*schemapb.TemplateValue{"visible": {Val: &schemapb.TemplateValue_StringVal{StringVal: topic}}},
		PartitionBy: []string{"topic"}, OrderBy: []*milvuspb.ContextOrderKey{{Field: "stamp"}, {Field: "uid"}}, Before: 1, After: 1, OutputFields: []string{"uid"},
	}
	res, err := s.Cluster.MilvusClient.QueryContext(ctx, req)
	require.NoError(t, merr.CheckRPCCall(res, err))
	require.Len(t, res.Windows, 3)
	require.True(t, proto.Equal(res.Windows[0], res.Windows[1]))
	require.False(t, res.Windows[2].Found)
	require.Len(t, res.FieldsData, 1)
	require.Equal(t, []string{"a", "c"}, res.FieldsData[0].GetScalars().GetStringData().Data)

	req.AnchorIds.GetStrId().Data = []string{"missing", "missing"}
	empty, err := s.Cluster.MilvusClient.QueryContext(ctx, req)
	require.NoError(t, merr.CheckRPCCall(empty, err))
	require.NotZero(t, empty.SessionTs)
	require.Len(t, empty.Windows, 2)
	require.False(t, empty.Windows[0].Found)
	require.False(t, empty.Windows[1].Found)
	require.Len(t, empty.FieldsData, 1)
	require.Equal(t, "uid", empty.FieldsData[0].FieldName)
	require.Empty(t, empty.FieldsData[0].GetScalars().GetStringData().Data)
}
