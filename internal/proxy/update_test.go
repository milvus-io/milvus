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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPKUpdateDisabled(t *testing.T) {
	flag := &Params.ProxyCfg.PKUpdateEnabled
	old := flag.SwapTempValue("false")
	defer flag.SwapTempValue(old)
	result, err := (&Proxy{}).Update(t.Context(), &milvuspb.UpdateRequest{CollectionName: "users"})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(result.GetStatus()), merr.ErrServiceUnimplemented)
	require.False(t, result.GetAcknowledged())
}

func TestPKUpdateWriteAdmission(t *testing.T) {
	for _, name := range []string{"selector", "mixed", "bad-selector", "external-write-target", "eligible", "inactive"} {
		t.Run(name, func(t *testing.T) {
			flag := &Params.ProxyCfg.PKUpdateEnabled
			old := flag.SwapTempValue("true")
			defer flag.SwapTempValue(old)
			env := newDMLAutoLoadEnv(t, "hot", false)
			ctx := env.node.ctx
			info, err := env.node.GetMetaCache().GetCollectionInfo(ctx, "db", "collection", 0)
			require.NoError(t, err)
			s := &schemapb.CollectionSchema{Name: "collection", Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "language", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "64"}}},
				{FieldID: 102, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "64"}, {Key: "enable_analyzer", Value: "true"}, {Key: "multi_analyzer_params", Value: `{"by_field":"language"}`}}},
				{FieldID: 103, Name: "output", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
				{FieldID: 104, Name: "label", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "64"}}},
			}, Functions: []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"text"}, InputFieldIds: []int64{102}, OutputFieldNames: []string{"output"}, OutputFieldIds: []int64{103}}}}
			if name == "external-write-target" {
				s.ExternalSource = "milvus-table://test"
				s.Fields[1].ExternalField = "source_language"
				s.Functions = nil
			}
			if name == "bad-selector" {
				s.Fields[2].TypeParams[2].Value = `{"by_field":"missing"}`
			}
			if name == "inactive" {
				s.Functions = nil
			}
			info.Schema, err = newSchemaInfo(s)
			require.NoError(t, err)
			info.VChannels = []string{"p_100v0"}
			calls := 0
			patch := mockey.Mock((*dmlAutoLoadWAL).AppendMessages).To(func(_ *dmlAutoLoadWAL, _ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
				calls++
				res := types.NewAppendResponseN(len(msgs))
				res.FillAllResponse(types.AppendResponse{AppendResult: &types.AppendResult{TimeTick: 1000}})
				return res
			}).Build()
			defer patch.UnPatch()
			assign := func(field string) *milvuspb.UpdateAssignment {
				return &milvuspb.UpdateAssignment{FieldName: field, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "en"}}}}}
			}
			req := &milvuspb.UpdateRequest{DbName: "db", CollectionName: "collection", PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10}}}}, Assignments: []*milvuspb.UpdateAssignment{assign("language")}}
			if name == "mixed" {
				req.Assignments = append([]*milvuspb.UpdateAssignment{assign("label")}, req.Assignments...)
			}
			if name == "eligible" || name == "bad-selector" {
				req.Assignments = []*milvuspb.UpdateAssignment{assign("label")}
			}
			result, err := env.node.Update(ctx, req)
			require.NoError(t, err)
			if name == "eligible" || name == "inactive" {
				require.NoError(t, merr.Error(result.GetStatus()))
				require.Equal(t, 1, calls)
			} else {
				require.Zero(t, calls)
				require.Error(t, merr.Error(result.GetStatus()))
				if name == "external-write-target" {
					require.Contains(t, result.GetStatus().GetReason(), "update operation is not supported for external collection")
				}
			}
		})
	}
}

func TestPKUpdateUsage(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		enabled, dedicated, multi, fail bool
	}{
		{"legacy", false, false, false, false},
		{"metrics", true, false, false, false},
		{"reporter", false, true, false, false},
		{"both", true, true, false, false},
		{"multiple channels", true, true, true, false},
		{"WAL failure", true, true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			legacy, reporter := configureByteUsage(t, tc.enabled, tc.dedicated)
			flag := &Params.ProxyCfg.PKUpdateEnabled
			old := flag.SwapTempValue("true")
			t.Cleanup(func() { flag.SwapTempValue(old) })
			env := newDMLAutoLoadEnv(t, "hot", false)
			ctx := env.node.ctx
			info, err := env.node.GetMetaCache().GetCollectionInfo(ctx, "db", "collection", 0)
			require.NoError(t, err)
			info.Schema, err = newSchemaInfo(&schemapb.CollectionSchema{Name: "collection", Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int32},
			}})
			require.NoError(t, err)
			pks := []int64{5, 5, 6}
			if tc.multi {
				info.VChannels = []string{"p_100v0", "p_100v1", "p_100v2", "p_100v3"}
				pks = []int64{5, 5, 6, 7, 8, 9, 10, 11, 12, 13}
			}
			var packedKeys []int64
			var shards int
			appendMock := mockey.Mock((*dmlAutoLoadWAL).AppendMessages).To(func(_ *dmlAutoLoadWAL, _ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
				shards = len(msgs)
				for _, m := range msgs {
					body := message.MustAsMutableUpdateMessageV2(m).MustBody()
					packedKeys = append(packedKeys, body.GetPrimaryKeys().GetIntId().GetData()...)
				}
				res := types.NewAppendResponseN(len(msgs))
				if tc.fail {
					res.FillAllError(merr.ErrServiceUnavailable)
				} else {
					res.FillAllResponse(types.AppendResponse{AppendResult: &types.AppendResult{TimeTick: 1000}})
				}
				return res
			}).Build()
			defer appendMock.UnPatch()
			req := &milvuspb.UpdateRequest{
				DbName: "db", CollectionName: "collection",
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
				Assignments: []*milvuspb.UpdateAssignment{{FieldName: "age", Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 18}}}}}},
			}
			counter := metrics.ProxyWriteUsageBytes.WithLabelValues(paramtable.GetStringNodeID(), hookutil.OpTypeUpdate, "db")
			keyCounter := metrics.ProxyUpdateKeys.WithLabelValues(paramtable.GetStringNodeID())
			keysBefore := testutil.ToFloat64(keyCounter)
			before := testutil.ToFloat64(counter)
			size := proto.Size(req)
			result, err := env.node.Update(ctx, req)
			require.NoError(t, err)
			require.ElementsMatch(t, pks[1:], packedKeys)
			if tc.multi {
				require.Greater(t, shards, 1)
			}
			if tc.fail {
				require.Error(t, merr.Error(result.GetStatus()))
				require.Empty(t, legacy.reports)
				require.Empty(t, reporter.reports)
				require.Equal(t, before, testutil.ToFloat64(counter))
				require.Equal(t, keysBefore, testutil.ToFloat64(keyCounter))
				return
			}
			require.NoError(t, merr.Error(result.GetStatus()))
			require.EqualValues(t, len(pks), result.GetUpdateCnt())
			require.Equal(t, float64(len(pks)), testutil.ToFloat64(keyCounter)-keysBefore)
			// Count submitted INT64 keys, including duplicates, and one shared INT32 literal.
			want := int64(len(pks)*8 + 4)
			selected, unused := legacy, reporter
			if tc.dedicated {
				selected, unused = reporter, legacy
			}
			require.Empty(t, unused.reports)
			require.Len(t, selected.reports, 1)
			report := selected.reports[0].(map[string]any)
			require.Equal(t, hookutil.OpTypeUpdate, report[hookutil.OpTypeKey])
			require.Equal(t, result.GetUpdateCnt(), report[hookutil.SuccessCntKey])
			require.Equal(t, size, report[hookutil.RequestDataSizeKey])
			require.Equal(t, 0, report[hookutil.FailCntKey])
			require.Equal(t, selected.value, GetCostValue(result.GetStatus()))
			if tc.dedicated {
				require.Equal(t, want, report[hookutil.WriteBytesKey])
			} else {
				require.NotContains(t, report, hookutil.WriteBytesKey)
			}
			if !tc.enabled && !tc.dedicated {
				want = 0
			}
			require.Equal(t, float64(want), testutil.ToFloat64(counter)-before)
		})
	}
}
