// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package segcore_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/function/grep"
	"github.com/milvus-io/milvus/internal/util/function/grep/native"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGrepSegmentAdapter(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	initcore.InitLocalChunkManager(filepath.Join(paramtable.Get().LocalStorageCfg.Path.GetValue(), typeutil.QueryNodeRole))
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	initcore.InitTieredStorage(paramtable.Get())
	for _, dataType := range []schemapb.DataType{schemapb.DataType_VarChar, schemapb.DataType_Text} {
		t.Run(dataType.String(), func(t *testing.T) {
			schema := &schemapb.CollectionSchema{Name: "grep", Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "text", DataType: dataType, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "65535"}}},
			}}
			collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 100, Schema: schema})
			require.NoError(t, err)
			defer collection.Release()
			segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: collection, SegmentID: 100, SegmentType: segcore.SegmentTypeGrowing})
			require.NoError(t, err)
			defer segment.Release()
			_, err = segment.Insert(context.Background(), &segcore.InsertRequest{RowIDs: []int64{0, 1, 2, 3}, Timestamps: []uint64{1, 1, 1, 1}, Record: &segcorepb.InsertRecord{NumRows: 4, FieldsData: []*schemapb.FieldData{
				{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{0, 1, 2, 3}}}}}},
				{FieldId: 101, Type: dataType, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{ValidData: []bool{true, false, true, true}, Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"nothing", "timeout", "超时 timeout", "timeout\ntimeout timeout"}}}}}},
			}}})
			require.NoError(t, err)
			pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer pool.AssertSize(t, 0)
			b := array.NewInt64Builder(pool)
			b.AppendValues([]int64{0, 1, 2, 3}, nil)
			offsets := b.NewInt64Array()
			b.Release()
			defer offsets.Release()
			adapter := segcore.NewGrepSegment(segment)
			spec, err := grep.Parse("-e timeout", 65536)
			require.NoError(t, err)
			req := native.ScanRequest{FieldID: 101, Limit: 1, Spec: *spec, CompileLimits: native.CompileLimits{MaxRegexBytes: 1048576, MaxDFACacheBytes: 1048576}, ExecutionLimits: native.ExecutionLimits{BatchSize: 128, MaxResultBytes: 1048576}}
			result, err := scanGrepOffsets(context.Background(), adapter, offsets, req)
			require.NoError(t, err)
			require.Equal(t, []int{2}, result.Positions)
			require.True(t, arrow.TypeEqual(native.GrepDetailsType(), result.Details.DataType()))
			result.Release()
			t.Run("output shaping", func(t *testing.T) {
				for _, tc := range []struct{ flags, first, second string }{
					{"-o -M7", `{"items":[{"type":"match","text":"timeout","absolute_offset":7,"line_number":1,"starts":[0],"ends":[7]}]}`, ""},
					{"-M7", `{"items":[{"type":"match","text":"","absolute_offset":0,"line_number":1,"starts":[],"ends":[]}]}`, ""},
					{"-c", `{"count":1}`, `{"count":2}`},
					{"-co", `{"count":1}`, `{"count":3}`},
					{"-oc -M1", `{"count":1}`, `{"count":3}`},
					{"-co -m1", `{"count":1}`, `{"count":1}`},
					{"-l -co", "{}", "{}"},
				} {
					spec, err := grep.Parse(tc.flags+" -e timeout", 65536)
					require.NoError(t, err)
					scan := req
					scan.Spec, scan.Limit = *spec, 2
					got, err := scanGrepOffsets(context.Background(), adapter, offsets, scan)
					require.NoError(t, err)
					require.Equal(t, []int{2, 3}, got.Positions)
					details := got.Details.(*array.Binary)
					require.JSONEq(t, tc.first, string(details.Value(0)), tc.flags)
					if tc.second != "" {
						require.JSONEq(t, tc.second, string(details.Value(1)), tc.flags)
					}
					got.Release()
				}
			})
			t.Run("soft scan threshold", func(t *testing.T) {
				request := req
				request.Limit = 100
				request.ExecutionLimits.MaxScanRows = 1
				request.ExecutionLimits.BatchSize = 1
				limited, err := scanGrepOffsets(context.Background(), adapter, offsets, request)
				require.NoError(t, err)
				require.Empty(t, limited.Positions)
				limited.Release()
				request.ExecutionLimits.BatchSize = 128
				complete, err := scanGrepOffsets(context.Background(), adapter, offsets, request)
				require.NoError(t, err)
				require.Equal(t, []int{2, 3}, complete.Positions)
				complete.Release()
			})
			t.Run("record batch companion columns and sliced offsets", func(t *testing.T) {
				lists := array.NewListBuilder(pool, arrow.PrimitiveTypes.Int32)
				for i := 0; i < 3; i++ {
					lists.Append(true)
					lists.ValueBuilder().(*array.Int32Builder).AppendValues([]int32{1, 3}, nil)
				}
				list := lists.NewArray()
				lists.Release()
				slice := array.NewSlice(offsets, 1, 4)
				record := array.NewRecord(arrow.NewSchema([]arrow.Field{
					{Name: "$query_element_indices", Type: list.DataType()},
					{Name: "$seg_offset", Type: arrow.PrimitiveTypes.Int64},
				}, nil), []arrow.Array{list, slice}, 3)
				list.Release()
				slice.Release()
				result, err := adapter.ScanGrep(context.Background(), record, req)
				record.Release()
				require.NoError(t, err)
				defer result.Release()
				require.Equal(t, []int{1}, result.Positions)
				require.Equal(t, 1, result.Details.Len())
			})
			t.Run("inverted index option falls back without sealed text index", func(t *testing.T) {
				request := req
				request.UseInvertedIndex = true
				got, err := scanGrepOffsets(context.Background(), adapter, offsets, request)
				require.NoError(t, err)
				defer got.Release()
				require.Equal(t, []int{2}, got.Positions)
			})

			t.Run("element quota counts only matching documents", func(t *testing.T) {
				lists := array.NewListBuilder(pool, arrow.PrimitiveTypes.Int32)
				for _, count := range []int{10, 10, 4, 2} {
					lists.Append(true)
					lists.ValueBuilder().(*array.Int32Builder).AppendValues(make([]int32, count), nil)
				}
				values := lists.NewArray()
				lists.Release()
				record := array.NewRecord(arrow.NewSchema([]arrow.Field{
					{Name: types.QueryElementIndicesFieldName, Type: values.DataType()},
					{Name: types.SegOffsetFieldName, Type: arrow.PrimitiveTypes.Int64},
				}, nil), []arrow.Array{values, offsets}, 4)
				values.Release()
				defer record.Release()
				for _, tc := range []struct {
					limit     int64
					positions []int
				}{
					{2, []int{2}}, {4, []int{2}}, {5, []int{2, 3}}, {100, []int{2, 3}},
				} {
					request := req
					request.Limit = tc.limit
					got, err := adapter.ScanGrep(context.Background(), record, request)
					require.NoError(t, err)
					require.Equal(t, tc.positions, got.Positions)
					got.Release()
				}
				// No element column retains document-count semantics.
				request := req
				request.Limit = 2
				got, err := scanGrepOffsets(context.Background(), adapter, offsets, request)
				require.NoError(t, err)
				require.Equal(t, []int{2, 3}, got.Positions)
				got.Release()
			})
			t.Run("context and request buffers", func(t *testing.T) {
				for _, tc := range []struct {
					args      string
					matchLine int
				}{
					{"-A1 -e '^timeout$'", 0},
					{"-B1 -e 'timeout timeout'", 1},
					{"-C1 -m1 -e timeout", 0},
				} {
					spec, err := grep.Parse(tc.args, 65536)
					require.NoError(t, err)
					request := req
					request.Spec = *spec
					request.Limit = 4
					request.ExecutionLimits.BatchSize = 1
					result, err := scanGrepOffsets(context.Background(), adapter, offsets, request)
					require.NoError(t, err)
					var lines []struct {
						Type            string `json:"type"`
						Content         string `json:"text"`
						Starts          []int  `json:"starts"`
						LineNumber      int    `json:"line_number"`
						LineStartOffset int    `json:"absolute_offset"`
					}
					require.NoError(t, json.Unmarshal(result.Details.(*array.Binary).Value(result.Details.Len()-1), &struct {
						Items any `json:"items"`
					}{Items: &lines}))
					result.Release()
					require.Len(t, lines, 2)
					require.Equal(t, "timeout\n", lines[0].Content)
					require.Equal(t, "timeout timeout", lines[1].Content)
					require.Equal(t, "match", lines[tc.matchLine].Type)
					require.NotEmpty(t, lines[tc.matchLine].Starts)
					if tc.args == "-C1 -m1 -e timeout" {
						require.Equal(t, "match", lines[1].Type)
						require.Equal(t, []int{0, 8}, lines[1].Starts)
					} else {
						require.Equal(t, "context", lines[1-tc.matchLine].Type)
						require.Empty(t, lines[1-tc.matchLine].Starts)
					}
					require.Equal(t, 2, lines[1].LineNumber)
					require.Equal(t, 8, lines[1].LineStartOffset)
				}
				// The packed request also supports an empty pattern buffer.
				spec, err := grep.Parse(`-C1 -e ""`, 65536)
				require.NoError(t, err)
				request := req
				request.Spec = *spec
				result, err := scanGrepOffsets(context.Background(), adapter, offsets, request)
				require.NoError(t, err)
				result.Release()
			})
			t.Run("line end zero-width spans", func(t *testing.T) {
				for _, arguments := range []string{`-e '$'`, `-C1 -e '$'`} {
					spec, err := grep.Parse(arguments, 65536)
					require.NoError(t, err)
					request := req
					request.Spec = *spec
					result, err := scanGrepOffsets(context.Background(), adapter, offsets, request)
					require.NoError(t, err)
					defer result.Release()
					require.Equal(t, []int{0}, result.Positions)
					var lines []struct {
						Type    string  `json:"type"`
						Content string  `json:"text"`
						Starts  []int64 `json:"starts"`
						Ends    []int64 `json:"ends"`
					}
					require.NoError(t, json.Unmarshal(result.Details.(*array.Binary).Value(0), &struct {
						Items any `json:"items"`
					}{Items: &lines}))
					require.Len(t, lines, 1)
					require.Equal(t, "match", lines[0].Type)
					require.Equal(t, "nothing", lines[0].Content)
					require.NotNil(t, lines[0].Starts)
					require.Equal(t, []int64{7}, lines[0].Starts)
					require.NotNil(t, lines[0].Ends)
					require.Equal(t, []int64{7}, lines[0].Ends)
				}
			})
			t.Run("per-field max-count", func(t *testing.T) {
				for _, tc := range []struct {
					args            string
					rows, lastLines int
				}{
					{"-m1 -e timeout", 2, 1},
					{"--max-count=2 -e timeout", 2, 2},
					{"-e timeout", 2, 2},
					{"-m0 -e timeout", 0, 0},
					{"-m0 -e '['", 0, 0},
					{"-m1 --max-count=+0 -C+1 -e '['", 0, 0},
					{"-m0 -e 'a\nb'", 0, 0},
					{"-Fm1 -e 'a\nb' -m=+0", 0, 0},
					{"-m18446744073709551615 -e timeout", 2, 2},
				} {
					spec, err := grep.Parse(tc.args, 65536)
					require.NoError(t, err)
					request := req
					request.Spec = *spec
					request.Limit = 4
					request.ExecutionLimits.BatchSize = 1
					result, err := scanGrepOffsets(context.Background(), adapter, offsets, request)
					require.NoError(t, err)
					require.Len(t, result.Positions, tc.rows)
					if tc.rows > 0 {
						require.Equal(t, []int{2, 3}, result.Positions)
						var lines []struct {
							Type   string `json:"type"`
							Starts []int  `json:"starts"`
						}
						require.NoError(t, json.Unmarshal(result.Details.(*array.Binary).Value(1), &struct {
							Items any `json:"items"`
						}{Items: &lines}))
						require.Len(t, lines, tc.lastLines)
						if tc.lastLines == 2 {
							require.Equal(t, "match", lines[1].Type)
							require.Equal(t, []int{0, 8}, lines[1].Starts)
						}
					}
					result.Release()
				}
			})
			t.Run("zero max-count keeps validation and cancellation", func(t *testing.T) {
				for _, arguments := range []string{`-e '['`, `-m1 -e '['`, `-m0 -m1 -e '['`} {
					spec, err := grep.Parse(arguments, 65536)
					require.NoError(t, err)
					request := req
					request.Spec = *spec
					result, err := scanGrepOffsets(context.Background(), adapter, offsets, request)
					require.Nil(t, result)
					require.Error(t, err)
					require.Equal(t, merr.InputError, merr.GetErrorType(err))
				}
				spec, err := grep.Parse(`-m0 -e '['`, 65536)
				require.NoError(t, err)
				request := req
				request.Spec = *spec
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				result, err := scanGrepOffsets(ctx, adapter, offsets, request)
				require.Nil(t, result)
				require.ErrorIs(t, err, context.Canceled)
			})
			t.Run("errors", func(t *testing.T) {
				zeroSpec := req
				zeroSpec.Spec = grep.Spec{}
				result, err := scanGrepOffsets(context.Background(), adapter, offsets, zeroSpec)
				require.Nil(t, result)
				require.ErrorIs(t, err, merr.ErrServiceInternal)
				invalid := req
				invalidSpec, err := grep.Parse("-e '['", 65536)
				require.NoError(t, err)
				invalid.Spec = *invalidSpec
				result, err = scanGrepOffsets(context.Background(), adapter, offsets, invalid)
				require.Nil(t, result)
				require.Error(t, err)
				require.Equal(t, merr.InputError, merr.GetErrorType(err))
				invalid = req
				invalid.ExecutionLimits.MaxResultBytes = 1
				result, err = scanGrepOffsets(context.Background(), adapter, offsets, invalid)
				require.Nil(t, result)
				require.Error(t, err)
				require.Equal(t, merr.InputError, merr.GetErrorType(err))
				require.Equal(t, int32(merr.CodeInvalidParameter), merr.Code(err))
				require.Contains(t, err.Error(), "quotaAndLimits.limits.maxOutputSize=1 bytes")
				require.Contains(t, err.Error(), "resource limit exceeded: ResultBytes")
				invalid = req
				compileSpec, err := grep.Parse("-e '[a-z]+'", 65536)
				require.NoError(t, err)
				invalid.Spec = *compileSpec
				invalid.CompileLimits.MaxRegexBytes = 1
				result, err = scanGrepOffsets(context.Background(), adapter, offsets, invalid)
				require.Nil(t, result)
				require.Error(t, err)
				require.Equal(t, merr.InputError, merr.GetErrorType(err))
				require.Equal(t, int32(merr.CodeInvalidParameter), merr.Code(err))
				require.Contains(t, err.Error(), "function.grep.maxRegexBytes=1 bytes")
				// Preserve classification through the status serialization used by RPCs.
				remote := merr.Error(merr.Status(err))
				require.Equal(t, merr.InputError, merr.GetErrorType(remote))
				require.False(t, merr.IsRetryableErr(remote))
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				result, err = scanGrepOffsets(ctx, adapter, offsets, req)
				require.Nil(t, result)
				require.ErrorIs(t, err, context.Canceled)
				deadlineCtx, deadlineCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				defer deadlineCancel()
				result, err = scanGrepOffsets(deadlineCtx, adapter, offsets, req)
				require.Nil(t, result)
				require.ErrorIs(t, err, context.DeadlineExceeded)
			})
			t.Run("invalid offsets", func(t *testing.T) {
				for _, null := range []bool{false, true} {
					builder := array.NewInt64Builder(pool)
					if null {
						builder.AppendNull()
					} else {
						builder.Append(-1)
					}
					invalidOffsets := builder.NewInt64Array()
					builder.Release()
					result, err := scanGrepOffsets(context.Background(), adapter, invalidOffsets, req)
					invalidOffsets.Release()
					require.Nil(t, result)
					require.Error(t, err)
					require.Equal(t, merr.SystemError, merr.GetErrorType(err))
					if null {
						require.ErrorIs(t, err, merr.ErrServiceInternal)
						require.Contains(t, err.Error(), "non-null Int64")
					} else {
						require.Equal(t, int32(merr.CodeUnexpectedError), merr.Code(err))
						require.Contains(t, err.Error(), "grep offset out of range")
					}
				}
			})
			t.Run("request cancellation after entry", func(t *testing.T) {
				builder := array.NewInt64Builder(pool)
				builder.AppendValues(make([]int64, 1000000), nil) // Repeated nonmatching row.
				manyOffsets := builder.NewInt64Array()
				builder.Release()
				defer manyOffsets.Release()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				// The guard starts observing Done only after ScanGrep's entry
				// check. Cancel there so this exercises the native error path,
				// rather than racing a timer against the Go entry check.
				result, err := scanGrepOffsets(grepCancelOnDoneContext{Context: ctx, cancel: cancel}, adapter, manyOffsets, req)
				require.Nil(t, result)
				require.ErrorIs(t, ctx.Err(), context.Canceled)
				require.ErrorIs(t, err, merr.ErrSegcoreFollyCancel)
				result, err = scanGrepOffsets(context.Background(), adapter, offsets, req)
				require.NoError(t, err)
				result.Release()
			})
			t.Run("parallel calls have independent limits", func(t *testing.T) {
				const count = 4
				results := make([]*native.ScanResult, count)
				errors := make([]error, count)
				var wg sync.WaitGroup
				for i := 0; i < count; i++ {
					wg.Add(1)
					go func(i int) {
						defer wg.Done()
						results[i], errors[i] = scanGrepOffsets(context.Background(), adapter, offsets, req)
					}(i)
				}
				wg.Wait()
				for i := range results {
					if results[i] != nil {
						defer results[i].Release()
					}
					require.NoError(t, errors[i])
					require.Equal(t, []int{2}, results[i].Positions)
				}
			})
			// Exercise the real GrepOp/row-selection path, not only the native bridge.
			repr := &chain.OperatorRepr{Type: types.OpTypeGrep, Inputs: []string{"text"}, Outputs: []string{"matches"}, Params: map[string]*schemapb.FunctionParamValue{
				"arguments": {Value: &schemapb.FunctionParamValue_StringValue{StringValue: "-e timeout"}},
			}}
			op, err := chain.NewGrepOpFromReprWithContext(repr, types.FunctionBuildContext{QueryScan: &types.QueryScanBuildContext{FieldID: 101, QueryLimit: 1, Segment: adapter}})
			require.NoError(t, err)
			builder := chain.NewDataFrameBuilder().SetChunkSizes([]int64{4})
			require.NoError(t, builder.AddColumnFromChunks(types.SegOffsetFieldName, []arrow.Array{offsets}))
			input := builder.Build()
			builder.Release()
			defer input.Release()
			fc := chain.NewFuncChainWithAllocator(pool).SetStage(types.StageQueryScan).Add(op)
			output, err := fc.Execute(input)
			require.NoError(t, err)
			defer output.Release()
			require.Equal(t, int64(1), output.NumRows())
			require.Equal(t, []int64{2}, output.Column(types.SegOffsetFieldName).Chunk(0).(*array.Int64).Int64Values())
			details := output.Column("matches").Chunk(0).(*array.Binary)
			var lines []struct {
				Content string `json:"text"`
			}
			require.NoError(t, json.Unmarshal(details.Value(0), &struct {
				Items any `json:"items"`
			}{Items: &lines}))
			require.Equal(t, "超时 timeout", lines[0].Content)
			// Exercise native Binary -> Op logical metadata -> JSON FieldData.
			finalBuilder := chain.NewDataFrameBuilder().SetChunkSizes(output.ChunkSizes())
			require.NoError(t, finalBuilder.AddColumnFrom(output, "matches"))
			for _, name := range []string{types.IDFieldName, types.TimestampFieldName} {
				values := array.NewInt64Builder(pool)
				values.Append(2)
				require.NoError(t, finalBuilder.AddColumnFromChunks(name, []arrow.Array{values.NewArray()}))
				values.Release()
			}
			finalFrame := finalBuilder.Build()
			finalBuilder.Release()
			exported, err := chain.ToRetrieveResults(finalFrame)
			finalFrame.Release()
			require.NoError(t, err)
			require.Len(t, exported.ComputedResults, 1)
			require.Equal(t, schemapb.DataType_JSON, exported.ComputedResults[0].Type)
			require.Zero(t, exported.ComputedResults[0].FieldId)
			require.JSONEq(t, `{"items":[{"type":"match","line_number":1,"starts":[7],"ends":[14],"text":"超时 timeout","absolute_offset":0}]}`,
				string(exported.ComputedResults[0].GetScalars().GetJsonData().Data[0]))
			t.Run("JSON output budgets", func(t *testing.T) {
				// Escaping makes the C++ JSON output larger than the Rust result.
				text := strings.Repeat("\\", 1024) + "timeout"
				_, err := segment.Insert(context.Background(), &segcore.InsertRequest{
					RowIDs: []int64{4}, Timestamps: []uint64{1},
					Record: &segcorepb.InsertRecord{NumRows: 1, FieldsData: []*schemapb.FieldData{
						{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{4}}}}}},
						{FieldId: 101, Type: dataType, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{ValidData: []bool{true}, Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{text}}}}}},
					}},
				})
				require.NoError(t, err)
				b := array.NewInt64Builder(pool)
				b.AppendValues([]int64{4, 3}, nil)
				candidates := b.NewInt64Array()
				b.Release()
				defer candidates.Release()
				scan := req
				scan.ExecutionLimits.BatchSize = 1
				first, err := scanGrepOffsets(context.Background(), adapter, candidates, scan)
				require.NoError(t, err)
				jsonBytes := uint64(len(first.Details.(*array.Binary).Value(0))) + 16
				first.Release()
				for _, flags := range []string{"-o", "-M16"} {
					spec, err := grep.Parse(flags+" -e timeout", 65536)
					require.NoError(t, err)
					shaped := scan
					shaped.Spec = *spec
					shaped.ExecutionLimits.MaxResultBytes = 512
					got, err := scanGrepOffsets(context.Background(), adapter, candidates, shaped)
					require.NoError(t, err)
					require.Equal(t, []int{0}, got.Positions)
					got.Release()
				}
				for _, tc := range []struct {
					name   string
					budget uint64
					reason string
				}{
					{"full line exceeds native budget", 512, "ResultBytes"},
					{"JSON expansion exceeds budget", 1800, "actual="},
					{"no budget for next batch", jsonBytes, "remaining=0 bytes"},
				} {
					t.Run(tc.name, func(t *testing.T) {
						scan.Limit = 2
						scan.ExecutionLimits.MaxResultBytes = tc.budget
						result, err := scanGrepOffsets(context.Background(), adapter, candidates, scan)
						defer result.Release()
						require.Nil(t, result)
						require.Error(t, err)
						require.Contains(t, err.Error(), tc.reason)
						require.Equal(t, int32(merr.CodeInvalidParameter), merr.Code(err))
						remote := merr.Error(merr.Status(err))
						require.Equal(t, merr.InputError, merr.GetErrorType(remote))
						require.False(t, merr.IsRetryableErr(remote))
					})
				}
			})
		})
	}
}

// Cancel when the native cancellation guard subscribes, after the Go entry
// check has observed a live context. The underlying context owns all state.
type grepCancelOnDoneContext struct {
	context.Context
	cancel context.CancelFunc
}

func (ctx grepCancelOnDoneContext) Done() <-chan struct{} {
	ctx.cancel()
	return ctx.Context.Done()
}

// Keep scalar-offset fixtures concise while exercising the RecordBatch ABI.
func scanGrepOffsets(ctx context.Context, segment native.Segment, offsets *array.Int64, req native.ScanRequest) (*native.ScanResult, error) {
	record := array.NewRecord(arrow.NewSchema([]arrow.Field{{Name: "$seg_offset", Type: arrow.PrimitiveTypes.Int64}}, nil), []arrow.Array{offsets}, int64(offsets.Len()))
	defer record.Release()
	return segment.ScanGrep(ctx, record, req)
}

func TestGrepSegmentInputContract(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	initcore.InitLocalChunkManager(filepath.Join(paramtable.Get().LocalStorageCfg.Path.GetValue(), typeutil.QueryNodeRole))
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
	const (
		textID      = 101
		payloadID   = 102
		secondaryID = 103
	)
	schema := &schemapb.CollectionSchema{Name: "grep_json", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: textID, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "65535"}}},
		{FieldID: payloadID, Name: "payload", DataType: schemapb.DataType_JSON, Nullable: true},
		{FieldID: secondaryID, Name: "secondary", DataType: schemapb.DataType_JSON},
	}}
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 101, Schema: schema})
	require.NoError(t, err)
	defer collection.Release()
	segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: collection, SegmentID: 101, SegmentType: segcore.SegmentTypeGrowing})
	require.NoError(t, err)
	defer segment.Release()
	adapter := segcore.NewGrepSegment(segment)
	pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer pool.AssertSize(t, 0)
	builder := array.NewInt64Builder(pool)
	builder.Append(0)
	offsets := builder.NewInt64Array()
	builder.Release()
	defer offsets.Release()
	normal, err := grep.Parse("-e timeout", 65536)
	require.NoError(t, err)
	zero, err := grep.Parse("-m0 -e timeout", 65536)
	require.NoError(t, err)
	base := native.ScanRequest{
		Limit:           1,
		CompileLimits:   native.CompileLimits{MaxRegexBytes: 1048576, MaxDFACacheBytes: 1048576},
		ExecutionLimits: native.ExecutionLimits{BatchSize: 128, MaxResultBytes: 1048576},
	}
	for _, tc := range []struct {
		name    string
		field   int64
		pointer string
	}{
		{"int64", 100, ""},
		{"pointer on int64", 100, "/a"},
		{"path on text", textID, "/message"},
		{"pointer on text", textID, "/a"},
		{"missing slash", payloadID, "message"},
		{"bad escape", payloadID, "/a~2b"},
		{"trailing tilde", payloadID, "/a~"},
		{"embedded NUL", payloadID, "/a\x00b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := base
			req.FieldID, req.JSONPointer = tc.field, tc.pointer
			for _, spec := range []*grep.Spec{normal, zero} {
				req.Spec = *spec
				result, err := scanGrepOffsets(context.Background(), adapter, offsets, req)
				require.Nil(t, result)
				require.Equal(t, merr.SystemError, merr.GetErrorType(err))
				require.Equal(t, int32(merr.CodeUnexpectedError), merr.Code(err), "%v", err)
			}
		})
	}
	for name, id := range map[string]int64{"payload": payloadID, "secondary": secondaryID} {
		for _, pointer := range []string{"", "/message", "/a~1b/~0events/0/msg"} {
			t.Run(name+pointer, func(t *testing.T) {
				req := base
				req.FieldID, req.JSONPointer, req.Spec = id, pointer, *zero
				result, err := scanGrepOffsets(context.Background(), adapter, offsets, req)
				require.NoError(t, err)
				require.Empty(t, result.Positions)
				require.Zero(t, result.Details.Len())
				result.Release()

				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				result, err = scanGrepOffsets(ctx, adapter, offsets, req)
				require.Nil(t, result)
				require.ErrorIs(t, err, context.Canceled)
			})
		}
	}

	const reference = `{"error_code":500,"message":"ok\nerror"}`
	// Preserve the decoded key while avoiding a second raw document match.
	const other = `{"\u0065rror_code":200,"message":"ok"}`
	const escaped = `{"a/b":{"~events":[{"msg":"hit"}]}}`
	jsonField := func(id int64, first, second string) *schemapb.FieldData {
		rows := [][]byte{
			[]byte(first), []byte(second), []byte(escaped),
			[]byte(`{"message":123}`), []byte(`{"message":""}`),
			[]byte(`{"message":"\uD800"}`), []byte(reference),
		}
		scalars := &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: rows}}}
		if id == payloadID {
			scalars.ValidData = []bool{true, true, true, true, true, true, false}
		}
		return &schemapb.FieldData{FieldId: id, Type: schemapb.DataType_JSON, Field: &schemapb.FieldData_Scalars{Scalars: scalars}}
	}
	ids := []int64{0, 1, 2, 3, 4, 5, 6}
	_, err = segment.Insert(context.Background(), &segcore.InsertRequest{
		RowIDs:     ids,
		Timestamps: []uint64{1, 1, 1, 1, 1, 1, 1},
		Record: &segcorepb.InsertRecord{
			NumRows: 7,
			FieldsData: []*schemapb.FieldData{
				{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}}}}},
				{FieldId: textID, Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: make([]string, len(ids))}}}}},
				jsonField(payloadID, reference, other),
				jsonField(secondaryID, other, reference),
			},
		},
	})
	require.NoError(t, err)
	scan := func(ctx context.Context, id int64, rows []int64, pointer, pattern string) (*native.ScanResult, error) {
		b := array.NewInt64Builder(pool)
		b.AppendValues(rows, nil)
		input := b.NewInt64Array()
		b.Release()
		defer input.Release()
		spec, err := grep.Parse(pattern, 65536)
		require.NoError(t, err)
		req := base
		req.FieldID, req.Spec, req.JSONPointer, req.Limit = id, *spec, pointer, 100
		return scanGrepOffsets(ctx, adapter, input, req)
	}
	for pos, id := range []int64{payloadID, secondaryID} {
		for _, tc := range []struct {
			pointer, pattern string
			position         int
			details          string
		}{
			{"", "-e error", pos, `{"items":[{"type":"match","line_number":1,"absolute_offset":0,"starts":[2,33],"ends":[7,38],"text":"{\"error_code\":500,\"message\":\"ok\\nerror\"}"}]}`},
			{"/message", "-e error", pos, `{"items":[{"type":"match","line_number":2,"absolute_offset":3,"starts":[0],"ends":[5],"text":"error"}]}`},
			{"/a~1b/~0events/0/msg", "-e hit", 2, `{"items":[{"type":"match","line_number":1,"absolute_offset":0,"starts":[0],"ends":[3],"text":"hit"}]}`},
		} {
			rows := []int64{0, 1, 2, 3, 4}
			if id == payloadID {
				rows = append(rows, 6)
			}
			result, err := scan(context.Background(), id, rows, tc.pointer, tc.pattern)
			require.NoError(t, err)
			defer result.Release()
			require.Equal(t, []int{tc.position}, result.Positions)
			require.JSONEq(t, tc.details, string(result.Details.(*array.Binary).Value(0)))
		}
		// Empty strings have zero lines. Numbers are never cast to strings.
		for _, pattern := range []string{"-e ^$", "-e 123", "-e error_code"} {
			empty, err := scan(context.Background(), id, []int64{0, 1, 3, 4}, "/message", pattern)
			require.NoError(t, err)
			require.Empty(t, empty.Positions)
			empty.Release()
		}
		result, err := scan(context.Background(), id, []int64{0, 5}, "/message", "-e error")
		require.Nil(t, result)
		require.Equal(t, merr.SystemError, merr.GetErrorType(err))
		require.Equal(t, int32(merr.CodeDataFormatBroken), merr.Code(err), "%v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result, err := scan(grepCancelOnDoneContext{Context: ctx, cancel: cancel}, payloadID, make([]int64, 1000000), "/absent", "-e hit")
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrSegcoreFollyCancel)
}
