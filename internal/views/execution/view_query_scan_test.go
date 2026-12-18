// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package execution

import (
	"context"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestViewQueryRealQueryScan(t *testing.T)  { testRealViewQuery(t, true) }
func TestViewQueryRealPlainQuery(t *testing.T) { testRealViewQuery(t, false) }

func testRealViewQuery(t *testing.T, enableScan bool) {
	t.Helper()
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	initcore.InitLocalChunkManager(t.TempDir())
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	initcore.InitTieredStorage(paramtable.Get())
	const textFieldID int64 = 123 // Exercise the field ID resolved by Query preparation.
	ctx := context.Background()
	manager := segments.NewManager()
	schema := &schemapb.CollectionSchema{Name: "grep", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: textFieldID, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "65535"}}},
	}}
	require.NoError(t, manager.Collection.PutOrRef(100, schema, &segcorepb.CollectionIndexMeta{}, &querypb.LoadMetaInfo{LoadType: querypb.LoadType_LoadCollection, CollectionID: 100, PartitionIDs: []int64{10}}))
	collection := manager.Collection.Get(100)
	defer segments.DeleteCollection(collection)
	for i := 0; i < 2; i++ {
		seg, err := segments.NewSegment(ctx, collection, manager.Segment, segments.SegmentTypeGrowing, 0, &querypb.SegmentLoadInfo{SegmentID: int64(100 + i), CollectionID: 100, PartitionID: 10, InsertChannel: "by-dev-rootcoord-dml_0_100v0", Level: datapb.SegmentLevel_Legacy})
		require.NoError(t, err)
		defer seg.Release(ctx)
		pks := []int64{1, 40, 30}
		texts := []string{"skip", "timeout forty", "timeout thirty"}
		if i == 1 {
			pks = []int64{2, 50, 20}
			texts = []string{"skip", "timeout fifty", "timeout twenty"}
		}
		require.NoError(t, segments.InsertForTest(ctx, seg, []int64{0, 1, 2}, []uint64{1, 1, 1}, &segcorepb.InsertRecord{NumRows: 3, FieldsData: []*schemapb.FieldData{
			{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: pks}}}}},
			{FieldId: textFieldID, Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: texts}}}}},
		}}))
		manager.Segment.Put(ctx, segments.SegmentTypeGrowing, seg)
	}
	segmentIDs := []int64{100, 101}
	queryLimit := int64(1)
	chainName := "scan"
	outputName := "matches"
	exportColumns := []string{outputName}
	run := func(arguments string, withChain bool) (*internalpb.RetrieveResults, error) {
		query := &planpb.QueryPlanNode{Limit: queryLimit}
		p := &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: query}, OutputFieldIds: []int64{100, textFieldID, 1}}
		if withChain {
			p.QuerynodeFunctionChains = []*schemapb.FunctionChain{{Name: chainName, Stage: schemapb.FunctionChainStage_FunctionChainStageQueryScan, OutputColumns: exportColumns, Ops: []*schemapb.FunctionChainOp{{Op: "grep", Inputs: []string{"text"}, Outputs: []string{outputName}, Params: map[string]*schemapb.FunctionParamValue{
				"arguments": {Value: &schemapb.FunctionParamValue_StringValue{StringValue: arguments}},
			}}}}}
		}
		data, err := proto.Marshal(p)
		require.NoError(t, err)
		req := &querypb.QueryRequest{Req: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}, CollectionID: 100, PartitionIDs: []int64{10}, SerializedExprPlan: data, MvccTimestamp: typeutil.MaxTimestamp, Limit: queryLimit, OutputFieldsId: []int64{100, textFieldID, 1}}, SegmentIDs: segmentIDs, Scope: querypb.DataScope_Streaming}
		selected, err := manager.Segment.GetAndPin(segmentIDs, segments.WithType(segments.SegmentTypeGrowing))
		require.NoError(t, err)
		defer manager.Segment.Unpin(selected)
		q, err := PrepareViewQuery(ctx, collection, req, selected)
		if err != nil {
			return nil, err
		}
		return executeViewQuery(ctx, q)
	}
	assertClientStatus := func(t *testing.T, err error, code int32, fragments ...string) {
		t.Helper()
		require.Error(t, err)
		worker := merr.Status(err)
		leader := merr.Status(merr.Wrap(merr.Error(worker), "worker query failed"))
		client := merr.Status(merr.Wrap(merr.Error(leader), "failed to query"))
		require.Equal(t, code, client.GetCode())
		require.Equal(t, worker.GetExtraInfo(), client.GetExtraInfo())
		require.Equal(t, worker.GetRetriable(), client.GetRetriable())
		for _, fragment := range fragments {
			require.Contains(t, client.GetReason(), fragment)
		}
	}
	assertText := func(t *testing.T, result *internalpb.RetrieveResults, want string) {
		t.Helper()
		for _, field := range result.GetFieldsData() {
			if field.GetFieldId() == textFieldID {
				require.Equal(t, []string{want}, field.GetScalars().GetStringData().GetData())
				return
			}
		}
		t.Fatal("text output field is missing")
	}
	if !enableScan {
		for _, arrowPath := range []string{"false", "true"} {
			t.Run("transport_arrow="+arrowPath, func(t *testing.T) {
				item := &paramtable.Get().CommonCfg.InterfaceZeroCopyEnabled
				old := item.GetValue()
				defer paramtable.Get().Save(item.Key, old)
				require.NoError(t, paramtable.Get().Save(item.Key, arrowPath))
				for _, tc := range []struct {
					name string
					ids  []int64
				}{
					{"single_segment", []int64{100}},
					{"multiple_segments", []int64{100, 101}},
				} {
					t.Run(tc.name, func(t *testing.T) {
						segmentIDs = tc.ids
						result, err := run("", false)
						require.NoError(t, err)
						require.Equal(t, []int64{1}, result.GetIds().GetIntId().GetData())
						require.Nil(t, result.ComputedResults)
						assertText(t, result, "skip")
					})
				}
			})
		}
		return
	}

	for _, arrowPath := range []string{"false", "true"} {
		t.Run("materialize_arrow="+arrowPath, func(t *testing.T) {
			item := &paramtable.Get().CommonCfg.InterfaceZeroCopyEnabled
			old := item.GetValue()
			defer paramtable.Get().Save(item.Key, old)
			require.NoError(t, paramtable.Get().Save(item.Key, arrowPath))
			result, err := run("-e timeout", true)
			require.NoError(t, err)
			require.Equal(t, []int64{20}, result.GetIds().GetIntId().GetData())
			assertText(t, result, "timeout twenty")
			delegated, err := segments.RunDelegatorQueryPipeline(ctx, &querypb.QueryRequest{Req: &internalpb.RetrieveRequest{Limit: 1, OutputFieldsId: []int64{100, textFieldID, 1}}}, schema, []*internalpb.RetrieveResults{result})
			require.NoError(t, err)
			require.Len(t, delegated.ComputedResults, len(result.ComputedResults))
			for i, field := range result.ComputedResults {
				require.True(t, proto.Equal(field, delegated.ComputedResults[i]))
			}
			require.Equal(t, schemapb.DataType_JSON, result.ComputedResults[0].Type)
			details := result.ComputedResults[0].GetScalars().GetJsonData().Data
			require.Len(t, details, 1)
			require.JSONEq(t, `{"items":[{"type":"match","line_number":1,"starts":[0],"ends":[7],"text":"timeout twenty","absolute_offset":0}]}`, string(details[0]))
		})
	}
	t.Run("renamed final output", func(t *testing.T) {
		outputName, exportColumns = "renamed_matches", []string{"renamed_matches"}
		defer func() { outputName, exportColumns = "matches", []string{"matches"} }()
		result, err := run("-e timeout", true)
		require.NoError(t, err)
		require.Equal(t, []int64{20}, result.GetIds().GetIntId().GetData())
		require.Equal(t, "renamed_matches", result.ComputedResults[0].FieldName)
	})
	t.Run("computed columns survive streaming chunks", func(t *testing.T) {
		queryLimit = typeutil.Unlimited
		defer func() { queryLimit = 1 }()
		for _, arguments := range []string{"-e timeout", "-e no_matches"} {
			result, err := run(arguments, true)
			require.NoError(t, err)
			chunks, err := queryreducestream.SplitRetrieveResult(result, 1)
			require.NoError(t, err)
			var rows []queryutil.RowRef
			for i, chunk := range chunks {
				for row := 0; row < typeutil.GetSizeOfIDs(chunk.GetIds()); row++ {
					rows = append(rows, queryutil.NewRowRef(i, int64(row)))
				}
			}
			merged, err := queryutil.BuildMergedRetrieveResults(chunks, rows, nil)
			require.NoError(t, err)
			require.Len(t, merged.ComputedResults, len(result.ComputedResults))
			for i, field := range result.ComputedResults {
				require.True(t, proto.Equal(field, merged.ComputedResults[i]))
			}
		}
	})
	t.Run("filter without exported columns", func(t *testing.T) {
		exportColumns = nil
		defer func() { exportColumns = []string{outputName} }()
		result, err := run("-e timeout", true)
		require.NoError(t, err)
		require.Equal(t, []int64{20}, result.GetIds().GetIntId().GetData())
		require.Nil(t, result.ComputedResults)
		assertText(t, result, "timeout twenty")
	})
	t.Run("Query limit controls native matches", func(t *testing.T) {
		defer func() { queryLimit = 1 }()
		for _, tc := range []struct {
			limit int64
			ids   []int64
		}{{2, []int64{20, 30}}, {3, []int64{20, 30, 40}}, {-1, []int64{20, 30, 40, 50}}, {10001, []int64{20, 30, 40, 50}}} {
			queryLimit = tc.limit
			result, err := run("-e timeout", true)
			require.NoError(t, err)
			require.Equal(t, tc.ids, result.GetIds().GetIntId().GetData())
		}
	})
	ordinary, err := run("", false)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, ordinary.GetIds().GetIntId().GetData())
	require.Nil(t, ordinary.ComputedResults)

	for _, tc := range []struct {
		threshold string
		allowed   bool
	}{
		{"1", true}, // Query limit caps each segment at one Grep match.
		{"2", true},
		{"0", true}, // No take row-count limit.
	} {
		t.Run("identity take threshold="+tc.threshold, func(t *testing.T) {
			item := &paramtable.Get().QueryNodeCfg.TakeForOutputResultCountLimit
			previous := item.GetValue()
			require.NoError(t, paramtable.Get().Save(item.Key, tc.threshold))
			defer paramtable.Get().Save(item.Key, previous)
			type decision struct {
				rows    int
				allowed bool
			}
			decisions := make(chan decision, 2)
			var original func(context.Context, segcore.CSegment, *segcore.RetrievePlanWithOffsets, bool) (*segcore.RetrieveArrowResult, error)
			patch := mockey.Mock(segcore.RetrieveIdentitiesByOffsets).To(
				func(ctx context.Context, segment segcore.CSegment, plan *segcore.RetrievePlanWithOffsets, allowed bool) (*segcore.RetrieveArrowResult, error) {
					decisions <- decision{len(plan.Offsets), allowed}
					return original(ctx, segment, plan, allowed)
				}).Origin(&original).Build()
			defer patch.UnPatch()
			// mockey Origin stores call arguments in shared state. Observe
			// one segment per request; the unpatched cases below still run
			// multiple segments concurrently.
			previousSegments := segmentIDs
			defer func() { segmentIDs = previousSegments }()
			for _, input := range []struct{ segmentID, expectedPK int64 }{{100, 30}, {101, 20}} {
				segmentIDs = []int64{input.segmentID}
				result, err := run("-e timeout", true)
				require.NoError(t, err)
				require.Equal(t, []int64{input.expectedPK}, result.GetIds().GetIntId().GetData())
			}
			require.Len(t, decisions, 2)
			for i := 0; i < 2; i++ {
				d := <-decisions
				require.Equal(t, 1, d.rows)
				require.Equal(t, tc.allowed, d.allowed)
			}
		})
	}
	segmentIDs = []int64{100}
	t.Run("configurable grep preparation", func(t *testing.T) {
		argumentItem := &paramtable.Get().FunctionCfg.GrepMaxArgumentBytes
		regexItem := &paramtable.Get().FunctionCfg.GrepMaxRegexBytes
		oldArguments, oldRegex := argumentItem.GetValue(), regexItem.GetValue()
		defer paramtable.Get().Save(argumentItem.Key, oldArguments)
		defer paramtable.Get().Save(regexItem.Key, oldRegex)
		require.NoError(t, paramtable.Get().Save(argumentItem.Key, "65536"))
		result, err := run(strings.Repeat("-e timeout ", 600), true)
		require.NoError(t, err)
		require.Equal(t, []int64{30}, result.GetIds().GetIntId().GetData())
		require.NoError(t, paramtable.Get().Save(argumentItem.Key, "4"))
		_, err = run("-e timeout", true)
		require.ErrorIs(t, err, merr.ErrParameterTooLarge)
		assertClientStatus(t, err, merr.Code(merr.ErrParameterTooLarge), "function.grep.maxArgumentBytes", "actual=10 bytes", "limit=4 bytes")
		require.NoError(t, paramtable.Get().Save(argumentItem.Key, "65536"))
		require.NoError(t, paramtable.Get().Save(regexItem.Key, "1"))
		_, err = run("-e '[a-z]+'", true)
		require.Error(t, err)
		require.Equal(t, merr.InputError, merr.GetErrorType(err))
		assertClientStatus(t, err, int32(merr.CodeInvalidParameter), "function.grep.maxRegexBytes=1 bytes", "function.grep.maxDFACacheBytes=", "compiled regex exceeds size limit of 1")
		require.NoError(t, paramtable.Get().Save(regexItem.Key, oldRegex))
		result, err = run("-e timeout", true)
		require.NoError(t, err)
		require.Equal(t, []int64{30}, result.GetIds().GetIntId().GetData())
	})
	t.Run("grep result budget diagnostics", func(t *testing.T) {
		item := &paramtable.Get().QuotaConfig.MaxOutputSize
		previous := item.GetValue()
		defer paramtable.Get().Save(item.Key, previous)
		require.NoError(t, paramtable.Get().Save(item.Key, "128"))
		_, err := run("-e timeout", true)
		require.Equal(t, merr.InputError, merr.GetErrorType(err))
		assertClientStatus(t, err, int32(merr.CodeInvalidParameter), "quotaAndLimits.limits.maxOutputSize=128 bytes", "resource limit exceeded: ResultBytes")

		// An empty match set fits the native budget, but its exported column
		// name exceeds that budget. The Go output guard must count it too.
		require.NoError(t, paramtable.Get().Save(item.Key, "512"))
		outputName = strings.Repeat("s", 1024)
		exportColumns = []string{outputName}
		defer func() { outputName, exportColumns = "matches", []string{"matches"} }()
		_, err = run("-e missing", true)
		assertClientStatus(t, err, merr.Code(merr.ErrParameterInvalid), "maxOutputSize")
	})
	single, err := run("-e timeout", true)
	require.NoError(t, err)
	require.Equal(t, []int64{30}, single.GetIds().GetIntId().GetData())
	segmentIDs = []int64{100, 101}
	empty, err := run("-e missing", true)
	require.NoError(t, err)
	require.Zero(t, typeutil.GetSizeOfIDs(empty.GetIds()))
	require.Len(t, empty.ComputedResults, 1)
	require.Equal(t, schemapb.DataType_JSON, empty.ComputedResults[0].Type)
	require.NotNil(t, empty.ComputedResults[0].GetScalars().GetJsonData())
	require.Empty(t, empty.ComputedResults[0].GetScalars().GetJsonData().Data)
	require.Len(t, empty.FieldsData, 3)
	for i, id := range []int64{100, textFieldID, 1} {
		require.Equal(t, id, empty.FieldsData[i].FieldId)
	}
	require.Equal(t, schemapb.DataType_Int64, empty.FieldsData[0].Type)
	require.Equal(t, schemapb.DataType_VarChar, empty.FieldsData[1].Type)
	_, err = run("-e '['", true)
	require.Error(t, err)
	// Failed execution must release pins and leave subsequent requests usable.
	_, err = run("-e timeout", true)
	require.NoError(t, err)
	capItem := &paramtable.Get().FunctionCfg.GrepMaxScanRows
	oldCap := capItem.GetValue()
	defer paramtable.Get().Save(capItem.Key, oldCap)
	batchItem := &paramtable.Get().FunctionCfg.GrepBatchSize
	oldBatch := batchItem.GetValue()
	defer paramtable.Get().Save(batchItem.Key, oldBatch)
	for _, batchSize := range []string{"128", "1"} {
		t.Run("scan threshold batchSize="+batchSize, func(t *testing.T) {
			require.NoError(t, paramtable.Get().Save(batchItem.Key, batchSize))
			require.NoError(t, paramtable.Get().Save(capItem.Key, "1"))
			capped, err := run("-e timeout", true)
			require.NoError(t, err)
			// Query limit 1 bounds each matching group to one row. The first
			// nonmatch exhausts the scan budget, even within a larger read batch.
			require.Zero(t, typeutil.GetSizeOfIDs(capped.GetIds()))
			require.False(t, capped.GetHasMoreResult())

			// A budget covering all candidates lets matching continue past the
			// first nonmatch; Query limit caps matches, not scanned rows.
			require.NoError(t, paramtable.Get().Save(capItem.Key, "3"))
			result, err := run("-e timeout", true)
			require.NoError(t, err)
			require.Equal(t, []int64{20}, result.GetIds().GetIntId().GetData())
			assertText(t, result, "timeout twenty")
		})
	}
	require.NoError(t, paramtable.Get().Save(batchItem.Key, oldBatch))
	for _, value := range []string{"bad", "-1", "9223372036854775808", ""} {
		t.Run("invalid maxScanRows="+value, func(t *testing.T) {
			require.NoError(t, paramtable.Get().Save(capItem.Key, value))
			result, err := run("-e timeout", true)
			require.NoError(t, err)
			require.Equal(t, []int64{20}, result.GetIds().GetIntId().GetData())
		})
	}
	require.NoError(t, paramtable.Get().Save(capItem.Key, oldCap))
	t.Run("deduplicate newest version before matching", func(t *testing.T) {
		segmentIDs = []int64{100}
		segment := manager.Segment.Get(100).(*segments.LocalSegment)
		require.NoError(t, segments.InsertForTest(ctx, segment, []int64{3}, []uint64{2}, &segcorepb.InsertRecord{NumRows: 1, FieldsData: []*schemapb.FieldData{
			{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{30}}}}}},
			{FieldId: textFieldID, Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"skip newest"}}}}}},
		}}))
		result, err := run("-e timeout", true)
		require.NoError(t, err)
		// PK 30's old matching version must not survive, and two earlier nonmatches
		// must not consume Query limit before PK 40 is tested.
		require.Equal(t, []int64{40}, result.GetIds().GetIntId().GetData())
		assertText(t, result, "timeout forty")
	})
}

func executeViewQuery(ctx context.Context, q *ViewQuery) (*internalpb.RetrieveResults, error) {
	defer q.Release()
	for i := range q.selected {
		if err := q.Scan(ctx, i); err != nil {
			return nil, err
		}
	}
	if err := q.Reduce(ctx); err != nil {
		return nil, err
	}
	if q.Output != nil && q.Output.Fields != nil {
		for i := range q.Output.Fields.Count() {
			if err := q.Output.Fields.Fetch(ctx, i); err != nil {
				return nil, err
			}
		}
	}
	return q.Finish(ctx)
}

func TestViewQueryRealJSONGrep(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	initcore.InitLocalChunkManager(t.TempDir())
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	initcore.InitTieredStorage(paramtable.Get())
	ctx := context.Background()
	manager := segments.NewManager()
	schema := &schemapb.CollectionSchema{Name: "grep_json", EnableDynamicField: true, Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 121, Name: "payload", DataType: schemapb.DataType_JSON, Nullable: true},
		{FieldID: 122, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
		{FieldID: 123, Name: "revision", DataType: schemapb.DataType_Int64},
	}}
	require.NoError(t, manager.Collection.PutOrRef(100, schema, &segcorepb.CollectionIndexMeta{}, &querypb.LoadMetaInfo{
		LoadType: querypb.LoadType_LoadCollection, CollectionID: 100, PartitionIDs: []int64{10},
	}))
	collection := manager.Collection.Get(100)
	defer segments.DeleteCollection(collection)
	const (
		reference = `{"error_code":500,"message":"ok\nerror"}`
		other     = `{"\u0065rror_code":200,"message":"ok"}`
		escaped   = `{"a/b":{"~events":[{"msg":"escaped error"}]}}`
		nested    = `{"log":{"message":"meta\nerror"},"0":"zero error"}`
		number    = `{"message":123}`
	)
	longField := func(id int64, values []int64) *schemapb.FieldData {
		scalars := &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}}
		return &schemapb.FieldData{FieldId: id, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: scalars}}
	}
	jsonField := func(id int64, values []string, valid []bool) *schemapb.FieldData {
		data := &schemapb.JSONArray{}
		for _, value := range values {
			data.Data = append(data.Data, []byte(value))
		}
		scalars := &schemapb.ScalarField{ValidData: valid, Data: &schemapb.ScalarField_JsonData{JsonData: data}}
		return &schemapb.FieldData{FieldId: id, Type: schemapb.DataType_JSON, Field: &schemapb.FieldData_Scalars{Scalars: scalars}}
	}
	segmentIDs := []int64{100, 101}
	for i, rows := range []struct {
		pks, revisions []int64
		payload, meta  []string
		valid          []bool
	}{
		// The NULL slot contains matching bytes to detect a missed validity check.
		{[]int64{30, 40, 50}, []int64{1, 5, 3}, []string{reference, number, reference}, []string{other, number, nested}, []bool{true, true, false}},
		{[]int64{10, 20, 60}, []int64{4, 2, 6}, []string{escaped, other, reference}, []string{other, reference, other}, []bool{true, true, true}},
	} {
		seg, err := segments.NewSegment(ctx, collection, manager.Segment, segments.SegmentTypeGrowing, 0, &querypb.SegmentLoadInfo{
			SegmentID: segmentIDs[i], CollectionID: 100, PartitionID: 10, InsertChannel: "by-dev-rootcoord-dml_0_100v0", Level: datapb.SegmentLevel_Legacy,
		})
		require.NoError(t, err)
		defer seg.Release(ctx)
		require.NoError(t, segments.InsertForTest(ctx, seg, rows.pks, []uint64{1, 1, 1}, &segcorepb.InsertRecord{NumRows: 3, FieldsData: []*schemapb.FieldData{
			longField(100, rows.pks), jsonField(121, rows.payload, rows.valid), jsonField(122, rows.meta, nil), longField(123, rows.revisions),
		}}))
		manager.Segment.Put(ctx, segments.SegmentTypeGrowing, seg)
	}
	selected, err := manager.Segment.GetAndPin(segmentIDs, segments.WithType(segments.SegmentTypeGrowing))
	require.NoError(t, err)
	defer manager.Segment.Unpin(selected)

	type queryCase struct {
		input, output, pattern string
		fields                 []int64
		predicate              *planpb.Expr
		limit                  int64
		hide                   bool
		ids                    []int64
		details                []string
	}
	prepare := func(t *testing.T, tc queryCase) (*ViewQuery, error) {
		t.Helper()
		if tc.limit == 0 {
			tc.limit = typeutil.Unlimited
		}
		if tc.output == "" {
			tc.output = "matches"
		}
		if tc.pattern == "" {
			tc.pattern = "error"
		}
		fields := append([]int64{100, 1}, tc.fields...)
		chain := &schemapb.FunctionChain{Name: "scan", Stage: schemapb.FunctionChainStage_FunctionChainStageQueryScan, Ops: []*schemapb.FunctionChainOp{{
			Op: "grep", Inputs: []string{tc.input}, Outputs: []string{tc.output}, Params: map[string]*schemapb.FunctionParamValue{
				"arguments": {Value: &schemapb.FunctionParamValue_StringValue{StringValue: "-F -e " + tc.pattern}},
			},
		}}}
		if !tc.hide {
			chain.OutputColumns = []string{tc.output}
		}
		data, err := proto.Marshal(&planpb.PlanNode{
			Node:           &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{Limit: tc.limit, Predicates: tc.predicate}},
			OutputFieldIds: fields, QuerynodeFunctionChains: []*schemapb.FunctionChain{chain},
		})
		require.NoError(t, err)
		return PrepareViewQuery(ctx, collection, &querypb.QueryRequest{Req: &internalpb.RetrieveRequest{
			Base: &commonpb.MsgBase{}, CollectionID: 100, PartitionIDs: []int64{10}, SerializedExprPlan: data,
			MvccTimestamp: typeutil.MaxTimestamp, Limit: tc.limit, OutputFieldsId: fields,
		}, SegmentIDs: segmentIDs, Scope: querypb.DataScope_Streaming}, selected)
	}
	for _, tc := range []queryCase{{input: "message"}, {input: `(payload["message"])`}, {input: "payload", output: `payload["other"]`}} {
		q, err := prepare(t, tc)
		require.Nil(t, q)
		require.Error(t, err)
		require.Equal(t, merr.InputError, merr.GetErrorType(err))
		require.Equal(t, int32(1100), merr.Status(err).GetCode())
		require.False(t, merr.Status(err).GetRetriable())
	}
	const (
		doc        = `{"items":[{"type":"match","line_number":1,"absolute_offset":0,"starts":[2,33],"ends":[7,38],"text":"{\"error_code\":500,\"message\":\"ok\\nerror\"}"}]}`
		path       = `{"items":[{"type":"match","line_number":2,"absolute_offset":3,"starts":[0],"ends":[5],"text":"error"}]}`
		escapedDoc = `{"items":[{"type":"match","line_number":1,"absolute_offset":0,"starts":[35],"ends":[40],"text":"{\"a/b\":{\"~events\":[{\"msg\":\"escaped error\"}]}}"}]}`
		nestedDoc  = `{"items":[{"type":"match","line_number":1,"absolute_offset":0,"starts":[25,43],"ends":[30,48],"text":"{\"log\":{\"message\":\"meta\\nerror\"},\"0\":\"zero error\"}"}]}`
	)
	predicate := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 123, DataType: schemapb.DataType_Int64}, Op: planpb.OpType_GreaterEqual,
		Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 4}},
	}}}
	check := func(t *testing.T, tc queryCase) {
		t.Helper()
		q, err := prepare(t, tc)
		require.NoError(t, err)
		result, err := executeViewQuery(ctx, q)
		require.NoError(t, err)
		require.Equal(t, tc.ids, result.GetIds().GetIntId().GetData(), tc.input)
		var fields []int64
		for _, field := range result.FieldsData {
			fields = append(fields, field.FieldId)
			switch field.FieldId {
			case 121:
				if tc.input == "$meta" {
					require.Equal(t, []bool{true, false}, field.GetScalars().GetValidData())
				} else {
					require.Equal(t, [][]byte{[]byte(reference), []byte(reference)}, field.GetScalars().GetJsonData().GetData())
				}
			case 122:
				require.Equal(t, [][]byte{[]byte(reference), []byte(nested)}, field.GetScalars().GetJsonData().GetData())
			case 123:
				require.Equal(t, []int64{2, 3}, field.GetScalars().GetLongData().GetData())
			}
		}
		require.ElementsMatch(t, append([]int64{100, 1}, tc.fields...), fields)
		if tc.hide {
			require.Empty(t, result.ComputedResults)
			return
		}
		require.Len(t, result.ComputedResults, 1)
		details := result.ComputedResults[0].GetScalars().GetJsonData().GetData()
		require.Len(t, details, len(tc.details))
		for i, want := range tc.details {
			require.JSONEq(t, want, string(details[i]), tc.input)
		}
	}
	for _, enabled := range []string{"false", "true"} {
		t.Run("materialize_arrow="+enabled, func(t *testing.T) {
			item := &paramtable.Get().CommonCfg.InterfaceZeroCopyEnabled
			defer paramtable.Get().Save(item.Key, item.GetValue())
			require.NoError(t, paramtable.Get().Save(item.Key, enabled))
			for _, tc := range []queryCase{
				{input: "payload", ids: []int64{10, 30, 60}, details: []string{escapedDoc, doc, doc}},
				{input: `payload["message"]`, fields: []int64{121}, ids: []int64{30, 60}, details: []string{path, path}},
				{input: `payload["message"]`, pattern: "error_code", ids: []int64{}},
				{input: "$meta", ids: []int64{20, 50}, details: []string{doc, nestedDoc}},
				{input: "$meta", fields: []int64{121, 122}, ids: []int64{20, 50}, details: []string{doc, nestedDoc}},
				{input: `$meta["log"]["message"]`, ids: []int64{50}, details: []string{`{"items":[{"type":"match","line_number":2,"absolute_offset":5,"starts":[0],"ends":[5],"text":"error"}]}`}},
				{input: `payload["a/b"]["~events"][0]["msg"]`, ids: []int64{10}, details: []string{`{"items":[{"type":"match","line_number":1,"absolute_offset":0,"starts":[8],"ends":[13],"text":"escaped error"}]}`}},
				{input: "$meta[0]", ids: []int64{50}, details: []string{`{"items":[{"type":"match","line_number":1,"absolute_offset":0,"starts":[5],"ends":[10],"text":"zero error"}]}`}},
				{input: "payload", predicate: predicate, ids: []int64{10, 60}, details: []string{escapedDoc, doc}},
				{input: "payload", limit: 2, ids: []int64{10, 30}, details: []string{escapedDoc, doc}},
				{input: "$meta", hide: true, fields: []int64{123}, ids: []int64{20, 50}},
			} {
				check(t, tc)
			}
		})
	}
	pks := storage.NewInt64PrimaryKeys(1)
	pks.AppendRaw(30)
	seg := manager.Segment.Get(100).(*segments.LocalSegment)
	require.NoError(t, seg.Delete(ctx, pks, []uint64{2}))
	check(t, queryCase{input: `payload["message"]`, ids: []int64{60}, details: []string{path}})
}
