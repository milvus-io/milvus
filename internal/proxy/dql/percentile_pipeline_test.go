package dql

import (
	"context"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestPercentilePreExecute(t *testing.T) {
	collection := createTestSchema().CollectionSchema
	collection.Fields = append(collection.Fields, &schemapb.FieldSchema{FieldID: 103, Name: "price", DataType: schemapb.DataType_Int64})
	schema := mustNewSchemaInfo(collection)
	patch := func(target any, values ...any) {
		m := mockTest(t, target, values...)
		t.Cleanup(func() { m.UnPatch() })
	}
	patch((*metacache.MetaCache).GetCollectionID, int64(1001), nil)
	patch((*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: schema}, nil)
	patch((*metacache.MetaCache).GetCollectionSchema, schema, nil)
	patch(IsPartitionKeyMode, false, nil)
	patch(GetPartitionIDs, []int64{1}, nil)

	ctx := context.Background()
	newTask := func(outputFields ...string) *QueryTask {
		return &QueryTask{
			baseTask:        baseTask{MetaCache: newTestCache()},
			ctx:             ctx,
			viewQueryClient: &fakeLegacyViewQueryClient{},
			RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{Timestamp: 200}},
			request: &milvuspb.QueryRequest{
				CollectionName: "test_collection",
				Expr:           "id > 0",
				OutputFields:   outputFields,
				QueryParams: []*commonpb.KeyValuePair{
					{Key: GroupByFieldsKey, Value: "name,id"},
					{Key: OrderByFieldsKey, Value: "name:desc"},
					{Key: OffsetKey, Value: "2"},
					{Key: LimitKey, Value: "3"},
				},
			},
		}
	}
	task := newTask("percentile_cont(id, 0.5)", "sum(id)")
	require.NoError(t, task.PreExecute(ctx))
	require.EqualValues(t, 5, task.GetLimit())
	plan := task.plan.GetQuery()
	require.Equal(t, task.GetLimit(), plan.GetLimit())
	require.Len(t, plan.GetOrderByFields(), 2)
	require.EqualValues(t, 102, plan.OrderByFields[0].FieldId)
	require.EqualValues(t, 100, plan.OrderByFields[1].FieldId)
	require.EqualValues(t, paramtable.Get().CommonCfg.PercentileBuckets.GetAsInt(), plan.GetAggregates()[0].GetPercentile().GetBuckets())

	withoutView := newTask("percentile_cont(id, 0.5)", "sum(id)")
	withoutView.viewQueryClient = nil
	require.ErrorIs(t, withoutView.PreExecute(ctx), merr.ErrServiceUnimplemented)

	shared := newTask("percentile_cont(id, 0.5)", "approx_percentile(id, 0.95)", "approx_percentile(id, 0.99, 512)",
		"approx_percentile(id, 0.75, 512)", "approx_percentile(price, 0.95, 2048)")
	require.NoError(t, shared.PreExecute(ctx))
	aggregates := shared.plan.GetQuery().GetAggregates()
	require.Len(t, aggregates, 2)
	require.EqualValues(t, 100, aggregates[0].GetFieldId())
	require.EqualValues(t, 512, aggregates[0].GetPercentile().GetBuckets())
	require.EqualValues(t, 103, aggregates[1].GetFieldId())
	require.EqualValues(t, 2048, aggregates[1].GetPercentile().GetBuckets())

	conflicting := newTask("approx_percentile(id, 0.95, 512)", "approx_percentile(id, 0.99, 2048)")
	err := conflicting.PreExecute(ctx)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "must use the same bucket count")

	// Hidden sort keys participate in the same scan as visible percentiles.
	hidden := newTask("name", "percentile_disc(price, 0.25)")
	hidden.request.QueryParams[1].Value = "approx_percentile(price, 0.95, 512):desc"
	require.NoError(t, hidden.PreExecute(ctx))
	require.Len(t, hidden.GetAggregates(), 1)
	require.EqualValues(t, 512, hidden.GetAggregates()[0].GetPercentile().GetBuckets())

	conflict := newTask("name", "approx_percentile(price, 0.75, 128)")
	conflict.request.QueryParams[1].Value = "approx_percentile(price, 0.95, 512):desc"
	require.ErrorContains(t, conflict.PreExecute(ctx), "must use the same bucket count")

	sampled := newTask("name")
	sampled.request.Expr = "random_sample(0.1)"
	sampled.request.QueryParams[1].Value = "percentile_cont(price, 0.95)"
	require.ErrorContains(t, sampled.PreExecute(ctx), "random_sample is not supported with exact percentile")
}

func percentileShard(keys []int64, samples ...[]int64) *internalpb.RetrieveResults {
	records := make([][]int64, len(samples))
	for index, values := range samples {
		words := []int64{int64(len(values)), values[0], int64(len(values))}
		for _, v := range values {
			words = append(words, v, 1)
		}
		records[index] = words
	}
	return percentileRecords(keys, records...)
}

func percentileRecords(keys []int64, records ...[]int64) *internalpb.RetrieveResults {
	rows := make([]*schemapb.ScalarField, len(records))
	for index, words := range records {
		rows[index] = &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: words}}}
	}
	return &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{
		makeTestInt64Field(100, "pk", keys),
		{
			Type: schemapb.DataType_Array,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
					ElementType: schemapb.DataType_Int64,
					Data:        rows,
				}},
			}},
		},
	}}
}

func TestGroupedPercentileOrder(t *testing.T) {
	const median = "percentile_cont(val, 0.5)"
	const alias = "PERCENTILE_CONT( val, 0.5 )"
	// Each group has one unresolved bucket. The true medians (4, 30, 20)
	// rank the groups differently from either endpoint of the buckets.
	type bucket struct{ low, mid, high int64 }
	groups := []bucket{{1, 4, 40}, {2, 30, 36}, {3, 20, 37}}
	for _, tc := range []struct {
		name      string
		order     string
		output    []string
		offset    int64
		wantPK    int64 // zero marks the empty page
		targets   []int64
		rescanErr error
	}{
		{"exact offset", median + ":desc", []string{"pk", median}, 1, 3, []int64{1, 2, 3}, nil},
		{"same percentile aliases", alias + ":desc", []string{"pk", median, alias}, 0, 2, []int64{1, 2, 3}, nil},
		{"hidden discrete", "percentile_disc(val, 0.5):desc,pk:asc", []string{"pk"}, 0, 2, []int64{1, 2, 3}, nil},
		{"hidden approximate", "approx_percentile(val, 0.5, 1):desc", []string{"pk"}, 0, 3, nil, nil},
		{"projected sum", "sum(price):desc", []string{"pk", median, "sum(price)"}, 0, 3, []int64{3}, nil},
		{"sum with count", "sum(price):desc", []string{"pk", median, "sum(price)", "count(units)"}, 1, 2, []int64{2}, nil},
		{"hidden sum", "sum(price):desc", []string{"pk", median}, 0, 3, []int64{3}, nil},
		{"empty scalar page", "sum(price):desc", []string{"pk", median}, 3, 0, nil, nil},
		{"rescan failure", median + ":desc", []string{"pk"}, 0, 0, []int64{1, 2, 3}, merr.ErrCollectionNotLoaded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := testSchema()
			schema.Fields = append(schema.Fields,
				&schemapb.FieldSchema{FieldID: 102, Name: "price", DataType: schemapb.DataType_Int64},
				&schemapb.FieldSchema{FieldID: 103, Name: "units", DataType: schemapb.DataType_Int64})
			legacy := &fakeLegacyQueryClient{}
			task := newQueryViewQueryTask(t, legacy, tc.offset+1)
			task.ctx = t.Context()
			task.schema = mustNewSchemaInfo(schema)
			task.request.OutputFields = tc.output
			params, err := parseQueryParams([]*commonpb.KeyValuePair{
				{Key: GroupByFieldsKey, Value: "pk"},
				{Key: OrderByFieldsKey, Value: tc.order},
				{Key: LimitKey, Value: "1"},
				{Key: OffsetKey, Value: strconv.FormatInt(tc.offset, 10)},
			}, false, schemapb.DataType_Int64)
			require.NoError(t, err)
			task.queryParams = params
			require.NoError(t, task.createPlan(t.Context()))
			require.EqualValues(t, typeutil.Unlimited, task.GetLimit())
			require.Empty(t, task.GetOrderByFields())

			legacy.query = func(round int) (*queryclient.LegacyQueryResult, error) {
				req := legacy.lastQuery
				require.False(t, req.AllowStreaming)
				if round == 1 {
					require.False(t, req.PercentileCandidates)
					var summaries [][]int64
					for _, g := range groups {
						summaries = append(summaries, []int64{3, g.low, 1, g.high, 3})
					}
					result := percentileRecords([]int64{1, 2, 3}, summaries...)
					if tc.order == "sum(price):desc" {
						result.FieldsData = append(result.FieldsData, makeTestInt64Field(102, "sum", []int64{10, 20, 30}))
						if slices.Contains(tc.output, "count(units)") {
							result.FieldsData = append(result.FieldsData, makeTestInt64Field(103, "count", []int64{3, 1, 2}))
						}
					}
					require.Len(t, req.Req.GetAggregates(), len(result.FieldsData)-1)
					if tc.order == "approx_percentile(val, 0.5, 1):desc" {
						require.EqualValues(t, 1, req.Req.GetAggregates()[0].GetPercentile().GetBuckets())
					}
					return &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{result}, Plans: []queryclient.ShardPlan{{}}}, nil
				}
				require.Equal(t, 2, round)
				require.True(t, req.PercentileCandidates)
				require.Len(t, req.Plans, 1)
				require.Len(t, req.Req.GetAggregates(), 1)
				scan := req.Req.GetAggregates()[0]
				require.EqualValues(t, 101, scan.GetFieldId())
				// Lower endpoints identify the groups requested for this rescan.
				var requested []int64
				for _, target := range scan.GetPercentile().GetTargets() {
					require.Len(t, target.GetEdges(), 2)
					requested = append(requested, target.GetEdges()[0])
				}
				require.ElementsMatch(t, tc.targets, requested)
				if tc.rescanErr != nil {
					return nil, tc.rescanErr
				}
				// Return the groups in reverse order so matching by row index fails.
				var keys []int64
				var records [][]int64
				for i := len(tc.targets) - 1; i >= 0; i-- {
					key := tc.targets[i]
					keys = append(keys, key)
					records = append(records, []int64{2, 0, 1, 1, groups[key-1].mid, 1, 1, 0})
				}
				return &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{percentileRecords(keys, records...)}}, nil
			}
			require.NoError(t, task.Execute(t.Context()))
			err = task.PostExecute(t.Context())
			if tc.rescanErr != nil {
				require.ErrorIs(t, err, tc.rescanErr)
				return
			}
			require.NoError(t, err)
			wantCalls := 1
			if len(tc.targets) > 0 {
				wantCalls++
			}
			require.Equal(t, wantCalls, legacy.queryCalled)
			fields := task.Result().GetFieldsData()
			require.Equal(t, tc.output, task.Result().GetOutputFields())
			require.Len(t, fields, len(tc.output))
			for i, name := range tc.output {
				require.Equal(t, name, fields[i].GetFieldName())
			}
			if tc.wantPK == 0 {
				require.NotNil(t, fields[0].GetScalars().GetLongData())
				require.Empty(t, fields[0].GetScalars().GetLongData().GetData())
				require.NotNil(t, fields[1].GetScalars().GetDoubleData())
				require.Empty(t, fields[1].GetScalars().GetDoubleData().GetData())
				return
			}
			require.Equal(t, []int64{tc.wantPK}, fields[0].GetScalars().GetLongData().GetData())
			if len(fields) > 1 {
				require.Equal(t, []float64{float64(groups[tc.wantPK-1].mid)}, fields[1].GetScalars().GetDoubleData().GetData())
			}
			if slices.Contains(tc.output, alias) {
				require.Same(t, fields[1].GetScalars().GetDoubleData(), fields[2].GetScalars().GetDoubleData())
			}
			if slices.Contains(tc.output, "sum(price)") {
				require.Equal(t, []int64{10 * tc.wantPK}, fields[2].GetScalars().GetLongData().GetData())
			}
			if slices.Contains(tc.output, "count(units)") {
				require.Equal(t, []int64{1}, fields[3].GetScalars().GetLongData().GetData())
			}
		})
	}
}

func TestGroupedPercentileLazyProjection(t *testing.T) {
	const (
		approx = "approx_percentile(val, 0.5, 1):desc"
		median = "percentile_disc(val, 0.5)"
		exact  = median + ":desc"
	)
	// One summary per group feeds every rank. The approximate key sorts by
	// the lower endpoints (3, 2, 1), while the exact medians rank 1, 2, 3.
	mids := []int64{30, 20, 10}
	all := []int64{1, 2, 3}
	limit := &paramtable.Get().CommonCfg.PercentileMaxCells
	old := limit.GetValue()
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(limit.Key, old)) })
	for _, tc := range []struct {
		name           string
		order          []string
		offset, budget int64
		wantPK         int64
		scans          [][]int64
		wantErr        error
	}{
		{"hidden approximate", []string{approx}, 0, 4, 3, [][]int64{{3}}, nil},
		{"exact then page", []string{exact}, 1, 4, 2, [][]int64{all, {2}}, nil},
		{"second rescan failure", []string{exact}, 1, 4, 0, [][]int64{all, {2}}, merr.ErrCollectionNotLoaded},
		{"two sort keys", []string{approx, exact}, 0, 7, 3, [][]int64{all, {3}}, nil},
		{"one cell short", []string{approx, exact}, 0, 6, 0, nil, merr.ErrServiceQuotaExceeded},
		{"empty approximate page", []string{approx}, 3, 3, 0, nil, nil},
		{"empty exact page", []string{exact}, 3, 1, 0, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, paramtable.Get().Save(limit.Key, strconv.FormatInt(tc.budget, 10)))
			legacy := &fakeLegacyQueryClient{}
			task := newQueryViewQueryTask(t, legacy, tc.offset+1)
			task.ctx = t.Context()
			task.schema = mustNewSchemaInfo(testSchema())
			task.CollectQueryReadUsage = true
			task.queryParams = &queryParams{groupByFields: []string{"pk"}, orderByFields: tc.order, offset: tc.offset, limit: 1}
			// Two spellings of the projected quartile count as one cell on the
			// page. Projecting a sort key must not charge it again.
			task.request.OutputFields = []string{"pk", "percentile_cont(val, 0.25)", "PERCENTILE_CONT( val, 0.250 )"}
			if slices.Contains(tc.order, exact) {
				task.request.OutputFields = append(task.request.OutputFields, median)
			}
			require.NoError(t, task.createPlan(t.Context()))
			require.Len(t, task.GetAggregates(), 1)

			var scans [][]int64
			legacy.query = func(round int) (*queryclient.LegacyQueryResult, error) {
				req := legacy.lastQuery
				require.True(t, req.Req.GetCollectQueryReadUsage())
				cost := &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: uint64(round)}}
				if round == 1 {
					summary := percentileRecords(all, []int64{3, 1, 1, 50, 3}, []int64{3, 2, 1, 50, 3}, []int64{3, 3, 1, 50, 3})
					summary.CostAggregation = cost
					return &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{summary}, Plans: []queryclient.ShardPlan{{}}}, nil
				}
				require.True(t, req.PercentileCandidates)
				require.Len(t, req.Plans, 1)
				require.Len(t, req.Req.GetAggregates(), 1)
				var keys []int64
				for _, target := range req.Req.GetAggregates()[0].GetPercentile().GetTargets() {
					// In this fixture each lower endpoint equals its group key.
					require.Len(t, target.GetEdges(), 2)
					keys = append(keys, target.GetEdges()[0])
				}
				slices.Sort(keys)
				scans = append(scans, keys)
				if round == 3 && tc.wantErr != nil {
					return nil, tc.wantErr
				}
				var records [][]int64
				for _, key := range keys {
					records = append(records, []int64{2, 0, 1, 1, mids[key-1], 1, 1, 0})
				}
				candidates := percentileRecords(keys, records...)
				candidates.CostAggregation = cost
				return &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{candidates}}, nil
			}
			require.NoError(t, task.Execute(t.Context()))
			err := task.PostExecute(t.Context())
			require.Equal(t, tc.scans, scans)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Nil(t, task.Result()) // Never expose a partially finalized page.
				if len(tc.scans) == 0 {
					require.ErrorContains(t, err, "maxCells")
				}
				return
			}
			require.NoError(t, err)
			if len(tc.scans) == 2 {
				// Summary, sort candidates and projected candidates cost 1, 2 and 3 bytes.
				require.EqualValues(t, 6, task.UsageBytes().Queried)
			}
			fields := task.Result().GetFieldsData()
			require.Len(t, fields, len(task.request.OutputFields))
			require.Equal(t, task.request.OutputFields, task.Result().GetOutputFields())
			require.NotNil(t, fields[1].GetScalars().GetDoubleData())
			require.Same(t, fields[1].GetScalars().GetDoubleData(), fields[2].GetScalars().GetDoubleData())
			if tc.wantPK == 0 {
				require.Empty(t, fields[0].GetScalars().GetLongData().GetData())
				require.Empty(t, fields[1].GetScalars().GetDoubleData().GetData())
				if slices.Contains(tc.order, exact) {
					require.NotNil(t, fields[3].GetScalars().GetLongData())
					require.Empty(t, fields[3].GetScalars().GetLongData().GetData())
				}
				return
			}
			require.Equal(t, []int64{tc.wantPK}, fields[0].GetScalars().GetLongData().GetData())
			mid := mids[tc.wantPK-1]
			require.Equal(t, []float64{float64(tc.wantPK+mid) / 2}, fields[1].GetScalars().GetDoubleData().GetData())
			if slices.Contains(tc.order, exact) {
				require.Equal(t, []int64{mid}, fields[3].GetScalars().GetLongData().GetData())
			}
		})
	}
}

func TestGroupedPercentileOrderAcrossShards(t *testing.T) {
	// Groups 1 and 2 tie on the global maximum. Group 2 has the smaller
	// minimum on the other shard. Group 3 has no non-null samples.
	first := percentileShard([]int64{1, 2, 4}, []int64{20, 40}, []int64{40}, []int64{50})
	second := percentileRecords([]int64{2, 3}, []int64{1, 10, 1, 10, 1}, nil)
	first.FieldsData = append(first.FieldsData, makeTestInt64Field(0, "count(*)", []int64{2, 1, 1}))
	second.FieldsData = append(second.FieldsData, makeTestInt64Field(0, "count(*)", []int64{1, 1}))
	legacy := &fakeLegacyQueryClient{queryResult: &queryclient.LegacyQueryResult{
		Results: []*internalpb.RetrieveResults{first, second},
	}}
	task := newQueryViewQueryTask(t, legacy, typeutil.Unlimited)
	task.ctx = t.Context()
	task.schema = mustNewSchemaInfo(testSchema())
	task.queryParams = &queryParams{
		groupByFields: []string{"pk"},
		orderByFields: []string{"percentile_cont(val, 1):desc:nulls_last", "percentile_cont(val, 0):asc", "count(*):desc"},
		limit:         typeutil.Unlimited,
	}
	require.NoError(t, task.createPlan(t.Context()))
	require.Len(t, task.GetAggregates(), 2) // One shared percentile summary and count(*).
	require.NoError(t, task.Execute(t.Context()))
	require.NoError(t, task.PostExecute(t.Context()))
	require.Equal(t, 1, legacy.queryCalled)
	require.Equal(t, []string{"pk"}, task.Result().GetOutputFields())
	fields := task.Result().GetFieldsData()
	require.Len(t, fields, 1)
	require.Equal(t, []int64{4, 2, 1, 3}, fields[0].GetScalars().GetLongData().GetData())
}

func TestQueryPipelinePercentileGroupOrderOffsetAndProjection(t *testing.T) {
	name := "percentile_cont(val, 0.5)"
	percentile, err := agg.NewPercentileAggregate("percentile_cont", 101, name, schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	functions := []agg.LogicalAggregate{percentile}
	compiled, err := agg.CompileAggregationPlan(functions)
	require.NoError(t, err)
	plans := compiled.Physical
	mapping, err := agg.NewAggregationFieldMap([]string{name}, []string{"pk"}, functions)
	require.NoError(t, err)
	pipeline, err := NewQueryPipeline(testSchema(), 1, 1, reduce.IReduceNoOrder, []*orderby.OrderByField{orderby.NewOrderByField(100, "pk", schemapb.DataType_Int64)}, []int64{100}, plans, mapping, nil, nil, nil)
	require.NoError(t, err)
	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{
		percentileShard([]int64{3, 1}, []int64{30, 90}, []int64{1, 100}),
		percentileShard([]int64{1, 2, 3}, []int64{2, 3}, []int64{15, 15}, []int64{40, 50}),
	})
	require.NoError(t, err)
	require.Len(t, result.GetFieldsData(), 1)
	require.Equal(t, name, result.GetFieldsData()[0].GetFieldName())
	require.Equal(t, []float64{15}, result.GetFieldsData()[0].GetScalars().GetDoubleData().GetData())
}

// Without an aggregate sort key, only the groups on the page need exact values.
func TestPercentilePageRescan(t *testing.T) {
	name := "percentile_cont(val, 0.5)"
	percentile, err := agg.NewPercentileAggregate("percentile_cont", 101, name, schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	functions := []agg.LogicalAggregate{percentile}
	compiled, err := agg.CompileAggregationPlan(functions)
	require.NoError(t, err)
	mapping, err := agg.NewAggregationFieldMap([]string{"pk", name}, []string{"pk", "zone"}, functions)
	require.NoError(t, err)
	schema := testSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "zone", DataType: schemapb.DataType_Int64})
	partial := func(keys []int64, record func(int64) []int64) *internalpb.RetrieveResults {
		var zones []int64
		var records [][]int64
		for _, key := range keys {
			zones = append(zones, key%2) // Groups 1 and 3 share a zone.
			records = append(records, record(key))
		}
		result := percentileRecords(keys, records...)
		result.FieldsData = slices.Insert(result.FieldsData, 1, makeTestInt64Field(102, "zone", zones))
		return result
	}
	byKey := []*orderby.OrderByField{orderby.NewOrderByField(100, "pk", schemapb.DataType_Int64)}
	byZone := []*orderby.OrderByField{orderby.NewOrderByField(102, "zone", schemapb.DataType_Int64, orderby.WithAscending(false)), byKey[0]}
	for _, tc := range []struct {
		name          string
		order         []*orderby.OrderByField
		limit, offset int64
		want          []int64
	}{
		{"all groups", nil, typeutil.Unlimited, 0, []int64{2, 3, 1}},
		{"page", nil, 1, 1, []int64{3}},
		{"all groups by key", byKey, typeutil.Unlimited, 0, []int64{1, 2, 3}},
		{"page by zone", byZone, 2, 0, []int64{1, 3}},
		{"last page by zone", byZone, 5, 2, []int64{2}},
		{"past the last group", byKey, 1, 3, []int64{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requested []int64
			rescan := func(ctx context.Context, scans []*planpb.Aggregate) (*agg.FinalAggregationResult, error) {
				for _, target := range scans[0].GetPercentile().GetTargets() {
					requested = append(requested, target.GetEdges()[0]) // The lower endpoint is the group key.
				}
				reducer := agg.NewGroupAggReducer([]int64{100, 102}, scans, -1, schema)
				partials, err := reducer.DecodeInternalResults([]*internalpb.RetrieveResults{
					partial(requested, func(key int64) []int64 { return []int64{2, 0, 1, 1, 10 * key, 1, 1, 0} }),
				})
				require.NoError(t, err)
				return reducer.ReduceForFinal(ctx, partials)
			}
			pipeline, err := NewQueryPipeline(schema, tc.limit, tc.offset, reduce.IReduceNoOrder, tc.order, []int64{100, 102}, compiled.Physical, mapping, nil, rescan, nil)
			require.NoError(t, err)
			// One bucket per group leaves the median open.
			result, err := pipeline.Execute(t.Context(), []*internalpb.RetrieveResults{
				partial([]int64{2, 3, 1}, func(key int64) []int64 { return []int64{3, key, 1, 90, 3} }),
			})
			require.NoError(t, err)
			require.ElementsMatch(t, tc.want, requested)
			require.Len(t, result.GetFieldsData(), 2)
			require.Equal(t, tc.want, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
			medians := []float64{}
			for _, key := range tc.want {
				medians = append(medians, float64(10*key))
			}
			require.Equal(t, medians, result.GetFieldsData()[1].GetScalars().GetDoubleData().GetData())
		})
	}

	// Without GROUP BY there is a single group.
	mapping, err = agg.NewAggregationFieldMap([]string{name}, nil, functions)
	require.NoError(t, err)
	pipeline, err := NewQueryPipeline(schema, typeutil.Unlimited, 0, reduce.IReduceNoOrder, nil, nil, compiled.Physical, mapping, nil, nil, nil)
	require.NoError(t, err)
	global := percentileShard([]int64{0}, []int64{7, 7})
	global.FieldsData = global.FieldsData[1:]
	result, err := pipeline.Execute(t.Context(), []*internalpb.RetrieveResults{global})
	require.NoError(t, err)
	require.Equal(t, []float64{7}, result.GetFieldsData()[0].GetScalars().GetDoubleData().GetData())
}

func TestPercentileReadUsageIncludesRescan(t *testing.T) {
	name := "percentile_cont(val, 0.5)"
	percentile, err := agg.NewPercentileAggregate("percentile_cont", 101, name, schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	functions := []agg.LogicalAggregate{percentile}
	mapping, err := agg.NewAggregationFieldMap([]string{name}, []string{"pk"}, functions)
	require.NoError(t, err)

	summary := percentileShard([]int64{1}, []int64{1})
	// One bucket for [1, 4, 10] leaves the median unresolved.
	summary.FieldsData[1].GetScalars().GetArrayData().Data[0].GetLongData().Data = []int64{3, 1, 1, 10, 3}
	summary.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{
		DataBytes: 48, ValidityBits: map[int64]uint64{101: 3},
	}}
	candidates := percentileShard([]int64{1}, []int64{1})
	// One value equal to each endpoint and 4 inside the interval.
	candidates.FieldsData[1].GetScalars().GetArrayData().Data[0].GetLongData().Data = []int64{2, 0, 1, 1, 4, 1, 1, 0}
	candidates.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{
		DataBytes: 32, ValidityBits: map[int64]uint64{101: 5},
	}}

	legacy := &fakeLegacyQueryClient{query: func(round int) (*queryclient.LegacyQueryResult, error) {
		if round == 1 {
			return &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{summary}, Plans: []queryclient.ShardPlan{{}}}, nil
		}
		return &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{candidates}}, nil
	}}
	task := newQueryViewQueryTask(t, legacy, 1)
	task.ctx = t.Context()
	task.schema = mustNewSchemaInfo(testSchema())
	task.queryParams = &queryParams{limit: 1}
	task.GroupByFieldIds = []int64{100}
	compiled, err := agg.CompileAggregationPlan(functions)
	require.NoError(t, err)
	task.Aggregates = compiled.Physical
	task.aggregationFieldMap = mapping
	task.CollectQueryReadUsage = true

	require.NoError(t, task.Execute(t.Context()))
	require.NoError(t, task.PostExecute(t.Context()))
	require.Equal(t, 2, legacy.queryCalled)
	require.EqualValues(t, 80, task.ReadUsage().GetDataBytes())
	require.True(t, legacy.lastQuery.Req.GetCollectQueryReadUsage())
	require.True(t, legacy.lastQuery.PercentileCandidates)
	require.Equal(t, task.GetCollectionID(), legacy.lastQuery.Req.GetCollectionID())
	require.EqualValues(t, 8, task.ReadUsage().GetValidityBits()[101])
	require.Equal(t, []float64{4}, task.result.GetFieldsData()[0].GetScalars().GetDoubleData().GetData())
	require.Equal(t, querymeter.ReadBytes{Queried: 81, Returned: 8}, task.UsageBytes())
}

func TestPercentileCandidateFailureEscapesParent(t *testing.T) {
	legacy := &fakeLegacyQueryClient{err: merr.ErrServiceUnavailable}
	task := newQueryViewQueryTask(t, legacy, 1)
	task.queryViewPlans = []queryclient.ShardPlan{{}}
	_, err := task.readPercentileCandidates(t.Context(), nil, nil)
	require.ErrorIs(t, err, legacy.err)
	require.Equal(t, 1, legacy.queryCalled)
	require.True(t, legacy.lastQuery.PercentileCandidates)
	require.Equal(t, task.GetCollectionID(), legacy.lastQuery.Req.GetCollectionID())
	require.Equal(t, task.queryViewPlans, legacy.lastQuery.Plans)
}

func TestPercentileCandidateMissingUsageIsTerminal(t *testing.T) {
	legacy := &fakeLegacyQueryClient{queryResult: &queryclient.LegacyQueryResult{
		Results: []*internalpb.RetrieveResults{{Status: merr.Success()}},
	}}
	task := newQueryViewQueryTask(t, legacy, 1)
	task.queryViewPlans = []queryclient.ShardPlan{{}}
	_, err := task.readPercentileCandidates(t.Context(), nil, &internalpb.QueryReadUsage{})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.True(t, legacy.lastQuery.Req.GetCollectQueryReadUsage())
	require.Equal(t, 1, legacy.queryCalled)
}
