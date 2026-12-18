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
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/internal/querytest"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Feed the SDK adapters' requests to the real compiler. Capture plans only
// at the scan boundary so these tests don't depend on compiler internals.
type dqlReadHost struct {
	cache      Cache
	timestamp  uint64
	partitions bool
}

func (h dqlReadHost) ResolveCollection(ctx context.Context, db, name string) (*queryclient.CollectionMetadata, error) {
	id, err := h.cache.GetCollectionID(ctx, db, name)
	if err != nil {
		return nil, err
	}
	info, err := h.cache.GetCollectionInfo(ctx, db, name, id)
	if err != nil {
		return nil, err
	}
	m := &queryclient.CollectionMetadata{CollectionID: id, DBName: db, CollectionName: name, Schema: info.Schema, VChannels: info.VChannels, CollectionTTL: time.Duration(info.CollectionTTL), Properties: info.Properties, ConsistencyLevel: info.ConsistencyLevel, UpdateTimestamp: info.UpdateTimestamp, PartitionKeyIsolation: info.PartitionKeyIsolation, QueryMode: info.QueryMode}
	if info.Schema.IsPartitionKeyCollection() {
		m.IndexedPartitionNames, err = h.cache.GetPartitionsIndex(ctx, db, name)
		if err != nil {
			return nil, err
		}
	}
	if h.partitions || info.Schema.IsPartitionKeyCollection() {
		m.PartitionIDs, err = h.cache.GetPartitions(ctx, db, name)
	}
	return m, err
}
func (h dqlReadHost) InvalidateCollection(context.Context, string, string) {}
func (h dqlReadHost) AllocTimestamp(context.Context) (uint64, error) {
	if h.timestamp != 0 {
		return h.timestamp, nil
	}
	return tsoutil.ComposeTSByTime(time.Now()), nil
}

func (h dqlReadHost) config() queryclient.ViewQueryClientConfig {
	return queryclient.ViewQueryClientConfig{MetadataProvider: h, TSOProvider: h}
}

func compileQuery(ctx context.Context, t *testing.T, task *QueryTask) error {
	t.Helper()
	if err := task.PreExecute(ctx); err != nil {
		return err
	}
	h := dqlReadHost{cache: task.GetMetaCache(), timestamp: task.GetBase().GetTimestamp(), partitions: len(task.request.PartitionNames) > 0}
	task.input.Time.BeginTs = h.timestamp
	var compiled *internalpb.RetrieveRequest
	shards := &querytest.Shards{Plan: func(_ context.Context, r *viewpb.GetQueryPlanRequest, _ *viewpb.QueryPlan) error {
		compiled = proto.CloneOf(r.GetLegacyRetrieveRequest())
		return merr.ErrServiceUnimplemented
	}}
	task.viewQueryClient = shards.Client(t, h.config())
	err := task.Execute(ctx)
	shards.Plan = nil
	if compiled != nil && errors.Is(err, merr.ErrServiceUnimplemented) {
		task.RetrieveRequest = compiled
		return nil
	}
	return err
}

func compileSearch(ctx context.Context, t *testing.T, task *SearchTask) error {
	t.Helper()
	return runSearchTest(ctx, t, task, nil, nil)
}

func runSearchTest(ctx context.Context, t *testing.T, task *SearchTask, rows []*internalpb.SearchResults, fields []*schemapb.FieldData) error {
	t.Helper()
	if err := task.PreExecute(ctx); err != nil {
		return err
	}
	h := dqlReadHost{cache: task.GetMetaCache(), timestamp: task.GetBase().GetTimestamp(), partitions: len(task.request.PartitionNames) > 0}
	var compiled *internalpb.SearchRequest
	shards := &querytest.Shards{}
	results := make(map[string]*internalpb.SearchResults, len(rows))
	for i, row := range rows {
		channel := strconv.Itoa(i)
		shards.Channels = append(shards.Channels, channel)
		results[channel] = row
	}
	shards.Plan = func(_ context.Context, req *viewpb.GetQueryPlanRequest, _ *viewpb.QueryPlan) error {
		if len(rows) == 0 || req.GetShardId().GetVchannel() == shards.Channels[0] {
			compiled = proto.CloneOf(req.GetLegacySearchRequest())
		}
		if rows == nil {
			return merr.ErrServiceUnimplemented
		}
		return nil
	}
	if rows != nil {
		querytest.UseBatch(t)
		shards.Search = func(_ context.Context, r *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error) {
			return proto.CloneOf(results[r.GetShardId().GetVchannel()]), nil
		}
	}
	c := shards.Client(t, h.config())
	task.viewQueryClient = c
	if fields != nil {
		// The fixture has one set of rows across all winning channels.
		// Let the real retained scan and PK merge handle the empty shards.
		shards.Query = func(_ context.Context, r *viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error) {
			if r.GetLegacyReq().GetQueryLabel() != metrics.ReQueryLabel {
				return nil, merr.WrapErrServiceInternalMsg("expected a retained Search refill")
			}
			out := &internalpb.RetrieveResults{Status: merr.Success()}
			if r.GetShardId().GetVchannel() == shards.Channels[0] {
				out.FieldsData = fields
				for _, field := range fields {
					if field.GetFieldName() == testInt64Field {
						out.Ids = &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: field.GetScalars().GetLongData()}}
					}
				}
			}
			return out, nil
		}
		query := mockey.Mock(mockey.GetMethod(c, "Query")).Return(nil, merr.ErrServiceInternal).Build()
		defer query.UnPatch()
		defer func() { require.Zero(t, query.Times(), "refill must not start a nested Query") }()
	}
	err := task.Execute(ctx)
	if compiled != nil {
		task.SearchRequest = compiled
		if rows == nil && errors.Is(err, merr.ErrServiceUnimplemented) {
			return nil
		}
	}
	return err
}

func setReadOption(t *testing.T, item *paramtable.ParamItem, on bool) {
	t.Helper()
	old := item.GetValue()
	require.NoError(t, paramtable.Get().Save(item.Key, strconv.FormatBool(on)))
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(item.Key, old)) })
}

func admissionTestHost(t *testing.T) dqlReadHost {
	t.Helper()
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{
			FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}},
		},
	}})
	mockTest(t, (*metacache.MetaCache).GetCollectionID, int64(42), nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{CollID: 42, Schema: schema}, nil)
	querytest.UseBatch(t)
	return dqlReadHost{cache: newTestCache(), timestamp: tsoutil.ComposeTSByTime(time.Now())}
}

func TestSearchTaskAdmissionReport(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		null, short, fail              bool
		refreshAt                      int32
		scans                          int32
		retries, insufficient, recalls float64
	}{
		{name: "mixed", scans: 3, retries: 1, recalls: 1},
		{name: "short", short: true, scans: 3, retries: 1, insufficient: 1, recalls: 1},
		{name: "error", fail: true, scans: 2, retries: 1},
		{name: "refresh_fallback", refreshAt: 2, short: true, scans: 4, retries: 1, insufficient: 1, recalls: 1},
		{name: "refresh_recall", refreshAt: 3, scans: 5, retries: 1, recalls: 1},
		{name: "null", null: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := admissionTestHost(t)
			setReadOption(t, &paramtable.Get().AutoIndexConfig.EnableResultLimitCheck, true)
			ids := func(keys ...int64) *schemapb.IDs {
				return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: keys}}}
			}
			request := &milvuspb.SearchRequest{
				DbName: "db", CollectionName: "pk_admission_" + tc.name, SearchInput: &milvuspb.SearchRequest_Ids{Ids: ids(1, 2, 3)},
				SearchParams: []*commonpb.KeyValuePair{{Key: AnnsFieldKey, Value: "vec"}, {Key: TopKKey, Value: "2"}, {Key: "metric_type", Value: "IP"}},
			}
			labels := []string{paramtable.GetStringNodeID(), metrics.SearchLabel, request.DbName, request.CollectionName}
			retry := metrics.ProxyRetrySearchCount.WithLabelValues(labels...)
			insufficient := metrics.ProxyRetrySearchResultInsufficientCount.WithLabelValues(labels...)
			recall := metrics.ProxyRecallSearchCount.WithLabelValues(labels...)
			beforeRetry, beforeShort, beforeRecall := promtest.ToFloat64(retry), promtest.ToFloat64(insufficient), promtest.ToFloat64(recall)
			shards := &querytest.Shards{}
			shards.Query = func(_ context.Context, _ *viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error) {
				values := []float32{1, 2, 3, 4}
				if tc.null {
					values = nil
				}
				vectors := testutils.GenerateVectorFieldDataWithValue(schemapb.DataType_FloatVector, "vec", 101, values, 2)
				typeutil.SetFieldDataValidData(vectors, []bool{!tc.null, false, !tc.null})
				return &internalpb.RetrieveResults{
					Status: merr.Success(), Ids: ids(1, 2, 3), ScannedTotalBytes: 5, ScannedRemoteBytes: 2,
					FieldsData: []*schemapb.FieldData{
						testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_Int64, "id", 100, []int64{1, 2, 3}), vectors,
					},
				}, nil
			}
			shards.Search = func(_ context.Context, r *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error) {
				i := shards.SearchCalls.Load()
				assert.EqualValues(t, 2, r.GetLegacyReq().GetNq())
				assert.Equal(t, i == 1, r.GetLegacyReq().IsTopkReduce)
				// Fallback disables optimization. After a refresh the new
				// primary runs directly, then requests ground truth again.
				recallAt := int32(3)
				if tc.refreshAt != 0 && i > tc.refreshAt {
					recallAt = tc.refreshAt + 2
				}
				assert.Equal(t, i == recallAt, r.GetLegacyReq().IsRecallEvaluation)
				if i == tc.refreshAt {
					return nil, merr.ErrQueryViewNotReady
				}
				if tc.fail && i == 2 {
					return nil, merr.ErrServiceInternal
				}
				page := &schemapb.SearchResultData{NumQueries: 2, TopK: 2, Topks: []int64{2, 2}, Ids: ids(5, 6, 7, 8), Scores: []float32{.9, .8, .7, .6}}
				if i == 1 || tc.short && i == tc.scans-1 {
					page.Topks, page.Ids, page.Scores = []int64{1, 1}, ids(5, 7), []float32{.9, .7}
				}
				return &internalpb.SearchResults{
					Status: merr.Success(), NumQueries: 2, TopK: 2, MetricType: "IP", ResultData: page,
					IsTopkReduce: i == 1, IsRecallEvaluation: true, ScannedTotalBytes: 10 * int64(i), ScannedRemoteBytes: int64(i),
				}, nil
			}
			task := &SearchTask{
				baseTask: baseTask{MetaCache: host.cache}, ctx: t.Context(), request: request,
				SearchRequest: &internalpb.SearchRequest{IsTopkReduce: true}, viewQueryClient: shards.Client(t, host.config()),
			}
			var queued *SearchTask
			admissions := 0
			err := task.Run(t.Context(), func(ctx context.Context, attempt *SearchTask) error {
				admissions++
				require.NotSame(t, queued, attempt)
				queued = attempt
				return attempt.Execute(ctx)
			})
			require.NotNil(t, queued)
			wantAdmissions := 1
			if tc.refreshAt != 0 {
				wantAdmissions++
			}
			require.Equal(t, wantAdmissions, admissions)
			require.EqualValues(t, wantAdmissions, shards.QueryCalls.Load())
			require.Equal(t, tc.scans, shards.SearchCalls.Load())
			require.Equal(t, beforeRetry+tc.retries, promtest.ToFloat64(retry))
			require.Equal(t, beforeShort+tc.insufficient, promtest.ToFloat64(insufficient))
			require.Equal(t, beforeRecall+tc.recalls, promtest.ToFloat64(recall))
			if tc.fail {
				require.ErrorIs(t, err, merr.ErrServiceInternal)
				require.Nil(t, task.Result())
				require.Nil(t, queued.Result())
				return
			}
			require.NoError(t, err)
			require.Same(t, task.response.Result, task.Result())
			require.EqualValues(t, 3, task.Result().Results.NumQueries)
			if tc.null {
				require.Nil(t, queued.response)
				require.Nil(t, queued.Result())
				require.Equal(t, []int64{0, 0, 0}, task.Result().Results.Topks)
				require.EqualValues(t, 5, task.StorageCost().ScannedTotalBytes)
				return
			}
			require.Same(t, queued.response.Result, queued.Result())
			require.EqualValues(t, 2, queued.GetNq())
			require.EqualValues(t, 2, queued.Result().Results.NumQueries)
			require.Equal(t, []float32{1, 1}, queued.Result().Results.Recalls)
			require.Equal(t, []float32{1, 0, 1}, task.Result().Results.Recalls)
			require.Equal(t, queued.StorageCost(), task.StorageCost())
			winningScan := int64(tc.scans - 1)
			require.True(t, task.response.Report.FallbackTriggered)
			require.Equal(t, tc.short, task.response.Report.FallbackInsufficient)
			require.True(t, task.response.Report.RecallEvaluated)
			require.EqualValues(t, 5+10*winningScan, task.StorageCost().ScannedTotalBytes)
			require.EqualValues(t, 2+winningScan, task.StorageCost().ScannedRemoteBytes)
			require.Equal(t, task.StorageCost(), task.response.Report.ScanCost)
		})
	}
}

func TestQueryTaskAdmissionRestart(t *testing.T) {
	host := admissionTestHost(t)
	cfg := host.config()
	inSlot := false
	cfg.Observer.OnReadiness = func(context.Context) { require.False(t, inSlot) }
	cfg.Observer.OnRetry = func(context.Context, error) { require.False(t, inSlot) }
	shards := &querytest.Shards{}
	shards.Query = func(_ context.Context, _ *viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error) {
		assert.True(t, inSlot)
		if shards.QueryCalls.Load() == 1 {
			return nil, merr.ErrQueryViewNotReady
		}
		return &internalpb.RetrieveResults{Status: merr.Success()}, nil
	}
	task := &QueryTask{
		baseTask: baseTask{MetaCache: host.cache}, ctx: t.Context(), RetrieveRequest: &internalpb.RetrieveRequest{},
		request:         &milvuspb.QueryRequest{DbName: "db", CollectionName: "admission", Expr: "id > 0"},
		viewQueryClient: shards.Client(t, cfg),
	}
	var attempts []taskmodel.Task
	err := task.Run(t.Context(), func(attempt taskmodel.Task) error {
		attempts = append(attempts, attempt)
		require.NoError(t, attempt.OnEnqueue())
		attempt.SetID(int64(len(attempts)))
		inSlot = true
		defer func() { inSlot = false }()
		return attempt.Execute(attempt.TraceCtx())
	})
	require.NoError(t, err)
	require.Len(t, attempts, 2)
	require.NotSame(t, attempts[0], attempts[1])
	require.EqualValues(t, 2, task.ID())
	require.NotNil(t, task.result)
}
