package frontend

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type searchPartitions struct {
	model.MetadataProvider
	indexErr, idsErr error
}

func (m searchPartitions) GetPartitionsIndex(context.Context, string, string) ([]string, error) {
	return []string{"p0", "p1"}, m.indexErr
}

func (m searchPartitions) GetPartitions(context.Context, string, string) (map[string]int64, error) {
	return map[string]int64{"p0": 20, "p1": 21}, m.idsErr
}

func TestSearchPartitionKeyIsolationAndMaterializedView(t *testing.T) {
	schema := constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, "books")
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{Name: "tenant", FieldID: 199, DataType: schemapb.DataType_Int64, IsPartitionKey: true})
	m := &model.CollectionMeta{Schema: mustNewSchemaInfo(schema), CollectionID: 17, PartitionKeyIsolation: true}
	ph, err := proto.Marshal(constructPlaceholderGroup(1, testVecDim))
	require.NoError(t, err)
	now := tsoutil.ComposeTSByTime(time.Now())
	for _, hybrid := range []bool{false, true} {
		for _, scenario := range []string{"materialized", "disabled", "missing filter", "IN", "manual partition", "index error", "partition error"} {
			t.Run(scenario, func(t *testing.T) {
				md := searchPartitions{}
				req := &milvuspb.SearchRequest{CollectionName: "books", Nq: 1, DslType: commonpb.DslType_BoolExprV1, Dsl: "tenant == 1", SearchParams: getValidSearchParams(), SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: ph}}
				switch scenario {
				case "missing filter":
					req.Dsl = ""
				case "IN":
					req.Dsl = "tenant in [1,2]"
				case "manual partition":
					req.PartitionNames = []string{"p1"}
				case "index error":
					md.indexErr = merr.ErrServiceUnavailable
				case "partition error":
					md.idsErr = merr.ErrServiceUnavailable
				}
				if hybrid {
					req.SubReqs = []*milvuspb.SubSearchRequest{{DslType: req.DslType, Dsl: req.Dsl, Nq: req.Nq, SearchParams: req.SearchParams, PlaceholderGroup: ph}}
					req.SearchParams = []*commonpb.KeyValuePair{{Key: LimitKey, Value: "3"}}
				}
				p := &SearchPlan{ctx: t.Context(), request: req, meta: m, metadata: md, Runtime: testSearchRuntime(), enableMaterializedView: scenario != "disabled", SearchRequest: &internalpb.SearchRequest{Base: &commonpb.MsgBase{Timestamp: now}}}
				err := p.prepare(t.Context())
				if scenario == "materialized" || scenario == "disabled" {
					require.NoError(t, err)
					require.Len(t, p.PartitionIDs, 1)
					require.Contains(t, []int64{20, 21}, p.PartitionIDs[0])
					require.Equal(t, scenario == "materialized", p.queryInfos[0].GetMaterializedViewInvolved())
					if scenario == "materialized" {
						require.Equal(t, "disable", p.queryInfos[0].GetHints())
					}
				} else {
					require.Error(t, err)
				}
			})
		}
	}
}

func TestSearchCompileMetadataAndInput(t *testing.T) {
	ph, err := proto.Marshal(constructPlaceholderGroup(1, testVecDim))
	require.NoError(t, err)
	for _, scenario := range []string{"timezone", "invalid timezone", "invalid ignoreGrowing", "missing output", "unsupported aggregate", "namespace", "sub namespace", "missing vector", "require partition key", "BLOB", "TEXT without storage v3", "TEXT with storage v3", "request deadline", "iterator", "TTL overflow"} {
		t.Run(scenario, func(t *testing.T) {
			s := constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, "books")
			req := &milvuspb.SearchRequest{CollectionName: "books", Nq: 1, DslType: commonpb.DslType_BoolExprV1, SearchParams: getValidSearchParams(), SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: ph}}
			now := time.Now()
			ctx := t.Context()
			cfg := SearchConfig{Runtime: testSearchRuntime(), Timestamp: tsoutil.ComposeTSByTime(now), Metadata: searchPartitions{}}
			extraField := func(dt schemapb.DataType) {
				s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 199, Name: "extra", DataType: dt})
			}
			add := func(key, value string) {
				req.SearchParams = append(req.SearchParams, &commonpb.KeyValuePair{Key: key, Value: value})
			}
			switch scenario {
			case "timezone", "invalid timezone":
				extraField(schemapb.DataType_Timestamptz)
				req.Dsl = "extra > ISO '2025-01-01T00:00:00'"
				zone := "Asia/Shanghai"
				if scenario == "invalid timezone" {
					zone = "missing/timezone"
				}
				add("timezone", zone)
			case "invalid ignoreGrowing":
				req.SearchParams = append([]*commonpb.KeyValuePair{{Key: IgnoreGrowingKey, Value: "wrong"}}, req.SearchParams...)
			case "missing output":
				req.OutputFields = []string{"missing"}
			case "unsupported aggregate":
				req.OutputFields = []string{"count(*)"}
			case "namespace":
				req.Namespace = proto.String("sample")
			case "sub namespace":
				req.SubReqs = []*milvuspb.SubSearchRequest{{Namespace: proto.String("sample")}}
			case "missing vector":
				s.Fields = s.Fields[:1]
			case "require partition key":
				cfg.Options.MustUsePartitionKey = true
			case "BLOB":
				extraField(schemapb.DataType_Blob)
			case "TEXT without storage v3", "TEXT with storage v3":
				extraField(schemapb.DataType_Text)
				cfg.Runtime.UseLoonFFI = scenario == "TEXT with storage v3"
			case "request deadline":
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, now.Add(time.Minute))
				defer cancel()
			case "iterator":
				add(IteratorField, "True")
				req.GuaranteeTimestamp = cfg.Timestamp - 1
			case "TTL overflow":
				cfg.Timestamp = tsoutil.ComposeTSByTime(time.UnixMilli(30))
			}
			cfg.Meta = &model.CollectionMeta{CollectionID: 12, Schema: mustNewSchemaInfo(s), UpdateTimestamp: 2, CollectionTTL: time.Second}
			p, err := CompileSearch(ctx, req, nil, cfg)
			switch scenario {
			case "request deadline":
				require.NoError(t, err)
				require.Equal(t, tsoutil.ComposeTSByTime(now.Add(time.Minute)), p.GetTimeoutTimestamp())
			case "iterator":
				require.NoError(t, err)
				require.Equal(t, req.GuaranteeTimestamp, p.GetMvccTimestamp())
			case "TEXT with storage v3":
				require.NoError(t, err)
			case "timezone":
				require.NoError(t, err)
				var serialized planpb.PlanNode
				require.NoError(t, proto.Unmarshal(p.SerializedExprPlan, &serialized))
				loc, err := time.LoadLocation("Asia/Shanghai")
				require.NoError(t, err)
				require.Equal(t, time.Date(2025, 1, 1, 0, 0, 0, 0, loc).UnixMicro(), serialized.GetVectorAnns().GetPredicates().GetUnaryRangeExpr().GetValue().GetInt64Val())
			default:
				require.Error(t, err)
			}
		})
	}
}

func TestFinalizeSearchIteratorKeepsBoundaryAndProjection(t *testing.T) {
	for _, stringPK := range []bool{false, true} {
		s := searchByPKTestSchema(false)
		ids := testSearchResultIDs(1, 2)
		if stringPK {
			s.Fields[0].DataType = schemapb.DataType_VarChar
			ids = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a", "b"}}}}
		}
		p := &SearchPlan{SearchRequest: &internalpb.SearchRequest{MvccTimestamp: 123, Nq: 1}, request: &milvuspb.SearchRequest{CollectionName: s.Name, SearchParams: []*commonpb.KeyValuePair{{Key: TimefieldsKey, Value: "year"}}}, schema: mustNewSchemaInfo(s), isIterator: true, userRequestedPkFieldExplicitly: true, legacyGroupByWire: true, queryInfos: []*planpb.QueryInfo{{RoundDecimal: 1, SearchIteratorV2Info: &planpb.SearchIteratorV2Info{Token: "page", BatchSize: 2}}}}
		group := &schemapb.FieldData{FieldName: "g", FieldId: 103, Type: schemapb.DataType_Int64}
		r := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{NumQueries: 1, Ids: ids, Topks: []int64{2}, Scores: []float32{2.345, 1.678}, GroupByFieldValues: []*schemapb.FieldData{group}}}
		require.NoError(t, p.finalize(t.Context(), r, "IP"))
		require.EqualValues(t, 123, r.GetSessionTs())
		require.Equal(t, []float32{2.3, 1.7}, r.Results.Scores)
		cursor := r.Results.SearchIteratorV2Results
		require.Equal(t, "page", cursor.Token)
		bound, typ, found, pk, elem, ok := decodeSearchIterCursor(cursor.Cursor)
		require.True(t, ok)
		require.True(t, found)
		require.Nil(t, elem)
		require.Equal(t, float32(1.678), bound)
		require.Equal(t, s.Fields[0].DataType, typ)
		if stringPK {
			require.Equal(t, []byte("b"), pk)
		} else {
			require.Equal(t, int64ToBigEndianBytes(2), pk)
		}
		require.Same(t, group, r.Results.GroupByFieldValue)
		require.Empty(t, r.Results.GroupByFieldValues)
		require.Equal(t, []string{"id"}, r.Results.OutputFields)
		require.Equal(t, "id", r.Results.PrimaryFieldName)
	}
}
