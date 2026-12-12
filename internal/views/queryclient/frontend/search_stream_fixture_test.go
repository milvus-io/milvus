package frontend

import (
	"context"
	"io"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
)

type fixtureSearchRecv struct {
	chunk *internalpb.SearchResults
	err   error
}

type fixtureSearchStream struct {
	recv       []fixtureSearchRecv
	next       int
	closeCalls int
}

func (s *fixtureSearchStream) Recv() (*internalpb.SearchResults, error) {
	if s.next >= len(s.recv) {
		return nil, io.EOF
	}
	result := s.recv[s.next]
	s.next++
	return result.chunk, result.err
}

func (s *fixtureSearchStream) Close() error {
	s.closeCalls++
	return nil
}

func (*fixtureSearchStream) Interrupt() (*internalpb.SearchResults, error) {
	return nil, nil
}

func hybridFixturePlan(collName string, data [][]string, outputFields []string) *SearchPlan {
	subReqs := []*milvuspb.SubSearchRequest{}
	for _, item := range data {
		subReq := &milvuspb.SubSearchRequest{
			SearchParams: []*commonpb.KeyValuePair{
				{Key: TopKKey, Value: "10"},
			},
			Nq: int64(len(item)),
		}
		subReqs = append(subReqs, subReq)
	}
	functionSchema := &schemapb.FunctionSchema{
		Name:             "test",
		Type:             schemapb.FunctionType_Rerank,
		InputFieldNames:  []string{},
		OutputFieldNames: []string{},
		Params: []*commonpb.KeyValuePair{
			{Key: "reranker", Value: "rrf"},
		},
	}

	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "intField", DataType: schemapb.DataType_Int64},
		},
	}
	funcScoreSchema := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{functionSchema}}
	rerankMeta, err := newRerankMeta(schema, funcScoreSchema)
	if err != nil {
		panic(err)
	}
	task := &SearchPlan{
		ctx:            context.Background(),
		collectionName: collName,
		SearchRequest: &internalpb.SearchRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_Search,
				Timestamp: uint64(time.Now().UnixNano()),
			},
			Topk:       10,
			Nq:         2,
			IsAdvanced: true,
			SubReqs: []*internalpb.SubSearchRequest{
				{
					Topk: 10,
					Nq:   2,
				},
				{
					Topk: 10,
					Nq:   2,
				},
			},
		},
		request: &milvuspb.SearchRequest{
			CollectionName: collName,
			SubReqs:        subReqs,
			SearchParams: []*commonpb.KeyValuePair{
				{Key: LimitKey, Value: "10"},
			},
			FunctionScore: funcScoreSchema,
			OutputFields:  outputFields,
		},
		schema: &schemaInfo{
			CollectionSchema: schema,
			PkField:          &schemapb.FieldSchema{FieldID: 100, Name: "int64", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},

		Runtime: testSearchRuntime(),
		rankParams: &rankParams{
			limit:        10,
			offset:       0,
			roundDecimal: 0,
		},
		queryInfos:             []*planpb.QueryInfo{{}, {}},
		rerankMeta:             rerankMeta,
		translatedOutputFields: outputFields,
	}
	return task
}

func genTestSearchResultData(nq int64, topk int64, dType schemapb.DataType, fieldName string, fieldId int64, IsAdvanced bool) *internalpb.SearchResults {
	result := &internalpb.SearchResults{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_SearchResult,
			MsgID:     0,
			Timestamp: 0,
			SourceID:  0,
		},
		Status: &commonpb.Status{
			ErrorCode: commonpb.ErrorCode_Success,
			Reason:    "",
		},
		MetricType:               "COSINE",
		NumQueries:               nq,
		TopK:                     topk,
		SealedSegmentIDsSearched: nil,
		ChannelIDsSearched:       nil,
		GlobalSealedSegmentIDs:   nil,
		SlicedBlob:               nil,
		SlicedNumCount:           1,
		SlicedOffset:             0,
		IsAdvanced:               IsAdvanced,
	}

	tops := make([]int64, nq)
	for i := 0; i < int(nq); i++ {
		tops[i] = topk
	}

	resultData := &schemapb.SearchResultData{
		NumQueries: nq,
		TopK:       topk,
		Scores:     testutils.GenerateFloat32Array(int(nq * topk)),
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: testutils.GenerateInt64Array(int(nq * topk)),
				},
			},
		},
		Topks: tops,
		FieldsData: []*schemapb.FieldData{
			testutils.GenerateScalarFieldData(dType, fieldName, int(nq*topk)),
			testutils.GenerateScalarFieldData(schemapb.DataType_Int64, testInt64Field, int(nq*topk)),
		},
		AllSearchCount: nq * topk,
	}
	resultData.FieldsData[0].FieldId = fieldId
	sliceBlob, _ := proto.Marshal(resultData)
	if !IsAdvanced {
		result.SlicedBlob = sliceBlob
	} else {
		result.SubResults = []*internalpb.SubSearchResults{
			{
				SlicedBlob:     sliceBlob,
				SlicedNumCount: 1,
				SlicedOffset:   0,
				MetricType:     "COSINE",
			},
		}
	}
	return result
}

func streamTestPlan(topK int64) *SearchPlan {
	return &SearchPlan{
		Runtime: testSearchRuntime(), ctx: context.Background(), request: &milvuspb.SearchRequest{DbName: "default"},
		schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{}}, SearchRequest: &internalpb.SearchRequest{Nq: 1, Topk: topK, MetricType: "IP", CollectionID: 1},
	}
}

func runFixtureGraph(ctx context.Context, p *SearchPlan, rows []*internalpb.SearchResults, candidates *Candidates, fields []*schemapb.FieldData) (*milvuspb.SearchResults, error) {
	result, err := RunSearch(ctx, p, func(context.Context, *internalpb.SearchRequest) (dag.Artifact[*SearchScan[struct{}]], error) {
		return dag.Artifact[*SearchScan[struct{}]]{Value: &SearchScan[struct{}]{Rows: rows, Candidates: candidates}}, nil
	}, func(context.Context, struct{}, *schemapb.IDs, []string) (dag.Artifact[[]*schemapb.FieldData], error) {
		return dag.Artifact[[]*schemapb.FieldData]{Value: fields}, nil
	})
	if err != nil {
		return nil, err
	}
	return result.Result, nil
}
