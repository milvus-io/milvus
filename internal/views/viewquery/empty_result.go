package viewquery

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func emptySearchResults(req *internalpb.SearchRequest) *internalpb.SearchResults {
	nq := req.GetNq()
	topK := req.GetTopk()
	result := &internalpb.SearchResults{
		Status:     merr.Success(),
		MetricType: req.GetMetricType(),
		NumQueries: nq,
		TopK:       topK,
		// Zero-segment (worker-side optimizeAndPin) and zero-worker (plan-level)
		// pruned searches never executed top-k reduction.
		IsTopkReduce:       false,
		IsRecallEvaluation: req.GetIsRecallEvaluation(),
		ResultData: &schemapb.SearchResultData{
			NumQueries: nq,
			TopK:       topK,
			Ids:        &schemapb.IDs{},
			Scores:     []float32{},
			Topks:      make([]int64, int(nq)),
			FieldsData: []*schemapb.FieldData{},
		},
		CostAggregation: &internalpb.CostAggregation{},
	}
	if req.GetCollectSearchReadUsage() {
		result.SearchReadUsage = &internalpb.QueryReadUsage{}
	}
	return result
}

func emptyQueryResults(req *internalpb.RetrieveRequest) *internalpb.RetrieveResults {
	result := &internalpb.RetrieveResults{
		Status:          merr.Success(),
		CostAggregation: &internalpb.CostAggregation{},
	}
	if req.GetCollectQueryReadUsage() {
		result.CostAggregation.QueryReadUsage = &internalpb.QueryReadUsage{}
	}
	return result
}

// EmptySearchResults preserves the regular/hybrid response shape for plans
// with no worker results, whether or not pruning was applied.
func EmptySearchResults(req *internalpb.SearchRequest) (*internalpb.SearchResults, error) {
	if !req.GetIsAdvanced() {
		return emptySearchResults(req), nil
	}
	requests, err := BuildSubSearchRequests(req)
	if err != nil {
		return nil, err
	}
	results := make([]*internalpb.SearchResults, len(requests))
	for i, request := range requests {
		results[i] = emptySearchResults(request)
	}
	return finishAdvancedSearch(req, results)
}
