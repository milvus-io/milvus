package operators

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Recall returns one score per query for the final approximate and ground-truth
// candidate lists. Empty lists have zero recall.
func Recall(results, gt *schemapb.SearchResultData) ([]float32, error) {
	if results.GetNumQueries() != gt.GetNumQueries() {
		return nil, merr.WrapErrParameterInvalidMsg("num of queries is inconsistent between search results(%d) and ground truth(%d)", results.GetNumQueries(), gt.GetNumQueries())
	}
	if results.GetIds().GetIdField() == nil || gt.GetIds().GetIdField() == nil {
		return make([]float32, results.GetNumQueries()), nil
	}
	switch ids := results.GetIds().GetIdField().(type) {
	case *schemapb.IDs_IntId:
		if gt.GetIds().GetIntId() == nil {
			return nil, merr.WrapErrParameterInvalidMsg("pk type is inconsistent between search results(int64) and ground truth(string)")
		}
		return recallByQuery(ids.IntId.GetData(), gt.GetIds().GetIntId().GetData(), results.GetTopks(), gt.GetTopks()), nil
	case *schemapb.IDs_StrId:
		if gt.GetIds().GetStrId() == nil {
			return nil, merr.WrapErrParameterInvalidMsg("pk type is inconsistent between search results(string) and ground truth(int64)")
		}
		return recallByQuery(ids.StrId.GetData(), gt.GetIds().GetStrId().GetData(), results.GetTopks(), gt.GetTopks()), nil
	default:
		return nil, merr.WrapErrParameterInvalidMsg("unsupported pk type")
	}
}

func recallByQuery[T string | int64](ids, gt []T, topks, gtTopks []int64) []float32 {
	scores := make([]float32, len(topks))
	for i, k := range topks {
		gtK := gtTopks[i]
		scores[i] = recallCal(ids[:k], gt[:gtK])
		ids, gt = ids[k:], gt[gtK:]
	}
	return scores
}

func recallCal[T string | int64](results []T, gts []T) float32 {
	if len(results) == 0 {
		return 0
	}

	gtSet := make(map[T]struct{}, len(gts))
	for _, gt := range gts {
		gtSet[gt] = struct{}{}
	}

	hit := 0
	for _, r := range results {
		if _, ok := gtSet[r]; ok {
			hit++
		}
	}
	return float32(hit) / float32(len(results))
}
