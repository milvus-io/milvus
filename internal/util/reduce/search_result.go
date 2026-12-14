package reduce

import (
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// NormalizeSearchResultTopks fills per-query zero counts omitted by older
// QueryNodes on empty results. The returned result may share the input.
func NormalizeSearchResultTopks(data *schemapb.SearchResultData, nq int64) (*schemapb.SearchResultData, error) {
	topks := data.GetTopks()
	if int64(len(topks)) == nq {
		return data, nil
	}
	if len(topks) == 0 && nq > 0 && data.GetNumQueries() == nq &&
		typeutil.GetSizeOfIDs(data.GetIds()) == 0 && len(data.GetScores()) == 0 {
		// Pre-decoded results can be shared with other consumers.
		normalized := proto.CloneOf(data)
		normalized.Topks = make([]int64, nq)
		return normalized, nil
	}
	return nil, merr.WrapErrServiceInternalMsg("search result has %d per-query hit counts, expected %d", len(topks), nq)
}
