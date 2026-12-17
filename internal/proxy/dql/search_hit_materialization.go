package dql

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type searchHitProjection struct {
	materialization *queryclient.SearchHitMaterialization
	fields          []int64
	dynamic         []string
}

func (p *searchHitProjection) read(ctx context.Context, input any) ([][]*schemapb.FieldData, error) {
	results, reduced := input.([]*milvuspb.SearchResults)
	if !reduced {
		result, ok := input.(*milvuspb.SearchResults)
		if !ok {
			return nil, merr.WrapErrServiceInternalMsg("invalid Search projection source %T", input)
		}
		results = []*milvuspb.SearchResults{result}
	}
	return p.materialization.Read(ctx, results, p.fields, p.dynamic)
}
