package dql

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient"
)

type pinnedSearchProjection struct {
	materialization *queryclient.SearchHitMaterialization
	fields          []int64
	dynamic         []string
}

func (p *pinnedSearchProjection) read(ctx context.Context, input any) ([][]*schemapb.FieldData, error) {
	results, reduced := input.([]*milvuspb.SearchResults)
	if !reduced {
		results = []*milvuspb.SearchResults{input.(*milvuspb.SearchResults)}
	}
	return p.materialization.Read(ctx, results, reduced, p.fields, p.dynamic)
}
