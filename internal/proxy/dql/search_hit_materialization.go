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
	// projection names the $seg_id and $seg_offset items of the request,
	// which are filled from the hit locations.
	projection *outputProjection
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
	out, err := p.materialization.Read(ctx, results, p.fields, p.dynamic)
	if err != nil || len(p.projection.requeryOutputFields()) == 0 {
		return out, err
	}
	for i, result := range results {
		data := result.GetResults()
		if len(data.GetScores()) == 0 {
			continue
		}
		locations, err := p.materialization.Locations(data)
		if err != nil {
			return nil, err
		}
		out[i] = append(out[i], p.projection.hitLocationColumns(locations)...)
	}
	return out, nil
}
