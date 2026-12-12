package segments

import (
	"context"
)

// SearchSelectedSegments runs on handles already pinned by a query-view lease.
func SearchSelectedSegments(ctx context.Context, req *SearchRequest, selected []Segment) ([]*SearchResult, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	kind := SegmentTypeGrowing
	if len(selected) > 0 {
		kind = selected[0].Type()
	}
	return searchSegments(ctx, nil, selected, kind, req)
}
