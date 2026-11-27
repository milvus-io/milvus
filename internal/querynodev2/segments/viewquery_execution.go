package segments

import (
	"context"

	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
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

func RetrieveSelectedSegments(ctx context.Context, plan *RetrievePlan, req *querypb.QueryRequest, selected []Segment, opts ...RetrieveOption) ([]RetrieveSegmentResult, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	kind := SegmentTypeGrowing
	if len(selected) > 0 {
		kind = selected[0].Type()
	}
	return retrieveOnSegments(ctx, nil, selected, kind, plan, req, opts...)
}

// SegmentDispatch runs work once per selected segment, returning only after
// all dispatched calls have completed. Callers own the pinned selection.
type SegmentDispatch func(context.Context, int, func(context.Context, int) error) error

func SearchScheduledSegments(ctx context.Context, req *SearchRequest, selected []Segment, dispatch SegmentDispatch) ([]*SearchResult, error) {
	results := make([]*SearchResult, len(selected))
	err := dispatch(ctx, len(selected), func(ctx context.Context, i int) error {
		one, err := SearchSelectedSegments(ctx, req, selected[i:i+1])
		if err == nil {
			results[i] = one[0]
		}
		return err
	})
	if err != nil {
		for _, result := range results {
			if result != nil {
				result.Release()
			}
		}
		return nil, err
	}
	return results, nil
}

type segmentContinuationKey struct{}

// WithSegmentContinuation carries this request's execution reservation into
// reduce operators which discover additional segment work only after a scan.
func WithSegmentContinuation(ctx context.Context, dispatch SegmentDispatch) context.Context {
	return context.WithValue(ctx, segmentContinuationKey{}, dispatch)
}

func SegmentContinuation(ctx context.Context) SegmentDispatch {
	dispatch, _ := ctx.Value(segmentContinuationKey{}).(SegmentDispatch)
	return dispatch
}
