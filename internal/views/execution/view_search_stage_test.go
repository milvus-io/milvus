package execution

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

// runViewSearchStages drives a prepared request through the same segment,
// reduction and output stages used by SQScheduler.
func runViewSearchStages(t *testing.T, ctx context.Context, collection *segments.Collection, req *querypb.SearchRequest, selected []segments.Segment, nodeID int64, refine bool) *internalpb.SearchResults {
	t.Helper()
	prepared, err := PrepareViewSearch(ctx, collection, req, selected, nodeID)
	require.NoError(t, err)
	defer prepared.Release()
	parts := make([]*ViewSearchPart, len(selected))
	for i, segment := range selected {
		parts[i] = &ViewSearchPart{}
		defer parts[i].Release()
		require.NoError(t, parts[i].Scan(ctx, prepared, []segments.Segment{segment}, refine))
	}
	if req.GetFilterOnly() {
		return ViewFilterResult(parts)
	}
	if refine {
		require.True(t, prepared.Schedule.Refine)
		require.False(t, prepared.fastReduce)
		require.NoError(t, SelectViewRefineCandidates(ctx, parts))
		for _, part := range parts {
			require.NoError(t, part.Refine(ctx))
			require.NotNil(t, part.frame)
		}
	}
	return finishViewSearchStages(t, ctx, parts)
}

func finishViewSearchStages(t *testing.T, ctx context.Context, parts []*ViewSearchPart) *internalpb.SearchResults {
	t.Helper()
	hits, err := ReduceViewSearch(ctx, parts)
	require.NoError(t, err)
	defer hits.Release()
	if hits.NeedsRerank() {
		for i := range hits.L1InputCount() {
			require.NoError(t, hits.FetchL1Input(ctx, i))
		}
		require.NoError(t, hits.Rerank(ctx))
	}
	if hits.FetchCount() > 0 {
		for i := range hits.FetchCount() {
			require.NoError(t, hits.Fetch(ctx, i))
		}
		require.NoError(t, hits.AssembleFields(ctx))
	}
	out, err := hits.Results(ctx)
	require.NoError(t, err)
	require.Len(t, out, 1)
	return out[0]
}
