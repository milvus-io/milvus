package execution

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/explain"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
)

// buildSearchExplain merges per-segment execution explain payloads into a single
// worker-level ExplainSegmentGroup, recording per-segment references on Stage 2
// / normal searches so HybridSearch computes an exact segment union before
// Proxy strips them.
func buildSearchExplain(ctx context.Context, results []*segments.SearchResult, searchedSegments []segments.Segment, filterOnly bool, enableExprCache bool) *explainpb.ExecutionExplain {
	var rawSegments []*explainpb.ExecutionExplain
	for i, result := range results {
		if i >= len(searchedSegments) {
			break
		}
		node, err := result.GetExplain()
		if err != nil {
			var segID int64
			if seg := searchedSegments[i]; seg != nil {
				segID = seg.ID()
			}
			mlog.Warn(ctx, "failed to decode segment execution explain", mlog.Int64("segmentID", segID), mlog.Err(err))
			continue
		}
		if node == nil {
			continue
		}
		if filterOnly {
			if g := node.GetGroup(); g != nil {
				g.Segments = 0
				g.SealedSegments = 0
				g.GrowingSegments = 0
				g.RowsTotal = 0
				g.SegmentStats = nil
				stage1Ops := make([]*explainpb.ExplainOpStats, 0, len(g.GetOperators()))
				for _, op := range g.GetOperators() {
					if op == nil {
						continue
					}
					switch op.GetKind() {
					case explainpb.ExplainOp_EXPLAIN_OP_FILTER:
						op.Kind = explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER
						stage1Ops = append(stage1Ops, op)
					case explainpb.ExplainOp_EXPLAIN_OP_ELEMENT_FILTER:
						op.Kind = explainpb.ExplainOp_EXPLAIN_OP_STAGE1_ELEMENT_FILTER
						stage1Ops = append(stage1Ops, op)
					}
				}
				g.Operators = stage1Ops
			}
		} else if g := node.GetGroup(); g != nil {
			var segID int64
			if seg := searchedSegments[i]; seg != nil {
				segID = seg.ID()
			}
			isGrowing := g.GetGrowingSegments() > 0
			if enableExprCache && !isGrowing {
				g.Hints = nil
			}
			g.SegmentStats = []*explainpb.ExplainSegmentStats{{
				SegmentId: segID,
				RowsTotal: g.GetRowsTotal(),
				IsGrowing: isGrowing,
			}}
		}
		rawSegments = append(rawSegments, node)
	}
	return explain.Merge(rawSegments...)
}

// queryNodeExplain merges per-segment execution explain payloads into a single
// worker-level ExplainSegmentGroup. It is nil when no segment recorded anything.
func queryNodeExplain(
	ctx context.Context,
	results []segments.RetrieveSegmentResult,
) *explainpb.ExecutionExplain {
	var rawSegments []*explainpb.ExecutionExplain
	for _, result := range results {
		blob := result.Result.GetExplain()
		if len(blob) == 0 {
			continue
		}
		node := &explainpb.ExecutionExplain{}
		if err := proto.Unmarshal(blob, node); err != nil {
			var segID int64
			if result.Segment != nil {
				segID = result.Segment.ID()
			}
			mlog.Warn(ctx, "failed to decode segment execution explain", mlog.Int64("segmentID", segID), mlog.Err(err))
			continue
		}
		rawSegments = append(rawSegments, node)
	}
	return explain.Merge(rawSegments...)
}
