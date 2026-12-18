package execution

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/explain"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// buildSearchExplain merges per-segment execution explain payloads into a single
// worker-level ExplainSegmentGroup, recording per-segment stats on Stage 2 /
// normal searches (and per-segment operator pipelines when level is Detail).
func buildSearchExplain(ctx context.Context, results []*segments.SearchResult, searchedSegments []segments.Segment, filterOnly bool, enableExprCache bool, level planpb.ExplainLevel) *explainpb.ExecutionExplain {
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
		if g := node.GetGroup(); g != nil {
			var segID int64
			if seg := searchedSegments[i]; seg != nil {
				segID = seg.ID()
			}
			isGrowing := g.GetGrowingSegments() > 0
			if filterOnly {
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
				if level == planpb.ExplainLevel_ExplainLevelDetail && (len(g.Operators) > 0 || len(g.Hints) > 0) {
					g.SegmentStats = []*explainpb.ExplainSegmentStats{{
						SegmentId: segID,
						IsGrowing: isGrowing,
						Operators: g.Operators,
						Hints:     g.GetHints(),
					}}
				}
			} else {
				if enableExprCache && !isGrowing {
					g.Hints = nil
				}
				segStats := &explainpb.ExplainSegmentStats{
					SegmentId: segID,
					RowsTotal: g.GetRowsTotal(),
					IsGrowing: isGrowing,
				}
				if level == planpb.ExplainLevel_ExplainLevelDetail {
					segStats.Operators = g.GetOperators()
					segStats.Hints = g.GetHints()
				}
				g.SegmentStats = []*explainpb.ExplainSegmentStats{segStats}
			}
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
	level planpb.ExplainLevel,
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
		if level == planpb.ExplainLevel_ExplainLevelDetail {
			if g := node.GetGroup(); g != nil {
				var segID int64
				if result.Segment != nil {
					segID = result.Segment.ID()
				}
				g.SegmentStats = []*explainpb.ExplainSegmentStats{{
					SegmentId: segID,
					RowsTotal: g.GetRowsTotal(),
					IsGrowing: g.GetGrowingSegments() > 0,
					Operators: g.GetOperators(),
					Hints:     g.GetHints(),
				}}
			}
		}
		rawSegments = append(rawSegments, node)
	}
	return explain.Merge(rawSegments...)
}
