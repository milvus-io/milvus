package snview

import (
	"context"

	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type inlineStatisticsKey struct{}

// Statistics counts only growing segments not handed off at the chosen DataVersion.
// Its caller keeps the topology lease until the count and QN routing are returned.
func (h *SNQueryViewHandler) Statistics(ctx context.Context, req *viewpb.StatisticsOnViewRequest) (int64, error) {
	return viewquery.CountRows(context.WithValue(ctx, inlineStatisticsKey{}, true), h, req)
}
