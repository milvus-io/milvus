package qnview

import (
	"context"

	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// Statistics samples physical rows on the exact ReadStates retained by the View.
// The MVCC is an application lower bound, not a historical count snapshot.
func (h *QNQueryViewHandler) Statistics(ctx context.Context, req *viewpb.StatisticsOnViewRequest) (int64, error) {
	return viewquery.CountRows(ctx, h, req)
}
