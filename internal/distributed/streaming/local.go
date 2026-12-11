package streaming

import (
	"context"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type localServiceImpl struct {
	*walAccesserImpl
}

// GetMetrics gets the metrics of the wal.
func (w localServiceImpl) GetMetricsIfLocal(ctx context.Context) (*types.StreamingNodeMetrics, error) {
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, ErrWALAccesserClosed
	}
	defer w.lifetime.Done()

	return w.handlerClient.GetWALMetricsIfLocal(ctx)
}
