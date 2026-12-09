package viewquery

import (
	"context"

	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

// Scheduler executes ready concrete segment tasks and performs node-local reduce.
type Scheduler interface {
	Search(ctx context.Context, tasks SearchSegmentTasks) (*internalpb.SearchResults, error)
	Query(ctx context.Context, tasks QuerySegmentTasks) (*internalpb.RetrieveResults, error)
}

// SearchStreamScheduler is optionally implemented by schedulers that can open a
// pull-based node-local ReduceStream over per-segment iterators. When ok is
// false and err is nil, the caller retains tasks ownership and falls back to
// Scheduler.Search on those same tasks.
type SearchStreamScheduler interface {
	OpenSearchStream(ctx context.Context, tasks SearchSegmentTasks, chunkBytes int) (stream searchreducestream.ReduceStream, ok bool, err error)
}
