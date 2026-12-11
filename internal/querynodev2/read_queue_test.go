package querynodev2

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/querynodev2/tasks"
	"github.com/milvus-io/milvus/internal/util/searchutil/scheduler"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type heldQueueTask struct {
	scheduler.Task
	release <-chan struct{}
}

func (t heldQueueTask) PreExecute() error {
	<-t.release
	return context.Canceled
}

func TestClearQueryStreamPreservesQueuedViewReads(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	key := cfg.QueryNodeCfg.MaxReadConcurrency.Key
	require.NoError(t, cfg.Save(key, "0"))
	t.Cleanup(func() { cfg.Reset(key) })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	node := NewQueryNode(ctx, nil)
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	node.scheduler = scheduler.NewScheduler("fifo")
	node.scheduler.Start()
	release := make(chan struct{})
	defer func() {
		cancel()
		close(release)
		node.scheduler.Stop()
	}()
	queryReq := &querypb.QueryRequest{Req: &internalpb.RetrieveRequest{}}
	// Occupy the only worker and the task being submitted to its pool.
	for range 2 {
		require.NoError(t, node.scheduler.Add(heldQueueTask{Task: tasks.NewQueryTask(ctx, nil, nil, queryReq), release: release}))
	}
	search := tasks.NewSearchTask(ctx, nil, nil, &querypb.SearchRequest{Req: &internalpb.SearchRequest{Nq: 1}}, 1)
	query := tasks.NewQueryTask(ctx, nil, nil, queryReq)
	require.NoError(t, node.scheduler.Add(search))
	require.NoError(t, node.scheduler.Add(query))
	clear := func(kind string, want int64) {
		t.Helper()
		resp, err := node.ClearReadTaskQueue(ctx, &internalpb.ClearReadTaskQueueRequest{TaskType: kind})
		require.NoError(t, merr.CheckRPCCall(resp, err))
		require.EqualValues(t, want, resp.GetQuerynodeQueuedCleared())
		require.EqualValues(t, want, resp.GetQueuedNqCleared())
	}
	clear("query_stream", 0)
	clear("search", 1)
	clear("query", 1)
}
