//go:build test && dynamic

package sqscheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/execution"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSQSchedulerCompatibility(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	owner, other := indexedSearch(t, 1), indexedSearch(t, 1)
	batch := func() bool { return canBatch([]*stageTask{owner.entries[0]}, other, 1, 1, 1) }
	require.True(t, batch())
	deadlineCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	other.ctx = deadlineCtx
	require.False(t, batch())
	temporaryConfig(t, &cfg.MaxDeadlineMergeGap, "-1ms")
	require.True(t, batch())
	temporaryConfig(t, &cfg.MaxGroupNQ, "1")
	require.False(t, batch())
	temporaryConfig(t, &cfg.MaxGroupNQ, "10")
	temporaryConfig(t, &cfg.NQMergeRatio, "1")
	require.False(t, batch())
	temporaryConfig(t, &cfg.NQMergeRatio, "0")
	require.True(t, batch())
	temporaryConfig(t, &cfg.TopKMergeRatio, "2")
	other.search.req.Req.Topk = 3
	require.False(t, batch())
	temporaryConfig(t, &cfg.TopKMergeRatio, "10")
	require.True(t, batch())
}

func TestSQSearchMergeEligibility(t *testing.T) {
	r := indexedSearch(t, 1)
	req := r.search.req
	scheduling := execution.SearchScheduling{AllowNQMerge: true}
	check := func(want bool, reads *PinnedSegments) {
		t.Helper()
		s := &scheduledSearch{req: req, reads: reads}
		s.prepare(scheduling)
		require.Equal(t, want, s.compat != nil)
	}
	check(false, &PinnedSegments{Segments: []PinnedSegment{{}}})
	req.DmlChannels = nil
	check(true, r.search.reads)
	req.Req.Nq = paramtable.Get().QueryNodeCfg.MaxGroupNQ.GetAsInt64()
	check(false, r.search.reads)
	req.Req.Nq = 1
	scheduling.AllowNQMerge = false
	check(false, r.search.reads)
	req.FilterOnly = true
	check(true, r.search.reads) // FilterOnly counts rows without grouping or reranking.
}

func TestSQSearchReusesPreparedScheduling(t *testing.T) {
	for _, ids := range [][]int64{{1}, {1, 2}} {
		r := indexedSearch(t, ids...)
		// The scheduler should not consult the plan again for refine or
		// batching. The original bytes are still part of the merge signature.
		r.search.req.Req.SerializedExprPlan = []byte{0xff}
		s := &scheduledSearch{req: r.search.req, reads: r.search.reads}
		s.prepare(execution.SearchScheduling{GlobalRefine: true, AllowNQMerge: true})
		require.Equal(t, len(ids) > 1, s.deferRefine)
		require.NotNil(t, s.compat)
		require.Equal(t, s.req.Req.SerializedExprPlan, s.compat.plan)
	}
}
