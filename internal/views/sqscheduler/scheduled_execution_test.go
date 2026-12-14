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
	for _, tc := range []struct {
		name               string
		ids                []int64
		schedule           execution.SearchSchedule
		batch, deferRefine bool
	}{
		{"ordinary", []int64{1, 2}, execution.SearchSchedule{}, true, false},
		{"single refine", []int64{1}, execution.SearchSchedule{Refine: true}, true, false},
		{"shared refine", []int64{1, 2}, execution.SearchSchedule{Refine: true}, true, true},
		{"isolated refine", []int64{1, 2}, execution.SearchSchedule{Refine: true, Separate: true}, false, true},
		{"iterator", []int64{1}, execution.SearchSchedule{Separate: true}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := indexedSearch(t, tc.ids...).search
			// Preparation already checked the wire input. No second decode is needed.
			r.req.Req.SerializedExprPlan = []byte{255}
			r.req.DmlChannels = nil
			s := &scheduledSearch{req: r.req, reads: r.reads}
			s.prepare(tc.schedule)
			require.Equal(t, tc.batch, s.compat != nil)
			require.Equal(t, tc.deferRefine, s.deferRefine)
		})
	}
	r := indexedSearch(t, 1).search
	s := &scheduledSearch{req: r.req, reads: &PinnedSegments{Segments: []PinnedSegment{{}}}}
	s.prepare(execution.SearchSchedule{})
	require.Nil(t, s.compat)
	s.reads = r.reads
	s.req.Req.Nq = paramtable.Get().QueryNodeCfg.MaxGroupNQ.GetAsInt64()
	s.prepare(execution.SearchSchedule{})
	require.Nil(t, s.compat)
}
