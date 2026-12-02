//go:build test && dynamic

package sqscheduler

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/sqscheduler/schedulertest"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSQSchedulerCompatibility(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	schema := schedulertest.VectorSchema()
	makeReq := func() *stageRequest {
		r := newStageRequest(t.Context(), "search", 1)
		req := &querypb.SearchRequest{Req: schedulertest.FloatANN(t, 1), DmlChannels: []string{"v1"}}
		r.search = &scheduledSearch{req: req, mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 10}}
		r.search.prepare(schema)
		return r
	}
	owner, other := makeReq(), makeReq()
	key := 123
	owner.entries[0].identity = key
	batch := func() bool { return canBatch([]*stageRequest{owner}, other, 1, 1) }
	require.False(t, batch())
	other.entries[0].identity = key
	require.True(t, batch())
	other.search.mvcc.GrowingTimetick++
	require.False(t, batch())
	other.search.mvcc.GrowingTimetick--
	other.search.compat.Req.EntityTtlPhysicalTime++
	require.False(t, batch())
	other.search.compat.Req.EntityTtlPhysicalTime--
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
	for _, mutate := range []func(*querypb.SearchRequest){
		func(r *querypb.SearchRequest) { r.DmlChannels = nil },
		func(r *querypb.SearchRequest) { r.FilterOnly = true },
		func(r *querypb.SearchRequest) { r.Req.SerializedExprPlan = []byte{255} },
		func(r *querypb.SearchRequest) { r.Req.Nq = 2 },
		func(r *querypb.SearchRequest) { r.Req.PlaceholderGroup = []byte{255} },
		func(r *querypb.SearchRequest) { r.Req.IsIterator = true },
	} {
		req := proto.CloneOf(owner.search.req)
		mutate(req)
		search := &scheduledSearch{req: req}
		search.prepare(schema)
		require.Nil(t, search.compat)
	}
	t.Run("partially overlapping reads stay separate", func(t *testing.T) {
		a, b := makeReq(), makeReq()
		a.entries = append(a.entries, &stageTask{request: a, index: 1})
		b.entries = append(b.entries, &stageTask{request: b, index: 1})
		a.entries[0].identity, b.entries[0].identity = 1, 1
		a.entries[1].identity, b.entries[1].identity = 2, 3
		require.False(t, canBatch([]*stageRequest{a}, b, 1, 1))
		b.entries[1].identity = 2
		require.True(t, canBatch([]*stageRequest{a}, b, 1, 1))
	})
	t.Run("request identity belongs to the member", func(t *testing.T) {
		req := proto.CloneOf(owner.search.req)
		req.Req.Base = &commonpb.MsgBase{MsgID: 42, Timestamp: 123}
		req.Req.ProtoReflect().SetUnknown([]byte{0xf8, 0x07, 1})
		original := proto.CloneOf(req)
		search := &scheduledSearch{req: req}
		search.prepare(schema)
		require.NotNil(t, search.compat)
		require.True(t, proto.Equal(original, req))
		require.Nil(t, search.compat.Req.PlaceholderGroup)
		require.Equal(t, req.Req.ProtoReflect().GetUnknown(), search.compat.Req.ProtoReflect().GetUnknown())
		require.Same(t, &req.Req.SerializedExprPlan[0], &search.compat.Req.SerializedExprPlan[0])
		require.Zero(t, search.compat.Req.Base.MsgID)
		require.Zero(t, search.compat.Req.Base.Timestamp)
		require.EqualValues(t, 42, req.Req.Base.MsgID)
		require.EqualValues(t, 123, req.Req.Base.Timestamp)
	})
	t.Run("vector layout must match the pinned schema", func(t *testing.T) {
		for _, dim := range []string{"0", "3"} {
			otherSchema := proto.CloneOf(schema)
			otherSchema.Fields[1].TypeParams[0].Value = dim
			search := &scheduledSearch{req: owner.search.req}
			search.prepare(otherSchema)
			require.Nil(t, search.compat, "schema dimension %s", dim)
		}
	})
}

func TestSQSchedulerMergedPriorityAfterCancellation(t *testing.T) {
	setExecutionSlots(t, "1")
	s := NewSQScheduler(0, metrics.QueryNodeSQScheduler)
	defer s.Close()
	begin := func() *SQHandle {
		h, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
		require.NoError(t, err)
		return h.Payload
	}
	owner, unrelated, follower := begin(), begin(), begin()
	defer owner.Close()
	defer unrelated.Close()
	defer follower.Close()

	// The first scan holds the slot while all three handles submit more work.
	started, release := make(chan int, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	blocker := blockingRead(owner.ctx, "search", 1, started, release)
	_, err := s.submitBatch(owner, []*stageRequest{blocker})
	require.NoError(t, err)
	receive(t, started)
	work := blockingRead(unrelated.ctx, "query", 1, make(chan int, 1), closedGate())
	_, err = s.submitBatch(unrelated, []*stageRequest{work})
	require.NoError(t, err)

	preparing, prepared := make(chan struct{}), make(chan struct{})
	finish := sync.OnceFunc(func() { close(prepared) })
	defer finish()
	scans := make(chan int, 2)
	batch := &searchBatch{ctx: t.Context(), reads: &PinnedSegments{Collection: &segments.Collection{}}}
	batch.refs.Store(1)
	newScan := func(h *SQHandle) *stageRequest {
		r := newStageRequest(h.ctx, "search", 2)
		for i, entry := range r.entries {
			entry.identity = i
		}
		plan := &querypb.SearchRequest{Req: schedulertest.FloatANN(t, 1), DmlChannels: []string{"v1"}}
		r.search = &scheduledSearch{req: plan}
		r.search.prepare(schedulertest.VectorSchema())
		r.bind = func(members []*stageRequest) physicalStage {
			batch.rank = members[0].group.rank
			return physicalStage{
				prepare: func(context.Context) error { close(preparing); <-prepared; return nil },
				visit:   func(_ context.Context, i int) error { scans <- i; return nil },
			}
		}
		return r
	}
	later, early := newScan(follower), newScan(owner)
	for _, sub := range []struct {
		h *SQHandle
		r *stageRequest
	}{{follower, later}, {owner, early}} {
		_, err = s.submitBatch(sub.h, []*stageRequest{sub.r})
		require.NoError(t, err)
	}
	unblock()
	receive(t, preparing)
	require.Same(t, early, early.group.members[0])
	require.Len(t, early.group.members, 2)
	owner.Close()
	receive(t, early.done)
	require.ErrorIs(t, early.err, context.Canceled)
	require.Equal(t, early.rank, later.rank)
	require.Less(t, later.rank, unrelated.rank)
	finish()
	receive(t, later.done)
	require.NoError(t, later.err)
	require.Equal(t, []int{0, 1}, []int{receive(t, scans), receive(t, scans)})
	// The surviving, younger subscriber starts the next physical stage.
	f, err := batchPhase(follower, batch, &batch.refine, "refine_selection", 1, func(context.Context, int) error { return nil }, emptyValue)
	require.NoError(t, err)
	_, err = f.Await()
	require.NoError(t, err)
	require.Equal(t, owner.rank, batch.refine.work.stage.rank)
	require.Greater(t, follower.rank, unrelated.rank)
	receive(t, work.done)
}
