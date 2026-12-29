package topology

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type handoffTest struct {
	*Controller
	nodes   map[int64]*types.StreamingNodeInfoWithResourceGroup
	writers map[string]int64
	nowAt   time.Time
}

func newHandoffTest(t *testing.T, names ...string) *handoffTest {
	t.Helper()
	var seq uint64
	c, err := Recover(t.Context(), streamingcoord.NewReplicaTopologyCatalog(setupTopologyKV(t)), func(context.Context) (uint64, error) { seq++; return seq, nil })
	require.NoError(t, err)
	h := &handoffTest{Controller: c, nodes: map[int64]*types.StreamingNodeInfoWithResourceGroup{1: {ResourceGroup: "fallback"}}, writers: make(map[string]int64), nowAt: time.Now()}
	c.now = func() time.Time { return h.nowAt }
	for _, name := range names {
		h.writers[name] = 1
	}
	require.NoError(t, c.Plan(t.Context(), h.writers, h.nodes, h.nodes, nil))
	require.Empty(t, c.gracefulInFlight)
	h.nodes[2] = &types.StreamingNodeInfoWithResourceGroup{ResourceGroup: "fallback"}
	for _, name := range names {
		h.writers[name] = 2
	}
	return h
}

// Report the actual grant and optionally delay reader readiness.
func (h *handoffTest) reports(ready *bool) map[int64]*streamingpb.SyncWALReplicasResponse {
	reports := make(map[int64]*streamingpb.SyncWALReplicasResponse)
	for id := range h.nodes {
		report := &streamingpb.SyncWALReplicasResponse{ObservedRevision: h.revision()}
		for name, topo := range h.desired {
			m := memberOn(topo, id)
			if m == nil {
				continue
			}
			r := &streamingpb.LocalWALReplica{Pchannel: name, WalReplicaId: m.WalReplicaId, State: streamingpb.LocalWALReplica_RO, QueryViewsReady: ready}
			if m.WalReplicaId == topo.WriterReplicaId {
				r.State, r.WriterTerm, r.QueryViewsReady = streamingpb.LocalWALReplica_RW, proto.Int64(topo.WriterTerm), nil
			}
			report.Replicas = append(report.Replicas, r)
		}
		reports[id] = report
	}
	return reports
}

func (h *handoffTest) plan(t *testing.T, ready *bool) {
	t.Helper()
	require.NoError(t, h.Plan(t.Context(), h.writers, h.nodes, h.nodes, h.reports(ready)))
}

func TestWarmupWriter(t *testing.T) {
	for _, group := range []string{"fallback", "primary"} {
		t.Run(group, func(t *testing.T) {
			h := newHandoffTest(t, "p")
			h.nodes[2].ResourceGroup = group
			old := h.desired["p"]
			h.plan(t, nil)
			warm := h.desired["p"]
			require.Len(t, warm.Members, 2)
			require.Equal(t, old.WriterReplicaId, warm.WriterReplicaId)
			require.Equal(t, old.WriterTerm, warm.WriterTerm)
			h.plan(t, proto.Bool(false))
			require.Same(t, warm, h.desired["p"])
			h.plan(t, proto.Bool(true))
			promoted := h.desired["p"]
			require.Equal(t, memberOn(warm, 2).WalReplicaId, promoted.WriterReplicaId)
			require.Equal(t, warm.WriterTerm+1, promoted.WriterTerm)
			require.Equal(t, warm.Members, promoted.Members)
			require.False(t, h.gracefulInFlight["p"].warmingTarget)
			h.plan(t, nil)
			require.Empty(t, h.gracefulInFlight)
			require.Equal(t, group == "primary", memberOn(h.desired["p"], 1) != nil)
			h.Request(h.nodes, h.reports(nil))
			require.Nil(t, h.RetryTimer())
		})
	}
}

func TestUrgentWriterMoves(t *testing.T) {
	for _, reason := range []string{"lost", "stopping", "closed", "ro", "close", "canceled"} {
		t.Run(reason, func(t *testing.T) {
			h := newHandoffTest(t, "p")
			h.plan(t, nil)
			reports := h.reports(proto.Bool(false))
			eligible := maps.Clone(h.nodes)
			switch reason {
			case "lost":
				delete(h.nodes, 1)
				delete(eligible, 1)
			case "stopping":
				delete(eligible, 1)
			case "closed":
				reports[1].Replicas[0].State = streamingpb.LocalWALReplica_CLOSED
			case "ro":
				reports[1].Replicas[0].State = streamingpb.LocalWALReplica_RO
			case "close":
				h.writers["p"] = 0
			case "canceled":
				h.writers["p"] = 1
			}
			require.NoError(t, h.Plan(t.Context(), h.writers, eligible, h.nodes, reports))
			require.Empty(t, h.gracefulInFlight)
			require.Equal(t, h.writers["p"], writerNodeID(h.desired["p"]))
		})
	}
}

func TestProgressiveFailback(t *testing.T) {
	h := newHandoffTest(t, "p1", "p2", "p3", "p4")
	h.nodes[2].ResourceGroup = "primary"
	h.nodes[3] = &types.StreamingNodeInfoWithResourceGroup{ResourceGroup: "third"}
	for i, name := range []string{"p1", "p2", "p3", "p4"} {
		h.plan(t, nil)
		require.NotNil(t, memberOn(h.desired[name], 2))
		require.EqualValues(t, 1, writerNodeID(h.desired[name]))
		require.Len(t, h.gracefulInFlight, 1)
		for _, later := range []string{"p1", "p2", "p3", "p4"}[i+1:] {
			require.Nil(t, memberOn(h.desired[later], 2))
			require.NotNil(t, memberOn(h.desired[later], 3))
		}
		h.plan(t, proto.Bool(false))
		require.EqualValues(t, 1, writerNodeID(h.desired[name]))
		h.plan(t, nil) // old SN
		require.EqualValues(t, 2, writerNodeID(h.desired[name]))
		reports := h.reports(nil)
		for _, r := range reports[2].Replicas {
			if r.Pchannel == name {
				r.State = streamingpb.LocalWALReplica_PREPARING
			}
		}
		if i == 0 {
			// Restart after the grant, before RW confirmation.
			c, err := Recover(t.Context(), h.catalog, h.allocate)
			require.NoError(t, err)
			h.Controller = c
		}
		rev := h.revision()
		require.NoError(t, h.Plan(t.Context(), h.writers, h.nodes, h.nodes, reports))
		require.Equal(t, rev, h.revision(), "occupied through RW confirmation")
	}
	h.plan(t, nil)
	require.Empty(t, h.gracefulInFlight)
}

func TestGracefulAdmission(t *testing.T) {
	h := newHandoffTest(t, "a", "b", "c", "d")
	h.nodes[3] = &types.StreamingNodeInfoWithResourceGroup{ResourceGroup: "fallback"}
	h.writers["d"] = 3
	h.plan(t, nil)
	require.Len(t, h.gracefulInFlight, 2)
	require.NotNil(t, memberOn(h.desired["d"], 3))
	h.gracefulBackoff["b"] = h.nowAt.Add(time.Hour)
	opts := PlanOptions{ImmediatePacing: map[string]bool{"b": true}}
	require.NoError(t, h.PlanWithOptions(t.Context(), h.writers, h.nodes, h.nodes, h.reports(proto.Bool(false)), opts))
	require.Len(t, h.gracefulInFlight, 3)
	require.Empty(t, h.gracefulBackoff)
	require.EqualValues(t, 1, writerNodeID(h.desired["b"]))
	require.NotNil(t, memberOn(h.desired["b"], 2))
	limit := &paramtable.Get().StreamingCfg.WALBalancerGracefulHandoffMaxConcurrencyPerNode
	defer limit.SwapTempValue(limit.SwapTempValue("0"))
	h.plan(t, proto.Bool(false))
	require.Len(t, h.gracefulInFlight, 4)
}

func TestGracefulWakeups(t *testing.T) {
	h := newHandoffTest(t, "a", "b")
	cfg := &paramtable.Get().StreamingCfg
	interval := &cfg.WALBalancerGracefulHandoffInterval
	defer interval.SwapTempValue(interval.SwapTempValue("20ms"))
	timeout := &cfg.WALBalancerGracefulHandoffWarmupTimeout
	defer timeout.SwapTempValue(timeout.SwapTempValue("0s"))
	h.plan(t, nil)
	h.Request(h.nodes, h.reports(proto.Bool(false)))
	require.Nil(t, h.RetryTimer())
	h.plan(t, nil)
	h.plan(t, nil)
	require.Nil(t, memberOn(h.desired["b"], 2))
	h.Request(h.nodes, h.reports(nil))
	select {
	case <-h.RetryTimer():
	case <-time.After(time.Second):
		t.Fatal("no wakeup for deferred channel")
	}
	h.nowAt = h.nowAt.Add(20 * time.Millisecond)
	h.plan(t, nil)
	require.NotNil(t, memberOn(h.desired["b"], 2))
}

func TestGracefulWarmupTimeout(t *testing.T) {
	h := newHandoffTest(t, "a", "b")
	timeout := &paramtable.Get().StreamingCfg.WALBalancerGracefulHandoffWarmupTimeout
	defer timeout.SwapTempValue(timeout.SwapTempValue("20ms"))
	h.plan(t, nil)
	stuck := h.desired["a"]
	h.Request(h.nodes, h.reports(proto.Bool(false)))
	select {
	case <-h.RetryTimer():
	case <-time.After(time.Second):
		t.Fatal("no warm-up deadline")
	}
	h.nowAt = h.nowAt.Add(20 * time.Millisecond)
	h.plan(t, proto.Bool(false))
	require.Equal(t, stuck.WriterReplicaId, h.desired["a"].WriterReplicaId)
	require.Equal(t, stuck.WriterTerm, h.desired["a"].WriterTerm)
	require.Nil(t, memberOn(h.desired["a"], 2))
	require.NotNil(t, memberOn(h.desired["b"], 2))
	require.Contains(t, h.gracefulBackoff, "a")
	h.plan(t, nil)
	h.plan(t, nil)
	require.EqualValues(t, 2, writerNodeID(h.desired["b"]))
	require.Nil(t, memberOn(h.desired["a"], 2))
	h.Request(h.nodes, h.reports(nil))
	require.NotNil(t, h.RetryTimer())
	h.nowAt = h.gracefulBackoff["a"]
	h.plan(t, nil)
	require.Empty(t, h.gracefulBackoff)
	require.NotEqual(t, memberOn(stuck, 2).WalReplicaId, memberOn(h.desired["a"], 2).WalReplicaId)
}

func TestWarmupAcrossPartialInventory(t *testing.T) {
	h := newHandoffTest(t, "a", "b")
	h.nodes[2].ResourceGroup = "primary"
	h.plan(t, nil)
	mig := h.gracefulInFlight["a"]
	reports := h.reports(proto.Bool(true))
	reports[1].ObservedRevision--
	h.nowAt = h.nowAt.Add(time.Second)
	require.NoError(t, h.Plan(t.Context(), h.writers, h.nodes, h.nodes, reports))
	require.Same(t, mig, h.gracefulInFlight["a"])
	require.EqualValues(t, 1, writerNodeID(h.desired["a"]))
	require.Nil(t, memberOn(h.desired["b"], 2))
	h.plan(t, proto.Bool(true))
	require.EqualValues(t, 2, writerNodeID(h.desired["a"]))
}

func TestKeepCrossGroupReaderDuringBackoff(t *testing.T) {
	h := newHandoffTest(t, "a", "b")
	h.nodes[2].ResourceGroup = "primary"
	h.plan(t, nil)
	a := h.desired["a"]
	h.nowAt = h.nowAt.Add(3 * time.Minute)
	h.plan(t, proto.Bool(false))
	require.Same(t, a, h.desired["a"])
	require.Contains(t, h.gracefulBackoff, "a")
	require.Contains(t, h.gracefulInFlight, "b")
	h.plan(t, proto.Bool(true))
	require.EqualValues(t, 1, writerNodeID(h.desired["a"]))
	require.EqualValues(t, 2, writerNodeID(h.desired["b"]))
}

func TestWarmupDeadlineDuringPlan(t *testing.T) {
	h := newHandoffTest(t, "a")
	h.plan(t, nil)
	h.nowAt = h.nowAt.Add(3 * time.Minute)
	h.Request(h.nodes, h.reports(proto.Bool(false)))
	select {
	case <-h.RetryTimer():
	case <-time.After(time.Second):
		t.Fatal("deadline elapsed during catalog write was lost")
	}
	h.Request(h.nodes, h.reports(proto.Bool(false)))
	require.Nil(t, h.RetryTimer(), "a skipped planning round must not cause a busy loop")
}
