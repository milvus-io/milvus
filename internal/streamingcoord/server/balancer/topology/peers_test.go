package topology

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func legacyGrant(name string, node, revision int64) *streamingpb.WALReplicaTopology {
	return &streamingpb.WALReplicaTopology{
		Pchannel: name, Revision: revision, WriterTerm: 7, WriterReplicaId: node + 10,
		Members: []*streamingpb.WALReplicaPlacement{{NodeId: node, WalReplicaId: node + 10}},
	}
}

func TestLegacyPeerDrainRetries(t *testing.T) {
	paramtable.Init()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		node := types.StreamingNodeInfo{ServerID: 1, Address: "blue"}
		live := map[int64]*types.StreamingNodeInfoWithResourceGroup{1: {StreamingNodeInfo: node}}
		legacy := map[int64]bool{1: true}
		c := &Controller{desired: map[string]*streamingpb.WALReplicaTopology{"p": legacyGrant("p", 1, 1), "q": legacyGrant("q", 2, 2)}}
		calls := make(chan types.PChannelInfoAssigned, 8)
		var allocations uint64
		allocate := func(context.Context) (uint64, error) {
			allocations++
			if allocations == 1 {
				return 0, context.DeadlineExceeded
			}
			return 100 + allocations, nil
		}
		remove := func(ctx context.Context, a types.PChannelInfoAssigned) error {
			calls <- a
			switch len(calls) {
			case 1:
				return types.ErrNotAlive
			case 2:
				<-ctx.Done()
				return ctx.Err()
			default:
				return nil
			}
		}
		peers := NewPeers(nil, remove, allocate)
		defer peers.Close()
		broadcast := func() {
			peers.Broadcast(ctx, live, legacy, c)
			synctest.Wait()
		}
		broadcast()
		first := peers.Reports()[1]
		require.True(t, proto.Equal(first, &streamingpb.SyncWALReplicasResponse{ObservedRevision: 2, Replicas: []*streamingpb.LocalWALReplica{
			{Pchannel: "p", WalReplicaId: 11, State: streamingpb.LocalWALReplica_RW, WriterTerm: proto.Int64(7)},
		}}))
		require.Empty(t, calls)
		require.Zero(t, allocations)
		c.desired["p"] = &streamingpb.WALReplicaTopology{Pchannel: "p", Revision: 3, WriterTerm: 7}
		broadcast()
		require.Same(t, first, peers.Reports()[1])
		require.Empty(t, calls)
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		require.Len(t, calls, 1)
		require.Same(t, first, peers.Reports()[1])
		// A new revision interrupts backoff. A blocked RPC cannot stall broadcasts.
		c.desired["q"] = legacyGrant("q", 2, 4)
		broadcast()
		require.Len(t, calls, 2)
		require.Same(t, first, peers.Reports()[1])
		time.Sleep(10 * time.Second)
		synctest.Wait()
		require.Same(t, first, peers.Reports()[1])
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		require.EqualValues(t, 4, peers.Reports()[1].ObservedRevision)
		require.Empty(t, peers.Reports()[1].Replicas)
		broadcast()
		require.Len(t, calls, 3)
		for i := range 3 {
			a := <-calls
			require.Equal(t, node, a.Node)
			require.Equal(t, types.PChannelInfo{Name: "p", Term: int64(102 + i), AccessMode: types.AccessModeRW}, a.Channel)
		}
		require.EqualValues(t, 7, c.desired["p"].WriterTerm)
	})
}

func TestLegacyPeerRestartAndSessionLoss(t *testing.T) {
	paramtable.Init()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		live := map[int64]*types.StreamingNodeInfoWithResourceGroup{1: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 1}}}
		legacy := map[int64]bool{1: true}
		c := &Controller{desired: map[string]*streamingpb.WALReplicaTopology{
			"p": {Pchannel: "p", Revision: 3, WriterTerm: 7},
			"q": {Pchannel: "q", Revision: 1},
		}}
		seq := uint64(100)
		allocate := func(context.Context) (uint64, error) { seq++; return seq, nil }
		var terms []int64
		remove := func(ctx context.Context, a types.PChannelInfoAssigned) error {
			terms = append(terms, a.Channel.Term)
			if len(terms) == 2 {
				return nil
			}
			<-ctx.Done()
			return ctx.Err()
		}
		peers := NewPeers(nil, remove, allocate)
		peers.Broadcast(ctx, live, legacy, c)
		synctest.Wait()
		require.Empty(t, peers.Reports())
		peers.Close()
		peers = NewPeers(nil, remove, allocate)
		defer peers.Close()
		peers.Broadcast(ctx, live, legacy, c)
		synctest.Wait()
		require.Equal(t, []int64{101, 102}, terms)
		require.EqualValues(t, 3, peers.Reports()[1].ObservedRevision)
		c.desired["p"] = &streamingpb.WALReplicaTopology{Pchannel: "p", Revision: 4, WriterTerm: 8}
		peers.Broadcast(ctx, live, legacy, c)
		synctest.Wait()
		require.EqualValues(t, 3, peers.Reports()[1].ObservedRevision)
		for range 3 {
			peers.Broadcast(ctx, live, legacy, c)
		}
		delete(live, 1)
		peers.Broadcast(ctx, live, legacy, c)
		synctest.Wait()
		require.Empty(t, peers.Reports())
		require.True(t, c.observe(live, peers.Reports()).complete)
	})
}

func TestLegacyPeerRemovedFromNonEmptyGrant(t *testing.T) {
	l := legacySyncPeer{node: types.StreamingNodeInfo{ServerID: 1}, owned: make(map[string]int64), removedTerm: make(map[string]int64)}
	var terms []int64
	p := NewPeers(nil, func(_ context.Context, a types.PChannelInfoAssigned) error {
		terms = append(terms, a.Channel.Term)
		if len(terms) == 1 {
			return context.DeadlineExceeded
		}
		return nil
	}, func(context.Context) (uint64, error) { return 1, nil })
	reconcile := func(grants ...*streamingpb.WALReplicaTopology) *streamingpb.SyncWALReplicasResponse {
		return l.reconcile(t.Context(), p, &streamingpb.SyncWALReplicasRequest{Topologies: grants})
	}
	require.Zero(t, reconcile().ObservedRevision)
	require.Len(t, reconcile(legacyGrant("p", 1, 1)).Replicas, 1)
	next := legacyGrant("p", 2, 2)
	require.Nil(t, reconcile(next))
	require.Empty(t, reconcile(next).Replicas)
	require.Empty(t, l.owned)
	require.Equal(t, []int64{7, 8}, terms)
}

func TestLegacyPeerDrainsConcurrentlyAndRetriesOnlyFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := legacySyncPeer{node: types.StreamingNodeInfo{ServerID: 1}, owned: make(map[string]int64), removedTerm: make(map[string]int64)}
		req := &streamingpb.SyncWALReplicasRequest{Topologies: []*streamingpb.WALReplicaTopology{
			{Pchannel: "slow", Revision: 4, WriterTerm: 7},
			{Pchannel: "fast", Revision: 5, WriterTerm: 7},
		}}
		calls := make(chan types.PChannelInfo, 4)
		retry := false
		p := NewPeers(nil, func(ctx context.Context, a types.PChannelInfoAssigned) error {
			calls <- a.Channel
			if a.Channel.Name == "slow" && !retry {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}, func(context.Context) (uint64, error) { return 1, nil })
		done := make(chan *streamingpb.SyncWALReplicasResponse, 1)
		go func() { done <- l.reconcile(t.Context(), p, req) }()
		synctest.Wait()
		require.Len(t, calls, 2)
		first, second := <-calls, <-calls
		require.ElementsMatch(t, []string{"fast", "slow"}, []string{first.Name, second.Name})
		require.ElementsMatch(t, []int64{7, 8}, []int64{first.Term, second.Term})
		require.Empty(t, done)
		time.Sleep(10 * time.Second)
		require.Nil(t, <-done)
		require.Equal(t, map[string]int64{"fast": 7}, l.removedTerm)
		retry = true
		require.EqualValues(t, 5, l.reconcile(t.Context(), p, req).ObservedRevision)
		require.Len(t, calls, 1)
		require.Equal(t, "slow", (<-calls).Name)
		require.Equal(t, map[string]int64{"slow": 7, "fast": 7}, l.removedTerm)
	})
}
