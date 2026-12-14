package shardclient

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestLBWriteOutcomeUnknownStopsReplay(t *testing.T) {
	paramtable.Init()
	for _, policy := range []string{LookAside, RoundRobin, LatencyWeighted} {
		for _, preferred := range []int64{0, 1} {
			t.Run(fmt.Sprintf("%s/preferred=%d", policy, preferred), func(t *testing.T) {
				mockey.PatchConvey("terminal write outcome", t, func() {
					mgr := &shardClientMgrImpl{}
					mockey.Mock((*shardClientMgrImpl).GetShard).Return([]NodeInfo{{NodeID: 1}, {NodeID: 2}}, nil).Build()
					mockey.Mock((*shardClientMgrImpl).GetClient).Return(nil, nil).Build()
					lb := NewLBPolicyImpl(mgr)
					lb.getBalancer = func() LBBalancer { return lb.balancerMap[policy] }
					calls := 0
					unknown := merr.Wrap(merr.ErrServiceWriteOutcomeUnknown, "vchannel=write-v1")
					err := lb.ExecuteWithRetry(context.Background(), ChannelWorkload{
						CollectionID: 1, Channel: "write-v1", Nq: 1, PreferredNodeID: preferred,
						Exec: func(context.Context, UniqueID, types.QueryNodeClient, string) error {
							calls++
							if calls == 1 {
								return unknown
							}
							return nil // An accidental retry would hide the unknown result.
						},
					})
					require.Same(t, unknown, err)
					require.Equal(t, 1, calls)
					require.False(t, merr.Status(err).GetRetriable())
					require.Contains(t, err.Error(), "vchannel=write-v1")
					require.Empty(t, lb.blacklist.GetBlacklistedNodes("write-v1"))
					weighted := lb.balancerMap[LatencyWeighted].(*LatencyWeightedBalancer)
					for i := range weighted.shards {
						weighted.shards[i].mu.Lock()
						for _, stats := range weighted.shards[i].replicas {
							require.Zero(t, stats.inflight)
							require.Zero(t, stats.failures)
							require.Zero(t, stats.count, "a write failure is not a successful read latency sample")
						}
						weighted.shards[i].mu.Unlock()
					}
				})
			})
		}
	}
}

func TestLBFanoutPreservesWriteOutcomeUnknown(t *testing.T) {
	paramtable.Init()
	for _, policy := range []string{LookAside, LatencyWeighted} {
		for _, unknownFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/unknownFirst=%t", policy, unknownFirst), func(t *testing.T) {
				mockey.PatchConvey("unknown result wins across shards", t, func() {
					mgr := &shardClientMgrImpl{}
					mockey.Mock((*shardClientMgrImpl).GetShardLeaderList).Return([]string{"ordinary", "unknown"}, nil).Build()
					mockey.Mock((*shardClientMgrImpl).GetShard).Return([]NodeInfo{{NodeID: 1}}, nil).Build()
					mockey.Mock((*shardClientMgrImpl).GetClient).Return(nil, nil).Build()
					lb := NewLBPolicyImpl(mgr)
					lb.getBalancer = func() LBBalancer { return lb.balancerMap[policy] }
					lb.retryOnReplica = 1
					ready := make(chan struct{})
					var ordinaryCalls, unknownCalls atomic.Int32
					unknown := merr.Wrap(merr.ErrServiceWriteOutcomeUnknown, "vchannel=unknown")
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					err := lb.Execute(ctx, CollectionWorkLoad{
						CollectionID: 1, Nq: 1,
						Exec: func(_ context.Context, _ UniqueID, _ types.QueryNodeClient, channel string) error {
							if channel == "unknown" {
								unknownCalls.Add(1)
								if unknownFirst {
									close(ready)
								} else {
									select {
									case <-ready:
									case <-ctx.Done():
										return ctx.Err()
									}
									// Let the exhausted ordinary shard return to errgroup first.
									time.Sleep(20 * time.Millisecond)
								}
								return unknown
							}
							if unknownFirst {
								select {
								case <-ready:
								case <-ctx.Done():
									return ctx.Err()
								}
							}
							if ordinaryCalls.Add(1) == 2 && !unknownFirst {
								close(ready)
							}
							return merr.ErrServiceNotReady
						},
					})
					require.Same(t, unknown, err)
					require.EqualValues(t, 1, unknownCalls.Load())
					require.EqualValues(t, 2, ordinaryCalls.Load(), "ordinary read errors keep their retry budget")
				})
			})
		}
	}
}
