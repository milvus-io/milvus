package queryclient

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

// Losing a Hybrid sub-stream invalidates every candidate and channel timestamp
// from the same attempt. Even siblings that delivered hits must close.
func TestHybridStreamingRetriesWholeAttemptOnUnavailable(t *testing.T) {
	for _, afterChunk := range []bool{false, true} {
		t.Run(map[bool]string{false: "before_chunk", true: "after_chunk"}[afterChunk], func(t *testing.T) {
			client, sub := searchFixture(t)
			cfg := client.cfg.RuntimeConfig()
			cfg.EnableReduceStream = true
			cfg.ReduceStreamChunkBytes = 2048
			client.cfg.RuntimeConfig = func() RuntimeConfig { return cfg }
			client.cfg.MaxRetries = 2
			chunk := func(id int64, ch string) *internalpb.SearchResults {
				r := newTestSearchChunk(2, []int64{id}, []float32{1})
				r.ChannelsMvcc = map[string]uint64{ch: 1}
				return r
			}
			failed := &fakeSearchStream{}
			if afterChunk {
				failed.recv = append(failed.recv, fakeSearchStreamRecv{chunk: chunk(10, "failed")})
			}
			failed.recv = append(failed.recv, fakeSearchStreamRecv{err: status.Error(codes.Unavailable, "worker unavailable")})
			sibling := &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: chunk(20, "failed")}}}
			first := &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: chunk(30, "replacement")}}}
			second := &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: chunk(40, "replacement")}}}
			attempts := 0
			scan := mockey.Mock((*viewQueryClientImpl).searchStream).To(func(_ context.Context, _ *internalpb.SearchRequest, _ int, retryErrors []error) ([]reduce.ReduceStream[*internalpb.SearchResults], streamPlans, error) {
				attempts++
				if attempts == 1 {
					return []reduce.ReduceStream[*internalpb.SearchResults]{failed, sibling}, nil, nil
				}
				if len(retryErrors) != 1 || status.Code(retryErrors[0]) != codes.Unavailable {
					t.Errorf("unexpected retry causes: %v", retryErrors)
				}
				return []reduce.ReduceStream[*internalpb.SearchResults]{first, second}, nil, nil
			}).Build()
			defer scan.UnPatch()
			request := &milvuspb.HybridSearchRequest{DbName: sub.DbName, CollectionName: sub.CollectionName, Requests: []*milvuspb.SearchRequest{sub, sub}, RankParams: []*commonpb.KeyValuePair{{Key: "limit", Value: "2"}}}
			result, err := client.HybridSearch(t.Context(), &HybridSearchRequest{Req: request})
			require.NoError(t, err)
			require.Equal(t, 2, attempts)
			require.ElementsMatch(t, []int64{30, 40}, result.Results.Results.Ids.GetIntId().GetData())
			require.Equal(t, map[string]uint64{"replacement": 1}, result.Meta.ChannelSnapshots)
			for _, stream := range []*fakeSearchStream{failed, sibling, first, second} {
				require.Equal(t, 1, stream.closeCount())
			}
		})
	}
}

func TestHybridScanRespectsStreamingConfiguration(t *testing.T) {
	client, sub := searchFixture(t)
	request := &milvuspb.HybridSearchRequest{
		DbName: sub.GetDbName(), CollectionName: sub.GetCollectionName(), Requests: []*milvuspb.SearchRequest{sub},
		RankParams: []*commonpb.KeyValuePair{{Key: "limit", Value: "2"}},
	}
	var enabled bool
	calls := 0
	stream := mockey.Mock((*viewQueryClientImpl).searchStream).To(func(context.Context, *internalpb.SearchRequest, int, []error) ([]reduce.ReduceStream[*internalpb.SearchResults], streamPlans, error) {
		calls++
		require.True(t, enabled)
		return []reduce.ReduceStream[*internalpb.SearchResults]{&fakeSearchStream{}}, nil, nil
	}).Build()
	defer stream.UnPatch()
	batch := mockey.Mock((*viewQueryClientImpl).searchBatch).To(func(context.Context, *internalpb.SearchRequest) ([]*internalpb.SearchResults, []ShardPlan, error) {
		calls++
		require.False(t, enabled)
		return nil, nil, nil
	}).Build()
	defer batch.UnPatch()
	cfg := client.cfg.RuntimeConfig()
	client.cfg.RuntimeConfig = func() RuntimeConfig { cfg.EnableReduceStream = enabled; return cfg }
	for _, setting := range []bool{true, false} {
		enabled = setting
		_, err := client.HybridSearch(t.Context(), &HybridSearchRequest{Req: request})
		require.NoError(t, err)
	}
	require.Equal(t, 2, calls)
}
