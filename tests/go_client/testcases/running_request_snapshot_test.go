package testcases

import (
	"context"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/stats"

	"github.com/milvus-io/milvus/client/v3/entity"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
)

func assertRunningSearchSnapshot(t *testing.T, ctx context.Context, mc *client.Client, first *entity.RunningRequest, submitted, firstBegin, firstEnd time.Time) {
	t.Helper()
	skew := 5 * time.Second
	if configured := os.Getenv("MILVUS_CLOCK_SKEW_MAX_MS"); configured != "" {
		ms, err := strconv.Atoi(configured)
		require.NoError(t, err)
		require.GreaterOrEqual(t, ms, 0)
		require.LessOrEqual(t, ms, 60000)
		skew = time.Duration(ms) * time.Millisecond
	}
	require.Equal(t, "default", first.DBName)
	require.NotEmpty(t, first.ClientAddr)
	require.Regexp(t, "^[0-9a-f]{32}$", first.TraceID)
	require.NotEmpty(t, first.TaskIDs)
	for _, id := range first.TaskIDs {
		require.Positive(t, id)
	}
	require.False(t, first.StartTime.Before(submitted.Add(-skew)))
	require.False(t, first.StartTime.After(firstEnd.Add(skew)))
	require.InDelta(t, firstEnd.Sub(first.StartTime).Milliseconds(), first.Elapsed.Milliseconds(),
		float64((skew + firstEnd.Sub(firstBegin) + 100*time.Millisecond).Milliseconds()))

	time.Sleep(200 * time.Millisecond)
	nextBegin := time.Now()
	listed, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().
		WithCollectionName(first.CollectionName).WithUser(first.User))
	nextEnd := time.Now()
	require.NoError(t, err)
	require.Len(t, listed.Requests, 1)
	next := listed.Requests[0]
	require.Equal(t, first.ID, next.ID)
	require.Equal(t, first.StartTime, next.StartTime)
	require.Equal(t, first.ProxyID, next.ProxyID)
	require.Equal(t, first.ClientAddr, next.ClientAddr)
	require.Equal(t, first.Expr, next.Expr)
	require.Equal(t, first.TraceID, next.TraceID)
	require.Equal(t, first.Queued, next.Queued)
	require.Subset(t, next.TaskIDs, first.TaskIDs)
	delta := next.Elapsed - first.Elapsed
	require.Positive(t, delta)
	require.GreaterOrEqual(t, delta, nextBegin.Sub(firstEnd)-10*time.Millisecond)
	require.LessOrEqual(t, delta, nextEnd.Sub(firstBegin)+10*time.Millisecond)
}

// assertRunningSearchFilters checks the live record using the same endpoint as
// Search, so Go CI can exercise the contract on either deployment shape.
func assertRunningSearchFilters(t *testing.T, ctx context.Context, mc *client.Client, running *entity.RunningRequest) {
	t.Helper()
	require.NotEmpty(t, running.DBName)
	require.Positive(t, running.ProxyID)
	require.False(t, running.StartTime.IsZero())
	require.GreaterOrEqual(t, running.Elapsed, time.Duration(0))
	require.GreaterOrEqual(t, running.Queued, time.Duration(0))
	threshold := running.Elapsed.Truncate(time.Millisecond)
	if threshold < time.Millisecond {
		threshold = time.Millisecond
	}
	listed, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().
		WithCollectionName(running.CollectionName).WithDBName(running.DBName).
		WithUser(running.User).WithMinElapsed(threshold))
	require.NoError(t, err)
	require.Len(t, listed.Requests, 1)
	current := listed.Requests[0]
	require.Equal(t, running.ID, current.ID)
	require.Equal(t, running.StartTime, current.StartTime)
	require.GreaterOrEqual(t, current.Elapsed, threshold)

	missing := "missing_" + common.GenRandomString("rr", 8)
	for _, test := range []struct {
		name   string
		option client.ListRunningRequestsOption
	}{
		{"database", client.NewListRunningRequestsOption().WithDBName(missing).WithCollectionName(running.CollectionName)},
		{"collection", client.NewListRunningRequestsOption().WithDBName(running.DBName).WithCollectionName(missing)},
		{"user", client.NewListRunningRequestsOption().WithCollectionName(running.CollectionName).WithUser(missing)},
		{"elapsed", client.NewListRunningRequestsOption().WithCollectionName(running.CollectionName).WithMinElapsed(2 * time.Minute)},
		{"elapsed-large", client.NewListRunningRequestsOption().WithCollectionName(running.CollectionName).WithMinElapsed(1_000_000_000 * time.Millisecond)},
		{"elapsed-sdk-max", client.NewListRunningRequestsOption().WithCollectionName(running.CollectionName).WithMinElapsed(1<<63 - 1)},
	} {
		excluded, err := mc.ListRunningRequests(ctx, test.option)
		require.NoError(t, err, test.name)
		require.NotEmpty(t, excluded.NodeResults, test.name)
		for _, node := range excluded.NodeResults {
			require.NoError(t, node.Err, test.name)
			require.False(t, node.Unimplemented, test.name)
		}
		require.Empty(t, excluded.Requests, test.name)
	}
	for _, duration := range []time.Duration{-time.Millisecond, 0} {
		current, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().
			WithCollectionName(running.CollectionName).WithMinElapsed(duration))
		require.NoError(t, err)
		require.Len(t, current.Requests, 1, "live target must survive both excluded elapsed checks")
		require.Equal(t, running.ID, current.Requests[0].ID)
	}
}

type runningRequestSearchWireCounter struct {
	sent    atomic.Int32
	methods []string
}

type runningRequestSearchWireKey struct {
	counter *runningRequestSearchWireCounter
}

func (c *runningRequestSearchWireCounter) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	methods := c.methods
	if len(methods) == 0 {
		methods = []string{"/Search"}
	}
	matched := false
	for _, method := range methods {
		matched = matched || strings.HasSuffix(info.FullMethodName, method)
	}
	return context.WithValue(ctx, runningRequestSearchWireKey{counter: c}, matched)
}

func (c *runningRequestSearchWireCounter) HandleRPC(ctx context.Context, event stats.RPCStats) {
	search, _ := ctx.Value(runningRequestSearchWireKey{counter: c}).(bool)
	if _, sent := event.(*stats.OutHeader); search && sent {
		c.sent.Add(1)
	}
}

func (*runningRequestSearchWireCounter) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (*runningRequestSearchWireCounter) HandleConn(context.Context, stats.ConnStats) {}
