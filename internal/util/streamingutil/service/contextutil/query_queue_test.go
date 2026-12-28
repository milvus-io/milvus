package contextutil

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

func TestQueryQueueDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		ctx, cancel := context.WithDeadline(t.Context(), now.Add(time.Second))
		defer cancel()
		for _, value := range []string{"-1", "invalid", "2000000000"} {
			in := metadata.NewIncomingContext(ctx, metadata.Pairs(queryQueueTimeoutKey, value))
			require.Equal(t, now.Add(time.Second), QueryQueueDeadline(in))
		}
		require.True(t, QueryQueueDeadline(t.Context()).IsZero())
		md := metadata.MD{}
		SetQueryQueueTimeout(ctx, md)
		require.Empty(t, md)
		local := WithQueryQueueDeadline(context.WithoutCancel(ctx), now.Add(time.Second))
		_, ok := metadata.FromOutgoingContext(local)
		require.False(t, ok)
		require.Equal(t, now.Add(time.Second), QueryQueueDeadline(WithQueryQueueDeadline(ctx, now.Add(2*time.Second))))
		for _, delay := range []time.Duration{0, 200 * time.Millisecond, time.Second} {
			time.Sleep(delay)
			md := metadata.MD{}
			SetQueryQueueTimeout(local, md)
			remote := metadata.NewIncomingContext(t.Context(), md)
			require.Equal(t, max(time.Until(now.Add(time.Second)), 0), time.Until(QueryQueueDeadline(remote)))
			require.Equal(t, now.Add(time.Second), QueryQueueDeadline(local))
			require.NoError(t, local.Err())
		}
	})
}
