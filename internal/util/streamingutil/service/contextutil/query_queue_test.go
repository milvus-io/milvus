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
		for _, delay := range []time.Duration{0, 200 * time.Millisecond, time.Second} {
			time.Sleep(delay)
			local := WithQueryQueueDeadline(context.WithoutCancel(ctx), now.Add(time.Second))
			md, ok := metadata.FromOutgoingContext(local)
			require.True(t, ok)
			remote := metadata.NewIncomingContext(t.Context(), md)
			require.Equal(t, max(time.Until(now.Add(time.Second)), 0), time.Until(QueryQueueDeadline(remote)))
			require.Equal(t, now.Add(time.Second), QueryQueueDeadline(local))
			require.NoError(t, local.Err())
		}
	})
}
