package viewquery

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestSearchHitDeadline(t *testing.T) {
	now := time.Now()
	req := &internalpb.SearchRequest{}
	require.WithinDuration(t, now.Add(abandonedSearchHitTimeout), searchHitDeadline(context.Background(), req), time.Second)
	deadline := now.Add(time.Hour)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	require.Equal(t, deadline, searchHitDeadline(ctx, req))
	req.TimeoutTimestamp = tsoutil.ComposeTSByTime(now.Add(time.Minute))
	require.Equal(t, tsoutil.PhysicalTime(req.TimeoutTimestamp), searchHitDeadline(ctx, req))
}
