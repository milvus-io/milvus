package streaming

import (
	"context"

	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ Broadcast = broadcast{}

type broadcast struct {
	*walAccesserImpl
}

func (b broadcast) Ack(ctx context.Context, msg message.ImmutableMessage, extra *anypb.Any) error {
	if !b.lifetime.Add(typeutil.LifetimeStateWorking) {
		// should be an unreachable error.
		return ErrWALAccesserClosed
	}
	defer b.lifetime.Done()

	// The caller owns timeout and retry policy; pass its context through.
	return b.streamingCoordClient.Broadcast().Ack(ctx, msg, extra)
}

func (b broadcast) Observe(ctx context.Context, msgs ...message.ImmutableMessage) error {
	if !b.lifetime.Add(typeutil.LifetimeStateWorking) {
		return ErrWALAccesserClosed
	}
	defer b.lifetime.Done()

	return b.streamingCoordClient.Broadcast().Observe(ctx, msgs...)
}
