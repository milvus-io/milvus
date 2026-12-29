package manager

import (
	"context"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

// ReplicaWatchHandler receives one ordered sequence per writer connection.
// Disconnected runs before reconnecting, including on higher-term preemption.
type ReplicaWatchHandler struct {
	Apply             func(context.Context, int64, *streamingpb.WALReplicaState, bool) error
	NextReport        func(context.Context) (*streamingpb.WatchWALReplicaStateRequest, error)
	PersistedTimeTick func(term int64, tick *streamingpb.WALReplicaPersistedTimeTick)
	Disconnected      func(term int64)
}

// Follow resolves the writer again after every lost stream. Each subscription
// starts at a new full snapshot; no cursor survives the writer's term.
func (c *WALReplicaClient) Follow(ctx context.Context, channel types.PChannelInfo, handler ReplicaWatchHandler) {
	delay := backoff.NewExponentialBackOff()
	delay.InitialInterval = 100 * time.Millisecond
	delay.MaxInterval = 3 * time.Second
	delay.MaxElapsedTime = 0
	delay.Reset()
	for ctx.Err() == nil {
		state, err := c.Discover(ctx)
		if err == nil {
			var writer *types.PChannelInfoAssigned
			writer, err = WriterFor(state, channel.Name)
			if err == nil {
				err = c.followWriter(ctx, writer, channel.WALReplicaID, handler, delay.Reset)
			}
		}
		if ctx.Err() != nil {
			return
		}
		mlog.RatedWarn(ctx, 5, "reconnecting WAL reader to writer", mlog.String("channel", channel.Name), mlog.Err(err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay.NextBackOff()):
		}
	}
}

func (c *WALReplicaClient) followWriter(ctx context.Context, writer *types.PChannelInfoAssigned, id int64, handler ReplicaWatchHandler, connected func()) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	term := writer.Channel.Term
	// Stop the sender before clearing per-stream probes on disconnect.
	defer handler.Disconnected(term)
	defer workers.Wait()
	defer cancel()
	if c.resolver != nil {
		workers.Go(func() {
			// Cancel when the writer's session disappears, changes identity, or advances term.
			_ = c.WatchSessions(ctx, func(state resolver.VersionedState) error {
				next, err := WriterFor(state, writer.Channel.Name)
				if err != nil || next.Channel.Term != term || next.Node.ServerID != writer.Node.ServerID || next.Channel.WALReplicaID != writer.Channel.WALReplicaID {
					cancel()
				}
				return ctx.Err()
			})
		})
	}
	stream, err := c.Watch(ctx, writer, id)
	if err != nil {
		return err
	}
	response, err := stream.Recv()
	if err != nil {
		return err
	}
	if response.GetSnapshot() == nil {
		return status.NewInvalidArgument("missing initial WAL replica snapshot")
	}
	if err := handler.Apply(ctx, term, response.GetSnapshot(), true); err != nil {
		return err
	}
	connected()
	workers.Go(func() {
		defer cancel()
		for {
			report, err := handler.NextReport(ctx)
			if err != nil {
				return
			}
			if err := stream.Send(report); err != nil {
				return
			}
		}
	})
	for {
		response, err = stream.Recv()
		if err != nil {
			return err
		}
		switch frame := response.GetResponse().(type) {
		case *streamingpb.WatchWALReplicaStateResponse_Changes:
			if err := handler.Apply(ctx, term, frame.Changes, false); err != nil {
				return err
			}
		case *streamingpb.WatchWALReplicaStateResponse_PersistedTimeTick:
			if frame.PersistedTimeTick == nil {
				return status.NewInvalidArgument("expected WAL replica persisted TimeTick")
			}
			handler.PersistedTimeTick(term, frame.PersistedTimeTick)
		default:
			return status.NewInvalidArgument("expected WAL replica changes or persisted TimeTick")
		}
	}
}
