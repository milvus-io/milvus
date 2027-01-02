package queryresource

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

// A batch paused at an ALTER keeps its unconsumed suffix separate from the
// bounded producer queue. Only its first event has prepared module actions.
type eventBatch struct {
	events   []walview.VChannelResourceEvent
	prepared []func(context.Context) error
	releases []func()
}

func (b *eventBatch) release() {
	for _, release := range b.releases {
		release()
	}
}

func (r *QueryRuntime) needsSchemaPreparation(event walview.VChannelResourceEvent) bool {
	if event.Message == nil || event.Message.MessageType() != message.MessageTypeAlterCollection {
		return false
	}
	for _, module := range r.modules {
		if preparer, ok := module.(schemaChangePreparer); ok && preparer.NeedsSchemaPreparation(event) {
			return true
		}
	}
	return false
}

func (r *QueryRuntime) prepareSchemaChange(ctx context.Context, events []walview.VChannelResourceEvent) (*eventBatch, error) {
	b := &eventBatch{events: events, prepared: make([]func(context.Context) error, len(r.modules))}
	for i, module := range r.modules {
		if preparer, ok := module.(schemaChangePreparer); ok {
			apply, release, err := preparer.PrepareSchemaChange(ctx, events[0])
			if err != nil {
				b.release()
				return nil, err
			}
			b.prepared[i] = apply
			b.releases = append(b.releases, release)
		}
	}
	return b, nil
}

// Only preparation runs outside the worker pool. No module has applied the
// ALTER yet, so a missing file can be restored without replaying earlier WAL
// entries. Closing the runtime cancels both preparation and backoff.
func (r *QueryRuntime) prepareReadySchema(events []walview.VChannelResourceEvent) {
	var batch *eventBatch
	err := retry.Handle(r.ctx, func() (bool, error) {
		var err error
		batch, err = r.prepareSchemaChange(r.ctx, events)
		if err != nil {
			msg := events[0].Message
			return true, merr.Wrapf(err, "prepare write schema for %s at timetick %d", msg.VChannel(), msg.TimeTick())
		}
		return false, nil
	}, retry.AttemptAlways())
	if err != nil {
		return // runtime stopped
	}
	r.mu.Lock()
	if r.state == queryRuntimeClosed {
		r.mu.Unlock()
		batch.release()
		return
	}
	r.resume = batch
	r.mu.Unlock()
	r.submitDrain()
}
