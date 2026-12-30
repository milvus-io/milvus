package walsummary

import (
	"context"
	"math"
	"sync"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
)

// Stream adapts the shared summary reader to bounded query bootstrap reads.
// It owns no transform payload or acknowledgement state.
type Stream struct {
	reader TransformReader
	parent context.Context
	ctx    context.Context
	cancel context.CancelCauseFunc
	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup

	// A projected reader has physical coverage but only one channel's Deletes.
	projectedVChannel string
	projected         bool
}

func NewStream(reader TransformReader) *Stream {
	ctx, cancel := context.WithCancelCause(context.Background())
	return &Stream{reader: reader, ctx: ctx, cancel: cancel}
}

// NewStreamWithContext binds only active subscriptions to the parent's
// lifetime. An idle stream can be discarded without an explicit Close.
func NewStreamWithContext(parent context.Context, reader TransformReader) *Stream {
	s := NewStream(reader)
	s.parent = parent
	return s
}

func (s *Stream) Subscribe(ctx context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
	if s.projected && opt.VChannel != s.projectedVChannel {
		return nil, wal.ErrTransformLogInvalidReadOption
	}
	if opt.VChannel == "" || opt.Handler == nil || (opt.EndTimeTick != 0 && opt.EndTimeTick < opt.StartAfterTimeTick) {
		return nil, wal.ErrTransformLogInvalidReadOption
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.ctx.Err() != nil {
		return nil, context.Cause(s.ctx)
	}
	if s.parent != nil && s.parent.Err() != nil {
		return nil, context.Cause(s.parent)
	}
	subctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.ctx, cancel)
	var stopParent func() bool
	if s.parent != nil {
		stopParent = context.AfterFunc(s.parent, func() {
			s.cancel(context.Cause(s.parent))
			cancel()
		})
	}
	sub := &subscription{opt: opt, cancel: cancel, done: make(chan struct{})}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer close(sub.done)
		defer opt.Handler.Close()
		defer stop()
		if stopParent != nil {
			defer stopParent()
		}
		defer cancel()
		if err := s.read(subctx, opt); err != nil && subctx.Err() == nil {
			// End the physical stream, allowing its owner to resume all subscriptions.
			// Explicit subscription cancellation must not fail sibling subscriptions.
			s.cancel(err)
		}
	}()
	return sub, nil
}

func (s *Stream) read(ctx context.Context, opt wal.TransformLogSubscriptionOption) error {
	scopedNotifications := false
	capReader, _ := s.reader.(SplitSwitchCapReader)
	if opt.EndTimeTick == 0 {
		if watcher, ok := s.reader.(TransformChangeWatcher); ok {
			release := watcher.WatchTransform(opt.VChannel)
			defer release()
			scopedNotifications = true
		}
	}
	through := opt.EndTimeTick
	if through == 0 {
		through = math.MaxUint64
	}
	after := opt.StartAfterTimeTick
	for {
		effectiveThrough := through
		var capTick uint64
		if opt.EndTimeTick == 0 && capReader != nil {
			capTick = capReader.SplitSwitchCap(opt.VChannel)
			if capTick > 0 && effectiveThrough > capTick {
				effectiveThrough = capTick
			}
		}
		batch, err := s.reader.ReadTransform(ctx, opt.VChannel, after, effectiveThrough, ReadLimits{MaxRows: 4096, MaxBytes: 4 << 20})
		if err != nil {
			return err
		}
		if opt.EndTimeTick == 0 && batch.SplitSwitchCap > 0 && (capTick == 0 || batch.SplitSwitchCap < capTick) {
			capTick = batch.SplitSwitchCap
			if effectiveThrough > capTick {
				effectiveThrough = capTick
			}
		}
		for _, entry := range batch.Entries {
			if capTick > 0 && entry.GetTimeTick() > capTick {
				break
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			opt.Handler.Handle(wal.TransformLogStreamEvent{SubscriptionID: opt.SubscriptionID, VChannel: opt.VChannel, Entry: entry})
		}
		// Accept Summary's retained lower bound, including an entirely retired
		// bounded interval. Never advance beyond the requested end.
		// TODO(#55573): Retention must prevent GC of Deletes still required by
		// query bases, including reload and recovery. Fast-forward and SyncUp
		// cannot repair premature deletion or prove the skipped history was empty.
		coveredThrough := batch.CoveredThrough
		if capTick > 0 && coveredThrough > capTick {
			coveredThrough = capTick
		}
		after = max(coveredThrough, min(batch.FastForwardTimeTick, effectiveThrough))
		if capTick > 0 && after > capTick {
			after = capTick
		}
		readableThrough := batch.ReadableThrough
		if capTick > 0 && readableThrough > capTick {
			readableThrough = capTick
		}
		if after >= through || after >= readableThrough {
			if opt.EndTimeTick == 0 || after >= through {
				opt.Handler.Handle(wal.TransformLogStreamEvent{SubscriptionID: opt.SubscriptionID, VChannel: opt.VChannel, SyncUp: &wal.TransformLogSyncUp{TimeTick: after}})
			}
			if after >= through {
				return nil
			}
			if capTick > 0 && after >= capTick {
				<-ctx.Done()
				return ctx.Err()
			}
			changed := batch.Changed
			if scopedNotifications {
				changed = batch.TransformChanged
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-changed:
			}
		}
	}
}

func (s *Stream) Done() <-chan struct{} { return s.ctx.Done() }
func (s *Stream) Error() error          { return context.Cause(s.ctx) }
func (s *Stream) Close() error {
	s.mu.Lock()
	s.closed = true
	s.cancel(context.Canceled)
	s.mu.Unlock()
	s.wg.Wait()
	// Query runtimes can retain the closed stream past writer demotion.
	// Release the reader once all subscriptions have stopped using it.
	s.mu.Lock()
	s.reader = nil
	s.mu.Unlock()
	return nil
}

type subscription struct {
	opt    wal.TransformLogSubscriptionOption
	cancel context.CancelFunc
	done   chan struct{}
}

func (s *subscription) ID() int64        { return s.opt.SubscriptionID }
func (s *subscription) VChannel() string { return s.opt.VChannel }
func (s *subscription) Close() error     { s.cancel(); <-s.done; return nil }
