package walmanager

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
)

// newWALLifetime create a WALLifetime with opener.
// The wal open operations are canceled when openingCtx is done.
func newWALLifetime(openingCtx context.Context, opener wal.Opener, channel string, logger *mlog.Logger, routeChanged routeChanges) *walLifetime {
	ctx, cancel := context.WithCancel(context.Background())
	l := &walLifetime{
		ctx:          ctx,
		routeChanged: routeChanged,
		cancel:       cancel,
		openingCtx:   openingCtx,
		channel:      channel,
		finish:       make(chan struct{}),
		opener:       opener,
		statePair:    newWALStatePair(),
		logger:       logger.With(mlog.String("channel", channel)),
	}
	go l.backgroundTask()
	return l
}

// walLifetime is the lifetime management of a wal.
// It promise a wal is keep state consistency in distributed environment.
// All operation on wal management will be sorted with following rules:
// (term, available) illuminate the state of wal.
// term is always increasing, available is always before unavailable in same term, such as:
// (-1, false) -> (0, true) -> (1, true) -> (2, true) -> (3, false) -> (7, true) -> ...
type walLifetime struct {
	routeChanged routeChanges
	ctx          context.Context
	cancel       context.CancelFunc
	openingCtx   context.Context // done when the owner cancels the wal open operations.
	channel      string

	finish    chan struct{}
	opener    wal.Opener
	statePair *walStatePair
	logger    *mlog.Logger
}

// GetWAL returns a available wal instance for the channel.
// Return nil if the wal is not available now.
func (w *walLifetime) GetWAL() wal.WAL {
	return w.statePair.GetWAL()
}

// Open opens a wal instance for the channel on this Manager.
func (w *walLifetime) Open(ctx context.Context, channel types.PChannelInfo) error {
	// Set expected WAL state to available at given term.
	expected := newAvailableExpectedState(ctx, channel)
	if !w.statePair.SetExpectedState(expected) {
		return status.NewIgnoreOperation("channel %s with expired term %d, cannot change expected state for open", channel.Name, channel.Term)
	}

	// Wait until the WAL state is ready or term expired or error occurs.
	return w.statePair.WaitCurrentStateReachExpected(ctx, expected)
}

// Remove removes the wal instance for the channel on this Manager.
func (w *walLifetime) Remove(ctx context.Context, term int64) error {
	// Set expected WAL state to unavailable at given term.
	expected := newUnavailableExpectedState(term)
	if !w.statePair.SetExpectedState(expected) {
		return status.NewIgnoreOperation("expired term %d, cannot change expected state for remove", term)
	}

	// Wait until the WAL state is ready or term expired or error occurs.
	err := w.statePair.WaitCurrentStateReachExpected(ctx, expected)
	if err != nil && ctx.Err() != nil {
		// The caller of Remove gives up before the wal state reaches the expected state.
		return err
	}
	if err != nil {
		w.logger.Info(ctx, "remove wal success because that previous open operation is failure", mlog.NamedError("previousOpenError", err))
	}
	return nil
}

// Close closes the wal lifetime.
func (w *walLifetime) Close() {
	// Close all background task.
	w.cancel()
	<-w.finish

	// No background task is running now, close current wal if needed.
	currentState := w.statePair.GetCurrentState()
	logger := mlog.With(mlog.String("current", toStateString(currentState)))
	if oldWAL := currentState.GetWAL(); oldWAL != nil {
		oldWAL.Close()
		w.setCurrentState(newUnavailableCurrentState(currentState.Term(), nil))
		logger.Info(w.ctx, "close current term wal done at wal life time close")
	}
	logger.Info(w.ctx, "wal lifetime closed")
}

// backgroundTask is the background task for wal manager.
// wal open/close operation is executed in background task with single goroutine.
func (w *walLifetime) backgroundTask() {
	defer func() {
		w.logger.Info(w.ctx, "wal lifetime background task exit")
		close(w.finish)
	}()

	// wait for expectedState change.
	expectedState := initialExpectedWALState
	for {
		// single wal open/close operation should be serialized.
		if err := w.statePair.WaitExpectedStateChanged(w.ctx, expectedState); err != nil {
			// context canceled. break the background task.
			return
		}
		expectedState = w.statePair.GetExpectedState()
		w.logger.Info(w.ctx, "expected state changed, do a life cycle", mlog.String("expected", toStateString(expectedState)))
		w.doLifetimeChanged(expectedState)
	}
}

// doLifetimeChanged executes the wal open/close operation once.
func (w *walLifetime) doLifetimeChanged(expectedState expectedWALState) {
	currentState := w.statePair.GetCurrentState()
	logger := w.logger.With(mlog.String("expected", toStateString(expectedState)), mlog.String("current", toStateString(currentState)))

	// Filter the expired expectedState.
	if !isStateBefore(currentState, expectedState) {
		// Happen at: the unavailable expected state at current term, but current wal open operation is failed.
		logger.Info(w.ctx, "current state is not before expected state, do nothing")
		return
	}

	// !!! Even if the expected state is canceled (context.Context.Err()), following operation must be executed.
	// Otherwise a dead lock may be caused by unexpected rpc sequence.
	// because new Current state after these operation must be same or greater than expected state.

	// term must be increasing or available -> unavailable, close current term wal is always applied.
	term := currentState.Term()
	if oldWAL := currentState.GetWAL(); oldWAL != nil {
		oldWAL.Close()
		logger.Info(w.ctx, "close current term wal done")
		// Push term to current state unavailable and open a new wal.
		// -> (currentTerm,false)
		w.setCurrentState(newUnavailableCurrentState(term, nil))
	}

	// If expected state is unavailable, change term to expected state and return.
	if !expectedState.Available() {
		// -> (expectedTerm,false)
		w.setCurrentState(newUnavailableCurrentState(expectedState.Term(), nil))
		return
	}

	// If expected state is available, open a new wal.
	// The open is canceled if the caller of Open gives up, the wal manager is closing, or the wal lifetime is closed.
	openCtx, cancel := contextutil.MergeContext(expectedState.Context(), w.openingCtx)
	l, err := w.opener.Open(openCtx, &wal.OpenOption{
		Channel: expectedState.GetPChannelInfo(),
	})
	cancel()
	if err != nil {
		logger.Warn(w.ctx, "open new wal fail", mlog.Err(err))
		// Open new wal at expected term failed, push expected term to current state unavailable.
		// -> (expectedTerm,false)
		w.setCurrentState(newUnavailableCurrentState(expectedState.Term(), err))
		return
	}
	logger.Info(w.ctx, "open new wal done")
	// -> (expectedTerm,true)
	w.setCurrentState(newAvailableCurrentState(l))
	if w.routeChanged != nil {
		// The backend can fence a writer before the coordinator removes it.
		go w.routeChanged.watchUnavailable(w.ctx, l.Unavailable())
	}
}

func (w *walLifetime) setCurrentState(state currentWALState) {
	w.statePair.SetCurrentState(state)
	w.routeChanged.notify()
}

type routeChanges chan struct{}

func (changes routeChanges) watchUnavailable(ctx context.Context, unavailable <-chan struct{}) {
	select {
	case <-ctx.Done():
	case <-unavailable:
		changes.notify()
	}
}

func (changes routeChanges) notify() {
	select {
	case changes <- struct{}{}:
	default:
	}
}
