package ha

import (
	"io"
	"sync"

	"github.com/milvus-io/milvus/internal/util/reduce"
)

// Recv is serial, but Close may race with either the handoff or a later
// receive. Never hold the cache lock across a call into the underlying stream.
type PrimedReduceStream[T any] struct {
	reduce.ReduceStream[T]
	mu        sync.Mutex
	hasFirst  bool
	first     T
	firstErr  error
	closed    bool
	closeOnce sync.Once
	closeErr  error
	onClose   func()
}

func (s *PrimedReduceStream[T]) Recv() (T, error) {
	var zero T
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return zero, io.ErrClosedPipe
	}
	if s.hasFirst || s.firstErr != nil {
		chunk, err := s.first, s.firstErr
		s.first, s.hasFirst = zero, false
		s.mu.Unlock()
		return chunk, err
	}
	s.mu.Unlock()
	return s.ReduceStream.Recv()
}

func (s *PrimedReduceStream[T]) Close() error {
	s.closeOnce.Do(func() {
		var zero T
		s.mu.Lock()
		s.closed = true
		s.first, s.hasFirst, s.firstErr = zero, false, nil
		s.mu.Unlock()
		s.closeErr = s.ReduceStream.Close()
		if s.onClose != nil {
			s.onClose()
		}
	})
	return s.closeErr
}

// NewPrimedReduceStream transfers the first result and stream ownership to the caller.
func NewPrimedReduceStream[T any](stream reduce.ReduceStream[T], first T, err error, onClose func()) *PrimedReduceStream[T] {
	return &PrimedReduceStream[T]{ReduceStream: stream, first: first, firstErr: err, hasFirst: true, onClose: onClose}
}
