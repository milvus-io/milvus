package handler

import (
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/attributes"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
)

// sessionChanges records confirmed session removals from one shared discovery watch.
type sessionChanges struct {
	mu      sync.Mutex
	once    sync.Once
	cancel  context.CancelFunc
	done    chan struct{}
	members map[int64]struct{}
	gone    map[int64]sessionRemoval
}

type sessionRemoval struct {
	until  time.Time
	ctx    context.Context
	cancel context.CancelFunc
}

func newSessionChanges(r resolver.Resolver) *sessionChanges {
	ctx, cancel := context.WithCancel(context.Background()) //nolint:gosec // Close owns cancellation.
	s := &sessionChanges{cancel: cancel, done: make(chan struct{}), members: make(map[int64]struct{}), gone: make(map[int64]sessionRemoval)}
	go func() {
		defer close(s.done)
		_ = r.Watch(ctx, func(state resolver.VersionedState) error {
			s.update(state)
			return nil
		})
	}()
	return s
}

// Only a transition from present to absent confirms a vanished session.
// Initial discovery gaps and picker propagation lag are not tombstones.
func (s *sessionChanges) update(state resolver.VersionedState) {
	members := make(map[int64]struct{}, len(state.State.Addresses))
	for _, address := range state.State.Addresses {
		if id := attributes.GetServerID(address.Attributes); id != nil {
			members[*id] = struct{}{}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for id, removal := range s.gone {
		_, present := members[id]
		if present || !removal.until.After(now) {
			removal.cancel()
			delete(s.gone, id)
		}
	}
	for id := range s.members {
		if _, present := members[id]; !present && len(s.gone) < 4096 {
			ctx, cancel := context.WithCancel(context.Background()) //nolint:gosec // update and Close retire the removal.
			s.gone[id] = sessionRemoval{now.Add(5 * time.Minute), ctx, cancel}
		}
	}
	s.members = members
}

func (s *sessionChanges) removal(nodeID int64) context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	if removal := s.gone[nodeID]; removal.until.After(time.Now()) {
		return removal.ctx
	}
	return nil
}

func (s *sessionChanges) Close() {
	s.once.Do(func() {
		s.cancel()
		<-s.done
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, removal := range s.gone {
			removal.cancel()
		}
		clear(s.gone)
	})
}
