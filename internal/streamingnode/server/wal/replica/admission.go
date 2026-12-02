package replica

import (
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
)

// Admission counts operations which may change external state. A handoff
// permanently closes admission for this writer and waits for those operations
// to return. A caller timeout does not reopen admission.
type Admission struct {
	mu       sync.Mutex
	active   int
	drained  chan struct{}
	deadline *time.Timer
	forced   bool
}

func (g *Admission) Enter() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.drained != nil {
		return false
	}
	g.active++
	return true
}

func (g *Admission) Leave() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.active--
	if g.active == 0 && g.drained != nil {
		if g.deadline != nil {
			g.deadline.Stop()
		}
		close(g.drained)
	}
}

func (g *Admission) Drain(ctx context.Context) error {
	return g.DrainWithGrace(ctx, 0, nil)
}

// DrainWithGrace starts the grace period once. An RPC cancellation only
// interrupts its waiter. The last operation releases all drain waiters.
func (g *Admission) DrainWithGrace(ctx context.Context, grace time.Duration, cancel context.CancelFunc) error {
	g.mu.Lock()
	if g.drained == nil {
		g.drained = make(chan struct{})
		if g.active == 0 {
			close(g.drained)
		} else if cancel != nil {
			g.deadline = time.AfterFunc(grace, func() {
				g.mu.Lock()
				defer g.mu.Unlock()
				if g.active > 0 {
					g.forced = true
					cancel()
				}
			})
		}
	}
	drained := g.drained
	g.mu.Unlock()
	select {
	case <-drained:
		if g.forced {
			return status.New(streamingpb.StreamingCode_STREAMING_CODE_HANDOFF_FORCED, "handoff drained after canceling in-flight operations")
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// PersistenceAdmission gives recovery workers a shared cancellation scope independent
// of the reader and foreground writes, which both remain active during Catchup.
type PersistenceAdmission struct {
	Admission
	ctx    context.Context
	cancel context.CancelFunc
}

func NewPersistenceAdmission(parent context.Context) *PersistenceAdmission {
	ctx, cancel := context.WithCancel(parent)
	return &PersistenceAdmission{ctx: ctx, cancel: cancel}
}

func (g *PersistenceAdmission) Begin(ctx context.Context) (context.Context, func(), bool) {
	if g == nil {
		return ctx, func() {}, true
	}
	if !g.Enter() {
		return nil, nil, false
	}
	ctx, cancel := contextutil.MergeContext(ctx, g.ctx)
	return ctx, func() { cancel(); g.Leave() }, true
}

func (g *PersistenceAdmission) Drain(ctx context.Context, grace time.Duration) error {
	return g.DrainWithGrace(ctx, grace, g.cancel)
}
