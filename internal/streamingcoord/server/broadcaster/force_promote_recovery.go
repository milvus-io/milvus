package broadcaster

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Infer dependencies from the original WAL before any supplement can change it.
func (s *ackCallbackScheduler) fixIncompleteBroadcastsForForcePromote(ctx context.Context) error {
	incompleteTasks := s.bm.getIncompleteBroadcastTasks()
	if len(incompleteTasks) == 0 {
		s.Logger().Info(ctx, "no incomplete broadcasts to fix for force promote")
		return nil
	}
	graph, err := buildRecoveryDAG(incompleteTasks)
	if err != nil {
		return err
	}

	// Persist Ignore before any supplement can unblock an older config.
	for _, task := range incompleteTasks {
		if !task.IsAlterReplicateConfigMessage() {
			continue
		}
		policy := backoff.NewExponentialBackOff()
		policy.MaxElapsedTime = 0
		if err := backoff.RetryNotify(func() error { return task.MarkIgnore(ctx) }, backoff.WithContext(policy, ctx), func(err error, delay time.Duration) {
			s.Logger().Warn(ctx, "retrying persistence of superseded replication config",
				mlog.FieldBroadcastID(task.Header().BroadcastID), mlog.Duration("nextInterval", delay), mlog.Err(err))
		}); err != nil {
			return err
		}
	}

	return graph.run(ctx, s.recoverBroadcast)
}

func (s *ackCallbackScheduler) recoverBroadcast(ctx context.Context, task *broadcastTask) error {
	pending := newPendingBroadcastTask(task)
	if pending == nil {
		// WAL presence alone doesn't imply consuming ACK or durable TOMBSTONE.
		_, err := task.BlockUntilDone(ctx, nil)
		return err
	}
	for i, msg := range pending.pendingMessages {
		pending.pendingMessages[i] = message.ClearReplicateHeader(msg)
	}
	s.Logger().Info(ctx, "supplementing incomplete broadcast",
		mlog.FieldBroadcastID(task.Header().BroadcastID),
		mlog.String("messageType", task.BroadcastMessage().MessageType().String()),
		mlog.Int("pendingVChannels", len(pending.pendingMessages)))
	if _, err := s.bm.broadcastScheduler.AddTask(ctx, pending); err != nil {
		return merr.Wrapf(err, "failed to supplement task %d via broadcastScheduler", task.Header().BroadcastID)
	}
	return nil
}

type recoveryNode struct {
	task        *broadcastTask
	keys        []message.ResourceKey
	walPos      map[string]*streamingpb.AckedCheckpoint
	broadcastID uint64
	successors  []int
}

type recoveryDAG struct {
	nodes    []recoveryNode
	inDegree []int
}

func buildRecoveryDAG(tasks []*broadcastTask) (*recoveryDAG, error) {
	g := &recoveryDAG{nodes: make([]recoveryNode, len(tasks)), inDegree: make([]int, len(tasks))}
	for i, task := range tasks {
		header := task.Header()
		g.nodes[i] = recoveryNode{
			task:        task,
			keys:        uniqueSortResourceKeys(header.ResourceKeys.Collect()),
			walPos:      task.walPositionsByPChannel(),
			broadcastID: header.BroadcastID,
		}
	}
	for i := range g.nodes {
		for j := i + 1; j < len(g.nodes); j++ {
			a, b := &g.nodes[i], &g.nodes[j]
			if !resourceKeysConflict(a.keys, b.keys) {
				continue
			}
			order, err := compareConflictingTasks(a, b)
			if err != nil {
				return nil, err
			}
			from, to := i, j
			if order > 0 {
				from, to = to, from
			}
			g.nodes[from].successors = append(g.nodes[from].successors, to)
			g.inDegree[to]++
		}
	}

	// Dry-run Kahn's algorithm, including disconnected components, before
	// persisting Ignore or allowing even a single ready task to append.
	degrees := slices.Clone(g.inDegree)
	order := g.roots()
	for i := 0; i < len(order); i++ {
		order = g.advance(degrees, order[i], order)
	}
	if len(order) != len(tasks) {
		return nil, merr.WrapErrServiceInternalMsg("cycle in force promote recovery order, %d of %d broadcasts blocked", len(tasks)-len(order), len(tasks))
	}
	return g, nil
}

func resourceKeysConflict(a, b []message.ResourceKey) bool {
	for _, ka := range a {
		for _, kb := range b {
			if newResourceLockKey(ka) == newResourceLockKey(kb) && (!ka.Shared || !kb.Shared) {
				return true
			}
		}
	}
	return false
}

func compareConflictingTasks(a, b *recoveryNode) (int, error) {
	order := 0
	for _, channel := range slices.Sorted(maps.Keys(a.walPos)) {
		cp := b.walPos[channel]
		if cp == nil {
			continue
		}
		direction := compareWALCheckpoints(a.walPos[channel], cp)
		if direction == 0 {
			continue
		}
		if order != 0 && order != direction {
			return 0, merr.WrapErrServiceInternalMsg("inconsistent WAL order for broadcasts %d and %d on PChannel %s", a.broadcastID, b.broadcastID, channel)
		}
		order = direction
	}
	if order != 0 {
		return order, nil
	}
	return cmp.Compare(a.broadcastID, b.broadcastID), nil
}

func compareWALCheckpoints(a, b *streamingpb.AckedCheckpoint) int {
	if order := cmp.Compare(a.TimeTick, b.TimeTick); order != 0 {
		return order
	}
	if a.MessageId != nil && b.MessageId != nil {
		left, right := message.MustUnmarshalMessageID(a.MessageId), message.MustUnmarshalMessageID(b.MessageId)
		if left.WALName() == right.WALName() {
			if left.LT(right) {
				return -1
			}
			if right.LT(left) {
				return 1
			}
		}
	}
	return 0
}

func (g *recoveryDAG) roots() []int {
	var ready []int
	for i, degree := range g.inDegree {
		if degree == 0 {
			ready = append(ready, i)
		}
	}
	return ready
}

func (g *recoveryDAG) advance(degrees []int, completed int, ready []int) []int {
	for _, next := range g.nodes[completed].successors {
		degrees[next]--
		if degrees[next] == 0 {
			ready = append(ready, next)
		}
	}
	return ready
}

// Only the scheduling goroutine updates degrees. Each worker reports once,
// even after cancellation, without waiting for the scheduler to receive.
func (g *recoveryDAG) run(ctx context.Context, recoverTask func(context.Context, *broadcastTask) error) error {
	type result struct {
		index int
		err   error
	}
	results := make(chan result, len(g.nodes))
	runCtx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer workers.Wait()
	defer cancel()

	degrees := slices.Clone(g.inDegree)
	ready := g.roots()
	for range g.nodes {
		if err := runCtx.Err(); err != nil {
			return err
		}
		for _, i := range ready {
			workers.Go(func() {
				results <- result{i, recoverTask(runCtx, g.nodes[i].task)}
			})
		}
		finished := <-results
		if finished.err != nil {
			return finished.err
		}
		ready = g.advance(degrees, finished.index, ready[:0])
	}
	return nil
}
