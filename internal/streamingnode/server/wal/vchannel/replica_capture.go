package vchannel

import (
	"context"
	"math"
	"sync"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

// captureQueue runs one reader per busy replica. Only pending is joinable.
// An arrival after a read starts may depend on a newly published assignment.
type captureQueue struct {
	mu      sync.Mutex
	pending map[*captureRequest]struct{}
	running chan struct{}
}

type captureRequest struct {
	vc     string
	replay bool
	result chan captureBaseline
	batch  *captureBatch // guarded by captureQueue.mu
}

type captureBatch struct {
	waiters int
	cancel  context.CancelFunc
}

// A baseline is immutable and references only this VChannel's inputs. Each
// capture builds its own mutable view and replay stream from these inputs.
type captureBaseline struct {
	meta     *streamingpb.VChannelMeta
	segments []*streamingpb.SegmentAssignmentMeta
	frontier uint64
	summary  *walsummary.QuerySnapshot
	err      error
}

// The KV catalog can load one VChannel with its published schemas. Older
// catalog implementations only expose the PChannel listing. GetVChannelBase
// alone is insufficient because schema history is stored in separate keys.
type vchannelSchemaReader interface {
	GetVChannelWithSchemas(context.Context, string, string) (*streamingpb.VChannelMeta, error)
}

func (q *ReplicaQueries) readSchemaMeta(ctx context.Context, vc string) (*streamingpb.VChannelMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := q.ctx.Err(); err != nil {
		return nil, err
	}
	catalog := resource.Resource().StreamingNodeCatalog()
	if reader, ok := catalog.(vchannelSchemaReader); ok {
		return reader.GetVChannelWithSchemas(ctx, q.channel, vc)
	}
	channels, err := catalog.ListVChannel(ctx, q.channel)
	if err != nil {
		return nil, err
	}
	for _, m := range channels {
		if m.Vchannel == vc {
			return m, nil
		}
	}
	return nil, nil
}

func (q *ReplicaQueries) captureBaseline(ctx context.Context, vc string, replay bool) (captureBaseline, error) {
	if err := ctx.Err(); err != nil {
		return captureBaseline{}, err
	}
	req := &captureRequest{vc: vc, replay: replay, result: make(chan captureBaseline, 1)}
	queue := &q.captures
	queue.mu.Lock()
	if err := q.ctx.Err(); err != nil {
		queue.mu.Unlock()
		return captureBaseline{}, err
	}
	if queue.pending == nil {
		queue.pending = make(map[*captureRequest]struct{})
	}
	queue.pending[req] = struct{}{}
	if queue.running == nil {
		queue.running = make(chan struct{})
		go q.runCaptures()
	}
	queue.mu.Unlock()
	defer queue.leave(req)

	select {
	case <-ctx.Done():
		return captureBaseline{}, ctx.Err()
	case <-q.ctx.Done():
		return captureBaseline{}, q.ctx.Err()
	case result := <-req.result:
		return result, result.err
	}
}

func (queue *captureQueue) leave(req *captureRequest) {
	queue.mu.Lock()
	defer queue.mu.Unlock()
	if req.batch == nil {
		delete(queue.pending, req)
		return
	}
	req.batch.waiters--
	if req.batch.waiters == 0 {
		req.batch.cancel()
	}
}

// The replica context has already been canceled, closing admission under mu.
func (queue *captureQueue) wait() {
	queue.mu.Lock()
	running := queue.running
	queue.mu.Unlock()
	if running != nil {
		<-running
	}
}

func (q *ReplicaQueries) runCaptures() {
	queue := &q.captures
	for {
		queue.mu.Lock()
		requests := queue.pending
		queue.pending = nil
		if len(requests) == 0 || q.ctx.Err() != nil {
			close(queue.running)
			queue.running = nil
			queue.mu.Unlock()
			return
		}
		ctx, cancel := context.WithCancel(q.ctx)
		batch := &captureBatch{waiters: len(requests), cancel: cancel}
		for req := range requests {
			req.batch = batch
		}
		queue.mu.Unlock()

		q.readCaptures(ctx, requests)
		cancel()
	}
}

func (q *ReplicaQueries) readCaptures(ctx context.Context, requests map[*captureRequest]struct{}) {
	bases := make(map[string]*captureBaseline, len(requests))
	var replay []string
	for req := range requests {
		if bases[req.vc] == nil {
			bases[req.vc] = &captureBaseline{}
		}
		if req.replay {
			replay = append(replay, req.vc)
		}
	}
	err := q.readCaptureCatalog(ctx, bases)
	for req := range requests {
		if err != nil {
			req.result <- captureBaseline{err: err}
		} else if !req.replay {
			req.result <- *bases[req.vc]
		}
	}
	if err != nil || len(replay) == 0 || ctx.Err() != nil {
		return
	}

	// IDF callers have already received their results. Only growing
	// snapshots depend on Summary availability.
	store := walsummary.NewStore(resource.Resource().ChunkManager(), q.channel, 0)
	snapshot, err := walsummary.ReadSnapshot(ctx, store, math.MaxInt64)
	if ctx.Err() != nil {
		return
	}
	var summaries map[string]*walsummary.QuerySnapshot
	if err == nil {
		summaries = snapshot.QuerySnapshots(store, replay)
	}
	for req := range requests {
		if req.replay {
			base := *bases[req.vc]
			base.summary, base.err = summaries[req.vc], err
			req.result <- base
		}
	}
}

func (q *ReplicaQueries) readCaptureCatalog(ctx context.Context, bases map[string]*captureBaseline) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	catalog := resource.Resource().StreamingNodeCatalog()
	vcs, err := catalog.ListVChannel(ctx, q.channel)
	if err != nil {
		return err
	}
	for _, vc := range vcs {
		if base := bases[vc.Vchannel]; base != nil && base.meta == nil {
			base.meta = vc
			base.frontier = vc.CheckpointTimeTick
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	segments, err := catalog.ListSegmentAssignment(ctx, q.channel)
	if err != nil {
		return err
	}
	for _, s := range segments {
		if base := bases[s.Vchannel]; base != nil {
			base.segments = append(base.segments, s)
			base.frontier = max(base.frontier, s.CheckpointTimeTick)
		}
	}
	return nil
}
