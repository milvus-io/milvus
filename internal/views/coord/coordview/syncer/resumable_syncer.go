package syncer

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"

	"github.com/milvus-io/milvus/internal/views/qviews"
	worknodehandler "github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

// resumableSyncer manages a single gRPC bidirectional stream to a work node.
// It owns a pendingSyncQueryViews instance that tracks all views dispatched
// to this node. It runs a single loop that creates a stream, re-pushes all
// pending views, and on stream break reconnects with exponential backoff.
//
// Close stops the loop but does NOT drain pending views.
// Use DrainPendingIfNodeLost after Close for node loss scenarios.
type resumableSyncer struct {
	feedbackHandler ViewFeedbackHandler
	node            qviews.WorkNode
	client          ViewSyncClient
	pending         *pendingSyncQueryViews
	coordEpoch      uint64
	allocStreamSeq  func() (uint64, bool)
	localStreamSeq  atomic.Uint64

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func newResumableSyncer(
	ctx context.Context,
	node qviews.WorkNode,
	client ViewSyncClient,
	feedbackHandler ViewFeedbackHandler,
) *resumableSyncer {
	return newResumableSyncerWithEpoch(ctx, node, client, feedbackHandler, 0, nil)
}

func newResumableSyncerWithEpoch(
	ctx context.Context,
	node qviews.WorkNode,
	client ViewSyncClient,
	feedbackHandler ViewFeedbackHandler,
	coordEpoch uint64,
	allocStreamSeq func() (uint64, bool),
) *resumableSyncer {
	ctx, cancel := context.WithCancel(ctx)
	rs := &resumableSyncer{
		feedbackHandler: feedbackHandler,
		node:            node,
		client:          client,
		pending:         newPendingSyncQueryViews(),
		coordEpoch:      coordEpoch,
		allocStreamSeq:  allocStreamSeq,
		ctx:             ctx,
		cancel:          cancel,
	}
	rs.wg.Add(1)
	go rs.loop()
	return rs
}

func (rs *resumableSyncer) nextStreamSeq() (uint64, bool) {
	if rs.allocStreamSeq != nil {
		return rs.allocStreamSeq()
	}
	return rs.localStreamSeq.Add(1), true
}

// Sync adds views to the pending queue and notifies the send loop.
// All views MUST target the same work node that this resumableSyncer manages.
// Non-blocking: never blocks on backpressure.
func (rs *resumableSyncer) Sync(views []SyncView) {
	for i := range views {
		rs.pending.Upsert(views[i])
	}
}

// Close stops the resumableSyncer and waits for the goroutine to exit.
// Does NOT drain pending views — use DrainPendingIfNodeLost for node loss scenarios.
func (rs *resumableSyncer) Close() {
	rs.cancel()
	rs.wg.Wait()
	rs.pending.closeTiming()
}

// DrainPendingIfNodeLost drains all remaining pending views.
// QueryNode loss invokes OnQueryNodeLost for each pending entry; StreamingNode
// loss is not a per-view event and only clears pending entries.
// Must only be called after Close, when the node is declared lost.
func (rs *resumableSyncer) DrainPendingIfNodeLost() {
	rs.pending.Drain(rs.node)
}

// loop is the single goroutine that manages the stream lifecycle:
// create stream → re-push pending → send/recv → on break, backoff and retry.
func (rs *resumableSyncer) loop() {
	defer rs.wg.Done()

	bo := backoff.NewExponentialBackOff()
	bo.InitialInterval = 100 * time.Millisecond
	bo.MaxInterval = 10 * time.Second
	bo.MaxElapsedTime = 0 // retry forever until closed
	bo.Reset()

	for rs.ctx.Err() == nil {
		seq, ok := rs.nextStreamSeq()
		if !ok {
			return
		}
		attemptCtx, attemptCancel := context.WithCancel(rs.ctx)
		streamCtx := worknodehandler.EncodeQueryViewSyncStreamToOutgoingContext(attemptCtx, rs.coordEpoch, seq)
		stream, err := rs.client.OpenSyncStream(streamCtx, rs.node)
		if err != nil {
			attemptCancel()
			if rs.ctx.Err() != nil {
				return
			}
			mlog.Warn(rs.ctx, "ResumableSyncer: failed to open stream",
				mlog.String("node", rs.node.String()), mlog.Err(err))

			if !waitReconnectBackoff(rs.ctx, bo) {
				return
			}
			continue
		}

		// Re-push all pending entries for this node.
		if err := rs.rePush(stream); err != nil {
			attemptCancel()
			_ = stream.CloseSend()
			if rs.ctx.Err() != nil {
				return
			}
			if !waitReconnectBackoff(rs.ctx, bo) {
				return
			}
			continue
		}

		openedAt := time.Now()
		var loops sync.WaitGroup
		var receivedResponse atomic.Bool
		broken := make(chan struct{}, 1)
		signalBroken := func() {
			select {
			case broken <- struct{}{}:
			default:
			}
		}

		loops.Add(2)
		go func() {
			defer loops.Done()
			rs.sendLoop(attemptCtx, stream)
			signalBroken()
		}()
		go func() {
			defer loops.Done()
			if rs.recvLoop(attemptCtx, stream) {
				receivedResponse.Store(true)
			}
			signalBroken()
		}()

		select {
		case <-broken:
		case <-rs.ctx.Done():
		}
		attemptCancel()
		loops.Wait()
		_ = stream.CloseSend()
		if rs.ctx.Err() != nil {
			return
		}
		if receivedResponse.Load() || time.Since(openedAt) >= stableStreamDuration {
			bo.Reset()
		}
		if !waitReconnectBackoff(rs.ctx, bo) {
			return
		}
	}
}

const stableStreamDuration = time.Second

func waitReconnectBackoff(ctx context.Context, bo *backoff.ExponentialBackOff) bool {
	nextBackoff := bo.NextBackOff()
	timer := time.NewTimer(nextBackoff)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// sendLoop waits for notifications and sends unsent protos to the stream.
func (rs *resumableSyncer) sendLoop(ctx context.Context, stream viewpb.ViewSyncService_SyncQueryViewClient) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-rs.pending.Ready():
			protos := rs.pending.DrainUnsent()
			if err := rs.sendBatched(stream, protos); err != nil {
				return
			}
		}
	}
}

// recvLoop receives responses and routes them to pending callbacks.
// Returns when the stream breaks.
func (rs *resumableSyncer) recvLoop(ctx context.Context, stream viewpb.ViewSyncService_SyncQueryViewClient) bool {
	receivedResponse := false
	for {
		resp, err := stream.Recv()
		if err != nil {
			if ctx.Err() == nil {
				mlog.Warn(ctx, "ResumableSyncer: stream recv failed",
					mlog.String("node", rs.node.String()), mlog.Err(err))
			}
			return receivedResponse
		}

		if feedback := resp.GetViewFeedback(); feedback != nil {
			rs.receiveViewFeedback(feedback)
			receivedResponse = true
			continue
		}
		viewsResp := resp.GetViews()
		if viewsResp == nil {
			if resp.GetClose() != nil {
				return receivedResponse
			}
			continue
		}
		receivedResponse = true

		for _, pb := range viewsResp.QueryViews {
			rs.pending.MatchResponse(pb)
		}
	}
}

func (rs *resumableSyncer) receiveViewFeedback(report *viewpb.ViewFeedbackReport) {
	node, ok := rs.node.(qviews.StreamingNode)
	if !ok || rs.feedbackHandler == nil {
		return
	}
	window := qviews.ViewFeedbackWindow{StartUnixNanos: report.GetWindowStartUnixNanos(), EndUnixNanos: report.GetWindowEndUnixNanos(), Shards: make(map[qviews.ShardID]qviews.ViewFeedback, len(report.GetShards()))}
	for _, sample := range report.GetShards() {
		id := sample.GetShardId()
		if id == nil || funcutil.ToPhysicalChannel(id.GetVchannel()) != node.PChannel {
			continue
		}
		window.Shards[qviews.FromProtoShardID(id)] = qviews.ViewFeedback{
			ShardID: qviews.FromProtoShardID(id), RequestCount: sample.GetRequestCount(), LastAccessUnixNanos: sample.GetLastAccessUnixNanos(),
		}
	}
	rs.feedbackHandler.OnViewFeedback(window)
}

// rePush sends all pending entries for this node through the stream in batches
// and clears any stale unsent protos to avoid duplicate sends after reconnection.
func (rs *resumableSyncer) rePush(stream viewpb.ViewSyncService_SyncQueryViewClient) error {
	rs.pending.DrainUnsent() // clear stale unsent protos from before reconnection
	return rs.sendBatched(stream, rs.pending.CollectProtos())
}

const sendBatchSize = 16

// sendBatched sends protos in batches of sendBatchSize.
func (rs *resumableSyncer) sendBatched(stream viewpb.ViewSyncService_SyncQueryViewClient, protos []*viewpb.QueryViewOfShard) error {
	for len(protos) > 0 {
		batch := protos
		if len(batch) > sendBatchSize {
			batch = protos[:sendBatchSize]
		}
		protos = protos[len(batch):]

		req := &viewpb.SyncRequest{
			Request: &viewpb.SyncRequest_Views{
				Views: &viewpb.SyncQueryViewsRequest{
					QueryViews: batch,
				},
			},
		}
		sendTimer := syncSend.Begin()
		sendErr := stream.Send(req)
		sendTimer.End(sendErr)
		metrics.QueryStageItems.WithLabelValues("coord", "sync", "send", "views").Add(float64(len(batch)))
		if err := sendErr; err != nil {
			mlog.Warn(rs.ctx, "ResumableSyncer: stream send failed",
				mlog.String("node", rs.node.String()), mlog.Err(err))
			return err
		}
	}
	return nil
}

var syncSend = stage.New("coord", "sync", "send")
