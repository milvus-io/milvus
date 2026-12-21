package producer

import (
	"context"
	"io"
	"sync"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/walmanager"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/ratelimit"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

// CreateProduceServer create a new producer.
// Expected message sequence:
// CreateProducer (Header)
// ProduceRequest 1 -> ProduceResponse Or Error 1
// ProduceRequest 2 -> ProduceResponse Or Error 2
// ProduceRequest 3 -> ProduceResponse Or Error 3
// CloseProducer
func CreateProduceServer(walManager walmanager.Manager, streamServer streamingpb.StreamingNodeHandlerService_ProduceServer) (*ProduceServer, error) {
	createReq, err := contextutil.GetCreateProducer(streamServer.Context())
	if err != nil {
		return nil, status.NewInvalidArgument("create producer request is required")
	}
	l, err := walManager.GetAvailableWAL(types.NewPChannelInfoFromProto(createReq.GetPchannel()))
	if err != nil {
		return nil, err
	}

	produceServer := &produceGrpcServerHelper{
		StreamingNodeHandlerService_ProduceServer: streamServer,
	}
	if err := produceServer.SendCreated(&streamingpb.CreateProducerResponse{
		WalName: l.WALName().String(),
	}); err != nil {
		return nil, errors.Wrap(err, "at send created")
	}
	metrics := newProducerMetrics(l.Channel())
	p := &ProduceServer{
		wal:           l,
		produceServer: produceServer,
		logger: resource.Resource().Logger().With(
			mlog.FieldComponent("producer-server"),
			mlog.String("channel", l.Channel().Name),
			mlog.Int64("term", l.Channel().Term)),
		produceMessageCh:   make(chan *streamingpb.ProduceMessageResponse),
		rateLimitMessageCh: make(chan ratelimit.RateLimitState, 1),
		appendWG:           sync.WaitGroup{},
		metrics:            metrics,
	}
	l.Register(p)
	return p, nil
}

// ProduceServer is a ProduceServer of log messages.
type ProduceServer struct {
	wal                wal.WAL
	produceServer      *produceGrpcServerHelper
	logger             *mlog.Logger
	produceMessageCh   chan *streamingpb.ProduceMessageResponse // All processing messages result should sent from theses channel.
	rateLimitMessageCh chan ratelimit.RateLimitState            // All rate limit messages should sent from theses channel.
	appendWG           sync.WaitGroup
	metrics            *producerMetrics
}

// Execute starts the producer.
func (p *ProduceServer) Execute() error {
	// Start a recv arm to handle the control message from client.
	go func() {
		// recv loop will be blocked until the stream is closed.
		// 1. close by client.
		// 2. close by server context cancel by return of outside Execute.
		_ = p.recvLoop()
	}()

	// Start a send loop on current main goroutine.
	// the loop will be blocked until:
	// 1. the stream is broken.
	// 2. recv arm recv closed and all response is sent.
	err := p.sendLoop()
	p.metrics.Close()
	p.wal.Unregister(p)
	return err
}

// sendLoop sends the message to client.
func (p *ProduceServer) sendLoop() (err error) {
	defer func() {
		if err != nil {
			p.logger.Warn(context.TODO(), "send arm of stream closed by unexpected error", mlog.Err(err))
			return
		}
		p.logger.Info(context.TODO(), "send arm of stream closed")
	}()
	unavailable := p.wal.Unavailable()
	var appendWGDoneChan <-chan struct{}

	for {
		select {
		case <-unavailable:
			// If the wal is not available any more, we should stop sending message, and close the server.
			// appendWGDoneChan make a graceful shutdown for those case.
			unavailable = nil
			appendWGDoneChan = p.getWaitAppendChan()
		case <-appendWGDoneChan:
			// All pending append request has been finished, we can close the streaming server now.
			// Recv arm will be closed by context cancel of stream server.
			// Send an unavailable response to ask client to release resource.
			p.produceServer.SendClosed()
			return status.NewOnShutdownError("send loop is stopped for close of wal")
		case resp, ok := <-p.produceMessageCh:
			if !ok {
				// all message has been sent, sent close response.
				p.produceServer.SendClosed()
				return nil
			}
			if err := p.produceServer.SendProduceMessage(resp); err != nil {
				return err
			}
		case state := <-p.rateLimitMessageCh:
			if err := p.produceServer.SendProduceRateLimitMessage(state); err != nil {
				return err
			}
		case <-p.produceServer.Context().Done():
			return errors.Wrap(p.produceServer.Context().Err(), "cancel send loop by stream server")
		}
	}
}

// getWaitAppendChan returns the channel that can be used to wait for the append operation.
func (p *ProduceServer) getWaitAppendChan() <-chan struct{} {
	ch := make(chan struct{})
	go func() {
		p.appendWG.Wait()
		close(ch)
	}()
	return ch
}

// recvLoop receives the message from client.
func (p *ProduceServer) recvLoop() (err error) {
	defer func() {
		p.appendWG.Wait()
		close(p.produceMessageCh)
		if err != nil {
			p.logger.Warn(context.TODO(), "recv arm of stream closed by unexpected error", mlog.Err(err))
			return
		}
		p.logger.Info(context.TODO(), "recv arm of stream closed")
	}()

	for {
		req, err := p.produceServer.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch req := req.Request.(type) {
		case *streamingpb.ProduceRequest_Produce:
			p.handleProduce(req.Produce)
		case *streamingpb.ProduceRequest_Close:
			p.logger.Info(context.TODO(), "recv arm of stream start to close, waiting for all append request finished...")
			// we will receive io.EOF after that.
		default:
			// skip message here, to keep the forward compatibility.
			p.logger.Warn(context.TODO(), "unknown request type", mlog.Any("request", req))
		}
	}
}

// handleProduce handles the produce message request.
func (p *ProduceServer) handleProduce(req *streamingpb.ProduceMessageRequest) {
	// Stop handling if the wal is not available any more.
	// The counter of  appendWG will never increased.
	if !p.wal.IsAvailable() {
		return
	}

	p.appendWG.Add(1)
	msg := message.NewMutableMessageBeforeAppend(req.GetMessage().GetPayload(), req.GetMessage().GetProperties())
	ctx := message.ExtractTraceContext(p.produceServer.Context(), msg)
	p.logger.Debug(ctx, "recv produce message from client", mlog.Int64("requestID", req.RequestId))
	// Update metrics.
	metricsGuard := p.metrics.StartProduce()
	if err := p.validateMessage(msg); err != nil {
		p.logger.Warn(ctx, "produce message validation failed", mlog.Int64("requestID", req.RequestId), mlog.Err(err))
		p.sendProduceResult(ctx, req.RequestId, nil, err)
		metricsGuard.Finish(err)
		p.appendWG.Done()
		return
	}

	// Append message to wal.
	// Concurrent append request can be executed concurrently.
	p.wal.AppendAsync(ctx, msg, func(appendResult *wal.AppendResult, err error) {
		defer func() {
			metricsGuard.Finish(err)
			p.appendWG.Done()
		}()
		p.sendProduceResult(ctx, req.RequestId, appendResult, err)
	})
}

// validateMessage validates the message.
func (p *ProduceServer) validateMessage(msg message.MutableMessage) error {
	// validate the msg.
	if !msg.MessageType().Valid() {
		return status.NewInvalidArgument("unsupported message type")
	}
	// Chunk markers are produced below this layer, by the WAL adaptor, and are
	// stripped again on reassembly -- a message arriving here can never
	// legitimately carry them. Reject instead of appending: a foreign record
	// carrying `_ci`/`_ct` is read back as a corrupted chunk run, which fails
	// the scanner and takes the whole pchannel down. Turning a bad input into a
	// channel-wide outage is not an acceptable trade, so the check belongs at
	// ingress.
	if message.IsChunkedPayload(msg) {
		return status.NewInvalidArgument("message properties must not carry the reserved WAL chunk markers")
	}
	if err := message.ValidateMessageFrame(msg); err != nil {
		return status.NewInvalidArgument("%s", err)
	}
	return nil
}

// UpdateRateLimitState updates the rate limit state.
// This function is non-blocking and only keeps the latest state.
func (p *ProduceServer) UpdateRateLimitState(state ratelimit.RateLimitState) {
	if p.produceServer.Context().Err() != nil {
		p.logger.Warn(context.TODO(), "stream closed before rate limit state updated", mlog.Any("state", state))
		return
	}
	done := p.produceServer.Context().Done()

	// Non-blocking send, only keep the latest state
	select {
	case <-done:
		p.logger.Warn(context.TODO(), "stream closed before rate limit state updated", mlog.Any("state", state))
		return
	case p.rateLimitMessageCh <- state:
		return
	default:
	}

	// Channel is full, drain it
	select {
	case <-p.rateLimitMessageCh:
	default:
	}

	// Try to send the new state
	select {
	case <-done:
		p.logger.Warn(context.TODO(), "stream closed before rate limit state updated", mlog.Any("state", state))
		return
	case p.rateLimitMessageCh <- state:
	}
}

// sendProduceResult sends the produce result to client.
func (p *ProduceServer) sendProduceResult(ctx context.Context, reqID int64, appendResult *wal.AppendResult, err error) {
	resp := &streamingpb.ProduceMessageResponse{
		RequestId: reqID,
	}
	if err != nil {
		p.logger.Warn(ctx, "append message to wal failed", mlog.Int64("requestID", reqID), mlog.Err(err))
		resp.Response = &streamingpb.ProduceMessageResponse_Error{Error: produceErrorToPB(err)}
	} else {
		resp.Response = &streamingpb.ProduceMessageResponse_Result{Result: appendResult.IntoProto()}
	}

	// If server context is canceled, it means the stream has been closed.
	// all pending response message should be dropped, client side will handle it.
	select {
	case p.produceMessageCh <- resp:
		p.logger.Debug(ctx, "send produce message response to client", mlog.Int64("requestID", reqID), mlog.Any("appendResult", appendResult), mlog.Err(err))
	case <-p.produceServer.Context().Done():
		p.logger.Warn(ctx, "stream closed before produce message response sent", mlog.Int64("requestID", reqID), mlog.Any("appendResult", appendResult), mlog.Err(err))
		return
	}
}

// produceErrorToPB keeps the WAL's not-submitted mark on the wire. The client
// treats an unmarked error after submission as a possibly persisted append.
func produceErrorToPB(err error) *streamingpb.StreamingError {
	se := status.AsStreamingError(err)
	return &streamingpb.StreamingError{
		Code:               se.Code,
		Cause:              se.Cause,
		AppendNotSubmitted: status.IsAppendNotSubmitted(err),
	}
}
