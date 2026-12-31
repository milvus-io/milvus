package adaptor

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchantempstore"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var (
	_ switchableScanner = (*tailingScanner)(nil)
	_ switchableScanner = (*catchupScanner)(nil)
)

// newSwitchableScanner creates a new switchable scanner.
func newSwithableScanner(
	scannerName string,
	logger *mlog.Logger,
	innerWAL walimpls.ROWALImpls,
	writeAheadBuffer wab.ROWriteAheadBuffer,
	deliverPolicy options.DeliverPolicy,
	msgChan chan<- message.ImmutableMessage,
	startupBarrier *scannerStartupBarrier,
) switchableScanner {
	return &catchupScanner{
		switchableScannerImpl: switchableScannerImpl{
			scannerName:      scannerName,
			logger:           logger,
			innerWAL:         innerWAL,
			msgChan:          msgChan,
			writeAheadBuffer: writeAheadBuffer,
		},
		deliverPolicy:          deliverPolicy,
		exclusiveStartTimeTick: 0,
		startupBarrier:         startupBarrier,
	}
}

// switchableScanner is a scanner that can switch between Catchup and Tailing mode
type switchableScanner interface {
	// Execute make a scanner work at background.
	// When the scanner want to change the mode, it will return a new scanner with the new mode.
	// When error is returned, the scanner is canceled and unrecoverable forever.
	Do(ctx context.Context) (switchableScanner, error)
}

type switchableScannerImpl struct {
	scannerName      string
	logger           *mlog.Logger
	innerWAL         walimpls.ROWALImpls
	msgChan          chan<- message.ImmutableMessage
	writeAheadBuffer wab.ROWriteAheadBuffer
	loadWAB          func() *wabBinding
	unbindWAB        func(*wabBinding)
}

func (s *switchableScannerImpl) HandleMessage(ctx context.Context, msg message.ImmutableMessage) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case s.msgChan <- msg:
		return nil
	}
}

// oldVersionLastConfirmedTracker tracks recent message IDs to provide a delayed
// lastConfirmedMessageID for old version (v0) messages.
// Old version messages don't carry lastConfirmedMessageID, so we must synthesize one.
// Using the first-ever v0 message ID (as before) causes the scanner to restart from
// a very old WAL position when tailing→catchup fallback occurs, leading to long catchup
// times and search unavailability.
// Instead, we keep a sliding window and use the message ID from N messages ago,
// so that fallback only replays a bounded number of messages.
type oldVersionLastConfirmedTracker struct {
	window     []message.MessageID
	windowSize int
}

func newOldVersionLastConfirmedTracker(windowSize int) *oldVersionLastConfirmedTracker {
	if windowSize <= 0 {
		windowSize = 30
	}
	return &oldVersionLastConfirmedTracker{
		window:     make([]message.MessageID, 0, windowSize+1),
		windowSize: windowSize,
	}
}

// Track records a new message ID and returns the delayed lastConfirmedMessageID.
// It returns the message ID from windowSize messages ago, or the earliest recorded
// ID if fewer than windowSize messages have been tracked.
func (t *oldVersionLastConfirmedTracker) Track(msgID message.MessageID) message.MessageID {
	t.window = append(t.window, msgID)
	if len(t.window) > t.windowSize {
		confirmed := t.window[0]
		// Trim the oldest entry to prevent unbounded growth.
		t.window = t.window[1:]
		return confirmed
	}
	// Not enough messages yet, return the first one.
	return t.window[0]
}

// catchupScanner is a scanner that make a read at underlying wal, and try to catchup the writeahead buffer then switch to tailing mode.
type catchupScanner struct {
	startupBarrier *scannerStartupBarrier // only the initial catchup waits for startup
	switchableScannerImpl
	deliverPolicy                  options.DeliverPolicy
	verifyStartPosition            bool
	exclusiveStartTimeTick         uint64 // scanner should filter out the message that less than or equal to this time tick.
	oldVersionLastConfirmedTracker *oldVersionLastConfirmedTracker
	chunkAssembler                 message.ChunkAssembler
}

func (s *catchupScanner) Do(ctx context.Context) (switchableScanner, error) {
	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		scanner, err := s.createReaderWithBackoff(ctx, s.deliverPolicy)
		if err != nil {
			// Only the cancellation error will be returned, other error will keep backoff.
			return nil, err
		}
		s.chunkAssembler = message.ChunkAssembler{}
		s.oldVersionLastConfirmedTracker = nil
		switchedScanner, err := s.consumeWithScanner(ctx, scanner)
		if err != nil {
			if errors.IsAny(err, message.ErrCorruptedChunk, message.ErrCorruptedFrame, walimpls.ErrReplayStartTruncated) {
				return nil, err
			}
			s.logger.Warn(ctx, "scanner consuming was interrpurted with error, start a backoff", mlog.Err(err))
			continue
		}
		return switchedScanner, nil
	}
}

func (s *catchupScanner) consumeWithScanner(ctx context.Context, scanner walimpls.ScannerImpls) (switchableScanner, error) {
	defer scanner.Close()
	var expectedStartID message.MessageID
	if s.verifyStartPosition {
		if raw := s.deliverPolicy.GetStartFrom(); raw != nil {
			id, err := message.UnmarshalMessageID(raw)
			if err != nil {
				return nil, err
			}
			expectedStartID = id
		}
	}
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case msg, ok := <-scanner.Chan():
			if !ok {
				return nil, scanner.Error()
			}
			if expectedStartID != nil {
				if err := walimpls.VerifyStartPosition(ctx, s.innerWAL, expectedStartID, msg.MessageID()); err != nil {
					return nil, err
				}
				expectedStartID = nil
			}

			// The underlying durable WAL exposes physical records. Reassemble all
			// chunk versions here so every later stage sees exactly one complete
			// logical message. In particular, v0 conversion parses the body and
			// must never observe an individual payload slice.
			assembled, handled, err := s.chunkAssembler.Push(msg)
			if err != nil {
				return nil, err
			}
			if handled {
				if assembled == nil {
					continue
				}
				msg = assembled
			}

			if msg.Version() == message.VersionOld {
				if s.oldVersionLastConfirmedTracker == nil {
					windowSize := paramtable.Get().StreamingCfg.OldVersionLastConfirmedWindowSize.GetAsInt()
					s.oldVersionLastConfirmedTracker = newOldVersionLastConfirmedTracker(windowSize)
				}
				// Use a sliding-window tracker to provide a delayed lastConfirmedMessageID.
				// This ensures that when a tailing scanner falls back to catchup mode,
				// it only needs to replay a bounded number of recent messages instead of
				// the entire WAL from the very first v0 message.
				lastConfirmedMessageID := s.oldVersionLastConfirmedTracker.Track(msg.MessageID())
				var err error
				messageID := msg.MessageID()
				msg, err = newOldVersionImmutableMessage(ctx, s.innerWAL.Channel().Name, lastConfirmedMessageID, msg)
				if errors.Is(err, vchantempstore.ErrNotFound) {
					// Skip the message's vchannel is not found in the vchannel temp store.
					s.logger.Info(ctx, "skip the old version message because vchannel not found", mlog.Stringer("messageID", messageID))
					continue
				}
				if errors.IsAny(err, context.Canceled, context.DeadlineExceeded) {
					return nil, err
				}
				if err != nil {
					panic("unrechable: unexpected error found: " + err.Error())
				}
				if msg.MessageType() == message.MessageTypeTimeTick {
					// A raw v0 TimeTick has no message-type property, so Push cannot
					// recognize it as a cleanup barrier until conversion completes.
					s.chunkAssembler.AdvanceTimeTick(msg.TimeTick())
				}
			}

			if msg.TimeTick() <= s.exclusiveStartTimeTick {
				// we should filter out the message that less than or equal to this time tick to remove duplicate message
				// when we switch from tailing mode to catchup mode.
				continue
			}
			if shouldStartConsumeSpan(msg) {
				startConsumeSpanForMessage(ctx, msg)
			}
			if err := s.HandleMessage(ctx, msg); err != nil {
				return nil, err
			}
			if s.startupBarrier != nil {
				if s.startupBarrier.stopAtWALSwitch && message.IsWALSwitch(msg) &&
					message.WALName(message.MustAsImmutableAlterWALMessageV2(msg).Header().TargetWalName) != msg.WALName() {
					// RecoveryStorage observes this boundary before replacing the
					// physical leg. Never expose the old end's later probe barrier.
					<-ctx.Done()
					return nil, ctx.Err()
				}
				if !s.startupBarrier.matches(msg) {
					continue
				}
				// This WAB was seeded by exactly this barrier. Older barriers and
				// TimeTicks cannot switch sources before startup state is captured.
				ready := s.startupBarrier.resume
				binding := s.startupBarrier.liveSource
				s.startupBarrier = nil
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-ready:
				}
				if binding != nil {
					s.innerWAL, s.writeAheadBuffer = binding()
				}
			} else {
				if !message.IsTimeTickConfirmBarrier(msg) || !msg.IsPersisted() {
					continue
				}
				s.advanceReconnectPosition(msg)
				if msg.MessageType() == message.MessageTypeRecoveryBarrier {
					continue // Ordinary catchup switches only at a sync confirmation shared with WAB.
				}
			}
			wb := s.writeAheadBuffer
			var binding *wabBinding
			if wb == nil && s.loadWAB != nil {
				binding = s.loadWAB()
				if binding != nil {
					wb = binding.wb
				}
			}
			if wb == nil {
				continue
			}
			// Switch sources only after a confirmation boundary shared with WAB.
			// For dynamically bound replica WABs, use a non-blocking probe so a
			// lagging or fenced WAB cannot stall catchup or block WAB eviction.
			var reader *wab.WriteAheadBufferReader
			if binding != nil {
				reader, err = binding.wb.TryReadFromExclusiveTimeTick(msg.TimeTick())
			} else {
				reader, err = wb.ReadFromExclusiveTimeTick(ctx, msg.TimeTick())
			}
			if err == nil {
				startID := reconnectStartID(msg)
				fields := []mlog.Field{mlog.Uint64("timetick", msg.TimeTick())}
				fields = append(fields, messageIDLogFields(msg.MessageID(), startID)...)
				s.logger.Info(ctx, "scanner consuming was interrpted because catup done", fields...)
				return &tailingScanner{
					switchableScannerImpl: s.switchableScannerImpl,
					reader:                reader,
					activeBinding:         binding,
					lastConsumedMessage:   msg,
					lastReconnectID:       startID,
				}, nil
			}
			if binding != nil && errors.Is(err, wab.ErrClosed) && s.unbindWAB != nil {
				s.unbindWAB(binding)
			}
		}
	}
}

func reconnectStartID(barrier message.ImmutableMessage) message.MessageID {
	if barrier == nil {
		return nil
	}
	// A linked AlterWAL confirms the old leg through the target leg's anchor.
	start, err := message.WALSwitchStart(barrier)
	if err != nil || start == nil || start.WALName() == barrier.WALName() {
		return barrier.LastConfirmedMessageID()
	}
	return start
}

func (s *catchupScanner) advanceReconnectPosition(barrier message.ImmutableMessage) {
	if start := reconnectStartID(barrier); start != nil {
		s.deliverPolicy = options.DeliverPolicyStartFrom(start)
		s.exclusiveStartTimeTick = barrier.TimeTick()
	}
}

func (s *catchupScanner) createReaderWithBackoff(ctx context.Context, deliverPolicy options.DeliverPolicy) (walimpls.ScannerImpls, error) {
	backoffTimer := typeutil.NewBackoffTimer(typeutil.BackoffTimerConfig{
		Default: 5 * time.Second,
		Backoff: typeutil.BackoffConfig{
			InitialInterval: 100 * time.Millisecond,
			Multiplier:      2.0,
			MaxInterval:     5 * time.Second,
		},
	})
	backoffTimer.EnableBackoff()
	for {
		bufSize := paramtable.Get().StreamingCfg.WALReadAheadBufferLength.GetAsInt()
		if bufSize < 0 {
			bufSize = 0
		}
		innerScanner, err := s.innerWAL.Read(ctx, walimpls.ReadOption{
			Name:                s.scannerName,
			DeliverPolicy:       deliverPolicy,
			ReadAheadBufferSize: bufSize,
			VerifyStartPosition: s.verifyStartPosition,
		})
		if err == nil {
			return innerScanner, nil
		}
		if ctx.Err() != nil {
			// The scanner is closing, so stop the backoff.
			return nil, ctx.Err()
		}
		waker, nextInterval := backoffTimer.NextTimer()
		s.logger.Warn(ctx, "create underlying scanner for wal scanner, start a backoff",
			mlog.Duration("nextInterval", nextInterval),
			mlog.Err(err),
		)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-waker:
		}
	}
}

func messageIDLogFields(msgID, lastConfirmedID message.MessageID) []mlog.Field {
	fields := make([]mlog.Field, 0, 2)
	if msgID != nil {
		fields = append(fields, mlog.Stringer("messageID", msgID))
	}
	if lastConfirmedID != nil {
		fields = append(fields, mlog.Stringer("lastConfirmedMessageID", lastConfirmedID))
	}
	return fields
}

// tailingScanner is used to perform a tailing read from the writeaheadbuffer of wal.
type tailingScanner struct {
	switchableScannerImpl
	reader              *wab.WriteAheadBufferReader
	activeBinding       *wabBinding
	lastConsumedMessage message.ImmutableMessage
	lastReconnectID     message.MessageID
}

func (s *tailingScanner) Do(ctx context.Context) (switchableScanner, error) {
	readCtx := ctx
	if s.activeBinding != nil {
		var cancel context.CancelFunc
		readCtx, cancel = context.WithCancel(ctx)
		stop := context.AfterFunc(s.activeBinding.ctx, cancel)
		defer stop()
		defer cancel()
	}
	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var msg message.ImmutableMessage
		var err error
		if s.activeBinding != nil {
			// Next may serve a snapshot without checking its context. Do not drain
			// that snapshot after this binding has already been detached.
			err = s.activeBinding.ctx.Err()
		}
		if err == nil {
			msg, err = s.reader.Next(readCtx)
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		detached := s.activeBinding != nil && (errors.Is(err, wab.ErrClosed) || s.activeBinding.ctx.Err() != nil)
		if errors.Is(err, wab.ErrEvicted) || detached {
			reason := "tailing eviction"
			if detached {
				reason = "write-ahead buffer detached"
				if err == nil {
					err = s.activeBinding.ctx.Err()
				}
				if s.unbindWAB != nil {
					s.unbindWAB(s.activeBinding)
				}
			}
			startID := s.lastReconnectID
			if startID == nil {
				startID = reconnectStartID(s.lastConsumedMessage)
			}
			if startID == nil || s.lastConsumedMessage == nil {
				return nil, err
			}
			fields := []mlog.Field{
				mlog.String("reason", reason),
				mlog.Uint64("timetick", s.lastConsumedMessage.TimeTick()),
			}
			fields = append(fields, messageIDLogFields(s.lastConsumedMessage.MessageID(), startID)...)
			// The tailing read ended, switch into catchup mode.
			s.logger.Info(ctx, "scanner consuming was interrupted, switching to catchup", fields...)
			return &catchupScanner{
				switchableScannerImpl:  s.switchableScannerImpl,
				deliverPolicy:          options.DeliverPolicyStartFrom(startID),
				exclusiveStartTimeTick: s.lastConsumedMessage.TimeTick(),
			}, nil
		}
		if err != nil {
			return nil, err
		}
		// Do not start wal.catchup_consume or overwrite _tc in tailing mode.
		// WriteAheadBuffer readers share the same immutable message instance,
		// including its properties map, across all tailing consumers on this
		// pchannel. Mutating trace context here would race with other readers.
		if err := s.HandleMessage(ctx, tailingImmutableMesasge{msg}); err != nil {
			return nil, err
		}
		if msg.IsPersisted() && message.IsTimeTickConfirmBarrier(msg) {
			s.lastConsumedMessage = msg
			if id := reconnectStartID(msg); id != nil {
				s.lastReconnectID = id
			}
		}
	}
}

// getScannerModel returns the scanner model.
func getScannerModel(scanner switchableScanner) string {
	if _, ok := scanner.(*tailingScanner); ok {
		return metrics.WALScannerModelTailing
	}
	return metrics.WALScannerModelCatchup
}

type tailingImmutableMesasge struct {
	message.ImmutableMessage
}

// isTailingScanImmutableMessage check whether the message is a tailing message.
func isTailingScanImmutableMessage(msg message.ImmutableMessage) (message.ImmutableMessage, bool) {
	if msg, ok := msg.(tailingImmutableMesasge); ok {
		return msg.ImmutableMessage, true
	}
	return msg, false
}

func shouldStartConsumeSpan(msg message.ImmutableMessage) bool {
	if msg.TxnContext() == nil {
		return true
	}
	return msg.MessageType() == message.MessageTypeCommitTxn
}

func startConsumeSpanForMessage(ctx context.Context, msg message.ImmutableMessage) {
	ctx = message.ExtractTraceContext(ctx, msg)
	ctx, span := message.StartSpanForMessage(ctx, msg, message.SpanNameWALCatchupConsume)
	message.OverwriteTraceContext(ctx, msg)
	span.End()
}
