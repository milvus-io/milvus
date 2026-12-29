package adaptor

import (
	"context"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingnode/client/manager"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/adaptor/rate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/autowalimpls"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ wal.WAL = (*roWALAdaptorImpl)(nil)

type roWALAdaptorImpl struct {
	readQueries           *vchannel.ReplicaQueries
	readViews             *snview.SNQueryViewHandler
	follower              *replicaFollower
	writerTimeTickMu      sync.Mutex
	writerTimeTickTerm    int64
	writerPersisted       uint64
	writerConfirmed       uint64
	writerTimeTickChanged chan struct{}

	followMu          sync.Mutex
	stopFollow        context.CancelFunc
	followDone        chan struct{}
	closeOnce         sync.Once
	replicaOpener     *openerAdaptorImpl
	writerPersistence *replica.PersistenceAdmission
	replicaPublisher  *replica.Publisher
	replicaBuffer     *replica.Buffer
	queryMVCC         *mvcc.QueryMVCCManager
	replicaScanner    *scannerAdaptorImpl
	replicaReaderDone chan struct{}
	*rate.WALRateLimitComponent
	mlog.Binder

	lifetime        *typeutil.Lifetime
	availableCtx    context.Context
	availableCancel context.CancelFunc
	idAllocator     *typeutil.IDAllocator
	roWALImpls      walimpls.ROWALImpls
	scannerRegistry scannerRegistry
	scanners        *typeutil.ConcurrentMap[int64, wal.Scanner]
	cleanup         func()
	scanMetrics     *metricsutil.ScanMetrics
}

func (w *roWALAdaptorImpl) WALName() message.WALName {
	return w.roWALImpls.WALName()
}

// Channel returns the channel info of wal.
func (w *roWALAdaptorImpl) Channel() types.PChannelInfo {
	return w.roWALImpls.Channel()
}

// Metrics returns the metrics of the wal.
func (w *roWALAdaptorImpl) Metrics() types.WALMetrics {
	return types.ROWALMetrics{
		ChannelInfo: w.Channel(),
	}
}

func (w *roWALAdaptorImpl) GetLatestMVCCTimestamp(ctx context.Context, vchannel string) (uint64, error) {
	return 0, status.NewChannelFenced(w.Channel().Name)
}

func (w *roWALAdaptorImpl) GetReplicateCheckpoint() (*wal.ReplicateCheckpoint, error) {
	return nil, status.NewChannelFenced(w.Channel().Name)
}

func (w *roWALAdaptorImpl) GetSalvageCheckpoint() []*wal.ReplicateCheckpoint {
	return nil
}

// Append writes a record to the log.
func (w *roWALAdaptorImpl) Append(ctx context.Context, msg message.MutableMessage) (*wal.AppendResult, error) {
	return nil, status.NewChannelFenced(w.Channel().Name)
}

// Append a record to the log asynchronously.
func (w *roWALAdaptorImpl) AppendAsync(ctx context.Context, msg message.MutableMessage, cb func(*wal.AppendResult, error)) {
	cb(nil, status.NewChannelFenced(w.Channel().Name))
}

// Read returns a scanner for reading records from the wal.
func (w *roWALAdaptorImpl) Read(ctx context.Context, opts wal.ReadOption) (wal.Scanner, error) {
	if _, latest := opts.DeliverPolicy.GetPolicy().(*streamingpb.DeliverPolicy_Latest); latest {
		return nil, status.NewInvalidArgument("latest delivery policy is deprecated; use All, StartFrom or StartAfter")
	}
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("wal is on shutdown")
	}
	defer w.lifetime.Done()

	// Validate DeliverPolicy: if it's StartFrom or StartAfter, check that the message ID's WALName matches the current WAL name
	if mismatchWALNameErr := w.checkReadOptWALName(opts); mismatchWALNameErr != nil {
		return nil, mismatchWALNameErr
	}

	name, err := w.scannerRegistry.AllocateScannerName()
	if err != nil {
		return nil, err
	}
	// wrap the scanner with cleanup function.
	id := w.idAllocator.Allocate()
	s := newScannerAdaptor(
		name,
		w.roWALImpls,
		opts,
		w.scanMetrics.NewScannerMetrics(),
		func() { w.scanners.Remove(id) }, scannerConfig{})
	w.scanners.Insert(id, s)
	return s, nil
}

func (w *roWALAdaptorImpl) checkReadOptWALName(opts wal.ReadOption) error {
	if _, ok := w.roWALImpls.(*autowalimpls.WAL); ok {
		return nil
	}
	if opts.DeliverPolicy != nil {
		currentWALName := w.WALName()
		var msgID *commonpb.MessageID

		switch t := opts.DeliverPolicy.GetPolicy().(type) {
		case *streamingpb.DeliverPolicy_StartFrom:
			msgID = t.StartFrom
		case *streamingpb.DeliverPolicy_StartAfter:
			msgID = t.StartAfter
		}

		if msgID != nil {
			msgWALName := message.WALName(msgID.WALName)
			if msgWALName != currentWALName {
				w.Logger().Info(context.TODO(),
					"WAL name mismatch", mlog.String("msgIDWALName", msgWALName.String()), mlog.String("currentWALName", currentWALName.String()))
				return status.NewWALNameMismatchError(currentWALName.String(), msgWALName.String())
			}
		}
	}
	return nil
}

// IsAvailable returns whether the wal is available.
func (w *roWALAdaptorImpl) IsAvailable() bool {
	return w.availableCtx.Err() == nil
}

// Unavailable returns a channel that is closed when the WAL becomes unavailable.
func (w *roWALAdaptorImpl) Unavailable() <-chan struct{} {
	return w.availableCtx.Done()
}

// markUnavailable rejects new operations without closing the WAL from the
// failing background task. The owner remains responsible for closing it.
func (w *roWALAdaptorImpl) markUnavailable(err error) {
	w.Logger().Error(context.TODO(), "wal is unavailable because a background task failed", mlog.Err(err))
	w.availableCancel()
}

// Close overrides Scanner Close function.
func (w *roWALAdaptorImpl) Close() { w.closeOnce.Do(w.closeReader) }

func (w *roWALAdaptorImpl) closeReader() {
	// begin to close the wal.
	w.Logger().Info(context.TODO(), "wal begin to close...")
	w.lifetime.SetState(typeutil.LifetimeStateStopped)
	if w.readViews != nil || w.readQueries != nil {
		w.availableCancel()
		if w.readViews != nil {
			w.readViews.StopQueryAcquisition()
		}
	}
	cancelAvailable := w.forceCancelAfterGracefulTimeout()
	w.stopFollowing()
	w.lifetime.Wait()
	cancelAvailable()
	if w.readViews != nil {
		w.readViews.CloseForHandoff()
	}

	w.Logger().Info(context.TODO(), "wal begin to close scanners...")

	if w.replicaPublisher != nil {
		w.replicaPublisher.Close()
	}
	if w.replicaScanner != nil {
		w.replicaScanner.Close()
		<-w.replicaReaderDone
	}
	if w.readQueries != nil {
		w.readQueries.Close()
	}
	if w.replicaBuffer != nil {
		w.replicaBuffer.Close()
	}
	// close all wal instances.
	w.scanners.Range(func(id int64, s wal.Scanner) bool {
		s.Close()
		mlog.Info(context.TODO(), "close scanner by wal adaptor", mlog.Int64("id", id), mlog.Any("channel", w.Channel()))
		return true
	})

	w.Logger().Info(context.TODO(), "scanner close done, close inner wal...")
	w.roWALImpls.Close()

	w.Logger().Info(context.TODO(), "call wal cleanup function...")
	w.cleanup()
	w.Logger().Info(context.TODO(), "wal closed")

	// close all metrics.
	w.scanMetrics.Close()

	// close the rate limit component.
	w.WALRateLimitComponent.Close()
}

const walCloseGrace = 3 * time.Second

// forceCancelAfterGracefulTimeout schedules availableCancel after walCloseGrace
// and returns a cancel function that stops the timer and cancels immediately.
func (w *roWALAdaptorImpl) forceCancelAfterGracefulTimeout() func() {
	if w.availableCtx.Err() != nil {
		return func() {}
	}
	timer := time.AfterFunc(walCloseGrace, func() {
		// perform a force cancel to avoid resource leak.
		w.availableCancel()
	})
	return func() {
		timer.Stop()
		w.availableCancel()
	}
}

func (w *roWALAdaptorImpl) TransformLog() wal.TransformLogAccesser {
	return wal.NewTransformLogErrorAccesser(status.NewUnrecoverableError("transform subscriptions require a read-write WAL"))
}

func (w *roWALAdaptorImpl) startFollowing() {
	w.followMu.Lock()
	defer w.followMu.Unlock()
	if w.stopFollow != nil {
		return
	}
	w.readQueries.SetWriter(false)
	ctx, cancel := context.WithCancel(w.availableCtx)
	w.stopFollow = cancel
	w.followDone = make(chan struct{})
	go func() {
		defer close(w.followDone)
		// TODO: While the writer watch is disconnected, read the durable checkpoint
		// from the catalog to truncate the buffer. Test that a first Preparing
		// after truncation recovers both inserted rows and deletes.
		// Snapshot application precedes the single sender. Follow joins it
		// before the next snapshot, including reconnects within the same term.
		var nextFeedback time.Time
		resource.Resource().ReplicaClient().Follow(ctx, w.Channel(), manager.ReplicaWatchHandler{
			TimeTick:     w.observeWriterTimeTick,
			Disconnected: w.clearWriterTimeTick,
			Apply: func(ctx context.Context, term int64, state *streamingpb.WALReplicaState, snapshot bool) error {
				if snapshot {
					w.clearWriterTimeTick(term)
					nextFeedback = time.Now()
				}
				if cp := state.Checkpoint; cp != nil {
					id, err := message.UnmarshalMessageID(cp.MessageId)
					if err != nil {
						return err
					}
					w.replicaBuffer.TruncateWithID(cp.TimeTick, id)
				}
				return w.follower.apply(ctx, state, snapshot)
			},
			NextReport: func(ctx context.Context) (*streamingpb.WatchWALReplicaStateRequest, error) {
				return w.nextReplicaRequest(ctx, &nextFeedback)
			},
		})
	}()
}

// Check feedback once a second even when view or floor reports are continuous.
func (w *roWALAdaptorImpl) nextReplicaRequest(ctx context.Context, nextFeedback *time.Time) (*streamingpb.WatchWALReplicaStateRequest, error) {
	for ctx.Err() == nil {
		if !time.Now().Before(*nextFeedback) {
			*nextFeedback = time.Now().Add(time.Second)
			shards := w.readViews.TakeViewFeedback().Shards
			if len(shards) > 0 {
				report := &streamingpb.WALReplicaShardAccessReport{}
				for id, sample := range shards {
					report.ShardAccess = append(report.ShardAccess, &streamingpb.WALReplicaShardAccess{ReplicaId: id.ReplicaID, Vchannel: id.VChannel, RequestCount: sample.RequestCount})
				}
				return &streamingpb.WatchWALReplicaStateRequest{Request: &streamingpb.WatchWALReplicaStateRequest_ShardAccess{ShardAccess: report}}, nil
			}
		}
		wait, cancel := context.WithDeadline(ctx, *nextFeedback)
		req, err := w.follower.nextRequest(wait, w.replicaBuffer)
		cancel()
		if err == nil || ctx.Err() != nil {
			return req, err
		}
	}
	return nil, ctx.Err()
}

func (w *roWALAdaptorImpl) observeWriterTimeTick(term int64, msg *streamingpb.WALReplicaTimeTick) {
	w.writerTimeTickMu.Lock()
	defer w.writerTimeTickMu.Unlock()
	if term < w.writerTimeTickTerm {
		return
	}
	persisted, confirmed := msg.PersistedTimeTick, msg.ConfirmedTimeTick
	if term == w.writerTimeTickTerm {
		persisted = max(persisted, w.writerPersisted)
		confirmed = max(confirmed, w.writerConfirmed)
	}
	w.setWriterTimeTickLocked(term, persisted, confirmed)
}

func (w *roWALAdaptorImpl) clearWriterTimeTick(term int64) {
	w.writerTimeTickMu.Lock()
	defer w.writerTimeTickMu.Unlock()
	if term >= w.writerTimeTickTerm {
		w.setWriterTimeTickLocked(term, 0, 0)
	}
}

func (w *roWALAdaptorImpl) setWriterTimeTickLocked(term int64, persisted, confirmed uint64) {
	w.writerTimeTickTerm, w.writerPersisted, w.writerConfirmed = term, persisted, confirmed
	if w.writerTimeTickChanged != nil {
		close(w.writerTimeTickChanged)
	}
	w.writerTimeTickChanged = make(chan struct{})
}

func (w *roWALAdaptorImpl) stopFollowing() {
	w.followMu.Lock()
	defer w.followMu.Unlock()
	if w.stopFollow != nil {
		w.stopFollow()
		<-w.followDone
		w.stopFollow = nil
	}
}

// ReadRange uses the same ordered, transaction-assembling scanner as the
// replica. Preserve AlterWAL records for recovery instead of projecting them
// to the public subscription's TimeTick representation.
func (w *roWALAdaptorImpl) ReadRange(ctx context.Context, startID message.MessageID, after, through uint64, vchannel string) ([]message.ImmutableMessage, error) {
	if through <= after {
		return nil, nil
	}
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("wal is on shutdown")
	}
	defer w.lifetime.Done()
	name, err := w.scannerRegistry.AllocateScannerName()
	if err != nil {
		return nil, err
	}
	scanner := newScannerAdaptor(name, w.roWALImpls, wal.ReadOption{
		DeliverPolicy: options.DeliverPolicyStartFrom(startID), IgnorePauseConsumption: true,
	}, w.scanMetrics.NewScannerMetrics(), nil, scannerConfig{deliverWALControl: true, verifyStartPosition: true})
	defer scanner.Close()
	var result []message.ImmutableMessage
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-w.availableCtx.Done():
			return nil, w.availableCtx.Err()
		case msg, ok := <-scanner.Chan():
			if !ok {
				if err := scanner.Error(); err != nil {
					if errors.Is(err, walimpls.ErrReplayStartTruncated) {
						return nil, merr.WrapErrServiceUnavailableErr(err, "replica replay start position was truncated")
					}
					return nil, err
				}
				return nil, merr.WrapErrServiceUnavailable("replica replay ended before requested frontier")
			}
			tick := msg.TimeTick()
			if tick > after && tick <= through && (vchannel == "" || msg.VChannel() == "" || msg.VChannel() == vchannel) {
				result = append(result, msg)
			}
			if tick > through || (tick == through && message.IsTimeTickConfirmBarrier(msg) && msg.IsPersisted()) {
				return result, nil
			}
		}
	}
}
