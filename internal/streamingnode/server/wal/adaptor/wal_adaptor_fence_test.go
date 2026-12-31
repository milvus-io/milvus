package adaptor

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	uberatomic "go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/adaptor/rate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	lockinterceptor "github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/lock"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/autowalimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const fenceTestTimeout = 5 * time.Second

func TestReplicaOrFlushAppendStopsOnWALCancellation(t *testing.T) {
	for _, replicated := range []bool{false, true} {
		t.Run(strconv.FormatBool(replicated), func(t *testing.T) {
			var persisted atomic.Int32
			var cancelWAL context.CancelFunc
			walImpls := newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
				persisted.Add(1)
				cancelWAL() // Recovery will determine the durable outcome.
				<-ctx.Done()
				return nil, ctx.Err()
			})
			w := newFenceTestWAL(t, autowalimpls.New(walImpls, nil))
			cancelWAL = w.availableCancel
			var msg message.MutableMessage
			if replicated {
				msg = message.CreateTestEmptyInsertMesage(1, nil).WithReplicateHeader(&message.ReplicateHeader{
					ClusterID: "source", VChannel: "v1", MessageID: walimplstest.NewTestMessageID(1), LastConfirmedMessageID: walimplstest.NewTestMessageID(0), TimeTick: 100,
				})
			} else {
				msg = message.NewFlushAllMessageBuilderV2().WithAllVChannel().WithUnreplicable().WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).MustBuildMutable()
			}
			msg.WithTimeTick(100).WithLastConfirmedUseMessageID()
			_, err := w.Append(context.Background(), msg)
			require.ErrorIs(t, err, context.Canceled)
			require.Error(t, w.availableCtx.Err())
			_, err = w.Append(context.Background(), message.CreateTestEmptyInsertMesage(1, nil))
			require.Error(t, err)
			require.EqualValues(t, 1, persisted.Load(), "an uncertain append must be recovered before any further write")
		})
	}
}

func TestSealHandoffWaitsForPhysicalAppend(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	w := newFenceTestWAL(t, newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
		close(entered)
		select {
		case <-release:
			return finishFenceTestAppend(ctx, 1), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}))
	w.writerCtx, w.cancelWriter = context.WithCancel(w.availableCtx)
	w.replicaPublisher = replica.NewPublisher(nil)
	appended := make(chan error, 1)
	go func() {
		_, err := w.Append(t.Context(), message.CreateTestEmptyInsertMesage(1, nil).WithTimeTick(1).WithLastConfirmedUseMessageID())
		appended <- err
	}()
	waitFenceTestSignal(t, entered)
	sealed := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), fenceTestTimeout)
	defer cancel()
	go func() { sealed <- w.SealHandoff(ctx) }()
	waitFenceTestSignal(t, w.writerCtx.Done())
	select {
	case err := <-sealed:
		t.Fatalf("Seal finished before physical append returned: %v", err)
	default:
	}
	close(release)
	require.NoError(t, waitFenceTestError(t, appended))
	require.NoError(t, waitFenceTestError(t, sealed))
}

func TestSealHandoffCancelsStalledPhysicalAppend(t *testing.T) {
	entered := make(chan struct{})
	w := newFenceTestWAL(t, newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
		close(entered)
		<-ctx.Done()
		return nil, ctx.Err()
	}))
	w.writerCtx, w.cancelWriter = context.WithCancel(w.availableCtx)
	w.replicaPublisher = replica.NewPublisher(nil)
	appended := make(chan error, 1)
	go func() {
		_, err := w.Append(t.Context(), message.CreateTestEmptyInsertMesage(1, nil).WithTimeTick(1).WithLastConfirmedUseMessageID())
		appended <- err
	}()
	waitFenceTestSignal(t, entered)
	ctx, cancel := context.WithTimeout(t.Context(), fenceTestTimeout)
	defer cancel()
	require.True(t, status.IsHandoffForced(w.SealHandoff(ctx)))
	require.ErrorIs(t, waitFenceTestError(t, appended), context.Canceled)
}

func TestOversizedAppendChunksBelowInterceptorChain(t *testing.T) {
	var persisted atomic.Int32
	walImpls := &chunkRetryTestWALImpls{firstTimeTickWALImpls: newFirstTimeTickWALImpls(
		func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			persisted.Add(1)
			return finishFenceTestAppend(ctx, 1), nil
		},
	)}
	observer := &countingAppendInterceptor{}
	w := newFenceTestWAL(t, walImpls, observer)

	const chunkBudget = paramtable.MinWALRecordBudget
	params := paramtable.Get()

	maxMessageSizeKey := params.PulsarCfg.MaxMessageSize.Key
	reserveSizeKey := params.PulsarCfg.MessageReserveSize.Key
	require.NoError(t, params.Save(maxMessageSizeKey, strconv.Itoa(testMinWALMessageSize)))
	require.NoError(t, params.Save(reserveSizeKey, strconv.Itoa(testMinWALMessageSize-chunkBudget)))
	t.Cleanup(func() {
		assert.NoError(t, params.Reset(reserveSizeKey))
		assert.NoError(t, params.Reset(maxMessageSizeKey))
	})

	msg := newOversizedTestInsertMessage(t, chunkBudget).
		WithTimeTick(100).
		WithLastConfirmedUseMessageID()
	_, err := w.Append(context.Background(), msg)
	require.NoError(t, err)
	assert.Equal(t, int32(1), observer.calls.Load())
	assert.Greater(t, persisted.Load(), int32(1))
}

// The WAL detaches an append from its caller: client cancellation must not
// reach the interceptor chain, while the WAL becoming unavailable, which WAL
// close and fence both end in, must cancel it. Waits inside the chain, such as
// a write waiting for partial-update row locks, rely on both halves to end only
// with the WAL.
func TestAppendContextEndsWithWALNotClient(t *testing.T) {
	gate := &contextTestGateInterceptor{entered: make(chan struct{})}
	walImpls := newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
		return finishFenceTestAppend(ctx, 1), nil
	})
	w := newFenceTestWAL(t, walImpls, gate)

	clientCtx, cancelClient := context.WithCancel(context.Background())
	appendErr := make(chan error, 1)
	go func() {
		_, err := w.Append(clientCtx, message.CreateTestEmptyInsertMesage(1, nil))
		appendErr <- err
	}()
	waitFenceTestSignal(t, gate.entered)
	cancelClient()
	select {
	case err := <-appendErr:
		t.Fatalf("client cancellation reached the interceptor chain: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	// Close and fence cancel availableCtx through forceCancelAfterGracefulTimeout.
	w.availableCancel()
	require.ErrorIs(t, waitFenceTestError(t, appendErr), context.Canceled)
}

type contextTestGateInterceptor struct {
	entered chan struct{}
}

func (i *contextTestGateInterceptor) DoAppend(
	ctx context.Context,
	msg message.MutableMessage,
	append interceptors.Append,
) (message.MessageID, error) {
	if msg.MessageType() != message.MessageTypeInsert {
		return append(ctx, msg)
	}
	close(i.entered)
	<-ctx.Done()
	return nil, ctx.Err()
}

func (i *contextTestGateInterceptor) Close() {}

type countingAppendInterceptor struct {
	calls atomic.Int32
}

func (i *countingAppendInterceptor) DoAppend(
	ctx context.Context,
	msg message.MutableMessage,
	append interceptors.Append,
) (message.MessageID, error) {
	i.calls.Add(1)
	return append(ctx, msg)
}

func (i *countingAppendInterceptor) Close() {}

type fenceTestGateInterceptor struct {
	insertEntered chan struct{}
	releaseInsert chan struct{}
	alterAppended chan struct{}
	releaseAlter  chan struct{}
}

func (i *fenceTestGateInterceptor) DoAppend(
	ctx context.Context,
	msg message.MutableMessage,
	append interceptors.Append,
) (message.MessageID, error) {
	switch msg.MessageType() {
	case message.MessageTypeInsert:
		close(i.insertEntered)
		<-i.releaseInsert
		return append(ctx, msg)
	case message.MessageTypeAlterWAL:
		messageID, err := append(ctx, msg)
		close(i.alterAppended)
		<-i.releaseAlter
		return messageID, err
	default:
		return append(ctx, msg)
	}
}

func (i *fenceTestGateInterceptor) Close() {}

func newFenceTestWAL(
	t *testing.T,
	walImpls walimpls.WALImpls,
	beforeLock ...interceptors.Interceptor,
) *walAdaptorImpl {
	t.Helper()
	paramtable.Init()
	resource.InitForTest(t)

	channel := walImpls.Channel()
	txnManager := txn.NewTxnManager(channel, nil)
	param := &interceptors.InterceptorBuildParam{
		ChannelInfo: channel,
		TxnManager:  txnManager,
	}
	lockInterceptor := lockinterceptor.NewInterceptorBuilder().Build(param)
	allInterceptors := append(append([]interceptors.Interceptor(nil), beforeLock...), lockInterceptor, plaintextCipherDecisionTestInterceptor{})
	chainedInterceptor := interceptors.NewChainedInterceptor(allInterceptors...)

	availableCtx, availableCancel := context.WithCancel(context.Background())
	rateLimitComponent := rate.NewWALRateLimitComponent(channel)
	roWAL := &roWALAdaptorImpl{
		WALRateLimitComponent: rateLimitComponent,
		lifetime:              typeutil.NewLifetime(),
		availableCtx:          availableCtx,
		availableCancel:       availableCancel,
		roWALImpls:            walImpls,
	}
	roWAL.SetLogger(mlog.With())

	writeMetrics := metricsutil.NewWriteMetrics(channel, walImpls.WALName())
	writeMetrics.SetLogger(roWAL.Logger())
	w := &walAdaptorImpl{
		roWALAdaptorImpl: roWAL,
		rwWALImpls:       walImpls,
		interceptorBuildResult: interceptorBuildResult{
			Interceptor:       chainedInterceptor,
			GracefulCloseFunc: func() {},
		},
		writeMetrics:      writeMetrics,
		isFenced:          uberatomic.NewBool(false),
		appendRateCounter: utility.NewAverageRateCounter(10 * time.Second),
	}

	t.Cleanup(func() {
		availableCancel()
		chainedInterceptor.Close()
		writeMetrics.Close()
		rateLimitComponent.Close()
		require.NoError(t, txnManager.GracefulClose(context.Background()))
	})
	return w
}

type plaintextCipherDecisionTestInterceptor struct{}

func (plaintextCipherDecisionTestInterceptor) DoAppend(
	ctx context.Context,
	msg message.MutableMessage,
	appendOp interceptors.Append,
) (message.MessageID, error) {
	if _, ok := utility.GetWALCipherDecision(ctx); !ok {
		ctx = utility.WithWALCipherPlaintext(ctx)
	}
	return appendOp(ctx, msg)
}

func (plaintextCipherDecisionTestInterceptor) Close() {}

func newFenceTestAlterWALMessage() message.MutableMessage {
	return message.NewAlterWALMessageBuilderV2().
		WithHeader(&message.AlterWALMessageHeader{TargetWalName: commonpb.WALName_WoodPecker}).
		WithBody(&message.AlterWALMessageBody{}).
		WithAllVChannel().
		MustBuildMutable().
		WithTimeTick(100).
		WithLastConfirmed(walimplstest.NewTestMessageID(0))
}

func finishFenceTestAppend(ctx context.Context, id int64) message.MessageID {
	messageID := walimplstest.NewTestMessageID(id)
	utility.ReplaceAppendResultTimeTick(ctx, uint64(id))
	utility.ReplaceAppendResultLastConfirmedMessageID(ctx, messageID)
	return messageID
}

func waitFenceTestSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(fenceTestTimeout):
		t.Fatal("timed out waiting for test signal")
	}
}

func waitFenceTestError(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(fenceTestTimeout):
		t.Fatal("timed out waiting for append result")
		return nil
	}
}

type unreadyTestInterceptor struct {
	readyCh chan struct{}
}

func (i *unreadyTestInterceptor) Ready() <-chan struct{} { return i.readyCh }

func (i *unreadyTestInterceptor) DoAppend(
	ctx context.Context,
	msg message.MutableMessage,
	append interceptors.Append,
) (message.MessageID, error) {
	return append(ctx, msg)
}

func (i *unreadyTestInterceptor) Close() {}

func TestWALAdaptorMarksPreDoAppendFailures(t *testing.T) {
	msg := message.CreateTestEmptyInsertMesage(1, nil)

	t.Run("shutdown before DoAppend", func(t *testing.T) {
		walImpls := newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			t.Fatal("unexpected physical append")
			return nil, nil
		})
		w := newFenceTestWAL(t, walImpls)
		w.lifetime.SetState(typeutil.LifetimeStateStopped)
		_, err := w.Append(context.Background(), msg)
		require.True(t, status.IsAppendNotSubmitted(err))
		require.True(t, status.AsStreamingError(err).IsOnShutdown())
	})

	t.Run("write admission sealed before DoAppend", func(t *testing.T) {
		walImpls := newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			t.Fatal("unexpected physical append")
			return nil, nil
		})
		w := newFenceTestWAL(t, walImpls)
		require.NoError(t, w.writeAdmission.DrainWithGrace(context.Background(), time.Second, func() {}))
		_, err := w.Append(context.Background(), msg)
		require.True(t, status.IsAppendNotSubmitted(err))
		require.True(t, status.AsStreamingError(err).IsFenced())
	})

	t.Run("fenced before DoAppend", func(t *testing.T) {
		walImpls := newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			t.Fatal("unexpected physical append")
			return nil, nil
		})
		w := newFenceTestWAL(t, walImpls)
		w.isFenced.Store(true)
		_, err := w.Append(context.Background(), msg)
		require.True(t, status.IsAppendNotSubmitted(err))
		require.True(t, status.AsStreamingError(err).IsFenced())
	})

	t.Run("canceled while waiting for interceptor ready", func(t *testing.T) {
		walImpls := newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			t.Fatal("unexpected physical append")
			return nil, nil
		})
		unready := &unreadyTestInterceptor{readyCh: make(chan struct{})}
		w := newFenceTestWAL(t, walImpls, unready)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := w.Append(ctx, msg)
		require.True(t, status.IsAppendNotSubmitted(err))
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("already canceled with ready interceptor", func(t *testing.T) {
		walImpls := newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			t.Fatal("unexpected physical append")
			return nil, nil
		})
		w := newFenceTestWAL(t, walImpls)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		for range 64 {
			_, err := w.Append(ctx, msg)
			require.True(t, status.IsAppendNotSubmitted(err))
			require.ErrorIs(t, err, context.Canceled)
		}
	})

	t.Run("wal shutdown while waiting for interceptor ready", func(t *testing.T) {
		walImpls := newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			t.Fatal("unexpected physical append")
			return nil, nil
		})
		unready := &unreadyTestInterceptor{readyCh: make(chan struct{})}
		w := newFenceTestWAL(t, walImpls, unready)
		w.availableCancel()
		_, err := w.Append(context.Background(), msg)
		require.True(t, status.IsAppendNotSubmitted(err))
		require.True(t, status.AsStreamingError(err).IsOnShutdown())
	})

	t.Run("fenced during DoAppend stays ambiguous", func(t *testing.T) {
		walImpls := newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			return nil, walimpls.ErrFenced
		})
		w := newFenceTestWAL(t, walImpls)
		_, err := w.Append(context.Background(), msg)
		require.False(t, status.IsAppendNotSubmitted(err))
		require.True(t, status.AsStreamingError(err).IsFenced())
	})
}

type d14GuardInterceptor struct {
	onInsertRelease func()
	deleteStarted   chan struct{}
	releaseDelete   chan struct{}
	deleteReturn    error
}

func (i *d14GuardInterceptor) DoAppend(
	ctx context.Context,
	msg message.MutableMessage,
	appendOp interceptors.Append,
) (message.MessageID, error) {
	switch msg.MessageType() {
	case message.MessageTypeInsert:
		defer func() {
			if i.onInsertRelease != nil {
				i.onInsertRelease()
			}
		}()
		return appendOp(ctx, msg)
	case message.MessageTypeDelete:
		close(i.deleteStarted)
		<-i.releaseDelete
		return nil, i.deleteReturn
	default:
		return appendOp(ctx, msg)
	}
}

func (i *d14GuardInterceptor) Close() {}

// Verifies D14's inDoubt elimination invariants:
//  1. ErrFenced and unexpected physical errors mark the WAL fenced/unavailable
//     BEFORE unwinding through lock's deferred release.
//  2. A woken 0-match Delete returning IgnoreOperation without entering physical
//     append is rewritten to ChannelFenced / OnShutdownError (never escaping as
//     a no-op success during the 3s fence grace window or markUnavailable race).
func TestPhysicalAppendFailureFencesBeforeReleaseAndBlocksIgnoredDelete(t *testing.T) {
	for _, tc := range []struct {
		name       string
		physErr    error
		wantFenced bool
	}{
		{"ErrFenced fences before release and rewrites IgnoreOperation", walimpls.ErrFenced, true},
		{"unexpected physical error marks unavailable before release and rewrites IgnoreOperation", errors.New("disk io"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sawFencedInRelease atomic.Bool
			var sawUnavailableInRelease atomic.Bool
			var w *walAdaptorImpl
			var guard *d14GuardInterceptor
			guard = &d14GuardInterceptor{
				deleteStarted: make(chan struct{}),
				releaseDelete: make(chan struct{}),
				deleteReturn:  status.NewIgnoreOperation("0-match delete"),
				onInsertRelease: func() {
					sawFencedInRelease.Store(w.isFenced.Load())
					sawUnavailableInRelease.Store(w.availableCtx.Err() != nil)
					close(guard.releaseDelete)
				},
			}
			var physCalls atomic.Int32
			walImpls := newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
				physCalls.Add(1)
				return nil, tc.physErr
			})
			w = newFenceTestWAL(t, walImpls, guard)

			delErrCh := make(chan error, 1)
			go func() {
				delMsg := message.NewDeleteMessageBuilderV1().
					WithVChannel("v0").
					WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).
					WithBody(&msgpb.DeleteRequest{}).
					MustBuildMutable()
				_, err := w.Append(context.Background(), delMsg)
				delErrCh <- err
			}()
			waitFenceTestSignal(t, guard.deleteStarted)

			insMsg := message.CreateTestEmptyInsertMesage(1, nil).WithTimeTick(10).WithLastConfirmedUseMessageID()
			_, insErr := w.Append(context.Background(), insMsg)
			require.Error(t, insErr)

			delErr := waitFenceTestError(t, delErrCh)
			require.Error(t, delErr)
			assert.False(t, status.AsStreamingError(delErr).IsIgnoredOperation(), "0-match Delete must never escape as IgnoreOperation after physical failure")
			if tc.wantFenced {
				assert.True(t, sawFencedInRelease.Load(), "isFenced must be set BEFORE release runs")
				assert.True(t, status.AsStreamingError(delErr).IsFenced())
			} else {
				assert.True(t, sawUnavailableInRelease.Load(), "availableCtx must be canceled BEFORE release runs")
				assert.True(t, status.AsStreamingError(delErr).IsOnShutdown())
			}
			assert.Equal(t, int32(1), physCalls.Load())
		})
	}
}

// Verifies that a woken Insert(ERROR) returning STREAMING_CODE_PRIMARY_KEY_DUPLICATE
// without entering the physical-append closure is rewritten to ChannelFenced /
// OnShutdownError when a prior physical append fenced or marked the WAL unavailable.
func TestPhysicalAppendFailureFencesBeforeReleaseAndRewritesPrimaryKeyDuplicate(t *testing.T) {
	for _, tc := range []struct {
		name       string
		physErr    error
		wantFenced bool
	}{
		{"ErrFenced rewrites PrimaryKeyDuplicate to ChannelFenced", walimpls.ErrFenced, true},
		{"unexpected physical error rewrites PrimaryKeyDuplicate to OnShutdownError", errors.New("disk io"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var w *walAdaptorImpl
			var guard *d14GuardInterceptor
			guard = &d14GuardInterceptor{
				deleteStarted: make(chan struct{}),
				releaseDelete: make(chan struct{}),
				deleteReturn:  status.NewPrimaryKeyDuplicate("duplicate primary key on vchannel v0: 1 conflicting row(s), first at batch offset 0"),
				onInsertRelease: func() {
					close(guard.releaseDelete)
				},
			}
			walImpls := newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
				return nil, tc.physErr
			})
			w = newFenceTestWAL(t, walImpls, guard)

			dupErrCh := make(chan error, 1)
			go func() {
				// Use Delete message type only to route through d14GuardInterceptor's
				// second-writer hook which returns PrimaryKeyDuplicate without entering physical append.
				msg := message.NewDeleteMessageBuilderV1().
					WithVChannel("v0").
					WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).
					WithBody(&msgpb.DeleteRequest{}).
					MustBuildMutable()
				_, err := w.Append(context.Background(), msg)
				dupErrCh <- err
			}()
			waitFenceTestSignal(t, guard.deleteStarted)

			insMsg := message.CreateTestEmptyInsertMesage(1, nil).WithTimeTick(10).WithLastConfirmedUseMessageID()
			_, insErr := w.Append(context.Background(), insMsg)
			require.Error(t, insErr)

			dupErr := waitFenceTestError(t, dupErrCh)
			require.Error(t, dupErr)
			assert.False(t, status.AsStreamingError(dupErr).IsPrimaryKeyDuplicate(),
				"PrimaryKeyDuplicate must never escape after physical failure")
			if tc.wantFenced {
				assert.True(t, status.AsStreamingError(dupErr).IsFenced())
			} else {
				assert.True(t, status.AsStreamingError(dupErr).IsOnShutdown())
			}
		})
	}
}
