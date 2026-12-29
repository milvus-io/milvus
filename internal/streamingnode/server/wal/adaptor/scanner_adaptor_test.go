package adaptor

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/mock_wab"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/timetick/mock_inspector"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mocks/streaming/mock_walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/helper"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestScannerAdaptorReadError(t *testing.T) {
	resource.InitForTest(t)

	sig1 := lifetime.NewSafeChan()
	sig2 := lifetime.NewSafeChan()
	backoffTime := atomic.NewInt32(0)

	operator := mock_inspector.NewMockTimeTickSyncOperator(t)
	operator.EXPECT().Channel().Return(types.PChannelInfo{})
	operator.EXPECT().Sync(mock.Anything, mock.Anything).Run(func(ctx context.Context, forcePersisted bool) {
		sig1.Close()
	})
	wb := mock_wab.NewMockROWriteAheadBuffer(t)
	operator.EXPECT().WriteAheadBuffer().Return(wb)
	resource.Resource().TimeTickInspector().RegisterSyncOperator(operator)

	err := errors.New("read error")
	l := mock_walimpls.NewMockWALImpls(t)
	l.EXPECT().Read(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ walimpls.ReadOption) (walimpls.ScannerImpls, error) {
		if backoffTime.Inc() > 1 {
			sig2.Close()
		}
		return nil, err
	})
	l.EXPECT().Channel().Return(types.PChannelInfo{})

	s := newScannerAdaptor("scanner", l,
		wal.ReadOption{
			VChannel:      "test",
			DeliverPolicy: options.DeliverPolicyAll(),
			MessageFilter: nil,
		},
		metricsutil.NewScanMetrics(types.PChannelInfo{}).NewScannerMetrics(),
		func() {}, false)
	// wait for timetick inspector first round
	<-sig1.CloseCh()
	// wait for scanner backoff 2 rounds
	<-sig2.CloseCh()
	s.Close()
	<-s.Chan()
	<-s.Done()
	assert.NoError(t, s.Error())
}

func TestPauseConsumption(t *testing.T) {
	configKey := paramtable.Get().StreamingCfg.WALScannerPauseConsumption.Key
	paramtable.Get().Save(configKey, "true")
	defer paramtable.Get().Reset(configKey)

	scanner := &scannerAdaptorImpl{
		logger: mlog.With(),
		readOption: wal.ReadOption{
			IgnorePauseConsumption: false,
		},
		filterFunc:    func(message.ImmutableMessage) bool { return true },
		reorderBuffer: utility.NewReOrderBuffer(),
		pendingQueue:  utility.NewPendingQueue(),
		cleanup:       func() {},
		ScannerHelper: helper.NewScannerHelper("test"),
		metrics:       metricsutil.NewScanMetrics(types.PChannelInfo{}).NewScannerMetrics(),
	}

	done := make(chan struct{})

	go func() {
		scanner.waitUntilStartConsumption()
		close(done)
	}()

	// Wait a bit then set the param to false
	time.Sleep(50 * time.Millisecond)

	paramtable.Get().Save(configKey, "false")
	// Manually trigger event dispatch since Save() doesn't dispatch events
	paramtable.GetBaseTable().Manager().OnEvent(&config.Event{
		Key:         configKey,
		Value:       "false",
		EventType:   config.UpdateType,
		EventSource: "test",
	})

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("wait until start consumption timeout")
	}
}

func TestScannerAdaptorCatchupDelivery(t *testing.T) {
	resource.InitForTest(t)
	defer resource.Resource().TimeTickInspector().Close()
	for _, tc := range []struct {
		name                        string
		failures                    int
		duplicate, legacy, recovery bool
	}{
		{name: "read_only_reconnect", failures: 2},
		{name: "physical_retry", duplicate: true},
		{name: "legacy_split_inserts", legacy: true},
		{name: "recovery_reconnect_with_physical_retry", failures: 2, duplicate: true, recovery: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := newRecoveryTestWAL(t)
			// The test WAL allocates IDs starting at zero. Start the subscription at ID 1.
			persistRecoveryTestMessage(t, log, timetick.NewTimeTickMsg(90, nil, 0, true))
			first := persistRecoveryTestMessage(t, log, timetick.NewTimeTickMsg(100, nil, 0, true))
			insert := func(ts uint64) message.ImmutableMessage {
				msg := message.NewInsertMessageBuilderV1().WithVChannel("v1").
					WithHeader(&message.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).
					MustBuildMutable().WithTimeTick(ts).WithLastConfirmed(first.MessageID())
				return persistRecoveryTestMessage(t, log, msg)
			}
			legacyInsert := func(rowID int64) message.ImmutableMessage {
				data, err := proto.Marshal(&msgpb.InsertRequest{
					Base:      &commonpb.MsgBase{MsgType: commonpb.MsgType_Insert, Timestamp: 110},
					ShardName: "v1", Timestamps: []uint64{110}, RowIDs: []int64{rowID}, NumRows: 1,
				})
				require.NoError(t, err)
				return persistRecoveryTestMessage(t, log, message.NewMutableMessageBeforeAppend(data, map[string]string{}))
			}
			var original, successful message.ImmutableMessage
			if tc.legacy {
				original = legacyInsert(1)
				legacyInsert(2)
			} else {
				original = insert(110)
				successful = original
				if tc.duplicate {
					successful = insert(110)
				}
			}
			// StartFrom is inclusive. Both reopens replay the original insert and its confirmation.
			confirmed := persistRecoveryTestMessage(t, log, timetick.NewTimeTickMsg(120, original.MessageID(), 0, true))
			next := insert(130)
			last := persistRecoveryTestMessage(t, log, timetick.NewTimeTickMsg(140, next.MessageID(), 0, true))

			reader := &firstTimeTickWALImpls{channel: log.Channel()}
			reader.channel.AccessMode = types.AccessModeRO
			var starts []string
			defer mockey.Mock((*firstTimeTickWALImpls).Read).To(func(ctx context.Context, opt walimpls.ReadOption) (walimpls.ScannerImpls, error) {
				starts = append(starts, opt.DeliverPolicy.GetStartFrom().GetId())
				scanner, err := log.Read(ctx, opt)
				if err != nil || len(starts) > tc.failures {
					return scanner, err
				}
				return interruptAfter(ctx, scanner, confirmed.MessageID())
			}).Build().UnPatch()

			scan := metricsutil.NewScanMetrics(reader.Channel())
			defer scan.Close()
			var scanner *scannerAdaptorImpl
			if tc.recovery {
				scanner = newRecoveryScannerAdaptor(reader, first.MessageID(), scan.NewScannerMetrics())
			} else {
				scanner = newScannerAdaptor(t.Name(), reader, wal.ReadOption{
					DeliverPolicy: options.DeliverPolicyStartFrom(first.MessageID()),
				}, scan.NewScannerMetrics(), nil, false)
			}
			defer scanner.Close()
			var ids []string
			var ticks []uint64
			timeout := time.After(5 * time.Second)
		readLoop:
			for {
				select {
				case msg, ok := <-scanner.Chan():
					require.True(t, ok)
					ids = append(ids, msg.MessageID().Marshal())
					ticks = append(ticks, msg.TimeTick())
					if tc.legacy && msg.TimeTick() == 110 {
						require.Equal(t, message.VersionOld, msg.Version())
					}
					if msg.MessageID().EQ(last.MessageID()) {
						break readLoop
					}
				case <-timeout:
					t.Fatalf("timed out waiting for final TimeTick, received IDs %v", ids)
				}
			}
			require.NoError(t, scanner.Close())
			require.Len(t, starts, tc.failures+1)
			require.Equal(t, "1", starts[0])
			for _, start := range starts[1:] {
				require.Equal(t, original.MessageID().Marshal(), start)
			}
			if tc.legacy {
				require.Equal(t, []uint64{100, 110, 110, 120, 130, 140}, ticks)
				require.ElementsMatch(t, []string{"2", "3"}, ids[1:3])
			} else {
				require.Equal(t, []uint64{100, 110, 120, 130, 140}, ticks)
				require.Equal(t, []string{"1", successful.MessageID().Marshal(), confirmed.MessageID().Marshal(), next.MessageID().Marshal(), last.MessageID().Marshal()}, ids)
			}
			drops := metrics.WALIdempotencyReaderDedupDropTotal.WithLabelValues(paramtable.GetStringNodeID(), reader.Channel().Name, metrics.WALScannerModelCatchup)
			if tc.duplicate {
				require.Equal(t, float64(1), testutil.ToFloat64(drops))
			} else {
				require.Zero(t, testutil.ToFloat64(drops))
			}
		})
	}
}

func TestScannerAdaptorDumpMessagesResumeAfterPhysicalRetry(t *testing.T) {
	resource.InitForTest(t)
	defer resource.Resource().TimeTickInspector().Close()
	log := newRecoveryTestWAL(t)
	start := persistRecoveryTestMessage(t, log, timetick.NewTimeTickMsg(100, nil, 0, true))
	insert := func(tt uint64) message.ImmutableMessage {
		return persistRecoveryTestMessage(t, log, message.NewInsertMessageBuilderV1().WithVChannel("v1").
			WithHeader(&message.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).
			MustBuildMutable().WithTimeTick(tt).WithLastConfirmed(start.MessageID()))
	}
	insert(110) // X1 persisted, but its acknowledgment was lost.
	x2 := insert(110)
	confirmed := persistRecoveryTestMessage(t, log, timetick.NewTimeTickMsg(120, x2.MessageID(), 0, true))

	// Only the acknowledged retry reaches the live reader.
	buf := wab.NewWriteAheadBuffer(log.Channel().Name, mlog.With(), 1<<20, time.Minute, start)
	defer buf.Close()
	buf.Append([]message.ImmutableMessage{x2}, confirmed)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reader, err := buf.ReadFromExclusiveTimeTick(ctx, start.TimeTick())
	require.NoError(t, err)
	checkpoint, err := reader.Next(ctx)
	require.NoError(t, err)
	require.True(t, checkpoint.MessageID().EQ(x2.MessageID()))

	y := insert(130)
	persistRecoveryTestMessage(t, log, timetick.NewTimeTickMsg(140, y.MessageID(), 0, true))
	// Strict DumpMessages resume reads inclusively from LastConfirmedMessageID,
	// skips internal ticks and continues after the exact saved physical ID.
	scan := metricsutil.NewScanMetrics(log.Channel())
	defer scan.Close()
	scanner := newRecoveryScannerAdaptor(log, checkpoint.LastConfirmedMessageID(), scan.NewScannerMetrics())
	defer scanner.Close()
	requireScannerTimeTicks(t, scanner, 100)
	nextID := func() message.MessageID {
		t.Helper()
		select {
		case msg, ok := <-scanner.Chan():
			require.True(t, ok)
			require.Equal(t, message.MessageTypeInsert, msg.MessageType())
			return msg.MessageID()
		case <-ctx.Done():
			t.Fatal("timed out waiting for insert")
			return nil
		}
	}
	require.Equal(t, checkpoint.MessageID(), nextID())
	requireScannerTimeTicks(t, scanner, 120)
	require.Equal(t, y.MessageID(), nextID())
}

// interruptAfter returns the real WAL prefix through end, followed by a read error.
func interruptAfter(ctx context.Context, scanner walimpls.ScannerImpls, end message.MessageID) (walimpls.ScannerImpls, error) {
	defer scanner.Close()
	var prefix []message.ImmutableMessage
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case msg, ok := <-scanner.Chan():
			if !ok {
				return nil, scanner.Error()
			}
			prefix = append(prefix, msg)
			if msg.MessageID().EQ(end) {
				return newInterruptedScanner(prefix...), nil
			}
		}
	}
}

func TestScannerAdaptorTailingDedupAtWatermark(t *testing.T) {
	scan := metricsutil.NewScanMetrics(types.PChannelInfo{Name: t.Name()})
	defer scan.Close()
	s := &scannerAdaptorImpl{
		ScannerHelper:   helper.NewScannerHelper(t.Name()),
		logger:          mlog.With(),
		readOption:      wal.ReadOption{VChannel: "v1"},
		metrics:         scan.NewScannerMetrics(),
		reorderBuffer:   utility.NewReOrderBuffer(),
		readRateCounter: utility.NewAverageRateCounter(time.Second),
	}
	defer s.metrics.Close()
	s.reorderBuffer.PopUtilTimeTick(110)
	push := func(vchannel string, tt uint64) {
		msg := message.NewInsertMessageBuilderV1().WithVChannel(vchannel).
			WithHeader(&message.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).
			MustBuildMutable().WithTimeTick(tt).WithLastConfirmedUseMessageID().
			IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
		s.handleUpstream(tailingImmutableMesasge{msg})
	}
	push("other", 110)
	push("v1", 110)
	push("v1", 109)
	require.Zero(t, s.reorderBuffer.Len())
	node := paramtable.GetStringNodeID()
	drops := metrics.WALIdempotencyReaderDedupDropTotal.WithLabelValues(node, t.Name(), metrics.WALScannerModelTailing)
	violations := metrics.WALScanTimeTickViolationMessageTotal.WithLabelValues(node, t.Name(), message.MessageTypeInsert.String(), metrics.WALScannerModelTailing)
	require.Equal(t, float64(1), testutil.ToFloat64(drops))
	require.Equal(t, float64(1), testutil.ToFloat64(violations))
}

func TestScannerAdaptorReconnectStartAfter(t *testing.T) {
	resource.InitForTest(t)
	defer resource.Resource().TimeTickInspector().Close()
	log := newRecoveryTestWAL(t)
	id := walimplstest.NewTestMessageID
	// Seed IDs 0 through 9. ID 10 is excluded by the subscription even though
	// its timestamp is above the first confirmation at ID 11.
	for ts := uint64(91); ts <= 100; ts++ {
		persistRecoveryTestMessage(t, log, timetick.NewTimeTickMsg(ts, nil, 0, true))
	}
	excluded := persistRecoveryTestMessage(t, log, message.NewInsertMessageBuilderV1().WithVChannel("v1").
		WithHeader(&message.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).
		MustBuildMutable().WithTimeTick(130).WithLastConfirmed(id(9)))
	require.Equal(t, id(10), excluded.MessageID())
	for i, ts := range []uint64{120, 140, 160, 180} {
		persistRecoveryTestMessage(t, log, timetick.NewTimeTickMsg(ts, id(9+int64(i)), 0, true))
	}

	reader := &firstTimeTickWALImpls{channel: log.Channel()}
	reader.channel.AccessMode = types.AccessModeRO
	var policies []options.DeliverPolicy
	defer mockey.Mock((*firstTimeTickWALImpls).Read).To(func(ctx context.Context, opt walimpls.ReadOption) (walimpls.ScannerImpls, error) {
		policies = append(policies, proto.Clone(opt.DeliverPolicy).(options.DeliverPolicy))
		scanner, err := log.Read(ctx, opt)
		if err != nil || len(policies) > 3 {
			return scanner, err
		}
		// Reopen after each of IDs 11, 12 and 13, with LCMIDs 9, 10 and 11.
		return interruptAfter(ctx, scanner, id(10+int64(len(policies))))
	}).Build().UnPatch()

	scan := metricsutil.NewScanMetrics(reader.Channel())
	defer scan.Close()
	after := options.DeliverPolicyStartAfter(id(10))
	scanner := newScannerAdaptor(t.Name(), reader, wal.ReadOption{DeliverPolicy: after}, scan.NewScannerMetrics(), nil, false)
	defer scanner.Close()
	requireScannerTimeTicks(t, scanner, 120, 140, 160, 180)
	require.NoError(t, scanner.Close())
	want := []options.DeliverPolicy{after, after, after, options.DeliverPolicyStartFrom(id(11))}
	require.Len(t, policies, len(want))
	for i, policy := range policies {
		require.True(t, proto.Equal(want[i], policy), "read %d: expected %v, got %v", i, want[i], policy)
	}
}

func TestScannerAdaptorContinuousCatchupViolation(t *testing.T) {
	resource.InitForTest(t)
	defer resource.Resource().TimeTickInspector().Close()
	log := newRecoveryTestWAL(t)
	first := persistRecoveryTestMessage(t, log, timetick.NewTimeTickMsg(120, nil, 0, true))
	persistRecoveryTestMessage(t, log, message.NewInsertMessageBuilderV1().WithVChannel("v1").
		WithHeader(&message.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).
		MustBuildMutable().WithTimeTick(110).WithLastConfirmed(first.MessageID()))
	persistRecoveryTestMessage(t, log, timetick.NewTimeTickMsg(140, first.MessageID(), 0, true))

	scan := metricsutil.NewScanMetrics(log.Channel())
	defer scan.Close()
	scanner := newRecoveryScannerAdaptor(log, first.MessageID(), scan.NewScannerMetrics())
	defer scanner.Close()
	requireScannerTimeTicks(t, scanner, 120, 140)
	violations := metrics.WALScanTimeTickViolationMessageTotal.WithLabelValues(
		paramtable.GetStringNodeID(), log.Channel().Name, message.MessageTypeInsert.String(), metrics.WALScannerModelCatchup)
	require.Equal(t, float64(1), testutil.ToFloat64(violations))
}

func requireScannerTimeTicks(t *testing.T, scanner *scannerAdaptorImpl, ticks ...uint64) {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for _, tt := range ticks {
		select {
		case msg, ok := <-scanner.Chan():
			require.True(t, ok)
			require.Equal(t, message.MessageTypeTimeTick, msg.MessageType(), "unexpected message ID %s", msg.MessageID())
			require.Equal(t, tt, msg.TimeTick())
		case <-timeout:
			t.Fatalf("timed out waiting for TimeTick %d", tt)
		}
	}
}
