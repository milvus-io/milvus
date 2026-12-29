package adaptor

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/mock_wab"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/timetick/mock_inspector"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mocks/streaming/mock_walimpls"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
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
		func() {}, scannerConfig{})
	// wait for timetick inspector first round
	<-sig1.CloseCh()
	// wait for scanner backoff 2 rounds
	<-sig2.CloseCh()
	s.Close()
	<-s.Chan()
	<-s.Done()
	assert.NoError(t, s.Error())
}

func TestScannerAdaptorStopsOnCorruptedChunk(t *testing.T) {
	resource.InitForTest(t)

	corrupted := message.NewMutableMessageBeforeAppend([]byte("broken"), map[string]string{
		"_t":  "x",
		"_tt": "!",
		"_ci": "0",
		"_ct": "2",
		"_v":  message.VersionV1.String(),
	}).IntoImmutableMessage(walimplstest.NewTestMessageID(1))
	upstream := make(chan message.ImmutableMessage, 1)
	upstream <- corrupted

	innerScanner := mock_walimpls.NewMockScannerImpls(t)
	innerScanner.EXPECT().Chan().Return(upstream)
	innerScanner.EXPECT().Close().Return(nil).Once()

	l := mock_walimpls.NewMockWALImpls(t)
	l.EXPECT().Channel().Return(types.PChannelInfo{AccessMode: types.AccessModeRO})
	l.EXPECT().Read(mock.Anything, mock.Anything).Return(innerScanner, nil).Once()

	s := newScannerAdaptor("scanner", l,
		wal.ReadOption{DeliverPolicy: options.DeliverPolicyStartFrom(walimplstest.NewTestMessageID(0)), IgnorePauseConsumption: true},
		metricsutil.NewScanMetrics(types.PChannelInfo{}).NewScannerMetrics(), func() {}, scannerConfig{})

	t.Cleanup(func() { _ = s.Close() })

	select {
	case <-s.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("scanner did not stop after corrupted chunk")
	}
	require.ErrorIs(t, s.Error(), message.ErrCorruptedChunk)
	_, ok := <-s.Chan()
	assert.False(t, ok)
	require.ErrorIs(t, s.Close(), message.ErrCorruptedChunk)
}

func TestCatchupScannerDeliversOnlyReassembledLogicalMessages(t *testing.T) {
	resource.InitForTest(t)

	messageID := walimplstest.NewTestMessageID(1)
	logical := message.CreateTestEmptyInsertMesage(1, nil).
		WithTimeTick(100).
		WithLastConfirmed(messageID)
	payload := logical.IntoMessageProto().GetPayload()
	chunks := message.SplitIntoChunks(logical, (len(payload)+1)/2)
	require.Len(t, chunks, 2)

	physical := make([]message.ImmutableMessage, 0, len(chunks))
	for i, chunk := range chunks {
		physical = append(physical, chunk.IntoImmutableMessage(walimplstest.NewTestMessageID(int64(i+1))))
	}
	captured := runTraceTestCatchupScanner(t, physical...)
	require.Len(t, captured, 1)
	assert.Equal(t, payload, captured[0].IntoImmutableMessageProto().GetPayload())
	assert.False(t, message.IsChunkedPayload(captured[0]))
}

func TestScannerAdaptorWaitsForTimeTickOperator(t *testing.T) {
	resource.InitForTest(t)

	pchannel := types.PChannelInfo{Name: "test-pchannel", AccessMode: types.AccessModeRW}
	l := mock_walimpls.NewMockWALImpls(t)
	l.EXPECT().Channel().Return(pchannel)
	scanner := &scannerAdaptorImpl{
		logger:        mlog.With(),
		innerWAL:      l,
		ScannerHelper: helper.NewScannerHelper("test"),
	}

	done := make(chan wab.ROWriteAheadBuffer, 1)
	go func() {
		wb, err := scanner.waitWriteAheadBuffer()
		assert.NoError(t, err)
		done <- wb
	}()

	select {
	case <-done:
		t.Fatal("write ahead buffer should wait until timetick operator is registered")
	case <-time.After(50 * time.Millisecond):
	}

	wb := mock_wab.NewMockROWriteAheadBuffer(t)
	operator := mock_inspector.NewMockTimeTickSyncOperator(t)
	operator.EXPECT().Channel().Return(pchannel)
	operator.EXPECT().WriteAheadBuffer().Return(wb)
	operator.EXPECT().Sync(mock.Anything, mock.Anything).Maybe()
	resource.Resource().TimeTickInspector().RegisterSyncOperator(operator)
	defer resource.Resource().TimeTickInspector().UnregisterSyncOperator(operator)

	select {
	case got := <-done:
		assert.Equal(t, wb, got)
	case <-time.After(time.Second):
		t.Fatal("wait write ahead buffer timeout")
	}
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

func TestRecoveryBarrierConfirmsBufferedMessages(t *testing.T) {
	scanner := &scannerAdaptorImpl{
		logger: mlog.With(),
		readOption: wal.ReadOption{
			IgnorePauseConsumption: true,
		},
		filterFunc:    func(message.ImmutableMessage) bool { return true },
		reorderBuffer: utility.NewReOrderBuffer(),
		pendingQueue:  utility.NewPendingQueue(),
		txnBuffer:     utility.NewTxnBuffer(mlog.With(), metricsutil.NewScanMetrics(types.PChannelInfo{}).NewScannerMetrics()),
		cleanup:       func() {},
		ScannerHelper: helper.NewScannerHelper("test"),
		metrics:       metricsutil.NewScanMetrics(types.PChannelInfo{}).NewScannerMetrics(),
	}
	msg := newScannerTestMessage(t, 10, "v1", message.MessageTypeInsert, true)
	barrier := newScannerTestMessage(t, 20, "", message.MessageTypeRecoveryBarrier, true)

	scanner.handleUpstream(msg)
	assert.Equal(t, 1, scanner.reorderBuffer.Len())
	assert.Equal(t, 0, scanner.pendingQueue.Len())

	scanner.handleUpstream(barrier)

	assert.Equal(t, 0, scanner.reorderBuffer.Len())
	assert.Equal(t, 2, scanner.pendingQueue.Len())
	assert.Equal(t, msg, scanner.pendingQueue.Next())
	scanner.pendingQueue.UnsafeAdvance()
	assert.Equal(t, barrier, scanner.pendingQueue.Next())
}

func TestTimeTickPreservesLegacyDeliverySemantics(t *testing.T) {
	scanner := &scannerAdaptorImpl{
		logger: mlog.With(),
		readOption: wal.ReadOption{
			IgnorePauseConsumption: true,
		},
		filterFunc:    func(message.ImmutableMessage) bool { return true },
		reorderBuffer: utility.NewReOrderBuffer(),
		pendingQueue:  utility.NewPendingQueue(),
		txnBuffer:     utility.NewTxnBuffer(mlog.With(), metricsutil.NewScanMetrics(types.PChannelInfo{}).NewScannerMetrics()),
		cleanup:       func() {},
		ScannerHelper: helper.NewScannerHelper("test"),
		metrics:       metricsutil.NewScanMetrics(types.PChannelInfo{}).NewScannerMetrics(),
	}
	msg := newScannerTestMessage(t, 10, "v1", message.MessageTypeInsert, true)
	timeTick := newScannerTestMessage(t, 20, "", message.MessageTypeTimeTick, true)

	scanner.handleUpstream(msg)
	scanner.handleUpstream(timeTick)

	assert.Equal(t, 0, scanner.reorderBuffer.Len())
	assert.Equal(t, 2, scanner.pendingQueue.Len())
	assert.Equal(t, msg, scanner.pendingQueue.Next())
	scanner.pendingQueue.UnsafeAdvance()
	assert.Equal(t, timeTick, scanner.pendingQueue.Next())

	scanner.pendingQueue.UnsafeAdvance()
	// A volatile TimeTick after data is redundant for legacy consumers.
	scanner.handleUpstream(newScannerTestMessage(t, 25, "v1", message.MessageTypeInsert, true))
	scanner.handleUpstream(newScannerTestMessage(t, 26, "", message.MessageTypeTimeTick, false))
	assert.Equal(t, 1, scanner.pendingQueue.Len())
	assert.Equal(t, message.MessageTypeInsert, scanner.pendingQueue.Next().MessageType())
	scanner.pendingQueue.UnsafeAdvance()
	nonPersistedTimeTick := newScannerTestMessage(t, 30, "", message.MessageTypeTimeTick, false)
	scanner.handleUpstream(nonPersistedTimeTick)
	assert.Equal(t, 1, scanner.pendingQueue.Len())
	assert.Equal(t, nonPersistedTimeTick, scanner.pendingQueue.Next())
}

func newScannerTestMessage(
	t *testing.T,
	timetick uint64,
	vchannel string,
	msgType message.MessageType,
	persisted bool,
) message.ImmutableMessage {
	t.Helper()
	var msg message.MutableMessage
	switch msgType {
	case message.MessageTypeInsert:
		msg = message.NewInsertMessageBuilderV1().WithVChannel(vchannel).
			WithHeader(&message.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).MustBuildMutable()
	case message.MessageTypeRecoveryBarrier:
		msg = message.NewRecoveryBarrierMessageBuilderV2().WithAllVChannel().
			WithHeader(&message.RecoveryBarrierMessageHeader{}).
			WithBody(&message.RecoveryBarrierMessageBody{}).MustBuildMutable()
	case message.MessageTypeTimeTick:
		builder := message.NewTimeTickMessageBuilderV1().WithAllVChannel().
			WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{})
		if !persisted {
			builder.WithNotPersisted()
		}
		msg = builder.MustBuildMutable()
	default:
		t.Fatalf("unsupported test message type: %s", msgType)
	}
	return msg.WithTimeTick(timetick).WithLastConfirmedUseMessageID().
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(timetick)))
}

func TestMVCCBarrierConfirmsBufferedMessages(t *testing.T) {
	scanner := &scannerAdaptorImpl{
		logger: mlog.With(),
		readOption: wal.ReadOption{
			IgnorePauseConsumption: true,
		},
		filterFunc:    func(message.ImmutableMessage) bool { return true },
		reorderBuffer: utility.NewReOrderBuffer(),
		pendingQueue:  utility.NewPendingQueue(),
		txnBuffer:     utility.NewTxnBuffer(mlog.With(), metricsutil.NewScanMetrics(types.PChannelInfo{}).NewScannerMetrics()),
		cleanup:       func() {},
		ScannerHelper: helper.NewScannerHelper("test"),
		metrics:       metricsutil.NewScanMetrics(types.PChannelInfo{}).NewScannerMetrics(),
	}
	msg := newScannerTestMessage(t, 10, "v1", message.MessageTypeInsert, true)
	barrier := message.NewMVCCBarrierMessageBuilderV2().WithAllVChannel().WithNotPersisted().
		WithHeader(&message.MVCCBarrierMessageHeader{Vchannels: []string{"v1", "v2"}}).WithBody(&message.MVCCBarrierMessageBody{}).MustBuildMutable().WithTimeTick(20).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(20))

	scanner.handleUpstream(msg)
	assert.Equal(t, 1, scanner.reorderBuffer.Len())
	assert.Equal(t, 0, scanner.pendingQueue.Len())

	scanner.handleUpstream(barrier)

	assert.Equal(t, 0, scanner.reorderBuffer.Len())
	assert.Equal(t, 2, scanner.pendingQueue.Len())
	assert.Equal(t, msg, scanner.pendingQueue.Next())
	scanner.pendingQueue.UnsafeAdvance()
	assert.Equal(t, barrier, scanner.pendingQueue.Next())
}

func TestScannerAdaptorBypassWriteAheadBuffer(t *testing.T) {
	buildEncryptedInsert := func(t *testing.T, id int64, timetick uint64, ezID, collectionID int64) message.ImmutableMessage {
		t.Helper()
		plain := message.NewInsertMessageBuilderV1().
			WithVChannel("test-bypass-v1").
			WithHeader(&message.InsertMessageHeader{CollectionId: collectionID}).
			WithBody(&msgpb.InsertRequest{CollectionName: "cmek_col", CollectionID: collectionID}).
			MustBuildMutable().
			WithTimeTick(timetick).
			WithLastConfirmedUseMessageID()
		pre, err := message.EncryptBodyForWAL(plain, ezID, collectionID)
		require.NoError(t, err)
		outbound, err := message.AssembleEncryptedWALMessage(plain, pre)
		require.NoError(t, err)
		return outbound.IntoImmutableMessage(walimplstest.NewTestMessageID(id))
	}

	subcases := []struct {
		name              string
		injectWAB         bool
		registerInspector bool
	}{
		{
			name:      "injected_wab_is_ignored",
			injectWAB: true,
		},
		{
			name:              "inspector_wab_is_ignored",
			registerInspector: true,
		},
		{
			name: "no_timetick_operator_does_not_block",
		},
	}

	for _, tc := range subcases {
		t.Run(tc.name, func(t *testing.T) {
			resource.InitForTest(t)

			cipherStub := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x42}, 32)}}
			useAdaptorTestCipher(t, cipherStub)

			pchannel := types.PChannelInfo{Name: "test-bypass-wab-" + tc.name, AccessMode: types.AccessModeRW}

			var cfg scannerConfig
			var persistedSynced chan struct{}
			if tc.injectWAB {
				// No mock expectations on wb: any ReadFromExclusiveTimeTick call fails the test.
				cfg.writeAheadBuffer = mock_wab.NewMockROWriteAheadBuffer(t)
			}
			if tc.registerInspector {
				// Persisted sync must be triggered to advance durable TimeTick on idle RW
				// channels, while WriteAheadBuffer must never be called (no expectation).
				persistedSynced = make(chan struct{}, 1)
				operator := mock_inspector.NewMockTimeTickSyncOperator(t)
				operator.EXPECT().Channel().Return(pchannel)
				operator.EXPECT().Sync(mock.Anything, true).Run(func(_ context.Context, _ bool) {
					select {
					case persistedSynced <- struct{}{}:
					default:
					}
				})
				operator.EXPECT().Sync(mock.Anything, false).Maybe()
				resource.Resource().TimeTickInspector().RegisterSyncOperator(operator)
				defer resource.Resource().TimeTickInspector().UnregisterSyncOperator(operator)
			}

			enc1 := buildEncryptedInsert(t, 1, 10, 77, 1001)
			tt1 := newScannerTestMessage(t, 20, "", message.MessageTypeTimeTick, true)
			enc2 := buildEncryptedInsert(t, 3, 30, 77, 1001)
			tt2 := newScannerTestMessage(t, 40, "", message.MessageTypeTimeTick, true)

			upstream := make(chan message.ImmutableMessage, 4)
			upstream <- enc1
			upstream <- tt1
			upstream <- enc2
			upstream <- tt2

			innerScanner := mock_walimpls.NewMockScannerImpls(t)
			innerScanner.EXPECT().Chan().Return(upstream)
			innerScanner.EXPECT().Close().Return(nil).Once()

			l := mock_walimpls.NewMockWALImpls(t)
			l.EXPECT().Channel().Return(pchannel)
			l.EXPECT().Read(mock.Anything, mock.Anything).Return(innerScanner, nil).Once()

			s := newScannerAdaptor("scanner-bypass-wab", l,
				wal.ReadOption{
					DeliverPolicy:          options.DeliverPolicyAll(),
					IgnorePauseConsumption: true,
					BypassWriteAheadBuffer: true,
				},
				metricsutil.NewScanMetrics(pchannel).NewScannerMetrics(),
				func() {}, cfg)
			defer s.Close()

			readMsg := func() message.ImmutableMessage {
				t.Helper()
				select {
				case msg, ok := <-s.Chan():
					if !ok {
						t.Fatalf("scanner closed unexpectedly: %v", s.Error())
					}
					return msg
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for scanner message")
					return nil
				}
			}

			assertEncryptedWire := func(expected, got message.ImmutableMessage) {
				t.Helper()
				require.True(t, message.HasCipherHeader(got))
				expProto := expected.IntoImmutableMessageProto()
				gotProto := got.IntoImmutableMessageProto()
				assert.Equal(t, expProto.GetPayload(), gotProto.GetPayload())
				assert.Equal(t, expProto.GetProperties()["_ch"], gotProto.GetProperties()["_ch"])
				ch := &messagespb.CipherHeader{}
				require.NoError(t, message.DecodeProto(gotProto.GetProperties()["_ch"], ch))
				assert.Equal(t, int64(77), ch.GetEzId())
				assert.Equal(t, int64(1001), ch.GetCollectionId())
			}

			// First encrypted message confirmed by tt1 (at which point a normal RW
			// scanner would attempt to switch to WAB tailing).
			assertEncryptedWire(enc1, readMsg())
			gotTT1 := readMsg()
			assert.Equal(t, message.MessageTypeTimeTick, gotTT1.MessageType())
			assert.Equal(t, uint64(20), gotTT1.TimeTick())

			// Second encrypted message delivered AFTER tt1 proves the scanner stayed
			// in catchup mode on innerWAL and never switched to WAB.
			assertEncryptedWire(enc2, readMsg())
			gotTT2 := readMsg()
			assert.Equal(t, message.MessageTypeTimeTick, gotTT2.MessageType())
			assert.Equal(t, uint64(40), gotTT2.TimeTick())

			assert.Zero(t, cipherStub.getDecryptorCnt.Load(), "bypass scanner must not decrypt durable wire bytes")
			if persistedSynced != nil {
				select {
				case <-persistedSynced:
				case <-time.After(time.Second):
					t.Fatal("timed out waiting for persisted timetick sync trigger")
				}
			}
			require.NoError(t, s.Close())
		})
	}
}
