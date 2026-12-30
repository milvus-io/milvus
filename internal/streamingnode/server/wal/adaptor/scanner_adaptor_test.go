package adaptor

import (
	"bytes"
	"context"
	"sync"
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
	tinspector "github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/inspector"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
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
	require.True(t, status.AsStreamingError(s.Error()).IsUnrecoverable())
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

func buildScannerTestEncryptedInsert(
	t *testing.T,
	id int64,
	timetick uint64,
	ezID, collectionID int64,
	collectionName string,
) (plain message.ImmutableMessage, encrypted message.ImmutableMessage) {
	t.Helper()
	mutable := message.NewInsertMessageBuilderV1().
		WithVChannel("test-cmek-v1").
		WithHeader(&message.InsertMessageHeader{CollectionId: collectionID}).
		WithBody(&msgpb.InsertRequest{CollectionName: collectionName, CollectionID: collectionID}).
		MustBuildMutable().
		WithTimeTick(timetick).
		WithLastConfirmedUseMessageID()
	pre, err := message.EncryptBodyForWAL(mutable, ezID, collectionID)
	require.NoError(t, err)
	outbound, err := message.AssembleEncryptedWALMessage(mutable, pre)
	require.NoError(t, err)
	msgID := walimplstest.NewTestMessageID(id)
	return mutable.IntoImmutableMessage(msgID), outbound.IntoImmutableMessage(msgID)
}

func readScannerTestMsg(t *testing.T, s *scannerAdaptorImpl) message.ImmutableMessage {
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

func assertEncryptedWireUnchanged(t *testing.T, expected, got message.ImmutableMessage, expectedEzID, expectedCollID int64) {
	t.Helper()
	require.True(t, message.HasCipherHeader(got))
	expProto := expected.IntoImmutableMessageProto()
	gotProto := got.IntoImmutableMessageProto()
	assert.Equal(t, expProto.GetPayload(), gotProto.GetPayload())
	assert.Equal(t, expProto.GetProperties()["_ch"], gotProto.GetProperties()["_ch"])
	ch := &messagespb.CipherHeader{}
	require.NoError(t, message.DecodeProto(gotProto.GetProperties()["_ch"], ch))
	assert.Equal(t, expectedEzID, ch.GetEzId())
	assert.Equal(t, expectedCollID, ch.GetCollectionId())
}

func assertDecryptedPlaintext(t *testing.T, expectedPlain, got message.ImmutableMessage, expectedCollName string, cipherStub *adaptorTestCipher) {
	t.Helper()
	require.False(t, message.HasCipherHeader(got), "plaintext message must not carry _ch")
	gotProto := got.IntoImmutableMessageProto()
	expProto := expectedPlain.IntoImmutableMessageProto()
	_, hasCH := gotProto.GetProperties()["_ch"]
	assert.False(t, hasCH, "IntoImmutableMessageProto must not carry _ch")
	assert.Equal(t, expProto.GetPayload(), gotProto.GetPayload())

	beforeDecryptCnt := cipherStub.getDecryptorCnt.Load()
	insertMsg, err := message.AsImmutableInsertMessageV1(got)
	require.NoError(t, err)
	body, err := insertMsg.Body(context.Background())
	require.NoError(t, err)
	assert.Equal(t, expectedCollName, body.GetCollectionName())
	assert.Equal(t, expectedPlain.Payload(), got.Payload())
	assert.Equal(t, beforeDecryptCnt, cipherStub.getDecryptorCnt.Load(), "reading already-decrypted message must not call GetDecryptor")
}

type recordingTimeTickInspector struct {
	tinspector.TimeTickSyncInspector
	mu           sync.Mutex
	operators    map[string]tinspector.TimeTickSyncOperator
	triggerCalls atomic.Int32
	persistedCh  chan types.PChannelInfo
}

func newRecordingTimeTickInspector() *recordingTimeTickInspector {
	return &recordingTimeTickInspector{
		operators:   make(map[string]tinspector.TimeTickSyncOperator),
		persistedCh: make(chan types.PChannelInfo, 8),
	}
}

func (r *recordingTimeTickInspector) RegisterSyncOperator(op tinspector.TimeTickSyncOperator) {
	r.mu.Lock()
	r.operators[op.Channel().Name] = op
	r.mu.Unlock()
}

func (r *recordingTimeTickInspector) UnregisterSyncOperator(op tinspector.TimeTickSyncOperator) {
	r.mu.Lock()
	delete(r.operators, op.Channel().Name)
	r.mu.Unlock()
}

func (r *recordingTimeTickInspector) GetOperator(ch types.PChannelInfo) (tinspector.TimeTickSyncOperator, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	op, ok := r.operators[ch.Name]
	return op, ok
}

func (r *recordingTimeTickInspector) TriggerSync(ch types.PChannelInfo, forcePersisted bool) {
	r.triggerCalls.Inc()
	if forcePersisted {
		select {
		case r.persistedCh <- ch:
		default:
		}
	}
}

func TestScannerAdaptorCMEKDefaultFailsClosedToCiphertext(t *testing.T) {
	subcases := []struct {
		name                   string
		accessMode             types.AccessMode
		ignorePauseConsumption bool
		registerInspector      bool
		expectPersistedSync    bool
	}{
		{
			name:                   "rw_dump_messages_skips_wab_and_triggers_persisted_timetick",
			accessMode:             types.AccessModeRW,
			ignorePauseConsumption: false,
			registerInspector:      true,
			expectPersistedSync:    true,
		},
		{
			name:                   "rw_legacy_cdc_skips_wab_without_persisted_timetick_ticker",
			accessMode:             types.AccessModeRW,
			ignorePauseConsumption: true,
			registerInspector:      true,
			expectPersistedSync:    false,
		},
		{
			name:                   "rw_no_timetick_operator_does_not_block",
			accessMode:             types.AccessModeRW,
			ignorePauseConsumption: false,
			registerInspector:      false,
			expectPersistedSync:    false,
		},
		{
			name:                   "ro_replica_never_decrypts_and_never_touches_inspector",
			accessMode:             types.AccessModeRO,
			ignorePauseConsumption: true,
			registerInspector:      true,
			expectPersistedSync:    false,
		},
	}

	for _, tc := range subcases {
		t.Run(tc.name, func(t *testing.T) {
			recInspector := newRecordingTimeTickInspector()
			resource.InitForTest(t, resource.OptTimeTickInspector(recInspector))

			cipherStub := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x42}, 32)}}
			useAdaptorTestCipher(t, cipherStub)

			pchannel := types.PChannelInfo{Name: "test-cmek-default-" + tc.name, AccessMode: tc.accessMode}

			if tc.registerInspector {
				operator := mock_inspector.NewMockTimeTickSyncOperator(t)
				operator.EXPECT().Channel().Return(pchannel)
				// WriteAheadBuffer has no expectation; calling it fails the test.
				recInspector.RegisterSyncOperator(operator)
				defer recInspector.UnregisterSyncOperator(operator)
			}

			_, enc1 := buildScannerTestEncryptedInsert(t, 1, 10, 77, 1001, "cmek_col_1")
			tt1 := newScannerTestMessage(t, 20, "", message.MessageTypeTimeTick, true)
			_, enc2 := buildScannerTestEncryptedInsert(t, 3, 30, 77, 1001, "cmek_col_2")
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

			// Default AllowPlaintext: false.
			s := newScannerAdaptor("scanner-cmek-default", l,
				wal.ReadOption{
					DeliverPolicy:          options.DeliverPolicyAll(),
					IgnorePauseConsumption: tc.ignorePauseConsumption,
				},
				metricsutil.NewScanMetrics(pchannel).NewScannerMetrics(),
				func() {}, scannerConfig{})
			defer s.Close()

			// First encrypted message confirmed by tt1 (where a plaintext RW scanner
			// would attempt to switch to WAB tailing).
			assertEncryptedWireUnchanged(t, enc1, readScannerTestMsg(t, s), 77, 1001)
			gotTT1 := readScannerTestMsg(t, s)
			assert.Equal(t, message.MessageTypeTimeTick, gotTT1.MessageType())
			assert.Equal(t, uint64(20), gotTT1.TimeTick())

			// Second encrypted message delivered AFTER tt1 proves the scanner stayed
			// in catchup mode on innerWAL and never switched to WAB.
			assertEncryptedWireUnchanged(t, enc2, readScannerTestMsg(t, s), 77, 1001)
			gotTT2 := readScannerTestMsg(t, s)
			assert.Equal(t, message.MessageTypeTimeTick, gotTT2.MessageType())
			assert.Equal(t, uint64(40), gotTT2.TimeTick())

			assert.Zero(t, cipherStub.getDecryptorCnt.Load(), "fail-closed scanner must not decrypt durable wire bytes")
			if tc.expectPersistedSync {
				select {
				case gotCh := <-recInspector.persistedCh:
					assert.Equal(t, pchannel, gotCh)
				case <-time.After(time.Second):
					t.Fatal("timed out waiting for scanner persisted timetick sync trigger")
				}
			}
			require.NoError(t, s.Close())
			if !tc.expectPersistedSync {
				assert.Zero(t, recInspector.triggerCalls.Load(), "unexpected TriggerSync call")
			}
		})
	}
}

func TestScannerAdaptorCMEKAllowPlaintextAndTailingFallback(t *testing.T) {
	recInspector := newRecordingTimeTickInspector()
	resource.InitForTest(t, resource.OptTimeTickInspector(recInspector))

	// Encrypt one stale/dropped record with a different key that would fail
	// decryption if touched before filtering or txn abort resolution.
	otherKeyStub := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x99}, 32)}}
	useAdaptorTestCipher(t, otherKeyStub)
	_, staleFilteredEnc := buildScannerTestEncryptedInsert(t, 0, 5, 88, 2001, "cmek_filtered_old")

	// Also build a rolled-back transaction body encrypted with the undecryptable key.
	abortedTxnCtx := message.TxnContext{TxnID: 500, Keepalive: message.TxnKeepaliveInfinite}
	abortedBegin := message.NewBeginTxnMessageBuilderV2().
		WithVChannel("test-cmek-v1").
		WithHeader(&message.BeginTxnMessageHeader{}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().
		WithTimeTick(12).
		WithLastConfirmedUseMessageID().
		WithTxnContext(abortedTxnCtx).
		IntoImmutableMessage(walimplstest.NewTestMessageID(12))
	abortedBodyPlain := message.NewInsertMessageBuilderV1().
		WithVChannel("test-cmek-v1").
		WithHeader(&message.InsertMessageHeader{CollectionId: 2001}).
		WithBody(&msgpb.InsertRequest{CollectionName: "cmek_aborted_txn", CollectionID: 2001}).
		MustBuildMutable().
		WithTimeTick(13).
		WithLastConfirmedUseMessageID().
		WithTxnContext(abortedTxnCtx)
	abortedBodyEncMut, err := message.EncryptMutableMessageForWAL(abortedBodyPlain, 88, 2001)
	require.NoError(t, err)
	abortedBodyEnc := abortedBodyEncMut.IntoImmutableMessage(walimplstest.NewTestMessageID(13))
	abortedRollback := message.NewRollbackTxnMessageBuilderV2().
		WithVChannel("test-cmek-v1").
		WithHeader(&message.RollbackTxnMessageHeader{}).
		WithBody(&message.RollbackTxnMessageBody{}).
		MustBuildMutable().
		WithTimeTick(14).
		WithLastConfirmedUseMessageID().
		WithTxnContext(abortedTxnCtx).
		IntoImmutableMessage(walimplstest.NewTestMessageID(14))

	// Active key for live records.
	cipherStub := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x53}, 32)}}
	useAdaptorTestCipher(t, cipherStub)

	pchannel := types.PChannelInfo{Name: "test-cmek-allow-plaintext", AccessMode: types.AccessModeRW}

	plain1, enc1 := buildScannerTestEncryptedInsert(t, 1, 10, 88, 2001, "cmek_catchup_1")
	tt1 := newScannerTestMessage(t, 20, "", message.MessageTypeTimeTick, true)
	wabPlain := newScannerTestMessage(t, 30, "test-cmek-v1", message.MessageTypeInsert, true)
	// Encrypted message sitting in WAB (e.g. 3.0 Proxy passthrough or recovered uncommitted txn).
	wabEncPlain, wabEnc := buildScannerTestEncryptedInsert(t, 35, 35, 88, 2001, "cmek_wab_passthrough")
	tt2 := newScannerTestMessage(t, 40, "", message.MessageTypeTimeTick, true)
	plain3, enc3 := buildScannerTestEncryptedInsert(t, 5, 50, 88, 2001, "cmek_fallback_3")
	tt3 := newScannerTestMessage(t, 60, "", message.MessageTypeTimeTick, true)

	// Capacity=1 byte and keepalive=0 so releasing through tt3 and appending tt3
	// evicts the unread tail deterministically, forcing tailing -> catchup fallback.
	wb := wab.NewWriteAheadBuffer(pchannel.Name, mlog.With(), 1, 0, tt1)
	defer wb.Close()

	operator := mock_inspector.NewMockTimeTickSyncOperator(t)
	operator.EXPECT().Channel().Return(pchannel)
	operator.EXPECT().WriteAheadBuffer().Return(wb)
	recInspector.RegisterSyncOperator(operator)
	defer recInspector.UnregisterSyncOperator(operator)

	// First innerWAL.Read: includes staleFilteredEnc (tt=5 <= filter GT 5),
	// enc1 (tt=10), an aborted encrypted txn (tt=12..14), and tt1 (tt=20).
	upstream1 := make(chan message.ImmutableMessage, 6)
	upstream1 <- staleFilteredEnc
	upstream1 <- enc1
	upstream1 <- abortedBegin
	upstream1 <- abortedBodyEnc
	upstream1 <- abortedRollback
	upstream1 <- tt1
	innerScanner1 := mock_walimpls.NewMockScannerImpls(t)
	innerScanner1.EXPECT().Chan().Return(upstream1)
	innerScanner1.EXPECT().Close().Return(nil).Once()

	// Second innerWAL.Read: after wab.ErrEvicted fallback, delivers staleFilteredEnc
	// (dropped by exclusiveStartTimeTick), then encrypted enc3 + tt3.
	upstream2 := make(chan message.ImmutableMessage, 3)
	upstream2 <- staleFilteredEnc
	upstream2 <- enc3
	upstream2 <- tt3
	innerScanner2 := mock_walimpls.NewMockScannerImpls(t)
	innerScanner2.EXPECT().Chan().Return(upstream2)
	innerScanner2.EXPECT().Close().Return(nil).Once()

	readCalls := atomic.NewInt32(0)
	l := mock_walimpls.NewMockWALImpls(t)
	l.EXPECT().Channel().Return(pchannel)
	l.EXPECT().Read(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ walimpls.ReadOption) (walimpls.ScannerImpls, error) {
		if readCalls.Inc() == 1 {
			return innerScanner1, nil
		}
		return innerScanner2, nil
	}).Twice()

	s := newScannerAdaptor("scanner-cmek-cdc", l,
		wal.ReadOption{
			DeliverPolicy:          options.DeliverPolicyAll(),
			MessageFilter:          []options.DeliverFilter{options.DeliverFilterTimeTickGT(5)},
			IgnorePauseConsumption: true,
			AllowPlaintext:         true,
		},
		metricsutil.NewScanMetrics(pchannel).NewScannerMetrics(),
		func() {}, scannerConfig{})
	defer s.Close()

	// 1. Initial catchup skips filtered/aborted undecryptable records and decrypts only enc1.
	got1 := readScannerTestMsg(t, s)
	assertDecryptedPlaintext(t, plain1, got1, "cmek_catchup_1", cipherStub)
	assert.Equal(t, int64(1), cipherStub.getDecryptorCnt.Load())

	gotTT1 := readScannerTestMsg(t, s)
	assert.Equal(t, message.MessageTypeTimeTick, gotTT1.MessageType())
	assert.Equal(t, uint64(20), gotTT1.TimeTick())

	// 2. Switched to WAB tailing: append plaintext wabPlain and _ch wabEnc into WAB.
	// Plaintext passes with 0 decrypt calls; _ch wabEnc is decrypted into a fresh copy
	// without mutating the shared WAB entry.
	wb.Append([]message.ImmutableMessage{wabPlain, wabEnc}, tt2)

	gotWAB := readScannerTestMsg(t, s)
	assert.False(t, message.HasCipherHeader(gotWAB))
	assert.Equal(t, uint64(30), gotWAB.TimeTick())

	gotWABEnc := readScannerTestMsg(t, s)
	assertDecryptedPlaintext(t, wabEncPlain, gotWABEnc, "cmek_wab_passthrough", cipherStub)
	assert.Equal(t, int64(2), cipherStub.getDecryptorCnt.Load())
	assert.True(t, message.HasCipherHeader(wabEnc), "shared WAB entry must remain unmodified")

	gotTT2 := readScannerTestMsg(t, s)
	assert.Equal(t, message.MessageTypeTimeTick, gotTT2.MessageType())
	assert.Equal(t, uint64(40), gotTT2.TimeTick())

	// 3. Evict WAB past tt2 so tailingScanner hits wab.ErrEvicted and falls back to catchupScanner.
	wb.ReleaseThrough(60)
	wb.Append([]message.ImmutableMessage{plain3}, tt3)

	// 4. Fallback catchup skips staleFilteredEnc and decrypts enc3 to plaintext.
	got3 := readScannerTestMsg(t, s)
	assertDecryptedPlaintext(t, plain3, got3, "cmek_fallback_3", cipherStub)
	assert.Equal(t, int64(3), cipherStub.getDecryptorCnt.Load())

	gotTT3 := readScannerTestMsg(t, s)
	assert.Equal(t, message.MessageTypeTimeTick, gotTT3.MessageType())
	assert.Equal(t, uint64(60), gotTT3.TimeTick())

	require.NoError(t, s.Close())
}

func TestScannerAdaptorCMEKInjectedWABAndChunkedDecrypt(t *testing.T) {
	t.Run("injected_wab_without_allow_plaintext_keeps_lazy_cold_read_and_tails_wab", func(t *testing.T) {
		resource.InitForTest(t)

		// Encrypt cold record with a key different from the active cipher so any
		// eager decryption during recovery catchup would fail immediately.
		otherKeyStub := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x61}, 32)}}
		useAdaptorTestCipher(t, otherKeyStub)
		_, coldUndecryptable := buildScannerTestEncryptedInsert(t, 1, 10, 99, 3001, "cmek_revoked_recovery_col")

		activeStub := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x62}, 32)}}
		useAdaptorTestCipher(t, activeStub)

		pchannel := types.PChannelInfo{Name: "test-cmek-recovery-lazy", AccessMode: types.AccessModeRW}
		tt1 := newScannerTestMessage(t, 20, "", message.MessageTypeTimeTick, true)
		wabPlain := newScannerTestMessage(t, 30, "test-cmek-v1", message.MessageTypeInsert, true)
		tt2 := newScannerTestMessage(t, 40, "", message.MessageTypeTimeTick, true)

		wb := wab.NewWriteAheadBuffer(pchannel.Name, mlog.With(), 1<<20, time.Minute, tt1)
		defer wb.Close()
		wb.Append([]message.ImmutableMessage{wabPlain}, tt2)

		upstream := make(chan message.ImmutableMessage, 2)
		upstream <- coldUndecryptable
		upstream <- tt1

		innerScanner := mock_walimpls.NewMockScannerImpls(t)
		innerScanner.EXPECT().Chan().Return(upstream)
		innerScanner.EXPECT().Close().Return(nil).Once()

		l := mock_walimpls.NewMockWALImpls(t)
		l.EXPECT().Channel().Return(pchannel)
		l.EXPECT().Read(mock.Anything, mock.Anything).Return(innerScanner, nil).Once()

		// Injected WAB with AllowPlaintext: false (RecoveryStorage semantics) must
		// NOT eagerly decrypt cold records, while still switching to plaintext WAB.
		s := newScannerAdaptor("scanner-cmek-injected-wab-lazy", l,
			wal.ReadOption{
				DeliverPolicy:          options.DeliverPolicyAll(),
				IgnorePauseConsumption: true,
			},
			metricsutil.NewScanMetrics(pchannel).NewScannerMetrics(),
			func() {}, scannerConfig{writeAheadBuffer: wb})
		defer s.Close()

		got1 := readScannerTestMsg(t, s)
		assertEncryptedWireUnchanged(t, coldUndecryptable, got1, 99, 3001)
		assert.Zero(t, activeStub.getDecryptorCnt.Load())

		gotTT1 := readScannerTestMsg(t, s)
		assert.Equal(t, uint64(20), gotTT1.TimeTick())

		gotWAB := readScannerTestMsg(t, s)
		assert.False(t, message.HasCipherHeader(gotWAB))
		assert.Equal(t, uint64(30), gotWAB.TimeTick())
		assert.Zero(t, activeStub.getDecryptorCnt.Load())

		gotTT2 := readScannerTestMsg(t, s)
		assert.Equal(t, uint64(40), gotTT2.TimeTick())

		require.NoError(t, s.Close())
	})

	t.Run("allow_plaintext_reassembles_chunked_record_and_decrypts_in_enqueue", func(t *testing.T) {
		resource.InitForTest(t)

		cipherStub := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x64}, 32)}}
		useAdaptorTestCipher(t, cipherStub)

		pchannel := types.PChannelInfo{Name: "test-cmek-chunked-allow-plaintext", AccessMode: types.AccessModeRW}

		plainMutable := message.NewInsertMessageBuilderV1().
			WithVChannel("test-cmek-v1").
			WithHeader(&message.InsertMessageHeader{CollectionId: 3001}).
			WithBody(&msgpb.InsertRequest{CollectionName: "cmek_chunked_col", CollectionID: 3001}).
			MustBuildMutable().
			WithTimeTick(10).
			WithLastConfirmedUseMessageID()
		pre, err := message.EncryptBodyForWAL(plainMutable, 99, 3001)
		require.NoError(t, err)
		encOutbound, err := message.AssembleEncryptedWALMessage(plainMutable, pre)
		require.NoError(t, err)
		encPayload := encOutbound.IntoMessageProto().GetPayload()
		chunks := message.SplitIntoChunks(encOutbound, (len(encPayload)+1)/2)
		require.Len(t, chunks, 2)

		chunk0 := chunks[0].IntoImmutableMessage(walimplstest.NewTestMessageID(1))
		chunk1 := chunks[1].IntoImmutableMessage(walimplstest.NewTestMessageID(2))
		expectedPlain := plainMutable.IntoImmutableMessage(walimplstest.NewTestMessageID(1))
		tt1 := newScannerTestMessage(t, 20, "", message.MessageTypeTimeTick, true)

		wb := wab.NewWriteAheadBuffer(pchannel.Name, mlog.With(), 1<<20, time.Minute, tt1)
		defer wb.Close()

		upstream := make(chan message.ImmutableMessage, 3)
		upstream <- chunk0
		upstream <- chunk1
		upstream <- tt1

		innerScanner := mock_walimpls.NewMockScannerImpls(t)
		innerScanner.EXPECT().Chan().Return(upstream)
		innerScanner.EXPECT().Close().Return(nil).Once()

		l := mock_walimpls.NewMockWALImpls(t)
		l.EXPECT().Channel().Return(pchannel)
		l.EXPECT().Read(mock.Anything, mock.Anything).Return(innerScanner, nil).Once()

		s := newScannerAdaptor("scanner-cmek-chunked-plaintext", l,
			wal.ReadOption{
				DeliverPolicy:          options.DeliverPolicyAll(),
				IgnorePauseConsumption: true,
				AllowPlaintext:         true,
			},
			metricsutil.NewScanMetrics(pchannel).NewScannerMetrics(),
			func() {}, scannerConfig{writeAheadBuffer: wb})
		defer s.Close()

		got1 := readScannerTestMsg(t, s)
		assert.False(t, message.IsChunkedPayload(got1))
		assertDecryptedPlaintext(t, expectedPlain, got1, "cmek_chunked_col", cipherStub)
		assert.Equal(t, int64(1), cipherStub.getDecryptorCnt.Load())

		gotTT1 := readScannerTestMsg(t, s)
		assert.Equal(t, uint64(20), gotTT1.TimeTick())

		require.NoError(t, s.Close())
	})
}

func TestScannerAdaptorCMEKStopsOnTerminalDecryptError(t *testing.T) {
	resource.InitForTest(t)

	// Encrypt with key A, then swap the registered cipher to key B so decryption
	// fails deterministically with a non-retryable AEAD authentication error.
	encryptStub := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x71}, 32)}}
	useAdaptorTestCipher(t, encryptStub)
	_, enc := buildScannerTestEncryptedInsert(t, 1, 10, 55, 4001, "cmek_corrupt_col")
	tt1 := newScannerTestMessage(t, 20, "", message.MessageTypeTimeTick, true)

	wrongKeyStub := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x72}, 32)}}
	useAdaptorTestCipher(t, wrongKeyStub)

	pchannel := types.PChannelInfo{Name: "test-cmek-terminal-decrypt-err", AccessMode: types.AccessModeRW}
	wb := mock_wab.NewMockROWriteAheadBuffer(t)
	wb.EXPECT().ReadFromExclusiveTimeTick(mock.Anything, mock.Anything).Return(nil, wab.ErrEvicted).Maybe()

	upstream := make(chan message.ImmutableMessage, 2)
	upstream <- enc
	upstream <- tt1

	innerScanner := mock_walimpls.NewMockScannerImpls(t)
	innerScanner.EXPECT().Chan().Return(upstream)
	innerScanner.EXPECT().Close().Return(nil).Once()

	// Exactly one Read call proves scanner stops immediately instead of spinning.
	l := mock_walimpls.NewMockWALImpls(t)
	l.EXPECT().Channel().Return(pchannel)
	l.EXPECT().Read(mock.Anything, mock.Anything).Return(innerScanner, nil).Once()

	s := newScannerAdaptor("scanner-cmek-terminal-decrypt-err", l,
		wal.ReadOption{
			DeliverPolicy:          options.DeliverPolicyAll(),
			IgnorePauseConsumption: true,
			AllowPlaintext:         true,
		},
		metricsutil.NewScanMetrics(pchannel).NewScannerMetrics(),
		func() {}, scannerConfig{writeAheadBuffer: wb})
	t.Cleanup(func() { _ = s.Close() })

	select {
	case <-s.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("scanner did not stop after terminal decryption error")
	}
	require.Error(t, s.Error())
	require.True(t, status.AsStreamingError(s.Error()).IsUnrecoverable(), "expected unrecoverable error, got %v", s.Error())
	_, ok := <-s.Chan()
	assert.False(t, ok)
	require.True(t, status.AsStreamingError(s.Close()).IsUnrecoverable())
	assert.Equal(t, int64(1), wrongKeyStub.getDecryptorCnt.Load())
}

func TestScannerAdaptorCMEKDecryptsHeadOnlySoEarlierMessagesDeliverFirst(t *testing.T) {
	resource.InitForTest(t)

	encryptStub := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x73}, 32)}}
	useAdaptorTestCipher(t, encryptStub)
	_, blockedEnc := buildScannerTestEncryptedInsert(t, 2, 15, 55, 4002, "cmek_blocked_col")

	// Swap to a cipher that returns retryable ErrKmsKeyInvalid so decrypting
	// blockedEnc blocks indefinitely until scanner cancellation.
	revokedStub := &adaptorTestCipher{
		box:             adaptorTestAESBox{key: bytes.Repeat([]byte{0x73}, 32)},
		getDecryptorErr: message.ErrKmsKeyInvalid,
	}
	useAdaptorTestCipher(t, revokedStub)

	pchannel := types.PChannelInfo{Name: "test-cmek-head-only-decrypt", AccessMode: types.AccessModeRW}
	wb := mock_wab.NewMockROWriteAheadBuffer(t)
	wb.EXPECT().ReadFromExclusiveTimeTick(mock.Anything, mock.Anything).Return(nil, wab.ErrEvicted).Maybe()

	// Earlier unencrypted control/plaintext record shares the SAME confirmed batch
	// with blockedEnc; it must still be delivered before blockedEnc is decrypted.
	earlierPlain := newScannerTestMessage(t, 10, "test-cmek-v1", message.MessageTypeInsert, true)
	tt1 := newScannerTestMessage(t, 20, "", message.MessageTypeTimeTick, true)

	upstream := make(chan message.ImmutableMessage, 3)
	upstream <- earlierPlain
	upstream <- blockedEnc
	upstream <- tt1

	innerScanner := mock_walimpls.NewMockScannerImpls(t)
	innerScanner.EXPECT().Chan().Return(upstream)
	innerScanner.EXPECT().Close().Return(nil).Once()

	l := mock_walimpls.NewMockWALImpls(t)
	l.EXPECT().Channel().Return(pchannel)
	l.EXPECT().Read(mock.Anything, mock.Anything).Return(innerScanner, nil).Once()

	s := newScannerAdaptor("scanner-cmek-head-only", l,
		wal.ReadOption{
			DeliverPolicy:          options.DeliverPolicyAll(),
			IgnorePauseConsumption: true,
			AllowPlaintext:         true,
		},
		metricsutil.NewScanMetrics(pchannel).NewScannerMetrics(),
		func() {}, scannerConfig{writeAheadBuffer: wb})
	defer s.Close()

	// If blockedEnc were decrypted before earlierPlain was delivered (e.g. in enqueue),
	// retryable ErrKmsKeyInvalid would block here until readScannerTestMsg timed out.
	gotFirst := readScannerTestMsg(t, s)
	assert.Equal(t, uint64(10), gotFirst.TimeTick())
	require.NoError(t, s.Close())
}

func TestScannerAdaptorCMEKPluginContextCanceledRemainsUnrecoverable(t *testing.T) {
	resource.InitForTest(t)

	encryptStub := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x74}, 32)}}
	useAdaptorTestCipher(t, encryptStub)
	_, enc := buildScannerTestEncryptedInsert(t, 1, 10, 55, 4003, "cmek_plugin_canceled_col")
	tt1 := newScannerTestMessage(t, 20, "", message.MessageTypeTimeTick, true)

	// Plugin returns a wrapped context.Canceled from its own internal context while
	// the scanner context is still active; execute() must not swallow it as clean close.
	pluginCanceledStub := &adaptorTestCipher{
		box:             adaptorTestAESBox{key: bytes.Repeat([]byte{0x74}, 32)},
		getDecryptorErr: errors.Wrap(context.Canceled, "plugin internal canceled"),
	}
	useAdaptorTestCipher(t, pluginCanceledStub)

	pchannel := types.PChannelInfo{Name: "test-cmek-plugin-canceled", AccessMode: types.AccessModeRW}
	wb := mock_wab.NewMockROWriteAheadBuffer(t)
	wb.EXPECT().ReadFromExclusiveTimeTick(mock.Anything, mock.Anything).Return(nil, wab.ErrEvicted).Maybe()

	upstream := make(chan message.ImmutableMessage, 2)
	upstream <- enc
	upstream <- tt1

	innerScanner := mock_walimpls.NewMockScannerImpls(t)
	innerScanner.EXPECT().Chan().Return(upstream)
	innerScanner.EXPECT().Close().Return(nil).Once()

	l := mock_walimpls.NewMockWALImpls(t)
	l.EXPECT().Channel().Return(pchannel)
	l.EXPECT().Read(mock.Anything, mock.Anything).Return(innerScanner, nil).Once()

	s := newScannerAdaptor("scanner-cmek-plugin-canceled", l,
		wal.ReadOption{
			DeliverPolicy:          options.DeliverPolicyAll(),
			IgnorePauseConsumption: true,
			AllowPlaintext:         true,
		},
		metricsutil.NewScanMetrics(pchannel).NewScannerMetrics(),
		func() {}, scannerConfig{writeAheadBuffer: wb})
	t.Cleanup(func() { _ = s.Close() })

	select {
	case <-s.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("scanner did not stop after plugin context.Canceled error")
	}
	require.Error(t, s.Error())
	require.False(t, errors.Is(s.Error(), context.Canceled))
	require.True(t, status.AsStreamingError(s.Error()).IsUnrecoverable(), "expected unrecoverable error, got %v", s.Error())
	assert.Equal(t, int64(1), pluginCanceledStub.getDecryptorCnt.Load())
}
