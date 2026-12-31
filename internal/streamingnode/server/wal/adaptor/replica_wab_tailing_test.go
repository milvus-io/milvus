// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package adaptor

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	wplog "github.com/zilliztech/woodpecker/woodpecker/log"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	msgadaptor "github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/wp"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type chanPhysicalScanner struct {
	ch     chan message.ImmutableMessage
	closed chan struct{}
	once   sync.Once
}

type scriptedROBackend struct {
	channel types.PChannelInfo
	mu      sync.Mutex
	readers []*chanPhysicalScanner
	reads   []options.DeliverPolicy
	readSig chan int
}

var (
	_ walimpls.ScannerImpls = (*chanPhysicalScanner)(nil)
	_ walimpls.ROWALImpls   = (*scriptedROBackend)(nil)
)

func newChanPhysicalScanner() *chanPhysicalScanner {
	return &chanPhysicalScanner{
		ch:     make(chan message.ImmutableMessage, 32),
		closed: make(chan struct{}),
	}
}

func (s *chanPhysicalScanner) Name() string                          { return "chan-physical-scanner" }
func (s *chanPhysicalScanner) Chan() <-chan message.ImmutableMessage { return s.ch }
func (s *chanPhysicalScanner) Error() error                          { return nil }
func (s *chanPhysicalScanner) Done() <-chan struct{}                 { return s.closed }
func (s *chanPhysicalScanner) Close() error {
	s.once.Do(func() { close(s.closed) })
	return nil
}

func (b *scriptedROBackend) WALName() message.WALName    { return message.WALNameTest }
func (b *scriptedROBackend) Channel() types.PChannelInfo { return b.channel }
func (b *scriptedROBackend) Close()                      {}

func (b *scriptedROBackend) Read(_ context.Context, opt walimpls.ReadOption) (walimpls.ScannerImpls, error) {
	b.mu.Lock()
	idx := len(b.reads)
	b.reads = append(b.reads, opt.DeliverPolicy)
	if idx >= len(b.readers) {
		b.mu.Unlock()
		return nil, context.Canceled
	}
	r := b.readers[idx]
	b.mu.Unlock()
	b.readSig <- idx + 1
	return r, nil
}

func (b *scriptedROBackend) readPolicies() []options.DeliverPolicy {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]options.DeliverPolicy(nil), b.reads...)
}

// receiveWABTest bounds every synchronization wait so a regression fails locally.
func receiveWABTest[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for scanner progress")
		var zero T
		return zero
	}
}

func newTestWAB(t *testing.T, seed message.ImmutableMessage) *wab.WriteAheadBuffer {
	t.Helper()
	wb := wab.NewWriteAheadBuffer("p1", mlog.With(), 1024*1024, time.Minute, seed)
	t.Cleanup(wb.Close)
	return wb
}

// Report the previous input only after handleUpstream has returned. This lets
// volatile-message tests synchronize without sleeps or reading scanner state.
type observingMessageHandler struct {
	inner     msgadaptor.ChanMessageHandler
	processed chan uint64
	previous  message.ImmutableMessage
}

var _ message.Handler = (*observingMessageHandler)(nil)

func (h *observingMessageHandler) Handle(param message.HandleParam) message.HandleResult {
	if h.previous != nil {
		h.processed <- h.previous.TimeTick()
	}
	result := h.inner.Handle(param)
	h.previous = result.Incoming
	return result
}

func (h *observingMessageHandler) Close() { h.inner.Close() }

type replicaObservation struct {
	messages []message.ImmutableMessage
	through  uint64
}

type replicaWABHarness struct {
	t        *testing.T
	scanner  *scannerAdaptorImpl
	backend  *scriptedROBackend
	handler  *observingMessageHandler
	observed chan replicaObservation
}

func newReplicaWABHarness(t *testing.T, readerCount int, bufOpts ...replica.BufferOption) *replicaWABHarness {
	t.Helper()
	resource.InitForTest(t)
	channel := types.PChannelInfo{Name: "p1", AccessMode: types.AccessModeRO, WALReplicaID: 1}
	h := &replicaWABHarness{
		t:       t,
		backend: &scriptedROBackend{channel: channel, readSig: make(chan int, readerCount)},
		handler: &observingMessageHandler{
			inner:     msgadaptor.ChanMessageHandler(make(chan message.ImmutableMessage)),
			processed: make(chan uint64, 64),
		},
		observed: make(chan replicaObservation, 32),
	}
	for range readerCount {
		h.backend.readers = append(h.backend.readers, newChanPhysicalScanner())
	}
	replicaBuf := replica.NewBuffer(1, bufOpts...)
	t.Cleanup(replicaBuf.Close)
	metrics := metricsutil.NewScanMetrics(channel)
	t.Cleanup(metrics.Close)
	h.scanner = newScannerAdaptor(t.Name(), h.backend, wal.ReadOption{
		DeliverPolicy:          options.DeliverPolicyStartFrom(walimplstest.NewTestMessageID(1)),
		IgnorePauseConsumption: true,
		MesasgeHandler:         h.handler,
	}, metrics.NewScannerMetrics(), nil, scannerConfig{
		replicaBuffer: replicaBuf,
		replicaObserve: func(batch []message.ImmutableMessage, through uint64) {
			h.observed <- replicaObservation{append([]message.ImmutableMessage(nil), batch...), through}
		},
	})
	doneDrain := make(chan struct{})
	go func() {
		defer close(doneDrain)
		for range h.handler.inner {
		}
	}()
	t.Cleanup(func() {
		err := h.scanner.Close()
		receiveWABTest(t, doneDrain)
		require.NoError(t, err)
	})
	require.Equal(t, 1, receiveWABTest(t, h.backend.readSig))
	return h
}

func (h *replicaWABHarness) observe(through uint64) []message.ImmutableMessage {
	h.t.Helper()
	observation := receiveWABTest(h.t, h.observed)
	require.Equal(h.t, through, observation.through)
	return observation.messages
}

func (h *replicaWABHarness) processed(through uint64) {
	h.t.Helper()
	for receiveWABTest(h.t, h.handler.processed) != through {
	}
}

func (h *replicaWABHarness) promote(wb *wab.WriteAheadBuffer, reader int, confirmation message.ImmutableMessage) {
	h.t.Helper()
	h.scanner.BindWriteAheadBuffer(wb)
	wb.Append(nil, confirmation)
	h.backend.readers[reader].ch <- confirmation
	h.observe(confirmation.TimeTick())
	receiveWABTest(h.t, h.backend.readers[reader].closed)
}

func newTimeTickTestMessage(tt uint64, persisted bool, msgID, lastConfirmed message.MessageID) message.ImmutableMessage {
	b := message.NewTimeTickMessageBuilderV1().WithAllVChannel().
		WithHeader(&message.TimeTickMessageHeader{}).
		WithBody(&msgpb.TimeTickMsg{})
	if !persisted {
		b.WithNotPersisted()
	}
	return b.MustBuildMutable().WithTimeTick(tt).WithLastConfirmed(lastConfirmed).IntoImmutableMessage(msgID)
}

func newTxnTestMessage(
	t *testing.T,
	msgType message.MessageType,
	vchannel string,
	txnID message.TxnID,
	tt uint64,
	msgID, lastConfirmed message.MessageID,
) message.ImmutableMessage {
	t.Helper()
	var m message.MutableMessage
	switch msgType {
	case message.MessageTypeBeginTxn:
		m = message.NewBeginTxnMessageBuilderV2().WithVChannel(vchannel).
			WithHeader(&message.BeginTxnMessageHeader{}).
			WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable()
	case message.MessageTypeInsert:
		m = message.NewInsertMessageBuilderV1().WithVChannel(vchannel).
			WithHeader(&message.InsertMessageHeader{}).
			WithBody(&msgpb.InsertRequest{}).MustBuildMutable()
	case message.MessageTypeCommitTxn:
		m = message.NewCommitTxnMessageBuilderV2().WithVChannel(vchannel).
			WithHeader(&message.CommitTxnMessageHeader{}).
			WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable()
	default:
		t.Fatalf("unsupported txn test message type: %s", msgType)
	}
	return m.WithTxnContext(message.TxnContext{TxnID: txnID, Keepalive: 100 * time.Millisecond}).
		WithTimeTick(tt).WithLastConfirmed(lastConfirmed).IntoImmutableMessage(msgID)
}

func TestReplicaScannerDynamicWABPromoteAndDemote(t *testing.T) {
	// Seeds exclude the previous physical confirmation even if its producer is
	// preempted before loading the newly installed binding.
	wb1 := newTestWAB(t, newScannerTestMessage(t, 25, "", message.MessageTypeTimeTick, true))
	wb2 := newTestWAB(t, newScannerTestMessage(t, 105, "", message.MessageTypeTimeTick, true))
	h := newReplicaWABHarness(t, 2)
	r1, r2 := h.backend.readers[0], h.backend.readers[1]
	r1.ch <- newScannerTestMessage(t, 10, "v1", message.MessageTypeInsert, true)
	r1.ch <- newScannerTestMessage(t, 20, "", message.MessageTypeTimeTick, true)
	h.observe(20)
	h.promote(wb1, 0, newScannerTestMessage(t, 30, "", message.MessageTypeTimeTick, true))

	ins40 := newScannerTestMessage(t, 40, "v1", message.MessageTypeInsert, true)
	wb1.Append([]message.ImmutableMessage{ins40}, newScannerTestMessage(t, 50, "", message.MessageTypeTimeTick, true))
	require.Same(t, ins40, h.observe(50)[0], "tailing keeps the WAB message instance")
	for _, tick := range []uint64{55, 60} {
		wb1.Append(nil, newScannerTestMessage(t, tick, "", message.MessageTypeTimeTick, false))
		h.processed(tick)
	}
	wb1.Append([]message.ImmutableMessage{newScannerTestMessage(t, 70, "v1", message.MessageTypeInsert, true)},
		newScannerTestMessage(t, 80, "", message.MessageTypeTimeTick, true))
	batch := h.observe(80)
	require.Len(t, batch, 2, "volatile ticks must not accumulate in replica batches")
	require.Equal(t, uint64(70), batch[0].TimeTick())

	// Detach alone must wake tailing; the old writer's WAB remains open.
	h.scanner.UnbindWriteAheadBuffer(wb1)
	require.Equal(t, 2, receiveWABTest(t, h.backend.readSig))
	_, err := wb1.PersistedTimeTick()
	require.NoError(t, err)
	r2.ch <- newScannerTestMessage(t, 90, "v1", message.MessageTypeInsert, true)
	r2.ch <- newScannerTestMessage(t, 100, "", message.MessageTypeTimeTick, true)
	h.observe(100)
	h.promote(wb2, 1, newScannerTestMessage(t, 110, "", message.MessageTypeTimeTick, true))
	wb2.Append([]message.ImmutableMessage{newScannerTestMessage(t, 120, "v1", message.MessageTypeInsert, true)},
		newScannerTestMessage(t, 130, "", message.MessageTypeTimeTick, true))
	require.Len(t, h.observe(130), 2)
}

func TestReplicaScannerNonBlockingCatchupWhenWABBehindOrFenced(t *testing.T) {
	// Durable 10 is behind even the pre-bind confirmation at 20.
	wb := newTestWAB(t, newScannerTestMessage(t, 10, "", message.MessageTypeTimeTick, true))
	h := newReplicaWABHarness(t, 1)
	r := h.backend.readers[0]
	r.ch <- newScannerTestMessage(t, 20, "", message.MessageTypeTimeTick, true)
	h.observe(20)
	wb.Append(nil, newScannerTestMessage(t, 50, "", message.MessageTypeTimeTick, false))
	h.scanner.BindWriteAheadBuffer(wb)
	r.ch <- newScannerTestMessage(t, 30, "v1", message.MessageTypeInsert, true)
	for _, tick := range []uint64{35, 40} {
		r.ch <- newScannerTestMessage(t, tick, "", message.MessageTypeTimeTick, true)
		h.observe(tick)
	}
	select {
	case <-r.closed:
		t.Fatal("catchup promoted onto a WAB whose durable tick is behind")
	default:
	}
	// A persisted confirmation makes the WAB eligible again.
	h.promote(wb, 0, newScannerTestMessage(t, 60, "", message.MessageTypeTimeTick, true))
	wb.Append([]message.ImmutableMessage{newScannerTestMessage(t, 70, "v1", message.MessageTypeInsert, true)},
		newScannerTestMessage(t, 80, "", message.MessageTypeTimeTick, true))
	h.observe(80)
}

func TestReplicaScannerClosedWABKeepsCatchingUp(t *testing.T) {
	wb := newTestWAB(t, newScannerTestMessage(t, 10, "", message.MessageTypeTimeTick, true))
	h := newReplicaWABHarness(t, 1)
	wb.Close()
	h.scanner.BindWriteAheadBuffer(wb)
	r := h.backend.readers[0]
	r.ch <- newScannerTestMessage(t, 20, "", message.MessageTypeTimeTick, true)
	h.observe(20)
	// Handling the next input proves the preceding probe has completed.
	r.ch <- newScannerTestMessage(t, 21, "v1", message.MessageTypeInsert, true)
	h.processed(21)
	require.Nil(t, h.scanner.loadDynamicWAB())
	r.ch <- newScannerTestMessage(t, 30, "", message.MessageTypeTimeTick, true)
	require.Len(t, h.observe(30), 2)
	require.Len(t, h.backend.readPolicies(), 1)
}

func TestReplicaScannerFencedVolatileTickDoesNotDropNewTermWrites(t *testing.T) {
	wb := newTestWAB(t, newScannerTestMessage(t, 25, "", message.MessageTypeTimeTick, true))
	h := newReplicaWABHarness(t, 2)
	h.backend.readers[0].ch <- newScannerTestMessage(t, 20, "", message.MessageTypeTimeTick, true)
	h.observe(20)
	h.promote(wb, 0, newScannerTestMessage(t, 50, "", message.MessageTypeTimeTick, true))
	volatile := message.NewMVCCBarrierMessageBuilderV2().WithAllVChannel().WithNotPersisted().
		WithHeader(&message.MVCCBarrierMessageHeader{Vchannels: []string{"v1"}}).
		WithBody(&message.MVCCBarrierMessageBody{}).MustBuildMutable().
		WithTimeTick(90).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(50))
	wb.Append(nil, volatile)
	h.processed(90)
	wb.Append(nil, newScannerTestMessage(t, 100, "", message.MessageTypeTimeTick, false))
	h.processed(100)
	h.scanner.UnbindWriteAheadBuffer(wb)
	require.Equal(t, 2, receiveWABTest(t, h.backend.readSig))
	h.backend.readers[1].ch <- newScannerTestMessage(t, 70, "v1", message.MessageTypeInsert, true)
	h.backend.readers[1].ch <- newScannerTestMessage(t, 80, "", message.MessageTypeTimeTick, true)
	batch := h.observe(80)
	require.Len(t, batch, 2)
	require.Equal(t, uint64(70), batch[0].TimeTick())
}

func TestReplicaScannerTransactionSpansCatchupTailingDemote(t *testing.T) {
	tick := func(ms int64) uint64 { return tsoutil.ComposeTS(1000+ms, 0) }
	id10 := walimplstest.NewTestMessageID(10)
	tt := func(ms int64, persisted bool) message.ImmutableMessage {
		return newTimeTickTestMessage(tick(ms), persisted, walimplstest.NewTestMessageID(ms), id10)
	}
	txn := func(kind message.MessageType, ms int64) message.ImmutableMessage {
		return newTxnTestMessage(t, kind, "v1", 1, tick(ms), walimplstest.NewTestMessageID(ms), id10)
	}
	begin := txn(message.MessageTypeBeginTxn, 10)
	body12, body35 := txn(message.MessageTypeInsert, 12), txn(message.MessageTypeInsert, 35)
	commit := txn(message.MessageTypeCommitTxn, 60)
	builder := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin)).Add(body12).Add(body35)
	require.Equal(t, tick(135), builder.ExpiredTimeTick())
	require.Less(t, commit.TimeTick(), builder.ExpiredTimeTick())
	require.LessOrEqual(t, builder.ExpiredTimeTick(), tick(200))

	wb := newTestWAB(t, tt(25, true))
	h := newReplicaWABHarness(t, 2)
	r1, r2 := h.backend.readers[0], h.backend.readers[1]
	r1.ch <- begin
	r1.ch <- body12
	r1.ch <- tt(20, true)
	require.Len(t, h.observe(tick(20)), 1, "open transaction stays buffered")
	h.promote(wb, 0, tt(30, true))
	wb.Append([]message.ImmutableMessage{body35}, tt(40, true))
	require.Len(t, h.observe(tick(40)), 1)

	// This would expire the finite lease if it reached txnBuffer, and would
	// suppress Commit(60) if it advanced the physical reconnect watermark.
	wb.Append(nil, tt(200, false))
	h.processed(tick(200))
	h.scanner.UnbindWriteAheadBuffer(wb)
	require.Equal(t, 2, receiveWABTest(t, h.backend.readSig))
	require.Equal(t, options.DeliverPolicyStartFrom(id10), h.backend.readPolicies()[1])
	for _, msg := range []message.ImmutableMessage{begin, body12, tt(20, true), tt(30, true), body35, tt(40, true), commit, tt(70, true)} {
		r2.ch <- msg
	}
	batch := h.observe(tick(70))
	require.Len(t, batch, 2)
	assembled, ok := batch[0].(message.ImmutableTxnMessage)
	require.True(t, ok)
	require.Equal(t, tick(60), assembled.TimeTick())
	require.Equal(t, 2, assembled.Size())
	var bodyIDs []message.MessageID
	require.NoError(t, assembled.RangeOver(func(msg message.ImmutableMessage) error {
		bodyIDs = append(bodyIDs, msg.MessageID())
		return nil
	}))
	require.Equal(t, []message.MessageID{body12.MessageID(), body35.MessageID()}, bodyIDs)
}

func TestReplicaScannerRebindWakesTailing(t *testing.T) {
	wb1 := newTestWAB(t, newScannerTestMessage(t, 25, "", message.MessageTypeTimeTick, true))
	wb2 := newTestWAB(t, newScannerTestMessage(t, 35, "", message.MessageTypeTimeTick, true))
	h := newReplicaWABHarness(t, 2)
	h.promote(wb1, 0, newScannerTestMessage(t, 30, "", message.MessageTypeTimeTick, true))
	old := h.scanner.loadDynamicWAB()
	h.scanner.BindWriteAheadBuffer(wb2)
	require.Equal(t, 2, receiveWABTest(t, h.backend.readSig))
	require.ErrorIs(t, old.ctx.Err(), context.Canceled)
	require.Same(t, wb2, h.scanner.loadDynamicWAB().wb, "old tailing exit cannot unbind the replacement")
	_, err := wb1.PersistedTimeTick()
	require.NoError(t, err, "rebind does not close the old WAB")
	h.promote(wb2, 1, newScannerTestMessage(t, 40, "", message.MessageTypeTimeTick, true))
	wb2.Append(nil, newScannerTestMessage(t, 50, "", message.MessageTypeTimeTick, true))
	h.observe(50)
}

// Gate at Next's entry, after Do's detach check. A missing AfterFunc would
// leave this read waiting forever even if detachment happens before it parks.
func TestDynamicWABDetachWakesRead(t *testing.T) {
	for _, rebind := range []bool{false, true} {
		name := "unbind"
		if rebind {
			name = "rebind"
		}
		t.Run(name, func(t *testing.T) {
			mockey.PatchConvey("detach cancels the in-flight WAB read", t, func() {
				tt10 := newScannerTestMessage(t, 10, "", message.MessageTypeTimeTick, true)
				wb1, wb2 := newTestWAB(t, tt10), newTestWAB(t, tt10)
				s := &scannerAdaptorImpl{}
				t.Cleanup(func() { s.UnbindWriteAheadBuffer(nil) })
				s.BindWriteAheadBuffer(wb1)
				reader, err := wb1.TryReadFromExclusiveTimeTick(10)
				require.NoError(t, err)
				ts := &tailingScanner{
					switchableScannerImpl: switchableScannerImpl{logger: mlog.With(), unbindWAB: s.unbindDynamicWAB},
					reader:                reader, activeBinding: s.loadDynamicWAB(), lastConsumedMessage: tt10,
				}
				reading := make(chan struct{})
				var original func(*wab.WriteAheadBufferReader, context.Context) (message.ImmutableMessage, error)
				mockey.Mock((*wab.WriteAheadBufferReader).Next).Origin(&original).To(
					func(r *wab.WriteAheadBufferReader, ctx context.Context) (message.ImmutableMessage, error) {
						close(reading)
						return original(r, ctx)
					},
				).Build()
				ctx, cancel := context.WithCancel(t.Context())
				finished := make(chan struct{})
				var next switchableScanner
				var readErr error
				go func() {
					defer close(finished)
					next, readErr = ts.Do(ctx)
				}()
				defer func() { cancel(); receiveWABTest(t, finished) }()
				receiveWABTest(t, reading)
				if rebind {
					s.BindWriteAheadBuffer(wb2)
				} else {
					s.UnbindWriteAheadBuffer(wb1)
				}
				receiveWABTest(t, finished)
				require.NoError(t, readErr)
				require.IsType(t, &catchupScanner{}, next)
				_, err = wb1.PersistedTimeTick()
				require.NoError(t, err)
				if rebind {
					require.Same(t, wb2, s.loadDynamicWAB().wb)
				}
			})
		})
	}
}

func TestBindAndUnbindWriteAheadBufferSafety(t *testing.T) {
	wb1 := newTestWAB(t, newScannerTestMessage(t, 10, "", message.MessageTypeTimeTick, true))
	wb2 := newTestWAB(t, newScannerTestMessage(t, 10, "", message.MessageTypeTimeTick, true))
	s := &scannerAdaptorImpl{}
	t.Cleanup(func() { s.UnbindWriteAheadBuffer(nil) })
	s.BindWriteAheadBuffer(wb1)
	first := s.loadDynamicWAB()
	s.BindWriteAheadBuffer(wb1)
	require.Same(t, first, s.loadDynamicWAB(), "same pointer is a no-op")
	require.NoError(t, first.ctx.Err())
	s.BindWriteAheadBuffer(wb2)
	second := s.loadDynamicWAB()
	require.ErrorIs(t, first.ctx.Err(), context.Canceled)
	s.UnbindWriteAheadBuffer(wb1)
	s.unbindDynamicWAB(first)
	require.Same(t, second, s.loadDynamicWAB())
	require.NoError(t, second.ctx.Err())

	// Rebinding the same WAB later creates a distinct attachment (no ABA).
	s.BindWriteAheadBuffer(wb1)
	third := s.loadDynamicWAB()
	s.unbindDynamicWAB(first)
	require.Same(t, third, s.loadDynamicWAB())
	require.ErrorIs(t, second.ctx.Err(), context.Canceled)
	s.UnbindWriteAheadBuffer(wb1)
	require.Nil(t, s.loadDynamicWAB())
	require.ErrorIs(t, third.ctx.Err(), context.Canceled)

	var nilWAB *wab.WriteAheadBuffer
	for _, detach := range []func(*wab.WriteAheadBuffer){s.BindWriteAheadBuffer, s.UnbindWriteAheadBuffer} {
		s.BindWriteAheadBuffer(wb1)
		binding := s.loadDynamicWAB()
		detach(nilWAB)
		require.Nil(t, s.loadDynamicWAB())
		require.ErrorIs(t, binding.ctx.Err(), context.Canceled)
		detach(nil)
	}
	s.unbindDynamicWAB(nil)
}

func TestReplicaScannerCancellationBeforeWABCloseDoesNotRead(t *testing.T) {
	wb := newTestWAB(t, newScannerTestMessage(t, 25, "", message.MessageTypeTimeTick, true))
	h := newReplicaWABHarness(t, 1)
	h.promote(wb, 0, newScannerTestMessage(t, 30, "", message.MessageTypeTimeTick, true))
	h.scanner.Cancel()
	wb.Close()
	receiveWABTest(t, h.scanner.Done())
	require.Len(t, h.backend.readPolicies(), 1, "retirement must not open a catchup reader")
}

func TestStaticWABTailingScannerReturnsErrClosed(t *testing.T) {
	tt10 := newScannerTestMessage(t, 10, "", message.MessageTypeTimeTick, true)
	wb := newTestWAB(t, tt10)
	reader, err := wb.ReadFromExclusiveTimeTick(t.Context(), 10)
	require.NoError(t, err)
	ts := &tailingScanner{reader: reader, lastConsumedMessage: tt10}
	wb.Close()
	next, err := ts.Do(t.Context())
	require.ErrorIs(t, err, wab.ErrClosed)
	require.Nil(t, next)
}

func TestDetachedWABDoesNotDrainSnapshot(t *testing.T) {
	tt10 := newScannerTestMessage(t, 10, "", message.MessageTypeTimeTick, true)
	wb := newTestWAB(t, tt10)
	wb.Append(nil, newScannerTestMessage(t, 20, "", message.MessageTypeTimeTick, true))
	reader, err := wb.TryReadFromExclusiveTimeTick(10)
	require.NoError(t, err)
	s := &scannerAdaptorImpl{}
	s.BindWriteAheadBuffer(wb)
	binding := s.loadDynamicWAB()
	s.UnbindWriteAheadBuffer(wb)
	out := make(chan message.ImmutableMessage, 1)
	ts := &tailingScanner{
		switchableScannerImpl: switchableScannerImpl{logger: mlog.With(), msgChan: out, unbindWAB: s.unbindDynamicWAB},
		reader:                reader, activeBinding: binding, lastConsumedMessage: tt10,
	}
	next, err := ts.Do(t.Context())
	require.NoError(t, err)
	require.IsType(t, &catchupScanner{}, next)
	require.Empty(t, out, "an already detached binding must not deliver its prefetched snapshot")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	msg, err := reader.Next(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(20), msg.TimeTick(), "detached Do must not even consume the snapshot")
}

func TestDetachedWABMidSnapshotPreservesSameTickConfirmation(t *testing.T) {
	mockey.PatchConvey("mid-snapshot detach does not advance reconnect state on unconfirmed data", t, func() {
		id20 := walimplstest.NewTestMessageID(20)
		id40 := walimplstest.NewTestMessageID(40)
		id41 := walimplstest.NewTestMessageID(41)
		tt20 := newTimeTickTestMessage(20, true, id20, id20)
		ins40 := message.NewInsertMessageBuilderV1().WithVChannel("v1").
			WithHeader(&message.InsertMessageHeader{}).
			WithBody(&msgpb.InsertRequest{}).MustBuildMutable().
			WithTimeTick(40).WithLastConfirmed(id40).IntoImmutableMessage(id40)
		tt40 := newTimeTickTestMessage(40, true, id41, id20)

		wb := newTestWAB(t, tt20)
		wb.Append([]message.ImmutableMessage{ins40}, tt40)
		reader, err := wb.TryReadFromExclusiveTimeTick(20)
		require.NoError(t, err)

		s := &scannerAdaptorImpl{}
		s.BindWriteAheadBuffer(wb)
		t.Cleanup(func() { s.UnbindWriteAheadBuffer(nil) })
		binding := s.loadDynamicWAB()

		out := make(chan message.ImmutableMessage, 2)
		ts := &tailingScanner{
			switchableScannerImpl: switchableScannerImpl{logger: mlog.With(), msgChan: out, unbindWAB: s.unbindDynamicWAB},
			reader:                reader, activeBinding: binding,
			lastConsumedMessage: tt20, lastReconnectID: tt20.LastConfirmedMessageID(),
		}
		var original func(*switchableScannerImpl, context.Context, message.ImmutableMessage) error
		mockey.Mock((*switchableScannerImpl).HandleMessage).Origin(&original).To(
			func(sc *switchableScannerImpl, ctx context.Context, msg message.ImmutableMessage) error {
				if err := original(sc, ctx, msg); err != nil {
					return err
				}
				s.UnbindWriteAheadBuffer(wb)
				return nil
			},
		).Build()

		next, err := ts.Do(t.Context())
		require.NoError(t, err)
		cs, ok := next.(*catchupScanner)
		require.True(t, ok)
		require.Equal(t, options.DeliverPolicyStartFrom(id20), cs.deliverPolicy)
		require.Equal(t, uint64(20), cs.exclusiveStartTimeTick)
		require.Len(t, out, 1)
		require.Equal(t, uint64(40), (<-out).TimeTick())
	})
}

func TestReplicaScannerTailingFallbackHandlesAlterWALAndNilIDVolatile(t *testing.T) {
	tt30 := newScannerTestMessage(t, 30, "", message.MessageTypeTimeTick, true)
	wb := newTestWAB(t, tt30)
	targetStart := wp.NewWpID(&wplog.LogMessageId{SegmentId: 1, EntryId: 0})
	switchMsg := message.NewAlterWALMessageBuilderV2().WithAllVChannel().
		WithHeader(&message.AlterWALMessageHeader{TargetWalName: commonpb.WALName_WoodPecker}).
		WithBody(&message.AlterWALMessageBody{}).MustBuildMutable().
		WithTimeTick(40).WithLastConfirmed(tt30.MessageID())
	message.SetWALSwitchStart(switchMsg, targetStart)
	wb.Append(nil, switchMsg.IntoImmutableMessage(walimplstest.NewTestMessageID(40)))
	reader, err := wb.TryReadFromExclusiveTimeTick(30)
	require.NoError(t, err)
	s := &scannerAdaptorImpl{}
	s.BindWriteAheadBuffer(wb)
	t.Cleanup(func() { s.UnbindWriteAheadBuffer(nil) })
	binding := s.loadDynamicWAB()
	out := make(chan message.ImmutableMessage)
	ts := &tailingScanner{
		switchableScannerImpl: switchableScannerImpl{logger: mlog.With(), msgChan: out, unbindWAB: s.unbindDynamicWAB},
		reader:                reader, activeBinding: binding, lastConsumedMessage: tt30,
		lastReconnectID: tt30.LastConfirmedMessageID(),
	}
	type result struct {
		next switchableScanner
		err  error
	}
	done := make(chan result, 1)
	ctx, cancel := context.WithCancel(t.Context())
	finished := make(chan struct{})
	t.Cleanup(func() { cancel(); receiveWABTest(t, finished) })
	go func() {
		defer close(finished)
		next, err := ts.Do(ctx)
		done <- result{next, err}
	}()
	require.Equal(t, uint64(40), receiveWABTest(t, out).TimeTick())
	for _, tick := range []uint64{55, 60} {
		volatile := message.NewTimeTickMessageBuilderV1().WithAllVChannel().WithNotPersisted().
			WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).
			MustBuildMutable().WithTimeTick(tick).WithLastConfirmedUseMessageID().IntoImmutableMessage(nil)
		wb.Append(nil, volatile)
		require.Equal(t, tick, receiveWABTest(t, out).TimeTick())
	}
	wb.Close()
	res := receiveWABTest(t, done)
	require.NoError(t, res.err)
	cs, ok := res.next.(*catchupScanner)
	require.True(t, ok)
	require.Equal(t, options.DeliverPolicyStartFrom(targetStart), cs.deliverPolicy)
	require.Equal(t, uint64(40), cs.exclusiveStartTimeTick)
	require.Nil(t, s.loadDynamicWAB())
	require.ErrorIs(t, binding.ctx.Err(), context.Canceled)
}

func TestReplicaScannerVolatileBarrierIgnoredBeforePersistedCommit(t *testing.T) {
	replicaBuf := replica.NewBuffer(1)
	t.Cleanup(replicaBuf.Close)
	metrics := metricsutil.NewScanMetrics(types.PChannelInfo{})
	t.Cleanup(metrics.Close)
	scanMetrics := metrics.NewScannerMetrics()
	t.Cleanup(scanMetrics.Close)
	var observed []message.ImmutableMessage
	scanner := &scannerAdaptorImpl{
		replicaBuffer: replicaBuf, replicaTombstones: utility.NewTxnTombstones(),
		replicaObserve: func(batch []message.ImmutableMessage, _ uint64) { observed = append(observed, batch...) },
		logger:         mlog.With(), reorderBuffer: utility.NewReOrderBuffer(),
		pendingQueue: utility.NewPendingQueue(), txnBuffer: utility.NewTxnBuffer(mlog.With(), scanMetrics),
		metrics: scanMetrics,
	}
	ins10 := newScannerTestMessage(t, 10, "v1", message.MessageTypeInsert, true)
	volatile := message.NewMVCCBarrierMessageBuilderV2().WithAllVChannel().WithNotPersisted().
		WithHeader(&message.MVCCBarrierMessageHeader{Vchannels: []string{"v1"}}).
		WithBody(&message.MVCCBarrierMessageBody{}).MustBuildMutable().
		WithTimeTick(20).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(20))
	require.NoError(t, scanner.handleUpstream(ins10))
	require.NoError(t, scanner.handleUpstream(volatile))
	require.NoError(t, scanner.handleUpstream(newScannerTestMessage(t, 100, "", message.MessageTypeTimeTick, false)))
	require.Empty(t, observed)
	require.Zero(t, scanner.pendingQueue.Len())
	ins70 := newScannerTestMessage(t, 70, "v1", message.MessageTypeInsert, true)
	persisted := newScannerTestMessage(t, 80, "", message.MessageTypeTimeTick, true)
	require.NoError(t, scanner.handleUpstream(ins70))
	require.NoError(t, scanner.handleUpstream(persisted))
	require.Equal(t, []message.ImmutableMessage{ins10, ins70, persisted}, observed)
}

func TestReplicaScannerCMEKDemoteNeverSpillsPlaintextToDisk(t *testing.T) {
	cipherStub := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x5a}, 32)}}
	useAdaptorTestCipher(t, cipherStub)

	tick := func(ms int64) uint64 { return tsoutil.ComposeTS(2000+ms, 0) }
	id10 := walimplstest.NewTestMessageID(10)
	tt := func(ms int64, persisted bool) message.ImmutableMessage {
		return newTimeTickTestMessage(tick(ms), persisted, walimplstest.NewTestMessageID(ms), id10)
	}
	txnCtx := message.TxnContext{TxnID: 1, Keepalive: 100 * time.Millisecond}
	begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().WithTimeTick(tick(10)).WithLastConfirmed(id10).WithTxnContext(txnCtx).
		IntoImmutableMessage(walimplstest.NewTestMessageID(10))

	buildTxnInsert := func(ms int64, secret string) (plain, encrypted message.ImmutableMessage) {
		mut := message.NewInsertMessageBuilderV1().WithVChannel("v1").
			WithHeader(&message.InsertMessageHeader{CollectionId: 500}).
			WithBody(&msgpb.InsertRequest{CollectionID: 500, CollectionName: secret}).
			MustBuildMutable().WithTimeTick(tick(ms)).WithLastConfirmed(id10).WithTxnContext(txnCtx)
		encMut, err := message.EncryptMutableMessageForWAL(mut, 11, 500)
		require.NoError(t, err)
		id := walimplstest.NewTestMessageID(ms)
		return mut.IntoImmutableMessage(id), encMut.IntoImmutableMessage(id)
	}
	_, body12Enc := buildTxnInsert(12, "cmek_cold_txn_body12")
	body35Plain, body35Enc := buildTxnInsert(35, "cmek_demote_wab_txn_plaintext_secret")
	commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable().WithTimeTick(tick(60)).WithLastConfirmed(id10).WithTxnContext(txnCtx).
		IntoImmutableMessage(walimplstest.NewTestMessageID(60))

	tailPlainMut := message.NewInsertMessageBuilderV1().WithVChannel("v1").
		WithHeader(&message.InsertMessageHeader{CollectionId: 500}).
		WithBody(&msgpb.InsertRequest{CollectionID: 500, CollectionName: "cmek_demote_wab_tail_plaintext_secret"}).
		MustBuildMutable().WithTimeTick(tick(38)).WithLastConfirmed(id10)
	tailPlain := tailPlainMut.IntoImmutableMessage(walimplstest.NewTestMessageID(38))

	postDemotePlainMut := message.NewInsertMessageBuilderV1().WithVChannel("v1").
		WithHeader(&message.InsertMessageHeader{CollectionId: 500}).
		WithBody(&msgpb.InsertRequest{CollectionID: 500, CollectionName: "cmek_post_demote_ro_secret"}).
		MustBuildMutable().WithTimeTick(tick(75)).WithLastConfirmed(id10)
	postDemoteEncMut, err := message.EncryptMutableMessageForWAL(postDemotePlainMut, 11, 500)
	require.NoError(t, err)
	postDemoteEnc := postDemoteEncMut.IntoImmutableMessage(walimplstest.NewTestMessageID(75))

	spillDir := t.TempDir()
	wb := newTestWAB(t, tt(25, true))
	h := newReplicaWABHarness(t, 2,
		replica.WithCacheEnabled(false),
		replica.WithL1MaxBytes(0),
		replica.WithL2Config(spillDir, 1<<20, 4<<20),
	)
	replicaBuf := h.scanner.replicaBuffer
	writerCursor, _, err := replicaBuf.Pin(true)
	require.NoError(t, err)
	queryCursor, _, err := replicaBuf.Pin(false)
	require.NoError(t, err)
	defer queryCursor.Close()
	replicaBuf.TruncateWithID(tick(70), commit.MessageID())

	// 1. Cold catchup sees encrypted txn begin + body12, then promote binds plaintext WAB.
	r1, r2 := h.backend.readers[0], h.backend.readers[1]
	r1.ch <- begin
	r1.ch <- body12Enc
	r1.ch <- tt(20, true)
	h.observe(tick(20))
	h.promote(wb, 0, tt(30, true))

	// 2. While RW, WAB delivers uncommitted plaintext txn body35 AND standalone plaintext
	// tailPlain (kept in b.tail because writerCursor is pinned while RW).
	wb.Append([]message.ImmutableMessage{body35Plain, tailPlain}, tt(40, true))
	h.observe(tick(40))

	// 3. Demote: unbind WAB, close writerCursor, and re-enable L2 disk spill while
	// queryCursor still pins tailPlain (Path 2) and txnBuffer retains plaintext body35Plain (Path 1).
	h.scanner.UnbindWriteAheadBuffer(wb)
	require.Equal(t, 2, receiveWABTest(t, h.backend.readSig))
	writerCursor.Close()
	replicaBuf.SetCacheEnabled(true)

	// 4. After demote, physical WAL replays through Commit(60) (assembling txn with retained
	// plaintext body35Plain) and then delivers a normal RO encrypted insert (75).
	for _, msg := range []message.ImmutableMessage{
		begin, body12Enc, tt(20, true), tt(30, true), body35Enc, tt(40, true),
		commit, tt(70, true), postDemoteEnc, tt(80, true),
	} {
		r2.ch <- msg
	}
	h.observe(tick(70))
	h.observe(tick(80))

	// Wait for the encrypted post-demote batch to finish spilling to seg_*.wal.
	var files []string
	require.Eventually(t, func() bool {
		var globErr error
		files, globErr = filepath.Glob(filepath.Join(spillDir, "seg_*.wal"))
		if globErr != nil || len(files) == 0 {
			return false
		}
		info, statErr := os.Stat(files[0])
		return statErr == nil && info.Size() > 0
	}, 5*time.Second, 10*time.Millisecond, "post-demote encrypted RO batch must spill to seg_*.wal")

	for _, f := range files {
		raw, readErr := os.ReadFile(f)
		require.NoError(t, readErr)
		require.NotEmpty(t, raw)
		require.NotContains(t, string(raw), "cmek_demote_wab_txn_plaintext_secret", "WAB plaintext txn body must never appear in seg_*.wal")
		require.NotContains(t, string(raw), "cmek_demote_wab_tail_plaintext_secret", "WAB plaintext tail record must never appear in seg_*.wal")
		require.NotContains(t, string(raw), "cmek_post_demote_ro_secret", "encrypted RO record must stay encrypted in seg_*.wal")
	}

	// Cursor still sees all v1 records seamlessly across held memory and L2 disk.
	got, err := queryCursor.WindowAfterWithFilter(t.Context(), tick(1), tick(80), replica.WindowFilter{
		VChannel:      "v1",
		ExactVChannel: true,
	})
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.Equal(t, tick(38), got[0].TimeTick())
	require.Equal(t, tick(60), got[1].TimeTick())
	require.Equal(t, tick(75), got[2].TimeTick())
	require.Zero(t, cipherStub.getDecryptorCnt.Load(), "demote and spill path must not call GetDecryptor")
}
