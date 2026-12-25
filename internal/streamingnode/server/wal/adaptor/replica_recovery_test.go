package adaptor

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	wplog "github.com/zilliztech/woodpecker/woodpecker/log"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/autowalimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/wp"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/registry"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestReplicaRecoveryBarrier(t *testing.T) {
	l := newRecoveryTestWAL(t)
	barrier := appendRecoveryTestMessage(t, l, message.MessageTypeRecoveryBarrier, 2)
	next := appendRecoveryTestMessage(t, l, message.MessageTypeTimeTick, 3)
	for _, tc := range []struct {
		name    string
		capture bool
	}{
		{"handoff transaction state", true},
		{"missing transaction state", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buffer := replica.NewBuffer(1)
			defer buffer.Close()
			cursor, _, err := buffer.Pin(true)
			require.NoError(t, err)
			if tc.capture {
				buffer.ObserveRecoveryBarrier(barrier, utility.NewTxnBuffer(nil, nil), utility.NewTxnTombstones())
			}
			buffer.Observe([]message.ImmutableMessage{barrier, next}, 3)
			ready := make(chan struct{})
			fatal := make(chan error, 1)
			builder := &replicaRecoveryBuilder{WALImpls: l, cursor: cursor, ready: ready, onFatal: func(err error) { fatal <- err }}
			require.Same(t, l, builder.RWWALImpls())
			s := builder.Build(recovery.BuildRecoveryStreamParam{RecoveryBarrier: barrier})
			defer s.Close()
			if !tc.capture {
				require.ErrorContains(t, s.Error(), "lost writer startup barrier")
				require.ErrorIs(t, <-fatal, s.Error())
				_, ok := <-s.Chan()
				require.False(t, ok)
				return
			}
			require.Same(t, barrier, receiveRecoveryTestMessage(t, s))
			require.NotNil(t, s.TxnBuffer())
			select {
			case <-s.Chan():
				t.Fatal("writer advanced past recovery barrier before activation")
			default:
			}
			close(ready)
			require.Same(t, next, receiveRecoveryTestMessage(t, s))
			require.ErrorIs(t, s.Close(), context.Canceled)
			require.Empty(t, fatal)
		})
	}
}

type reconnectReader struct {
	traceTestScanner
	err error
}

func (r *reconnectReader) Error() error { return r.err }

func newReconnectReader(err error, messages ...message.ImmutableMessage) *reconnectReader {
	ch := make(chan message.ImmutableMessage, len(messages))
	for _, msg := range messages {
		ch <- msg
	}
	close(ch)
	return &reconnectReader{traceTestScanner: traceTestScanner{ch: ch}, err: err}
}

type reconnectBackend struct {
	recoveryPhysicalWAL
	readers []*reconnectReader
	reads   []options.DeliverPolicy
}

func (b *reconnectBackend) Close() {}

func (b *reconnectBackend) Read(_ context.Context, opt walimpls.ReadOption) (walimpls.ScannerImpls, error) {
	b.reads = append(b.reads, opt.DeliverPolicy)
	r := b.readers[0]
	b.readers = b.readers[1:]
	return r, nil
}

func TestReplicaCatchupReconnect(t *testing.T) {
	cp0 := walimplstest.NewTestMessageID(1)
	insert := newScannerTestMessage(t, 10, "v1", message.MessageTypeInsert, true)
	confirmed := recoveryTestMessage(t, message.MessageTypeTimeTick, 20).
		WithLastConfirmed(insert.MessageID()).IntoImmutableMessage(walimplstest.NewTestMessageID(11))
	targetStart := wp.NewWpID(&wplog.LogMessageId{SegmentId: 1, EntryId: 0})
	switchMsg := message.NewAlterWALMessageBuilderV2().WithAllVChannel().
		WithHeader(&message.AlterWALMessageHeader{TargetWalName: commonpb.WALName_WoodPecker}).
		WithBody(&message.AlterWALMessageBody{}).MustBuildMutable().WithTimeTick(30).WithLastConfirmed(insert.MessageID())
	message.SetWALSwitchStart(switchMsg, targetStart)
	boundary := switchMsg.IntoImmutableMessage(walimplstest.NewTestMessageID(12))
	anchor := recoveryTestMessage(t, message.MessageTypeTimeTick, 30).WithLastConfirmedUseMessageID().IntoImmutableMessage(targetStart)
	next := recoveryTestMessage(t, message.MessageTypeTimeTick, 40).WithLastConfirmed(targetStart).
		IntoImmutableMessage(wp.NewWpID(&wplog.LogMessageId{SegmentId: 1, EntryId: 1}))

	old := &reconnectBackend{recoveryPhysicalWAL: recoveryPhysicalWAL{name: cp0.WALName()}, readers: []*reconnectReader{
		newReconnectReader(io.ErrUnexpectedEOF, insert, confirmed),
		newReconnectReader(nil, insert, confirmed, boundary),
	}}
	target := &reconnectBackend{recoveryPhysicalWAL: recoveryPhysicalWAL{name: targetStart.WALName()}, readers: []*reconnectReader{
		newReconnectReader(io.ErrUnexpectedEOF), // Lose the first reader established by the linked AlterWAL.
		newReconnectReader(nil, anchor, next),
	}}
	auto := autowalimpls.New(old, func(context.Context, message.WALName, types.AccessMode) (walimpls.WALImpls, error) {
		return target, nil
	})
	defer auto.Close()
	out := make(chan message.ImmutableMessage, 10)
	s := newSwithableScanner("replica", mlog.With(), auto, nil, options.DeliverPolicyStartFrom(cp0), out, nil)
	_, err := s.Do(t.Context())
	require.NoError(t, err)
	require.Equal(t, []options.DeliverPolicy{options.DeliverPolicyStartFrom(cp0), options.DeliverPolicyStartFrom(insert.MessageID())}, old.reads)
	require.Equal(t, []options.DeliverPolicy{options.DeliverPolicyStartAfter(targetStart), options.DeliverPolicyStartFrom(targetStart)}, target.reads)
	close(out)
	var delivered []uint64
	for msg := range out {
		delivered = append(delivered, msg.TimeTick())
	}
	require.Equal(t, []uint64{10, 20, 30, 40}, delivered)
}

func TestReplicaReadRangeRejectsIncompleteStream(t *testing.T) {
	resource.InitForTest(t)
	ro := adaptImplsToROWAL(newFirstTimeTickWALImpls(nil), func() {})
	defer ro.Close()
	defer ro.availableCancel()
	for _, tc := range []struct {
		name       string
		stop, want error
	}{
		{"scanner failed", io.ErrUnexpectedEOF, io.ErrUnexpectedEOF},
		{"closed before confirmation", nil, merr.ErrServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer mockey.Mock((*scannerAdaptorImpl).produceEventLoop).Return(tc.stop).Build().UnPatch()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			got, err := ro.ReadRange(ctx, walimplstest.NewTestMessageID(10), 10, 20, "")
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, got)
		})
	}
}

func TestReplicaReadRangeTransactionAcrossCacheBoundary(t *testing.T) {
	resource.InitForTest(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	raw := newRecoveryTestWAL(t)
	anchor := appendRecoveryTestMessage(t, raw, message.MessageTypeTimeTick, 10)
	appendRecoveryTestMessage(t, raw, message.MessageTypeBeginTxn, 11)
	body := appendRecoveryTestMessage(t, raw, message.MessageTypeInsert, 12)
	appendRecoveryTestMessage(t, raw, message.MessageTypeTimeTick, 13)
	commit := appendRecoveryTestMessage(t, raw, message.MessageTypeCommitTxn, 14)
	appendRecoveryTestMessage(t, raw, message.MessageTypeTimeTick, 15)
	backend, err := registry.MustGetBuilder(message.WALNameTest).Build()
	require.NoError(t, err)
	defer backend.Close()
	channel := raw.Channel()
	channel.AccessMode, channel.Term = types.AccessModeRO, 0
	read, err := backend.Open(ctx, &walimpls.OpenOption{Channel: channel})
	require.NoError(t, err)
	ro := adaptImplsToROWAL(read, func() {})
	defer ro.Close()
	defer ro.availableCancel()
	all, err := ro.ReadRange(ctx, anchor.MessageID(), 10, 15, "")
	require.NoError(t, err)
	require.Len(t, all, 3)
	require.Equal(t, commit.MessageID(), all[1].MessageID())
	filtered, err := ro.ReadRange(ctx, anchor.MessageID(), 10, 15, "other")
	require.NoError(t, err)
	require.Len(t, filtered, 2)
	require.EqualValues(t, 13, filtered[0].TimeTick())
	require.EqualValues(t, 15, filtered[1].TimeTick())
	filtered, err = ro.ReadRange(ctx, anchor.MessageID(), 13, 14, "v1")
	require.NoError(t, err)
	require.Len(t, filtered, 1)
	require.Equal(t, commit.MessageID(), filtered[0].MessageID())
	txn := all[1].(message.ImmutableTxnMessage)
	require.Equal(t, 1, txn.Size())
	require.NoError(t, txn.RangeOver(func(m message.ImmutableMessage) error {
		require.True(t, body.MessageID().EQ(m.MessageID()))
		return nil
	}))
	// Evict only the pre-commit confirmation. The durable prefix has seen
	// BeginTxn and Insert, but only the cached suffix owns their commit.
	b := replica.NewBuffer(10, replica.WithCheckpointID(anchor.MessageID()), replica.WithRangeReader(ro), replica.WithL1MaxBytes(int64(all[1].EstimateSize()+txn.Begin().EstimateSize()+txn.Commit().EstimateSize()+all[2].EstimateSize())))
	defer b.Close()
	b.Observe(all, 15)
	c, _, err := b.Pin(true)
	require.NoError(t, err)
	defer c.Close()
	got, err := c.TakeAvailable(ctx)
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.EqualValues(t, 13, got[0].TimeTick())
	require.Same(t, txn, got[1])
	require.EqualValues(t, 15, got[2].TimeTick())
	empty, err := ro.ReadRange(ctx, anchor.MessageID(), 15, 15, "")
	require.NoError(t, err)
	require.Empty(t, empty)
	canceled, stop := context.WithCancel(ctx)
	stop()
	_, err = ro.ReadRange(canceled, anchor.MessageID(), 15, 16, "")
	require.ErrorIs(t, err, context.Canceled)
	ro.availableCancel()
	_, err = ro.ReadRange(ctx, anchor.MessageID(), 15, 16, "")
	require.ErrorIs(t, err, context.Canceled)
	ro.Close()
	_, err = ro.ReadRange(ctx, anchor.MessageID(), 15, 16, "")
	require.Error(t, err)
}

type truncatedStartWAL struct {
	walimpls.WALImpls
	firstAvailable message.MessageID
}

func (w *truncatedStartWAL) Read(ctx context.Context, opts walimpls.ReadOption) (walimpls.ScannerImpls, error) {
	opts.DeliverPolicy = options.DeliverPolicyStartFrom(w.firstAvailable)
	return w.WALImpls.Read(ctx, opts)
}

func TestReplicaReadRangeTruncatedStartRejected(t *testing.T) {
	resource.InitForTest(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	raw := newRecoveryTestWAL(t)
	begin := appendRecoveryTestMessage(t, raw, message.MessageTypeBeginTxn, 10)
	appendRecoveryTestMessage(t, raw, message.MessageTypeInsert, 12)
	commit := appendRecoveryTestMessage(t, raw, message.MessageTypeCommitTxn, 15)
	appendRecoveryTestMessage(t, raw, message.MessageTypeTimeTick, 20)
	backend, err := registry.MustGetBuilder(message.WALNameTest).Build()
	require.NoError(t, err)
	defer backend.Close()
	channel := raw.Channel()
	channel.AccessMode, channel.Term = types.AccessModeRO, 0
	read, err := backend.Open(ctx, &walimpls.OpenOption{Channel: channel})
	require.NoError(t, err)

	// Starting from a BeginTxn message must succeed even though TxnBuffer emits
	// the assembled transaction under CommitTxn.MessageID() != startID.
	direct := adaptImplsToROWAL(read, func() {})
	defer direct.Close()
	defer direct.availableCancel()
	got, err := direct.ReadRange(ctx, begin.MessageID(), 10, 20, "")
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.True(t, got[0].MessageID().EQ(commit.MessageID()))
	require.Equal(t, uint64(15), got[0].TimeTick())

	// If the backend physically truncated begin, ReadRange must reject the scan
	// with ServiceUnavailable even if the first retained tick <= after, because
	// an active transaction anchored at begin would otherwise be silently lost.
	read2, err := backend.Open(ctx, &walimpls.OpenOption{Channel: channel})
	require.NoError(t, err)
	ro := adaptImplsToROWAL(&truncatedStartWAL{
		WALImpls:       read2,
		firstAvailable: commit.MessageID(),
	}, func() {})
	defer ro.Close()
	defer ro.availableCancel()

	require.False(t, commit.MessageID().EQ(begin.MessageID()))
	got, err = ro.ReadRange(ctx, begin.MessageID(), 10, 20, "")
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Nil(t, got)
	got, err = ro.ReadRange(ctx, begin.MessageID(), 15, 20, "")
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Nil(t, got)

	// Starting from chunk 0 of a chunked message must succeed even when another
	// message is physically interleaved between chunk 0 and chunk 1.
	chunkWAL := newRecoveryTestWAL(t)
	large := message.CreateTestEmptyInsertMesage(1, nil).
		WithTimeTick(25).WithLastConfirmedUseMessageID()
	expectedPayload := large.IntoMessageProto().GetPayload()
	chunks := message.SplitIntoChunks(large, (len(expectedPayload)+1)/2)
	require.Len(t, chunks, 2)
	// The test WAL occasionally rejects an append with an injected "random
	// error" (see walimplstest.walImpls.Append); retry it the same way
	// appendRecoveryTestMessage does so the chunked layout stays deterministic.
	appendChunk := func(msg message.MutableMessage) message.MessageID {
		var id message.MessageID
		var err error
		for attempt := 0; attempt < 100; attempt++ {
			id, err = chunkWAL.Append(ctx, msg)
			if err == nil {
				return id
			}
			require.EqualError(t, err, "random error")
		}
		require.NoError(t, err)
		return id
	}
	chunk0ID := appendChunk(chunks[0])
	interleaved := appendRecoveryTestMessage(t, chunkWAL, message.MessageTypeTimeTick, 24)
	appendChunk(chunks[1])
	appendRecoveryTestMessage(t, chunkWAL, message.MessageTypeTimeTick, 30)
	chunkCh := chunkWAL.Channel()
	chunkCh.AccessMode, chunkCh.Term = types.AccessModeRO, 0
	chunkRead, err := backend.Open(ctx, &walimpls.OpenOption{Channel: chunkCh})
	require.NoError(t, err)
	chunkRO := adaptImplsToROWAL(chunkRead, func() {})
	defer chunkRO.Close()
	defer chunkRO.availableCancel()
	got, err = chunkRO.ReadRange(ctx, chunk0ID, 20, 30, "")
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.Equal(t, interleaved.TimeTick(), got[0].TimeTick())
	require.True(t, got[1].MessageID().EQ(chunk0ID))
	require.Equal(t, expectedPayload, got[1].IntoImmutableMessageProto().GetPayload())
}

func TestReplicaPromoteRecoversAfterStaleCheckpointWALTruncation(t *testing.T) {
	resource.InitForTest(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Writer persisted CP1 (tick=10), then CP2 (tick=20) and truncated WAL up to CP2
	// before Follow delivered CP2 to this RO replica.
	raw := newRecoveryTestWAL(t)
	cp1 := appendRecoveryTestMessage(t, raw, message.MessageTypeTimeTick, 10)
	cp2 := appendRecoveryTestMessage(t, raw, message.MessageTypeTimeTick, 20)
	m30 := appendRecoveryTestMessage(t, raw, message.MessageTypeTimeTick, 30)

	backend, err := registry.MustGetBuilder(message.WALNameTest).Build()
	require.NoError(t, err)
	defer backend.Close()
	channel := raw.Channel()
	channel.AccessMode, channel.Term = types.AccessModeRO, 0
	read, err := backend.Open(ctx, &walimpls.OpenOption{Channel: channel})
	require.NoError(t, err)
	ro := adaptImplsToROWAL(&truncatedStartWAL{
		WALImpls:       read,
		firstAvailable: cp2.MessageID(),
	}, func() {})
	defer ro.Close()
	defer ro.availableCancel()

	// RO buffer still holds stale CP1 and evicted (10, 30] past L1.
	b := replica.NewBuffer(10,
		replica.WithCheckpointID(cp1.MessageID()),
		replica.WithRangeReader(ro),
		replica.WithL1MaxBytes(0),
	)
	defer b.Close()
	b.Observe([]message.ImmutableMessage{cp2, m30}, 30)

	cursor, _, err := b.Pin(true)
	require.NoError(t, err)
	defer cursor.Close()

	// Before syncing catalog CP2, TakeAvailable hits the truncated CP1 start position.
	_, err = cursor.TakeAvailable(ctx)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)

	// Once Promote aligns buffer and cursor to catalog CP2, TakeAvailable succeeds.
	cursor.AdvanceToCheckpoint(cp2.TimeTick(), cp2.MessageID())
	got, err := cursor.TakeAvailable(ctx)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.EqualValues(t, 30, got[0].TimeTick())
}

type inclusiveTruncatedWAL struct {
	truncatedStartWAL
	truncatedID message.MessageID
}

func (w *inclusiveTruncatedWAL) TruncatedMessageID(_ context.Context, _ message.WALName) (message.MessageID, error) {
	return w.truncatedID, nil
}

func TestReplicaReadRangeAllowsExactInclusiveTruncation(t *testing.T) {
	resource.InitForTest(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	raw := newRecoveryTestWAL(t)
	m5 := appendRecoveryTestMessage(t, raw, message.MessageTypeTimeTick, 5)
	cp1 := appendRecoveryTestMessage(t, raw, message.MessageTypeTimeTick, 10)
	m15 := appendRecoveryTestMessage(t, raw, message.MessageTypeTimeTick, 15)
	m20 := appendRecoveryTestMessage(t, raw, message.MessageTypeTimeTick, 20)

	backend, err := registry.MustGetBuilder(message.WALNameTest).Build()
	require.NoError(t, err)
	defer backend.Close()
	channel := raw.Channel()
	channel.AccessMode, channel.Term = types.AccessModeRO, 0

	openInclusive := func(firstAvailable, truncatedID message.MessageID) *roWALAdaptorImpl {
		read, err := backend.Open(ctx, &walimpls.OpenOption{Channel: channel})
		require.NoError(t, err)
		return adaptImplsToROWAL(&inclusiveTruncatedWAL{
			truncatedStartWAL: truncatedStartWAL{WALImpls: read, firstAvailable: firstAvailable},
			truncatedID:       truncatedID,
		}, func() {})
	}

	// Exact inclusive truncation at cp1 (Woodpecker normal state): reader starts at m15 = cp1+1.
	exact := openInclusive(m15.MessageID(), cp1.MessageID())
	defer exact.Close()
	defer exact.availableCancel()
	got, err := exact.ReadRange(ctx, cp1.MessageID(), 10, 20, "")
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.EqualValues(t, 15, got[0].TimeTick())
	require.EqualValues(t, 20, got[1].TimeTick())

	// Truncation past cp1 (truncatedID = m15 > cp1): must fail with ServiceUnavailable.
	past := openInclusive(m20.MessageID(), m15.MessageID())
	defer past.Close()
	defer past.availableCancel()
	got, err = past.ReadRange(ctx, cp1.MessageID(), 10, 20, "")
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Nil(t, got)

	// Truncation strictly before cp1 (truncatedID = m5 < cp1) cannot explain skipping cp1: must fail.
	before := openInclusive(m15.MessageID(), m5.MessageID())
	defer before.Close()
	defer before.availableCancel()
	got, err = before.ReadRange(ctx, cp1.MessageID(), 10, 20, "")
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Nil(t, got)

	// Unreported truncation (truncatedID == nil): must fail.
	none := openInclusive(m15.MessageID(), nil)
	defer none.Close()
	defer none.availableCancel()
	got, err = none.ReadRange(ctx, cp1.MessageID(), 10, 20, "")
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Nil(t, got)
}

type blockingTestScanner struct {
	traceTestScanner
	rawCh chan message.ImmutableMessage
	done  chan struct{}
	once  sync.Once
}

func newBlockingTestScanner(messages ...message.ImmutableMessage) *blockingTestScanner {
	rawCh := make(chan message.ImmutableMessage, len(messages))
	for _, msg := range messages {
		rawCh <- msg
	}
	return &blockingTestScanner{
		traceTestScanner: traceTestScanner{ch: rawCh},
		rawCh:            rawCh,
		done:             make(chan struct{}),
	}
}

func (s *blockingTestScanner) Done() <-chan struct{} { return s.done }
func (s *blockingTestScanner) Error() error          { return nil }
func (s *blockingTestScanner) Close() error {
	s.once.Do(func() {
		close(s.done)
		close(s.rawCh)
	})
	return nil
}

type roSwitchBackend struct {
	recoveryPhysicalWAL
	scanners []walimpls.ScannerImpls
	reads    []options.DeliverPolicy
}

func (b *roSwitchBackend) Channel() types.PChannelInfo {
	ch := b.recoveryPhysicalWAL.Channel()
	ch.AccessMode = types.AccessModeRO
	ch.Term = 0
	return ch
}

func (b *roSwitchBackend) Close() {}

func (b *roSwitchBackend) Read(_ context.Context, opt walimpls.ReadOption) (walimpls.ScannerImpls, error) {
	b.reads = append(b.reads, opt.DeliverPolicy)
	s := b.scanners[0]
	b.scanners = b.scanners[1:]
	return s, nil
}

func TestReplicaReadRangeCrossAlterWALTargetTruncated(t *testing.T) {
	resource.InitForTest(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	cp0 := walimplstest.NewTestMessageID(1)
	startMsg := recoveryTestMessage(t, message.MessageTypeTimeTick, 10).
		WithLastConfirmedUseMessageID().IntoImmutableMessage(cp0)
	targetAnchorID := wp.NewWpID(&wplog.LogMessageId{SegmentId: 1, EntryId: 0})
	switchMsg := message.NewAlterWALMessageBuilderV2().WithAllVChannel().
		WithHeader(&message.AlterWALMessageHeader{TargetWalName: commonpb.WALName_WoodPecker}).
		WithBody(&message.AlterWALMessageBody{}).MustBuildMutable().
		WithTimeTick(20).WithLastConfirmed(cp0)
	message.SetWALSwitchStart(switchMsg, targetAnchorID)
	boundary := switchMsg.IntoImmutableMessage(walimplstest.NewTestMessageID(2))
	anchor := recoveryTestMessage(t, message.MessageTypeTimeTick, 20).
		WithLastConfirmedUseMessageID().IntoImmutableMessage(targetAnchorID)
	targetMsg := recoveryTestMessage(t, message.MessageTypeTimeTick, 30).
		WithLastConfirmed(targetAnchorID).
		IntoImmutableMessage(wp.NewWpID(&wplog.LogMessageId{SegmentId: 1, EntryId: 1}))

	// 1. Target WAL retains anchor: ReadRange switches cleanly and excludes the anchor.
	oldOK := &roSwitchBackend{
		recoveryPhysicalWAL: recoveryPhysicalWAL{name: cp0.WALName()},
		scanners:            []walimpls.ScannerImpls{newBlockingTestScanner(startMsg, boundary)},
	}
	targetOK := &roSwitchBackend{
		recoveryPhysicalWAL: recoveryPhysicalWAL{name: targetAnchorID.WALName()},
		scanners:            []walimpls.ScannerImpls{newBlockingTestScanner(anchor, targetMsg)},
	}
	roOK := adaptImplsToROWAL(autowalimpls.New(oldOK, func(context.Context, message.WALName, types.AccessMode) (walimpls.WALImpls, error) {
		return targetOK, nil
	}), func() {})
	defer roOK.Close()
	defer roOK.availableCancel()

	got, err := roOK.ReadRange(ctx, cp0, 10, 30, "")
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.EqualValues(t, 20, got[0].TimeTick())
	require.EqualValues(t, 30, got[1].TimeTick())
	require.Equal(t, []options.DeliverPolicy{options.DeliverPolicyStartFrom(targetAnchorID)}, targetOK.reads)

	// 2. Target WAL truncated past anchor (first physical record is targetMsg > anchor):
	// ReadRange must fail immediately with ServiceUnavailable instead of silently skipping the gap.
	oldTrunc := &roSwitchBackend{
		recoveryPhysicalWAL: recoveryPhysicalWAL{name: cp0.WALName()},
		scanners:            []walimpls.ScannerImpls{newBlockingTestScanner(startMsg, boundary)},
	}
	targetTrunc := &roSwitchBackend{
		recoveryPhysicalWAL: recoveryPhysicalWAL{name: targetAnchorID.WALName()},
		scanners:            []walimpls.ScannerImpls{newBlockingTestScanner(targetMsg)},
	}
	roTrunc := adaptImplsToROWAL(autowalimpls.New(oldTrunc, func(context.Context, message.WALName, types.AccessMode) (walimpls.WALImpls, error) {
		return targetTrunc, nil
	}), func() {})
	defer roTrunc.Close()
	defer roTrunc.availableCancel()

	got, err = roTrunc.ReadRange(ctx, cp0, 10, 30, "")
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.ErrorIs(t, err, walimpls.ErrReplayStartTruncated)
	require.Nil(t, got)
	require.Equal(t, []options.DeliverPolicy{options.DeliverPolicyStartFrom(targetAnchorID)}, targetTrunc.reads)
}

func TestCatchupScannerRetriesServiceUnavailable(t *testing.T) {
	cp0 := walimplstest.NewTestMessageID(1)
	m10 := recoveryTestMessage(t, message.MessageTypeTimeTick, 10).
		WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(2))
	m20 := recoveryTestMessage(t, message.MessageTypeTimeTick, 20).
		WithLastConfirmed(m10.MessageID()).IntoImmutableMessage(walimplstest.NewTestMessageID(3))

	// A non-replay scanner hitting a transient ServiceUnavailable (e.g., rmq consumer
	// unexpected channel closed) must retry and recreate the reader instead of matching
	// walimpls.ErrReplayStartTruncated and terminating.
	backend := &reconnectBackend{
		recoveryPhysicalWAL: recoveryPhysicalWAL{name: cp0.WALName()},
		readers: []*reconnectReader{
			newReconnectReader(merr.WrapErrServiceUnavailable("mq consumer unexpected channel closed"), m10),
			newReconnectReader(nil, m10, m20),
		},
	}
	out := make(chan message.ImmutableMessage, 4)
	s := newSwithableScanner("normal", mlog.With(), backend, nil, options.DeliverPolicyStartFrom(cp0), out, nil)
	_, err := s.Do(t.Context())
	require.NoError(t, err)
	require.Len(t, backend.reads, 2)
	close(out)
	var ticks []uint64
	for msg := range out {
		ticks = append(ticks, msg.TimeTick())
	}
	require.Equal(t, []uint64{10, 20}, ticks)
}
