package adaptor

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	wplog "github.com/zilliztech/woodpecker/woodpecker/log"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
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
