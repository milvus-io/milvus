package adaptor

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	pulsarclient "github.com/apache/pulsar-client-go/pulsar"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	wplog "github.com/zilliztech/woodpecker/woodpecker/log"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/autowalimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/pulsar"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/wp"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type recoveryPhysicalWAL struct {
	walimpls.WALImpls
	name message.WALName
}

func (w *recoveryPhysicalWAL) WALName() message.WALName { return w.name }
func (*recoveryPhysicalWAL) Channel() types.PChannelInfo {
	return types.PChannelInfo{Name: "physical-recovery", Term: 1, AccessMode: types.AccessModeRW}
}
func (*recoveryPhysicalWAL) Close() { panic("mockey") }

func TestRecoveryBuilderWriterOwnership(t *testing.T) {
	for _, scenario := range []string{"success", "open_error", "barrier_error"} {
		t.Run(scenario, func(t *testing.T) {
			mockey.PatchConvey(scenario, t, func() {
				resource.InitForTest(t)
				old := &recoveryPhysicalWAL{name: message.WALNamePulsar}
				target := &recoveryPhysicalWAL{name: message.WALNameWoodpecker}
				closed := map[message.WALName]int{}
				mockey.Mock((*recoveryPhysicalWAL).Close).To(func(w *recoveryPhysicalWAL) { closed[w.name]++ }).Build()
				opens, probes := 0, 0
				auto := autowalimpls.New(old, func(_ context.Context, name message.WALName, mode types.AccessMode) (walimpls.WALImpls, error) {
					opens++
					require.Equal(t, target.name, name)
					require.Equal(t, types.AccessModeRW, mode)
					if scenario == "open_error" {
						return nil, context.DeadlineExceeded
					}
					return target, nil
				})
				ro := adaptImplsToROWAL(auto, func() {})
				resources := &walOpenResources{roWAL: ro}
				defer resources.Close()
				builder := newRecoveryStreamBuilder(ro, nil, make(chan struct{}))
				start := wp.NewWpID(&wplog.LogMessageId{SegmentId: 1, EntryId: 0})
				barrier := recoveryTestMessage(t, message.MessageTypeRecoveryBarrier, 100).WithLastConfirmed(start).IntoImmutableMessage(wp.NewWpID(&wplog.LogMessageId{SegmentId: 1, EntryId: 1}))
				mockey.Mock(sendFirstTimeTick).To(func(_ context.Context, w walimpls.WALImpls, last message.MessageID) (message.ImmutableMessage, error) {
					require.Equal(t, 1, opens, "writer acquired before allocating barrier")
					require.Same(t, auto, w)
					require.Equal(t, target.name, w.WALName())
					require.True(t, start.EQ(last))
					probes++
					if scenario == "barrier_error" {
						return nil, context.DeadlineExceeded
					}
					return barrier, nil
				}).Build()
				result, err := builder.SwitchWAL(context.Background(), start)
				if scenario != "success" {
					require.Error(t, err)
					require.Nil(t, result)
					require.Same(t, auto, builder.RWWALImpls())
					resources.Close()
					if scenario == "barrier_error" {
						require.Equal(t, 1, closed[target.name])
					} else {
						require.Zero(t, probes)
						require.Zero(t, closed[target.name])
					}
					require.Equal(t, 1, closed[old.name], "the opener closes all owned handles through auto")
					return
				}
				require.NoError(t, err)
				require.Same(t, barrier, result)
				require.Same(t, auto, builder.RWWALImpls())
				_, err = builder.SwitchWAL(context.Background(), start)
				require.NoError(t, err)
				require.Equal(t, 1, opens, "revisits reuse the owned writer")
				require.Equal(t, 2, probes, "every leg gets a fresh barrier")
				require.Equal(t, target.name, auto.WALName())
				resources.Release()
				resources.Close()
				require.Empty(t, closed)
				ro.Close()
				require.Equal(t, map[message.WALName]int{old.name: 1, target.name: 1}, closed)
			})
		})
	}
}

func TestRecoveryScannerStopsAtSwitchWithAuto(t *testing.T) {
	resource.InitForTest(t)
	l := newRecoveryTestWAL(t)
	first := appendRecoveryTestMessage(t, l, message.MessageTypeTimeTick, 10)
	target := wp.NewWpID(&wplog.LogMessageId{SegmentId: 1, EntryId: 0})
	marker := message.NewAlterWALMessageBuilderV2().WithHeader(&message.AlterWALMessageHeader{TargetWalName: commonpb.WALName_WoodPecker}).WithBody(&message.AlterWALMessageBody{}).WithAllVChannel().MustBuildMutable().WithTimeTick(20).WithLastConfirmed(first.MessageID())
	message.SetWALSwitchStart(marker, target)
	for {
		if _, err := l.Append(context.Background(), marker); err == nil {
			break
		} else {
			require.EqualError(t, err, "random error")
		}
	}
	probe := appendRecoveryTestMessage(t, l, message.MessageTypeRecoveryBarrier, 100)
	auto := autowalimpls.New(l, func(ctx context.Context, _ message.WALName, mode types.AccessMode) (walimpls.WALImpls, error) {
		require.Equal(t, types.AccessModeRO, mode, "reader traversal must not acquire the next writer")
		<-ctx.Done()
		return nil, ctx.Err()
	})
	ro := adaptImplsToROWAL(auto, func() {})
	defer ro.Close()
	stream := newRecoveryStreamBuilder(ro, nil, make(chan struct{})).Build(recovery.BuildRecoveryStreamParam{
		StartCheckpoint: first.MessageID(), RecoveryBarrier: probe, StopAtWALSwitch: true,
	})
	defer stream.Close()
	require.EqualValues(t, 10, receiveRecoveryTestMessage(t, stream).TimeTick())
	require.EqualValues(t, 20, receiveRecoveryTestMessage(t, stream).TimeTick())
	select {
	case m := <-stream.Chan():
		t.Fatalf("old probe leaked past AlterWAL: %v", m)
	case <-time.After(30 * time.Millisecond):
	}
	require.Nil(t, stream.TxnBuffer(), "old probe must not capture final recovery snapshot")
}

type recoveryPhysicalOpener struct{ walimpls.OpenerImpls }

func (*recoveryPhysicalOpener) Open(context.Context, *walimpls.OpenOption) (walimpls.WALImpls, error) {
	panic("mockey")
}

func TestRecoveryBackendOpenerPreservesAccessMode(t *testing.T) {
	mockey.PatchConvey("historical reads never acquire a writer; open failures propagate", t, func() {
		original := types.PChannelInfo{Name: "physical-recovery", Term: 42, AccessMode: types.AccessModeRW}
		target := &recoveryPhysicalWAL{name: message.WALNameWoodpecker}
		physical := &recoveryPhysicalOpener{}
		resolve := mockey.Mock((*openerAdaptorImpl).getOrCreateOpenerImpl).To(func(_ *openerAdaptorImpl, _ context.Context, name message.WALName) (walimpls.OpenerImpls, error) {
			require.Equal(t, target.name, name)
			return physical, nil
		}).Build()
		var got types.PChannelInfo
		open := mockey.Mock((*recoveryPhysicalOpener).Open).To(func(_ context.Context, opt *walimpls.OpenOption) (walimpls.WALImpls, error) {
			got = opt.Channel
			return target, nil
		}).Build()
		route := (&openerAdaptorImpl{}).backendOpener(original)
		for _, mode := range []types.AccessMode{types.AccessModeRO, types.AccessModeRW} {
			result, err := route(context.Background(), target.name, mode)
			require.NoError(t, err)
			require.Same(t, target, result)
			expected := original
			expected.AccessMode = mode
			require.Equal(t, expected, got)
		}
		open.UnPatch()
		mockey.Mock((*recoveryPhysicalOpener).Open).Return(nil, context.Canceled).Build()
		_, err := route(context.Background(), target.name, types.AccessModeRW)
		require.ErrorIs(t, err, context.Canceled)
		resolve.UnPatch()
		mockey.Mock((*openerAdaptorImpl).getOrCreateOpenerImpl).Return(nil, context.DeadlineExceeded).Build()
		_, err = route(context.Background(), target.name, types.AccessModeRW)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func TestRecoveredWALAcceptsHistoricalReadOptions(t *testing.T) {
	target := &recoveryPhysicalWAL{name: message.WALNameWoodpecker}
	auto := autowalimpls.New(target, nil)
	reader := &roWALAdaptorImpl{roWALImpls: auto}
	id := pulsar.NewPulsarID(pulsarclient.NewMessageID(1, 0, 0, 0))
	for _, policy := range []options.DeliverPolicy{options.DeliverPolicyStartFrom(id), options.DeliverPolicyStartAfter(id)} {
		require.NoError(t, reader.checkReadOptWALName(wal.ReadOption{DeliverPolicy: policy}))
	}
}

func TestReplicaPromotionFollowsDurableSwitch(t *testing.T) {
	for _, caughtUp := range []bool{false, true} {
		t.Run(fmt.Sprintf("reader_caught_up_%t", caughtUp), func(t *testing.T) {
			mockey.PatchConvey("select the writer witnessed by the live scanner", t, func() {
				old := &recoveryPhysicalWAL{name: message.WALNamePulsar}
				target := &recoveryPhysicalWAL{name: message.WALNameWoodpecker}
				start := wp.NewWpID(&wplog.LogMessageId{SegmentId: 1, EntryId: 0})
				buf := replica.NewBuffer(10)
				defer buf.Close()
				cursor, _, err := buf.Pin(true)
				require.NoError(t, err)
				defer cursor.Close()
				if caughtUp {
					buf.ObserveSwitch(20, start)
					buf.Truncate(30)
				}
				var activated message.WALName
				activate := func(_ context.Context, name message.WALName) error {
					activated = name
					return nil
				}
				auto := autowalimpls.New(old, func(_ context.Context, name message.WALName, mode types.AccessMode) (walimpls.WALImpls, error) {
					require.Equal(t, target.name, activated, "check grace before opening the linked writer")
					require.Equal(t, target.name, name)
					require.Equal(t, types.AccessModeRW, mode)
					return target, nil
				})
				builder := newRecoveryStreamBuilder(&roWALAdaptorImpl{roWALImpls: auto}, nil, nil)
				var probes []message.WALName
				mockey.Mock(sendFirstTimeTick).To(func(_ context.Context, l walimpls.WALImpls, anchor message.MessageID) (message.ImmutableMessage, error) {
					probes = append(probes, l.WALName())
					if l.WALName() == old.name {
						// The old probe was appended past the link. It never appears
						// on this logical scanner, even though Append succeeded.
						buf.ObserveSwitch(20, start)
						return recoveryTestMessage(t, message.MessageTypeRecoveryBarrier, 30).IntoImmutableMessage(pulsar.NewPulsarID(pulsarclient.NewMessageID(1, 3, 0, 0))), nil
					}
					require.True(t, start.EQ(anchor))
					probe := recoveryTestMessage(t, message.MessageTypeRecoveryBarrier, 40).IntoImmutableMessage(wp.NewWpID(&wplog.LogMessageId{SegmentId: 1, EntryId: 2}))
					buf.ObserveRecoveryBarrier(probe, utility.NewTxnBuffer(nil, nil), utility.NewTxnTombstones())
					buf.Observe([]message.ImmutableMessage{probe}, 40)
					return probe, nil
				}).Build()
				result, err := prepareReplicaWriter(t.Context(), builder, cursor, buf, nil, activate)
				require.NoError(t, err)
				require.Equal(t, target.name, result.WALName())
				if caughtUp {
					require.Equal(t, []message.WALName{target.name}, probes)
				} else {
					require.Equal(t, []message.WALName{old.name, target.name}, probes)
				}
				require.Equal(t, target.name, builder.RWWALImpls().WALName())
			})
		})
	}
}

func TestColdReplicaSwitchOpenFailure(t *testing.T) {
	buf := replica.NewBuffer(10)
	defer buf.Close()
	cursor, _, err := buf.Pin(true)
	require.NoError(t, err)
	defer cursor.Close()
	buf.ObserveSwitch(20, wp.NewWpID(&wplog.LogMessageId{SegmentId: 1, EntryId: 0}))
	old := &recoveryPhysicalWAL{name: message.WALNamePulsar}
	auto := autowalimpls.New(old, func(_ context.Context, name message.WALName, mode types.AccessMode) (walimpls.WALImpls, error) {
		require.Equal(t, message.WALNameWoodpecker, name)
		require.Equal(t, types.AccessModeRW, mode)
		return nil, context.DeadlineExceeded
	})
	builder := newRecoveryStreamBuilder(&roWALAdaptorImpl{roWALImpls: auto}, nil, nil)
	probe, err := prepareReplicaWriter(t.Context(), builder, cursor, buf, nil, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, probe)
}

func TestPromotionRejectsLateSwitch(t *testing.T) {
	opener, _, _ := coldReplicaTestOpener(t)
	buf := replica.NewBuffer(10)
	defer buf.Close()
	reader := &roWALAdaptorImpl{replicaBuffer: buf, replicaOpener: opener}
	id := pulsar.NewPulsarID(pulsarclient.NewMessageID(1, 0, 0, 0))
	snapshot := &recovery.FrozenSnapshot{
		WriterCatalog: resource.Resource().StreamingNodeCatalog(),
		Checkpoint:    (&utility.WALCheckpoint{MessageID: id, TimeTick: 10, Magic: utility.RecoveryMagicRecoveryStorageV2}).IntoProto(),
	}
	defer mockey.Mock(recovery.PrepareWriterSnapshot).Return(snapshot, nil).Build().UnPatch()
	old := &recoveryPhysicalWAL{name: message.WALNamePulsar}
	defer mockey.Mock((*openerAdaptorImpl).getOrCreateOpenerImpl).Return(&recoveryPhysicalOpener{}, nil).Build().UnPatch()
	defer mockey.Mock((*recoveryPhysicalOpener).Open).Return(old, nil).Build().UnPatch()
	defer mockey.Mock((*recoveryPhysicalWAL).Close).Return().Build().UnPatch()
	defer mockey.Mock(sendFirstTimeTick).To(func(context.Context, walimpls.WALImpls, message.MessageID) (message.ImmutableMessage, error) {
		buf.ObserveSwitch(20, wp.NewWpID(&wplog.LogMessageId{SegmentId: 1, EntryId: 0}))
		return recoveryTestMessage(t, message.MessageTypeRecoveryBarrier, 30).IntoImmutableMessage(id), nil
	}).Build().UnPatch()
	switchWAL := mockey.Mock((*recoveryStreamBuilderImpl).SwitchWAL).Return(nil, context.Canceled).Build()
	defer switchWAL.UnPatch()
	target := types.PChannelInfo{Name: "p", Term: 2, WALReplicaID: 10, AccessMode: types.AccessModeRW}
	var activated []message.WALName
	writer, err := reader.Promote(t.Context(), target, func(_ context.Context, name message.WALName) error {
		activated = append(activated, name)
		if name == message.WALNameWoodpecker {
			return context.DeadlineExceeded
		}
		return nil
	})
	require.Nil(t, writer)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, wal.ErrWriterTermConsumed)
	require.Equal(t, []message.WALName{message.WALNamePulsar, message.WALNameWoodpecker}, activated)
	require.Zero(t, switchWAL.Times())
}

// A failed staging or authority check must leave the read side usable and
// release the recovery pin so that the next checkpoint can truncate the tail.
func TestReplicaPromotionReleasesPin(t *testing.T) {
	for _, staleCheckpoint := range []bool{false, true} {
		t.Run(fmt.Sprintf("stale_checkpoint_%t", staleCheckpoint), func(t *testing.T) {
			mockey.PatchConvey("keep the reader on a failed promotion", t, func() {
				const floor = 10
				buffer := replica.NewBuffer(floor)
				reader := &roWALAdaptorImpl{replicaBuffer: buffer}
				checkpoint := &streamingpb.WALCheckpoint{TimeTick: floor, MessageId: pulsar.NewPulsarID(pulsarclient.NewMessageID(1, 0, 0, 0)).IntoProto()}
				if staleCheckpoint {
					checkpoint.TimeTick--
				}
				mockey.Mock(recovery.ClaimWriterSnapshot).Return(&recovery.FrozenSnapshot{Checkpoint: checkpoint}, nil).Build()
				buffer.Observe(nil, floor+1)
				var activated bool
				writer, err := reader.Promote(t.Context(), types.PChannelInfo{}, func(context.Context, message.WALName) error {
					activated = true
					return context.Canceled
				})
				require.Error(t, err)
				require.Nil(t, writer)
				require.Equal(t, !staleCheckpoint, activated)
				buffer.Truncate(floor + 1)
				cursor, actual, err := buffer.Pin(false)
				require.NoError(t, err)
				defer cursor.Close()
				require.EqualValues(t, floor+1, actual)
			})
		})
	}
}

func TestPromotionBackendRetry(t *testing.T) {
	busy := merr.WrapErrServiceUnavailable("ProducerBusy")
	unmatched := status.NewUnmatchedChannelTerm("p", 2, 3)
	for _, tc := range []struct {
		name                        string
		openErr, writerErr, wantErr error
		cancelAfter                 time.Duration
		switchBackend, supersede    bool
		readerFails                 bool
		attempts                    int
		elapsed                     time.Duration
	}{
		{name: "broker releases producer", attempts: 6, elapsed: 3400 * time.Millisecond},
		{name: "AlterWAL during backoff", switchBackend: true, attempts: 2, elapsed: 200 * time.Millisecond},
		{name: "cancel during backoff", cancelAfter: 50 * time.Millisecond, attempts: 1, elapsed: 50 * time.Millisecond, wantErr: context.Canceled},
		{name: "reader unavailable before open", readerFails: true, wantErr: context.Canceled},
		{name: "reader fails during open", readerFails: true, attempts: 1, wantErr: context.Canceled},
		{name: "reader fails during backoff", readerFails: true, cancelAfter: 50 * time.Millisecond, attempts: 1, elapsed: 50 * time.Millisecond, wantErr: context.Canceled},
		{name: "grant superseded before retry", supersede: true, attempts: 1, elapsed: 200 * time.Millisecond, wantErr: unmatched},
		{name: "unrecoverable", openErr: status.NewUnrecoverableError("permanent"), attempts: 1},
		{name: "integrity", openErr: merr.ErrDataIntegrity, attempts: 1},
		{name: "term consumed", openErr: wal.ErrWriterTermConsumed, attempts: 1},
		{name: "writer recovery failed", writerErr: wal.ErrWriterTermConsumed, attempts: 1, wantErr: wal.ErrWriterTermConsumed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				target := types.PChannelInfo{Name: "p", Term: 2, WALReplicaID: 10, AccessMode: types.AccessModeRW}
				buffer := replica.NewBuffer(10)
				defer buffer.Close()
				buffer.Observe(nil, 11)
				primary, linked := &recoveryPhysicalOpener{}, &recoveryPhysicalOpener{}
				reader := &roWALAdaptorImpl{replicaBuffer: buffer, replicaOpener: &openerAdaptorImpl{openerCache: map[message.WALName]walimpls.OpenerImpls{
					message.WALNamePulsar: primary, message.WALNameWoodpecker: linked,
				}}}
				if tc.readerFails {
					reader.availableCtx, reader.availableCancel = context.WithCancel(t.Context())
					defer reader.availableCancel()
					if tc.attempts == 0 {
						reader.availableCancel()
					}
				}
				id := pulsar.NewPulsarID(pulsarclient.NewMessageID(1, 0, 0, 0))
				snapshot := &recovery.FrozenSnapshot{Checkpoint: &streamingpb.WALCheckpoint{TimeTick: 10, MessageId: id.IntoProto()}}
				prepare := mockey.Mock(recovery.PrepareWriterSnapshot).Return(snapshot, nil).Build()
				defer prepare.UnPatch()
				closeSnapshot := mockey.Mock((*recovery.FrozenSnapshot).Close).Return().Build()
				defer closeSnapshot.UnPatch()
				start := time.Now()
				var calls []time.Duration
				var activated []message.WALName
				backend := &recoveryPhysicalWAL{}
				open := mockey.Mock((*recoveryPhysicalOpener).Open).To(func(o *recoveryPhysicalOpener, _ context.Context, opt *walimpls.OpenOption) (walimpls.WALImpls, error) {
					require.Equal(t, target, opt.Channel)
					calls = append(calls, time.Since(start))
					require.Equal(t, len(calls), len(activated))
					require.Zero(t, closeSnapshot.Times())
					if tc.switchBackend && len(calls) > 1 {
						require.Same(t, linked, o)
						require.Equal(t, message.WALNameWoodpecker, activated[len(calls)-1])
					} else {
						require.Same(t, primary, o)
						require.Equal(t, message.WALNamePulsar, activated[len(calls)-1])
					}
					require.LessOrEqual(t, len(calls), tc.attempts)
					if tc.openErr != nil {
						return nil, tc.openErr
					}
					if tc.readerFails && tc.cancelAfter == 0 {
						reader.availableCancel()
						return nil, busy
					}
					if tc.cancelAfter > 0 || tc.supersede || len(calls) < tc.attempts {
						return nil, busy
					}
					return backend, nil
				}).Build()
				defer open.UnPatch()
				writer := &roWALAdaptorImpl{}
				finish := mockey.Mock((*openerAdaptorImpl).openWriter).To(func(_ context.Context, got walimpls.WALImpls, _ *wal.OpenOption, _ *roWALAdaptorImpl, cursor *replica.RecoveryCursor, frozen *recovery.FrozenSnapshot, activate func(context.Context, message.WALName) error) (wal.WAL, error) {
					require.NotNil(t, activate)
					require.Same(t, backend, got)
					require.Same(t, snapshot, frozen)
					if tc.writerErr != nil {
						return nil, tc.writerErr
					}
					cursor.Close()
					return writer, nil
				}).Build()
				defer finish.UnPatch()
				if tc.cancelAfter > 0 {
					stop := cancel
					if tc.readerFails {
						stop = reader.availableCancel
					}
					time.AfterFunc(tc.cancelAfter, stop)
				}
				if tc.switchBackend {
					time.AfterFunc(100*time.Millisecond, func() { buffer.ObserveSwitch(11, wp.NewWpID(&wplog.LogMessageId{SegmentId: 1, EntryId: 0})) })
				}
				got, err := reader.Promote(ctx, target, func(_ context.Context, name message.WALName) error {
					activated = append(activated, name)
					buffer.Truncate(11)
					floor, _ := buffer.Floor()
					require.EqualValues(t, 10, floor)
					if tc.supersede && len(activated) > 1 {
						return unmatched
					}
					return nil
				})
				if tc.readerFails {
					require.NoError(t, ctx.Err())
					require.ErrorIs(t, err, reader.availableCtx.Err())
				}
				buffer.Truncate(11)
				require.Equal(t, tc.elapsed, time.Since(start))
				require.Equal(t, 1, prepare.Times())
				require.Equal(t, 1, closeSnapshot.Times())
				require.Len(t, calls, tc.attempts)
				if tc.attempts == 6 {
					require.Equal(t, []time.Duration{0, 200 * time.Millisecond, 600 * time.Millisecond, 1400 * time.Millisecond, 2400 * time.Millisecond, 3400 * time.Millisecond}, calls)
				}
				if tc.openErr != nil {
					require.ErrorIs(t, err, tc.openErr)
				} else {
					require.ErrorIs(t, err, tc.wantErr)
				}
				if err == nil {
					require.Same(t, writer, got)
				} else {
					require.Nil(t, got)
				}
				if err == nil || tc.writerErr != nil {
					require.Equal(t, 1, finish.Times())
				} else {
					require.Zero(t, finish.Times())
				}
				floor, _ := buffer.Floor()
				require.EqualValues(t, 11, floor)
			})
		})
	}
}
