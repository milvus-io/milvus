package partialupdate

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/redo"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

func casAutocommitUpsert(t *testing.T, readTS uint64) message.MutableMessage {
	t.Helper()
	source := message.MustAsMutableUpsertMessageV2(trackingUpsert())
	body := source.MustBody()
	// A delete-only PK must participate in exclusion and version publication.
	body.DeleteEffects[0].GetPrimaryKeys().GetIntId().Data[0] = 30
	b := message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(source.Header()).WithBody(body)
	require.NoError(t, b.AddPartialUpdateCAS(validCASMeta(readTS, 1)))
	return b.MustBuildMutable()
}

func TestCASAutocommitAdmissionAndPublication(t *testing.T) {
	for _, tc := range []struct {
		name     string
		prepare  func(*partialUpdateState)
		rejected bool
		terminal bool
	}{
		{name: "success"},
		{name: "term changed", prepare: func(s *partialUpdateState) { s.channel.Term = 2 }, rejected: true},
		{name: "same term reopened", prepare: func(s *partialUpdateState) { s.historyStartTs = 110 }, rejected: true},
		{name: "missing history floor", prepare: func(s *partialUpdateState) { s.historyStartTs = 0 }, rejected: true, terminal: true},
		{name: "insert PK conflict", prepare: func(s *partialUpdateState) { s.pkVersions.UpdateAll("v1", []any{int64(20)}, 110) }, rejected: true},
		{name: "delete PK conflict", prepare: func(s *partialUpdateState) { s.pkVersions.UpdateAll("v1", []any{int64(30)}, 110) }, rejected: true},
		{name: "collection fence", prepare: func(s *partialUpdateState) { s.fences.Update("v1", 10, 110) }, rejected: true},
		{name: "incomplete replicated transaction", prepare: func(s *partialUpdateState) { s.incompleteTxnFences.Update("v1", 110) }, rejected: true},
		{name: "forgotten write", prepare: func(s *partialUpdateState) { s.pkVersions.channel("v1").forgottenWriteTS = 110 }, rejected: true},
		{name: "read includes forgotten write", prepare: func(s *partialUpdateState) { s.pkVersions.channel("v1").forgottenWriteTS = 100 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			i := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
			t.Cleanup(i.Close)
			i.state.rowLocks = newRowLockManager()
			if tc.prepare != nil {
				tc.prepare(i.state)
			}
			msg := casAutocommitUpsert(t, 100).WithTimeTick(120)
			ctx, release, err := i.Acquire(t.Context(), msg)
			require.NoError(t, err)
			appended := false
			_, err = i.DoAppend(ctx, msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
				appended = true
				require.Empty(t, i.state.txns)
				return appendOK(ctx, msg)
			})
			release()
			require.Equal(t, !tc.rejected, appended)
			if tc.rejected {
				require.Error(t, err)
				require.Equal(t, !tc.terminal, status.AsStreamingError(err).IsPartialUpdateRetryableCAS())
				require.NoError(t, i.state.pkVersions.Verify("v1", []any{int64(10), int64(20), int64(30)}, 119, 121))
			} else {
				require.NoError(t, err)
				for _, pk := range []int64{10, 20, 30} {
					requirePartialUpdateRetryable(t, i.state.pkVersions.Verify("v1", []any{pk}, 119, 121))
				}
			}
			require.Empty(t, i.state.txns)
			requireTestRowLocksAvailable(t, i.state.rowLocks, "v1", 10, 20, 30)
		})
	}
}

func TestCASAutocommitBackendFailureDoesNotPublish(t *testing.T) {
	i := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
	t.Cleanup(i.Close)
	i.state.rowLocks = newRowLockManager()
	msg := casAutocommitUpsert(t, 100).WithTimeTick(120)
	ctx, release, err := i.Acquire(t.Context(), msg)
	require.NoError(t, err)
	_, err = i.DoAppend(ctx, msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return nil, context.Canceled // final WAL-lifecycle failure, not a transient backend retry
	})
	release()
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, i.state.pkVersions.Verify("v1", []any{int64(10), int64(20), int64(30)}, 119, 121))
	require.Empty(t, i.state.txns)
	requireTestRowLocksAvailable(t, i.state.rowLocks, "v1", 10, 20, 30)
}

func TestCASAutocommitSerializesBeforeTimeTick(t *testing.T) {
	env := newPartialUpdateChainTestEnv(t)
	readTS := env.allocateReadTS(t)
	first, second := casAutocommitUpsert(t, readTS), casAutocommitUpsert(t, readTS)
	atWAL := make(chan uint64, 1)
	finish := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(finish) })
	firstDone := make(chan error, 1)
	go func() {
		_, err := env.append(first, func(_ context.Context, msg message.MutableMessage) (message.MessageID, error) {
			atWAL <- msg.TimeTick()
			<-finish
			return env.nextMessageID(), nil
		})
		firstDone <- err
	}()
	firstTS := receiveCommitValue(t, atWAL)
	queued := make(chan struct{}, 2)
	env.buildParam.RowLock = observedCommitGuard(func(ctx context.Context, msg message.MutableMessage) (context.Context, func(), error) {
		if msg == second || msg.MessageType() == message.MessageTypeDelete {
			ctx = &commitGuardContext{Context: ctx, entered: func() { queued <- struct{}{} }}
		}
		return env.partial.Acquire(ctx, msg)
	})
	secondDone, ordinaryDone := make(chan error, 1), make(chan error, 1)
	go func() { _, err := env.append(second, nil); secondDone <- err }()
	receiveCommitValue(t, queued)
	// The independent delete effect's key is protected too. Its ordinary
	// writer cannot receive a timestamp until the first CAS publishes.
	ordinaryAtWAL := make(chan uint64, 1)
	go func() {
		_, err := env.append(newGuardTestDelete(30), func(_ context.Context, msg message.MutableMessage) (message.MessageID, error) {
			ordinaryAtWAL <- msg.TimeTick()
			return env.nextMessageID(), nil
		})
		ordinaryDone <- err
	}()
	receiveCommitValue(t, queued)
	select {
	case <-ordinaryAtWAL:
		t.Fatal("overlapping ordinary write overtook CAS")
	default:
	}
	// A disjoint write proceeds despite the active CAS and queued waiters.
	disjointAtWAL := make(chan uint64, 1)
	_, err := env.append(newGuardTestDelete(99), func(_ context.Context, msg message.MutableMessage) (message.MessageID, error) {
		disjointAtWAL <- msg.TimeTick()
		return env.nextMessageID(), nil
	})
	require.NoError(t, err)
	disjointTS := receiveCommitValue(t, disjointAtWAL)
	require.Greater(t, disjointTS, firstTS)
	once.Do(func() { close(finish) })
	require.NoError(t, receiveCommitValue(t, firstDone))
	requirePartialUpdateRetryable(t, receiveCommitValue(t, secondDone))
	require.NoError(t, receiveCommitValue(t, ordinaryDone))
	// delete(30) must allocate its TimeTick after the first CAS releases its
	// row lock, so its timestamp must be strictly later than delete(99), which
	// completed while the lock was still held.
	require.Greater(t, receiveCommitValue(t, ordinaryAtWAL), disjointTS)
	require.Empty(t, env.partial.state.txns)
	requireTestRowLocksAvailable(t, env.partial.state.rowLocks, "v1", 10, 20, 30)
}

func TestReplicatedCASAutocommitPublishesWithoutLocalProofValidation(t *testing.T) {
	i := newTestAppendInterceptor(types.PChannelInfo{Name: "secondary", Term: 999})
	t.Cleanup(i.Close)
	i.state.historyStartTs = 1000
	msg := casAutocommitUpsert(t, 100).WithTimeTick(1200)
	msg = msg.WithReplicateHeader(newChainTestReplicateHeader(1, 120))
	_, err := i.DoAppend(t.Context(), msg, appendOK)
	require.NoError(t, err)
	for _, pk := range []int64{10, 20, 30} {
		requirePartialUpdateRetryable(t, i.state.pkVersions.Verify("v1", []any{pk}, 1199, 1201))
	}
	require.Empty(t, i.state.txns)
}

func TestCASAutocommitRedoRevalidatesAndReleasesLocks(t *testing.T) {
	env := newPartialUpdateChainTestEnv(t)
	msg := casAutocommitUpsert(t, env.allocateReadTS(t))
	_, err := env.append(msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return nil, redo.ErrRedo
	})
	require.ErrorIs(t, err, redo.ErrRedo)
	firstTS := msg.TimeTick()
	requireTestRowLocksAvailable(t, env.partial.state.rowLocks, "v1", 10, 20, 30)
	require.NoError(t, env.partial.state.pkVersions.Verify("v1", []any{int64(30)}, firstTS-1, firstTS+1))
	// An ordinary writer may win while redo is preparing outside the locks.
	_, err = env.append(newGuardTestDelete(30), nil)
	require.NoError(t, err)
	_, err = env.append(msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("redo must revalidate the original snapshot before persistence")
		return nil, nil
	})
	requirePartialUpdateRetryable(t, err)
	require.Greater(t, msg.TimeTick(), firstTS)
	require.Empty(t, env.partial.state.txns)
	requireTestRowLocksAvailable(t, env.partial.state.rowLocks, "v1", 10, 20, 30)
}

func TestCASAutocommitMalformedProofRejectedBeforeLocking(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(map[bool]string{false: "invalid", true: "missing"}[missing], func(t *testing.T) {
			i := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
			t.Cleanup(i.Close)
			i.state.rowLocks = newRowLockManager()
			msg := casAutocommitUpsert(t, 100)
			typed := message.MustAsMutableUpsertMessageV2(msg)
			body := typed.MustBody()
			if missing {
				body.PartialUpdateCas = nil
			} else {
				body.PartialUpdateCas.ReadTs = 0
			}
			typed.OverwriteBody(body)
			_, _, err := i.Acquire(t.Context(), msg)
			require.True(t, status.AsStreamingError(err).IsUnrecoverable(), "%v", err)
			require.Empty(t, i.state.txns)
			requireTestRowLocksAvailable(t, i.state.rowLocks, "v1", 10, 20, 30)
		})
	}
}

func TestCASAutocommitPreShardValidatorHook(t *testing.T) {
	t.Run("conflict rejected before shard accounting", func(t *testing.T) {
		i := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
		t.Cleanup(i.Close)
		i.state.rowLocks = newRowLockManager()
		i.state.pkVersions.UpdateAll("v1", []any{int64(20)}, 110)

		msg := casAutocommitUpsert(t, 100).WithTimeTick(120)
		ctx, release, err := i.Acquire(t.Context(), msg)
		require.NoError(t, err)
		err = interceptors.ValidatePreShardWrite(ctx, msg)
		release()
		requirePartialUpdateRetryable(t, err)
		require.NoError(t, i.state.pkVersions.Verify("v1", []any{int64(10), int64(30)}, 119, 121))
		requireTestRowLocksAvailable(t, i.state.rowLocks, "v1", 10, 20, 30)
	})

	t.Run("validated attempt skips duplicate validation in DoAppend and publishes on success", func(t *testing.T) {
		i := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
		t.Cleanup(i.Close)
		i.state.rowLocks = newRowLockManager()

		msg := casAutocommitUpsert(t, 100).WithTimeTick(120)
		ctx, release, err := i.Acquire(t.Context(), msg)
		require.NoError(t, err)
		require.NoError(t, interceptors.ValidatePreShardWrite(ctx, msg))
		// Mutate state after pre-shard validation to prove DoAppend reuses the
		// validated flag rather than running validateLocalCAS a second time.
		i.state.channel.Term = 99
		_, err = i.DoAppend(ctx, msg, appendOK)
		release()
		require.NoError(t, err)
		for _, pk := range []int64{10, 20, 30} {
			requirePartialUpdateRetryable(t, i.state.pkVersions.Verify("v1", []any{pk}, 119, 121))
		}
		requireTestRowLocksAvailable(t, i.state.rowLocks, "v1", 10, 20, 30)
	})
}

func TestCASAutocommitSchemaVersionValidation(t *testing.T) {
	t.Run("nil schema version rejected", func(t *testing.T) {
		i := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
		t.Cleanup(i.Close)
		i.state.rowLocks = newRowLockManager()

		msg := casAutocommitUpsert(t, 100)
		typed := message.MustAsMutableUpsertMessageV2(msg)
		header := typed.Header()
		header.SchemaVersion = nil
		typed.OverwriteHeader(header)

		_, _, err := i.Acquire(t.Context(), msg)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable(), "%v", err)
		requireTestRowLocksAvailable(t, i.state.rowLocks, "v1", 10, 20, 30)
	})

	t.Run("explicit zero schema version accepted", func(t *testing.T) {
		i := newTestAppendInterceptor(types.PChannelInfo{Name: "p1", Term: 1})
		t.Cleanup(i.Close)
		i.state.rowLocks = newRowLockManager()

		msg := casAutocommitUpsert(t, 100).WithTimeTick(120)
		typed := message.MustAsMutableUpsertMessageV2(msg)
		header := typed.Header()
		header.SchemaVersion = proto.Int32(0)
		typed.OverwriteHeader(header)

		ctx, release, err := i.Acquire(t.Context(), msg)
		require.NoError(t, err)
		_, err = i.DoAppend(ctx, msg, appendOK)
		release()
		require.NoError(t, err)
	})
}
