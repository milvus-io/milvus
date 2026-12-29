package walmanager

import (
	"context"
	"path"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/internal/json"
	clientmanager "github.com/milvus-io/milvus/internal/streamingnode/client/manager"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type handoffTestWAL struct {
	replicaTestWAL
	reader  *handoffTestWAL
	samples int
}

func (w *handoffTestWAL) PersistedTimeTick() (uint64, error) {
	w.samples++
	if w.samples == 1 {
		return 0, context.DeadlineExceeded
	}
	return 100, nil
}

func (w *handoffTestWAL) PrepareHandoff(context.Context) error { return nil }
func (w *handoffTestWAL) SealHandoff(context.Context) error    { return nil }
func (w *handoffTestWAL) Demote() wal.WAL                      { return w.reader }
func (w *handoffTestWAL) WaitThrough(context.Context, uint64) error {
	panic("unexpected catch-up")
}

func (w *handoffTestWAL) Promote(_ context.Context, _ types.PChannelInfo, _ func(context.Context, message.WALName) error) (wal.WAL, error) {
	panic("unexpected promotion")
}

func TestHandoffSourceCompletesSealAfterCallerDisconnects(t *testing.T) {
	mockey.PatchConvey("the admitted Seal drains on the lifetime of the source", t, func() {
		reader := &handoffTestWAL{}
		writer := &handoffTestWAL{reader: reader}
		writer.channel = types.PChannelInfo{Name: "p", WALReplicaID: 10, AccessMode: types.AccessModeRW, Term: 7}
		authority := &streamingpb.WALReplicaTopology{
			Pchannel: "p", Revision: 2, WriterReplicaId: 20, WriterTerm: 8,
			Members: []*streamingpb.WALReplicaPlacement{{NodeId: 1, WalReplicaId: 10}, {NodeId: 2, WalReplicaId: 20}},
		}
		reader.channel = types.PChannelInfo{Name: "p", WALReplicaID: 10, AccessMode: types.AccessModeRO}
		r := &localReplica{id: 10, instance: writer, target: replicaTarget{channel: reader.channel, topology: authority}}
		caller, disconnect := context.WithCancel(context.Background())
		defer disconnect()
		seals := 0
		mockey.Mock((*handoffTestWAL).SealHandoff).To(func(_ *handoffTestWAL, ctx context.Context) error {
			disconnect()
			seals++
			return ctx.Err()
		}).Build()
		publications := 0
		publishing, release := make(chan struct{}), make(chan struct{})
		control := newReplicaControl(1, nil, func(ctx context.Context, name string, advertisement *streamingpb.WALAdvertisement) error {
			publications++
			close(publishing)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			require.NoError(t, ctx.Err())
			require.Equal(t, "p", name)
			require.EqualValues(t, 10, advertisement.WalReplicaId)
			require.Nil(t, advertisement.WriterTerm)
			return nil
		})
		defer control.Close()
		control.locals["p"] = r
		control.authority = func(context.Context, string) (*streamingpb.WALReplicaTopology, error) { return authority, nil }
		req := &streamingpb.WALHandoffRequest{Pchannel: "p", TargetTerm: 8}
		require.Error(t, control.SealHandoff(caller, req, 2))
		require.Error(t, control.CatchupHandoff(caller, req, 2))
		tick, err := control.PreparingHandoff(caller, req, 2)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Zero(t, tick)
		require.Error(t, control.CatchupHandoff(caller, req, 2))
		for range 2 {
			tick, err = control.PreparingHandoff(caller, req, 2)
			require.NoError(t, err)
			require.EqualValues(t, 100, tick)
		}
		require.Equal(t, 2, writer.samples)
		require.Error(t, control.SealHandoff(caller, req, 2))
		require.NoError(t, control.CatchupHandoff(caller, req, 2))
		require.NoError(t, control.CatchupHandoff(caller, req, 2))
		require.NoError(t, control.SealHandoff(caller, req, 2))
		require.ErrorIs(t, caller.Err(), context.Canceled)
		<-publishing
		// A lost Seal reply can be replayed while session I/O is blocked.
		replayed := make(chan error, 1)
		go func() { replayed <- control.SealHandoff(t.Context(), req, 2) }()
		select {
		case err := <-replayed:
			require.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("Seal replay waited for the session update")
		}
		close(release)
		control.wg.Wait()
		require.Same(t, reader, r.instance)
		require.Equal(t, 1, seals)
		require.Equal(t, 1, publications)
	})
}

// The successor owns replica 20 on node 2 under the term 8 grant.
func newTestSuccessor(t *testing.T) *ReplicaControl {
	t.Helper()
	c := newReplicaControl(2, nil, nil)
	t.Cleanup(c.Close)
	c.peers = &clientmanager.WALReplicaClient{}
	c.authority = func(context.Context, string) (*streamingpb.WALReplicaTopology, error) {
		return &streamingpb.WALReplicaTopology{WriterReplicaId: 20, WriterTerm: 8}, nil
	}
	return c
}

func watchTestSessions(changed <-chan struct{}) {
	mockey.Mock((*clientmanager.WALReplicaClient).WatchSessions).To(func(_ *clientmanager.WALReplicaClient, ctx context.Context, cb func(resolver.VersionedState) error) error {
		if err := cb(resolver.VersionedState{}); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
			return cb(resolver.VersionedState{})
		}
	}).Build()
}

func TestHandoffSuccessorRetriesSealWithoutNewTimeTick(t *testing.T) {
	mockey.PatchConvey("a lost seal response does not restart tail confirmation", t, func() {
		target := replicaTarget{channel: types.PChannelInfo{Name: "p", WALReplicaID: 20, AccessMode: types.AccessModeRW, Term: 8}}
		control := newTestSuccessor(t)
		control.sessions = func(context.Context, string) (map[string]*sessionutil.Session, int64, error) {
			return map[string]*sessionutil.Session{
				"A": {SessionRaw: sessionutil.SessionRaw{ServerID: 1}},
				"B": {SessionRaw: sessionutil.SessionRaw{ServerID: 2}},
			}, 1, nil
		}
		watchTestSessions(nil)
		reader, writer := &handoffTestWAL{}, &handoffTestWAL{}
		var calls []string
		seals := 0
		mockey.Mock((*clientmanager.WALReplicaClient).Prepare).To(func(*clientmanager.WALReplicaClient, context.Context, int64, int64, *streamingpb.WALHandoffRequest) (uint64, error) {
			calls = append(calls, "prepare")
			return 102, nil
		}).Build()
		mockey.Mock((*handoffTestWAL).WaitThrough).To(func(_ *handoffTestWAL, _ context.Context, ts uint64) error {
			calls = append(calls, "observe")
			require.EqualValues(t, 102, ts)
			if len(calls) == 2 {
				return context.DeadlineExceeded
			}
			return nil
		}).Build()
		mockey.Mock((*clientmanager.WALReplicaClient).Catchup).To(func(*clientmanager.WALReplicaClient, context.Context, int64, int64, *streamingpb.WALHandoffRequest) error {
			calls = append(calls, "catchup")
			return nil
		}).Build()
		mockey.Mock((*clientmanager.WALReplicaClient).Seal).To(func(*clientmanager.WALReplicaClient, context.Context, int64, int64, *streamingpb.WALHandoffRequest) error {
			calls = append(calls, "seal")
			seals++
			if seals <= 2 {
				return context.DeadlineExceeded
			}
			return nil
		}).Build()
		mockey.Mock((*handoffTestWAL).Promote).To(func(_ *handoffTestWAL, ctx context.Context, _ types.PChannelInfo, activate func(context.Context, message.WALName) error) (wal.WAL, error) {
			if err := activate(ctx, message.WALNameTest); err != nil {
				return nil, err
			}
			return writer, nil
		}).Build()
		h := &writerHandoff{control: control, target: target.channel, source: writerRegistration{node: 1}}
		w, err := h.promote(t.Context(), reader)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Same(t, reader, w)
		w, err = h.promote(t.Context(), reader)
		require.NoError(t, err)
		require.Same(t, writer, w)
		require.Equal(t, []string{"prepare", "observe", "observe", "catchup", "seal", "seal", "seal"}, calls)
		require.True(t, h.sealed)
	})
}

func TestHandoffForcedRecoveryWithOverlappingWriterAdvertisements(t *testing.T) {
	for _, phase := range []string{"catchup", "seal"} {
		t.Run(phase, func(t *testing.T) {
			mockey.PatchConvey("a forced acknowledgement completes the phase in the same promotion", t, func() {
				c := newTestSuccessor(t)
				term := int64(7)
				c.sessions = func(context.Context, string) (map[string]*sessionutil.Session, int64, error) {
					return map[string]*sessionutil.Session{
						"A": {SessionRaw: sessionutil.SessionRaw{ServerID: 1, WALReplicas: []*streamingpb.WALAdvertisement{{Pchannel: "p", WalReplicaId: 10, WriterTerm: &term}}}},
						"B": {SessionRaw: sessionutil.SessionRaw{ServerID: 2}},
					}, 1, nil
				}
				watchTestSessions(nil)
				mockey.Mock((*handoffTestWAL).WaitThrough).Return(nil).Build()
				forced := status.New(streamingpb.StreamingCode_STREAMING_CODE_HANDOFF_FORCED, "drained")
				wire := status.ConvertStreamingError("handoff", status.NewGRPCStatusFromStreamingError(forced).Err())
				var catchupResult, sealResult error
				if phase == "catchup" {
					catchupResult = wire
				} else {
					sealResult = wire
				}
				catchup := mockey.Mock((*clientmanager.WALReplicaClient).Catchup).Return(catchupResult).Build()
				seal := mockey.Mock((*clientmanager.WALReplicaClient).Seal).Return(sealResult).Build()
				reader, writer := &handoffTestWAL{}, &handoffTestWAL{}
				var promotions int
				mockey.Mock((*handoffTestWAL).Promote).To(func(_ *handoffTestWAL, ctx context.Context, _ types.PChannelInfo, activate func(context.Context, message.WALName) error) (wal.WAL, error) {
					promotions++
					if err := activate(ctx, message.WALNameTest); err != nil {
						return nil, err
					}
					return writer, nil
				}).Build()
				h := &writerHandoff{control: c, source: writerRegistration{node: 1}, target: types.PChannelInfo{Name: "p", Term: 8, WALReplicaID: 20}, tick: 100}
				w, err := h.promote(t.Context(), reader)
				require.True(t, h.sealed)
				require.Equal(t, 1, promotions, "each phase must finish in one promotion attempt")
				require.NoError(t, err)
				require.Same(t, writer, w)
				require.EqualValues(t, 1, catchup.Times())
				require.EqualValues(t, 1, seal.Times())
			})
		})
	}
}

func TestHandoffRejectsStaleAuthorityAndReplacedSource(t *testing.T) {
	ctx := context.Background()
	control := newReplicaControl(1, nil, nil)
	defer control.Close()
	req := &streamingpb.WALHandoffRequest{Pchannel: "p", TargetTerm: 8}
	require.Error(t, control.CatchupHandoff(ctx, nil, 2))
	require.Error(t, control.CatchupHandoff(ctx, req, 1))
	require.Error(t, control.CatchupHandoff(ctx, req, 2))

	authority := &streamingpb.WALReplicaTopology{
		Revision: 3, WriterReplicaId: 20, WriterTerm: 8,
		Members: []*streamingpb.WALReplicaPlacement{{NodeId: 2, WalReplicaId: 20}},
	}
	r := &localReplica{}
	control.locals["p"] = r
	control.authority = func(context.Context, string) (*streamingpb.WALReplicaTopology, error) {
		return nil, context.DeadlineExceeded
	}
	require.ErrorIs(t, control.CatchupHandoff(ctx, req, 2), context.DeadlineExceeded)
	control.authority = func(context.Context, string) (*streamingpb.WALReplicaTopology, error) { return authority, nil }
	require.Error(t, control.CatchupHandoff(ctx, &streamingpb.WALHandoffRequest{Pchannel: "p", TargetTerm: 7}, 2))
	require.Error(t, control.CatchupHandoff(ctx, req, 3))
	require.Error(t, control.CatchupHandoff(ctx, req, 2))
	r.target.topology = authority
	require.Error(t, control.CatchupHandoff(ctx, req, 2))
	control.authority = func(context.Context, string) (*streamingpb.WALReplicaTopology, error) {
		control.mu.Lock()
		control.locals["p"] = &localReplica{}
		control.mu.Unlock()
		return authority, nil
	}
	require.Error(t, control.SealHandoff(ctx, req, 2))
}

func TestHandoffSourceRetriesRetirementFromSync(t *testing.T) {
	mockey.PatchConvey("the successor can disappear once Seal enters the source", t, func() {
		reader, writer := &handoffTestWAL{}, &handoffTestWAL{}
		reader.channel = types.PChannelInfo{Name: "p", WALReplicaID: 10, AccessMode: types.AccessModeRO}
		writer.channel = types.PChannelInfo{Name: "p", WALReplicaID: 10, AccessMode: types.AccessModeRW, Term: 7}
		writer.reader = reader
		r := &localReplica{id: 10, instance: writer, opened: true, sealing: 8}
		ctx := context.Background()
		sealCalls := 0
		mockey.Mock((*handoffTestWAL).SealHandoff).To(func(*handoffTestWAL, context.Context) error {
			sealCalls++
			if sealCalls == 1 {
				return context.DeadlineExceeded
			}
			return nil
		}).Build()
		publications := 0
		control := newReplicaControl(1, nil, func(context.Context, string, *streamingpb.WALAdvertisement) error {
			publications++
			if publications == 1 {
				return context.DeadlineExceeded
			}
			return nil
		})
		defer control.Close()
		target := replicaTarget{channel: reader.channel}
		r.running = true // reconcile runs on the existing serialized worker
		w, err := control.reconcile(ctx, "p", r, writer, target)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Same(t, writer, w)
		require.EqualValues(t, 8, r.sealing)
		w, err = control.reconcile(ctx, "p", r, writer, target)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Same(t, reader, w)
		w, err = control.reconcile(ctx, "p", r, reader, target)
		require.NoError(t, err)
		require.Same(t, reader, w)
		require.EqualValues(t, 0, r.sealing)
		require.EqualValues(t, 8, r.sealed)
	})
}

func TestFailoverWaitsForUnreachableWriterSession(t *testing.T) {
	mockey.PatchConvey("a handoff deadline cannot authorize the backup writer", t, func() {
		reader := &handoffTestWAL{}
		reader.channel = types.PChannelInfo{Name: "p", WALReplicaID: 20, AccessMode: types.AccessModeRO}
		target := replicaTarget{channel: types.PChannelInfo{Name: "p", WALReplicaID: 20, AccessMode: types.AccessModeRW, Term: 8}}
		writer := &replicaTestWAL{channel: target.channel}
		r := &localReplica{id: 20, opened: true, instance: reader, target: target}
		var writerTerms []int64
		c := newTestSuccessor(t)
		c.advertise = func(_ context.Context, _ string, ad *streamingpb.WALAdvertisement) error {
			writerTerms = append(writerTerms, ad.GetWriterTerm())
			return nil
		}
		disappeared := make(chan struct{})
		watchTestSessions(disappeared)
		var live atomic.Bool
		live.Store(true)
		c.sessions = func(context.Context, string) (map[string]*sessionutil.Session, int64, error) {
			sessions := map[string]*sessionutil.Session{"new": {SessionRaw: sessionutil.SessionRaw{ServerID: 2}}}
			if live.Load() {
				oldTerm := int64(7)
				sessions["old"] = &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1, WALReplicas: []*streamingpb.WALAdvertisement{{Pchannel: "p", WalReplicaId: 10, WriterTerm: &oldTerm}}}}
			}
			return sessions, 1, nil
		}
		mockey.Mock((*clientmanager.WALReplicaClient).Prepare).To(func(_ *clientmanager.WALReplicaClient, ctx context.Context, _, _ int64, _ *streamingpb.WALHandoffRequest) (uint64, error) {
			live.Store(false)
			close(disappeared)
			<-ctx.Done()
			return 0, ctx.Err()
		}).Build()
		mockey.Mock((*handoffTestWAL).Promote).To(func(_ *handoffTestWAL, ctx context.Context, _ types.PChannelInfo, activate func(context.Context, message.WALName) error) (wal.WAL, error) {
			require.True(t, time.Now().Before(*r.handoff.deadline.Load()))
			err := activate(ctx, message.WALNameTest)
			require.False(t, time.Now().Before(*r.handoff.deadline.Load()))
			return writer, err
		}).Build()
		got, err := c.reconcile(t.Context(), "p", r, reader, target)
		require.NoError(t, err)
		require.Same(t, writer, got)
		require.Equal(t, []int64{8}, writerTerms)
	})
}

// A cold successor can miss the old advertisement entirely. Advance virtual
// time between the two authoritative reads to exercise that restart path.
func TestWriterTakeoverGrace(t *testing.T) {
	for _, tc := range []struct {
		name                               string
		term                               int64
		grace, prepare                     time.Duration
		cancel, supersede, writerReappears bool
	}{
		{name: "cold takeover", term: 2, grace: 5 * time.Second},
		{name: "local recovery uses three seconds of grace", term: 2, grace: 5 * time.Second, prepare: 3 * time.Second},
		{name: "local recovery outlasts grace", term: 2, grace: 5 * time.Second, prepare: 8 * time.Second},
		{name: "first writer", term: 1, grace: 5 * time.Second},
		{name: "grace disabled", term: 2},
		{name: "canceled wait", term: 2, grace: 5 * time.Second, cancel: true},
		{name: "superseded grant", term: 2, grace: 5 * time.Second, supersede: true},
		{name: "live writer after grace", term: 2, grace: 5 * time.Second, writerReappears: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			grace := &paramtable.Get().StreamingCfg.WALBalancerNodeLostGracePeriod
			old := grace.SwapTempValue(tc.grace.String())
			t.Cleanup(func() { grace.SwapTempValue(old) })
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				c := newReplicaControl(2, nil, nil)
				defer c.Close()
				want := types.PChannelInfo{Name: "p", WALReplicaID: 20, Term: tc.term, AccessMode: types.AccessModeRW}
				start := time.Now()
				c.authority = func(context.Context, string) (*streamingpb.WALReplicaTopology, error) {
					term := tc.term
					if tc.supersede && time.Now().After(start) {
						term++
					}
					return &streamingpb.WALReplicaTopology{WriterReplicaId: 20, WriterTerm: term}, nil
				}
				c.sessions = func(context.Context, string) (map[string]*sessionutil.Session, int64, error) {
					sessions := map[string]*sessionutil.Session{"new": {SessionRaw: sessionutil.SessionRaw{ServerID: 2}}}
					if tc.writerReappears && time.Now().After(start) {
						term := tc.term - 1
						sessions["old"] = &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1, WALReplicas: []*streamingpb.WALAdvertisement{{Pchannel: "p", WalReplicaId: 10, WriterTerm: &term}}}}
					}
					return sessions, 1, nil
				}
				r := &localReplica{}
				if tc.cancel {
					time.AfterFunc(time.Second, cancel)
				}

				h, err := c.writerHandoff(ctx, r, want)
				require.NoError(t, err)
				require.Equal(t, start, time.Now()) // read-side recovery may start immediately
				time.Sleep(tc.prepare)
				err = h.activate(ctx, message.WALNameTest)
				if tc.cancel {
					require.ErrorIs(t, err, context.Canceled)
					require.Equal(t, time.Second, time.Since(start))
					return
				}
				if tc.term > 1 {
					require.Equal(t, max(tc.grace, tc.prepare), time.Since(start))
				} else {
					require.Equal(t, start, time.Now())
				}
				if tc.supersede || tc.writerReappears {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				start = time.Now()
				h, err = c.writerHandoff(ctx, r, want)
				require.NoError(t, err)
				require.NoError(t, h.activate(ctx, message.WALNameTest))
				require.Equal(t, start, time.Now())
			})
		})
	}
}

// All three stages share the source registration. A missing advertisement does
// not cancel WaitThrough or an RPC. Replacing the lease on the same node does.
func TestHandoffLeaseReplaced(t *testing.T) {
	for _, stage := range []string{"observe", "catchup", "seal", "caller canceled"} {
		t.Run(stage, func(t *testing.T) {
			mockey.PatchConvey("loss interrupts only the peer operation", t, func() {
				g := &paramtable.Get().StreamingCfg.WALBalancerNodeLostGracePeriod
				old := g.SwapTempValue("20ms")
				defer g.SwapTempValue(old)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				want := types.PChannelInfo{Name: "p", WALReplicaID: 20, Term: 8, AccessMode: types.AccessModeRW}
				control := newTestSuccessor(t)
				var replaced atomic.Bool
				control.sessions = func(context.Context, string) (map[string]*sessionutil.Session, int64, error) {
					lease := clientv3.LeaseID(7)
					if replaced.Load() {
						lease++
					}
					return map[string]*sessionutil.Session{
						"A": {SessionRaw: sessionutil.SessionRaw{ServerID: 1, LeaseID: &lease}},
						"B": {SessionRaw: sessionutil.SessionRaw{ServerID: 2}},
					}, 1, nil
				}
				loss := make(chan struct{})
				watchTestSessions(loss)
				interrupt := func(peer context.Context) error {
					if stage == "caller canceled" {
						cancel()
					} else {
						replaced.Store(true)
						close(loss)
					}
					<-peer.Done()
					return peer.Err()
				}
				mockey.Mock((*clientmanager.WALReplicaClient).Prepare).Return(uint64(100), nil).Build()
				mockey.Mock((*handoffTestWAL).WaitThrough).To(func(_ *handoffTestWAL, ctx context.Context, tick uint64) error {
					require.EqualValues(t, 100, tick)
					if stage == "observe" || stage == "caller canceled" {
						return interrupt(ctx)
					}
					return nil
				}).Build()
				mockey.Mock((*clientmanager.WALReplicaClient).Catchup).To(func(_ *clientmanager.WALReplicaClient, ctx context.Context, _, _ int64, _ *streamingpb.WALHandoffRequest) error {
					if stage == "catchup" {
						return interrupt(ctx)
					}
					return nil
				}).Build()
				mockey.Mock((*clientmanager.WALReplicaClient).Seal).To(func(_ *clientmanager.WALReplicaClient, ctx context.Context, _, _ int64, _ *streamingpb.WALHandoffRequest) error {
					require.Equal(t, "seal", stage)
					return interrupt(ctx)
				}).Build()
				h := &writerHandoff{control: control, target: want, source: writerRegistration{node: 1, lease: 7}}
				reader, writer := &handoffTestWAL{}, &handoffTestWAL{}
				mockey.Mock((*handoffTestWAL).Promote).To(func(_ *handoffTestWAL, ctx context.Context, _ types.PChannelInfo, activate func(context.Context, message.WALName) error) (wal.WAL, error) {
					require.NoError(t, activate(ctx, message.WALNameTest))
					require.False(t, time.Now().Before(*h.deadline.Load()))
					return writer, nil
				}).Build()
				actual, err := h.promote(ctx, reader)
				if stage == "caller canceled" {
					require.ErrorIs(t, err, context.Canceled)
					require.Same(t, reader, actual)
					require.Nil(t, h.deadline.Load())
					return
				}
				require.NoError(t, err)
				require.Same(t, writer, actual)
				require.False(t, h.sealed)
			})
		})
	}
}

func TestHandoffTracksEtcdRegistration(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	etcd, root := kvfactory.GetEtcdAndPath()
	root = path.Join(root, t.Name(), uuid.NewString())
	prefix := path.Join(root, sessionutil.DefaultServiceRoot, typeutil.StreamingNodeRole)
	patch := mockey.Mock(sessionutil.GetSessionPrefixByRole).Return(prefix).Build()
	defer patch.UnPatch()
	client := clientmanager.NewWALReplicaClient(etcd)
	defer client.Close()
	registry := sessionutil.NewSessionWithEtcd(ctx, root, etcd)
	c := newTestSuccessor(t)
	want := types.PChannelInfo{Name: "p", WALReplicaID: 20, Term: 8, AccessMode: types.AccessModeRW}
	c.peers, c.sessions = client, registry.GetSessions
	lease, err := etcd.Grant(ctx, 30)
	require.NoError(t, err)
	defer func() { _, _ = etcd.Revoke(context.Background(), lease.ID) }()
	put := func(node int64, key string, ads ...*streamingpb.WALAdvertisement) {
		session := &sessionutil.SessionRaw{ServerID: node, Address: "127.0.0.1:1", Version: "3.0.0", LeaseID: &lease.ID, WALReplicas: ads}
		data, err := json.Marshal(session)
		require.NoError(t, err)
		_, err = etcd.Put(ctx, prefix+key, string(data), clientv3.WithLease(lease.ID))
		require.NoError(t, err)
	}
	old := int64(7)
	put(1, "-A", &streamingpb.WALAdvertisement{Pchannel: "p", WalReplicaId: 10, WriterTerm: &old})
	put(2, "-B")
	r := &localReplica{}
	h, err := c.writerHandoff(ctx, r, want)
	require.NoError(t, err)
	require.EqualValues(t, lease.ID, h.source.lease)
	peer, stop := h.watchSource(ctx)
	defer stop()
	put(1, "-A", &streamingpb.WALAdvertisement{Pchannel: "p", WalReplicaId: 10})
	again, err := c.writerHandoff(ctx, r, want)
	require.NoError(t, err)
	require.Same(t, h, again)
	require.Nil(t, h.deadline.Load())
	require.NoError(t, peer.Err())

	// A vanished channel plus its withdrawal on the same live lease proves
	// retirement, even if a different successor requested the original Seal.
	confirmed, err := h.call(peer, func(context.Context, int64, int64, *streamingpb.WALHandoffRequest) error {
		return status.NewChannelNotExist("p")
	})
	require.NoError(t, err)
	require.False(t, confirmed)
	require.True(t, h.sealed)
	_, err = etcd.Revoke(ctx, lease.ID)
	require.NoError(t, err)
	select {
	case <-peer.Done():
	case <-ctx.Done():
		t.Fatal("lost registration was not observed")
	}
	require.NotNil(t, h.deadline.Load())
}

func TestHandoffDiscoveryFailures(t *testing.T) {
	want := types.PChannelInfo{Name: "p", Term: 8, WALReplicaID: 20}
	c := newTestSuccessor(t)
	var readErr error
	sessions := map[string]*sessionutil.Session{"B": {SessionRaw: sessionutil.SessionRaw{ServerID: 2}}}
	c.sessions = func(context.Context, string) (map[string]*sessionutil.Session, int64, error) {
		return sessions, 1, readErr
	}
	h := &writerHandoff{control: c, target: want, source: writerRegistration{node: 1}}
	r := &localReplica{handoff: h}
	ctx := t.Context()
	readErr = context.DeadlineExceeded
	_, err := c.writerHandoff(ctx, r, want)
	require.ErrorIs(t, err, readErr)
	require.Nil(t, h.deadline.Load())
	readErr = nil
	_, err = c.writerHandoff(ctx, r, want)
	require.NoError(t, err)
	require.NotNil(t, h.deadline.Load())
	delete(sessions, "B")
	_, err = c.writerHandoff(ctx, r, want)
	require.Error(t, err)
	c.authority = func(context.Context, string) (*streamingpb.WALReplicaTopology, error) { return nil, context.Canceled }
	_, err = c.writerHandoff(ctx, r, want)
	require.ErrorIs(t, err, context.Canceled)
}

func TestWriterTakeoverGraceByBackend(t *testing.T) {
	paramtable.Init()
	grace := &paramtable.Get().StreamingCfg.WALBalancerNodeLostGracePeriod
	old := grace.SwapTempValue("5s")
	defer grace.SwapTempValue(old)
	for _, tc := range []struct {
		name    string
		backend message.WALName
		mode    string
		skip    bool
	}{
		{"exclusive", message.WALNamePulsar, "exclusive", true},
		{"fencing", message.WALNamePulsar, "exclusiveWithFencing", true},
		{"fallback", message.WALNamePulsar, "unrecognized", true},
		{"shared", message.WALNamePulsar, "shared", false},
		{"kafka", message.WALNameKafka, "exclusive", false},
		{"rocksmq", message.WALNameRocksmq, "exclusive", false},
		{"woodpecker", message.WALNameWoodpecker, "exclusive", false},
		{"test", message.WALNameTest, "exclusive", false},
		{"cold", message.WALNameUnknown, "exclusive", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mode := &paramtable.Get().PulsarCfg.ProducerAccessMode
			prev := mode.SwapTempValue(tc.mode)
			defer mode.SwapTempValue(prev)
			synctest.Test(t, func(t *testing.T) {
				c := newTestSuccessor(t)
				term := int64(7)
				sessions := map[string]*sessionutil.Session{"target": {SessionRaw: sessionutil.SessionRaw{ServerID: 2}}}
				c.sessions = func(context.Context, string) (map[string]*sessionutil.Session, int64, error) { return sessions, 1, nil }
				want := types.PChannelInfo{Name: "p", WALReplicaID: 20, Term: 8, AccessMode: types.AccessModeRW}
				h, err := c.writerHandoff(t.Context(), &localReplica{}, want)
				require.NoError(t, err)
				start := time.Now()
				require.NoError(t, h.activate(t.Context(), tc.backend))
				if !tc.skip {
					require.Equal(t, 5*time.Second, time.Since(start))
					return
				}
				sessions["old"] = &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 1, WALReplicas: []*streamingpb.WALAdvertisement{{Pchannel: "p", WalReplicaId: 10, WriterTerm: &term}}}}
				err = h.activate(t.Context(), tc.backend)
				require.Error(t, err)
				require.True(t, status.AsStreamingError(err).IsIgnoredOperation())
				c.authority = func(context.Context, string) (*streamingpb.WALReplicaTopology, error) {
					return &streamingpb.WALReplicaTopology{WriterReplicaId: 20, WriterTerm: 9}, nil
				}
				err = h.activate(t.Context(), tc.backend)
				require.Error(t, err)
				require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_UNMATCHED_CHANNEL_TERM, status.AsStreamingError(err).Code)
				require.Equal(t, start, time.Now())
			})
		})
	}
}

func TestPromotionCanceledBeforeActivation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	reader := &handoffTestWAL{}
	h := &writerHandoff{control: newTestSuccessor(t)}
	got, err := h.promote(ctx, reader)
	require.ErrorIs(t, err, context.Canceled)
	require.Same(t, reader, got)
}

func TestTakeoverRechecksLocalWriter(t *testing.T) {
	c := newTestSuccessor(t)
	target := replicaTarget{channel: types.PChannelInfo{Name: "p", WALReplicaID: 20, Term: 8, AccessMode: types.AccessModeRW}}
	r := &localReplica{id: 20}
	term := int64(7)
	s := &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 2, WALReplicas: []*streamingpb.WALAdvertisement{{Pchannel: "p", WalReplicaId: 20, WriterTerm: &term}}}}
	c.sessions = func(context.Context, string) (map[string]*sessionutil.Session, int64, error) {
		return map[string]*sessionutil.Session{"self": s}, 1, nil
	}
	// A stale local RW advertisement must not authorize a fresh cold open.
	got, err := c.reconcile(t.Context(), "p", r, nil, target)
	require.Nil(t, got)
	require.Error(t, err)
	require.True(t, status.AsStreamingError(err).IsIgnoredOperation())

	reader := &replicaTestWAL{channel: types.PChannelInfo{Name: "p", WALReplicaID: 20, AccessMode: types.AccessModeRO}}
	c.advertise = func(_ context.Context, _ string, ad *streamingpb.WALAdvertisement) error {
		require.Nil(t, ad.WriterTerm)
		require.Equal(t, r.id, ad.WalReplicaId)
		return context.DeadlineExceeded
	}
	got, err = c.reconcile(t.Context(), "p", r, reader, target)
	require.Same(t, reader, got)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotNil(t, r.handoff)
	c.advertise = func(context.Context, string, *streamingpb.WALAdvertisement) error { return nil }
	got, err = c.reconcile(t.Context(), "p", r, reader, target)
	require.Same(t, reader, got)
	require.Error(t, err)
	require.True(t, status.AsStreamingError(err).IsIgnoredOperation())
	require.Nil(t, r.handoff)
}

func TestColdTakeoverRechecksGrantAfterGrace(t *testing.T) {
	grace := &paramtable.Get().StreamingCfg.WALBalancerNodeLostGracePeriod
	old := grace.SwapTempValue("5s")
	defer grace.SwapTempValue(old)
	synctest.Test(t, func(t *testing.T) {
		c := newTestSuccessor(t)
		c.opener = &replicaTestOpener{}
		open := mockey.Mock((*replicaTestOpener).Open).Return(nil, wal.ErrReplicaCheckpointNotReady).Build()
		defer open.UnPatch()
		c.sessions = func(context.Context, string) (map[string]*sessionutil.Session, int64, error) {
			return map[string]*sessionutil.Session{"self": {SessionRaw: sessionutil.SessionRaw{ServerID: 2}}}, 1, nil
		}
		target := replicaTarget{channel: types.PChannelInfo{Name: "p", WALReplicaID: 20, Term: 8, AccessMode: types.AccessModeRW}}
		start := time.Now()
		c.authority = func(context.Context, string) (*streamingpb.WALReplicaTopology, error) {
			term := int64(8)
			if time.Since(start) >= time.Second {
				term++
			}
			return &streamingpb.WALReplicaTopology{WriterReplicaId: 20, WriterTerm: term}, nil
		}
		r := &localReplica{id: 20}
		for range 2 {
			got, err := c.reconcile(t.Context(), "p", r, nil, target)
			require.Error(t, err)
			require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_UNMATCHED_CHANNEL_TERM, status.AsStreamingError(err).Code)
			require.Nil(t, got)
			require.Equal(t, 5*time.Second, time.Since(start))
			require.Equal(t, 1, open.Times(), "only the temporary reader was opened")
		}
	})
}
