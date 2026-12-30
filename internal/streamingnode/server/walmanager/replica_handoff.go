package walmanager

import (
	"context"
	"slices"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// finishSeal installs the local RO under the operations lock. The regular
// reconciliation worker publishes the current role, including after a lost reply.
func (c *ReplicaControl) finishSeal(ctx context.Context, r *localReplica, current wal.WAL) (wal.WAL, error) {
	reader, err := c.drainWriter(ctx, current)
	if err != nil && !status.IsHandoffForced(err) {
		return current, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	r.instance = reader
	r.sealed, r.sealing, r.sealResult = r.sealing, 0, err
	r.state = streamingpb.LocalWALReplica_PREPARING
	return reader, err
}

func (c *ReplicaControl) drainWriter(ctx context.Context, current wal.WAL) (wal.WAL, error) {
	writer := current.(interface {
		SealHandoff(context.Context) error
		Demote() wal.WAL
	})
	err := writer.SealHandoff(ctx)
	if err != nil && !status.IsHandoffForced(err) {
		return current, err
	}
	return writer.Demote(), err
}

type writerRegistration struct {
	node, lease int64
}

func registrationOf(s *sessionutil.SessionRaw) writerRegistration {
	r := writerRegistration{node: s.ServerID}
	if s.LeaseID != nil {
		r.lease = int64(*s.LeaseID)
	}
	return r
}

// writerHandoff retains confirmed steps across reconcile retries for one writer grant.
type writerHandoff struct {
	control         *ReplicaControl
	target          types.PChannelInfo
	source          writerRegistration
	tick            uint64
	drained, sealed bool

	deadline atomic.Pointer[time.Time]
}

func (c *ReplicaControl) writerHandoff(ctx context.Context, r *localReplica, want types.PChannelInfo) (*writerHandoff, error) {
	source, sessions, err := c.writerSource(ctx, want)
	if err != nil {
		return nil, err
	}
	h := r.handoff
	if h == nil || h.target.Term != want.Term || (source.node != 0 && source != h.source) {
		h = &writerHandoff{control: c, target: want, source: source}
		r.handoff = h
		if source.node == 0 && want.Term > 1 {
			// A cold successor has no registration against which to confirm loss.
			h.startGrace(ctx)
		}
	} else if source.node == 0 && h.canContactSource() && findRegistration(sessions, h.source) == nil {
		// The previous attempt may have lost its source while opening a cold reader.
		h.startGrace(ctx)
	}
	return h, nil
}

func (h *writerHandoff) canContactSource() bool {
	return h.source.node != 0 && !h.sealed && h.deadline.Load() == nil
}

func (h *writerHandoff) startGrace(ctx context.Context) {
	deadline := time.Now().Add(paramtable.Get().StreamingCfg.WALBalancerNodeLostGracePeriod.GetAsDurationByParse())
	if h.deadline.CompareAndSwap(nil, &deadline) {
		mlog.Info(ctx, "WAL writer takeover grace started", mlog.String("channel", h.target.Name), mlog.Int64("term", h.target.Term), mlog.Int64("sourceNodeID", h.source.node), mlog.Time("deadline", deadline))
	}
}

func findRegistration(sessions map[string]*sessionutil.Session, source writerRegistration) *sessionutil.Session {
	for _, session := range sessions {
		if registrationOf(&session.SessionRaw) == source {
			return session
		}
	}
	return nil
}

func (h *writerHandoff) sourceSession(ctx context.Context) (*sessionutil.Session, error) {
	sessions, _, err := h.control.sessions(ctx, typeutil.StreamingNodeRole)
	if err != nil {
		return nil, err
	}
	return findRegistration(sessions, h.source), nil
}

// Losing the original lease cancels peer operations. Local recovery and
// activation still run on the caller's context.
func (h *writerHandoff) watchSource(ctx context.Context) (context.Context, func()) {
	peer, cancel := context.WithCancel(ctx)
	if !h.canContactSource() {
		return peer, cancel
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Resolver changes are hints. Confirm absence with a linearizable
		// session read even if the resolver is stale, filtered or reconnecting.
		_ = retry.Do(peer, func() error {
			return h.control.peers.WatchSessions(peer, func(state resolver.VersionedState) error {
				s := state.Sessions()[h.source.node]
				if s != nil && registrationOf(s) == h.source {
					return nil
				}
				session, err := h.sourceSession(peer)
				if err == nil && session == nil {
					h.startGrace(peer)
					cancel()
					return peer.Err()
				}
				return err
			})
		}, retry.AttemptAlways())
	}()
	return peer, func() {
		cancel()
		<-done
	}
}

// call retries the same RPC while the source registration is alive. The boolean
// records an actual reply from the source, independently of grace expiry.
func (h *writerHandoff) call(peer context.Context, rpc func(context.Context, int64, int64, *streamingpb.WALHandoffRequest) error) (bool, error) {
	if h.deadline.Load() != nil {
		return false, nil
	}
	req := &streamingpb.WALHandoffRequest{Pchannel: h.target.Name, TargetTerm: h.target.Term}
	err := retry.Do(peer, func() error {
		attempt, stop := context.WithTimeout(peer, 10*time.Second)
		defer stop()
		err := rpc(attempt, h.source.node, h.control.nodeID, req)
		if err != nil && status.AsStreamingError(err).Code == streamingpb.StreamingCode_STREAMING_CODE_CHANNEL_NOT_EXIST {
			// A previous successor can have initiated Seal before this grant.
			// Confirm retirement on that exact live registration. A transport
			// timeout or a missing route alone cannot acknowledge a handoff.
			session, lookupErr := h.sourceSession(attempt)
			if lookupErr == nil && session != nil && !slices.ContainsFunc(session.WALReplicas, func(ad *streamingpb.WALAdvertisement) bool {
				return ad.Pchannel == h.target.Name && ad.WriterTerm != nil
			}) {
				h.sealed = true
				return nil
			}
		}
		return err
	}, retry.AttemptAlways())
	if h.deadline.Load() != nil {
		return false, nil
	}
	if peer.Err() != nil {
		return false, peer.Err()
	}
	return err == nil && !h.sealed, err
}

// Match the Pulsar opener: unrecognized access modes default to exclusive.
func backendEnforcesExclusiveWriter(name message.WALName) bool {
	return name == message.WALNamePulsar && paramtable.Get().PulsarCfg.ProducerAccessMode.GetValue() != "shared"
}

func (h *writerHandoff) activate(ctx context.Context, name message.WALName) error {
	if deadline := h.deadline.Load(); !h.sealed && deadline != nil && time.Now().Before(*deadline) && !backendEnforcesExclusiveWriter(name) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(*deadline)):
		}
	}
	source, _, err := h.control.writerSource(ctx, h.target)
	if err == nil && source.node != 0 && (!h.sealed || h.source != source) {
		return status.NewIgnoreOperation("waiting for writer on node %d to seal %s", source.node, h.target.Name)
	}
	return err
}

func (h *writerHandoff) promote(ctx context.Context, current wal.WAL) (wal.WAL, error) {
	reader := current.(interface {
		WaitThrough(context.Context, uint64) error
		Promote(context.Context, types.PChannelInfo, func(context.Context, message.WALName) error) (wal.WAL, error)
	})
	peer, stop := h.watchSource(ctx)
	defer stop()
	if err := h.catchUp(peer, reader.WaitThrough); err != nil {
		return current, err
	}
	if ctx.Err() != nil {
		return current, ctx.Err()
	}
	activate := func(ctx context.Context, name message.WALName) error {
		if h.drained && !h.sealed {
			confirmed, err := h.callPhase(peer, h.control.peers.Seal)
			h.sealed = h.sealed || confirmed
			if err != nil {
				return err
			}
		}
		return h.activate(ctx, name)
	}
	writer, err := reader.Promote(ctx, h.target, activate)
	if err != nil {
		return current, err
	}
	return writer, nil
}

// A forced drain completes the phase. The catalog term fences pending metadata writes.
func (h *writerHandoff) callPhase(peer context.Context, rpc func(context.Context, int64, int64, *streamingpb.WALHandoffRequest) error) (bool, error) {
	return h.call(peer, func(ctx context.Context, source, caller int64, req *streamingpb.WALHandoffRequest) error {
		err := rpc(ctx, source, caller, req)
		if status.IsHandoffForced(err) {
			return nil
		}
		return err
	})
}

func (h *writerHandoff) catchUp(peer context.Context, waitThrough func(context.Context, uint64) error) error {
	if h.drained || !h.canContactSource() {
		return nil
	}
	if h.tick == 0 {
		confirmed, err := h.call(peer, func(ctx context.Context, source, caller int64, req *streamingpb.WALHandoffRequest) error {
			tick, err := h.control.peers.Prepare(ctx, source, caller, req)
			if err == nil {
				h.tick = tick
			}
			return err
		})
		if !confirmed {
			return err
		}
	}
	if err := waitThrough(peer, h.tick); err != nil {
		if h.deadline.Load() != nil {
			return nil
		}
		return err
	}
	mlog.Info(peer, "successor observed handoff TimeTick", mlog.String("channel", h.target.Name), mlog.Int64("targetTerm", h.target.Term), mlog.Uint64("timeTick", h.tick))
	var err error
	h.drained, err = h.callPhase(peer, h.control.peers.Catchup)
	return err
}

func (c *ReplicaControl) PreparingHandoff(ctx context.Context, req *streamingpb.WALHandoffRequest, caller int64) (uint64, error) {
	var tick uint64
	err := c.withHandoff(ctx, req, caller, false, func(ctx context.Context, r *localReplica, current wal.WAL) error {
		if r.handoffTickTerm != req.TargetTerm {
			writer := current.(interface {
				PersistedTimeTick() (uint64, error)
			})
			persisted, err := writer.PersistedTimeTick()
			if err != nil {
				return err
			}
			r.handoffTick, r.handoffTickTerm = persisted, req.TargetTerm
			mlog.Info(ctx, "sampled persisted handoff TimeTick", mlog.String("channel", req.Pchannel), mlog.Int64("targetTerm", req.TargetTerm), mlog.Uint64("timeTick", persisted))
		}
		tick = r.handoffTick
		return nil
	})
	return tick, err
}

func (c *ReplicaControl) CatchupHandoff(ctx context.Context, req *streamingpb.WALHandoffRequest, caller int64) error {
	return c.withHandoff(ctx, req, caller, false, func(ctx context.Context, r *localReplica, current wal.WAL) error {
		if r.prepared == req.TargetTerm {
			return r.catchupResult
		}
		if r.handoffTickTerm != req.TargetTerm {
			return status.NewIgnoreOperation("WAL handoff requires a persisted catch-up TimeTick")
		}
		writer := current.(interface{ PrepareHandoff(context.Context) error })
		err := writer.PrepareHandoff(ctx)
		if err != nil && !status.IsHandoffForced(err) {
			return err
		}
		r.prepared, r.catchupResult = req.TargetTerm, err
		return err
	})
}

func (c *ReplicaControl) SealHandoff(ctx context.Context, req *streamingpb.WALHandoffRequest, caller int64) error {
	return c.withHandoff(ctx, req, caller, true, func(_ context.Context, r *localReplica, current wal.WAL) error {
		if r.sealed == req.TargetTerm {
			return r.sealResult
		}
		if r.prepared != req.TargetTerm {
			return status.NewIgnoreOperation("WAL handoff requires a completed catch-up")
		}
		// Once admitted the source finishes draining even if the caller disconnects.
		r.sealing = req.TargetTerm
		_, err := c.finishSeal(c.ctx, r, current)
		if err == nil || status.IsHandoffForced(err) {
			c.mu.Lock()
			if !r.running && !c.closed {
				c.startLocked(req.Pchannel, r)
			}
			c.mu.Unlock()
		}
		return err
	})
}
