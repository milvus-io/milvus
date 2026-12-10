package snview

import (
	"math"
	"math/rand/v2"
	"time"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// linearHandoff holds no resource references. Existing serving leases alone decide
// whether the source remains eligible. Recovery deliberately does not restore it.
type linearHandoff struct {
	policy         paramtable.HandoffPolicy
	mirrorDuration time.Duration
	mirrorRatio    float64
	mirrorOrdinal  uint64
	source         qviews.QueryViewVersion
	started        time.Time
	duration       time.Duration
	initial        float64
}

func (w *linearHandoff) totalDuration() time.Duration {
	return w.mirrorDuration + w.duration
}

// Under shard.mu, mirror the first eligible plan and each time n*ratio
// crosses an integer. Using the ordinal avoids accumulating roundoff.
func (w *linearHandoff) nextMirror() bool {
	n := w.mirrorOrdinal
	w.mirrorOrdinal++
	return n == 0 || math.Floor(float64(n)*w.mirrorRatio) > math.Floor(float64(n-1)*w.mirrorRatio)
}

func (w *linearHandoff) targetWeight(now time.Time) float64 {
	progress := min(1.0, max(0.0, float64(now.Sub(w.started)-w.mirrorDuration)/float64(w.duration)))
	return w.initial + (1-w.initial)*progress
}

func planningMeta(entry *snViewEntry) *viewpb.QueryViewMeta {
	if entry.servingView != nil {
		return entry.servingView.Meta
	}
	return entry.sm.meta
}

// Schema-less statistics retain the newest schema. Within one schema, the
// greatest Up LoadInfoVersion determines the applicable load requirements.
func newerPlanningCandidate(candidate, current *snViewEntry) bool {
	a, b := planningMeta(candidate), planningMeta(current)
	if a.GetSchemaVersion() != b.GetSchemaVersion() {
		return a.GetSchemaVersion() > b.GetSchemaVersion()
	}
	if a.GetLoadInfoVersion() != b.GetLoadInfoVersion() {
		return a.GetLoadInfoVersion() > b.GetLoadInfoVersion()
	}
	return candidate.View.QueryViewKey().QueryViewVersion.GT(current.View.QueryViewKey().QueryViewVersion)
}

func handoffMinimumDataVersion(entry *snViewEntry) qviews.DataVersion {
	return qviews.EffectiveHandoffMinimum(entry.View.QueryViewKey().QueryViewVersion.DataVersion, qviews.FromProtoDataVersion(planningMeta(entry).GetMinimumHandoffDataVersion()))
}

// Called exactly once for a persisted Ready -> Up transition, under shard.mu.
func (s *snShardView) startHandoffLocked(version qviews.QueryViewVersion, target *snViewEntry) {
	cfg := &paramtable.Get().QueryViewCfg
	policy := cfg.GetHandoffPolicy()
	if policy == paramtable.HandoffPolicyImmediate {
		return
	}
	initial, ratio, valid := cfg.GetHandoffRatios(policy)
	if !valid {
		return
	}
	linearDuration := cfg.LinearHandoffDuration.GetAsDurationByParse()
	if policy == paramtable.HandoffPolicyMirroringLinear {
		linearDuration = cfg.MirroringLinearLinearDuration.GetAsDurationByParse()
	}
	handoff := &linearHandoff{policy: policy, duration: max(0, linearDuration), initial: initial, mirrorRatio: ratio}
	if policy == paramtable.HandoffPolicyMirroringLinear && ratio > 0 {
		handoff.mirrorDuration = max(0, cfg.MirroringLinearMirrorDuration.GetAsDurationByParse())
	}
	if handoff.totalDuration() <= 0 {
		return
	}
	minDV := handoffMinimumDataVersion(target)
	var source *snViewEntry
	for otherVersion, other := range s.views {
		if other == target {
			continue
		}
		s.advancePendingDownLocked(otherVersion, other)
		if other.servingView == nil || other.leaseDisabled || other.sm.State() != qviews.QueryViewStateUp || planningMeta(other).GetSchemaVersion() != planningMeta(target).GetSchemaVersion() {
			continue
		}
		if newerPlanningCandidate(other, target) {
			return
		}
		if planningMeta(other).GetLoadInfoVersion() == planningMeta(target).GetLoadInfoVersion() && otherVersion.DataVersion.GTE(minDV) && (source == nil || newerPlanningCandidate(other, source)) {
			source = other
		}
	}
	if source == nil {
		return
	}
	now := time.Now()
	started := now
	if previous := source.handoff; previous != nil && now.Sub(previous.started) >= previous.totalDuration() {
		source.handoff = nil
		metrics.QVHandoffWindows.WithLabelValues("elapsed").Inc()
	}
	if source.handoff != nil {
		// Replace an in-progress target, retaining its source when still eligible.
		// Carry the original start time so repeated replacements cannot keep the
		// source alive past one handoff window; never stack traffic distributions.
		previousVersion := source.handoff.source
		previousSource := s.views[previousVersion]
		previousStarted := source.handoff.started
		source.handoff = nil
		metrics.QVHandoffWindows.WithLabelValues("superseded").Inc()
		if previousVersion.DataVersion.GTE(minDV) && previousSource != nil && previousSource.servingView != nil && !previousSource.leaseDisabled && previousSource.sm.State() == qviews.QueryViewStateUp {
			source = previousSource
			started = previousStarted
		}
	}
	handoff.source = source.View.QueryViewKey().QueryViewVersion
	handoff.started = started
	if now.Sub(started) >= handoff.totalDuration() {
		return
	}
	target.handoff = handoff
	metrics.QVHandoffWindows.WithLabelValues("started").Inc()
	mlog.Info(s.ctx, "query view handoff started", mlog.String("shard", s.shardID.String()), mlog.String("source", target.handoff.source.String()), mlog.String("target", version.String()), mlog.Duration("duration", handoff.totalDuration()), mlog.Float64("initialRatio", initial))
}

// Caller has advanced all pending Down entries under shard.mu.
// Explicit-version execution bypasses this selector.
func (s *snShardView) selectHandoffLocked(version qviews.QueryViewVersion, target *snViewEntry, opts PlanningOptions, exclusions *qviews.QueryRoutingExclusions) (qviews.QueryViewVersion, *snViewEntry, qviews.QueryViewVersion, *snViewEntry) {
	w := target.handoff
	if w == nil || opts.BypassHandoff {
		return version, target, qviews.QueryViewVersion{}, nil
	}
	source := s.views[w.source]
	policy := paramtable.Get().QueryViewCfg.GetHandoffPolicy()
	if policy == paramtable.HandoffPolicyLinear && w.policy == paramtable.HandoffPolicyMirroringLinear {
		w.policy, w.mirrorDuration, w.mirrorRatio = policy, 0, 0
	}
	now := time.Now()
	elapsed := now.Sub(w.started)
	reason := ""
	switch {
	case policy == paramtable.HandoffPolicyImmediate:
		reason = "policy_changed"
	case elapsed >= w.totalDuration():
		reason = "elapsed"
	case source == nil || source.servingView == nil || source.leaseDisabled || source.sm.State() != qviews.QueryViewStateUp:
		reason = "source_unavailable"
	}
	if reason != "" {
		metrics.QVHandoffWindows.WithLabelValues(reason).Inc()
		mlog.Info(s.ctx, "query view handoff ended", mlog.String("shard", s.shardID.String()), mlog.String("target", version.String()), mlog.String("reason", reason))
		target.handoff = nil
		return version, target, qviews.QueryViewVersion{}, nil
	}
	if exclusions.ExcludesView(source.View.QueryViewKey()) {
		metrics.QVHandoffPlans.WithLabelValues("target").Inc()
		return version, target, qviews.QueryViewVersion{}, nil
	}
	if elapsed < w.mirrorDuration {
		metrics.QVHandoffPlans.WithLabelValues("source").Inc()
		if !opts.PrimaryOnly && !exclusions.ExcludesView(target.View.QueryViewKey()) && w.nextMirror() {
			return w.source, source, version, target
		}
		return w.source, source, qviews.QueryViewVersion{}, nil
	}
	if rand.Float64() >= w.targetWeight(now) {
		metrics.QVHandoffPlans.WithLabelValues("source").Inc()
		return w.source, source, qviews.QueryViewVersion{}, nil
	}
	metrics.QVHandoffPlans.WithLabelValues("target").Inc()
	return version, target, qviews.QueryViewVersion{}, nil
}
