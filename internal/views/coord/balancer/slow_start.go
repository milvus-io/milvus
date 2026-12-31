package balancer

import (
	"time"

	"github.com/milvus-io/milvus/internal/views/qviews"
)

// slowStart is owned by the serialized policy. The first snapshot establishes
// membership, so restarting a coordinator does not throttle the entire cluster.
type slowStart struct {
	members map[int64]string
	ramps   map[int64]loadRamp
	window  time.Duration
	// Before a recovery proposal, remember only published targets of ramping nodes.
	beforeRecovery map[int64]int64
}

type loadRamp struct {
	start, end time.Time
	load       float64
}

func (r loadRamp) at(now time.Time) float64 {
	if !now.Before(r.end) {
		return 0
	}
	return r.load * float64(r.end.Sub(now)) / float64(r.end.Sub(r.start))
}

type virtualLoads struct {
	byNode  map[int64]float64
	byGroup map[string]float64
}

// observe starts a simultaneous batch at the same pre-join mean. Recompute
// offsets only for groups that lost capacity or completed recovery work.
func (s *slowStart) observe(p *planningContext) map[string]bool {
	window := p.config.SlowStartWindow
	if window <= 0 {
		*s = slowStart{}
		return nil
	}
	now := p.priorityNow
	current := make(map[int64]string, len(p.nodes))
	for id, n := range p.nodes {
		if n.Alive && !n.Stopping {
			current[id] = n.ResourceGroup
		}
	}
	if s.members == nil || s.window != window {
		*s = slowStart{members: current, ramps: make(map[int64]loadRamp), window: window}
		return nil
	}
	lost := make(map[string]bool)
	previous := make(map[string]int)
	for id, g := range s.members {
		previous[g]++
		if next, ok := current[id]; !ok || next != g {
			lost[g] = true
			delete(s.ramps, id)
		}
	}
	for id, r := range s.ramps {
		if !now.Before(r.end) {
			delete(s.ramps, id)
		}
	}
	for id, g := range current {
		if old, ok := s.members[id]; ok && old == g {
			continue
		}
		count := previous[g]
		if count == 0 {
			continue
		}
		if group := p.GetResourceGroup(g); group != nil {
			mean := float64(group.Demand(count)) / float64(count)
			if mean > 0 {
				s.ramps[id] = loadRamp{now, now.Add(window), mean}
			}
		}
	}
	// A skipped or rejected prepare cannot change a ramp. Only published
	// increases on the next snapshot confirm additional load.
	for id, before := range s.beforeRecovery {
		if g, ok := current[id]; ok && s.members[id] == g && p.nodes[id].TargetLogicalSize > before {
			lost[g] = true
		}
	}
	clear(s.beforeRecovery)
	s.members = current
	return lost
}

// Target accounting excludes ineligible nodes, so inspect the serving
// placement to recognize recovery even after the topology event was consumed.
func (s *slowStart) recoveryGroup(p *planningContext, id qviews.ShardID) (string, bool) {
	entry := p.ShardEntry(id)
	if entry == nil {
		return "", false
	}
	replica := findReplica(p.ConfigForShard(id), id.ReplicaID)
	if replica == nil {
		return "", false
	}
	for _, node := range entry.UpNodes() {
		if g, ok := s.members[node]; !ok || g != replica.ResourceGroup {
			return replica.ResourceGroup, true
		}
	}
	return "", false
}

// Use the real target, never virtual load, to measure
// remaining headroom. Without a stable peer, drop the offset for this group.
func (s *slowStart) project(now time.Time, rows map[int64]int64, lost map[string]bool, commit bool) virtualLoads {
	if len(s.ramps) == 0 {
		return virtualLoads{}
	}
	sums := make(map[string]float64)
	counts := make(map[string]int)
	if len(lost) > 0 {
		for id, g := range s.members {
			if _, ramping := s.ramps[id]; !ramping && lost[g] {
				sums[g] += float64(rows[id])
				counts[g]++
			}
		}
	}
	loads := virtualLoads{make(map[int64]float64), make(map[string]float64)}
	for id, r := range s.ramps {
		g := s.members[id]
		value := r.at(now)
		if lost[g] {
			mean := sums[g] / float64(max(1, counts[g]))
			value = min(value, max(0, mean-float64(rows[id])))
			if value == 0 {
				if commit {
					delete(s.ramps, id)
				}
				continue
			}
			if commit {
				s.ramps[id] = loadRamp{now, r.end, value}
			}
		}
		loads.byNode[id] = value
		loads.byGroup[g] += value
	}
	return loads
}
