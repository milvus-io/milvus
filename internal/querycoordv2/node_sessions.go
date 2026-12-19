package querycoordv2

import (
	"maps"
	"slices"

	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/coord/nodeview"
)

// One QC consumer owns both the watermark and all still-present leases,
// including sessions superseded by a higher ID at the same address.
type nodeSessions struct {
	revision int64
	byID     map[int64]*nodeview.Session
}

func (n *nodeSessions) session(raw *sessionutil.Session) *nodeview.Session {
	prev := n.byID[raw.ServerID]
	next := &nodeview.Session{
		ServerID: raw.ServerID, LeaseID: raw.GetLeaseID(),
		Address: raw.Address, Hostname: raw.HostName, Role: raw.ServerName, Version: raw.Version,
		Worker: qnmanager.IsWorkerSession(raw), Stopping: raw.Stopping,
	}
	if prev != nil && prev.LeaseID == next.LeaseID {
		// Neither a relist nor a repeated Put can undo these transitions.
		next.Stopping = next.Stopping || prev.Stopping
		next.Superseded = prev.Superseded
		if prev.Address == next.Address && prev.Hostname == next.Hostname && prev.Role == next.Role &&
			prev.Version.String() == next.Version.String() && prev.Stopping == next.Stopping && maps.Equal(prev.Labels, raw.ServerLabels) {
			return prev
		}
	}
	next.Labels = maps.Clone(raw.ServerLabels)
	next.Version.Pre = slices.Clone(raw.Version.Pre)
	next.Version.Build = slices.Clone(raw.Version.Build)
	return next
}

// Resolve the final set of owners before publishing any member of a transaction.
// A suppressed lease can disappear by DELETE or by omission from a full list.
func (n *nodeSessions) resolve(batch sessionutil.SessionBatch) map[int64]*nodeview.Session {
	var next map[int64]*nodeview.Session
	if batch.Snapshot != nil {
		next = make(map[int64]*nodeview.Session, len(batch.Snapshot))
		for _, raw := range batch.Snapshot {
			next[raw.ServerID] = n.session(raw)
		}
	} else {
		next = maps.Clone(n.byID)
		for _, event := range batch.Events {
			raw := event.Session
			if event.EventType == sessionutil.SessionDelEvent {
				delete(next, raw.ServerID)
			} else {
				next[raw.ServerID] = n.session(raw)
			}
		}
	}
	winners := make(map[string]int64, len(next))
	for id, node := range next {
		if node.Address != "" && !node.Superseded {
			winners[node.Address] = max(winners[node.Address], id)
		}
	}
	for id, node := range next {
		if !node.Superseded && id < winners[node.Address] {
			retired := *node
			retired.Superseded = true
			next[id] = &retired
		}
	}
	return next
}

func (s *Server) applySessionBatch(batch sessionutil.SessionBatch) {
	// A revision is only advanced for a complete list or a whole transaction.
	if batch.Revision <= s.nodeSessions.revision {
		return
	}
	prev := s.nodeSessions.byID
	next := s.nodeSessions.resolve(batch)
	changes := make(map[int64]*nodeview.Session)
	for id, node := range next {
		if prev[id] != node {
			changes[id] = node
		}
	}
	for id := range prev {
		if next[id] == nil {
			changes[id] = nil
		}
	}
	s.nodeSessions = nodeSessions{revision: batch.Revision, byID: next}
	publisher := s.qviewsRuntime.nodePublisher
	publisher.BeginSessions(batch.Revision, changes)

	// Withdraw replaced or missing registrations before admitting successors.
	for id, node := range changes {
		old := prev[id]
		if old != nil && !old.Superseded && (node == nil || node.Superseded || node.LeaseID != old.LeaseID) {
			s.nodeMgr.Remove(id)
			s.handleNodeDown(id)
		}
	}
	// Install every label and stopping state before evaluating any RG filter.
	for _, node := range changes {
		if node != nil && !node.Superseded {
			s.installQueryNode(node)
		}
	}
	if batch.Snapshot != nil {
		// Reconcile once under the RM lock. Persisted members missing from
		// NodeManager must release their slots before any new assignment.
		s.meta.CheckNodesInResourceGroup(s.ctx)
		if len(changes) != 0 {
			s.metricsCacheManager.InvalidateSystemInfoMetrics()
		}
	} else {
		added := false
		for _, event := range batch.Events {
			id := event.Session.ServerID
			node := next[id]
			if node == nil || node.Superseded {
				continue
			}
			if node.Stopping {
				s.handleNodeStopping(id)
			} else {
				// A repeated Add also retries any pending assignment.
				s.handleNodeUp(id)
				added = true
			}
		}
		if added && s.fileResourceObserver != nil && !s.fileResourceObserver.IsEmpty() {
			s.fileResourceObserver.Notify()
		}
	}
	publisher.FinishSessions()
}

func (s *Server) installQueryNode(node *nodeview.Session) {
	info := session.NewNodeInfo(session.ImmutableNodeInfo{
		NodeID: node.ServerID, Address: node.Address, Hostname: node.Hostname, Version: node.Version, Labels: node.Labels,
	})
	if old := s.nodeMgr.Get(node.ServerID); old != nil {
		info.UpdateStats(session.WithMemCapacity(old.MemCapacity()))
	}
	if node.Stopping {
		info.SetState(session.NodeStateStopping)
	}
	s.nodeMgr.Add(info)
}
