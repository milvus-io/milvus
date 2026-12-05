package assignment

import (
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// refreshRoutes runs under the watcher lock. Only live legacy registrations use
// the coordinator's channel list. A capable node's empty list is authoritative.
func (w *watcher) refreshRoutes() {
	if w.sessions == nil {
		return // Wait for the initial etcd list before admitting legacy assignments.
	}
	result := w.lastVersionedAssignment
	result.Version = typeutil.VersionInt64Pair{}
	if w.routes != nil {
		result.Version.Local = w.routes.Version.Local + 1
	}
	result.Assignments = make(map[int64]types.StreamingNodeAssignment, len(w.sessions))
	writers := make(map[string]int64)
	observe := func(name string, term, id int64) {
		if name == "" || term <= 0 || term < w.highestTerm[name] {
			return
		}
		if term == w.highestTerm[name] && writers[name] != 0 {
			writers[name] = -1 // Conflicting owners at the highest term.
			return
		}
		w.highestTerm[name], writers[name] = term, id
	}
	needsCoordinator := false
	for id, session := range w.sessions {
		if session.Stopping || id <= 0 || session.Address == "" {
			continue
		}
		result.Assignments[id] = types.StreamingNodeAssignment{
			NodeInfo: types.StreamingNodeInfo{ServerID: id, Address: session.Address},
			Channels: make(map[string]types.PChannelInfo),
		}
		if session.WAL == nil {
			needsCoordinator = true
			for name, channel := range w.lastVersionedAssignment.Assignments[id].Channels {
				observe(name, channel.Term, id)
			}
			continue
		}
		for name, term := range session.WAL.WriterTerms {
			observe(name, term, id)
		}
	}
	for name, id := range writers {
		if id > 0 {
			result.Assignments[id].Channels[name] = types.PChannelInfo{Name: name, Term: w.highestTerm[name], AccessMode: types.AccessModeRW}
		}
	}
	// Streaming watchers can use the advertised routes while discovery waits for legacy routes.
	w.waitingForLegacyAssignments = needsCoordinator && !w.hasCoordinatorAssignment()
	w.routes = &result
}
