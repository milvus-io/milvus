package coordview

import (
	"slices"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Segment counts alone cannot distinguish a missing ID from a duplicate.
func (sm *CoordQueryViewStateMachine) matchesPinAssignment(ack *viewpb.QueryViewOfQueryNode) bool {
	for _, node := range sm.view.QueryNode {
		if node.NodeId != ack.NodeId {
			continue
		}
		// The QueryNode clones the immutable assignment into its report.
		// A segment can keep its ID when an index changes the manifest.
		if len(node.Partitions) != len(ack.Partitions) {
			return false
		}
		expected := make(map[int64]int64)
		for i, partition := range node.Partitions {
			reported := ack.Partitions[i]
			if reported.PartitionId != partition.PartitionId ||
				!slices.Equal(reported.SegmentIds, partition.SegmentIds) ||
				!slices.Equal(reported.SegmentManifestVersions, partition.SegmentManifestVersions) {
				return false
			}
			for _, id := range partition.SegmentIds {
				expected[id] = partition.PartitionId
			}
		}
		for _, partition := range ack.Partitions {
			for _, id := range partition.ReadySegmentIds {
				if actual, ok := expected[id]; !ok || actual != partition.PartitionId {
					return false
				}
				delete(expected, id)
			}
		}
		return len(expected) == 0
	}
	return false
}

func (sm *CoordQueryViewStateMachine) pinProgress() *PinProgress {
	p := &PinProgress{LoadInfoVersion: sm.view.Meta.LoadInfoVersion, Version: sm.Version(), Ready: sm.state == qviews.QueryViewStateUp && !sm.pinRevoked}
	for _, node := range sm.view.QueryNode {
		id := node.GetNodeId()
		for _, part := range node.Partitions {
			p.Total += int64(len(part.SegmentIds))
		}
		p.Completed += int64(len(sm.qnReadySegments[id]))
		if sm.qnStates[id] != qviews.QueryViewStateReady {
			p.Ready = false
		}
		if code := sm.pinErrors[id]; code != 0 {
			p.ErrorCode = code
			p.Ready = false
		}
	}
	if sm.state == qviews.QueryViewStateUnrecoverable && p.ErrorCode == 0 {
		p.ErrorCode = merr.Code(merr.ErrServiceNotReady)
	}
	p.Ready = p.Ready && p.Completed == p.Total
	return p
}

// RevokeCachePins releases old cache handles independently of the ordinary
// successor's placement or admission. Its serving lease is left intact.
func (r *ShardViewRegistry) RevokeCachePins(collectionID int64) {
	for _, id := range r.CollectionShards(collectionID) {
		if manager := r.Get(id); manager != nil {
			manager.revokeCachePins()
		}
	}
}

func (m *ShardViewManager) revokeCachePins() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, sm := range m.views {
		if sm.revokeCachePin() {
			m.pendingSyncs = append(m.pendingSyncs, syncEntry{sm: sm, views: sm.pending.Sync})
			sm.pending.Sync = nil
		}
	}
	m.publishStatsLocked()
	m.submitDirtyEvent(m.consumeDirtyEventLocked())
}

// An identical QueryView key may lose protection but can never gain it again.
// Up views still serve until the usual handoff to the unpinned load version.
func (sm *CoordQueryViewStateMachine) revokeCachePin() bool {
	if sm.pinRevoked || !sm.view.Meta.GetPin() {
		return false
	}
	switch sm.state {
	case qviews.QueryViewStateUp, qviews.QueryViewStateReady, qviews.QueryViewStatePreparing:
	default:
		return false
	}
	sm.pinRevoked = true
	sm.pinErrors = nil
	targets := sm.syncViewsForState(qviews.QueryViewStatePreparing)
	if sm.state == qviews.QueryViewStatePreparing && len(sm.pending.Sync) > 0 {
		sm.pending.Sync = targets // Startup also has to re-push to the StreamingNode.
	} else {
		sm.pending.Sync = targets[1:]
	}
	return true
}
