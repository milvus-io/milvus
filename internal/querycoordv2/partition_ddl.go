package querycoordv2

import (
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// PartitionInUse is called with the source collection DDL lock held. Include
// views awaiting handoff after desired state has already withdrawn a partition.
func (s *Server) PartitionInUse(collectionID, partitionID int64) (bool, error) {
	if err := merr.CheckHealthy(s.State()); err != nil {
		return false, err
	}
	r := s.qviewsRuntime
	store := r.loadConfigStore
	if cfg := store.GetConfig(collectionID); cfg != nil && slices.Contains(cfg.PartitionIDs, partitionID) {
		return true, nil
	}
	for _, stat := range r.shardViewRegistry.SnapshotForCollection(collectionID).StatsMap() {
		for _, up := range stat.UpBySchema {
			if store.VersionIncludesPartition(collectionID, up.LoadInfoVersion, partitionID) {
				return true, nil
			}
		}
		if stat.PreparingVersion != nil && store.VersionIncludesPartition(collectionID, stat.PreparingLoadInfoVersion, partitionID) {
			return true, nil
		}
	}
	return false, nil
}
