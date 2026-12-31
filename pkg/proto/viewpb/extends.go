package viewpb

// ReplayStart derives the exclusive start shared by all readers of a shard.
// Zero rewrite means no reservation, including on legacy snapshots.
func ReplayStart(w, a, rewrite uint64) uint64 {
	if rewrite == 0 {
		return min(w, a)
	}
	return min(w, a, rewrite)
}

func (s *DataViewOfShard) ReplayStart() uint64 {
	return ReplayStart(s.GetGrowingTransformStartAfterTimetick(), s.GetCompactedTransformStartAfterTimetick(), s.GetRewriteTransformStartAfterTimetick())
}

const (
	ServiceMethodPrefix = "/milvus.proto.view"
)
