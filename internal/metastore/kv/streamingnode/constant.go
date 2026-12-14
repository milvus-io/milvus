package streamingnode

const (
	MetaPrefix = "streamingnode-meta"

	DirectoryWAL           = "wal"
	DirectorySegmentAssign = "segment-assign"
	DirectoryQueryView     = "qv"
	DirectoryVChannel      = "vchannel"
	DirectorySchema        = "schema"
	DirectorySummaryStore  = "summary"

	keyLegacyReplayAnchor = "legacy-replay-anchor"
	KeyConsumeCheckpoint  = "consume-checkpoint"
	KeySalvageCheckpoint  = "salvage-checkpoint"
)
