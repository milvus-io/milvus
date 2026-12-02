package streamingcoord

const (
	MetaPrefix          = "streamingcoord-meta/"
	PChannelMetaPrefix  = MetaPrefix + "pchannel/"
	BroadcastTaskPrefix = MetaPrefix + "broadcast-task/"
	VersionKey          = MetaPrefix + "version"

	// Replicate
	ReplicatePChannelMetaPrefix = MetaPrefix + "replicating-pchannel/"
	ReplicateConfigurationKey   = MetaPrefix + "replicate-configuration"
)
