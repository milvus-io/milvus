package streamingpb

const (
	ServiceMethodPrefix = "/milvus.proto.streaming"

	RecoveryMagicStreamingInitialized int64 = 1 // Legacy checkpoint, subject to rewind during migration.
	RecoveryMagicRecoveryStorageV2    int64 = 2 // TimeTick covers completed recovery effects.
)
