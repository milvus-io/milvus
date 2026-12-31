package segment

import (
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

// ViewOwner receives segment-owned asynchronous state changes. One owner is
// shared by all segment views in a vchannel, avoiding per-segment callbacks.
type ViewOwner interface {
	SegmentDataUpdated(segmentID int64, view *SegmentView)
}

// ViewConfig contains dependencies shared by segment views owned by one
// vchannel module.
type ViewConfig struct {
	GlobalStatsStarts []*streamingpb.GlobalStatsStart
	Lifecycle         Lifecycle
	PackWriter        PackWriter
	Runtime           moduleapi.Runtime
	Owner             ViewOwner
}

type runtimeConfig struct {
	globalStatsStarts []*streamingpb.GlobalStatsStart
	lifecycle         Lifecycle
	packWriter        PackWriter
	runtime           moduleapi.Runtime
	flushPolicy       flushPolicy
	owner             ViewOwner
}

func runtimeConfigFromViewConfig(config ViewConfig) runtimeConfig {
	return runtimeConfig{
		globalStatsStarts: config.GlobalStatsStarts,
		lifecycle:         config.Lifecycle,
		packWriter:        config.PackWriter,
		runtime:           config.Runtime,
		owner:             config.Owner,
	}
}

func firstRuntimeConfig(configs []runtimeConfig) runtimeConfig {
	if len(configs) == 0 {
		return runtimeConfig{}
	}
	return configs[0]
}
