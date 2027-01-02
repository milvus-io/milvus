package queryresource

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// QueryRuntimeModule is a concrete vchannel resource module managed by
// QueryRuntime. Modules do not observe WAL directly.
// After preparation, live events, monotonic Advance calls and Close share one
// serialized application path. Advance must not wait for owner callbacks or I/O.
type QueryRuntimeModule interface {
	Prepare(context.Context, walview.VChannelWALView) error
	// ApplyLiveEvent may partially apply an event before returning an error.
	// The caller must discard unpublished resources on error, or panic if they
	// are already serving queries. A failed event must not be skipped or retried
	// on the same resources.
	ApplyLiveEvent(context.Context, walview.VChannelResourceEvent) error
	Advance(qviews.DataVersion)
	Close()
}

// A schema change can require remote resources before it can be applied.
// Preparation must tolerate concurrent Advance and Close. The owner serializes
// apply with other mutations and always releases the preparation afterwards.
type schemaChangePreparer interface {
	NeedsSchemaPreparation(walview.VChannelResourceEvent) bool
	PrepareSchemaChange(context.Context, walview.VChannelResourceEvent) (apply func(context.Context) error, release func(), err error)
}

// QueryRuntimeWriteSchemaModule reports progress on the ordered WAL write path.
// Read resources instead prepare each view's exact schema and load identity.
type QueryRuntimeWriteSchemaModule interface {
	WriteSchemaVersion() int32
}

// QueryRuntimeGrowingIndexModule prepares construction metadata for new growing
// vector fields. View-specific read metadata belongs to readSchemaBinding.
type QueryRuntimeGrowingIndexModule interface {
	PrepareGrowingIndexes(context.Context, []*indexpb.IndexInfo) error
}

// QueryRuntimeModuleBuilder creates an unprepared module owned by QueryRuntime.
type QueryRuntimeModuleBuilder interface {
	NewRuntime() (QueryRuntimeModule, error)
}

type LoadInfoProvider interface {
	QueryViewLoadInfo(ctx context.Context, collectionID int64, version uint64) (QueryViewLoadInfo, error)
}

type QueryViewLoadInfo struct {
	PartitionIDs   []int64
	LoadFields     []*viewpb.LoadFieldConfig
	RequiredFields []*viewpb.LoadFieldConfig
	IndexInfos     []*indexpb.IndexInfo
}

// QueryRuntimeReleaseModule completes resource transitions before a DataView may Drop.
type QueryRuntimeReleaseModule interface {
	BeforeRelease(context.Context, qviews.DataVersion, int64) error
}
