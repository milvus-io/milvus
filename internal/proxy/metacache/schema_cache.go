package metacache

import (
	"context"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	streamingstatus "github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var (
	SplitRefusalRetryBaseDelay          = 50 * time.Millisecond
	SplitRefusalRetryMaxDelay           = 500 * time.Millisecond
	SplitRefusalRetryMaxStalledAttempts = 60
	SplitRefusalRetryMaxTotalAttempts   = 120
)

// IsSplitRefusalError reports whether StreamingNode definitively rejected a
// shard-targeted request before persistence because the addressed shard was
// fenced or retired by shard split. An error marked AppendOutcomeUnknown is
// never a safe split refusal, even when its final cause is SHARD_FENCED.
func IsSplitRefusalError(err error) bool {
	if err == nil || merr.IsMilvusError(err) || streamingstatus.IsAppendOutcomeUnknown(err) {
		return false
	}
	st := streamingstatus.AsStreamingError(err)
	return st.IsShardFenced() || st.IsRoutingStale()
}

// SplitRefusalRetry bounds metadata refresh retries when StreamingNode rejects
// a shard-targeted operation with SHARD_FENCED or ROUTING_STALE during the
// SwitchShardSplit Stage 1 -> RootCoord callback window.
type SplitRefusalRetry struct {
	knownUpdateTS   uint64
	attempts        int
	stalledAttempts int
	hasLastTS       bool
	lastUpdateTS    uint64
	immediateFirst  bool
}

func NewSplitRefusalRetry(knownUpdateTS uint64) SplitRefusalRetry {
	return SplitRefusalRetry{knownUpdateTS: knownUpdateTS}
}

func NewImmediateSplitRefusalRetry(knownUpdateTS uint64) SplitRefusalRetry {
	return SplitRefusalRetry{knownUpdateTS: knownUpdateTS, immediateFirst: true}
}

func (r *SplitRefusalRetry) KnownUpdateTS() uint64 {
	return r.knownUpdateTS
}

func (r *SplitRefusalRetry) Wait(ctx context.Context, collectionName string, collectionID int64) error {
	if r.attempts >= SplitRefusalRetryMaxStalledAttempts {
		mlog.Warn(ctx, "shard split metadata refresh did not converge within retry cap",
			mlog.FieldCollectionName(collectionName),
			mlog.FieldCollectionID(collectionID),
			mlog.Int("attempts", r.attempts))
		if collectionID != 0 {
			return merr.WrapErrServiceNotReadyMsg("collection %d shard split metadata refresh did not converge after %d retries", collectionID, r.attempts)
		}
		return merr.WrapErrServiceNotReadyMsg("collection %q shard split metadata refresh did not converge after %d retries", collectionName, r.attempts)
	}
	if err := WaitSplitRefusalBackoff(ctx, r.attempts); err != nil {
		return err
	}
	r.attempts++
	return nil
}

func (r *SplitRefusalRetry) RefreshCollection(ctx context.Context, cache Cache, dbName string, collectionID int64) (*CollectionInfo, error) {
	if r.immediateFirst {
		r.immediateFirst = false
		info, err := RefreshCollectionOnce(ctx, cache, dbName, collectionID, r.knownUpdateTS)
		if err != nil {
			return nil, err
		}
		r.knownUpdateTS = info.UpdateTimestamp
		r.hasLastTS = true
		r.lastUpdateTS = info.UpdateTimestamp
		return info, nil
	}
	if r.attempts >= SplitRefusalRetryMaxTotalAttempts {
		mlog.Warn(ctx, "shard split routing refresh exceeded total retry cap",
			mlog.FieldDbName(dbName),
			mlog.FieldCollectionID(collectionID),
			mlog.Uint64("knownUpdateTS", r.knownUpdateTS),
			mlog.Int("attempts", r.attempts),
			mlog.Int("stalledAttempts", r.stalledAttempts))
		return nil, merr.WrapErrServiceNotReadyMsg("collection %d shard split routing retry limit (%d) exceeded", collectionID, r.attempts)
	}
	if err := WaitSplitRefusalBackoff(ctx, r.attempts); err != nil {
		return nil, err
	}
	info, err := RefreshCollectionOnce(ctx, cache, dbName, collectionID, r.knownUpdateTS)
	if err != nil {
		return nil, err
	}
	r.attempts++
	r.knownUpdateTS = info.UpdateTimestamp
	if r.hasLastTS && info.UpdateTimestamp == r.lastUpdateTS {
		r.stalledAttempts++
		if r.stalledAttempts >= SplitRefusalRetryMaxStalledAttempts {
			mlog.Warn(ctx, "shard split routing refresh stalled at unchanged catalog timestamp",
				mlog.FieldDbName(dbName),
				mlog.FieldCollectionID(collectionID),
				mlog.Uint64("knownUpdateTS", r.knownUpdateTS),
				mlog.Int("attempts", r.attempts),
				mlog.Int("stalledAttempts", r.stalledAttempts))
			return nil, merr.WrapErrServiceNotReadyMsg("collection %d shard split routing did not advance after %d retries", collectionID, r.stalledAttempts)
		}
	} else {
		r.hasLastTS = true
		r.lastUpdateTS = info.UpdateTimestamp
		r.stalledAttempts = 0
	}
	return info, nil
}

func WaitSplitRefusalBackoff(ctx context.Context, attempt int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	delay := min(SplitRefusalRetryMaxDelay, SplitRefusalRetryBaseDelay<<min(attempt, 4))
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

type inPlaceCollectionRefresher interface {
	RefreshCollectionByID(ctx context.Context, database string, collectionID int64, knownTS uint64) (*CollectionInfo, error)
}

type inPlacePreparingSplitApplier interface {
	ApplyPreparingShardSplit(ctx context.Context, database string, collectionID int64, split *streamingpb.VChannelSplitState) (*CollectionInfo, bool, error)
}

// PatchPreparingShardSplit applies one shard's PrepareShardSplit write routing
// (queried directly from that shard's StreamingNode) onto cached collection
// metadata without consulting RootCoord.
func PatchPreparingShardSplit(
	ctx context.Context,
	cache Cache,
	dbName string,
	collectionID int64,
	base *CollectionInfo,
	split *streamingpb.VChannelSplitState,
) (*CollectionInfo, bool, error) {
	if applier, ok := cache.(inPlacePreparingSplitApplier); ok {
		return applier.ApplyPreparingShardSplit(ctx, dbName, collectionID, split)
	}
	if base == nil {
		var err error
		base, err = cache.GetCollectionInfo(ctx, dbName, "", collectionID)
		if err != nil {
			return nil, false, err
		}
	}
	return base.WithPreparingShardSplit(split)
}

func RefreshCollectionOnce(ctx context.Context, cache Cache, dbName string, collectionID int64, knownTS uint64) (*CollectionInfo, error) {
	if refresher, ok := cache.(inPlaceCollectionRefresher); ok {
		return refresher.RefreshCollectionByID(ctx, dbName, collectionID, knownTS)
	}
	if knownTS != 0 {
		cached, err := cache.GetCollectionInfo(ctx, dbName, "", collectionID)
		if err != nil {
			return nil, err
		}
		if cached.UpdateTimestamp > knownTS {
			return cached, nil
		}
	}
	cache.RemoveCollectionsByID(ctx, collectionID)
	return cache.GetCollectionInfo(ctx, dbName, "", collectionID)
}

// PreferredVChannels returns VChannels ordered with ShardNormal (non-splitting)
// shards first so schema and analyzer RPCs avoid shards currently preparing a
// split when sibling shards are available.
func (info *CollectionInfo) PreferredVChannels() []string {
	if info == nil {
		return nil
	}
	if len(info.VChannels) <= 1 || info.WriteRoute == nil {
		return info.VChannels
	}
	ordered := make([]string, 0, len(info.VChannels))
	for _, vc := range info.VChannels {
		t := info.WriteRoute.Target(vc)
		if t.LogicalVChannel == vc && !t.Preparing() {
			ordered = append(ordered, vc)
		}
	}
	if len(ordered) == 0 || len(ordered) == len(info.VChannels) {
		return info.VChannels
	}
	for _, vc := range info.VChannels {
		t := info.WriteRoute.Target(vc)
		if t.LogicalVChannel != vc || t.Preparing() {
			ordered = append(ordered, vc)
		}
	}
	return ordered
}

func orderedCollectionVChannels(vchannels []string, shardInfos []*schemapb.CollectionShardInfo) []string {
	if len(vchannels) <= 1 || len(shardInfos) == 0 {
		return vchannels
	}
	states := make(map[string]schemapb.ShardState, len(shardInfos))
	for _, si := range shardInfos {
		if si != nil {
			states[si.GetVchannelName()] = si.GetState()
		}
	}
	ordered := make([]string, 0, len(vchannels))
	for _, vc := range vchannels {
		if states[vc] == schemapb.ShardState_ShardNormal {
			ordered = append(ordered, vc)
		}
	}
	if len(ordered) == 0 || len(ordered) == len(vchannels) {
		return vchannels
	}
	for _, vc := range vchannels {
		if states[vc] != schemapb.ShardState_ShardNormal {
			ordered = append(ordered, vc)
		}
	}
	return ordered
}

// GetWriteSchema returns the cached current write schema, refreshing from SN on a miss. Unlike
// the published read schema in CollectionInfo, this schema includes system fields.
func (info *CollectionInfo) GetWriteSchema(ctx context.Context) (*SchemaInfo, error) {
	candidates := info.PreferredVChannels()
	if len(candidates) == 0 {
		return nil, merr.WrapErrServiceNotReadyMsg("collection %d has no schema channel", info.CollID)
	}
	var lastErr error
	for _, vc := range candidates {
		schema, err := streaming.WAL().SchemaClient().GetCurrentWriteSchema(ctx, streaming.GetCurrentWriteSchemaRequest{VChannel: vc})
		if !IsSplitRefusalError(err) {
			return schema, err
		}
		lastErr = err
	}
	return nil, lastErr
}

// loadCollectionSchema refreshes the published version on every MetaCache miss,
// including metadata-only changes that do not advance the schema version.
func loadCollectionSchema(ctx context.Context, collection *milvuspb.DescribeCollectionResponse) (*SchemaInfo, error) {
	candidates := orderedCollectionVChannels(collection.GetVirtualChannelNames(), collection.GetShardInfos())
	if len(candidates) == 0 {
		return nil, merr.WrapErrServiceNotReadyMsg("collection %d has no schema channel", collection.GetCollectionID())
	}
	var full *SchemaInfo
	var err error
	for _, vc := range candidates {
		full, err = streaming.WAL().SchemaClient().GetSchemaVersion(ctx, streaming.GetSchemaVersionRequest{
			VChannel: vc, Version: collection.GetSchema().GetVersion(), BypassCache: true,
		})
		if !IsSplitRefusalError(err) {
			break
		}
	}
	if err != nil {
		return nil, err
	}
	// Only the protobuf envelope and field slice are detached. Field nodes stay
	// shared and immutable; build the read indices once for this cache entry so
	// name lookup has the same visibility as field enumeration.
	schema := schemautil.ShallowSchema(full.CollectionSchema)
	schema.Fields = make([]*schemapb.FieldSchema, 0, len(full.GetFields()))
	for _, field := range full.GetFields() {
		if !common.IsSystemField(field.GetFieldID()) {
			schema.Fields = append(schema.Fields, field)
		}
	}
	return NewSchemaInfo(schema)
}
