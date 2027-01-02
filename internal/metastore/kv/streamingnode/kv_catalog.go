package streamingnode

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// NewCataLog creates a new streaming-node catalog instance.
// It's used to persist the recovery info for a streaming node and wal.
// The catalog is shown as following:
// streamingnode-meta
// └── wal
//
//	├── pchannel-1
//	│   ├── checkpoint
//	│   ├── vchannels
//	│   │   ├── vchannel-1
//	│   │   │   ├── schema/version-1
//	│   │   │   └── schema/version-2
//	│   │   ├── vchannel-2
//	│   │   │   └── schema/version-1
//	│   └── segment-assign
//	│       ├── 456398247934
//	│       ├── 456398247936
//	│       └── 456398247939
//	└── pchannel-2
//	    ├── checkpoint
//	    ├── vchannels
//	    │   ├── vchannel-1
//	    │   └── vchannel-2
//	    └── segment-assign
//	        ├── 456398247934
//	        ├── 456398247935
//	        └── 456398247938
func NewCataLog(metaKV kv.MetaKv) metastore.StreamingNodeCataLog {
	return &catalog{
		metaKV: kv.NewReliableWriteMetaKv(metaKV),
	}
}

// catalog is a kv based catalog.
type catalog struct {
	writer *recoveryWriter
	metaKV kv.MetaKv
}

// ListVChannel lists the vchannel info of the pchannel.
func (c *catalog) ListVChannel(ctx context.Context, pchannelName string) ([]*streamingpb.VChannelMeta, error) {
	prefix := buildVChannelPrefix(pchannelName)
	keys, values, err := c.metaKV.LoadWithPrefix(ctx, prefix)
	if err != nil {
		return nil, err
	}
	return c.newVChannelMetaFromKV(prefix, keys, values, "")
}

// GetVChannelWithSchemas reads the base and its schema history at one KV
// snapshot. The base itself is the prefix, so v1 can also match v10. Filter
// these neighbors before decoding any values, including malformed ones.
func (c *catalog) GetVChannelWithSchemas(ctx context.Context, pchannelName, vchannelName string) (*streamingpb.VChannelMeta, error) {
	if vchannelName == "" {
		return nil, nil
	}
	keys, values, err := c.metaKV.LoadWithPrefix(ctx, buildVChannelKey(pchannelName, vchannelName))
	if err != nil {
		return nil, err
	}
	metas, err := c.newVChannelMetaFromKV(buildVChannelPrefix(pchannelName), keys, values, vchannelName)
	if err != nil || len(metas) == 0 {
		return nil, err
	}
	return metas[0], nil
}

func (c *catalog) GetVChannelBase(ctx context.Context, pchannelName, vchannelName string) (*streamingpb.VChannelMeta, error) {
	value, err := c.metaKV.Load(ctx, buildVChannelKey(pchannelName, vchannelName))
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return decodeVChannelBase(value, pchannelName, vchannelName)
}

// GetVChannelBases reads the same records as GetVChannelBase, without loading
// schema history. Only cancellation aborts the entire scheduling round.
func (c *catalog) GetVChannelBases(ctx context.Context, channels []string) (map[string]*streamingpb.VChannelMeta, error) {
	bases := make(map[string]*streamingpb.VChannelMeta, len(channels))
	for batch := range slices.Chunk(channels, max(1, c.metaKV.MaxTxnOps())) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		keys := make([]string, len(batch))
		for i, channel := range batch {
			keys[i] = buildVChannelKey(funcutil.ToPhysicalChannel(channel), channel)
		}
		values, err := c.metaKV.MultiLoad(ctx, keys)
		// etcd and TiKV preserve positions for missing keys.
		if (err != nil && !errors.Is(err, merr.ErrIoKeyNotFound)) || len(values) != len(keys) {
			mlog.RatedWarn(ctx, 1, "deferring VChannel batch after incomplete metadata read", mlog.Int("channels", len(batch)), mlog.Err(err))
			continue
		}
		for i, channel := range batch {
			base, err := decodeVChannelBase(values[i], funcutil.ToPhysicalChannel(channel), channel)
			if err != nil {
				mlog.RatedWarn(ctx, 1, "deferring VChannel with unavailable base", mlog.FieldVChannel(channel), mlog.Err(err))
				continue
			}
			bases[channel] = base
		}
	}
	return bases, ctx.Err()
}

func decodeVChannelBase(value, pchannelName, vchannelName string) (*streamingpb.VChannelMeta, error) {
	meta := &streamingpb.VChannelMeta{}
	if err := proto.Unmarshal([]byte(value), meta); err != nil {
		return nil, merr.WrapErrDataIntegrity(err, "invalid VChannel base metadata for %s/%s", pchannelName, vchannelName)
	}
	if meta.GetVchannel() != vchannelName {
		return nil, merr.WrapErrDataIntegrityMsg("VChannel base metadata mismatch: requested %s, got %s", vchannelName, meta.GetVchannel())
	}
	return meta, nil
}

// newVChannelMetaFromKV groups the vchannel meta by the vchannel name.
func (c *catalog) newVChannelMetaFromKV(prefix string, keys []string, values []string, onlyVChannel string) ([]*streamingpb.VChannelMeta, error) {
	keys = removePrefix(prefix, keys)
	vchannels := make(map[string]*streamingpb.VChannelMeta, len(keys))
	schemas := make(map[string][]*streamingpb.CollectionSchemaOfVChannel, len(keys))
	for idx, key := range keys {
		ks := strings.Split(key, "/")
		if onlyVChannel != "" && ks[0] != onlyVChannel {
			continue
		}
		switch len(ks) {
		case 1:
			// the vchannel vchannel path.
			vchannel := &streamingpb.VChannelMeta{}
			if err := proto.Unmarshal([]byte(values[idx]), vchannel); err != nil {
				return nil, errors.Wrapf(err, "unmarshal vchannel meta %s failed", key)
			}
			if vchannel.GetVchannel() != ks[0] {
				return nil, merr.WrapErrDataIntegrityMsg("mismatched vchannel recovery meta, key %s, meta %s", ks[0], vchannel.GetVchannel())
			}
			vchannels[ks[0]] = vchannel
		case 3: // {{vchannel}}/schema/{{version}}
			// the schema path.
			channelName := ks[0]
			if ks[1] != DirectorySchema {
				continue
			}
			schema := &streamingpb.CollectionSchemaOfVChannel{}
			if err := proto.Unmarshal([]byte(values[idx]), schema); err != nil {
				return nil, errors.Wrapf(err, "unmarshal schema %s failed", key)
			}
			if _, ok := schemas[channelName]; !ok {
				schemas[channelName] = make([]*streamingpb.CollectionSchemaOfVChannel, 0, 2)
			}
			schemas[channelName] = append(schemas[channelName], schema)
		}
	}
	vchannelsWithSchemas := make([]*streamingpb.VChannelMeta, 0, len(vchannels))
	for vchannelName, vchannel := range vchannels {
		// Schema writes precede the base during a chunked snapshot. Only the
		// base checkpoint publishes them; a newer schema left by an interrupted
		// snapshot must be reconstructed by WAL replay instead of loaded here.
		visibleSchemas := make([]*streamingpb.CollectionSchemaOfVChannel, 0, len(schemas[vchannelName]))
		for _, schema := range schemas[vchannelName] {
			if schema.GetCheckpointTimeTick() <= vchannel.GetCheckpointTimeTick() {
				visibleSchemas = append(visibleSchemas, schema)
			}
		}
		if len(visibleSchemas) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("vchannel %s missing schemas in recovery info", vchannelName)
		}
		if vchannel.CollectionInfo == nil {
			return nil, merr.WrapErrDataIntegrityMsg("vchannel %s missing collection info in recovery metadata", vchannelName)
		}
		sort.Slice(visibleSchemas, func(i, j int) bool {
			// order by checkpoint time tick.
			return visibleSchemas[i].CheckpointTimeTick < visibleSchemas[j].CheckpointTimeTick
		})
		vchannel.CollectionInfo.Schemas = visibleSchemas
		vchannelsWithSchemas = append(vchannelsWithSchemas, vchannel)
	}
	return vchannelsWithSchemas, nil
}

// getRemovalAndSaveForVChannel gets the removal and save for vchannel.
func (c *catalog) getRemovalAndSaveForVChannel(pchannelName string, info *streamingpb.VChannelMeta) ([]string, map[string]string, error) {
	removes := make([]string, 0, len(info.CollectionInfo.Schemas)+1)
	kvs := make(map[string]string, len(info.CollectionInfo.Schemas)+1)

	key := buildVChannelKey(pchannelName, info.GetVchannel())
	// Save the schema of the vchannel.
	for _, schema := range info.GetCollectionInfo().GetSchemas() {
		switch schema.State {
		case streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
			streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_DROPPED:
			data, err := proto.Marshal(schema)
			if err != nil {
				return nil, nil, merr.WrapErrSerializationFailed(err, "marshal schema %d at pchannel %s", schema.GetCheckpointTimeTick(), pchannelName)
			}
			kvs[buildVChannelSchemaKey(pchannelName, info.GetVchannel(), schema.GetCheckpointTimeTick())] = string(data)
		default:
			return nil, nil, merr.WrapErrDataIntegrityMsg("unknown vchannel schema state in recovery meta: vchannel %s schema %d", info.GetVchannel(), schema.GetCheckpointTimeTick())
		}
	}
	data, err := marshalVChannelBaseMeta(pchannelName, info)
	if err != nil {
		return nil, nil, err
	}
	kvs[key] = data
	return removes, kvs, nil
}

func marshalVChannelBaseMeta(pchannelName string, info *streamingpb.VChannelMeta) (string, error) {
	// Schema is saved in separate keys. The caller passes a stable snapshot, so
	// temporarily excluding it avoids an additional full-meta clone.
	oldSchemas := info.CollectionInfo.Schemas
	info.CollectionInfo.Schemas = nil
	data, err := proto.Marshal(info)
	info.CollectionInfo.Schemas = oldSchemas
	if err != nil {
		return "", merr.WrapErrSerializationFailed(err, "marshal vchannel %s at pchannel %s", info.GetVchannel(), pchannelName)
	}
	return string(data), nil
}

// ListSegmentAssignment lists the segment assignment info of the pchannel.
func (c *catalog) ListSegmentAssignment(ctx context.Context, pChannelName string) ([]*streamingpb.SegmentAssignmentMeta, error) {
	prefix := buildSegmentAssignmentPrefix(pChannelName)
	keys, values, err := c.metaKV.LoadWithPrefix(ctx, prefix)
	if err != nil {
		return nil, err
	}

	infos := make([]*streamingpb.SegmentAssignmentMeta, 0, len(values))
	for k, value := range values {
		info := &streamingpb.SegmentAssignmentMeta{}
		if err = proto.Unmarshal([]byte(value), info); err != nil {
			return nil, errors.Wrapf(err, "unmarshal pchannel %s failed", keys[k])
		}
		segmentID, err := strconv.ParseInt(typeutil.After(keys[k], prefix), 10, 64)
		if err != nil || segmentID != info.GetSegmentId() {
			return nil, merr.WrapErrDataIntegrityMsg("mismatched segment assignment recovery meta, key %s, meta %d", keys[k], info.GetSegmentId())
		}
		// Older snapshots may contain full paths, IDs or a mix of both.
		if err := binlog.CompressSegmentBinlogs(info.GetPersistedStorage()); err != nil {
			return nil, errors.Wrapf(err, "normalize binlogs for %s", keys[k])
		}
		infos = append(infos, info)
	}
	return infos, nil
}

// ListQueryViews lists the StreamingNode query view recovery metadata of the pchannel.
func (c *catalog) ListQueryViews(ctx context.Context, pChannelName string) ([]*viewpb.QueryViewOfShard, error) {
	prefix := buildQueryViewPrefix(pChannelName)
	keys, values, err := c.metaKV.LoadWithPrefix(ctx, prefix)
	if err != nil {
		return nil, err
	}

	views := make([]*viewpb.QueryViewOfShard, 0, len(values))
	for idx, value := range values {
		view := &viewpb.QueryViewOfShard{}
		if err := proto.Unmarshal([]byte(value), view); err != nil {
			return nil, merr.Wrapf(err, "unmarshal query view %s failed", keys[idx])
		}
		expectedKey, err := buildQueryViewKey(pChannelName, view.GetMeta())
		if err != nil {
			return nil, err
		}
		if typeutil.After(keys[idx], prefix) != typeutil.After(expectedKey, prefix) {
			return nil, merr.WrapErrDataIntegrityMsg(
				"mismatched query view recovery meta, key %s, vchannel %s",
				keys[idx],
				view.GetMeta().GetVchannel(),
			)
		}
		views = append(views, view)
	}
	return views, nil
}

// SaveQueryViews persists Up views and removes recovery records in every other state.
func (c *catalog) SaveQueryViews(ctx context.Context, pChannelName string, views []*viewpb.QueryViewOfShard) error {
	return c.saveQueryViews(ctx, pChannelName, views)
}

// CommitReplicaQueryView checks the desired topology and catalog writer term
// in the transaction publishing Up or removing its durable record.
func (c *catalog) CommitReplicaQueryView(ctx context.Context, t *streamingpb.WALReplicaTopology, v *viewpb.QueryViewOfShard) error {
	topo, err := proto.Marshal(t)
	if err != nil {
		return err
	}
	if c.writer == nil || c.writer.value != strconv.FormatInt(t.WriterTerm, 10) {
		return metastore.ErrRecoveryWriterFenced
	}
	return c.saveQueryViews(ctx, t.Pchannel, []*viewpb.QueryViewOfShard{v}, predicates.ValueEqual(streamingcoord.TopologyKey(t.Pchannel), string(topo)))
}

func (c *catalog) saveQueryViews(ctx context.Context, pChannelName string, views []*viewpb.QueryViewOfShard, guards ...predicates.Predicate) error {
	if len(views) == 0 {
		return nil
	}

	saves := make(map[string]string, len(views))
	removals := make([]string, 0)
	for _, view := range views {
		meta := view.GetMeta()
		key, err := buildQueryViewKey(pChannelName, meta)
		if err != nil {
			return err
		}
		if meta.GetState() == viewpb.QueryViewState_QueryViewStateUp {
			data, err := marshalQueryViewForPersistence(view)
			if err != nil {
				return merr.Wrapf(err, "marshal query view %s at pchannel %s failed", meta.GetVchannel(), pChannelName)
			}
			removals = removeString(removals, key)
			saves[key] = string(data)
			continue
		}
		delete(saves, key)
		removals = append(removals, key)
	}
	w, err := c.writable(pChannelName)
	if err != nil {
		return err
	}
	if len(guards) > 0 {
		return w.MultiSaveAndRemove(ctx, saves, removals, guards...)
	}
	// Retrying an idempotent view write cannot consume its own term predicate.
	policy := backoff.NewExponentialBackOff()
	policy.InitialInterval = 10 * time.Millisecond
	policy.MaxInterval = time.Second
	policy.MaxElapsedTime = 0
	return backoff.Retry(func() error {
		err := w.MultiSaveAndRemove(ctx, saves, removals)
		if errors.Is(err, metastore.ErrRecoveryWriterFenced) {
			return backoff.Permanent(err)
		}
		return err
	}, backoff.WithContext(policy, ctx))
}

// SaveSegmentAssignments saves the segment assignment info to meta storage.
// GetConsumeCheckpoint gets the consuming checkpoint of the wal.
func (c *catalog) GetConsumeCheckpoint(ctx context.Context, pchannelName string) (*streamingpb.WALCheckpoint, error) {
	return c.loadWALCheckpoint(ctx, buildConsumeCheckpointKey(pchannelName))
}

func (c *catalog) GetLegacyReplayAnchor(ctx context.Context, pchannelName string) (*streamingpb.WALCheckpoint, error) {
	return c.loadWALCheckpoint(ctx, buildWALPrefix(pchannelName)+keyLegacyReplayAnchor)
}

func (c *catalog) loadWALCheckpoint(ctx context.Context, key string) (*streamingpb.WALCheckpoint, error) {
	value, err := c.metaKV.Load(ctx, key)
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	val := &streamingpb.WALCheckpoint{}
	if err = proto.Unmarshal([]byte(value), val); err != nil {
		return nil, err
	}
	return val, nil
}

// GetSalvageCheckpoint gets all salvage checkpoints for a channel (one per source cluster).
func (c *catalog) GetSalvageCheckpoint(ctx context.Context, pchannelName string) ([]*commonpb.ReplicateCheckpoint, error) {
	prefix := buildSalvageCheckpointPrefix(pchannelName)
	_, values, err := c.metaKV.LoadWithPrefix(ctx, prefix)
	if err != nil {
		return nil, err
	}
	checkpoints := make([]*commonpb.ReplicateCheckpoint, 0, len(values))
	for _, value := range values {
		val := &commonpb.ReplicateCheckpoint{}
		if err = proto.Unmarshal([]byte(value), val); err != nil {
			return nil, err
		}
		checkpoints = append(checkpoints, val)
	}
	return checkpoints, nil
}

// Prefix functions: return paths ending with "/" for LoadWithPrefix queries.

// buildWALPrefix returns the prefix for all WAL metadata under a pchannel.
func buildWALPrefix(pchannelName string) string {
	return MetaPrefix + "/" + DirectoryWAL + "/" + pchannelName + "/"
}

// buildVChannelPrefix returns the prefix for all vchannel metadata under a pchannel.
func buildVChannelPrefix(pChannelName string) string {
	return buildWALPrefix(pChannelName) + DirectoryVChannel + "/"
}

// buildSegmentAssignmentPrefix returns the prefix for all segment assignment metadata under a pchannel.
func buildSegmentAssignmentPrefix(pChannelName string) string {
	return buildWALPrefix(pChannelName) + DirectorySegmentAssign + "/"
}

func buildQueryViewPrefix(pChannelName string) string {
	return buildWALPrefix(pChannelName) + DirectoryQueryView + "/"
}

// Key functions: return exact keys for individual records.

// buildVChannelKey returns the key for a specific vchannel's metadata.
func buildVChannelKey(pChannelName string, vchannelName string) string {
	return buildVChannelPrefix(pChannelName) + vchannelName
}

// buildVChannelSchemaKey returns the key for a specific vchannel schema version.
func buildVChannelSchemaKey(pChannelName string, vchannelName string, version uint64) string {
	return buildVChannelKey(pChannelName, vchannelName) + "/" + DirectorySchema + "/" + strconv.FormatUint(version, 10)
}

// buildSegmentAssignmentKey returns the key for a specific segment assignment.
func buildSegmentAssignmentKey(pChannelName string, segmentID int64) string {
	return buildSegmentAssignmentPrefix(pChannelName) + strconv.FormatInt(segmentID, 10)
}

func buildQueryViewKey(pChannelName string, meta *viewpb.QueryViewMeta) (string, error) {
	if meta == nil {
		return "", merr.WrapErrServiceInternalMsg("query view meta is nil")
	}
	version := meta.GetVersion()
	if version == nil || version.GetDataVersion() == nil {
		return "", merr.WrapErrServiceInternalMsg("query view %s has nil version", meta.GetVchannel())
	}
	pchannel, collectionID, vchannelIndex, err := funcutil.ParseVChannel(meta.GetVchannel())
	if err != nil {
		return "", err
	}
	if pchannel != pChannelName {
		return "", merr.WrapErrServiceInternalMsg(
			"query view vchannel %s pchannel %s mismatches catalog pchannel %s",
			meta.GetVchannel(),
			pchannel,
			pChannelName,
		)
	}
	if collectionID != meta.GetCollectionId() {
		return "", merr.WrapErrServiceInternalMsg(
			"query view collection %d mismatches vchannel %s collection %d",
			meta.GetCollectionId(),
			meta.GetVchannel(),
			collectionID,
		)
	}
	dataVersion := version.GetDataVersion()
	return fmt.Sprintf("%s%d/%d/%d/%d/%d/%d",
		buildQueryViewPrefix(pChannelName),
		meta.GetCollectionId(), meta.GetReplicaId(), vchannelIndex,
		dataVersion.GetStreamingVersion(), dataVersion.GetCompactVersion(), version.GetQueryVersion(),
	), nil
}

// buildConsumeCheckpointKey returns the key for the consume checkpoint of a pchannel.
func buildConsumeCheckpointKey(pchannelName string) string {
	return buildWALPrefix(pchannelName) + KeyConsumeCheckpoint
}

// removePrefix removes the prefix from the keys.
func removePrefix(prefix string, keys []string) []string {
	for idx, key := range keys {
		keys[idx] = typeutil.After(key, prefix)
	}
	return keys
}

// buildSalvageCheckpointPrefix builds the prefix for all salvage checkpoints under a pchannel.
func buildSalvageCheckpointPrefix(pchannelName string) string {
	return buildWALPrefix(pchannelName) + KeySalvageCheckpoint + "/"
}

// buildSalvageCheckpointPath builds the path for salvage checkpoint for a specific source cluster.
func buildSalvageCheckpointPath(pchannelName, sourceClusterID string) string {
	return buildSalvageCheckpointPrefix(pchannelName) + sourceClusterID
}

func marshalQueryViewForPersistence(view *viewpb.QueryViewOfShard) ([]byte, error) {
	clone := proto.Clone(view).(*viewpb.QueryViewOfShard)
	for _, queryNode := range clone.GetQueryNode() {
		for _, partition := range queryNode.GetPartitions() {
			partition.ReadySegmentIds = nil
		}
	}
	return proto.Marshal(clone)
}

func removeString(values []string, value string) []string {
	for idx := 0; idx < len(values); {
		if values[idx] == value {
			values = append(values[:idx], values[idx+1:]...)
			continue
		}
		idx++
	}
	return values
}
