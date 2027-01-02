package streamingcoord

import (
	"cmp"
	"context"
	"path"
	"slices"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/generic"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// ReplicaTopologyCatalog stores desired replica sets
// (metastore.WALTopologyType) and their revision fences
// (metastore.WALTopologyRevisionType) through the generic catalog. Only the
// offline migration of legacy PChannelMeta records reads and writes kv
// directly.
type ReplicaTopologyCatalog struct {
	kv      kv.MetaKv
	catalog metastore.GenericCatalog
}

// NewReplicaTopologyCatalog returns the topology catalog over meta, the raw
// meta KV; the catalog is rooted at the KV's own root path.
func NewReplicaTopologyCatalog(meta kv.MetaKv) *ReplicaTopologyCatalog {
	return &ReplicaTopologyCatalog{
		kv:      meta,
		catalog: generic.NewCatalog(meta, meta.GetPath("")),
	}
}

// MigrateLegacyPChannels preserves only a confirmed owner of the latest term.
// All other channels must drain before a fresh writer can be granted.
func (c *ReplicaTopologyCatalog) MigrateLegacyPChannels(ctx context.Context) error {
	keys, values, err := c.kv.LoadWithPrefix(ctx, PChannelMetaPrefix)
	if err != nil {
		return err
	}
	if len(values) == 0 {
		return nil
	}
	// MixCoord cannot serve AllocID until after StreamingCoord starts. Use
	// small local IDs below the timestamp-based allocator range, reserving
	// every ID already persisted by earlier batches or existing topologies.
	existing, err := c.List(ctx)
	if err != nil {
		return err
	}
	used := make(map[int64]struct{})
	for _, t := range existing {
		used[t.WriterReplicaId] = struct{}{}
		for _, m := range t.Members {
			used[m.WalReplicaId] = struct{}{}
		}
	}
	nextID := int64(1)
	order := make([]int, len(keys))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(i, j int) int { return cmp.Compare(path.Base(keys[i]), path.Base(keys[j])) })

	type migration struct {
		name, previous, next string
	}
	pending := make([]migration, 0, len(values))
	for _, i := range order {
		raw := values[i]
		name := path.Base(keys[i])
		var legacy streamingpb.PChannelMeta
		if proto.Unmarshal([]byte(raw), &legacy) != nil || legacy.GetChannel().GetName() != name {
			return merr.WrapErrDataIntegrityMsg("invalid legacy PChannelMeta at %s", keys[i])
		}
		term := legacy.Channel.Term
		for _, history := range legacy.Histories {
			term = max(term, history.GetTerm())
		}
		if term < 0 {
			return merr.WrapErrDataIntegrityMsg("negative writer term %d at %s", term, keys[i])
		}
		topology := &streamingpb.WALReplicaTopology{Pchannel: name, Revision: 1, WriterTerm: term}
		if node := legacy.GetNode().GetServerId(); node > 0 && legacy.GetState() == streamingpb.PChannelMetaState_PCHANNEL_META_STATE_ASSIGNED &&
			term > 0 && legacy.Channel.Term == term {
			for {
				if _, taken := used[nextID]; !taken {
					break
				}
				nextID++
			}
			topology.WriterReplicaId = nextID
			topology.Members = []*streamingpb.WALReplicaPlacement{{NodeId: node, WalReplicaId: nextID}}
			used[nextID] = struct{}{}
			nextID++
		}
		value, err := proto.Marshal(topology)
		if err != nil {
			return err
		}
		pending = append(pending, migration{name: name, previous: raw, next: string(value)})
	}
	// Each channel needs two puts and one delete in the same transaction.
	batchSize := max(1, paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum.GetAsInt()/3)
	for batch := range slices.Chunk(pending, batchSize) {
		saves := make(map[string]string, 2*len(batch))
		removes := make([]string, 0, len(batch))
		guards := make([]predicates.Predicate, 0, 2*len(batch))
		for _, entry := range batch {
			oldKey := BuildPChannelInfoPath(entry.name)
			newKey := TopologyKey(entry.name)
			saves[newKey] = entry.next
			saves[TopologyRevisionKey(entry.name)] = "1"
			removes = append(removes, oldKey)
			guards = append(guards, predicates.ValueEqual(oldKey, entry.previous), predicates.KeyNotExist(newKey))
		}
		if err := c.kv.MultiSaveAndRemove(ctx, saves, removes, guards...); err != nil {
			return err
		}
	}
	mlog.Info(ctx, "migrated legacy PChannel assignments to WAL replica topologies", mlog.Int("count", len(pending)))
	return nil
}

// List returns every topology by pchannel; a record that does not decode,
// lacks a positive revision or names another pchannel fails it.
func (c *ReplicaTopologyCatalog) List(ctx context.Context) (map[string]*streamingpb.WALReplicaTopology, error) {
	return metastore.ListWALTopologies(ctx, c.catalog)
}

func TopologyKey(channel string) string {
	return WALTopologyPrefix + channel
}

// TopologyRevisionKey is outside the topology scan prefix.
func TopologyRevisionKey(channel string) string {
	return WALTopologyRevisionPrefix + channel
}

func TopologyRevisionValue(revision int64) string {
	return strconv.FormatInt(revision, 10)
}

// Save compares the desired state read by the planner. In particular a stale
// coordinator cannot restore an old membership after a new leader has published.
func (c *ReplicaTopologyCatalog) Save(ctx context.Context, previous, next *streamingpb.WALReplicaTopology) error {
	return c.catalog.Update(ctx, metastore.SaveWALTopology(previous, next)...)
}

// Get loads the current writer authorization immediately before executing a
// handoff operation. A queued RPC cannot authorize a superseded successor.
func (c *ReplicaTopologyCatalog) Get(ctx context.Context, name string) (*streamingpb.WALReplicaTopology, error) {
	return metastore.GetWALTopology(ctx, c.catalog, name)
}

// LoadAssignedWriterTerm returns the desired writer term and a predicate for the
// exact stored topology. A missing or closed topology grants no writer term.
func LoadAssignedWriterTerm(ctx context.Context, name string, load func(context.Context, string) (string, bool, error)) (int64, predicates.Predicate, error) {
	key := TopologyKey(name)
	raw, found, err := load(ctx, key)
	if err != nil || !found {
		return 0, nil, err
	}

	var topology streamingpb.WALReplicaTopology
	if err := proto.Unmarshal([]byte(raw), &topology); err != nil {
		return 0, nil, merr.WrapErrDataIntegrity(err, "decode WAL replica topology for %s", name)
	}
	if topology.Pchannel != name || topology.Revision <= 0 {
		return 0, nil, merr.WrapErrDataIntegrityMsg("invalid WAL replica topology for %s", name)
	}
	if topology.WriterReplicaId == 0 {
		return 0, nil, nil
	}
	if topology.WriterTerm <= 0 {
		return 0, nil, merr.WrapErrDataIntegrityMsg("invalid writer term %d for %s", topology.WriterTerm, name)
	}
	return topology.WriterTerm, predicates.ValueEqual(key, raw), nil
}
