package streamingcoord

import (
	"context"
	"path"
	"slices"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// ReplicaTopologyCatalog holds the desired state at the PChannel key. Session
// routes and acknowledgements never enter this catalog.
type ReplicaTopologyCatalog struct{ kv kv.MetaKv }

func NewReplicaTopologyCatalog(meta kv.MetaKv) *ReplicaTopologyCatalog {
	return &ReplicaTopologyCatalog{kv: meta}
}

// MigrateLegacyPChannels converts old assignments before recovery. Empty membership
// requires a fresh inventory before granting a writer above the last allocated term.
func (c *ReplicaTopologyCatalog) MigrateLegacyPChannels(ctx context.Context) error {
	keys, values, err := c.kv.LoadWithPrefix(ctx, PChannelMetaPrefix)
	if err != nil {
		return err
	}
	type migration struct {
		name, previous, next string
	}
	var pending []migration
	for i, raw := range values {
		name := path.Base(keys[i])
		var topology streamingpb.WALReplicaTopology
		if proto.Unmarshal([]byte(raw), &topology) == nil && topology.Revision > 0 && topology.Pchannel == name {
			continue
		}
		var legacy streamingpb.PChannelMeta
		if proto.Unmarshal([]byte(raw), &legacy) != nil || legacy.GetChannel().GetName() != name {
			return merr.WrapErrDataIntegrityMsg("invalid WAL replica topology at %s", keys[i])
		}
		term := legacy.Channel.Term
		for _, history := range legacy.Histories {
			term = max(term, history.GetTerm())
		}
		if term < 0 {
			return merr.WrapErrDataIntegrityMsg("negative writer term %d at %s", term, keys[i])
		}
		value, err := proto.Marshal(&streamingpb.WALReplicaTopology{Pchannel: name, Revision: 1, WriterTerm: term})
		if err != nil {
			return err
		}
		pending = append(pending, migration{name: name, previous: raw, next: string(value)})
	}
	if len(pending) == 0 {
		return nil
	}
	batchSize := max(1, paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum.GetAsInt()/2)
	for batch := range slices.Chunk(pending, batchSize) {
		saves := make(map[string]string, 2*len(batch))
		guards := make([]predicates.Predicate, 0, len(batch))
		for _, entry := range batch {
			key := BuildPChannelInfoPath(entry.name)
			saves[key] = entry.next
			saves[TopologyRevisionKey(entry.name)] = "1"
			guards = append(guards, predicates.ValueEqual(key, entry.previous))
		}
		if err := c.kv.MultiSaveAndRemove(ctx, saves, nil, guards...); err != nil {
			return err
		}
	}
	mlog.Info(ctx, "migrated legacy PChannel assignments to WAL replica topologies", mlog.Int("count", len(pending)))
	return nil
}

func (c *ReplicaTopologyCatalog) List(ctx context.Context) (map[string]*streamingpb.WALReplicaTopology, error) {
	keys, values, err := c.kv.LoadWithPrefix(ctx, PChannelMetaPrefix)
	if err != nil {
		return nil, err
	}
	result := make(map[string]*streamingpb.WALReplicaTopology, len(values))
	for i, value := range values {
		topology := &streamingpb.WALReplicaTopology{}
		if err := proto.Unmarshal([]byte(value), topology); err != nil {
			return nil, merr.Wrapf(err, "decode WAL replica topology at %s", keys[i])
		}
		if topology.Revision <= 0 || topology.Pchannel == "" || topology.Pchannel != path.Base(keys[i]) {
			return nil, merr.WrapErrDataIntegrityMsg("invalid WAL replica topology at %s", keys[i])
		}
		result[topology.Pchannel] = topology
	}
	return result, nil
}

// Revision keys live outside the topology scan prefix.
func TopologyRevisionKey(channel string) string {
	return MetaPrefix + "pchannel-revision/" + channel
}

func TopologyRevisionValue(revision int64) string {
	return strconv.FormatInt(revision, 10)
}

// Save compares the desired state read by the planner. In particular a stale
// coordinator cannot restore an old membership after a new leader has published.
func (c *ReplicaTopologyCatalog) Save(ctx context.Context, previous, next *streamingpb.WALReplicaTopology) error {
	key := BuildPChannelInfoPath(next.Pchannel)
	guard := predicates.KeyNotExist(key)
	if previous.GetRevision() > 0 {
		value, err := proto.Marshal(previous)
		if err != nil {
			return err
		}
		guard = predicates.ValueEqual(key, string(value))
	}
	value, err := proto.Marshal(next)
	if err != nil {
		return err
	}
	return c.kv.MultiSaveAndRemove(ctx, map[string]string{key: string(value), TopologyRevisionKey(next.Pchannel): TopologyRevisionValue(next.Revision)}, nil, guard)
}

// Get loads the current writer authorization immediately before executing a
// handoff operation. A queued RPC cannot authorize a superseded successor.
func (c *ReplicaTopologyCatalog) Get(ctx context.Context, name string) (*streamingpb.WALReplicaTopology, error) {
	value, err := c.kv.Load(ctx, BuildPChannelInfoPath(name))
	if err != nil {
		return nil, err
	}
	t := &streamingpb.WALReplicaTopology{}
	if err := proto.Unmarshal([]byte(value), t); err != nil {
		return nil, err
	}
	if t.Pchannel != name || t.Revision <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid WAL replica topology for %s", name)
	}
	return t, nil
}

// LoadAssignedWriterTerm returns the desired writer term and a predicate for the
// exact stored topology. A missing or closed topology grants no writer term.
func LoadAssignedWriterTerm(ctx context.Context, name string, load func(context.Context, string) (string, bool, error)) (int64, predicates.Predicate, error) {
	key := BuildPChannelInfoPath(name)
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
