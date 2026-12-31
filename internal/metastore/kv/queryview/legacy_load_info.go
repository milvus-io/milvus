package queryview

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	"github.com/milvus-io/milvus/internal/metastore/kv/txn"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const legacyTargetPrefix = "queryCoord-Collection-Target/"

// LegacyLoadInfoStore is used only during recovery, before DDL replay.
type LegacyLoadInfoStore struct {
	storage kv.MetaKv
}

func NewLegacyLoadInfoStore(storage kv.MetaKv) *LegacyLoadInfoStore {
	return &LegacyLoadInfoStore{storage: kv.NewReliableWriteMetaKv(storage)}
}

type LegacyLoadInfoSnapshot map[int64]*LegacyLoadInfo

func (s LegacyLoadInfoSnapshot) IsEmpty() bool { return len(s) == 0 }

// LegacyLoadInfo retains exact relative keys even for orphaned records.
type LegacyLoadInfo struct {
	Collection   *querypb.CollectionLoadInfo
	PartitionIDs []int64
	Replicas     []*viewpb.LoadReplicaConfig
	ReplicaIDsV1 []int64
	Keys         []string
}

type legacyRecord interface {
	proto.Message
	GetCollectionID() int64
}

// ListLegacyLoadInfo validates all four walks before recovery can delete any key.
func (s *LegacyLoadInfoStore) ListLegacyLoadInfo(ctx context.Context) (LegacyLoadInfoSnapshot, error) {
	snapshot := make(LegacyLoadInfoSnapshot)
	var mu sync.Mutex
	group, ctx := errgroup.WithContext(ctx)
	pageSize := paramtable.Get().MetaStoreCfg.PaginationSize.GetAsInt()
	walk := func(prefix string, newRecord func() legacyRecord) {
		group.Go(func() error {
			prefix += "/"
			fullPrefix := s.storage.GetPath(prefix)
			return s.storage.WalkWithPrefix(ctx, prefix, pageSize, func(key, value []byte) error {
				relative := string(key)
				if suffix, ok := strings.CutPrefix(relative, fullPrefix); ok {
					relative = prefix + suffix
				} else if !strings.HasPrefix(relative, prefix) {
					return merr.WrapErrDataIntegrityMsg("unexpected legacy load key %q", key)
				}
				record := newRecord()
				if err := proto.Unmarshal(value, record); err != nil {
					return merr.WrapErrDataIntegrity(err, "decode legacy load key %q", relative)
				}
				id := record.GetCollectionID()
				mu.Lock()
				defer mu.Unlock()
				if snapshot[id] == nil {
					snapshot[id] = &LegacyLoadInfo{}
				}
				return snapshot[id].add(relative, record)
			})
		})
	}
	walk(querycoord.CollectionLoadInfoPrefix, func() legacyRecord { return new(querypb.CollectionLoadInfo) })
	walk(querycoord.PartitionLoadInfoPrefix, func() legacyRecord { return new(querypb.PartitionLoadInfo) })
	walk(querycoord.ReplicaPrefix, func() legacyRecord { return new(querypb.Replica) })
	walk(querycoord.ReplicaMetaPrefixV1, func() legacyRecord { return new(milvuspb.ReplicaInfo) })
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return snapshot, nil
}

func (l *LegacyLoadInfo) add(key string, record legacyRecord) error {
	id := record.GetCollectionID()
	var expected string
	switch r := record.(type) {
	case *querypb.CollectionLoadInfo:
		expected = querycoord.EncodeCollectionLoadInfoKey(id)
		l.Collection = r
	case *querypb.PartitionLoadInfo:
		if r.PartitionID > 0 {
			expected = querycoord.EncodePartitionLoadInfoKey(id, r.PartitionID)
		}
		l.PartitionIDs = append(l.PartitionIDs, r.PartitionID)
	case *querypb.Replica:
		if r.ID > 0 {
			expected = fmt.Sprintf("%s/%d/%d", querycoord.ReplicaPrefix, id, r.ID)
		}
		l.Replicas = append(l.Replicas, &viewpb.LoadReplicaConfig{
			ReplicaId: r.ID, ResourceGroupName: r.ResourceGroup, Priority: legacyLoadPriority(r),
		})
	case *milvuspb.ReplicaInfo:
		if r.ReplicaID > 0 {
			expected = fmt.Sprintf("%s/%d", querycoord.ReplicaMetaPrefixV1, r.ReplicaID)
		}
		l.ReplicaIDsV1 = append(l.ReplicaIDsV1, r.ReplicaID)
	}
	if id <= 0 || key != expected {
		return merr.WrapErrDataIntegrityMsg("legacy load identity does not match key %q", key)
	}
	l.Keys = append(l.Keys, key)
	return nil
}

// Field 9 is reserved in 3.1. Unmarshal has already validated the wire data.
// As with a singular proto field, the last occurrence wins.
func legacyLoadPriority(replica *querypb.Replica) commonpb.LoadPriority {
	var priority uint64
	for data := replica.ProtoReflect().GetUnknown(); len(data) > 0; {
		num, typ, n := protowire.ConsumeTag(data)
		data = data[n:]
		if num == 9 && typ == protowire.VarintType {
			priority, n = protowire.ConsumeVarint(data)
		} else {
			n = protowire.ConsumeFieldValue(num, typ, data)
		}
		data = data[n:]
	}
	if priority == uint64(commonpb.LoadPriority_LOW) {
		return commonpb.LoadPriority_LOW
	}
	return commonpb.LoadPriority_HIGH
}

func (s *LegacyLoadInfoStore) MigrateCollection(ctx context.Context, info *viewpb.CollectionLoadConfig, legacyKeys []string) error {
	value, err := proto.Marshal(info)
	if err != nil {
		return merr.Wrap(err, "encode migrated collection load info")
	}
	// The over-limit fallback flushes in insertion order. The new version
	// must be durable before even the first batch of old keys disappears.
	b := txn.New()
	b.Save(collectionLoadInfoVersionKey(info.CollectionID, info.Version), string(value))
	for _, key := range legacyKeys {
		b.Remove(key)
	}
	return txn.Commit(ctx, s.storage, b)
}

func (s *LegacyLoadInfoStore) RemoveLegacyKeys(ctx context.Context, keys []string) error {
	b := txn.New()
	for _, key := range keys {
		b.Remove(key)
	}
	return txn.Commit(ctx, s.storage, b)
}

func (s *LegacyLoadInfoStore) RemoveLegacyCollectionTargets(ctx context.Context) error {
	// etcd HasPrefix is count-only. Avoid a delete on clean startups.
	// TiKV's iterator can fetch values, so use its range delete directly.
	if paramtable.Get().MetaStoreCfg.MetaStoreType.GetValue() == util.MetaStoreTypeEtcd {
		found, err := s.storage.HasPrefix(ctx, legacyTargetPrefix)
		if err != nil || !found {
			return err
		}
	}
	return s.storage.RemoveWithPrefix(ctx, legacyTargetPrefix)
}
