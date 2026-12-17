package loadmgr

import (
	"context"

	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// DirtyCollectionNotifier is called after desired load state changes. The
// outer Balancer adapter can translate this into TriggerScope{DirtyCollections}.
type DirtyCollectionNotifier func(collectionID int64)

// CollectionLoadManager is the Coord-side facade over desired load config
// lifecycle.
type CollectionLoadManager struct {
	store    *LoadConfigStore
	notify   DirtyCollectionNotifier
	replicas ReplicaConfigResources
}

func NewCollectionLoadManager(
	store *LoadConfigStore,
	notify DirtyCollectionNotifier,
	replicas ReplicaConfigResources,
) *CollectionLoadManager {
	return &CollectionLoadManager{
		store:    store,
		notify:   notify,
		replicas: replicas,
	}
}

// UpdateLoadConfig applies an AlterLoadConfig WAL ack to desired state and
// notifies the reconciler. The Balancer expands collection shards from the
// latest DataView and creates shard managers when it applies the plan.
func (m *CollectionLoadManager) UpdateLoadConfig(
	ctx context.Context,
	result message.BroadcastResultAlterLoadConfigMessageV2,
) error {
	return m.applyLoadConfig(ctx, result.Message.Header(), result.Message.MustBody().GetPin())
}

// ApplyLoadConfig applies desired state under the caller's collection DDL lock.
func (m *CollectionLoadManager) ApplyLoadConfig(ctx context.Context, msg *messagespb.AlterLoadConfigMessageHeader) error {
	return m.applyLoadConfig(ctx, msg, nil)
}

func (m *CollectionLoadManager) applyLoadConfig(ctx context.Context, msg *messagespb.AlterLoadConfigMessageHeader, pin *viewpb.CollectionPin) error {
	if msg == nil {
		return nil
	}
	cfg := FromAlterLoadConfigMessage(msg)
	if pin == nil {
		if current := m.store.GetConfig(cfg.CollectionID); current != nil {
			cfg.Pin = current.Pin
		}
	} else if pin.DurationMs != 0 {
		cfg.Pin = pin
	}
	return m.apply(ctx, cfg)
}

// AddPartition extends an existing config under the CreatePartition DDL lock.
func (m *CollectionLoadManager) AddPartition(ctx context.Context, collectionID, partitionID int64) error {
	cfg := m.store.GetConfig(collectionID)
	if cfg == nil {
		return nil
	}
	cfg = cfg.Clone()
	partitions := typeutil.NewUniqueSet(cfg.PartitionIDs...)
	partitions.Insert(partitionID)
	cfg.PartitionIDs = partitions.Collect()
	return m.apply(ctx, cfg)
}

func (m *CollectionLoadManager) apply(ctx context.Context, cfg *LoadConfig) error {
	if err := m.store.Put(ctx, cfg); err != nil {
		return err
	}
	m.notifyCollection(cfg.CollectionID)
	return nil
}

// RefreshIndexes publishes the definitions committed by the index DDL callback.
// The caller holds the collection broadcast guard. An unloaded collection has
// no requirements to publish; its next Load captures the committed definitions.
func (m *CollectionLoadManager) RefreshIndexes(ctx context.Context, collectionID int64) error {
	m.store.collectionLocks.Lock(collectionID)
	defer m.store.collectionLocks.Unlock(collectionID)
	cfg := m.store.GetConfig(collectionID)
	if cfg == nil {
		return nil
	}
	if err := m.store.putLocked(ctx, cfg); err != nil {
		return err
	}
	m.notifyCollection(collectionID)
	return nil
}

// ReleaseCollection withdraws intent before the DDL callback starts shard teardown.
func (m *CollectionLoadManager) ReleaseCollection(
	ctx context.Context,
	msg *messagespb.DropLoadConfigMessageHeader,
) error {
	if msg == nil {
		return nil
	}
	m.store.StopPlanning(msg.GetCollectionId())
	return nil
}

func (m *CollectionLoadManager) notifyCollection(collectionID int64) {
	if m.notify != nil {
		m.notify(collectionID)
	}
}
