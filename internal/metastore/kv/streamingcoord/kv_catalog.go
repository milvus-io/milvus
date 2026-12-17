package streamingcoord

import (
	"context"
	"fmt"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/generic"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// NewCataLog creates a new catalog instance
// streamingcoord-meta
// ├── version
// ├── cchannel
// ├── broadcast-task
// │   ├── task-1
// │   └── task-2
// └── replicate-configuration
// └── replicating-pchannel
// │   ├── cluster-1-pchannel-1
// │   └── cluster-1-pchannel-2
// │   ├── cluster-2-pchannel-1
// │   └── cluster-2-pchannel-2
//
// Every record is a model type of the generic catalog
// (metastore/streamingcoord_models.go); every write retries until it succeeds or
// its ctx is done. Only the repair of the legacy singleton keys ending with
// "/", which no model type can name, reads and removes them on metaKV
// directly.
func NewCataLog(metaKV kv.MetaKv) metastore.StreamingCoordCataLog {
	return &catalog{
		metaKV:  kv.NewReliableWriteMetaKv(metaKV),
		catalog: generic.NewCatalog(metaKV, rootOf(metaKV), generic.WithRetry()),
	}
}

// NewCChannelReader reads both historical and canonical bindings. Only the
// coordinator catalog repairs historical keys during initialization.
func NewCChannelReader(metaKV kv.MetaKv) metastore.CChannelReader {
	return &catalog{
		metaKV:             metaKV,
		catalog:            generic.NewCatalog(metaKV, rootOf(metaKV)),
		skipCChannelRepair: true,
	}
}

// rootOf returns the root path of metaKV, "" for none.
func rootOf(metaKV kv.MetaKv) string {
	if metaKV == nil {
		return ""
	}
	return metaKV.GetPath("")
}

// catalog adapts the generic catalog to metastore.StreamingCoordCataLog.
type catalog struct {
	metaKV             kv.MetaKv
	catalog            metastore.GenericCatalog
	skipCChannelRepair bool
}

// GetCChannel returns the control channel
func (c *catalog) GetCChannel(ctx context.Context) (*streamingpb.CChannelMeta, error) {
	v, err := c.getSingleton(ctx, metastore.CChannelType, !c.skipCChannelRepair)
	if err != nil || v == nil {
		return nil, err
	}
	return v.(*streamingpb.CChannelMeta), nil
}

// GetVersion returns the streaming version
func (c *catalog) GetVersion(ctx context.Context) (*streamingpb.StreamingVersion, error) {
	v, err := c.getSingleton(ctx, metastore.StreamingVersionType, true)
	if err != nil || v == nil {
		return nil, err
	}
	return v.(*streamingpb.StreamingVersion), nil
}

// SaveVersion saves the streaming version
func (c *catalog) SaveVersion(ctx context.Context, version *streamingpb.StreamingVersion) error {
	if version == nil {
		return merr.WrapErrServiceInternalMsg("version is nil")
	}
	return c.saveSingleton(ctx, metastore.StreamingVersionType, version)
}

// getSingleton reads the singleton record of t, or nil when it is missing.
// It falls back to the legacy key, the record's key followed by "/", and
// with repair moves a legacy record to the canonical key. Callers must
// serialize Get and Save of t: the repair is not a CAS.
func (c *catalog) getSingleton(ctx context.Context, t *metastore.ModelType, repair bool) (any, error) {
	v, _, err := c.catalog.Get(ctx, t, nil)
	if err != nil && !errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, err
	}
	canonical := err == nil
	if canonical && !repair {
		return v, nil
	}
	legacyKey := t.Root() + "/"
	legacy, err := c.metaKV.Load(ctx, legacyKey)
	if err != nil && !errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, err
	}
	hasLegacy := err == nil
	if !canonical && hasLegacy {
		if v, err = t.Unmarshal(nil, []byte(legacy)); err != nil {
			return nil, merr.Wrapf(err, "decode %s at legacy key %s", t.Layout, legacyKey)
		}
	}
	if !canonical && !hasLegacy {
		return nil, nil
	}
	if hasLegacy && repair {
		if err := c.saveSingleton(ctx, t, v); err != nil {
			return nil, err
		}
	}
	return v, nil
}

// saveSingleton saves v, a singleton record, then removes its legacy key.
// A crash in between leaves both keys; readers prefer the canonical one
// and the next read repairs again.
func (c *catalog) saveSingleton(ctx context.Context, t *metastore.ModelType, v any) error {
	if err := c.catalog.Update(ctx, metastore.UpdateAction{Type: metastore.ActionUpdate, Entry: v}); err != nil {
		return err
	}
	return c.metaKV.Remove(ctx, t.Root()+"/")
}

func (c *catalog) ListBroadcastTask(ctx context.Context) ([]*streamingpb.BroadcastTask, error) {
	return metastore.ListBroadcastTasks(ctx, c.catalog)
}

func (c *catalog) SaveBroadcastTask(ctx context.Context, broadcastID uint64, task *streamingpb.BroadcastTask) error {
	return c.catalog.Update(ctx, metastore.SaveBroadcastTask(broadcastID, task))
}

// RemoveBroadcastTasks removes the tasks in one write: one txn when they
// fit, ordered chunks otherwise; retrying the same IDs is safe.
func (c *catalog) RemoveBroadcastTasks(ctx context.Context, broadcastIDs []uint64) error {
	return c.catalog.Update(ctx, lo.Map(broadcastIDs, func(id uint64, _ int) metastore.UpdateAction {
		return metastore.DropBroadcastTask(id)
	})...)
}

// BuildPChannelInfoPath builds the meta key of the legacy PChannelMeta of a
// pchannel, which MigrateLegacyPChannels converts.
func BuildPChannelInfoPath(name string) string {
	return PChannelMetaPrefix + name
}

// SaveReplicateConfiguration saves the replicating tasks in batches, then
// config. The tasks stay raw writes on metaKV: the CDC owns their key
// format, whose target cluster ID may contain "/", which no model type
// coordinate can hold.
func (c *catalog) SaveReplicateConfiguration(ctx context.Context, config *streamingpb.ReplicateConfigurationMeta, replicatingTasks []*streamingpb.ReplicatePChannelMeta) error {
	kvs := make(map[string]string, len(replicatingTasks))
	for _, task := range replicatingTasks {
		v, err := proto.Marshal(task)
		if err != nil {
			return errors.Wrapf(err, "marshal replicate pchannel meta failed")
		}
		kvs[BuildReplicatePChannelMetaKey(task)] = string(v)
	}
	maxTxnNum := paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum.GetAsInt()
	if err := etcd.SaveByBatchWithLimit(kvs, maxTxnNum, func(partialKvs map[string]string) error {
		return c.metaKV.MultiSave(ctx, partialKvs)
	}); err != nil {
		return err
	}
	return c.catalog.Update(ctx, metastore.UpdateAction{Type: metastore.ActionUpdate, Entry: config})
}

func (c *catalog) GetReplicateConfiguration(ctx context.Context) (*streamingpb.ReplicateConfigurationMeta, error) {
	v, _, err := c.catalog.Get(ctx, metastore.ReplicateConfigurationType, nil)
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return v.(*streamingpb.ReplicateConfigurationMeta), nil
}

func BuildReplicatePChannelMetaKey(meta *streamingpb.ReplicatePChannelMeta) string {
	targetClusterID := meta.GetTargetCluster().GetClusterId()
	sourceChannelName := meta.GetSourceChannelName()
	return buildReplicatePChannelPath(targetClusterID, sourceChannelName)
}

func buildReplicatePChannelPath(targetClusterID, sourceChannelName string) string {
	return fmt.Sprintf("%s%s-%s", ReplicatePChannelMetaPrefix, targetClusterID, sourceChannelName)
}
