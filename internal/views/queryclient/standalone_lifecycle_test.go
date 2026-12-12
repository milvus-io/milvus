package queryclient

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	querynode "github.com/milvus-io/milvus/internal/querynodev2/client/handler"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type lifecycleQueryHook struct {
	optimizers.QueryHook
	initializations int
	err             error
}

func (h *lifecycleQueryHook) Init(string) error {
	h.initializations++
	return h.err
}

func (*lifecycleQueryHook) InitTuningConfig(map[string]string) error { return nil }

func TestStandaloneHookOwnership(t *testing.T) {
	params := paramtable.Get()
	setting := &params.AutoIndexConfig.Enable
	original := setting.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(setting.Key, original)) })
	hook := &lifecycleQueryHook{}
	load := mockey.Mock(optimizers.LoadQueryHook).Return(hook, nil).Build()
	defer load.UnPatch()
	stopped := make(map[string]int)
	watch := mockey.Mock(optimizers.WatchQueryHook).To(func(_ context.Context, observed optimizers.QueryHook, name string) func() {
		require.Same(t, hook, observed)
		require.NotContains(t, stopped, name)
		stopped[name] = 0
		return func() { stopped[name]++ }
	}).Build()
	defer watch.UnPatch()
	qn := &clusterTestQN{}
	transport := mockey.Mock(querynode.NewClient).Return(qn).Build()
	defer transport.UnPatch()

	cfg := StandaloneConfig{
		MixCoordClient: &clusterTestCoord{}, EtcdClient: &clientv3.Client{},
		WALAccesser: &clusterTestWAL{stream: &clusterTestTransport{}},
	}
	for i := 0; i < 2; i++ {
		c, err := NewStandaloneClient(cfg, WithMetadataProvider(stubMeta{}))
		require.NoError(t, err)
		c.Close()
		c.Close()
	}
	require.Equal(t, 2, hook.initializations)
	require.Len(t, stopped, 2)
	for _, count := range stopped {
		require.Equal(t, 1, count)
	}
	require.Equal(t, 2, qn.closed)

	hook.err = merr.ErrServiceNotReady
	require.NoError(t, params.Save(setting.Key, "true"))
	_, err := NewStandaloneClient(cfg, WithMetadataProvider(stubMeta{}))
	require.ErrorIs(t, err, hook.err)
	require.Equal(t, 2, qn.closed)
	require.NoError(t, params.Save(setting.Key, "false"))
	c, err := NewStandaloneClient(cfg, WithMetadataProvider(stubMeta{}))
	require.NoError(t, err)
	c.Close()
	require.Equal(t, 3, qn.closed)
	require.Len(t, stopped, 2)
}

type flightSchema struct {
	streaming.SchemaClient
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

func (s *flightSchema) GetSchemaVersion(ctx context.Context, _ streaming.GetSchemaVersionRequest) (*schemautil.SchemaInfo, error) {
	name := "current"
	if s.calls.Add(1) == 1 {
		close(s.started)
		select {
		case <-s.release:
			name = "previous"
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		}
	}
	return &schemautil.SchemaInfo{CollectionSchema: &schemapb.CollectionSchema{Name: name}}, nil
}

func TestStandaloneMetadataInvalidationDiscardsInFlightCache(t *testing.T) {
	schemas := &flightSchema{started: make(chan struct{}), release: make(chan struct{})}
	coord := &clusterTestCoord{col: &milvuspb.DescribeCollectionResponse{
		Status: merr.Success(), CollectionID: 42, VirtualChannelNames: []string{"p_42v0"},
	}}
	m := newClusterMetadata(coord, &clusterTestWAL{schemas: schemas})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := m.GetCollectionMeta(ctx, "db", "alias", 0)
		done <- err
	}()
	select {
	case <-schemas.started:
	case err := <-done:
		t.Fatalf("first lookup returned before schema resolution: %v", err)
	}
	m.InvalidateCollection(ctx, "db", "alias")
	got, err := m.GetCollectionMeta(ctx, "db", "alias", 0)
	require.NoError(t, err)
	require.Equal(t, "current", got.Name)
	close(schemas.release)
	require.NoError(t, <-done)
	got, err = m.GetCollectionMeta(ctx, "db", "alias", 0)
	require.NoError(t, err)
	require.Equal(t, "current", got.Name)
	require.EqualValues(t, 2, schemas.calls.Load())
}

func TestStandaloneMetadataPropagatesResolutionErrors(t *testing.T) {
	coord := &clusterTestCoord{col: &milvuspb.DescribeCollectionResponse{Status: merr.Success(), CollectionID: 42}}
	m := newClusterMetadata(coord, &clusterTestWAL{})
	_, err := m.GetCollectionMeta(t.Context(), "", "", 42)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	coord.col.Properties = []*commonpb.KeyValuePair{{Key: common.PartitionKeyIsolationKey, Value: "malformed"}}
	_, err = m.GetCollectionMeta(t.Context(), "", "", 42)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	coord.col.Properties = nil
	coord.col.VirtualChannelNames = []string{"p_42v0"}
	wal := &clusterTestWAL{schemas: &clusterTestSchema{schema: &schemautil.SchemaInfo{CollectionSchema: &schemapb.CollectionSchema{Name: "collection"}}}}
	m = newClusterMetadata(coord, wal)
	coord.partitions = &milvuspb.ShowPartitionsResponse{Status: merr.Status(merr.ErrServiceNotReady)}
	_, err = m.GetPartitions(t.Context(), "db", "collection")
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
}
