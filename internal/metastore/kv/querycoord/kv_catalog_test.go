package querycoord

import (
	"bytes"
	"context"
	"io"
	"runtime"
	"sort"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/klauspost/compress/zstd"
	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	memkv "github.com/milvus-io/milvus/internal/kv/mem"
	"github.com/milvus-io/milvus/internal/kv/mocks"
	. "github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/compressor"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type CatalogTestSuite struct {
	suite.Suite

	kv      kv.MetaKv
	catalog Catalog
}

func (suite *CatalogTestSuite) SetupSuite() {
	paramtable.Init()
}

func (suite *CatalogTestSuite) SetupTest() {
	config := GenerateEtcdConfig()
	cli, err := etcd.GetEtcdClient(
		config.UseEmbedEtcd.GetAsBool(),
		config.EtcdUseSSL.GetAsBool(),
		config.Endpoints.GetAsStrings(),
		config.EtcdTLSCert.GetValue(),
		config.EtcdTLSKey.GetValue(),
		config.EtcdTLSCACert.GetValue(),
		config.EtcdTLSMinVersion.GetValue())
	suite.Require().NoError(err)
	suite.kv = etcdkv.NewEtcdKV(cli, config.MetaRootPath.GetValue())
	suite.catalog = NewCatalog(suite.kv)
}

func (suite *CatalogTestSuite) TearDownTest() {
	if suite.kv != nil {
		suite.kv.Close()
	}
}

func (suite *CatalogTestSuite) TestCollection() {
	ctx := context.Background()
	suite.catalog.SaveCollection(ctx, &querypb.CollectionLoadInfo{
		CollectionID: 1,
	})

	suite.catalog.SaveCollection(ctx, &querypb.CollectionLoadInfo{
		CollectionID: 2,
	})

	suite.catalog.SaveCollection(ctx, &querypb.CollectionLoadInfo{
		CollectionID: 3,
	})

	suite.catalog.ReleaseCollection(ctx, 1)
	suite.catalog.ReleaseCollection(ctx, 2)

	collections, err := suite.catalog.GetCollections(ctx)
	suite.NoError(err)
	suite.Len(collections, 1)
}

func (suite *CatalogTestSuite) TestCollectionWithPartition() {
	ctx := context.Background()
	suite.catalog.SaveCollection(ctx, &querypb.CollectionLoadInfo{
		CollectionID: 1,
	})

	suite.catalog.SaveCollection(ctx, &querypb.CollectionLoadInfo{
		CollectionID: 2,
	}, &querypb.PartitionLoadInfo{
		CollectionID: 2,
		PartitionID:  102,
	})

	suite.catalog.SaveCollection(ctx, &querypb.CollectionLoadInfo{
		CollectionID: 3,
	}, &querypb.PartitionLoadInfo{
		CollectionID: 3,
		PartitionID:  103,
	})

	suite.catalog.ReleaseCollection(ctx, 1)
	suite.catalog.ReleaseCollection(ctx, 2)

	collections, err := suite.catalog.GetCollections(ctx)
	suite.NoError(err)
	suite.Len(collections, 1)
	suite.Equal(int64(3), collections[0].GetCollectionID())
	partitions, err := suite.catalog.GetPartitions(ctx, lo.Map(collections, func(collection *querypb.CollectionLoadInfo, _ int) int64 {
		return collection.GetCollectionID()
	}))
	suite.NoError(err)
	suite.Len(partitions, 1)
	suite.Len(partitions[int64(3)], 1)
	suite.Equal(int64(103), partitions[int64(3)][0].GetPartitionID())
}

func (suite *CatalogTestSuite) TestPartition() {
	ctx := context.Background()
	suite.catalog.SavePartition(ctx, &querypb.PartitionLoadInfo{
		PartitionID: 1,
	})

	suite.catalog.SavePartition(ctx, &querypb.PartitionLoadInfo{
		PartitionID: 2,
	})

	suite.catalog.SavePartition(ctx, &querypb.PartitionLoadInfo{
		PartitionID: 3,
	})

	suite.catalog.ReleasePartition(ctx, 1)
	suite.catalog.ReleasePartition(ctx, 2)

	partitions, err := suite.catalog.GetPartitions(ctx, []int64{0})
	suite.NoError(err)
	suite.Len(partitions, 1)
}

func (suite *CatalogTestSuite) TestGetPartitions() {
	ctx := context.Background()
	suite.catalog.SaveCollection(ctx, &querypb.CollectionLoadInfo{
		CollectionID: 1,
	})
	suite.catalog.SavePartition(ctx, &querypb.PartitionLoadInfo{
		CollectionID: 1,
		PartitionID:  100,
	})
	suite.catalog.SaveCollection(ctx, &querypb.CollectionLoadInfo{
		CollectionID: 2,
	})
	suite.catalog.SavePartition(ctx, &querypb.PartitionLoadInfo{
		CollectionID: 2,
		PartitionID:  200,
	})
	suite.catalog.SaveCollection(ctx, &querypb.CollectionLoadInfo{
		CollectionID: 3,
	})
	suite.catalog.SavePartition(ctx, &querypb.PartitionLoadInfo{
		CollectionID: 3,
		PartitionID:  300,
	})

	partitions, err := suite.catalog.GetPartitions(ctx, []int64{1, 2, 3})
	suite.NoError(err)
	suite.Len(partitions, 3)
	suite.Len(partitions[int64(1)], 1)
	suite.Len(partitions[int64(2)], 1)
	suite.Len(partitions[int64(3)], 1)
	partitions, err = suite.catalog.GetPartitions(ctx, []int64{2, 3})
	suite.NoError(err)
	suite.Len(partitions, 2)
	suite.Len(partitions[int64(2)], 1)
	suite.Len(partitions[int64(3)], 1)
	partitions, err = suite.catalog.GetPartitions(ctx, []int64{3})
	suite.NoError(err)
	suite.Len(partitions, 1)
	suite.Len(partitions[int64(3)], 1)
	suite.Equal(int64(300), partitions[int64(3)][0].GetPartitionID())
	partitions, err = suite.catalog.GetPartitions(ctx, []int64{})
	suite.NoError(err)
	suite.Len(partitions, 0)
}

func (suite *CatalogTestSuite) TestReleaseManyPartitions() {
	ctx := context.Background()
	partitionIDs := make([]int64, 0)
	for i := 1; i <= 150; i++ {
		suite.catalog.SavePartition(ctx, &querypb.PartitionLoadInfo{
			CollectionID: 1,
			PartitionID:  int64(i),
		})
		partitionIDs = append(partitionIDs, int64(i))
	}

	err := suite.catalog.ReleasePartition(ctx, 1, partitionIDs...)
	suite.NoError(err)
	partitions, err := suite.catalog.GetPartitions(ctx, []int64{1})
	suite.NoError(err)
	suite.Len(partitions, 1)
	suite.Len(partitions[int64(1)], 0)
}

func (suite *CatalogTestSuite) TestReplica() {
	ctx := context.Background()
	suite.catalog.SaveReplica(ctx, &querypb.Replica{
		CollectionID: 1,
		ID:           1,
	})

	suite.catalog.SaveReplica(ctx, &querypb.Replica{
		CollectionID: 1,
		ID:           2,
	})

	suite.catalog.SaveReplica(ctx, &querypb.Replica{
		CollectionID: 1,
		ID:           3,
	})

	suite.catalog.ReleaseReplica(ctx, 1, 1)
	suite.catalog.ReleaseReplica(ctx, 1, 2)

	replicas, err := suite.catalog.GetReplicas(ctx)
	suite.NoError(err)
	suite.Len(replicas, 1)
}

func (suite *CatalogTestSuite) TestResourceGroup() {
	ctx := context.Background()
	suite.catalog.SaveResourceGroup(ctx, &querypb.ResourceGroup{
		Name:     "rg1",
		Capacity: 3,
		Nodes:    []int64{1, 2, 3},
	})
	suite.catalog.SaveResourceGroup(ctx, &querypb.ResourceGroup{
		Name:     "rg2",
		Capacity: 3,
		Nodes:    []int64{4, 5},
	})

	suite.catalog.SaveResourceGroup(ctx, &querypb.ResourceGroup{
		Name:     "rg3",
		Capacity: 0,
		Nodes:    []int64{},
	})

	suite.catalog.RemoveResourceGroup(ctx, "rg3")

	groups, err := suite.catalog.GetResourceGroups(ctx)
	suite.NoError(err)
	suite.Len(groups, 2)

	sort.Slice(groups, func(i, j int) bool {
		return groups[i].GetName() < groups[j].GetName()
	})

	suite.Equal("rg1", groups[0].GetName())
	suite.Equal(int32(3), groups[0].GetCapacity())
	suite.Equal([]int64{1, 2, 3}, groups[0].GetNodes())

	suite.Equal("rg2", groups[1].GetName())
	suite.Equal(int32(3), groups[1].GetCapacity())
	suite.Equal([]int64{4, 5}, groups[1].GetNodes())
}

func (suite *CatalogTestSuite) TestCollectionTarget() {
	ctx := context.Background()
	suite.catalog.SaveCollectionTargets(ctx, &querypb.CollectionTarget{
		CollectionID: 1,
		Version:      1,
	},
		&querypb.CollectionTarget{
			CollectionID: 2,
			Version:      2,
		},
		&querypb.CollectionTarget{
			CollectionID: 3,
			Version:      3,
		},
		&querypb.CollectionTarget{
			CollectionID: 1,
			Version:      4,
		})
	suite.catalog.RemoveCollectionTarget(ctx, 2)

	targets, err := suite.catalog.GetCollectionTargets(ctx)
	suite.NoError(err)
	suite.Len(targets, 2)
	suite.Equal(int64(4), targets[1].Version)
	suite.Equal(int64(3), targets[3].Version)

	// test access meta store failed
	mockStore := mocks.NewMetaKv(suite.T())
	mockErr := errors.New("failed to access etcd")
	mockStore.EXPECT().MultiSave(mock.Anything, mock.Anything).Return(mockErr)
	mockStore.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(mockErr)

	suite.catalog.cli = mockStore
	err = suite.catalog.SaveCollectionTargets(ctx, &querypb.CollectionTarget{})
	suite.ErrorIs(err, mockErr)

	_, err = suite.catalog.GetCollectionTargets(ctx)
	suite.ErrorIs(err, mockErr)

	// test invalid message
	err = suite.catalog.SaveCollectionTargets(ctx)
	suite.Error(err)
}

type fakeTargetMetaKV struct{ kv.MetaKv }

func TestTargetEncoderPool_CancelWhileBusy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		pool := newTargetEncoderPool(zstd.SpeedFastest, 1)
		held := <-pool
		result := make(chan error, 1)
		go func() {
			_, err := pool.encode(ctx, []byte("target"))
			result <- err
		}()
		synctest.Wait()
		require.Empty(t, result)

		cancel()
		synctest.Wait()
		require.Len(t, result, 1, "cancellation must unblock the waiter before the encoder is returned")
		require.ErrorIs(t, <-result, context.Canceled)
		pool <- held
	})
}

func TestCatalog_CollectionTargets_CancelAfterBorrow(t *testing.T) {
	type saveContext struct{ context.Context }
	for _, tc := range []struct {
		name    string
		channel string
		pool    targetEncoderPool
		limit   int
	}{
		{"small", "channel", fastTargetEncoders(), 8},
		{"large", strings.Repeat("x", 1<<20), largeTargetEncoders(), 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, min(runtime.GOMAXPROCS(0), tc.limit), cap(tc.pool))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			// Force cancellation after the select has granted the encoder.
			check := mockey.Mock((*saveContext).Err).To(func(*saveContext) error {
				if len(tc.pool) < cap(tc.pool) {
					cancel()
				}
				return ctx.Err()
			}).Build()
			defer check.UnPatch()
			encode := mockey.Mock((*zstd.Encoder).EncodeAll).Return([]byte("unexpected")).Build()
			defer encode.UnPatch()
			save := mockey.Mock((*fakeTargetMetaKV).MultiSave).Return(nil).Build()
			defer save.UnPatch()

			catalog := Catalog{cli: &fakeTargetMetaKV{}}
			target := &querypb.CollectionTarget{CollectionID: 1, ChannelTargets: []*querypb.ChannelTarget{{ChannelName: tc.channel}}}
			require.ErrorIs(t, catalog.SaveCollectionTargets(&saveContext{ctx}, target), context.Canceled)
			require.Zero(t, encode.MockTimes())
			require.Zero(t, save.MockTimes())
			require.Len(t, tc.pool, cap(tc.pool))
		})
	}
}

func TestCatalog_CollectionTargets_RoundTrip(t *testing.T) {
	ctx := t.Context()
	store := memkv.NewMemoryKV()
	catalog := Catalog{cli: &fakeTargetMetaKV{}}
	save := mockey.Mock((*fakeTargetMetaKV).MultiSave).To(
		func(_ *fakeTargetMetaKV, ctx context.Context, kvs map[string]string) error {
			return store.MultiSave(ctx, kvs)
		}).Build()
	defer save.UnPatch()
	walk := mockey.Mock((*fakeTargetMetaKV).WalkWithPrefix).To(
		func(_ *fakeTargetMetaKV, ctx context.Context, prefix string, size int, fn func([]byte, []byte) error) error {
			return store.WalkWithPrefix(ctx, prefix, size, fn)
		}).Build()
	defer walk.UnPatch()
	small := &querypb.CollectionTarget{CollectionID: 1, Version: 11}
	large := &querypb.CollectionTarget{
		CollectionID:   2,
		ChannelTargets: []*querypb.ChannelTarget{{ChannelName: strings.Repeat("x", 1<<20)}},
	}
	require.Less(t, proto.Size(small), 1<<20)
	require.Greater(t, proto.Size(large), 1<<20)

	require.NoError(t, catalog.SaveCollectionTargets(ctx, small, large))
	got, err := catalog.GetCollectionTargets(ctx)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.True(t, proto.Equal(small, got[1]))
	require.True(t, proto.Equal(large, got[2]))
}

func TestCatalog_CollectionTargets_LegacyStreamingZstdCompatibility(t *testing.T) {
	ctx := t.Context()
	store := memkv.NewMemoryKV()
	catalog := Catalog{cli: &fakeTargetMetaKV{}}
	save := mockey.Mock((*fakeTargetMetaKV).MultiSave).To(
		func(_ *fakeTargetMetaKV, ctx context.Context, kvs map[string]string) error {
			return store.MultiSave(ctx, kvs)
		}).Build()
	defer save.UnPatch()
	walk := mockey.Mock((*fakeTargetMetaKV).WalkWithPrefix).To(
		func(_ *fakeTargetMetaKV, ctx context.Context, prefix string, size int, fn func([]byte, []byte) error) error {
			return store.WalkWithPrefix(ctx, prefix, size, fn)
		}).Build()
	defer walk.UnPatch()

	small := &querypb.CollectionTarget{CollectionID: 11, Version: 101}
	large := &querypb.CollectionTarget{
		CollectionID:   12,
		ChannelTargets: []*querypb.ChannelTarget{{ChannelName: strings.Repeat("y", 1<<20)}},
	}

	// Legacy streaming zstd writer -> new Catalog.GetCollectionTargets.
	legacyKVs := make(map[string]string, 2)
	for _, target := range []*querypb.CollectionTarget{small, large} {
		raw, err := proto.Marshal(target)
		require.NoError(t, err)
		level := zstd.SpeedFastest
		if len(raw) > 1024*1024 {
			level = zstd.SpeedBetterCompression
		}
		var buf bytes.Buffer
		w, err := zstd.NewWriter(&buf, zstd.WithEncoderLevel(level))
		require.NoError(t, err)
		_, err = w.Write(raw)
		require.NoError(t, err)
		require.NoError(t, w.Close())
		legacyKVs[encodeCollectionTargetKey(target.GetCollectionID())] = buf.String()
	}
	require.NoError(t, store.MultiSave(ctx, legacyKVs))

	got, err := catalog.GetCollectionTargets(ctx)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.True(t, proto.Equal(small, got[11]))
	require.True(t, proto.Equal(large, got[12]))

	// New Catalog.SaveCollectionTargets -> legacy streaming zstd reader.
	store = memkv.NewMemoryKV()
	require.NoError(t, catalog.SaveCollectionTargets(ctx, small, large))
	for _, expected := range []*querypb.CollectionTarget{small, large} {
		val, err := store.Load(ctx, encodeCollectionTargetKey(expected.GetCollectionID()))
		require.NoError(t, err)
		r, err := zstd.NewReader(strings.NewReader(val))
		require.NoError(t, err)
		raw, err := io.ReadAll(r)
		r.Close()
		require.NoError(t, err)
		decoded := &querypb.CollectionTarget{}
		require.NoError(t, proto.Unmarshal(raw, decoded))
		require.True(t, proto.Equal(expected, decoded))
	}
}

func TestCatalog_CollectionTargets_CanceledSave(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	catalog := Catalog{cli: &fakeTargetMetaKV{}}
	save := mockey.Mock((*fakeTargetMetaKV).MultiSave).Return(context.DeadlineExceeded).Build()
	defer save.UnPatch()

	// Invalid UTF-8 would make proto.Marshal fail if cancellation were checked too late.
	target := &querypb.CollectionTarget{ChannelTargets: []*querypb.ChannelTarget{{ChannelName: "\xff"}}}
	require.ErrorIs(t, catalog.SaveCollectionTargets(ctx, target), context.Canceled)
	require.ErrorIs(t, catalog.SaveCollectionTargets(ctx), context.Canceled)
	require.Zero(t, save.MockTimes())

	// An empty batch with a live context must still propagate the store error.
	require.ErrorIs(t, catalog.SaveCollectionTargets(t.Context()), context.DeadlineExceeded)
	require.Equal(t, 1, save.MockTimes())
}

func TestCatalog_CollectionTargets_SkipCorruptData(t *testing.T) {
	catalog := Catalog{cli: &fakeTargetMetaKV{}}
	valid := &querypb.CollectionTarget{CollectionID: 2, Version: 42}
	data, err := proto.Marshal(valid)
	require.NoError(t, err)
	walk := mockey.Mock((*fakeTargetMetaKV).WalkWithPrefix).To(
		func(_ *fakeTargetMetaKV, _ context.Context, _ string, _ int, fn func([]byte, []byte) error) error {
			if err := fn([]byte(encodeCollectionTargetKey(1)), []byte("invalid zstd")); err != nil {
				return err
			}
			if err := fn([]byte(encodeCollectionTargetKey(3)), nil); err != nil {
				return err
			}
			return fn([]byte(encodeCollectionTargetKey(2)), compressor.ZstdCompressBytes(data, nil))
		}).Build()
	defer walk.UnPatch()

	got, err := catalog.GetCollectionTargets(t.Context())
	require.NoError(t, err)
	require.NotContains(t, got, int64(0))
	require.Len(t, got, 1)
	require.True(t, proto.Equal(valid, got[2]))
}

func (suite *CatalogTestSuite) TestRemoveCollectionTargets() {
	ctx := context.Background()
	// save 5 targets
	suite.catalog.SaveCollectionTargets(ctx,
		&querypb.CollectionTarget{CollectionID: 1, Version: 1},
		&querypb.CollectionTarget{CollectionID: 2, Version: 2},
		&querypb.CollectionTarget{CollectionID: 3, Version: 3},
		&querypb.CollectionTarget{CollectionID: 4, Version: 4},
		&querypb.CollectionTarget{CollectionID: 5, Version: 5},
	)

	// remove all targets via prefix delete
	err := suite.catalog.RemoveCollectionTargets(ctx)
	suite.NoError(err)

	targets, err := suite.catalog.GetCollectionTargets(ctx)
	suite.NoError(err)
	suite.Len(targets, 0)

	// remove when no targets exist should be no-op
	err = suite.catalog.RemoveCollectionTargets(ctx)
	suite.NoError(err)

	// test error from meta store
	mockStore := mocks.NewMetaKv(suite.T())
	mockErr := errors.New("failed to access etcd")
	mockStore.EXPECT().RemoveWithPrefix(mock.Anything, CollectionTargetPrefix).Return(mockErr)

	suite.catalog.cli = mockStore
	err = suite.catalog.RemoveCollectionTargets(ctx)
	suite.ErrorIs(err, mockErr)
}

func (suite *CatalogTestSuite) TestLoadRelease() {
	// TODO(sunby): add ut
}

func TestCatalogSuite(t *testing.T) {
	suite.Run(t, new(CatalogTestSuite))
}
