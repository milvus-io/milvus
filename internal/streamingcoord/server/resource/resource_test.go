package resource

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/mocks/mock_kv"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func TestInit(t *testing.T) {
	assert.Panics(t, func() {
		Init()
	})
	assert.Panics(t, func() {
		Init(OptETCD(&clientv3.Client{}))
	})
	assert.Panics(t, func() {
		Init(OptStreamingCatalog(
			mock_metastore.NewMockStreamingCoordCataLog(t),
		))
	})
	// Missing OptMetaKV must panic even when all other prerequisites are supplied.
	assert.Panics(t, func() {
		Init(
			OptMixCoordClient(syncutil.NewFuture[types.MixCoordClient]()),
			OptETCD(&clientv3.Client{}),
			OptStreamingCatalog(mock_metastore.NewMockStreamingCoordCataLog(t)),
			OptStreamingNodeCatalog(mock_metastore.NewMockStreamingNodeCataLog(t)),
		)
	})
}

func TestInitForTest(t *testing.T) {
	ctx := context.Background()
	InitForTest()
	defaultKV := Resource().MetaKV()
	require.NotNil(t, defaultKV)
	assert.Equal(t, "k1", defaultKV.GetPath("k1"))
	require.NoError(t, defaultKV.Save(ctx, "prefix/k1", "v1"))
	has, err := defaultKV.HasPrefix(ctx, "prefix/")
	require.NoError(t, err)
	assert.True(t, has)
	swapped, err := defaultKV.CompareVersionAndSwap(ctx, "prefix/k1", 0, "v2")
	assert.False(t, swapped)
	assert.ErrorIs(t, err, merr.ErrServiceUnimplemented)

	mockKV := mock_kv.NewMockMetaKv(t)
	InitForTest(OptMetaKV(mockKV))
	assert.Same(t, mockKV, Resource().MetaKV())
	Release()
}
