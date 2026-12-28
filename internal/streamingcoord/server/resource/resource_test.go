package resource

import (
	"testing"

	"github.com/stretchr/testify/assert"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/pkg/v3/mocks/mock_kv"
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
}

func TestInitForTest(t *testing.T) {
	InitForTest()
	assert.Nil(t, Resource().MetaKV())
	mockKV := mock_kv.NewMockMetaKv(t)
	InitForTest(OptMetaKV(mockKV))
	assert.Same(t, mockKV, Resource().MetaKV())
	Release()
}
