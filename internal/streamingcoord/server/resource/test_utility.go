//go:build test
// +build test

package resource

import (
	"context"

	memkv "github.com/milvus-io/milvus/internal/kv/mem"
	"github.com/milvus-io/milvus/internal/streamingnode/client/manager"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type testMemoryMetaKV struct {
	*memkv.MemoryKV
}

func (*testMemoryMetaKV) GetPath(key string) string { return key }

func (*testMemoryMetaKV) CompareVersionAndSwap(context.Context, string, int64, string) (bool, error) {
	return false, merr.ErrServiceUnimplemented
}

// OptStreamingManagerClient provides streaming manager client to the resource.
func OptStreamingManagerClient(c manager.ManagerClient) optResourceInit {
	return func(r *resourceImpl) {
		r.streamingNodeManagerClient = c
	}
}

// InitForTest initializes the singleton of resources for test.
func InitForTest(opts ...optResourceInit) {
	newR := &resourceImpl{
		logger: mlog.With(),
	}
	for _, opt := range opts {
		opt(newR)
	}
	if newR.metaKV == nil {
		newR.metaKV = &testMemoryMetaKV{MemoryKV: memkv.NewMemoryKV()}
	}
	r.Store(newR)
}
