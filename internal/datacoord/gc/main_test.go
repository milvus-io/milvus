package gc

import (
	"context"
	"os"
	"testing"

	"github.com/bytedance/mockey"

	kvstreaming "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// GC now uses the real resource locker. Only catalog loading is stubbed; tests
// that exercise contention can patch the public API with Mockey.
func TestMain(m *testing.M) {
	paramtable.Init()
	catalog := kvstreaming.NewCataLog(nil)
	patch := mockey.Mock(mockey.GetMethod(catalog, "ListBroadcastTask")).Return(nil, nil).Build()
	resource.InitForTest(resource.OptStreamingCatalog(catalog))
	b, err := broadcaster.RecoverBroadcaster(context.Background())
	patch.UnPatch()
	if err != nil {
		panic(err)
	}
	broadcast.Register(b)
	code := m.Run()
	broadcast.Release()
	os.Exit(code)
}
