package broadcast

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	kvstreaming "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestAttachDataViewsRequiresRecoveredBroadcaster(t *testing.T) {
	ResetBroadcaster()
	defer ResetBroadcaster()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, AttachDataViews(canceled, broadcaster.DataViewSource{}), context.Canceled)
	paramtable.Init()
	catalog := kvstreaming.NewCataLog(nil)
	patch := mockey.Mock(mockey.GetMethod(catalog, "ListBroadcastTask")).Return(nil, nil).Build()
	defer patch.UnPatch()
	resource.InitForTest(resource.OptStreamingCatalog(catalog))
	bm, err := broadcaster.RecoverBroadcaster(t.Context())
	require.NoError(t, err)

	Register(bm)
	require.NoError(t, AttachDataViews(t.Context(), broadcaster.DataViewSource{}))
}
