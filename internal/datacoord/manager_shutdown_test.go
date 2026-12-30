package datacoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/gc"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/kv/tikv"
	dccatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

func TestInitMetaClosesSnapshotLoaderOnCancellation(t *testing.T) {
	// One parallel recovery read fails while the snapshot loader starts.
	// Neither the server nor its Stop method will own this attempt's loader.
	defer mockey.Mock(analyze.NewAnalyzeMeta).Return(nil, retry.Unrecoverable(context.Canceled)).Build().UnPatch()
	for _, ids := range [][]int64{{1}, {1, 2}} {
		kv := tikv.NewTiKV(globalTestTikv, "cancel-init-"+uuid.NewString())
		catalog := dccatalog.NewCatalog(kv, "")
		s := &Server{ctx: t.Context(), kv: kv, catalog: catalog, metaStore: meta.NewMetaStoreWithCollections(catalog, 1)}
		s.StartMetaPrefetch(ids)
		loaderCtx, cancel := context.WithCancel(t.Context())
		loader := &snapshot.SnapshotMeta{LoaderCancel: cancel}
		patch := mockey.Mock(snapshot.NewSnapshotMeta).Return(loader, nil).Build()
		err := s.initMeta(nil)
		patch.UnPatch()
		loaderErr := loaderCtx.Err()
		cancel()
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, loaderErr, context.Canceled)
		require.Nil(t, s.snapshotMeta)
	}
}

func TestStopClosesPartiallyInitializedManagers(t *testing.T) {
	paramtable.Init()
	for _, state := range []commonpb.StateCode{commonpb.StateCode_Initializing, commonpb.StateCode_Abnormal} {
		t.Run(state.String(), func(t *testing.T) {
			collector := gc.NewGarbageCollector(nil, nil, gc.GcOption{})
			exports := snapshot.NewSnapshotExportManager(context.Background(), nil, nil, nil, nil)
			s := &Server{garbageCollector: collector, snapshotExportManager: exports}
			loaderCtx, cancelLoader := context.WithCancel(t.Context())
			defer cancelLoader()
			if state == commonpb.StateCode_Initializing {
				s.snapshotMeta = &snapshot.SnapshotMeta{LoaderCancel: cancelLoader}
			}
			s.stateCode.Store(state)
			require.NoError(t, s.Stop())
			require.ErrorIs(t, collector.ContextForTest().Err(), context.Canceled)
			require.ErrorIs(t, exports.ContextForTest().Err(), context.Canceled)
			if state == commonpb.StateCode_Initializing {
				require.ErrorIs(t, loaderCtx.Err(), context.Canceled)
			}
			require.NoError(t, s.Stop())
		})
	}
}
