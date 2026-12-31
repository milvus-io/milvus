// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ddl

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRestoreDDLCallbacks(t *testing.T) {
	ctx := t.Context()
	cb := &Callbacks{Deps: Deps{Meta: meta.NewMetaWithCollections()}}
	callbacks := map[string]func() error{
		"CreateIndex": func() error {
			raw := message.NewCreateIndexMessageBuilderV2().WithHeader(&message.CreateIndexMessageHeader{CollectionId: 100}).
				WithBody(&message.CreateIndexMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
				MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
			return cb.createIndexV2AckCallback(ctx, message.BroadcastResultCreateIndexMessageV2{Message: message.MustAsBroadcastCreateIndexMessageV2(raw)})
		},
		"AlterIndex": func() error {
			raw := message.NewAlterIndexMessageBuilderV2().WithHeader(&message.AlterIndexMessageHeader{CollectionId: 100}).
				WithBody(&message.AlterIndexMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
				MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
			return cb.alterIndexV2AckCallback(ctx, message.BroadcastResultAlterIndexMessageV2{Message: message.MustAsBroadcastAlterIndexMessageV2(raw)})
		},
		"DropIndex": func() error {
			raw := message.NewDropIndexMessageBuilderV2().WithHeader(&message.DropIndexMessageHeader{CollectionId: 100, IndexIds: []int64{7}}).
				WithBody(&message.DropIndexMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
				MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
			return cb.dropIndexV2Callback(ctx, message.BroadcastResultDropIndexMessageV2{Message: message.MustAsBroadcastDropIndexMessageV2(raw)})
		},
		"Import": func() error {
			raw := message.NewImportMessageBuilderV1().WithHeader(&message.ImportMessageHeader{}).
				WithBody(&message.ImportMsg{CollectionID: 100}).WithBroadcast([]string{"replica_100v0"}).
				MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
			return cb.ImportV1AckCallback(ctx, message.BroadcastResultImportMessageV1{Message: message.MustAsBroadcastImportMessageV1(raw)})
		},
		"CommitImport": func() error {
			raw := message.NewCommitImportMessageBuilderV2().WithHeader(&message.CommitImportMessageHeader{CollectionId: 100}).
				WithBody(&message.CommitImportMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
				MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
			return cb.CommitImportV2AckCallback(ctx, message.BroadcastResultCommitImportMessageV2{Message: message.MustAsBroadcastCommitImportMessageV2(raw)})
		},
		"UpdateImport": func() error {
			raw := message.NewUpdateImportMessageBuilderV2().WithHeader(&message.UpdateImportMessageHeader{CollectionId: 100}).
				WithBody(&message.UpdateImportMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
				MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
			return cb.UpdateImportAckCallback(ctx, message.BroadcastResultUpdateImportMessageV2{Message: message.MustAsBroadcastUpdateImportMessageV2(raw)})
		},
		"RollbackImport": func() error {
			raw := message.NewRollbackImportMessageBuilderV2().WithHeader(&message.RollbackImportMessageHeader{CollectionId: 100}).
				WithBody(&message.RollbackImportMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
				MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
			return cb.RollbackImportV2AckCallback(ctx, message.BroadcastResultRollbackImportMessageV2{Message: message.MustAsBroadcastRollbackImportMessageV2(raw)})
		},
		"CreateSnapshot": func() error {
			raw := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 100}).
				WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"replica_100v0"}, message.OptBuildBroadcastAckBarrier()).
				MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
			return cb.CreateSnapshotV2AckCallback(ctx, message.BroadcastResultCreateSnapshotMessageV2{Message: message.MustAsBroadcastCreateSnapshotMessageV2(raw)})
		},
		"DropSnapshot": func() error {
			raw := message.NewDropSnapshotMessageBuilderV2().WithHeader(&message.DropSnapshotMessageHeader{CollectionId: 100}).
				WithBody(&message.DropSnapshotMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
				MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
			return cb.DropSnapshotV2AckCallback(ctx, message.BroadcastResultDropSnapshotMessageV2{Message: message.MustAsBroadcastDropSnapshotMessageV2(raw)})
		},
		"RestoreSnapshot": func() error {
			raw := message.NewRestoreSnapshotMessageBuilderV2().WithHeader(&message.RestoreSnapshotMessageHeader{CollectionId: 100}).
				WithBody(&message.RestoreSnapshotMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
				MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
			return cb.RestoreSnapshotV2AckCallback(ctx, message.BroadcastResultRestoreSnapshotMessageV2{Message: message.MustAsBroadcastRestoreSnapshotMessageV2(raw)})
		},
		"RefreshExternalCollection": func() error {
			raw := message.NewRefreshExternalCollectionMessageBuilderV2().WithHeader(&message.RefreshExternalCollectionMessageHeader{CollectionId: 100}).
				WithBody(&message.RefreshExternalCollectionMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
				MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
			return cb.RefreshExternalCollectionV2AckCallback(ctx, message.BroadcastResultRefreshExternalCollectionMessageV2{Message: message.MustAsBroadcastRefreshExternalCollectionMessageV2(raw)})
		},
		"BatchUpdateManifest": func() error {
			raw := message.NewBatchUpdateManifestMessageBuilderV2().WithHeader(&message.BatchUpdateManifestMessageHeader{CollectionId: 100}).
				WithBody(&message.BatchUpdateManifestMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
				MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
			return cb.batchUpdateManifestV2AckCallback(ctx, message.BroadcastResultBatchUpdateManifestMessageV2{Message: message.MustAsBroadcastBatchUpdateManifestMessageV2(raw)})
		},
	}
	for _, state := range []etcdpb.CollectionState{etcdpb.CollectionState_CollectionRestoring, etcdpb.CollectionState_CollectionRestoreFailed} {
		cb.Meta.AddCollection(&meta.CollectionInfo{ID: 100, State: state})
		before := testutil.ToFloat64(metrics.RestoreFailedDDLSkipped)
		for name, invoke := range callbacks {
			err := invoke()
			if state == etcdpb.CollectionState_CollectionRestoring {
				require.ErrorIs(t, err, merr.ErrServiceNotReady, name)
			} else {
				require.NoError(t, err, name)
			}
		}
		expected := before
		if state == etcdpb.CollectionState_CollectionRestoreFailed {
			expected += float64(len(callbacks))
		}
		require.Equal(t, expected, testutil.ToFloat64(metrics.RestoreFailedDDLSkipped))
	}
}

func TestDropIndexCascadesOnRestoreTargets(t *testing.T) {
	mockey.PatchConvey("whole-collection drop always removes indexes", t, func() {
		deleted := mockey.Mock((*index.IndexMeta).MarkIndexAsDeleted).Return(nil).Build()
		mockey.Mock(qvresource.PublishIndexes).Return(nil).Build()
		mockey.Mock((*meta.Meta).RecomputeDataView).Return().Build()
		for _, state := range []etcdpb.CollectionState{etcdpb.CollectionState_CollectionRestoring, etcdpb.CollectionState_CollectionRestoreFailed} {
			cb := &Callbacks{Deps: Deps{Meta: meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 100, State: state}), IndexMeta: &index.IndexMeta{}}}
			raw := message.NewDropIndexMessageBuilderV2().WithHeader(&message.DropIndexMessageHeader{CollectionId: 100}).WithBody(&message.DropIndexMessageBody{}).WithBroadcast([]string{"control"}).MustBuildBroadcast()
			require.NoError(t, cb.dropIndexV2Callback(t.Context(), message.BroadcastResultDropIndexMessageV2{Message: message.MustAsBroadcastDropIndexMessageV2(raw)}))
		}
		require.Equal(t, 2, deleted.Times())
	})
}

func TestRestoreExternalLock(t *testing.T) {
	mockey.PatchConvey("foreign snapshots reserve only the target database and collection", t, func() {
		cb := &Callbacks{}
		api := &meta.CaptureBroadcastAPI{}
		start := mockey.Mock(broadcast.StartUnreplicableBroadcastWithResourceKeys).To(func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			require.Equal(t, t.Context(), ctx)
			require.ElementsMatch(t, []message.ResourceKey{message.NewSharedDBNameResourceKey("db"), message.NewExclusiveCollectionNameResourceKey("db", "target")}, keys)
			return api, nil
		}).Build()
		b, err := cb.StartExternalRestoreSnapshotLock(t.Context(), "db", "target")
		require.NoError(t, err)
		require.Same(t, api, b)
		b.Close()
		start.Return(nil, merr.ErrServiceNotReady)
		b, err = cb.StartExternalRestoreSnapshotLock(t.Context(), "db", "target")
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		require.Nil(t, b)
	})
}

func TestRestoreCreationCallbackReplay(t *testing.T) {
	mockey.PatchConvey("only the creation callback can resume an unfinished target", t, func() {
		notify := make(chan UniqueID, 1)
		cb := &Callbacks{Deps: Deps{
			SnapshotManager: &snapshot.Manager{},
			NotifyIndexChan: notify,
			Meta:            meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 100, State: etcdpb.CollectionState_CollectionRestoring}),
		}}
		raw := message.NewRestoreSnapshotMessageBuilderV2().WithHeader(&message.RestoreSnapshotMessageHeader{CollectionId: 100, JobId: 77, SnapshotId: 9001}).
			WithBody(&message.RestoreSnapshotMessageBody{Collection: &message.CreateCollectionRequest{CollectionID: 100}}).
			WithBroadcast([]string{"dst_100v0"}).MustBuildBroadcast()
		result := message.BroadcastResultRestoreSnapshotMessageV2{Message: message.MustAsBroadcastRestoreSnapshotMessageV2(raw)}
		apply := mockey.Mock((*snapshot.Manager).ApplyRestoreCollection).Return(merr.ErrServiceUnavailable).Build()
		require.ErrorIs(t, cb.RestoreSnapshotV2AckCallback(t.Context(), result), merr.ErrServiceUnavailable)
		require.Empty(t, notify)
		apply.Return(nil)
		require.NoError(t, cb.RestoreSnapshotV2AckCallback(t.Context(), result))
		require.NoError(t, cb.RestoreSnapshotV2AckCallback(t.Context(), result))
		require.Len(t, notify, 1)
		require.EqualValues(t, 100, <-notify)
	})
}
