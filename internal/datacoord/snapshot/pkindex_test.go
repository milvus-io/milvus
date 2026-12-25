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

package snapshot

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRestoreSnapshotRejectedWithPKIndex(t *testing.T) {
	ctx := context.Background()
	pkIndexInfo := &indexpb.IndexInfo{
		FieldID:   100,
		IndexName: "pk_idx",
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	}
	finish := func(sm *Manager, data *snapshotstorage.SnapshotData, rollbacks *int) (int64, error) {
		bapi := mock_broadcaster.NewMockBroadcastAPI(t)
		bapi.EXPECT().Close().Return().Maybe()
		return sm.finishRestoreSnapshot(ctx, mlog.With(), data, "snap", 100, "target", "default", 0, false, "", "", nil,
			func(context.Context, int64, string) (broadcaster.BroadcastAPI, error) { return bapi, nil },
			func(context.Context, string, string) error { *rollbacks++; return nil },
			func(context.Context, int64, *snapshotstorage.SnapshotData) error { return nil })
	}

	t.Run("snapshot contains KV index", func(t *testing.T) {
		restored := false
		patch := mockey.Mock((*Manager).RestoreCollection).To(
			func(*Manager, context.Context, *snapshotstorage.SnapshotData, string, string) (int64, error) {
				restored = true
				return 200, nil
			}).Build()
		defer patch.UnPatch()

		rollbacks := 0
		_, err := finish(&Manager{}, &snapshotstorage.SnapshotData{
			SnapshotInfo: &datapb.SnapshotInfo{Name: "snap"},
			Indexes:      []*indexpb.IndexInfo{pkIndexInfo},
		}, &rollbacks)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.False(t, restored)
		assert.Zero(t, rollbacks)
	})

	t.Run("KV index created on restored collection triggers rollback", func(t *testing.T) {
		catalog := catalogmocks.NewGenericCatalog(t)
		catalogmocks.ExpectSaves(catalog, metastore.IndexType, nil)
		idxMeta := index.NewSegmentIndexMeta(catalog)
		require.NoError(t, idxMeta.CreateIndex(ctx, &model.Index{
			CollectionID: 2,
			FieldID:      100,
			IndexID:      10,
			IndexName:    "pk_idx",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.KVIndexType},
				{Key: common.IndexUniqueKey, Value: "true"},
			},
			State: commonpb.IndexState_Finished,
		}))

		patchRestore := mockey.Mock((*Manager).RestoreCollection).Return(int64(2), nil).Build()
		defer patchRestore.UnPatch()
		patchIndexes := mockey.Mock((*Manager).RestoreIndexes).Return(nil).Build()
		defer patchIndexes.UnPatch()

		rollbacks := 0
		sm := &Manager{
			Allocator: meta.NewMockAllocator(t),
			IndexMeta: idxMeta,
		}
		_, err := finish(sm, &snapshotstorage.SnapshotData{
			SnapshotInfo: &datapb.SnapshotInfo{Name: "snap"},
		}, &rollbacks)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Equal(t, 1, rollbacks)
	})
}
