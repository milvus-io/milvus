// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package datacoord

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
)

func TestRestoreCollectionDataViewRecoveryFromSource(t *testing.T) {
	for _, persisted := range []bool{false, true} {
		name := "bootstrap"
		if persisted {
			name = "persisted"
		}
		t.Run(name, func(t *testing.T) {
			meta.MockManifestIndexSubmissions(t)
			kv := meta.NewMetaMemoryKV()
			require.NoError(t, kv.Save(t.Context(), kvdatacoord.MetaPrefix+"/index-metadata-mode", "legacy"))
			catalog := kvdatacoord.NewCatalog(kv, "")
			channel := "target_100v0"
			require.NoError(t, catalog.Update(t.Context(), metastore.SaveChannelCheckpoint(channel, &msgpb.MsgPosition{ChannelName: channel, Timestamp: 123})))
			store := metacache.NewMetaStore(catalog)
			store.PutCollection(&meta.CollectionInfo{ID: 100, State: etcdpb.CollectionState_CollectionRestoring, VChannelNames: []string{channel}})
			if persisted {
				manager := dataview.NewManager(catalog, nil)
				_, err := manager.OnCreateCollection(t.Context(), dataview.CreateCollectionDataViewEvent{CollectionID: 100, VChannels: []string{channel}, TransformStarts: map[string]uint64{channel: 123}})
				require.NoError(t, err)
			}
			server := &Server{ctx: t.Context(), kv: kv, catalog: catalog, metaStore: store, broker: broker.NewCoordinatorBroker(nil)}
			server.SetDataViewCollectionRecoveryValidator(func(context.Context, int64) (bool, error) { return true, nil })
			require.NoError(t, server.initMeta(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))))
			t.Cleanup(server.meta.CloseManifestCommitExecutor)
			ref, err := server.dataViewManager.Latest(t.Context(), 100)
			require.NoError(t, err)
			require.NotNil(t, ref, "Restoring must participate in DataView recovery")
			defer ref.Deref()
			require.Len(t, ref.DataView().GetShards(), 1)
			shard := ref.DataView().GetShards()[0]
			require.Equal(t, channel, shard.GetVchannel())
			if persisted {
				require.EqualValues(t, 123, shard.GetGrowingTransformStartAfterTimetick())
				require.EqualValues(t, 123, shard.GetCompactedTransformStartAfterTimetick())
			}
		})
	}
}
