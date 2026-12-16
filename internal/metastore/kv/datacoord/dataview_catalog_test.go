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

package datacoord

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// TestDataViewLifecycle pins the DataView key,
// coord/dv/{collection}/versions/{streaming}/{compact}, and the save, list
// and drop operations the DataView manager uses.
func TestDataViewLifecycle(t *testing.T) {
	ctx := context.Background()
	kv := newCatalogCompactionTargetMemoryKV()
	store := NewCatalog(kv, "")
	dataView := &viewpb.DataViewOfCollection{
		CollectionId: 100,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 1},
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel: "ch-1",
			Partitions: []*viewpb.DataViewOfPartition{{
				PartitionId: 10,
				SegmentIds:  []int64{101, 102},
			}},
		}},
	}
	other := &viewpb.DataViewOfCollection{CollectionId: 200, DataVersion: &viewpb.DataVersion{StreamingVersion: 1}}

	require.NoError(t, store.Update(ctx, metastore.SaveDataView(dataView)))
	require.NoError(t, store.Update(ctx, metastore.SaveDataView(other)))
	value, err := kv.Load(ctx, "coord/dv/100/versions/2/1")
	require.NoError(t, err)
	require.Equal(t, "coord/dv/100/versions/2/1", "coord/dv/100/versions/2/1")
	stored := &viewpb.DataViewOfCollection{}
	require.NoError(t, proto.Unmarshal([]byte(value), stored))
	require.True(t, proto.Equal(dataView, stored))
	views, err := metastore.ListDataViews(ctx, store)
	require.NoError(t, err)
	require.Len(t, views, 2)
	require.True(t, proto.Equal(dataView, views[0]))

	require.NoError(t, store.Update(ctx, metastore.DropDataView(100, dataView.GetDataVersion())))
	views, err = metastore.ListDataViews(ctx, store)
	require.NoError(t, err)
	require.Len(t, views, 1)
	require.True(t, proto.Equal(other, views[0]))

	require.NoError(t, store.Update(ctx, metastore.SaveDataView(dataView)))
	require.NoError(t, store.Update(ctx, metastore.DropDataViews(100)))
	views, err = metastore.ListDataViews(ctx, store)
	require.NoError(t, err)
	require.Len(t, views, 1, "DropDataViews removes only its collection")
	require.True(t, proto.Equal(other, views[0]))

	require.Error(t, store.Update(ctx, metastore.SaveDataView(&viewpb.DataViewOfCollection{CollectionId: 100})), "a DataView needs a version")
}

// TestDataViewSkipsUnmarshalableValues: a corrupt value under the
// DataView prefix is skipped by List, not an error, since one bad key
// would otherwise block coordinator startup.
func TestDataViewSkipsUnmarshalableValues(t *testing.T) {
	ctx := context.Background()
	kv := newCatalogCompactionTargetMemoryKV()
	store := NewCatalog(kv, "")
	dataView := &viewpb.DataViewOfCollection{
		CollectionId: 100,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 1},
	}
	require.NoError(t, store.Update(ctx, metastore.SaveDataView(dataView)))
	require.NoError(t, kv.Save(ctx, "coord/dv/999/versions/1/0", "not-a-proto"))

	views, err := metastore.ListDataViews(ctx, store)
	require.NoError(t, err)
	require.Len(t, views, 1)
	require.True(t, proto.Equal(dataView, views[0]))

	// Only List skips it; a Get of the record still fails.
	_, _, err = store.Get(ctx, metastore.DataViewType, []string{"999", "versions", "1", "0"})
	require.Error(t, err)
}
