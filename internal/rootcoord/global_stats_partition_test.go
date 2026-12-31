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

package rootcoord

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	dcmeta "github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	dccatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	rootcatalog "github.com/milvus-io/milvus/internal/metastore/kv/rootcoord"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestPartitionDropWithoutBM25UsesRootCatalog(t *testing.T) {
	catalog := mocks.NewRootCoordCatalog(t)
	catalog.EXPECT().AlterPartition(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
	mt := newViewTestMetaTable(t, catalog)
	mt.setCollectionLocked(newViewTestCollection())
	require.NoError(t, (&Core{meta: mt}).SetPartitionDropCommitter(func(context.Context, *model.Partition, func()) error {
		t.Fatal("ordinary partition drop reached the Global Stats committer")
		return nil
	}))
	require.NoError(t, mt.DropPartition(t.Context(), viewTestCollID, 1, 2000))
	view, ok := mt.CollectionSource().GetCollection(viewTestCollID)
	require.True(t, ok)
	require.Equal(t, []int64{1}, view.DroppingPartitions)
}

func TestPartitionDropSharesGlobalCommit(t *testing.T) {
	ctx := t.Context()
	mt := newViewTestMetaTable(t, nil)
	collection := newViewTestCollection()
	collection.Fields = append(collection.Fields, &model.Field{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar}, &model.Field{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true})
	collection.Functions = []*model.Function{{Type: schemapb.FunctionType_BM25, InputFieldIDs: []int64{101}, OutputFieldIDs: []int64{102}}}
	mt.setCollectionLocked(collection)
	kv := &partitionDropFaultKV{MetaKv: dcmeta.NewMetaMemoryKV()}
	catalog := dccatalog.NewCatalog(kv, "")
	info := &model.GlobalStatsInfo{
		Key:    model.GlobalStatsKey{CollectionID: viewTestCollID, VChannel: collection.VirtualChannelNames[0], FieldID: 102, GlobalID: 1},
		Format: "map", Version: 1,
		Partitions: []model.GlobalStatsPartition{{PartitionID: 1, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {10: {FileIDs: []int64{11}}}}}},
	}
	require.NoError(t, catalog.Update(ctx, dcmeta.GlobalStatsSnapshotActions(info)...))
	store := dcmeta.NewMetaStoreWithCollections(catalog)
	store.SetCollectionSource(mt.CollectionSource())
	dm, err := dcmeta.NewMeta(ctx, catalog, nil, store, nil, dcmeta.NoDomainMetas)
	require.NoError(t, err)
	t.Cleanup(dm.CloseManifestCommitExecutor)
	calls := 0
	core := &Core{meta: mt}
	require.NoError(t, core.SetPartitionDropCommitter(func(ctx context.Context, partition *model.Partition, publish func()) error {
		calls++
		require.True(t, mt.ddLock.TryLock(), "DDL must remain available during Global persistence")
		mt.ddLock.Unlock()
		return dm.CommitPartitionDrop(ctx, partition, publish)
	}))
	kv.loseAck = true
	require.Error(t, mt.DropPartition(ctx, viewTestCollID, 1, 2000))
	view, ok := mt.CollectionSource().GetCollection(viewTestCollID)
	require.True(t, ok)
	require.Equal(t, []int64{1}, view.Partitions, "root memory waits for commit success")
	value, err := kv.Load(ctx, rootcatalog.BuildPartitionKey(viewTestCollID, 1))
	require.NoError(t, err)
	var partition etcdpb.PartitionInfo
	require.NoError(t, proto.Unmarshal([]byte(value), &partition))
	require.Equal(t, etcdpb.PartitionState_PartitionDropping, partition.State)
	globals, err := metastore.ListGlobalStats(ctx, catalog)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, globals[0].DroppedPartitions)
	require.NoError(t, mt.DropPartition(ctx, viewTestCollID, 1, 2000))
	view, _ = mt.CollectionSource().GetCollection(viewTestCollID)
	require.Empty(t, view.Partitions)
	require.Equal(t, []int64{1}, view.DroppingPartitions)
	require.NoError(t, mt.DropPartition(ctx, viewTestCollID, 1, 2000))
	require.Equal(t, 2, calls, "completed partition replay is a no-op")
	globals, err = metastore.ListGlobalStats(ctx, catalog)
	require.NoError(t, err)
	require.EqualValues(t, 2, globals[0].Version)
}

type partitionDropFaultKV struct {
	kv.MetaKv
	loseAck bool
}

func (k *partitionDropFaultKV) MultiSaveAndRemove(ctx context.Context, saves map[string]string, removes []string, predicates ...predicates.Predicate) error {
	if err := k.MetaKv.MultiSaveAndRemove(ctx, saves, removes, predicates...); err != nil {
		return err
	}
	if k.loseAck {
		k.loseAck = false
		return merr.WrapErrServiceUnavailableMsg("lost commit acknowledgement")
	}
	return nil
}
