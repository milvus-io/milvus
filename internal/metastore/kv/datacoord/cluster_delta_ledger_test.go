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

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestCatalogUpdateAtomicClusterDeltaLedgerAndDataViewSingleTxn(t *testing.T) {
	ctx := context.Background()
	scope := &clusteringpb.ClusterScope{
		CollectionId: 10,
		PartitionId:  20,
		Channel:      "by-dev/rootcoord-dml_0",
		FieldId:      101,
	}
	const expectedKey = "datacoord-meta/cluster-delta-ledger/10/20/by-dev%2Frootcoord-dml_0/101"
	const expectedDVKey = "coord/dv/10/versions/1/2"

	v1 := &clusteringpb.ClusterDeltaLedgerProto{
		ClusterStatsVersion: 1,
		OpenDeltaLogIds:     []int64{1001, 1002},
		OpenChangedRows:     500,
		OpenGroupDeltas:     map[int64]int64{1: 300, 2: 200, 3: -50, 99: 10},
	}
	v2 := &clusteringpb.ClusterDeltaLedgerProto{
		ClusterStatsVersion: 2,
		OpenDeltaLogIds:     []int64{1003},
		OpenChangedRows:     100,
		OpenGroupDeltas:     map[int64]int64{4: 100},
	}
	dv := &viewpb.DataViewOfCollection{
		CollectionId: 10,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 2},
	}

	// 1. UpdateAtomic commits DataView + ClusterDeltaLedger in one single non-chunked idempotent txn (zero CAS predicates).
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	var savedBytes string
	metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
			require.Empty(t, removals)
			require.Empty(t, preds, "idempotent single-leader UpdateAtomic must not attach non-idempotent CAS predicates")
			require.Contains(t, saves, expectedKey)
			require.Contains(t, saves, expectedDVKey)
			savedBytes = saves[expectedKey]
			return nil
		}).Twice()

	c := NewCatalog(metakv, "/milvus/meta")
	require.NoError(t, c.UpdateAtomic(ctx,
		metastore.SaveDataView(dv),
		metastore.SaveClusterDeltaLedger(scope, v1),
	))
	require.NoError(t, c.UpdateAtomic(ctx,
		metastore.SaveDataView(dv),
		metastore.SaveClusterDeltaLedger(scope, v1),
	))

	// 2. Subsequent ledger version update overwrites deterministically in a single atomic txn.
	var savedV2Bytes string
	metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, _ []string, preds ...predicates.Predicate) error {
			require.Empty(t, preds)
			require.Contains(t, saves, expectedKey)
			savedV2Bytes = saves[expectedKey]
			return nil
		}).Once()
	require.NoError(t, c.UpdateAtomic(ctx, metastore.SaveClusterDeltaLedger(scope, v2)))
	require.NotEmpty(t, savedV2Bytes)
	require.NotEqual(t, savedBytes, savedV2Bytes)

	// 3. GetClusterDeltaLedger and ListClusterDeltaLedgers decode persisted entries via GenericCatalog.
	metakv.EXPECT().Load(mock.Anything, expectedKey).Return(savedBytes, nil).Once()
	gotLedger, exists, err := metastore.GetClusterDeltaLedger(ctx, c, scope)
	require.NoError(t, err)
	require.True(t, exists)
	require.True(t, proto.Equal(v1, gotLedger))

	metakv.EXPECT().WalkWithPrefix(mock.Anything, metastore.ClusterDeltaLedgerRoot+"/", mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _ string, _ int, fn func([]byte, []byte) error) error {
			return fn([]byte("/milvus/meta/"+expectedKey), []byte(savedBytes))
		}).Once()
	listed, err := metastore.ListClusterDeltaLedgers(ctx, c)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	require.True(t, proto.Equal(scope, listed[0].Scope))
	require.True(t, proto.Equal(v1, listed[0].Ledger))

	// 4. Corrupt payload fails closed with ErrDataIntegrity.
	metakv.EXPECT().WalkWithPrefix(mock.Anything, metastore.ClusterDeltaLedgerRoot+"/", mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _ string, _ int, fn func([]byte, []byte) error) error {
			return fn([]byte("/milvus/meta/"+expectedKey), []byte("not-a-proto"))
		}).Once()
	_, err = metastore.ListClusterDeltaLedgers(ctx, c)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// 5. Partition/collection delete rejects non-positive IDs fail-closed before touching MetaKv.
	require.ErrorIs(t, c.Update(ctx, metastore.DeletePartitionClusterDeltaLedgers(10, 0)), merr.ErrServiceInternal)
	require.ErrorIs(t, c.Update(ctx, metastore.DeletePartitionClusterDeltaLedgers(10, -5)), merr.ErrServiceInternal)
	require.ErrorIs(t, c.Update(ctx, metastore.DeleteCollectionClusterDeltaLedgers(0)), merr.ErrServiceInternal)

	metakv.EXPECT().MultiSaveAndRemoveWithPrefix(mock.Anything, mock.Anything, []string{"datacoord-meta/cluster-delta-ledger/10/20/"}).Return(nil).Once()
	require.NoError(t, c.Update(ctx, metastore.DeletePartitionClusterDeltaLedgers(10, 20)))

	metakv.EXPECT().MultiSaveAndRemoveWithPrefix(mock.Anything, mock.Anything, []string{"datacoord-meta/cluster-delta-ledger/10/"}).Return(nil).Once()
	require.NoError(t, c.Update(ctx, metastore.DeleteCollectionClusterDeltaLedgers(10)))
}
