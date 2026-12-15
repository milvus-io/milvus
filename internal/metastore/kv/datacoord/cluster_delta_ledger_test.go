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

func TestCatalogUpdateClusterDeltaLedgerCASAndAtomicSingleTxn(t *testing.T) {
	ctx := context.Background()
	scope := &clusteringpb.ClusterScope{
		CollectionId: 10,
		PartitionId:  20,
		Channel:      "by-dev/rootcoord-dml_0",
		FieldId:      101,
	}
	expectedKey, err := buildClusterDeltaLedgerKey(scope)
	require.NoError(t, err)

	v1 := &clusteringpb.ClusterDeltaLedgerProto{
		ClusterStatsVersion: 1,
		OpenDeltaLogIds:     []int64{1001, 1002},
		OpenChangedRows:     500,
		OpenGroupDeltas:     map[int64]int64{1: 300, 2: 200, 3: -50},
		OpenNullDeltas:      map[int64]int64{99: 10},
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

	// 1. ExpectedLedger == nil -> predicates.KeyNotExist(key) in single non-chunked txn.
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
	var savedBytes string
	metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
			require.Empty(t, removals)
			require.Len(t, preds, 1)
			require.Equal(t, predicates.PredTargetKeyNotExist, preds[0].Target())
			require.Equal(t, expectedKey, preds[0].Key())
			require.Contains(t, saves, expectedKey)
			require.Contains(t, saves, buildDataViewVersionKey(10, 1, 2))
			savedBytes = saves[expectedKey]
			return nil
		}).Once()

	c := NewCatalog(metakv, "/milvus/meta", "")
	require.NoError(t, c.Update(ctx,
		metastore.SaveDataView(dv),
		metastore.SaveClusterDeltaLedgerCAS(scope, nil, v1),
	))

	// 2. ExpectedLedger != nil -> predicates.ValueEqual(key, deterministicBytes) matches savedBytes identically!
	metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, _ []string, preds ...predicates.Predicate) error {
			require.Len(t, preds, 1)
			require.Equal(t, predicates.PredTargetValueEqual, preds[0].Target())
			require.Equal(t, expectedKey, preds[0].Key())
			require.True(t, preds[0].IsTrue(savedBytes), "deterministic protobuf marshal must match across map iterations")
			require.Contains(t, saves, expectedKey)
			return nil
		}).Once()

	expectedClone := proto.Clone(v1).(*clusteringpb.ClusterDeltaLedgerProto)
	require.NoError(t, c.Update(ctx, metastore.SaveClusterDeltaLedgerCAS(scope, expectedClone, v2)))

	// 3. ListClusterDeltaLedgers decodes persisted entries and rejects corrupt payloads.
	metakv.EXPECT().WalkWithPrefix(mock.Anything, ClusterDeltaLedgerPrefix+"/", mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _ string, _ int, fn func([]byte, []byte) error) error {
			return fn([]byte("/milvus/meta/"+expectedKey), []byte(savedBytes))
		}).Once()
	listed, err := c.ListClusterDeltaLedgers(ctx)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	require.True(t, proto.Equal(scope, listed[0].Scope))
	require.True(t, proto.Equal(v1, listed[0].Ledger))

	// 4. Strict DataView recovery rejects corrupt records instead of skipping them.
	metakv.EXPECT().WalkWithPrefix(mock.Anything, DataViewPrefix+"/", mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _ string, _ int, fn func([]byte, []byte) error) error {
			return fn([]byte("/milvus/meta/coord/dv/10/versions/1/1"), []byte("not-a-proto"))
		}).Once()
	_, err = c.ListAllClusterRecoveryDataViews(ctx)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}
