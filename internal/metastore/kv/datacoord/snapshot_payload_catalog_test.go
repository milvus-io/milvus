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

	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type fakeSnapshotPayloadKV struct {
	kv.MetaKv
	onMulti func(ctx context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error
	onWalk  func(ctx context.Context, prefix string, paginationSize int, fn func([]byte, []byte) error) error
}

func (f *fakeSnapshotPayloadKV) MultiSaveAndRemove(ctx context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
	return f.onMulti(ctx, saves, removals, preds...)
}

func (f *fakeSnapshotPayloadKV) WalkWithPrefix(ctx context.Context, prefix string, paginationSize int, fn func([]byte, []byte) error) error {
	return f.onWalk(ctx, prefix, paginationSize, fn)
}

func TestCatalog_SnapshotPayloadCASAndBoundedWalkPageSize(t *testing.T) {
	paramtable.Init()
	oldMax := paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxBytes.SwapTempValue("524288")
	defer paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxBytes.SwapTempValue(oldMax)

	info := &datapb.SnapshotInfo{
		Id:                 10,
		CollectionId:       100,
		Name:               "snap",
		State:              datapb.SnapshotState_SnapshotStateCommitted,
		StorageMode:        datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV,
		MetakvPayloadBytes: 4,
		PinIds:             []int64{1, 2},
		PinExpireAtMs:      map[int64]int64{1: 1000, 2: 2000},
	}
	infoKey := buildSnapshotKey(100, 10)
	payloadKey := buildSnapshotPayloadKey(100, 10)
	expectedBytes, err := marshalSnapshotInfo(info)
	require.NoError(t, err)

	updated := &datapb.SnapshotInfo{
		Id:                 10,
		CollectionId:       100,
		Name:               "snap",
		State:              datapb.SnapshotState_SnapshotStateCommitted,
		StorageMode:        datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV,
		MetakvPayloadBytes: 4,
		S3Materialized:     true,
		PinIds:             []int64{1, 2},
		PinExpireAtMs:      map[int64]int64{2: 2000, 1: 1000},
	}
	updatedBytes, err := marshalSnapshotInfo(updated)
	require.NoError(t, err)

	var multiCalls int
	var capturedPageSize int
	var walkCalls int
	fakeKV := &fakeSnapshotPayloadKV{
		onMulti: func(ctx context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
			require.Equal(t, t.Context(), ctx)
			multiCalls++
			switch multiCalls {
			case 1:
				// SaveSnapshotWithPayload enforces KeyNotExist(infoKey).
				require.Equal(t, map[string]string{infoKey: string(expectedBytes), payloadKey: "data"}, saves)
				require.Nil(t, removals)
				require.Equal(t, []predicates.Predicate{predicates.KeyNotExist(infoKey)}, preds)
			case 2:
				// SaveSnapshotCAS enforces ValueEqual(infoKey, deterministicMarshal(expected)).
				require.Equal(t, map[string]string{infoKey: string(updatedBytes)}, saves)
				require.Nil(t, removals)
				require.Equal(t, []predicates.Predicate{predicates.ValueEqual(infoKey, string(expectedBytes))}, preds)
			case 3:
				// DropSnapshotWithPayloadCAS enforces ValueEqual(infoKey, deterministicMarshal(expected)).
				require.Nil(t, saves)
				require.Equal(t, []string{infoKey, payloadKey}, removals)
				require.Equal(t, []predicates.Predicate{predicates.ValueEqual(infoKey, string(updatedBytes))}, preds)
			case 4:
				// SaveSnapshotIfNotExists enforces KeyNotExist(infoKey).
				require.Equal(t, map[string]string{infoKey: string(expectedBytes)}, saves)
				require.Nil(t, removals)
				require.Equal(t, []predicates.Predicate{predicates.KeyNotExist(infoKey)}, preds)
			case 5:
				// DropSnapshotCAS enforces ValueEqual(infoKey, deterministicMarshal(expected)).
				require.Nil(t, saves)
				require.Equal(t, []string{infoKey}, removals)
				require.Equal(t, []predicates.Predicate{predicates.ValueEqual(infoKey, string(expectedBytes))}, preds)
			default:
				t.Fatalf("unexpected MultiSaveAndRemove call #%d", multiCalls)
			}
			return nil
		},
		onWalk: func(ctx context.Context, prefix string, paginationSize int, fn func([]byte, []byte) error) error {
			require.Equal(t, t.Context(), ctx)
			require.Equal(t, SnapshotPayloadPrefix+"/", prefix)
			walkCalls++
			capturedPageSize = paginationSize
			return fn([]byte(payloadKey), []byte("data"))
		},
	}
	catalog := NewCatalog(fakeKV, "", "")
	catalog.paginationSize = 100000

	require.NoError(t, catalog.SaveSnapshotWithPayload(t.Context(), info, []byte("data")))
	require.NoError(t, catalog.SaveSnapshotCAS(t.Context(), info, updated))
	require.NoError(t, catalog.DropSnapshotWithPayloadCAS(t.Context(), updated))
	require.NoError(t, catalog.SaveSnapshotIfNotExists(t.Context(), info))
	require.NoError(t, catalog.DropSnapshotCAS(t.Context(), info))
	require.Equal(t, 5, multiCalls)

	// WalkSnapshotPayloads caps pageSize by the fixed 1 MiB payload ceiling
	// (4 MiB / 1 MiB = 4), unaffected by shrinking smallSnapshotMaxBytes.
	paramtable.Get().DataCoordCfg.SnapshotSmallSnapshotMaxBytes.SwapTempValue("1024")
	var seen int
	require.NoError(t, catalog.WalkSnapshotPayloads(t.Context(), func(collID, snapID int64, val []byte) error {
		seen++
		require.Equal(t, int64(100), collID)
		require.Equal(t, int64(10), snapID)
		require.Equal(t, []byte("data"), val)
		return nil
	}))
	require.Equal(t, 1, walkCalls)
	require.Equal(t, 4, capturedPageSize)
	require.Equal(t, 1, seen)
}
