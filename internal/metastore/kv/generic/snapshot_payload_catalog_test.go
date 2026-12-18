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

package generic

import (
	"context"
	"strings"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	memkv "github.com/milvus-io/milvus/internal/kv/mem"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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
	catalog := NewCatalog(fakeKV, "")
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
	last, err := catalog.WalkSnapshotPayloads(t.Context(), "", func(collID, snapID int64, val []byte) error {
		seen++
		require.Equal(t, int64(100), collID)
		require.Equal(t, int64(10), snapID)
		require.Equal(t, []byte("data"), val)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, payloadKey, last)
	require.Equal(t, 1, walkCalls)
	require.Equal(t, 4, capturedPageSize)
	require.Equal(t, 1, seen)
}

func TestCatalog_SnapshotPayloadKeysAndUnavailableKV(t *testing.T) {
	paramtable.Init()
	catalog := NewCatalog(nil, "tenant/meta/")
	info := &datapb.SnapshotInfo{CollectionId: 100, Id: 10001}
	infoKey := "tenant/meta/" + buildSnapshotKey(100, 10001)
	payloadKey := "tenant/meta/" + buildSnapshotPayloadKey(100, 10001)
	require.Equal(t, 2*len(infoKey)+len(payloadKey), catalog.SnapshotPayloadKeyBytes(100, 10001))
	require.Equal(t, 0, (*Catalog)(nil).SnapshotPayloadKeyBytes(100, 10001))

	ctx := t.Context()
	for _, c := range []*Catalog{catalog, nil} {
		require.ErrorIs(t, c.SaveSnapshotIfNotExists(ctx, info), merr.ErrServiceNotReady)
		require.ErrorIs(t, c.SaveSnapshotCAS(ctx, info, info), merr.ErrServiceNotReady)
		require.ErrorIs(t, c.SaveSnapshotWithPayload(ctx, info, nil), merr.ErrServiceNotReady)
		require.ErrorIs(t, c.DropSnapshotCAS(ctx, info), merr.ErrServiceNotReady)
		require.ErrorIs(t, c.DropSnapshotWithPayloadCAS(ctx, info), merr.ErrServiceNotReady)
		require.ErrorIs(t, c.DropSnapshotWithPayload(ctx, 100, 10001), merr.ErrServiceNotReady)
		require.ErrorIs(t, c.DropSnapshotPayload(ctx, 100, 10001), merr.ErrServiceNotReady)
		_, _, err := c.LoadSnapshotPayload(ctx, 100, 10001)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		last, err := c.WalkSnapshotPayloads(ctx, "cursor", nil)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		require.Equal(t, "cursor", last)
	}
	require.True(t, isPredicatesUnsupported(merr.WrapErrServiceUnavailable("predicates not supported")))
	require.False(t, isPredicatesUnsupported(merr.WrapErrServiceUnavailable("backend unavailable")))
	require.False(t, isPredicatesUnsupported(merr.WrapErrServiceInternalMsg("predicates not supported")))
}

type pagedSnapshotKV struct {
	kv.MetaKv
	keys    []string
	cursors []string
}

func (p *pagedSnapshotKV) WalkPrefixPage(ctx context.Context, prefix, after string, limit int, revision int64, fn func([]byte, []byte) error) (int64, bool, error) {
	p.cursors = append(p.cursors, after)
	for _, key := range p.keys {
		if key <= after || !strings.HasPrefix(key, prefix) {
			continue
		}
		if limit == 0 {
			return revision, true, nil
		}
		if err := fn([]byte(key), nil); err != nil {
			return revision, false, err
		}
		limit--
	}
	return revision, false, ctx.Err()
}

func TestCatalog_WalkSnapshotPayloads_ResumeAfterTimeout(t *testing.T) {
	paramtable.Init()
	keys := []string{
		buildSnapshotPayloadKey(1, 1), buildSnapshotPayloadKey(1, 8),
		buildSnapshotPayloadKey(1, 80), buildSnapshotPayloadKey(1, 9), buildSnapshotPayloadKey(10, 1), buildSnapshotPayloadKey(2, 1),
	}
	paged := &pagedSnapshotKV{keys: keys}
	prefixOnly := &fakeSnapshotPayloadKV{onWalk: func(ctx context.Context, prefix string, _ int, visit func([]byte, []byte) error) error {
		for _, key := range keys {
			if strings.HasPrefix(key, prefix) {
				if err := visit([]byte("root/"+key), nil); err != nil {
					return err
				}
			}
		}
		return ctx.Err()
	}}
	for _, backend := range []kv.MetaKv{paged, prefixOnly} {
		catalog := NewCatalog(backend, "root")
		catalog.paginationSize = 2
		var seen []string
		interrupt := true
		visit := func(coll, id int64, _ []byte) error {
			if interrupt && id == 80 {
				return context.DeadlineExceeded
			}
			seen = append(seen, buildSnapshotPayloadKey(coll, id))
			return nil
		}
		last, err := catalog.WalkSnapshotPayloads(t.Context(), "", visit)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, keys[1], last)
		interrupt = false
		last, err = catalog.WalkSnapshotPayloads(t.Context(), last, visit)
		require.NoError(t, err)
		require.Equal(t, keys[len(keys)-1], last)
		require.Equal(t, keys, seen)
	}
	require.Equal(t, []string{"", keys[1], keys[1], keys[3]}, paged.cursors)
}

func TestCatalog_ReplaceSnapshotCAS(t *testing.T) {
	ctx := t.Context()
	legacy := &datapb.SnapshotInfo{CollectionId: 100, Id: 1, Name: "cut", State: datapb.SnapshotState_SnapshotStateCommitted}
	retiring := &datapb.SnapshotInfo{CollectionId: 100, Id: 1, Name: "cut", State: datapb.SnapshotState_SnapshotStateDeleting}
	pending := &datapb.SnapshotInfo{CollectionId: 100, Id: 2, Name: "cut", State: datapb.SnapshotState_SnapshotStatePending}
	committed := &datapb.SnapshotInfo{CollectionId: 100, Id: 2, Name: "cut", State: datapb.SnapshotState_SnapshotStateCommitted, Replicable: true}
	encode := func(info *datapb.SnapshotInfo) string {
		value, err := marshalSnapshotInfo(info)
		require.NoError(t, err)
		return string(value)
	}
	oldKey, key := buildSnapshotKey(100, 1), buildSnapshotKey(100, 2)
	for _, inline := range []bool{false, true} {
		expected := pending
		condition := predicates.ValueEqual(key, encode(pending))
		var payload []byte
		saves := map[string]string{oldKey: encode(retiring), key: encode(committed)}
		if inline {
			expected = nil
			payload = []byte("data")
			condition = predicates.KeyNotExist(key)
			saves[buildSnapshotPayloadKey(100, 2)] = string(payload)
		}
		calls := 0
		cat := NewCatalog(&fakeSnapshotPayloadKV{onMulti: func(ctx context.Context, got map[string]string, removes []string, preds ...predicates.Predicate) error {
			calls++
			require.Equal(t, saves, got)
			require.Empty(t, removes)
			require.Equal(t, []predicates.Predicate{predicates.ValueEqual(oldKey, encode(legacy)), condition}, preds)
			return nil
		}}, "")
		require.NoError(t, cat.ReplaceSnapshotCAS(ctx, legacy, retiring, expected, committed, payload))
		require.Equal(t, 1, calls)
	}

	backend := newMemoryMetaKV()
	catalog := NewCatalog(backend, "")
	legacy.PinIds = []int64{11, 12}
	legacy.PinExpireAtMs = map[int64]int64{11: 10, 12: 20}
	// An earlier generic catalog may have serialized map entries in reverse order.
	part := &datapb.SnapshotInfo{PinExpireAtMs: map[int64]int64{12: 20}}
	first := encode(part)
	part.PinExpireAtMs = map[int64]int64{11: 10}
	wire := first + encode(part) + encode(&datapb.SnapshotInfo{Id: 1, CollectionId: 100, Name: "cut", State: legacy.State, PinIds: legacy.PinIds})
	require.NoError(t, backend.Save(ctx, oldKey, wire))
	actual, err := catalog.snapshotCompareBytes(ctx, legacy)
	require.NoError(t, err)
	require.Equal(t, wire, string(actual))
	legacy.PinExpireAtMs[11]++
	require.True(t, errors.Is(catalog.ReplaceSnapshotCAS(ctx, legacy, retiring, pending, committed, nil), predicates.ErrNotMet))
	legacy.PinExpireAtMs[11]--
	require.True(t, errors.Is(catalog.ReplaceSnapshotCAS(ctx, legacy, retiring, pending, committed, nil), predicates.ErrNotMet))
	require.NoError(t, catalog.SaveSnapshot(ctx, pending))
	require.NoError(t, catalog.ReplaceSnapshotCAS(ctx, legacy, retiring, pending, committed, nil))
	for k, v := range map[string]string{key: encode(committed), oldKey: encode(retiring)} {
		value, err := backend.Load(ctx, k)
		require.NoError(t, err)
		require.Equal(t, v, value)
	}
}

// memoryMetaKV is an in-memory MetaKv for catalog tests.
type memoryMetaKV struct {
	memkv.MemoryKV
}

var _ kv.MetaKv = (*memoryMetaKV)(nil)

func newMemoryMetaKV() *memoryMetaKV {
	return &memoryMetaKV{MemoryKV: *memkv.NewMemoryKV()}
}

func (m *memoryMetaKV) WalkWithPrefix(ctx context.Context, prefix string, paginationSize int, fn func([]byte, []byte) error) error {
	keys, values, err := m.LoadWithPrefix(ctx, prefix)
	if err != nil {
		return err
	}
	for i, key := range keys {
		if err := fn([]byte(key), []byte(values[i])); err != nil {
			return err
		}
	}
	return nil
}

func (m *memoryMetaKV) GetPath(key string) string {
	return key
}

func (m *memoryMetaKV) CompareVersionAndSwap(context.Context, string, int64, string) (bool, error) {
	panic("unexpected CompareVersionAndSwap")
}
