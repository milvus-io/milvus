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
	"fmt"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/util/ddlrequest"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// SnapshotPayloadPrefix is the directory of the payloads of small DataCoord
// snapshots, stored beside their SnapshotType records.
const SnapshotPayloadPrefix = "datacoord-meta/snapshot-payload"

func buildSnapshotKey(collectionID, snapshotID int64) string {
	return fmt.Sprintf("%s/%d/%d", metastore.SnapshotType.Root(), collectionID, snapshotID)
}

func buildSnapshotPayloadKey(collectionID, snapshotID int64) string {
	return fmt.Sprintf("%s/%d/%d", SnapshotPayloadPrefix, collectionID, snapshotID)
}

const (
	snapshotPayloadWalkTargetPageBytes = 4 * 1024 * 1024
	snapshotPayloadHardMaxBytes        = 1024 * 1024 // Fixed 1 MiB ceiling matching hybridSnapshotStore.
	snapshotPayloadWalkPageSize        = snapshotPayloadWalkTargetPageBytes / snapshotPayloadHardMaxBytes
)

// MemoryKV and RocksDB report unsupported transaction predicates this way.
func isPredicatesUnsupported(err error) bool {
	return errors.Is(err, merr.ErrServiceUnavailable) && strings.Contains(err.Error(), "predicates not supported")
}

func (kc *Catalog) checkSnapshotKV() error {
	if kc == nil || kc.MetaKv == nil {
		return merr.WrapErrServiceNotReady(paramtable.GetRole(), paramtable.GetNodeID(), "catalog metaKV is not initialized")
	}
	return nil
}

// SnapshotPayloadKeyBytes accounts for KeyNotExist(info) and both puts,
// including the backend namespace on all three keys.
func (kc *Catalog) SnapshotPayloadKeyBytes(collectionID, snapshotID int64) int {
	if kc == nil {
		return 0
	}
	info := util.GetPath(kc.metaRootpath, buildSnapshotKey(collectionID, snapshotID))
	payload := util.GetPath(kc.metaRootpath, buildSnapshotPayloadKey(collectionID, snapshotID))
	return 2*len(info) + len(payload)
}

func marshalSnapshotInfo(snapshot *datapb.SnapshotInfo) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(snapshot)
}

// Old object snapshots could be saved by the generic protobuf catalog,
// whose map order was unspecified. Compare the exact wire value after
// checking semantic equality, so existing multi-pin records remain writable.
func (kc *Catalog) snapshotCompareBytes(ctx context.Context, expected *datapb.SnapshotInfo) ([]byte, error) {
	if expected.GetStorageMode() != datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage || len(expected.GetPinExpireAtMs()) < 2 {
		return marshalSnapshotInfo(expected)
	}
	key := buildSnapshotKey(expected.GetCollectionId(), expected.GetId())
	raw, err := kc.MetaKv.Load(ctx, key)
	if err != nil {
		return nil, err
	}
	var current datapb.SnapshotInfo
	if err := proto.Unmarshal([]byte(raw), &current); err != nil {
		return nil, err
	}
	if !proto.Equal(&current, expected) {
		return nil, errors.Mark(merr.WrapErrIoFailedReason("snapshot changed concurrently", key), predicates.ErrNotMet)
	}
	return []byte(raw), nil
}

func (kc *Catalog) SaveSnapshot(ctx context.Context, snapshot *datapb.SnapshotInfo) error {
	if err := kc.checkSnapshotKV(); err != nil {
		return err
	}
	key := buildSnapshotKey(snapshot.GetCollectionId(), snapshot.GetId())
	value, err := marshalSnapshotInfo(snapshot)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, key, string(value))
}

func (kc *Catalog) SaveSnapshotIfNotExists(ctx context.Context, snapshot *datapb.SnapshotInfo) error {
	if kc == nil || kc.MetaKv == nil {
		return kc.SaveSnapshot(ctx, snapshot)
	}
	key := buildSnapshotKey(snapshot.GetCollectionId(), snapshot.GetId())
	value, err := marshalSnapshotInfo(snapshot)
	if err != nil {
		return err
	}
	err = kc.MetaKv.MultiSaveAndRemove(
		ctx,
		map[string]string{key: string(value)},
		nil,
		predicates.KeyNotExist(key),
	)
	if isPredicatesUnsupported(err) {
		// Embedded/single-process KV backends (RocksDB, MemoryKV) do not support
		// transaction predicates; fall back to check-then-save while still
		// refusing to overwrite an existing snapshot record.
		if _, exists, loadErr := kc.LoadSnapshot(ctx, snapshot.GetCollectionId(), snapshot.GetId()); loadErr != nil {
			return loadErr
		} else if exists {
			return errors.Mark(merr.WrapErrIoFailedReason("snapshot key %s already exists", key), predicates.ErrNotMet)
		}
		return kc.SaveSnapshot(ctx, snapshot)
	}
	return err
}

func (kc *Catalog) DropSnapshot(ctx context.Context, collectionID int64, snapshotID int64) error {
	if err := kc.checkSnapshotKV(); err != nil {
		return err
	}
	key := buildSnapshotKey(collectionID, snapshotID)
	return kc.MetaKv.Remove(ctx, key)
}

func (kc *Catalog) DropSnapshotCAS(ctx context.Context, expected *datapb.SnapshotInfo) error {
	if kc == nil || kc.MetaKv == nil {
		return kc.DropSnapshot(ctx, expected.GetCollectionId(), expected.GetId())
	}
	key := buildSnapshotKey(expected.GetCollectionId(), expected.GetId())
	expectedBytes, err := kc.snapshotCompareBytes(ctx, expected)
	if err != nil {
		return err
	}
	err = kc.MetaKv.MultiSaveAndRemove(
		ctx,
		nil,
		[]string{key},
		predicates.ValueEqual(key, string(expectedBytes)),
	)
	if isPredicatesUnsupported(err) {
		current, exists, loadErr := kc.LoadSnapshot(ctx, expected.GetCollectionId(), expected.GetId())
		if loadErr != nil {
			return loadErr
		}
		if !exists || !proto.Equal(current, expected) {
			return errors.Mark(merr.WrapErrIoFailedReason("snapshot key %s changed concurrently", key), predicates.ErrNotMet)
		}
		return kc.DropSnapshot(ctx, expected.GetCollectionId(), expected.GetId())
	}
	return err
}

func (kc *Catalog) LoadSnapshot(ctx context.Context, collectionID int64, snapshotID int64) (*datapb.SnapshotInfo, bool, error) {
	if err := kc.checkSnapshotKV(); err != nil {
		return nil, false, err
	}
	key := buildSnapshotKey(collectionID, snapshotID)
	value, err := kc.MetaKv.Load(ctx, key)
	if err != nil {
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	snapshot := &datapb.SnapshotInfo{}
	if err := proto.Unmarshal([]byte(value), snapshot); err != nil {
		return nil, false, err
	}
	return snapshot, true, nil
}

func (kc *Catalog) SaveSnapshotWithPayload(ctx context.Context, snapshot *datapb.SnapshotInfo, payload []byte) error {
	if err := kc.checkSnapshotKV(); err != nil {
		return err
	}
	infoKey := buildSnapshotKey(snapshot.GetCollectionId(), snapshot.GetId())
	payloadKey := buildSnapshotPayloadKey(snapshot.GetCollectionId(), snapshot.GetId())
	infoBytes, err := marshalSnapshotInfo(snapshot)
	if err != nil {
		return err
	}
	return kc.MetaKv.MultiSaveAndRemove(
		ctx,
		map[string]string{
			infoKey:    string(infoBytes),
			payloadKey: string(payload),
		},
		nil,
		predicates.KeyNotExist(infoKey),
	)
}

func (kc *Catalog) SaveSnapshotCAS(ctx context.Context, expected, updated *datapb.SnapshotInfo) error {
	if kc == nil || kc.MetaKv == nil {
		return kc.SaveSnapshot(ctx, updated)
	}
	infoKey := buildSnapshotKey(updated.GetCollectionId(), updated.GetId())
	expectedBytes, err := kc.snapshotCompareBytes(ctx, expected)
	if err != nil {
		return err
	}
	updatedBytes, err := marshalSnapshotInfo(updated)
	if err != nil {
		return err
	}
	saves := map[string]string{infoKey: string(updatedBytes)}
	expectedInfo := predicates.ValueEqual(infoKey, string(expectedBytes))
	if w := ddlrequest.PendingWrite(ctx); w != nil {
		// Legacy catalog writes may encode map entries in any order. Use
		// the original bytes for the predicate after comparing the model.
		if expected.GetStorageMode() != datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV {
			raw, err := kc.MetaKv.Load(ctx, infoKey)
			if err != nil {
				return err
			}
			stored := &datapb.SnapshotInfo{}
			if err := proto.Unmarshal([]byte(raw), stored); err != nil {
				return merr.Wrap(err, "decode legacy snapshot for pin")
			}
			if !proto.Equal(stored, expected) {
				err := errors.Mark(merr.WrapErrIoFailedReason("snapshot key %s changed concurrently", infoKey), predicates.ErrNotMet)
				return w.Confirm(ctx, kc.MetaKv, err)
			}
			expectedInfo = predicates.ValueEqual(infoKey, raw)
		}
		// A keyed write cannot fall back to two separate saves.
		saves[w.Key] = w.Value
		return w.Confirm(ctx, kc.MetaKv, kc.MetaKv.MultiSaveAndRemove(ctx, saves, nil, expectedInfo, w.Guard))
	}
	err = kc.MetaKv.MultiSaveAndRemove(ctx, saves, nil, expectedInfo)
	if isPredicatesUnsupported(err) {
		current, exists, loadErr := kc.LoadSnapshot(ctx, expected.GetCollectionId(), expected.GetId())
		if loadErr != nil {
			return loadErr
		}
		if !exists || !proto.Equal(current, expected) {
			return errors.Mark(merr.WrapErrIoFailedReason("snapshot key %s changed concurrently", infoKey), predicates.ErrNotMet)
		}
		return kc.SaveSnapshot(ctx, updated)
	}
	return err
}

func (kc *Catalog) LoadSnapshotPayload(ctx context.Context, collectionID int64, snapshotID int64) ([]byte, bool, error) {
	if err := kc.checkSnapshotKV(); err != nil {
		return nil, false, err
	}
	key := buildSnapshotPayloadKey(collectionID, snapshotID)
	value, err := kc.MetaKv.Load(ctx, key)
	if err != nil {
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return []byte(value), true, nil
}

// WalkSnapshotPayloads returns the last successfully visited relative key,
// including on timeout. Each page may read the latest revision: orphan cleanup
// always rechecks ownership and never depends on a historical revision.
func (kc *Catalog) WalkSnapshotPayloads(ctx context.Context, after string, fn func(collectionID, snapshotID int64, value []byte) error) (string, error) {
	if err := kc.checkSnapshotKV(); err != nil {
		return after, err
	}
	prefix := SnapshotPayloadPrefix + "/"
	// Bound historical reads independently of the current write threshold.
	pageSize := snapshotPayloadWalkPageSize
	if kc.paginationSize > 0 {
		pageSize = min(pageSize, kc.paginationSize)
	}
	last := after
	visit := func(key, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// WalkPrefixPage supplies relative keys, while WalkWithPrefix may
		// include the backend root. The two numeric IDs cannot contain prefix.
		raw := string(key)
		start := strings.LastIndex(raw, prefix)
		if start < 0 {
			return nil
		}
		relative := raw[start:]
		if relative <= after {
			return nil
		}
		coll, snap, _ := strings.Cut(relative[len(prefix):], "/")
		collectionID, collErr := strconv.ParseInt(coll, 10, 64)
		snapshotID, snapErr := strconv.ParseInt(snap, 10, 64)
		if collErr == nil && snapErr == nil {
			if err := fn(collectionID, snapshotID, value); err != nil {
				return err
			}
		}
		last = relative
		return nil
	}
	if scanner, ok := kc.MetaKv.(pageScanner); ok {
		for {
			previous := last
			_, more, err := scanner.WalkPrefixPage(ctx, prefix, last, pageSize, 0, visit)
			if err != nil || !more {
				return last, err
			}
			if last == previous {
				return last, merr.WrapErrServiceInternalMsg("snapshot payload scan did not advance")
			}
		}
	}
	// Prefix-only stores (including TiKV) cannot seek. On resume, scan
	// descendants of the cursor, then the later sibling prefixes at each
	// depth. For example, after 1/8 visit 1/8*, 1/9*, 10* ... 19*, 2* ... 9*.
	// '/' sorts immediately before '0' in the decimal collection/ID layout.
	walk := func(start string) error {
		return kc.MetaKv.WalkWithPrefix(ctx, start, pageSize, visit)
	}
	if after == "" {
		err := walk(prefix)
		return last, err
	}
	if err := walk(after); err != nil {
		return last, err
	}
	for i := len(after) - 1; i >= len(prefix); i-- {
		for next := max(after[i]+1, byte('0')); next <= '9'; next++ {
			if err := walk(after[:i] + string(next)); err != nil {
				return last, err
			}
		}
	}
	return last, nil
}

func (kc *Catalog) DropSnapshotWithPayloadCAS(ctx context.Context, expected *datapb.SnapshotInfo) error {
	if err := kc.checkSnapshotKV(); err != nil {
		return err
	}
	infoKey := buildSnapshotKey(expected.GetCollectionId(), expected.GetId())
	payloadKey := buildSnapshotPayloadKey(expected.GetCollectionId(), expected.GetId())
	expectedBytes, err := kc.snapshotCompareBytes(ctx, expected)
	if err != nil {
		return err
	}
	return kc.MetaKv.MultiSaveAndRemove(
		ctx,
		nil,
		[]string{infoKey, payloadKey},
		predicates.ValueEqual(infoKey, string(expectedBytes)),
	)
}

func (kc *Catalog) DropSnapshotWithPayload(ctx context.Context, collectionID int64, snapshotID int64) error {
	if err := kc.checkSnapshotKV(); err != nil {
		return err
	}
	return kc.MetaKv.MultiRemove(ctx, []string{
		buildSnapshotKey(collectionID, snapshotID),
		buildSnapshotPayloadKey(collectionID, snapshotID),
	})
}

func (kc *Catalog) DropSnapshotPayload(ctx context.Context, collectionID int64, snapshotID int64) error {
	if err := kc.checkSnapshotKV(); err != nil {
		return err
	}
	return kc.MetaKv.Remove(ctx, buildSnapshotPayloadKey(collectionID, snapshotID))
}

// ReplaceSnapshotCAS commits a replicated generation and retires its local
// predecessor in the same transaction. The new generation is either absent
// (inline payload) or the exact PENDING record that authorized the S3 writes.
func (kc *Catalog) ReplaceSnapshotCAS(ctx context.Context, legacy, retiring, pending, committed *datapb.SnapshotInfo, payload []byte) error {
	if err := kc.checkSnapshotKV(); err != nil {
		return err
	}
	oldKey := buildSnapshotKey(legacy.GetCollectionId(), legacy.GetId())
	key := buildSnapshotKey(committed.GetCollectionId(), committed.GetId())
	oldBytes, err := kc.snapshotCompareBytes(ctx, legacy)
	if err != nil {
		return err
	}
	retiredBytes, err := marshalSnapshotInfo(retiring)
	if err != nil {
		return err
	}
	value, err := marshalSnapshotInfo(committed)
	if err != nil {
		return err
	}
	saves := map[string]string{oldKey: string(retiredBytes), key: string(value)}
	condition := predicates.KeyNotExist(key)
	if pending == nil {
		saves[buildSnapshotPayloadKey(committed.GetCollectionId(), committed.GetId())] = string(payload)
	} else {
		expected, err := marshalSnapshotInfo(pending)
		if err != nil {
			return err
		}
		condition = predicates.ValueEqual(key, string(expected))
	}
	err = kc.MetaKv.MultiSaveAndRemove(ctx, saves, nil, predicates.ValueEqual(oldKey, string(oldBytes)), condition)
	if !isPredicatesUnsupported(err) {
		return err
	}

	// Embedded backends serialize both generations in SnapshotMeta. Validate
	// the same preconditions before the single atomic batch, as in SaveSnapshotCAS.
	old, _, err := kc.LoadSnapshot(ctx, legacy.GetCollectionId(), legacy.GetId())
	if err != nil {
		return err
	}
	current, _, err := kc.LoadSnapshot(ctx, committed.GetCollectionId(), committed.GetId())
	if err != nil {
		return err
	}
	if !proto.Equal(old, legacy) || !proto.Equal(current, pending) {
		return errors.Mark(merr.WrapErrIoFailedReason("snapshot changed during replacement"), predicates.ErrNotMet)
	}
	return kc.MetaKv.MultiSave(ctx, saves)
}
