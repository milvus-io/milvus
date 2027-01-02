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

package binlog

import (
	"context"
	"io"
	"strings"

	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// DeleteMerger incrementally decodes deletes into an owned PK -> max timestamp
// map, without depending on an insert reader or a collection schema. It is not
// concurrent. A batch consumer can drain the map when the budget is reached;
// without a consumer, all deletes must fit within the budget.
type DeleteMerger struct {
	cm            storage.ChunkManager
	cfg           *indexpb.StorageConfig
	options       []storage.RwOption
	pkType        schemapb.DataType
	retryAttempts uint
	budget        int64
	used          int64
	data          map[any]typeutil.Timestamp
	loadedPaths   map[string]bool // shared paths already folded into every bitmap
	// A batch consumer runs synchronously while the decoder still owns its
	// current record. It must finish before decoding resumes and may not retain
	// the map. fixed accounts for path inventory retained across batches.
	consume func(map[any]typeutil.Timestamp) error
	fixed   int64
}

func NewDeleteMerger(cm storage.ChunkManager, cfg *indexpb.StorageConfig, pkType schemapb.DataType,
	retryAttempts uint, budget int64, options ...storage.RwOption,
) (*DeleteMerger, error) {
	if budget <= 0 {
		return nil, merr.Wrapf(merr.ErrServiceResourceInsufficient, "snapshot delete-map budget must be positive")
	}
	if pkType != schemapb.DataType_Int64 && pkType != schemapb.DataType_VarChar {
		return nil, merr.WrapErrDataIntegrityMsg("unsupported primary key type %s in deltalog", pkType.String())
	}
	m := &DeleteMerger{
		cm: cm, cfg: cfg, pkType: pkType, retryAttempts: retryAttempts, options: options,
		budget: budget, data: make(map[any]typeutil.Timestamp),
	}
	return m, nil
}

// loadSnapshotL0Deletes folds each bounded batch through consume and returns
// the emptied scratch merger for segment-local deletes. The retained shared
// path inventory prevents reopening objects already folded into every bitmap.
func loadSnapshotL0Deletes(ctx context.Context, cm storage.ChunkManager, schema *schemapb.CollectionSchema,
	cfg *indexpb.StorageConfig, source *internalpb.SnapshotImportL0Source, start, end uint64, budget int64,
	consume func(map[any]typeutil.Timestamp) error, validate func(string) error, options ...storage.RwOption,
) (*DeleteMerger, error) {
	if consume == nil {
		return nil, merr.WrapErrServiceInternalMsg("snapshot L0 loading requires a batch consumer")
	}
	if budget <= 0 {
		return nil, merr.Wrapf(merr.ErrServiceResourceInsufficient, "snapshot delete-map budget must be positive")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	pkField, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, err
	}
	merger, err := NewDeleteMerger(cm, cfg, pkField.GetDataType(),
		paramtable.Get().CommonCfg.StorageReadRetryAttempts.GetAsUint(), budget, options...)
	if err != nil {
		return nil, err
	}
	merger.consume = consume
	paths := make(map[string]bool)
	load := func(inventory []string, explicit bool) error {
		var unique []string
		for _, path := range inventory {
			if validate != nil {
				if err := validate(path); err != nil {
					return err
				}
				// Check storage identity before stripping the URI. URI/key aliases
				// must share one decoder and one download.
				path = snapshotstorage.NormalizeSnapshotObjectPath(path)
			}
			if previous, ok := paths[path]; ok {
				if previous != explicit {
					return merr.WrapErrDataIntegrityMsg("snapshot delete path has conflicting decoder contracts")
				}
				continue
			}
			// Retained path strings/map entries share the SAME reservation as PKs.
			// A second independent path budget would undercount task memory.
			charge := int64(len(path)) + 64
			if charge > budget-merger.used {
				if err := merger.flush(); err != nil {
					return err
				}
			}
			if charge > budget-merger.used {
				return merr.Wrapf(merr.ErrServiceResourceInsufficient, "snapshot L0 path inventory exceeds shared delete budget")
			}
			merger.used += charge
			merger.fixed += charge
			paths[path] = explicit
			unique = append(unique, path)
		}
		_, err := merger.Merge(ctx, unique, start, end, explicit)
		return err
	}
	// The historical field name describes the persisted explicit list. Its
	// entries can use either encoding, even in a plan recovered after restart.
	if err := load(source.GetLegacyL0Deltalogs(), true); err != nil {
		return nil, err
	}
	// Resolve each exact manifest only once in this task execution. Do not
	// rewrite the persisted inventory or copy decoded deletes into each reader.
	// Consume one manifest at a time instead of retaining all expanded lists.
	manifests := make(map[string]struct{})
	for _, manifest := range source.GetManifestL0Paths() {
		base, version, err := packed.UnmarshalManifestPath(manifest)
		if err != nil || base == "" || version == packed.ManifestLatest {
			return nil, merr.WrapErrServiceInternalMsg("snapshot L0 requires an exact manifest")
		}
		if validate != nil {
			if err := validate(base); err != nil {
				return nil, err
			}
			manifest = packed.MarshalManifestPath(snapshotstorage.NormalizeSnapshotObjectPath(base), version)
		}
		if _, seen := manifests[manifest]; seen {
			continue
		}
		manifests[manifest] = struct{}{}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		inventory, err := packed.GetDeltaLogPathsFromManifest(manifest, cfg)
		if err != nil {
			return nil, merr.Wrap(err, "failed to resolve snapshot L0 manifest")
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := load(inventory, false); err != nil {
			return nil, err
		}
	}
	if err := merger.flush(); err != nil {
		return nil, err
	}
	merger.loadedPaths = paths
	return merger, nil
}

func (m *DeleteMerger) flush() error {
	if len(m.data) == 0 {
		return nil
	}
	if err := m.consume(m.data); err != nil {
		return err
	}
	// Reuse the allocation: old batches must not accumulate awaiting a GC.
	clear(m.data)
	m.used = m.fixed
	return nil
}

// Merge applies the inclusive timestamp window before max aggregation. The
// returned map is borrowed and must not be mutated by callers. Further merges
// update that same map; discard the merger on error, never publish a partial
// result. Paths already folded into all bitmaps are skipped during local merges.
func (m *DeleteMerger) Merge(ctx context.Context, paths []string, start, end uint64, explicit bool) (map[any]typeutil.Timestamp, error) {
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if contract, loaded := m.loadedPaths[path]; loaded {
			if contract != explicit {
				return nil, merr.WrapErrDataIntegrityMsg("snapshot delete path has conflicting decoder contracts")
			}
			// A manifest may also reference an already loaded L0 object.
			continue
		}
		if err := m.mergeFile(ctx, path, start, end, explicit); err != nil {
			return nil, err
		}
	}
	return m.data, nil
}

func (m *DeleteMerger) openDelta(ctx context.Context, path string, explicit bool) (storage.RecordReader, error) {
	options := []storage.RwOption{storage.WithStorageConfig(m.cfg)}
	options = append(options, m.options...)
	if !explicit {
		return storage.NewDeltalogReader(ctx, m.pkType, []string{path}, append(options, storage.WithVersion(storage.StorageV3))...)
	}
	options = append(options,
		storage.WithDeltalogReadAt(func(ctx context.Context, key string, off, length int64) ([]byte, error) {
			return readBinlogWithRetry(ctx, key, m.retryAttempts, func() ([]byte, error) {
				return m.cm.ReadAt(ctx, key, off, length)
			})
		}),
		storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
			return multiReadWithRetry(ctx, m.cm, m.retryAttempts, paths)
		}))
	return storage.NewL0DeltalogReader(ctx, m.pkType, path, options...)
}

func (m *DeleteMerger) mergeFile(ctx context.Context, path string, start, end uint64, explicit bool) (err error) {
	delta, err := m.openDelta(ctx, path, explicit)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := delta.Close(); err == nil {
			err = closeErr
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		record, err := delta.Next()
		if err == io.EOF {
			return ctx.Err()
		}
		if err != nil {
			return err
		}
		// Arrow buffers belong to delta until Next/Close. Every retained
		// string key must be owned; timestamps and integer keys are values.
		timestamps, ok := record.Column(common.TimeStampField).(*array.Int64)
		if !ok || timestamps.Len() != record.Len() || timestamps.NullN() != 0 {
			return merr.WrapErrDataIntegrityMsg("invalid snapshot deltalog timestamp column")
		}
		ints, intPK := record.Column(0).(*array.Int64)
		strs, strPK := record.Column(0).(*array.String)
		if (m.pkType != schemapb.DataType_Int64 || !intPK || ints.Len() != record.Len() || ints.NullN() != 0) &&
			(m.pkType != schemapb.DataType_VarChar || !strPK || strs.Len() != record.Len() || strs.NullN() != 0) {
			return merr.WrapErrDataIntegrityMsg("invalid snapshot deltalog primary key column")
		}
		for i := 0; i < record.Len(); i++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			ts := uint64(timestamps.Value(i))
			if ts < start || ts > end {
				continue
			}
			var pk any
			if m.pkType == schemapb.DataType_Int64 {
				pk = ints.Value(i)
			} else {
				pk = strs.Value(i)
			}
			if err := m.merge(pk, ts); err != nil {
				return err
			}
		}
	}
}

func (m *DeleteMerger) merge(pk any, ts uint64) error {
	if previous, ok := m.data[pk]; ok {
		if ts > previous {
			// Go map assignment can replace an equal string key as well as
			// its value. Do not replace our owned key with an Arrow view.
			if str, ok := pk.(string); ok {
				pk = strings.Clone(str)
			}
			m.data[pk] = ts
		}
		return nil
	}
	// Conservative per-entry accounting includes key/interface, timestamp,
	// bucket slack and map growth. This is an accounting bound, not an RSS cap
	// for the Arrow reader or the Go allocator.
	charge := int64(128)
	if str, ok := pk.(string); ok {
		charge += int64(len(str))
	}
	if charge > m.budget-m.used && m.consume != nil {
		if err := m.flush(); err != nil {
			return err
		}
	}
	if charge > m.budget-m.used {
		return merr.Wrapf(merr.ErrServiceResourceInsufficient,
			"snapshot delete map exceeds its %d byte budget (accounted=%d, next key=%d); increase dataNode.import.readDeleteBufferSizeInMB and ensure sufficient dataNode.import.memoryLimitPercentage allowance",
			m.budget, m.used, charge)
	}
	if str, ok := pk.(string); ok {
		pk = strings.Clone(str)
	}
	m.used += charge
	m.data[pk] = ts
	return nil
}
