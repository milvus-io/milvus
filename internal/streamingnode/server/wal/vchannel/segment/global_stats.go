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

package segment

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// errBM25SourceMissing identifies an absent input to final flush, preserving the storage error.
var errBM25SourceMissing = errors.New("final flush BM25 source missing")

// A recovered VChannel can be ahead of a still-closing assignment. Resolve
// both replayed and new segments at creation, before their first buffer.
func globalBM25Fields(schema *schemapb.CollectionSchema, starts []*streamingpb.GlobalStatsStart, created uint64) []int64 {
	var fields []int64
	for _, start := range starts {
		if created >= start.StartTimeTick && start.Format == model.GlobalStatsFormatMap && typeutil.GetField(schema, start.FieldId) != nil {
			fields = append(fields, start.FieldId)
		}
	}
	return fields
}

func (s *SegmentView) prepareGlobalStats(ctx context.Context, meta *streamingpb.SegmentAssignmentMeta) ([]*datapb.GlobalStatsDelta, error) {
	if s.packWriter == nil {
		return nil, nil
	}
	s.mu.Lock()
	fields, stats := s.globalBM25Fields, s.bm25Stats
	s.mu.Unlock()
	if len(fields) == 0 {
		return nil, nil
	}
	globals, err := s.packWriter.FlushGlobalStats(ctx, meta, fields, stats)
	if errors.Is(err, merr.ErrDataIntegrity) || errors.Is(err, packed.ErrLoonPermanent) {
		return nil, retry.Unrecoverable(err)
	}
	return globals, err
}

func (w *growingBulkPackWriter) bm25FragmentPaths(meta *streamingpb.SegmentAssignmentMeta) (map[int64][]string, error) {
	var logs []*datapb.FieldBinlog
	for _, batch := range meta.GetPersistedStorage().GetBinlogs() {
		logs = append(logs, batch.GetBm25Binlog()...)
	}
	return packed.NewStatsResolver(meta.GetPersistedStorage().GetManifestPath(), w.storageConfig).
		WithBM25Logs(logs).BM25StatsFragmentPaths(meta.GetCollectionId(), meta.GetPartitionId(), meta.GetSegmentId())
}

func (w *growingBulkPackWriter) loadBM25Stats(ctx context.Context, meta *streamingpb.SegmentAssignmentMeta, fields []int64) (map[int64]*storage.BM25Stats, error) {
	paths, err := w.bm25FragmentPaths(meta)
	if err != nil {
		if errors.Is(err, packed.ErrLoonPermanent) || errors.Is(err, packed.ErrLoonTransient) {
			if path, pathErr := packed.ManifestFilePath(meta.GetPersistedStorage().GetManifestPath()); pathErr == nil {
				err = w.finalBM25ReadError(ctx, path, meta.GetStorageVersion(), err)
			}
		}
		return nil, err
	}
	selected := make(map[int64][]string, len(fields))
	for _, field := range fields {
		selected[field] = paths[field]
	}
	stats, failed, err := w.readBM25Fragments(ctx, meta, selected)
	if err != nil && failed != "" {
		return nil, w.finalBM25ReadError(ctx, failed, meta.GetStorageVersion(), err)
	}
	return stats, err
}

// On a storage read failure, return the exact input object that failed.
func (w *growingBulkPackWriter) readBM25Fragments(ctx context.Context, meta *streamingpb.SegmentAssignmentMeta, paths map[int64][]string) (map[int64]*storage.BM25Stats, string, error) {
	result := make(map[int64]*storage.BM25Stats, len(paths))
	for fieldID, fragments := range paths {
		combined := storage.NewBM25Stats()
		for _, p := range fragments {
			if err := ctx.Err(); err != nil {
				return nil, "", err
			}
			var data []byte
			var err error
			if meta.GetStorageVersion() == storage.StorageV3 {
				data, err = packed.ReadFile(w.storageConfig, p)
			} else {
				data, err = w.chunkManager.Read(ctx, p)
			}
			if err != nil {
				return nil, p, storage.ToMilvusIoError(p, err)
			}
			fragment, err := storage.DecodeBM25StatsMap(data)
			if err != nil {
				return nil, "", retry.Unrecoverable(merr.Wrapf(err, "recover BM25 stats %s", p))
			}
			if err := combined.ValidateAppend(fragment); err != nil {
				return nil, "", retry.Unrecoverable(err)
			}
			combined.Merge(fragment)
		}
		result[fieldID] = combined
	}
	return result, "", nil
}

func validateFullBM25Stats(fields []int64, stats map[int64]*storage.BM25Stats, rows uint64) error {
	if rows == 0 && len(stats) == 0 {
		return nil
	}
	for _, fieldID := range fields {
		if stats[fieldID] == nil || stats[fieldID].NumRow() < 0 || uint64(stats[fieldID].NumRow()) != rows {
			return retry.Unrecoverable(merr.WrapErrDataIntegrityMsg("incomplete BM25 contribution for field %d", fieldID))
		}
	}
	return nil
}

func (w *growingBulkPackWriter) finalBM25ReadError(ctx context.Context, path string, storageVersion int64, err error) error {
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return merr.Mark(err, errBM25SourceMissing)
	}
	// V3 FFI read errors can lose the not-found code. Confirm absence against the exact object.
	if storageVersion == storage.StorageV3 && w.chunkManager != nil && ctx.Err() == nil {
		exists, statErr := w.chunkManager.Exist(ctx, path)
		if statErr == nil && !exists || errors.Is(storage.ToMilvusIoError(path, statErr), merr.ErrIoKeyNotFound) {
			return merr.Mark(err, errBM25SourceMissing)
		}
	}
	return err
}

func (w *growingBulkPackWriter) FlushGlobalStats(ctx context.Context, meta *streamingpb.SegmentAssignmentMeta, fields []int64, stats map[int64]*storage.BM25Stats) ([]*datapb.GlobalStatsDelta, error) {
	rows := meta.GetStat().GetModifiedRows()
	if len(fields) == 0 || rows == 0 {
		return nil, nil
	}
	if meta.GetStorageVersion() == storage.StorageV3 && meta.GetPersistedStorage().GetManifestPath() == "" {
		return nil, retry.Unrecoverable(merr.WrapErrDataIntegrityMsg("final BM25 flush has no V3 manifest"))
	}
	// Empty final flushes after recovery have no in-memory aggregate.
	if stats == nil {
		var err error
		stats, err = w.loadBM25Stats(ctx, meta, fields)
		if err != nil {
			return nil, err
		}
	}
	if err := validateFullBM25Stats(fields, stats, rows); err != nil {
		return nil, err
	}
	deltas := make([]*datapb.GlobalStatsDelta, 0, len(fields))
	for _, fieldID := range fields {
		data := stats[fieldID].SerializeGlobalMap()
		logID, err := w.allocator.AllocOne()
		if err != nil {
			return nil, err
		}
		p := storage.GlobalBM25DiffPath(w.chunkManager.RootPath(), meta.GetCollectionId(), meta.GetVchannel(), fieldID, logID)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if meta.GetStorageVersion() == storage.StorageV3 {
			err = packed.WriteFile(w.storageConfig, p, data)
		} else {
			err = w.chunkManager.Write(ctx, p, data)
		}
		if err != nil {
			return nil, storage.ToMilvusIoError(p, err)
		}
		deltas = append(deltas, &datapb.GlobalStatsDelta{
			FieldId: fieldID,
			Format:  model.GlobalStatsFormatMap, FileIds: []int64{logID},
		})
	}
	return deltas, nil
}
