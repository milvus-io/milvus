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

package compaction

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// readFromSegment reads deltalogs from a segment, auto-detecting V1/V2 format.
func readFromSegment(
	ctx context.Context,
	pkType schemapb.DataType,
	segment *datapb.CompactionSegmentBinlogs,
	option ...storage.RwOption,
) ([]storage.PrimaryKey, []typeutil.Timestamp, error) {
	if segment.GetManifest() != "" {
		storageConfig := storage.GetStorageConfig(option...)
		paths, err := packed.GetDeltaLogPathsFromManifest(segment.GetManifest(), storageConfig)
		if err != nil {
			return nil, nil, err
		}
		if len(paths) == 0 {
			mlog.Info(ctx, "no delta log paths found in manifest")
			return []storage.PrimaryKey{}, []typeutil.Timestamp{}, nil
		}
		return readDeltalogsV2(ctx, pkType, paths, option...)
	}
	return readDeltalogsV1(ctx, pkType, segment.GetDeltalogs(), option...)
}

// readDeltalogsV1 reads deltalogs from V1 format (individual binlog files).
func readDeltalogsV1(
	ctx context.Context,
	pkType schemapb.DataType,
	deltalogs []*datapb.FieldBinlog,
	option ...storage.RwOption,
) ([]storage.PrimaryKey, []typeutil.Timestamp, error) {
	data := &storage.DeleteData{}
	if err := visitLegacyDeletes(ctx, pkType, deltalogs, false, 0, collectDeletes(data), option...); err != nil {
		return nil, nil, err
	}
	return data.Pks, data.Tss, nil
}

func collectDeletes(data *storage.DeleteData) func(*storage.DeleteBatch) error {
	return func(batch *storage.DeleteBatch) error {
		batch.AppendBatchTo(data)
		return nil
	}
}

func visitLegacyDeletes(
	ctx context.Context,
	pkType schemapb.DataType,
	deltalogs []*datapb.FieldBinlog,
	verifyMetadata bool,
	commitTS uint64,
	visit func(*storage.DeleteBatch) error,
	option ...storage.RwOption,
) error {
	for _, field := range deltalogs {
		for _, binlog := range field.GetBinlogs() {
			if err := ctx.Err(); err != nil {
				return err
			}
			reader, err := storage.NewDeltalogReader(ctx, pkType, []string{binlog.GetLogPath()}, option...)
			if err != nil {
				return err
			}
			// Legacy files may omit the count or either bound. Imported
			// DELETEs use commit time instead of the physical timestamps.
			expected := binlog.GetEntriesNum()
			checkCount := verifyMetadata && expected > 0
			from, to := binlog.GetTimestampFrom(), binlog.GetTimestampTo()
			checkTime := verifyMetadata && commitTS == 0 && (from != 0 || to != 0)
			var rows int64
			consume := visit
			if checkCount || checkTime {
				consume = func(batch *storage.DeleteBatch) error {
					if checkTime {
						for _, ts := range batch.Tss {
							if ts < from || (to != 0 && ts > to) {
								return merr.WrapErrDataIntegrityMsg("DELETE log %d timestamp %d outside [%d, %d]", binlog.GetLogID(), ts, from, to)
							}
						}
					}
					rows += int64(len(batch.Pks))
					return visit(batch)
				}
			}
			err = storage.VisitDeltalog(ctx, reader, pkType, consume)
			reader.Close()
			if err != nil {
				return err
			}
			if checkCount && rows != expected {
				return merr.WrapErrDataIntegrityMsg("DELETE log %d has %d rows, expected %d", binlog.GetLogID(), rows, expected)
			}
		}
	}

	return nil
}

// readDeltalogsV2 reads deltalogs from V2 format (parquet files at given paths).
func readDeltalogsV2(
	ctx context.Context,
	pkType schemapb.DataType,
	paths []string,
	option ...storage.RwOption,
) ([]storage.PrimaryKey, []typeutil.Timestamp, error) {
	reader, err := storage.NewDeltalogReader(ctx, pkType, paths,
		append(option, storage.WithVersion(storage.StorageV3))...)
	if err != nil {
		return nil, nil, err
	}
	defer reader.Close()

	data := &storage.DeleteData{}
	if err := storage.VisitDeltalog(ctx, reader, pkType, collectDeletes(data)); err != nil {
		return nil, nil, err
	}

	mlog.Info(ctx, "read V2 deltalogs", mlog.Int64("entries", data.RowCount))
	return data.Pks, data.Tss, nil
}

// ComposeDeleteFromDeltalogs reads deltalogs from segment and returns a map of pk to timestamp.
// Auto-detects V1/V2 based on segment.GetManifest().
func ComposeDeleteFromDeltalogs(
	ctx context.Context,
	pkType schemapb.DataType,
	segment *datapb.CompactionSegmentBinlogs,
	option ...storage.RwOption,
) (map[any]typeutil.Timestamp, error) {
	pks, tss, err := readFromSegment(ctx, pkType, segment, option...)
	if err != nil {
		return nil, err
	}
	return buildPk2TsMap(pks, tss), nil
}

// ComposeDeleteDataFromDeltalogs reads deltalogs from segment and returns DeleteData.
// Auto-detects V1/V2 based on segment.GetManifest().
func ComposeDeleteDataFromDeltalogs(
	ctx context.Context,
	pkType schemapb.DataType,
	segment *datapb.CompactionSegmentBinlogs,
	option ...storage.RwOption,
) (*storage.DeleteData, error) {
	pks, tss, err := readFromSegment(ctx, pkType, segment, option...)
	if err != nil {
		return nil, err
	}
	return storage.NewDeleteData(pks, tss), nil
}

// VisitDeleteBatches shares a packed reader across manifests and opens one
// legacy log at a time. Each batch is borrowed only for the duration of visit.
func VisitDeleteBatches(
	ctx context.Context,
	pkType schemapb.DataType,
	segments []*datapb.CompactionSegmentBinlogs,
	visit func(*storage.DeleteBatch) error,
	option ...storage.RwOption,
) error {
	var files []*datapb.Binlog
	for _, segment := range segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if segment.GetManifest() == "" {
			continue
		}
		fields, err := packed.GetDeltaLogsFromManifestWithExtfs(segment.GetManifest(), storage.GetStorageConfig(option...), packed.ExternalSpecContext{})
		if err != nil {
			return err
		}
		for _, field := range fields {
			for _, file := range field.GetBinlogs() {
				if file.GetEntriesNum() > 0 {
					files = append(files, file)
				}
			}
		}
	}
	if len(files) > 0 {
		reader, err := storage.NewDeltalogReaderFromBinlogs(ctx, pkType, files, append(option, storage.WithVersion(storage.StorageV3))...)
		if err != nil {
			return err
		}
		err = storage.VisitDeltalog(ctx, reader, pkType, visit)
		reader.Close()
		if err != nil {
			return err
		}
	}
	for _, segment := range segments {
		if segment.GetManifest() == "" {
			if err := visitLegacyDeletes(ctx, pkType, segment.GetDeltalogs(), true, segment.GetCommitTimestamp(), visit, option...); err != nil {
				return err
			}
		}
	}
	return nil
}

// ComposeDeleteFromDeltalogsV1 reads V1 deltalogs and returns a map of pk to timestamp.
// For legacy code without segment info.
func ComposeDeleteFromDeltalogsV1(
	ctx context.Context,
	pkType schemapb.DataType,
	deltalogs []*datapb.FieldBinlog,
	option ...storage.RwOption,
) (map[any]typeutil.Timestamp, error) {
	pks, tss, err := readDeltalogsV1(ctx, pkType, deltalogs, option...)
	if err != nil {
		return nil, err
	}
	return buildPk2TsMap(pks, tss), nil
}

// buildPk2TsMap builds a map from pk value to timestamp.
// For duplicate PKs, keeps the latest timestamp.
func buildPk2TsMap(pks []storage.PrimaryKey, tss []typeutil.Timestamp) map[any]typeutil.Timestamp {
	pk2Ts := make(map[any]typeutil.Timestamp, len(pks))
	for i, pk := range pks {
		key := pk.GetValue()
		if existing, ok := pk2Ts[key]; ok && existing > tss[i] {
			continue
		}
		pk2Ts[key] = tss[i]
	}
	return pk2Ts
}
