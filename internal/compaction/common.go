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
	open := func(file *datapb.Binlog) (storage.RecordReader, error) {
		return storage.NewDeltalogReader(ctx, pkType, []string{file.GetLogPath()}, option...)
	}
	if err := visitDeleteFiles(ctx, pkType, deltalogs, collectDeletes(data), open); err != nil {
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

func visitDeleteFiles(ctx context.Context, pkType schemapb.DataType, deltalogs []*datapb.FieldBinlog,
	visit func(*storage.DeleteBatch) error, open func(*datapb.Binlog) (storage.RecordReader, error),
) error {
	for _, field := range deltalogs {
		for _, binlog := range field.GetBinlogs() {
			if err := ctx.Err(); err != nil {
				return err
			}
			reader, err := open(binlog)
			if err != nil {
				return err
			}
			err = storage.VisitDeltalog(ctx, reader, pkType, visit)
			closeErr := reader.Close()
			if err != nil {
				return err
			}
			if closeErr != nil {
				return closeErr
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
// explicit L0 file at a time. Each batch is borrowed only for the duration of visit.
func VisitDeleteBatches(
	ctx context.Context,
	pkType schemapb.DataType,
	segments []*datapb.CompactionSegmentBinlogs,
	visit func(*storage.DeleteBatch) error,
	option ...storage.RwOption,
) error {
	var files []*datapb.Binlog
	var explicit []*datapb.FieldBinlog
	for _, segment := range segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if segment.GetManifest() == "" {
			explicit = append(explicit, segment.GetDeltalogs()...)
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
	return visitDeleteFiles(ctx, pkType, explicit, visit, func(file *datapb.Binlog) (storage.RecordReader, error) {
		return storage.NewL0DeltalogReader(ctx, pkType, file.GetLogPath(),
			append(option, storage.WithDeltalogEntries(file.GetEntriesNum()))...)
	})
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
