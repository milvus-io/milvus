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

package storage

import (
	"context"
	"io"
	"strconv"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ReadMutationDelta visits owned UPDATE batches using the file's column layout.
// The native window is a batching target; one oversized row group is indivisible.
func ReadMutationDelta(ctx context.Context, file *datapb.Binlog, scope deltacodec.Layout, taskSchema *schemapb.CollectionSchema, cfg *indexpb.StorageConfig, plugin *indexcgopb.StoragePluginContext, visit func(MutationDelta) error) error {
	return VisitMutationDelta(ctx, file, scope, deltacodec.NewFieldProjection(taskSchema), cfg, plugin, deltaWriteBufferSize, visit)
}

// VisitMutationDelta uses the task's shared read window for the active file.
func VisitMutationDelta(ctx context.Context, file *datapb.Binlog, scope deltacodec.Layout, projection *deltacodec.FieldProjection, cfg *indexpb.StorageConfig, plugin *indexcgopb.StoragePluginContext, readBytes int64, visit func(MutationDelta) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := scope.ValidateIdentity(); err != nil {
		return err
	}
	if projection == nil || cfg == nil || visit == nil {
		return merr.WrapErrServiceInternalMsg("UPDATE delta reader requires task schema, storage config and visitor")
	}
	r, err := packed.NewPackedReader([]string{file.GetLogPath()}, nil, readBytes, cfg, plugin)
	if err != nil {
		return err
	}
	defer r.Close()
	return readMutationDelta(ctx, r, file, scope, projection, visit, true)
}

// Only a non-manifest Binlog carries UpdateKeys. Both paths carry EntriesNum.
func readMutationDelta(ctx context.Context, r *packed.PackedReader, file *datapb.Binlog, scope deltacodec.Layout, projection *deltacodec.FieldProjection, visit func(MutationDelta) error, checkKeys bool) error {
	decoder, err := deltacodec.NewDecoder(scope, r.Schema(), projection)
	if err != nil {
		return err
	}
	from, to := file.GetTimestampFrom(), file.GetTimestampTo()
	var physicalRows, keys int64
	countError := func() error {
		if checkKeys {
			return merr.WrapErrDataIntegrityMsg("UPDATE log %d has %d rows and %d keys, expected %d rows and %d keys",
				file.GetLogID(), physicalRows, keys, file.GetEntriesNum(), file.GetUpdateKeys())
		}
		return merr.WrapErrDataIntegrityMsg("UPDATE log %s has %d rows, expected %d", file.GetLogPath(), physicalRows, file.GetEntriesNum())
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec, err := r.ReadNext()
		if err == io.EOF {
			if physicalRows != file.GetEntriesNum() || (checkKeys && keys != file.GetUpdateKeys()) {
				return countError()
			}
			return nil
		}
		if err != nil {
			return err
		}
		rows, err := decoder.Decode(rec)
		if err != nil {
			return err
		}
		// Validate the physical columns even for rows projected out by Decode.
		if from != 0 || to != 0 {
			for _, value := range rec.Column(1).(*array.Int64).Int64Values() {
				if ts := uint64(value); ts < from || (to != 0 && ts > to) {
					return merr.WrapErrDataIntegrityMsg("UPDATE log %d timestamp %d outside [%d, %d]", file.GetLogID(), ts, from, to)
				}
			}
		}
		// Count the original list range, including when the record is sliced.
		physicalRows += rec.NumRows()
		if n := rec.NumRows(); checkKeys && n > 0 {
			pks := rec.Column(0).(*array.List)
			start, _ := pks.ValueOffsets(0)
			_, end := pks.ValueOffsets(int(n) - 1)
			keys += end - start
		}
		if physicalRows > file.GetEntriesNum() || (checkKeys && keys > file.GetUpdateKeys()) {
			return countError()
		}
		if len(rows) == 0 {
			continue
		}
		if err := visit(MutationDelta{Layout: decoder.Layout(), Rows: rows}); err != nil {
			return err
		}
	}
}

// NewManifestDeltalogReader streams DELETE records and visits UPDATE batches
// from the same manifest. Each file is opened once and checked independently.
func NewManifestDeltalogReader(ctx context.Context, manifest string, scope deltacodec.Layout, projection *deltacodec.FieldProjection, visit func(MutationDelta) error, options ...RwOption) (RecordReader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	o := DefaultReaderOptions()
	for _, opt := range options {
		opt(o)
	}
	o.version = StorageV3
	if err := o.validate(); err != nil {
		return nil, err
	}
	groups, err := packed.GetDeltaLogsFromManifestWithExtfs(manifest, o.storageConfig, packed.ExternalSpecContext{})
	if err != nil {
		return nil, err
	}
	var files []*datapb.Binlog
	for _, group := range groups {
		for _, file := range group.GetBinlogs() {
			if file.GetEntriesNum() > 0 { // Zero-entry markers have no file.
				files = append(files, file)
			}
		}
	}
	return &IterativeRecordReader{iterate: func() (RecordReader, error) {
		for {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if len(files) == 0 {
				return nil, io.EOF
			}
			file := files[0]
			files = files[1:]
			reader, err := o.openManifestDelta(ctx, file, scope, projection, visit)
			if err != nil {
				return nil, merr.Wrapf(err, "reading manifest delta %s", file.GetLogPath())
			}
			if reader != nil {
				return reader, nil
			}
		}
	}}, nil
}

func (o *rwOptions) openManifestDelta(ctx context.Context, file *datapb.Binlog, scope deltacodec.Layout, projection *deltacodec.FieldProjection, visit func(MutationDelta) error) (reader RecordReader, err error) {
	r, err := packed.NewPackedReaderWithExtfs([]string{file.GetLogPath()}, nil, o.bufferSize, o.storageConfig, o.pluginContext, o.externalReader)
	if err != nil {
		return nil, err
	}
	defer func() {
		if reader == nil {
			if closeErr := r.Close(); err == nil {
				err = closeErr
			}
		}
	}()
	schema := r.Schema()
	if _, update := schema.Metadata().GetValue("delta_format_version"); update {
		if projection == nil || visit == nil {
			return nil, merr.WrapErrServiceInternalMsg("UPDATE delta reader requires task schema and visitor")
		}
		if err := scope.ValidateIdentity(); err != nil {
			return nil, err
		}
		return nil, readMutationDelta(ctx, r, file, scope, projection, visit, false)
	}
	typ, err := ArrowTypeForField(&schemapb.FieldSchema{DataType: scope.PKType, IsPrimaryKey: true})
	if err != nil {
		return nil, err
	}
	if schema.NumFields() != 2 || !arrow.TypeEqual(schema.Field(0).Type, typ) || schema.Field(1).Type.ID() != arrow.INT64 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid DELETE delta schema")
	}
	// Older DELETE files can lack field IDs or numeric column names.
	for i, field := range schema.Fields() {
		if id, ok := field.Metadata.GetValue(packed.ArrowFieldIdMetadataKey); ok && id != strconv.Itoa(i) {
			return nil, merr.WrapErrDataIntegrityMsg("unexpected DELETE field ID %q at column %d", id, i)
		}
		if id, err := strconv.Atoi(field.Name); err == nil && id != i {
			return nil, merr.WrapErrDataIntegrityMsg("unexpected DELETE field name %q at column %d", field.Name, i)
		}
	}
	return &manifestDeleteReader{
		packedRecordReader: packedRecordReader{reader: r, field2Col: map[FieldID]int{0: 0, 1: 1}},
		file:               file,
	}, nil
}

type manifestDeleteReader struct {
	packedRecordReader
	file *datapb.Binlog
	rows int64
}

func (r *manifestDeleteReader) Next() (Record, error) {
	rec, err := r.packedRecordReader.Next()
	if err == nil {
		if rec.Column(0).NullN() != 0 || rec.Column(1).NullN() != 0 {
			return nil, merr.WrapErrDataIntegrityMsg("DELETE log %s contains a null primary key or timestamp", r.file.GetLogPath())
		}
		r.rows += int64(rec.Len())
	}
	if r.rows > r.file.GetEntriesNum() || (err == io.EOF && r.rows != r.file.GetEntriesNum()) {
		return nil, merr.WrapErrDataIntegrityMsg("DELETE log %s has %d rows, expected %d", r.file.GetLogPath(), r.rows, r.file.GetEntriesNum())
	}
	return rec, err
}
