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
	if projection == nil || cfg == nil {
		return merr.WrapErrServiceInternalMsg("UPDATE delta reader requires task schema and storage config")
	}
	r, err := packed.NewPackedReader([]string{file.GetLogPath()}, nil, readBytes, cfg, plugin)
	if err != nil {
		return err
	}
	defer r.Close()
	decoder, err := deltacodec.NewDecoder(scope, r.Schema(), projection)
	if err != nil {
		return err
	}
	from, to := file.GetTimestampFrom(), file.GetTimestampTo()
	var physicalRows, keys int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec, err := r.ReadNext()
		if err == io.EOF {
			if physicalRows != file.GetEntriesNum() || keys != file.GetUpdateKeys() {
				return merr.WrapErrDataIntegrityMsg("UPDATE log %d has %d rows and %d keys, expected %d rows and %d keys",
					file.GetLogID(), physicalRows, keys, file.GetEntriesNum(), file.GetUpdateKeys())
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
		if n := rec.NumRows(); n > 0 {
			pks := rec.Column(0).(*array.List)
			start, _ := pks.ValueOffsets(0)
			_, end := pks.ValueOffsets(int(n) - 1)
			physicalRows += n
			keys += end - start
		}
		if len(rows) == 0 {
			continue
		}
		if err := visit(MutationDelta{Layout: decoder.Layout(), Rows: rows}); err != nil {
			return err
		}
	}
}
