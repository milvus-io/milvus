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

	"github.com/apache/arrow/go/v17/arrow"

	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// MutationDelta holds rows for one partition scope and operation.
// Layout unions referenced UPDATE fields across schema versions and defines the file's Arrow schema.
type MutationDelta struct {
	Layout deltacodec.Layout
	Rows   []deltacodec.Row
}

const deltaWriteBufferSize = 32 << 20

// WriteMutationDeltaBinlog collects file statistics while selecting rows for each batch.
func WriteMutationDeltaBinlog(ctx context.Context, path string, d MutationDelta, cfg *indexpb.StorageConfig, plugin *indexcgopb.StoragePluginContext) (*datapb.Binlog, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg == nil {
		return nil, merr.WrapErrServiceInternalMsg("storage config is required for a typed delta")
	}
	if len(d.Rows) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("empty delta file")
	}
	if err := d.Layout.ValidateIdentity(); err != nil {
		return nil, err
	}
	metadata := arrow.MetadataFrom(map[string]string{"delta_format_version": "1"})
	encoder, err := deltacodec.NewEncoder(d.Layout, &metadata)
	if err != nil {
		return nil, err
	}
	schema := encoder.Schema()
	columns := make([]int, schema.NumFields())
	for i := range columns {
		columns[i] = i
	}
	w, err := packed.NewPackedWriter([]string{path}, schema, deltaWriteBufferSize, packed.DefaultMultiPartUploadSize, []storagecommon.ColumnGroup{{Columns: columns}}, cfg, plugin)
	if err != nil {
		return nil, err
	}
	defer w.Close()
	log := &datapb.Binlog{LogPath: path, EntriesNum: int64(len(d.Rows))}
	for begin := 0; begin < len(d.Rows); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := deltaBatchEnd(d.Rows, begin, len(d.Layout.Fields), deltaWriteBufferSize/4, log)
		rec, err := encoder.Encode(d.Rows[begin:end])
		if err != nil {
			return nil, err
		}
		err = w.WriteRecordBatch(rec)
		rec.Release()
		if err != nil {
			return nil, err
		}
		begin = end
	}
	sizes, err := w.CloseAndTell(1)
	if err != nil {
		return nil, err
	}
	log.LogSize = sizes[0]
	return log, nil
}

// deltaBatchEnd accounts for shared variable-length payloads plus dense Arrow
// slots for sparse fields. One oversized WAL fragment stays indivisible.
// Callers writing a file can pass its binlog to count only admitted rows.
func deltaBatchEnd(rows []deltacodec.Row, begin, fieldCount, limit int, stats ...*datapb.Binlog) int {
	end := begin
	var size int64
	for end < len(rows) && end-begin < 256 {
		decoded, padding := rows[end].MemorySizeWithArrowPadding()
		estimate := decoded + padding + int64(fieldCount)*12
		if end > begin && size+estimate > int64(limit) {
			break
		}
		if len(stats) > 0 {
			stats[0].MemorySize += decoded
			stats[0].UpdateKeys += int64(typeutil.GetSizeOfIDs(rows[end].PrimaryKeys))
		}
		size += estimate
		end++
	}
	return end
}
