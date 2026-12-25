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
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// MaxUpdateRecordBytes limits a single encoded batch within the destination share.
const MaxUpdateRecordBytes = deltaWriteBufferSize / 4

// VisitUpdateRecords bounds the dense Arrow representation of sparse updates.
// The destination borrows each record until visit returns.
func VisitUpdateRecords(ctx context.Context, encoder *deltacodec.Encoder, rows []deltacodec.Row, share int64, visit func(arrow.Record) error) error {
	limit := int(min(share, MaxUpdateRecordBytes))
	for begin := 0; begin < len(rows); {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := deltaBatchEnd(rows, begin, encoder.Schema().NumFields()-2, limit)
		rec, err := encoder.Encode(rows[begin:end])
		if err != nil {
			return err
		}
		err = visit(rec)
		rec.Release()
		if err != nil {
			return err
		}
		begin = end
	}
	return nil
}

// WriteUpdates replays the already encoded columns without decoding literals again.
func (b *OutputBatch) WriteUpdates(writer *packed.PackedWriter) error {
	for _, record := range b.Records {
		r, ok := record.(*simpleArrowRecord)
		if !ok {
			return merr.WrapErrServiceInternalMsg("invalid staged UPDATE record %T", record)
		}
		if err := writer.WriteRecordBatch(r.r); err != nil {
			return err
		}
	}
	return nil
}
