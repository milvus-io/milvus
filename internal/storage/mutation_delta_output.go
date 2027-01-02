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
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// MaxUpdateRecordBytes limits a single encoded batch within the destination share.
const MaxUpdateRecordBytes = deltaWriteBufferSize / 4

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
