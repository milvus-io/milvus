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

package binlog

import (
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// CompressSegmentBinlogs normalizes a newly written batch or an owned legacy
// snapshot before it is shared by the WAL, recovery and query views.
func CompressSegmentBinlogs(persisted *streamingpb.L1SegmentPersistedStorage) error {
	if err := visitSegmentBinlogs(persisted, CompressFieldBinlogs); err != nil {
		// A path without a log ID is corrupt metadata. Retrying cannot fix it.
		return merr.WrapErrDataIntegrity(err, "compress segment binlogs")
	}
	return ValidateSegmentBinlogs(persisted)
}

// ValidateSegmentBinlogs checks the immutable snapshot before serialization.
// A path here means a producer bypassed the in-memory ID representation.
func ValidateSegmentBinlogs(persisted *streamingpb.L1SegmentPersistedStorage) error {
	return visitSegmentBinlogs(persisted, func(fields []*datapb.FieldBinlog) error {
		for _, field := range fields {
			for _, log := range field.GetBinlogs() {
				if log.GetLogPath() != "" || log.GetLogID() <= 0 {
					return merr.WrapErrDataIntegrityMsg("expected ID-only binlog for field %d, log ID %d", field.GetFieldID(), log.GetLogID())
				}
			}
		}
		return nil
	})
}

func visitSegmentBinlogs(persisted *streamingpb.L1SegmentPersistedStorage, visit func([]*datapb.FieldBinlog) error) error {
	for _, batch := range persisted.GetBinlogs() {
		if err := visit(batch.GetFieldBinlog()); err != nil {
			return err
		}
		if err := visit(batch.GetStatsBinlog()); err != nil {
			return err
		}
		if err := visit(batch.GetBm25Binlog()); err != nil {
			return err
		}
	}
	if merged := persisted.GetMergedStatsBinlog(); merged != nil {
		if err := visit([]*datapb.FieldBinlog{merged}); err != nil {
			return err
		}
	}
	return visit(persisted.GetDeltaBinlog())
}
