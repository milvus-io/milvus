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
	"github.com/apache/arrow/go/v17/arrow"

	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// VectorClusterRecordData travels with physical rows through selection and sorting
// for normal Vector L2 segments (!is_null_group). It is never a schema field and
// must not be emitted into insert data columns.
type VectorClusterRecordData struct {
	FieldID int64
	GroupID int64
	Stats   VectorClusterStats
}

type VectorClusterStats = clusterutil.VectorRowStats

type clusterRecord struct {
	Record
	data *VectorClusterRecordData
}

func (r *clusterRecord) ClusterData() *VectorClusterRecordData { return r.data }
func (r *clusterRecord) TryColumn(fieldID FieldID) (arrow.Array, bool) {
	return TryRecordColumn(r.Record, fieldID)
}

func GetRecordVectorClusterData(record Record) *VectorClusterRecordData {
	if r, ok := record.(interface {
		ClusterData() *VectorClusterRecordData
	}); ok {
		return r.ClusterData()
	}
	return nil
}

// WithRecordVectorClusterData borrows the record's reference, exactly like a Record
// returned by a reader. Retain/Release remain delegated to the original record.
func WithRecordVectorClusterData(record Record, data *VectorClusterRecordData) (Record, error) {
	if data == nil {
		return record, nil
	}
	if data.FieldID <= 0 || data.GroupID <= 0 || record == nil || !data.aligned(record.Len()) {
		return nil, merr.WrapErrDataIntegrityMsg("invalid row-aligned cluster record")
	}
	return &clusterRecord{Record: record, data: data}, nil
}

func (d *VectorClusterRecordData) aligned(rows int) bool {
	return len(d.Stats.ClusterIDs) == rows
}

// AppendRange copies the same contiguous selection as the associated data columns.
func (d *VectorClusterRecordData) AppendRange(src *VectorClusterRecordData, start, end int) error {
	if start < 0 || end < start || end > len(src.Stats.ClusterIDs) || !src.aligned(len(src.Stats.ClusterIDs)) || src.FieldID != d.FieldID || src.GroupID != d.GroupID {
		return merr.WrapErrDataIntegrityMsg("incompatible cluster row selection")
	}
	d.Stats.ClusterIDs = append(d.Stats.ClusterIDs, src.Stats.ClusterIDs[start:end]...)
	return nil
}

func (b *RecordBuilder) appendClusterRows(record Record, start, end int) error {
	src := GetRecordVectorClusterData(record)
	if src == nil {
		if b.clusterData != nil {
			return merr.WrapErrDataIntegrityMsg("cannot combine clustered and ordinary rows")
		}
		return nil
	}
	if b.clusterData == nil {
		if b.nRows != 0 {
			return merr.WrapErrDataIntegrityMsg("cannot append clustered rows to an ordinary batch")
		}
		b.clusterData = &VectorClusterRecordData{FieldID: src.FieldID, GroupID: src.GroupID}
	}
	if err := b.clusterData.AppendRange(src, start, end); err != nil {
		return err
	}
	return nil
}

func (b *RecordBuilder) appendClusterSelectedRows(record Record, rows []int) error {
	if len(rows) == 0 {
		return nil
	}
	src := GetRecordVectorClusterData(record)
	if src == nil {
		if b.clusterData != nil {
			return merr.WrapErrDataIntegrityMsg("cannot combine clustered and ordinary rows")
		}
		return nil
	}
	if !src.aligned(record.Len()) {
		return merr.WrapErrDataIntegrityMsg("incompatible cluster row selection")
	}
	if b.clusterData == nil {
		if b.nRows != 0 {
			return merr.WrapErrDataIntegrityMsg("cannot append clustered rows to an ordinary batch")
		}
		b.clusterData = &VectorClusterRecordData{FieldID: src.FieldID, GroupID: src.GroupID}
	} else if src.FieldID != b.clusterData.FieldID || src.GroupID != b.clusterData.GroupID {
		return merr.WrapErrDataIntegrityMsg("incompatible cluster row selection")
	}
	for _, row := range rows {
		if row < 0 || row >= len(src.Stats.ClusterIDs) {
			return merr.WrapErrDataIntegrityMsg("incompatible cluster row selection")
		}
		b.clusterData.Stats.ClusterIDs = append(b.clusterData.Stats.ClusterIDs, src.Stats.ClusterIDs[row])
	}
	return nil
}

func gatherSortedClusterData(records []Record, indices []rowIndex) (*VectorClusterRecordData, error) {
	var meta *VectorClusterRecordData
	hasOrdinary := false
	for _, rec := range records {
		src := GetRecordVectorClusterData(rec)
		if src == nil {
			hasOrdinary = true
			if meta != nil {
				return nil, merr.WrapErrDataIntegrityMsg("cannot combine clustered and ordinary rows")
			}
			continue
		}
		if hasOrdinary {
			return nil, merr.WrapErrDataIntegrityMsg("cannot combine clustered and ordinary rows")
		}
		if !src.aligned(rec.Len()) {
			return nil, merr.WrapErrDataIntegrityMsg("invalid row-aligned cluster record")
		}
		if meta == nil {
			meta = &VectorClusterRecordData{FieldID: src.FieldID, GroupID: src.GroupID}
		} else if src.FieldID != meta.FieldID || src.GroupID != meta.GroupID {
			return nil, merr.WrapErrDataIntegrityMsg("incompatible cluster row selection")
		}
	}
	if meta == nil {
		return nil, nil
	}
	ids := make([]int32, len(indices))
	for k, idx := range indices {
		src := GetRecordVectorClusterData(records[idx.ri])
		ids[k] = src.Stats.ClusterIDs[idx.i]
	}
	meta.Stats.ClusterIDs = ids
	return meta, nil
}
