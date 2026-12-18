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

package nodes

import (
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// AppendPKs switches the IDs oneof on a type change, discarding previous IDs.
// Grouped Query can omit IDs, but must do so consistently across nonempty chunks.
func sameIDLayout(previous, current *schemapb.IDs) bool {
	if typeutil.GetSizeOfIDs(previous) == 0 || typeutil.GetSizeOfIDs(current) == 0 {
		return typeutil.GetSizeOfIDs(previous) == typeutil.GetSizeOfIDs(current)
	}
	return (previous.GetIntId() != nil) == (current.GetIntId() != nil)
}

// A worker chunk is an internal result. Validate its payload independently of
// IDs and validity before PrepareResultFieldData or AppendFieldData indexes it.
func chunkFieldRows(field *schemapb.FieldData) (int, error) {
	if vectors := field.GetVectors(); vectors != nil {
		// Older workers omit the dimension on an all-null vector column.
		valid := typeutil.GetFieldDataValidData(field)
		if vectors.GetDim() == 0 && len(valid) > 0 && !slices.Contains(valid, true) && typeutil.IsFixDimVectorType(field.GetType()) {
			return len(valid), nil
		}
		rows, err := funcutil.GetNumRowOfFieldData(field)
		if err != nil {
			// A malformed worker payload is not a client parameter error.
			return 0, merr.WrapErrServiceInternalErr(err, "invalid vector in reduce stream")
		}
		return int(rows), nil
	}
	if scalar := field.GetScalars(); scalar != nil {
		// Scalar payloads are dense, even when a validity bitmap is present.
		field = &schemapb.FieldData{Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: scalar.GetData()}}}
	} else if field.GetStructArrays() == nil {
		return 0, merr.WrapErrServiceInternalMsg("chunk field %d has no data", field.GetFieldId())
	}
	return queryutil.GetRowCount(&internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{field}}), nil
}

// alignChunkFields checks each new column before AppendFieldData indexes it.
// All-valid chunks can omit their bitmap. Backfill the previously selected
// rows or detach the new chunk's metadata, without modifying worker results.
func alignChunkFields(dst, src []*schemapb.FieldData, rows, previous int) ([]*schemapb.FieldData, error) {
	if previous > 0 && len(dst) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("chunk introduced fields after %d rows", previous)
	}
	fields := src
	copied := false
	for i, field := range src {
		valid := typeutil.GetFieldDataValidData(field)
		if len(valid) > 0 && len(valid) != rows {
			return nil, merr.WrapErrServiceInternalMsg("chunk field %d has %d validity bits for %d rows", field.GetFieldId(), len(valid), rows)
		}
		n, err := chunkFieldRows(field)
		if err != nil {
			return nil, err
		}
		if n != rows {
			return nil, merr.WrapErrServiceInternalMsg("chunk field %d has %d values for %d rows", field.GetFieldId(), n, rows)
		}
		if len(dst) == 0 {
			continue
		}
		// AppendFieldData accepts columns in a different order by field ID.
		target := dst[i]
		if target.GetFieldId() != field.GetFieldId() {
			j := slices.IndexFunc(dst, func(d *schemapb.FieldData) bool { return d.GetFieldId() == field.GetFieldId() })
			if j < 0 {
				return nil, merr.WrapErrServiceInternalMsg("unexpected chunk field %d", field.GetFieldId())
			}
			target = dst[j]
		}
		if target.GetType() != field.GetType() {
			return nil, merr.WrapErrServiceInternalMsg("chunk field %d changed type", field.GetFieldId())
		}
		hasValidity := len(typeutil.GetFieldDataValidData(target)) > 0
		if len(valid) > 0 && !hasValidity {
			typeutil.SetFieldDataValidData(target, slices.Repeat([]bool{true}, previous))
		} else if len(valid) == 0 && hasValidity {
			if !copied {
				fields = typeutil.CopyFieldDataMetadata(src)
				copied = true
			}
			typeutil.SetFieldDataValidData(fields[i], slices.Repeat([]bool{true}, rows))
		}
	}
	return fields, nil
}
