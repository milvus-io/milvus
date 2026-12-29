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

package dedup

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// TTLFieldSpec describes a collection's TIMESTAMPTZ ttl_field column for both
// write-path admission (PKIndexGuard) and WAL recovery observe.
type TTLFieldSpec struct {
	FieldID    int64
	Nullable   bool
	HasDefault bool
	DefaultUs  int64
}

// ExtractTTLFieldExpirations decodes per-row UTC microsecond expirations from a
// TIMESTAMPTZ FieldData column (or applies schema default / NULL semantics when
// col is nil). Returns nil when all rows have NULL expiration (9B 0x01).
func ExtractTTLFieldExpirations(col *schemapb.FieldData, spec TTLFieldSpec, numRows int) ([]Expiration, error) {
	if numRows == 0 {
		return nil, nil
	}
	if col == nil {
		if spec.HasDefault {
			out := make([]Expiration, numRows)
			for i := range out {
				out[i] = Expiration{HasExpireAt: true, ExpireAtUs: spec.DefaultUs}
			}
			return out, nil
		}
		if spec.Nullable {
			return nil, nil
		}
		return nil, merr.WrapErrServiceInternalMsg("missing required non-nullable ttl_field column %d for %d rows", spec.FieldID, numRows)
	}
	if col.GetType() != schemapb.DataType_Timestamptz {
		return nil, merr.WrapErrServiceInternalMsg("ttl_field column %d has type %s, want Timestamptz", spec.FieldID, col.GetType())
	}
	validData := typeutil.GetFieldDataValidData(col)
	rawData := col.GetScalars().GetTimestamptzData().GetData()

	if len(validData) == 0 {
		if len(rawData) != numRows {
			return nil, merr.WrapErrServiceInternalMsg("ttl_field column %d has %d values for %d rows", spec.FieldID, len(rawData), numRows)
		}
		out := make([]Expiration, numRows)
		for i, v := range rawData {
			out[i] = Expiration{HasExpireAt: true, ExpireAtUs: v}
		}
		return out, nil
	}
	if len(validData) != numRows {
		return nil, merr.WrapErrServiceInternalMsg("ttl_field column %d has %d valid_data entries for %d rows", spec.FieldID, len(validData), numRows)
	}
	if len(rawData) == numRows {
		out := make([]Expiration, numRows)
		for i, valid := range validData {
			if valid {
				out[i] = Expiration{HasExpireAt: true, ExpireAtUs: rawData[i]}
			}
		}
		return out, nil
	}
	if len(rawData) == 0 {
		for i, valid := range validData {
			if valid {
				return nil, merr.WrapErrServiceInternalMsg("ttl_field column %d has valid row %d with empty timestamptz array", spec.FieldID, i)
			}
		}
		return nil, nil
	}
	return nil, merr.WrapErrServiceInternalMsg("ttl_field column %d has %d values for %d rows with valid_data", spec.FieldID, len(rawData), numRows)
}
