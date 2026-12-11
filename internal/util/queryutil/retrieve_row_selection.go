// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package queryutil

import (
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// SelectRetrieveResultsRows gathers the requested rows in order. The input
// page must already have passed the reducer's payload validation.
func SelectRetrieveResultsRows(result *internalpb.RetrieveResults, indices []int) (*internalpb.RetrieveResults, error) {
	if result == nil {
		return nil, merr.WrapErrServiceInternalMsg("cannot select rows from a nil retrieve result")
	}
	originalRows := getRowCount(result)
	for _, idx := range indices {
		if idx < 0 || idx >= originalRows {
			return nil, merr.WrapErrServiceInternalMsg("retrieve row index %d out of bounds for %d rows", idx, originalRows)
		}
	}

	selected := copyRetrieveResultsMetadata(result)
	if len(result.GetComputedResults()) > 0 {
		refs := make([]rowRef, len(indices))
		for i, idx := range indices {
			refs[i] = rowRef{rowIdx: int64(idx)}
		}
		var err error
		selected.ComputedResults, err = selectComputedResults([]*internalpb.RetrieveResults{result}, refs)
		if err != nil {
			return nil, err
		}
	}
	if len(indices) == 0 {
		return selected, nil
	}

	elements := result.GetElementIndices()
	if (result.GetElementLevel() || len(elements) > 0) && len(elements) != originalRows {
		return nil, merr.WrapErrServiceInternalMsg("retrieve element indices do not align with %d rows", originalRows)
	}

	selected.Ids = sliceIDs(result.GetIds(), indices)
	selected.FieldsData = make([]*schemapb.FieldData, len(result.GetFieldsData()))
	for i, fd := range result.GetFieldsData() {
		sliced, err := sliceFieldData(fd, indices)
		if err != nil {
			return nil, err
		}
		selected.FieldsData[i] = sliced
	}
	if len(elements) > 0 {
		selected.ElementIndices = make([]*internalpb.ElementIndices, len(indices))
		for i, idx := range indices {
			selected.ElementIndices[i] = elements[idx]
		}
	}
	return selected, nil
}

// MergeRetrievePostProcessResults combines a post-processed page with its
// original payload and appends the newly exported computed columns.
func MergeRetrievePostProcessResults(original *internalpb.RetrieveResults, indices []int, isIdentity bool, newComputed []*schemapb.FieldData) (*internalpb.RetrieveResults, error) {
	if original == nil {
		return nil, merr.WrapErrServiceInternalMsg("cannot merge a nil retrieve result")
	}
	for _, column := range newComputed {
		if column == nil {
			return nil, merr.WrapErrServiceInternalMsg("nil PostProcess computed column")
		}
		if err := validateComputedField(column, len(indices)); err != nil {
			return nil, merr.Wrapf(err, "PostProcess computed column %q", column.GetFieldName())
		}
	}
	if isIdentity {
		if len(indices) != getRowCount(original) {
			return nil, merr.WrapErrServiceInternalMsg("PostProcess identity selection does not match original row count")
		}
		merged := copyRetrieveResultsMetadata(original)
		merged.Ids = original.GetIds()
		merged.FieldsData = original.GetFieldsData()
		merged.ElementIndices = original.GetElementIndices()
		merged.ComputedResults = append(slices.Clone(original.GetComputedResults()), newComputed...)
		return merged, nil
	}
	selected, err := SelectRetrieveResultsRows(original, indices)
	if err != nil {
		return nil, err
	}
	selected.ComputedResults = append(selected.ComputedResults, newComputed...)
	return selected, nil
}

// Copy the message fields without copying protobuf's internal message state.
func copyRetrieveResultsMetadata(src *internalpb.RetrieveResults) *internalpb.RetrieveResults {
	dst := &internalpb.RetrieveResults{
		Base:                      src.GetBase(),
		Status:                    src.GetStatus(),
		ReqID:                     src.GetReqID(),
		HasMoreResult:             src.GetHasMoreResult(),
		ElementLevel:              src.GetElementLevel(),
		AllRetrieveCount:          src.GetAllRetrieveCount(),
		ScannedRemoteBytes:        src.GetScannedRemoteBytes(),
		ScannedTotalBytes:         src.GetScannedTotalBytes(),
		CostAggregation:           src.GetCostAggregation(),
		FeatureBits:               src.GetFeatureBits(),
		MvccTimestamp:             src.GetMvccTimestamp(),
		SealedSegmentIDsRetrieved: src.GetSealedSegmentIDsRetrieved(),
		ChannelIDsRetrieved:       src.GetChannelIDsRetrieved(),
		GlobalSealedSegmentIDs:    src.GetGlobalSealedSegmentIDs(),
	}
	dst.ProtoReflect().SetUnknown(slices.Clone(src.ProtoReflect().GetUnknown()))
	return dst
}
