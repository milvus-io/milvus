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

package clusterutil

import (
	"math"
	"sort"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// IsScalarClusterDataType reports whether dtype is supported by Scalar Cluster Index (Group = Range).
func IsScalarClusterDataType(dtype schemapb.DataType) bool {
	switch dtype {
	case schemapb.DataType_Int8,
		schemapb.DataType_Int16,
		schemapb.DataType_Int32,
		schemapb.DataType_Int64,
		schemapb.DataType_Float,
		schemapb.DataType_Double,
		schemapb.DataType_VarChar,
		schemapb.DataType_String,
		schemapb.DataType_Timestamptz:
		return true
	default:
		return false
	}
}

// IsVectorClusterDataType reports whether dtype is supported by Vector Cluster Index.
func IsVectorClusterDataType(dtype schemapb.DataType) bool {
	switch dtype {
	case schemapb.DataType_FloatVector,
		schemapb.DataType_Float16Vector,
		schemapb.DataType_BFloat16Vector:
		return true
	default:
		return false
	}
}

// ScalarToValueField converts a Go scalar value into a schemapb.ValueField matching dtype.
func ScalarToValueField(dtype schemapb.DataType, v any) (*schemapb.ValueField, error) {
	if v == nil {
		return nil, nil
	}
	switch dtype {
	case schemapb.DataType_Int8:
		switch val := v.(type) {
		case int8:
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(val)}}, nil
		case int32:
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: val}}, nil
		case int64:
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(val)}}, nil
		}
	case schemapb.DataType_Int16:
		switch val := v.(type) {
		case int16:
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(val)}}, nil
		case int32:
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: val}}, nil
		case int64:
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(val)}}, nil
		}
	case schemapb.DataType_Int32:
		switch val := v.(type) {
		case int32:
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: val}}, nil
		case int64:
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(val)}}, nil
		}
	case schemapb.DataType_Int64:
		switch val := v.(type) {
		case int64:
			return &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: val}}, nil
		case int:
			return &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: int64(val)}}, nil
		}
	case schemapb.DataType_Timestamptz:
		switch val := v.(type) {
		case int64:
			return &schemapb.ValueField{Data: &schemapb.ValueField_TimestamptzData{TimestamptzData: val}}, nil
		}
	case schemapb.DataType_Float:
		switch val := v.(type) {
		case float32:
			if math.IsNaN(float64(val)) {
				return nil, merr.WrapErrParameterInvalidMsg("NaN float value not supported in scalar cluster range")
			}
			return &schemapb.ValueField{Data: &schemapb.ValueField_FloatData{FloatData: val}}, nil
		case float64:
			if math.IsNaN(val) {
				return nil, merr.WrapErrParameterInvalidMsg("NaN float value not supported in scalar cluster range")
			}
			return &schemapb.ValueField{Data: &schemapb.ValueField_FloatData{FloatData: float32(val)}}, nil
		}
	case schemapb.DataType_Double:
		switch val := v.(type) {
		case float64:
			if math.IsNaN(val) {
				return nil, merr.WrapErrParameterInvalidMsg("NaN double value not supported in scalar cluster range")
			}
			return &schemapb.ValueField{Data: &schemapb.ValueField_DoubleData{DoubleData: val}}, nil
		case float32:
			if math.IsNaN(float64(val)) {
				return nil, merr.WrapErrParameterInvalidMsg("NaN double value not supported in scalar cluster range")
			}
			return &schemapb.ValueField{Data: &schemapb.ValueField_DoubleData{DoubleData: float64(val)}}, nil
		}
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		if val, ok := v.(string); ok {
			return &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: val}}, nil
		}
	}
	return nil, merr.WrapErrParameterInvalidMsg("unsupported scalar value %T for dtype %s", v, dtype)
}

// CompareValueFields compares two non-nil ValueFields of the given DataType, returning -1, 0, or +1.
func CompareValueFields(dtype schemapb.DataType, a, b *schemapb.ValueField) (int, error) {
	if a == nil || b == nil || a.GetData() == nil || b.GetData() == nil {
		return 0, merr.WrapErrDataIntegrityMsg("nil scalar range boundary value")
	}
	switch dtype {
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		av, aok := a.GetData().(*schemapb.ValueField_IntData)
		bv, bok := b.GetData().(*schemapb.ValueField_IntData)
		if !aok || !bok {
			return 0, merr.WrapErrDataIntegrityMsg("mismatched int ValueField for dtype %s", dtype)
		}
		if av.IntData < bv.IntData {
			return -1, nil
		}
		if av.IntData > bv.IntData {
			return 1, nil
		}
		return 0, nil
	case schemapb.DataType_Int64:
		av, aok := a.GetData().(*schemapb.ValueField_LongData)
		bv, bok := b.GetData().(*schemapb.ValueField_LongData)
		if !aok || !bok {
			return 0, merr.WrapErrDataIntegrityMsg("mismatched int64 ValueField")
		}
		if av.LongData < bv.LongData {
			return -1, nil
		}
		if av.LongData > bv.LongData {
			return 1, nil
		}
		return 0, nil
	case schemapb.DataType_Timestamptz:
		av, aok := a.GetData().(*schemapb.ValueField_TimestamptzData)
		bv, bok := b.GetData().(*schemapb.ValueField_TimestamptzData)
		if !aok || !bok {
			return 0, merr.WrapErrDataIntegrityMsg("mismatched timestamptz ValueField")
		}
		if av.TimestamptzData < bv.TimestamptzData {
			return -1, nil
		}
		if av.TimestamptzData > bv.TimestamptzData {
			return 1, nil
		}
		return 0, nil
	case schemapb.DataType_Float:
		av, aok := a.GetData().(*schemapb.ValueField_FloatData)
		bv, bok := b.GetData().(*schemapb.ValueField_FloatData)
		if !aok || !bok || math.IsNaN(float64(av.FloatData)) || math.IsNaN(float64(bv.FloatData)) {
			return 0, merr.WrapErrDataIntegrityMsg("invalid float ValueField")
		}
		if av.FloatData < bv.FloatData {
			return -1, nil
		}
		if av.FloatData > bv.FloatData {
			return 1, nil
		}
		return 0, nil
	case schemapb.DataType_Double:
		av, aok := a.GetData().(*schemapb.ValueField_DoubleData)
		bv, bok := b.GetData().(*schemapb.ValueField_DoubleData)
		if !aok || !bok || math.IsNaN(av.DoubleData) || math.IsNaN(bv.DoubleData) {
			return 0, merr.WrapErrDataIntegrityMsg("invalid double ValueField")
		}
		if av.DoubleData < bv.DoubleData {
			return -1, nil
		}
		if av.DoubleData > bv.DoubleData {
			return 1, nil
		}
		return 0, nil
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		av, aok := a.GetData().(*schemapb.ValueField_StringData)
		bv, bok := b.GetData().(*schemapb.ValueField_StringData)
		if !aok || !bok {
			return 0, merr.WrapErrDataIntegrityMsg("mismatched string ValueField")
		}
		if av.StringData < bv.StringData {
			return -1, nil
		}
		if av.StringData > bv.StringData {
			return 1, nil
		}
		return 0, nil
	default:
		return 0, merr.WrapErrDataIntegrityMsg("unsupported scalar cluster dtype %s", dtype)
	}
}

// ValidateScalarRanges checks that ranges are non-empty, have unique positive group IDs,
// cover the full scalar domain cleanly without gaps or overlaps:
//   ranges[0]:   (-inf, b_1)   (lower_bound == nil)
//   ranges[i]:   [b_i, b_{i+1})
//   ranges[G-1]: [b_{G-1}, +inf) (upper_bound == nil)
// (or a single group (-inf, +inf) when G == 1).
func ValidateScalarRanges(dtype schemapb.DataType, ranges []*clusteringpb.ScalarGroupRange, invalid contractError) error {
	if !IsScalarClusterDataType(dtype) {
		return invalid("unsupported scalar cluster data type %s", dtype)
	}
	if len(ranges) == 0 {
		return invalid("empty scalar cluster ranges")
	}
	seen := make(map[int64]struct{}, len(ranges))
	nullOwners := 0
	for i, r := range ranges {
		if r == nil || r.GetGroupId() <= 0 {
			return invalid("invalid scalar cluster range at index %d", i)
		}
		if _, dup := seen[r.GetGroupId()]; dup {
			return invalid("duplicate scalar cluster group_id %d", r.GetGroupId())
		}
		seen[r.GetGroupId()] = struct{}{}
		if r.GetContainsNull() {
			nullOwners++
		}
		if i == 0 {
			if r.GetLowerBound() != nil && r.GetLowerBound().GetData() != nil {
				return invalid("first scalar range must be unbounded below (-inf)")
			}
		} else {
			prev := ranges[i-1]
			if prev.GetUpperBound() == nil || r.GetLowerBound() == nil {
				return invalid("interior scalar range boundary missing at index %d", i)
			}
			cmp, err := CompareValueFields(dtype, prev.GetUpperBound(), r.GetLowerBound())
			if err != nil {
				return invalid("invalid scalar range boundary at index %d: %v", i, err)
			}
			if cmp != 0 {
				return invalid("non-contiguous scalar range boundary at index %d", i)
			}
			if prev.GetIncludeUpper() == r.GetIncludeLower() {
				return invalid("overlapping or gapped boundary exclusivity at index %d", i)
			}
		}
		if i == len(ranges)-1 {
			if r.GetUpperBound() != nil && r.GetUpperBound().GetData() != nil {
				return invalid("last scalar range must be unbounded above (+inf)")
			}
		}
		if r.GetLowerBound() != nil && r.GetLowerBound().GetData() != nil &&
			r.GetUpperBound() != nil && r.GetUpperBound().GetData() != nil {
			cmp, err := CompareValueFields(dtype, r.GetLowerBound(), r.GetUpperBound())
			if err != nil {
				return invalid("invalid scalar range bounds at index %d: %v", i, err)
			}
			if cmp > 0 || (cmp == 0 && !(r.GetIncludeLower() && r.GetIncludeUpper())) {
				return invalid("empty or inverted scalar range at index %d", i)
			}
		}
	}
	if nullOwners > 1 {
		return invalid("multiple scalar ranges claim contains_null")
	}
	return nil
}

// FindScalarGroup routes a scalar value (or nil for NULL) to its unique group index and group_id in O(log G).
// For NULL values, returns the group with contains_null=true (or group 0 if none is explicitly marked).
func FindScalarGroup(dtype schemapb.DataType, ranges []*clusteringpb.ScalarGroupRange, val any) (int, int64, error) {
	if len(ranges) == 0 {
		return -1, 0, merr.WrapErrDataIntegrityMsg("empty scalar cluster ranges")
	}
	if val == nil {
		for i, r := range ranges {
			if r.GetContainsNull() {
				return i, r.GetGroupId(), nil
			}
		}
		return 0, ranges[0].GetGroupId(), nil
	}
	if len(ranges) == 1 {
		return 0, ranges[0].GetGroupId(), nil
	}
	vf, err := ScalarToValueField(dtype, val)
	if err != nil {
		return -1, 0, err
	}
	// Binary search the first range whose upper_bound >= vf (or upper_bound == nil).
	var cmpErr error
	idx := sort.Search(len(ranges), func(i int) bool {
		ub := ranges[i].GetUpperBound()
		if ub == nil || ub.GetData() == nil {
			return true
		}
		cmp, e := CompareValueFields(dtype, vf, ub)
		if e != nil {
			cmpErr = e
			return true
		}
		if ranges[i].GetIncludeUpper() {
			return cmp <= 0
		}
		return cmp < 0
	})
	if cmpErr != nil {
		return -1, 0, cmpErr
	}
	if idx >= len(ranges) {
		idx = len(ranges) - 1
	}
	return idx, ranges[idx].GetGroupId(), nil
}

// BuildScalarRangesFromSamples constructs up to targetGroups ordered, full-domain-covering
// ScalarGroupRange buckets from sorted or unsorted non-nil scalar samples using equal-depth quantiles.
// Group IDs are allocated sequentially starting from groupIDBegin.
// If allowNull is true, the first group is marked contains_null=true to deterministically absorb NULL rows.
func BuildScalarRangesFromSamples(
	dtype schemapb.DataType,
	samples []any,
	targetGroups int,
	groupIDBegin int64,
	allowNull bool,
) ([]*clusteringpb.ScalarGroupRange, error) {
	if !IsScalarClusterDataType(dtype) {
		return nil, merr.WrapErrParameterInvalidMsg("unsupported scalar cluster dtype %s", dtype)
	}
	if groupIDBegin <= 0 {
		return nil, merr.WrapErrServiceInternalMsg("nonpositive scalar group_id_begin %d", groupIDBegin)
	}
	if targetGroups < 1 {
		targetGroups = 1
	}

	// Convert non-nil samples to ValueField and sort ascending.
	vfs := make([]*schemapb.ValueField, 0, len(samples))
	for _, s := range samples {
		if s == nil {
			continue
		}
		vf, err := ScalarToValueField(dtype, s)
		if err != nil {
			return nil, err
		}
		if vf != nil {
			vfs = append(vfs, vf)
		}
	}
	if len(vfs) == 0 || targetGroups == 1 {
		return []*clusteringpb.ScalarGroupRange{
			{
				GroupId:      groupIDBegin,
				ContainsNull: allowNull,
			},
		}, nil
	}

	var sortErr error
	sort.Slice(vfs, func(i, j int) bool {
		c, err := CompareValueFields(dtype, vfs[i], vfs[j])
		if err != nil {
			sortErr = err
			return false
		}
		return c < 0
	})
	if sortErr != nil {
		return nil, sortErr
	}

	// Extract up to targetGroups-1 strictly increasing split points at equal-depth quantile positions.
	splits := make([]*schemapb.ValueField, 0, targetGroups-1)
	n := len(vfs)
	for g := 1; g < targetGroups; g++ {
		pos := (g * n) / targetGroups
		if pos <= 0 || pos >= n {
			continue
		}
		candidate := vfs[pos]
		if len(splits) > 0 {
			cmp, err := CompareValueFields(dtype, splits[len(splits)-1], candidate)
			if err != nil {
				return nil, err
			}
			if cmp >= 0 {
				continue // skip duplicate quantile boundary when values are skewed
			}
		}
		splits = append(splits, candidate)
	}

	if len(splits) == 0 {
		return []*clusteringpb.ScalarGroupRange{
			{
				GroupId:      groupIDBegin,
				ContainsNull: allowNull,
			},
		}, nil
	}

	numGroups := len(splits) + 1
	ranges := make([]*clusteringpb.ScalarGroupRange, numGroups)
	for i := range numGroups {
		r := &clusteringpb.ScalarGroupRange{
			GroupId:      groupIDBegin + int64(i),
			ContainsNull: allowNull && i == 0,
		}
		if i > 0 {
			r.LowerBound = splits[i-1]
			r.IncludeLower = true
		}
		if i < numGroups-1 {
			r.UpperBound = splits[i]
			r.IncludeUpper = false
		}
		ranges[i] = r
	}
	if err := ValidateScalarRanges(dtype, ranges, merr.WrapErrServiceInternalMsg); err != nil {
		return nil, err
	}
	return ranges, nil
}
