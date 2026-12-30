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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// IsScalarClusterDataType reports whether dtype is supported by Scalar Cluster Index (Group = Range).
func IsScalarClusterDataType(dtype schemapb.DataType) bool {
	switch dtype {
	case schemapb.DataType_Bool,
		schemapb.DataType_Int8,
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

// IsFloatNaNValue reports whether v is an IEEE-754 float32 or float64 NaN.
func IsFloatNaNValue(v any) bool {
	switch val := v.(type) {
	case float32:
		return math.IsNaN(float64(val))
	case float64:
		return math.IsNaN(val)
	default:
		return false
	}
}

// ScalarToValueField converts a non-nil, non-NaN Go scalar value into a schemapb.ValueField matching dtype.
func ScalarToValueField(dtype schemapb.DataType, v any) (*schemapb.ValueField, error) {
	if v == nil {
		return nil, nil
	}
	switch dtype {
	case schemapb.DataType_Bool:
		if val, ok := v.(bool); ok {
			return &schemapb.ValueField{Data: &schemapb.ValueField_BoolData{BoolData: val}}, nil
		}
	case schemapb.DataType_Int8:
		var i64 int64
		var ok bool
		switch val := v.(type) {
		case int8:
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(val)}}, nil
		case int16:
			i64, ok = int64(val), true
		case int32:
			i64, ok = int64(val), true
		case int64:
			i64, ok = val, true
		case int:
			i64, ok = int64(val), true
		}
		if ok {
			if i64 < math.MinInt8 || i64 > math.MaxInt8 {
				return nil, merr.WrapErrParameterInvalidMsg("int8 scalar value %d out of range [%d, %d]", i64, math.MinInt8, math.MaxInt8)
			}
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(i64)}}, nil
		}
	case schemapb.DataType_Int16:
		var i64 int64
		var ok bool
		switch val := v.(type) {
		case int8:
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(val)}}, nil
		case int16:
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(val)}}, nil
		case int32:
			i64, ok = int64(val), true
		case int64:
			i64, ok = val, true
		case int:
			i64, ok = int64(val), true
		}
		if ok {
			if i64 < math.MinInt16 || i64 > math.MaxInt16 {
				return nil, merr.WrapErrParameterInvalidMsg("int16 scalar value %d out of range [%d, %d]", i64, math.MinInt16, math.MaxInt16)
			}
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(i64)}}, nil
		}
	case schemapb.DataType_Int32:
		var i64 int64
		var ok bool
		switch val := v.(type) {
		case int8:
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(val)}}, nil
		case int16:
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(val)}}, nil
		case int32:
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: val}}, nil
		case int64:
			i64, ok = val, true
		case int:
			i64, ok = int64(val), true
		}
		if ok {
			if i64 < math.MinInt32 || i64 > math.MaxInt32 {
				return nil, merr.WrapErrParameterInvalidMsg("int32 scalar value %d out of range [%d, %d]", i64, math.MinInt32, math.MaxInt32)
			}
			return &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: int32(i64)}}, nil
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
				return nil, merr.WrapErrParameterInvalidMsg("NaN float value not supported in scalar range boundary")
			}
			return &schemapb.ValueField{Data: &schemapb.ValueField_FloatData{FloatData: val}}, nil
		case float64:
			if math.IsNaN(val) {
				return nil, merr.WrapErrParameterInvalidMsg("NaN float value not supported in scalar range boundary")
			}
			if !math.IsInf(val, 0) && math.Abs(val) > math.MaxFloat32 {
				return nil, merr.WrapErrParameterInvalidMsg("float scalar value %g out of float32 range", val)
			}
			return &schemapb.ValueField{Data: &schemapb.ValueField_FloatData{FloatData: float32(val)}}, nil
		}
	case schemapb.DataType_Double:
		switch val := v.(type) {
		case float64:
			if math.IsNaN(val) {
				return nil, merr.WrapErrParameterInvalidMsg("NaN double value not supported in scalar range boundary")
			}
			return &schemapb.ValueField{Data: &schemapb.ValueField_DoubleData{DoubleData: val}}, nil
		case float32:
			if math.IsNaN(float64(val)) {
				return nil, merr.WrapErrParameterInvalidMsg("NaN double value not supported in scalar range boundary")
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
	case schemapb.DataType_Bool:
		av, aok := a.GetData().(*schemapb.ValueField_BoolData)
		bv, bok := b.GetData().(*schemapb.ValueField_BoolData)
		if !aok || !bok {
			return 0, merr.WrapErrDataIntegrityMsg("mismatched bool ValueField")
		}
		if av.BoolData == bv.BoolData {
			return 0, nil
		}
		if !av.BoolData && bv.BoolData {
			return -1, nil
		}
		return 1, nil
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		av, aok := a.GetData().(*schemapb.ValueField_IntData)
		bv, bok := b.GetData().(*schemapb.ValueField_IntData)
		if !aok || !bok {
			return 0, merr.WrapErrDataIntegrityMsg("mismatched int ValueField for dtype %s", dtype)
		}
		if dtype == schemapb.DataType_Int8 && (av.IntData < math.MinInt8 || av.IntData > math.MaxInt8 || bv.IntData < math.MinInt8 || bv.IntData > math.MaxInt8) {
			return 0, merr.WrapErrDataIntegrityMsg("int8 ValueField out of range [%d, %d]", math.MinInt8, math.MaxInt8)
		}
		if dtype == schemapb.DataType_Int16 && (av.IntData < math.MinInt16 || av.IntData > math.MaxInt16 || bv.IntData < math.MinInt16 || bv.IntData > math.MaxInt16) {
			return 0, merr.WrapErrDataIntegrityMsg("int16 ValueField out of range [%d, %d]", math.MinInt16, math.MaxInt16)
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

// ValidateScalarRanges checks that active ranges (1..384) have unique positive group IDs
// and cover the full scalar domain (-inf, +inf) cleanly without gaps or overlaps:
//
//	ranges[0]:   (-inf, b_1)     (lower_bound == nil)
//	ranges[i]:   [b_i, b_{i+1})
//	ranges[G-1]: [b_{G-1}, +inf) (upper_bound == nil)
func ValidateScalarRanges(dtype schemapb.DataType, ranges []*clusteringpb.ScalarGroupRange, invalid contractError) error {
	if !IsScalarClusterDataType(dtype) {
		return invalid("unsupported scalar cluster data type %s", dtype)
	}
	if len(ranges) == 0 || len(ranges) > MaxActiveClusterGroups {
		return invalid("invalid scalar cluster range count %d (must be 1..%d)", len(ranges), MaxActiveClusterGroups)
	}
	seen := make(map[int64]struct{}, len(ranges))
	var prev *clusteringpb.ScalarGroupRange
	for i, r := range ranges {
		if r == nil || r.GetGroupId() <= 0 {
			return invalid("invalid scalar cluster range at index %d", i)
		}
		if _, dup := seen[r.GetGroupId()]; dup {
			return invalid("duplicate scalar cluster group_id %d", r.GetGroupId())
		}
		seen[r.GetGroupId()] = struct{}{}
		if i == 0 {
			if r.GetLowerBound() != nil && r.GetLowerBound().GetData() != nil {
				return invalid("first scalar range must be unbounded below (-inf)")
			}
		} else {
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
			if cmp > 0 || (cmp == 0 && (!r.GetIncludeLower() || !r.GetIncludeUpper())) {
				return invalid("empty or inverted scalar range at index %d", i)
			}
		}
		prev = r
	}
	return nil
}

// ValidateSingleScalarRange checks that an individual group's ScalarGroupRange (active or draining)
// has valid boundary types and non-empty ordering when both bounds are finite.
func ValidateSingleScalarRange(dtype schemapb.DataType, expectedGroupID int64, r *clusteringpb.ScalarGroupRange, invalid contractError) error {
	if r == nil || r.GetGroupId() != expectedGroupID {
		return invalid("missing or mismatched scalar_range on group %d", expectedGroupID)
	}
	hasLo := r.GetLowerBound() != nil && r.GetLowerBound().GetData() != nil
	hasHi := r.GetUpperBound() != nil && r.GetUpperBound().GetData() != nil
	if hasLo {
		if _, err := CompareValueFields(dtype, r.GetLowerBound(), r.GetLowerBound()); err != nil {
			return invalid("invalid lower_bound on scalar group %d: %v", expectedGroupID, err)
		}
	}
	if hasHi {
		if _, err := CompareValueFields(dtype, r.GetUpperBound(), r.GetUpperBound()); err != nil {
			return invalid("invalid upper_bound on scalar group %d: %v", expectedGroupID, err)
		}
	}
	if hasLo && hasHi {
		cmp, err := CompareValueFields(dtype, r.GetLowerBound(), r.GetUpperBound())
		if err != nil {
			return invalid("invalid bounds on scalar group %d: %v", expectedGroupID, err)
		}
		if cmp > 0 || (cmp == 0 && (!r.GetIncludeLower() || !r.GetIncludeUpper())) {
			return invalid("empty or inverted scalar_range on group %d", expectedGroupID)
		}
	}
	return nil
}

// FindScalarGroupWithNullGroup routes a scalar value (or nil for NULL) to its active range index (-1 for pure-NULL is_null_group)
// and group_id in O(log G_w).
// - NULL values route strictly to nullGroupID (the dedicated pure-NULL is_null_group, which must be > 0 and disjoint from ranges).
// - IEEE-754 Float/Double NaN values route deterministically to the +inf last active group ranges[len(ranges)-1].
func FindScalarGroupWithNullGroup(
	dtype schemapb.DataType,
	ranges []*clusteringpb.ScalarGroupRange,
	nullGroupID int64,
	val any,
) (int, int64, error) {
	if len(ranges) == 0 {
		return -1, 0, merr.WrapErrDataIntegrityMsg("empty scalar cluster ranges")
	}
	if val == nil {
		if nullGroupID <= 0 {
			return -1, 0, merr.WrapErrDataIntegrityMsg("cannot route NULL scalar value without an active pure-NULL is_null_group (nullGroupID=%d)", nullGroupID)
		}
		for _, r := range ranges {
			if r.GetGroupId() == nullGroupID {
				return -1, 0, merr.WrapErrDataIntegrityMsg("pure-NULL scalar special group %d collides with active scalar range group", nullGroupID)
			}
		}
		return -1, nullGroupID, nil
	}
	if (dtype == schemapb.DataType_Float || dtype == schemapb.DataType_Double) && IsFloatNaNValue(val) {
		last := len(ranges) - 1
		return last, ranges[last].GetGroupId(), nil
	}
	vf, err := ScalarToValueField(dtype, val)
	if err != nil {
		return -1, 0, err
	}
	if len(ranges) == 1 {
		return 0, ranges[0].GetGroupId(), nil
	}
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

// ExtractStrictlyIncreasingQuantiles converts non-nil, non-NaN scalar samples to ValueField,
// sorts ascending, and extracts up to targetGroups-1 strictly increasing equal-depth split points.
func ExtractStrictlyIncreasingQuantiles(
	dtype schemapb.DataType,
	samples []any,
	targetGroups int,
) ([]*schemapb.ValueField, error) {
	if !IsScalarClusterDataType(dtype) {
		return nil, merr.WrapErrParameterInvalidMsg("unsupported scalar cluster dtype %s", dtype)
	}
	if targetGroups <= 1 {
		return nil, nil
	}
	if targetGroups > MaxActiveClusterGroups {
		targetGroups = MaxActiveClusterGroups
	}
	vfs := make([]*schemapb.ValueField, 0, len(samples))
	for _, s := range samples {
		if s == nil || ((dtype == schemapb.DataType_Float || dtype == schemapb.DataType_Double) && IsFloatNaNValue(s)) {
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
	if len(vfs) == 0 {
		return nil, nil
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
	splits := make([]*schemapb.ValueField, 0, targetGroups-1)
	n := len(vfs)
	prev := vfs[0]
	for g := 1; g < targetGroups; g++ {
		pos := (g * n) / targetGroups
		if pos >= n {
			break
		}
		cmp, err := CompareValueFields(dtype, prev, vfs[pos])
		if err != nil {
			return nil, err
		}
		if cmp >= 0 {
			// When a skewed or heavily-duplicated prefix (e.g. Bool [false, false, false, true, true])
			// places vfs[pos] <= prev, advance via binary search to the first value strictly > prev.
			var searchErr error
			rem := n - (pos + 1)
			if rem <= 0 {
				break
			}
			off := sort.Search(rem, func(k int) bool {
				c, e := CompareValueFields(dtype, prev, vfs[pos+1+k])
				if e != nil {
					searchErr = e
					return true
				}
				return c < 0
			})
			if searchErr != nil {
				return nil, searchErr
			}
			if off >= rem {
				break
			}
			pos = pos + 1 + off
		}
		splits = append(splits, vfs[pos])
		prev = vfs[pos]
	}
	return splits, nil
}

// BuildScalarRangesFromSamples constructs up to min(targetGroups, 384) ordered, full-domain-covering
// ScalarGroupRange buckets from scalar samples using equal-depth quantiles.
func BuildScalarRangesFromSamples(
	dtype schemapb.DataType,
	samples []any,
	targetGroups int,
	groupIDBegin int64,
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
	if targetGroups > MaxActiveClusterGroups {
		targetGroups = MaxActiveClusterGroups
	}
	splits, err := ExtractStrictlyIncreasingQuantiles(dtype, samples, targetGroups)
	if err != nil {
		return nil, err
	}
	if len(splits) == 0 {
		ranges := []*clusteringpb.ScalarGroupRange{{GroupId: groupIDBegin}}
		if err := ValidateScalarRanges(dtype, ranges, merr.WrapErrServiceInternalMsg); err != nil {
			return nil, err
		}
		return ranges, nil
	}
	numGroups := len(splits) + 1
	ranges := make([]*clusteringpb.ScalarGroupRange, numGroups)
	for i := range numGroups {
		r := &clusteringpb.ScalarGroupRange{
			GroupId: groupIDBegin + int64(i),
		}
		if i > 0 {
			r.LowerBound = proto.Clone(splits[i-1]).(*schemapb.ValueField)
			r.IncludeLower = true
		}
		if i < numGroups-1 {
			r.UpperBound = proto.Clone(splits[i]).(*schemapb.ValueField)
			r.IncludeUpper = false
		}
		ranges[i] = r
	}
	if err := ValidateScalarRanges(dtype, ranges, merr.WrapErrServiceInternalMsg); err != nil {
		return nil, err
	}
	return ranges, nil
}

// BuildInitialScalarGroupsFromSamples builds both sorted GroupState entries (allocating a dedicated
// pure-NULL is_null_group at groupIDBegin when allowNull is true, just like Vector Cluster Index)
// and active ScalarClusterSpec ranges for V=1 initialization.
func BuildInitialScalarGroupsFromSamples(
	dtype schemapb.DataType,
	samples []any,
	targetGroups int,
	groupIDBegin int64,
	allowNull bool,
) ([]*clusteringpb.GroupState, []*clusteringpb.ScalarGroupRange, error) {
	if groupIDBegin <= 0 {
		return nil, nil, merr.WrapErrServiceInternalMsg("nonpositive scalar group_id_begin %d", groupIDBegin)
	}
	rangeBegin := groupIDBegin
	maxNormal := MaxActiveClusterGroups
	if allowNull {
		rangeBegin = groupIDBegin + 1
		maxNormal = MaxActiveClusterGroups - 1
	}
	if targetGroups < 1 {
		targetGroups = 1
	}
	if targetGroups > maxNormal {
		targetGroups = maxNormal
	}
	ranges, err := BuildScalarRangesFromSamples(dtype, samples, targetGroups, rangeBegin)
	if err != nil {
		return nil, nil, err
	}
	extra := 0
	if allowNull {
		extra = 1
	}
	groups := make([]*clusteringpb.GroupState, 0, len(ranges)+extra)
	if allowNull {
		groups = append(groups, &clusteringpb.GroupState{
			GroupId:        groupIDBegin,
			DisableVersion: 0,
			IsNullGroup:    true,
		})
	}
	for _, r := range ranges {
		groups = append(groups, &clusteringpb.GroupState{
			GroupId:     r.GetGroupId(),
			ScalarRange: proto.Clone(r).(*clusteringpb.ScalarGroupRange),
		})
	}
	return groups, ranges, nil
}
