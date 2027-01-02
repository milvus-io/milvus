package equatable_value_set

import (
	"cmp"
	"math"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/internal/scalar"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Stores immutable unique entries. Supported scalar domains keep raw typed
// payloads so comparisons and merges avoid Value indirection and oneof access;
// other domains fall back to normalized Values.
type valueArray struct {
	// Scalar domain shared by every entry.
	kind schemapb.DataType
	// Whether binary search and ordered merges apply.
	ordered bool
	// Raw payload, one of []bool, []int64, []float64, []string, or []*semantics.Value.
	payload any
}

// hasTypedStorage reports whether kind has an efficient native payload.
func hasTypedStorage(kind schemapb.DataType) bool {
	switch kind {
	case schemapb.DataType_Bool, schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32,
		schemapb.DataType_Int64, schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_VarChar:
		return true
	default:
		return false
	}
}

// emptyPayload returns a typed empty payload for the array's element type so every
// valueArray owns a concrete slice rather than a nil interface; typed merges assert
// on the payload.
func emptyPayload(elemType *semantics.Type) any {
	switch kind := elemType.Kind(); kind {
	case schemapb.DataType_Bool:
		return []bool{}
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64:
		return []int64{}
	case schemapb.DataType_Float, schemapb.DataType_Double:
		return []float64{}
	case schemapb.DataType_VarChar:
		return []string{}
	default:
		// Fallback payloads hold normalized Values regardless of element type.
		return []*semantics.Value{}
	}
}

// newValueArray normalizes and deduplicates input entries under typ's domain,
// storing typed payloads for supported kinds and Values otherwise.
func newValueArray(typ *semantics.Type, input []*semantics.Value) (valueArray, error) {
	kind := typ.Kind()
	ordered := kind != schemapb.DataType_Bool
	result := valueArray{kind: kind, ordered: ordered}
	if !hasTypedStorage(kind) {
		values := make([]*semantics.Value, 0, len(input))
		for i, v := range input {
			normalized, err := scalar.Normalize(typ, v)
			if err != nil {
				return valueArray{}, merr.Wrapf(err, "value set: element %d", i)
			}
			if ordered || !containsValues(values, normalized) {
				values = append(values, normalized)
			}
		}
		if ordered {
			values = sortUniqueValues(values, len(input))
		}
		result.payload = values
		return result, nil
	}
	switch kind {
	case schemapb.DataType_Bool:
		bools := make([]bool, 0, 2)
		for i, v := range input {
			if err := scalar.Check(typ, v); err != nil {
				return valueArray{}, merr.Wrapf(err, "value set: element %d", i)
			}
			b := v.Bool()
			if !slices.Contains(bools, b) {
				bools = append(bools, b)
			}
		}
		result.payload = bools
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64:
		ints := make([]int64, 0, len(input))
		for i, v := range input {
			if err := scalar.Check(typ, v); err != nil {
				return valueArray{}, merr.Wrapf(err, "value set: element %d", i)
			}
			ints = append(ints, v.Integer())
		}
		result.payload = compactInts(ints, len(input))
	case schemapb.DataType_Float, schemapb.DataType_Double:
		floats := make([]float64, 0, len(input))
		for i, v := range input {
			if err := scalar.Check(typ, v); err != nil {
				return valueArray{}, merr.Wrapf(err, "value set: element %d", i)
			}
			f := v.Float()
			if f == 0 && math.Signbit(f) {
				f = 0
			}
			floats = append(floats, f)
		}
		result.payload = compactFloats(floats, len(input))
	case schemapb.DataType_VarChar:
		strs := make([]string, 0, len(input))
		for i, v := range input {
			if err := scalar.Check(typ, v); err != nil {
				return valueArray{}, merr.Wrapf(err, "value set: element %d", i)
			}
			strs = append(strs, v.VarChar())
		}
		result.payload = compactStrings(strs, len(input))
	}
	return result, nil
}

// containsValues reports whether fallback values already include v.
func containsValues(values []*semantics.Value, v *semantics.Value) bool {
	for _, existing := range values {
		if existing.Equal(v) {
			return true
		}
	}
	return false
}

// Sorts and deduplicates ordered fallback Values in place.
func sortUniqueValues(values []*semantics.Value, n int) []*semantics.Value {
	slices.SortFunc(values, scalar.Compare)
	values = slices.CompactFunc(values, func(x, y *semantics.Value) bool { return scalar.Compare(x, y) == 0 })
	if len(values) < n {
		values = slices.Clone(values)
	}
	return values
}

// Sorts and deduplicates int payloads, retaining a tight backing array only when duplicates were removed.
func compactInts(ints []int64, n int) []int64 {
	slices.SortFunc(ints, cmp.Compare[int64])
	ints = slices.Compact(ints)
	if len(ints) < n {
		ints = slices.Clone(ints)
	}
	return ints
}

// Sorts and deduplicates float payloads under the NaN-last, zero-equal order.
func compactFloats(floats []float64, n int) []float64 {
	slices.SortFunc(floats, scalar.CompareFloat)
	floats = slices.CompactFunc(floats, func(x, y float64) bool { return scalar.CompareFloat(x, y) == 0 })
	if len(floats) < n {
		floats = slices.Clone(floats)
	}
	return floats
}

// Sorts and deduplicates varchar payloads.
func compactStrings(strs []string, n int) []string {
	slices.SortFunc(strs, cmp.Compare[string])
	strs = slices.Compact(strs)
	if len(strs) < n {
		strs = slices.Clone(strs)
	}
	return strs
}

// Reports the number of stored entries.
func (a valueArray) count() int {
	switch p := a.payload.(type) {
	case []bool:
		return len(p)
	case []int64:
		return len(p)
	case []float64:
		return len(p)
	case []string:
		return len(p)
	case []*semantics.Value:
		return len(p)
	default:
		return 0
	}
}

// valueAt materializes the i-th stored entry as a Value under typ. Materializing
// allocates; prefer raw payload access in hot comparisons and merges.
func (a valueArray) valueAt(typ *semantics.Type, i int) *semantics.Value {
	switch p := a.payload.(type) {
	case []bool:
		return semantics.NewBool(typ, p[i])
	case []int64:
		return semantics.NewInteger(typ, p[i])
	case []float64:
		return semantics.NewFloat(typ, p[i])
	case []string:
		return semantics.NewVarChar(typ, p[i])
	case []*semantics.Value:
		return p[i]
	default:
		return nil
	}
}

// appendRaw copies the i-th raw entry into dst, preserving normalization and order.
func (a valueArray) appendRaw(dst *valueArray, i int) {
	switch p := a.payload.(type) {
	case []bool:
		bools, _ := dst.payload.([]bool)
		dst.payload = append(bools, p[i])
	case []int64:
		ints, _ := dst.payload.([]int64)
		dst.payload = append(ints, p[i])
	case []float64:
		floats, _ := dst.payload.([]float64)
		dst.payload = append(floats, p[i])
	case []string:
		strs, _ := dst.payload.([]string)
		dst.payload = append(strs, p[i])
	case []*semantics.Value:
		values, _ := dst.payload.([]*semantics.Value)
		dst.payload = append(values, p[i])
	}
}

func (a valueArray) contains(v *semantics.Value) bool {
	switch p := a.payload.(type) {
	case []bool:
		return slices.Contains(p, v.Bool())
	case []int64:
		_, found := slices.BinarySearchFunc(p, v.Integer(), cmp.Compare[int64])
		return found
	case []float64:
		_, found := slices.BinarySearchFunc(p, v.Float(), scalar.CompareFloat)
		return found
	case []string:
		_, found := slices.BinarySearchFunc(p, v.VarChar(), cmp.Compare[string])
		return found
	case []*semantics.Value:
		if a.ordered {
			_, found := slices.BinarySearchFunc(p, v, scalar.Compare)
			return found
		}
		for _, existing := range p {
			if existing.Equal(v) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func (a valueArray) union(b valueArray) valueArray {
	if a.count() == 0 {
		return b
	}
	if b.count() == 0 {
		return a
	}
	result := valueArray{kind: a.kind, ordered: a.ordered}
	switch ap := a.payload.(type) {
	case []bool:
		bp := b.payload.([]bool)
		bools := append([]bool{}, ap...)
		for _, v := range bp {
			if !slices.Contains(ap, v) {
				bools = append(bools, v)
			}
		}
		result.payload = bools
	case []int64:
		result.payload = merge(ap, b.payload.([]int64), cmp.Compare[int64])
	case []float64:
		result.payload = merge(ap, b.payload.([]float64), scalar.CompareFloat)
	case []string:
		result.payload = merge(ap, b.payload.([]string), cmp.Compare[string])
	case []*semantics.Value:
		result.payload = merge(ap, b.payload.([]*semantics.Value), scalar.Compare)
	}
	return result
}

// Counts shared entries without constructing a temporary set.
func (a valueArray) intersectionSize(b valueArray) int {
	switch ap := a.payload.(type) {
	case []bool:
		shared := 0
		for _, v := range ap {
			if slices.Contains(b.payload.([]bool), v) {
				shared++
			}
		}
		return shared
	case []int64:
		return intersectionSizeMerge(ap, b.payload.([]int64), cmp.Compare[int64])
	case []float64:
		return intersectionSizeMerge(ap, b.payload.([]float64), scalar.CompareFloat)
	case []string:
		return intersectionSizeMerge(ap, b.payload.([]string), cmp.Compare[string])
	case []*semantics.Value:
		return intersectionSizeMerge(ap, b.payload.([]*semantics.Value), scalar.Compare)
	default:
		return 0
	}
}

// Retains entries shared with b in the same relative order.
func (a valueArray) intersect(b valueArray) valueArray {
	result := valueArray{kind: a.kind, ordered: a.ordered}
	switch ap := a.payload.(type) {
	case []bool:
		bp := b.payload.([]bool)
		bools := make([]bool, 0, min(len(ap), len(bp)))
		for _, v := range ap {
			if slices.Contains(bp, v) {
				bools = append(bools, v)
			}
		}
		result.payload = bools
	case []int64:
		result.payload = intersectMerge(ap, b.payload.([]int64), cmp.Compare[int64])
	case []float64:
		result.payload = intersectMerge(ap, b.payload.([]float64), scalar.CompareFloat)
	case []string:
		result.payload = intersectMerge(ap, b.payload.([]string), cmp.Compare[string])
	case []*semantics.Value:
		result.payload = intersectMerge(ap, b.payload.([]*semantics.Value), scalar.Compare)
	}
	return result
}

// Retains entries absent from b in the same relative order.
func (a valueArray) difference(b valueArray) valueArray {
	if b.count() == 0 {
		return a
	}
	result := valueArray{kind: a.kind, ordered: a.ordered}
	switch ap := a.payload.(type) {
	case []bool:
		bp := b.payload.([]bool)
		bools := make([]bool, 0, len(ap))
		for _, v := range ap {
			if !slices.Contains(bp, v) {
				bools = append(bools, v)
			}
		}
		result.payload = bools
	case []int64:
		result.payload = differenceMerge(ap, b.payload.([]int64), cmp.Compare[int64])
	case []float64:
		result.payload = differenceMerge(ap, b.payload.([]float64), scalar.CompareFloat)
	case []string:
		result.payload = differenceMerge(ap, b.payload.([]string), cmp.Compare[string])
	case []*semantics.Value:
		result.payload = differenceMerge(ap, b.payload.([]*semantics.Value), scalar.Compare)
	}
	return result
}

// merge emits the sorted union of sorted unique inputs, sharing immutable entries.
func merge[T any](a, b []T, compare func(T, T) int) []T {
	result := make([]T, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch c := compare(a[i], b[j]); {
		case c < 0:
			result = append(result, a[i])
			i++
		case c > 0:
			result = append(result, b[j])
			j++
		default:
			result = append(result, a[i])
			i++
			j++
		}
	}
	result = append(result, a[i:]...)
	result = append(result, b[j:]...)
	return result
}

// intersectMerge emits the sorted intersection of sorted unique inputs.
func intersectMerge[T any](a, b []T, compare func(T, T) int) []T {
	result := make([]T, 0, min(len(a), len(b)))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch c := compare(a[i], b[j]); {
		case c < 0:
			i++
		case c > 0:
			j++
		default:
			result = append(result, a[i])
			i++
			j++
		}
	}
	return result
}

// differenceMerge emits the sorted difference of sorted unique inputs.
func differenceMerge[T any](a, b []T, compare func(T, T) int) []T {
	result := make([]T, 0, len(a))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch c := compare(a[i], b[j]); {
		case c < 0:
			result = append(result, a[i])
			i++
		case c > 0:
			j++
		default:
			i++
			j++
		}
	}
	result = append(result, a[i:]...)
	return result
}

// intersectionSizeMerge counts shared entries of sorted unique inputs.
func intersectionSizeMerge[T any](a, b []T, compare func(T, T) int) int {
	shared := 0
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch c := compare(a[i], b[j]); {
		case c < 0:
			i++
		case c > 0:
			j++
		default:
			shared++
			i++
			j++
		}
	}
	return shared
}
