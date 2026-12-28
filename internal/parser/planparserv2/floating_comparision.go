package planparserv2

import "github.com/milvus-io/milvus/pkg/v3/util/typeutil"

// SQL scalar comparisons use the same order as numeric indexes: all NaNs
// compare equal and sort after every other number, including +Inf.
func floatingEqual(a, b float64) bool {
	return typeutil.ScalarEqual(a, b)
}

func floatingLess(a, b float64) bool {
	return typeutil.ScalarLess(a, b)
}
