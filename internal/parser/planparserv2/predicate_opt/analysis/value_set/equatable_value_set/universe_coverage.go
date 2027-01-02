package equatable_value_set

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Compares distinct entry count with universe size without enumeration or overflow.
func coversUniverse(typ *semantics.Type, count uint64) bool {
	switch typ.Kind() {
	case schemapb.DataType_Bool:
		return count == 2
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64:
		width, _ := typ.IntegerWidth()
		if width == 64 {
			// Its 2^64 values cannot fit in a Go slice or in count.
			return false
		}
		return count == uint64(1)<<width
	case schemapb.DataType_Timestamptz:
		// Signed microseconds have 2^64 possible values, more than count can hold.
		return false
	case schemapb.DataType_Float, schemapb.DataType_Double:
		width, _ := typ.FloatWidth()
		// Remove all NaN bit patterns, add one canonical NaN, and merge signed
		// zeros. For width w and fraction bits m: 2^w - 2^(m+1) + 2.
		if width == 32 {
			return count == 0xff000002
		}
		return count == 0xffe0000000000002
	case schemapb.DataType_VarChar:
		limit, bounded := typ.MaxBytes()
		if !bounded || count == 0 {
			return false
		}
		// Number of byte strings of length <= limit: 1 + 256 + ... + 256^limit.
		// Stop as soon as coverage is impossible. This also avoids overflow and
		// work proportional to arbitrarily large declared bounds.
		total := uint64(1)
		for length := uint64(0); length < limit; length++ {
			if total > (count-1)/256 {
				return false
			}
			total = total*256 + 1
		}
		return count == total
	default:
		assertions.True(false, "expected a supported scalar universe")
		return false
	}
}
