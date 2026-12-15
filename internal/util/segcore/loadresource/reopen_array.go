package loadresource

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/parameterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// The packed writer counts Arrow Binary bytes, including serialized ScalarField
// messages. Bound all arrays sharing a storage policy together so the same
// encoded group is not expanded once per field.
type reopenArrayLayout struct {
	fields, nullable uint64
	bytesPerRow      uint64
	expansion        uint64
}

func (a *reopenArrayLayout) add(field *schemapb.FieldSchema) bool {
	if typeutil.IsNativeListArrayField(field) {
		return false
	}
	capacity, err := parameterutil.GetMaxCapacity(field)
	if err != nil || capacity <= 0 {
		return false
	}
	var width, expansion uint64
	switch field.GetElementType() {
	case schemapb.DataType_Bool:
		width, expansion = 1, 1
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		// Array.h stores all three as int32. A packed varint can be one byte.
		width, expansion = 4, 4
	case schemapb.DataType_Int64:
		width, expansion = 8, 8
	case schemapb.DataType_Float:
		width, expansion = 4, 1
	case schemapb.DataType_Double:
		width, expansion = 8, 1
	case schemapb.DataType_String, schemapb.DataType_VarChar:
		length, err := parameterutil.GetMaxLength(field)
		if err != nil || length <= 0 {
			return false
		}
		// A string has at least two wire bytes (tag and length) and one
		// uint32 offset in each of the cached and resident arrays.
		width, expansion = uint64(length)+4, 2
	default:
		return false
	}
	if uint64(capacity) > (math.MaxUint64-a.bytesPerRow)/width {
		return false
	}
	a.bytesPerRow += uint64(capacity) * width
	a.expansion = max(a.expansion, expansion)
	a.fields++
	if field.GetNullable() {
		a.nullable++
	}
	return true
}

// Saturate each independent upper bound before taking their minimum.
func arrayProduct(x, y uint64) uint64 {
	if y != 0 && x > math.MaxUint64/y {
		return math.MaxUint64
	}
	return x * y
}

func (a *reopenArrayLayout) charge(usage *SegmentResourceUsage, log *datapb.Binlog, mapped bool) bool {
	if a.fields == 0 {
		return true
	}
	if log.GetEntriesNum() <= 0 {
		return false
	}
	rows := uint64(log.GetEntriesNum())
	payload := arrayProduct(rows, a.bytesPerRow)
	// The catalog may backfill MemorySize from the compressed log size.
	if log.GetMemorySize() != log.GetLogSize() {
		payload = min(payload, arrayProduct(uint64(log.GetMemorySize()), a.expansion))
	}

	// ArrayChunkWriter keeps a milvus::Array per row and the interleaved
	// uint32 offsets/lengths plus a final offset until the target is written.
	const cachedArrayBytes = 56 // sizeof(milvus::Array) on 64-bit platforms
	if rows > math.MaxUint64/cachedArrayBytes {
		return false
	}
	header := 8*rows + 4
	if !addPeak(usage, arrayProduct(a.fields, cachedArrayBytes*rows), 0) ||
		!addPeak(usage, arrayProduct(a.fields, header), 0) ||
		!addPeak(usage, payload, 0) {
		return false
	}
	// Only the target can be mapped. It includes the header, one padding
	// byte per array chunk and a validity bitmap for each nullable field.
	target := &usage.MemoryBytes
	if mapped {
		target = &usage.DiskBytes
	}
	for _, n := range []uint64{payload, arrayProduct(a.fields, header+1), arrayProduct(a.nullable, (rows+7)/8)} {
		if n > math.MaxUint64-*target {
			return false
		}
		*target += n
	}
	return true
}
