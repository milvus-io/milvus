package loadresource

import (
	"math"
	"strconv"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

func reopenArrayField(element schemapb.DataType, capacity int64) *schemapb.FieldSchema {
	return &schemapb.FieldSchema{
		FieldID: 100, DataType: schemapb.DataType_Array, ElementType: element,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: strconv.FormatInt(capacity, 10)}},
	}
}

func TestReopenArrayPackedPeak(t *testing.T) {
	// Use the same Binary representation and size measurement as the packed
	// writer. Small int64 values take one byte each in a ScalarField message.
	const rows, elements = 10, 1024
	data, err := proto.Marshal(&schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{
		LongData: &schemapb.LongArray{Data: make([]int64, elements)},
	}})
	require.NoError(t, err)
	builder := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	defer builder.Release()
	for range rows {
		builder.Append(data)
	}
	column := builder.NewArray()
	defer column.Release()
	encoded := storage.ActualSizeInBytes(column.Data())
	const decoded = rows * elements * 8
	require.Less(t, 2*encoded, uint64(decoded))
	field := reopenArrayField(schemapb.DataType_Int64, elements)
	field.Nullable = true
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
	log := &datapb.Binlog{EntriesNum: rows, MemorySize: int64(encoded)}
	group := &datapb.FieldBinlog{FieldID: 7, ChildFields: []int64{100}, Binlogs: []*datapb.Binlog{log}}
	v2 := &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV2, BinlogPaths: []*datapb.FieldBinlog{group}}
	v3 := &querypb.SegmentLoadInfo{
		StorageVersion: storage.StorageV3, NumOfRows: rows, ManifestPath: "manifest",
		Stats: &datapb.Statistics{LoadResource: storage.BuildLoadResourceStatistics(v2.BinlogPaths)},
	}
	check := func(info *querypb.SegmentLoadInfo, actions ReopenActions, mapped bool, payload uint64) {
		t.Helper()
		usage, reason, err := EstimateReopenResource(t.Context(), schema, info, actions, SegmentLoadingEstimateOptions{MmapScalarField: mapped}, nil)
		require.NoError(t, err)
		require.Empty(t, reason)
		const header = (2*rows + 1) * 4
		cache := payload + header + 56*rows
		resident := payload + header + 1 + (rows+7)/8
		want := SegmentResourceUsage{MemoryBytes: encoded + cache, DiskBytes: resident}
		if !mapped {
			want.MemoryBytes += resident
			want.DiskBytes = 0
		}
		require.Equal(t, want, usage)
	}
	binlogs := ReopenActions{Binlogs: []int64{7}}
	groups := ReopenActions{Groups: [][]int64{{100}, {100}}}
	check(v2, binlogs, false, decoded)
	check(v3, groups, true, decoded)

	// Sparse arrays must not reserve their entire schema capacity.
	field.TypeParams[0].Value = "4096"
	check(v2, binlogs, true, encoded*8)
	check(v3, groups, false, encoded*8)
	log.LogSize = log.MemorySize
	check(v2, binlogs, false, rows*4096*8)
}

func TestReopenArrayLayout(t *testing.T) {
	for _, tc := range []struct {
		element          schemapb.DataType
		width, expansion uint64
	}{
		{schemapb.DataType_Bool, 1, 1},
		{schemapb.DataType_Int8, 4, 4},
		{schemapb.DataType_Int16, 4, 4},
		{schemapb.DataType_Int32, 4, 4},
		{schemapb.DataType_Int64, 8, 8},
		{schemapb.DataType_Float, 4, 1},
		{schemapb.DataType_Double, 8, 1},
		{schemapb.DataType_VarChar, 14, 2},
	} {
		t.Run(tc.element.String(), func(t *testing.T) {
			field := reopenArrayField(tc.element, 20)
			field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.MaxLengthKey, Value: "10"})
			var layout reopenArrayLayout
			require.True(t, layout.add(field))
			require.Equal(t, tc.width*20, layout.bytesPerRow)
			require.Equal(t, tc.expansion, layout.expansion)
		})
	}
}

func TestReopenArrayMixedGroup(t *testing.T) {
	first := reopenArrayField(schemapb.DataType_Int64, 1024)
	second := reopenArrayField(schemapb.DataType_Int16, 1024)
	second.FieldID = 101
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		first, second, {FieldID: 102, DataType: schemapb.DataType_Int64},
	}}
	log := &datapb.Binlog{EntriesNum: 1, MemorySize: 100}
	group := &datapb.FieldBinlog{FieldID: 20, ChildFields: []int64{100, 101, 102}, Binlogs: []*datapb.Binlog{log}}
	var usage SegmentResourceUsage
	require.True(t, chargeReopenColumn(&usage, schema, group, SegmentLoadingEstimateOptions{}))
	// One group decode, scalar heap, two array headers and caches. The two
	// heap arrays together can expand by at most 8x the shared Arrow bytes.
	require.Equal(t, SegmentResourceUsage{MemoryBytes: 100 + 100 + 2*(56+12+13) + 2*800}, usage)
	second.TypeParams = append(second.TypeParams, &commonpb.KeyValuePair{Key: common.MmapEnabledKey, Value: "true"})
	usage = SegmentResourceUsage{}
	require.True(t, chargeReopenColumn(&usage, schema, group, SegmentLoadingEstimateOptions{}))
	// The eager projection can map all targets. A lazy subset can still
	// allocate on the heap. Both share a single decode and writer cache.
	require.Equal(t, SegmentResourceUsage{MemoryBytes: 100 + 100 + 2*(56+12+13) + 2*800, DiskBytes: 100 + 2*13 + 800}, usage)
}

func TestReopenArrayFallback(t *testing.T) {
	field := reopenArrayField(schemapb.DataType_Int64, 32)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
	log := &datapb.Binlog{MemorySize: 10}
	group := &datapb.FieldBinlog{FieldID: 100, Binlogs: []*datapb.Binlog{log}}
	check := func(usage SegmentResourceUsage) {
		t.Helper()
		require.False(t, chargeReopenColumn(&usage, schema, group, SegmentLoadingEstimateOptions{MmapScalarField: true}))
	}
	check(SegmentResourceUsage{})
	log.EntriesNum = math.MaxInt64
	check(SegmentResourceUsage{})
	log.EntriesNum = 1
	check(SegmentResourceUsage{DiskBytes: math.MaxUint64})
	check(SegmentResourceUsage{MemoryBytes: math.MaxUint64 - 10})
	field.ElementNullable = true
	check(SegmentResourceUsage{})
	field.ElementNullable = false
	field.ElementType = schemapb.DataType_JSON
	check(SegmentResourceUsage{})
	field.ElementType = schemapb.DataType_VarChar
	check(SegmentResourceUsage{})
	field.ElementType = schemapb.DataType_Int64
	field.TypeParams[0].Value = strconv.FormatInt(math.MaxInt64, 10)
	check(SegmentResourceUsage{})
	field.TypeParams = nil
	check(SegmentResourceUsage{})
}
