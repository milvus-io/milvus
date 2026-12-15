package agg

import (
	"fmt"
	"hash/maphash"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func stringCountFields(keys []string, values []int64) []*schemapb.FieldData {
	return []*schemapb.FieldData{
		{FieldId: 1, FieldName: "category", Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: keys}}},
		}},
		{FieldName: "count(*)", Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}},
		}},
	}
}

func stringCountReducer(limit int64) *GroupAggReducer {
	return NewGroupAggReducer([]int64{1}, []*planpb.Aggregate{{Op: planpb.AggregateOp_count}}, limit, makeTestSchema())
}

func TestStringCountsMerge(t *testing.T) {
	a := stringCountFields([]string{"", "ignore", "a", "x", "unseen"}, []int64{1, 2, 8, 6, 15})
	typeutil.SetFieldDataValidData(a[0], []bool{true, false, true, true, true})
	typeutil.SetFieldDataValidData(a[1], []bool{true, true, true, true, false})
	b := stringCountFields([]string{"b", "x", "", "unseen", "only-null"}, []int64{8, 6, 4, 5, 18})
	typeutil.SetFieldDataValidData(b[0], []bool{true, true, false, true, true})
	typeutil.SetFieldDataValidData(b[1], []bool{true, true, true, true, false})
	decoder := stringCountReducer(-1)
	first, err := decoder.DecodePartial(a, 100)
	require.NoError(t, err)
	second, err := decoder.DecodePartial(b, 200)
	require.NoError(t, err)
	parts := []*PartialAggregationResult{first, second}
	check := func(res *PartialAggregationResult) {
		require.Equal(t, int64(300), res.GetAllRetrieveCount())
		fields := res.GetFieldDatas()
		require.Equal(t, "category", fields[0].GetFieldName())
		require.Equal(t, "count(*)", fields[1].GetFieldName())
		keys := fields[0].GetScalars().GetStringData().GetData()
		values := fields[1].GetScalars().GetLongData().GetData()
		valid := typeutil.GetFieldDataValidData(fields[0])
		available := typeutil.GetFieldDataValidData(fields[1])
		require.Len(t, keys, 7)
		require.Len(t, valid, len(keys))
		require.Len(t, available, len(keys))
		got := map[string]int64{}
		for i, key := range keys {
			if !valid[i] {
				key = "NULL"
			}
			require.Equal(t, key != "only-null", available[i])
			got[key] = values[i]
		}
		require.Equal(t, map[string]int64{"": 1, "NULL": 6, "a": 8, "b": 8, "x": 12, "unseen": 5, "only-null": 0}, got)
	}
	for _, limit := range []int64{-1, 20} {
		reducer := stringCountReducer(limit)
		require.Equal(t, limit == -1, reducer.useStringCounts(a))
		result, err := reducer.Merge(t.Context(), parts)
		require.NoError(t, err)
		check(result)
	}
	buffer := stringCountReducer(-1).NewBuffer()
	require.NoError(t, buffer.Merge(parts[:1]))
	before, err := buffer.Result()
	require.NoError(t, err)
	require.NoError(t, buffer.Merge(parts[1:]))
	after, err := buffer.Result()
	require.NoError(t, err)
	check(after)
	require.Len(t, before.GetFieldDatas()[0].GetScalars().GetStringData().GetData(), 5)
	require.Equal(t, []int64{1, 2, 8, 6, 15}, a[1].GetScalars().GetLongData().GetData())
}

func TestStringCountsLimitsAndValidation(t *testing.T) {
	var counts stringCounts
	merge := func(fields []*schemapb.FieldData, limit int64) error {
		return counts.merge([]*PartialAggregationResult{newPartialAggregationResult(fields, 0)}, limit)
	}
	require.NoError(t, merge(stringCountFields([]string{"a", "b"}, []int64{1, 2}), 2))
	require.NoError(t, merge(stringCountFields([]string{"b"}, []int64{3}), 2))
	extra := stringCountFields([]string{"a"}, []int64{1})
	typeutil.SetFieldDataValidData(extra[0], []bool{false})
	require.ErrorContains(t, merge(extra, 2), "too many groups (3)")
	for _, fields := range [][]*schemapb.FieldData{
		nil,
		stringCountFields([]string{"bad"}, nil),
		{nil, nil},
	} {
		require.Error(t, merge(fields, 2))
	}
	for i := range 2 {
		bad := stringCountFields([]string{"a", "b"}, []int64{1, 2})
		typeutil.SetFieldDataValidData(bad[i], []bool{true})
		require.Error(t, merge(bad, 2))
	}
	require.False(t, makeGroupAggReducer().useStringCounts(extra))
	require.False(t, stringCountReducer(0).useStringCounts(extra))
	for _, cols := range [][]*schemapb.FieldData{nil, {extra[1], extra[1]}, {extra[0], extra[0]}} {
		require.False(t, stringCountReducer(-1).useStringCounts(cols))
	}
	multiple := NewGroupAggReducer([]int64{1, 2}, []*planpb.Aggregate{{Op: planpb.AggregateOp_count}}, -1, makeTestSchema())
	require.False(t, multiple.useStringCounts(extra))
}

// Route a large first chunk through the normal reducer, then merge a tiny
// chunk with an existing key. The partitioning must survive the size change.
func TestStringCountsLargeThenSmall(t *testing.T) {
	const rows = 1 << 16
	keys := make([]string, rows)
	values := make([]int64, rows)
	for i := range keys {
		keys[i] = fmt.Sprintf("key%d", i)
		values[i] = 1
	}
	reducer := stringCountReducer(-1)
	part, err := reducer.DecodePartial(stringCountFields(keys, values), rows)
	require.NoError(t, err)
	update, err := reducer.DecodePartial(stringCountFields([]string{keys[0]}, []int64{9}), 9)
	require.NoError(t, err)
	buffer := reducer.NewBuffer()
	require.NoError(t, buffer.Merge([]*PartialAggregationResult{part, part}))
	require.NoError(t, buffer.Merge([]*PartialAggregationResult{update}))
	result, err := buffer.Result()
	require.NoError(t, err)
	require.Equal(t, int64(rows*2+9), result.GetAllRetrieveCount())
	fields := result.GetFieldDatas()
	got := fields[0].GetScalars().GetStringData().GetData()
	counts := fields[1].GetScalars().GetLongData().GetData()
	require.Len(t, got, rows)
	require.Len(t, counts, rows)
	for i, key := range got {
		want := int64(2)
		if key == keys[0] {
			want += 9
		}
		if counts[i] != want {
			t.Fatalf("key %s got %d, want %d", key, counts[i], want)
		}
	}
}

func TestStringCountsAcrossShards(t *testing.T) {
	// Force parallel routing even on a single-core test runner.
	counts := &stringCounts{seed: maphash.MakeSeed(), shards: make([]countShard, 3)}
	for i := range counts.shards {
		counts.shards[i].sums = make(map[string]int64)
	}
	reducer := stringCountReducer(-1)
	want := make(map[string]int64, 1002)
	parts := make([]*PartialAggregationResult, 4)
	for part := range parts {
		keys := make([]string, 1002)
		values := make([]int64, len(keys))
		valid := make([]bool, len(keys))
		for i := range keys {
			keys[i] = fmt.Sprintf("key%d", (i+part)%1000)
			values[i] = int64((part + 1) * (i + 3))
			valid[i] = true
		}
		keys[1000] = ""
		valid[1001] = false
		fields := stringCountFields(keys, values)
		typeutil.SetFieldDataValidData(fields[0], valid)
		for i, key := range keys {
			if !valid[i] {
				key = "NULL"
			}
			want[key] += values[i]
		}
		partial, err := reducer.DecodePartial(fields, 1002)
		require.NoError(t, err)
		parts[part] = partial
	}
	require.NoError(t, counts.merge(parts[:2], 1002))
	require.NoError(t, counts.merge(parts[2:], 1002))
	fields := counts.result(parts[0].GetFieldDatas())
	require.Len(t, fields[0].GetScalars().GetStringData().GetData(), 1002)
	got := make(map[string]int64, 1002)
	for i, key := range fields[0].GetScalars().GetStringData().GetData() {
		if !typeutil.GetFieldDataValidData(fields[0])[i] {
			key = "NULL"
		}
		got[key] = fields[1].GetScalars().GetLongData().GetData()[i]
	}
	require.Equal(t, want, got)
	require.ErrorContains(t, counts.merge(parts[:1], 1001), "too many groups (1002)")
	extra, err := reducer.DecodePartial(stringCountFields([]string{"new"}, []int64{1}), 1)
	require.NoError(t, err)
	require.ErrorContains(t, counts.merge([]*PartialAggregationResult{extra}, 1002), "too many groups (1003)")
	require.Equal(t, int64(1002), counts.groups.Load())
	require.Len(t, counts.result(parts[0].GetFieldDatas())[0].GetScalars().GetStringData().GetData(), 1002)
}

func BenchmarkMergeStringCounts(b *testing.B) {
	for _, tc := range []struct {
		name    string
		rows    int
		overlap bool
	}{
		{"small", 32, true},
		{"shared", 4096, true},
		{"disjoint", 4096, false},
		{"large", 65536, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			reducer := stringCountReducer(-1)
			parts := make([]*PartialAggregationResult, 4)
			for part := range parts {
				keys := make([]string, tc.rows)
				counts := make([]int64, tc.rows)
				offset := 0
				if !tc.overlap {
					offset = part * tc.rows
				}
				for i := range keys {
					keys[i] = fmt.Sprintf("key%08d", i+offset)
					counts[i] = int64(part + 1)
				}
				p, err := reducer.DecodePartial(stringCountFields(keys, counts), int64(tc.rows))
				if err != nil {
					b.Fatal(err)
				}
				parts[part] = p
			}
			want := tc.rows
			if !tc.overlap {
				want *= len(parts)
			}
			b.ReportAllocs()
			for b.Loop() {
				result, err := reducer.Merge(b.Context(), parts)
				if err != nil || len(result.GetFieldDatas()[1].GetScalars().GetLongData().GetData()) != want {
					b.Fatal("invalid merge", err)
				}
			}
		})
	}
}
