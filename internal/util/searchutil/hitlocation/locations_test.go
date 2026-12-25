package hitlocation

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestValidate(t *testing.T) {
	require.NoError(t, Validate(nil, 1))
	require.NoError(t, Validate(&internalpb.SearchHitLocations{}, 0))
	for _, tc := range []struct {
		name         string
		ids, offsets []int64
		sources      []uint32
	}{
		{"missing segment", nil, []int64{0}, nil},
		{"missing offset", []int64{1}, nil, nil},
		{"negative offset", []int64{1}, []int64{-1}, nil},
		{"extra source", []int64{1}, []int64{0}, []uint32{0, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			loc := &internalpb.SearchHitLocations{SegmentIds: tc.ids, SegmentOffsets: tc.offsets, SourceIndices: tc.sources}
			require.ErrorIs(t, Validate(loc, 1), merr.ErrServiceInternal)
		})
	}
}

func TestBuilderSourceIndices(t *testing.T) {
	worker := &internalpb.SearchHitLocations{SegmentIds: []int64{10}, SegmentOffsets: []int64{0}}
	proxy := &internalpb.SearchHitLocations{SegmentIds: []int64{20}, SegmentOffsets: []int64{1}, SourceIndices: []uint32{0}}
	for _, loc := range []*internalpb.SearchHitLocations{worker, proxy} {
		var b Builder
		b.Append(loc, 0)
		b.Append(loc, 0)
		require.NotNil(t, b.Locations())
		require.NoError(t, Validate(b.Locations(), 2))
		if loc == proxy {
			require.Equal(t, []uint32{0, 0}, b.Locations().SourceIndices)
		} else {
			require.Empty(t, b.Locations().SourceIndices)
		}
	}
	for _, tc := range []struct {
		name          string
		first, second *internalpb.SearchHitLocations
	}{
		{"missing first location", nil, worker},
		{"missing later location", proxy, nil},
		{"sources added", worker, proxy},
		{"sources dropped", proxy, worker},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b Builder
			b.Append(tc.first, 0)
			b.Append(tc.second, 0)
			b.Append(proxy, 0)
			require.Nil(t, b.Locations())
		})
	}
}
