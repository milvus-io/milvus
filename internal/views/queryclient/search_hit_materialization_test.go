// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package queryclient

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func rankedInput(m *SearchHitMaterialization, topks, segments, offsets []int64, sources []uint32) *milvuspb.SearchResults {
	data := &schemapb.SearchResultData{Topks: topks, Scores: make([]float32, len(segments))}
	m.exact[data] = &internalpb.SearchHitLocations{
		SegmentIds: segments, SegmentOffsets: offsets, SourceIndices: sources,
	}
	return &milvuspb.SearchResults{Results: data}
}

func TestBindRankedFirstSourcePerQuery(t *testing.T) {
	m := NewSearchHitMaterialization(nil)
	// The same physical row (100, 5) occurs in every query, sometimes more
	// than once in a route. Only the first owner for that query should win.
	inputs := []*milvuspb.SearchResults{
		{Results: &schemapb.SearchResultData{Topks: []int64{0, 0, 0}}},
		rankedInput(m, []int64{0, 3, 1}, []int64{100, 100, 100, 200}, []int64{5, 5, 6, 7}, []uint32{0, 9, 2, 3}),
		rankedInput(m, []int64{1, 2, 1}, []int64{100, 100, 200, 100}, []int64{5, 5, 5, 5}, []uint32{4, 5, 6, 7}),
	}
	segments := []int64{100, 200, 100, 100, 100, 200, 100}
	offsets := []int64{5, 5, 5, 6, 5, 7, 5}
	dst := &schemapb.SearchResultData{Topks: []int64{1, 4, 2}, Scores: make([]float32, len(segments))}
	require.NoError(t, m.BindRanked(inputs, dst, segments, offsets))
	loc, err := m.Locations(dst)
	require.NoError(t, err)
	require.Equal(t, segments, loc.GetSegmentIds())
	require.Equal(t, offsets, loc.GetSegmentOffsets())
	require.Equal(t, []uint32{4, 6, 0, 2, 0, 3, 7}, loc.GetSourceIndices())

	empty := &schemapb.SearchResultData{Topks: []int64{0, 0, 0}}
	require.NoError(t, m.BindRanked(inputs, empty, nil, nil))
}

func TestBindRankedInvalidHits(t *testing.T) {
	m := NewSearchHitMaterialization(nil)
	first := rankedInput(m, []int64{1, 1}, []int64{1, 2}, []int64{5, 5}, []uint32{0, 1})
	for _, tc := range []struct {
		name    string
		topks   []int64
		offsets []int64
		wantErr string
	}{
		{"missing offset", []int64{1, 0}, nil, "invalid ranked physical hit count"},
		{"negative count", []int64{-1, 2}, []int64{5}, "invalid ranked query boundaries"},
		{"too many", []int64{1, 1}, []int64{5}, "invalid ranked query boundaries"},
		{"too few", []int64{0, 0}, []int64{5}, "incomplete ranked query boundaries"},
		{"wrong query", []int64{0, 1}, []int64{5}, "ranked Search lost its physical hit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := &schemapb.SearchResultData{Topks: tc.topks, Scores: []float32{1}}
			err := m.BindRanked([]*milvuspb.SearchResults{first}, dst, []int64{1}, tc.offsets)
			require.ErrorContains(t, err, tc.wantErr)
			require.NotContains(t, m.exact, dst)
		})
	}

	// Later routes must still be validated if an earlier one satisfies all hits.
	dst := &schemapb.SearchResultData{Topks: []int64{1, 0}, Scores: []float32{1}}
	bad := rankedInput(m, []int64{2, 0}, []int64{1}, []int64{5}, []uint32{1})
	bind := func() error {
		return m.BindRanked([]*milvuspb.SearchResults{first, bad}, dst, []int64{1}, []int64{5})
	}
	require.ErrorContains(t, bind(), "invalid physical hit query boundaries")
	delete(m.exact, bad.Results)
	require.ErrorIs(t, bind(), merr.ErrQueryViewNotReady)
}

func BenchmarkBindRanked(b *testing.B) {
	for _, topK := range []int{10, 100, 1024, 16384} {
		b.Run(fmt.Sprintf("2x%d", topK), func(b *testing.B) {
			m := NewSearchHitMaterialization(nil)
			inputs := make([]*milvuspb.SearchResults, 2)
			for i := range inputs {
				segments, offsets := make([]int64, topK), make([]int64, topK)
				for j := range offsets {
					segments[j], offsets[j] = int64(i+1), int64(j)
				}
				inputs[i] = rankedInput(m, []int64{int64(topK)}, segments, offsets, make([]uint32, topK))
			}
			// Bind the vector window and then its final page.
			n := min(topK, 100)
			window := &schemapb.SearchResultData{Topks: []int64{int64(n)}, Scores: make([]float32, n)}
			page := &schemapb.SearchResultData{Topks: []int64{10}, Scores: make([]float32, 10)}
			segments, offsets := make([]int64, n), make([]int64, n)
			for j := range offsets {
				segments[j], offsets[j] = int64(j%2+1), int64(topK-j-1)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := m.BindRanked(inputs, window, segments, offsets); err != nil {
					b.Fatal(err)
				}
				if err := m.BindRanked(inputs, page, segments[:10], offsets[:10]); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
