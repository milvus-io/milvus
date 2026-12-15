// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clusterquery

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
)

// Replay the same dense offsets per query to isolate the router from ANN.
// In the skewed case, the only high-fanout group is outside the selection.
func BenchmarkRouteHintBudget(b *testing.B) {
	for _, tc := range []struct {
		name                 string
		clusters, probes, nq int
		skew                 bool
	}{
		{"small", 512, 45, 1, false},
		{"small", 512, 45, 8, false},
		{"small", 512, 45, 16, false},
		{"small", 512, 45, 32, false},
		{"uniform", 611250, 61125, 8, false},
		{"uniform", 611250, 61125, 9, false},
		{"uniform", 611250, 61125, 16, false},
		{"uniform", 611250, 61125, 18, false},
		{"skewed", 611250, 61125, 9, true},
		{"skewed", 611250, 61125, 16, true},
	} {
		b.Run(fmt.Sprintf("%s/NQ=%d", tc.name, tc.nq), func(b *testing.B) {
			vecs := make([][]byte, tc.nq)
			for i := range vecs {
				vecs[i] = encodeFP32Vec(1, 0)
			}
			req := buildTestSearchRequest(b, "COSINE", fmt.Sprintf(`{"nprobe":%d}`, tc.probes), 10, vecs...)
			const groups = 256
			states := make([]*clusteringpb.GroupState, groups)
			gids := make([]int64, tc.clusters)
			cids := make([]int32, tc.clusters)
			for g := range states {
				states[g] = &clusteringpb.GroupState{GroupId: int64(g + 1)}
			}
			for i := range gids {
				state := states[i*groups/tc.clusters]
				state.TotalCentroids++
				gids[i], cids[i] = state.GroupId, int32(state.TotalCentroids)
			}
			topo, err := clusterutil.NewVectorTopology(gids, cids, nil)
			require.NoError(b, err)
			visible := make([]Segment, 0, 512)
			for g, state := range states {
				members := 2
				if tc.skew {
					members = 1
					if g == groups-1 {
						members += groups
					}
				}
				for range members {
					visible = append(visible, Segment{ID: int64(len(visible) + 1), Partition: 2, Group: state.GroupId, Rows: 10000})
				}
			}
			offsets := make([]int64, tc.nq*tc.probes)
			distances := make([]float32, len(offsets))
			for i := range offsets {
				offsets[i] = int64(i % tc.probes)
			}
			binding := &Binding{
				Topology: topo,
				Snapshot: buildVectorTestSnapshot("COSINE", int32(tc.clusters), states),
				Head: &fakeMaskedHead{fn: func(_, _ int64, _ []byte, _ int) ([]int64, []float32, error) {
					return offsets, distances, nil
				}},
			}
			bindings := []*Binding{binding}
			ctx := b.Context()
			warm := Route(ctx, bindings, req, visible)
			fanout := 2
			if tc.skew {
				fanout = 1
			}
			fallback := tc.nq*fanout*tc.probes > maxHintEntries
			require.Equal(b, fallback, len(warm) == 0)
			if !fallback {
				require.Len(b, warm, len(visible))
				count := 0
				for _, h := range warm {
					n, ok := Count(h, req.Nq)
					require.True(b, ok)
					count += n
				}
				require.Equal(b, tc.nq*tc.probes*fanout, count)
			}
			b.ReportAllocs()
			var got int
			for b.Loop() {
				got = len(Route(ctx, bindings, req, visible))
			}
			require.Equal(b, len(warm), got)
			b.ReportMetric(float64(got), "hinted/op")
		})
	}
}

// Empty hints consume no cluster IDs. Only the slot guard bounds this shape.
func BenchmarkRouteHintSlots(b *testing.B) {
	topo, err := clusterutil.NewVectorTopology([]int64{10}, []int32{1}, nil)
	require.NoError(b, err)
	binding := &Binding{
		Topology: topo,
		Snapshot: buildVectorTestSnapshot("L2", 1, []*clusteringpb.GroupState{{GroupId: 10, TotalCentroids: 1}}),
		ViewMCCC: map[int64]map[int32]int64{},
	}
	visible := make([]Segment, 1000)
	for i := range visible {
		visible[i] = Segment{ID: int64(i + 1), Partition: 2, Group: 10, Rows: 1}
	}
	vecs := make([][]byte, 16384)
	v := encodeFP32Vec(1, 0)
	for i := range vecs {
		vecs[i] = v
	}
	req := buildTestSearchRequest(b, "L2", `{"nprobe":1}`, 10, vecs...)
	binding.groupDomain()
	b.ReportAllocs()
	var hinted int
	for b.Loop() {
		hinted = len(Route(b.Context(), []*Binding{binding}, req, visible))
	}
	b.ReportMetric(float64(hinted), "hinted/op")
}

// BenchmarkRouteMCCC varies the number of segments containing each cluster.
// The head replay visits each slot at most once per query (263 is odd and
// all topology sizes here are powers of two). Every local key has live rows.
func BenchmarkRouteMCCC(b *testing.B) {
	for _, tc := range []struct {
		name                                         string
		groups, members, clusters, nq, probe, copies int
	}{
		{"small", 16, 32, 256, 16, 16, 1},
		{"at-bound", 16, 32, 256, 8, 4096, 1},
		{"sparse", 16, 32, 256, 16, 4096, 1},
		{"partial", 16, 32, 256, 16, 4096, 8},
		{"exact", 16, 32, 256, 16, 4096, 16},
		{"near-dense", 16, 32, 256, 16, 4096, 31},
		{"dense", 16, 32, 256, 16, 4096, 32},
		{"default", 1, 128, 128, 1024, 16, 1},
		{"default-overlap", 1, 128, 128, 1024, 16, 16},
	} {
		b.Run(tc.name, func(b *testing.B) {
			states := make([]*clusteringpb.GroupState, tc.groups)
			var gids []int64
			var cids []int32
			var visible []Segment
			view := make(map[int64]map[int32]int64)
			local := make(map[int64]map[int32]int64)
			for g := range tc.groups {
				gid := int64(g + 1)
				states[g] = &clusteringpb.GroupState{GroupId: gid, TotalCentroids: int32(tc.clusters)}
				view[gid] = make(map[int32]int64)
				first := int64(len(visible) + 1)
				for j := range tc.members {
					id := first + int64(j)
					local[id] = make(map[int32]int64)
					rows := int64(tc.clusters * tc.copies * 100 / tc.members)
					visible = append(visible, Segment{ID: id, Group: gid, Partition: 2, Rows: rows})
				}
				for c := range tc.clusters {
					cid := int32(c + 1)
					gids = append(gids, gid)
					cids = append(cids, cid)
					for j := range tc.copies {
						id := first + int64((c+j)%tc.members)
						local[id][cid] = 100
						view[gid][cid] += 100
					}
				}
			}
			topo, err := clusterutil.NewVectorTopology(gids, cids, nil)
			require.NoError(b, err)
			offsets := make([]int64, tc.nq*tc.probe)
			distances := make([]float32, len(offsets))
			for i := range offsets {
				offsets[i] = int64(i * 263 % len(cids))
			}
			binding := &Binding{
				Snapshot:        buildVectorTestSnapshot("L2", int32(len(cids)), states),
				Topology:        topo,
				ViewMCCC:        view,
				SegmentMCCC:     local,
				NonZeroClusters: int64(len(cids)),
				Head: &fakeMaskedHead{fn: func(_, _ int64, _ []byte, _ int) ([]int64, []float32, error) {
					return offsets, distances, nil
				}},
			}
			vecs := make([][]byte, tc.nq)
			v := encodeFP32Vec(1, 0)
			for i := range vecs {
				vecs[i] = v
			}
			req := buildTestSearchRequest(b, "L2", fmt.Sprintf(`{"nprobe":%d}`, tc.probe), 10, vecs...)
			ctx := b.Context()
			bindings := []*Binding{binding}
			remaining := maxHintEntries
			warm := routeWithBudget(ctx, bindings, req, visible, &remaining)
			expected := tc.nq * tc.probe * tc.copies
			if expected > maxHintEntries {
				require.Nil(b, warm)
				require.Equal(b, maxHintEntries, remaining)
			} else {
				require.Len(b, warm, len(visible))
				require.Equal(b, maxHintEntries-expected, remaining)
			}
			b.ReportAllocs()
			var got int
			for b.Loop() {
				got = len(Route(ctx, bindings, req, visible))
			}
			require.Equal(b, len(warm), got)
			b.ReportMetric(float64(got), "hinted/op")
		})
	}
}
