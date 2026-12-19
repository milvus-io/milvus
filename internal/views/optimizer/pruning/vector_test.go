package pruning

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/distance"
)

func TestCentroidDistanceMatchesBatch(t *testing.T) {
	assertSame := func(t *testing.T, dim int64, query, centroid []float32, metric string) {
		t.Helper()
		want, wantErr := distance.CalcFloatDistance(dim, query, centroid, metric)
		got, err := centroidDistance(dim, query, centroid, metric)
		if wantErr != nil {
			require.EqualError(t, err, wantErr.Error())
			return
		}
		require.NoError(t, err)
		require.Equal(t, math.Float32bits(want[0]), math.Float32bits(got))
	}

	rng := rand.New(rand.NewPCG(36, 84))
	for _, metric := range []string{distance.L2, distance.IP, distance.COSINE} {
		t.Run(metric, func(t *testing.T) {
			for _, dim := range []int{1, 2, 128, 768, 1536} {
				query, centroid := make([]float32, dim), make([]float32, dim)
				for trial := 0; trial < 16; trial++ {
					for j := range query {
						query[j], centroid[j] = 2*rng.Float32()-1, 2*rng.Float32()-1
					}
					assertSame(t, int64(dim), query, centroid, metric)
				}
			}

			// Preserve validation, multi-vector input and non-finite scores.
			for _, tc := range []struct {
				name            string
				dim             int64
				query, centroid []float32
			}{
				{"zero norms", 2, []float32{0, 0}, []float32{0, 0}},
				{"NaN", 2, []float32{float32(math.NaN()), 1}, []float32{1, 1}},
				{"infinity", 2, []float32{float32(math.Inf(1)), 1}, []float32{1, 1}},
				{"empty centroid", 2, []float32{1, 0}, nil},
				{"wrong centroid length", 2, []float32{1, 0}, []float32{1, 0, 0}},
				{"multiple centroids", 2, []float32{1, 0}, []float32{1, 0, -1, 0}},
				{"multiple queries", 2, []float32{1, 0, -1, 0}, []float32{1, 0}},
				{"wrong query length", 2, []float32{1}, []float32{1, 0}},
				{"invalid dimension", 0, []float32{1, 0}, []float32{1, 0}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					assertSame(t, tc.dim, tc.query, tc.centroid, metric)
				})
			}
		})
	}
	assertSame(t, 2, []float32{1, 0}, []float32{1, 0}, "cosine")
	assertSame(t, 2, []float32{1, 0}, []float32{1, 0}, "unsupported")
}
