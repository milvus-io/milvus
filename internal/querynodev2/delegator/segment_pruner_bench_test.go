package delegator

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clustering"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/distance"
)

func BenchmarkFilterSegmentsByVector(b *testing.B) {
	for _, segments := range []int{64, 512, 2048} {
		for _, dim := range []int{128, 768, 1536} {
			for _, nq := range []int{1, 8, 32} {
				for _, metric := range []string{distance.L2, distance.IP, distance.COSINE} {
					name := fmt.Sprintf("S%d/D%d/NQ%d/%s", segments, dim, nq, metric)
					b.Run(name, func(b *testing.B) {
						centroids, queries := vectorPruneBenchmarkInput(segments, dim, nq)
						const fieldID = 100
						keyField := &schemapb.FieldSchema{FieldID: fieldID, DataType: schemapb.DataType_FloatVector}
						request := &internalpb.SearchRequest{MetricType: metric, Topk: 100}
						stats := storage.NewPartitionStatsSnapshot()
						for i, centroid := range centroids {
							stats.SegmentStats[int64(i)+1] = storage.SegmentStats{
								NumRows: 1024,
								FieldStats: []storage.FieldStats{{
									FieldID:   fieldID,
									Type:      schemapb.DataType_FloatVector,
									Centroids: []storage.VectorFieldValue{storage.NewFloatVectorFieldValue(centroid)},
								}},
							}
						}

						b.ReportAllocs()
						for b.Loop() {
							filtered := make(map[int64]struct{})
							FilterSegmentsByVector(stats, request, queries, int64(dim), keyField, filtered, 2)
						}
					})
				}
			}
		}
	}
}

// BenchmarkSegmentPruneDistance isolates query decoding while retaining the
// same distance API, validation, result allocation and worker per pair.
func BenchmarkSegmentPruneDistance(b *testing.B) {
	const segments, nq = 512, 8
	for _, dim := range []int{128, 768, 1536} {
		for _, metric := range []string{distance.L2, distance.IP, distance.COSINE} {
			name := fmt.Sprintf("S%d/D%d/NQ%d/%s", segments, dim, nq, metric)
			b.Run(name, func(b *testing.B) {
				centroids, queries := vectorPruneBenchmarkInput(segments, dim, nq)
				b.Run("DecodePerPair", func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						for _, query := range queries {
							for _, centroid := range centroids {
								_, err := clustering.CalcVectorDistance(int64(dim), schemapb.DataType_FloatVector, query, centroid, metric)
								if err != nil {
									b.Fatal(err)
								}
							}
						}
					}
				})
				b.Run("DecodePerQuery", func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						for _, query := range queries {
							decoded := clustering.DeserializeFloatVector(query)
							for _, centroid := range centroids {
								_, err := distance.CalcFloatDistance(int64(dim), decoded, centroid, metric)
								if err != nil {
									b.Fatal(err)
								}
							}
						}
					}
				})
			})
		}
	}
}

func vectorPruneBenchmarkInput(segments, dim, nq int) ([][]float32, [][]byte) {
	rng := rand.New(rand.NewPCG(1, 2))
	centroids := make([][]float32, segments)
	for i := range centroids {
		vector := make([]float32, dim)
		for j := range vector {
			vector[j] = 2*rng.Float32() - 1
		}
		centroids[i] = vector
	}
	queries := make([][]byte, nq)
	query := make([]float32, dim)
	for i := range queries {
		for j := range query {
			query[j] = 2*rng.Float32() - 1
		}
		queries[i] = clustering.SerializeFloatVector(query)
	}
	return centroids, queries
}
