package pruning

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clustering"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/distance"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Exercise QueryView's request boundary, including query decoding and reuse
// across partitions. Each partition has the same number of candidates.
func BenchmarkExcludeVector(b *testing.B) {
	if paramtable.GetIfInitialized() == nil {
		paramtable.InitWithBaseTable(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
	}
	cfg := paramtable.Get()
	key := cfg.CommonCfg.EnableVectorClusteringKey.Key
	old := cfg.CommonCfg.EnableVectorClusteringKey.GetValue()
	require.NoError(b, cfg.Save(key, "true"))
	b.Cleanup(func() { require.NoError(b, cfg.Save(key, old)) })

	for _, segments := range []int{64, 512, 2048} {
		for _, dim := range []int{128, 768, 1536} {
			for _, nq := range []int{1, 8, 32} {
				for _, metric := range []string{distance.L2, distance.IP, distance.COSINE} {
					benchmarkExcludeVector(b, segments, dim, nq, 1, metric)
				}
			}
		}
	}
	for _, partitions := range []int{1, 4} {
		for _, nq := range []int{1, 8, 16, 32} {
			benchmarkExcludeVector(b, 512, 384, nq, partitions, distance.COSINE)
		}
	}
}

func benchmarkExcludeVector(b *testing.B, segments, dim, nq, partitions int, metric string) {
	name := fmt.Sprintf("S%d/D%d/NQ%d/P%d/%s", segments, dim, nq, partitions, metric)
	b.Run(name, func(b *testing.B) {
		centroids, queries := vectorPruneBenchmarkInput(segments, dim, nq)
		const fieldID = 100
		field := &schemapb.FieldSchema{
			FieldID:         fieldID,
			IsClusteringKey: true,
			DataType:        schemapb.DataType_FloatVector,
			TypeParams:      []*commonpb.KeyValuePair{{Key: "dim", Value: strconv.Itoa(dim)}},
		}
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
		stats := make(map[int64]*storage.PartitionStatsSnapshot, partitions)
		candidates := make(map[int64][]int64, partitions)
		for i, centroid := range centroids {
			p, id := int64(i%partitions+1), int64(i+1)
			if stats[p] == nil {
				stats[p] = storage.NewPartitionStatsSnapshot()
			}
			candidates[p] = append(candidates[p], id)
			stats[p].SegmentStats[id] = storage.SegmentStats{
				NumRows: 1024,
				FieldStats: []storage.FieldStats{{
					FieldID: fieldID, Type: field.GetDataType(),
					Centroids: []storage.VectorFieldValue{storage.NewFloatVectorFieldValue(centroid)},
				}},
			}
		}
		request := func(values [][]byte) *internalpb.SearchRequest {
			data, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{
				Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: values,
			}}})
			require.NoError(b, err)
			return &internalpb.SearchRequest{
				FieldId:          fieldID,
				MetricType:       metric,
				Topk:             100,
				Nq:               int64(len(values)),
				PlaceholderGroup: data,
			}
		}
		// A large batch can legitimately retain all segments. Use one query
		// to catch an accidentally disabled pruning path before timing.
		ctx := b.Context()
		const ratio = 2
		check, _ := Exclude(ctx, schema, stats, candidates, request(queries[:1]), nil, ratio)
		keep := partitions * int(ratio*math.Sqrt(float64(segments/partitions)))
		require.Len(b, check, segments-keep)
		req := request(queries)
		b.ReportAllocs()
		var excluded map[int64]struct{}
		for b.Loop() {
			excluded, _ = Exclude(ctx, schema, stats, candidates, req, nil, ratio)
		}
		b.ReportMetric(float64(segments-len(excluded)), "segments_kept/op")
	})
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
