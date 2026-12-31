package idf

import (
	"bufio"
	"context"
	"io"
	"maps"
	"slices"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/globalstats"
	importcommon "github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

func (s *shardStats) legacyResolver(coord datapb.DataCoordClient) globalstats.LegacyResolver {
	return func(ctx context.Context, key model.GlobalStatsKey, revisions map[int64]int64) (map[int64][]string, error) {
		result := make(map[int64][]string, len(revisions))
		// Old collections can have thousands of segments with binlog metadata in the response.
		for ids := range slices.Chunk(slices.Sorted(maps.Keys(revisions)), 128) {
			batch := make(map[int64]int64, len(ids))
			for _, id := range ids {
				batch[id] = revisions[id]
			}
			resp, err := coord.GetStreamingNodeQueryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{
				CollectionId: key.CollectionID, Vchannel: key.VChannel, LegacySegmentVersions: batch,
			})
			if err := merr.CheckRPCCall(resp, err); err != nil {
				return nil, err
			}
			resources := resp.GetBm25Resources()
			fields, err := s.resolveLegacyBatch(ctx, resources)
			if err != nil {
				return nil, err
			}
			for i, resource := range resources {
				result[resource.GetSegmentId()] = fields[i][key.FieldID]
			}
		}
		return result, nil
	}
}

// Both pre-Global Views and missing segments share reads of the same manifest revision.
func (s *shardStats) resolveLegacyBatch(ctx context.Context, resources []*datapb.StreamingNodeBM25Resource) ([]map[int64][]string, error) {
	paths := make([]map[int64][]string, len(resources))
	err := globalstats.LoadBatch(ctx, len(resources), func(ctx context.Context, i int) error {
		resource := resources[i]
		var err error
		if resource.GetStorageVersion() < storage.StorageV3 || resource.GetManifestPath() == "" {
			paths[i], err = sealedBM25Paths(resource)
		} else {
			paths[i], err = s.manifests.Do(ctx, resource.GetManifestPath(), func(ctx context.Context) (map[int64][]string, error) {
				return globalstats.ReadFile(ctx, func() (map[int64][]string, error) { return sealedBM25Paths(resource) })
			})
		}
		return err
	})
	return paths, err
}

func sealedBM25Paths(resource *datapb.StreamingNodeBM25Resource) (map[int64][]string, error) {
	manifestPath := ""
	if resource.GetStorageVersion() >= storage.StorageV3 {
		manifestPath = resource.GetManifestPath()
		if manifestPath == "" {
			return nil, merr.WrapErrDataIntegrityMsg("storage v3 BM25 resource for segment %d has no manifest", resource.GetSegmentId())
		}
	}
	pathsByField, err := packed.NewStatsResolver(manifestPath, packed.CreateStorageConfig()).
		WithBM25Logs(resource.GetBm25Binlogs()).
		BM25StatsPaths()
	if err != nil {
		return nil, merr.Wrap(err, "resolve sealed BM25 stats paths")
	}
	return pathsByField, nil
}

func (p *Provider) getSealedBM25Resources(ctx context.Context, collectionID int64, vchannel string, version qviews.DataVersion, partitions []int64, loadInfo uint64) ([]*datapb.StreamingNodeBM25Resource, error) {
	response, err := p.queryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{
		CollectionId: collectionID, Vchannel: vchannel, DataVersion: version.IntoProto(), PartitionIds: partitions, LoadInfoVersion: loadInfo,
	})
	return response.GetBm25Resources(), err
}

func (p *Provider) queryViewResources(ctx context.Context, req *datapb.GetStreamingNodeQueryViewResourcesRequest) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
	if p.client == nil {
		return nil, merr.WrapErrServiceInternalMsg("BM25 resource client is nil")
	}
	response, err := p.client.GetStreamingNodeQueryViewResources(ctx, req)
	if err := merr.CheckRPCCall(response, err); err != nil {
		return nil, err
	}
	if err := validateResourceResponseFor(req.CollectionId, req.Vchannel, qviews.FromProtoDataVersion(req.DataVersion), response); err != nil {
		return nil, err
	}
	return response, nil
}

func readBM25StatsByField(ctx context.Context, chunkManager storage.ChunkManager, pathsByField map[int64][]string, loadedFields bm25Stats) (_ bm25Stats, retErr error) {
	timer := bm25Load.Begin()
	defer timer.EndError(&retErr)
	stats := make(bm25Stats)
	for fieldID, paths := range pathsByField {
		if _, ok := loadedFields[fieldID]; !ok {
			continue
		}
		var fieldStats *storage.BM25Stats
		for _, path := range paths {
			loaded, err := readBM25Stats(ctx, chunkManager, path)
			if err != nil {
				return nil, err
			}
			if fieldStats == nil {
				fieldStats = loaded
				stats[fieldID] = loaded
			} else {
				fieldStats.Merge(loaded)
			}
		}
	}
	return stats, nil
}

// Growing recovery reads the persisted fragments before replaying the WAL tail.
func readBM25Stats(ctx context.Context, cm storage.ChunkManager, path string) (_ *storage.BM25Stats, retErr error) {
	// Reading and decoding are one streaming pass, so they are timed together.
	timer := bm25ReadDecode.Begin()
	defer timer.EndError(&retErr)
	var reader storage.FileReader
	err := retry.Do(ctx, func() error {
		var err error
		reader, err = cm.Reader(ctx, path)
		return objectstorage.ToMilvusIoError(path, err)
	}, retry.Attempts(paramtable.Get().CommonCfg.StorageReadRetryAttempts.GetAsUint()), retry.RetryErr(merr.IsRetryableErr))
	if err != nil {
		return nil, err
	}
	stream := importcommon.NewRetryableReaderWithReopen(ctx, path, reader, importcommon.NewChunkManagerReopenReaderFunc(cm), cm.Size)
	stats := storage.NewBM25Stats()
	err = stats.DeserializeFromReader(bufio.NewReaderSize(stream, paramtable.Get().QueryNodeCfg.IDFReadBufferSize.GetAsInt()))
	closeErr := stream.Close()
	if err != nil {
		// A premature transport EOF is typed by retryableReader. Preserve its
		// retryability; only an incomplete record in a complete stream is corrupt.
		if merr.IsMilvusError(err) {
			return nil, merr.Wrapf(err, "read BM25 stats %s", path)
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, merr.WrapErrSerializationFailed(err, "decode BM25 stats %s", path)
		}
		return nil, objectstorage.ToMilvusIoError(path, err)
	}
	if closeErr != nil {
		return nil, objectstorage.ToMilvusIoError(path, closeErr)
	}
	return stats, nil
}

var (
	bm25Load       = stage.New("streamingNode", "bm25_stats", "load")
	bm25ReadDecode = stage.New("streamingNode", "bm25_stats", "read_decode")
)
