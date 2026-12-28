// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package segmentload

import (
	"context"
	"fmt"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/logutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type pkLoadMode int

const (
	reusePK pkLoadMode = iota
	skipPK
	externalPK // Encoded virtual PK, no Bloom filter.
	lazyPK
	eagerPK
	milvusTablePK // Always read the real PK stats from the source table.
)

func (mode pkLoadMode) readsStats() bool {
	return mode == eagerPK || mode == milvusTablePK
}

// Use the same PK strategy for estimation and execution, even after a config update.
func newBasePKMode(schema *schemapb.CollectionSchema) pkLoadMode {
	if typeutil.NewStorageColumnResolver(schema).IsMilvusTable() && segments.HasExternalPrimaryKey(schema) {
		return milvusTablePK
	}
	if typeutil.IsExternalCollection(schema) {
		return externalPK
	}
	params := paramtable.Get()
	if !params.CommonCfg.BloomFilterEnabled.GetAsBool() {
		return skipPK
	}
	if params.QueryNodeCfg.TieredLazyBloomFilterEnabled.GetAsBool() {
		return lazyPK
	}
	return eagerPK
}

func (p *Plan) loadPKCandidate(ctx context.Context) error {
	if p.base.PkCandidateExist() {
		return nil
	}
	if p.pk == externalPK {
		p.base.SetPKCandidate(pkoracle.NewExternalSegmentCandidate(
			p.info.GetSegmentID(), p.info.GetPartitionID(), p.base.Type(),
		))
		return nil
	}
	collection := p.base.GetCollection()
	if collection == nil {
		return merr.WrapErrCollectionNotFound(p.info.GetCollectionID())
	}
	bf, err := p.loader.loadBloomFilterSet(ctx, collection.Schema(), p.info, p.pk)
	if err != nil {
		return err
	}
	p.base.SetPKCandidate(bf)
	return nil
}

func (loader *Loader) loadBloomFilterSet(ctx context.Context, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo, mode pkLoadMode) (*pkoracle.BloomFilterSet, error) {
	pkFieldID := segments.GetPkField(schema).GetFieldID()
	if mode == lazyPK {
		return loader.newLazyBloomFilterSet(ctx, info, pkFieldID), nil
	}
	// TODO: Reuse the eager plan's Bloom filter paths when no shared manifest is available.
	paths, err := packed.NewStatsResolverFromLoadInfo(info).WithLoadManifest(ctx).BloomFilterPaths(ctx, pkFieldID)
	if err != nil {
		return nil, err
	}
	bf := pkoracle.NewBloomFilterSet(info.GetSegmentID(), info.GetPartitionID(), commonpb.SegmentState_Sealed)
	sourceStats := mode == milvusTablePK
	if err := loader.loadBloomFilter(ctx, bf, paths, loader.bloomFilterDownloaderWithSchema(info.GetCollectionID(), schema, sourceStats)); err != nil {
		mlog.Warn(ctx, "load remote segment bloom filter failed",
			mlog.Int64("partitionID", bf.Partition()), mlog.Int64("segmentID", bf.ID()), mlog.Err(err))
		return nil, err
	}
	if sourceStats && !bf.PkCandidateExist() {
		return nil, merr.WrapErrServiceInternalMsg("milvus-table real-PK segment missing bloom filter stats")
	}
	bf.Charge()
	return bf, nil
}

func (loader *Loader) newLazyBloomFilterSet(ctx context.Context, info *querypb.SegmentLoadInfo, pkFieldID int64) *pkoracle.BloomFilterSet {
	if manifest := packed.LoadManifestFromContext(ctx, info.GetManifestPath()); manifest != nil {
		paths, memSize := manifest.BloomFilterMetadata(pkFieldID)
		return pkoracle.NewLazyBloomFilterSet(ctx, info.GetSegmentID(), info.GetPartitionID(), func(ctx context.Context, publish func([]*storage.PkStatistics)) error {
			return loader.loadLazyBloomFilterFiles(ctx, paths, memSize, publish)
		})
	}
	statsInfo := &querypb.SegmentLoadInfo{
		ManifestPath: info.GetManifestPath(),
		Statslogs:    info.GetStatslogs(),
	}
	return pkoracle.NewLazyBloomFilterSet(ctx, info.GetSegmentID(), info.GetPartitionID(), func(ctx context.Context, publish func([]*storage.PkStatistics)) error {
		return loader.loadLazyBloomFilter(ctx, statsInfo, pkFieldID, publish)
	})
}

func (loader *Loader) loadLazyBloomFilter(
	ctx context.Context,
	statsInfo *querypb.SegmentLoadInfo,
	pkFieldID int64,
	publish func([]*storage.PkStatistics),
) error {
	// Use a fresh resolver on each attempt so a failed manifest read can retry.
	resolver := packed.NewStatsResolverFromLoadInfo(statsInfo)
	paths, err := resolver.BloomFilterPaths(ctx, pkFieldID)
	if err != nil || len(paths) == 0 {
		return err
	}
	memSize, err := resolver.BloomFilterMemorySize(ctx, pkFieldID)
	if err != nil {
		return err
	}
	return loader.loadLazyBloomFilterFiles(ctx, paths, memSize, publish)
}

func (loader *Loader) loadLazyBloomFilterFiles(ctx context.Context, paths []string, memSize int64, publish func([]*storage.PkStatistics)) error {
	if len(paths) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	release, err := reserveBloomFilterMemory(ctx, memSize)
	if err != nil {
		return err
	}
	defer release()

	if err := ctx.Err(); err != nil {
		return err
	}
	stats, err := readBloomFilter(ctx, paths, loader.cm.MultiRead)
	if err != nil {
		return err
	}
	// The resolver returns either one compound path or the individual paths.
	// An empty individual file must not leave a partial filter in use.
	if len(stats) == 0 || (len(paths) > 1 && len(stats) != len(paths)) {
		return merr.WrapErrServiceInternalMsg("incomplete bloom filter stats")
	}
	publish(stats)
	return nil
}

func reserveBloomFilterMemory(ctx context.Context, size int64) (func(), error) {
	if !paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool() || size <= 0 {
		return func() {}, nil
	}
	// Reserve double the estimated size for temporary allocations during decoding.
	resource := LoadResource{MemorySize: uint64(size) * 2}
	reserved, err := loadresource.TryReserve(ctx, resource)
	if err != nil {
		return nil, err
	}
	if !reserved {
		return nil, merr.WrapErrSegmentRequestResourceFailed("memory",
			fmt.Sprintf("failed to reserve loading resource for bloom filters, totalMemorySize = %v MB",
				logutil.ToMB(float64(size))))
	}
	mlog.Debug(ctx, "reserved loading resource for bloom filters", mlog.Float64("totalMemorySizeMB", logutil.ToMB(float64(size))))
	return func() {
		loadresource.Release(resource)
		mlog.Debug(ctx, "released loading resource for bloom filters", mlog.Float64("totalMemorySizeMB", logutil.ToMB(float64(size))))
	}, nil
}

func (loader *Loader) loadBloomFilter(
	ctx context.Context,
	bfs *pkoracle.BloomFilterSet,
	binlogPaths []string,
	downloader func(context.Context, []string) ([][]byte, error),
) error {
	stats, err := readBloomFilter(ctx, binlogPaths, downloader)
	if err != nil {
		return err
	}
	// TODO: Reject partial eager stats when an individual file is empty, while allowing compound files.
	for _, stat := range stats {
		bfs.AddHistoricalStats(stat)
	}
	return nil
}

// bloomFilterDownloaderWithSchema returns the byte downloader used for PK bloom-filter
// stats. Milvus-table real-PK stats live in the external source filesystem;
// ordinary internal stats stay on the local chunk manager.
func (loader *Loader) bloomFilterDownloaderWithSchema(collectionID int64, schema *schemapb.CollectionSchema, useExternalSpec bool) func(context.Context, []string) ([][]byte, error) {
	if !useExternalSpec {
		return loader.cm.MultiRead
	}
	extfs := packed.ExternalSpecContext{
		CollectionID: collectionID,
		Source:       schema.GetExternalSource(),
		Spec:         schema.GetExternalSpec(),
	}
	return func(ctx context.Context, paths []string) ([][]byte, error) {
		storageConfig := packed.CreateStorageConfig()
		// A target imported before the import checked source paths may name
		// stats that this reader would open through this cluster's own storage.
		if err := packed.CheckMilvusTableSourceFilePaths(paths, storageConfig, extfs); err != nil {
			return nil, err
		}
		return readExternalFiles(ctx, storageConfig, extfs, paths)
	}
}

func readBloomFilter(
	ctx context.Context,
	binlogPaths []string,
	downloader func(context.Context, []string) ([][]byte, error),
) ([]*storage.PkStatistics, error) {
	if len(binlogPaths) == 0 {
		mlog.Info(ctx, "there are no stats logs saved with segment")
		return nil, nil
	}

	startTs := time.Now()
	values, err := downloader(ctx, binlogPaths)
	if err != nil {
		return nil, err
	}
	blobs := make([]*storage.Blob, len(values))
	for i := range values {
		blobs[i] = &storage.Blob{Value: values[i]}
	}

	stats, err := storage.DeserializeBloomFilterStats(binlogPaths, blobs)
	if err != nil {
		mlog.Warn(ctx, "failed to deserialize bloom filter stats", mlog.Err(err))
		return nil, err
	}

	var size uint
	pkStats := make([]*storage.PkStatistics, 0, len(stats))
	for _, stat := range stats {
		if stat == nil || stat.BF == nil {
			return nil, merr.WrapErrServiceInternalMsg("missing bloom filter in PK stats")
		}
		pkStats = append(pkStats, &storage.PkStatistics{
			PkFilter: stat.BF,
			MinPK:    stat.MinPk,
			MaxPK:    stat.MaxPk,
		})
		size += stat.BF.Cap()
	}
	mlog.Debug(ctx, "Successfully load pk stats", mlog.Duration("time", time.Since(startTs)), mlog.Uint("size", size))
	return pkStats, nil
}
