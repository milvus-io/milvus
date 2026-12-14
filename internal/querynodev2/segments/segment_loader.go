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

package segments

/*
#cgo pkg-config: milvus_core

#include "segcore/load_index_c.h"
*/
import "C"

import (
	"context"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/logutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type Loader interface {
	// ReserveLoadResourceWithSchema reserves memory and storage for segment loading. The
	// returned reservation must be released after the load attempt finishes.
	ReserveLoadResourceWithSchema(ctx context.Context, schema *schemapb.CollectionSchema, infos ...*querypb.SegmentLoadInfo) (LoadResourceReservation, error)

	// LoadDeltaLogsWithoutResource loads deltalog into the provided segment
	// when the caller has already reserved loading resources.
	LoadDeltaLogsWithoutResource(ctx context.Context, segment Segment, loadInfo *querypb.SegmentLoadInfo) error

	// LoadSegment loads base sealed segment data and blocking index files into
	// the provided segment without putting it into SegmentManager.
	LoadSegment(ctx context.Context, segment Segment, loadInfo *querypb.SegmentLoadInfo) error

	LoadBloomFilterSetWithSchema(ctx context.Context, schema *schemapb.CollectionSchema, infos ...*querypb.SegmentLoadInfo) ([]*pkoracle.BloomFilterSet, error)

	// GetChunkManager returns the chunk manager for remote storage access.
	GetChunkManager() storage.ChunkManager

	// GetLocalDiskUsage returns the cached size of the local storage directory.
	GetLocalDiskUsage() (int64, error)
}

type LoadResourceReservation interface {
	Release()
}

type loadResourceReservation struct {
	loader *segmentLoader
	result LoadResource
	once   sync.Once
}

func (r *loadResourceReservation) Release() {
	r.once.Do(func() {
		r.loader.freeRequestResource(r.result)
	})
}

type LoadResource struct {
	MemorySize uint64
	DiskSize   uint64
}

func (r *LoadResource) Add(resource LoadResource) {
	r.MemorySize += resource.MemorySize
	r.DiskSize += resource.DiskSize
}

func (r *LoadResource) Sub(resource LoadResource) {
	r.MemorySize -= resource.MemorySize
	r.DiskSize -= resource.DiskSize
}

func (r *LoadResource) IsZero() bool {
	return r.MemorySize == 0 && r.DiskSize == 0
}

type resourceEstimateFactor struct {
	memoryUsageFactor               float64
	EnableInterminSegmentIndex      bool
	tempSegmentIndexFactor          float64
	deltaDataExpansionFactor        float64
	jsonKeyStatsExpansionFactor     float64
	textIndexExpansionFactor        float64
	TieredEvictionEnabled           bool
	TieredEvictableMemoryCacheRatio float64
	TieredEvictableDiskCacheRatio   float64
	// externalRawDataFactor is the peak-memory safety factor for external
	// segments when tiered eviction is disabled. With tiered eviction enabled,
	// the caching layer reserves transient loading overhead from the sampled
	// external row size, so applying this factor in Go would reserve the same
	// raw-data memory twice. Defaults to 2.0 via paramtable
	// queryNode.externalCollection.rawDataFactor.
	externalRawDataFactor float64
}

func NewLoader(
	ctx context.Context,
	manager *Manager,
	cm storage.ChunkManager,
) *segmentLoader {
	duf := NewDiskUsageFetcher(ctx)
	go duf.Start()

	loader := &segmentLoader{
		manager: manager,
		cm:      cm,
		duf:     duf,
	}

	return loader
}

// segmentLoader is only responsible for loading the field data from binlog
type segmentLoader struct {
	manager *Manager
	cm      storage.ChunkManager

	mut               sync.Mutex // guards committedResource
	committedResource LoadResource

	duf *diskUsageFetcher
}

var _ Loader = (*segmentLoader)(nil)

func (loader *segmentLoader) GetLocalDiskUsage() (int64, error) {
	return loader.duf.GetDiskUsage()
}

// PrepareSegmentLoadInfo creates a private load info with node-local parameters.
// Call it before constructing a native segment or reopening it; neither the
// coordinator's metadata nor a shared watch snapshot may be modified in place.
func PrepareSegmentLoadInfo(info *querypb.SegmentLoadInfo, schema *schemapb.CollectionSchema) (*querypb.SegmentLoadInfo, error) {
	prepared := proto.Clone(withoutJSONFlatIndexes(info, schema)).(*querypb.SegmentLoadInfo)
	configureUseTakeForOutput(prepared, schema)
	if err := prepareIndexLoadParams(prepared.GetIndexInfos()); err != nil {
		return nil, err
	}
	return prepared, nil
}

// withoutJSONFlatIndexes gives physical consumers a private view only when a
// historical logical-only index needs removing; shared coordinator metadata stays intact.
func withoutJSONFlatIndexes(info *querypb.SegmentLoadInfo, schema *schemapb.CollectionSchema) *querypb.SegmentLoadInfo {
	for _, index := range info.GetIndexInfos() {
		if !indexparams.IsJSONFlatIndex(typeutil.GetFieldByID(schema, index.GetFieldID()).GetDataType(), index.GetIndexParams()) {
			continue
		}
		filtered := proto.Clone(info).(*querypb.SegmentLoadInfo)
		filtered.IndexInfos = lo.Filter(filtered.IndexInfos, func(index *querypb.FieldIndexInfo, _ int) bool {
			return !indexparams.IsJSONFlatIndex(typeutil.GetFieldByID(schema, index.GetFieldID()).GetDataType(), index.GetIndexParams())
		})
		return filtered
	}
	return info
}

func configureUseTakeForOutput(loadInfo *querypb.SegmentLoadInfo, schema *schemapb.CollectionSchema) {
	if loadInfo == nil {
		return
	}
	if typeutil.IsExternalCollection(schema) {
		loadInfo.UseTakeForOutput = paramtable.Get().QueryNodeCfg.ExternalCollectionUseTakeForOutput.GetAsBool()
		return
	}
	loadInfo.UseTakeForOutput = paramtable.Get().QueryNodeCfg.InternalCollectionUseTakeForOutput.GetAsBool()
}

func (loader *segmentLoader) requestResourceWithSchema(ctx context.Context, schema *schemapb.CollectionSchema, infos ...*querypb.SegmentLoadInfo) (_ LoadResource, err error) {
	schemas := make(map[int64]*schemapb.CollectionSchema)
	infos = lo.Map(infos, func(info *querypb.SegmentLoadInfo, _ int) *querypb.SegmentLoadInfo {
		if len(info.GetIndexInfos()) == 0 {
			return info
		}
		current := schema
		if current == nil {
			if cached, ok := schemas[info.GetCollectionID()]; ok {
				current = cached
			} else {
				if collection := loader.manager.Collection.Get(info.GetCollectionID()); collection != nil {
					current = collection.Schema()
				}
				schemas[info.GetCollectionID()] = current
			}
		}
		return withoutJSONFlatIndexes(info, current)
	})
	// we need to deal with empty infos case separately,
	// because the following judgement for requested resources are based on current status and static config
	// which may block empty-load operations by accident
	if len(infos) == 0 {
		return LoadResource{}, nil
	}

	segmentIDs := lo.Map(infos, func(info *querypb.SegmentLoadInfo, _ int) int64 {
		return info.GetSegmentID()
	})
	logger := mlog.With(
		mlog.Int64s("segmentIDs", segmentIDs),
	)

	loadingUsage, maxSegmentSize, err := loader.estimateSegmentLoadingResourceUsageWithSchema(ctx, schema, infos...)
	if err != nil {
		logger.Warn(ctx, "no sufficient physical resource to load segments", mlog.Err(err))
		return LoadResource{}, err
	}

	resource := LoadResource{MemorySize: loadingUsage.MemorySize, DiskSize: loadingUsage.DiskSize}
	tieredEvictionEnabled := paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool()
	reservedLoadingResource := false
	if tieredEvictionEnabled {
		reservedLoadingResource = tryReserveLoadingResource(resource)
	}
	defer func() {
		if reservedLoadingResource && err != nil {
			releaseLoadingResource(resource)
		}
	}()

	loader.mut.Lock()
	defer loader.mut.Unlock()

	physicalMemoryUsage := hardware.GetUsedMemoryCount()
	totalMemory := hardware.GetMemoryCount()

	physicalDiskUsage, err := loader.duf.GetDiskUsage()
	if err != nil {
		return LoadResource{}, merr.Wrap(err, "get local used size failed")
	}
	diskCap := paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64()

	if loader.committedResource.MemorySize+physicalMemoryUsage >= totalMemory {
		return LoadResource{}, merr.WrapErrServiceMemoryLimitExceeded(float32(loader.committedResource.MemorySize+physicalMemoryUsage), float32(totalMemory))
	} else if loader.committedResource.DiskSize+uint64(physicalDiskUsage) >= diskCap {
		return LoadResource{}, merr.WrapErrServiceDiskLimitExceeded(float32(loader.committedResource.DiskSize+uint64(physicalDiskUsage)), float32(diskCap))
	}

	if tieredEvictionEnabled && !reservedLoadingResource {
		memUsage := physicalMemoryUsage + loader.committedResource.MemorySize
		diskUsage := uint64(physicalDiskUsage) + loader.committedResource.DiskSize
		return LoadResource{}, merr.WrapErrSegmentRequestResourceFailed("memory/disk",
			fmt.Sprintf("failed to reserve loading resource from caching layer, predictMemUsage = %v MB, predictDiskUsage = %v MB, memUsage = %v MB, diskUsage = %v MB, memoryThresholdFactor = %f, diskThresholdFactor = %f",
				logutil.ToMB(float64(memUsage+loadingUsage.MemorySize)),
				logutil.ToMB(float64(diskUsage+loadingUsage.DiskSize)),
				logutil.ToMB(float64(memUsage)),
				logutil.ToMB(float64(diskUsage)),
				paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.GetAsFloat(),
				paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.GetAsFloat(),
			))
	}

	if err := loader.checkLoadingResource(ctx, logger, loadingUsage, maxSegmentSize, totalMemory, physicalMemoryUsage, physicalDiskUsage); err != nil {
		return LoadResource{}, err
	}

	loader.committedResource.Add(resource)
	mlog.Debug(ctx, "request resource for loading segments (unit in MiB)",
		mlog.Float64("memory", logutil.ToMB(float64(resource.MemorySize))),
		mlog.Float64("committedMemory", logutil.ToMB(float64(loader.committedResource.MemorySize))),
		mlog.Float64("disk", logutil.ToMB(float64(resource.DiskSize))),
		mlog.Float64("committedDisk", logutil.ToMB(float64(loader.committedResource.DiskSize))),
	)

	return resource, nil
}

func (loader *segmentLoader) ReserveLoadResourceWithSchema(ctx context.Context, schema *schemapb.CollectionSchema, infos ...*querypb.SegmentLoadInfo) (LoadResourceReservation, error) {
	result, err := loader.requestResourceWithSchema(ctx, schema, infos...)
	if err != nil {
		return nil, err
	}
	return &loadResourceReservation{loader: loader, result: result}, nil
}

// freeRequestResource returns request memory & storage usage request.
func (loader *segmentLoader) freeRequestResource(resource LoadResource) {
	loader.mut.Lock()
	loader.committedResource.Sub(resource)
	loader.mut.Unlock()

	if paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool() {
		releaseLoadingResource(resource)
	}
}

// CheckPinCapacity probes the full cache footprint before entering the
// physical loader. Keep the real reservations with the cache cells themselves
// so the same bytes are never held twice while they are materialized.
func CheckPinCapacity(ctx context.Context, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo) error {
	options := loadresource.DefaultSegmentFinalEstimateOptions()
	if !options.TieredEvictionEnabled {
		return nil
	}
	options.CacheOnly = true
	usage, err := loadresource.EstimateSegmentFinalResource(ctx, schema, info, options, nil)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	resource := LoadResource{MemorySize: usage.MemoryBytes, DiskSize: usage.DiskBytes}
	if !tryReserveLoadingResource(resource) {
		return merr.WrapErrSegmentRequestResourceFailed("memory/disk",
			fmt.Sprintf("cannot pin segment %d with %d memory bytes and %d disk bytes", info.GetSegmentID(), resource.MemorySize, resource.DiskSize))
	}
	releaseLoadingResource(resource)
	return nil
}

func tryReserveLoadingResource(resource LoadResource) bool {
	return bool(C.TryReserveLoadingResourceWithTimeout(C.CResourceUsage{
		memory_bytes: C.int64_t(resource.MemorySize),
		disk_bytes:   C.int64_t(resource.DiskSize),
	}, 1000))
}

func releaseLoadingResource(resource LoadResource) {
	C.ReleaseLoadingResource(C.CResourceUsage{
		memory_bytes: C.int64_t(resource.MemorySize),
		disk_bytes:   C.int64_t(resource.DiskSize),
	})
}

func (loader *segmentLoader) GetChunkManager() storage.ChunkManager {
	return loader.cm
}

// LoadBloomFilterSetWithSchema prepares QueryView PK candidates.
func (loader *segmentLoader) LoadBloomFilterSetWithSchema(ctx context.Context, schema *schemapb.CollectionSchema, infos ...*querypb.SegmentLoadInfo) ([]*pkoracle.BloomFilterSet, error) {
	segmentNum := len(infos)
	if segmentNum == 0 {
		mlog.Info(context.TODO(), "no segment to load")
		return nil, nil
	}

	isExternalCollection := typeutil.IsExternalCollection(schema)
	isMilvusTableRealPK := typeutil.NewStorageColumnResolver(schema).IsMilvusTable() &&
		HasExternalPrimaryKey(schema)
	bloomFilterEnabled := paramtable.Get().CommonCfg.BloomFilterEnabled.GetAsBool()

	bfSets := make([]*pkoracle.BloomFilterSet, segmentNum)
	if bloomFilterEnabled && !isExternalCollection && !isMilvusTableRealPK &&
		paramtable.Get().QueryNodeCfg.TieredLazyBloomFilterEnabled.GetAsBool() {
		pkFieldID := GetPkField(schema).GetFieldID()
		for i, info := range infos {
			bfSets[i] = loader.newLazyBloomFilterSet(ctx, info, pkFieldID)
		}
		return bfSets, nil
	}

	// Even without Bloom filters, callers need candidates for partition filtering
	// and type-based delete scope.
	for i, info := range infos {
		bfSets[i] = pkoracle.NewBloomFilterSet(info.GetSegmentID(), info.GetPartitionID(), commonpb.SegmentState_Sealed)
	}

	// Milvus-table real-PK correctness
	// depends on source bloom filters, so that path ignores the global BF
	// disable switch; other collections keep the historical metadata-only
	// behavior when BloomFilterEnabled=false.
	if !bloomFilterEnabled && !isMilvusTableRealPK {
		mlog.Info(context.TODO(), "bloom filter disabled: returning metadata-only stubs")
		return bfSets, nil
	}

	// Virtual-PK external collections use ExternalSegmentCandidate and have no
	// reusable source-side PK stats.
	if isExternalCollection && !isMilvusTableRealPK {
		return bfSets, nil
	}

	pkField := GetPkField(schema)
	pkFieldID := pkField.GetFieldID()

	// Calculate total memory size needed for bloom filters (PK stats)
	var totalMemorySize int64
	for _, info := range infos {
		memSize, _ := packed.NewStatsResolverFromLoadInfo(info).WithLoadManifest(ctx).BloomFilterMemorySize(ctx, pkFieldID)
		totalMemorySize += memSize
	}

	release, err := reserveBloomFilterMemory(ctx, totalMemorySize, time.Second)
	if err != nil {
		return nil, err
	}
	defer release()

	mlog.Debug(ctx, "start loading remote...", mlog.Int("segmentNum", segmentNum))

	loadRemoteFunc := func(idx int) error {
		loadInfo := infos[idx]
		bfs := bfSets[idx]

		mlog.Debug(ctx, "loading bloom filter for remote...")
		pkStatsBinlogs, err := packed.NewStatsResolverFromLoadInfo(loadInfo).WithLoadManifest(ctx).BloomFilterPaths(ctx, pkFieldID)
		if err != nil {
			return err
		}
		err = loader.loadBloomFilter(ctx, bfs, pkStatsBinlogs, loader.bloomFilterDownloaderWithSchema(loadInfo.GetCollectionID(), schema, isMilvusTableRealPK))
		if err != nil {
			mlog.Warn(context.TODO(), "load remote segment bloom filter failed",
				mlog.Int64("partitionID", bfs.Partition()),
				mlog.Int64("segmentID", bfs.ID()),
				mlog.Err(err),
			)
			return err
		}
		if isMilvusTableRealPK && !bfs.PkCandidateExist() {
			return merr.WrapErrServiceInternalMsg("milvus-table real-PK segment missing bloom filter stats")
		}
		return nil
	}

	err = funcutil.ProcessFuncParallel(segmentNum, segmentNum, loadRemoteFunc, "loadRemoteFunc")
	if err != nil {
		// no partial success here
		mlog.Warn(context.TODO(), "failed to load remote segment", mlog.Err(err))
		return nil, err
	}

	// Charge loaded resource for bloom filters
	for _, bfs := range bfSets {
		bfs.Charge()
	}

	return bfSets, nil
}

func separateIndexAndBinlog(loadInfo *querypb.SegmentLoadInfo) (map[int64]*IndexedFieldInfo, []*datapb.FieldBinlog) {
	fieldID2IndexInfo := make(map[int64][]*querypb.FieldIndexInfo)
	for _, indexInfo := range loadInfo.IndexInfos {
		if len(indexInfo.GetIndexFilePaths()) > 0 {
			fieldID := indexInfo.FieldID
			fieldID2IndexInfo[fieldID] = append(fieldID2IndexInfo[fieldID], indexInfo)
		}
	}

	preferFieldData := paramtable.Get().QueryNodeCfg.PreferFieldDataWhenIndexHasRawData.GetAsBool()

	indexedFieldInfos := make(map[int64]*IndexedFieldInfo)
	fieldBinlogs := make([]*datapb.FieldBinlog, 0, len(loadInfo.BinlogPaths))

	for _, fieldBinlog := range loadInfo.BinlogPaths {
		fieldID := fieldBinlog.FieldID
		// check num rows of data meta and index meta are consistent
		if indexInfo, ok := fieldID2IndexInfo[fieldID]; ok {
			for _, index := range indexInfo {
				fieldInfo := &IndexedFieldInfo{
					FieldBinlog: fieldBinlog,
					IndexInfo:   index,
				}
				indexedFieldInfos[index.IndexID] = fieldInfo
			}
			if preferFieldData {
				fieldBinlogs = append(fieldBinlogs, fieldBinlog)
			}
		} else {
			fieldBinlogs = append(fieldBinlogs, fieldBinlog)
		}
	}

	return indexedFieldInfos, fieldBinlogs
}

func separateLoadInfoV2(ctx context.Context, loadInfo *querypb.SegmentLoadInfo, schema *schemapb.CollectionSchema) (
	map[int64]*IndexedFieldInfo, // indexed info
	[]*datapb.FieldBinlog, // fields info
	map[int64]*datapb.TextIndexStats, // text indexed info
	map[int64]struct{}, // unindexed text fields
	map[int64]*datapb.JsonKeyStats, // json key stats info
	map[int64]string, // text index base paths
	map[int64]string, // json key stats base paths
) {
	storageVersion := loadInfo.GetStorageVersion()

	// Build a map of external field IDs for quick lookup
	// External fields are skipped during loading (lazy loaded on demand)
	externalFieldIDs := make(map[int64]bool)
	isExternalColl := typeutil.IsExternalCollection(schema)
	if isExternalColl {
		for _, field := range schema.GetFields() {
			if IsExternalField(field) {
				externalFieldIDs[field.GetFieldID()] = true
			}
		}
	}

	fieldID2IndexInfo := make(map[int64][]*querypb.FieldIndexInfo)
	for _, indexInfo := range loadInfo.IndexInfos {
		if len(indexInfo.GetIndexFilePaths()) > 0 {
			fieldID := indexInfo.FieldID
			fieldID2IndexInfo[fieldID] = append(fieldID2IndexInfo[fieldID], indexInfo)
		}
	}

	preferFieldData := paramtable.Get().QueryNodeCfg.PreferFieldDataWhenIndexHasRawData.GetAsBool()

	indexedFieldInfos := make(map[int64]*IndexedFieldInfo)
	fieldBinlogs := make([]*datapb.FieldBinlog, 0, len(loadInfo.BinlogPaths))

	if storageVersion == storage.StorageV2 || storageVersion == storage.StorageV3 {
		for _, fieldBinlog := range loadInfo.BinlogPaths {
			fieldID := fieldBinlog.FieldID

			// Skip external fields - they are lazy loaded on demand
			if externalFieldIDs[fieldID] {
				continue
			}

			if fieldID == storagecommon.DefaultShortColumnGroupID {
				allFields := typeutil.GetAllFieldSchemas(schema)
				// for short column group, we need to load all fields in the group
				for _, field := range allFields {
					// Skip external fields in short column group
					if externalFieldIDs[field.GetFieldID()] {
						continue
					}
					if infos, ok := fieldID2IndexInfo[field.GetFieldID()]; ok {
						for _, indexInfo := range infos {
							fieldInfo := &IndexedFieldInfo{
								FieldBinlog: fieldBinlog,
								IndexInfo:   indexInfo,
							}
							indexedFieldInfos[indexInfo.IndexID] = fieldInfo
						}
					}
				}
				fieldBinlogs = append(fieldBinlogs, fieldBinlog)
			} else {
				// for single file field, such as vector field, text field
				if infos, ok := fieldID2IndexInfo[fieldID]; ok {
					for _, indexInfo := range infos {
						fieldInfo := &IndexedFieldInfo{
							FieldBinlog: fieldBinlog,
							IndexInfo:   indexInfo,
						}
						indexedFieldInfos[indexInfo.IndexID] = fieldInfo
					}
					if preferFieldData {
						fieldBinlogs = append(fieldBinlogs, fieldBinlog)
					}
				} else {
					fieldBinlogs = append(fieldBinlogs, fieldBinlog)
				}
			}
		}
	} else {
		for _, fieldBinlog := range loadInfo.BinlogPaths {
			fieldID := fieldBinlog.FieldID

			// Skip external fields - they are lazy loaded on demand
			if externalFieldIDs[fieldID] {
				continue
			}

			if infos, ok := fieldID2IndexInfo[fieldID]; ok {
				for _, indexInfo := range infos {
					fieldInfo := &IndexedFieldInfo{
						FieldBinlog: fieldBinlog,
						IndexInfo:   indexInfo,
					}
					indexedFieldInfos[indexInfo.IndexID] = fieldInfo
				}
				if preferFieldData {
					fieldBinlogs = append(fieldBinlogs, fieldBinlog)
				}
			} else {
				fieldBinlogs = append(fieldBinlogs, fieldBinlog)
			}
		}
	}

	// For external table segments (ManifestPath set, BinlogPaths empty), extract
	// indexes directly from fieldID2IndexInfo without a corresponding FieldBinlog,
	// because the segment data lives in the external store rather than Milvus binlogs.
	if loadInfo.GetManifestPath() != "" {
		for _, infos := range fieldID2IndexInfo {
			for _, indexInfo := range infos {
				if _, exists := indexedFieldInfos[indexInfo.IndexID]; !exists {
					indexedFieldInfos[indexInfo.IndexID] = &IndexedFieldInfo{
						FieldBinlog: &datapb.FieldBinlog{},
						IndexInfo:   indexInfo,
					}
				}
			}
		}
	}

	statsResult := packed.NewStatsResolverFromLoadInfo(loadInfo).
		WithLoadManifest(ctx).
		WithManifestReadOrigin(packed.ManifestReadPreload).TextAndJSONIndexStatsWithBasePaths()
	textIndexedInfo := statsResult.TextIndexStats
	jsonKeyIndexInfo := statsResult.JSONKeyStats
	textBasePaths := statsResult.TextBasePaths
	jsonBasePaths := statsResult.JSONBasePaths
	if statsResult.Err() != nil {
		mlog.Warn(context.TODO(), "failed to load text/json stats from manifest",
			mlog.String("manifestPath", loadInfo.GetManifestPath()), mlog.Err(statsResult.Err()))
		textIndexedInfo = make(map[int64]*datapb.TextIndexStats)
		jsonKeyIndexInfo = make(map[int64]*datapb.JsonKeyStats)
		textBasePaths = make(map[int64]string)
		jsonBasePaths = make(map[int64]string)
	}

	if textBasePaths == nil {
		textBasePaths = make(map[int64]string)
	}
	if jsonBasePaths == nil {
		jsonBasePaths = make(map[int64]string)
	}

	// For V2 (non-manifest) segments, compute basePaths from metadata.
	// The resolver returns empty basePaths for V2; we compute them here.
	// Match the writer's primary storage root; local stats do not use MinIO's prefix.
	rootPath := binlog.GetRootPath()
	for fieldID, stats := range textIndexedInfo {
		if _, ok := textBasePaths[fieldID]; !ok {
			textBasePaths[fieldID] = metautil.BuildTextIndexPrefix(rootPath,
				stats.GetBuildID(), stats.GetVersion(),
				loadInfo.GetCollectionID(), loadInfo.GetPartitionID(), loadInfo.GetSegmentID(), fieldID)
		}
	}
	for fieldID, stats := range jsonKeyIndexInfo {
		if _, ok := jsonBasePaths[fieldID]; !ok {
			jsonBasePaths[fieldID] = metautil.BuildJSONKeyStatsPrefix(rootPath, stats.GetJsonKeyStatsDataFormat(),
				stats.GetBuildID(), stats.GetVersion(),
				loadInfo.GetCollectionID(), loadInfo.GetPartitionID(), loadInfo.GetSegmentID(), fieldID)
		}
	}

	unindexedTextFields := make(map[int64]struct{})
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		_, textIndexExist := textIndexedInfo[field.GetFieldID()]
		if typeutil.IsTextMatchEnabled(field) && !textIndexExist {
			unindexedTextFields[field.GetFieldID()] = struct{}{}
		}
	}

	return indexedFieldInfos, fieldBinlogs, textIndexedInfo, unindexedTextFields, jsonKeyIndexInfo, textBasePaths, jsonBasePaths
}

func (loader *segmentLoader) loadSealedSegment(ctx context.Context, loadInfo *querypb.SegmentLoadInfo, segment *LocalSegment) (err error) {
	physicalLoadTiming := PhysicalLoadTimingFromContext(ctx)
	startedAt := time.Now()
	prepareFinished := false
	defer func() {
		if physicalLoadTiming != nil {
			physicalLoadTiming.SealedLoad = time.Since(startedAt)
			if !prepareFinished {
				physicalLoadTiming.SealedPrepare = physicalLoadTiming.SealedLoad
			}
		}
	}()
	// TODO: we should create a transaction-like api to load segment for segment interface,
	// but not do many things in segment loader.
	stateLockGuard, err := segment.StartLoadData()
	// segment can not do load now.
	if err != nil {
		return err
	}
	if stateLockGuard == nil {
		return nil
	}
	defer func() {
		if err != nil {
			// Release partial loaded segment data if load failed.
			segment.ReleaseSegmentData()
		}
		stateLockGuard.Done(err)
	}()

	tr := timerecord.NewTimeRecorder("segmentLoader.loadSealedSegment")
	if mlog.LevelEnabled(mlog.DebugLevel) {
		collection := segment.GetCollection()
		indexedFieldInfos, _, textIndexes, unindexedTextFields, jsonKeyStats, _, _ := separateLoadInfoV2(ctx, loadInfo, collection.Schema())

		mlog.Debug(ctx, "Start loading fields...",
			mlog.Int("indexedFields count", len(indexedFieldInfos)),
			mlog.Int64s("indexed text fields", lo.Keys(textIndexes)),
			mlog.Int64s("unindexed text fields", lo.Keys(unindexedTextFields)),
			mlog.Int64s("indexed json key fields", lo.Keys(jsonKeyStats)),
		)
	}
	loadSubmittedAt := time.Now()
	prepareFinished = true
	if physicalLoadTiming != nil {
		physicalLoadTiming.SealedPrepare = loadSubmittedAt.Sub(startedAt)
	}
	_, err = GetLoadPool().Submit(func() (any, error) {
		workerStartedAt := time.Now()
		if physicalLoadTiming != nil {
			physicalLoadTiming.SealedLoadPoolWait = workerStartedAt.Sub(loadSubmittedAt)
		}
		defer func() {
			if physicalLoadTiming != nil {
				physicalLoadTiming.LocalSegmentLoad = time.Since(workerStartedAt)
			}
		}()
		if err = segment.Load(ctx); err != nil {
			return struct{}{}, merr.Wrap(err, "At Load")
		}

		return struct{}{}, nil
	}).Await()
	if err != nil {
		return err
	}

	postLoadStartedAt := time.Now()
	defer func() {
		if physicalLoadTiming != nil {
			physicalLoadTiming.SealedPostLoad = time.Since(postLoadStartedAt)
		}
	}()
	for _, indexInfo := range loadInfo.IndexInfos {
		segment.fieldIndexes.Insert(indexInfo.GetIndexID(), &IndexedFieldInfo{
			FieldBinlog: &datapb.FieldBinlog{
				FieldID: indexInfo.GetFieldID(),
			},
			IndexInfo: indexInfo,
			IsLoaded:  true,
		})
	}

	// 4. rectify entries number for binlog in very rare cases
	// https://github.com/milvus-io/milvus/23654
	// legacy entry num = 0
	if err := loader.patchEntryNumber(ctx, segment, loadInfo); err != nil {
		return err
	}
	patchEntryNumberSpan := tr.RecordSpan()
	mlog.Debug(ctx, "Finish loading segment",
		mlog.Duration("patchEntryNumberSpan", patchEntryNumberSpan),
	)
	return nil
}

func (loader *segmentLoader) LoadSegment(ctx context.Context,
	seg Segment,
	loadInfo *querypb.SegmentLoadInfo,
) (err error) {
	segment, ok := seg.(*LocalSegment)
	if !ok {
		return merr.WrapErrParameterInvalid("LocalSegment", fmt.Sprintf("%T", seg))
	}
	mlog.Debug(ctx, "start loading segment files",
		mlog.Int64("rowNum", loadInfo.GetNumOfRows()),
		mlog.String("segmentType", segment.Type().String()),
		mlog.Int32("priority", int32(loadInfo.GetPriority())))

	if segment.GetCollection() == nil {
		err := merr.WrapErrCollectionNotFound(segment.Collection())
		mlog.Warn(context.TODO(), "failed to get collection while loading segment", mlog.Err(err))
		return err
	}
	if err := loader.loadSealedSegment(ctx, loadInfo, segment); err != nil {
		return err
	}

	relatedDataSize := calculateSegmentLogSize(segment.LoadInfo())
	segment.relatedDataSize.Store(relatedDataSize)
	binlogSize := calculateSegmentMemorySize(segment.LoadInfo())
	segment.manager.AddLoadedBinlogSize(binlogSize)
	segment.binlogSize.Store(binlogSize)

	return nil
}

func (loader *segmentLoader) newLazyBloomFilterSet(ctx context.Context, info *querypb.SegmentLoadInfo, pkFieldID int64) *pkoracle.BloomFilterSet {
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

func (loader *segmentLoader) loadLazyBloomFilter(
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

func (loader *segmentLoader) loadLazyBloomFilterFiles(ctx context.Context, paths []string, memSize int64, publish func([]*storage.PkStatistics)) error {
	if len(paths) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	release, err := reserveBloomFilterMemory(ctx, memSize, 0)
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

func reserveBloomFilterMemory(ctx context.Context, size int64, timeout time.Duration) (func(), error) {
	if !paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool() || size <= 0 {
		return func() {}, nil
	}
	// Reserve double the estimated size for temporary allocations during decoding.
	resource := C.CResourceUsage{memory_bytes: C.int64_t(size * 2)}
	if !C.TryReserveLoadingResourceWithTimeout(resource, C.int64_t(timeout.Milliseconds())) {
		return nil, merr.WrapErrSegmentRequestResourceFailed("memory",
			fmt.Sprintf("failed to reserve loading resource for bloom filters, totalMemorySize = %v MB",
				logutil.ToMB(float64(size))))
	}
	mlog.Debug(ctx, "reserved loading resource for bloom filters", mlog.Float64("totalMemorySizeMB", logutil.ToMB(float64(size))))
	return func() {
		C.ReleaseLoadingResource(resource)
		mlog.Debug(ctx, "released loading resource for bloom filters", mlog.Float64("totalMemorySizeMB", logutil.ToMB(float64(size))))
	}, nil
}

func (loader *segmentLoader) loadBloomFilter(
	ctx context.Context,
	bfs *pkoracle.BloomFilterSet,
	binlogPaths []string,
	downloader func(context.Context, []string) ([][]byte, error),
) error {
	stats, err := readBloomFilter(ctx, binlogPaths, downloader)
	if err != nil {
		return err
	}
	for _, stat := range stats {
		bfs.AddHistoricalStats(stat)
	}
	return nil
}

// bloomFilterDownloaderWithSchema returns the byte downloader used for PK bloom-filter
// stats. Milvus-table real-PK stats live in the external source filesystem;
// ordinary internal stats stay on the local chunk manager.
func (loader *segmentLoader) bloomFilterDownloaderWithSchema(collectionID int64, schema *schemapb.CollectionSchema, useExternalSpec bool) func(context.Context, []string) ([][]byte, error) {
	if !useExternalSpec {
		return loader.cm.MultiRead
	}
	extfs := packed.ExternalSpecContext{
		CollectionID: collectionID,
		Source:       schema.GetExternalSource(),
		Spec:         schema.GetExternalSpec(),
	}
	return func(ctx context.Context, paths []string) ([][]byte, error) {
		return readExternalFiles(ctx, createStorageConfig(), extfs, paths)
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

// loadDeltalogs applies historical deletes under the caller’s resource reservation.
func (loader *segmentLoader) loadDeltalogs(ctx context.Context, segment Segment, loadInfo *querypb.SegmentLoadInfo) error {
	deltaLogs := loadInfo.GetDeltalogs()
	ctx, sp := otel.Tracer(typeutil.QueryNodeRole).Start(ctx, fmt.Sprintf("LoadDeltalogs-%d", segment.ID()))
	defer sp.End()
	mlog.Debug(ctx, "loading delta...")

	var rowNums int64
	valid := func(binlog *datapb.Binlog, _ int) bool {
		// the segment has applied the delta logs, skip it
		if binlog.GetTimestampTo() > 0 && // this field may be missed in legacy versions
			binlog.GetTimestampTo() < segment.LastDeltaTimestamp() {
			return false
		}
		return true
	}
	for _, deltaLog := range deltaLogs {
		rowNums += lo.SumBy(lo.Filter(deltaLog.GetBinlogs(), valid), func(binlog *datapb.Binlog) int64 {
			return binlog.GetEntriesNum()
		})
	}

	var metadata deltaStorageMetadata
	if local, ok := segment.(*LocalSegment); ok && local.sealedMetadata != nil {
		metadata = local.sealedMetadata.delta
	} else {
		collection := loader.manager.Collection.Get(segment.Collection())
		if local, ok := segment.(*LocalSegment); ok {
			collection = local.GetCollection()
		}
		metadata = newDeltaStorageMetadata(collection.Schema())
	}
	deltaData, err := storage.NewDeltaDataWithPkType(rowNums, metadata.primaryKeyType)
	if err != nil {
		return err
	}

	readDeltaRecords := func(reader storage.RecordReader) error {
		defer reader.Close()
		for {
			dl, err := reader.Next()
			if err != nil {
				if err == io.EOF {
					break
				}
				return err
			}

			for i := 0; i < dl.Len(); i++ {
				var pk storage.PrimaryKey
				switch metadata.primaryKeyType {
				case schemapb.DataType_Int64:
					pk = storage.NewInt64PrimaryKey(dl.Column(0).(*array.Int64).Value(i))
				case schemapb.DataType_VarChar:
					pk = storage.NewVarCharPrimaryKey(dl.Column(0).(*array.String).Value(i))
				}
				ts := typeutil.Timestamp(dl.Column(1).(*array.Int64).Value(i))
				err = deltaData.Append(pk, ts)
				if err != nil {
					return err
				}
			}
		}
		return nil
	}

	if metadata.external && !metadata.milvusTable {
		mlog.Info(context.TODO(), "skip loading delta logs for non-milvus-table external collection")
		return nil
	}
	isMilvusTableRealPK := metadata.milvusTableRealPK
	useExplicitDeltalogs := isMilvusTableRealPK && len(deltaLogs) > 0
	readPaths := func(paths []string, opts ...storage.RwOption) error {
		if len(paths) == 0 {
			return nil
		}
		reader, err := storage.NewDeltalogReader(ctx, metadata.primaryKeyType, paths, opts...)
		if err != nil {
			return err
		}
		return readDeltaRecords(reader)
	}

	// Manifest-backed delta loading is shared by the parent segment and by
	// compact-to child manifests carried as a load-time delete overlay.
	readManifestDeltas := func(manifestPath string) error {
		if isMilvusTableRealPK {
			// Real-PK milvus-table manifests keep source deltalogs. Target-owned
			// deltalogs are only valid for virtual-PK translation.
			extfs := packed.ExternalSpecContext{
				CollectionID: segment.Collection(),
				Source:       metadata.source,
				Spec:         metadata.spec,
			}
			sourceDeltalogs, err := packed.GetDeltaLogsFromManifestWithExtfs(
				manifestPath,
				createStorageConfig(),
				extfs,
				common.TalonStageManifest,
			)
			if err != nil {
				return err
			}
			if err := validateMilvusTableRealPKDeltalogPaths(manifestPath, milvusTableDeltalogPaths(sourceDeltalogs)); err != nil {
				return err
			}
			if len(sourceDeltalogs) > 0 {
				storageV3Paths := make([]string, 0)
				legacyPaths := make([]string, 0)
				for _, deltalog := range sourceDeltalogs {
					for _, binlog := range lo.Filter(deltalog.GetBinlogs(), valid) {
						if packed.IsMilvusTableStorageV3DeltalogPath(binlog.GetLogPath()) {
							storageV3Paths = append(storageV3Paths, binlog.GetLogPath())
						} else {
							legacyPaths = append(legacyPaths, binlog.GetLogPath())
						}
					}
				}
				if len(storageV3Paths) > 0 {
					reader, err := storage.NewDeltalogReader(
						ctx,
						metadata.primaryKeyType,
						storageV3Paths,
						storage.WithVersion(storage.StorageV3),
						storage.WithStorageConfig(createStorageConfig()),
						storage.WithExternalReaderContext(extfs),
					)
					if err != nil {
						return err
					}
					if err := readDeltaRecords(reader); err != nil {
						return err
					}
				}
				if len(legacyPaths) > 0 {
					reader, err := storage.NewDeltalogReader(
						ctx,
						metadata.primaryKeyType,
						legacyPaths,
						storage.WithVersion(storage.StorageV1),
						storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
							return readExternalFiles(ctx, createStorageConfig(), extfs, paths)
						}),
					)
					if err != nil {
						return err
					}
					if err := readDeltaRecords(reader); err != nil {
						return err
					}
				}
			}
		} else {
			// V3: delta data lives in manifest.
			var paths []string
			if manifest := packed.LoadManifestFromContext(ctx, manifestPath); manifest != nil {
				paths = manifest.DeltaPaths()
			} else {
				var err error
				paths, err = packed.GetDeltaLogPathsFromManifest(manifestPath, createStorageConfig(), common.TalonStageManifest)
				if err != nil {
					return err
				}
			}
			if err := readPaths(paths,
				storage.WithStorageConfig(createStorageConfig()),
				storage.WithVersion(storage.StorageV3),
			); err != nil {
				return err
			}
		}
		return nil
	}

	if manifestPath := loadInfo.GetManifestPath(); manifestPath != "" && !useExplicitDeltalogs {
		if err := readManifestDeltas(manifestPath); err != nil {
			return err
		}
	} else {
		// V1: delta data referenced by Deltalogs entries
		paths := make([]string, 0)
		for _, deltalog := range deltaLogs {
			for _, binlog := range lo.Filter(deltalog.Binlogs, valid) {
				if p := binlog.GetLogPath(); p != "" {
					paths = append(paths, p)
				}
			}
		}
		if err := readPaths(paths,
			storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
				return loader.cm.MultiRead(ctx, paths)
			}),
		); err != nil {
			return err
		}
	}

	// Child manifests are loaded after the parent delete source so all delete
	// records are folded into the same DeltaData before segcore sees the segment.
	for _, manifestPath := range loadInfo.GetChildManifestPaths() {
		if err := readManifestDeltas(manifestPath); err != nil {
			return err
		}
	}

	err = segment.LoadDeltaData(ctx, deltaData)
	if err != nil {
		return err
	}

	mlog.Debug(ctx, "load delta logs done", mlog.Int64("deleteCount", deltaData.DeleteRowCount()))
	return nil
}

func milvusTableDeltalogPaths(deltaLogs []*datapb.FieldBinlog) []string {
	paths := make([]string, 0)
	for _, deltaLog := range deltaLogs {
		for _, binlog := range deltaLog.GetBinlogs() {
			if binlog.GetLogPath() != "" {
				paths = append(paths, binlog.GetLogPath())
			}
		}
	}
	return paths
}

// validateMilvusTableRealPKDeltalogPaths rejects target-owned deltalogs from a
// real-PK milvus-table manifest. Real-PK load may consume source StorageV3
// deltas and legacy snapshot L0 deltas; target-owned deltas are reserved for
// virtual-PK translation.
func validateMilvusTableRealPKDeltalogPaths(manifestPath string, deltaPaths []string) error {
	basePath, _, err := packed.UnmarshalManifestPath(manifestPath)
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "parse milvus-table manifest path")
	}
	targetDeltaPrefix := strings.TrimRight(basePath, "/") + "/_delta/"
	for _, deltaPath := range deltaPaths {
		if deltaPath == "" {
			continue
		}
		if strings.HasPrefix(deltaPath, targetDeltaPrefix) {
			return merr.WrapErrServiceInternalMsg("milvus-table real-PK manifest must not contain target-owned deltalog %s", deltaPath)
		}
		if err := packed.ValidateMilvusTableSourceDeltalogPath(deltaPath); err != nil {
			return err
		}
	}
	return nil
}

// readExternalFiles reads whole files through packed external-spec filesystem
// aliases and checks ctx before each potentially large read.
func readExternalFiles(
	ctx context.Context,
	storageConfig *indexpb.StorageConfig,
	extfs packed.ExternalSpecContext,
	paths []string,
) ([][]byte, error) {
	data := make([][]byte, len(paths))
	for i, path := range paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		content, err := packed.ReadFileWithExternalSpec(storageConfig, path, extfs)
		if err != nil {
			return nil, err
		}
		data[i] = content
	}
	return data, nil
}

func (loader *segmentLoader) LoadDeltaLogsWithoutResource(ctx context.Context, segment Segment, loadInfo *querypb.SegmentLoadInfo) error {
	return loader.loadDeltalogs(ctx, segment, loadInfo)
}

func createStorageConfig() *indexpb.StorageConfig {
	params := paramtable.Get()
	if params.CommonCfg.StorageType.GetValue() == "local" {
		return &indexpb.StorageConfig{
			RootPath:    params.LocalStorageCfg.Path.GetValue(),
			StorageType: params.CommonCfg.StorageType.GetValue(),
			// External collections may reference an s3:// source even when the
			// primary storage is local, so the connection cap still applies.
			MaxConnections:              uint32(params.MinioCfg.MaxConnections.GetAsInt()),
			TalonMode:                   params.CommonCfg.StorageTalonMode.GetAsUint32(),
			TalonEnabledStages:          params.CommonCfg.StorageTalonEnabledStages.GetAsUint32(),
			TalonSmallReadThreshold:     params.CommonCfg.StorageTalonSmallReadThreshold.GetAsUint32(),
			TalonCoordinator:            params.CommonCfg.StorageTalonCoordinator.GetValue(),
			TalonNamespace:              params.CommonCfg.TalonNamespace(),
			TalonBlockSize:              params.CommonCfg.StorageTalonBlockSize.GetAsUint32(),
			TalonMaxIdlePerAddr:         params.CommonCfg.StorageTalonMaxIdlePerAddr.GetAsUint32(),
			TalonEnableForExternalTable: params.CommonCfg.StorageTalonEnableForExternalTable.GetAsBool(),
		}
	}
	return &indexpb.StorageConfig{
		Address:                     params.MinioCfg.Address.GetValue(),
		AccessKeyID:                 params.MinioCfg.AccessKeyID.GetValue(),
		SecretAccessKey:             params.MinioCfg.SecretAccessKey.GetValue(),
		UseSSL:                      params.MinioCfg.UseSSL.GetAsBool(),
		SslCACert:                   params.MinioCfg.SslCACert.GetValue(),
		BucketName:                  params.MinioCfg.BucketName.GetValue(),
		RootPath:                    params.MinioCfg.RootPath.GetValue(),
		UseIAM:                      params.MinioCfg.UseIAM.GetAsBool(),
		IAMEndpoint:                 params.MinioCfg.IAMEndpoint.GetValue(),
		StorageType:                 params.CommonCfg.StorageType.GetValue(),
		Region:                      params.MinioCfg.Region.GetValue(),
		UseVirtualHost:              params.MinioCfg.UseVirtualHost.GetAsBool(),
		CloudProvider:               params.MinioCfg.CloudProvider.GetValue(),
		RequestTimeoutMs:            params.MinioCfg.RequestTimeoutMs.GetAsInt64(),
		MaxConnections:              uint32(params.MinioCfg.MaxConnections.GetAsInt()),
		GcpCredentialJSON:           params.MinioCfg.GcpCredentialJSON.GetValue(),
		SslTlsMinVersion:            params.MinioCfg.SslTLSMinVersion.GetValue(),
		UseCrc32CChecksum:           params.MinioCfg.UseCRC32C.GetAsBool(),
		TalonMode:                   params.CommonCfg.StorageTalonMode.GetAsUint32(),
		TalonEnabledStages:          params.CommonCfg.StorageTalonEnabledStages.GetAsUint32(),
		TalonSmallReadThreshold:     params.CommonCfg.StorageTalonSmallReadThreshold.GetAsUint32(),
		TalonCoordinator:            params.CommonCfg.StorageTalonCoordinator.GetValue(),
		TalonNamespace:              params.CommonCfg.TalonNamespace(),
		TalonBlockSize:              params.CommonCfg.StorageTalonBlockSize.GetAsUint32(),
		TalonMaxIdlePerAddr:         params.CommonCfg.StorageTalonMaxIdlePerAddr.GetAsUint32(),
		TalonEnableForExternalTable: params.CommonCfg.StorageTalonEnableForExternalTable.GetAsBool(),
	}
}

func (loader *segmentLoader) patchEntryNumber(ctx context.Context, segment *LocalSegment, loadInfo *querypb.SegmentLoadInfo) error {
	var needReset bool

	segment.fieldIndexes.Range(func(indexID int64, info *IndexedFieldInfo) bool {
		for _, info := range info.FieldBinlog.GetBinlogs() {
			if info.GetEntriesNum() == 0 {
				needReset = true
				return false
			}
		}
		return true
	})
	if !needReset {
		return nil
	}

	mlog.Warn(context.TODO(), "legacy segment binlog found, start to patch entry num", mlog.Int64("segmentID", segment.ID()))
	rowIDField := lo.FindOrElse(loadInfo.BinlogPaths, nil, func(binlog *datapb.FieldBinlog) bool {
		return binlog.GetFieldID() == common.RowIDField
	})

	if rowIDField == nil {
		return merr.WrapErrDataIntegrityMsg("rowID field binlog not found")
	}

	counts := make([]int64, 0, len(rowIDField.GetBinlogs()))
	for _, binlog := range rowIDField.GetBinlogs() {
		// binlog.LogPath has already been filled
		bs, err := loader.cm.Read(ctx, binlog.LogPath)
		if err != nil {
			return err
		}

		// get binlog entry num from rowID field
		// since header does not store entry numb, we have to read all data here

		reader, err := storage.NewBinlogReader(bs)
		if err != nil {
			return err
		}
		er, err := reader.NextEventReader()
		if err != nil {
			return err
		}

		rowIDs, _, err := er.GetInt64FromPayload()
		if err != nil {
			return err
		}
		counts = append(counts, int64(len(rowIDs)))
	}

	var err error
	segment.fieldIndexes.Range(func(indexID int64, info *IndexedFieldInfo) bool {
		if len(info.FieldBinlog.GetBinlogs()) != len(counts) {
			err = merr.WrapErrDataIntegrityMsg("rowID & index binlog number not matched")
			return false
		}
		for i, binlog := range info.FieldBinlog.GetBinlogs() {
			binlog.EntriesNum = counts[i]
		}
		return true
	})
	return err
}

func (loader *segmentLoader) estimateSegmentLoadingResourceUsageWithSchema(ctx context.Context, schema *schemapb.CollectionSchema, segmentLoadInfos ...*querypb.SegmentLoadInfo) (*ResourceUsage, uint64, error) {
	if len(segmentLoadInfos) == 0 {
		return &ResourceUsage{}, 0, nil
	}

	logger := mlog.With(
		mlog.Int64("collectionID", segmentLoadInfos[0].GetCollectionID()),
	)

	maxFactor := resourceEstimateFactor{
		memoryUsageFactor:           paramtable.Get().QueryNodeCfg.LoadMemoryUsageFactor.GetAsFloat(),
		EnableInterminSegmentIndex:  paramtable.Get().QueryNodeCfg.EnableInterminSegmentIndex.GetAsBool(),
		tempSegmentIndexFactor:      paramtable.Get().QueryNodeCfg.InterimIndexMemExpandRate.GetAsFloat(),
		deltaDataExpansionFactor:    paramtable.Get().QueryNodeCfg.DeltaDataExpansionRate.GetAsFloat(),
		jsonKeyStatsExpansionFactor: paramtable.Get().QueryNodeCfg.JSONKeyStatsExpansionFactor.GetAsFloat(),
		textIndexExpansionFactor:    paramtable.Get().QueryNodeCfg.TextIndexExpansionFactor.GetAsFloat(),
		TieredEvictionEnabled:       paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool(),
		externalRawDataFactor:       paramtable.Get().QueryNodeCfg.ExternalCollectionRawDataFactor.GetAsFloat(),
	}
	maxSegmentSize := uint64(0)
	predictMemUsage := uint64(0)
	predictDiskUsage := uint64(0)
	var predictGpuMemUsage []uint64
	mmapFieldCount := 0
	for _, loadInfo := range segmentLoadInfos {
		loadSchema := schema
		if loadSchema == nil {
			loadSchema = loader.manager.Collection.Get(loadInfo.GetCollectionID()).Schema()
		}
		loadingUsage, err := estimateLoadingResourceUsageOfSegment(loadSchema, loadInfo, maxFactor)
		if err != nil {
			logger.Warn(ctx, "failed to estimate max resource usage of segment",
				mlog.Int64("collectionID", loadInfo.GetCollectionID()),
				mlog.Int64("segmentID", loadInfo.GetSegmentID()),
				mlog.Err(err))
			return nil, 0, err
		}

		logger.Debug(ctx, "segment resource for loading",
			mlog.Int64("segmentID", loadInfo.GetSegmentID()),
			mlog.Float64("loadingMemoryUsage(MB)", logutil.ToMB(float64(loadingUsage.MemorySize))),
			mlog.Float64("loadingDiskUsage(MB)", logutil.ToMB(float64(loadingUsage.DiskSize))),
			mlog.Float64("memoryLoadFactor", maxFactor.memoryUsageFactor),
		)
		mmapFieldCount += loadingUsage.MmapFieldCount
		predictDiskUsage += loadingUsage.DiskSize
		predictMemUsage += loadingUsage.MemorySize
		predictGpuMemUsage = append(predictGpuMemUsage, loadingUsage.FieldGpuMemorySize...)
		if loadingUsage.MemorySize > maxSegmentSize {
			maxSegmentSize = loadingUsage.MemorySize
		}
	}

	return &ResourceUsage{
		MemorySize:         predictMemUsage,
		DiskSize:           predictDiskUsage,
		MmapFieldCount:     mmapFieldCount,
		FieldGpuMemorySize: predictGpuMemUsage,
	}, maxSegmentSize, nil
}

// checkLoadingResource checks physical resource limits for an already-estimated loading usage.
// Callers that race with load resource commits must hold loader.mut.
func (loader *segmentLoader) checkLoadingResource(
	ctx context.Context,
	logger *mlog.Logger,
	loadingUsage *ResourceUsage,
	maxSegmentSize uint64,
	totalMem uint64,
	memUsage uint64,
	localDiskUsage int64,
) error {
	memUsage += loader.committedResource.MemorySize
	if memUsage == 0 || totalMem == 0 {
		return merr.WrapErrServiceInternalMsg("get memory failed when checkLoadingResource")
	}

	diskUsage := uint64(localDiskUsage) + loader.committedResource.DiskSize
	predictMemUsage := memUsage + loadingUsage.MemorySize
	predictDiskUsage := diskUsage + loadingUsage.DiskSize

	logger.Debug(ctx, "predict memory and disk usage while loading (in MiB)",
		mlog.Float64("maxSegmentSize(MB)", logutil.ToMB(float64(maxSegmentSize))),
		mlog.Float64("committedMemSize(MB)", logutil.ToMB(float64(loader.committedResource.MemorySize))),
		mlog.Float64("memLimit(MB)", logutil.ToMB(float64(totalMem))),
		mlog.Float64("memUsage(MB)", logutil.ToMB(float64(memUsage))),
		mlog.Float64("committedDiskSize(MB)", logutil.ToMB(float64(loader.committedResource.DiskSize))),
		mlog.Float64("diskUsage(MB)", logutil.ToMB(float64(diskUsage))),
		mlog.Float64("predictMemUsage(MB)", logutil.ToMB(float64(predictMemUsage))),
		mlog.Float64("predictDiskUsage(MB)", logutil.ToMB(float64(predictDiskUsage))),
		mlog.Int("mmapFieldCount", loadingUsage.MmapFieldCount),
	)

	if !paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool() {
		// fallback to original segment loading logic
		if predictMemUsage > uint64(float64(totalMem)*paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.GetAsFloat()) {
			mlog.Warn(context.TODO(), "load segment failed, OOM if load",
				mlog.String("resourceType", "Memory"),
				mlog.Float64("maxSegmentSizeMB", logutil.ToMB(float64(maxSegmentSize))),
				mlog.Float64("memUsageMB", logutil.ToMB(float64(memUsage))),
				mlog.Float64("predictMemUsageMB", logutil.ToMB(float64(predictMemUsage))),
				mlog.Float64("totalMemMB", logutil.ToMB(float64(totalMem))),
				mlog.Float64("thresholdFactor", paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.GetAsFloat()),
			)
			return merr.WrapErrSegmentRequestResourceFailed("Memory")
		}

		if predictDiskUsage > uint64(float64(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsInt64())*paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.GetAsFloat()) {
			mlog.Warn(context.TODO(), "load segment failed, disk space is not enough",
				mlog.String("resourceType", "Disk"),
				mlog.Float64("diskUsageMB", logutil.ToMB(float64(diskUsage))),
				mlog.Float64("predictDiskUsageMB", logutil.ToMB(float64(predictDiskUsage))),
				mlog.Float64("totalDiskMB", logutil.ToMB(float64(uint64(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsInt64())))),
				mlog.Float64("thresholdFactor", paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.GetAsFloat()),
			)
			return merr.WrapErrSegmentRequestResourceFailed("Disk")
		}
	}

	return checkSegmentGpuMemSize(loadingUsage.FieldGpuMemorySize, float32(paramtable.Get().GpuConfig.OverloadedMemoryThresholdPercentage.GetAsFloat()))
}

// this function is used to estimate the logical resource usage of a segment, which should only be used when tiered eviction is enabled
// the result is the final resource usage of the segment inevictable part plus the final usage of evictable part with cache ratio applied
// TODO: the inevictable part is not correct, since we cannot know the final resource usage of interim index and default-value column before loading,
// current they are ignored, but we should consider them in the future
func estimateLogicalResourceUsageOfSegment(schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, multiplyFactor resourceEstimateFactor) (usage *ResourceUsage, err error) {
	options := loadresource.DefaultSegmentFinalEstimateOptions()
	options.DeltaDataExpansionFactor = multiplyFactor.deltaDataExpansionFactor
	options.JSONKeyStatsExpansionFactor = multiplyFactor.jsonKeyStatsExpansionFactor
	options.TextIndexExpansionFactor = multiplyFactor.textIndexExpansionFactor
	options.TieredEvictionEnabled = multiplyFactor.TieredEvictionEnabled
	options.TieredEvictableMemoryCacheRatio = multiplyFactor.TieredEvictableMemoryCacheRatio
	options.TieredEvictableDiskCacheRatio = multiplyFactor.TieredEvictableDiskCacheRatio
	estimate, err := loadresource.EstimateSegmentFinalResource(context.Background(), schema, loadInfo, options, func(fn func() error) error {
		_, err := GetDynamicPool().Submit(func() (any, error) {
			return nil, fn()
		}).Await()
		return err
	})
	if err != nil {
		return nil, err
	}

	mlog.Debug(context.TODO(), "estimate logical resource usage result",
		mlog.Int64("segmentID", loadInfo.GetSegmentID()),
		mlog.Uint64("memorySize", estimate.MemoryBytes),
		mlog.Uint64("diskSize", estimate.DiskBytes),
	)

	return &ResourceUsage{
		MemorySize: estimate.MemoryBytes,
		DiskSize:   estimate.DiskBytes,
	}, nil
}

// estimateLoadingResourceUsageOfSegment estimates the resource usage of the segment when loading,
// it will return two different results, depending on the value of tiered eviction parameter:
//   - when tiered eviction is enabled, the result is the max resource usage of the segment that cannot be managed by caching layer,
//     which should be a subset of the segment inevictable part
//   - when tiered eviction is disabled, the result is the max resource usage of both the segment evictable and inevictable part
func estimateLoadingResourceUsageOfSegment(schema *schemapb.CollectionSchema, loadInfo *querypb.SegmentLoadInfo, multiplyFactor resourceEstimateFactor) (usage *ResourceUsage, err error) {
	options := loadresource.DefaultSegmentLoadingEstimateOptions()
	options.DeltaDataExpansionFactor = multiplyFactor.deltaDataExpansionFactor
	options.JSONKeyStatsExpansionFactor = multiplyFactor.jsonKeyStatsExpansionFactor
	options.TextIndexExpansionFactor = multiplyFactor.textIndexExpansionFactor
	options.TieredEvictionEnabled = multiplyFactor.TieredEvictionEnabled
	options.EnableInterimSegmentIndex = multiplyFactor.EnableInterminSegmentIndex
	options.TempSegmentIndexFactor = multiplyFactor.tempSegmentIndexFactor
	options.ExternalRawDataFactor = multiplyFactor.externalRawDataFactor

	estimate, err := loadresource.EstimateSegmentLoadingResource(context.Background(), schema, loadInfo, options, func(fn func() error) error {
		_, err := GetDynamicPool().Submit(func() (any, error) {
			return nil, fn()
		}).Await()
		return err
	})
	if err != nil {
		return nil, err
	}

	return &ResourceUsage{
		MemorySize:         estimate.MemoryBytes,
		DiskSize:           estimate.DiskBytes,
		MmapFieldCount:     estimate.MmapFieldCount,
		FieldGpuMemorySize: estimate.FieldGPUMemoryBytes,
	}, nil
}

// prepareIndexLoadParams injects QueryNode-local index load parameters into each
// index's IndexParams in place. These params (e.g. DISKANN num_load_thread) are
// derived from local QueryNode resources/config and are never persisted in the
// index metadata, so they must be re-injected on every load path before the load
// info reaches segcore. Both full-load (Load) and Reopen call this; skipping it
// on Reopen was the root cause of issue #51249 (segcore asserts
// "param num_load_thread is empty" while loading a DISKANN index).
func prepareIndexLoadParams(indexInfos []*querypb.FieldIndexInfo) error {
	for _, indexInfo := range indexInfos {
		if indexInfo == nil {
			continue
		}
		indexParams := funcutil.KeyValuePair2Map(indexInfo.GetIndexParams())

		// some build params also exist in indexParams, which are useless during loading process
		if vecindexmgr.GetVecIndexMgrInstance().IsDiskANN(indexParams["index_type"]) {
			if err := indexparams.SetDiskIndexLoadParams(paramtable.Get(), indexParams, indexInfo.GetNumRows()); err != nil {
				return err
			}
		}

		// set whether enable offset cache for bitmap index
		if indexParams["index_type"] == indexparamcheck.IndexBitmap {
			indexparams.SetBitmapIndexLoadParams(paramtable.Get(), indexParams)
		}

		if err := indexparams.AppendPrepareLoadParams(paramtable.Get(), indexParams); err != nil {
			return err
		}

		indexInfo.IndexParams = funcutil.Map2KeyValuePair(indexParams)
	}
	return nil
}

func getBinlogDataMemorySize(fieldBinlog *datapb.FieldBinlog) int64 {
	fieldSize := int64(0)
	for _, binlog := range fieldBinlog.Binlogs {
		fieldSize += binlog.GetMemorySize()
	}

	return fieldSize
}

func gpuIndexRequiresGpu(indexParams []*commonpb.KeyValuePair) bool {
	indexParamMap := funcutil.KeyValuePair2Map(indexParams)
	indexType := indexParamMap[common.IndexTypeKey]

	switch indexType {
	case "GPU_CAGRA", "GPU_CUVS_CAGRA":
	case "GPU_BRUTE_FORCE", "GPU_CUVS_BRUTE_FORCE",
		"GPU_IVF_FLAT", "GPU_CUVS_IVF_FLAT",
		"GPU_IVF_PQ", "GPU_CUVS_IVF_PQ":
		return true
	default:
		return false
	}

	err := indexparams.AppendPrepareLoadParams(paramtable.Get(), indexParamMap)
	if err != nil {
		mlog.Warn(context.TODO(), "failed to append prepare load params for gpu index resource check",
			mlog.String("indexType", indexType),
			mlog.Err(err))
	}

	adaptForCPU, ok := indexParamMap["adapt_for_cpu"]
	if ok {
		enabled, err := strconv.ParseBool(adaptForCPU)
		if err == nil && enabled {
			return false
		}
	}
	return true
}

func checkSegmentGpuMemSize(fieldGpuMemSizeList []uint64, OverloadedMemoryThresholdPercentage float32) error {
	gpuInfos, err := hardware.GetAllGPUMemoryInfo()
	if err != nil {
		if len(fieldGpuMemSizeList) == 0 {
			return nil
		}
		return err
	}
	var usedGpuMem []uint64
	var maxGpuMemSize []uint64
	for _, gpuInfo := range gpuInfos {
		usedGpuMem = append(usedGpuMem, gpuInfo.TotalMemory-gpuInfo.FreeMemory)
		maxGpuMemSize = append(maxGpuMemSize, uint64(float32(gpuInfo.TotalMemory)*OverloadedMemoryThresholdPercentage))
	}
	currentGpuMem := usedGpuMem
	for _, fieldGpuMem := range fieldGpuMemSizeList {
		var minId int = -1
		var minGpuMem uint64 = math.MaxUint64
		for i := int(0); i < len(gpuInfos); i++ {
			GpuiMem := currentGpuMem[i] + fieldGpuMem
			if GpuiMem < maxGpuMemSize[i] && GpuiMem < minGpuMem {
				minId = i
				minGpuMem = GpuiMem
			}
		}
		if minId == -1 {
			mlog.Warn(context.TODO(), "load segment failed, GPU OOM if loaded",
				mlog.String("resourceType", "GPU"),
				mlog.Uint64("gpuMemUsageBytes", fieldGpuMem),
				mlog.Any("usedGpuMemBytes", usedGpuMem),
				mlog.Any("maxGpuMemBytes", maxGpuMemSize),
			)
			return merr.WrapErrSegmentRequestResourceFailed("GPU")
		}
		currentGpuMem[minId] = minGpuMem
	}
	return nil
}
