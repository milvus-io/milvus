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
	"cmp"
	"context"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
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
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/logutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type Loader interface {
	// LoadDeltaLogsWithoutResource loads deltalog into the provided segment
	// when the caller has already reserved loading resources.
	LoadDeltaLogsWithoutResource(ctx context.Context, segment Segment, loadInfo *querypb.SegmentLoadInfo) error

	// LoadSegment loads base sealed segment data and blocking index files into
	// the provided segment without putting it into SegmentManager. startPK may
	// launch companion work only after successful admission. The caller must
	// release a non-nil reservation even on error, after joining companion work
	// and destroying any failed segment.
	LoadSegment(ctx context.Context, segment Segment, loadInfo *querypb.SegmentLoadInfo, startPK func(lazy bool)) (LoadResourceReservation, error)

	// PrepareReadState requires the private info returned by PrepareSegmentLoadInfo.
	PrepareReadState(ctx context.Context, segment *LocalSegment, reuse ReadState, info *querypb.SegmentLoadInfo, collection *Collection, loadPK func(lazy bool) error) (ReadState, error)

	LoadBloomFilterSetWithSchema(ctx context.Context, schema *schemapb.CollectionSchema, lazy bool, infos ...*querypb.SegmentLoadInfo) ([]*pkoracle.BloomFilterSet, error)

	// GetChunkManager returns the chunk manager for remote storage access.
	GetChunkManager() storage.ChunkManager

	// GetLocalDiskUsage returns the cached size of the local storage directory.
	GetLocalDiskUsage() (int64, error)
}

type LoadResourceReservation interface {
	Release()
}

type LoadResource = loadresource.LoadResource

type resourceEstimateFactor struct {
	deltaDataExpansionFactor        float64
	jsonKeyStatsExpansionFactor     float64
	textIndexExpansionFactor        float64
	TieredEvictionEnabled           bool
	TieredEvictableMemoryCacheRatio float64
	TieredEvictableDiskCacheRatio   float64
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

	pacer segmentLoadPacer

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
	prepared := proto.Clone(info).(*querypb.SegmentLoadInfo)
	if len(prepared.GetIndexInfos()) > 0 {
		// Historical JSON flat indexes are logical-only.
		prepared.IndexInfos = slices.DeleteFunc(prepared.IndexInfos, func(index *querypb.FieldIndexInfo) bool {
			return indexparams.IsJSONFlatIndex(typeutil.GetFieldByID(schema, index.GetFieldID()).GetDataType(), index.GetIndexParams())
		})
	}
	configureUseTakeForOutput(prepared, schema)
	if err := prepareIndexLoadParams(prepared.GetIndexInfos()); err != nil {
		return nil, err
	}
	return prepared, nil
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

func (loader *segmentLoader) GetChunkManager() storage.ChunkManager {
	return loader.cm
}

// LoadBloomFilterSetWithSchema prepares QueryView PK candidates.
func (loader *segmentLoader) LoadBloomFilterSetWithSchema(ctx context.Context, schema *schemapb.CollectionSchema, lazy bool, infos ...*querypb.SegmentLoadInfo) ([]*pkoracle.BloomFilterSet, error) {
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
	if lazy && bloomFilterEnabled && !isExternalCollection && !isMilvusTableRealPK {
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

	// The QV plan already reserved eager decoding. Lazy reads reserve at first use.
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

	err := funcutil.ProcessFuncParallel(segmentNum, segmentNum, loadRemoteFunc, "loadRemoteFunc")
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

func (loader *segmentLoader) loadSealedSegment(ctx context.Context, loadInfo *querypb.SegmentLoadInfo, segment *LocalSegment, plan *segcore.SegmentLoadPlan) (err error) {
	if plan == nil {
		return merr.WrapErrServiceInternalMsg("missing load plan for sealed segment %d", segment.ID())
	}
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
		if err := segment.load(ctx, loadInfo, plan.Execute); err != nil {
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
	startPK func(lazy bool),
) (reservation LoadResourceReservation, err error) {
	local, ok := seg.(*LocalSegment)
	if !ok || local == nil {
		return nil, merr.WrapErrParameterInvalid("LocalSegment", fmt.Sprintf("%T", seg))
	}
	collection := local.GetCollection()
	if collection == nil {
		return nil, merr.WrapErrCollectionNotFound(local.Collection())
	}
	if local.Type() != SegmentTypeSealed {
		return nil, merr.WrapErrParameterInvalid(SegmentTypeSealed, local.Type())
	}
	if err := local.PinIfNotReleased(); err != nil {
		return nil, err
	}
	defer local.Unpin()
	// Claim the load before planning or reserving. A pin alone only prevents
	// destruction, and a loaded segment must not be accounted for again.
	guard, err := local.StartLoadData()
	if err != nil || guard == nil {
		return nil, err
	}
	defer func() {
		if cause := recover(); cause != nil {
			guard.Done(context.Canceled)
			if reservation != nil {
				reservation.Release()
			}
			panic(cause)
		}
		guard.Done(err)
	}()

	// NewSegment captured load info after PrepareSegmentLoadInfo injected local parameters.
	schema := collection.Schema()
	plan, err := segcore.PrepareSegmentLoadPlan(ctx, local.csegment)
	if err != nil {
		return nil, err
	}
	defer plan.Close()
	pk := newBasePKMode(schema)
	reservation, err = loader.admitNativePlan(ctx, schema, loadInfo, plan, pk, 0)
	if err != nil {
		return nil, err
	}
	if startPK != nil {
		startPK(pk == lazyPK)
	}
	if err := loader.loadSealedSegment(ctx, loadInfo, local, plan); err != nil {
		local.ReleaseSegmentData()
		return reservation, err
	}

	relatedDataSize := calculateSegmentLogSize(local.LoadInfo())
	local.relatedDataSize.Store(relatedDataSize)
	binlogSize := calculateSegmentMemorySize(local.LoadInfo())
	local.manager.AddLoadedBinlogSize(binlogSize)
	local.binlogSize.Store(binlogSize)

	return reservation, nil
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

func deltaWatermark(segment Segment, info *querypb.SegmentLoadInfo) uint64 {
	if len(info.GetDeltalogs()) == 0 {
		return 0
	}
	return segment.LastDeltaTimestamp()
}

// loadDeltalogs applies historical deletes and typed updates before publication.
func (loader *segmentLoader) loadDeltalogs(ctx context.Context, segment Segment, loadInfo *querypb.SegmentLoadInfo, watermark uint64, schema *schemapb.CollectionSchema) error {
	deltaLogs := loadInfo.GetDeltalogs()
	ctx, sp := otel.Tracer(typeutil.QueryNodeRole).Start(ctx, fmt.Sprintf("LoadDeltalogs-%d", segment.ID()))
	defer sp.End()
	mlog.Debug(ctx, "loading delta...")

	var rowNums int64
	// The watermark and row count below apply only to DELETEs. Older
	// UPDATEs can still affect historical reads or entirely different PKs.
	var updateFiles []*datapb.Binlog
	var deletePaths []string
	for _, group := range deltaLogs {
		for _, file := range group.GetBinlogs() {
			if file.GetUpdateKeys() != 0 {
				updateFiles = append(updateFiles, file)
			} else if loadresource.DeltaLogPending(file, watermark) {
				rowNums += file.GetEntriesNum()
				if path := file.GetLogPath(); path != "" {
					deletePaths = append(deletePaths, path)
				}
			}
		}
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
	// A new QueryView can use a newer schema than the original physical load.
	if schema == nil {
		schema = metadata.schema
	}
	deltaData, err := storage.NewDeltaDataWithPkType(rowNums, metadata.primaryKeyType)
	if err != nil {
		return err
	}

	// Decoded rows own their PK lists and assignments. Check every file
	// before applying updates, including the reader's final count checks.
	var updates []deltacodec.Row
	scope := deltacodec.Layout{
		CollectionID: segment.Collection(), PartitionID: loadInfo.GetPartitionID(),
		VChannel: loadInfo.GetInsertChannel(), PKType: metadata.primaryKeyType,
	}
	readUpdate := func(r *packed.PackedReader) error {
		if err := scope.ValidateIdentity(); err != nil {
			return err
		}
		layout, err := deltacodec.ReadLayout(scope, r.Schema(), schema)
		if err != nil {
			return err
		}
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			record, err := r.ReadNext()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			rows, err := deltacodec.Decode(layout, record)
			if err != nil {
				return err
			}
			updates = append(updates, rows...)
		}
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

	// The parent and compact-to child manifests can both contain DELETE and UPDATE files.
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
				sourceWatermark := segment.LastDeltaTimestamp()
				for _, deltalog := range sourceDeltalogs {
					for _, binlog := range deltalog.GetBinlogs() {
						if !loadresource.DeltaLogPending(binlog, sourceWatermark) {
							continue
						}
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
			if len(paths) == 0 {
				return nil
			}
			plugin, err := hookutil.GetCollectionPluginContext(schema.GetProperties(), segment.Collection())
			if err != nil {
				return err
			}
			if err := readPaths(paths,
				storage.WithStorageConfig(createStorageConfig()),
				storage.WithVersion(storage.StorageV3),
				storage.WithPluginContext(plugin),
				storage.WithUpdateDeltaHandler(readUpdate),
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
		// Typed UPDATE files use the packed format even on a legacy parent.
		if len(updateFiles) > 0 {
			cfg := createStorageConfig()
			plugin, err := hookutil.GetCollectionPluginContext(schema.GetProperties(), segment.Collection())
			if err != nil {
				return err
			}
			for _, file := range updateFiles {
				if file.GetUpdateKeys() < 0 || file.GetLogPath() == "" {
					return merr.WrapErrDataIntegrityMsg("invalid UPDATE delta %d", file.GetLogID())
				}
				err := storage.ReadMutationDelta(ctx, file, scope, schema, cfg, plugin, func(batch storage.MutationDelta) error {
					updates = append(updates, batch.Rows...)
					return nil
				})
				if err != nil {
					return merr.Wrapf(err, "reading segment %d UPDATE delta %d", segment.ID(), file.GetLogID())
				}
			}
		}
		if err := readPaths(deletePaths,
			storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
				return loader.cm.MultiRead(ctx, paths)
			}),
		); err != nil {
			return err
		}
	}

	// Load all DELETEs before resolving UPDATE targets at their respective timestamps.
	for _, manifestPath := range loadInfo.GetChildManifestPaths() {
		if err := readManifestDeltas(manifestPath); err != nil {
			return err
		}
	}

	err = segment.LoadDeltaData(ctx, deltaData)
	if err != nil {
		return err
	}

	if len(updates) > 0 {
		if err := replaySealedUpdates(ctx, segment, updates, loadInfo.GetCommitTimestamp()); err != nil {
			return err
		}
	}

	mlog.Debug(ctx, "load delta logs done", mlog.Int64("deleteCount", deltaData.DeleteRowCount()))
	return nil
}

// Parent and child files can overlap. Keep the ordered append path and let
// UpdatesRecord deduplicate equal (field, offset, TS) across files and live replay.
func replaySealedUpdates(ctx context.Context, segment Segment, updates []deltacodec.Row, commitTS uint64) error {
	local, ok := segment.(*LocalSegment)
	if !ok || local.Type() != SegmentTypeSealed {
		return merr.WrapErrServiceInternalMsg("historical UPDATE requires a sealed segment")
	}
	slices.SortStableFunc(updates, func(a, b deltacodec.Row) int { return cmp.Compare(a.TimeTick, b.TimeTick) })
	for _, row := range updates {
		// Imported rows only become eligible strictly after their commit TS.
		if row.TimeTick <= commitTS {
			continue
		}
		body := &messagespb.UpdateMessageBody{PrimaryKeys: row.PrimaryKeys, Assignments: row.Assignments}
		if err := local.ApplyUpdates(ctx, row.TimeTick, body); err != nil {
			return merr.Wrapf(err, "applying segment %d UPDATE at %d", segment.ID(), row.TimeTick)
		}
	}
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
	return loader.loadDeltalogs(ctx, segment, loadInfo, deltaWatermark(segment, loadInfo), nil)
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

// prepareIndexLoadParams injects QueryNode-local index load parameters into each
// index's IndexParams in place. These params (e.g. DISKANN num_load_thread) are
// derived from local QueryNode resources/config and are never persisted in the
// index metadata, so they must be re-injected on every load path before the load
// info reaches segcore, including QueryView read-state preparation (#51249).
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
	if len(fieldGpuMemSizeList) == 0 {
		return nil
	}
	gpuInfos, err := hardware.GetAllGPUMemoryInfo()
	if err != nil {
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

// TODO: Estimate GPU use from the plan's captured schema and changed indexes;
// retained indexes can still be charged when a plan loads other indexes.
// estimatePlanGPUResources preserves the existing Go GPU feasibility check.
// It does not reserve devices or infer a placement for native execution.
func estimatePlanGPUResources(ctx context.Context, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo, hasIndexLoads bool) ([]uint64, error) {
	if !hasIndexLoads {
		return nil, nil
	}
	var helper *typeutil.SchemaHelper
	var sizes []uint64
	for _, index := range info.GetIndexInfos() {
		if len(index.GetIndexFilePaths()) == 0 || !gpuIndexRequiresGpu(index.GetIndexParams()) {
			continue
		}
		if helper == nil {
			var err error
			helper, err = typeutil.CreateSchemaHelper(schema)
			if err != nil {
				return nil, err
			}
		}
		field, err := helper.GetFieldFromID(index.GetFieldID())
		if err != nil {
			continue
		} // Dropped fields are not loaded.
		usage, err := loadresource.EstimateIndexLoadResource(ctx, field, index)
		if err != nil {
			return nil, err
		}
		sizes = append(sizes, usage.MaxMemoryBytes)
	}
	return sizes, nil
}

type pkLoadMode int

const (
	reusePK pkLoadMode = iota
	skipPK
	lazyPK
	eagerPK
)

// Capture the lazy switch once so admission and the PK worker agree.
func newBasePKMode(schema *schemapb.CollectionSchema) pkLoadMode {
	if typeutil.NewStorageColumnResolver(schema).IsMilvusTable() && HasExternalPrimaryKey(schema) {
		return eagerPK
	}
	params := paramtable.Get()
	if typeutil.IsExternalCollection(schema) || !params.CommonCfg.BloomFilterEnabled.GetAsBool() {
		return skipPK
	}
	if params.QueryNodeCfg.TieredLazyBloomFilterEnabled.GetAsBool() {
		return lazyPK
	}
	return eagerPK
}

// eagerBloomPeak includes both the downloaded and decoded PK stats.
func eagerBloomPeak(ctx context.Context, info *querypb.SegmentLoadInfo, pkID int64) (uint64, error) {
	resolver := packed.NewStatsResolverFromLoadInfo(info).WithLoadManifest(ctx)
	size, err := resolver.BloomFilterMemorySize(ctx, pkID)
	if err != nil {
		return 0, err
	}
	if size > 0 || info.GetManifestPath() == "" {
		return uint64(max(size, 0)) * 2, nil
	}
	// The same resolver reuses the pinned or already decoded manifest.
	paths, err := resolver.BloomFilterPaths(ctx, pkID)
	if err != nil || len(paths) == 0 {
		return 0, err
	}
	if aggregate := info.GetStats().GetStatsBinlogSize(); aggregate > 0 {
		return uint64(aggregate) * 2, nil
	}
	// At the default 0.1% false-positive rate a Bloom filter needs about
	// 14.4 bits/key. Allow 4 bytes/key per copy for blocking and encoding.
	const peakBytesPerRow = 2 * 4
	rows := uint64(max(info.GetNumOfRows(), 1))
	if rows > math.MaxUint64/peakBytesPerRow {
		return math.MaxUint64, nil
	}
	return rows * peakBytesPerRow, nil
}

// admitNativePlan admits the native plan and companion work as a single peak.
func (loader *segmentLoader) admitNativePlan(ctx context.Context, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo, plan *segcore.SegmentLoadPlan, pk pkLoadMode, watermark uint64) (LoadResourceReservation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	gpu, err := estimatePlanGPUResources(ctx, schema, info, plan.HasIndexLoads)
	if err != nil {
		return nil, err
	}
	var extra uint64
	if pk == reusePK {
		extra = loadresource.EstimateDeltaLoadingBytesSince(schema, info, plan.DeltaDataExpansionFactor, watermark)
	} else {
		var pkPeak *uint64
		if pk == eagerPK {
			peak, err := eagerBloomPeak(ctx, info, GetPkField(schema).GetFieldID())
			if err != nil {
				return nil, err
			}
			pkPeak = &peak
		}
		extra = loadresource.EstimateAncillaryLoadingResource(schema, info, pkPeak, plan.DeltaDataExpansionFactor).MemoryBytes
	}
	fixed := addLoadResources(
		LoadResource{MemorySize: plan.NativeLoading.MemoryBytes, DiskSize: plan.NativeLoading.DiskBytes},
		LoadResource{MemorySize: extra},
	)
	if fixed.IsZero() && plan.SharedOverhead.IsZero() && plan.AddedUsage.IsZero() && len(gpu) == 0 {
		return nil, ctx.Err()
	}
	usage := &ResourceUsage{
		MemorySize:         fixed.MemorySize,
		DiskSize:           fixed.DiskSize,
		MmapFieldCount:     plan.NativeLoading.MmapFieldCount,
		FieldGpuMemorySize: gpu,
		SharedOverhead:     plan.SharedOverhead,
	}
	start := time.Now()
	admission, err := loader.pacer.Admit(ctx, loader.duf, info.GetSegmentID(), usage)
	elapsed := time.Since(start)
	segmentReserve.Observe(elapsed, stage.Outcome(err))
	timing := PhysicalLoadTimingFromContext(ctx)
	if timing != nil {
		timing.ReserveResource = elapsed
	}
	if err != nil {
		return nil, err
	}
	admission.timing = timing
	return admission, nil
}

// PrepareReadState admits historical deletes with the private plan. Only a
// new L0 base needs a PK candidate here, since it skips the sealed data load.
func (loader *segmentLoader) PrepareReadState(ctx context.Context, segment *LocalSegment, reuse ReadState, info *querypb.SegmentLoadInfo, collection *Collection, loadPK func(lazy bool) error) (ReadState, error) {
	var reservation LoadResourceReservation
	defer func() {
		if reservation != nil {
			reservation.Release()
		}
	}()
	return segment.prepareReadState(ctx, reuse, info, collection, func(native segcore.CSegment, prepared *querypb.SegmentLoadInfo) error {
		plan, err := segcore.PrepareReadStateLoadPlan(ctx, native, &segcore.ReopenRequest{LoadInfo: prepared, Collection: collection.GetCCollection(), LoadFields: collection.loadFields.Collect(), FieldHints: collection.fieldHints})
		if err != nil {
			return err
		}
		defer plan.Close()
		pk := reusePK
		if loadPK != nil {
			pk = newBasePKMode(collection.Schema())
		}
		// Reuse one watermark for admission, allocation and explicit downloads.
		watermark := deltaWatermark(segment, prepared)
		// Ordinary manifests read all paths even when explicit stats are present.
		// Only real-PK Milvus tables prefer explicit files over their manifest.
		explicitWatermark := watermark
		if len(prepared.GetChildManifestPaths()) > 0 {
			// Child manifests carry paths without sizes. Preserve the previous
			// allowance for mixed overlays until their costs can be separated.
			explicitWatermark = 0
		} else if watermark != 0 && prepared.GetManifestPath() != "" {
			metadata := segment.sealedMetadata
			if metadata == nil || !metadata.delta.milvusTableRealPK {
				explicitWatermark = 0
			}
		}
		reservation, err = loader.admitNativePlan(ctx, collection.Schema(), prepared, plan, pk, explicitWatermark)
		if err != nil {
			return err
		}
		if loadPK != nil {
			if err := loadPK(pk == lazyPK); err != nil {
				return err
			}
		}
		if err := loader.loadDeltalogs(ctx, segment, prepared, watermark, collection.Schema()); err != nil {
			return err
		}
		return plan.Execute(ctx)
	})
}
