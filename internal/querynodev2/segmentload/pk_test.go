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
	"path/filepath"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/bloomfilter"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func (suite *SegmentLoaderSuite) TestLoadBloomFilter() {
	params := paramtable.Get()
	lazyConfig := &params.QueryNodeCfg.TieredLazyBloomFilterEnabled
	suite.Require().NoError(params.Save(lazyConfig.Key, "false"))
	defer params.Reset(lazyConfig.Key)

	ctx := context.Background()
	loadInfos := make([]*querypb.SegmentLoadInfo, 0, suite.segmentNum)

	msgLength := 100
	// Load sealed
	for i := 0; i < suite.segmentNum; i++ {
		segmentID := suite.segmentID + int64(i)
		binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segmentID,
			msgLength,
			suite.schema,
			suite.chunkManager,
		)
		suite.NoError(err)

		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	for _, info := range loadInfos {
		bf, err := suite.loader.loadBloomFilterSet(ctx, suite.schema, info, newBasePKMode(suite.schema))
		suite.Require().NoError(err)
		suite.T().Cleanup(bf.Refund)
		suite.Positive(bf.MemSize(), "eager loading reads stats during preparation")
		for pk := 0; pk < 100; pk++ {
			exist := bf.BatchPkExist(storage.NewBatchLocationsCache([]storage.PrimaryKey{storage.NewInt64PrimaryKey(int64(pk))}))[0]
			suite.Require().True(exist)
		}
	}
}

func TestLoadSealedBloomFilterOnDemand(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, initcore.InitTieredStorage(params))
	lazyConfig := &params.QueryNodeCfg.TieredLazyBloomFilterEnabled
	require.False(t, lazyConfig.GetAsBool())
	require.NoError(t, params.Save(lazyConfig.Key, "true"))
	t.Cleanup(func() { params.Reset(lazyConfig.Key) })

	ctx := context.Background()
	cm := storage.NewLocalChunkManager()
	loader := &Loader{cm: cm}
	schema := mock_segcore.GenTestCollectionSchema("sealed-stats", schemapb.DataType_Int64, false)
	pkFieldID := segments.GetPkField(schema).GetFieldID()
	pk := storage.NewInt64PrimaryKey(42)
	stat, err := storage.NewPrimaryKeyStats(pkFieldID, int64(schemapb.DataType_Int64), 1)
	require.NoError(t, err)
	stat.Update(pk)
	writer := &storage.StatsWriter{}
	require.NoError(t, writer.Generate(stat))

	path := filepath.Join(t.TempDir(), "100")
	info := &querypb.SegmentLoadInfo{
		SegmentID:   1,
		PartitionID: 2,
		Statslogs: []*datapb.FieldBinlog{{
			FieldID: pkFieldID,
			Binlogs: []*datapb.Binlog{{LogPath: path}},
		}},
	}
	bf, err := loader.loadBloomFilterSet(ctx, schema, info, newBasePKMode(schema))
	require.NoError(t, err)
	t.Cleanup(bf.Refund)
	require.Zero(t, bf.MemSize())

	// No stats file exists during preparation. The first check reads the
	// stats file created after preparation returns.
	require.NoError(t, cm.Write(ctx, path, writer.GetBuffer()))
	require.False(t, bf.PkCandidateExist())
	require.Eventually(t, bf.PkCandidateExist, 5*time.Second, time.Millisecond)
	require.Equal(t, []bool{true, false}, bf.BatchPkExist(storage.NewBatchLocationsCache(
		[]storage.PrimaryKey{pk, storage.NewInt64PrimaryKey(43)})))
}

func TestLoaderSingleAdmissionUnknownBloomSize(t *testing.T) {
	dir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	key := "bloom_filter.100"
	pointer, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(dir, packed.ManifestEarliest), config,
		&packed.ManifestUpdates{Stats: []packed.StatEntry{{Key: key, Files: []string{filepath.Join(dir, "_stats", key, "100")}, Metadata: map[string]string{"memory_size": "unknown"}}}})
	require.NoError(t, err)
	manifest, err := packed.OpenLoadManifest(t.Context(), pointer, config)
	require.NoError(t, err)
	defer manifest.Close()
	ctx := packed.WithLoadManifest(t.Context(), manifest)
	info := &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV3, ManifestPath: pointer, NumOfRows: 100}
	peak, err := eagerBloomPeak(ctx, info, 100)
	require.NoError(t, err)
	require.EqualValues(t, 800, peak)
	info.Stats = &datapb.Statistics{StatsBinlogSize: 700}
	peak, err = eagerBloomPeak(ctx, info, 100)
	require.NoError(t, err)
	require.EqualValues(t, 1400, peak)
	peak, err = eagerBloomPeak(ctx, info, 101)
	require.NoError(t, err)
	require.Zero(t, peak)
}

func TestLoaderSingleAdmissionManifestPK(t *testing.T) {
	loader := newResourceTestLoader(t, true)
	dir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := mock_segcore.GenTestCollectionSchema("sealed-stats", schemapb.DataType_Int64, false)
	key := fmt.Sprintf("bloom_filter.%d", segments.GetPkField(schema).GetFieldID())
	pointer, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(dir, packed.ManifestEarliest), config,
		&packed.ManifestUpdates{Stats: []packed.StatEntry{{Key: key, Files: []string{filepath.Join(dir, "_stats", key, "100")}, Metadata: map[string]string{"memory_size": "37"}}}})
	require.NoError(t, err)
	manifest, err := packed.OpenLoadManifest(t.Context(), pointer, config)
	require.NoError(t, err)
	defer manifest.Close()
	ctx := packed.WithLoadManifest(t.Context(), manifest)
	info := &querypb.SegmentLoadInfo{SegmentID: 1, StorageVersion: storage.StorageV3, ManifestPath: pointer}
	reserve := mockey.Mock(loadresource.TryReserve).Return(true, nil).Build()
	defer reserve.UnPatch()
	defer mockey.Mock(loadresource.Release).Return().Build().UnPatch()
	a, err := loader.admitTestPlan(ctx, schema, info, segcore.SegmentLoadEstimate{}, eagerPK)
	require.NoError(t, err)
	require.NotNil(t, a)
	defer a.Release()
	require.EqualValues(t, 74, loader.pacer.ledger.reserved().MemorySize)
	require.Equal(t, 1, reserve.Times())
}

func TestLazyBloomFilterUsesPreparedV3Manifest(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, initcore.InitTieredStorage(params))
	lazy := &params.QueryNodeCfg.TieredLazyBloomFilterEnabled
	oldLazy := lazy.SwapTempValue("true")
	t.Cleanup(func() { lazy.SwapTempValue(oldLazy) })

	ctx := t.Context()
	dir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := mock_segcore.GenTestCollectionSchema("sealed-stats", schemapb.DataType_Int64, false)
	pkFieldID := segments.GetPkField(schema).GetFieldID()
	key := fmt.Sprintf("bloom_filter.%d", pkFieldID)
	statsPath := filepath.Join(dir, "_stats", key, "100")
	pointer, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(dir, packed.ManifestEarliest), config,
		&packed.ManifestUpdates{Stats: []packed.StatEntry{{Key: key, Files: []string{statsPath}}}})
	require.NoError(t, err)
	manifest, err := packed.OpenLoadManifest(ctx, pointer, config)
	require.NoError(t, err)
	cm := storage.NewLocalChunkManager()
	loader := &Loader{cm: cm}
	bf, err := loader.loadBloomFilterSet(packed.WithLoadManifest(ctx, manifest), schema,
		&querypb.SegmentLoadInfo{SegmentID: 1, StorageVersion: storage.StorageV3, ManifestPath: pointer}, newBasePKMode(schema))
	manifest.Close()
	require.NoError(t, err)
	t.Cleanup(bf.Refund)

	writer := &storage.StatsWriter{}
	require.NoError(t, writer.GenerateByData(pkFieldID, schemapb.DataType_Int64, &storage.Int64FieldData{Data: []int64{42}}))
	require.NoError(t, cm.Write(ctx, statsPath, writer.GetBuffer()))
	packed.HoldManifestFFIForTest(t)
	require.Eventually(t, bf.PkCandidateExist, 5*time.Second, time.Millisecond,
		"a prepared segment must load its Bloom stats without reopening its manifest")
	require.Equal(t, []bool{true, false}, bf.BatchPkExist(storage.NewBatchLocationsCache(
		[]storage.PrimaryKey{storage.NewInt64PrimaryKey(42), storage.NewInt64PrimaryKey(43)})))
}

func TestLoadSealedBloomFilterWithUnreadableStats(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	cm := storage.NewLocalChunkManager()
	loader := &Loader{cm: cm}
	schema := mock_segcore.GenTestCollectionSchema("sealed-stats", schemapb.DataType_Int64, false)
	pkFieldID := segments.GetPkField(schema).GetFieldID()
	for _, tc := range []struct {
		name         string
		manifestPath string
		payload      []byte
	}{
		{name: "invalid manifest", manifestPath: "invalid-manifest-path"},
		{name: "missing file"},
		{name: "empty file", payload: []byte{}},
		{name: "incomplete JSON", payload: []byte(`{"fieldID":1}`)},
		{name: "missing field ID", payload: []byte(`{}`)},
		{name: "missing bloom filter", payload: []byte(`{"fieldID":1,"min":42,"max":42}`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "100")
			if tc.payload != nil {
				require.NoError(t, cm.Write(ctx, path, tc.payload))
			}
			info := &querypb.SegmentLoadInfo{
				ManifestPath: tc.manifestPath,
				Statslogs: []*datapb.FieldBinlog{{
					FieldID: pkFieldID,
					Binlogs: []*datapb.Binlog{{LogPath: path}},
				}},
			}
			err := loader.loadLazyBloomFilter(ctx, info, pkFieldID, func([]*storage.PkStatistics) {
				t.Fatal("unreadable stats were published")
			})
			require.Error(t, err)
		})
	}
}

func TestReleasedV3BloomLoadsFreeWorkersForV2(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, initcore.InitTieredStorage(params))
	lazy := &params.QueryNodeCfg.TieredLazyBloomFilterEnabled
	oldLazy := lazy.SwapTempValue("true")
	t.Cleanup(func() { lazy.SwapTempValue(oldLazy) })
	storageType := &params.CommonCfg.StorageType
	oldStorageType := storageType.SwapTempValue("local")
	t.Cleanup(func() { storageType.SwapTempValue(oldStorageType) })

	const workers = 4
	schema := mock_segcore.GenTestCollectionSchema("sealed-stats", schemapb.DataType_Int64, false)
	pkFieldID := segments.GetPkField(schema).GetFieldID()
	dir := t.TempDir()
	var infos []*querypb.SegmentLoadInfo
	for i := range workers {
		infos = append(infos, &querypb.SegmentLoadInfo{
			SegmentID:    int64(i + 1),
			ManifestPath: packed.MarshalManifestPath(dir, 1),
		})
	}
	statsPath := filepath.Join(dir, "100")
	infos = append(infos, &querypb.SegmentLoadInfo{
		SegmentID: workers + 1,
		Statslogs: []*datapb.FieldBinlog{{
			FieldID: pkFieldID,
			Binlogs: []*datapb.Binlog{{LogPath: statsPath}},
		}},
	})
	cm := storage.NewLocalChunkManager()
	writer := &storage.StatsWriter{}
	require.NoError(t, writer.GenerateByData(pkFieldID, schemapb.DataType_Int64, &storage.Int64FieldData{Data: []int64{42}}))
	require.NoError(t, cm.Write(t.Context(), statsPath, writer.GetBuffer()))
	loader := &Loader{cm: cm}
	bfs := make([]*pkoracle.BloomFilterSet, 0, len(infos))
	for _, info := range infos {
		bf, err := loader.loadBloomFilterSet(t.Context(), schema, info, lazyPK)
		require.NoError(t, err)
		bfs = append(bfs, bf)
		t.Cleanup(bf.Refund)
	}

	attempts := packed.HoldManifestFFIForTest(t)
	for _, bf := range bfs[:workers] {
		require.False(t, bf.PkCandidateExist())
	}
	require.Eventually(t, func() bool { return attempts() == workers }, 5*time.Second, time.Millisecond,
		"all V3 workers must reach manifest admission before release")
	for _, bf := range bfs[:workers] {
		bf.Refund()
	}
	v2 := bfs[workers]
	require.Eventually(t, v2.PkCandidateExist, 5*time.Second, time.Millisecond,
		"V2 Bloom filter should load while manifest slots remain occupied")
}

func TestLoadSealedBloomFilterSkipsReadWhenReservationFails(t *testing.T) {
	newResourceTestLoader(t, true)
	path := filepath.Join(t.TempDir(), "100")
	loader := &Loader{cm: storage.NewLocalChunkManager()}
	var reserveErr error
	reserve := mockey.Mock(loadresource.TryReserve).To(func(_ context.Context, resource LoadResource) (bool, error) {
		assert.Equal(t, LoadResource{MemorySize: 128}, resource)
		return false, reserveErr
	}).Build()
	defer reserve.UnPatch()

	info := &querypb.SegmentLoadInfo{
		Statslogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{LogPath: path, MemorySize: 64}},
		}},
	}
	load := func() error {
		return loader.loadLazyBloomFilter(t.Context(), info, 100, func([]*storage.PkStatistics) {
			t.Fatal("stats were published after failed admission")
		})
	}
	require.ErrorIs(t, load(), merr.ErrSegmentRequestResourceFailed)
	reserveErr = merr.ErrServiceInternal
	require.ErrorIs(t, load(), reserveErr)
	require.Equal(t, 2, reserve.Times())
}

func (suite *SegmentLoaderSuite) TestLoadWithoutBloomFilter() {
	paramtable.Get().Save(paramtable.Get().CommonCfg.BloomFilterEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().CommonCfg.BloomFilterEnabled.Key)

	ctx := context.Background()
	msgLength := 100

	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.NoError(err)

	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	}

	loaded, err := suite.loadSealed(ctx, loadInfo)
	suite.NoError(err)
	suite.Len(loaded, 1)
	suite.False(loaded[0].PkCandidateExist())

	suite.Equal(skipPK, newBasePKMode(suite.schema))
	suite.Equal([]bool{true}, loaded[0].BatchPkExist(storage.NewBatchLocationsCache([]storage.PrimaryKey{storage.NewInt64PrimaryKey(1)})))
}

func (suite *SegmentLoaderSuite) makeExternalRealPKBFLoadInfo(ctx context.Context) (*querypb.SegmentLoadInfo, []string, []byte) {
	suite.schema.ExternalSource = "s3://bucket/source"
	suite.schema.ExternalSpec = `{"format":"milvus-table"}`
	pkField := segments.GetPkField(suite.schema)

	_, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		10,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)
	suite.Require().Len(statsLogs, 1)
	suite.Require().Len(statsLogs[0].GetBinlogs(), 1)

	localStatsPath := statsLogs[0].GetBinlogs()[0].GetLogPath()
	payload, err := suite.chunkManager.Read(ctx, localStatsPath)
	suite.Require().NoError(err)

	externalStatsPaths := []string{
		fmt.Sprintf("s3://bucket/source/_stats/bloom_filter.%d/1001", pkField.GetFieldID()),
		fmt.Sprintf("s3://bucket/source/_stats/bloom_filter.%d/1002", pkField.GetFieldID()),
	}
	statsLogs[0].FieldID = pkField.GetFieldID()
	statsLogs[0].GetBinlogs()[0].LogPath = externalStatsPaths[0]
	statsLogs[0].GetBinlogs()[0].MemorySize = int64(len(payload))
	statsLogs[0].Binlogs = append(statsLogs[0].GetBinlogs(), &datapb.Binlog{
		LogID:      1002,
		LogPath:    externalStatsPaths[1],
		MemorySize: int64(len(payload)),
	})

	return &querypb.SegmentLoadInfo{
		SegmentID:      suite.segmentID,
		PartitionID:    suite.partitionID,
		CollectionID:   suite.collectionID,
		Statslogs:      statsLogs,
		StorageVersion: storage.StorageV3,
		InsertChannel:  fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	}, externalStatsPaths, payload
}

func (suite *SegmentLoaderSuite) TestLoadBloomFilterSetExternalRealPKUsesExternalStats() {
	params := paramtable.Get()
	lazyConfig := &params.QueryNodeCfg.TieredLazyBloomFilterEnabled
	suite.Require().NoError(params.Save(lazyConfig.Key, "true"))
	defer params.Reset(lazyConfig.Key)

	ctx := context.Background()
	loadInfo, externalStatsPaths, payload := suite.makeExternalRealPKBFLoadInfo(ctx)

	readCalls := atomic.NewInt32(0)
	var gotPaths []string
	patchRead := mockey.Mock(packed.ReadFileWithExternalSpec).
		To(func(sc *indexpb.StorageConfig, filePath string, extfs packed.ExternalSpecContext) ([]byte, error) {
			readCalls.Inc()
			gotPaths = append(gotPaths, filePath)
			suite.Equal(suite.collectionID, extfs.CollectionID)
			suite.Equal(suite.schema.GetExternalSource(), extfs.Source)
			suite.Equal(suite.schema.GetExternalSpec(), extfs.Spec)
			return payload, nil
		}).Build()
	defer patchRead.UnPatch()

	bf, err := suite.loader.loadBloomFilterSet(ctx, suite.schema, loadInfo, newBasePKMode(suite.schema))

	suite.NoError(err)
	suite.Require().NotNil(bf)
	suite.T().Cleanup(bf.Refund)
	suite.EqualValues(2, readCalls.Load())
	suite.Equal(externalStatsPaths, gotPaths)
	suite.True(bf.PkCandidateExist())
	suite.True(bf.BatchPkExist(storage.NewBatchLocationsCache([]storage.PrimaryKey{storage.NewInt64PrimaryKey(1)}))[0])
}

func (suite *SegmentLoaderSuite) TestLoadBloomFilterSetExternalRealPKIgnoresBloomFilterDisable() {
	paramtable.Get().Save(paramtable.Get().CommonCfg.BloomFilterEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().CommonCfg.BloomFilterEnabled.Key)

	ctx := context.Background()
	loadInfo, externalStatsPaths, payload := suite.makeExternalRealPKBFLoadInfo(ctx)

	readCalls := atomic.NewInt32(0)
	var gotPaths []string
	patchRead := mockey.Mock(packed.ReadFileWithExternalSpec).
		To(func(sc *indexpb.StorageConfig, filePath string, extfs packed.ExternalSpecContext) ([]byte, error) {
			readCalls.Inc()
			gotPaths = append(gotPaths, filePath)
			return payload, nil
		}).Build()
	defer patchRead.UnPatch()

	bf, err := suite.loader.loadBloomFilterSet(ctx, suite.schema, loadInfo, newBasePKMode(suite.schema))

	suite.NoError(err)
	suite.Require().NotNil(bf)
	suite.T().Cleanup(bf.Refund)
	suite.EqualValues(2, readCalls.Load())
	suite.Equal(externalStatsPaths, gotPaths)
	suite.True(bf.PkCandidateExist())
	suite.True(bf.BatchPkExist(storage.NewBatchLocationsCache([]storage.PrimaryKey{storage.NewInt64PrimaryKey(1)}))[0])
}

// A target imported before the import checked source paths may name stats in
// this cluster's own storage. No stats file is read once one of them does.
func (suite *SegmentLoaderSuite) TestLoadBloomFilterSetExternalRealPKRejectsStatsInClusterStorage() {
	ctx := context.Background()
	pkFieldID := segments.GetPkField(suite.schema).GetFieldID()
	for _, statsPath := range []string{
		fmt.Sprintf("/files/stats_log/1/2/3/%d/1002", pkFieldID),
		fmt.Sprintf("s3://bucket//source/_stats/bloom_filter.%d/1002", pkFieldID),
		"",
	} {
		suite.Run(statsPath, func() {
			loadInfo, _, _ := suite.makeExternalRealPKBFLoadInfo(ctx)
			loadInfo.GetStatslogs()[0].GetBinlogs()[1].LogPath = statsPath
			readBF := mockey.Mock(packed.ReadFileWithExternalSpec).
				Return(nil, errors.New("stats must not be read")).Build()
			defer readBF.UnPatch()

			bf, err := suite.loader.loadBloomFilterSet(ctx, suite.schema, loadInfo, newBasePKMode(suite.schema))

			suite.ErrorIs(err, merr.ErrParameterInvalid)
			suite.Nil(bf)
			suite.Zero(readBF.Times())
		})
	}
}

func TestLoadBloomFilterSetVarCharBounds(t *testing.T) {
	alice := storage.NewVarCharPrimaryKey("alice")
	stats, err := storage.NewPrimaryKeyStatsWithConfig(100, int64(schemapb.DataType_VarChar), storage.PkStatsConfig{
		Capacity:              1,
		BloomFilterType:       bloomfilter.BasicBFName,
		MaxBloomFalsePositive: 0.01,
	})
	require.NoError(t, err)
	stats.Update(alice)
	stats.MaxPk = nil // The writer serializes this bound as JSON null.
	writer := &storage.StatsWriter{}
	require.NoError(t, writer.GenerateList([]*storage.PrimaryKeyStats{stats}))

	bfs := pkoracle.NewBloomFilterSet(1, 1, segments.SegmentTypeSealed)
	loader := &Loader{}
	require.NoError(t, loader.loadBloomFilter(t.Context(), bfs, []string{"stats/" + storage.CompoundStatsType.LogIdx()},
		func(context.Context, []string) ([][]byte, error) {
			return [][]byte{writer.GetBuffer()}, nil
		}))
	require.True(t, bfs.PkCandidateExist())
	require.NotNil(t, bfs.GetMinPk())
	assert.Equal(t, alice, *bfs.GetMinPk())
	assert.Nil(t, bfs.GetMaxPk())
	assert.Equal(t, []bool{true}, bfs.BatchPkExist(storage.NewBatchLocationsCache([]storage.PrimaryKey{alice})))
}

func TestMilvusTableRequiresSourcePKStats(t *testing.T) {
	paramtable.Init()
	schema := milvusTableCollectionSchema(false)
	mode := newBasePKMode(schema)
	require.Equal(t, milvusTablePK, mode)
	candidate, err := (&Loader{}).loadBloomFilterSet(t.Context(), schema, &querypb.SegmentLoadInfo{SegmentID: 4}, mode)
	require.ErrorContains(t, err, "missing bloom filter stats")
	require.Nil(t, candidate)
}

func TestQVExternalMilvusTableUsesRealPKCandidate(t *testing.T) {
	paramtable.Init()
	key := paramtable.Get().CommonCfg.BloomFilterEnabled.Key
	require.NoError(t, paramtable.Get().Save(key, "false"))
	t.Cleanup(func() { paramtable.Get().Reset(key) })
	for _, pkType := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		t.Run(pkType.String(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			schema := &schemapb.CollectionSchema{
				ExternalSpec: `{"format":"milvus-table"}`,
				Fields:       []*schemapb.FieldSchema{{FieldID: 100, Name: "id", IsPrimaryKey: true, ExternalField: "id", DataType: pkType}},
			}
			info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10}
			local := newPhysicalTestSegment(t, schema, info)
			bfs := pkoracle.NewBloomFilterSet(10, 100, segments.SegmentTypeSealed)
			// BloomFilterSet has no backing stats in this test. Patch its membership
			// lookup to distinguish selecting it from virtual-PK routing.
			pkPatch := mockey.Mock((*pkoracle.BloomFilterSet).PkCandidateExist).Return(true).Build()
			t.Cleanup(func() { pkPatch.UnPatch() })
			hitsPatch := mockey.Mock((*pkoracle.BloomFilterSet).BatchPkExist).Return([]bool{true}).Build()
			t.Cleanup(func() { hitsPatch.UnPatch() })
			loader := &Loader{}
			patch := mockey.Mock((*Loader).loadBloomFilterSet).Return(bfs, nil).Build()
			t.Cleanup(func() { patch.UnPatch() })
			plan := &Plan{loader: loader, base: local, info: info, pk: newBasePKMode(schema)}
			require.NoError(t, plan.loadPKCandidate(ctx))
			require.Equal(t, 1, patch.Times(), "real-PK stats are required even with global BF disabled")
			var pk storage.PrimaryKey = storage.NewInt64PrimaryKey(123)
			if pkType == schemapb.DataType_VarChar {
				pk = storage.NewVarCharPrimaryKey("user_123")
			}
			require.Equal(t, []bool{true}, local.BatchPkExist(storage.NewBatchLocationsCache([]storage.PrimaryKey{pk})))
		})
	}
}

func TestQVExternalVirtualPKKeepsEncodedRouting(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{
		ExternalSpec: `{"format":"milvus-table"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: common.VirtualPKFieldName, IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "value", ExternalField: "value", DataType: schemapb.DataType_Int64},
		},
	}
	info := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10}
	local := newPhysicalTestSegment(t, schema, info)
	plan := &Plan{base: local, info: info, pk: newBasePKMode(schema)}
	require.NoError(t, plan.loadPKCandidate(t.Context()))
	pks := []storage.PrimaryKey{storage.NewInt64PrimaryKey(10<<32 | 1), storage.NewInt64PrimaryKey(11<<32 | 1)}
	require.Equal(t, []bool{true, false}, local.BatchPkExist(storage.NewBatchLocationsCache(pks)))
}
