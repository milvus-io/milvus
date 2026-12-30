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
	"io"
	"path/filepath"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type eofRecordReader struct{}

func (eofRecordReader) Next() (storage.Record, error) {
	return nil, io.EOF
}

func (eofRecordReader) Close() error {
	return nil
}

func TestLoadDeltalogsExternalRealPKManifestReadsSourceDeltas(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	ctx := context.Background()

	collectionID := int64(1000)
	schema := milvusTableCollectionSchema(false)
	schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"

	loader := &Loader{}
	segment := newLoadedTestSegment(t, schema, &querypb.SegmentLoadInfo{CollectionID: collectionID, SegmentID: 3000})

	var applied *storage.DeltaData
	defer mockey.Mock((*segments.LocalSegment).LoadDeltaData).To(func(_ *segments.LocalSegment, _ context.Context, delta *storage.DeltaData) error {
		applied = delta
		return nil
	}).Build().UnPatch()
	sourceDeltaPath := "s3://source-bucket/files/insert_log/1/_delta/100"
	manifestPath := packed.MarshalManifestPath("files/insert_log/100/200/300", 1)

	patchSourceDeltalogs := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).
		Return([]*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    sourceDeltaPath,
				EntriesNum: 1,
			}},
		}}, nil).
		Build()
	defer patchSourceDeltalogs.UnPatch()

	readerCalled := atomic.NewInt32(0)
	var gotPathSets [][]string
	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			gotPathSets = append(gotPathSets, append([]string(nil), paths...))
			return eofRecordReader{}, nil
		},
	).Build()
	defer patchReader.UnPatch()

	err := loader.loadTestDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:    segment.ID(),
		CollectionID: collectionID,
		ManifestPath: manifestPath,
	})

	assert.NoError(t, err)
	assert.NotNil(t, applied)
	assert.EqualValues(t, 1, readerCalled.Load())
	assert.Equal(t, [][]string{{sourceDeltaPath}}, gotPathSets)
}

func TestLoadDeltalogsExternalRealPKManifestRejectsTargetDeltas(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	ctx := context.Background()

	collectionID := int64(1000)
	schema := milvusTableCollectionSchema(false)
	schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"

	loader := &Loader{}
	segment := newLoadedTestSegment(t, schema, &querypb.SegmentLoadInfo{CollectionID: collectionID, SegmentID: 3000})

	targetDeltaPath := "files/insert_log/100/200/300/_delta/88"
	manifestPath := packed.MarshalManifestPath("files/insert_log/100/200/300", 1)

	patchSourceDeltalogs := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).
		Return([]*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    targetDeltaPath,
				EntriesNum: 1,
			}},
		}}, nil).
		Build()
	defer patchSourceDeltalogs.UnPatch()

	readerCalled := atomic.NewInt32(0)
	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			return eofRecordReader{}, nil
		},
	).Build()
	defer patchReader.UnPatch()

	err := loader.loadTestDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:    segment.ID(),
		CollectionID: collectionID,
		ManifestPath: manifestPath,
	})

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "real-PK manifest must not contain target-owned deltalog")
	assert.EqualValues(t, 0, readerCalled.Load())
}

func (loader *Loader) loadTestDeltalogs(ctx context.Context, segment *segments.LocalSegment, info *querypb.SegmentLoadInfo) error {
	var watermark uint64
	if len(info.GetDeltalogs()) != 0 {
		watermark = segment.LastDeltaTimestamp()
	}
	return loader.loadDeltalogs(ctx, segment, info, watermark)
}

// TestLoadDeltaLogsV3PlaceholderSkipsPathRead verifies that for V3 (manifest)
// segments, the pathless Deltalogs summary placeholder in SegmentLoadInfo is
// treated as metadata-only and does NOT trigger the V1 path-based delta
// download loop. The real delta data for V3 segments is loaded via
// NewDeltalogReaderFromManifest instead.
func (suite *SegmentLoaderSuite) TestLoadDeltaLogsV3PlaceholderSkipsPathRead() {
	ctx := context.Background()

	// Load a base segment so we have a concrete LocalSegment to run loadDeltalogs against.
	msgLength := 4
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	segs, err := suite.loadSealed(ctx, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.Require().NoError(err)
	suite.Require().Len(segs, 1)
	segment := segs[0].(*segments.LocalSegment)

	readerCalled := atomic.NewInt32(0)
	manifestCalled := atomic.NewInt32(0)

	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, stages ...uint32) ([]string, error) {
			manifestCalled.Inc()
			suite.Equal([]uint32{2}, stages, "only the manifest read selects the Talon stage")
			// Return empty paths — no delta data in manifest.
			return nil, nil
		},
	).Build()
	defer patchManifest.UnPatch()

	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			return nil, errors.New("should not be called when manifest has no delta paths")
		},
	).Build()
	defer patchReader.UnPatch()

	v3LoadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		PartitionID:  suite.partitionID,
		CollectionID: suite.collectionID,
		ManifestPath: "/tmp/fake/manifest.json?version=0",
		Deltalogs: []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogID:      1234,
				EntriesNum: 10,
				MemorySize: 1024,
				// LogPath intentionally empty — this is the summary placeholder.
			}},
		}},
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	}

	loader := suite.loader
	err = loader.loadTestDeltalogs(ctx, segment, v3LoadInfo)
	suite.NoError(err)
	suite.EqualValues(1, manifestCalled.Load(),
		"GetDeltaLogPathsFromManifest must be called for V3 segments")
	suite.EqualValues(0, readerCalled.Load(),
		"NewDeltalogReader must not be called when manifest returns no paths")
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsExternalRealPKManifestStorageV3DeltasUseFFIReader() {
	ctx := context.Background()

	msgLength := 4
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	segs, err := suite.loadSealed(ctx, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.Require().NoError(err)
	suite.Require().Len(segs, 1)
	segment := segs[0].(*segments.LocalSegment)

	suite.schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"
	suite.schema.ExternalSpec = `{"format":"milvus-table"}`
	pkField := segments.GetPkField(suite.schema)
	suite.Require().NotNil(pkField)
	pkField.ExternalField = pkField.GetName()
	suite.Require().NoError(suite.manager.Collection.PutOrRef(suite.collectionID, suite.schema, nil, &querypb.LoadMetaInfo{SchemaBarrierTs: 1}))

	sourceDeltaPath := "s3://source-bucket/files/insert_log/1/_delta/100"
	manifestPath := packed.MarshalManifestPath("files/insert_log/100/200/300", 1)

	sourceDeltalogsCalled := atomic.NewInt32(0)
	patchSourceDeltalogs := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).To(
		func(gotManifestPath string, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext, stages ...uint32) ([]*datapb.FieldBinlog, error) {
			sourceDeltalogsCalled.Inc()
			suite.Equal([]uint32{2}, stages)
			suite.Equal(manifestPath, gotManifestPath)
			suite.Equal(suite.collectionID, extfs.CollectionID)
			suite.Equal(suite.schema.GetExternalSource(), extfs.Source)
			suite.Equal(suite.schema.GetExternalSpec(), extfs.Spec)
			return []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{
					LogPath:    sourceDeltaPath,
					EntriesNum: 1,
				}},
			}}, nil
		},
	).Build()
	defer patchSourceDeltalogs.UnPatch()

	readerCalled := atomic.NewInt32(0)
	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			suite.Equal(schemapb.DataType_Int64, pkType)
			suite.Equal([]string{sourceDeltaPath}, paths)
			return eofRecordReader{}, nil
		},
	).Build()
	defer patchReader.UnPatch()

	err = suite.loader.loadTestDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		ManifestPath:  manifestPath,
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})

	suite.NoError(err)
	suite.EqualValues(1, sourceDeltalogsCalled.Load())
	suite.EqualValues(1, readerCalled.Load())
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsExternalRealPKManifestL0UsesContentReader() {
	ctx := context.Background()

	msgLength := 4
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	segs, err := suite.loadSealed(ctx, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.Require().NoError(err)
	suite.Require().Len(segs, 1)
	segment := segs[0].(*segments.LocalSegment)

	suite.schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"
	suite.schema.ExternalSpec = `{"format":"milvus-table"}`
	pkField := segments.GetPkField(suite.schema)
	suite.Require().NotNil(pkField)
	pkField.ExternalField = pkField.GetName()
	suite.Require().NoError(suite.manager.Collection.PutOrRef(suite.collectionID, suite.schema, nil, &querypb.LoadMetaInfo{SchemaBarrierTs: 1}))

	sourceDeltaPath := "s3://source-bucket/files/delta_log/1/2/3/100"
	manifestPath := packed.MarshalManifestPath("files/insert_log/100/200/300", 1)

	patchSourceDeltalogs := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).
		Return([]*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    sourceDeltaPath,
				EntriesNum: 1,
			}},
		}}, nil).
		Build()
	defer patchSourceDeltalogs.UnPatch()

	overlayReaderCalled := atomic.NewInt32(0)
	patchReader := mockey.Mock(storage.NewL0DeltalogReader).
		To(func(_ context.Context, pkType schemapb.DataType, path string, option ...storage.RwOption) (storage.RecordReader, error) {
			overlayReaderCalled.Inc()
			suite.Equal(schemapb.DataType_Int64, pkType)
			suite.Equal(sourceDeltaPath, path)
			return eofRecordReader{}, nil
		}).Build()
	defer patchReader.UnPatch()

	err = suite.loader.loadTestDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		ManifestPath:  manifestPath,
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})

	suite.NoError(err)
	suite.EqualValues(1, overlayReaderCalled.Load())
}

// TestLoadDeltaLogsV1StillUsesPathRead ensures the skip logic does not break
// the legacy V1 path: when ManifestPath is empty, the path-based delta reader
// is still exercised.
func (suite *SegmentLoaderSuite) TestLoadDeltaLogsV1StillUsesPathRead() {
	ctx := context.Background()

	msgLength := 4
	segment := newLoadedTestSegment(suite.T(), suite.schema, &querypb.SegmentLoadInfo{CollectionID: suite.collectionID, SegmentID: suite.segmentID})

	deltaLogs, err := mock_segcore.SaveDeltaLog(suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	readerCalled := atomic.NewInt32(0)
	manifestCalled := atomic.NewInt32(0)

	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, _ ...uint32) ([]string, error) {
			manifestCalled.Inc()
			return nil, nil
		},
	).Build()
	defer patchManifest.UnPatch()

	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			return nil, io.EOF
		},
	).Build()
	defer patchReader.UnPatch()

	v1LoadInfo := &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		Deltalogs:     deltaLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		// ManifestPath left empty: V1 path.
	}

	loader := suite.loader
	_ = loader.loadTestDeltalogs(ctx, segment, v1LoadInfo)
	suite.Greater(readerCalled.Load(), int32(0),
		"NewDeltalogReader must be invoked for V1 segments")
	suite.EqualValues(0, manifestCalled.Load(),
		"GetDeltaLogPathsFromManifest must not be called when ManifestPath is empty")
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsV3ParentLoadsChildManifestDeltas() {
	ctx := context.Background()

	segment := newLoadedTestSegment(suite.T(), suite.schema, &querypb.SegmentLoadInfo{CollectionID: suite.collectionID, SegmentID: suite.segmentID})
	parentManifest := `{"ver":1,"base_path":"files/insert_log/1/2/1000"}`
	childManifest := `{"ver":2,"base_path":"files/insert_log/1/2/1001"}`
	calledManifests := make([]string, 0, 2)

	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, _ ...uint32) ([]string, error) {
			calledManifests = append(calledManifests, manifestPath)
			return nil, nil
		},
	).Build()
	defer patchManifest.UnPatch()

	err := suite.loader.loadTestDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:          suite.segmentID,
		PartitionID:        suite.partitionID,
		CollectionID:       suite.collectionID,
		ManifestPath:       parentManifest,
		ChildManifestPaths: []string{childManifest},
	})
	suite.NoError(err)
	suite.Equal([]string{parentManifest, childManifest}, calledManifests)
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsLegacyParentLoadsChildManifestDeltas() {
	ctx := context.Background()

	segment := newLoadedTestSegment(suite.T(), suite.schema, &querypb.SegmentLoadInfo{CollectionID: suite.collectionID, SegmentID: suite.segmentID})
	legacyReaderCalls := atomic.NewInt32(0)
	childManifestCalls := atomic.NewInt32(0)
	childManifest := `{"ver":3,"base_path":"files/insert_log/1/2/1002"}`

	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, _ ...uint32) ([]string, error) {
			suite.Equal(childManifest, manifestPath)
			childManifestCalls.Inc()
			return nil, nil
		},
	).Build()
	defer patchManifest.UnPatch()

	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			legacyReaderCalls.Inc()
			return storage.NewLegacyDeltalogReader(context.Background(), &schemapb.FieldSchema{
				FieldID:      0,
				DataType:     pkType,
				IsPrimaryKey: true,
			}, nil, nil)
		},
	).Build()
	defer patchReader.UnPatch()

	err := suite.loader.loadTestDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		PartitionID:  suite.partitionID,
		CollectionID: suite.collectionID,
		Deltalogs: []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    "/tmp/legacy-delta",
				EntriesNum: 1,
			}},
		}},
		ChildManifestPaths: []string{childManifest},
	})
	suite.NoError(err)
	suite.EqualValues(1, legacyReaderCalls.Load())
	suite.EqualValues(1, childManifestCalls.Load())
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsCanceledBeforeAllocation() {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	segment := newLoadedTestSegment(suite.T(), suite.schema, &querypb.SegmentLoadInfo{CollectionID: suite.collectionID, SegmentID: suite.segmentID})
	allocate := mockey.Mock(storage.NewDeltaDataWithPkType).Return(nil, errors.New("unexpected allocation")).Build()
	defer allocate.UnPatch()
	err := suite.loader.loadTestDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{})
	suite.ErrorIs(err, context.Canceled)
	suite.Zero(allocate.Times())
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsCanceledDuringManifestRead() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	segment := newLoadedTestSegment(suite.T(), suite.schema, &querypb.SegmentLoadInfo{CollectionID: suite.collectionID, SegmentID: suite.segmentID})
	var lookups []string
	defer mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(
		func(path string, _ *indexpb.StorageConfig, _ ...uint32) ([]string, error) {
			lookups = append(lookups, path)
			cancel()
			return nil, nil
		},
	).Build().UnPatch()

	err := suite.loader.loadTestDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		ManifestPath:       "parent",
		ChildManifestPaths: []string{"child1", "child2"},
	})
	suite.ErrorIs(err, context.Canceled)
	suite.Equal([]string{"parent"}, lookups)
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsChildManifestReadError() {
	ctx := context.Background()

	segment := newLoadedTestSegment(suite.T(), suite.schema, &querypb.SegmentLoadInfo{CollectionID: suite.collectionID, SegmentID: suite.segmentID})
	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).Return(nil, errors.New("manifest read failed")).Build()
	defer patchManifest.UnPatch()

	err := suite.loader.loadTestDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:          suite.segmentID,
		PartitionID:        suite.partitionID,
		CollectionID:       suite.collectionID,
		ChildManifestPaths: []string{`{"ver":1,"base_path":"files/insert_log/1/2/1003"}`},
	})
	suite.Error(err)
	suite.Contains(err.Error(), "manifest read failed")
}

func TestLoadDeltalogsExternalMixedL0(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	ctx := t.Context()
	root := t.TempDir()
	pt := paramtable.Get()
	defer pt.CommonCfg.StorageType.SwapTempValue(pt.CommonCfg.StorageType.SwapTempValue("local"))
	defer pt.LocalStorageCfg.Path.SwapTempValue(pt.LocalStorageCfg.Path.SwapTempValue(root))
	cfg := packed.CreateStorageConfig()
	cm := storage.NewLocalChunkManager()
	const pkType = schemapb.DataType_Int64
	native := filepath.Join(root, "source/insert_log/1/2/3/_delta/1")
	legacy := filepath.Join(root, "archive/_delta/bundle/delta_log/1/2/4/2")
	standalone := filepath.Join(root, "source/delta_log/1/2/5/3")
	var logs []*datapb.Binlog
	for i, key := range []string{native, legacy, standalone} {
		version := storage.StorageV2
		if key == legacy {
			version = storage.StorageV1
		}
		id := int64(i + 1)
		w, err := storage.NewDeltalogWriter(ctx, 1, 2, 3, id, pkType, key,
			storage.WithVersion(version), storage.WithStorageConfig(cfg), storage.WithUploader(cm.MultiWrite))
		require.NoError(t, err)
		rec, _, _, err := storage.BuildDeleteRecord([]storage.PrimaryKey{storage.NewInt64PrimaryKey(id)}, []uint64{uint64(100 + i)})
		require.NoError(t, err)
		require.NoError(t, w.Write(rec))
		rec.Release()
		require.NoError(t, w.Close())
		logs = append(logs, &datapb.Binlog{LogPath: key, EntriesNum: 1, TimestampTo: uint64(100 + i)})
	}
	fields := []*datapb.FieldBinlog{{Binlogs: logs}}
	manifest := packed.MarshalManifestPath(filepath.Join(root, "target/insert_log/2/3/4"), 1)
	cfgInfo := &querypb.SegmentLoadInfo{CollectionID: 1000, SegmentID: 3000, ManifestPath: manifest}
	segment := newLoadedTestSegment(t, milvusTableCollectionSchema(false), cfgInfo)
	loader := &Loader{} // No target chunk manager is available for source objects.
	var applied *storage.DeltaData
	defer mockey.Mock((*segments.LocalSegment).LoadDeltaData).To(func(_ *segments.LocalSegment, _ context.Context, data *storage.DeltaData) error {
		applied = data
		return nil
	}).Build().UnPatch()
	resolve := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return(fields, nil).Build()
	defer resolve.UnPatch()
	for _, explicit := range []bool{false, true} {
		want := []uint64{100, 101, 102}
		if explicit {
			cfgInfo.Deltalogs = fields
			want = want[1:]
		}
		applied = nil
		require.NoError(t, loader.loadDeltalogs(ctx, segment, cfgInfo, 101))
		require.NotNil(t, applied)
		require.Equal(t, want, applied.DeleteTimestamps())
		for i, ts := range want {
			require.EqualValues(t, ts-99, applied.DeletePks().Get(i).GetValue())
		}
	}
	require.EqualValues(t, 1, resolve.Times())
	// Historical explicit paths can have an unknown count. They still
	// participate in replay, even beside a counted native delta.
	logs[2].EntriesNum = 0
	applied = nil
	require.NoError(t, loader.loadDeltalogs(ctx, segment, cfgInfo, 0))
	require.NotNil(t, applied)
	require.Equal(t, []uint64{100, 101, 102}, applied.DeleteTimestamps())
	logs[2].EntriesNum = 1

	// A terminal error after the legacy batch must not publish a prefix.
	applied = nil
	require.NoError(t, cm.Write(ctx, standalone, []byte("PAR1")))
	require.Error(t, loader.loadDeltalogs(ctx, segment, cfgInfo, 0))
	require.Nil(t, applied)
}

func TestLoadDeltalogsExternalProbeAccess(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	schema := milvusTableCollectionSchema(false)
	schema.ExternalSource = "s3://source-bucket/snapshots/1/metadata/2.json"
	const key = "s3://source-bucket/files/delta_log/1/2/3/4"
	info := &querypb.SegmentLoadInfo{
		CollectionID: 1000, SegmentID: 3000,
		ManifestPath: packed.MarshalManifestPath("target/insert_log/1/2/3", 1),
		Deltalogs:    []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: key, EntriesNum: 1}}}},
	}
	segment := newLoadedTestSegment(t, schema, info)
	probe := mockey.Mock(packed.ReadFileRangeWithExternalSpec).To(
		func(_ context.Context, _ *indexpb.StorageConfig, path string, extfs packed.ExternalSpecContext, off, size int64) ([]byte, error) {
			require.Equal(t, key, path)
			require.Equal(t, schema.ExternalSource, extfs.Source)
			require.Equal(t, schema.ExternalSpec, extfs.Spec)
			require.Equal(t, info.CollectionID, extfs.CollectionID)
			require.Zero(t, off)
			require.EqualValues(t, 4, size)
			return nil, merr.ErrIoPermissionDenied
		}).Build()
	defer probe.UnPatch()
	loader := &Loader{}
	require.ErrorIs(t, loader.loadDeltalogs(t.Context(), segment, info, 0), merr.ErrIoPermissionDenied)
	info.Deltalogs[0].Binlogs[0].LogPath = "s3://source-bucket/files/other/invalid"
	require.Error(t, loader.loadDeltalogs(t.Context(), segment, info, 0))
	info.ManifestPath = ""
	info.Deltalogs[0].Binlogs[0].LogPath = ""
	require.ErrorIs(t, loader.loadDeltalogs(t.Context(), segment, info, 0), merr.ErrDataIntegrity)
	info.Deltalogs[0].Binlogs[0] = &datapb.Binlog{LogPath: key, EntriesNum: -1}
	require.ErrorIs(t, loader.loadDeltalogs(t.Context(), segment, info, 0), merr.ErrDataIntegrity)
	require.EqualValues(t, 1, probe.Times(), "invalid references must be rejected before source access")
}
