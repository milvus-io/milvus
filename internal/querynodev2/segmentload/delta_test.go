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
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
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

	patchManifest := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, _ packed.ExternalSpecContext, stages ...uint32) ([]*datapb.FieldBinlog, error) {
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
		"GetDeltaLogsFromManifestWithExtfs must be called for V3 segments")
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

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsExternalRealPKManifestLegacyL0UsesLegacyReader() {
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

	legacyReaderCalled := atomic.NewInt32(0)
	patchReader := mockey.Mock(storage.NewDeltalogReader).
		To(func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			legacyReaderCalled.Inc()
			suite.Equal(schemapb.DataType_Int64, pkType)
			suite.Equal([]string{sourceDeltaPath}, paths)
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
	suite.EqualValues(1, legacyReaderCalled.Load())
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

	patchManifest := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, _ packed.ExternalSpecContext, _ ...uint32) ([]*datapb.FieldBinlog, error) {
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
		"GetDeltaLogsFromManifestWithExtfs must not be called when ManifestPath is empty")
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsV3ParentLoadsChildManifestDeltas() {
	ctx := context.Background()

	segment := newLoadedTestSegment(suite.T(), suite.schema, &querypb.SegmentLoadInfo{CollectionID: suite.collectionID, SegmentID: suite.segmentID})
	parentManifest := `{"ver":1,"base_path":"files/insert_log/1/2/1000"}`
	childManifest := `{"ver":2,"base_path":"files/insert_log/1/2/1001"}`
	calledManifests := make([]string, 0, 2)

	patchManifest := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, _ packed.ExternalSpecContext, _ ...uint32) ([]*datapb.FieldBinlog, error) {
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

	patchManifest := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, _ packed.ExternalSpecContext, _ ...uint32) ([]*datapb.FieldBinlog, error) {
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
	defer mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).To(
		func(path string, _ *indexpb.StorageConfig, _ packed.ExternalSpecContext, _ ...uint32) ([]*datapb.FieldBinlog, error) {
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
	patchManifest := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return(nil, errors.New("manifest read failed")).Build()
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

// Exercise the production file codec and native sealed segment together.
// Only manifest discovery and the storage root are local to this test.
func (suite *SegmentLoaderSuite) TestLoadDeltaData_HistoricalUpdates() {
	t := suite.T()
	ctx := t.Context()
	binlogs, stats, err := mock_segcore.SaveBinLog(ctx, suite.collectionID, suite.partitionID, suite.segmentID, 100, suite.schema, suite.chunkManager)
	require.NoError(t, err)
	info := &querypb.SegmentLoadInfo{
		CollectionID: suite.collectionID, PartitionID: suite.partitionID, SegmentID: suite.segmentID,
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		BinlogPaths:   binlogs, Statslogs: stats, NumOfRows: 100,
	}
	loaded, err := suite.loadSealed(ctx, info)
	require.NoError(t, err)
	local := loaded[0].(*segments.LocalSegment)
	collection := suite.manager.Collection.Get(suite.collectionID)
	field := typeutil.GetFieldByName(suite.schema, "int32Field")
	require.NotNil(t, field)
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	defer mockey.Mock(packed.CreateStorageConfig).Return(cfg).Build().UnPatch()
	layout := deltacodec.Layout{
		CollectionID: info.CollectionID, PartitionID: info.PartitionID, VChannel: info.InsertChannel,
		PKType: schemapb.DataType_Int64, Fields: []deltacodec.Field{{ID: field.FieldID, Type: field.DataType}},
	}
	row := func(ts uint64, value int32) deltacodec.Row {
		return deltacodec.Row{
			Operation: deltacodec.Update, TimeTick: ts,
			PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 9999}}}},
			Assignments: []*messagespb.UpdateAssignment{{FieldId: field.FieldID, Literal: &schemapb.UpdateLiteral{
				Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: value}}},
			}}},
		}
	}
	write := func(name string, rows ...deltacodec.Row) *datapb.Binlog {
		path := filepath.Join(cfg.RootPath, name)
		file, err := storage.WriteMutationDeltaBinlog(ctx, path, storage.MutationDelta{Layout: layout, Rows: rows}, cfg, nil)
		require.NoError(t, err)
		file.TimestampFrom, file.TimestampTo = rows[0].TimeTick, rows[len(rows)-1].TimeTick
		return file
	}
	expr, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}, OutputFieldIds: []int64{field.FieldID}})
	require.NoError(t, err)
	check := func(ts uint64, want ...int32) {
		t.Helper()
		plan, err := segcore.NewRetrievePlan(collection.GetCCollection(), expr, ts, 100, 0, 0, 0)
		require.NoError(t, err)
		defer plan.Delete()
		res, err := local.RetrieveByOffsets(ctx, &segcore.RetrievePlanWithOffsets{RetrievePlan: plan, Offsets: []int64{1, 2, 3}})
		require.NoError(t, err)
		require.Len(t, res.GetFieldsData(), 1)
		require.Equal(t, want, res.GetFieldsData()[0].GetScalars().GetIntData().GetData())
	}
	older := write("older", row(100, 18))
	newer := write("newer", row(200, 35))
	info.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{newer, older}}}
	// A later DELETE for a different key must not suppress either UPDATE.
	deletes := storage.NewInt64PrimaryKeys(1)
	deletes.AppendRaw(80)
	delta, err := storage.NewDeltaDataWithData(deletes, []uint64{500})
	require.NoError(t, err)
	require.NoError(t, local.LoadDeltaData(ctx, delta))
	older.UpdateKeys++
	err = suite.loader.loadTestDeltalogs(ctx, local, info)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.ErrorContains(t, err, "expected 1 rows and 4 keys")
	check(250, 1, 2, 3)
	older.UpdateKeys--
	info.CommitTimestamp = 100
	require.NoError(t, suite.loader.loadTestDeltalogs(ctx, local, info))
	check(100, 1, 2, 3)
	check(200, 35, 35, 3)
	info.CommitTimestamp = 0
	require.NoError(t, suite.loader.loadTestDeltalogs(ctx, local, info))
	check(99, 1, 2, 3)
	check(100, 18, 18, 3)
	check(199, 18, 18, 3)
	check(200, 35, 35, 3)

	// The TransformLog suffix can overlap the file prefix on replay.
	apply := func(r deltacodec.Row) error {
		return local.ApplyUpdates(ctx, r.TimeTick, &messagespb.UpdateMessageBody{PrimaryKeys: r.PrimaryKeys, Assignments: r.Assignments})
	}
	require.NoError(t, apply(row(200, 35)))
	require.Error(t, apply(row(200, 99)))
	require.NoError(t, apply(row(300, 44)))
	require.NoError(t, suite.loader.loadTestDeltalogs(ctx, local, info))
	check(250, 35, 35, 3)
	check(300, 44, 44, 3)

	// Reload after the preparing collection has been detached. Read both
	// kinds of deltas, including an UPDATE after a DELETE in the same manifest.
	require.NoError(t, local.FinalizeLoad(ctx))
	delPath := filepath.Join(cfg.RootPath, "delete")
	writer, err := storage.NewDeltalogWriter(ctx, info.CollectionID, info.PartitionID, info.SegmentID, 1,
		layout.PKType, delPath, storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(cfg))
	require.NoError(t, err)
	rec, _, _, err := storage.BuildDeleteRecord([]storage.PrimaryKey{storage.NewInt64PrimaryKey(81)}, []uint64{450})
	require.NoError(t, err)
	defer rec.Release()
	require.NoError(t, writer.Write(rec))
	require.NoError(t, writer.Close())
	parent := write("parent", row(350, 45))
	child := write("child", row(400, 51))
	info.Deltalogs = nil
	info.ManifestPath = "parent"
	info.ChildManifestPaths = []string{"child"}
	defer mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).To(func(path string, _ *indexpb.StorageConfig, _ packed.ExternalSpecContext, _ ...uint32) ([]*datapb.FieldBinlog, error) {
		files := []*datapb.Binlog{older, child}
		if path == "parent" {
			files = []*datapb.Binlog{newer, {LogPath: delPath, EntriesNum: 1}, parent, {}}
		}
		return []*datapb.FieldBinlog{{Binlogs: files}}, nil
	}).Build().UnPatch()
	// A short child file must fail before the parent DELETE or UPDATE is applied.
	child.EntriesNum++
	require.ErrorIs(t, suite.loader.loadTestDeltalogs(ctx, local, info), merr.ErrDataIntegrity)
	require.EqualValues(t, 99, local.RowNum())
	check(400, 44, 44, 3)
	child.EntriesNum--
	require.NoError(t, suite.loader.loadTestDeltalogs(ctx, local, info))
	require.EqualValues(t, 98, local.RowNum())
	check(349, 44, 44, 3)
	check(399, 45, 45, 3)
	check(400, 51, 51, 3)
	require.EqualValues(t, 500, local.LastDeltaTimestamp())

	// Both physical readers must fail before replay if the decoder lacks
	// field metadata. Only a typed assignment can enter the native pending queue.
	future := row(600, 64)
	const futureID = 999999
	future.Assignments[0].FieldId = futureID
	layout.Fields[0].ID = futureID
	child = write("future", future)
	require.ErrorIs(t, suite.loader.loadTestDeltalogs(ctx, local, info), merr.ErrCollectionSchemaVersionNotReady)
	info.ManifestPath, info.ChildManifestPaths = "", nil
	info.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{child}}}
	require.ErrorIs(t, suite.loader.loadTestDeltalogs(ctx, local, info), merr.ErrCollectionSchemaVersionNotReady)
	check(600, 51, 51, 3)
}
