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

package external

import (
	"context"
	"fmt"
	"io"
	"path/filepath"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type fakeMilvusTableDeltalogReader struct {
	records  []storage.Record
	nextErr  error
	closeErr error
	next     int
	current  storage.Record
}

func (s *RefreshExternalCollectionTaskSuite) TestReadMilvusTableSourceFilesUsesResolvedPaths() {
	ctx := context.Background()
	storageConfig := &indexpb.StorageConfig{StorageType: "local"}
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		ExternalSource: "s3://minio/metadata/v1.json",
		ExternalSpec:   `{"format":"milvus-table","extfs":{"endpoint_url":"http://minio"}}`,
		StorageConfig:  storageConfig,
	}
	task := NewRefreshExternalCollectionTask(ctx, req)
	file := "s3://minio/minio/files/delta_log/1/2/3/4"
	blob, err := storage.NewDeleteCodec().Serialize(1, 2, 3, storage.NewDeleteData([]storage.PrimaryKey{
		storage.NewInt64PrimaryKey(42),
	}, []uint64{100}))
	s.Require().NoError(err)
	check := func(cfg *indexpb.StorageConfig, path string, extfs packed.ExternalSpecContext) {
		s.Same(storageConfig, cfg)
		s.Equal(file, path)
		s.Equal(req.GetCollectionID(), extfs.CollectionID)
		s.Equal(req.GetExternalSource(), extfs.Source)
		s.Equal(req.GetExternalSpec(), extfs.Spec)
	}
	probe := mockey.Mock(packed.ReadFileRangeWithExternalSpec).To(
		func(_ context.Context, cfg *indexpb.StorageConfig, path string, extfs packed.ExternalSpecContext, off, size int64) ([]byte, error) {
			check(cfg, path, extfs)
			s.Zero(off)
			s.EqualValues(4, size)
			return blob.Value[:4], nil
		}).Build()
	defer probe.UnPatch()
	read := mockey.Mock(packed.ReadFileWithExternalSpec).To(
		func(cfg *indexpb.StorageConfig, path string, extfs packed.ExternalSpecContext) ([]byte, error) {
			check(cfg, path, extfs)
			return blob.Value, nil
		}).Build()
	defer read.UnPatch()
	ref := milvusTableDeltalogRef{sourcePath: file, logID: 4, numEntries: 1}
	deletes, _, err := task.loadMilvusTableSourceDeltalogDeletes(ctx, ref, schemapb.DataType_Int64)
	s.Require().NoError(err)
	s.Equal([]milvusTableSourceDeleteEvent{{sourcePKKey: "i:42", deleteTimestamp: 100}}, deletes.events)
	s.EqualValues(1, probe.Times())
	s.EqualValues(1, read.Times())
}

func (r *fakeMilvusTableDeltalogReader) Next() (storage.Record, error) {
	if r.current != nil {
		r.current.Release()
		r.current = nil
	}
	if r.nextErr != nil {
		return nil, r.nextErr
	}
	if r.next >= len(r.records) {
		return nil, io.EOF
	}
	record := r.records[r.next]
	r.next++
	r.current = record
	return record, nil
}

func (r *fakeMilvusTableDeltalogReader) Close() error {
	if r.current != nil {
		r.current.Release()
		r.current = nil
	}
	return r.closeErr
}

func (s *RefreshExternalCollectionTaskSuite) TestCreateManifestForSegment_MilvusTableVirtualPKMode() {
	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		PartitionID:    2000,
		ExternalSource: "s3://bucket/snapshot.json",
		ExternalSpec:   `{"format":"milvus-table"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "__virtual_pk__", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "embedding", DataType: schemapb.DataType_FloatVector},
			},
		},
		StorageConfig: &indexpb.StorageConfig{RootPath: "files", StorageType: "local"},
	}
	task := NewRefreshExternalCollectionTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: externalspec.FormatMilvusTable}
	task.columns = []string{"101"}

	var gotMode packed.MilvusTablePrimaryKeyMode
	mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(
			ctx context.Context,
			basePath string,
			format string,
			columns []string,
			fragments []packed.Fragment,
			storageConfig *indexpb.StorageConfig,
			extfs packed.ExternalSpecContext,
		) (string, error) {
			gotMode = extfs.MilvusTablePKMode
			return "manifest-path", nil
		}).Build()
	defer mockCreate.UnPatch()

	manifestPath, err := task.createManifestForSegment(ctx, 3000, []packed.Fragment{{FragmentID: 1}})
	s.NoError(err)
	s.Equal("manifest-path", manifestPath)
	s.Equal(packed.MilvusTablePrimaryKeyModeVirtual, gotMode)
}

func (s *RefreshExternalCollectionTaskSuite) TestCreateManifestForSegment_MilvusTableVirtualPKTranslatesDeltalogs() {
	ctx := context.Background()
	paramtable.Init()
	dir := s.T().TempDir()
	storageConfig := &indexpb.StorageConfig{RootPath: dir, StorageType: "local"}
	sourceSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "source_id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
	metadataPath := filepath.Join(dir, "snapshots/10/metadata/20.json")
	metadataBytes, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(&datapb.SnapshotMetadata{
		Collection: &datapb.CollectionDescription{
			Schema: sourceSchema,
		},
	})
	s.Require().NoError(err)
	s.Require().NoError(packed.WriteFile(storageConfig, metadataPath, metadataBytes))

	sourceManifest := createSourcePKManifest(
		s.T(),
		filepath.Join(dir, "insert_log/10/20/30"),
		storageConfig,
		[]int64{10, 20, 20, 30},
	)
	sourceDeltalogPath := filepath.Join(dir, "insert_log/10/20/30/_delta/9001")
	writeDeltalog(s.T(), storageConfig, sourceDeltalogPath, schemapb.DataType_Int64,
		[]storage.PrimaryKey{storage.NewInt64PrimaryKey(20), storage.NewInt64PrimaryKey(999)},
		[]storage.Timestamp{100, 101})

	legacyPath := filepath.Join(dir, "archive/_delta/bundle/delta_log/10/20/31/9002")
	legacy, err := storage.NewDeleteCodec().Serialize(10, 20, 31, storage.NewDeleteData(
		[]storage.PrimaryKey{storage.NewInt64PrimaryKey(10)}, []uint64{50}))
	s.Require().NoError(err)
	s.Require().NoError(packed.WriteFile(storageConfig, legacyPath, legacy.Value))
	packedPath := filepath.Join(dir, "delta_log/10/20/32/9003")
	writeDeltalog(s.T(), storageConfig, packedPath, schemapb.DataType_Int64,
		[]storage.PrimaryKey{storage.NewInt64PrimaryKey(30)}, []storage.Timestamp{80})

	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		PartitionID:    2000,
		ExternalSource: metadataPath,
		ExternalSpec:   `{"format":"milvus-table"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "__virtual_pk__", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "embedding", DataType: schemapb.DataType_FloatVector},
			},
		},
		StorageConfig: storageConfig,
	}
	task := NewRefreshExternalCollectionTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: externalspec.FormatMilvusTable}
	task.columns = []string{"101"}

	mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(
			ctx context.Context,
			basePath string,
			format string,
			columns []string,
			fragments []packed.Fragment,
			storageConfig *indexpb.StorageConfig,
			extfs packed.ExternalSpecContext,
		) (string, error) {
			return "manifest-path", nil
		}).Build()
	defer mockCreate.UnPatch()
	var capturedEntries []packed.DeltaLogEntry
	mockAdd := mockey.Mock(packed.AddDeltaLogsToManifestOverwrite).
		To(func(manifestPath string, storageConfig *indexpb.StorageConfig, deltaLogs []packed.DeltaLogEntry) (string, error) {
			s.Equal("manifest-path", manifestPath)
			capturedEntries = append([]packed.DeltaLogEntry(nil), deltaLogs...)
			return "manifest-with-delta", nil
		}).Build()
	defer mockAdd.UnPatch()

	manifestPath, err := task.createManifestForSegment(ctx, 3000, []packed.Fragment{{
		FragmentID: 1,
		FilePath:   sourceManifest,
		StartRow:   0,
		EndRow:     4,
		RowCount:   4,
		Deltalogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{
				LogPath:    sourceDeltalogPath,
				LogID:      9001,
				EntriesNum: 2,
			}, {LogPath: legacyPath, LogID: 9002, EntriesNum: 1}, {LogPath: packedPath, LogID: 9003, EntriesNum: 1}},
		}},
	}})
	s.Require().NoError(err)
	s.Equal("manifest-with-delta", manifestPath)
	s.Equal([]packed.DeltaLogEntry{
		{
			Path:       filepath.Join(dir, "insert_log/1000/2000/3000/_delta/9001"),
			NumEntries: 2,
		},
		{Path: filepath.Join(dir, "insert_log/1000/2000/3000/_delta/9002"), NumEntries: 1},
		{Path: filepath.Join(dir, "insert_log/1000/2000/3000/_delta/9003"), NumEntries: 1},
	}, capturedEntries)
	s.Require().Len(capturedEntries, 3)

	pks, tss := readInt64Deltalog(s.T(), storageConfig, capturedEntries[0].Path)
	s.Equal([]int64{testVirtualPK(3000, 1), testVirtualPK(3000, 2)}, pks)
	s.Equal([]int64{100, 100}, tss)
	pks, tss = readInt64Deltalog(s.T(), storageConfig, capturedEntries[1].Path)
	s.Equal([]int64{testVirtualPK(3000, 0)}, pks)
	s.Equal([]int64{50}, tss)
	pks, tss = readInt64Deltalog(s.T(), storageConfig, capturedEntries[2].Path)
	s.Equal([]int64{testVirtualPK(3000, 3)}, pks)
	s.Equal([]int64{80}, tss)
}

func (s *RefreshExternalCollectionTaskSuite) TestCreateManifestForSegment_MilvusTableVirtualPKRecordsNoopDeltalogMarker() {
	ctx := context.Background()
	paramtable.Init()
	dir := s.T().TempDir()
	storageConfig := &indexpb.StorageConfig{RootPath: dir, StorageType: "local"}
	sourceSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "source_id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
	metadataPath := filepath.Join(dir, "snapshots/10/metadata/20.json")
	metadataBytes, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(&datapb.SnapshotMetadata{
		Collection: &datapb.CollectionDescription{
			Schema: sourceSchema,
		},
	})
	s.Require().NoError(err)
	s.Require().NoError(packed.WriteFile(storageConfig, metadataPath, metadataBytes))

	sourceManifest := createSourcePKManifest(
		s.T(),
		filepath.Join(dir, "insert_log/10/20/30"),
		storageConfig,
		[]int64{10, 20, 30},
	)
	sourceDeltalogPath := filepath.Join(dir, "insert_log/10/20/30/_delta/9001")
	writeDeltalog(s.T(), storageConfig, sourceDeltalogPath, schemapb.DataType_Int64,
		[]storage.PrimaryKey{storage.NewInt64PrimaryKey(999)},
		[]storage.Timestamp{100})

	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		PartitionID:    2000,
		ExternalSource: metadataPath,
		ExternalSpec:   `{"format":"milvus-table"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "__virtual_pk__", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "embedding", DataType: schemapb.DataType_FloatVector},
			},
		},
		StorageConfig: storageConfig,
	}
	task := NewRefreshExternalCollectionTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: externalspec.FormatMilvusTable}
	task.columns = []string{"101"}

	mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		Return("manifest-path", nil).Build()
	defer mockCreate.UnPatch()
	var capturedEntries []packed.DeltaLogEntry
	mockAdd := mockey.Mock(packed.AddDeltaLogsToManifestOverwrite).
		To(func(manifestPath string, storageConfig *indexpb.StorageConfig, deltaLogs []packed.DeltaLogEntry) (string, error) {
			s.Equal("manifest-path", manifestPath)
			capturedEntries = append([]packed.DeltaLogEntry(nil), deltaLogs...)
			return "manifest-with-marker", nil
		}).Build()
	defer mockAdd.UnPatch()

	manifestPath, err := task.createManifestForSegment(ctx, 3000, []packed.Fragment{{
		FragmentID: 1,
		FilePath:   sourceManifest,
		StartRow:   0,
		EndRow:     3,
		RowCount:   3,
		Deltalogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{
				LogPath:    sourceDeltalogPath,
				LogID:      9001,
				EntriesNum: 1,
			}},
		}},
	}})

	s.Require().NoError(err)
	s.Equal("manifest-with-marker", manifestPath)
	s.Equal([]packed.DeltaLogEntry{{
		Path:       filepath.Join(dir, "insert_log/1000/2000/3000/_delta/9001"),
		NumEntries: 0,
	}}, capturedEntries)
}

func (s *RefreshExternalCollectionTaskSuite) TestTranslateMilvusTableDeltalogsToVirtualPKManifest_BatchesSourcePKOffsetScan() {
	ctx := context.Background()
	task := NewRefreshExternalCollectionTask(ctx, &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		PartitionID:    2000,
		StorageConfig:  &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource: "s3://source-bucket/snapshots/10/metadata/20.json",
		ExternalSpec:   `{"format":"milvus-table"}`,
	})
	task.milvusTableSourcePKField = &schemapb.FieldSchema{
		FieldID:      100,
		Name:         "source_id",
		DataType:     schemapb.DataType_Int64,
		IsPrimaryKey: true,
	}

	loadDeletes := mockey.Mock(mockey.GetMethod(task, "loadMilvusTableSourceDeltalogDeletes")).
		To(func(ctx context.Context, ref milvusTableDeltalogRef, sourcePKType schemapb.DataType) (milvusTableSourceDeltalogDeletes, map[string]struct{}, error) {
			key := fmt.Sprintf("i:%d", ref.logID)
			return milvusTableSourceDeltalogDeletes{
					ref: ref,
					events: []milvusTableSourceDeleteEvent{{
						sourcePKKey:     key,
						deleteTimestamp: 100,
					}},
				},
				map[string]struct{}{key: {}},
				nil
		}).Build()
	defer loadDeletes.UnPatch()

	var offsetCalls int
	var scannedKeys []map[string]struct{}
	loadOffsets := mockey.Mock(mockey.GetMethod(task, "loadMilvusTableSourcePKOffsets")).
		To(func(ctx context.Context, fragments []packed.Fragment, sourcePKField *schemapb.FieldSchema, deletedSourcePKKeys map[string]struct{}) (map[string][]milvusTableSourcePKOffset, error) {
			offsetCalls++
			copiedKeys := make(map[string]struct{}, len(deletedSourcePKKeys))
			offsets := make(map[string][]milvusTableSourcePKOffset, len(deletedSourcePKKeys))
			for key := range deletedSourcePKKeys {
				copiedKeys[key] = struct{}{}
				offsets[key] = []milvusTableSourcePKOffset{{targetOffset: int64(len(offsets) + 1), insertTimestamp: 90}}
			}
			scannedKeys = append(scannedKeys, copiedKeys)
			return offsets, nil
		}).Build()
	defer loadOffsets.UnPatch()

	var writeCalls int
	writeDelta := mockey.Mock(mockey.GetMethod(task, "writeMilvusTableVirtualPKDeltalog")).
		To(func(ctx context.Context, basePath string, segmentID int64, sourcePKOffsets map[string][]milvusTableSourcePKOffset, deletes milvusTableSourceDeltalogDeletes) (packed.DeltaLogEntry, error) {
			writeCalls++
			return packed.DeltaLogEntry{Path: fmt.Sprintf("target/_delta/%d", deletes.ref.logID), NumEntries: int64(len(deletes.events))}, nil
		}).Build()
	defer writeDelta.UnPatch()

	var capturedEntries []packed.DeltaLogEntry
	addDeltas := mockey.Mock(packed.AddDeltaLogsToManifestOverwrite).
		To(func(manifestPath string, storageConfig *indexpb.StorageConfig, deltaLogs []packed.DeltaLogEntry) (string, error) {
			capturedEntries = append([]packed.DeltaLogEntry(nil), deltaLogs...)
			return "manifest-with-deltas", nil
		}).Build()
	defer addDeltas.UnPatch()

	manifestPath, err := task.translateMilvusTableDeltalogsToVirtualPKManifest(
		ctx,
		"target",
		"manifest",
		3000,
		[]packed.Fragment{{
			FilePath: "source-manifest",
			RowCount: 10,
			Deltalogs: []*datapb.FieldBinlog{{
				FieldID: 100,
				Binlogs: func() []*datapb.Binlog {
					binlogs := make([]*datapb.Binlog, 0, milvusTableVirtualPKDeltalogBatchSize+1)
					for i := int64(1); i <= milvusTableVirtualPKDeltalogBatchSize+1; i++ {
						binlogs = append(binlogs, &datapb.Binlog{
							LogPath:    fmt.Sprintf("source/_delta/%d", i),
							LogID:      i,
							EntriesNum: 1,
						})
					}
					return binlogs
				}(),
			}},
		}},
	)

	s.Require().NoError(err)
	s.Equal("manifest-with-deltas", manifestPath)
	s.Equal(2, offsetCalls)
	s.Require().Len(scannedKeys, 2)
	s.Len(scannedKeys[0], milvusTableVirtualPKDeltalogBatchSize)
	for i := int64(1); i <= milvusTableVirtualPKDeltalogBatchSize; i++ {
		s.Contains(scannedKeys[0], fmt.Sprintf("i:%d", i))
	}
	lastLogID := int64(milvusTableVirtualPKDeltalogBatchSize + 1)
	s.Equal(map[string]struct{}{fmt.Sprintf("i:%d", lastLogID): {}}, scannedKeys[1])
	s.Equal(milvusTableVirtualPKDeltalogBatchSize+1, writeCalls)
	s.Require().Len(capturedEntries, milvusTableVirtualPKDeltalogBatchSize+1)
	s.Equal(packed.DeltaLogEntry{Path: "target/_delta/1", NumEntries: 1}, capturedEntries[0])
	s.Equal(packed.DeltaLogEntry{Path: fmt.Sprintf("target/_delta/%d", lastLogID), NumEntries: 1}, capturedEntries[len(capturedEntries)-1])
}

func (s *RefreshExternalCollectionTaskSuite) TestCreateManifestForSegment_MilvusTableVirtualPKRejectsUnsupportedDeltalogs() {
	ctx := context.Background()
	paramtable.Init()
	dir := s.T().TempDir()
	storageConfig := &indexpb.StorageConfig{RootPath: dir, StorageType: "local"}
	metadataPath := filepath.Join(dir, "snapshots/10/metadata/20.json")
	sourceDeltalogPath := filepath.Join(dir, "files/not_delta_log/10/20/30/9002")

	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		PartitionID:    2000,
		ExternalSource: metadataPath,
		ExternalSpec:   `{"format":"milvus-table"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "__virtual_pk__", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "embedding", DataType: schemapb.DataType_FloatVector},
			},
		},
		StorageConfig: storageConfig,
	}
	task := NewRefreshExternalCollectionTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: externalspec.FormatMilvusTable}
	task.columns = []string{"101"}

	mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(
			ctx context.Context,
			basePath string,
			format string,
			columns []string,
			fragments []packed.Fragment,
			storageConfig *indexpb.StorageConfig,
			extfs packed.ExternalSpecContext,
		) (string, error) {
			return "manifest-path", nil
		}).Build()
	defer mockCreate.UnPatch()

	manifestPath, err := task.createManifestForSegment(ctx, 3000, []packed.Fragment{{
		FragmentID: 1,
		FilePath:   "source-manifest",
		StartRow:   0,
		EndRow:     3,
		RowCount:   3,
		Deltalogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{
				LogPath:    sourceDeltalogPath,
				LogID:      9002,
				EntriesNum: 2,
			}},
		}},
	}})
	s.Empty(manifestPath)
	s.Error(err)
	s.Contains(err.Error(), "only supports StorageV3 source deltalogs under _delta or explicit L0 deltalogs under delta_log")
}

func (s *RefreshExternalCollectionTaskSuite) TestCreateManifestForSegment_MilvusTableVirtualPKReadsSourcePKWithExtfs() {
	ctx := context.Background()
	storageConfig := &indexpb.StorageConfig{StorageType: "local"}
	metadataPath := "s3://source-bucket/snapshots/10/metadata/20.json"
	externalSpec := `{"format":"milvus-table","extfs":{"access_key_id":"ak","access_key_value":"sk"}}`
	sourceManifest := `{"base_path":"s3://source-bucket/source/segment/10","ver":1}`
	sourceDeltalogPath := "s3://source-bucket/source/segment/10/_delta/9001"
	sourceSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "source_id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}

	metadata := &datapb.SnapshotMetadata{
		Collection: &datapb.CollectionDescription{Schema: sourceSchema},
	}
	mockReadMetadata := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
		To(func(source, spec string, config *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (*datapb.SnapshotMetadata, error) {
			s.Equal(metadataPath, source)
			s.Equal(externalSpec, spec)
			s.Same(storageConfig, config)
			s.Equal(s.collectionID, extfs.CollectionID)
			s.Equal(metadataPath, extfs.Source)
			s.Equal(externalSpec, extfs.Spec)
			return metadata, nil
		}).Build()
	defer mockReadMetadata.UnPatch()

	mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(
			ctx context.Context,
			basePath string,
			format string,
			columns []string,
			fragments []packed.Fragment,
			storageConfig *indexpb.StorageConfig,
			extfs packed.ExternalSpecContext,
		) (string, error) {
			return "manifest-path", nil
		}).Build()
	defer mockCreate.UnPatch()

	record, _, _, err := storage.BuildDeleteRecord(
		[]storage.PrimaryKey{storage.NewInt64PrimaryKey(20)},
		[]storage.Timestamp{100},
	)
	s.Require().NoError(err)
	mockDeltalogReader := mockey.Mock(storage.NewDeltalogReader).
		To(func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			s.Equal(schemapb.DataType_Int64, pkType)
			s.Equal([]string{sourceDeltalogPath}, paths)
			return &fakeMilvusTableDeltalogReader{records: []storage.Record{record}}, nil
		}).Build()
	defer mockDeltalogReader.UnPatch()

	readerErr := fmt.Errorf("stop after extfs capture")
	var gotExtfs packed.ExternalSpecContext
	mockReader := mockey.Mock(storage.NewManifestReaderWithExtfs).
		To(func(
			manifest string,
			schema *schemapb.CollectionSchema,
			bufferSize int64,
			storageConfig *indexpb.StorageConfig,
			storagePluginContext *indexcgopb.StoragePluginContext,
			extfs packed.ExternalSpecContext,
			_ ...storage.RwOption,
		) (*storage.ManifestReader, error) {
			gotExtfs = extfs
			return nil, readerErr
		}).Build()
	defer mockReader.UnPatch()

	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		PartitionID:    2000,
		ExternalSource: metadataPath,
		ExternalSpec:   externalSpec,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "__virtual_pk__", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "embedding", DataType: schemapb.DataType_FloatVector},
			},
		},
		StorageConfig: storageConfig,
	}
	task := NewRefreshExternalCollectionTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: externalspec.FormatMilvusTable}
	task.columns = []string{"101"}

	_, err = task.createManifestForSegment(ctx, 3000, []packed.Fragment{{
		FragmentID: 1,
		FilePath:   sourceManifest,
		StartRow:   0,
		EndRow:     10,
		RowCount:   10,
		Deltalogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{
				LogPath:    sourceDeltalogPath,
				LogID:      9001,
				EntriesNum: 1,
			}},
		}},
	}})
	s.ErrorIs(err, readerErr)
	s.Equal(packed.ExternalSpecContext{
		CollectionID: s.collectionID,
		Source:       metadataPath,
		Spec:         externalSpec,
	}, gotExtfs)
}

func (s *RefreshExternalCollectionTaskSuite) TestCreateManifestWithFunctions_MilvusTableRejected() {
	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   1000,
		PartitionID:    2000,
		ExternalSource: "s3://source-bucket/snapshots/100/metadata/200.json",
		ExternalSpec:   `{"format":"milvus-table"}`,
		StorageConfig:  &indexpb.StorageConfig{RootPath: "files", StorageType: "local"},
		Schema: &schemapb.CollectionSchema{
			ExternalSource: "s3://source-bucket/snapshots/100/metadata/200.json",
			ExternalSpec:   `{"format":"milvus-table"}`,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			},
			Functions: []*schemapb.FunctionSchema{{
				Type:           schemapb.FunctionType_BM25,
				InputFieldIds:  []int64{101},
				OutputFieldIds: []int64{102},
			}},
		},
	}
	task := NewRefreshExternalCollectionTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: externalspec.FormatMilvusTable}

	manifestPath, err := task.createManifestWithFunctions(ctx, 3000, []packed.Fragment{{FragmentID: 1}})
	s.ErrorIs(err, merr.ErrParameterInvalid)
	s.ErrorContains(err, "does not support function output fields")
	s.Empty(manifestPath)
}

func (s *RefreshExternalCollectionTaskSuite) TestAddMilvusTableL0DeltalogsToManifest_RequiresAllocatedLogID() {
	task := &RefreshExternalCollectionTask{
		req: &datapb.RefreshExternalCollectionTaskRequest{
			CollectionID:   s.collectionID,
			ExternalSource: "milvus-table-source",
			ExternalSpec:   `{"format":"milvus-table"}`,
			StorageConfig:  &indexpb.StorageConfig{StorageType: "local"},
		},
	}
	fragments := []packed.Fragment{{
		Deltalogs: []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    "source/_delta/100",
				EntriesNum: 10,
			}},
		}},
	}}

	manifest, err := task.addMilvusTableL0DeltalogsToManifest(
		context.Background(),
		"external/1000/segments/10/manifest.json",
		fragments,
	)

	s.Empty(manifest)
	s.Error(err)
	s.Contains(err.Error(), "has no allocated log ID")
}

func (s *RefreshExternalCollectionTaskSuite) TestAddMilvusTableL0DeltalogsToManifest_AllowsLegacyL0Deltalogs() {
	task := &RefreshExternalCollectionTask{
		req: &datapb.RefreshExternalCollectionTaskRequest{
			CollectionID:   s.collectionID,
			ExternalSource: "milvus-table-source",
			ExternalSpec:   `{"format":"milvus-table"}`,
			StorageConfig:  &indexpb.StorageConfig{StorageType: "local"},
		},
	}
	mockAdd := mockey.Mock(packed.AddDeltaLogsToManifestOverwrite).
		To(func(manifestPath string, storageConfig *indexpb.StorageConfig, deltaLogs []packed.DeltaLogEntry) (string, error) {
			s.Equal("manifest.json", manifestPath)
			s.Equal([]packed.DeltaLogEntry{{
				Path:       "files/delta_log/100",
				NumEntries: 10,
			}}, deltaLogs)
			return "manifest-with-delta.json", nil
		}).Build()
	defer mockAdd.UnPatch()

	manifest, err := task.addMilvusTableL0DeltalogsToManifest(
		context.Background(),
		"manifest.json",
		[]packed.Fragment{{
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{
					LogPath:    "files/delta_log/100",
					LogID:      100,
					EntriesNum: 10,
				}},
			}},
		}},
	)

	s.NoError(err)
	s.Equal("manifest-with-delta.json", manifest)
}

func (s *RefreshExternalCollectionTaskSuite) TestAddMilvusTableL0DeltalogsToManifest_NoDeltalogs() {
	task := &RefreshExternalCollectionTask{
		req: &datapb.RefreshExternalCollectionTaskRequest{
			CollectionID:  s.collectionID,
			StorageConfig: &indexpb.StorageConfig{StorageType: "local"},
		},
	}
	manifestPath := "external/1000/segments/10/manifest.json"

	manifest, err := task.addMilvusTableL0DeltalogsToManifest(
		context.Background(),
		manifestPath,
		[]packed.Fragment{{Deltalogs: []*datapb.FieldBinlog{{}}}},
	)

	s.NoError(err)
	s.Equal(manifestPath, manifest)
}

func (s *RefreshExternalCollectionTaskSuite) TestAddMilvusTableL0DeltalogsToManifest_AddsUniqueDeltalogs() {
	task := &RefreshExternalCollectionTask{
		req: &datapb.RefreshExternalCollectionTaskRequest{
			CollectionID:   s.collectionID,
			ExternalSource: "milvus-table-source",
			ExternalSpec:   `{"format":"milvus-table"}`,
			StorageConfig:  &indexpb.StorageConfig{StorageType: "local"},
		},
	}
	var capturedEntries []packed.DeltaLogEntry

	m3 := mockey.Mock(packed.AddDeltaLogsToManifestOverwrite).
		To(func(manifestPath string, storageConfig *indexpb.StorageConfig, deltaLogs []packed.DeltaLogEntry) (string, error) {
			s.Equal("manifest.json", manifestPath)
			capturedEntries = append([]packed.DeltaLogEntry(nil), deltaLogs...)
			return "manifest-with-delta.json", nil
		}).Build()
	defer m3.UnPatch()

	manifest, err := task.addMilvusTableL0DeltalogsToManifest(
		context.Background(),
		"manifest.json",
		[]packed.Fragment{{
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{
					{LogPath: "source/_delta/101", LogID: 101, EntriesNum: 11},
					{LogPath: "source/_delta/101", LogID: 101, EntriesNum: 11},
					{LogPath: ""},
					{LogPath: "source/_delta/102", LogID: 102, EntriesNum: 12},
				},
			}},
		}},
	)

	s.NoError(err)
	s.Equal("manifest-with-delta.json", manifest)
	s.Equal([]packed.DeltaLogEntry{
		{Path: "source/_delta/101", NumEntries: 11},
		{Path: "source/_delta/102", NumEntries: 12},
	}, capturedEntries)
}

func (s *RefreshExternalCollectionTaskSuite) TestAddMilvusTableL0DeltalogsToManifest_ContextCanceledBeforeCommit() {
	task := &RefreshExternalCollectionTask{
		req: &datapb.RefreshExternalCollectionTaskRequest{
			CollectionID:  s.collectionID,
			StorageConfig: &indexpb.StorageConfig{StorageType: "local"},
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	manifestCalled := false
	m := mockey.Mock(packed.AddDeltaLogsToManifestOverwrite).
		To(func(manifestPath string, storageConfig *indexpb.StorageConfig, deltaLogs []packed.DeltaLogEntry) (string, error) {
			manifestCalled = true
			return "manifest-with-delta.json", nil
		}).Build()
	defer m.UnPatch()

	manifest, err := task.addMilvusTableL0DeltalogsToManifest(
		ctx,
		"manifest.json",
		[]packed.Fragment{{
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{
					LogPath: "source/_delta/101",
					LogID:   101,
				}},
			}},
		}},
	)

	s.Empty(manifest)
	s.ErrorIs(err, context.Canceled)
	s.False(manifestCalled)
}

func (s *RefreshExternalCollectionTaskSuite) TestAddMilvusTableL0DeltalogsToManifest_ContextCanceledAfterCommit() {
	task := &RefreshExternalCollectionTask{
		req: &datapb.RefreshExternalCollectionTaskRequest{
			CollectionID:  s.collectionID,
			StorageConfig: &indexpb.StorageConfig{StorageType: "local"},
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := mockey.Mock(packed.AddDeltaLogsToManifestOverwrite).
		To(func(manifestPath string, storageConfig *indexpb.StorageConfig, deltaLogs []packed.DeltaLogEntry) (string, error) {
			cancel()
			return "manifest-with-delta.json", nil
		}).Build()
	defer m.UnPatch()

	manifest, err := task.addMilvusTableL0DeltalogsToManifest(
		ctx,
		"manifest.json",
		[]packed.Fragment{{
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{
					LogPath: "source/_delta/101",
					LogID:   101,
				}},
			}},
		}},
	)

	s.Empty(manifest)
	s.ErrorIs(err, context.Canceled)
}

func (s *RefreshExternalCollectionTaskSuite) TestAppendMilvusTableSourcePKOffsetsFromRecordKeepsOnlyDeletedPKs() {
	schema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "100",
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{packed.ArrowFieldIdMetadataKey}, []string{"100"}),
		},
		{
			Name:     "1",
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{packed.ArrowFieldIdMetadataKey}, []string{"1"}),
		},
	}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	for i, pk := range []int64{10, 20, 30} {
		builder.Field(0).(*array.Int64Builder).Append(pk)
		builder.Field(1).(*array.Int64Builder).Append(int64(i + 1))
	}
	arrowRecord := builder.NewRecord()
	record := storage.NewSimpleArrowRecord(arrowRecord, map[storage.FieldID]int{
		100:                   0,
		common.TimeStampField: 1,
	})
	defer record.Release()

	sourcePKOffsets := make(map[string][]milvusTableSourcePKOffset)
	deleteKeys := map[string]struct{}{"i:20": {}}
	err := appendMilvusTableSourcePKOffsetsFromRecord(
		record,
		&schemapb.FieldSchema{FieldID: 100, DataType: schemapb.DataType_Int64},
		packed.Fragment{StartRow: 0, EndRow: 2},
		10,
		0,
		deleteKeys,
		sourcePKOffsets,
	)

	s.NoError(err)
	s.Equal(map[string][]milvusTableSourcePKOffset{
		"i:20": {{
			targetOffset:    11,
			insertTimestamp: 2,
		}},
	}, sourcePKOffsets)
}

func (s *RefreshExternalCollectionTaskSuite) TestAppendMilvusTableSourcePKOffsetsFromRecordErrors() {
	s.Run("bad timestamp column", func() {
		schema := arrow.NewSchema([]arrow.Field{
			{Name: "100", Type: arrow.PrimitiveTypes.Int64},
			{Name: "1", Type: arrow.BinaryTypes.String},
		}, nil)
		builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		defer builder.Release()
		builder.Field(0).(*array.Int64Builder).Append(20)
		builder.Field(1).(*array.StringBuilder).Append("bad-ts")
		arrowRecord := builder.NewRecord()
		record := storage.NewSimpleArrowRecord(arrowRecord, map[storage.FieldID]int{
			100:                   0,
			common.TimeStampField: 1,
		})
		defer record.Release()

		err := appendMilvusTableSourcePKOffsetsFromRecord(
			record,
			&schemapb.FieldSchema{FieldID: 100, DataType: schemapb.DataType_Int64},
			packed.Fragment{StartRow: 0, EndRow: 1},
			0,
			0,
			map[string]struct{}{"i:20": {}},
			map[string][]milvusTableSourcePKOffset{},
		)

		s.Error(err)
		s.Contains(err.Error(), "timestamp column has unexpected type")
	})

	s.Run("unsupported primary key type", func() {
		record, _, _, err := storage.BuildDeleteRecord(
			[]storage.PrimaryKey{storage.NewInt64PrimaryKey(20)},
			[]storage.Timestamp{100},
		)
		s.Require().NoError(err)
		defer record.Release()

		err = appendMilvusTableSourcePKOffsetsFromRecord(
			record,
			&schemapb.FieldSchema{FieldID: 0, DataType: schemapb.DataType_None},
			packed.Fragment{StartRow: 0, EndRow: 1},
			0,
			0,
			map[string]struct{}{"i:20": {}},
			map[string][]milvusTableSourcePKOffset{},
		)

		s.Error(err)
		s.Contains(err.Error(), "is unsupported")
	})
}

func (s *RefreshExternalCollectionTaskSuite) TestAppendMilvusTableSourceDeleteEventsFromRecord() {
	record, _, _, err := storage.BuildDeleteRecord(
		[]storage.PrimaryKey{storage.NewInt64PrimaryKey(20), storage.NewInt64PrimaryKey(30)},
		[]storage.Timestamp{100, 200},
	)
	s.Require().NoError(err)
	defer record.Release()

	deletedSourcePKKeys := map[string]struct{}{"i:20": {}}
	var events []milvusTableSourceDeleteEvent
	err = appendMilvusTableSourceDeleteEventsFromRecord(
		record,
		schemapb.DataType_Int64,
		deletedSourcePKKeys,
		&events,
	)

	s.NoError(err)
	s.Equal(map[string]struct{}{
		"i:20": {},
		"i:30": {},
	}, deletedSourcePKKeys)
	s.Equal([]milvusTableSourceDeleteEvent{
		{sourcePKKey: "i:20", deleteTimestamp: 100},
		{sourcePKKey: "i:30", deleteTimestamp: 200},
	}, events)
}

func (s *RefreshExternalCollectionTaskSuite) TestAppendMilvusTableSourceDeleteEventsFromRecordBadTimestamp() {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "0", Type: arrow.PrimitiveTypes.Int64},
		{Name: "1", Type: arrow.BinaryTypes.String},
	}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	builder.Field(0).(*array.Int64Builder).Append(20)
	builder.Field(1).(*array.StringBuilder).Append("bad-ts")
	arrowRecord := builder.NewRecord()
	record := storage.NewSimpleArrowRecord(arrowRecord, map[storage.FieldID]int{
		0:                     0,
		common.TimeStampField: 1,
	})
	defer record.Release()

	var events []milvusTableSourceDeleteEvent
	err := appendMilvusTableSourceDeleteEventsFromRecord(
		record,
		schemapb.DataType_Int64,
		map[string]struct{}{},
		&events,
	)

	s.Error(err)
	s.Contains(err.Error(), "deltalog timestamp column has unexpected type")
	s.Empty(events)
}

func (s *RefreshExternalCollectionTaskSuite) TestLoadMilvusTableSourceDeltalogDeletesMissingLogID() {
	task := &RefreshExternalCollectionTask{}

	deletes, keys, err := task.loadMilvusTableSourceDeltalogDeletes(
		context.Background(),
		milvusTableDeltalogRef{sourcePath: "source/_delta/0"},
		schemapb.DataType_Int64,
	)
	s.Error(err)
	s.Empty(deletes)
	s.Nil(keys)
	s.Contains(err.Error(), "has no allocated log ID")
}

func TestGetMilvusTableSourcePKFieldMetadataErrors(t *testing.T) {
	for _, tc := range []struct {
		name    string
		data    string
		readErr error
		wantErr error
	}{
		{"corrupt_metadata", `{`, nil, merr.ErrDataIntegrity},
		{"read_timeout", "", context.DeadlineExceeded, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, parseErr := snapshotio.ParseSnapshotMetadata([]byte(tc.data))
			if tc.readErr != nil {
				parseErr = tc.readErr
			}
			read := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).Return(nil, parseErr).Build()
			defer read.UnPatch()
			task := NewRefreshExternalCollectionTask(context.Background(), &datapb.RefreshExternalCollectionTaskRequest{
				ExternalSource: "s3://source-bucket/snapshots/10/metadata/20.json",
				ExternalSpec:   `{"format":"milvus-table"}`,
			})

			field, err := task.getMilvusTableSourcePKField()
			require.ErrorIs(t, err, tc.wantErr)
			assert.Nil(t, field)
			assert.Nil(t, task.milvusTableSourcePKField)
			assert.Equal(t, merr.Code(tc.wantErr), merr.Code(err))
		})
	}
}

func (s *RefreshExternalCollectionTaskSuite) TestGetMilvusTableSourcePKFieldCachesSnapshotMetadata() {
	ctx := context.Background()
	task := NewRefreshExternalCollectionTask(ctx, &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		ExternalSource: "s3://source-bucket/snapshots/10/metadata/20.json",
		ExternalSpec:   `{"format":"milvus-table"}`,
		StorageConfig:  &indexpb.StorageConfig{StorageType: "local"},
	})
	sourcePKField := &schemapb.FieldSchema{
		FieldID:      100,
		Name:         "source_id",
		DataType:     schemapb.DataType_Int64,
		IsPrimaryKey: true,
	}
	readCalls := 0
	mockMetadata := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
		To(func(
			externalSource string,
			externalSpec string,
			storageConfig *indexpb.StorageConfig,
			extfs packed.ExternalSpecContext,
		) (*datapb.SnapshotMetadata, error) {
			readCalls++
			return &datapb.SnapshotMetadata{
				Collection: &datapb.CollectionDescription{
					Schema: &schemapb.CollectionSchema{
						Fields: []*schemapb.FieldSchema{sourcePKField},
					},
				},
			}, nil
		}).Build()
	defer mockMetadata.UnPatch()

	firstField, err := task.getMilvusTableSourcePKField()
	s.Require().NoError(err)
	secondField, err := task.getMilvusTableSourcePKField()
	s.Require().NoError(err)

	s.True(firstField == secondField)
	s.Equal(sourcePKField, firstField)
	s.Equal(1, readCalls)
}

func (s *RefreshExternalCollectionTaskSuite) TestLoadMilvusTableSourcePKOffsetsSkipsEmptyDeletedKeys() {
	task := &RefreshExternalCollectionTask{}

	offsets, err := task.loadMilvusTableSourcePKOffsets(
		context.Background(),
		[]packed.Fragment{{RowCount: 10}},
		&schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64},
		nil,
	)

	s.NoError(err)
	s.Empty(offsets)
}

func (s *RefreshExternalCollectionTaskSuite) TestLoadMilvusTableSourceDeltalogDeletesReaderBranches() {
	task := NewRefreshExternalCollectionTask(context.Background(), &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		ExternalSource: "s3://source-bucket/snapshots/10/metadata/20.json",
		ExternalSpec:   `{"format":"milvus-table"}`,
		StorageConfig:  &indexpb.StorageConfig{StorageType: "local"},
	})
	ref := milvusTableDeltalogRef{sourcePath: "source/_delta/1", logID: 1, numEntries: 2}

	s.Run("success", func() {
		record, _, _, err := storage.BuildDeleteRecord(
			[]storage.PrimaryKey{storage.NewInt64PrimaryKey(20), storage.NewInt64PrimaryKey(20)},
			[]storage.Timestamp{100, 101},
		)
		s.Require().NoError(err)
		reader := &fakeMilvusTableDeltalogReader{records: []storage.Record{record}}
		mockReader := mockey.Mock(storage.NewDeltalogReader).
			To(func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
				s.Equal(schemapb.DataType_Int64, pkType)
				s.Equal([]string{ref.sourcePath}, paths)
				return reader, nil
			}).Build()
		defer mockReader.UnPatch()

		deletes, keys, err := task.loadMilvusTableSourceDeltalogDeletes(
			context.Background(),
			ref,
			schemapb.DataType_Int64,
		)

		s.NoError(err)
		s.Equal(map[string]struct{}{"i:20": {}}, keys)
		s.Equal(ref, deletes.ref)
		s.Equal([]milvusTableSourceDeleteEvent{
			{sourcePKKey: "i:20", deleteTimestamp: 100},
			{sourcePKKey: "i:20", deleteTimestamp: 101},
		}, deletes.events)
	})

	s.Run("legacy_l0_success", func() {
		legacyRef := milvusTableDeltalogRef{sourcePath: "files/delta_log/1/2/3/10", logID: 10, numEntries: 2}
		reader := &fakeMilvusTableDeltalogReader{}
		mockReader := mockey.Mock(storage.NewL0DeltalogReader).
			To(func(_ context.Context, pkType schemapb.DataType, path string, option ...storage.RwOption) (storage.RecordReader, error) {
				s.Equal(schemapb.DataType_Int64, pkType)
				s.Equal(legacyRef.sourcePath, path)
				return reader, nil
			}).Build()
		defer mockReader.UnPatch()

		deletes, keys, err := task.loadMilvusTableSourceDeltalogDeletes(
			context.Background(),
			legacyRef,
			schemapb.DataType_Int64,
		)

		s.NoError(err)
		s.Empty(keys)
		s.Equal(legacyRef, deletes.ref)
		s.Empty(deletes.events)
	})

	s.Run("open error", func() {
		expectedErr := fmt.Errorf("open failed")
		mockReader := mockey.Mock(storage.NewDeltalogReader).
			Return(nil, expectedErr).Build()
		defer mockReader.UnPatch()

		_, _, err := task.loadMilvusTableSourceDeltalogDeletes(
			context.Background(),
			ref,
			schemapb.DataType_Int64,
		)

		s.ErrorIs(err, expectedErr)
	})

	s.Run("next error", func() {
		expectedErr := fmt.Errorf("next failed")
		reader := &fakeMilvusTableDeltalogReader{nextErr: expectedErr}
		mockReader := mockey.Mock(storage.NewDeltalogReader).
			Return(reader, nil).Build()
		defer mockReader.UnPatch()

		_, _, err := task.loadMilvusTableSourceDeltalogDeletes(
			context.Background(),
			ref,
			schemapb.DataType_Int64,
		)

		s.ErrorIs(err, expectedErr)
	})

	s.Run("append error closes reader", func() {
		record, _, _, err := storage.BuildDeleteRecord(
			[]storage.PrimaryKey{storage.NewInt64PrimaryKey(20)},
			[]storage.Timestamp{100},
		)
		s.Require().NoError(err)
		reader := &fakeMilvusTableDeltalogReader{records: []storage.Record{record}}
		mockReader := mockey.Mock(storage.NewDeltalogReader).
			Return(reader, nil).Build()
		defer mockReader.UnPatch()

		_, _, err = task.loadMilvusTableSourceDeltalogDeletes(
			context.Background(),
			ref,
			schemapb.DataType_None,
		)

		s.Error(err)
		s.Contains(err.Error(), "is unsupported")
	})

	s.Run("close error", func() {
		expectedErr := fmt.Errorf("close failed")
		reader := &fakeMilvusTableDeltalogReader{closeErr: expectedErr}
		mockReader := mockey.Mock(storage.NewDeltalogReader).
			Return(reader, nil).Build()
		defer mockReader.UnPatch()

		_, _, err := task.loadMilvusTableSourceDeltalogDeletes(
			context.Background(),
			ref,
			schemapb.DataType_Int64,
		)

		s.ErrorIs(err, expectedErr)
	})

	s.Run("context canceled", func() {
		reader := &fakeMilvusTableDeltalogReader{}
		mockReader := mockey.Mock(storage.NewDeltalogReader).
			Return(reader, nil).Build()
		defer mockReader.UnPatch()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, _, err := task.loadMilvusTableSourceDeltalogDeletes(
			ctx,
			ref,
			schemapb.DataType_Int64,
		)

		s.ErrorIs(err, context.Canceled)
	})
}

func (s *RefreshExternalCollectionTaskSuite) TestBuildMilvusTableVirtualPKDeletesFiltersOffsets() {
	pks, timestamps := buildMilvusTableVirtualPKDeletes(
		3000,
		map[string][]milvusTableSourcePKOffset{
			"i:20": {
				{targetOffset: 1, insertTimestamp: 99},
				{targetOffset: 2, insertTimestamp: 100},
			},
			"i:30": {
				{targetOffset: 3, insertTimestamp: 200},
			},
		},
		[]milvusTableSourceDeleteEvent{
			{sourcePKKey: "i:unknown", deleteTimestamp: 100},
			{sourcePKKey: "i:20", deleteTimestamp: 100},
			{sourcePKKey: "i:30", deleteTimestamp: 100},
		},
	)

	s.Require().Len(pks, 1)
	s.Equal(testVirtualPK(3000, 1), pks[0].GetValue())
	s.Equal([]storage.Timestamp{100}, timestamps)
}

func createSourcePKManifest(t *testing.T, basePath string, storageConfig *indexpb.StorageConfig, pks []int64) string {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "100",
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{packed.ArrowFieldIdMetadataKey}, []string{"100"}),
		},
		{
			Name:     "1",
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{packed.ArrowFieldIdMetadataKey}, []string{"1"}),
		},
	}, nil)
	columnGroups := []storagecommon.ColumnGroup{{
		Columns: []int{0, 1},
		GroupID: storagecommon.DefaultShortColumnGroupID,
	}}
	writer, err := packed.NewFFIPackedWriter(basePath, schema, columnGroups, storageConfig, nil)
	if err != nil {
		t.Fatalf("create source manifest writer: %v", err)
	}
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	for i, pk := range pks {
		builder.Field(0).(*array.Int64Builder).Append(pk)
		builder.Field(1).(*array.Int64Builder).Append(int64(i + 1))
	}
	record := builder.NewRecord()
	defer record.Release()
	if err := writer.WriteRecordBatch(record); err != nil {
		t.Fatalf("write source manifest record: %v", err)
	}
	output, err := writer.Close()
	if err != nil {
		t.Fatalf("close source manifest writer: %v", err)
	}
	defer output.Destroy()

	manifestPath, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(basePath, packed.ManifestEarliest), storageConfig, &packed.ManifestUpdates{
		NewFiles: output,
	})
	if err != nil {
		t.Fatalf("commit source manifest: %v", err)
	}
	return manifestPath
}

func writeDeltalog(
	t *testing.T,
	storageConfig *indexpb.StorageConfig,
	path string,
	pkType schemapb.DataType,
	pks []storage.PrimaryKey,
	tss []storage.Timestamp,
) {
	t.Helper()
	writer, err := storage.NewDeltalogWriter(
		context.Background(),
		10,
		20,
		30,
		9001,
		pkType,
		path,
		storage.WithVersion(storage.StorageV2),
		storage.WithStorageConfig(storageConfig),
	)
	if err != nil {
		t.Fatalf("create deltalog writer: %v", err)
	}
	record, _, _, err := storage.BuildDeleteRecord(pks, tss)
	if err != nil {
		t.Fatalf("build delete record: %v", err)
	}
	defer record.Release()
	if err := writer.Write(record); err != nil {
		t.Fatalf("write deltalog: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close deltalog writer: %v", err)
	}
}

func readInt64Deltalog(t *testing.T, storageConfig *indexpb.StorageConfig, path string) ([]int64, []int64) {
	t.Helper()
	reader, err := storage.NewDeltalogReader(
		context.Background(),
		schemapb.DataType_Int64,
		[]string{path},
		storage.WithVersion(storage.StorageV3),
		storage.WithStorageConfig(storageConfig),
	)
	if err != nil {
		t.Fatalf("create deltalog reader: %v", err)
	}
	defer reader.Close()
	var pks []int64
	var tss []int64
	for {
		record, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read deltalog: %v", err)
		}
		pkColumn := record.Column(0).(*array.Int64)
		tsColumn := record.Column(common.TimeStampField).(*array.Int64)
		for i := 0; i < record.Len(); i++ {
			pks = append(pks, pkColumn.Value(i))
			tss = append(tss, tsColumn.Value(i))
		}
	}
	return pks, tss
}

func testVirtualPK(segmentID int64, offset int64) int64 {
	return ((segmentID & 0xFFFFFFFF) << 32) | (offset & 0xFFFFFFFF)
}

func TestMilvusTableMissingOverlayPath(t *testing.T) {
	fragments := []packed.Fragment{{Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 1}}}}}}
	task := &RefreshExternalCollectionTask{}
	_, err := task.prepareMilvusTableL0Deltalogs(t.Context(), fragments)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = collectMilvusTableDeltalogRefs(fragments)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestMilvusTableL0ReferenceCounts(t *testing.T) {
	const key = "files/delta_log/1/2/3/4"
	ref := func(count int64) packed.Fragment {
		return packed.Fragment{Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{
			{LogPath: key, LogID: 4, EntriesNum: count},
		}}}}
	}
	task := &RefreshExternalCollectionTask{}
	// Never choose a shorter FFI range just because that reference came first.
	for _, counts := range [][2]int64{{1, 2}, {2, 1}, {-1, 0}} {
		files := []packed.Fragment{ref(counts[0]), ref(counts[1])}
		_, err := collectMilvusTableDeltalogRefs(files)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		_, err = task.prepareMilvusTableL0Deltalogs(t.Context(), files)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
	for _, counts := range [][2]int64{{0, 2}, {2, 0}, {0, 0}, {2, 2}} {
		files := []packed.Fragment{ref(counts[0]), ref(counts[1])}
		expected := max(counts[0], counts[1])
		refs, err := collectMilvusTableDeltalogRefs(files)
		require.NoError(t, err)
		require.Equal(t, []milvusTableDeltalogRef{{sourcePath: key, logID: 4, numEntries: expected}}, refs)
		entries, err := task.prepareMilvusTableL0Deltalogs(t.Context(), files)
		require.NoError(t, err)
		require.Equal(t, []packed.DeltaLogEntry{{Path: key, NumEntries: expected}}, entries)
	}
}
