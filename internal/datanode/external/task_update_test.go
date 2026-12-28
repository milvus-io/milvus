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
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/function/embedding"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type RefreshExternalCollectionTaskSuite struct {
	suite.Suite
	collectionID int64
	taskID       int64
}

func (s *RefreshExternalCollectionTaskSuite) newTask(
	ctx context.Context,
	req *datapb.RefreshExternalCollectionTaskRequest,
) *RefreshExternalCollectionTask {
	if req != nil && req.GetTargetRowsPerSegment() == 0 {
		req.TargetRowsPerSegment = 1_000_000
	}
	return NewRefreshExternalCollectionTask(ctx, req)
}

type fakeRecordReader struct {
	records []storage.Record
	errs    []error
	idx     int
	current storage.Record
}

func (r *fakeRecordReader) Next() (storage.Record, error) {
	if r.current != nil {
		r.current.Release()
		r.current = nil
	}
	if r.idx < len(r.errs) && r.errs[r.idx] != nil {
		err := r.errs[r.idx]
		r.idx++
		return nil, err
	}
	if r.idx >= len(r.records) {
		return nil, io.EOF
	}
	record := r.records[r.idx]
	r.idx++
	r.current = record
	return record, nil
}

func (r *fakeRecordReader) Close() error {
	if r.current != nil {
		r.current.Release()
		r.current = nil
	}
	return nil
}

func (s *RefreshExternalCollectionTaskSuite) SetupSuite() {
	s.collectionID = 1000
	s.taskID = 1
}

func (s *RefreshExternalCollectionTaskSuite) TestNewRefreshExternalCollectionTask() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		ClusterID:      "cluster-0",
		CollectionID:   s.collectionID,
		TaskID:         s.taskID,
		ExternalSource: "test_source",
		ExternalSpec:   "test_spec",
	}

	task := NewRefreshExternalCollectionTask(ctx, req)

	s.NotNil(task)
	s.Equal("cluster-0", task.req.GetClusterID())
	s.Equal(s.collectionID, task.req.GetCollectionID())
	s.Equal(s.taskID, task.req.GetTaskID())
	s.Equal(indexpb.JobState_JobStateInit, task.GetState())
	s.Contains(task.Name(), "RefreshExternalCollectionTask")
}

func (s *RefreshExternalCollectionTaskSuite) TestTaskLifecycle() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		TaskID:         s.taskID,
		ExternalSource: "test_source",
		ExternalSpec:   `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{Name: "id", ExternalField: "id"},
			},
		},
		StorageConfig: &indexpb.StorageConfig{
			StorageType: "local",
		},
		CurrentSegments: []*datapb.SegmentInfo{
			{ID: 1, CollectionID: s.collectionID, NumOfRows: 1000},
			{ID: 2, CollectionID: s.collectionID, NumOfRows: 2000},
		},
		PreAllocatedSegmentIds: &datapb.IDRange{
			Begin: 1000,
			End:   2000,
		},
	}

	task := s.newTask(ctx, req)

	// Test OnEnqueue
	err := task.OnEnqueue(ctx)
	s.NoError(err)

	// Test PreExecute - validates schema, storage config, external source
	err = task.PreExecute(ctx)
	s.NoError(err)
	s.NotNil(task.parsedSpec)
	s.Equal("parquet", task.parsedSpec.Format)
	s.Equal([]string{"id"}, task.columns)

	// Test PostExecute (Execute skipped as it requires CGO FFI calls)
	err = task.PostExecute(ctx)
	s.NoError(err)

	// Test GetSlot
	s.Equal(int64(1), task.GetSlot())
}

func (s *RefreshExternalCollectionTaskSuite) TestPreExecuteResolvesMilvusTableSourceColumnsOnce() {
	ctx := context.Background()
	source := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 103, Name: "source_pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "source_value", DataType: schemapb.DataType_Int64},
	}}
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID, ExternalSource: "s3://bucket/snapshot.json",
		ExternalSpec: `{"format":"milvus-table"}`, TargetRowsPerSegment: 1000,
		StorageConfig: &indexpb.StorageConfig{StorageType: "local"},
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "pk", ExternalField: "source_pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 103, Name: "value", ExternalField: "source_value", DataType: schemapb.DataType_Int64},
		}},
	}
	reads := 0
	read := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).To(
		func(src, spec string, cfg *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (*datapb.SnapshotMetadata, error) {
			reads++
			s.Equal(req.GetExternalSource(), src)
			return &datapb.SnapshotMetadata{Collection: &datapb.CollectionDescription{Schema: source}}, nil
		}).Build()
	defer read.UnPatch()
	task := NewRefreshExternalCollectionTask(ctx, req)
	s.Require().NoError(task.PreExecute(ctx))
	s.Equal([]string{"103", "101", "1"}, task.columns)
	s.Equal(1, reads)
	pk, err := task.getMilvusTableSourcePKField()
	s.Require().NoError(err)
	s.Equal(int64(103), pk.GetFieldID())
	s.Equal(1, reads)
	s.Equal(int64(101), req.GetSchema().GetFields()[0].GetFieldID())
	fragments := []packed.Fragment{{
		FilePath: "source-manifest", RowCount: 3,
		Properties: map[string]string{"opaque": "kept"},
	}}
	fetch := mockey.Mock(packed.FetchFragmentsFromExternalSourceWithRange).Return(fragments, nil).Build()
	defer fetch.UnPatch()
	req.ExploreManifestPath = "explore-manifest"
	bound, err := task.fetchFragmentsFromExternalSource(ctx, nil)
	s.Require().NoError(err)
	s.Require().Len(bound, 1)
	s.JSONEq(`{"1":"1","101":"103","103":"101"}`, bound[0].Properties["milvus_table.field_id_mapping"])
	s.Equal("kept", bound[0].Properties["opaque"])
	s.NotContains(fragments[0].Properties, "milvus_table.field_id_mapping")
	s.Equal(1, reads)
}

func (s *RefreshExternalCollectionTaskSuite) TestPreExecuteClonesSchemaBeforeFillingExternalMetadata() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sourceSchema := &schemapb.CollectionSchema{
		ExternalSource: "s3://bucket/old", ExternalSpec: `{"format":"parquet","version":1}`,
		Fields: []*schemapb.FieldSchema{
			{Name: "id", ExternalField: "id"},
		},
	}
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		TaskID:         s.taskID,
		ExternalSource: "s3://bucket/data/",
		ExternalSpec:   `{"format":"parquet"}`,
		Schema:         sourceSchema,
		StorageConfig: &indexpb.StorageConfig{
			StorageType: "local",
		},
	}

	task := s.newTask(ctx, req)
	err := task.PreExecute(ctx)

	s.NoError(err)
	s.Equal("s3://bucket/old", sourceSchema.GetExternalSource())
	s.Equal(`{"format":"parquet","version":1}`, sourceSchema.GetExternalSpec())
	s.NotSame(sourceSchema, task.req.GetSchema())
	s.Equal(req.GetExternalSource(), task.req.GetSchema().GetExternalSource())
	s.Equal(req.GetExternalSpec(), task.req.GetSchema().GetExternalSpec())
	s.Equal([]string{"id"}, task.columns)
}

func (s *RefreshExternalCollectionTaskSuite) TestPreExecuteFallsBackToConfigWhenTargetRowsPerSegmentMissing() {
	paramtable.Init()
	const targetRowsPerSegmentKey = "dataNode.externalCollection.targetRowsPerSegment"
	paramtable.Get().Save(targetRowsPerSegmentKey, "12345")
	defer paramtable.Get().Reset(targetRowsPerSegmentKey)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		TaskID:         s.taskID,
		ExternalSource: "test_source",
		ExternalSpec:   `{"format":"parquet"}`,
		Schema:         &schemapb.CollectionSchema{},
		StorageConfig:  &indexpb.StorageConfig{StorageType: "local"},
	}

	task := NewRefreshExternalCollectionTask(ctx, req)
	err := task.PreExecute(ctx)
	s.NoError(err)
	s.Equal(int64(12345), req.GetTargetRowsPerSegment())
}

func (s *RefreshExternalCollectionTaskSuite) TestPreExecuteRejectsNegativeTargetRowsPerSegment() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:         s.collectionID,
		TaskID:               s.taskID,
		ExternalSource:       "test_source",
		ExternalSpec:         `{"format":"parquet"}`,
		Schema:               &schemapb.CollectionSchema{},
		StorageConfig:        &indexpb.StorageConfig{StorageType: "local"},
		TargetRowsPerSegment: -1,
	}

	task := NewRefreshExternalCollectionTask(ctx, req)
	err := task.PreExecute(ctx)
	s.Error(err)
	s.Contains(err.Error(), "target rows per segment must be positive")
}

func (s *RefreshExternalCollectionTaskSuite) TestPreExecuteWithNilRequest() {
	ctx, cancel := context.WithCancel(context.Background()) //nolint:gosec // cancel is deferred below
	defer cancel()
	task := &RefreshExternalCollectionTask{
		ctx: ctx,
		req: nil,
	}

	err := task.PreExecute(ctx)
	s.Error(err)
}

func (s *RefreshExternalCollectionTaskSuite) TestSetAndGetState() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID,
		TaskID:       s.taskID,
	}

	task := s.newTask(ctx, req)

	task.SetState(indexpb.JobState_JobStateInProgress, "")
	s.Equal(indexpb.JobState_JobStateInProgress, task.GetState())

	task.SetState(indexpb.JobState_JobStateFailed, "test failure")
	s.Equal(indexpb.JobState_JobStateFailed, task.GetState())
	s.Equal("test failure", task.failReason)
}

func (s *RefreshExternalCollectionTaskSuite) TestReset() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID,
		TaskID:       s.taskID,
	}

	task := NewRefreshExternalCollectionTask(ctx, req)
	task.Reset()

	s.Nil(task.ctx)
	s.Nil(task.req)
	s.Nil(task.tr)
	s.Nil(task.updatedSegments)
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_Empty() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID,
		TaskID:       s.taskID,
	}

	task := s.newTask(ctx, req)
	result, err := task.balanceFragmentsToSegments(context.Background(), []packed.Fragment{})
	s.NoError(err)
	s.Nil(result)
}

// Regression for #49225: zero-row parquet produces fragments whose RowCount
// sums to 0 and previously triggered divide-by-zero panic in
// balanceFragmentsToSegments. Must return error, never panic.
func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_ZeroTotalRowsWithFragments() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID,
		TaskID:       s.taskID,
	}
	task := s.newTask(ctx, req)

	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: 0, FilePath: "s3://bucket/zero.parquet"},
		{FragmentID: 2, RowCount: 0, FilePath: "s3://bucket/zero2.parquet"},
	}
	s.NotPanics(func() {
		result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
		s.Error(err)
		s.Nil(result)
		s.Contains(err.Error(), "zero total rows")
	})
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_SingleFragment() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", ExternalField: "text_col"},
				{FieldID: 101, Name: "vec", ExternalField: "vec_col"},
			},
		},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()

	m2 := mockey.Mock(packed.SampleExternalFieldSizes).
		Return(map[string]int64{"text_col": 64, "vec_col": 512}, nil).Build()
	defer m2.UnPatch()

	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: 500},
	}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal(int64(500), result[0].GetNumOfRows())
	s.Equal(storage.StorageV3, result[0].GetStorageVersion(),
		"external segments should have StorageVersion=V3")

	// Verify fake binlogs
	s.Len(result[0].GetBinlogs(), 1)
	fb := result[0].GetBinlogs()[0]
	s.Equal(int64(0), fb.GetFieldID(), "should use DefaultShortColumnGroupID")
	s.ElementsMatch([]int64{100, 101}, fb.GetChildFields())
	s.Len(fb.GetBinlogs(), 1)
	binlog := fb.GetBinlogs()[0]
	s.Equal(int64(500), binlog.GetEntriesNum())
	// avgBytesPerRow = 64 + 512 = 576, memorySize = 576 * 500 = 288000
	s.Equal(int64(288000), binlog.GetMemorySize())
	s.Equal(int64(288000), binlog.GetLogSize())
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_MultipleFragments() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		TargetRowsPerSegment:   500000,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", ExternalField: "text_col"},
			},
		},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()

	m2 := mockey.Mock(packed.SampleExternalFieldSizes).
		Return(map[string]int64{"text_col": 100}, nil).Build()
	defer m2.UnPatch()

	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: 300000},
		{FragmentID: 2, RowCount: 400000},
		{FragmentID: 3, RowCount: 500000},
		{FragmentID: 4, RowCount: 600000},
		{FragmentID: 5, RowCount: 200000},
	}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.NoError(err)
	s.Len(result, 4)

	// Verify all segments have StorageVersion=V3 and fake binlogs
	for i, seg := range result {
		s.Equal(storage.StorageV3, seg.GetStorageVersion(),
			"segment %d should have StorageVersion=V3", i)
		s.NotEmpty(seg.GetBinlogs(), "segment %d should have fake binlogs", i)
		fb := seg.GetBinlogs()[0]
		s.Equal(int64(0), fb.GetFieldID())
		s.Equal([]int64{100}, fb.GetChildFields())
		// MemorySize = avgBytesPerRow(100) * numRows
		s.Equal(int64(100)*seg.GetNumOfRows(), fb.GetBinlogs()[0].GetMemorySize())
	}

	// Verify total rows are preserved
	var totalRows int64
	for _, seg := range result {
		totalRows += seg.GetNumOfRows()
	}
	s.Equal(int64(2000000), totalRows)

	// Verify segments are reasonably balanced
	if len(result) > 1 {
		minRows, maxRows := result[0].GetNumOfRows(), result[0].GetNumOfRows()
		for _, seg := range result {
			if seg.GetNumOfRows() < minRows {
				minRows = seg.GetNumOfRows()
			}
			if seg.GetNumOfRows() > maxRows {
				maxRows = seg.GetNumOfRows()
			}
		}
		// The difference between max and min should be reasonable
		avgFragmentSize := int64(2000000 / 5)
		s.Less(maxRows-minRows, avgFragmentSize*2)
	}
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_PaimonDataSplitLimitsAndBuckets() {
	paramtable.Init()
	maxSplitsKey := paramtable.Get().DataNodeCfg.ExternalCollectionPaimonMaxDataSplitsPerSegment.Key
	paramtable.Get().Save(maxSplitsKey, "2")
	defer paramtable.Get().Reset(maxSplitsKey)

	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 300},
		TargetRowsPerSegment:   100,
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/table",
		ExternalSpec:           `{"format":"paimon-table"}`,
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", ExternalField: "pk"},
		}},
	}
	task := NewRefreshExternalCollectionTask(context.Background(), req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: externalspec.FormatPaimonTable}

	var mu sync.Mutex
	var packedBins [][]packed.Fragment
	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			mu.Lock()
			packedBins = append(packedBins, append([]packed.Fragment(nil), fragments...))
			mu.Unlock()
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()
	m2 := mockey.Mock(packed.SampleExternalFieldSizes).Return(map[string]int64{"pk": 8}, nil).Build()
	defer m2.UnPatch()

	fragments := make([]packed.Fragment, 0, 6)
	for bucket := 0; bucket < 2; bucket++ {
		for split := 0; split < 3; split++ {
			fragments = append(fragments, packed.Fragment{
				FragmentID: int64(bucket*3 + split),
				FilePath:   fmt.Sprintf("split-%d-%d", bucket, split),
				RowCount:   10,
				Properties: map[string]string{
					// Production fragments carry only the descriptor; routing
					// is derived from it.
					"metadata": fmt.Sprintf(
						`{"version":1,"read_path":"data-split","bucket":%d,"snapshot_id":9,"record_count":10}`,
						bucket),
				},
			})
		}
	}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.NoError(err)
	s.Len(result, 4)
	s.Len(packedBins, 4)
	for _, bin := range packedBins {
		s.LessOrEqual(len(bin), 2)
		if !s.NotEmpty(bin) {
			continue
		}
		_, bucket, err := packed.PaimonRoutingMeta(bin[0].Properties)
		s.NoError(err)
		for _, fragment := range bin {
			_, fragmentBucket, err := packed.PaimonRoutingMeta(fragment.Properties)
			s.NoError(err)
			s.Equal(bucket, fragmentBucket)
		}
	}
}

func (s *RefreshExternalCollectionTaskSuite) TestPreExecuteContextCanceled() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID,
		TaskID:       s.taskID,
	}

	task := s.newTask(ctx, req)
	cancel()

	err := task.PreExecute(ctx)
	s.ErrorIs(err, context.Canceled)
}

func (s *RefreshExternalCollectionTaskSuite) TestExecuteContextCanceled() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID,
		TaskID:       s.taskID,
	}

	task := s.newTask(ctx, req)
	cancel()

	err := task.Execute(ctx)
	s.ErrorIs(err, context.Canceled)
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegmentsContextCanceled() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID,
		TaskID:       s.taskID,
	}

	task := s.newTask(ctx, req)
	cancel()

	result, err := task.balanceFragmentsToSegments(ctx, []packed.Fragment{{FragmentID: 1, RowCount: 10}})
	s.ErrorIs(err, context.Canceled)
	s.Nil(result)
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegments_AllFragmentsExist() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID,
		TaskID:       s.taskID,
		CurrentSegments: []*datapb.SegmentInfo{
			{ID: 1, CollectionID: s.collectionID, NumOfRows: 1000},
			{ID: 2, CollectionID: s.collectionID, NumOfRows: 2000},
		},
	}

	task := s.newTask(ctx, req)

	// Simulate current segment fragments mapping (use FilePath as identifier)
	currentSegmentFragments := packed.SegmentFragments{
		1: []packed.Fragment{{FragmentID: 101, FilePath: "/data/file1.parquet", RowCount: 1000}},
		2: []packed.Fragment{{FragmentID: 102, FilePath: "/data/file2.parquet", RowCount: 2000}},
	}

	// New fragments contain all existing fragments
	newFragments := []packed.Fragment{
		{FragmentID: 101, FilePath: "/data/file1.parquet", RowCount: 1000},
		{FragmentID: 102, FilePath: "/data/file2.parquet", RowCount: 2000},
	}

	result, err := task.organizeSegments(context.Background(), currentSegmentFragments, newFragments)
	s.NoError(err)

	// Both segments should be kept
	s.Len(result, 2)

	// Verify kept/new tracking
	s.ElementsMatch([]int64{1, 2}, task.GetKeptSegmentIDs())
	s.Empty(task.GetUpdatedSegments())
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegments_SameFragmentsMissingFieldPatchesSegment() {
	paramtable.Init()

	ctx := context.Background()
	partitionID := int64(2000)
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		PartitionID:    partitionID,
		TaskID:         s.taskID,
		ExternalSpec:   `{"format":"parquet"}`,
		ExternalSource: "s3://bucket/data/",
		StorageConfig:  &indexpb.StorageConfig{StorageType: "local"},
		Schema: &schemapb.CollectionSchema{
			Version: 4,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", ExternalField: "id"},
				{FieldID: 101, Name: "vec", ExternalField: "vec"},
				{FieldID: 102, Name: "text", ExternalField: "text"},
				{FieldID: 103, Name: "score", ExternalField: "score"},
			},
		},
		CurrentSegments: []*datapb.SegmentInfo{{
			ID:             10,
			CollectionID:   s.collectionID,
			PartitionID:    partitionID,
			NumOfRows:      1000,
			ManifestPath:   `{"base_path":"seg10","ver":1}`,
			StorageVersion: storage.StorageV3,
			SchemaVersion:  3,
			Binlogs: buildFakeBinlogs(10, 1000, 3000, &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "id", ExternalField: "id"},
					{FieldID: 101, Name: "vec", ExternalField: "vec"},
					{FieldID: 102, Name: "text", ExternalField: "text"},
				},
			}, "parquet"),
		}},
	}
	task := s.newTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	task.columns = []string{"id", "vec", "text", "score"}

	manifestColumns := mockey.Mock(packed.ManifestMissingColumns).Return([]string{"score"}, nil).Build()
	defer manifestColumns.UnPatch()

	mockAppend := mockey.Mock(packed.PatchExternalSegmentManifest).
		To(func(ctx context.Context, oldManifestPath string, format string, columns []string, fragments []packed.Fragment, bindings map[string]string, storageConfig *indexpb.StorageConfig) (string, error) {
			s.Equal(`{"base_path":"seg10","ver":1}`, oldManifestPath)
			s.Equal([]string{"score"}, columns)
			return `{"base_path":"seg10","ver":2}`, nil
		}).Build()
	defer mockAppend.UnPatch()

	mockSample := mockey.Mock(packed.SampleExternalFieldSizes).
		To(func(manifestPath string, sampleRows int, collectionID int64, externalSource string, externalSpec string, schema *schemapb.CollectionSchema, storageConfig *indexpb.StorageConfig) (map[string]int64, error) {
			s.Equal(`{"base_path":"seg10","ver":2}`, manifestPath)
			s.Equal(100, sampleRows)
			s.Equal(s.collectionID, collectionID)
			s.Equal("s3://bucket/data/", externalSource)
			s.Equal(`{"format":"parquet"}`, externalSpec)
			s.Equal(req.GetSchema(), schema)
			s.Equal(req.GetStorageConfig(), storageConfig)
			return map[string]int64{"id": 8, "vec": 128, "text": 32, "score": 8}, nil
		}).Build()
	defer mockSample.UnPatch()

	current := packed.SegmentFragments{
		10: []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 1000, RowCount: 1000}},
	}
	next := []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 1000, RowCount: 1000}}

	result, err := task.organizeSegments(ctx, current, next)
	s.NoError(err)
	s.Len(result, 1)
	s.Empty(task.GetKeptSegmentIDs())
	s.Len(task.GetUpdatedSegments(), 1)
	patched := task.GetUpdatedSegments()[0]
	s.Equal(int64(10), patched.GetID())
	s.Equal(`{"base_path":"seg10","ver":2}`, patched.GetManifestPath())
	s.Equal(int32(4), patched.GetSchemaVersion())
	s.ElementsMatch([]int64{100, 101, 102, 103}, patched.GetBinlogs()[0].GetChildFields())

	result, err = task.organizeSegments(ctx, current, next)
	s.NoError(err)
	s.Len(result, 1)
	s.Empty(task.GetKeptSegmentIDs())
	s.Len(task.GetUpdatedSegments(), 1)
	s.Equal(int64(10), task.GetUpdatedSegments()[0].GetID())
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegments_RefreshStructBindings() {
	ctx := context.Background()
	dir := s.T().TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir, BucketName: dir}
	fragments := []packed.Fragment{{FilePath: filepath.Join(dir, "source"), RowCount: 5, EndRow: 5}}
	parent := &schemapb.StructArrayFieldSchema{Name: "items", ExternalField: "source", Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "items[a]", ExternalField: "source[a]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}}
	schema := &schemapb.CollectionSchema{Version: 2, ExternalSpec: `{"format":"parquet"}`, StructArrayFields: []*schemapb.StructArrayFieldSchema{parent}}
	initial, err := packed.CreateSegmentManifestWithBasePathAndExtfs(ctx, filepath.Join(dir, "seg"), "parquet", []string{"source"}, fragments, cfg, packed.ExternalSpecContext{StructBindings: packed.BuildExternalStructBindings(schema)})
	s.Require().NoError(err)
	seg := &datapb.SegmentInfo{
		ID: 10, ManifestPath: initial, SchemaVersion: 1, NumOfRows: 5, StorageVersion: storage.StorageV3,
		Binlogs: buildFakeBinlogs(10, 5, 40, schema, "parquet"),
	}
	parent.Fields = append(parent.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "items[b]", ExternalField: "source[b]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64})
	req := &datapb.RefreshExternalCollectionTaskRequest{Schema: schema, CurrentSegments: []*datapb.SegmentInfo{seg}, StorageConfig: cfg, ExternalSpec: schema.ExternalSpec}
	task := s.newTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	current := packed.SegmentFragments{seg.ID: fragments}

	samplingErr := merr.WrapErrDataIntegrityMsg("source has no child b")
	failure := mockey.Mock(packed.SampleExternalFieldSizes).Return(nil, samplingErr).Build()
	_, err = task.organizeSegments(ctx, current, fragments)
	failure.UnPatch()
	s.Require().ErrorIs(err, samplingErr)
	s.Empty(task.GetUpdatedSegments())
	s.Equal(initial, seg.GetManifestPath())
	s.Equal(int32(1), seg.GetSchemaVersion())

	sample := mockey.Mock(packed.SampleExternalFieldSizes).Return(map[string]int64{"source[a]": 8, "source[b]": 16}, nil).Build()
	defer sample.UnPatch()
	_, err = task.organizeSegments(ctx, current, fragments)
	s.Require().NoError(err)
	s.Require().Len(task.GetUpdatedSegments(), 1)
	updated := task.GetUpdatedSegments()[0]
	_, version, err := packed.UnmarshalManifestPath(updated.GetManifestPath())
	s.Require().NoError(err)
	s.EqualValues(2, version, "failed sampling must leave the next revision available")
	s.Equal(schema.GetVersion(), updated.GetSchemaVersion())
	s.ElementsMatch([]int64{101, 102}, updated.GetBinlogs()[0].GetChildFields())
	s.Equal(int64(120), updated.GetBinlogs()[0].GetBinlogs()[0].GetMemorySize())

	// Recovery discards fake binlogs. The persisted bindings still suffice.
	updated.Binlogs = nil
	req.CurrentSegments = []*datapb.SegmentInfo{updated}
	_, err = task.organizeSegments(ctx, current, fragments)
	s.Require().NoError(err)
	s.Empty(task.GetUpdatedSegments())
	s.Equal([]int64{10}, task.GetKeptSegmentIDs())
	s.Equal(1, sample.Times())
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegments_PatchedSegmentCountsFunctionOutputMemory() {
	paramtable.Init()

	ctx := context.Background()
	partitionID := int64(2000)
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		PartitionID:    partitionID,
		TaskID:         s.taskID,
		ExternalSpec:   `{"format":"parquet"}`,
		ExternalSource: "s3://bucket/data/",
		StorageConfig:  &indexpb.StorageConfig{StorageType: "local"},
		Schema: &schemapb.CollectionSchema{
			Version: 4,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "id"},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text"},
				{FieldID: 102, Name: "score", DataType: schemapb.DataType_Double, ExternalField: "score"},
				{
					FieldID:          103,
					Name:             "embedding",
					DataType:         schemapb.DataType_FloatVector,
					IsFunctionOutput: true,
					TypeParams:       []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
				},
			},
		},
		CurrentSegments: []*datapb.SegmentInfo{{
			ID:             10,
			CollectionID:   s.collectionID,
			PartitionID:    partitionID,
			NumOfRows:      100,
			ManifestPath:   `{"base_path":"seg10","ver":1}`,
			StorageVersion: storage.StorageV3,
			SchemaVersion:  3,
			Binlogs: buildFakeBinlogs(10, 100, 4800, &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "id"},
					{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text"},
					{
						FieldID:          103,
						Name:             "embedding",
						DataType:         schemapb.DataType_FloatVector,
						IsFunctionOutput: true,
						TypeParams:       []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
					},
				},
			}, "parquet"),
		}},
	}
	task := s.newTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	task.columns = []string{"id", "text", "score"}

	manifestColumns := mockey.Mock(packed.ManifestMissingColumns).Return([]string{"score"}, nil).Build()
	defer manifestColumns.UnPatch()

	mockAppend := mockey.Mock(packed.PatchExternalSegmentManifest).
		To(func(ctx context.Context, oldManifestPath string, format string, columns []string, fragments []packed.Fragment, bindings map[string]string, storageConfig *indexpb.StorageConfig) (string, error) {
			s.Equal(`{"base_path":"seg10","ver":1}`, oldManifestPath)
			s.Equal([]string{"score"}, columns)
			return `{"base_path":"seg10","ver":2}`, nil
		}).Build()
	defer mockAppend.UnPatch()

	mockSample := mockey.Mock(packed.SampleExternalFieldSizes).
		Return(map[string]int64{"id": 8, "text": 32, "score": 8}, nil).Build()
	defer mockSample.UnPatch()

	current := packed.SegmentFragments{
		10: []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 100, RowCount: 100}},
	}
	next := []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 100, RowCount: 100}}

	result, err := task.organizeSegments(ctx, current, next)
	s.NoError(err)
	s.Len(result, 1)
	patched := task.GetUpdatedSegments()[0]
	s.ElementsMatch([]int64{100, 101, 102, 103}, patched.GetBinlogs()[0].GetChildFields())
	s.Equal(int64((8+32+8+16)*100), patched.GetBinlogs()[0].GetBinlogs()[0].GetMemorySize())
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegments_SameFragmentsAllFieldsCoveredKeepsSegment() {
	ctx := context.Background()
	partitionID := int64(2000)
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:  s.collectionID,
		PartitionID:   partitionID,
		TaskID:        s.taskID,
		ExternalSpec:  `{"format":"parquet"}`,
		StorageConfig: &indexpb.StorageConfig{StorageType: "local"},
		Schema: &schemapb.CollectionSchema{
			Version: 4,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", ExternalField: "id"},
				{FieldID: 101, Name: "vec", ExternalField: "vec"},
			},
		},
		CurrentSegments: []*datapb.SegmentInfo{{
			ID:             10,
			CollectionID:   s.collectionID,
			PartitionID:    partitionID,
			NumOfRows:      100,
			ManifestPath:   `{"base_path":"seg10","ver":1}`,
			StorageVersion: storage.StorageV3,
			SchemaVersion:  4,
			Binlogs: buildFakeBinlogs(10, 100, 3000, &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "id", ExternalField: "id"},
					{FieldID: 101, Name: "vec", ExternalField: "vec"},
				},
			}, "parquet"),
		}},
	}
	task := s.newTask(ctx, req)
	current := packed.SegmentFragments{
		10: []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 100, RowCount: 100}},
	}
	next := []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 100, RowCount: 100}}

	result, err := task.organizeSegments(ctx, current, next)
	s.NoError(err)
	s.Len(result, 1)
	s.ElementsMatch([]int64{10}, task.GetKeptSegmentIDs())
	s.Empty(task.GetUpdatedSegments())
}

func (s *RefreshExternalCollectionTaskSuite) TestRebuildSegmentFakeBinlogs() {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.QueryNodeCfg.ExternalCollectionSampleRows.Key, "100")
	defer pt.Reset(pt.QueryNodeCfg.ExternalCollectionSampleRows.Key)
	readErr := merr.WrapErrServiceUnavailableMsg("sample unavailable")
	outputErr := merr.WrapErrFunctionFailedMsg("output size unavailable")
	for _, tc := range []struct {
		name         string
		rows         int64
		sampleErr    error
		outputErr    error
		emptySample  bool
		cancelBefore bool
		cancelSample bool
		wantErr      string
	}{
		{name: "sample capped by segment rows", rows: 10},
		{name: "sample capped by configuration", rows: 200},
		{name: "sample error", rows: 10, sampleErr: readErr},
		{name: "empty sample", rows: 10, emptySample: true, wantErr: "non-positive average size"},
		{name: "output sizing error", rows: 10, outputErr: outputErr},
		{name: "zero memory size", wantErr: "non-positive memory size"},
		{name: "canceled before sampling", rows: 10, cancelBefore: true},
		{name: "canceled during sampling", rows: 10, cancelSample: true},
	} {
		s.Run(tc.name, func() {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			schema := &schemapb.CollectionSchema{Version: 9, Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", ExternalField: "pk", DataType: schemapb.DataType_Int64},
				{
					FieldID: 101, Name: "vector", IsFunctionOutput: true, DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
				},
			}}
			task := s.newTask(ctx, &datapb.RefreshExternalCollectionTaskRequest{Schema: schema})
			task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
			seg := &datapb.SegmentInfo{
				ID: 10, CollectionID: 1000, PartitionID: 2000, NumOfRows: tc.rows,
				ManifestPath: "old", SchemaVersion: 3,
				TextStatsLogs: map[int64]*datapb.TextIndexStats{100: {Version: 2}},
				JsonKeyStats:  map[int64]*datapb.JsonKeyStats{100: {Version: 3}},
			}
			var gotManifest string
			var gotRows int
			sample := mockey.Mock(packed.SampleExternalFieldSizes).
				To(func(manifest string, rows int, _ int64, _, _ string, _ *schemapb.CollectionSchema, _ *indexpb.StorageConfig) (map[string]int64, error) {
					gotManifest, gotRows = manifest, rows
					if tc.cancelSample {
						cancel()
					}
					if tc.emptySample {
						return nil, nil
					}
					return map[string]int64{"pk": 8}, tc.sampleErr
				}).Build()
			defer sample.UnPatch()
			if tc.outputErr != nil {
				estimate := mockey.Mock(estimateFunctionOutputBytesPerRow).Return(int64(0), tc.outputErr).Build()
				defer estimate.UnPatch()
			}
			appendColumns := mockey.Mock(packed.PatchExternalSegmentManifest).Return("", nil).Build()
			defer appendColumns.UnPatch()
			if tc.cancelBefore {
				cancel()
			}

			updated, err := task.rebuildSegmentFakeBinlogs(ctx, seg, "final")
			s.Zero(appendColumns.Times(), "metadata recovery must never change physical columns")
			s.Equal("old", seg.GetManifestPath())
			s.Equal(int32(3), seg.GetSchemaVersion())
			s.Empty(seg.GetBinlogs())
			if tc.cancelBefore || tc.cancelSample {
				s.ErrorIs(err, context.Canceled)
			} else if tc.sampleErr != nil {
				s.ErrorIs(err, tc.sampleErr)
			} else if tc.outputErr != nil {
				s.ErrorIs(err, tc.outputErr)
			} else if tc.wantErr != "" {
				s.ErrorContains(err, tc.wantErr)
			} else {
				s.Require().NoError(err)
				s.Require().NotNil(updated)
				s.Equal(seg.GetID(), updated.GetID())
				s.Equal(seg.GetNumOfRows(), updated.GetNumOfRows())
				s.Equal("final", updated.GetManifestPath())
				s.Equal(int32(9), updated.GetSchemaVersion())
				s.Equal(storage.StorageV3, updated.GetStorageVersion())
				s.Equal(seg.GetTextStatsLogs(), updated.GetTextStatsLogs())
				s.Equal(seg.GetJsonKeyStats(), updated.GetJsonKeyStats())
				s.Require().Len(updated.GetBinlogs(), 1)
				binlog := updated.GetBinlogs()[0]
				s.Equal([]int64{100, 101}, binlog.GetChildFields())
				s.Require().Len(binlog.GetBinlogs(), 1)
				s.Equal(tc.rows, binlog.GetBinlogs()[0].GetEntriesNum())
				s.Equal(int64(24)*tc.rows, binlog.GetBinlogs()[0].GetMemorySize(), "include 16 Function-output bytes per row")
			}
			if err != nil {
				s.Nil(updated)
			}
			if tc.cancelBefore {
				s.Zero(sample.Times())
			} else {
				s.Equal(1, sample.Times())
				s.Equal("final", gotManifest)
				s.Equal(int(min(tc.rows, 100)), gotRows)
			}
		})
	}
}

func (s *RefreshExternalCollectionTaskSuite) TestMissingExternalColumnsManifestFallback() {
	readErr := merr.WrapErrServiceUnavailableMsg("manifest temporarily unavailable")
	for _, tc := range []struct {
		name        string
		spec        string
		schemaSpec  string
		noSchema    bool
		binlogs     []*datapb.FieldBinlog
		noManifest  bool
		missing     []string
		readErr     error
		want        []string
		wantColumns string
	}{
		{name: "nil schema", noSchema: true},
		{name: "ChildFields fast path", binlogs: []*datapb.FieldBinlog{{ChildFields: []int64{100, 101}}}},
		{name: "field binlog fast path", binlogs: []*datapb.FieldBinlog{{FieldID: 100}, {FieldID: 101}}},
		{name: "no manifest retains missing names", noManifest: true, want: []string{"doc", "price"}},
		{name: "parquet after restart", spec: `{"format":"parquet"}`, wantColumns: "doc,price"},
		{name: "milvus-table after restart", spec: `{"format":"milvus-table"}`, wantColumns: "100,101"},
		{name: "milvus-table schema spec", schemaSpec: `{"format":"milvus-table"}`, wantColumns: "100,101"},
		{
			name: "only unadvertised columns are read", spec: `{"format":"milvus-table"}`,
			binlogs: []*datapb.FieldBinlog{{ChildFields: []int64{100}}}, wantColumns: "101",
		},
		{name: "only truly missing parquet column returned", missing: []string{"price"}, want: []string{"price"}, wantColumns: "doc,price"},
		{
			name: "milvus-table retains physical IDs", spec: `{"format":"milvus-table"}`,
			missing: []string{"101"}, want: []string{"101"}, wantColumns: "100,101",
		},
		{name: "read error is preserved", readErr: readErr, wantColumns: "doc,price"},
		{name: "cancellation is preserved", readErr: context.Canceled, wantColumns: "doc,price"},
	} {
		s.Run(tc.name, func() {
			schema := &schemapb.CollectionSchema{
				ExternalSpec: tc.schemaSpec,
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "text", ExternalField: "doc"},
					{FieldID: 101, Name: "amount", ExternalField: "price"},
					{FieldID: 102, Name: "output", IsFunctionOutput: true},
				},
			}
			if tc.noSchema {
				schema = nil
			}
			cfg := &indexpb.StorageConfig{StorageType: "local"}
			task := s.newTask(context.Background(), &datapb.RefreshExternalCollectionTaskRequest{
				Schema: schema, ExternalSpec: tc.spec, StorageConfig: cfg,
			})
			seg := &datapb.SegmentInfo{ID: 10, ManifestPath: "pinned-manifest", Binlogs: tc.binlogs}
			if tc.noManifest {
				seg.ManifestPath = ""
			}
			var gotPath, gotColumns string
			var gotConfig *indexpb.StorageConfig
			read := mockey.Mock(packed.ManifestMissingColumns).
				To(func(path string, config *indexpb.StorageConfig, columns []string) ([]string, error) {
					// Capture scalars, not reflection-based assertions on stack-backed slices.
					gotPath, gotColumns, gotConfig = path, strings.Join(columns, ","), config
					return tc.missing, tc.readErr
				}).Build()
			defer read.UnPatch()

			missing, err := task.missingExternalColumns(context.Background(), seg)
			if tc.readErr != nil {
				s.ErrorIs(err, tc.readErr)
				s.ErrorContains(err, "check external columns for segment 10")
			} else {
				s.NoError(err)
			}
			s.Equal(tc.want, missing.missingPhysicalColumns)
			s.Equal(tc.wantColumns, gotColumns)
			if tc.wantColumns == "" {
				s.Zero(read.Times())
			} else {
				s.Equal(1, read.Times(), "one manifest read for all unadvertised columns")
				s.Equal(seg.GetManifestPath(), gotPath)
				s.Same(cfg, gotConfig)
			}
		})
	}
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegments_FragmentRemoved() {
	s.T().Skip("Skip test that requires CGO FFI calls for manifest creation")
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegments_PartialFragmentRemoved() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID,
		TaskID:       s.taskID,
		CurrentSegments: []*datapb.SegmentInfo{
			{ID: 1, CollectionID: s.collectionID, NumOfRows: 1000},
			{ID: 2, CollectionID: s.collectionID, NumOfRows: 2000},
			{ID: 3, CollectionID: s.collectionID, NumOfRows: 1500},
		},
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
	}

	task := s.newTask(ctx, req)

	// S1 has file1, S2 has file2, S3 has file3
	currentSegmentFragments := packed.SegmentFragments{
		1: []packed.Fragment{{FragmentID: 101, FilePath: "/data/file1.parquet", RowCount: 1000}},
		2: []packed.Fragment{{FragmentID: 102, FilePath: "/data/file2.parquet", RowCount: 2000}},
		3: []packed.Fragment{{FragmentID: 103, FilePath: "/data/file3.parquet", RowCount: 1500}},
	}

	// New fragments: file1 and file3 still exist, file2 removed
	newFragments := []packed.Fragment{
		{FragmentID: 201, FilePath: "/data/file1.parquet", RowCount: 1000},
		{FragmentID: 203, FilePath: "/data/file3.parquet", RowCount: 1500},
	}

	result, err := task.organizeSegments(context.Background(), currentSegmentFragments, newFragments)
	s.NoError(err)

	// S1 and S3 should be kept, S2 should be invalidated
	// No new segments because there are no orphan fragments (all new fragments match kept segments)
	s.Len(result, 2)
	s.ElementsMatch([]int64{1, 3}, task.GetKeptSegmentIDs())
	s.Empty(task.GetUpdatedSegments(), "No orphan fragments to create new segments from")
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegments_NewFragmentsUseBalance() {
	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID,
		TaskID:       s.taskID,
		CurrentSegments: []*datapb.SegmentInfo{
			{ID: 1, CollectionID: s.collectionID, NumOfRows: 1000},
		},
	}
	task := s.newTask(ctx, req)

	currentSegmentFragments := packed.SegmentFragments{
		1: []packed.Fragment{{FragmentID: 101, FilePath: "/data/file1.parquet", StartRow: 0, EndRow: 1000, RowCount: 1000}},
	}
	newFragments := []packed.Fragment{
		{FragmentID: 201, FilePath: "/data/file1.parquet", StartRow: 0, EndRow: 1000, RowCount: 1000},
		{FragmentID: 202, FilePath: "/data/file2.parquet", StartRow: 0, EndRow: 500, RowCount: 500},
	}
	created := []*datapb.SegmentInfo{{ID: 2, CollectionID: s.collectionID, NumOfRows: 500}}

	var gotOrphans []packed.Fragment
	mockBalance := mockey.Mock(mockey.GetMethod(task, "balanceFragmentsToSegments")).
		To(func(ctx context.Context, fragments []packed.Fragment) ([]*datapb.SegmentInfo, error) {
			gotOrphans = fragments
			return created, nil
		}).Build()
	defer mockBalance.UnPatch()

	result, err := task.organizeSegments(ctx, currentSegmentFragments, newFragments)
	s.NoError(err)
	s.ElementsMatch([]int64{1}, task.GetKeptSegmentIDs())
	s.Equal(created, task.GetUpdatedSegments())
	s.Equal([]*datapb.SegmentInfo{req.GetCurrentSegments()[0], created[0]}, result)
	s.Require().Len(gotOrphans, 1)
	s.Equal("/data/file2.parquet", gotOrphans[0].FilePath)
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegments_RewritesSegmentMissingFunctionOutputs() {
	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:  s.collectionID,
		TaskID:        s.taskID,
		StorageConfig: &indexpb.StorageConfig{RootPath: "files", StorageType: "local"},
		CurrentSegments: []*datapb.SegmentInfo{
			{
				ID:           1,
				CollectionID: s.collectionID,
				NumOfRows:    1000,
				ManifestPath: packed.MarshalManifestPath("files/insert_log/1000/2000/1", 1),
				Binlogs: []*datapb.FieldBinlog{
					{ChildFields: []int64{100}},
				},
			},
		},
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
				{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			},
			Functions: []*schemapb.FunctionSchema{
				{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
			},
		},
	}
	task := s.newTask(ctx, req)

	currentSegmentFragments := packed.SegmentFragments{
		1: []packed.Fragment{{FragmentID: 101, FilePath: "/data/file1.parquet", StartRow: 0, EndRow: 1000, RowCount: 1000}},
	}
	newFragments := []packed.Fragment{
		{FragmentID: 201, FilePath: "/data/file1.parquet", StartRow: 0, EndRow: 1000, RowCount: 1000},
	}
	created := []*datapb.SegmentInfo{{ID: 2, CollectionID: s.collectionID, NumOfRows: 1000}}

	var checkedColumns []string
	mockHasColumns := mockey.Mock(packed.ManifestHasColumns).
		To(func(manifestPath string, storageConfig *indexpb.StorageConfig, columns []string) (bool, error) {
			checkedColumns = columns
			return false, nil
		}).Build()
	defer mockHasColumns.UnPatch()

	var gotOrphans []packed.Fragment
	mockBalance := mockey.Mock(mockey.GetMethod(task, "balanceFragmentsToSegments")).
		To(func(ctx context.Context, fragments []packed.Fragment) ([]*datapb.SegmentInfo, error) {
			gotOrphans = fragments
			return created, nil
		}).Build()
	defer mockBalance.UnPatch()

	result, err := task.organizeSegments(ctx, currentSegmentFragments, newFragments)
	s.NoError(err)
	s.Empty(task.GetKeptSegmentIDs())
	s.Equal(created, task.GetUpdatedSegments())
	s.Equal(created, result)
	s.Equal([]string{"101"}, checkedColumns)
	s.Require().Len(gotOrphans, 1)
	s.Equal("/data/file1.parquet", gotOrphans[0].FilePath)
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegments_KeepsSegmentWithFunctionOutputs() {
	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:  s.collectionID,
		TaskID:        s.taskID,
		StorageConfig: &indexpb.StorageConfig{RootPath: "files", StorageType: "local"},
		CurrentSegments: []*datapb.SegmentInfo{
			{
				ID:           1,
				CollectionID: s.collectionID,
				NumOfRows:    1000,
				ManifestPath: packed.MarshalManifestPath("files/insert_log/1000/2000/1", 1),
				Binlogs: []*datapb.FieldBinlog{
					{ChildFields: []int64{100}},
				},
			},
		},
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
				{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			},
			Functions: []*schemapb.FunctionSchema{
				{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
			},
		},
	}
	task := s.newTask(ctx, req)

	currentSegmentFragments := packed.SegmentFragments{
		1: []packed.Fragment{{FragmentID: 101, FilePath: "/data/file1.parquet", StartRow: 0, EndRow: 1000, RowCount: 1000}},
	}
	newFragments := []packed.Fragment{
		{FragmentID: 201, FilePath: "/data/file1.parquet", StartRow: 0, EndRow: 1000, RowCount: 1000},
	}

	var checkedColumns []string
	mockHasColumns := mockey.Mock(packed.ManifestHasColumns).
		To(func(manifestPath string, storageConfig *indexpb.StorageConfig, columns []string) (bool, error) {
			checkedColumns = columns
			return true, nil
		}).Build()
	defer mockHasColumns.UnPatch()

	var gotOrphans []packed.Fragment
	mockBalance := mockey.Mock(mockey.GetMethod(task, "balanceFragmentsToSegments")).
		To(func(ctx context.Context, fragments []packed.Fragment) ([]*datapb.SegmentInfo, error) {
			gotOrphans = fragments
			return nil, nil
		}).Build()
	defer mockBalance.UnPatch()

	result, err := task.organizeSegments(ctx, currentSegmentFragments, newFragments)
	s.NoError(err)
	s.ElementsMatch([]int64{1}, task.GetKeptSegmentIDs())
	s.Empty(task.GetUpdatedSegments())
	s.Equal([]*datapb.SegmentInfo{req.GetCurrentSegments()[0]}, result)
	s.Equal([]string{"101"}, checkedColumns)
	s.Empty(gotOrphans)
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegments_FunctionOutputColumnCheckError() {
	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:  s.collectionID,
		TaskID:        s.taskID,
		StorageConfig: &indexpb.StorageConfig{RootPath: "files", StorageType: "local"},
		CurrentSegments: []*datapb.SegmentInfo{
			{ID: 1, CollectionID: s.collectionID, NumOfRows: 1000, ManifestPath: packed.MarshalManifestPath("files/insert_log/1000/2000/1", 1)},
		},
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
				{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			},
			Functions: []*schemapb.FunctionSchema{
				{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
			},
		},
	}
	task := s.newTask(ctx, req)

	currentSegmentFragments := packed.SegmentFragments{
		1: []packed.Fragment{{FragmentID: 101, FilePath: "/data/file1.parquet", StartRow: 0, EndRow: 1000, RowCount: 1000}},
	}
	newFragments := []packed.Fragment{
		{FragmentID: 201, FilePath: "/data/file1.parquet", StartRow: 0, EndRow: 1000, RowCount: 1000},
	}

	mockHasColumns := mockey.Mock(packed.ManifestHasColumns).
		Return(false, fmt.Errorf("manifest read failed")).Build()
	defer mockHasColumns.UnPatch()

	result, err := task.organizeSegments(ctx, currentSegmentFragments, newFragments)
	s.Error(err)
	s.Nil(result)
	s.Contains(err.Error(), "check function output columns for segment 1")
	s.Contains(err.Error(), "manifest read failed")
}

func (s *RefreshExternalCollectionTaskSuite) TestFunctionOutputColumnNamesUseFunctionSchema() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
			{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
		},
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{101}, OutputFieldNames: []string{"sparse"}},
		},
	}

	columns, err := functionOutputColumnNames(schema)
	s.NoError(err)
	s.Equal([]string{"101"}, columns)
}

func (s *RefreshExternalCollectionTaskSuite) TestFunctionOutputFieldsUseFunctionSchema() {
	schema := &schemapb.CollectionSchema{
		Name: "test_schema",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
			{
				FieldID:    101,
				Name:       "embedding",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
			},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Type:             schemapb.FunctionType_TextEmbedding,
				InputFieldIds:    []int64{100},
				OutputFieldNames: []string{"embedding"},
			},
		},
	}

	outputFields, outputSchema, err := buildOutputSchema(schema)
	s.NoError(err)
	s.Require().Len(outputFields, 1)
	s.Equal(int64(101), outputFields[0].GetFieldID())
	s.Equal("test_schema", outputSchema.GetName())
	s.Equal(outputFields, outputSchema.GetFields())

	bytes, err := estimateFunctionOutputBytesPerRow(schema)
	s.NoError(err)
	s.Equal(int64(16), bytes)

	_, executionSchema, _, err := buildFunctionExecutionSchema(schema)
	s.NoError(err)
	s.Equal([]int64{100, 101}, []int64{
		executionSchema.GetFields()[0].GetFieldID(),
		executionSchema.GetFields()[1].GetFieldID(),
	})
}

func (s *RefreshExternalCollectionTaskSuite) TestFunctionOutputFieldsRejectMissingFunctionOutputs() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
		},
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_TextEmbedding, OutputFieldIds: []int64{101}},
		},
	}

	_, err := functionOutputColumnNames(schema)
	s.Error(err)
	s.Contains(err.Error(), "function output field id 101 not found in schema")

	schema.GetFunctions()[0].OutputFieldIds = nil
	schema.GetFunctions()[0].OutputFieldNames = []string{"embedding"}
	_, err = functionOutputColumnNames(schema)
	s.Error(err)
	s.Contains(err.Error(), "function output field embedding not found in schema")
}

func (s *RefreshExternalCollectionTaskSuite) TestFunctionOutputFieldsBranches() {
	outputFields, err := functionOutputFields(nil)
	s.NoError(err)
	s.Nil(outputFields)

	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 0, Name: "zero", DataType: schemapb.DataType_VarChar, IsFunctionOutput: true},
			{FieldID: 101, Name: "direct", DataType: schemapb.DataType_VarChar, IsFunctionOutput: true},
			{FieldID: 102, Name: "named", DataType: schemapb.DataType_SparseFloatVector},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				OutputFieldIds:   []int64{0, 102},
				OutputFieldNames: []string{"", "named"},
			},
		},
	}

	outputFields, err = functionOutputFields(schema)
	s.NoError(err)
	s.Equal([]int64{101, 102}, []int64{
		outputFields[0].GetFieldID(),
		outputFields[1].GetFieldID(),
	})
}

func (s *RefreshExternalCollectionTaskSuite) TestBuildFunctionExecutionSchemaBranches() {
	_, _, _, err := buildFunctionExecutionSchema(nil)
	s.Error(err)
	s.Contains(err.Error(), "collection schema is nil")

	_, _, err = buildOutputSchema(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		},
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{101}},
		},
	})
	s.Error(err)
	s.Contains(err.Error(), "function output field id 101 not found")

	_, _, _, err = buildFunctionExecutionSchema(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{999}, OutputFieldIds: []int64{101}},
		},
	})
	s.Error(err)
	s.Contains(err.Error(), "function input field id 999 not found in schema")

	_, _, _, err = buildFunctionExecutionSchema(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		},
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
		},
	})
	s.Error(err)
	s.Contains(err.Error(), "function output field id 101 not found")

	_, _, _, err = buildFunctionExecutionSchema(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
		},
	})
	s.Error(err)
	s.Contains(err.Error(), "no source input columns")

	_, _, _, err = buildFunctionExecutionSchema(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		},
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{100}},
		},
	})
	s.Error(err)
	s.Contains(err.Error(), "no source input columns")

	inputSchema, executionSchema, requiredFields, err := buildFunctionExecutionSchema(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
			{FieldID: 100, Name: "text_dup", DataType: schemapb.DataType_VarChar},
			{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
		},
	})
	s.NoError(err)
	s.Require().NotNil(inputSchema)
	s.Require().NotNil(executionSchema)
	s.True(requiredFields.Contain(int64(100)))
	s.Len(executionSchema.GetFields(), 2)
}

func (s *RefreshExternalCollectionTaskSuite) TestSegmentHasFunctionOutputColumnsBranches() {
	task := s.newTask(context.Background(), &datapb.RefreshExternalCollectionTaskRequest{})

	hasColumns, err := task.segmentHasFunctionOutputColumns(&datapb.SegmentInfo{}, nil)
	s.NoError(err)
	s.True(hasColumns)

	hasColumns, err = task.segmentHasFunctionOutputColumns(&datapb.SegmentInfo{}, []string{"101"})
	s.NoError(err)
	s.False(hasColumns)

	// Verify routing through call counts without inspecting slice arguments in
	// a reflection-based mock callback, which crashed under CI's race checks.
	mock := mockey.Mock(packed.ManifestHasColumns).Return(false, nil).Build()
	hasColumns, err = task.segmentHasFunctionOutputColumns(&datapb.SegmentInfo{
		ManifestPath: "manifest",
		Binlogs: []*datapb.FieldBinlog{
			{ChildFields: []int64{100, 101}},
		},
	}, []string{"101"})
	s.NoError(err)
	s.True(hasColumns)
	s.Zero(mock.Times(), "advertised Function outputs must not require a manifest read")
	hasColumns, err = task.segmentHasFunctionOutputColumns(&datapb.SegmentInfo{
		ManifestPath: "manifest",
	}, []string{"101"})
	s.NoError(err)
	s.False(hasColumns)
	s.Equal(1, mock.Times())
	mock.UnPatch()

	mock = mockey.Mock(packed.ManifestHasColumns).Return(true, nil).Build()
	hasColumns, err = task.segmentHasFunctionOutputColumns(&datapb.SegmentInfo{
		ManifestPath: "manifest",
	}, []string{"101"})
	s.NoError(err)
	s.True(hasColumns)
	mock.UnPatch()

	mock = mockey.Mock(packed.ManifestHasColumns).Return(false, fmt.Errorf("manifest read failed")).Build()
	_, err = task.segmentHasFunctionOutputColumns(&datapb.SegmentInfo{
		ID:           10,
		ManifestPath: "manifest",
	}, []string{"101"})
	s.Error(err)
	s.ErrorContains(err, "check function output columns for segment 10")
	mock.UnPatch()

	hasColumns, err = task.segmentHasFunctionOutputColumns(&datapb.SegmentInfo{
		Binlogs: []*datapb.FieldBinlog{
			{ChildFields: []int64{100, 101}},
		},
	}, []string{"101"})
	s.NoError(err)
	s.True(hasColumns)
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegmentsFunctionOutputColumnError() {
	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID,
		TaskID:       s.taskID,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
			},
			Functions: []*schemapb.FunctionSchema{
				{Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{101}},
			},
		},
	}
	task := s.newTask(ctx, req)

	result, err := task.organizeSegments(ctx, nil, nil)
	s.Error(err)
	s.Nil(result)
	s.Contains(err.Error(), "resolve function output columns")

	_, err = estimateFunctionOutputBytesPerRow(req.GetSchema())
	s.Error(err)
	s.Contains(err.Error(), "function output field id 101 not found")
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegmentsBalanceError() {
	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID,
		TaskID:       s.taskID,
	}
	task := s.newTask(ctx, req)
	mockBalance := mockey.Mock(mockey.GetMethod(task, "balanceFragmentsToSegments")).
		Return(nil, fmt.Errorf("balance failed")).Build()
	defer mockBalance.UnPatch()

	result, err := task.organizeSegments(ctx, nil, []packed.Fragment{{FragmentID: 1, FilePath: "/data/file.parquet", RowCount: 100}})
	s.Error(err)
	s.Nil(result)
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegmentsContextCanceledDuringLoops() {
	testCases := []struct {
		name                    string
		cancelAt                int
		currentSegments         []*datapb.SegmentInfo
		currentSegmentFragments packed.SegmentFragments
		newFragments            []packed.Fragment
	}{
		{
			name:            "current segment loop",
			cancelAt:        2,
			currentSegments: []*datapb.SegmentInfo{{ID: 1, CollectionID: s.collectionID, NumOfRows: 100}},
			currentSegmentFragments: packed.SegmentFragments{
				1: []packed.Fragment{{FragmentID: 1, FilePath: "/data/file1.parquet", RowCount: 100}},
			},
			newFragments: []packed.Fragment{{FragmentID: 1, FilePath: "/data/file1.parquet", RowCount: 100}},
		},
		{
			name:            "kept fragment loop",
			cancelAt:        3,
			currentSegments: []*datapb.SegmentInfo{{ID: 1, CollectionID: s.collectionID, NumOfRows: 100}},
			currentSegmentFragments: packed.SegmentFragments{
				1: []packed.Fragment{{FragmentID: 1, FilePath: "/data/file1.parquet", RowCount: 100}},
			},
			newFragments: []packed.Fragment{{FragmentID: 1, FilePath: "/data/file1.parquet", RowCount: 100}},
		},
		{
			name:         "new fragment loop",
			cancelAt:     2,
			newFragments: []packed.Fragment{{FragmentID: 1, FilePath: "/data/file1.parquet", RowCount: 100}},
		},
	}

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			req := &datapb.RefreshExternalCollectionTaskRequest{
				CollectionID:    s.collectionID,
				TaskID:          s.taskID,
				CurrentSegments: tc.currentSegments,
			}
			task := s.newTask(ctx, req)

			var calls int
			mockEnsure := mockey.Mock(ensureContext).To(func(ctx context.Context) error {
				calls++
				if calls == tc.cancelAt {
					return context.Canceled
				}
				return nil
			}).Build()
			defer mockEnsure.UnPatch()

			result, err := task.organizeSegments(ctx, tc.currentSegmentFragments, tc.newFragments)
			s.ErrorIs(err, context.Canceled)
			s.Nil(result)
		})
	}
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegments_NewFragmentsAdded() {
	s.T().Skip("Skip test that requires CGO FFI calls for manifest creation")
}

func (s *RefreshExternalCollectionTaskSuite) TestSplitFileToFragments_SmallFile() {
	// File smaller than limit - should return single fragment
	fragments := packed.SplitFileToFragments("/data/small.parquet", 500000, packed.DefaultFragmentRowLimit, nil, packed.NewFragmentIDGenerator(0))

	s.Len(fragments, 1)
	s.Equal(int64(0), fragments[0].FragmentID)
	s.Equal("/data/small.parquet", fragments[0].FilePath)
	s.Equal(int64(0), fragments[0].StartRow)
	s.Equal(int64(500000), fragments[0].EndRow)
	s.Equal(int64(500000), fragments[0].RowCount)
}

func (s *RefreshExternalCollectionTaskSuite) TestSplitFileToFragments_ExactLimit() {
	// File exactly at limit - should return single fragment
	fragments := packed.SplitFileToFragments("/data/exact.parquet", packed.DefaultFragmentRowLimit, packed.DefaultFragmentRowLimit, nil, packed.NewFragmentIDGenerator(0))

	s.Len(fragments, 1)
	s.Equal(int64(0), fragments[0].FragmentID)
	s.Equal(int64(0), fragments[0].StartRow)
	s.Equal(int64(packed.DefaultFragmentRowLimit), fragments[0].EndRow)
	s.Equal(int64(packed.DefaultFragmentRowLimit), fragments[0].RowCount)
}

func (s *RefreshExternalCollectionTaskSuite) TestSplitFileToFragments_LargeFile() {
	// File with 2.5 million rows - should split into 3 fragments
	totalRows := int64(2500000)
	fragments := packed.SplitFileToFragments("/data/large.parquet", totalRows, packed.DefaultFragmentRowLimit, nil, packed.NewFragmentIDGenerator(0))

	s.Len(fragments, 3)

	// First fragment: 0-1000000
	s.Equal(int64(0), fragments[0].FragmentID)
	s.Equal("/data/large.parquet", fragments[0].FilePath)
	s.Equal(int64(0), fragments[0].StartRow)
	s.Equal(int64(1000000), fragments[0].EndRow)
	s.Equal(int64(1000000), fragments[0].RowCount)

	// Second fragment: 1000000-2000000
	s.Equal(int64(1), fragments[1].FragmentID)
	s.Equal("/data/large.parquet", fragments[1].FilePath)
	s.Equal(int64(1000000), fragments[1].StartRow)
	s.Equal(int64(2000000), fragments[1].EndRow)
	s.Equal(int64(1000000), fragments[1].RowCount)

	// Third fragment: 2000000-2500000
	s.Equal(int64(2), fragments[2].FragmentID)
	s.Equal("/data/large.parquet", fragments[2].FilePath)
	s.Equal(int64(2000000), fragments[2].StartRow)
	s.Equal(int64(2500000), fragments[2].EndRow)
	s.Equal(int64(500000), fragments[2].RowCount)
}

func (s *RefreshExternalCollectionTaskSuite) TestSplitFileToFragments_BaseFragmentID() {
	// Test with non-zero base fragment ID
	fragments := packed.SplitFileToFragments("/data/test.parquet", 2500000, packed.DefaultFragmentRowLimit, nil, packed.NewFragmentIDGenerator(100))

	s.Len(fragments, 3)
	s.Equal(int64(100), fragments[0].FragmentID)
	s.Equal(int64(101), fragments[1].FragmentID)
	s.Equal(int64(102), fragments[2].FragmentID)
}

func (s *RefreshExternalCollectionTaskSuite) TestSplitFileToFragments_ZeroRows() {
	// Empty file - should return single fragment with zero rows
	fragments := packed.SplitFileToFragments("/data/empty.parquet", 0, packed.DefaultFragmentRowLimit, nil, packed.NewFragmentIDGenerator(0))

	s.Len(fragments, 1)
	s.Equal(int64(0), fragments[0].RowCount)
}

func (s *RefreshExternalCollectionTaskSuite) TestSplitFileToFragments_TenMillionRows() {
	// 10 million rows - should split into 10 fragments
	totalRows := int64(10000000)
	fragments := packed.SplitFileToFragments("/data/huge.parquet", totalRows, packed.DefaultFragmentRowLimit, nil, packed.NewFragmentIDGenerator(0))

	s.Len(fragments, 10)

	// Verify total rows across all fragments
	var totalFragmentRows int64
	for _, f := range fragments {
		totalFragmentRows += f.RowCount
	}
	s.Equal(totalRows, totalFragmentRows)

	// Verify fragment IDs are sequential
	for i, f := range fragments {
		s.Equal(int64(i), f.FragmentID)
	}

	// Verify ranges are continuous
	for i := 1; i < len(fragments); i++ {
		s.Equal(fragments[i-1].EndRow, fragments[i].StartRow)
	}
}

func (s *RefreshExternalCollectionTaskSuite) TestCreateManifestForSegment() {
	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:  s.collectionID,
		PartitionID:   2000,
		StorageConfig: &indexpb.StorageConfig{RootPath: "files", StorageType: "local"},
	}
	task := s.newTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	task.columns = []string{"col1"}

	var gotBasePath string
	var gotStorageConfig *indexpb.StorageConfig
	var gotExtfs packed.ExternalSpecContext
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
			gotBasePath = basePath
			gotStorageConfig = storageConfig
			gotExtfs = extfs
			return "manifest-path", nil
		}).Build()
	defer mockCreate.UnPatch()

	manifestPath, err := task.createManifestForSegment(ctx, 3000, []packed.Fragment{{FragmentID: 1}})
	s.NoError(err)
	s.Equal("manifest-path", manifestPath)
	s.Equal("files/insert_log/1000/2000/3000", gotBasePath)
	s.Same(req.GetStorageConfig(), gotStorageConfig)
	s.Equal(s.collectionID, gotExtfs.CollectionID)
	s.Empty(gotExtfs.Source)
	s.Empty(gotExtfs.Spec)
}

func (s *RefreshExternalCollectionTaskSuite) TestCreateManifestWithFunctionsUsesInsertLogBasePath() {
	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		ClusterID:     "in01-test",
		CollectionID:  s.collectionID,
		PartitionID:   2000,
		StorageConfig: &indexpb.StorageConfig{RootPath: "files", StorageType: "local"},
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
				{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name:           "bm25",
					Type:           schemapb.FunctionType_BM25,
					InputFieldIds:  []int64{100},
					OutputFieldIds: []int64{101},
				},
			},
		},
	}
	task := NewRefreshExternalCollectionTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	var gotBasePath string
	var gotClusterID string
	var gotStorageConfig *indexpb.StorageConfig
	mockExec := mockey.Mock(ExecuteFunctionsForSegment).
		To(func(
			ctx context.Context,
			schema *schemapb.CollectionSchema,
			fragments []packed.Fragment,
			format string,
			storageConfig *indexpb.StorageConfig,
			collectionID int64,
			segmentID int64,
			basePath string,
			clusterID string,
		) (string, error) {
			gotBasePath = basePath
			gotClusterID = clusterID
			gotStorageConfig = storageConfig
			return "manifest-path", nil
		}).Build()
	defer mockExec.UnPatch()

	manifestPath, err := task.createManifestWithFunctions(ctx, 3000, []packed.Fragment{{FragmentID: 1}})
	s.NoError(err)
	s.Equal("manifest-path", manifestPath)
	s.Equal("files/insert_log/1000/2000/3000", gotBasePath)
	s.Equal("in01-test", gotClusterID)
	s.Same(req.GetStorageConfig(), gotStorageConfig)
}

func (s *RefreshExternalCollectionTaskSuite) TestExecuteFunctionsForSegmentUsesProvidedBasePath() {
	ctx := context.Background()
	storageConfig := &indexpb.StorageConfig{RootPath: "files", StorageType: "local"}
	schema := &schemapb.CollectionSchema{
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   `{"format":"parquet"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
		},
	}
	fragments := []packed.Fragment{{FragmentID: 1, FilePath: "s3://bucket/path/file.parquet"}}

	var gotBasePath string
	var gotColumns []string
	var gotFragments []packed.Fragment
	var gotStorageConfig *indexpb.StorageConfig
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
			gotBasePath = basePath
			gotColumns = columns
			gotFragments = fragments
			gotStorageConfig = storageConfig
			return "", fmt.Errorf("mock create manifest")
		}).Build()
	defer mockCreate.UnPatch()

	manifestPath, err := ExecuteFunctionsForSegment(
		ctx,
		schema,
		fragments,
		"parquet",
		storageConfig,
		s.collectionID,
		3000,
		"files/insert_log/1000/2000/3000",
		"cluster",
	)
	s.Error(err)
	s.Contains(err.Error(), "create input manifest")
	s.Empty(manifestPath)
	s.Equal("files/insert_log/1000/2000/3000", gotBasePath)
	s.Equal([]string{"text_col"}, gotColumns)
	s.Equal(fragments, gotFragments)
	s.Same(storageConfig, gotStorageConfig)
}

func (s *RefreshExternalCollectionTaskSuite) TestExecuteFunctionsForSegmentRequiresFunctionOutputs() {
	ctx := context.Background()
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
		},
	}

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
			return packed.MarshalManifestPath(basePath, 42), nil
		}).Build()
	defer mockCreate.UnPatch()

	manifestPath, err := ExecuteFunctionsForSegment(
		ctx,
		schema,
		[]packed.Fragment{{FragmentID: 1}},
		"parquet",
		&indexpb.StorageConfig{RootPath: "files", StorageType: "local"},
		s.collectionID,
		3000,
		"files/insert_log/1000/2000/3000",
		"cluster",
	)
	s.Error(err)
	s.Contains(err.Error(), "no function output fields")
	s.Empty(manifestPath)
}

func (s *RefreshExternalCollectionTaskSuite) TestFunctionExecutorSchemaHelpers() {
	schema := &schemapb.CollectionSchema{
		Name:           "test_schema",
		ExternalSource: "s3://bucket/path",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
			{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec_col", TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}}},
			{FieldID: 103, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64},
		},
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
		},
	}

	inputSchema, executionSchema, requiredFields, err := buildFunctionExecutionSchema(schema)
	s.NoError(err)
	s.True(requiredFields.Contain(int64(100)))
	s.Require().Len(inputSchema.GetFields(), 1)
	s.Equal("text", inputSchema.GetFields()[0].GetName())
	s.Require().Len(executionSchema.GetFields(), 2)
	s.Equal([]int64{100, 101}, []int64{
		executionSchema.GetFields()[0].GetFieldID(),
		executionSchema.GetFields()[1].GetFieldID(),
	})

	outputFields, outputSchema, err := buildOutputSchema(schema)
	s.NoError(err)
	s.Require().Len(outputFields, 1)
	s.Equal(int64(101), outputFields[0].GetFieldID())
	s.Equal("test_schema", outputSchema.GetName())
	s.Equal(outputFields, outputSchema.GetFields())

	_, _, _, err = buildFunctionExecutionSchema(&schemapb.CollectionSchema{
		ExternalSource: "s3://bucket/path",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
			{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
		},
	})
	s.Error(err)
	s.Contains(err.Error(), "has no external_field")
}

func (s *RefreshExternalCollectionTaskSuite) TestBM25Accumulators() {
	schema := &schemapb.CollectionSchema{
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{101, 102}},
			{Type: schemapb.FunctionType_TextEmbedding, OutputFieldIds: []int64{103}},
		},
	}

	acc := newBM25Accumulators(schema)
	s.Require().Len(acc, 2)
	s.NotNil(acc[101])
	s.NotNil(acc[102])
	s.Nil(acc[103])

	err := accumulateBM25Stats(&storage.InsertData{Data: map[int64]storage.FieldData{}}, map[int64]*storage.BM25Stats{
		101: storage.NewBM25Stats(),
	})
	s.Error(err)
	s.Contains(err.Error(), "missing from batch")

	err = accumulateBM25Stats(&storage.InsertData{Data: map[int64]storage.FieldData{
		101: &storage.StringFieldData{Data: []string{"wrong"}},
	}}, map[int64]*storage.BM25Stats{101: storage.NewBM25Stats()})
	s.Error(err)
	s.Contains(err.Error(), "wrong type")

	stats := storage.NewBM25Stats()
	err = accumulateBM25Stats(&storage.InsertData{Data: map[int64]storage.FieldData{
		101: &storage.SparseFloatVectorFieldData{
			SparseFloatArray: schemapb.SparseFloatArray{
				Contents: [][]byte{
					typeutil.CreateSparseFloatRow([]uint32{1, 2}, []float32{3, 4}),
					typeutil.CreateSparseFloatRow([]uint32{2}, []float32{5}),
				},
			},
		},
	}}, map[int64]*storage.BM25Stats{101: stats})
	s.NoError(err)
	s.Equal(int64(2), stats.NumRow())
}

func (s *RefreshExternalCollectionTaskSuite) TestFinalizeBM25Stats() {
	ctx := context.Background()
	storageConfig := &indexpb.StorageConfig{RootPath: "files", StorageType: "local"}
	manifestPath := packed.MarshalManifestPath("files/insert_log/1000/2000/3000", 42)

	gotManifest, err := finalizeBM25Stats(ctx, nil, storageConfig, manifestPath)
	s.NoError(err)
	s.Equal(manifestPath, gotManifest)

	gotManifest, err = finalizeBM25Stats(ctx, map[int64]*storage.BM25Stats{
		101: storage.NewBM25Stats(),
	}, storageConfig, "bad manifest")
	s.Error(err)
	s.Empty(gotManifest)

	stats := storage.NewBM25Stats()
	stats.Append(map[uint32]float32{1: 2})
	var gotFilePath string
	var gotEntries []packed.StatEntry
	mockWrite := mockey.Mock(packed.WriteFile).
		To(func(storageConfig *indexpb.StorageConfig, filePath string, data []byte) error {
			gotFilePath = filePath
			s.NotEmpty(data)
			return nil
		}).Build()
	defer mockWrite.UnPatch()
	mockCommit := mockey.Mock(packed.CommitManifestUpdates).
		To(func(baseManifest string, storageConfig *indexpb.StorageConfig, updates *packed.ManifestUpdates) (string, error) {
			s.Equal(manifestPath, baseManifest)
			gotEntries = updates.Stats
			return "updated-manifest", nil
		}).Build()
	defer mockCommit.UnPatch()

	gotManifest, err = finalizeBM25Stats(ctx, map[int64]*storage.BM25Stats{101: stats}, storageConfig, manifestPath)
	s.NoError(err)
	s.Equal("updated-manifest", gotManifest)
	s.Equal("files/insert_log/1000/2000/3000/_stats/bm25.101/0", gotFilePath)
	s.Require().Len(gotEntries, 1)
	s.Equal("bm25.101", gotEntries[0].Key)
}

func (s *RefreshExternalCollectionTaskSuite) TestFinalizeBM25StatsErrors() {
	ctx := context.Background()
	storageConfig := &indexpb.StorageConfig{RootPath: "files", StorageType: "local"}
	manifestPath := packed.MarshalManifestPath("files/insert_log/1000/2000/3000", 42)
	stats := storage.NewBM25Stats()
	stats.Append(map[uint32]float32{1: 2})

	mockSerialize := mockey.Mock(mockey.GetMethod(stats, "Serialize")).Return(nil, fmt.Errorf("serialize failed")).Build()
	gotManifest, err := finalizeBM25Stats(ctx, map[int64]*storage.BM25Stats{101: stats}, storageConfig, manifestPath)
	s.Error(err)
	s.Empty(gotManifest)
	mockSerialize.UnPatch()

	mockWrite := mockey.Mock(packed.WriteFile).Return(fmt.Errorf("write failed")).Build()
	gotManifest, err = finalizeBM25Stats(ctx, map[int64]*storage.BM25Stats{101: stats}, storageConfig, manifestPath)
	s.Error(err)
	s.Empty(gotManifest)
	mockWrite.UnPatch()

	mockWrite = mockey.Mock(packed.WriteFile).Return(nil).Build()
	defer mockWrite.UnPatch()
	mockCommit := mockey.Mock(packed.CommitManifestUpdates).Return("", fmt.Errorf("commit failed")).Build()
	defer mockCommit.UnPatch()
	gotManifest, err = finalizeBM25Stats(ctx, map[int64]*storage.BM25Stats{101: stats}, storageConfig, manifestPath)
	s.Error(err)
	s.Empty(gotManifest)
}

func (s *RefreshExternalCollectionTaskSuite) TestWriteOutputBatch() {
	outputSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
		},
	}
	outputArrow, err := storage.ConvertToArrowSchema(outputSchema, true)
	s.NoError(err)

	writer := &packed.FFIPackedWriter{}
	var wroteRows int64
	mockWrite := mockey.Mock(mockey.GetMethod(writer, "WriteRecordBatch")).
		To(func(recordBatch arrow.Record) error {
			wroteRows = recordBatch.NumRows()
			return nil
		}).Build()
	defer mockWrite.UnPatch()

	err = writeOutputBatch(&storage.InsertData{Data: map[int64]storage.FieldData{
		101: &storage.SparseFloatVectorFieldData{
			SparseFloatArray: schemapb.SparseFloatArray{
				Contents: [][]byte{typeutil.CreateSparseFloatRow([]uint32{1}, []float32{2})},
			},
		},
	}}, outputSchema, outputArrow, writer)
	s.NoError(err)
	s.Equal(int64(1), wroteRows)

	err = writeOutputBatch(&storage.InsertData{Data: map[int64]storage.FieldData{}}, outputSchema, outputArrow, writer)
	s.Error(err)
}

func (s *RefreshExternalCollectionTaskSuite) TestOpenInputReader() {
	schema := &schemapb.CollectionSchema{
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   `{"format":"parquet"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
			{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec_col", TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}}},
		},
	}
	storageConfig := &indexpb.StorageConfig{RootPath: "files", StorageType: "local"}
	mockEncryption := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(false).Build()
	defer mockEncryption.UnPatch()

	var gotColumns []string
	var gotExt packed.ExternalReaderContext
	var gotSchema *arrow.Schema
	mockReader := mockey.Mock(packed.NewFFIPackedReader).
		To(func(
			manifestPath string,
			schema *arrow.Schema,
			neededColumns []string,
			bufferSize int64,
			storageConfig *indexpb.StorageConfig,
			storagePluginContext *indexcgopb.StoragePluginContext,
			ext packed.ExternalReaderContext,
		) (*packed.FFIPackedReader, error) {
			gotColumns = neededColumns
			gotSchema = schema
			gotExt = ext
			return &packed.FFIPackedReader{}, nil
		}).Build()

	inputSchema, _, _, err := buildFunctionExecutionSchema(&schemapb.CollectionSchema{
		ExternalSource: schema.GetExternalSource(),
		ExternalSpec:   schema.GetExternalSpec(),
		Fields:         schema.GetFields(),
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
		},
	})
	s.NoError(err)
	reader, err := openInputReader(context.Background(), schema, "manifest", inputSchema, storageConfig, s.collectionID)
	s.NoError(err)
	s.NotNil(reader)
	s.Equal([]string{"text_col"}, gotColumns)
	s.Require().NotNil(gotSchema)
	s.Equal(1, gotSchema.NumFields())
	s.Equal("text_col", gotSchema.Field(0).Name)
	s.Equal(arrow.BinaryTypes.String, gotSchema.Field(0).Type)
	s.Equal(s.collectionID, gotExt.CollectionID)
	s.Equal("s3://bucket/path", gotExt.Source)
	s.Equal(`{"format":"parquet"}`, gotExt.Spec)
	mockReader.UnPatch()

	mockReader = mockey.Mock(packed.NewFFIPackedReader).Return(nil, fmt.Errorf("open failed")).Build()
	defer mockReader.UnPatch()
	reader, err = openInputReader(context.Background(), schema, "manifest", inputSchema, storageConfig, s.collectionID)
	s.Error(err)
	s.Nil(reader)
	s.Contains(err.Error(), "open input manifest")

	reader, err = openInputReader(context.Background(), &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "bad", DataType: schemapb.DataType_None}},
	}, "manifest", &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "bad", DataType: schemapb.DataType_None}},
	}, storageConfig, s.collectionID)
	s.Error(err)
	s.Nil(reader)
	s.Contains(err.Error(), "open input manifest")
}

func (s *RefreshExternalCollectionTaskSuite) TestStreamBatchesSuccess() {
	schema := &schemapb.CollectionSchema{DbName: "db"}
	writer := &packed.FFIPackedWriter{}
	executionSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		},
	}
	reader := &fakeRecordReader{
		records: []storage.Record{s.makeStringStorageRecord(100, "text_col", []string{"hello"})},
	}
	mockRun := mockey.Mock(embedding.RunAll).
		To(func(ctx context.Context, schema *schemapb.CollectionSchema, data *storage.InsertData, opts embedding.RunOptions) error {
			s.Equal("cluster", opts.ClusterID)
			s.Equal("db", opts.DBName)
			s.Equal(1, data.GetRowNum())
			return nil
		}).Build()
	defer mockRun.UnPatch()
	mockAcc := mockey.Mock(accumulateBM25Stats).Return(nil).Build()
	defer mockAcc.UnPatch()
	mockWrite := mockey.Mock(writeOutputBatch).Return(nil).Build()
	defer mockWrite.UnPatch()

	rows, err := streamBatches(context.Background(), schema, executionSchema, nil, nil,
		typeutil.NewSet[int64](100), reader, writer, nil, "cluster")
	s.NoError(err)
	s.Equal(int64(1), rows)
}

func (s *RefreshExternalCollectionTaskSuite) TestStreamBatchesErrors() {
	schema := &schemapb.CollectionSchema{}
	executionSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		},
	}
	writer := &packed.FFIPackedWriter{}
	requiredFields := typeutil.NewSet[int64](100)

	reader := &fakeRecordReader{errs: []error{fmt.Errorf("read failed")}}
	rows, err := streamBatches(context.Background(), schema, executionSchema, nil, nil,
		requiredFields, reader, writer, nil, "cluster")
	s.Error(err)
	s.Equal(int64(0), rows)

	reader = &fakeRecordReader{
		records: []storage.Record{s.makeStringStorageRecord(999, "wrong_col", []string{"hello"})},
	}
	rows, err = streamBatches(context.Background(), schema, executionSchema, nil, nil,
		requiredFields, reader, writer, nil, "cluster")
	s.Error(err)
	s.Equal(int64(0), rows)

	reader = &fakeRecordReader{}
	rows, err = streamBatches(context.Background(), schema, executionSchema, nil, nil,
		requiredFields, reader, writer, nil, "cluster")
	s.NoError(err)
	s.Equal(int64(0), rows)

	reader = &fakeRecordReader{records: []storage.Record{nil}}
	rows, err = streamBatches(context.Background(), schema, executionSchema, nil, nil,
		requiredFields, reader, writer, nil, "cluster")
	s.NoError(err)
	s.Equal(int64(0), rows)
}

func (s *RefreshExternalCollectionTaskSuite) TestStreamBatchesProcessingErrors() {
	schema := &schemapb.CollectionSchema{DbName: "db"}
	writer := &packed.FFIPackedWriter{}
	executionSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		},
	}
	requiredFields := typeutil.NewSet[int64](100)

	s.T().Run("empty batch", func(t *testing.T) {
		reader := &fakeRecordReader{
			records: []storage.Record{s.makeStringStorageRecord(100, "text_col", nil)},
		}
		rows, err := streamBatches(context.Background(), schema, executionSchema, nil, nil,
			requiredFields, reader, writer, nil, "cluster")
		s.NoError(err)
		s.Equal(int64(0), rows)
	})

	s.T().Run("function error", func(t *testing.T) {
		reader := &fakeRecordReader{
			records: []storage.Record{s.makeStringStorageRecord(100, "text_col", []string{"hello"})},
		}
		mockRun := mockey.Mock(embedding.RunAll).Return(fmt.Errorf("run failed")).Build()
		defer mockRun.UnPatch()
		rows, err := streamBatches(context.Background(), schema, executionSchema, nil, nil,
			requiredFields, reader, writer, nil, "cluster")
		s.Error(err)
		s.Equal(int64(0), rows)
	})

	s.T().Run("bm25 stats error", func(t *testing.T) {
		reader := &fakeRecordReader{
			records: []storage.Record{s.makeStringStorageRecord(100, "text_col", []string{"hello"})},
		}
		mockRun := mockey.Mock(embedding.RunAll).Return(nil).Build()
		defer mockRun.UnPatch()
		mockAcc := mockey.Mock(accumulateBM25Stats).Return(fmt.Errorf("stats failed")).Build()
		defer mockAcc.UnPatch()
		rows, err := streamBatches(context.Background(), schema, executionSchema, nil, nil,
			requiredFields, reader, writer, nil, "cluster")
		s.Error(err)
		s.Equal(int64(0), rows)
	})

	s.T().Run("write error", func(t *testing.T) {
		reader := &fakeRecordReader{
			records: []storage.Record{s.makeStringStorageRecord(100, "text_col", []string{"hello"})},
		}
		mockRun := mockey.Mock(embedding.RunAll).Return(nil).Build()
		defer mockRun.UnPatch()
		mockAcc := mockey.Mock(accumulateBM25Stats).Return(nil).Build()
		defer mockAcc.UnPatch()
		mockWrite := mockey.Mock(writeOutputBatch).Return(fmt.Errorf("write failed")).Build()
		defer mockWrite.UnPatch()
		rows, err := streamBatches(context.Background(), schema, executionSchema, nil, nil,
			requiredFields, reader, writer, nil, "cluster")
		s.Error(err)
		s.Equal(int64(0), rows)
	})
}

func (s *RefreshExternalCollectionTaskSuite) TestExecuteFunctionsForSegmentSuccess() {
	ctx := context.Background()
	storageConfig := &indexpb.StorageConfig{RootPath: "files", StorageType: "local"}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
			{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec_col", TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}}},
		},
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
		},
	}
	reader := &fakeRecordReader{}
	writer := &packed.FFIPackedWriter{}
	basePath := "files/insert_log/1000/2000/3000"

	var sourceColumns []string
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
			sourceColumns = columns
			return packed.MarshalManifestPath(basePath, 42), nil
		}).Build()
	defer mockCreate.UnPatch()
	var gotInputSchema *schemapb.CollectionSchema
	mockOpen := mockey.Mock(openInputReader).
		To(func(
			ctx context.Context,
			schema *schemapb.CollectionSchema,
			manifestPath string,
			inputSchema *schemapb.CollectionSchema,
			storageConfig *indexpb.StorageConfig,
			collectionID int64,
		) (storage.RecordReader, error) {
			gotInputSchema = inputSchema
			return reader, nil
		}).Build()
	defer mockOpen.UnPatch()
	mockNewWriter := mockey.Mock(packed.NewFFIPackedWriter).
		To(func(
			basePath string,
			schema *arrow.Schema,
			columnGroups []storagecommon.ColumnGroup,
			storageConfig *indexpb.StorageConfig,
			storagePluginContext *indexcgopb.StoragePluginContext,
			extraProperties ...map[string]string,
		) (*packed.FFIPackedWriter, error) {
			s.Require().NotNil(schema)
			s.Equal("101", schema.Field(0).Name)
			s.Require().Len(columnGroups, 1)
			s.Equal([]int{0}, columnGroups[0].Columns)
			return writer, nil
		}).Build()
	defer mockNewWriter.UnPatch()
	mockStream := mockey.Mock(streamBatches).Return(int64(7), nil).Build()
	defer mockStream.UnPatch()
	output := new(packed.ColumnGroups)
	mockClose := mockey.Mock(mockey.GetMethod(writer, "Close")).Return(output, nil).Build()
	defer mockClose.UnPatch()
	mockAppend := mockey.Mock(appendBM25Stats).Return(nil).Build()
	defer mockAppend.UnPatch()
	mockCommit := mockey.Mock(packed.CommitManifestUpdates).
		To(func(baseManifest string, storageConfig *indexpb.StorageConfig, updates *packed.ManifestUpdates) (string, error) {
			s.Equal(packed.MarshalManifestPath(basePath, 42), baseManifest)
			s.Same(output, updates.NewFiles)
			return "final-manifest", nil
		}).Build()
	defer mockCommit.UnPatch()

	manifestPath, err := ExecuteFunctionsForSegment(
		ctx,
		schema,
		[]packed.Fragment{{FragmentID: 1}},
		"parquet",
		storageConfig,
		s.collectionID,
		3000,
		basePath,
		"cluster",
	)
	s.NoError(err)
	s.Equal("final-manifest", manifestPath)
	s.Equal([]string{"text_col", "vec_col"}, sourceColumns)
	s.Require().NotNil(gotInputSchema)
	s.Require().Len(gotInputSchema.GetFields(), 1)
	s.Equal(int64(100), gotInputSchema.GetFields()[0].GetFieldID())
}

func (s *RefreshExternalCollectionTaskSuite) TestExecuteFunctionsForSegmentErrorPaths() {
	ctx := context.Background()
	storageConfig := &indexpb.StorageConfig{RootPath: "files", StorageType: "local"}
	basePath := "files/insert_log/1000/2000/3000"
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
			{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
		},
	}

	s.T().Run("parse input manifest", func(t *testing.T) {
		mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).Return("bad manifest", nil).Build()
		defer mockCreate.UnPatch()
		manifestPath, err := ExecuteFunctionsForSegment(ctx, schema, nil, "parquet", storageConfig, s.collectionID, 3000, basePath, "cluster")
		s.Error(err)
		s.Empty(manifestPath)
	})

	s.T().Run("output schema conversion", func(t *testing.T) {
		badSchema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "bad", DataType: schemapb.DataType_None, IsFunctionOutput: true},
			},
		}
		mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).Return(packed.MarshalManifestPath(basePath, 42), nil).Build()
		defer mockCreate.UnPatch()
		manifestPath, err := ExecuteFunctionsForSegment(ctx, badSchema, nil, "parquet", storageConfig, s.collectionID, 3000, basePath, "cluster")
		s.Error(err)
		s.Empty(manifestPath)
	})

	s.T().Run("execution schema", func(t *testing.T) {
		badSchema := &schemapb.CollectionSchema{
			ExternalSource: "s3://bucket/path",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			},
			Functions: []*schemapb.FunctionSchema{
				{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
			},
		}
		mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).Return(packed.MarshalManifestPath(basePath, 42), nil).Build()
		defer mockCreate.UnPatch()
		manifestPath, err := ExecuteFunctionsForSegment(ctx, badSchema, nil, "parquet", storageConfig, s.collectionID, 3000, basePath, "cluster")
		s.Error(err)
		s.Empty(manifestPath)
		s.Contains(err.Error(), "has no external_field")
	})

	s.T().Run("open reader", func(t *testing.T) {
		mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).Return(packed.MarshalManifestPath(basePath, 42), nil).Build()
		defer mockCreate.UnPatch()
		mockOpen := mockey.Mock(openInputReader).Return(nil, fmt.Errorf("open failed")).Build()
		defer mockOpen.UnPatch()
		manifestPath, err := ExecuteFunctionsForSegment(ctx, schema, nil, "parquet", storageConfig, s.collectionID, 3000, basePath, "cluster")
		s.Error(err)
		s.Empty(manifestPath)
	})

	s.T().Run("new writer", func(t *testing.T) {
		reader := &fakeRecordReader{}
		mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).Return(packed.MarshalManifestPath(basePath, 42), nil).Build()
		defer mockCreate.UnPatch()
		mockOpen := mockey.Mock(openInputReader).Return(reader, nil).Build()
		defer mockOpen.UnPatch()
		mockWriter := mockey.Mock(packed.NewFFIPackedWriter).Return(nil, fmt.Errorf("writer failed")).Build()
		defer mockWriter.UnPatch()
		manifestPath, err := ExecuteFunctionsForSegment(ctx, schema, nil, "parquet", storageConfig, s.collectionID, 3000, basePath, "cluster")
		s.Error(err)
		s.Empty(manifestPath)
	})

	s.T().Run("stream", func(t *testing.T) {
		reader := &fakeRecordReader{}
		writer := &packed.FFIPackedWriter{}
		mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).Return(packed.MarshalManifestPath(basePath, 42), nil).Build()
		defer mockCreate.UnPatch()
		mockOpen := mockey.Mock(openInputReader).Return(reader, nil).Build()
		defer mockOpen.UnPatch()
		mockWriter := mockey.Mock(packed.NewFFIPackedWriter).Return(writer, nil).Build()
		defer mockWriter.UnPatch()
		mockStream := mockey.Mock(streamBatches).Return(int64(0), fmt.Errorf("stream failed")).Build()
		defer mockStream.UnPatch()
		manifestPath, err := ExecuteFunctionsForSegment(ctx, schema, nil, "parquet", storageConfig, s.collectionID, 3000, basePath, "cluster")
		s.Error(err)
		s.Empty(manifestPath)
	})

	s.T().Run("close writer", func(t *testing.T) {
		reader := &fakeRecordReader{}
		writer := &packed.FFIPackedWriter{}
		mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).Return(packed.MarshalManifestPath(basePath, 42), nil).Build()
		defer mockCreate.UnPatch()
		mockOpen := mockey.Mock(openInputReader).Return(reader, nil).Build()
		defer mockOpen.UnPatch()
		mockWriter := mockey.Mock(packed.NewFFIPackedWriter).Return(writer, nil).Build()
		defer mockWriter.UnPatch()
		mockStream := mockey.Mock(streamBatches).Return(int64(1), nil).Build()
		defer mockStream.UnPatch()
		mockClose := mockey.Mock(mockey.GetMethod(writer, "Close")).Return(nil, fmt.Errorf("close failed")).Build()
		defer mockClose.UnPatch()
		manifestPath, err := ExecuteFunctionsForSegment(ctx, schema, nil, "parquet", storageConfig, s.collectionID, 3000, basePath, "cluster")
		s.Error(err)
		s.Empty(manifestPath)
	})

	s.T().Run("finalize stats", func(t *testing.T) {
		reader := &fakeRecordReader{}
		writer := &packed.FFIPackedWriter{}
		mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).Return(packed.MarshalManifestPath(basePath, 42), nil).Build()
		defer mockCreate.UnPatch()
		mockOpen := mockey.Mock(openInputReader).Return(reader, nil).Build()
		defer mockOpen.UnPatch()
		mockWriter := mockey.Mock(packed.NewFFIPackedWriter).Return(writer, nil).Build()
		defer mockWriter.UnPatch()
		mockStream := mockey.Mock(streamBatches).Return(int64(1), nil).Build()
		defer mockStream.UnPatch()
		mockClose := mockey.Mock(mockey.GetMethod(writer, "Close")).Return(new(packed.ColumnGroups), nil).Build()
		defer mockClose.UnPatch()
		mockAppend := mockey.Mock(appendBM25Stats).Return(fmt.Errorf("finalize failed")).Build()
		defer mockAppend.UnPatch()
		manifestPath, err := ExecuteFunctionsForSegment(ctx, schema, nil, "parquet", storageConfig, s.collectionID, 3000, basePath, "cluster")
		s.Error(err)
		s.Empty(manifestPath)
	})
}

func (s *RefreshExternalCollectionTaskSuite) TestTaskAccessorsAndCloneHelpers() {
	var nilCtx context.Context
	s.NoError(ensureContext(nilCtx))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.Error(ensureContext(ctx))

	taskCtx := context.Background()
	task := s.newTask(taskCtx, &datapb.RefreshExternalCollectionTaskRequest{TaskID: 10})
	task.updatedSegments = []*datapb.SegmentInfo{{ID: 100}}
	s.Equal(taskCtx, task.Ctx())
	s.Equal(task.updatedSegments, task.GetUpdatedSegments())

	segments := []*datapb.SegmentInfo{{ID: 1}, nil, {ID: 2}}
	cloned := cloneSegments(segments)
	s.Require().Len(cloned, 3)
	s.Equal(int64(1), cloned[0].GetID())
	s.Nil(cloned[1])
	s.NotSame(segments[0], cloned[0])
	cloned[0].ID = 10
	s.Equal(int64(1), segments[0].GetID())

	info := &TaskInfo{
		State:           indexpb.JobState_JobStateInProgress,
		CollID:          1000,
		KeptSegments:    []int64{1, 2},
		UpdatedSegments: []*datapb.SegmentInfo{{ID: 3}},
	}
	infoClone := info.Clone()
	s.Equal(info.KeptSegments, infoClone.KeptSegments)
	s.Equal(info.UpdatedSegments[0].GetID(), infoClone.UpdatedSegments[0].GetID())
	infoClone.KeptSegments[0] = 100
	infoClone.UpdatedSegments[0].ID = 300
	s.Equal(int64(1), info.KeptSegments[0])
	s.Equal(int64(3), info.UpdatedSegments[0].GetID())
}

func (s *RefreshExternalCollectionTaskSuite) TestExecuteWithMockedSteps() {
	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 3000, End: 4000},
		CurrentSegments:        []*datapb.SegmentInfo{{ID: 1}},
		ExploreManifestPath:    "manifest",
		StorageConfig:          &indexpb.StorageConfig{RootPath: "files", StorageType: "local"},
		Schema:                 &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar}}},
		ExternalSource:         "s3://bucket/path",
		ExternalSpec:           `{"format":"parquet"}`,
		NumSegmentsExpected:    1,
		FileIndexBegin:         0,
		FileIndexEnd:           1,
	}
	task := s.newTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	task.columns = []string{"text"}
	fragments := []packed.Fragment{{FragmentID: 1, FilePath: "file", StartRow: 0, EndRow: 10, RowCount: 10}}
	segmentFragments := packed.SegmentFragments{1: fragments}
	updated := []*datapb.SegmentInfo{{ID: 1}}

	mockFetch := mockey.Mock(mockey.GetMethod(task, "fetchFragmentsFromExternalSource")).Return(fragments, nil).Build()
	defer mockFetch.UnPatch()
	mockBuild := mockey.Mock(mockey.GetMethod(task, "buildCurrentSegmentFragments")).Return(segmentFragments, nil).Build()
	defer mockBuild.UnPatch()
	mockOrganize := mockey.Mock(mockey.GetMethod(task, "organizeSegments")).
		To(func(ctx context.Context, currentSegmentFragments packed.SegmentFragments, newFragments []packed.Fragment) ([]*datapb.SegmentInfo, error) {
			task.updatedSegments = updated
			return updated, nil
		}).Build()
	defer mockOrganize.UnPatch()

	err := task.Execute(ctx)
	s.NoError(err)
	s.Equal(req.GetPreAllocatedSegmentIds(), task.preallocatedIDRange)
	s.Equal(int64(3000), task.nextAllocID)
	s.Equal(updated, task.GetUpdatedSegments())
}

func (s *RefreshExternalCollectionTaskSuite) TestExecuteErrorPathsWithMockedSteps() {
	ctx := context.Background()
	newTask := func() *RefreshExternalCollectionTask {
		req := &datapb.RefreshExternalCollectionTaskRequest{
			CollectionID:           s.collectionID,
			TaskID:                 s.taskID,
			PreAllocatedSegmentIds: &datapb.IDRange{Begin: 3000, End: 4000},
		}
		return s.newTask(ctx, req)
	}

	task := s.newTask(ctx, &datapb.RefreshExternalCollectionTaskRequest{TaskID: s.taskID})
	s.Error(task.Execute(ctx))

	task = newTask()
	mockFetch := mockey.Mock(mockey.GetMethod(task, "fetchFragmentsFromExternalSource")).Return(nil, fmt.Errorf("fetch failed")).Build()
	err := task.Execute(ctx)
	s.Error(err)
	s.Contains(err.Error(), "failed to fetch fragments")
	mockFetch.UnPatch()

	task = newTask()
	fragments := []packed.Fragment{{FragmentID: 1}}
	mockFetch = mockey.Mock(mockey.GetMethod(task, "fetchFragmentsFromExternalSource")).Return(fragments, nil).Build()
	mockBuild := mockey.Mock(mockey.GetMethod(task, "buildCurrentSegmentFragments")).Return(nil, fmt.Errorf("build failed")).Build()
	err = task.Execute(ctx)
	s.Error(err)
	s.Contains(err.Error(), "failed to build current segment fragments")
	mockBuild.UnPatch()
	mockFetch.UnPatch()

	task = newTask()
	mockFetch = mockey.Mock(mockey.GetMethod(task, "fetchFragmentsFromExternalSource")).Return(fragments, nil).Build()
	mockBuild = mockey.Mock(mockey.GetMethod(task, "buildCurrentSegmentFragments")).Return(packed.SegmentFragments{}, nil).Build()
	mockOrganize := mockey.Mock(mockey.GetMethod(task, "organizeSegments")).Return(nil, fmt.Errorf("organize failed")).Build()
	err = task.Execute(ctx)
	s.Error(err)
	s.Contains(err.Error(), "organize failed")
	mockOrganize.UnPatch()
	mockBuild.UnPatch()
	mockFetch.UnPatch()
}

func (s *RefreshExternalCollectionTaskSuite) TestPostExecuteAndOrganizeCanceled() {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	task := s.newTask(ctx, &datapb.RefreshExternalCollectionTaskRequest{
		TaskID:       s.taskID,
		CollectionID: s.collectionID,
	})
	s.Error(task.PostExecute(ctx))

	segments, err := task.organizeSegments(ctx, nil, nil)
	s.Error(err)
	s.Nil(segments)

	segments, err = task.balanceFragmentsToSegments(ctx, []packed.Fragment{{FragmentID: 1, RowCount: 1}})
	s.Error(err)
	s.Nil(segments)
}

func (s *RefreshExternalCollectionTaskSuite) TestBuildCurrentSegmentFragments() {
	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		StorageConfig:   &indexpb.StorageConfig{RootPath: "files", StorageType: "local"},
		CurrentSegments: []*datapb.SegmentInfo{{ID: 1}},
	}
	task := s.newTask(ctx, req)
	task.columns = []string{"text_col"}
	expected := packed.SegmentFragments{1: []packed.Fragment{{FragmentID: 1}}}
	var gotColumns []string
	mockBuild := mockey.Mock(packed.BuildCurrentSegmentFragments).
		To(func(
			segments []*datapb.SegmentInfo,
			storageConfig *indexpb.StorageConfig,
			columns []string,
		) (packed.SegmentFragments, error) {
			gotColumns = columns
			return expected, nil
		}).Build()
	defer mockBuild.UnPatch()

	got, err := task.buildCurrentSegmentFragments(ctx)
	s.NoError(err)
	s.Equal(expected, got)
	s.Equal([]string{"text_col"}, gotColumns)
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegmentsWithFunctions() {
	paramtable.Init()

	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		PartitionID:            2000,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 3000, End: 4000},
		StorageConfig:          &indexpb.StorageConfig{RootPath: "files", StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
				{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			},
			Functions: []*schemapb.FunctionSchema{
				{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
			},
		},
	}
	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	var gotBasePath string
	mockExec := mockey.Mock(ExecuteFunctionsForSegment).
		To(func(
			ctx context.Context,
			schema *schemapb.CollectionSchema,
			fragments []packed.Fragment,
			format string,
			storageConfig *indexpb.StorageConfig,
			collectionID int64,
			segmentID int64,
			basePath string,
			clusterID string,
		) (string, error) {
			gotBasePath = basePath
			return packed.MarshalManifestPath(basePath, 42), nil
		}).Build()
	defer mockExec.UnPatch()
	mockSample := mockey.Mock(packed.SampleExternalFieldSizes).
		Return(map[string]int64{"text_col": 64}, nil).Build()
	defer mockSample.UnPatch()

	result, err := task.balanceFragmentsToSegments(ctx, []packed.Fragment{{FragmentID: 1, RowCount: 10}})
	s.NoError(err)
	s.Require().Len(result, 1)
	s.Equal("files/insert_log/1000/2000/3000", gotBasePath)
	s.Equal(int64(3000), result[0].GetID())
	s.NotZero(result[0].GetBinlogs()[0].GetBinlogs()[0].GetMemorySize())
}

func (s *RefreshExternalCollectionTaskSuite) makeStringRecord(name string, values []string) arrow.Record {
	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: name, Type: arrow.BinaryTypes.String}}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()
	stringBuilder := builder.Field(0).(*array.StringBuilder)
	stringBuilder.AppendValues(values, nil)
	return builder.NewRecord()
}

func (s *RefreshExternalCollectionTaskSuite) makeStringStorageRecord(fieldID int64, name string, values []string) storage.Record {
	return storage.NewSimpleArrowRecord(s.makeStringRecord(name, values), map[storage.FieldID]int{
		fieldID: 0,
	})
}

func (s *RefreshExternalCollectionTaskSuite) TestPreAllocatedSegmentIDs() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Create request with pre-allocated IDs
	idRange := &datapb.IDRange{
		Begin: 1000,
		End:   2000,
	}

	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: idRange,
		NumSegmentsExpected:    1000,
		CurrentSegments:        []*datapb.SegmentInfo{},
	}

	task := s.newTask(ctx, req)

	// Before Execute(), pre-allocated fields should not be initialized
	s.Nil(task.preallocatedIDRange)
	s.Equal(int64(0), task.nextAllocID)

	// After testing with pre-allocated IDs manually set (simulating Execute)
	task.preallocatedIDRange = idRange
	task.nextAllocID = idRange.Begin

	// Verify pre-allocated IDs are properly initialized
	s.NotNil(task.preallocatedIDRange)
	s.Equal(int64(1000), task.preallocatedIDRange.Begin)
	s.Equal(int64(2000), task.preallocatedIDRange.End)
	s.Equal(int64(1000), task.nextAllocID)
}

func (s *RefreshExternalCollectionTaskSuite) TestPreAllocatedIDAllocation() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Create request with pre-allocated IDs
	idRange := &datapb.IDRange{
		Begin: 5000,
		End:   5010, // Only 10 IDs available
	}

	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: idRange,
		NumSegmentsExpected:    10,
		CurrentSegments:        []*datapb.SegmentInfo{},
	}

	task := s.newTask(ctx, req)

	// Manually initialize (simulating Execute)
	task.preallocatedIDRange = idRange
	task.nextAllocID = idRange.Begin

	// Simulate creating multiple segments by advancing nextAllocID
	// This should work fine up to the limit
	for i := 0; i < 10; i++ {
		s.True(task.nextAllocID < task.preallocatedIDRange.End, "Should have IDs available")
		task.nextAllocID++
	}

	// Now we should be out of IDs
	s.Equal(task.preallocatedIDRange.End, task.nextAllocID)
}

func (s *RefreshExternalCollectionTaskSuite) TestMissingPreAllocatedIDs() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Create request WITHOUT pre-allocated IDs
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:    s.collectionID,
		TaskID:          s.taskID,
		CurrentSegments: []*datapb.SegmentInfo{},
		// PreAllocatedSegmentIds is nil
	}

	task := s.newTask(ctx, req)

	// Execute should fail because pre-allocated IDs are missing
	err := task.Execute(ctx)
	s.NotNil(err)
	s.Contains(err.Error(), "pre-allocated segment IDs not provided")
}

func (s *RefreshExternalCollectionTaskSuite) TestPreExecute_NilSchema() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		TaskID:         s.taskID,
		ExternalSource: "test_source",
		StorageConfig:  &indexpb.StorageConfig{StorageType: "local"},
		// Schema is nil
	}
	task := s.newTask(ctx, req)
	err := task.PreExecute(ctx)
	s.Error(err)
	s.Contains(err.Error(), "schema is nil")
}

func (s *RefreshExternalCollectionTaskSuite) TestPreExecute_NilStorageConfig() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		TaskID:         s.taskID,
		ExternalSource: "test_source",
		Schema:         &schemapb.CollectionSchema{},
		// StorageConfig is nil
	}
	task := s.newTask(ctx, req)
	err := task.PreExecute(ctx)
	s.Error(err)
	s.Contains(err.Error(), "storage config is nil")
}

func (s *RefreshExternalCollectionTaskSuite) TestPreExecute_EmptyExternalSource() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:  s.collectionID,
		TaskID:        s.taskID,
		Schema:        &schemapb.CollectionSchema{},
		StorageConfig: &indexpb.StorageConfig{StorageType: "local"},
		// ExternalSource is empty
	}
	task := s.newTask(ctx, req)
	err := task.PreExecute(ctx)
	s.Error(err)
	s.Contains(err.Error(), "external source is empty")
}

func (s *RefreshExternalCollectionTaskSuite) TestPreExecute_InvalidExternalSpec() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		TaskID:         s.taskID,
		ExternalSource: "test_source",
		ExternalSpec:   "not-valid-json",
		Schema:         &schemapb.CollectionSchema{},
		StorageConfig:  &indexpb.StorageConfig{StorageType: "local"},
	}
	task := s.newTask(ctx, req)
	err := task.PreExecute(ctx)
	s.Error(err)
	s.Contains(err.Error(), "failed to parse external spec")
}

func (s *RefreshExternalCollectionTaskSuite) TestPreExecute_UnsupportedFormat() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		TaskID:         s.taskID,
		ExternalSource: "test_source",
		ExternalSpec:   `{"format":"avro"}`,
		Schema:         &schemapb.CollectionSchema{},
		StorageConfig:  &indexpb.StorageConfig{StorageType: "local"},
	}
	task := s.newTask(ctx, req)
	err := task.PreExecute(ctx)
	s.Error(err)
	s.Contains(err.Error(), "unsupported format")
}

func (s *RefreshExternalCollectionTaskSuite) TestParseExternalSpec() {
	// Empty spec defaults to parquet
	spec, err := externalspec.ParseExternalSpec("")
	s.NoError(err)
	s.Equal("parquet", spec.Format)

	// Lance-table format
	spec, err = externalspec.ParseExternalSpec(`{"format":"lance-table"}`)
	s.NoError(err)
	s.Equal("lance-table", spec.Format)

	// Vortex format
	spec, err = externalspec.ParseExternalSpec(`{"format":"vortex"}`)
	s.NoError(err)
	s.Equal("vortex", spec.Format)

	// Missing format defaults to parquet
	spec, err = externalspec.ParseExternalSpec(`{}`)
	s.NoError(err)
	s.Equal("parquet", spec.Format)

	// Invalid JSON
	_, err = externalspec.ParseExternalSpec("not-json")
	s.Error(err)

	// Unsupported format
	_, err = externalspec.ParseExternalSpec(`{"format":"avro"}`)
	s.Error(err)
	s.Contains(err.Error(), "unsupported format")
}

func (s *RefreshExternalCollectionTaskSuite) TestParseExternalSpec_ExtfsWhitelist() {
	// Valid extfs keys
	spec, err := externalspec.ParseExternalSpec(`{"format":"parquet","extfs":{"use_iam":"true","region":"us-west-2"}}`)
	s.NoError(err)
	s.Equal("true", spec.Extfs["use_iam"])
	s.Equal("us-west-2", spec.Extfs["region"])

	// All allowed keys should be accepted
	spec, err = externalspec.ParseExternalSpec(`{"format":"parquet","extfs":{"use_ssl":"false","use_virtual_host":"false","cloud_provider":"aws","iam_endpoint":"https://sts.amazonaws.com","storage_type":"remote","ssl_ca_cert":"cert"}}`)
	s.NoError(err)
	s.Len(spec.Extfs, 6)

	// Credential keys are now allowed for cross-bucket scenarios
	spec, err = externalspec.ParseExternalSpec(`{"format":"parquet","extfs":{"access_key_id":"AKIA..."}}`)
	s.NoError(err)
	s.Equal("AKIA...", spec.Extfs["access_key_id"])

	spec, err = externalspec.ParseExternalSpec(`{"format":"parquet","extfs":{"access_key_value":"secret"}}`)
	s.NoError(err)
	s.Equal("secret", spec.Extfs["access_key_value"])

	// Unknown key
	_, err = externalspec.ParseExternalSpec(`{"format":"parquet","extfs":{"unknown_key":"val"}}`)
	s.Error(err)
	s.Contains(err.Error(), "not allowed")

	// Empty extfs is fine
	spec, err = externalspec.ParseExternalSpec(`{"format":"parquet","extfs":{}}`)
	s.NoError(err)
	s.Empty(spec.Extfs)

	// No extfs field is fine
	spec, err = externalspec.ParseExternalSpec(`{"format":"parquet"}`)
	s.NoError(err)
	s.Nil(spec.Extfs)
}

func (s *RefreshExternalCollectionTaskSuite) TestParseExternalSpec_ExtfsBooleanValidation() {
	// Valid boolean values
	_, err := externalspec.ParseExternalSpec(`{"format":"parquet","extfs":{"use_iam":"true"}}`)
	s.NoError(err)
	_, err = externalspec.ParseExternalSpec(`{"format":"parquet","extfs":{"use_ssl":"false"}}`)
	s.NoError(err)

	// Invalid boolean values
	_, err = externalspec.ParseExternalSpec(`{"format":"parquet","extfs":{"use_iam":"maybe"}}`)
	s.Error(err)
	s.Contains(err.Error(), "must be \"true\" or \"false\"")

	_, err = externalspec.ParseExternalSpec(`{"format":"parquet","extfs":{"use_ssl":"1"}}`)
	s.Error(err)

	_, err = externalspec.ParseExternalSpec(`{"format":"parquet","extfs":{"use_virtual_host":"yes"}}`)
	s.Error(err)

	// Non-boolean keys accept any string value
	_, err = externalspec.ParseExternalSpec(`{"format":"parquet","extfs":{"region":"any-value-is-ok"}}`)
	s.NoError(err)
}

func (s *RefreshExternalCollectionTaskSuite) TestFragmentKey() {
	f1 := packed.Fragment{FilePath: "/data/file1.parquet", StartRow: 0, EndRow: 1000}
	f2 := packed.Fragment{FilePath: "/data/file1.parquet", StartRow: 1000, EndRow: 2000}
	f3 := packed.Fragment{FilePath: "/data/file2.parquet", StartRow: 0, EndRow: 1000}

	// Same file, different ranges should produce different keys
	s.NotEqual(fragmentKey(f1), fragmentKey(f2))

	// Different files, same ranges should produce different keys
	s.NotEqual(fragmentKey(f1), fragmentKey(f3))

	// Identical fragments should produce the same key
	f4 := packed.Fragment{FilePath: "/data/file1.parquet", StartRow: 0, EndRow: 1000}
	s.Equal(fragmentKey(f1), fragmentKey(f4))

	// Paimon snapshot-specific properties are part of the data view identity.
	// Their map insertion order is not.
	withSnapshot1 := packed.Fragment{
		FilePath: "/data/file1.parquet", StartRow: 0, EndRow: 1000,
		Properties: map[string]string{"metadata": `{"version":1,"read_path":"data-split","snapshot_id":1}`, "file_size": "10"},
	}
	withSnapshot1Reordered := packed.Fragment{
		FilePath: "/data/file1.parquet", StartRow: 0, EndRow: 1000,
		Properties: map[string]string{"file_size": "10", "metadata": `{"version":1,"read_path":"data-split","snapshot_id":1}`},
	}
	withSnapshot2 := packed.Fragment{
		FilePath: "/data/file1.parquet", StartRow: 0, EndRow: 1000,
		Properties: map[string]string{"metadata": `{"version":1,"read_path":"data-split","snapshot_id":2}`, "file_size": "10"},
	}
	s.Equal(fragmentKey(withSnapshot1), fragmentKey(withSnapshot1Reordered))
	s.NotEqual(fragmentKey(withSnapshot1), fragmentKey(withSnapshot2))

	// L0 deltalogs are not part of the L1 data identity. They are handled by a
	// manifest-only refresh so the target segment ID can be reused.
	f5 := packed.Fragment{
		FilePath: "/data/file1.parquet",
		StartRow: 0,
		EndRow:   1000,
		Deltalogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{
				LogID:      10,
				LogPath:    "s3://bucket/files/insert_log/1/_delta/10",
				EntriesNum: 2,
			}},
		}},
	}
	f6 := packed.Fragment{
		FilePath: "/data/file1.parquet",
		StartRow: 0,
		EndRow:   1000,
		Deltalogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{
				LogID:      11,
				LogPath:    "s3://bucket/files/insert_log/1/_delta/11",
				EntriesNum: 2,
			}},
		}},
	}
	s.Equal(fragmentKey(f1), fragmentKey(f5))
	s.Equal(fragmentKey(f5), fragmentKey(f6))

	// A milvus-table fragment's file is a source segment manifest path: two
	// spellings of the same revision are one fragment, another revision is not.
	source := packed.Fragment{FilePath: packed.MarshalManifestPath("files/insert_log/1/2/3", 5), EndRow: 1000}
	respelled := source
	respelled.FilePath = `{"base_path":"files/insert_log/1/2/3","size":1024,"ver":5}`
	advanced := source
	advanced.FilePath = packed.MarshalManifestPath("files/insert_log/1/2/3", 6)
	s.Equal(fragmentKey(source), fragmentKey(respelled))
	s.NotEqual(fragmentKey(source), fragmentKey(advanced))
}

func (s *RefreshExternalCollectionTaskSuite) TestGetColumnNamesFromSchema() {
	// Nil schema
	columns := packed.GetColumnNamesFromSchema(nil)
	s.Nil(columns)

	// Schema with ExternalField set
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id", ExternalField: "external_id"},
			{Name: "vector", ExternalField: "embedding"},
		},
	}
	columns = packed.GetColumnNamesFromSchema(schema)
	s.Equal([]string{"external_id", "embedding"}, columns)

	// Schema without ExternalField (fallback to field name)
	schema2 := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id"},
			{Name: "vector"},
		},
	}
	columns = packed.GetColumnNamesFromSchema(schema2)
	s.Equal([]string{"id", "vector"}, columns)

	// Mixed: some with ExternalField, some without
	schema3 := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "id", ExternalField: "external_id"},
			{Name: "vector"},
		},
	}
	columns = packed.GetColumnNamesFromSchema(schema3)
	s.Equal([]string{"external_id", "vector"}, columns)
}

func (s *RefreshExternalCollectionTaskSuite) TestFetchFragmentsFromExternalSource_EmptyManifest() {
	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:        s.collectionID,
		TaskID:              s.taskID,
		ExternalSource:      "s3:///bucket/path",
		ExternalSpec:        `{"format":"parquet"}`,
		ExploreManifestPath: "", // empty
	}
	task := s.newTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	_, err := task.fetchFragmentsFromExternalSource(ctx, nil)
	s.Error(err)
	s.Contains(err.Error(), "manifest path is required")
}

func (s *RefreshExternalCollectionTaskSuite) TestFetchFragmentsFromExternalSource_Success() {
	ctx := context.Background()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:         s.collectionID,
		TaskID:               s.taskID,
		ExternalSource:       "s3:///bucket/path",
		ExternalSpec:         `{"format":"parquet"}`,
		ExploreManifestPath:  "/manifests/explore.json",
		FileIndexBegin:       0,
		FileIndexEnd:         5,
		StorageConfig:        &indexpb.StorageConfig{StorageType: "local", BucketName: "/tmp"},
		TargetRowsPerSegment: 12345,
	}
	task := s.newTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	task.columns = []string{"col1"}

	mockFetch := mockey.Mock(packed.FetchFragmentsFromExternalSourceWithRange).
		To(func(
			ctx context.Context,
			format string,
			columns []string,
			externalSource string,
			storageConfig *indexpb.StorageConfig,
			fileIndexBegin, fileIndexEnd int64,
			exploreManifestPath string,
			opts packed.ExternalFetchOptions,
		) ([]packed.Fragment, error) {
			s.Equal(req.GetTargetRowsPerSegment(), opts.RowLimit)
			return []packed.Fragment{
				{FragmentID: 0, FilePath: "f1.parquet", StartRow: 0, EndRow: 1000, RowCount: 1000},
			}, nil
		}).Build()
	defer mockFetch.UnPatch()

	frags, err := task.fetchFragmentsFromExternalSource(ctx, nil)
	s.NoError(err)
	s.Len(frags, 1)
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_CreateManifestError() {
	paramtable.Init()
	ctx := context.Background()
	tmpDir := s.T().TempDir()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		ExternalSource: "s3:///bucket/path",
		ExternalSpec:   `{"format":"parquet"}`,
		StorageConfig:  &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir},
	}
	task := s.newTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	task.columns = []string{"col1"}
	task.preallocatedIDRange = &datapb.IDRange{Begin: 1, End: 100}
	task.nextAllocID = 1

	// Mock createManifestForSegment to return error
	mockCM := mockey.Mock((*RefreshExternalCollectionTask).createManifestForSegment).
		Return("", fmt.Errorf("create manifest failed")).Build()
	defer mockCM.UnPatch()

	fragments := []packed.Fragment{
		{FragmentID: 0, FilePath: "f.parquet", RowCount: 100, StartRow: 0, EndRow: 100},
	}
	_, err := task.balanceFragmentsToSegments(ctx, fragments)
	s.Error(err)
	s.Contains(err.Error(), "create manifest failed")
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_ContextCanceled() {
	paramtable.Init()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cancel()
	tmpDir := s.T().TempDir()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		ExternalSource: "s3:///bucket/path",
		ExternalSpec:   `{"format":"parquet"}`,
		StorageConfig:  &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir},
	}
	task := s.newTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	task.columns = []string{"col1"}
	task.preallocatedIDRange = &datapb.IDRange{Begin: 1, End: 100}
	task.nextAllocID = 1

	// createManifestForSegment should not be called because ctx is canceled
	mockCM := mockey.Mock((*RefreshExternalCollectionTask).createManifestForSegment).
		Return("/manifest", nil).Build()
	defer mockCM.UnPatch()

	fragments := []packed.Fragment{
		{FragmentID: 0, FilePath: "f.parquet", RowCount: 100, StartRow: 0, EndRow: 100},
	}
	_, err := task.balanceFragmentsToSegments(ctx, fragments)
	s.Error(err)
}

// TestBalanceFragmentsToSegments_CtxCancelledDuringManifest verifies the
// post-AwaitAll ctx.Err() guard: if workers finish without error (e.g. a mock
// that ignores ctx) but the context was canceled during the pool run, the
// function must still return ctx.Err() rather than build a result from the
// half-done work.
func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_CtxCancelledDuringManifest() {
	paramtable.Init()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tmpDir := s.T().TempDir()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:   s.collectionID,
		ExternalSource: "s3:///bucket/path",
		ExternalSpec:   `{"format":"parquet"}`,
		StorageConfig:  &indexpb.StorageConfig{StorageType: "local", BucketName: tmpDir, RootPath: tmpDir},
	}
	task := s.newTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	task.columns = []string{"col1"}
	task.preallocatedIDRange = &datapb.IDRange{Begin: 1, End: 100}
	task.nextAllocID = 1

	// Mock createManifestForSegment to cancel the ctx mid-run and return nil.
	// Workers do not propagate an error, so AwaitAll returns nil; the
	// post-AwaitAll ctx.Err() check is the only thing that surfaces the cancel.
	mockCM := mockey.Mock((*RefreshExternalCollectionTask).createManifestForSegment).
		To(func(_ *RefreshExternalCollectionTask, _ context.Context, _ int64, _ []packed.Fragment) (string, error) {
			cancel()
			return "/manifest", nil
		}).Build()
	defer mockCM.UnPatch()

	fragments := []packed.Fragment{
		{FragmentID: 0, FilePath: "f.parquet", RowCount: 100, StartRow: 0, EndRow: 100},
	}
	_, err := task.balanceFragmentsToSegments(ctx, fragments)
	s.Require().Error(err)
	s.ErrorIs(err, context.Canceled)
}

func (s *RefreshExternalCollectionTaskSuite) TestBuildFakeBinlogs() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk"},
			{FieldID: 100, Name: "text"},
			{FieldID: 101, Name: "vec"},
		},
	}

	binlogs := buildFakeBinlogs(999, 1000, 512000, schema, "parquet")
	s.Len(binlogs, 1)
	fb := binlogs[0]
	s.Equal(int64(0), fb.GetFieldID(), "should use DefaultShortColumnGroupID=0")
	s.ElementsMatch([]int64{1, 100, 101}, fb.GetChildFields())
	s.Equal("parquet", fb.GetFormat())
	s.Len(fb.GetBinlogs(), 1)
	s.Equal(int64(999), fb.GetBinlogs()[0].GetLogID(), "logID should be segmentID")
	s.Equal(int64(1000), fb.GetBinlogs()[0].GetEntriesNum())
	s.Equal(int64(512000), fb.GetBinlogs()[0].GetMemorySize())
	s.Equal(int64(512000), fb.GetBinlogs()[0].GetLogSize())
}

func (s *RefreshExternalCollectionTaskSuite) TestBuildFakeBinlogs_NilSchema() {
	binlogs := buildFakeBinlogs(888, 500, 100000, nil, "vortex")
	s.Len(binlogs, 1)
	s.Empty(binlogs[0].GetChildFields())
	s.Equal("vortex", binlogs[0].GetFormat())
	s.Equal(int64(500), binlogs[0].GetBinlogs()[0].GetEntriesNum())
}

func (s *RefreshExternalCollectionTaskSuite) TestBuildFakeBinlogs_SourceLocation() {
	for _, tc := range []struct {
		mode string
		ids  []int64
	}{
		{mode: "true", ids: []int64{100, 101, 102}},
		{mode: "false", ids: []int64{100, 101, 102, 103}},
	} {
		s.Run(tc.mode, func() {
			schema := &schemapb.CollectionSchema{
				ExternalSource: "s3://bucket/data/",
				ExternalSpec:   `{"format":"parquet"}`,
				Properties:     []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: tc.mode}},
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
					{FieldID: 101, Name: "text", ExternalField: "text_col"},
					{FieldID: 102, Name: "generated", IsFunctionOutput: true},
					{
						FieldID: 103, Name: common.SourceLocationFieldName, DataType: schemapb.DataType_VarChar,
						TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "8192"}},
					},
				},
			}
			binlogs := buildFakeBinlogs(999, 1000, 512000, schema, "parquet")
			s.Require().Len(binlogs, 1)
			s.Equal(tc.ids, binlogs[0].GetChildFields())
		})
	}
}

func (s *RefreshExternalCollectionTaskSuite) TestSumFieldSizes() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk"},                                    // no ExternalField
			{FieldID: 100, Name: "text", ExternalField: "text_col"},     // external
			{FieldID: 101, Name: "vec", ExternalField: "embedding_col"}, // external
		},
	}

	fieldSizes := map[string]int64{
		"text_col":      64,
		"embedding_col": 512,
		"extra_col":     999, // not in schema, should be ignored
	}

	total := sumFieldSizes(fieldSizes, schema)
	s.Equal(int64(576), total, "should sum only external fields: 64+512")
}

func (s *RefreshExternalCollectionTaskSuite) TestSumFieldSizes_MilvusTableUsesSourceFieldIDs() {
	schema := &schemapb.CollectionSchema{
		ExternalSpec: `{"format":"milvus-table"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 0, Name: common.VirtualPKFieldName},
			{FieldID: 100, Name: "target_pk", ExternalField: "pk"},
			{FieldID: 101, Name: "target_vec", ExternalField: "vec"},
		},
	}
	fieldSizes := map[string]int64{
		"100": 64,
		"101": 512,
	}

	total := sumFieldSizes(fieldSizes, schema)
	s.Equal(int64(576), total)
}

func (s *RefreshExternalCollectionTaskSuite) TestSumFieldSizes_MilvusTableSkipsFunctionOutputField() {
	schema := &schemapb.CollectionSchema{
		ExternalSpec: `{"format":"milvus-table"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", ExternalField: "text"},
			{FieldID: 101, Name: "vec", ExternalField: "vec"},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
	}
	fieldSizes := map[string]int64{
		"100": 64,
		"101": 512,
		"102": 4096,
	}

	total := sumFieldSizes(fieldSizes, schema)
	s.Equal(int64(576), total)
}

func (s *RefreshExternalCollectionTaskSuite) TestSumFieldSizes_NilSchema() {
	fieldSizes := map[string]int64{"a": 10, "b": 20}
	total := sumFieldSizes(fieldSizes, nil)
	s.Equal(int64(30), total, "nil schema should sum all fields")
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_SamplingFails() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", ExternalField: "text_col"},
			},
		},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()

	// Sampling fails on the only manifest. The previous behavior silently
	// emitted MemorySize=0 segments, which collapsed QueryNode's resource
	// estimator and risked OOM on load. Current behavior is to fail the
	// task so the task-level retry path can try again with a clean state.
	m2 := mockey.Mock(packed.SampleExternalFieldSizes).
		Return(nil, fmt.Errorf("sampling error")).Build()
	defer m2.UnPatch()

	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: 500},
	}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.Error(err, "sampling failure must surface as a task error, not a silent MemorySize=0")
	s.Contains(err.Error(), "sampling failed")
	s.Nil(result)
}

// Regression for #48637: when external_field mappings point to columns
// absent in the parquet file, SampleExternalFieldSizes returns a real
// error like "Column 'wrong_col_a' not found in schema". That error
// must propagate to the task error (and thus to the RefreshFailed
// reason surfaced to the client) rather than being swallowed as a
// generic "sampling failed for all N segment(s)" message.
func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_SamplingError_RootCausePropagated() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", ExternalField: "wrong_col_a"},
			},
		},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()

	cppErr := fmt.Errorf("Invalid: Column 'wrong_col_a' not found in schema. [path=data.parquet]")
	m2 := mockey.Mock(packed.SampleExternalFieldSizes).Return(nil, cppErr).Build()
	defer m2.UnPatch()

	fragments := []packed.Fragment{{FragmentID: 1, RowCount: 500}}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.Error(err)
	s.Nil(result)
	// Root cause string must reach the client-facing task error.
	s.Contains(err.Error(), "Column 'wrong_col_a' not found in schema")
	// And emit actionable hint guiding the user to the real fix.
	s.Contains(err.Error(), "external_field mappings")
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_SamplingTypeMismatchFails() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:       100,
					Name:          "age",
					DataType:      schemapb.DataType_Int8,
					ExternalField: "age_col",
				},
			},
		},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()

	typeMismatchErr := fmt.Errorf("field type mismatch, expected Arrow int8, actual Arrow int64")
	m2 := mockey.Mock(packed.SampleExternalFieldSizes).Return(nil, typeMismatchErr).Build()
	defer m2.UnPatch()

	fragments := []packed.Fragment{{FragmentID: 1, RowCount: 500}}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.Error(err)
	s.Nil(result)
	s.Contains(err.Error(), "sampling failed")
	s.Contains(err.Error(), "field type mismatch")
	s.Contains(err.Error(), "expected Arrow int8")
	s.Contains(err.Error(), "actual Arrow int64")
}

// Regression: the samplePerSegment=true branch of Phase 3 was previously
// uncovered by tests. This exercise is three parts:
//  1. All per-segment samples succeed → each segment gets its own
//     distinct MemorySize (proving per-segment semantics actually take
//     effect rather than collapsing to the first value).
//  2. First segment sample fails, later segments succeed → the zero-fill
//     pass retroactively backfills the first slot with the first
//     successful average (fallbackAvg).
//  3. All per-segment samples fail → task fails (no silent MemorySize=0).
func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_PerSegmentSampling_AllSucceed() {
	paramtable.Init()
	key := paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.Key
	paramtable.Get().Save(key, "true")
	defer paramtable.Get().Reset(key)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", ExternalField: "text_col"},
			},
		},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()

	// Return distinct sizes per call so we can prove per-segment samples
	// actually land in distinct slots.
	var callCount int32
	perCallSizes := []int64{50, 100, 200}
	m2 := mockey.Mock(packed.SampleExternalFieldSizes).
		To(func(manifestPath string, rows int, collectionID int64, externalSource, externalSpec string, schema *schemapb.CollectionSchema, storageConfig *indexpb.StorageConfig) (map[string]int64, error) {
			idx := int(atomic.AddInt32(&callCount, 1)) - 1
			if idx >= len(perCallSizes) {
				idx = len(perCallSizes) - 1
			}
			return map[string]int64{"text_col": perCallSizes[idx]}, nil
		}).Build()
	defer m2.UnPatch()

	// 3 fragments each above targetRowsPerSegment → 3 segments.
	targetRows := req.GetTargetRowsPerSegment()
	rowsPerFragment := targetRows * 2 // force one segment per fragment
	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: rowsPerFragment},
		{FragmentID: 2, RowCount: rowsPerFragment},
		{FragmentID: 3, RowCount: rowsPerFragment},
	}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.NoError(err)
	s.Len(result, 3, "expected 3 segments for 3 oversized fragments")

	// Each segment's MemorySize reflects its own sample (size * rowCount).
	// SampleExternalFieldSizes is called per-segment in manifest order.
	for i, seg := range result {
		expectedSize := perCallSizes[i] * rowsPerFragment
		actual := seg.GetBinlogs()[0].GetBinlogs()[0].GetMemorySize()
		s.Equal(expectedSize, actual, "segment %d MemorySize should match its own sample", i)
	}
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_PerSegmentSampling_FirstFailBackfills() {
	paramtable.Init()
	key := paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.Key
	paramtable.Get().Save(key, "true")
	defer paramtable.Get().Reset(key)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", ExternalField: "text_col"},
			},
		},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()

	// First call fails; second and third succeed. Verify the first slot
	// is retroactively backfilled with the first successful average (150),
	// not the third (250), since fallbackAvg latches on the first success.
	var callCount int32
	m2 := mockey.Mock(packed.SampleExternalFieldSizes).
		To(func(manifestPath string, rows int, collectionID int64, externalSource, externalSpec string, schema *schemapb.CollectionSchema, storageConfig *indexpb.StorageConfig) (map[string]int64, error) {
			idx := int(atomic.AddInt32(&callCount, 1)) - 1
			switch idx {
			case 0:
				return nil, fmt.Errorf("transient sample failure")
			case 1:
				return map[string]int64{"text_col": 150}, nil
			default:
				return map[string]int64{"text_col": 250}, nil
			}
		}).Build()
	defer m2.UnPatch()

	targetRows := req.GetTargetRowsPerSegment()
	rowsPerFragment := targetRows * 2
	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: rowsPerFragment},
		{FragmentID: 2, RowCount: rowsPerFragment},
		{FragmentID: 3, RowCount: rowsPerFragment},
	}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.NoError(err)
	s.Len(result, 3)

	// Expected: [150*rows, 150*rows, 250*rows]
	// - segment 0: backfilled from fallbackAvg=150
	// - segment 1: native sample 150
	// - segment 2: native sample 250
	s.Equal(int64(150)*rowsPerFragment, result[0].GetBinlogs()[0].GetBinlogs()[0].GetMemorySize(), "segment 0 should be backfilled from fallbackAvg")
	s.Equal(int64(150)*rowsPerFragment, result[1].GetBinlogs()[0].GetBinlogs()[0].GetMemorySize())
	s.Equal(int64(250)*rowsPerFragment, result[2].GetBinlogs()[0].GetBinlogs()[0].GetMemorySize())
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_PerSegmentSampling_AllFail() {
	paramtable.Init()
	key := paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.Key
	paramtable.Get().Save(key, "true")
	defer paramtable.Get().Reset(key)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", ExternalField: "text_col"},
			},
		},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()

	m2 := mockey.Mock(packed.SampleExternalFieldSizes).
		Return(nil, fmt.Errorf("all samples failed")).Build()
	defer m2.UnPatch()

	targetRows := req.GetTargetRowsPerSegment()
	rowsPerFragment := targetRows * 2
	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: rowsPerFragment},
		{FragmentID: 2, RowCount: rowsPerFragment},
	}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.Error(err, "all per-segment samples failing must surface as a task error")
	s.Contains(err.Error(), "sampling failed")
	s.Nil(result)
}

// Regression: if the schema has no mapped external data fields, sumFieldSizes
// returns 0 even when SampleExternalFieldSizes itself "succeeds". The old
// code treated this as a successful zero-sized sample and wrote MemorySize=0
// fake binlogs into every segment, which feeds QueryNode a degenerate
// EstimatedBytesPerRow=0 and risks OOM on load. Current behavior: fail the
// task.
func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_ZeroSumTreatedAsFailure() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				// Schema with NO ExternalField set — sumFieldSizes returns 0.
				{FieldID: 100, Name: "native_only"},
			},
		},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()

	// Sampling "succeeds" but returns sizes for a column the schema
	// doesn't reference — sumFieldSizes totals to 0.
	m2 := mockey.Mock(packed.SampleExternalFieldSizes).
		Return(map[string]int64{"orphan_col": 128}, nil).Build()
	defer m2.UnPatch()

	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: 500},
	}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.Error(err, "zero-sum sample must surface as a task error")
	s.Contains(err.Error(), "sampling failed")
	s.Nil(result)
}

func (s *RefreshExternalCollectionTaskSuite) TestSumFieldSizes_MilvusTableRealPKIncludesSourceTimestamp() {
	schema := &schemapb.CollectionSchema{
		ExternalSpec: `{"format":"milvus-table"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
	}

	total := sumFieldSizes(map[string]int64{
		"100": 16,
		"101": 64,
		"1":   8,
	}, schema)

	s.Equal(int64(88), total)
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_InsufficientIDs() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 101}, // only 1 ID, need 2
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema:                 &schemapb.CollectionSchema{},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: 500},
	}

	_, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.Error(err)
	s.Contains(err.Error(), "insufficient pre-allocated IDs")
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_ManifestCreateFails() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema:                 &schemapb.CollectionSchema{},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		Return("", fmt.Errorf("storage error")).Build()
	defer m1.UnPatch()

	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: 500},
	}

	_, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.Error(err)
	s.Contains(err.Error(), "failed to create manifest")
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_ContextCancelDuringManifest() {
	paramtable.Init()

	// Use a real cancelable context that we pass to balanceFragmentsToSegments
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema:                 &schemapb.CollectionSchema{},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	// Mock manifest creation: first call cancels ctx and returns error
	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(_ context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			cancel() // cancel the ctx we pass to balanceFragmentsToSegments
			return "", fmt.Errorf("canceled")
		}).Build()
	defer m1.UnPatch()

	// Use multiple fragments so there are multiple works — ctx cancel is checked
	// in the task dispatch loop (L643) and after wg.Wait (L657)
	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: 300},
		{FragmentID: 2, RowCount: 400},
		{FragmentID: 3, RowCount: 500},
	}

	// Pass the cancelable ctx so L643 `ctx.Err()` and L657 `ctx.Err()` can trigger
	_, err := task.balanceFragmentsToSegments(ctx, fragments)
	s.Error(err)
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_EnsureContextInLoop() {
	paramtable.Init()

	// Pre-cancel the context to trigger ensureContext inside for loops (L517, L558)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema:                 &schemapb.CollectionSchema{},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: 100},
		{FragmentID: 2, RowCount: 200},
	}

	// Cancel immediately — the first ensureContext (L508) passes because it checks
	// before cancel. We need to cancel between L508 and L517.
	// Use a goroutine trick: mock ensureContext behavior isn't possible directly,
	// so just cancel and pass the canceled ctx.
	cancel()
	_, err := task.balanceFragmentsToSegments(ctx, fragments)
	s.ErrorIs(err, context.Canceled)
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_EmptyBinSkipped() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				// Non-zero sample is required now that a zero sum is
				// treated as a sampling failure. The intent of this test
				// is the bin-skipping behavior, not the sampling path.
				{FieldID: 100, Name: "text", ExternalField: "text_col"},
			},
		},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()

	m2 := mockey.Mock(packed.SampleExternalFieldSizes).
		Return(map[string]int64{"text_col": 64}, nil).Build()
	defer m2.UnPatch()

	// One tiny fragment but targetRowsPerSegment is large — only 1 bin used, others empty
	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: 100},
	}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.NoError(err)
	s.Len(result, 1)
	s.Equal(int64(100), result[0].GetNumOfRows())
	s.Equal(datapb.SegmentLevel_L1, result[0].GetLevel())
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_PreservesSchemaVersion() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Version: 8,
			Fields: []*schemapb.FieldSchema{
				// Sampling is independent of the schema version carried by the segment.
				{FieldID: 100, Name: "text", ExternalField: "text_col"},
			},
		},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()

	m2 := mockey.Mock(packed.SampleExternalFieldSizes).
		Return(map[string]int64{"text_col": 64}, nil).Build()
	defer m2.UnPatch()

	// Newly imported segments must satisfy the schema materialization barrier.
	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: 100},
	}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.Require().NoError(err)
	s.Require().Len(result, 1)
	s.Equal(int32(8), result[0].GetSchemaVersion())
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_ContextCanceledInLoops() {
	paramtable.Init()

	testCases := []struct {
		name      string
		cancelAt  int
		fragments []packed.Fragment
	}{
		{
			name:      "total row loop",
			cancelAt:  2,
			fragments: []packed.Fragment{{FragmentID: 1, RowCount: 100}},
		},
		{
			name:      "bin packing loop",
			cancelAt:  4,
			fragments: []packed.Fragment{{FragmentID: 1, RowCount: 100}, {FragmentID: 2, RowCount: 200}},
		},
	}

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			req := &datapb.RefreshExternalCollectionTaskRequest{
				CollectionID:           s.collectionID,
				TaskID:                 s.taskID,
				PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
				StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
				ExternalSpec:           `{"format":"parquet"}`,
				Schema:                 &schemapb.CollectionSchema{},
			}
			task := s.newTask(ctx, req)
			task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
			task.nextAllocID = task.preallocatedIDRange.Begin
			task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

			var calls int
			mockEnsure := mockey.Mock(ensureContext).To(func(ctx context.Context) error {
				calls++
				if calls == tc.cancelAt {
					return context.Canceled
				}
				return nil
			}).Build()
			defer mockEnsure.UnPatch()

			result, err := task.balanceFragmentsToSegments(ctx, tc.fragments)
			s.ErrorIs(err, context.Canceled)
			s.Nil(result)
		})
	}
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_ContextCanceledInWorker() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSpec:           `{"format":"parquet"}`,
		Schema:                 &schemapb.CollectionSchema{},
	}
	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	mockEnsure := mockey.Mock(ensureContext).Return(nil).Build()
	defer mockEnsure.UnPatch()

	result, err := task.balanceFragmentsToSegments(ctx, []packed.Fragment{{FragmentID: 1, RowCount: 100}})
	s.ErrorIs(err, context.Canceled)
	s.Nil(result)
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_FunctionOutputEstimateError() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
				{FieldID: 101, Name: "bad_output", DataType: schemapb.DataType_VarChar, IsFunctionOutput: true},
			},
		},
	}
	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	mockManifest := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		Return("manifest.json", nil).Build()
	defer mockManifest.UnPatch()
	mockSample := mockey.Mock(packed.SampleExternalFieldSizes).
		Return(map[string]int64{"text_col": 64}, nil).Build()
	defer mockSample.UnPatch()

	result, err := task.balanceFragmentsToSegments(ctx, []packed.Fragment{{FragmentID: 1, RowCount: 100}})
	s.Error(err)
	s.Contains(err.Error(), "estimate function output field bad_output")
	s.Nil(result)
}

// TestBalanceFragmentsToSegments_PassesStorageConfigAndSpecExtfs verifies that
// balanceFragmentsToSegments correctly passes storageConfig and specExtfs
// (built from parsedSpec) to SampleExternalFieldSizes. This is the core change
// that eliminates the dependency on C++ LoonFFIPropertiesSingleton.
func (s *RefreshExternalCollectionTaskSuite) TestEstimateFunctionOutputBytesPerRow_NoOutputs() {
	bytes, err := estimateFunctionOutputBytesPerRow(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
		},
	})

	s.NoError(err)
	s.Equal(int64(0), bytes)
}

func (s *RefreshExternalCollectionTaskSuite) TestEstimateFunctionOutputBytesPerRow_VectorOutputs() {
	bytes, err := estimateFunctionOutputBytesPerRow(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:          101,
				Name:             "float_vec",
				DataType:         schemapb.DataType_FloatVector,
				IsFunctionOutput: true,
				TypeParams:       []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
			},
			{
				FieldID:          102,
				Name:             "int8_vec",
				DataType:         schemapb.DataType_Int8Vector,
				IsFunctionOutput: true,
				TypeParams:       []*commonpb.KeyValuePair{{Key: "dim", Value: "8"}},
			},
			{
				FieldID:          103,
				Name:             "binary_vec",
				DataType:         schemapb.DataType_BinaryVector,
				IsFunctionOutput: true,
				TypeParams:       []*commonpb.KeyValuePair{{Key: "dim", Value: "64"}},
			},
		},
	})

	s.NoError(err)
	s.Equal(int64(16+8+8), bytes)
}

func (s *RefreshExternalCollectionTaskSuite) TestEstimateFunctionOutputBytesPerRow_ScalarOutputs() {
	bytes, err := estimateFunctionOutputBytesPerRow(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "score", DataType: schemapb.DataType_Int64, IsFunctionOutput: true},
			{
				FieldID:          102,
				Name:             "label",
				DataType:         schemapb.DataType_VarChar,
				IsFunctionOutput: true,
				TypeParams:       []*commonpb.KeyValuePair{{Key: "max_length", Value: "20"}},
			},
		},
	})

	s.NoError(err)
	s.Equal(int64(8+20), bytes)
}

func (s *RefreshExternalCollectionTaskSuite) TestEstimateFunctionOutputBytesPerRow_InvalidOutputField() {
	_, err := estimateFunctionOutputBytesPerRow(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "bad_text", DataType: schemapb.DataType_VarChar, IsFunctionOutput: true},
		},
	})

	s.Error(err)
	s.Contains(err.Error(), "estimate function output field bad_text")
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_AddsFunctionOutputMemorySize() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "s3://bucket/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
				{
					FieldID:          101,
					Name:             "embedding",
					DataType:         schemapb.DataType_FloatVector,
					IsFunctionOutput: true,
					TypeParams:       []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
				},
				{
					FieldID:          102,
					Name:             "scalar_output",
					DataType:         schemapb.DataType_VarChar,
					IsFunctionOutput: true,
					TypeParams:       []*commonpb.KeyValuePair{{Key: "max_length", Value: "20"}},
				},
			},
		},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()

	m2 := mockey.Mock(packed.SampleExternalFieldSizes).
		Return(map[string]int64{"text_col": 64}, nil).Build()
	defer m2.UnPatch()

	fragments := []packed.Fragment{{FragmentID: 1, RowCount: 10}}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.NoError(err)
	s.Len(result, 1)
	s.Len(result[0].GetBinlogs(), 1)
	s.Len(result[0].GetBinlogs()[0].GetBinlogs(), 1)
	s.Equal(int64((64+16+20)*10), result[0].GetBinlogs()[0].GetBinlogs()[0].GetMemorySize())
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_PassesStorageConfigAndSpecExtfs() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	expectedStorageConfig := &indexpb.StorageConfig{
		StorageType:     "minio",
		Address:         "localhost:9000",
		BucketName:      "test-bucket",
		AccessKeyID:     "minioadmin",
		SecretAccessKey: "minioadmin",
	}

	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          expectedStorageConfig,
		ExternalSource:         "s3://s3.us-west-2.amazonaws.com/ext-bucket/data/",
		ExternalSpec:           `{"format":"parquet","extfs":{"region":"us-west-2","use_ssl":"true","cloud_provider":"aws"}}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "vec", ExternalField: "vec_col"},
			},
		},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	// Parse the spec so the balance path has an in-memory struct to work with.
	parsed, err := externalspec.ParseExternalSpec(req.GetExternalSpec())
	s.Require().NoError(err)
	task.parsedSpec = parsed

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, sc *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()

	var capturedStorageConfig *indexpb.StorageConfig
	var capturedExternalSpec string
	var capturedSchema *schemapb.CollectionSchema
	m2 := mockey.Mock(packed.SampleExternalFieldSizes).
		To(func(manifestPath string, rows int, collectionID int64, externalSource, externalSpec string, schema *schemapb.CollectionSchema, storageConfig *indexpb.StorageConfig) (map[string]int64, error) {
			capturedSchema = schema
			capturedStorageConfig = storageConfig
			capturedExternalSpec = externalSpec
			return map[string]int64{"vec_col": 3072}, nil
		}).Build()
	defer m2.UnPatch()

	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: 500},
	}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.NoError(err)
	s.Len(result, 1)

	// Verify storageConfig was passed through (not nil)
	s.NotNil(capturedStorageConfig, "storageConfig must be passed to SampleExternalFieldSizes")
	s.Equal(expectedStorageConfig.GetAddress(), capturedStorageConfig.GetAddress())
	s.Equal(expectedStorageConfig.GetBucketName(), capturedStorageConfig.GetBucketName())
	s.Equal(expectedStorageConfig.GetStorageType(), capturedStorageConfig.GetStorageType())
	s.Equal(req.GetSchema(), capturedSchema, "schema must be passed to SampleExternalFieldSizes")

	// Verify raw externalSpec JSON is forwarded so C++ InjectExternalSpecProperties
	// can derive extfs.* overrides.
	s.Equal(req.GetExternalSpec(), capturedExternalSpec)
}

// TestBalanceFragmentsToSegments_NilSpecExtfsWhenNoExtfsInSpec verifies that
// when ExternalSpec has no extfs overrides (same-bucket scenario), specExtfs
// is empty but storageConfig is still passed.
func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_NilSpecExtfsWhenNoExtfsInSpec() {
	paramtable.Init()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:           s.collectionID,
		TaskID:                 s.taskID,
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
		StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
		ExternalSource:         "/local/data/",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", ExternalField: "text_col"},
			},
		},
	}

	task := s.newTask(ctx, req)
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = task.preallocatedIDRange.Begin
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

	m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
		To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, sc *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
			return fmt.Sprintf("%s/manifest.json", basePath), nil
		}).Build()
	defer m1.UnPatch()

	var capturedStorageConfig *indexpb.StorageConfig
	var capturedExternalSpec string
	m2 := mockey.Mock(packed.SampleExternalFieldSizes).
		To(func(manifestPath string, rows int, collectionID int64, externalSource, externalSpec string, schema *schemapb.CollectionSchema, storageConfig *indexpb.StorageConfig) (map[string]int64, error) {
			capturedStorageConfig = storageConfig
			capturedExternalSpec = externalSpec
			return map[string]int64{"text_col": 64}, nil
		}).Build()
	defer m2.UnPatch()

	fragments := []packed.Fragment{
		{FragmentID: 1, RowCount: 100},
	}

	result, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.NoError(err)
	s.Len(result, 1)

	// storageConfig is always passed
	s.NotNil(capturedStorageConfig)
	s.Equal("local", capturedStorageConfig.GetStorageType())

	// Same-bucket: externalSpec has no extfs → C++ inject is a no-op.
	s.Equal(req.GetExternalSpec(), capturedExternalSpec)
}

func TestRefreshExternalCollectionTaskSuite(t *testing.T) {
	suite.Run(t, new(RefreshExternalCollectionTaskSuite))
}

func (s *RefreshExternalCollectionTaskSuite) TestSumFieldSizesOrdinaryStructProjection() {
	schema := &schemapb.CollectionSchema{
		ExternalSource: "s3://bucket/data", ExternalSpec: `{"format":"parquet"}`,
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{Name: "items", ExternalField: "raw_items", FieldID: 100, Fields: []*schemapb.FieldSchema{
			{Name: "items[a]", FieldID: 101, ExternalField: "raw_items[a]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			{Name: "items[b]", FieldID: 102, ExternalField: "raw_items[b]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
		}}},
	}
	s.Equal(int64(48), sumFieldSizes(map[string]int64{"raw_items[a]": 16, "raw_items[b]": 32, "raw_items[ignored]": 100}, schema))
}

// A DV update can replace visible rows without changing the path or row count.
// Segment reuse must consume the persisted snapshot-sensitive fragment identity.
func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegments_DeltaSnapshotChange() {
	ctx := context.Background()
	old := packed.Fragment{
		FilePath: "s3://bucket/table/data.parquet", EndRow: 10, RowCount: 10,
		Properties: map[string]string{"metadata": `{"version":1,"table_uri":"s3://bucket/table/","snapshot_version":0}`, "file_size": "123"},
	}
	req := &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID, TaskID: s.taskID,
		ExternalSpec:    `{"format":"deltalake-table"}`,
		CurrentSegments: []*datapb.SegmentInfo{{ID: 1, CollectionID: s.collectionID, NumOfRows: 10}},
	}
	task := s.newTask(ctx, req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: externalspec.FormatDeltaLakeTable}
	current := packed.SegmentFragments{1: []packed.Fragment{old}}
	_, err := task.organizeSegments(ctx, current, []packed.Fragment{old})
	s.NoError(err)
	s.Equal([]int64{1}, task.GetKeptSegmentIDs())
	next := old
	next.Properties = map[string]string{"metadata": `{"version":1,"table_uri":"s3://bucket/table/","snapshot_version":1}`, "file_size": "123"}
	rebuilt := false
	patch := mockey.Mock(mockey.GetMethod(task, "balanceFragmentsToSegments")).To(func(ctx context.Context, fragments []packed.Fragment) ([]*datapb.SegmentInfo, error) {
		rebuilt = true
		s.Equal([]packed.Fragment{next}, fragments)
		return []*datapb.SegmentInfo{{ID: 2, CollectionID: s.collectionID, NumOfRows: 10}}, nil
	}).Build()
	defer patch.UnPatch()
	result, err := task.organizeSegments(ctx, current, []packed.Fragment{next})
	s.NoError(err)
	s.True(rebuilt)
	s.Empty(task.GetKeptSegmentIDs())
	s.Len(result, 1)
	s.Equal(int64(2), result[0].GetID())
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegmentsChecksStructInLaterFile() {
	ctx := s.T().Context()
	dir := s.T().TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir, BucketName: dir}
	writeFile := func(file string, rows int, children ...string) packed.Fragment {
		fields := make([]arrow.Field, 0, len(children))
		for _, child := range children {
			fields = append(fields, arrow.Field{Name: child, Type: arrow.PrimitiveTypes.Int64})
		}
		schema := arrow.NewSchema([]arrow.Field{{Name: "source", Type: arrow.ListOf(arrow.StructOf(fields...))}}, nil)
		builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		defer builder.Release()
		list := builder.Field(0).(*array.ListBuilder)
		items := list.ValueBuilder().(*array.StructBuilder)
		for i := 0; i < rows; i++ {
			list.Append(true)
			items.Append(true)
			for j := range children {
				items.FieldBuilder(j).(*array.Int64Builder).Append(int64(i))
			}
		}
		record := builder.NewRecord()
		defer record.Release()
		table := array.NewTableFromRecords(schema, []arrow.Record{record})
		defer table.Release()
		var buf bytes.Buffer
		s.Require().NoError(pqarrow.WriteTable(table, &buf, 128, nil, pqarrow.DefaultWriterProps()))
		s.Require().NoError(os.WriteFile(file, buf.Bytes(), 0o600))
		return packed.Fragment{FilePath: file, EndRow: int64(rows), RowCount: int64(rows)}
	}
	first := writeFile(filepath.Join(dir, "first.parquet"), 120, "a", "b")
	for _, tc := range []struct {
		name         string
		children     []string
		missingChild bool
		startRow     int64
	}{
		{name: "missing child", children: []string{"a"}, missingChild: true},
		{name: "extra child and nonzero slice offset", children: []string{"a", "b", "c"}, startRow: 2},
	} {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()
			second := writeFile(filepath.Join(dir, "second.parquet"), 10, tc.children...)
			second.StartRow = tc.startRow
			second.RowCount -= tc.startRow
			fragments := []packed.Fragment{first, second}
			rows := first.RowCount + second.RowCount
			parent := &schemapb.StructArrayFieldSchema{FieldID: 100, Name: "items", ExternalField: "source", Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "items[a]", ExternalField: "source[a]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			}}
			schema := &schemapb.CollectionSchema{Version: 1, ExternalSpec: `{"format":"parquet"}`, StructArrayFields: []*schemapb.StructArrayFieldSchema{parent}}
			base := filepath.Join(dir, "segment")
			initial, err := packed.CreateSegmentManifestWithBasePathAndExtfs(ctx, base, "parquet", []string{"source"}, fragments, cfg, packed.ExternalSpecContext{StructBindings: packed.BuildExternalStructBindings(schema)})
			s.Require().NoError(err)
			seg := &datapb.SegmentInfo{
				ID: 10, ManifestPath: initial, SchemaVersion: 1, NumOfRows: rows, StorageVersion: storage.StorageV3,
				Binlogs: buildFakeBinlogs(10, rows, 8*rows, schema, "parquet"),
			}
			schema.Version++
			parent.Fields = append(parent.Fields, &schemapb.FieldSchema{
				FieldID: 102, Name: "items[b]", ExternalField: "source[b]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.StructSubFieldAddedKey, Value: "true"}},
			})
			task := s.newTask(ctx, &datapb.RefreshExternalCollectionTaskRequest{Schema: schema, CurrentSegments: []*datapb.SegmentInfo{seg}, StorageConfig: cfg, ExternalSpec: schema.ExternalSpec})
			task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
			_, err = task.organizeSegments(ctx, packed.SegmentFragments{seg.ID: fragments}, fragments)

			if tc.missingChild {
				s.Require().ErrorContains(err, "child 'b' not found")
				s.Empty(task.GetUpdatedSegments())
				_, err = packed.GetManifestStats(packed.MarshalManifestPath(base, 2), cfg)
				s.Error(err, "validating a binding must not create a revision on failure")
				return
			}
			s.Require().NoError(err)
			s.Require().Len(task.GetUpdatedSegments(), 1)
			_, missing, err := packed.ManifestMissingColumnsAndStructBindings(ctx, task.GetUpdatedSegments()[0].ManifestPath, cfg, nil, packed.BuildExternalStructBindings(schema), packed.HasAddedExternalStructSubField(schema))
			s.Require().NoError(err)
			s.False(missing)
		})
	}
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegmentsValidatesAllStructSegments() {
	ctx := context.Background()
	dir := s.T().TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir, BucketName: dir}
	writeFile := func(file string, rows int, children ...string) packed.Fragment {
		fields := make([]arrow.Field, 0, len(children))
		for _, child := range children {
			fields = append(fields, arrow.Field{Name: child, Type: arrow.PrimitiveTypes.Int64})
		}
		arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "source", Type: arrow.ListOf(arrow.StructOf(fields...))}}, nil)
		builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
		defer builder.Release()
		list := builder.Field(0).(*array.ListBuilder)
		items := list.ValueBuilder().(*array.StructBuilder)
		for i := 0; i < rows; i++ {
			list.Append(true)
			items.Append(true)
			for j := range children {
				items.FieldBuilder(j).(*array.Int64Builder).Append(int64(i))
			}
		}
		record := builder.NewRecord()
		defer record.Release()
		table := array.NewTableFromRecords(arrowSchema, []arrow.Record{record})
		defer table.Release()
		var buf bytes.Buffer
		s.Require().NoError(pqarrow.WriteTable(table, &buf, 128, nil, pqarrow.DefaultWriterProps()))
		s.Require().NoError(os.WriteFile(file, buf.Bytes(), 0o600))
		return packed.Fragment{FilePath: file, EndRow: int64(rows), RowCount: int64(rows)}
	}
	// Two 10-row files with TargetRowsPerSegment=10 pack into two distinct segments.
	// Segment 0 has both a and b; Segment 1 is missing b.
	first := writeFile(filepath.Join(dir, "seg0.parquet"), 10, "a", "b")
	second := writeFile(filepath.Join(dir, "seg1.parquet"), 10, "a")
	parent := &schemapb.StructArrayFieldSchema{
		FieldID: 100, Name: "items", ExternalField: "source",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "items[a]", ExternalField: "source[a]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			{
				FieldID: 102, Name: "items[b]", ExternalField: "source[b]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.StructSubFieldAddedKey, Value: "true"}},
			},
		},
	}
	schema := &schemapb.CollectionSchema{Version: 2, ExternalSpec: `{"format":"parquet"}`, StructArrayFields: []*schemapb.StructArrayFieldSchema{parent}}
	orig := paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.GetValue()
	defer paramtable.Get().Save(paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.Key, orig)
	for _, samplePerSeg := range []bool{false, true} {
		s.Run(fmt.Sprintf("samplePerSegment=%v", samplePerSeg), func() {
			paramtable.Get().Save(paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.Key, fmt.Sprintf("%v", samplePerSeg))
			req := &datapb.RefreshExternalCollectionTaskRequest{
				CollectionID:         1,
				PartitionID:          2,
				Schema:               schema,
				StorageConfig:        cfg,
				ExternalSpec:         schema.ExternalSpec,
				TargetRowsPerSegment: 10,
				PreAllocatedSegmentIds: &datapb.IDRange{
					Begin: 100,
					End:   110,
				},
			}
			task := s.newTask(ctx, req)
			task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
			task.columns = []string{"source"}
			task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
			task.nextAllocID = req.GetPreAllocatedSegmentIds().GetBegin()
			segs, err := task.balanceFragmentsToSegments(ctx, []packed.Fragment{first, second})
			s.Require().ErrorContains(err, "child 'b' not found")
			s.Empty(segs)
		})
	}

	s.Run("without_added_subfield_keeps_baseline_single_segment_sampling", func() {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.Key, "false")
		initialParent := &schemapb.StructArrayFieldSchema{
			FieldID: 100, Name: "items", ExternalField: "source",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "items[a]", ExternalField: "source[a]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
				{FieldID: 102, Name: "items[b]", ExternalField: "source[b]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			},
		}
		initialSchema := &schemapb.CollectionSchema{Version: 1, ExternalSpec: `{"format":"parquet"}`, StructArrayFields: []*schemapb.StructArrayFieldSchema{initialParent}}
		req := &datapb.RefreshExternalCollectionTaskRequest{
			CollectionID:           1,
			PartitionID:            2,
			Schema:                 initialSchema,
			StorageConfig:          cfg,
			ExternalSpec:           initialSchema.ExternalSpec,
			TargetRowsPerSegment:   10,
			PreAllocatedSegmentIds: &datapb.IDRange{Begin: 200, End: 210},
		}
		task := s.newTask(ctx, req)
		task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
		task.columns = []string{"source"}
		task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
		task.nextAllocID = req.GetPreAllocatedSegmentIds().GetBegin()
		segs, err := task.balanceFragmentsToSegments(ctx, []packed.Fragment{first, second})
		s.Require().NoError(err)
		s.Len(segs, 2)
	})
}

func writeTestOrdinaryStructParquet(s *RefreshExternalCollectionTaskSuite, file string, rows int, children ...string) packed.Fragment {
	fields := make([]arrow.Field, 0, len(children))
	for _, child := range children {
		fields = append(fields, arrow.Field{Name: child, Type: arrow.PrimitiveTypes.Int64})
	}
	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "source", Type: arrow.ListOf(arrow.StructOf(fields...))}}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()
	list := builder.Field(0).(*array.ListBuilder)
	items := list.ValueBuilder().(*array.StructBuilder)
	for i := 0; i < rows; i++ {
		list.Append(true)
		items.Append(true)
		for j := range children {
			items.FieldBuilder(j).(*array.Int64Builder).Append(int64(i))
		}
	}
	record := builder.NewRecord()
	defer record.Release()
	table := array.NewTableFromRecords(arrowSchema, []arrow.Record{record})
	defer table.Release()
	var buf bytes.Buffer
	s.Require().NoError(pqarrow.WriteTable(table, &buf, 128, nil, pqarrow.DefaultWriterProps()))
	s.Require().NoError(os.WriteFile(file, buf.Bytes(), 0o600))
	return packed.Fragment{FilePath: file, EndRow: int64(rows), RowCount: int64(rows)}
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegmentsLegacyStructManifestAfterRestart() {
	ctx := context.Background()
	dir := s.T().TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir, BucketName: dir}
	fragments := []packed.Fragment{writeTestOrdinaryStructParquet(s, filepath.Join(dir, "source.parquet"), 5, "a", "b")}
	parent := &schemapb.StructArrayFieldSchema{
		FieldID: 100, Name: "items", ExternalField: "source",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "items[a]", ExternalField: "source[a]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
		},
	}
	schema := &schemapb.CollectionSchema{Version: 1, ExternalSpec: `{"format":"parquet"}`, StructArrayFields: []*schemapb.StructArrayFieldSchema{parent}}
	legacy, err := packed.CreateManifestForSegment(filepath.Join(dir, "legacy_seg"), []string{"source"}, "parquet", fragments, cfg)
	s.Require().NoError(err)
	seg := &datapb.SegmentInfo{ID: 10, ManifestPath: legacy, SchemaVersion: 1, NumOfRows: 5, StorageVersion: storage.StorageV3}
	task := s.newTask(ctx, &datapb.RefreshExternalCollectionTaskRequest{Schema: schema, CurrentSegments: []*datapb.SegmentInfo{seg}, StorageConfig: cfg, ExternalSpec: schema.ExternalSpec})
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	failIfSampled := mockey.Mock(packed.SampleExternalFieldSizes).Return(nil, merr.WrapErrServiceInternalMsg("legacy no-op must not re-sample")).Build()
	_, err = task.organizeSegments(ctx, packed.SegmentFragments{seg.ID: fragments}, fragments)
	failIfSampled.UnPatch()
	s.Require().NoError(err)
	s.Empty(task.GetUpdatedSegments(), "unchanged legacy manifest must not be rewritten after restart")
	s.Equal([]int64{seg.ID}, task.GetKeptSegmentIDs())

	schema.Version = 2
	parent.Fields = append(parent.Fields, &schemapb.FieldSchema{
		FieldID: 102, Name: "items[b]", ExternalField: "source[b]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.StructSubFieldAddedKey, Value: "true"}},
	})
	task2 := s.newTask(ctx, &datapb.RefreshExternalCollectionTaskRequest{Schema: schema, CurrentSegments: []*datapb.SegmentInfo{seg}, StorageConfig: cfg, ExternalSpec: schema.ExternalSpec})
	task2.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	_, err = task2.organizeSegments(ctx, packed.SegmentFragments{seg.ID: fragments}, fragments)
	s.Require().NoError(err)
	s.Require().Len(task2.GetUpdatedSegments(), 1)
	_, missing, err := packed.ManifestMissingColumnsAndStructBindings(ctx, task2.GetUpdatedSegments()[0].ManifestPath, cfg, nil, packed.BuildExternalStructBindings(schema), true)
	s.Require().NoError(err)
	s.False(missing)
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegmentsHealsMixedVersionStructSegmentWithChildFields() {
	ctx := context.Background()
	dir := s.T().TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir, BucketName: dir}
	fragments := []packed.Fragment{writeTestOrdinaryStructParquet(s, filepath.Join(dir, "source.parquet"), 5, "a", "b")}
	parent := &schemapb.StructArrayFieldSchema{
		FieldID: 100, Name: "items", ExternalField: "source",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "items[a]", ExternalField: "source[a]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			{
				FieldID: 102, Name: "items[b]", ExternalField: "source[b]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.StructSubFieldAddedKey, Value: "true"}},
			},
		},
	}
	schema := &schemapb.CollectionSchema{Version: 2, ExternalSpec: `{"format":"parquet"}`, StructArrayFields: []*schemapb.StructArrayFieldSchema{parent}}
	manifest, err := packed.CreateManifestForSegment(filepath.Join(dir, "mixed_seg"), []string{"source"}, "parquet", fragments, cfg)
	s.Require().NoError(err)
	seg := &datapb.SegmentInfo{
		ID:             11,
		ManifestPath:   manifest,
		SchemaVersion:  2,
		NumOfRows:      5,
		StorageVersion: storage.StorageV3,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID:     0,
			ChildFields: []int64{101, 102},
			Binlogs:     []*datapb.Binlog{{EntriesNum: 5}},
		}},
	}
	task := s.newTask(ctx, &datapb.RefreshExternalCollectionTaskRequest{
		Schema:          schema,
		CurrentSegments: []*datapb.SegmentInfo{seg},
		StorageConfig:   cfg,
		ExternalSpec:    schema.ExternalSpec,
	})
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	task.columns = []string{"source"}
	currentFragments, err := task.buildCurrentSegmentFragments(ctx)
	s.Require().NoError(err)
	failSecondManifestOpen := mockey.Mock(packed.ManifestMissingColumnsAndStructBindings).
		Return(nil, false, merr.WrapErrServiceInternalMsg("must not reopen manifest when pre-checked")).Build()
	failMissingColsOpen := mockey.Mock(packed.ManifestMissingColumns).
		Return(nil, merr.WrapErrServiceInternalMsg("must not reopen manifest for physical columns when pre-checked")).Build()
	_, err = task.organizeSegments(ctx, currentFragments, fragments)
	failMissingColsOpen.UnPatch()
	failSecondManifestOpen.UnPatch()
	s.Require().NoError(err)
	s.Require().Len(task.GetUpdatedSegments(), 1, "segment with ChildFields but missing manifest bindings must be healed")
	healedManifest := task.GetUpdatedSegments()[0].ManifestPath
	_, missing, err := packed.ManifestMissingColumnsAndStructBindings(ctx, healedManifest, cfg, nil, packed.BuildExternalStructBindings(schema), true)
	s.Require().NoError(err)
	s.False(missing)

	restartedSeg := &datapb.SegmentInfo{
		ID:             11,
		ManifestPath:   healedManifest,
		SchemaVersion:  2,
		NumOfRows:      5,
		StorageVersion: storage.StorageV3,
	}
	restartedTask := s.newTask(ctx, &datapb.RefreshExternalCollectionTaskRequest{
		Schema:          schema,
		CurrentSegments: []*datapb.SegmentInfo{restartedSeg},
		StorageConfig:   cfg,
		ExternalSpec:    schema.ExternalSpec,
	})
	restartedTask.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	restartedTask.columns = []string{"source"}
	restartedFragments, err := restartedTask.buildCurrentSegmentFragments(ctx)
	s.Require().NoError(err)
	failSecondManifestOpen = mockey.Mock(packed.ManifestMissingColumnsAndStructBindings).
		Return(nil, false, merr.WrapErrServiceInternalMsg("must not reopen manifest after restart")).Build()
	failMissingColsOpen = mockey.Mock(packed.ManifestMissingColumns).
		Return(nil, merr.WrapErrServiceInternalMsg("must not reopen manifest for physical columns after restart")).Build()
	_, err = restartedTask.organizeSegments(ctx, restartedFragments, fragments)
	failMissingColsOpen.UnPatch()
	failSecondManifestOpen.UnPatch()
	s.Require().NoError(err)
	s.Empty(restartedTask.GetUpdatedSegments())
	s.Equal([]int64{restartedSeg.ID}, restartedTask.GetKeptSegmentIDs())
}

func (s *RefreshExternalCollectionTaskSuite) TestValidateExternalStructFilesDeduplicatesAndHonorsCancel() {
	dir := s.T().TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir, BucketName: dir}
	good := writeTestOrdinaryStructParquet(s, filepath.Join(dir, "shared.parquet"), 10, "a", "b")
	bad := writeTestOrdinaryStructParquet(s, filepath.Join(dir, "missing.parquet"), 10, "a")

	parent := &schemapb.StructArrayFieldSchema{
		FieldID: 100, Name: "items", ExternalField: "source",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "items[a]", ExternalField: "source[a]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			{
				FieldID: 102, Name: "items[b]", ExternalField: "source[b]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.StructSubFieldAddedKey, Value: "true"}},
			},
		},
	}
	schema := &schemapb.CollectionSchema{Version: 2, ExternalSpec: `{"format":"parquet"}`, StructArrayFields: []*schemapb.StructArrayFieldSchema{parent}}

	slice1 := packed.Fragment{FilePath: good.FilePath, StartRow: 0, EndRow: 5, RowCount: 5}
	slice2 := packed.Fragment{FilePath: good.FilePath, StartRow: 5, EndRow: 10, RowCount: 5}
	s.Equal(
		packed.ExternalStructFileValidationKey("parquet", slice1),
		packed.ExternalStructFileValidationKey("parquet", slice2),
	)
	s.NoError(packed.ValidateExternalStructFiles(context.Background(), "parquet", []packed.Fragment{slice1, slice2}, 1, "", schema.ExternalSpec, schema, cfg))

	err := packed.ValidateExternalStructFiles(context.Background(), "parquet", []packed.Fragment{slice1, slice2, bad}, 1, "", schema.ExternalSpec, schema, cfg)
	s.Require().ErrorContains(err, "child 'b' not found")

	task := s.newTask(context.Background(), &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:  1,
		Schema:        schema,
		StorageConfig: cfg,
		ExternalSpec:  schema.ExternalSpec,
	})
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	zeroSlice := packed.Fragment{FilePath: bad.FilePath, StartRow: 0, EndRow: 0, RowCount: 0}
	s.Require().NoError(task.validateAddedStructFilesOnce(context.Background(), []packed.Fragment{zeroSlice}))
	s.Require().ErrorContains(task.validateAddedStructFilesOnce(context.Background(), []packed.Fragment{bad}), "child 'b' not found")

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	err = packed.ValidateExternalStructFiles(canceledCtx, "parquet", []packed.Fragment{slice1}, 1, "", schema.ExternalSpec, schema, cfg)
	s.Require().ErrorIs(err, context.Canceled)
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegmentsPatchesRetainedStructSegmentsWithSingleSample() {
	ctx := context.Background()
	dir := s.T().TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir, BucketName: dir}

	origSamplePerSeg := paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.GetValue()
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.Key, "false")
	defer paramtable.Get().Save(paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.Key, origSamplePerSeg)

	parent := &schemapb.StructArrayFieldSchema{
		FieldID: 100, Name: "items", ExternalField: "source",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "items[a]", ExternalField: "source[a]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
		},
	}
	baseSchema := &schemapb.CollectionSchema{Version: 1, ExternalSpec: `{"format":"parquet"}`, StructArrayFields: []*schemapb.StructArrayFieldSchema{parent}}

	var currentSegs []*datapb.SegmentInfo
	currentFragments := make(packed.SegmentFragments, 3)
	var allFragments []packed.Fragment
	for idx := 0; idx < 3; idx++ {
		rows := 5 + idx*3
		frag := writeTestOrdinaryStructParquet(s, filepath.Join(dir, fmt.Sprintf("seg_%d.parquet", idx)), rows, "a", "b")
		segID := int64(50 + idx)
		mp, err := packed.CreateSegmentManifestWithBasePathAndExtfs(
			ctx,
			filepath.Join(dir, fmt.Sprintf("manifest_%d", idx)),
			"parquet",
			[]string{"source"},
			[]packed.Fragment{frag},
			cfg,
			packed.ExternalSpecContext{StructBindings: packed.BuildExternalStructBindings(baseSchema)},
		)
		s.Require().NoError(err)
		currentSegs = append(currentSegs, &datapb.SegmentInfo{
			ID:             segID,
			ManifestPath:   mp,
			SchemaVersion:  1,
			NumOfRows:      int64(rows),
			StorageVersion: storage.StorageV3,
			Binlogs:        buildFakeBinlogs(segID, int64(rows), int64(8*rows), baseSchema, "parquet"),
		})
		currentFragments[segID] = []packed.Fragment{frag}
		allFragments = append(allFragments, frag)
	}

	evolvedSchema := proto.Clone(baseSchema).(*schemapb.CollectionSchema)
	evolvedSchema.Version = 2
	evolvedSchema.StructArrayFields[0].Fields = append(evolvedSchema.StructArrayFields[0].Fields, &schemapb.FieldSchema{
		FieldID: 102, Name: "items[b]", ExternalField: "source[b]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.StructSubFieldAddedKey, Value: "true"}},
	})

	var sampleCalls atomic.Int32
	mockSample := mockey.Mock(packed.SampleExternalFieldSizes).To(func(
		string, int, int64, string, string, *schemapb.CollectionSchema, *indexpb.StorageConfig,
	) (map[string]int64, error) {
		sampleCalls.Add(1)
		return map[string]int64{"source[a]": 8, "source[b]": 16}, nil
	}).Build()
	defer mockSample.UnPatch()

	task := s.newTask(ctx, &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:    1,
		PartitionID:     2,
		Schema:          evolvedSchema,
		CurrentSegments: currentSegs,
		StorageConfig:   cfg,
		ExternalSpec:    evolvedSchema.ExternalSpec,
	})
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	task.columns = []string{"source"}

	_, err := task.organizeSegments(ctx, currentFragments, allFragments)
	s.Require().NoError(err)
	s.Equal(int32(1), sampleCalls.Load(), "samplePerSegment=false must sample row sizes only once across retained segments")
	updated := task.GetUpdatedSegments()
	s.Require().Len(updated, 3)
	for idx, seg := range updated {
		expectedRows := int64(5 + idx*3)
		s.Equal(int64(50+idx), seg.GetID())
		s.Equal(int32(2), seg.GetSchemaVersion())
		s.Equal(24*expectedRows, seg.GetBinlogs()[0].GetBinlogs()[0].GetMemorySize())
		_, missing, err := packed.ManifestMissingColumnsAndStructBindings(ctx, seg.GetManifestPath(), cfg, nil, packed.BuildExternalStructBindings(evolvedSchema), true)
		s.Require().NoError(err)
		s.False(missing)
	}
}

func (s *RefreshExternalCollectionTaskSuite) TestOrganizeSegmentsSamplesEverySegmentWithMissingPhysicalColumns() {
	ctx := context.Background()
	dir := s.T().TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir, BucketName: dir}

	origSamplePerSeg := paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.GetValue()
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.Key, "false")
	defer paramtable.Get().Save(paramtable.Get().QueryNodeCfg.ExternalCollectionSamplePerSegment.Key, origSamplePerSeg)

	baseSchema := &schemapb.CollectionSchema{
		Version:      1,
		ExternalSpec: `{"format":"parquet"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "c1", ExternalField: "c1", DataType: schemapb.DataType_Int64},
		},
	}

	var currentSegs []*datapb.SegmentInfo
	currentFragments := make(packed.SegmentFragments, 2)
	var allFragments []packed.Fragment
	for idx := 0; idx < 2; idx++ {
		frag := packed.Fragment{
			FilePath: filepath.Join(dir, fmt.Sprintf("top_%d.parquet", idx)),
			StartRow: 0,
			EndRow:   5,
			RowCount: 5,
		}
		segID := int64(60 + idx)
		mp, err := packed.CreateManifestForSegment(
			filepath.Join(dir, fmt.Sprintf("top_manifest_%d", idx)),
			[]string{"c1"},
			"parquet",
			[]packed.Fragment{frag},
			cfg,
		)
		s.Require().NoError(err)
		currentSegs = append(currentSegs, &datapb.SegmentInfo{
			ID:             segID,
			ManifestPath:   mp,
			SchemaVersion:  1,
			NumOfRows:      5,
			StorageVersion: storage.StorageV3,
			Binlogs:        buildFakeBinlogs(segID, 5, 40, baseSchema, "parquet"),
		})
		currentFragments[segID] = []packed.Fragment{frag}
		allFragments = append(allFragments, frag)
	}

	evolvedSchema := proto.Clone(baseSchema).(*schemapb.CollectionSchema)
	evolvedSchema.Version = 2
	evolvedSchema.Fields = append(evolvedSchema.Fields, &schemapb.FieldSchema{
		FieldID: 102, Name: "c2", ExternalField: "c2", DataType: schemapb.DataType_Int64, Nullable: true,
	})

	var sampleCalls atomic.Int32
	mockSample := mockey.Mock(packed.SampleExternalFieldSizes).To(func(
		string, int, int64, string, string, *schemapb.CollectionSchema, *indexpb.StorageConfig,
	) (map[string]int64, error) {
		sampleCalls.Add(1)
		return map[string]int64{"c1": 8, "c2": 8}, nil
	}).Build()
	defer mockSample.UnPatch()

	task := s.newTask(ctx, &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID:    1,
		PartitionID:     2,
		Schema:          evolvedSchema,
		CurrentSegments: currentSegs,
		StorageConfig:   cfg,
		ExternalSpec:    evolvedSchema.ExternalSpec,
	})
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	task.columns = []string{"c1", "c2"}

	_, err := task.organizeSegments(ctx, currentFragments, allFragments)
	s.Require().NoError(err)
	s.Equal(int32(2), sampleCalls.Load(), "segments with missing physical columns must each be sampled individually")
}

func (s *RefreshExternalCollectionTaskSuite) TestIsRetryableSegmentManifestErr() {
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	rawNoSuchUploadErr := packed.NewNoSuchUploadErrorForTest("ERROR: AwsErrorNoSuchUpload")
	s.True(packed.IsNoSuchUpload(rawNoSuchUploadErr))
	s.ErrorIs(rawNoSuchUploadErr, packed.ErrLoonTransient)

	noSuchUploadErr := merr.Wrap(rawNoSuchUploadErr, "close output writer")
	service503Err := merr.Wrap(
		merr.Wrapf(packed.ErrLoonTransient, "FFI operation failed (code=110): ERROR: StorageTransientService 503"),
		"close output writer",
	)
	embeddingRateLimitErr := merr.Wrap(
		merr.Wrap(merr.WrapErrServiceUnavailable("call service failed, 429"), "text embedding"),
		"execute functions",
	)
	s.False(isRetryableSegmentManifestErr(context.Background(), nil))
	s.False(isRetryableSegmentManifestErr(canceledCtx, noSuchUploadErr))
	s.False(isRetryableSegmentManifestErr(context.Background(), context.Canceled))
	s.False(isRetryableSegmentManifestErr(context.Background(), context.DeadlineExceeded))
	s.False(isRetryableSegmentManifestErr(context.Background(), merr.Wrap(packed.ErrLoonPermanent, "access denied")))
	s.False(isRetryableSegmentManifestErr(context.Background(), merr.WrapErrStorage(packed.ErrLoonPermanent, "commit manifest")))
	s.False(isRetryableSegmentManifestErr(context.Background(), merr.WrapErrParameterInvalidMsg("bad field")))
	s.False(isRetryableSegmentManifestErr(context.Background(), merr.WrapErrServiceInternalMsg("internal bug")))
	s.False(isRetryableSegmentManifestErr(context.Background(), embeddingRateLimitErr))
	s.False(isRetryableSegmentManifestErr(context.Background(), service503Err))
	s.False(isRetryableSegmentManifestErr(context.Background(), merr.WrapErrStorage(packed.ErrLoonTransient, "commit manifest")))
	s.False(isRetryableSegmentManifestErr(context.Background(), merr.Wrap(merr.ErrIoTooManyRequests, "throttled")))
	s.False(isRetryableSegmentManifestErr(context.Background(), merr.Wrap(merr.ErrIoUnexpectEOF, "read interrupted")))
	s.True(isRetryableSegmentManifestErr(context.Background(), noSuchUploadErr))
	s.True(isRetryableSegmentManifestErr(context.Background(), merr.WrapErrStorage(rawNoSuchUploadErr, "commit manifest")))
}

func (s *RefreshExternalCollectionTaskSuite) newFunctionRefreshTask(idBegin, idEnd int64) *RefreshExternalCollectionTask {
	schema := &schemapb.CollectionSchema{
		Version:      1,
		ExternalSpec: `{"format":"parquet"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
			{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
		},
	}
	req := &datapb.RefreshExternalCollectionTaskRequest{
		TaskID:                 100,
		CollectionID:           s.collectionID,
		PartitionID:            2000,
		ExternalSource:         "s3://bucket/data",
		ExternalSpec:           `{"format":"parquet"}`,
		Schema:                 schema,
		StorageConfig:          &indexpb.StorageConfig{RootPath: "files", StorageType: "minio"},
		PreAllocatedSegmentIds: &datapb.IDRange{Begin: idBegin, End: idEnd},
		TargetRowsPerSegment:   1000,
	}
	task := s.newTask(context.Background(), req)
	task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}
	task.columns = []string{"text_col"}
	task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
	task.nextAllocID = req.GetPreAllocatedSegmentIds().GetBegin()
	task.segmentManifestRetrySleep = time.Millisecond
	return task
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_RetriesFunctionSegmentWithFreshIDOnNoSuchUpload() {
	const idBegin = int64(3000)
	task := s.newFunctionRefreshTask(idBegin, idBegin+10)
	fragments := []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 100, RowCount: 100}}

	// Run through the real ExecuteFunctionsForSegment and streamBatches path,
	// injecting AwsErrorNoSuchUpload only at the FFIPackedWriter.Close boundary.
	var seenInputBasePaths []string
	mockCreateInput := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).To(func(
		_ context.Context, basePath string, _ string, _ []string, _ []packed.Fragment,
		_ *indexpb.StorageConfig, _ packed.ExternalSpecContext,
	) (string, error) {
		seenInputBasePaths = append(seenInputBasePaths, basePath)
		return packed.MarshalManifestPath(basePath, 1), nil
	}).Build()
	defer mockCreateInput.UnPatch()

	mockOpen := mockey.Mock(openInputReader).To(func(
		_ context.Context, _ *schemapb.CollectionSchema, _ string, _ *schemapb.CollectionSchema,
		_ *indexpb.StorageConfig, _ int64,
	) (storage.RecordReader, error) {
		return &fakeRecordReader{
			records: []storage.Record{s.makeStringStorageRecord(100, "text_col", []string{"hello"})},
		}, nil
	}).Build()
	defer mockOpen.UnPatch()

	var runCalls atomic.Int32
	mockRun := mockey.Mock(embedding.RunAll).To(func(
		_ context.Context, _ *schemapb.CollectionSchema, _ *storage.InsertData, _ embedding.RunOptions,
	) error {
		runCalls.Add(1)
		return nil
	}).Build()
	defer mockRun.UnPatch()
	mockAcc := mockey.Mock(accumulateBM25Stats).Return(nil).Build()
	defer mockAcc.UnPatch()
	mockWrite := mockey.Mock(writeOutputBatch).Return(nil).Build()
	defer mockWrite.UnPatch()

	var writerBasePaths []string
	var createdWriters []*packed.FFIPackedWriter
	mockNewWriter := mockey.Mock(packed.NewFFIPackedWriter).To(func(
		basePath string, _ *arrow.Schema, _ []storagecommon.ColumnGroup,
		_ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext, _ ...map[string]string,
	) (*packed.FFIPackedWriter, error) {
		w := &packed.FFIPackedWriter{}
		writerBasePaths = append(writerBasePaths, basePath)
		createdWriters = append(createdWriters, w)
		return w, nil
	}).Build()
	defer mockNewWriter.UnPatch()

	noSuchUploadErr := packed.NewNoSuchUploadErrorForTest("ERROR: AwsErrorNoSuchUpload")
	s.True(packed.IsNoSuchUpload(noSuchUploadErr))
	s.ErrorIs(noSuchUploadErr, packed.ErrLoonTransient)

	var closeCalls atomic.Int32
	mockClose := mockey.Mock((*packed.FFIPackedWriter).Close).To(func(w *packed.FFIPackedWriter) (packed.WriterOutput, error) {
		if closeCalls.Add(1) == 1 {
			return nil, noSuchUploadErr
		}
		return new(packed.ColumnGroups), nil
	}).Build()
	defer mockClose.UnPatch()

	var destroyedCount atomic.Int32
	mockDestroy := mockey.Mock((*packed.FFIPackedWriter).Destroy).To(func(*packed.FFIPackedWriter) {
		destroyedCount.Add(1)
	}).Build()
	defer mockDestroy.UnPatch()

	var statsBasePaths []string
	mockStats := mockey.Mock(appendBM25Stats).To(func(
		_ context.Context, _ map[int64]*storage.BM25Stats, _ *indexpb.StorageConfig, basePath string, _ *packed.ManifestUpdates,
	) error {
		statsBasePaths = append(statsBasePaths, basePath)
		return nil
	}).Build()
	defer mockStats.UnPatch()

	var committedInputManifests []string
	mockCommit := mockey.Mock(packed.CommitManifestUpdates).To(func(
		baseManifestPath string, _ *indexpb.StorageConfig, _ *packed.ManifestUpdates,
	) (string, error) {
		committedInputManifests = append(committedInputManifests, baseManifestPath)
		basePath, _, err := packed.UnmarshalManifestPath(baseManifestPath)
		if err != nil {
			return "", err
		}
		return packed.MarshalManifestPath(basePath, 2), nil
	}).Build()
	defer mockCommit.UnPatch()

	var sampledManifest string
	mockSample := mockey.Mock(packed.SampleExternalFieldSizes).To(func(
		manifestPath string, _ int, _ int64, _ string, _ string, _ *schemapb.CollectionSchema, _ *indexpb.StorageConfig,
	) (map[string]int64, error) {
		sampledManifest = manifestPath
		return map[string]int64{"text_col": 32}, nil
	}).Build()
	defer mockSample.UnPatch()

	segs, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.Require().NoError(err)
	s.Require().Len(segs, 1)
	s.Require().Len(seenInputBasePaths, 2)
	s.Require().Len(writerBasePaths, 2)
	s.Require().Len(createdWriters, 2)
	initialSegID := idBegin
	initialBinlogID := idBegin + 1
	retrySegID := idBegin + 2
	s.NotSame(createdWriters[0], createdWriters[1], "retry must allocate a fresh FFIPackedWriter")
	s.Contains(writerBasePaths[0], fmt.Sprintf("/%d", initialSegID))
	s.Contains(writerBasePaths[1], fmt.Sprintf("/%d", retrySegID))
	s.Equal(int32(2), runCalls.Load(), "whole-segment rebuild on NoSuchUpload replays function execution")
	s.Equal(int32(2), closeCalls.Load())
	s.Equal(int32(2), destroyedCount.Load())
	s.Equal([]string{writerBasePaths[1]}, statsBasePaths, "failed attempt must not publish BM25 stats")
	s.Equal([]string{packed.MarshalManifestPath(writerBasePaths[1], 1)}, committedInputManifests, "failed attempt must not commit output manifest")
	s.Equal(retrySegID, segs[0].GetID())
	s.Equal(packed.MarshalManifestPath(writerBasePaths[1], 2), segs[0].GetManifestPath())
	s.Equal(segs[0].GetManifestPath(), sampledManifest)
	s.Equal(initialBinlogID, segs[0].GetBinlogs()[0].GetBinlogs()[0].GetLogID())
	s.Equal(retrySegID+1, task.nextAllocID)
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_RetriesNonFunctionSegmentWithFreshID() {
	const idBegin = int64(4000)
	task := s.newFunctionRefreshTask(idBegin, idBegin+10)
	task.req.Schema.Functions = nil
	task.req.Schema.Fields = task.req.Schema.Fields[:1]
	fragments := []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 50, RowCount: 50}}

	var seenBasePaths []string
	mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).To(func(
		_ context.Context, basePath string, _ string, _ []string, _ []packed.Fragment,
		_ *indexpb.StorageConfig, _ packed.ExternalSpecContext,
	) (string, error) {
		seenBasePaths = append(seenBasePaths, basePath)
		if len(seenBasePaths) == 1 {
			return "", merr.WrapErrStorage(packed.NewNoSuchUploadErrorForTest("ERROR: AwsErrorNoSuchUpload"), "loon_transaction_commit failed")
		}
		return packed.MarshalManifestPath(basePath, 1), nil
	}).Build()
	defer mockCreate.UnPatch()

	mockSample := mockey.Mock(packed.SampleExternalFieldSizes).Return(map[string]int64{"text_col": 16}, nil).Build()
	defer mockSample.UnPatch()

	segs, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.Require().NoError(err)
	s.Require().Len(segs, 1)
	s.Len(seenBasePaths, 2)
	s.Contains(seenBasePaths[0], fmt.Sprintf("/%d", idBegin))
	s.Contains(seenBasePaths[1], fmt.Sprintf("/%d", idBegin+2))
	s.Equal(idBegin+2, segs[0].GetID())
	s.Equal(idBegin+3, task.nextAllocID)
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_DoesNotRetryNonStorageErrors() {
	cases := []struct {
		name string
		err  error
	}{
		{
			name: "loon permanent error",
			err:  merr.Wrap(merr.Wrapf(packed.ErrLoonPermanent, "FFI operation failed (code=105): AccessDenied"), "close output writer"),
		},
		{
			name: "input error",
			err:  merr.WrapErrParameterInvalidMsg("missing external field"),
		},
		{
			name: "text embedding service unavailable",
			err:  merr.Wrap(merr.Wrap(merr.WrapErrServiceUnavailable("call service failed, 429"), "text embedding"), "execute functions"),
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			task := s.newFunctionRefreshTask(3000, 3010)
			fragments := []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 100, RowCount: 100}}

			var calls atomic.Int32
			mockExec := mockey.Mock(ExecuteFunctionsForSegment).To(func(
				_ context.Context, _ *schemapb.CollectionSchema, _ []packed.Fragment, _ string,
				_ *indexpb.StorageConfig, _ int64, _ int64, _ string, _ string,
			) (string, error) {
				calls.Add(1)
				return "", tc.err
			}).Build()
			defer mockExec.UnPatch()

			segs, err := task.balanceFragmentsToSegments(context.Background(), fragments)
			s.Error(err)
			s.ErrorIs(err, tc.err)
			s.Nil(segs)
			s.Equal(int32(1), calls.Load())
			s.Equal(int64(3002), task.nextAllocID)
		})
	}
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_RetryBudgetExhausted() {
	task := s.newFunctionRefreshTask(3000, 3010)
	fragments := []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 100, RowCount: 100}}

	var seenSegIDs []int64
	mockExec := mockey.Mock(ExecuteFunctionsForSegment).To(func(
		_ context.Context, _ *schemapb.CollectionSchema, _ []packed.Fragment, _ string,
		_ *indexpb.StorageConfig, _ int64, segmentID int64, _ string, _ string,
	) (string, error) {
		seenSegIDs = append(seenSegIDs, segmentID)
		return "", merr.Wrap(
			packed.NewNoSuchUploadErrorForTest("ERROR: AwsErrorNoSuchUpload"),
			"close output writer",
		)
	}).Build()
	defer mockExec.UnPatch()

	segs, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.Error(err)
	s.True(packed.IsNoSuchUpload(err))
	s.ErrorIs(err, packed.ErrLoonTransient)
	s.Nil(segs)
	s.Equal([]int64{3000, 3002, 3003}, seenSegIDs)
	s.Equal(int64(3004), task.nextAllocID)
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_PreAllocatedIDExhaustedStopsRetry() {
	// Only 2 IDs pre-allocated (segmentID=5000, binlogLogID=5001): no spare ID for rebuild.
	task := s.newFunctionRefreshTask(5000, 5002)
	fragments := []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 100, RowCount: 100}}

	var seenSegIDs []int64
	mockExec := mockey.Mock(ExecuteFunctionsForSegment).To(func(
		_ context.Context, _ *schemapb.CollectionSchema, _ []packed.Fragment, _ string,
		_ *indexpb.StorageConfig, _ int64, segmentID int64, _ string, _ string,
	) (string, error) {
		seenSegIDs = append(seenSegIDs, segmentID)
		return "", merr.Wrap(packed.NewNoSuchUploadErrorForTest("ERROR: AwsErrorNoSuchUpload"), "close output writer")
	}).Build()
	defer mockExec.UnPatch()

	segs, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.Error(err)
	s.True(packed.IsNoSuchUpload(err))
	s.ErrorIs(err, packed.ErrLoonTransient)
	s.Nil(segs)
	s.Equal([]int64{5000}, seenSegIDs)
	s.Equal(int64(5002), task.nextAllocID)
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_ContextCanceledDuringRetryBackoff() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	task := s.newFunctionRefreshTask(6000, 6010)
	task.segmentManifestRetrySleep = 5 * time.Second
	fragments := []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 100, RowCount: 100}}

	var calls atomic.Int32
	mockExec := mockey.Mock(ExecuteFunctionsForSegment).To(func(
		_ context.Context, _ *schemapb.CollectionSchema, _ []packed.Fragment, _ string,
		_ *indexpb.StorageConfig, _ int64, _ int64, _ string, _ string,
	) (string, error) {
		calls.Add(1)
		go func() {
			time.Sleep(10 * time.Millisecond)
			cancel()
		}()
		return "", merr.Wrap(packed.NewNoSuchUploadErrorForTest("ERROR: AwsErrorNoSuchUpload"), "close output writer")
	}).Build()
	defer mockExec.UnPatch()

	segs, err := task.balanceFragmentsToSegments(ctx, fragments)
	s.ErrorIs(err, context.Canceled)
	s.Nil(segs)
	s.Equal(int32(1), calls.Load())
	s.Equal(int64(6002), task.nextAllocID, "canceled backoff must not consume a fresh segment ID")
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_ConcurrentRetriesAllocateUniqueIDs() {
	task := s.newFunctionRefreshTask(8000, 8020)
	task.req.TargetRowsPerSegment = 100
	fragments := []packed.Fragment{
		{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 100, RowCount: 100},
		{FilePath: "s3://bucket/data/b.parquet", StartRow: 0, EndRow: 100, RowCount: 100},
	}

	var mu sync.Mutex
	attemptsByFile := make(map[string]int)
	seenSegIDs := make(map[int64]int)
	mockExec := mockey.Mock(ExecuteFunctionsForSegment).To(func(
		_ context.Context, _ *schemapb.CollectionSchema, frags []packed.Fragment, _ string,
		_ *indexpb.StorageConfig, _ int64, segmentID int64, basePath string, _ string,
	) (string, error) {
		mu.Lock()
		seenSegIDs[segmentID]++
		attemptsByFile[frags[0].FilePath]++
		attempt := attemptsByFile[frags[0].FilePath]
		mu.Unlock()
		if attempt == 1 {
			return "", merr.Wrap(packed.NewNoSuchUploadErrorForTest("ERROR: AwsErrorNoSuchUpload"), "close output writer")
		}
		return packed.MarshalManifestPath(basePath, 2), nil
	}).Build()
	defer mockExec.UnPatch()

	mockSample := mockey.Mock(packed.SampleExternalFieldSizes).Return(map[string]int64{"text_col": 24}, nil).Build()
	defer mockSample.UnPatch()

	segs, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.Require().NoError(err)
	s.Require().Len(segs, 2)
	s.NotEqual(segs[0].GetID(), segs[1].GetID())
	s.Equal(4, len(seenSegIDs), "2 initial + 2 retried segment IDs must all be distinct")
	for segID, count := range seenSegIDs {
		s.Equal(1, count, "segment ID %d must never be reused across concurrent retries", segID)
	}
	s.Equal(int64(8006), task.nextAllocID)
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_PermanentFailureCancelsSiblingRetry() {
	task := s.newFunctionRefreshTask(9000, 9020)
	task.segmentManifestRetrySleep = 5 * time.Second
	task.req.TargetRowsPerSegment = 100
	// Put trans.parquet first so Await encounters its context.Canceled before
	// perm.parquet's terminal error, exercising cancellation replacement.
	fragments := []packed.Fragment{
		{FilePath: "s3://bucket/data/trans.parquet", StartRow: 0, EndRow: 100, RowCount: 100},
		{FilePath: "s3://bucket/data/perm.parquet", StartRow: 0, EndRow: 100, RowCount: 100},
	}

	transientEntered := make(chan struct{})
	var transientCalls atomic.Int32
	var waitTimedOut atomic.Bool
	mockExec := mockey.Mock(ExecuteFunctionsForSegment).To(func(
		_ context.Context, _ *schemapb.CollectionSchema, frags []packed.Fragment, _ string,
		_ *indexpb.StorageConfig, _ int64, _ int64, _ string, _ string,
	) (string, error) {
		if frags[0].FilePath == "s3://bucket/data/trans.parquet" {
			if transientCalls.Add(1) == 1 {
				close(transientEntered)
			}
			return "", merr.Wrap(packed.NewNoSuchUploadErrorForTest("ERROR: AwsErrorNoSuchUpload"), "close output writer")
		}
		select {
		case <-transientEntered:
		case <-time.After(5 * time.Second):
			waitTimedOut.Store(true)
		}
		return "", merr.Wrap(packed.ErrLoonPermanent, "access denied")
	}).Build()
	defer mockExec.UnPatch()

	start := time.Now()
	segs, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	elapsed := time.Since(start)
	s.Error(err)
	s.ErrorIs(err, packed.ErrLoonPermanent, "must surface the real terminal failure rather than sibling context.Canceled")
	s.Nil(segs)
	s.False(waitTimedOut.Load(), "sibling must observe transient worker start without timing out")
	s.Less(elapsed, 2*time.Second, "sibling retry backoff must abort immediately after terminal failure")
	s.Equal(int32(1), transientCalls.Load(), "sibling must not start a retry after phase cancellation")
	s.Equal(int64(9004), task.nextAllocID, "canceled sibling must not allocate a fresh segment ID")
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_RetryPreservesIndependentTimeoutAttribution() {
	task := s.newFunctionRefreshTask(9500, 9510)
	fragments := []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 100, RowCount: 100}}

	var seenSegIDs []int64
	mockExec := mockey.Mock(ExecuteFunctionsForSegment).To(func(
		_ context.Context, _ *schemapb.CollectionSchema, _ []packed.Fragment, _ string,
		_ *indexpb.StorageConfig, _ int64, segmentID int64, _ string, _ string,
	) (string, error) {
		seenSegIDs = append(seenSegIDs, segmentID)
		if len(seenSegIDs) == 1 {
			return "", merr.Wrap(packed.NewNoSuchUploadErrorForTest("ERROR: AwsErrorNoSuchUpload"), "close output writer")
		}
		return "", merr.Wrap(context.DeadlineExceeded, "text embedding")
	}).Build()
	defer mockExec.UnPatch()

	segs, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.Error(err)
	s.ErrorIs(err, context.DeadlineExceeded, "must preserve the retry attempt's independent timeout instead of returning the earlier transient storage error")
	s.Contains(err.Error(), "segment 9502")
	s.Nil(segs)
	s.Equal([]int64{9500, 9502}, seenSegIDs)
	s.Equal(int64(9503), task.nextAllocID)
}

func (s *RefreshExternalCollectionTaskSuite) TestExecuteFunctionsForSegment_StreamErrorDestroysWriterAndHonorsCancel() {
	s.Run("stream failure destroys writer", func() {
		ctx := context.Background()
		storageConfig := &indexpb.StorageConfig{RootPath: "files", StorageType: "local"}
		basePath := "files/insert_log/1000/2000/3000"
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
				{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			},
			Functions: []*schemapb.FunctionSchema{
				{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{100}, OutputFieldIds: []int64{101}},
			},
		}

		// Drive the real streamBatches loop via fakeRecordReader returning an error.
		reader := &fakeRecordReader{errs: []error{merr.Wrap(packed.ErrLoonTransient, "read failed")}}
		writer := &packed.FFIPackedWriter{}
		mockCreate := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).Return(packed.MarshalManifestPath(basePath, 1), nil).Build()
		defer mockCreate.UnPatch()
		mockOpen := mockey.Mock(openInputReader).Return(reader, nil).Build()
		defer mockOpen.UnPatch()
		mockWriter := mockey.Mock(packed.NewFFIPackedWriter).Return(writer, nil).Build()
		defer mockWriter.UnPatch()
		var destroyed atomic.Bool
		mockDestroy := mockey.Mock((*packed.FFIPackedWriter).Destroy).To(func(*packed.FFIPackedWriter) {
			destroyed.Store(true)
		}).Build()
		defer mockDestroy.UnPatch()

		manifestPath, err := ExecuteFunctionsForSegment(ctx, schema, nil, "parquet", storageConfig, s.collectionID, 3000, basePath, "cluster")
		s.ErrorIs(err, packed.ErrLoonTransient)
		s.Empty(manifestPath)
		s.True(destroyed.Load(), "writer.Destroy must run when streamBatches fails before Close")
	})

	s.Run("streamBatches honors context cancellation before first write", func() {
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()

		reader := &fakeRecordReader{}
		rows, err := streamBatches(canceledCtx, nil, nil, nil, nil, nil, reader, nil, nil, "cluster")
		s.ErrorIs(err, context.Canceled)
		s.Equal(int64(0), rows)
	})

	s.Run("streamBatches completes remaining batches after first write", func() {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		schema := &schemapb.CollectionSchema{DbName: "db"}
		executionSchema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar},
			},
		}
		reader := &fakeRecordReader{
			records: []storage.Record{
				s.makeStringStorageRecord(100, "text_col", []string{"batch-1"}),
				s.makeStringStorageRecord(100, "text_col", []string{"batch-2"}),
			},
		}
		mockRun := mockey.Mock(embedding.RunAll).Return(nil).Build()
		defer mockRun.UnPatch()
		mockAcc := mockey.Mock(accumulateBM25Stats).Return(nil).Build()
		defer mockAcc.UnPatch()
		var writes atomic.Int32
		mockWrite := mockey.Mock(writeOutputBatch).To(func(
			_ *storage.InsertData, _ *schemapb.CollectionSchema, _ *arrow.Schema, _ *packed.FFIPackedWriter,
		) error {
			if writes.Add(1) == 1 {
				cancel()
			}
			return nil
		}).Build()
		defer mockWrite.UnPatch()

		rows, err := streamBatches(ctx, schema, executionSchema, nil, nil,
			typeutil.NewSet[int64](100), reader, &packed.FFIPackedWriter{}, nil, "cluster")
		s.NoError(err)
		s.Equal(int64(2), rows)
		s.Equal(int32(2), writes.Load(), "must finish streaming once data has been written so caller reaches Close")
	})
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_SiblingFailureDoesNotInterruptInFlightWriter() {
	task := s.newFunctionRefreshTask(9600, 9620)
	task.req.TargetRowsPerSegment = 100
	fragments := []packed.Fragment{
		{FilePath: "s3://bucket/data/healthy.parquet", StartRow: 0, EndRow: 100, RowCount: 100},
		{FilePath: "s3://bucket/data/perm.parquet", StartRow: 0, EndRow: 100, RowCount: 100},
	}

	firstBatchWritten := make(chan struct{})
	phaseCanceled := make(chan struct{})
	var closeCanceledOnce sync.Once
	var origSubmit func(*conc.Pool[manifestBuildResult], func() (manifestBuildResult, error)) *conc.Future[manifestBuildResult]
	mockSubmit := mockey.Mock((*conc.Pool[manifestBuildResult]).Submit).
		Origin(&origSubmit).
		To(func(p *conc.Pool[manifestBuildResult], method func() (manifestBuildResult, error)) *conc.Future[manifestBuildResult] {
			return origSubmit(p, func() (manifestBuildResult, error) {
				res, err := method()
				if err != nil {
					closeCanceledOnce.Do(func() { close(phaseCanceled) })
				}
				return res, err
			})
		}).Build()
	defer mockSubmit.UnPatch()

	mockCreateInput := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).To(func(
		_ context.Context, basePath string, _ string, _ []string, frags []packed.Fragment,
		_ *indexpb.StorageConfig, _ packed.ExternalSpecContext,
	) (string, error) {
		if frags[0].FilePath == "s3://bucket/data/perm.parquet" {
			select {
			case <-firstBatchWritten:
			case <-time.After(5 * time.Second):
				return "", fmt.Errorf("timed out waiting for healthy writer first batch")
			}
			return "", merr.Wrap(packed.ErrLoonPermanent, "access denied")
		}
		return packed.MarshalManifestPath(basePath, 1), nil
	}).Build()
	defer mockCreateInput.UnPatch()

	mockOpen := mockey.Mock(openInputReader).To(func(
		_ context.Context, _ *schemapb.CollectionSchema, _ string, _ *schemapb.CollectionSchema,
		_ *indexpb.StorageConfig, _ int64,
	) (storage.RecordReader, error) {
		return &fakeRecordReader{
			records: []storage.Record{
				s.makeStringStorageRecord(100, "text_col", []string{"part-1"}),
				s.makeStringStorageRecord(100, "text_col", []string{"part-2"}),
			},
		}, nil
	}).Build()
	defer mockOpen.UnPatch()

	mockNewWriter := mockey.Mock(packed.NewFFIPackedWriter).To(func(
		_ string, _ *arrow.Schema, _ []storagecommon.ColumnGroup,
		_ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext, _ ...map[string]string,
	) (*packed.FFIPackedWriter, error) {
		return &packed.FFIPackedWriter{}, nil
	}).Build()
	defer mockNewWriter.UnPatch()

	mockRun := mockey.Mock(embedding.RunAll).To(func(
		ctx context.Context, _ *schemapb.CollectionSchema, _ *storage.InsertData, _ embedding.RunOptions,
	) error {
		return ctx.Err()
	}).Build()
	defer mockRun.UnPatch()
	mockAcc := mockey.Mock(accumulateBM25Stats).Return(nil).Build()
	defer mockAcc.UnPatch()

	var writes atomic.Int32
	mockWrite := mockey.Mock(writeOutputBatch).To(func(
		_ *storage.InsertData, _ *schemapb.CollectionSchema, _ *arrow.Schema, _ *packed.FFIPackedWriter,
	) error {
		if writes.Add(1) == 1 {
			close(firstBatchWritten)
			select {
			case <-phaseCanceled:
			case <-time.After(5 * time.Second):
				return fmt.Errorf("timed out waiting for sibling phase cancellation")
			}
		}
		return nil
	}).Build()
	defer mockWrite.UnPatch()

	var closeCalls atomic.Int32
	mockClose := mockey.Mock((*packed.FFIPackedWriter).Close).To(func(*packed.FFIPackedWriter) (packed.WriterOutput, error) {
		closeCalls.Add(1)
		return new(packed.ColumnGroups), nil
	}).Build()
	defer mockClose.UnPatch()
	mockDestroy := mockey.Mock((*packed.FFIPackedWriter).Destroy).Return().Build()
	defer mockDestroy.UnPatch()
	mockAppendStats := mockey.Mock(appendBM25Stats).Return(nil).Build()
	defer mockAppendStats.UnPatch()
	mockCommit := mockey.Mock(packed.CommitManifestUpdates).To(func(
		inputManifestPath string, _ *indexpb.StorageConfig, _ *packed.ManifestUpdates,
	) (string, error) {
		basePath, _, err := packed.UnmarshalManifestPath(inputManifestPath)
		if err != nil {
			return "", err
		}
		return packed.MarshalManifestPath(basePath, 2), nil
	}).Build()
	defer mockCommit.UnPatch()

	segs, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.ErrorIs(err, packed.ErrLoonPermanent)
	s.Nil(segs)
	s.Equal(int32(2), writes.Load(), "in-flight healthy writer must finish streaming instead of aborting mid-upload")
	s.Equal(int32(1), closeCalls.Load(), "in-flight healthy writer must reach Close so started uploads finalize into GC-visible objects")
	s.Equal(int64(9604), task.nextAllocID, "no fresh retry IDs should be allocated")
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_SubmittedUnstartedWorkerExitsOnPhaseCancel() {
	task := s.newFunctionRefreshTask(9700, 9720)
	task.req.TargetRowsPerSegment = 100
	fragments := []packed.Fragment{
		{FilePath: "s3://bucket/data/seg1.parquet", StartRow: 0, EndRow: 100, RowCount: 100},
		{FilePath: "s3://bucket/data/seg2.parquet", StartRow: 0, EndRow: 100, RowCount: 100},
	}

	var workerEntered atomic.Int32
	var worker2ExitedPreHandler atomic.Bool
	var waitTimedOut atomic.Bool
	worker2PausedBeforeBody := make(chan struct{})
	releaseWorker2 := make(chan struct{})
	var releaseOnce sync.Once
	releaseQueuedWorker := func() {
		releaseOnce.Do(func() {
			close(releaseWorker2)
		})
	}
	testDone := make(chan struct{})
	defer func() {
		releaseQueuedWorker()
		close(testDone)
	}()

	var origNewPool func(int, ...conc.PoolOption) *conc.Pool[manifestBuildResult]
	mockPool := mockey.MockGeneric(conc.NewPool[manifestBuildResult]).
		Origin(&origNewPool).
		To(func(cap int, opts ...conc.PoolOption) *conc.Pool[manifestBuildResult] {
			opts = append(opts, conc.WithPreHandler(func() {
				if workerEntered.Add(1) == 2 {
					close(worker2PausedBeforeBody)
					select {
					case <-releaseWorker2:
					case <-time.After(5 * time.Second):
						waitTimedOut.Store(true)
					}
					worker2ExitedPreHandler.Store(true)
				}
			}))
			return origNewPool(cap, opts...)
		}).Build()
	defer mockPool.UnPatch()

	var watchOnce sync.Once
	var origRetry func(*RefreshExternalCollectionTask, context.Context, context.Context, int64, []packed.Fragment, func() (int64, bool)) (int64, string, error)
	mockRetry := mockey.Mock((*RefreshExternalCollectionTask).createSegmentManifestWithRetry).
		Origin(&origRetry).
		To(func(t *RefreshExternalCollectionTask, attemptCtx, retryCtx context.Context, segID int64, frags []packed.Fragment, alloc func() (int64, bool)) (int64, string, error) {
			watchOnce.Do(func() {
				go func() {
					select {
					case <-retryCtx.Done():
						releaseQueuedWorker()
					case <-testDone:
						releaseQueuedWorker()
					case <-time.After(5 * time.Second):
						waitTimedOut.Store(true)
						releaseQueuedWorker()
					}
				}()
			})
			return origRetry(t, attemptCtx, retryCtx, segID, frags, alloc)
		}).Build()
	defer mockRetry.UnPatch()

	var execCalls atomic.Int32
	mockExec := mockey.Mock(ExecuteFunctionsForSegment).To(func(
		_ context.Context, _ *schemapb.CollectionSchema, _ []packed.Fragment, _ string,
		_ *indexpb.StorageConfig, _ int64, _ int64, _ string, _ string,
	) (string, error) {
		execCalls.Add(1)
		select {
		case <-worker2PausedBeforeBody:
		case <-time.After(5 * time.Second):
			waitTimedOut.Store(true)
		}
		return "", merr.Wrap(packed.ErrLoonPermanent, "access denied")
	}).Build()
	defer mockExec.UnPatch()

	segs, err := task.balanceFragmentsToSegments(context.Background(), fragments)
	s.ErrorIs(err, packed.ErrLoonPermanent, "must preserve the real terminal error over queued worker cancellation")
	s.Nil(segs)
	s.False(waitTimedOut.Load(), "phase2 cancellation must release queued worker without timing out")
	s.True(worker2ExitedPreHandler.Load(), "must wait for all submitted workers to exit")
	s.Equal(int32(1), execCalls.Load(), "submitted-but-unstarted worker must exit at phase2Ctx.Err() without building")
	s.Equal(int64(9704), task.nextAllocID, "must not allocate any fresh segment IDs")
}

func (s *RefreshExternalCollectionTaskSuite) TestCreateSegmentManifestWithRetry_ContextCanceledAtCallbackEntry() {
	fragments := []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 100, RowCount: 100}}

	s.Run("canceled at attempt 1 callback entry", func() {
		task := s.newFunctionRefreshTask(9800, 9810)
		retryCtx, cancelRetry := context.WithCancel(context.Background())
		defer cancelRetry()

		var ensureCalls atomic.Int32
		var origEnsure func(context.Context) error
		mockEnsure := mockey.Mock(ensureContext).Origin(&origEnsure).To(func(ctx context.Context) error {
			if ensureCalls.Add(1) == 1 {
				cancelRetry()
			}
			return origEnsure(ctx)
		}).Build()
		defer mockEnsure.UnPatch()

		var execCalls atomic.Int32
		mockExec := mockey.Mock(ExecuteFunctionsForSegment).To(func(
			_ context.Context, _ *schemapb.CollectionSchema, _ []packed.Fragment, _ string,
			_ *indexpb.StorageConfig, _ int64, _ int64, _ string, _ string,
		) (string, error) {
			execCalls.Add(1)
			return "", nil
		}).Build()
		defer mockExec.UnPatch()

		var allocCalls atomic.Int32
		segID, manifestPath, err := task.createSegmentManifestWithRetry(
			context.Background(), retryCtx, 9800, fragments,
			func() (int64, bool) {
				allocCalls.Add(1)
				return 9802, true
			},
		)
		s.ErrorIs(err, context.Canceled)
		s.Empty(manifestPath)
		s.Equal(int64(9800), segID)
		s.Equal(int32(0), execCalls.Load())
		s.Equal(int32(0), allocCalls.Load())
	})

	s.Run("canceled at attempt 2 callback entry before allocating fresh ID", func() {
		task := s.newFunctionRefreshTask(9810, 9820)
		retryCtx, cancelRetry := context.WithCancel(context.Background())
		defer cancelRetry()

		var ensureCalls atomic.Int32
		var origEnsure func(context.Context) error
		mockEnsure := mockey.Mock(ensureContext).Origin(&origEnsure).To(func(ctx context.Context) error {
			if ensureCalls.Add(1) == 2 {
				cancelRetry()
			}
			return origEnsure(ctx)
		}).Build()
		defer mockEnsure.UnPatch()

		var execCalls atomic.Int32
		mockExec := mockey.Mock(ExecuteFunctionsForSegment).To(func(
			_ context.Context, _ *schemapb.CollectionSchema, _ []packed.Fragment, _ string,
			_ *indexpb.StorageConfig, _ int64, _ int64, _ string, _ string,
		) (string, error) {
			execCalls.Add(1)
			return "", merr.Wrap(packed.NewNoSuchUploadErrorForTest("ERROR: AwsErrorNoSuchUpload"), "close output writer")
		}).Build()
		defer mockExec.UnPatch()

		var allocCalls atomic.Int32
		segID, manifestPath, err := task.createSegmentManifestWithRetry(
			context.Background(), retryCtx, 9810, fragments,
			func() (int64, bool) {
				allocCalls.Add(1)
				return 9812, true
			},
		)
		s.ErrorIs(err, context.Canceled)
		s.Empty(manifestPath)
		s.Equal(int64(9810), segID)
		s.Equal(int32(1), execCalls.Load(), "attempt 2 must not rebuild after callback-entry cancellation")
		s.Equal(int32(0), allocCalls.Load(), "callback-entry cancellation must happen before allocating a fresh ID")
	})
}

func (s *RefreshExternalCollectionTaskSuite) TestBalanceFragmentsToSegments_DoesNotRetryFunctionUploadOnGenericTransient503() {
	fragments := []packed.Fragment{{FilePath: "s3://bucket/data/a.parquet", StartRow: 0, EndRow: 100, RowCount: 100}}
	service503Err := merr.Wrapf(packed.ErrLoonTransient, "FFI operation failed (code=110): ERROR: StorageTransientService 503")

	s.Run("last part 503 during Close does not rebuild", func() {
		task := s.newFunctionRefreshTask(9900, 9910)

		mockCreateInput := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).To(func(
			_ context.Context, basePath string, _ string, _ []string, _ []packed.Fragment,
			_ *indexpb.StorageConfig, _ packed.ExternalSpecContext,
		) (string, error) {
			return packed.MarshalManifestPath(basePath, 1), nil
		}).Build()
		defer mockCreateInput.UnPatch()

		mockOpen := mockey.Mock(openInputReader).To(func(
			_ context.Context, _ *schemapb.CollectionSchema, _ string, _ *schemapb.CollectionSchema,
			_ *indexpb.StorageConfig, _ int64,
		) (storage.RecordReader, error) {
			return &fakeRecordReader{
				records: []storage.Record{s.makeStringStorageRecord(100, "text_col", []string{"part-1"})},
			}, nil
		}).Build()
		defer mockOpen.UnPatch()

		mockNewWriter := mockey.Mock(packed.NewFFIPackedWriter).To(func(
			_ string, _ *arrow.Schema, _ []storagecommon.ColumnGroup,
			_ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext, _ ...map[string]string,
		) (*packed.FFIPackedWriter, error) {
			return &packed.FFIPackedWriter{}, nil
		}).Build()
		defer mockNewWriter.UnPatch()

		mockRun := mockey.Mock(embedding.RunAll).Return(nil).Build()
		defer mockRun.UnPatch()
		mockAcc := mockey.Mock(accumulateBM25Stats).Return(nil).Build()
		defer mockAcc.UnPatch()
		mockWrite := mockey.Mock(writeOutputBatch).Return(nil).Build()
		defer mockWrite.UnPatch()

		var closeCalls atomic.Int32
		mockClose := mockey.Mock((*packed.FFIPackedWriter).Close).To(func(*packed.FFIPackedWriter) (packed.WriterOutput, error) {
			closeCalls.Add(1)
			return nil, service503Err
		}).Build()
		defer mockClose.UnPatch()
		mockDestroy := mockey.Mock((*packed.FFIPackedWriter).Destroy).Return().Build()
		defer mockDestroy.UnPatch()

		segs, err := task.balanceFragmentsToSegments(context.Background(), fragments)
		s.ErrorIs(err, packed.ErrLoonTransient)
		s.False(isRetryableSegmentManifestErr(context.Background(), err))
		s.Nil(segs)
		s.Equal(int32(1), closeCalls.Load(), "must not multiply potentially un-aborted multipart uploads on generic 503")
		s.Equal(int64(9902), task.nextAllocID, "must not allocate a fresh segment ID when retry is suppressed")
	})

	s.Run("part 503 during writeOutputBatch does not rebuild", func() {
		task := s.newFunctionRefreshTask(9920, 9930)

		mockCreateInput := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).To(func(
			_ context.Context, basePath string, _ string, _ []string, _ []packed.Fragment,
			_ *indexpb.StorageConfig, _ packed.ExternalSpecContext,
		) (string, error) {
			return packed.MarshalManifestPath(basePath, 1), nil
		}).Build()
		defer mockCreateInput.UnPatch()

		mockOpen := mockey.Mock(openInputReader).To(func(
			_ context.Context, _ *schemapb.CollectionSchema, _ string, _ *schemapb.CollectionSchema,
			_ *indexpb.StorageConfig, _ int64,
		) (storage.RecordReader, error) {
			return &fakeRecordReader{
				records: []storage.Record{s.makeStringStorageRecord(100, "text_col", []string{"part-1"})},
			}, nil
		}).Build()
		defer mockOpen.UnPatch()

		mockNewWriter := mockey.Mock(packed.NewFFIPackedWriter).To(func(
			_ string, _ *arrow.Schema, _ []storagecommon.ColumnGroup,
			_ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext, _ ...map[string]string,
		) (*packed.FFIPackedWriter, error) {
			return &packed.FFIPackedWriter{}, nil
		}).Build()
		defer mockNewWriter.UnPatch()

		mockRun := mockey.Mock(embedding.RunAll).Return(nil).Build()
		defer mockRun.UnPatch()
		mockAcc := mockey.Mock(accumulateBM25Stats).Return(nil).Build()
		defer mockAcc.UnPatch()

		var writeCalls atomic.Int32
		mockWrite := mockey.Mock(writeOutputBatch).To(func(
			_ *storage.InsertData, _ *schemapb.CollectionSchema, _ *arrow.Schema, _ *packed.FFIPackedWriter,
		) error {
			writeCalls.Add(1)
			return service503Err
		}).Build()
		defer mockWrite.UnPatch()

		var destroyCalls atomic.Int32
		mockDestroy := mockey.Mock((*packed.FFIPackedWriter).Destroy).To(func(*packed.FFIPackedWriter) {
			destroyCalls.Add(1)
		}).Build()
		defer mockDestroy.UnPatch()

		segs, err := task.balanceFragmentsToSegments(context.Background(), fragments)
		s.ErrorIs(err, packed.ErrLoonTransient)
		s.False(isRetryableSegmentManifestErr(context.Background(), err))
		s.Nil(segs)
		s.Equal(int32(1), writeCalls.Load(), "must not retry after WriteRecordBatch may have started multipart upload")
		s.Equal(int32(1), destroyCalls.Load(), "must destroy native writer handle on write failure")
		s.Equal(int64(9922), task.nextAllocID, "must not allocate a fresh segment ID when retry is suppressed")
	})

	s.Run("bm25 stats 503 during packed.WriteFile does not rebuild", func() {
		task := s.newFunctionRefreshTask(9940, 9950)

		mockCreateInput := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).To(func(
			_ context.Context, basePath string, _ string, _ []string, _ []packed.Fragment,
			_ *indexpb.StorageConfig, _ packed.ExternalSpecContext,
		) (string, error) {
			return packed.MarshalManifestPath(basePath, 1), nil
		}).Build()
		defer mockCreateInput.UnPatch()

		mockOpen := mockey.Mock(openInputReader).To(func(
			_ context.Context, _ *schemapb.CollectionSchema, _ string, _ *schemapb.CollectionSchema,
			_ *indexpb.StorageConfig, _ int64,
		) (storage.RecordReader, error) {
			return &fakeRecordReader{
				records: []storage.Record{s.makeStringStorageRecord(100, "text_col", []string{"part-1"})},
			}, nil
		}).Build()
		defer mockOpen.UnPatch()

		mockNewWriter := mockey.Mock(packed.NewFFIPackedWriter).To(func(
			_ string, _ *arrow.Schema, _ []storagecommon.ColumnGroup,
			_ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext, _ ...map[string]string,
		) (*packed.FFIPackedWriter, error) {
			return &packed.FFIPackedWriter{}, nil
		}).Build()
		defer mockNewWriter.UnPatch()

		mockRun := mockey.Mock(embedding.RunAll).Return(nil).Build()
		defer mockRun.UnPatch()
		mockAcc := mockey.Mock(accumulateBM25Stats).To(func(_ *storage.InsertData, acc map[int64]*storage.BM25Stats) error {
			for _, st := range acc {
				st.Append(map[uint32]float32{1: 1})
			}
			return nil
		}).Build()
		defer mockAcc.UnPatch()
		mockWrite := mockey.Mock(writeOutputBatch).Return(nil).Build()
		defer mockWrite.UnPatch()
		mockClose := mockey.Mock((*packed.FFIPackedWriter).Close).Return(new(packed.ColumnGroups), nil).Build()
		defer mockClose.UnPatch()
		mockDestroy := mockey.Mock((*packed.FFIPackedWriter).Destroy).Return().Build()
		defer mockDestroy.UnPatch()

		var writeFileCalls atomic.Int32
		mockWriteFile := mockey.Mock(packed.WriteFile).To(func(_ *indexpb.StorageConfig, _ string, _ []byte) error {
			writeFileCalls.Add(1)
			return service503Err
		}).Build()
		defer mockWriteFile.UnPatch()

		var commitCalls atomic.Int32
		mockCommit := mockey.Mock(packed.CommitManifestUpdates).To(func(
			_ string, _ *indexpb.StorageConfig, _ *packed.ManifestUpdates,
		) (string, error) {
			commitCalls.Add(1)
			return "", nil
		}).Build()
		defer mockCommit.UnPatch()

		segs, err := task.balanceFragmentsToSegments(context.Background(), fragments)
		s.ErrorIs(err, packed.ErrLoonTransient)
		s.False(isRetryableSegmentManifestErr(context.Background(), err))
		s.Nil(segs)
		s.Equal(int32(1), writeFileCalls.Load(), "must not retry BM25 stats upload 503 into another full segment rebuild")
		s.Equal(int32(0), commitCalls.Load(), "failed BM25 stats upload must not commit output manifest")
		s.Equal(int64(9942), task.nextAllocID, "must not allocate a fresh segment ID when retry is suppressed")
	})
}

func (s *RefreshExternalCollectionTaskSuite) TestNoRawDataMixedZeroRowParquetFragments() {
	paramtable.Init()
	ctx := context.Background()
	noRawSchema := &schemapb.CollectionSchema{
		ExternalSource: "s3://bucket/data/",
		ExternalSpec:   `{"format":"parquet"}`,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
		},
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"},
		},
	}

	s.Run("organize_drops_zero_row_fragments_when_mixed_with_positive", func() {
		req := &datapb.RefreshExternalCollectionTaskRequest{
			CollectionID:           s.collectionID,
			TaskID:                 s.taskID,
			PreAllocatedSegmentIds: &datapb.IDRange{Begin: 100, End: 200},
			StorageConfig:          &indexpb.StorageConfig{StorageType: "local"},
			ExternalSource:         "s3://bucket/data/",
			ExternalSpec:           `{"format":"parquet"}`,
			Schema:                 noRawSchema,
		}
		task := s.newTask(ctx, req)
		task.preallocatedIDRange = req.GetPreAllocatedSegmentIds()
		task.nextAllocID = task.preallocatedIDRange.Begin
		task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

		var manifestFragments []packed.Fragment
		m1 := mockey.Mock(packed.CreateSegmentManifestWithBasePathAndExtfs).
			To(func(ctx context.Context, basePath, format string, columns []string, fragments []packed.Fragment, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext) (string, error) {
				manifestFragments = append([]packed.Fragment(nil), fragments...)
				return fmt.Sprintf("%s/manifest.json", basePath), nil
			}).Build()
		defer m1.UnPatch()

		m2 := mockey.Mock(packed.SampleExternalFieldSizes).
			Return(map[string]int64{"vec": 32}, nil).Build()
		defer m2.UnPatch()

		fragments := []packed.Fragment{
			{FragmentID: 1, FilePath: "s3://bucket/data/part-0.parquet", StartRow: 0, EndRow: 100, RowCount: 100},
			{FragmentID: 2, FilePath: "s3://bucket/data/empty.parquet", StartRow: 0, EndRow: 0, RowCount: 0},
		}
		result, err := task.organizeSegments(ctx, packed.SegmentFragments{}, fragments)
		s.NoError(err)
		s.Len(result, 1)
		s.Equal(int64(100), result[0].GetNumOfRows())
		s.Len(manifestFragments, 1)
		s.Equal("s3://bucket/data/part-0.parquet", manifestFragments[0].FilePath)
		s.Equal(int64(100), manifestFragments[0].RowCount)
	})

	s.Run("organize_all_zero_row_slice_succeeds_with_no_segments", func() {
		req := &datapb.RefreshExternalCollectionTaskRequest{
			CollectionID:   s.collectionID,
			TaskID:         s.taskID,
			ExternalSource: "s3://bucket/data/",
			ExternalSpec:   `{"format":"parquet"}`,
			Schema:         noRawSchema,
		}
		task := s.newTask(ctx, req)
		task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

		result, err := task.organizeSegments(ctx, packed.SegmentFragments{}, []packed.Fragment{
			{FragmentID: 1, FilePath: "s3://bucket/data/empty-0.parquet", StartRow: 0, EndRow: 0, RowCount: 0},
			{FragmentID: 2, FilePath: "s3://bucket/data/empty-1.parquet", StartRow: 0, EndRow: 0, RowCount: 0},
		})
		s.NoError(err)
		s.Empty(result)
		s.Empty(task.GetKeptSegmentIDs())
		s.Empty(task.GetUpdatedSegments())
	})

	s.Run("organize_incremental_refresh_keeps_segment_without_zero_row_orphan_error", func() {
		validFrag := packed.Fragment{
			FragmentID: 1, FilePath: "s3://bucket/data/part-0.parquet", StartRow: 0, EndRow: 100, RowCount: 100,
		}
		zeroFrag := packed.Fragment{
			FragmentID: 2, FilePath: "s3://bucket/data/empty.parquet", StartRow: 0, EndRow: 0, RowCount: 0,
		}
		req := &datapb.RefreshExternalCollectionTaskRequest{
			CollectionID:   s.collectionID,
			TaskID:         s.taskID,
			ExternalSource: "s3://bucket/data/",
			ExternalSpec:   `{"format":"parquet"}`,
			Schema:         noRawSchema,
			CurrentSegments: []*datapb.SegmentInfo{{
				ID:           1,
				CollectionID: s.collectionID,
				NumOfRows:    100,
				Binlogs:      []*datapb.FieldBinlog{{FieldID: 101}},
			}},
		}
		task := s.newTask(ctx, req)
		task.parsedSpec = &externalspec.ExternalSpec{Format: "parquet"}

		result, err := task.organizeSegments(ctx, packed.SegmentFragments{1: {validFrag}}, []packed.Fragment{validFrag, zeroFrag})
		s.Require().NoError(err)
		s.Equal([]int64{1}, task.GetKeptSegmentIDs())
		s.Empty(task.GetUpdatedSegments())
		s.Require().Len(result, 1)
		s.Equal(int64(1), result[0].GetID())
	})
}

func (s *RefreshExternalCollectionTaskSuite) TestFrozenRefreshRepacksMissingColumnAndKeepsIntactSegment() {
	ctx := s.T().Context()
	schema := &schemapb.CollectionSchema{Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}, {Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"}}}
	task := s.newTask(ctx, &datapb.RefreshExternalCollectionTaskRequest{
		CollectionID: s.collectionID, Schema: schema,
		CurrentSegments: []*datapb.SegmentInfo{{ID: 1, NumOfRows: 1}, {ID: 2, NumOfRows: 1}},
	})
	current := packed.SegmentFragments{1: {{FilePath: "kept", EndRow: 1, RowCount: 1}}, 2: {{FilePath: "repacked", EndRow: 1, RowCount: 1}}}
	defer mockey.Mock((*RefreshExternalCollectionTask).missingExternalColumns).To(func(_ *RefreshExternalCollectionTask, _ context.Context, seg *datapb.SegmentInfo) (externalColumnPatchPlan, error) {
		if seg.GetID() == 2 {
			return externalColumnPatchPlan{missingPhysicalColumns: []string{"score"}}, nil
		}
		return externalColumnPatchPlan{}, nil
	}).Build().UnPatch()
	defer mockey.Mock((*RefreshExternalCollectionTask).balanceFragmentsToSegments).To(func(_ *RefreshExternalCollectionTask, _ context.Context, fs []packed.Fragment) ([]*datapb.SegmentInfo, error) {
		s.Equal(current[2], fs)
		return []*datapb.SegmentInfo{{ID: 3, NumOfRows: 1}}, nil
	}).Build().UnPatch()
	_, err := task.organizeSegments(ctx, current, []packed.Fragment{current[1][0], current[2][0]})
	s.Require().NoError(err)
	s.Equal([]int64{1}, task.GetKeptSegmentIDs())
	s.Require().Len(task.GetUpdatedSegments(), 1)
	s.Equal(int64(3), task.GetUpdatedSegments()[0].GetID())
}
