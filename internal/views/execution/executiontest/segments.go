//go:build test && dynamic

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

package executiontest

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	mock_segcore "github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type Segments struct {
	Manager       *segments.Manager
	Collection    *segments.Collection
	Segments      []segments.Segment
	SegmentIDs    []int64
	InsertData    []*storage.InsertData // one per segment, aligned with segIDs
	SearchResults []*segcore.SearchResult
	SearchReq     *segcore.SearchRequest
	chunkManager  storage.ChunkManager
	rootPath      string
}

func (ts *Segments) Cleanup() {
	for _, r := range ts.SearchResults {
		r.Release()
	}
	if ts.SearchReq != nil {
		ts.SearchReq.Delete()
	}
	for _, seg := range ts.Segments {
		seg.Release(context.Background())
	}
	ts.Manager.Collection.Unref(ts.Collection.ID(), 1)
	ts.chunkManager.RemoveWithPrefix(context.Background(), ts.rootPath)
}

// CollectionID / PartitionID are shared across every helper and test
// in this file. They must stay aligned with the CollectionID callers pass into
// mock_segcore.GenQueryRequest / GenFilterOnlySearchRequests.
const (
	CollectionID int64 = 100
	PartitionID  int64 = 10
)

type Options struct {
	PKType           schemapb.DataType
	NQ               int64
	TopK             int64
	OutputFieldIDs   []int64
	GroupByFieldID   int64
	GroupSize        int64
	FilterOnly       bool
	SkipSearchReq    bool
	NullableVec      bool
	MutateInsertData func(segmentIdx int, data *storage.InsertData)
}

func NewSegments(t *testing.T, numSegments int, msgLength int, opts Options) *Segments {
	t.Helper()
	require.False(t, opts.GroupByFieldID > 0 && len(opts.OutputFieldIDs) > 0,
		"Options: OutputFieldIDs and GroupByFieldID are mutually exclusive")

	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().LocalStorageCfg.Path.Key, t.TempDir())

	localDataRootPath := filepath.Join(paramtable.Get().LocalStorageCfg.Path.GetValue(), typeutil.QueryNodeRole)
	initcore.InitLocalChunkManager(localDataRootPath)
	if err := initcore.InitMmapManager(paramtable.Get(), 1); err != nil {
		t.Fatal(err)
	}
	if err := initcore.InitTieredStorage(paramtable.Get()); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	rootPath := t.Name()
	chunkManagerFactory := storage.NewTestChunkManagerFactory(paramtable.Get(), rootPath)
	chunkManager, _ := chunkManagerFactory.NewPersistentStorageChunkManager(ctx)
	initcore.InitRemoteChunkManager(paramtable.Get())

	collectionID := CollectionID
	partitionID := PartitionID

	var schema *schemapb.CollectionSchema
	if opts.NullableVec {
		schema = mock_segcore.GenTestCollectionSchemaWithNullableVec("test-late-mat", schemapb.DataType_Int64)
	} else {
		pkType := opts.PKType
		if pkType == schemapb.DataType_None {
			pkType = schemapb.DataType_Int64
		}
		schema = mock_segcore.GenTestCollectionSchema("test-late-mat", pkType, true)
	}
	indexMeta := mock_segcore.GenTestIndexMeta(collectionID, schema)

	manager := segments.NewManager()
	manager.Collection.PutOrRef(collectionID, schema, indexMeta, &querypb.LoadMetaInfo{
		LoadType:     querypb.LoadType_LoadCollection,
		CollectionID: collectionID,
		PartitionIDs: []int64{partitionID},
	})
	collection := manager.Collection.Get(collectionID)

	ts := &Segments{
		Manager:      manager,
		Collection:   collection,
		chunkManager: chunkManager,
		rootPath:     rootPath,
		SegmentIDs:   make([]int64, numSegments),
		InsertData:   make([]*storage.InsertData, numSegments),
	}

	for i := 0; i < numSegments; i++ {
		segmentID := int64(i + 1)
		ts.SegmentIDs[i] = segmentID

		seg, err := segments.NewSegment(ctx, collection, manager.Segment,
			segments.SegmentTypeSealed, 0,
			&querypb.SegmentLoadInfo{
				SegmentID:     segmentID,
				CollectionID:  collectionID,
				PartitionID:   partitionID,
				NumOfRows:     int64(msgLength),
				InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collectionID),
				Level:         datapb.SegmentLevel_Legacy,
			})
		if err != nil {
			t.Fatal(err)
		}

		// Generate + save via the explicit helper so tests that need to
		// verify per-row data (e.g., nullable vector output) can inspect
		// ts.InsertData[i] as ground truth.
		insertData, err := mock_segcore.GenInsertData(msgLength, schema)
		if err != nil {
			t.Fatal(err)
		}
		if opts.MutateInsertData != nil {
			opts.MutateInsertData(i, insertData)
		}
		ts.InsertData[i] = insertData
		binlogs, _, err := mock_segcore.SaveBinLogWithData(ctx,
			collectionID, partitionID, segmentID, insertData, schema, chunkManager)
		if err != nil {
			t.Fatal(err)
		}

		// Transition segment state from OnlyMeta → DataLoaded so subsequent
		// operations see it as "loaded". LoadFieldData itself does not drive
		// this transition; production code goes through Loader.loadSegment,
		// which wraps the loads in StartLoadData() / guard.Done().
		guard, err := seg.(*segments.LocalSegment).StartLoadData()
		if err != nil {
			t.Fatal(err)
		}
		for _, binlog := range binlogs {
			if err := seg.(*segments.LocalSegment).LoadFieldData(ctx, binlog.FieldID, int64(msgLength), binlog); err != nil {
				t.Fatal(err)
			}
		}
		guard.Done(nil)

		manager.Segment.Put(ctx, segments.SegmentTypeSealed, seg)
		ts.Segments = append(ts.Segments, seg)
	}

	if opts.SkipSearchReq {
		return ts
	}

	var searchReq *segcore.SearchRequest
	var err error
	switch {
	case opts.FilterOnly:
		searchReq, err = mock_segcore.GenSearchPlanAndRequestsFilterOnly(
			collection.GetCCollection(), ts.SegmentIDs, opts.NQ, opts.TopK)
	case opts.GroupByFieldID > 0:
		searchReq, err = mock_segcore.GenSearchPlanAndRequestsWithGroupBy(
			collection.GetCCollection(), ts.SegmentIDs, opts.NQ, opts.TopK, opts.GroupByFieldID, opts.GroupSize)
	case len(opts.OutputFieldIDs) > 0:
		searchReq, err = mock_segcore.GenSearchPlanAndRequestsWithOutputFields(
			collection.GetCCollection(), ts.SegmentIDs, opts.NQ, opts.TopK, opts.OutputFieldIDs)
	default:
		searchReq, err = mock_segcore.GenSearchPlanAndRequestsWithTopK(
			collection.GetCCollection(), ts.SegmentIDs, opts.NQ, opts.TopK)
	}
	if err != nil {
		t.Fatal(err)
	}
	ts.SearchReq = searchReq

	for _, seg := range ts.Segments {
		result, err := seg.Search(ctx, searchReq)
		if err != nil {
			t.Fatal(err)
		}
		ts.SearchResults = append(ts.SearchResults, result)
	}

	return ts
}
