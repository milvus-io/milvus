// licensed to the lf ai & data foundation under one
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

package datacoord

import (
	"context"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v2/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v2/common"
	"github.com/milvus-io/milvus/pkg/v2/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v2/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v2/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

type UtilSuite struct {
	suite.Suite
}

func (suite *UtilSuite) TestVerifyResponse() {
	type testCase struct {
		resp       interface{}
		err        error
		expected   error
		equalValue bool
	}
	cases := []testCase{
		{
			resp:       nil,
			err:        errors.New("boom"),
			expected:   errors.New("boom"),
			equalValue: true,
		},
		{
			resp:       nil,
			err:        nil,
			expected:   errNilResponse,
			equalValue: false,
		},
		{
			resp:       &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success},
			err:        nil,
			expected:   nil,
			equalValue: false,
		},
		{
			resp:       &commonpb.Status{ErrorCode: commonpb.ErrorCode_UnexpectedError, Reason: "r1"},
			err:        nil,
			expected:   errors.New("r1"),
			equalValue: true,
		},
		{
			resp:       (*commonpb.Status)(nil),
			err:        nil,
			expected:   errNilResponse,
			equalValue: false,
		},
		{
			resp: &rootcoordpb.AllocIDResponse{
				Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success},
			},
			err:        nil,
			expected:   nil,
			equalValue: false,
		},
		{
			resp: &rootcoordpb.AllocIDResponse{
				Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_UnexpectedError, Reason: "r2"},
			},
			err:        nil,
			expected:   errors.New("r2"),
			equalValue: true,
		},
		{
			resp:       &rootcoordpb.AllocIDResponse{},
			err:        nil,
			expected:   errNilStatusResponse,
			equalValue: true,
		},
		{
			resp:       (*rootcoordpb.AllocIDResponse)(nil),
			err:        nil,
			expected:   errNilStatusResponse,
			equalValue: true,
		},
		{
			resp:       struct{}{},
			err:        nil,
			expected:   errUnknownResponseType,
			equalValue: false,
		},
	}
	for _, c := range cases {
		r := VerifyResponse(c.resp, c.err)
		if c.equalValue {
			suite.Contains(r.Error(), c.expected.Error())
		} else {
			suite.Equal(c.expected, r)
		}
	}
}

func TestUtil(t *testing.T) {
	suite.Run(t, new(UtilSuite))
}

type fixedTSOAllocator struct {
	fixedTime time.Time
}

func (f *fixedTSOAllocator) AllocTimestamp(_ context.Context) (Timestamp, error) {
	return tsoutil.ComposeTS(f.fixedTime.UnixNano()/int64(time.Millisecond), 0), nil
}

func (f *fixedTSOAllocator) AllocID(_ context.Context) (UniqueID, error) {
	panic("not implemented") // TODO: Implement
}

func (f *fixedTSOAllocator) AllocN(_ context.Context, _ int64) (UniqueID, UniqueID, error) {
	panic("not implemented") // TODO: Implement
}

func (suite *UtilSuite) TestGetZeroTime() {
	n := 10
	for i := 0; i < n; i++ {
		timeGot := getZeroTime()
		suite.True(timeGot.IsZero())
	}
}

func (suite *UtilSuite) TestGetCollectionAutoCompactionEnabled() {
	properties := map[string]string{
		common.CollectionAutoCompactionKey: "true",
	}

	enabled, err := getCollectionAutoCompactionEnabled(properties)
	suite.NoError(err)
	suite.True(enabled)

	properties = map[string]string{
		common.CollectionAutoCompactionKey: "bad_value",
	}

	_, err = getCollectionAutoCompactionEnabled(properties)
	suite.Error(err)

	enabled, err = getCollectionAutoCompactionEnabled(map[string]string{})
	suite.NoError(err)
	suite.Equal(Params.DataCoordCfg.EnableAutoCompaction.GetAsBool(), enabled)
}

func (suite *UtilSuite) TestCalculateL0SegmentSize() {
	logsize := int64(100)
	fields := []*datapb.FieldBinlog{{
		FieldID: 102,
		Binlogs: []*datapb.Binlog{{LogSize: logsize, MemorySize: logsize}},
	}}

	suite.Equal(calculateL0SegmentSize(fields), float64(logsize))
}

// TestFilterInIndexedSegmentsStructVector: a segment is indexed only when the
// index of every vector field is Finished, struct vector sub-fields included.
// A fake-finished build (too few vectors, e.g. all null) is Finished too.
func TestFilterInIndexedSegmentsStructVector(t *testing.T) {
	const (
		collectionID   = int64(1)
		subVecFieldID  = int64(102)
		topVecFieldID  = int64(104)
		subVecIndexID  = int64(1002)
		topVecIndexID  = int64(1004)
		fakeFinishedOK = "fake finished index success"
	)
	structField := &schemapb.StructArrayFieldSchema{FieldID: 101, Name: "items", Fields: []*schemapb.FieldSchema{
		{FieldID: subVecFieldID, Name: "items[vec]", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector},
		{FieldID: 103, Name: "items[ints]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}}
	pk := &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}

	type segIndex struct {
		indexID int64
		state   commonpb.IndexState
		reason  string
	}
	run := func(t *testing.T, schema *schemapb.CollectionSchema, indexedFields []int64, segments map[int64][]segIndex, want []int64) {
		handler := NewNMockHandler(t)
		handler.EXPECT().GetCollection(mock.Anything, collectionID).Return(&collectionInfo{ID: collectionID, Schema: schema}, nil)
		indexes := make(map[UniqueID]*model.Index)
		for _, fieldID := range indexedFields {
			indexID := subVecIndexID
			if fieldID == topVecFieldID {
				indexID = topVecIndexID
			}
			indexes[indexID] = &model.Index{CollectionID: collectionID, FieldID: fieldID, IndexID: indexID}
		}
		im := &indexMeta{
			indexes:        map[UniqueID]map[UniqueID]*model.Index{collectionID: indexes},
			segmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
		}
		var infos []*SegmentInfo
		for segmentID := int64(1); segmentID <= int64(len(segments)); segmentID++ {
			infos = append(infos, NewSegmentInfo(&datapb.SegmentInfo{
				ID: segmentID, CollectionID: collectionID, State: commonpb.SegmentState_Flushed, NumOfRows: 10,
			}))
			if len(segments[segmentID]) == 0 {
				continue
			}
			byIndex := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
			for _, idx := range segments[segmentID] {
				byIndex.Insert(idx.indexID, &model.SegmentIndex{
					CollectionID: collectionID, SegmentID: segmentID, IndexID: idx.indexID,
					IndexState: idx.state, FailReason: idx.reason,
				})
			}
			im.segmentIndexes.Insert(segmentID, byIndex)
		}
		got := FilterInIndexedSegments(context.Background(), handler, &meta{indexMeta: im}, false, infos...)
		gotIDs := make([]int64, 0, len(got))
		for _, segment := range got {
			gotIDs = append(gotIDs, segment.GetID())
		}
		require.ElementsMatch(t, want, gotIDs)
	}

	t.Run("struct_vector_only", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk}, StructArrayFields: []*schemapb.StructArrayFieldSchema{structField}}
		run(t, schema, []int64{subVecFieldID}, map[int64][]segIndex{
			1: {{subVecIndexID, commonpb.IndexState_Unissued, ""}},
			2: {{subVecIndexID, commonpb.IndexState_InProgress, ""}},
			3: {{subVecIndexID, commonpb.IndexState_Failed, "build failed"}},
			4: {{subVecIndexID, commonpb.IndexState_Finished, ""}},
			5: {{subVecIndexID, commonpb.IndexState_Finished, fakeFinishedOK}},
			6: nil, // no index task yet
		}, []int64{4, 5})
	})

	t.Run("struct_vector_without_index", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk}, StructArrayFields: []*schemapb.StructArrayFieldSchema{structField}}
		run(t, schema, nil, map[int64][]segIndex{1: nil}, nil)
	})

	t.Run("top_level_and_struct_vector", func(t *testing.T) {
		top := &schemapb.FieldSchema{FieldID: topVecFieldID, Name: "embedding", DataType: schemapb.DataType_FloatVector}
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk, top}, StructArrayFields: []*schemapb.StructArrayFieldSchema{structField}}
		run(t, schema, []int64{topVecFieldID, subVecFieldID}, map[int64][]segIndex{
			1: {{topVecIndexID, commonpb.IndexState_Finished, ""}, {subVecIndexID, commonpb.IndexState_Finished, fakeFinishedOK}},
			2: {{topVecIndexID, commonpb.IndexState_Finished, ""}, {subVecIndexID, commonpb.IndexState_InProgress, ""}},
			3: {{topVecIndexID, commonpb.IndexState_InProgress, ""}, {subVecIndexID, commonpb.IndexState_Finished, ""}},
			4: {{topVecIndexID, commonpb.IndexState_Finished, ""}, {subVecIndexID, commonpb.IndexState_Failed, "build failed"}},
			5: {{topVecIndexID, commonpb.IndexState_Finished, ""}},
		}, []int64{1})
		// A struct vector without any index keeps every segment unindexed, as
		// for a top-level vector without an index.
		run(t, schema, []int64{topVecFieldID}, map[int64][]segIndex{
			1: {{topVecIndexID, commonpb.IndexState_Finished, ""}},
		}, nil)
	})

	t.Run("top_level_vector_only", func(t *testing.T) {
		top := &schemapb.FieldSchema{FieldID: topVecFieldID, Name: "embedding", DataType: schemapb.DataType_FloatVector}
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk, top}}
		run(t, schema, []int64{topVecFieldID}, map[int64][]segIndex{
			1: {{topVecIndexID, commonpb.IndexState_Finished, ""}},
			2: {{topVecIndexID, commonpb.IndexState_InProgress, ""}},
		}, []int64{1})
	})
}
