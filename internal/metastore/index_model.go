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

package metastore

import (
	"context"
	"reflect"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
)

// IndexType is the model type of field indexes, values of *model.Index
// stored as indexpb.FieldIndex at field-index/{collectionID}/{indexID},
// unchanged from the typed catalog methods.
var IndexType = RegisterModelType(ModelType{
	Root:   "field-index",
	Depth:  2,
	GoType: reflect.TypeOf((*model.Index)(nil)),
	Coordinate: func(v any) []string {
		index := v.(*model.Index)
		return []string{id(index.CollectionID), id(index.IndexID)}
	},
	Marshal: func(v any) ([]byte, error) {
		return proto.Marshal(model.MarshalIndexModel(v.(*model.Index)))
	},
	Unmarshal: func(_ []string, value []byte) (any, error) {
		info := &indexpb.FieldIndex{}
		if err := proto.Unmarshal(value, info); err != nil {
			return nil, err
		}
		return model.UnmarshalIndexModel(info), nil
	},
})

// SaveIndex returns an UpdateAction that creates or replaces index.
func SaveIndex(index *model.Index) UpdateAction { return save(index) }

// DropIndex returns an UpdateAction that removes a field index.
func DropIndex(collectionID, indexID int64) UpdateAction {
	return drop(&model.Index{CollectionID: collectionID, IndexID: indexID})
}

// SegmentIndexType is the model type of segment indexes, values of
// *model.SegmentIndex stored as indexpb.SegmentIndex at
// segment-index/{collectionID}/{partitionID}/{segmentID}/{buildID},
// unchanged from the typed catalog methods. List with prefix {collectionID}
// for one collection's segment indexes.
//
// An Update that holds a segment index value is applied in one txn, or fails
// without writing: a segment index change and the segment manifest pointer
// that publishes it must land together.
var SegmentIndexType = RegisterModelType(ModelType{
	Root:   "segment-index",
	Depth:  4,
	GoType: reflect.TypeOf((*model.SegmentIndex)(nil)),
	Coordinate: func(v any) []string {
		segIdx := v.(*model.SegmentIndex)
		return []string{id(segIdx.CollectionID), id(segIdx.PartitionID), id(segIdx.SegmentID), id(segIdx.BuildID)}
	},
	Marshal: func(v any) ([]byte, error) {
		return proto.Marshal(model.MarshalSegmentIndexModel(v.(*model.SegmentIndex)))
	},
	Unmarshal: func(_ []string, value []byte) (any, error) {
		info := &indexpb.SegmentIndex{}
		if err := proto.Unmarshal(value, info); err != nil {
			return nil, err
		}
		return model.UnmarshalSegmentIndexModel(info), nil
	},
})

// SaveSegmentIndex returns an UpdateAction that creates or replaces segIdx.
// Paired with a segment action, it restores a record atomically with the
// segment manifest revision that relinquishes its artifact metadata.
func SaveSegmentIndex(segIdx *model.SegmentIndex) UpdateAction { return save(segIdx) }

// DropSegmentIndex returns an UpdateAction that removes the record of segIdx.
// Paired with a segment action, the retraction of an index artifact from the
// manifest and the removal of its metadata are one atomic write, so no reader
// observes an index record whose artifact the visible manifest no longer
// carries.
func DropSegmentIndex(segIdx *model.SegmentIndex) UpdateAction {
	if segIdx == nil {
		return drop(segIdx) // the catalog rejects a nil value
	}
	return drop(&model.SegmentIndex{
		CollectionID: segIdx.CollectionID,
		PartitionID:  segIdx.PartitionID,
		SegmentID:    segIdx.SegmentID,
		BuildID:      segIdx.BuildID,
	})
}

// ListSegmentIndexes lists the segment indexes of a collection.
func ListSegmentIndexes(ctx context.Context, c GenericCatalog, collectionID int64) ([]*model.SegmentIndex, error) {
	return ListValues[*model.SegmentIndex](ctx, c, SegmentIndexType, []string{id(collectionID)})
}
