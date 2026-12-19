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

package util

import (
	"context"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/indexcgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/proto/cgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ReusableTextFields excludes struct children (which need the stored row shape)
// and TEXT fields (which may contain LOB references).
func ReusableTextFields(schema *schemapb.CollectionSchema) []*schemapb.FieldSchema {
	var fields []*schemapb.FieldSchema
	for _, field := range schema.GetFields() {
		if (field.GetDataType() == schemapb.DataType_VarChar || field.GetDataType() == schemapb.DataType_String) && typeutil.IsTextMatchEnabled(field) {
			fields = append(fields, field)
		}
	}
	return fields
}

// SortedTextColumns retains just the sorted strings of one output segment.
// A nil entry means a batch was incompatible, so the whole field needs storage.
type SortedTextColumns map[int64][]arrow.Array

func (columns SortedTextColumns) Capture(schema *schemapb.CollectionSchema) func(arrow.Table, map[storage.FieldID]int) {
	if columns == nil {
		return nil
	}
	return func(table arrow.Table, positions map[storage.FieldID]int) {
		for _, field := range ReusableTextFields(schema) {
			id := field.GetFieldID()
			if pos, ok := positions[id]; ok {
				for _, chunk := range table.Column(pos).Data().Chunks() {
					columns.Append(id, chunk)
				}
			}
		}
	}
}

// Append retains a column from the actual batch written to this segment.
func (columns SortedTextColumns) Append(id int64, data arrow.Array) {
	chunks, seen := columns[id]
	if seen && chunks == nil {
		return
	}
	if data == nil || data.DataType().ID() != arrow.STRING {
		columns.releaseField(id)
		columns[id] = nil
		return
	}
	data.Retain()
	columns[id] = append(chunks, data)
}

func (columns SortedTextColumns) releaseField(id int64) {
	for _, chunk := range columns[id] {
		chunk.Release()
	}
	delete(columns, id)
}

func (columns SortedTextColumns) Release() {
	for id := range columns {
		columns.releaseField(id)
	}
}

// ReadBatchBytes shares the read basis only among fields that need storage.
func (columns SortedTextColumns) ReadBatchBytes(logs []*datapb.FieldBinlog, fields []*schemapb.FieldSchema, memoryBytes, basis int64, concurrency int) int64 {
	var stored []*schemapb.FieldSchema
	for _, field := range fields {
		if columns[field.GetFieldID()] == nil {
			stored = append(stored, field)
		}
	}
	if len(stored) == 0 {
		return 0
	}
	if memoryBytes > 0 {
		return taskcost.NewTaskBudget(memoryBytes, basis).ReadBatchBytes(min(concurrency, len(stored)))
	}
	return taskcost.FieldReadBatchBytes(logs, stored, basis, concurrency)
}

// Take transfers ownership to a single field worker. Only the scheduling
// goroutine accesses the map, so finished fields can release their data early.
func (columns SortedTextColumns) Take(id int64) *arrow.Chunked {
	chunks := columns[id]
	if len(chunks) == 0 {
		return nil
	}
	data := arrow.NewChunked(arrow.BinaryTypes.String, chunks)
	columns.releaseField(id)
	return data
}

// Limit temporary string views and check cancellation between slices of a
// resident column. Arrow slices share the original offsets and values.
const textIndexBatchRows = 65536

func newResidentTextReader(field *schemapb.FieldSchema, data *arrow.Chunked) *array.TableReader {
	schema := arrow.NewSchema([]arrow.Field{{Name: field.GetName(), Type: data.DataType(), Nullable: field.GetNullable()}}, nil)
	table := array.NewTableFromSlice(schema, [][]arrow.Array{data.Chunks()})
	defer table.Release()
	return array.NewTableReader(table, textIndexBatchRows)
}

// buildAndUploadTextIndex consumes the supplied column even on cancellation.
// The table reader owns its chunks only through the synchronous load.
func buildAndUploadTextIndex(ctx context.Context, info *indexcgopb.BuildIndexInfo, data *arrow.Chunked) (*cgopb.IndexStats, error) {
	if err := ctx.Err(); err != nil {
		if data != nil {
			data.Release()
		}
		return nil, err
	}
	var index indexcgowrapper.CodecIndex
	var err error
	if data == nil {
		index, err = indexcgowrapper.CreateIndex(ctx, info)
	} else {
		field := info.GetFieldSchema()
		rows := int64(data.Len())
		if rows != info.GetNumRows() {
			data.Release()
			return nil, merr.WrapErrDataIntegrityMsg("sorted field %d has %d rows, expected %d", field.GetFieldID(), rows, info.GetNumRows())
		}
		reader := newResidentTextReader(field, data)
		data.Release()
		index, err = indexcgowrapper.CreateTextIndexFromArrow(ctx, info, reader)
	}
	if err != nil {
		return nil, err
	}
	defer index.Delete()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return index.UpLoad()
}

// IndexSource identifies the physical segment read by a field index build.
type IndexSource struct {
	StorageVersion                       int64
	Manifest                             string
	InsertLogs                           []*datapb.FieldBinlog
	StorageConfig                        *indexpb.StorageConfig
	CollectionID, PartitionID, SegmentID int64
	PluginContext                        *indexcgopb.StoragePluginContext
}

// StructTextIndexSources supplies request-local shape inputs for absent struct
// text children. Stored children keep the existing build path. An absent child
// is still built and uploaded normally; its sibling supplies row validity and
// element counts, with no synthetic completion state in segment metadata.
func StructTextIndexSources(ctx context.Context, schema *schemapb.CollectionSchema, source IndexSource) (map[int64]*indexcgopb.StructTextIndexSource, error) {
	targets := make(map[int64]*schemapb.StructArrayFieldSchema)
	for _, st := range schema.GetStructArrayFields() {
		for _, field := range st.GetFields() {
			if typeutil.IsTextMatchEnabled(field) {
				targets[field.GetFieldID()] = st
			}
		}
	}
	if len(targets) == 0 {
		return nil, nil
	}
	present := make(map[int64]struct{})
	for _, group := range source.InsertLogs {
		for _, fieldID := range group.GetChildFields() {
			present[fieldID] = struct{}{}
		}
		if source.StorageVersion == storage.StorageV1 {
			present[group.GetFieldID()] = struct{}{}
		}
	}
	allStored := true
	for fieldID := range targets {
		if _, ok := present[fieldID]; !ok {
			allStored = false
			break
		}
	}
	if allStored {
		return nil, nil
	}
	if source.Manifest != "" {
		// On StorageV3, avoid an extra remote manifest read on Go side: pass
		// ordered candidate siblings so C++ checks them lazily only when the
		// primary column is missing from the manifest it already opens.
		inputs := make(map[int64]*indexcgopb.StructTextIndexSource, len(targets))
		for fieldID, st := range targets {
			if _, ok := present[fieldID]; ok {
				continue
			}
			inputs[fieldID] = &indexcgopb.StructTextIndexSource{
				CandidateSiblingSchemas: StructShapeCandidates(st, fieldID),
			}
		}
		return inputs, nil
	}
	present, err := textIndexSourceFields(ctx, schema, targets, source, present)
	if err != nil {
		return nil, err
	}
	inputs := make(map[int64]*indexcgopb.StructTextIndexSource)
	for fieldID, st := range targets {
		if _, ok := present[fieldID]; ok {
			continue
		}
		sibling := StructShapeProvider(st, present, nil)
		input := &indexcgopb.StructTextIndexSource{}
		if sibling != nil {
			input.SiblingFieldSchema = proto.Clone(sibling).(*schemapb.FieldSchema)
			if source.StorageVersion == storage.StorageV1 {
				for _, group := range source.InsertLogs {
					if group.GetFieldID() != sibling.GetFieldID() {
						continue
					}
					for _, binlog := range group.GetBinlogs() {
						input.SiblingInsertFiles = append(input.SiblingInsertFiles,
							getInsertLogPath(binlog, source.StorageConfig, source.CollectionID,
								source.PartitionID, source.SegmentID, sibling.GetFieldID()))
					}
				}
				if len(input.GetSiblingInsertFiles()) == 0 {
					return nil, merr.WrapErrDataIntegrityMsg("stored struct text sibling %d has no binlog files", sibling.GetFieldID())
				}
			}
		}
		// An empty present message describes an absent whole struct. The
		// normal builder emits null rows with zero elements for that input.
		inputs[fieldID] = input
	}
	return inputs, nil
}

func textIndexSourceFields(ctx context.Context, schema *schemapb.CollectionSchema, targets map[int64]*schemapb.StructArrayFieldSchema, source IndexSource, present map[int64]struct{}) (map[int64]struct{}, error) {
	for _, group := range source.InsertLogs {
		if len(group.GetBinlogs()) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("text-index source group %d contains no physical files", group.GetFieldID())
		}
	}
	if source.StorageVersion != storage.StorageV1 {
		groupsToInspect := make([]*datapb.FieldBinlog, 0, len(source.InsertLogs))
		for _, group := range source.InsertLogs {
			if len(group.GetChildFields()) > 0 {
				continue
			}
			resolved := make([]*datapb.Binlog, 0, len(group.GetBinlogs()))
			for _, binlog := range group.GetBinlogs() {
				resolved = append(resolved, &datapb.Binlog{
					LogID:   binlog.GetLogID(),
					LogPath: getInsertLogPath(binlog, source.StorageConfig, source.CollectionID, source.PartitionID, source.SegmentID, group.GetFieldID()),
				})
			}
			groupsToInspect = append(groupsToInspect, &datapb.FieldBinlog{
				FieldID: group.GetFieldID(),
				Binlogs: resolved,
			})
		}
		if len(groupsToInspect) > 0 {
			requiredUniform := make(map[int64]struct{})
			for _, st := range targets {
				for _, child := range st.GetFields() {
					requiredUniform[child.GetFieldID()] = struct{}{}
				}
			}
			scanned, err := storage.PackedBinlogPresentFields(
				ctx,
				groupsToInspect,
				schema,
				storage.WithCollectionID(source.CollectionID),
				storage.WithStorageConfig(source.StorageConfig),
				storage.WithPluginContext(source.PluginContext),
				storage.WithUniformFields(requiredUniform),
			)
			if err != nil {
				return nil, err
			}
			for fieldID := range scanned {
				present[fieldID] = struct{}{}
			}
		}
	}
	if len(present) == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("struct text-index source contains no physical field inventory")
	}
	return present, nil
}
