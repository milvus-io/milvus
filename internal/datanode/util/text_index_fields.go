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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// TextIndexSource is the immutable input (or newly compacted output) used by a
// worker to build ordinary persistent text indexes.
type TextIndexSource struct {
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
func StructTextIndexSources(ctx context.Context, schema *schemapb.CollectionSchema, source TextIndexSource) (map[int64]*indexcgopb.StructTextIndexSource, error) {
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
	present, err := textIndexSourceFields(ctx, schema, source, present)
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

func textIndexSourceFields(ctx context.Context, schema *schemapb.CollectionSchema, source TextIndexSource, present map[int64]struct{}) (map[int64]struct{}, error) {
	for _, group := range source.InsertLogs {
		if len(group.GetBinlogs()) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("text-index source group %d contains no physical files", group.GetFieldID())
		}
	}
	if source.StorageVersion != storage.StorageV1 {
		structSubFields := make(map[int64]struct{})
		for _, st := range schema.GetStructArrayFields() {
			for _, child := range st.GetFields() {
				structSubFields[child.GetFieldID()] = struct{}{}
			}
		}
		for _, group := range source.InsertLogs {
			if len(group.GetChildFields()) > 0 {
				continue
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			paths := make([]string, 0, len(group.GetBinlogs()))
			for _, binlog := range group.GetBinlogs() {
				paths = append(paths, getInsertLogPath(binlog, source.StorageConfig,
					source.CollectionID, source.PartitionID, source.SegmentID, group.GetFieldID()))
			}
			perFile, err := packed.GetPackedFileFieldIDs(paths, source.StorageConfig, source.PluginContext)
			if err != nil {
				return nil, merr.Wrap(err, "inspect struct text-index source packed footers")
			}
			if len(perFile) != len(paths) {
				return nil, merr.WrapErrDataIntegrityMsg("packed text-index source returned %d field inventories for %d files", len(perFile), len(paths))
			}
			files := make(map[int64]int)
			for _, fileFieldIDs := range perFile {
				if len(fileFieldIDs) == 0 {
					return nil, merr.WrapErrDataIntegrityMsg("packed text-index source file contains no physical fields")
				}
				seen := make(map[int64]struct{}, len(fileFieldIDs))
				for _, fieldID := range fileFieldIDs {
					if _, dup := seen[fieldID]; dup {
						continue
					}
					seen[fieldID] = struct{}{}
					present[fieldID] = struct{}{}
					files[fieldID]++
				}
			}
			for fieldID, count := range files {
				if _, ok := structSubFields[fieldID]; ok && count != len(paths) {
					return nil, merr.WrapErrDataIntegrityMsg(
						"struct sub-field %d is stored in %d of %d files of column group %d",
						fieldID, count, len(paths), group.GetFieldID())
				}
			}
		}
	}
	if len(present) == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("struct text-index source contains no physical field inventory")
	}
	return present, nil
}
