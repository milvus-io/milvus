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

package binlog

import (
	"context"
	"path"
	"sort"
	"strconv"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	importcommon "github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func readData(reader *storage.BinlogReader, et storage.EventTypeCode) ([]any, [][]bool, error) {
	rowsSet := make([]any, 0)
	validDataRowsSet := make([][]bool, 0)
	for {
		event, err := reader.NextEventReader()
		if err != nil {
			return nil, nil, merr.WrapErrImportSysFailedMsg("failed to iterate events reader, error: %v", err)
		}
		if event == nil {
			break // end of the file
		}
		if event.TypeCode != et {
			return nil, nil, merr.WrapErrImportFailedMsg("wrong binlog type, expect:%s, actual:%s",
				et.String(), event.TypeCode.String())
		}
		rows, validDataRows, _, err := event.GetDataFromPayload()
		if err != nil {
			return nil, nil, merr.WrapErrImportSysFailedMsg("failed to read data, error: %v", err)
		}
		rowsSet = append(rowsSet, rows)
		validDataRowsSet = append(validDataRowsSet, validDataRows)
	}
	return rowsSet, validDataRowsSet, nil
}

// read delete data only
func newBinlogReader(ctx context.Context, cm storage.ChunkManager, path string) (*storage.BinlogReader, error) {
	bytes, err := cm.Read(ctx, path)
	if err != nil {
		// cm.Read returns a typed storage error (Io* family); keep its code and
		// retriability instead of flattening it into a generic import failure.
		return nil, merr.Wrapf(err, "failed to open binlog %s", path)
	}
	var reader *storage.BinlogReader
	reader, err = storage.NewBinlogReader(bytes)
	if err != nil {
		return nil, merr.WrapErrImportSysFailedMsg("failed to create reader, binlog:%s, error:%v", path, err)
	}
	return reader, nil
}

// listInsertLogs returns the paths under the prefix by field or column group, and
// the size of each object.
func listInsertLogs(ctx context.Context, cm storage.ChunkManager, insertPrefix string, retryAttempts uint) (map[int64][]string, map[string]int64, error) {
	var insertLogs map[int64][]string
	var sizes map[string]int64
	var walkErr error
	if err := importcommon.WalkWithPrefixRetry(ctx, cm, insertPrefix, true, retryAttempts,
		func() {
			insertLogs = make(map[int64][]string)
			sizes = make(map[string]int64)
			walkErr = nil
		},
		func(insertLog *storage.ChunkObjectInfo) bool {
			fieldPath := path.Dir(insertLog.FilePath)
			fieldStrID := path.Base(fieldPath)
			fieldID, err := strconv.ParseInt(fieldStrID, 10, 64)
			if err != nil {
				walkErr = merr.WrapErrImportSysFailedMsg("failed to parse field id from log, error: %v", err)
				return false
			}
			insertLogs[fieldID] = append(insertLogs[fieldID], insertLog.FilePath)
			sizes[insertLog.FilePath] = insertLog.Size
			return true
		}); err != nil {
		return nil, nil, err
	}

	if walkErr != nil {
		return nil, nil, walkErr
	}

	for _, v := range insertLogs {
		sort.Strings(v)
	}
	return insertLogs, sizes, nil
}

// ExpandObjects resolves the legacy backup prefixes to the concrete binlog
// objects under them: the insert prefix (grouped by field) plus the optional
// delta prefix. The DataNode's size-only preimport uses it to sum a backup
// source's object bytes without reading content; the returned paths are not
// persisted. DataNode execution re-resolves the same prefixes through the
// prefix-based binlog reader.
func ExpandObjects(ctx context.Context, cm storage.ChunkManager, paths []string) (map[int64][]string, []string, error) {
	return expandObjects(ctx, cm, paths, paramtable.Get().CommonCfg.StorageReadRetryAttempts.GetAsUint())
}

func expandObjects(ctx context.Context, cm storage.ChunkManager, paths []string, retryAttempts uint) (map[int64][]string, []string, error) {
	if len(paths) == 0 {
		return nil, nil, merr.WrapErrImportFailed("no insert binlogs to import")
	}
	if len(paths) > 2 {
		return nil, nil, merr.WrapErrImportFailedMsg("too many input paths for binlog import. Valid paths length should be one or two, but got paths:%s", paths)
	}
	insertLogs, _, err := listInsertLogs(ctx, cm, paths[0], retryAttempts)
	if err != nil {
		return nil, nil, err
	}
	if len(paths) == 1 {
		return insertLogs, nil, nil
	}

	var deltaLogs []string
	err = importcommon.WalkWithPrefixRetry(ctx, cm, paths[1], true, retryAttempts,
		func() { deltaLogs = nil },
		func(chunkInfo *storage.ChunkObjectInfo) bool {
			deltaLogs = append(deltaLogs, chunkInfo.FilePath)
			return true
		})
	if err != nil {
		return nil, nil, err
	}
	sort.Strings(deltaLogs)
	return insertLogs, deltaLogs, nil
}

func createFieldBinlogList(insertLogs map[int64][]string, sizes map[string]int64) []*datapb.FieldBinlog {
	fieldIDs := lo.Keys(insertLogs)
	sort.Slice(fieldIDs, func(i, j int) bool { return fieldIDs[i] < fieldIDs[j] })
	binlogFields := make([]*datapb.FieldBinlog, 0, len(fieldIDs))
	for _, fieldID := range fieldIDs {
		logs := insertLogs[fieldID]
		binlog := &datapb.FieldBinlog{
			FieldID: fieldID,
			Binlogs: lo.Map(logs, func(path string, _ int) *datapb.Binlog {
				return &datapb.Binlog{
					LogPath:    path,
					MemorySize: sizes[path], // only to divide the read buffer
				}
			}),
		}
		binlogFields = append(binlogFields, binlog)
	}
	return binlogFields
}

func verify(schema *schemapb.CollectionSchema, storageVersion int64, insertLogs map[int64][]string) (map[int64][]string, *schemapb.CollectionSchema, error) {
	// check system fields (ts and rowID)
	countReferenceField := int64(common.RowIDField)
	switch storageVersion {
	case storage.StorageV1:
		if _, ok := insertLogs[common.TimeStampField]; !ok {
			return nil, nil, merr.WrapErrImportFailed("no binlog for Timestamp field")
		}
		if _, ok := insertLogs[common.RowIDField]; !ok {
			return nil, nil, merr.WrapErrImportFailed("no binlog for RowID field")
		}
	case storage.StorageV2, storage.StorageV3:
		// common.RowIDField and DefaultShortColumnGroupID are both 0; this is an
		// intent-clarity alias for V2/V3 system-field group, not a behavior change.
		countReferenceField = storagecommon.DefaultShortColumnGroupID
		if _, ok := insertLogs[storagecommon.DefaultShortColumnGroupID]; !ok {
			return nil, nil, merr.WrapErrImportFailed("no binlog for system fields")
		}
	}

	// check binlog file count, must be equal for all fields.
	// V2 column groups can be split into files at different rows.
	for fieldID, logs := range insertLogs {
		if storageVersion == storage.StorageV2 && len(logs) > 0 {
			continue
		}
		if len(logs) != len(insertLogs[countReferenceField]) {
			return nil, nil, merr.WrapErrImportFailedMsg("misaligned binlog count, field%d:%d, field%d:%d",
				fieldID, len(logs), countReferenceField, len(insertLogs[countReferenceField]))
		}
	}

	allFields := typeutil.GetAllFieldSchemas(schema)
	if storageVersion == storage.StorageV2 || storageVersion == storage.StorageV3 {
		for _, field := range allFields {
			if typeutil.IsVectorType(field.GetDataType()) {
				if _, ok := insertLogs[field.GetFieldID()]; !ok {
					// A nullable vector field has no column group in segments flushed
					// before it was added via AddCollectionField; the packed reader
					// fills the absent column with nulls. An element-nullable struct
					// sub-field has none in segments flushed before it was added to
					// its struct; the reader gives each row the element count of a
					// stored sibling, all elements null, or rejects the segment when
					// no stored sibling exists. Other vector fields must be provided.
					if field.GetNullable() || field.GetElementNullable() {
						continue
					}
					return nil, nil, merr.WrapErrImportFailedMsg("no binlog for field:%s", field.GetName())
				}
			}
		}
		return insertLogs, schema, nil
	}

	readSchema, err := selectImportFields(schema, func(id int64) bool {
		_, ok := insertLogs[id]
		return ok
	})
	if err != nil {
		return nil, nil, err
	}
	validInsertLogs := make(map[int64][]string)
	for _, field := range typeutil.GetAllFieldSchemas(readSchema) {
		// A kept struct may miss element-nullable sub-fields; the reader fills them.
		if logs, ok := insertLogs[field.GetFieldID()]; ok {
			validInsertLogs[field.GetFieldID()] = logs
		}
	}
	return validInsertLogs, readSchema, nil
}

// selectImportFields shares the V1 backup import field-selection contract with
// snapshot manifests. Columns are identified by physical FieldID, never by name.
// Leave absent optional fields out of the read schema: the existing Import task
// fills defaults, nullable fields and dynamic JSON using the full target schema.
// In particular, do not let the manifest reader synthesize a missing dynamic
// column as NULL or require it to be nullable before FillDynamicData can run.
func selectImportFields(schema *schemapb.CollectionSchema, hasField func(int64) bool) (*schemapb.CollectionSchema, error) {
	// Goal: support import binlog files to a different schema collection.
	//
	// What we know:
	// - The milvus-backup tool knows the original collection's schema, it has the ability to create
	//   a new collection from the old schema, it also supports restore data into an existing collection
	//   which could be different schema.
	// - The binlog field ids are parsed from the storage path, here we don't know the original field name.
	//   The binlogs are mapped by fieldID, which could lead to type error later.
	//
	// How to do:
	// - Always import pk field into the target collection no matter it is auto-id or not.
	// - Returns an error if the target collection has a Function output field, but the source collection has no this field.
	// - If both collections have the function output field, we do not re-run the Function when restoring from a backup.
	// - For nullable/defaultValue fields, the binlog is optional.
	// - For dynamic field, the binlog is optional.
	// - For other fields, if a field is not in the target collection's schema, just skip the binlog of this field.
	// - If the target collection's schema contains a field(not nullable/defaultValue) that the source collection
	// doesn't have, reports an error

	// Here we copy the schema for reading part of collection's data. The storage.NewBinlogRecordReader() requires
	// a schema and the schema must be consistent with the binglog files([]*datapb.FieldBinlog)
	cloneSchema := typeutil.Clone(schema)
	cloneSchema.Fields = []*schemapb.FieldSchema{}
	cloneSchema.StructArrayFields = []*schemapb.StructArrayFieldSchema{}
	cloneSchema.EnableDynamicField = false // this flag will be reset

	for _, field := range schema.GetFields() {
		id := field.GetFieldID()
		if !hasField(id) {
			// dynamic field, nullable field, default value field, optional, no need to check
			// they will be filled by AppendNullableDefaultFieldsData
			if field.GetIsDynamic() || field.GetNullable() || field.GetDefaultValue() != nil {
				continue
			}
			// primary key is required
			// function output field is also required
			// the other field must be provided
			return nil, merr.WrapErrImportFailedMsg("no binlog for field:%s", field.GetName())
		} else {
			// reset the cloneSchema.Fields
			cloneSchema.Fields = append(cloneSchema.Fields, field)
			if field.IsDynamic {
				cloneSchema.EnableDynamicField = true
			}
		}
	}

	// A struct is read when at least one of its sub-fields is stored. A missing
	// sub-field must be element-nullable: one added to the struct after the
	// segment was written, which the reader fills with the element counts of a
	// stored sibling, all elements null. Stored columns of dropped sub-fields
	// are not in the schema and are ignored.
	for _, structArrayField := range schema.GetStructArrayFields() {
		var firstMissing, firstRequiredMissing string
		missing := 0
		for _, field := range structArrayField.GetFields() {
			if hasField(field.GetFieldID()) {
				continue
			}
			missing++
			if firstMissing == "" {
				firstMissing = field.GetName()
			}
			if firstRequiredMissing == "" && !field.GetElementNullable() {
				firstRequiredMissing = field.GetName()
			}
		}

		if missing == len(structArrayField.GetFields()) {
			if structArrayField.GetNullable() {
				continue
			}
			return nil, merr.WrapErrImportFailedMsg("no binlog for struct field:%s", firstMissing)
		}
		if firstRequiredMissing != "" {
			return nil, merr.WrapErrImportFailedMsg("no binlog for struct field:%s", firstRequiredMissing)
		}
		cloneSchema.StructArrayFields = append(cloneSchema.StructArrayFields, structArrayField)
	}

	return cloneSchema, nil
}
