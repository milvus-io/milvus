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

package importv2

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/function/embedding"
	importcommon "github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/internal/util/importutilv2/importid"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func WrapTaskNotFoundError(taskID int64) error {
	return merr.WrapErrImportSysFailedMsg("cannot find import task with id %d", taskID)
}

func physicalImportChannel(route *internalpb.ImportShardRouting, logical string) string {
	if route == nil {
		return logical
	}
	for i, ch := range route.GetLogicalVchannels() {
		if ch == logical && i < len(route.GetPhysicalVchannels()) {
			return route.GetPhysicalVchannels()[i]
		}
	}
	return logical
}

func NewSyncTask(allocator allocator.Interface,
	metaCaches map[string]metacache.MetaCache,
	segment *datapb.ImportRequestSegment, collectionID int64, syncPack *syncmgr.SyncPack,
	storageConfig *indexpb.StorageConfig,
	importTarget *indexcgopb.StoragePluginContext,
) (*syncmgr.SyncTask, error) {
	return NewSyncTaskForChannel(allocator, metaCaches, segment, segment.GetVchannel(), collectionID, syncPack, storageConfig, importTarget)
}

func NewSyncTaskForChannel(allocator allocator.Interface,
	metaCaches map[string]metacache.MetaCache,
	segment *datapb.ImportRequestSegment, vchannel string, collectionID int64, syncPack *syncmgr.SyncPack,
	storageConfig *indexpb.StorageConfig,
	importTarget *indexcgopb.StoragePluginContext,
) (*syncmgr.SyncTask, error) {
	segmentID := segment.GetSegmentID()
	metaCache := metaCaches[vchannel]
	if metaCache == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing import channel %s", vchannel)
	}
	if _, ok := metaCache.GetSegmentByID(segmentID); !ok {
		return nil, merr.WrapErrSegmentNotFound(segmentID, "import failed")
	}

	syncPack.WithPluginContext(importTarget).
		WithCollectionID(collectionID).
		WithPartitionID(segment.GetPartitionID()).
		WithChannelName(vchannel).
		WithSegmentID(segmentID).
		WithDataSource(metrics.BulkinsertDataSourceLabel)

	task := syncmgr.NewSyncTask().
		WithAllocator(allocator).
		WithMetaCache(metaCache).
		WithSchema(metaCache.GetSchema(0)). // TODO specify import schema if needed
		WithSyncPack(syncPack).
		WithStorageConfig(storageConfig).
		WithWriteRetryOptions(newWriteRetryOptions()...)
	return task, nil
}

// newWriteRetryOptions builds the retry options for import writes. The options are
// order-sensitive: retry.Sleep raises maxSleepTime to 2*initial, so MaxSleepTime must
// follow Sleep. The paramtable formatters guarantee both intervals are positive, which
// keeps retry.Do from degenerating into a zero-delay loop under attempts=0. RetryErr is
// order-independent and is appended last.
func newWriteRetryOptions() []retry.Option {
	params := &paramtable.Get().DataNodeCfg
	initialInterval := time.Duration(params.ImportWriteRetryInitialInterval.GetAsInt()) * time.Second
	maxInterval := time.Duration(params.ImportWriteRetryMaxInterval.GetAsInt()) * time.Second
	return []retry.Option{
		retry.Attempts(params.ImportMaxWriteRetryAttempts.GetAsUint()), // 0 = unlimited, preserved on purpose
		retry.Sleep(initialInterval),
		retry.MaxSleepTime(maxInterval),
		// The write-retry loop only exists to absorb transient storage faults. ID
		// exhaustion cannot be fixed by retrying against the same local allocator, so
		// treat it as terminal. Supplying a RetryErr predicate replaces retry.Do's
		// default InputError abort, so preserve that too.
		retry.RetryErr(func(err error) bool {
			if allocator.IsIDExhausted(err) {
				return false
			}
			return merr.GetErrorType(err) != merr.InputError
		}),
	}
}

func NewImportSegmentInfo(syncTask syncmgr.Task, metaCaches map[string]metacache.MetaCache) (*datapb.ImportSegmentInfo, error) {
	segmentID := syncTask.SegmentID()
	insertBinlogs, statsBinlog, deltaLog, bm25Log := syncTask.(*syncmgr.SyncTask).Binlogs()
	metaCache := metaCaches[syncTask.ChannelName()]
	segment, ok := metaCache.GetSegmentByID(segmentID)
	if !ok {
		return nil, merr.WrapErrSegmentNotFound(segmentID, "import failed")
	}
	var deltaLogs []*datapb.FieldBinlog
	if len(deltaLog.GetBinlogs()) > 0 {
		deltaLogs = []*datapb.FieldBinlog{deltaLog}
	}
	return &datapb.ImportSegmentInfo{
		SegmentID:    segmentID,
		ImportedRows: segment.FlushedRows(),
		Binlogs:      lo.Values(insertBinlogs),
		Statslogs:    lo.Values(statsBinlog),
		Bm25Logs:     lo.Values(bm25Log),
		Deltalogs:    deltaLogs,
		ManifestPath: segment.ManifestPath(),
		// Report the writer-built cumulative Statistics so DataCoord persists
		// it directly.
		Stats: segment.Statistics().Publish(),
	}, nil
}

// SegmentPicker chooses the target segment for every piece of data an import
// task syncs. Within one (vchannel, partition) it always picks the segment that
// has been assigned the least data so far, so the preallocated segments fill up
// evenly: their assigned sizes never differ by more than the largest single
// piece, and every segment receives data once the number of pieces reaches the
// number of segments.
//
// The assigned size is only meaningful for comparing segments against each
// other. It is not the metric DataCoord sizes segments with, so it must not be
// compared against the segment max size.
//
// A picker lives as long as its task and is shared by the task's clones. Files
// of one task are imported concurrently, so it is safe for concurrent use.
type SegmentPicker struct {
	mu       sync.Mutex
	assigned map[int64]int64 // segmentID -> size assigned so far
}

func NewSegmentPicker() *SegmentPicker {
	return &SegmentPicker{assigned: make(map[int64]int64)}
}

// PickSegment returns the least loaded candidate segment of the given vchannel
// and partition, and charges size to it. Ties go to the smallest segment ID.
// The size is charged at pick time rather than after the data is written,
// otherwise concurrent callers would all see the same segment as the least
// loaded one.
func (p *SegmentPicker) PickSegment(segments []*datapb.ImportRequestSegment, vchannel string, partitionID int64, size int64) (int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	picked, found := int64(0), false
	for _, info := range segments {
		if info.GetVchannel() != vchannel || info.GetPartitionID() != partitionID {
			continue
		}
		id := info.GetSegmentID()
		if !found || p.assigned[id] < p.assigned[picked] ||
			(p.assigned[id] == p.assigned[picked] && id < picked) {
			picked, found = id, true
		}
	}
	if !found {
		return 0, merr.WrapErrServiceInternalMsg("no candidate segments found for channel %s and partition %d",
			vchannel, partitionID)
	}
	// Charge at least 1 so that zero-sized pieces still rotate across the
	// segments instead of all landing on the smallest segment ID.
	p.assigned[picked] += max(size, 1)
	return picked, nil
}

func CheckRowsEqual(schema *schemapb.CollectionSchema, data *storage.InsertData) error {
	if len(data.Data) == 0 {
		return nil
	}
	allFields := typeutil.GetAllFieldSchemas(schema)
	idToField := lo.KeyBy(allFields, func(field *schemapb.FieldSchema) int64 {
		return field.GetFieldID()
	})

	rows, baseFieldID := GetInsertDataRowCount(data, schema)
	for fieldID, d := range data.Data {
		tempField := idToField[fieldID]
		if d.RowNum() == 0 && (CanBeZeroRowField(tempField)) {
			continue
		}
		if d.RowNum() != rows {
			return merr.WrapErrImportFailed(
				fmt.Sprintf("imported rows are not aligned, field '%s' with '%d' rows, field '%s' with '%d' rows",
					idToField[baseFieldID].GetName(), rows, tempField.GetName(), d.RowNum()))
		}
	}
	return nil
}

// NormalizeStructArrayFields brings the struct columns of one read batch into
// the shape the writer expects: it backfills absent element-nullable
// sub-fields (importcommon.FillMissingStructSubFields) and then verifies the
// sub-fields of every struct agree row by row (CheckStructArrayConsistency).
// The JSON, CSV and Parquet readers already hand out filled batches, so that
// their batch memory limit sees the filled columns; the fill here is a backstop
// and leaves a filled batch as is. Preimport and import both call it.
func NormalizeStructArrayFields(schema *schemapb.CollectionSchema, data *storage.InsertData) error {
	if err := importcommon.FillMissingStructSubFields(schema, data); err != nil {
		return err
	}
	return CheckStructArrayConsistency(schema, data)
}

// CheckStructArrayConsistency verifies that within each StructArrayField all
// sub-field columns are row-wise consistent: for every row, the sub-fields
// must agree on null-ness, and, when the row is valid, on the number of
// struct elements (array length for scalar Array sub-fields, vector count
// for ArrayOfVector sub-fields; for element-nullable sub-fields the length of
// the element valid_data, null elements included). The proxy enforces this
// invariant on the insert path (checkAndFlattenStructFieldData), and the
// JSON/CSV/Parquet importers produce consistent columns by construction
// (NumPy carries no struct data and leaves struct rows null), but binlog import
// deserializes each sub-field's binlogs independently — divergent sub-field
// data would otherwise be persisted and poison the segment (query-time
// assertion failures or silently wrong element-level filter results).
// Cost is O(rows * subFields), negligible compared with reading the data.
func CheckStructArrayConsistency(schema *schemapb.CollectionSchema, data *storage.InsertData) error {
	type subColumn struct {
		schema    *schemapb.FieldSchema
		data      storage.FieldData
		validData []bool
	}
	for _, structField := range schema.GetStructArrayFields() {
		subFields := structField.GetFields()
		columns := make([]subColumn, 0, len(subFields))
		var firstAbsent string
		for _, subField := range subFields {
			fieldData, ok := data.Data[subField.GetFieldID()]
			if !ok || fieldData == nil {
				if firstAbsent == "" {
					firstAbsent = subField.GetName()
				}
				continue
			}

			var validData []bool
			if fieldData.GetNullable() {
				switch fd := fieldData.(type) {
				case *storage.ArrayFieldData:
					validData = fd.ValidData
				case *storage.VectorArrayFieldData:
					validData = fd.ValidData
				default:
					return merr.WrapErrImportSysFailedMsg(
						"unexpected nullable column type '%s' for sub-field '%s' of struct field '%s'",
						fieldData.GetDataType().String(), subField.GetName(), structField.GetName())
				}
				if len(validData) != fieldData.RowNum() {
					return merr.WrapErrImportSysFailedMsg(
						"nullable sub-field '%s' of struct field '%s' has invalid ValidData length %d, expected %d",
						subField.GetName(), structField.GetName(), len(validData), fieldData.RowNum())
				}
			}

			if fieldData.RowNum() == 0 {
				if firstAbsent == "" {
					firstAbsent = subField.GetName()
				}
				continue
			}
			columns = append(columns, subColumn{schema: subField, data: fieldData, validData: validData})
		}
		// A struct must be supplied whole: either all sub-fields present or all
		// absent. A partial set is malformed input — the absent sub-fields get
		// backfilled as all-NULL (AppendNullableDefaultFieldsData) while the
		// present ones carry real elements, producing per-row element-count
		// mismatches that poison the segment. (checkAndFlattenStructFieldData
		// enforces the same on the proxy insert path.) Absent element-nullable
		// sub-fields are filled by importcommon.FillMissingStructSubFields
		// before this check, which also rejects absent required ones, so this
		// is a backstop.
		if len(columns) == 0 {
			continue
		}
		if len(columns) < len(subFields) {
			return merr.WrapErrImportFailedMsg(
				"struct field '%s' has a partial sub-field set: sub-field '%s' is present but sub-field '%s' is missing; provide all sub-fields or none",
				structField.GetName(), columns[0].schema.GetName(), firstAbsent)
		}
		ref := columns[0]
		rows := ref.data.RowNum()
		for _, col := range columns[1:] {
			if col.data.RowNum() != rows {
				return merr.WrapErrImportFailedMsg(
					"struct field '%s' has misaligned sub-fields, sub-field '%s' with '%d' rows, sub-field '%s' with '%d' rows",
					structField.GetName(), ref.schema.GetName(), rows, col.schema.GetName(), col.data.RowNum())
			}
		}

		for i := 0; i < rows; i++ {
			refValid := !ref.data.GetNullable() || ref.validData[i]
			refCount := -1
			if refValid {
				var err error
				refCount, err = importcommon.StructSubFieldRowElementCount(ref.data, ref.schema, i, structField.GetName())
				if err != nil {
					return err
				}
			}
			for _, col := range columns[1:] {
				valid := !col.data.GetNullable() || col.validData[i]
				if valid != refValid {
					return merr.WrapErrImportFailedMsg(
						"struct field '%s' has inconsistent sub-field null-ness at row %d, sub-field '%s' valid=%t, sub-field '%s' valid=%t",
						structField.GetName(), i, ref.schema.GetName(), refValid, col.schema.GetName(), valid)
				}
				if !valid {
					continue
				}
				count, err := importcommon.StructSubFieldRowElementCount(col.data, col.schema, i, structField.GetName())
				if err != nil {
					return err
				}
				if count != refCount {
					return merr.WrapErrImportFailedMsg(
						"struct field '%s' has inconsistent element count at row %d, sub-field '%s' with %d elements, sub-field '%s' with %d elements",
						structField.GetName(), i, ref.schema.GetName(), refCount, col.schema.GetName(), count)
				}
			}
		}
	}
	return nil
}

// appendSystemFieldsDataWithCursor assigns the autoID PK/RowID/timestamp of a batch read
// from one import file. Row ids come from the file's per-file range (cur), or from the
// task's log id range when the file carries none (legacy / binlog jobs). A row only takes an
// id when a PK (autoID, none present in the file) or a RowID is missing, so a backup restore
// does not burn ids it already carries.
func appendSystemFieldsDataWithCursor(task *ImportTask, data *storage.InsertData, rowNum int, cur *importid.FileIDRange) error {
	pkField, err := typeutil.GetPrimaryFieldSchema(task.GetSchema())
	if err != nil {
		return err
	}
	pkData, ok := data.Data[pkField.GetFieldID()]
	allowInsertAutoID, _ := common.IsAllowInsertAutoID(task.req.Schema.GetProperties()...)
	// A row only needs synthesized IDs when a primary key (autoID and none present in
	// the file) or a RowID is missing. Backup/binlog restore carries its own PK, RowID
	// and timestamp, so it must not burn one ID per row from the task's IDRange -- that
	// is what made the pre-allocated budget scale with totalRows (and overflow uint32)
	// instead of with its actual logID-only demand.
	needPK := pkField.GetAutoID() && (!ok || pkData == nil || pkData.RowNum() == 0 || !allowInsertAutoID)
	_, hasRowID := data.Data[common.RowIDField]
	needRowID := !hasRowID

	var ids []int64
	if needPK || needRowID {
		ids = make([]int64, rowNum)
		var start int64
		if cur != nil {
			start, err = cur.Take(rowNum)
		} else {
			start, _, err = task.allocator.Alloc(uint32(rowNum))
		}
		if err != nil {
			return err
		}
		for i := 0; i < rowNum; i++ {
			ids[i] = start + int64(i)
		}
	}
	if needPK {
		switch pkField.GetDataType() {
		case schemapb.DataType_Int64:
			data.Data[pkField.GetFieldID()] = &storage.Int64FieldData{Data: ids}
		case schemapb.DataType_VarChar:
			strIDs := lo.Map(ids, func(id int64, _ int) string {
				return strconv.FormatInt(id, 10)
			})
			data.Data[pkField.GetFieldID()] = &storage.StringFieldData{Data: strIDs, DataType: pkField.GetDataType()}
		}
	}
	if needRowID {
		data.Data[common.RowIDField] = &storage.Int64FieldData{Data: ids}
	}
	if _, ok := data.Data[common.TimeStampField]; !ok {
		tss := make([]int64, rowNum)
		ts := int64(task.req.GetTs())
		for i := 0; i < rowNum; i++ {
			tss[i] = ts
		}
		data.Data[common.TimeStampField] = &storage.Int64FieldData{Data: tss}
	}
	return nil
}

// AppendPreallocatedSystemFields materializes the deterministic RowID and
// AutoID PK assigned to one ordinary ImportFile.  The range is [begin, end)
// and the caller owns the per-file offset.  Backup import does not call this
// helper and therefore keeps the source PK/RowID/timestamp.
func AppendPreallocatedSystemFields(schema *schemapb.CollectionSchema, data *storage.InsertData, rowNum int, idRange *commonpb.IDRange, offset *int64) error {
	if schema == nil || data == nil || offset == nil || idRange == nil || rowNum < 0 {
		return merr.WrapErrDataIntegrityMsg("invalid preallocated import ID input")
	}
	if idRange.GetEnd() < idRange.GetBegin() || *offset < 0 || int64(rowNum) > idRange.GetEnd()-idRange.GetBegin()-*offset {
		return merr.WrapErrDataIntegrityMsg(
			"preallocated import ID range exhausted: begin=%d end=%d offset=%d rows=%d",
			idRange.GetBegin(), idRange.GetEnd(), *offset, rowNum)
	}
	pkField, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return err
	}
	ids := make([]int64, rowNum)
	for index := range ids {
		ids[index] = idRange.GetBegin() + *offset + int64(index)
	}
	*offset += int64(rowNum)

	pkData, hasPK := data.Data[pkField.GetFieldID()]
	allowInsertAutoID, _ := common.IsAllowInsertAutoID(schema.GetProperties()...)
	if pkField.GetAutoID() && (!hasPK || pkData == nil || pkData.RowNum() == 0 || !allowInsertAutoID) {
		switch pkField.GetDataType() {
		case schemapb.DataType_Int64:
			data.Data[pkField.GetFieldID()] = &storage.Int64FieldData{Data: ids}
		case schemapb.DataType_VarChar:
			data.Data[pkField.GetFieldID()] = &storage.StringFieldData{Data: lo.Map(ids, func(id int64, _ int) string {
				return strconv.FormatInt(id, 10)
			})}
		default:
			return merr.WrapErrDataIntegrityMsg("unsupported AutoID PK type %s", pkField.GetDataType())
		}
	}
	data.Data[common.RowIDField] = &storage.Int64FieldData{Data: ids}
	return nil
}

type nullDefaultAppender[T any] struct{}

func (h *nullDefaultAppender[T]) AppendDefault(fieldData storage.FieldData, defaultVal T, rowNum int) error {
	values := make([]T, rowNum)
	if fieldData.GetNullable() {
		validData := make([]bool, rowNum)
		for i := 0; i < rowNum; i++ {
			validData[i] = true    // all true
			values[i] = defaultVal // fill with default value
		}
		return fieldData.AppendRows(values, validData)
	} else {
		for i := 0; i < rowNum; i++ {
			values[i] = defaultVal // fill with default value
		}
		return fieldData.AppendDataRows(values)
	}
}

func (h *nullDefaultAppender[T]) AppendNull(fieldData storage.FieldData, rowNum int) error {
	if fieldData.GetNullable() {
		values := make([]T, rowNum)
		validData := make([]bool, rowNum)
		for i := 0; i < rowNum; i++ {
			validData[i] = false
		}
		return fieldData.AppendRows(values, validData)
	}
	return nil
}

func IsFillableField(field *schemapb.FieldSchema) bool {
	nullable := field.GetNullable()
	defaultVal := field.GetDefaultValue()
	return nullable || defaultVal != nil
}

func AppendNullableDefaultFieldsData(schema *schemapb.CollectionSchema, data *storage.InsertData, rowNum int) error {
	allFields := typeutil.GetAllFieldSchemas(schema)
	for _, field := range allFields {
		if !IsFillableField(field) {
			continue
		}

		tempData, ok := data.Data[field.GetFieldID()]
		if ok && tempData != nil {
			// values have been read from data file, row number must be equal to other fields
			// checked by CheckRowsEqual() in preImportTask , double-check here
			if tempData.RowNum() == rowNum {
				continue
			}
			if tempData.RowNum() > 0 && tempData.RowNum() != rowNum {
				return merr.WrapErrImportFailed(
					fmt.Sprintf("imported rows are not aligned, field '%s' with '%d' rows, other fields with '%d' rows",
						field.GetName(), tempData.RowNum(), rowNum))
			}
		}

		// if the FieldData is not found, or it is nil, add a new column and fill with null or default
		dataType := field.GetDataType()
		fieldData, err := storage.NewFieldDataBuilder(dataType, field).WithCapacity(rowNum).Build()
		if err != nil {
			return err
		}
		data.Data[field.GetFieldID()] = fieldData

		nullable := field.GetNullable()
		defaultVal := field.GetDefaultValue()

		// bool/int8/int16/int32/int64/float/double/varchar/json/array can be null value
		// bool/int8/int16/int32/int64/float/double/varchar can be default value
		switch dataType {
		case schemapb.DataType_Bool:
			appender := &nullDefaultAppender[bool]{}
			if defaultVal != nil {
				v := defaultVal.GetBoolData()
				err = appender.AppendDefault(fieldData, v, rowNum)
			} else if nullable {
				err = appender.AppendNull(fieldData, rowNum)
			}
		case schemapb.DataType_Int8:
			appender := &nullDefaultAppender[int8]{}
			if defaultVal != nil {
				v := defaultVal.GetIntData()
				err = appender.AppendDefault(fieldData, int8(v), rowNum)
			} else if nullable {
				err = appender.AppendNull(fieldData, rowNum)
			}
		case schemapb.DataType_Int16:
			appender := &nullDefaultAppender[int16]{}
			if defaultVal != nil {
				v := defaultVal.GetIntData()
				err = appender.AppendDefault(fieldData, int16(v), rowNum)
			} else if nullable {
				err = appender.AppendNull(fieldData, rowNum)
			}
		case schemapb.DataType_Int32:
			appender := &nullDefaultAppender[int32]{}
			if defaultVal != nil {
				v := defaultVal.GetIntData()
				err = appender.AppendDefault(fieldData, v, rowNum)
			} else if nullable {
				err = appender.AppendNull(fieldData, rowNum)
			}
		case schemapb.DataType_Int64:
			appender := &nullDefaultAppender[int64]{}
			if defaultVal != nil {
				v := defaultVal.GetLongData()
				err = appender.AppendDefault(fieldData, v, rowNum)
			} else if nullable {
				err = appender.AppendNull(fieldData, rowNum)
			}
		case schemapb.DataType_Float:
			appender := &nullDefaultAppender[float32]{}
			if defaultVal != nil {
				v := defaultVal.GetFloatData()
				err = appender.AppendDefault(fieldData, v, rowNum)
			} else if nullable {
				err = appender.AppendNull(fieldData, rowNum)
			}
		case schemapb.DataType_Double:
			appender := &nullDefaultAppender[float64]{}
			if defaultVal != nil {
				v := defaultVal.GetDoubleData()
				err = appender.AppendDefault(fieldData, v, rowNum)
			} else if nullable {
				err = appender.AppendNull(fieldData, rowNum)
			}
		case schemapb.DataType_Timestamptz:
			appender := &nullDefaultAppender[int64]{}
			if defaultVal != nil {
				v := defaultVal.GetTimestamptzData()
				err = appender.AppendDefault(fieldData, v, rowNum)
			} else if nullable {
				err = appender.AppendNull(fieldData, rowNum)
			}
		case schemapb.DataType_VarChar, schemapb.DataType_Text:
			appender := &nullDefaultAppender[string]{}
			if defaultVal != nil {
				v := defaultVal.GetStringData()
				err = appender.AppendDefault(fieldData, v, rowNum)
			} else if nullable {
				err = appender.AppendNull(fieldData, rowNum)
			}
		case schemapb.DataType_JSON:
			if nullable {
				appender := &nullDefaultAppender[[]byte]{}
				err = appender.AppendNull(fieldData, rowNum)
			}
		case schemapb.DataType_Array:
			if nullable {
				appender := &nullDefaultAppender[*schemapb.ScalarField]{}
				err = appender.AppendNull(fieldData, rowNum)
			}
		case schemapb.DataType_FloatVector,
			schemapb.DataType_Float16Vector,
			schemapb.DataType_BFloat16Vector,
			schemapb.DataType_BinaryVector,
			schemapb.DataType_SparseFloatVector,
			schemapb.DataType_Int8Vector,
			schemapb.DataType_ArrayOfVector:
			if nullable {
				for i := 0; i < rowNum; i++ {
					if err = fieldData.AppendRow(nil); err != nil {
						return err
					}
				}
			}
		default:
			return merr.WrapErrServiceInternalMsg("unexpected data type: %d, cannot be filled with default value", dataType)
		}

		if err != nil {
			return err
		}
	}

	return nil
}

func FillDynamicData(schema *schemapb.CollectionSchema, data *storage.InsertData, rowNum int) error {
	if !schema.GetEnableDynamicField() {
		return nil
	}
	dynamicField := typeutil.GetDynamicField(schema)
	if dynamicField == nil {
		return merr.WrapErrImportSysFailed("collection schema is illegal, enable_dynamic_field is true but the dynamic field doesn't exist")
	}

	tempData, ok := data.Data[dynamicField.GetFieldID()]
	if ok && tempData != nil {
		// values have been read from data file, row number must be equal to other fields
		// checked by CheckRowsEqual() in preImportTask , double-check here
		if tempData.RowNum() == rowNum {
			return nil
		}
		if tempData.RowNum() > 0 && tempData.RowNum() != rowNum {
			return merr.WrapErrImportFailed(
				fmt.Sprintf("imported rows are not aligned, field '%s' with '%d' rows, other fields with '%d' rows",
					dynamicField.GetName(), tempData.RowNum(), rowNum))
		}
	}

	// if the FieldData is not found, or it is nil, add a new column and fill with empty json
	fieldData, err := storage.NewFieldDataBuilder(dynamicField.GetDataType(), dynamicField).WithCapacity(rowNum).Build()
	if err != nil {
		return err
	}
	jsonFD := fieldData.(*storage.JSONFieldData)
	bs := []byte("{}")
	for i := 0; i < rowNum; i++ {
		jsonFD.Data = append(jsonFD.Data, bs)
	}
	data.Data[dynamicField.GetFieldID()] = fieldData
	return nil
}

func RunEmbeddingFunction(task *ImportTask, data *storage.InsertData) error {
	mlog.Info(context.TODO(), "start to run embedding function")
	schema := task.GetSchema()
	allowNonBM25Outputs := common.GetCollectionAllowInsertNonBM25FunctionOutputs(schema.GetProperties())
	if err := embedding.RunAll(context.Background(), schema, data, embedding.RunOptions{
		ClusterID:           task.req.GetClusterID(),
		DBName:              schema.GetDbName(),
		AllowNonBM25Outputs: allowNonBM25Outputs,
	}); err != nil {
		return errors.Wrap(merr.ErrInvalidInsertData, err.Error())
	}
	return nil
}

func CanBeZeroRowField(field *schemapb.FieldSchema) bool {
	if field.GetIsPrimaryKey() && field.GetAutoID() {
		return true // auto-generated primary key, the row count must be 0
	}
	if field.GetIsDynamic() {
		return true // dyanmic field, row count could be 0
	}
	if field.GetIsFunctionOutput() {
		return true // function output field, row count could be 0
	}
	if IsFillableField(field) {
		return true // nullable/default_value field can be automatically filled if the file doesn't contain this column
	}
	if field.GetElementNullable() {
		return true // element-nullable struct sub-field, filled from its siblings by importcommon.FillMissingStructSubFields
	}
	return false
}

func GetInsertDataRowCount(data *storage.InsertData, schema *schemapb.CollectionSchema) (int, int64) {
	fields := lo.KeyBy(schema.GetFields(), func(field *schemapb.FieldSchema) int64 {
		return field.GetFieldID()
	})
	for _, structField := range schema.GetStructArrayFields() {
		for _, subField := range structField.GetFields() {
			fields[subField.GetFieldID()] = subField
		}
	}

	for fieldID, fd := range data.Data {
		if fd == nil {
			// normally is impossible, just to avoid potential crash here
			continue
		}
		if fd.RowNum() == 0 && CanBeZeroRowField(fields[fieldID]) {
			continue
		}

		// any field that carries rows decides the row count; readers reject a
		// file that provides no field of the collection, so at least one does
		if fd.RowNum() != 0 {
			return fd.RowNum(), fieldID
		}
	}
	return 0, 0
}

func LogStats(manager TaskManager) {
	logFunc := func(tasks []Task, taskType TaskType) {
		byState := lo.GroupBy(tasks, func(t Task) datapb.ImportTaskStateV2 {
			return t.GetState()
		})
		mlog.Info(context.TODO(), "import task stats", mlog.String("type", taskType.String()),
			mlog.Int("pending", len(byState[datapb.ImportTaskStateV2_Pending])),
			mlog.Int("inProgress", len(byState[datapb.ImportTaskStateV2_InProgress])),
			mlog.Int("completed", len(byState[datapb.ImportTaskStateV2_Completed])),
			mlog.Int("failed", len(byState[datapb.ImportTaskStateV2_Failed])))
	}
	tasks := manager.GetBy(WithType(PreImportTaskType))
	logFunc(tasks, PreImportTaskType)
	tasks = manager.GetBy(WithType(ImportTaskType))
	logFunc(tasks, ImportTaskType)
}

func UnsetAutoID(schema *schemapb.CollectionSchema) {
	for _, field := range schema.GetFields() {
		if field.GetIsPrimaryKey() && field.GetAutoID() {
			field.AutoID = false
			return
		}
	}
}

func NewMetaCache(req *datapb.ImportRequest, storageVersion int64, useLoonFFI bool) map[string]metacache.MetaCache {
	metaCaches := make(map[string]metacache.MetaCache)
	schema := typeutil.AppendSystemFields(req.GetSchema())
	newPKStats := func(*datapb.SegmentInfo) pkoracle.PkStat { return pkoracle.NewBloomFilterSet() }
	for _, channel := range routing.ImportWALChannels(req.GetShardRouting(), req.GetVchannels()) {
		info := &datapb.ChannelWatchInfo{
			Vchan: &datapb.VchannelInfo{
				CollectionID: req.GetCollectionID(),
				ChannelName:  channel,
			},
			Schema: schema,
		}
		metaCaches[channel] = metacache.NewMetaCache(info, newPKStats, metacache.NoneBm25StatsFactory)
	}
	// Files may share an output segment. Publish its initial state once, before any file can sync.
	for _, output := range req.GetRequestSegments() {
		physical := physicalImportChannel(req.GetShardRouting(), output.GetVchannel())
		cache := metaCaches[physical]
		if cache == nil {
			continue
		}
		segment := &datapb.SegmentInfo{
			ID:             output.GetSegmentID(),
			State:          commonpb.SegmentState_Importing,
			CollectionID:   req.GetCollectionID(),
			PartitionID:    output.GetPartitionID(),
			InsertChannel:  physical,
			StorageVersion: storageVersion,
		}
		if useLoonFFI {
			basePath := storage.SegmentManifestBasePath(req.GetStorageConfig().GetRootPath(), segment.CollectionID, segment.PartitionID, segment.ID)
			segment.ManifestPath = packed.MarshalManifestPath(basePath, packed.ManifestEarliest)
		}
		cache.AddSegment(segment, newPKStats, metacache.NewBM25StatsFactory)
	}
	return metaCaches
}
