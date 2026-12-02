// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package dml

import (
	"context"
	"fmt"
	"strconv"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/proxy/channelmgr"
	"github.com/milvus-io/milvus/internal/proxy/dql"
	"github.com/milvus-io/milvus/internal/proxy/fieldvalidator"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/requestutil"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type UpsertTask struct {
	baseTask
	Condition

	upsertMsg *msgstream.UpsertMsg
	req       *milvuspb.UpsertRequest
	baseMsg   msgstream.BaseMsg

	ctx context.Context

	timestamps     []uint64
	rowIDs         []int64
	result         *milvuspb.MutationResult
	idAllocator    *allocator.IDAllocator
	collectionName string
	collectionID   UniqueID
	chMgr          channelmgr.ChannelsMgr

	vChannels        []vChan
	pChannels        []pChan
	schema           *schemaInfo
	partitionKeyMode bool
	partitionKeys    *schemapb.FieldData
	// oldIDs supply Delete PKs only when no query prepared an explicit subset.
	// Queried Upserts delete only the original PKs classified as existing.
	oldIDs          *schemapb.IDs
	schemaTimestamp uint64
	schemaVersion   int32

	// write after read, generate write part by queryPreExecute
	node taskmodel.TaskNode

	deletePKs       *schemapb.IDs
	insertFieldData []*schemapb.FieldData
	// partialUpdateCASGroups binds one partial-update attempt to the metadata
	// prepared before its MVCC query starts.
	partialUpdateCASGroups map[string]*messagespb.PartialUpdateCAS // vchannel -> metadata
	// Original user fields, captured before function generation and never modified.
	partialUpdateOriginalFields []*schemapb.FieldData
	// Allocated AutoIDs indexed by original request row, stable across retries.
	partialUpdateAllocatedIDs map[int]int64
	// Complete destination IDs in request order, saved after each PK allocation.
	partialUpdateResultIDs  *schemapb.IDs
	fieldPartialUpdatePlans map[string]*fieldPartialUpdatePlan

	queryUsage      *querymeter.ReadUsageAccumulator
	meterWriteUsage bool
	writeBytes      int64
	partialState    *partialUpsertState
	storageCost     segcore.StorageCost
	writeState      requestutil.ConditionalWriteState
	requestSize     int
	mutationSize    int
}

// NewUpsertTask constructs an upsert task. It takes the host node and the
// request plus the allocator input, deriving the rest from the taskmodel.TaskNode
// contract.
func NewUpsertTask(ctx context.Context, node taskmodel.TaskNode, request *milvuspb.UpsertRequest, idAllocator *allocator.IDAllocator) *UpsertTask {
	return &UpsertTask{
		baseTask: baseTask{
			MetaCache: node.GetMetaCache(),
		},
		baseMsg: msgstream.BaseMsg{
			HashValues: request.HashKeys,
		},
		ctx:       ctx,
		Condition: NewTaskCondition(ctx),
		req:       request,
		result: &milvuspb.MutationResult{
			Status: merr.Success(),
			IDs: &schemapb.IDs{
				IdField: nil,
			},
		},
		idAllocator:     idAllocator,
		chMgr:           node.ChMgr(),
		schemaTimestamp: request.SchemaTimestamp,
		node:            node,
	}
}

// EnableQueryReadUsage opts the Upsert task into lookup metering.
func (ut *UpsertTask) EnableQueryReadUsage() {
	ut.queryUsage = &querymeter.ReadUsageAccumulator{}
}

func (ut *UpsertTask) QueryReadBytes() (int64, bool) {
	if ut.queryUsage == nil {
		return 0, false
	}
	return ut.queryUsage.Bytes()
}

// EnableWriteUsage opts the upsert into request byte metering.
func (ut *UpsertTask) EnableWriteUsage() {
	ut.meterWriteUsage = true
}

func (ut *UpsertTask) WriteBytes() int64 {
	if ut.partialState != nil {
		return ut.writeBytes + ut.partialState.deleteBytes
	}
	return ut.writeBytes + primaryKeyBytes(ut.UpsertMsg().DeleteMsg.GetPrimaryKeys())
}

// Result returns the mutation result after execution.
func (ut *UpsertTask) Result() *milvuspb.MutationResult {
	return ut.result
}

// Request returns the original upsert request.
func (ut *UpsertTask) Request() *milvuspb.UpsertRequest {
	return ut.req
}

// AccountingSizes retains the first prepared partial batch across subset retries.
func (ut *UpsertTask) AccountingSizes() (int, int) {
	if ut.partialState != nil {
		return ut.requestSize, ut.mutationSize
	}
	msg := ut.UpsertMsg()
	return proto.Size(ut.req), msg.InsertMsg.Size() + msg.DeleteMsg.Size()
}

func (ut *UpsertTask) conditionalWriteState() *requestutil.ConditionalWriteState {
	if ut.ctx != nil {
		if state := requestutil.ConditionalWriteStateFromContext(ut.ctx); state != nil {
			return state
		}
	}
	return &ut.writeState
}

func (ut *UpsertTask) WaitToFinish() error {
	err := ut.Condition.WaitToFinish()
	if ut.req.GetWriteCondition() != nil && merr.IsCanceledOrTimeout(err) {
		return ut.conditionalWriteState().Cancel(err)
	}
	return err
}

// UpsertMsg returns the underlying upsert message.
func (ut *UpsertTask) UpsertMsg() *msgstream.UpsertMsg {
	return ut.upsertMsg
}

// StorageCost returns the storage cost reported by the last execution.
func (ut *UpsertTask) StorageCost() segcore.StorageCost {
	return ut.storageCost
}

// TraceCtx returns UpsertTask context
func (it *UpsertTask) TraceCtx() context.Context {
	return it.ctx
}

func (it *UpsertTask) ID() UniqueID {
	return it.req.Base.MsgID
}

func (it *UpsertTask) SetID(uid UniqueID) {
	it.req.Base.MsgID = uid
}

func (it *UpsertTask) Name() string {
	return taskmodel.UpsertTaskName
}

func (it *UpsertTask) Type() commonpb.MsgType {
	return it.req.Base.MsgType
}

func (it *UpsertTask) BeginTs() Timestamp {
	return it.baseMsg.BeginTimestamp
}

func (it *UpsertTask) SetTs(ts Timestamp) {
	it.baseMsg.BeginTimestamp = ts
	it.baseMsg.EndTimestamp = ts
}

func (it *UpsertTask) EndTs() Timestamp {
	return it.baseMsg.EndTimestamp
}

// refreshMutationResultCounts synchronizes the response with the prepared
// insert/delete payload for the current Upsert attempt.
func (it *UpsertTask) refreshMutationResultCounts() {
	it.result.DeleteCnt = it.upsertMsg.DeleteMsg.NumRows
	it.result.InsertCnt = int64(it.upsertMsg.InsertMsg.NumRows)
	it.result.UpsertCnt = it.result.InsertCnt
}

func (it *UpsertTask) SetChannels() error {
	collID, err := it.GetMetaCache().GetCollectionID(it.ctx, it.req.GetDbName(), it.req.CollectionName)
	if err != nil {
		return err
	}
	channels, err := it.chMgr.GetChannels(collID)
	if err != nil {
		return err
	}
	it.pChannels = channels
	return nil
}

func (it *UpsertTask) GetChannels() []pChan {
	return it.pChannels
}

func (it *UpsertTask) OnEnqueue() error {
	if it.req.Base == nil {
		it.req.Base = commonpbutil.NewMsgBase()
	}
	it.req.Base.MsgType = commonpb.MsgType_Upsert
	it.req.Base.SourceID = paramtable.GetNodeID()
	return nil
}

// retrieveByPKs reads the rows an upsert replaces. An unloaded collection is loaded
// first, and the read restarts when its view retires. Readiness waits and retry
// backoff release the DML slot; each read and the subsequent mutation reacquire
// a slot while retaining the same task state.
func retrieveByPKs(ctx context.Context, t *UpsertTask, ids *schemapb.IDs, outputFields []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
	queryRunner, ok := t.node.(taskmodel.QueryRunner)
	if !ok {
		return nil, segcore.StorageCost{}, merr.WrapErrServiceInternalMsg("host node does not implement QueryRunner")
	}
	var result *milvuspb.QueryResults
	var storageCost segcore.StorageCost
	err := queryRunner.RetryRead(ctx, t.req.GetDbName(), t.req.GetCollectionName(), func(ctx context.Context) error {
		var err error
		result, storageCost, err = retrieveByPKsOnce(ctx, queryRunner, t, ids, outputFields)
		return err
	})
	return result, storageCost, err
}

func retrieveByPKsOnce(ctx context.Context, queryRunner taskmodel.QueryRunner, t *UpsertTask, ids *schemapb.IDs, outputFields []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
	log := mlog.With(mlog.String("collectionName", t.req.GetCollectionName()))
	readSchema, err := t.upsertReadSchema(ctx, outputFields)
	if err != nil {
		return nil, segcore.StorageCost{}, err
	}
	// Both modes use normal Strong queries; only Partial Upsert needs the
	// executed channel snapshots for its CAS proof.
	var channelReadTs *typeutil.ConcurrentMap[string, uint64]
	if t.req.GetPartialUpdate() {
		channelReadTs = typeutil.NewConcurrentMap[string, uint64]()
	}
	queryReq := &milvuspb.QueryRequest{
		Base: &commonpb.MsgBase{
			MsgType: commonpb.MsgType_Retrieve,
		},
		DbName:         t.req.GetDbName(),
		CollectionName: t.collectionName,
		QueryParams: []*commonpb.KeyValuePair{{
			Key: dql.CollectionID, Value: strconv.FormatInt(t.collectionID, 10),
		}},
		ConsistencyLevel:      commonpb.ConsistencyLevel_Strong,
		NotReturnAllMeta:      false,
		OutputFields:          outputFields,
		UseDefaultConsistency: false,
		GuaranteeTimestamp:    0,
		Namespace:             t.req.Namespace,
	}
	pkField, err := typeutil.GetPrimaryFieldSchema(t.schema.CollectionSchema)
	if err != nil {
		return nil, segcore.StorageCost{}, err
	}

	var partitionIDs []int64
	if t.partitionKeyMode {
		// multi entities with same pk and diff partition keys may be hashed to multi physical partitions
		// if deleteMsg.partitionID = common.InvalidPartition,
		// all segments with this pk under the collection will have the delete record
		partitionIDs = []int64{common.AllPartitionsID}
		queryReq.PartitionNames = []string{}
	} else {
		// partition name could be defaultPartitionName or name specified by sdk
		partName := t.upsertMsg.DeleteMsg.PartitionName
		if err := dql.ValidatePartitionTag(partName, true); err != nil {
			log.Warn(ctx, "Invalid partition name", mlog.String("partitionName", partName), mlog.Err(err))
			return nil, segcore.StorageCost{}, err
		}
		partID, err := t.GetMetaCache().GetPartitionID(ctx, t.req.GetDbName(), t.collectionName, partName)
		if err != nil {
			log.Warn(ctx, "Failed to get partition id", mlog.String("partitionName", partName), mlog.Err(err))
			return nil, segcore.StorageCost{}, err
		}
		partitionIDs = []int64{partID}
		queryReq.PartitionNames = []string{partName}
	}

	plan := planparserv2.CreateRequeryPlan(pkField, ids)
	plan.Namespace = dql.NamespaceForPlan(t.schema.CollectionSchema, t.req.Namespace)
	qt := dql.NewQueryTask(t.ctx, t.node, queryReq, plan, &internalpb.RetrieveRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_Retrieve),
			commonpbutil.WithSourceID(paramtable.GetNodeID()),
		),
		ReqID:            paramtable.GetNodeID(),
		PartitionIDs:     partitionIDs,
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
		MvccTimestamp:    0,
		QueryLabel:       metrics.UpsertQueryLabel,
	}, t.GetMetaCache(), false)
	if t.queryUsage != nil {
		qt.CollectQueryReadUsage = true
		if condition := t.req.GetWriteCondition(); condition != nil {
			// The version comparison in Proxy reads a separate source column.
			field, err := readSchema.SchemaHelper.GetFieldFromName(condition.GetField())
			if err != nil {
				return nil, segcore.StorageCost{}, merr.WrapErrServiceInternalMsg("missing conditional upsert read field %q", condition.GetField())
			}
			qt.QueryReadFieldIds = []int64{field.GetFieldID()}
		}
	}
	qt.BindReadSchema(t.collectionID, readSchema)
	qt.SetActualChannelsMvcc(channelReadTs)
	// The user issued an upsert, not a query: this retrieval reads the rows
	// the upsert replaces and must not move the query feature counters.
	qt.MarkInternal()
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-Upsert-retrieveByPKs")
	defer func() {
		sp.End()
	}()
	queryResult, storageCost, err := queryRunner.ExecuteQuery(ctx, qt, sp)
	if err := merr.CheckRPCCall(queryResult, err); err != nil {
		return nil, storageCost, err
	}
	if t.queryUsage != nil {
		var returnedBytes uint64
		if t.req.GetPartialUpdate() {
			// Count the old values in the completed lookup before the merge modifies them.
			returnedBytes, err = storage.LogicalQueryResultBytes(queryResult.GetFieldsData(), readSchema.CollectionSchema)
			if err != nil {
				return nil, storageCost, err
			}
		}
		if err := t.queryUsage.AddWithReturnedBytes(qt.ReadUsage(), returnedBytes); err != nil {
			return nil, storageCost, err
		}
	}
	if t.req.GetPartialUpdate() {
		if err := t.bindPartialUpdateReadTimestamps(channelReadTs); err != nil {
			return nil, storageCost, err
		}
	}
	return queryResult, storageCost, err
}

// prepareUpsert prepares function outputs and shares read-based preparation
// between Full AutoID and Partial Upsert. Only Partial
// restores retry state, merges old fields, and prepares CAS proofs.
func (it *UpsertTask) prepareUpsert(ctx context.Context) error {
	partialUpdate := it.req.GetPartialUpdate()
	fullAutoID := false
	if partialUpdate {
		if it.partialUpdateOriginalFields == nil {
			return merr.WrapErrServiceInternalMsg("partial update: original request fields are unavailable")
		}
		// Rebuild input order while retaining AutoIDs allocated by earlier attempts.
		fields := cloneFieldDataList(it.partialUpdateOriginalFields)
		if it.partialState != nil {
			if len(it.partialState.rows) != int(it.partialState.originalCount) {
				fields = selectPartialFields(fields, it.partialState.rows)
			}
			it.upsertMsg.InsertMsg.NumRows = uint64(len(it.partialState.rows))
			it.partialState.writeRows = nil
		}
		if len(it.partialUpdateAllocatedIDs) > 0 {
			if _, err := checkUpsertPrimaryFieldData(it.schema, fields, it.upsertMsg.InsertMsg.NRows(), it.attemptAllocatedIDs()); err != nil {
				return err
			}
		}
		it.req.FieldsData = fields
		it.upsertMsg.InsertMsg.FieldsData = fields
	}

	if partialUpdate {
		if err := it.preparePartialUpdateCASGroups(ctx); err != nil {
			return err
		}
	} else {
		primaryField, err := typeutil.GetPrimaryFieldSchema(it.schema.CollectionSchema)
		if err != nil {
			return err
		}
		fullAutoID = primaryField.GetAutoID()
		if !fullAutoID {
			return genFunctionFields(ctx, it.upsertMsg.InsertMsg, it.schema, false)
		}
		// Validate lookup PKs before querying; complete-payload validation stays
		// in insertPreExecute, without inheriting omitted fields from old rows.
		if _, err := checkUpsertPrimaryFieldData(it.schema, it.upsertMsg.InsertMsg.GetFieldsData(), it.upsertMsg.InsertMsg.NRows(), nil); err != nil {
			return err
		}
	}
	missingRows, err := it.queryPreExecute(ctx)
	if err != nil {
		return err
	}
	if !partialUpdate {
		// Partial allocates before merging; Full retains request order and can
		// apply the same missing-row allocation directly to its insert fields.
		if fullAutoID {
			if _, err := it.allocateMissingAutoIDs(missingRows); err != nil {
				return err
			}
		}
	}
	it.upsertMsg.InsertMsg.FieldsData = it.insertFieldData
	it.upsertMsg.DeleteMsg.PrimaryKeys = it.deletePKs
	it.upsertMsg.DeleteMsg.NumRows = int64(typeutil.GetSizeOfIDs(it.deletePKs))
	return nil
}

// queryPreExecute shares PK classification and delete preparation between Full
// AutoID and Partial Upsert. Full returns after classification; Partial also
// allocates missing AutoIDs and merges old fields here.
// Returned missing-row offsets refer to request order before any merge. They
// are collected only when Partial or AutoID Upsert consumes them.
func (it *UpsertTask) queryPreExecute(ctx context.Context) ([]int, error) {
	if it.req.GetPartialUpdate() && it.partialState == nil && it.partialUpdateOriginalFields != nil {
		it.initPartialState()
	}
	log := mlog.With(mlog.String("collectionName", it.req.CollectionName))
	partialUpdate := it.req.GetPartialUpdate()
	generateFunctions := func() error {
		return genFunctionFields(ctx, it.upsertMsg.InsertMsg, it.schema, partialUpdate)
	}
	primaryFieldSchema, err := typeutil.GetPrimaryFieldSchema(it.schema.CollectionSchema)
	if err != nil {
		log.Warn(ctx, "get primary field schema failed", mlog.Err(err))
		return nil, err
	}
	collectMissingRows := partialUpdate || primaryFieldSchema.GetAutoID()

	requestFields := it.req.GetFieldsData()
	if !partialUpdate {
		// Full uses the working insert payload.
		requestFields = it.upsertMsg.InsertMsg.GetFieldsData()
	}
	primaryFieldData, err := typeutil.GetPrimaryFieldData(requestFields, primaryFieldSchema)
	if err != nil {
		log.Error(ctx, "get primary field data failed", mlog.Err(err))
		return nil, merr.WrapErrParameterInvalidMsg("must assign pk when upsert, primary field: %v", primaryFieldSchema.Name)
	}

	upsertIDs, err := parsePrimaryFieldData2IDs(primaryFieldData)
	if err != nil {
		log.Warn(ctx, "parse primary field data to IDs failed", mlog.Err(err))
		return nil, err
	}

	upsertIDSize := typeutil.GetSizeOfIDs(upsertIDs)
	rowCount := it.req.GetNumRows()
	if it.partialState != nil {
		rowCount = uint32(len(it.partialState.rows))
	}
	if hasPathReplacePlan(it.fieldPartialUpdatePlans) && uint64(rowCount) != uint64(upsertIDSize) {
		return nil, merr.WrapErrParameterInvalidMsg(
			"PATH_REPLACE num_rows %d does not match primary key count %d", rowCount, upsertIDSize)
	}
	if upsertIDSize == 0 {
		if err := generateFunctions(); err != nil {
			return nil, err
		}
		it.deletePKs = &schemapb.IDs{}
		it.insertFieldData = it.upsertMsg.InsertMsg.GetFieldsData()
		log.Info(ctx, "old records not found, just do insert")
		return nil, nil
	}

	tr := timerecord.NewTimeRecorder("Proxy-Upsert-retrieveByPKs")
	outputFields := []string{primaryFieldSchema.GetName()}
	if partialUpdate {
		outputFields = []string{"*"}
	}
	resp, storageCost, err := retrieveByPKs(ctx, it, upsertIDs, outputFields)
	if err != nil {
		return nil, err
	}
	it.storageCost.ScannedRemoteBytes += storageCost.ScannedRemoteBytes
	it.storageCost.ScannedTotalBytes += storageCost.ScannedTotalBytes
	if len(resp.GetFieldsData()) == 0 {
		if partialUpdate {
			return nil, merr.WrapErrParameterInvalidMsg("retrieve by primary key failed, no data found")
		}
		var missingRows []int
		if collectMissingRows {
			missingRows = make([]int, upsertIDSize)
			for i := range missingRows {
				missingRows[i] = i
			}
		}
		if err := generateFunctions(); err != nil {
			return nil, err
		}
		it.deletePKs = &schemapb.IDs{}
		it.insertFieldData = it.upsertMsg.InsertMsg.GetFieldsData()
		return missingRows, nil
	}
	// Both modes rely on the standard Query contract for PK type and lookup scope.
	existFieldData := resp.GetFieldsData()
	if hasPathReplacePlan(it.fieldPartialUpdatePlans) {
		retrievedFields := make(map[string]struct{}, len(existFieldData))
		for _, field := range existFieldData {
			if _, duplicate := retrievedFields[field.GetFieldName()]; duplicate {
				return nil, merr.WrapErrServiceInternalMsg("retrieve by primary key returned duplicate field %q", field.GetFieldName())
			}
			retrievedFields[field.GetFieldName()] = struct{}{}
		}
		for fieldName, plan := range it.fieldPartialUpdatePlans {
			if plan.isPathReplace() {
				if _, ok := retrievedFields[fieldName]; !ok {
					return nil, merr.WrapErrServiceInternalMsg("retrieve by primary key omitted PATH_REPLACE field %q", fieldName)
				}
			}
		}
	}
	pkFieldData, err := typeutil.GetPrimaryFieldData(existFieldData, primaryFieldSchema)
	if err != nil {
		return nil, err
	}
	existIDs, err := parsePrimaryFieldData2IDs(pkFieldData)
	if err != nil {
		return nil, err
	}
	existRowNum := typeutil.GetSizeOfIDs(existIDs)
	if err := generateFunctions(); err != nil {
		return nil, err
	}

	var insertIdxInUpsert, updateIdxInUpsert []int
	missingCount := 0
	// 1. split upsert data into insert and update by query result
	idsChecker, err := typeutil.NewIDsChecker(existIDs)
	if err != nil {
		log.Info(ctx, "create primary key checker failed", mlog.Err(err))
		return nil, err
	}
	// An explicit empty subset must not fall back to deleting all lookup IDs.
	it.deletePKs = &schemapb.IDs{}
	for upsertIdx := 0; upsertIdx < upsertIDSize; upsertIdx++ {
		exist, err := idsChecker.Contains(upsertIDs, upsertIdx)
		if err != nil {
			log.Info(ctx, "check primary key exist in query result failed", mlog.Err(err))
			return nil, err
		}
		if exist {
			typeutil.AppendIDs(it.deletePKs, upsertIDs, upsertIdx)
			if partialUpdate {
				updateIdxInUpsert = append(updateIdxInUpsert, upsertIdx)
			}
		} else {
			missingCount++
			if collectMissingRows {
				insertIdxInUpsert = append(insertIdxInUpsert, upsertIdx)
			}
		}
	}

	// Include Retrieve and PK classification, before Partial field normalization.
	log.Info(ctx, "retrieveByPKs cost",
		mlog.Int("resultNum", existRowNum),
		mlog.Int64("latency", tr.ElapseSpan().Milliseconds()),
		mlog.Bool("partialUpdate", partialUpdate),
		mlog.Int("existingCount", upsertIDSize-missingCount),
		mlog.Int("notFoundCount", missingCount))

	if !partialUpdate {
		// Full Upsert keeps request order and never inherits old fields or CAS state.
		it.insertFieldData = it.upsertMsg.InsertMsg.GetFieldsData()
		return insertIdxInUpsert, nil
	}
	// set field id for user passed field data, prepare for merge logic
	if len(it.upsertMsg.InsertMsg.GetFieldsData()) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("upsert field data is empty")
	}
	fieldsDataToCheckAligned := make([]*schemapb.FieldData, 0, len(it.upsertMsg.InsertMsg.GetFieldsData()))
	for _, fieldData := range it.upsertMsg.InsertMsg.GetFieldsData() {
		fieldName := fieldData.GetFieldName()
		if fieldData.GetIsDynamic() {
			fieldName = "$meta"
		}
		if typeutil.IsStructSubField(fieldName) {
			return nil, merr.WrapErrParameterInvalidMsg("partial struct update is not supported for struct sub-field '%s'; use the whole struct field instead", fieldName)
		}
		if structSchema := it.schema.SchemaHelper.GetStructArrayFieldFromName(fieldName); structSchema != nil {
			fieldData.FieldId = structSchema.GetFieldID()
			fieldData.FieldName = fieldName
			if plan := it.fieldPartialUpdatePlans[fieldName]; plan.isPathReplace() {
				for _, subField := range fieldData.GetStructArrays().GetFields() {
					if !typeutil.ValidateAndNormalizeFieldDataValidData(subField) {
						return nil, merr.WrapErrParameterInvalidMsg("sub-field %q in struct %q has different legacy and field-specific valid_data", subField.GetFieldName(), fieldName)
					}
					subFieldSchema := findStructChildSchema(structSchema, subField.GetFieldName())
					if subFieldSchema == nil {
						return nil, merr.WrapErrParameterInvalidMsg("sub-field %q does not exist in struct field %q", subField.GetFieldName(), fieldName)
					}
					subField.FieldId = subFieldSchema.GetFieldID()
				}
				continue
			}
			if fieldData.GetStructArrays() != nil {
				if err := fillOmittedStructSubFields(structSchema, fieldData.GetStructArrays(), upsertIDSize); err != nil {
					return nil, err
				}
			}
			if err := validateWholeStructFieldDataForPartialUpdate(it.schema.SchemaHelper, structSchema, fieldData, upsertIDSize); err != nil {
				return nil, err
			}
			if !structFieldHasPayload(fieldData.GetStructArrays()) {
				if !structSchema.GetNullable() {
					return nil, merr.WrapErrParameterInvalidMsg("struct field %q has no payload", fieldName)
				}
				// Every row is null. GenNullableStructArrayFieldData already
				// builds the full format the fill below would produce.
				nullStruct, err := GenNullableStructArrayFieldData(structSchema, upsertIDSize)
				if err != nil {
					log.Info(ctx, "generate nullable struct field data failed", mlog.Err(err))
					return nil, err
				}
				fieldData.Field = nullStruct.Field
				continue
			}
			for _, subField := range fieldData.GetStructArrays().GetFields() {
				if len(typeutil.GetFieldDataValidData(subField)) != 0 && subFieldHasData(subField) {
					subFieldSchema, err := it.schema.SchemaHelper.GetUserFieldFromName(storedStructSubFieldName(structSchema.GetName(), subField.GetFieldName()))
					if err != nil {
						log.Info(ctx, "get struct sub-field schema failed", mlog.Err(err))
						return nil, err
					}
					if subFieldSchema.GetDefaultValue() != nil {
						err = fieldvalidator.FillWithDefaultValue(subField, subFieldSchema, int(it.upsertMsg.InsertMsg.NRows()))
					} else {
						err = fieldvalidator.FillWithNullValue(subField, subFieldSchema, int(it.upsertMsg.InsertMsg.NRows()))
					}
					if err != nil {
						log.Info(ctx, "unify struct field data format failed", mlog.Err(err))
						return nil, err
					}
				}
			}
			continue
		}
		fieldSchema, err := it.schema.SchemaHelper.GetUserFieldFromName(fieldName)
		if err != nil {
			log.Info(ctx, "get field schema failed", mlog.Err(err))
			return nil, err
		}
		fieldData.FieldId = fieldSchema.GetFieldID()
		fieldData.FieldName = fieldName

		// Ensure dynamic field has ValidData before merge logic, but only when
		// the field schema actually requires it (nullable or has default value).
		// For 2.5 collections where $meta is non-nullable with no default,
		// ValidData must remain empty — CheckValidData expects len==0 for
		// non-nullable fields.
		if fieldData.GetIsDynamic() && len(typeutil.GetFieldDataValidData(fieldData)) == 0 &&
			(fieldSchema.GetNullable() || fieldSchema.GetDefaultValue() != nil) {
			nRows := int(it.upsertMsg.InsertMsg.NRows())
			validData := make([]bool, nRows)
			for i := range validData {
				validData[i] = true
			}
			typeutil.SetFieldDataValidData(fieldData, validData)
		}

		// An omitted vector validity bitmap means every supplied row is valid.
		// Materialize it before merge, which indexes logical rows and appends
		// validity separately from the compact vector payload.
		if fieldSchema.GetNullable() && typeutil.IsSupportedNullableVectorType(fieldSchema.GetDataType()) &&
			len(typeutil.GetFieldDataValidData(fieldData)) == 0 {
			typeutil.SetFieldDataValidData(fieldData, lo.RepeatBy(upsertIDSize, func(int) bool { return true }))
		}

		// compatible with different nullable/default_value data format from sdk
		if len(typeutil.GetFieldDataValidData(fieldData)) != 0 {
			var err error
			if fieldSchema.GetDefaultValue() != nil {
				err = fieldvalidator.FillWithDefaultValue(fieldData, fieldSchema, int(it.upsertMsg.InsertMsg.NRows()))
			} else {
				err = fieldvalidator.FillWithNullValue(fieldData, fieldSchema, int(it.upsertMsg.InsertMsg.NRows()))
			}
			if err != nil {
				log.Info(ctx, "unify field data format failed", mlog.Err(err))
				return nil, err
			}
		}
		// Default-valued query results carry a validity mask during merge.
		// FillWithDefaultValue clears it for non-nullable request fields, so
		// restore an all-valid mask after filling defaults to keep appended rows aligned.
		if fieldSchema.GetDefaultValue() != nil && len(typeutil.GetFieldDataValidData(fieldData)) == 0 {
			typeutil.SetFieldDataValidData(fieldData, lo.RepeatBy(upsertIDSize, func(int) bool { return true }))
		}
		fieldsDataToCheckAligned = append(fieldsDataToCheckAligned, fieldData)
	}

	// Validate field data alignment before processing to prevent index out of range panic
	if err := fieldvalidator.NewValidateUtil().CheckAligned(fieldsDataToCheckAligned, it.schema.SchemaHelper, uint64(upsertIDSize)); err != nil {
		log.Warn(ctx, "check field data aligned failed", mlog.Err(err))
		return nil, err
	}

	if it.partialState != nil {
		var err error
		updateIdxInUpsert, insertIdxInUpsert, err = it.selectConditionalRows(upsertIDs, existIDs, existFieldData, updateIdxInUpsert, insertIdxInUpsert)
		if err != nil {
			return nil, err
		}
	}
	if it.partialState != nil && len(it.partialState.writeRows) == 0 {
		it.insertFieldData = nil
		it.upsertMsg.InsertMsg.NumRows = 0
		it.partialUpdateCASGroups = nil
		return nil, nil
	}
	if hasPathReplacePlan(it.fieldPartialUpdatePlans) && len(insertIdxInUpsert) > 0 {
		return nil, merr.WrapErrParameterInvalidMsg("PATH_REPLACE requires every primary key in the request to exist")
	}

	if len(insertIdxInUpsert) > 0 {
		// Missing rows need complete insert fields, regardless of AutoID.
		lackOfFieldErr := LackOfFieldsDataBySchema(it.schema.CollectionSchema, it.upsertMsg.InsertMsg.GetFieldsData(), false, true)
		if lackOfFieldErr != nil {
			log.Info(ctx, "check fields data by schema failed", mlog.Err(lackOfFieldErr))
			row := insertIdxInUpsert[0]
			return nil, merr.Wrapf(lackOfFieldErr,
				"partial update: primary key %v does not exist in the query scope; cannot insert a new entity",
				typeutil.GetPK(upsertIDs, int64(row)))
		}
	}

	if primaryFieldSchema.GetAutoID() {
		rewrittenIDs, err := it.allocateMissingAutoIDs(insertIdxInUpsert)
		if err != nil {
			return nil, err
		}
		if rewrittenIDs != nil {
			upsertIDs = rewrittenIDs
			pkField, err := typeutil.GetPrimaryFieldData(it.req.FieldsData, primaryFieldSchema)
			if err != nil {
				return nil, err
			}
			// Preserve normalized fields and generated outputs; only the PK changes.
			for i, field := range it.upsertMsg.InsertMsg.FieldsData {
				if field.GetFieldId() == primaryFieldSchema.GetFieldID() {
					it.upsertMsg.InsertMsg.FieldsData[i] = pkField
					break
				}
			}
		}
		// Select the final write channels from the proofs captured by this read.
		groups, err := it.buildPartialUpdateCASGroups()
		if err != nil {
			return nil, err
		}
		for channel := range groups {
			meta := it.partialUpdateCASGroups[channel]
			if meta == nil || meta.GetReadTs() == 0 {
				return nil, merr.WrapErrServiceInternalMsg("partial update: read snapshot is missing for destination channel %q", channel)
			}
			groups[channel] = meta
		}
		it.partialUpdateCASGroups = groups
	}
	// 2. merge field data on update semantic
	// Scalar nullable payloads are expanded before merge. Nullable vector payloads
	// must remain compact: ValidData tracks logical rows, and vector data stores
	// only valid rows.
	var pathReplaceMergeRecorder *timerecord.TimeRecorder
	if hasPathReplacePlan(it.fieldPartialUpdatePlans) {
		pathReplaceMergeRecorder = timerecord.NewTimeRecorder("Proxy-Upsert-PATH_REPLACE-merge")
		defer func() {
			metrics.ProxyPathReplaceMergeLatency.WithLabelValues(
				strconv.FormatInt(paramtable.GetNodeID(), 10),
				it.req.GetDbName(),
				it.req.GetCollectionName(),
			).Observe(float64(pathReplaceMergeRecorder.ElapseSpan().Milliseconds()))
		}()
	}
	it.insertFieldData = typeutil.PrepareResultFieldData(existFieldData, int64(upsertIDSize))

	if len(updateIdxInUpsert) > 0 {
		upsertFieldMap := lo.SliceToMap(it.upsertMsg.InsertMsg.GetFieldsData(), func(field *schemapb.FieldData) (int64, *schemapb.FieldData) {
			return field.FieldId, field
		})
		// Build mapping from existing primary keys to their positions in query result
		// This ensures we can correctly locate data even if query results are not in the same order as request
		existIDsLen := typeutil.GetSizeOfIDs(existIDs)
		existPKToIndex := make(map[interface{}]int, existIDsLen)
		for i := 0; i < existIDsLen; i++ {
			pk := typeutil.GetPK(existIDs, int64(i))
			if _, duplicate := existPKToIndex[pk]; duplicate {
				return nil, merr.WrapErrServiceInternalMsg("retrieve by primary key returned duplicate primary key %v", pk)
			}
			existPKToIndex[pk] = i
		}
		if hasPathReplacePlan(it.fieldPartialUpdatePlans) && it.req.GetWriteCondition() == nil && existIDsLen != upsertIDSize {
			return nil, merr.WrapErrServiceInternalMsg(
				"retrieve by primary key returned %d rows for %d PATH_REPLACE entities", existIDsLen, upsertIDSize)
		}

		existIndices := make([]int64, len(updateIdxInUpsert))
		for i, upsertIdx := range updateIdxInUpsert {
			oldPK := typeutil.GetPK(upsertIDs, int64(upsertIdx))
			idx, ok := existPKToIndex[oldPK]
			if !ok {
				return nil, merr.WrapErrServiceInternalMsg("upsert pk %v disappeared from the retrieved primary-key map", oldPK)
			}
			existIndices[i] = int64(idx)
		}
		upsertRows := make([]int64, len(updateIdxInUpsert))
		for i, upsertIdx := range updateIdxInUpsert {
			upsertRows[i] = int64(upsertIdx)
		}

		for fieldIdx, existField := range existFieldData {
			dstField := it.insertFieldData[fieldIdx]
			upsertField := upsertFieldMap[existField.FieldId]

			plan := it.fieldPartialUpdatePlans[existField.GetFieldName()]
			op := schemapb.FieldPartialUpdateOp_REPLACE
			if plan != nil {
				op = plan.op
			}
			if plan.isPathReplace() && upsertField == nil {
				return nil, merr.WrapErrServiceInternalMsg("PATH_REPLACE operand field %q disappeared after validation", existField.GetFieldName())
			}

			if structSchema := it.schema.SchemaHelper.GetStructArrayFieldFromName(existField.GetFieldName()); structSchema != nil {
				if upsertField != nil {
					if plan.isPathReplace() {
						// The sub-fields and elements the path does not replace keep
						// their old values, which must re-enter in insert layout.
						keptField, err := compactRetrievedStructField(structSchema, existField)
						if err != nil {
							return nil, err
						}
						if err := validateExistingStructPathRows(keptField, plan, existIndices); err != nil {
							return nil, err
						}
						typeutil.AppendFieldDataByColumn(dstField, keptField, existIndices)
						dstIndices := make([]int64, len(updateIdxInUpsert))
						for i := range dstIndices {
							dstIndices[i] = int64(i)
						}
						if err := applyStructPathReplace(dstField, upsertField, plan, dstIndices, upsertRows); err != nil {
							return nil, err
						}
					} else if op != schemapb.FieldPartialUpdateOp_REPLACE {
						return nil, merr.WrapErrParameterInvalidMsg("op %s is not supported for struct field %q", op.String(), existField.GetFieldName())
					} else {
						typeutil.AppendFieldDataByColumn(dstField, upsertField, upsertRows)
					}
				} else {
					// An omitted struct keeps its old value. Query returns it in
					// read layout, and the merged rows are validated as insert input.
					keptField, err := compactRetrievedStructField(structSchema, existField)
					if err != nil {
						return nil, err
					}
					typeutil.AppendFieldDataByColumn(dstField, keptField, existIndices)
				}
				continue
			}

			fieldSchema, err := it.schema.SchemaHelper.GetUserFieldFromName(existField.GetFieldName())
			if err != nil {
				log.Info(ctx, "get field schema failed", mlog.Err(err))
				return nil, err
			}

			// Note: For fields containing default values, default values need to be set according to valid data during insertion,
			// but query results fields do not set valid data when returning default value fields,
			// therefore valid data needs to be manually set to true.
			if fieldSchema.GetDefaultValue() != nil && len(typeutil.GetFieldDataValidData(existField)) == 0 {
				validData := make([]bool, existIDsLen)
				for i := range validData {
					validData[i] = true
				}
				typeutil.SetFieldDataValidData(existField, validData)
			}

			if upsertField == nil && fieldSchema.GetElementNullable() && fieldSchema.GetDataType() == schemapb.DataType_Array {
				existField = proto.Clone(existField).(*schemapb.FieldData)
				if err := compactRetrievedStructChild(existField, fieldSchema); err != nil {
					return nil, merr.Wrapf(err, "retrieved array field %q", fieldSchema.GetName())
				}
			}
			isNullableVector := typeutil.IsCompactNullableVectorFieldData(existField)
			existComputer := typeutil.NewFieldDataIdxComputer([]*schemapb.FieldData{existField})
			existSrcIndices := make([]int64, len(updateIdxInUpsert))
			for i, existIdx := range existIndices {
				existSrcIndices[i] = existComputer.Compute(existIdx)[0]
			}
			if upsertField != nil {
				upsertComputer := typeutil.NewFieldDataIdxComputer([]*schemapb.FieldData{upsertField})
				upsertSrcIndices := make([]int64, len(updateIdxInUpsert))
				for i, upsertIdx := range updateIdxInUpsert {
					upsertSrcIndices[i] = upsertComputer.Compute(int64(upsertIdx))[0]
				}
				if plan != nil && len(plan.jsonPath) != 0 {
					if err := materializeJSONPathReplace(dstField, existField, upsertField, plan.jsonPath, existSrcIndices, existIndices, upsertSrcIndices); err != nil {
						return nil, err
					}
				} else if isNullableVector {
					// For nullable vector: only copy data for non-null rows
					upsertValidData := typeutil.GetFieldDataValidData(upsertField)
					upsertRowIndices := make([]int64, len(updateIdxInUpsert))
					validDataIndices := make([]int64, 0, len(updateIdxInUpsert))
					for i, upsertIdx := range updateIdxInUpsert {
						upsertRowIndices[i] = int64(upsertIdx)
						if upsertValidData[upsertIdx] {
							validDataIndices = append(validDataIndices, upsertSrcIndices[i])
						}
					}
					typeutil.AppendFieldDataByColumn(dstField, upsertField, validDataIndices, upsertRowIndices)
				} else {
					if plan.isPathReplace() {
						if err := validateExistingArrayPathRows(existField, existSrcIndices, existIndices, plan); err != nil {
							return nil, err
						}
					}
					typeutil.AppendFieldDataByColumn(dstField, existField, existSrcIndices)
					dstIndices := make([]int64, len(updateIdxInUpsert))
					for i := range dstIndices {
						dstIndices[i] = int64(i)
					}
					var pathIndex []int
					if plan.isPathReplace() {
						pathIndex = []int{plan.index}
					}
					var mergeErr error
					if plan.isPathReplace() && fieldSchema.GetElementNullable() {
						rows := dstField.GetScalars().GetArrayData().GetData()
						updates := upsertField.GetScalars().GetArrayData().GetData()
						for i, src := range upsertSrcIndices {
							rows[i], mergeErr = replaceNullableArrayElement(rows[i], updates[src], fieldSchema, plan.index)
							if mergeErr != nil {
								break
							}
						}
					} else {
						mergeErr = typeutil.UpdateArrayFieldByColumnWithOp(
							dstField, upsertField, dstIndices, upsertSrcIndices, op, readMaxCapacity(fieldSchema), pathIndex...,
						)
					}
					if err := mergeErr; err != nil {
						// PATH_REPLACE operands and existing targets were validated
						// above; a merge failure now indicates an internal invariant
						// violation. APPEND can still exceed max_capacity after merge,
						// so its input error must pass through without reclassification.
						if plan.isPathReplace() {
							log.Warn(ctx, "failed to materialize PATH_REPLACE field", mlog.String("fieldName", fieldSchema.GetName()), mlog.Err(err))
							return nil, merr.WrapErrServiceInternalErr(err, "failed to materialize PATH_REPLACE field %q", fieldSchema.GetName())
						}
						return nil, err
					}
				}
			} else {
				if isNullableVector {
					existValidData := typeutil.GetFieldDataValidData(existField)
					validDataIndices := make([]int64, 0, len(existIndices))
					for i, existIdx := range existIndices {
						if existValidData[int(existIdx)] {
							validDataIndices = append(validDataIndices, existSrcIndices[i])
						}
					}
					typeutil.AppendFieldDataByColumn(dstField, existField, validDataIndices, existIndices)
				} else {
					typeutil.AppendFieldDataByColumn(dstField, existField, existSrcIndices)
				}
			}
		}
	}

	// 3. merge field data on insert semantic
	if len(insertIdxInUpsert) > 0 {
		// Build field data for rows that take insert semantics. Request-provided
		// fields are kept as-is; missing nullable/default fields are synthesized
		// so the insert rows still have a complete field set.
		insertFieldsToAppend := make([]*schemapb.FieldData, 0)
		upsertFieldMap := lo.SliceToMap(it.upsertMsg.InsertMsg.GetFieldsData(), func(field *schemapb.FieldData) (string, *schemapb.FieldData) {
			return field.GetFieldName(), field
		})
		for _, fieldSchema := range it.schema.Fields {
			if common.IsSystemField(fieldSchema.GetFieldID()) {
				continue
			}
			if fieldData, ok := upsertFieldMap[fieldSchema.Name]; !ok {
				if fieldSchema.GetNullable() || fieldSchema.GetDefaultValue() != nil {
					fieldData, err := GenNullableFieldData(fieldSchema, upsertIDSize)
					if err != nil {
						log.Info(ctx, "generate nullable field data failed", mlog.Err(err))
						return nil, err
					}
					insertFieldsToAppend = append(insertFieldsToAppend, fieldData)
				}
			} else {
				insertFieldsToAppend = append(insertFieldsToAppend, fieldData)
			}
		}
		for _, structSchema := range it.schema.GetStructArrayFields() {
			if fieldData, ok := upsertFieldMap[structSchema.GetName()]; ok {
				insertFieldsToAppend = append(insertFieldsToAppend, fieldData)
				continue
			}
			if structSchema.GetNullable() {
				fieldData, err := GenNullableStructArrayFieldData(structSchema, upsertIDSize)
				if err != nil {
					log.Info(ctx, "generate nullable struct field data failed", mlog.Err(err))
					return nil, err
				}
				insertFieldsToAppend = append(insertFieldsToAppend, fieldData)
			}
		}

		// Build mapping from FieldId to index in it.insertFieldData
		insertFieldDataMap := make(map[int64]int, len(it.insertFieldData))
		for i, fd := range it.insertFieldData {
			insertFieldDataMap[fd.FieldId] = i
		}

		// Process insert data by column (field), similar to update path
		for _, srcField := range insertFieldsToAppend {
			isNullableVector := typeutil.IsCompactNullableVectorFieldData(srcField)
			srcComputer := typeutil.NewFieldDataIdxComputer([]*schemapb.FieldData{srcField})

			// Find or create destination field in it.insertFieldData
			var dstField *schemapb.FieldData
			if idx, ok := insertFieldDataMap[srcField.FieldId]; ok {
				dstField = it.insertFieldData[idx]
			} else {
				// New field not in existFieldData, create empty field data and append
				newFields := typeutil.PrepareResultFieldData([]*schemapb.FieldData{srcField}, int64(len(insertIdxInUpsert)))
				dstField = newFields[0]
				it.insertFieldData = append(it.insertFieldData, dstField)
			}

			if isNullableVector {
				srcValidData := typeutil.GetFieldDataValidData(srcField)
				rowIndices := make([]int64, len(insertIdxInUpsert))
				validDataIndices := make([]int64, 0, len(insertIdxInUpsert))
				for i, upsertIdx := range insertIdxInUpsert {
					rowIndices[i] = int64(upsertIdx)
					srcIdx := srcComputer.Compute(int64(upsertIdx))[0]
					if srcValidData[upsertIdx] {
						validDataIndices = append(validDataIndices, srcIdx)
					}
				}
				typeutil.AppendFieldDataByColumn(dstField, srcField, validDataIndices, rowIndices)
			} else {
				srcIndices := make([]int64, len(insertIdxInUpsert))
				for i, upsertIdx := range insertIdxInUpsert {
					srcIndices[i] = srcComputer.Compute(int64(upsertIdx))[0]
				}
				typeutil.AppendFieldDataByColumn(dstField, srcField, srcIndices)
			}
		}
	}

	for _, fieldData := range it.insertFieldData {
		if fieldData.GetType() == schemapb.DataType_ArrayOfStruct {
			if err := ToCompressedFormatNullableStructField(fieldData); err != nil {
				log.Info(ctx, "convert struct field data to compressed format nullable failed", mlog.Err(err))
				return nil, err
			}
			continue
		}
		if len(typeutil.GetFieldDataValidData(fieldData)) > 0 {
			err := ToCompressedFormatNullable(fieldData)
			if err != nil {
				log.Info(ctx, "convert to compressed format nullable failed", mlog.Err(err))
				return nil, err
			}
		}
	}
	if it.partialState != nil {
		it.upsertMsg.InsertMsg.NumRows = uint64(len(it.partialState.writeRows))
		groups, err := it.buildPartialUpdateCASGroups()
		if err != nil {
			return nil, err
		}
		for channel := range groups {
			meta := it.partialUpdateCASGroups[channel]
			if meta == nil || meta.ReadTs == 0 {
				return nil, merr.WrapErrServiceInternalMsg("missing CAS proof for selected channel %s", channel)
			}
			groups[channel] = meta
		}
		it.partialUpdateCASGroups = groups
	}
	return insertIdxInUpsert, nil
}

// allocateMissingAutoIDs applies a batch of business PKs before internal RowIDs
// are allocated. Only Partial saves the mapping so re-reads and CAS retries keep
// the same destination IDs, even after another vchannel has committed.
func (it *UpsertTask) allocateMissingAutoIDs(missingRows []int) (*schemapb.IDs, error) {
	partialUpdate := it.req.GetPartialUpdate()
	missing := make([]int, 0, len(missingRows))
	for _, row := range missingRows {
		if _, allocated := it.partialUpdateAllocatedIDs[it.originalPartialRow(row)]; !partialUpdate || !allocated {
			missing = append(missing, row)
		}
	}
	if len(missing) == 0 {
		return nil, nil
	}
	if partialUpdate && it.partialUpdateOriginalFields == nil {
		return nil, merr.WrapErrServiceInternalMsg("partial update: original request fields are unavailable")
	}
	fields := it.req.GetFieldsData()
	if !partialUpdate {
		fields = it.upsertMsg.InsertMsg.GetFieldsData()
	}
	if _, err := checkUpsertPrimaryFieldData(it.schema, fields, it.upsertMsg.InsertMsg.NRows(), nil); err != nil {
		return nil, err
	}
	begin, _, err := common.AllocAutoID(it.idAllocator.Alloc, uint32(len(missing)), paramtable.Get().CommonCfg.ClusterID.GetAsUint64())
	if err != nil {
		return nil, err
	}
	allocatedIDs := make(map[int]int64, len(missing))
	for offset, row := range missing {
		allocatedIDs[row] = begin + int64(offset)
	}
	rewrittenIDs, err := checkUpsertPrimaryFieldData(it.schema, fields, it.upsertMsg.InsertMsg.NRows(), allocatedIDs)
	if err != nil {
		return nil, err
	}
	if partialUpdate {
		if it.partialUpdateAllocatedIDs == nil {
			it.partialUpdateAllocatedIDs = make(map[int]int64)
		}
		for row, id := range allocatedIDs {
			it.partialUpdateAllocatedIDs[it.originalPartialRow(row)] = id
		}
		it.partialUpdateResultIDs = rewrittenIDs
	}
	return rewrittenIDs, nil
}

// ToCompressedFormatNullable converts nullable field data from full format to compressed format.
func ToCompressedFormatNullable(field *schemapb.FieldData) error {
	validData := typeutil.GetFieldDataValidData(field)
	if fieldvalidator.GetValidNumber(validData) == len(validData) {
		return nil
	}
	switch field.Field.(type) {
	case *schemapb.FieldData_Scalars:
		switch sd := field.GetScalars().GetData().(type) {
		case *schemapb.ScalarField_BoolData:
			validRowNum := fieldvalidator.GetValidNumber(validData)
			if validRowNum == 0 {
				sd.BoolData.Data = make([]bool, 0)
			} else {
				ret := make([]bool, 0, validRowNum)
				for i, valid := range validData {
					if valid {
						ret = append(ret, sd.BoolData.Data[i])
					}
				}
				sd.BoolData.Data = ret
			}

		case *schemapb.ScalarField_IntData:
			validRowNum := fieldvalidator.GetValidNumber(validData)
			if validRowNum == 0 {
				sd.IntData.Data = make([]int32, 0)
			} else {
				ret := make([]int32, 0, validRowNum)
				for i, valid := range validData {
					if valid {
						ret = append(ret, sd.IntData.Data[i])
					}
				}
				sd.IntData.Data = ret
			}

		case *schemapb.ScalarField_LongData:
			validRowNum := fieldvalidator.GetValidNumber(validData)
			if validRowNum == 0 {
				sd.LongData.Data = make([]int64, 0)
			} else {
				ret := make([]int64, 0, validRowNum)
				for i, valid := range validData {
					if valid {
						ret = append(ret, sd.LongData.Data[i])
					}
				}
				sd.LongData.Data = ret
			}

		case *schemapb.ScalarField_FloatData:
			validRowNum := fieldvalidator.GetValidNumber(validData)
			if validRowNum == 0 {
				sd.FloatData.Data = make([]float32, 0)
			} else {
				ret := make([]float32, 0, validRowNum)
				for i, valid := range validData {
					if valid {
						ret = append(ret, sd.FloatData.Data[i])
					}
				}
				sd.FloatData.Data = ret
			}

		case *schemapb.ScalarField_DoubleData:
			validRowNum := fieldvalidator.GetValidNumber(validData)
			if validRowNum == 0 {
				sd.DoubleData.Data = make([]float64, 0)
			} else {
				ret := make([]float64, 0, validRowNum)
				for i, valid := range validData {
					if valid {
						ret = append(ret, sd.DoubleData.Data[i])
					}
				}
				sd.DoubleData.Data = ret
			}

		case *schemapb.ScalarField_StringData:
			validRowNum := fieldvalidator.GetValidNumber(validData)
			if validRowNum == 0 {
				sd.StringData.Data = make([]string, 0)
			} else {
				ret := make([]string, 0, validRowNum)
				for i, valid := range validData {
					if valid {
						ret = append(ret, sd.StringData.Data[i])
					}
				}
				sd.StringData.Data = ret
			}

		case *schemapb.ScalarField_JsonData:
			validRowNum := fieldvalidator.GetValidNumber(validData)
			if validRowNum == 0 {
				sd.JsonData.Data = make([][]byte, 0)
			} else {
				ret := make([][]byte, 0, validRowNum)
				for i, valid := range validData {
					if valid {
						ret = append(ret, sd.JsonData.Data[i])
					}
				}
				sd.JsonData.Data = ret
			}

		case *schemapb.ScalarField_ArrayData:
			validRowNum := fieldvalidator.GetValidNumber(validData)
			if validRowNum == 0 {
				sd.ArrayData.Data = make([]*schemapb.ScalarField, 0)
			} else {
				ret := make([]*schemapb.ScalarField, 0, validRowNum)
				for i, valid := range validData {
					if valid {
						ret = append(ret, sd.ArrayData.Data[i])
					}
				}
				sd.ArrayData.Data = ret
			}
		case *schemapb.ScalarField_TimestamptzData:
			validRowNum := fieldvalidator.GetValidNumber(validData)
			if validRowNum == 0 {
				sd.TimestamptzData.Data = make([]int64, 0)
			} else {
				ret := make([]int64, 0, validRowNum)
				for i, valid := range validData {
					if valid {
						ret = append(ret, sd.TimestamptzData.Data[i])
					}
				}
				sd.TimestamptzData.Data = ret
			}

		case *schemapb.ScalarField_GeometryWktData:
			validRowNum := fieldvalidator.GetValidNumber(validData)
			if validRowNum == 0 {
				sd.GeometryWktData.Data = make([]string, 0)
			} else {
				ret := make([]string, 0, validRowNum)
				for i, valid := range validData {
					if valid {
						ret = append(ret, sd.GeometryWktData.Data[i])
					}
				}
				sd.GeometryWktData.Data = ret
			}

		case *schemapb.ScalarField_GeometryData:
			validRowNum := fieldvalidator.GetValidNumber(validData)
			if validRowNum == 0 {
				sd.GeometryData.Data = make([][]byte, 0)
			} else {
				ret := make([][]byte, 0, validRowNum)
				for i, valid := range validData {
					if valid {
						ret = append(ret, sd.GeometryData.Data[i])
					}
				}
				sd.GeometryData.Data = ret
			}

		default:
			return merr.WrapErrParameterInvalidMsg("undefined data type:%s", field.Type.String())
		}

	case *schemapb.FieldData_Vectors:
		// Vector data is already in compressed format, skip
		return nil

	default:
		return merr.WrapErrParameterInvalidMsg("undefined data type:%s", field.Type.String())
	}

	return nil
}

// GenNullableFieldData generates all-null nullable field data.
// Scalar fields use expanded zero values; vector fields use compact empty data.
func GenNullableFieldData(field *schemapb.FieldSchema, upsertIDSize int) (*schemapb.FieldData, error) {
	withValidData := func(fieldData *schemapb.FieldData) *schemapb.FieldData {
		typeutil.SetFieldDataValidData(fieldData, make([]bool, upsertIDSize))
		return fieldData
	}

	switch field.DataType {
	case schemapb.DataType_Bool:
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			IsDynamic: field.IsDynamic,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_BoolData{
						BoolData: &schemapb.BoolArray{
							Data: make([]bool, upsertIDSize),
						},
					},
				},
			},
		}), nil

	case schemapb.DataType_Int32:
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			IsDynamic: field.IsDynamic,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_IntData{
						IntData: &schemapb.IntArray{
							Data: make([]int32, upsertIDSize),
						},
					},
				},
			},
		}), nil

	case schemapb.DataType_Int64:
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			IsDynamic: field.IsDynamic,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{
							Data: make([]int64, upsertIDSize),
						},
					},
				},
			},
		}), nil

	case schemapb.DataType_Float:
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			IsDynamic: field.IsDynamic,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_FloatData{
						FloatData: &schemapb.FloatArray{
							Data: make([]float32, upsertIDSize),
						},
					},
				},
			},
		}), nil

	case schemapb.DataType_Double:
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			IsDynamic: field.IsDynamic,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_DoubleData{
						DoubleData: &schemapb.DoubleArray{
							Data: make([]float64, upsertIDSize),
						},
					},
				},
			},
		}), nil

	case schemapb.DataType_VarChar, schemapb.DataType_Timestamptz:
		// Partial upsert merges query-result strings before insert validation
		// converts Timestamptz values to their internal int64 representation.
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			IsDynamic: field.IsDynamic,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{
							Data: make([]string, upsertIDSize),
						},
					},
				},
			},
		}), nil

	case schemapb.DataType_JSON:
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			IsDynamic: field.IsDynamic,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_JsonData{
						JsonData: &schemapb.JSONArray{
							Data: make([][]byte, upsertIDSize),
						},
					},
				},
			},
		}), nil

	case schemapb.DataType_Array:
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			IsDynamic: field.IsDynamic,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_ArrayData{
						ArrayData: &schemapb.ArrayArray{
							Data:        make([]*schemapb.ScalarField, upsertIDSize),
							ElementType: field.GetElementType(),
						},
					},
				},
			},
		}), nil

	// the intput data of geometry field is in wkt format
	case schemapb.DataType_Geometry:
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			IsDynamic: field.IsDynamic,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_GeometryWktData{
						GeometryWktData: &schemapb.GeometryWktArray{
							Data: make([]string, upsertIDSize),
						},
					},
				},
			},
		}), nil

	// Nullable vector types
	case schemapb.DataType_FloatVector:
		dim, err := typeutil.GetDim(field)
		if err != nil {
			return nil, err
		}
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{ // all false = all null
					Dim:  dim,
					Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{}}},
				},
			},
		}), nil

	case schemapb.DataType_Float16Vector:
		dim, err := typeutil.GetDim(field)
		if err != nil {
			return nil, err
		}
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{ // all false = all null
					Dim:  dim,
					Data: &schemapb.VectorField_Float16Vector{Float16Vector: []byte{}},
				},
			},
		}), nil

	case schemapb.DataType_BFloat16Vector:
		dim, err := typeutil.GetDim(field)
		if err != nil {
			return nil, err
		}
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{ // all false = all null
					Dim:  dim,
					Data: &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: []byte{}},
				},
			},
		}), nil

	case schemapb.DataType_BinaryVector:
		dim, err := typeutil.GetDim(field)
		if err != nil {
			return nil, err
		}
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{ // all false = all null
					Dim:  dim,
					Data: &schemapb.VectorField_BinaryVector{BinaryVector: []byte{}},
				},
			},
		}), nil

	case schemapb.DataType_SparseFloatVector:
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{ // all false = all null
					Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{
						Contents: [][]byte{},
					}},
				},
			},
		}), nil

	case schemapb.DataType_Int8Vector:
		dim, err := typeutil.GetDim(field)
		if err != nil {
			return nil, err
		}
		return withValidData(&schemapb.FieldData{
			FieldId:   field.FieldID,
			FieldName: field.Name,
			Type:      field.DataType,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{ // all false = all null
					Dim:  dim,
					Data: &schemapb.VectorField_Int8Vector{Int8Vector: []byte{}},
				},
			},
		}), nil

	default:
		return nil, merr.WrapErrParameterInvalidMsg("undefined data type:%s", field.DataType.String())
	}
}

// GenNullableStructArrayFieldData builds a null struct for every upsert row in
// the full format the partial-update merge uses: each sub-field has one
// placeholder payload row per logical row, like the queried existing rows and
// the request structs expanded by FillWithNullValue. Rows from these sources
// are merged into one column, so they must share the layout;
// ToCompressedFormatNullableStructField drops the placeholders afterwards.
func GenNullableStructArrayFieldData(structField *schemapb.StructArrayFieldSchema, rowCount int) (*schemapb.FieldData, error) {
	fields := make([]*schemapb.FieldData, 0, len(structField.GetFields()))
	for _, subField := range structField.GetFields() {
		fieldName := subField.GetName()
		if typeutil.IsStructSubField(fieldName) {
			if originalName, err := typeutil.ExtractStructFieldName(fieldName); err == nil {
				fieldName = originalName
			}
		}
		fieldData := &schemapb.FieldData{
			FieldName: fieldName,
			FieldId:   subField.GetFieldID(),
			Type:      subField.GetDataType(),
		}
		switch subField.GetDataType() {
		case schemapb.DataType_Array:
			fieldData.Field = &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_ArrayData{
						ArrayData: &schemapb.ArrayArray{
							Data:        make([]*schemapb.ScalarField, rowCount),
							ElementType: subField.GetElementType(),
						},
					},
				},
			}
		case schemapb.DataType_ArrayOfVector:
			dim, err := typeutil.GetDim(subField)
			if err != nil {
				return nil, merr.Wrapf(err, "struct sub-field %q", subField.GetName())
			}
			emptyRow, err := typeutil.NewEmptyArrayOfVectorRow(dim, subField.GetElementType())
			if err != nil {
				return nil, merr.Wrapf(err, "struct sub-field %q", subField.GetName())
			}
			// Every row is null and is dropped by the compaction after the
			// merge, so the rows can share one placeholder.
			rows := make([]*schemapb.VectorField, rowCount)
			for i := range rows {
				rows[i] = emptyRow
			}
			fieldData.Field = &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Dim: dim,
					Data: &schemapb.VectorField_VectorArray{
						VectorArray: &schemapb.VectorArray{
							Dim:         dim,
							ElementType: subField.GetElementType(),
							Data:        rows,
						},
					},
				},
			}
		default:
			return nil, merr.WrapErrServiceInternalMsg("struct sub-field %q has unexpected type %s",
				subField.GetName(), subField.GetDataType().String())
		}
		// The source field is indexed by original upsert row IDs before
		// appending the insert subset, so ValidData uses the same row domain.
		typeutil.SetFieldDataValidData(fieldData, make([]bool, rowCount))
		fields = append(fields, fieldData)
	}
	return &schemapb.FieldData{
		FieldId:   structField.GetFieldID(),
		FieldName: structField.GetName(),
		Type:      schemapb.DataType_ArrayOfStruct,
		Field: &schemapb.FieldData_StructArrays{
			StructArrays: &schemapb.StructArrayField{Fields: fields},
		},
	}, nil
}

// ToCompressedFormatNullableStructField converts nullable struct sub-fields from full format to compressed format.
func ToCompressedFormatNullableStructField(fieldData *schemapb.FieldData) error {
	structArrays := fieldData.GetStructArrays()
	if structArrays == nil {
		return nil
	}
	for _, subField := range structArrays.GetFields() {
		validData := typeutil.GetFieldDataValidData(subField)
		if len(validData) == 0 {
			continue
		}

		validRows := fieldvalidator.GetValidNumber(validData)
		if validRows == 0 && !subFieldHasData(subField) {
			continue
		}
		payloadRows, ok := structSubFieldPayloadRowsForPartialUpdate(subField)
		if !ok {
			return merr.WrapErrParameterInvalidMsg("struct sub-field '%s' has invalid field data", subField.GetFieldName())
		}
		if payloadRows == validRows {
			continue
		}
		if payloadRows != len(validData) {
			return merr.WrapErrParameterInvalidMsg("struct sub-field '%s' payload row count %d does not match valid rows %d or logical rows %d",
				subField.GetFieldName(), payloadRows, validRows, len(validData))
		}
		if subField.GetType() == schemapb.DataType_ArrayOfVector {
			vectorArray := subField.GetVectors().GetVectorArray()
			compactRows := make([]*schemapb.VectorField, 0, validRows)
			for row, valid := range validData {
				if valid {
					compactRows = append(compactRows, vectorArray.GetData()[row])
				}
			}
			vectorArray.Data = compactRows
			continue
		}
		if err := ToCompressedFormatNullable(subField); err != nil {
			return err
		}
	}
	return nil
}

// validateWholeStructFieldDataForPartialUpdate validates only the logical
// top-level struct payload used by partial-update whole struct REPLACE.
// It checks:
// 1. ArrayOfStruct wrapper and supplied sub-field name/type.
// 2. Supplied sub-field payload presence and nullable struct null-mask consistency.
// 3. Payload row counts needed for safe row append.
// It does not flatten struct data or merge sub-fields; final insert
// pre-execute still runs checkAndFlattenStructFieldData before storage writes.
func validateWholeStructFieldDataForPartialUpdate(schemaHelper *typeutil.SchemaHelper, structSchema *schemapb.StructArrayFieldSchema, fieldData *schemapb.FieldData, rowCount int) error {
	if fieldData.GetType() != schemapb.DataType_ArrayOfStruct {
		return merr.WrapErrParameterInvalidMsg("field %q expects ArrayOfStruct payload, got %s", fieldData.GetFieldName(), fieldData.GetType().String())
	}
	structArrays := fieldData.GetStructArrays()
	if structArrays == nil {
		return merr.WrapErrParameterInvalidMsg("field %q expects non-nil StructArrays payload", fieldData.GetFieldName())
	}
	seenSubFieldIDs := make(map[int64]struct{}, len(structArrays.GetFields()))
	for _, subField := range structArrays.GetFields() {
		if !typeutil.ValidateAndNormalizeFieldDataValidData(subField) {
			return merr.WrapErrParameterInvalidMsg("sub-field '%s' in struct '%s' has different legacy and field-specific valid_data",
				subField.GetFieldName(), fieldData.GetFieldName())
		}
		subFieldSchema, err := schemaHelper.GetUserFieldFromName(storedStructSubFieldName(structSchema.GetName(), subField.GetFieldName()))
		if err != nil {
			return err
		}
		subField.FieldId = subFieldSchema.GetFieldID()
		if _, ok := seenSubFieldIDs[subFieldSchema.GetFieldID()]; ok {
			return merr.WrapErrParameterInvalidMsg("duplicated sub-field '%s' in struct '%s'", subField.GetFieldName(), fieldData.GetFieldName())
		}
		seenSubFieldIDs[subFieldSchema.GetFieldID()] = struct{}{}
		if subField.GetType() != subFieldSchema.GetDataType() {
			return merr.WrapErrParameterInvalidMsg("sub-field '%s' in struct '%s' expects type %s, got %s",
				subField.GetFieldName(), fieldData.GetFieldName(), subFieldSchema.GetDataType().String(), subField.GetType().String())
		}
		validData := typeutil.GetFieldDataValidData(subField)
		if len(validData) > 0 && len(validData) != rowCount {
			return merr.WrapErrParameterInvalidMsg("sub-field ValidData length mismatch in struct '%s': '%s' has %d, expected %d",
				fieldData.GetFieldName(), subField.GetFieldName(), len(validData), rowCount)
		}
	}

	hasDataCount := 0
	for _, subField := range structArrays.GetFields() {
		if subFieldHasData(subField) {
			hasDataCount++
		}
	}
	// An all-null struct has no element counts to copy from a sibling.
	if hasDataCount == 0 {
		for _, subField := range structArrays.GetFields() {
			validData := typeutil.GetFieldDataValidData(subField)
			if len(validData) != 0 && len(validData) != rowCount {
				return merr.WrapErrParameterInvalidMsg("sub-field ValidData length mismatch in struct '%s': '%s' has %d, expected %d",
					fieldData.GetFieldName(), subField.GetFieldName(), len(validData), rowCount)
			}
			for j, valid := range validData {
				if valid {
					return merr.WrapErrParameterInvalidMsg("sub-field '%s' in struct '%s' claims row %d is valid but no payload is provided",
						subField.GetFieldName(), fieldData.GetFieldName(), j)
				}
			}
		}
		return nil
	}
	if hasDataCount != len(structArrays.GetFields()) {
		return merr.WrapErrParameterInvalidMsg("inconsistent sub-field data in struct '%s': %d of %d sub-fields have data, all must be present or all absent",
			fieldData.GetFieldName(), hasDataCount, len(structArrays.GetFields()))
	}

	var refValidData []bool
	var refFieldName string
	refInitialized := false
	for _, subField := range structArrays.GetFields() {
		validData := typeutil.GetFieldDataValidData(subField)
		// Nullable is a property of the whole struct row. The sub-fields
		// therefore must share the same null mask.
		if structSchema.GetNullable() {
			if !refInitialized {
				refValidData = validData
				refFieldName = subField.GetFieldName()
				refInitialized = true
			} else {
				if len(validData) != len(refValidData) {
					return merr.WrapErrParameterInvalidMsg("sub-field ValidData length mismatch in struct '%s': '%s' has %d, '%s' has %d",
						fieldData.GetFieldName(), refFieldName, len(refValidData), subField.GetFieldName(), len(validData))
				}
				for j := range refValidData {
					if validData[j] != refValidData[j] {
						return merr.WrapErrParameterInvalidMsg("sub-field ValidData mismatch in struct '%s' at row %d: '%s'=%v, '%s'=%v",
							fieldData.GetFieldName(), j, refFieldName, refValidData[j], subField.GetFieldName(), validData[j])
					}
				}
			}
		}

		// Struct sub-fields without ValidData use dense logical rows. With
		// ValidData, the payload must be compact so FillWithNullValue can expand
		// it consistently before merge.
		payloadRows, ok := structSubFieldPayloadRowsForPartialUpdate(subField)
		if !ok {
			return merr.WrapErrParameterInvalidMsg("struct sub-field '%s' has invalid field data", subField.GetFieldName())
		}
		if len(validData) == 0 {
			if payloadRows != rowCount {
				return merr.WrapErrParameterInvalidMsg("struct sub-field '%s' payload row count %d does not match logical rows %d",
					subField.GetFieldName(), payloadRows, rowCount)
			}
			continue
		}
		validRows := fieldvalidator.GetValidNumber(validData)
		if payloadRows != validRows {
			return merr.WrapErrParameterInvalidMsg("nullable struct sub-field '%s' payload must be compact: payload row count %d does not match valid rows %d",
				subField.GetFieldName(), payloadRows, validRows)
		}
	}
	return nil
}

func structSubFieldPayloadRowsForPartialUpdate(fieldData *schemapb.FieldData) (int, bool) {
	switch fieldData.GetType() {
	case schemapb.DataType_Array:
		scalars := fieldData.GetScalars()
		if scalars == nil || scalars.GetArrayData() == nil {
			return 0, false
		}
		return len(scalars.GetArrayData().GetData()), true
	case schemapb.DataType_ArrayOfVector:
		vectors := fieldData.GetVectors()
		if vectors == nil || vectors.GetVectorArray() == nil {
			return 0, false
		}
		return len(vectors.GetVectorArray().GetData()), true
	default:
		return 0, false
	}
}

func (it *UpsertTask) insertPreExecute(ctx context.Context) error {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-Upsert-insertPreExecute")
	defer sp.End()
	collectionName := it.upsertMsg.InsertMsg.CollectionName
	log := mlog.With(mlog.String("collectionName", collectionName))
	if err := dql.ValidateCollectionName(collectionName); err != nil {
		log.Error(ctx, "valid collection name failed", mlog.String("collectionName", collectionName), mlog.Err(err))
		return err
	}

	bm25Fields := GetBM25FunctionOutputFields(it.schema.CollectionSchema)
	minHashFields := GetMinHashFunctionOutputFields(it.schema.CollectionSchema)
	fieldsToFilter := typeutil.NewSet[string](append(bm25Fields, minHashFields...)...)
	if it.req.PartialUpdate {
		// remove old BM25 and MinHash function output fields, which will be regenerated downstream
		// Note: do NOT filter other function outputs (e.g. text embedding) as they are generated
		// by genFunctionFields and expected by validateFieldDataColumns
		ret := make([]*schemapb.FieldData, 0)
		for _, fieldData := range it.upsertMsg.InsertMsg.GetFieldsData() {
			if fieldsToFilter.Contain(fieldData.GetFieldName()) {
				continue
			}
			ret = append(ret, fieldData)
		}
		it.upsertMsg.InsertMsg.FieldsData = ret
	}

	rowNums := uint32(it.upsertMsg.InsertMsg.NRows())
	// set UpsertTask.insertRequest.rowIDs
	tr := timerecord.NewTimeRecorder("applyPK")
	clusterID := paramtable.Get().CommonCfg.ClusterID.GetAsUint64()
	rowIDBegin, rowIDEnd, allocateErr := common.AllocAutoID(it.idAllocator.Alloc, rowNums, clusterID)
	metrics.ProxyApplyPrimaryKeyLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10)).Observe(float64(tr.ElapseSpan().Microseconds()) / 1000.0)
	if allocateErr != nil {
		log.Warn(ctx, "failed to allocate auto id for upsert",
			mlog.String("collectionName", collectionName),
			mlog.Int64("collectionID", it.upsertMsg.InsertMsg.CollectionID),
			mlog.Uint32("rowNums", rowNums),
			mlog.Err(allocateErr))
		return allocateErr
	}

	it.upsertMsg.InsertMsg.RowIDs = make([]UniqueID, rowNums)
	it.rowIDs = make([]UniqueID, rowNums)
	for i := rowIDBegin; i < rowIDEnd; i++ {
		offset := i - rowIDBegin
		it.upsertMsg.InsertMsg.RowIDs[offset] = i
		it.rowIDs[offset] = i
	}
	// set UpsertTask.insertRequest.timeStamps
	rowNum := it.upsertMsg.InsertMsg.NRows()
	it.upsertMsg.InsertMsg.Timestamps = make([]uint64, rowNum)
	it.timestamps = make([]uint64, rowNum)
	for index := range it.timestamps {
		it.upsertMsg.InsertMsg.Timestamps[index] = it.BeginTs()
		it.timestamps[index] = it.BeginTs()
	}
	// set result.SuccIndex
	sliceIndex := make([]uint32, rowNums)
	for i := uint32(0); i < rowNums; i++ {
		sliceIndex[i] = i
	}
	it.result.SuccIndex = sliceIndex

	var err error
	if it.schema.EnableDynamicField {
		var err error
		if it.req.GetPartialUpdate() {
			err = checkDynamicFieldDataForPartialUpdate(it.schema.CollectionSchema, it.upsertMsg.InsertMsg)
		} else {
			err = checkDynamicFieldData(it.schema.CollectionSchema, it.upsertMsg.InsertMsg)
		}
		if err != nil {
			return err
		}
	}

	err = addNamespaceData(it.schema.CollectionSchema, it.upsertMsg.InsertMsg)
	if err != nil {
		return err
	}

	if err = checkAndFlattenStructFieldData(it.schema.CollectionSchema, it.upsertMsg.InsertMsg); err != nil {
		return err
	}

	allFields := typeutil.GetAllFieldSchemas(it.schema.CollectionSchema)

	// Complete-payload validation belongs here, after Partial Update has merged
	// old fields. PK-only preparation must also accept an incomplete patch.
	if err := checkFieldsDataBySchema(ctx, allFields, it.schema.CollectionSchema, it.upsertMsg.InsertMsg, false); err != nil {
		return err
	}

	// Read-based preparation has already finalized business PKs. Retain them
	// independently of the internal RowIDs allocated above.
	insertIDs, err := checkUpsertPrimaryFieldData(
		it.schema,
		it.upsertMsg.InsertMsg.GetFieldsData(),
		it.upsertMsg.InsertMsg.NRows(),
		nil,
	)
	if err != nil {
		log.Warn(ctx, "check primary field data and hash primary key failed when upsert",
			mlog.Err(err))
		return merr.WrapErrAsInputErrorWhen(err, merr.ErrParameterInvalid)
	}

	// check varchar/text with analyzer was utf-8 format
	err = checkInputUtf8Compatiable(allFields, it.upsertMsg.InsertMsg)
	if err != nil {
		log.Warn(ctx, "check varchar/text format failed", mlog.Err(err))
		return err
	}

	// Validate and set field ID to insert field data
	err = validateFieldDataColumns(it.upsertMsg.InsertMsg.GetFieldsData(), it.schema)
	if err != nil {
		log.Warn(ctx, "validate field data columns failed when upsert", mlog.Err(err))
		return merr.WrapErrAsInputErrorWhen(err, merr.ErrParameterInvalid)
	}
	err = fillFieldPropertiesOnly(it.upsertMsg.InsertMsg.GetFieldsData(), it.schema)
	if err != nil {
		log.Warn(ctx, "fill field properties failed when upsert", mlog.Err(err))
		return merr.WrapErrAsInputErrorWhen(err, merr.ErrParameterInvalid)
	}
	err = dql.NormalizeFP32ToFP16BF16VectorFieldData(it.upsertMsg.InsertMsg.GetFieldsData(), it.schema)
	if err != nil {
		log.Warn(ctx, "normalize fp32 to fp16/bf16 vector field data failed when upsert", mlog.Err(err))
		return merr.WrapErrAsInputErrorWhen(err, merr.ErrParameterInvalid)
	}

	if it.partitionKeyMode {
		fieldSchema, _ := typeutil.GetPartitionKeyFieldSchema(it.schema.CollectionSchema)
		it.partitionKeys, err = getPartitionKeyFieldData(fieldSchema, it.upsertMsg.InsertMsg)
		if err != nil {
			log.Warn(ctx, "get partition keys from insert request failed",
				mlog.String("collectionName", collectionName),
				mlog.Err(err))
			return err
		}
	} else {
		partitionTag := it.upsertMsg.InsertMsg.PartitionName
		if err = dql.ValidatePartitionTag(partitionTag, true); err != nil {
			log.Warn(ctx, "valid partition name failed", mlog.String("partition name", partitionTag), mlog.Err(err))
			return err
		}
	}

	validateOpts := []fieldvalidator.ValidateOption{fieldvalidator.WithNANCheck(), fieldvalidator.WithOverflowCheck(), fieldvalidator.WithMaxLenCheck(), fieldvalidator.WithMaxCapCheck()}
	if it.req.GetPartialUpdate() {
		// The merge filled the fields the request omits from the stored rows.
		// A request may name the dynamic field "" (REST does); it is $meta here.
		requested := typeutil.NewSet(lo.Map(it.partialUpdateOriginalFields, func(f *schemapb.FieldData, _ int) string {
			if f.GetIsDynamic() {
				return common.MetaFieldName
			}
			return f.GetFieldName()
		})...)
		var stored []string
		for _, f := range it.upsertMsg.InsertMsg.GetFieldsData() {
			if !requested.Contain(f.GetFieldName()) {
				stored = append(stored, f.GetFieldName())
			}
		}
		validateOpts = append(validateOpts, fieldvalidator.WithStoredFields(stored...))
	}
	if err := fieldvalidator.NewValidateUtil(validateOpts...).
		Validate(it.upsertMsg.InsertMsg.GetFieldsData(), it.schema.SchemaHelper, it.upsertMsg.InsertMsg.NRows()); err != nil {
		return err
	}

	it.result.IDs = proto.Clone(insertIDs).(*schemapb.IDs)
	it.oldIDs = insertIDs

	if err := checkMaxInsertSize(ctx, "upsert", it.upsertMsg.InsertMsg.Size()); err != nil {
		return err
	}

	log.Debug(ctx, "Proxy Upsert insertPreExecute done")

	return nil
}

func (it *UpsertTask) deletePreExecute(ctx context.Context) error {
	collName := it.upsertMsg.DeleteMsg.CollectionName
	log := mlog.With(
		mlog.String("collectionName", collName))

	if it.upsertMsg.DeleteMsg.PrimaryKeys == nil {
		// Fall back only when no delete subset was prepared; an empty subset
		// means no lookup IDs should be deleted.
		it.upsertMsg.DeleteMsg.PrimaryKeys = it.oldIDs
	}
	if typeutil.GetSizeOfIDs(it.upsertMsg.DeleteMsg.PrimaryKeys) == 0 {
		log.Info(ctx, "deletePKs is empty, skip deleteExecute")
		return nil
	}

	if err := dql.ValidateCollectionName(collName); err != nil {
		log.Info(ctx, "Invalid collectionName", mlog.Err(err))
		return err
	}

	if it.partitionKeyMode {
		// multi entities with same pk and diff partition keys may be hashed to multi physical partitions
		// if deleteMsg.partitionID = common.InvalidPartition,
		// all segments with this pk under the collection will have the delete record
		it.upsertMsg.DeleteMsg.PartitionID = common.AllPartitionsID
	} else {
		// partition name could be defaultPartitionName or name specified by sdk
		partName := it.upsertMsg.DeleteMsg.PartitionName
		if err := dql.ValidatePartitionTag(partName, true); err != nil {
			log.Warn(ctx, "Invalid partition name", mlog.String("partitionName", partName), mlog.Err(err))
			return err
		}
		partID, err := it.GetMetaCache().GetPartitionID(ctx, it.upsertMsg.DeleteMsg.GetDbName(), collName, partName)
		if err != nil {
			log.Warn(ctx, "Failed to get partition id", mlog.String("collectionName", collName), mlog.String("partitionName", partName), mlog.Err(err))
			return err
		}
		it.upsertMsg.DeleteMsg.PartitionID = partID
	}

	it.upsertMsg.DeleteMsg.Timestamps = make([]uint64, it.upsertMsg.DeleteMsg.NumRows)
	for index := range it.upsertMsg.DeleteMsg.Timestamps {
		it.upsertMsg.DeleteMsg.Timestamps[index] = it.BeginTs()
	}
	log.Debug(ctx, "Proxy Upsert deletePreExecute done")
	return nil
}

func (it *UpsertTask) PreExecute(ctx context.Context) error {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-Upsert-PreExecute")
	defer sp.End()

	collectionName := it.req.CollectionName
	log := mlog.With(mlog.String("collectionName", collectionName))

	it.result = &milvuspb.MutationResult{
		Status: merr.Success(),
		IDs: &schemapb.IDs{
			IdField: nil,
		},
		Timestamp: it.EndTs(),
	}
	if err := validateAndNormalizeFieldDataValidData(it.req.GetFieldsData()); err != nil {
		return err
	}

	// check collection exists
	collID, err := it.GetMetaCache().GetCollectionID(context.Background(), it.req.GetDbName(), collectionName)
	if err != nil {
		log.Warn(ctx, "fail to get collection id", mlog.Err(err))
		return err
	}
	it.collectionID = collID

	colInfo, err := it.GetMetaCache().GetCollectionInfo(ctx, it.req.GetDbName(), collectionName, collID)
	if err != nil {
		log.Warn(ctx, "fail to get collection info", mlog.Err(err))
		return err
	}
	it.collectionName = colInfo.Schema.GetName()
	canonicalDBName := colInfo.DBName
	if canonicalDBName == "" {
		canonicalDBName = it.req.GetDbName()
	}

	if it.schemaTimestamp != 0 {
		if it.schemaTimestamp != colInfo.UpdateTimestamp {
			err := merr.WrapErrCollectionSchemaMisMatch(collectionName)
			log.Info(ctx, "collection schema mismatch", mlog.String("collectionName", collectionName),
				mlog.Uint64("requestSchemaTs", it.schemaTimestamp),
				mlog.Uint64("collectionSchemaTs", colInfo.UpdateTimestamp),
				mlog.Err(err))
			return err
		}
	}

	schema, err := colInfo.GetWriteSchema(ctx)
	if err != nil {
		return err
	}
	it.schema = schema
	it.schemaVersion = schema.Version
	if err := dql.ValidateTextStorageV3Enabled(schema.CollectionSchema); err != nil {
		return err
	}
	// Validate any FieldPartialUpdateOp directives attached to FieldData.
	// A non-REPLACE op implicitly promotes the request to partial_update=true
	// so users do not need to set both fields explicitly.
	partialUpdatePlans, nonReplaceSeen, err := resolveFieldPartialUpdateOps(it.req, schema)
	if err != nil {
		log.Warn(ctx, "validate field partial update ops failed", mlog.Err(err))
		return err
	}
	it.fieldPartialUpdatePlans = partialUpdatePlans
	observePathReplaceParentOperations(it.req, partialUpdatePlans)
	if nonReplaceSeen && !it.req.GetPartialUpdate() {
		it.req.PartialUpdate = true
	}
	if err := it.validateWriteCondition(); err != nil {
		return err
	}
	recordUpsertFeatures(it.req)

	partitionName, namespaceAsPartition, err := resolveNamespacePartitionName(schema.CollectionSchema, it.req.Namespace, it.req.GetPartitionName())
	if err != nil {
		return err
	}
	if namespaceAsPartition {
		it.req.PartitionName = partitionName
	}

	it.partitionKeyMode = schema.IsPartitionKeyCollection()
	if it.partitionKeyMode {
		if len(it.req.GetPartitionName()) > 0 {
			return merr.WrapErrParameterInvalidMsg("not support manually specifying the partition names if partition key mode is used")
		}
	} else {
		// set default partition name if not use partition key
		// insert to _default partition
		partitionTag := it.req.GetPartitionName()
		if len(partitionTag) <= 0 {
			pinfo, err := it.GetMetaCache().GetPartitionInfo(ctx, it.req.GetDbName(), it.collectionName, "")
			if err != nil {
				log.Warn(ctx, "get partition info failed", mlog.String("collectionName", collectionName), mlog.Err(err))
				return err
			}
			it.req.PartitionName = pinfo.Name
		}
	}

	// check for duplicate primary keys in the same batch
	primaryFieldSchema, err := typeutil.GetPrimaryFieldSchema(schema.CollectionSchema)
	if err != nil {
		log.Warn(ctx, "fail to get primary field schema", mlog.Err(err))
		return err
	}
	duplicate, err := CheckDuplicatePkExist(primaryFieldSchema, it.req.GetFieldsData())
	if err != nil {
		log.Warn(ctx, "fail to check duplicate primary keys", mlog.Err(err))
		return err
	}
	if duplicate {
		return merr.WrapErrParameterInvalidMsg("duplicate primary keys are not allowed in the same batch")
	}

	it.upsertMsg = &msgstream.UpsertMsg{
		InsertMsg: &msgstream.InsertMsg{
			InsertRequest: &msgpb.InsertRequest{
				Base: commonpbutil.NewMsgBase(
					commonpbutil.WithMsgType(commonpb.MsgType_Insert),
					commonpbutil.WithSourceID(paramtable.GetNodeID()),
				),
				CollectionName: it.collectionName,
				CollectionID:   it.collectionID,
				PartitionName:  it.req.PartitionName,
				FieldsData:     it.req.FieldsData,
				NumRows:        uint64(it.req.NumRows),
				Version:        msgpb.InsertDataVersion_ColumnBased,
				DbName:         canonicalDBName,
				Namespace:      it.req.Namespace,
			},
		},
		DeleteMsg: &msgstream.DeleteMsg{
			DeleteRequest: &msgpb.DeleteRequest{
				Base: commonpbutil.NewMsgBase(
					commonpbutil.WithMsgType(commonpb.MsgType_Delete),
					commonpbutil.WithSourceID(paramtable.GetNodeID()),
				),
				DbName:         canonicalDBName,
				CollectionName: it.collectionName,
				CollectionID:   it.collectionID,
				NumRows:        int64(it.req.NumRows),
				PartitionName:  it.req.PartitionName,
			},
		},
	}

	// check if num_rows is valid
	if it.req.NumRows <= 0 {
		return merr.WrapErrParameterInvalid("invalid num_rows", fmt.Sprint(it.req.NumRows), "num_rows should be greater than 0")
	}

	var usageErr error
	if it.meterWriteUsage {
		it.writeBytes, usageErr = writeRequestBytes(it.req.GetFieldsData(), schema)
	}
	if it.req.GetPartialUpdate() {
		primaryData, err := typeutil.GetPrimaryFieldData(it.req.GetFieldsData(), primaryFieldSchema)
		if err != nil {
			return err
		}
		if uint64(typeutil.GetPKSize(primaryData)) != uint64(it.req.GetNumRows()) {
			return merr.WrapErrParameterInvalidMsg("upsert num_rows does not match primary key count")
		}
		it.partialUpdateOriginalFields = cloneFieldDataList(it.req.GetFieldsData())
		it.initPartialState()
	}
	if err := it.prepareUpsert(ctx); err != nil {
		return err
	}

	if it.partialState != nil && len(it.partialState.writeRows) == 0 {
		it.refreshMutationResultCounts()
		return merr.Wrap(usageErr, "measure upsert write bytes")
	}
	err = it.insertPreExecute(ctx)
	if err != nil {
		log.Warn(ctx, "Fail to insertPreExecute", mlog.Err(err))
		return err
	}

	err = it.deletePreExecute(ctx)
	if err != nil {
		log.Warn(ctx, "Fail to deletePreExecute", mlog.Err(err))
		return err
	}
	if usageErr != nil {
		return merr.Wrap(usageErr, "measure upsert write bytes")
	}

	it.refreshMutationResultCounts()
	if it.result.DeleteCnt != it.result.InsertCnt {
		log.Info(ctx, "DeleteCnt and InsertCnt are not the same when upsert",
			mlog.Int64("DeleteCnt", it.result.DeleteCnt),
			mlog.Int64("InsertCnt", it.result.InsertCnt))
	}
	log.Debug(ctx, "Proxy Upsert PreExecute done")
	return nil
}

func (it *UpsertTask) PostExecute(ctx context.Context) error {
	if it.partialState != nil {
		it.publishPartialResult()
		return nil
	}
	if it.partialUpdateResultIDs != nil {
		// Packing uses merge order; publish request order only after it finishes.
		it.result.IDs = it.partialUpdateResultIDs
	}
	return nil
}
