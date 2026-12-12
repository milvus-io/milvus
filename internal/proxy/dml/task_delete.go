package dml

import (
	"context"
	"strconv"
	"sync"
	"time"

	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/proxy/dql"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/exprutil"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type BaseDeleteTask = msgstream.DeleteMsg

type DeleteTask struct {
	baseTask
	Condition
	ctx context.Context
	tr  *timerecord.TimeRecorder

	req *milvuspb.DeleteRequest

	// channel
	vChannels []vChan

	idAllocator allocator.Interface

	// delete info
	primaryKeys  *schemapb.IDs
	schema       *schemaInfo
	collectionID UniqueID
	partitionID  UniqueID
	dbID         UniqueID

	// set by scheduler
	ts    Timestamp
	msgID UniqueID

	// result
	count int64

	sessionTS Timestamp
}

func (dt *DeleteTask) TraceCtx() context.Context {
	return dt.ctx
}

func (dt *DeleteTask) ID() UniqueID {
	return dt.msgID
}

func (dt *DeleteTask) SetID(uid UniqueID) {
	dt.msgID = uid
}

func (dt *DeleteTask) Type() commonpb.MsgType {
	return commonpb.MsgType_Delete
}

func (dt *DeleteTask) Name() string {
	return taskmodel.DeleteTaskName
}

func (dt *DeleteTask) BeginTs() Timestamp {
	return dt.ts
}

func (dt *DeleteTask) EndTs() Timestamp {
	return dt.ts
}

func (dt *DeleteTask) SetTs(ts Timestamp) {
	dt.ts = ts
}

func (dt *DeleteTask) OnEnqueue() error {
	// The runner initializes the shared request before enqueueing. IDs and
	// timestamps belong to each task; repacking creates independent WAL bases.
	return nil
}

func (dt *DeleteTask) PreExecute(ctx context.Context) error {
	return nil
}

func (dt *DeleteTask) PostExecute(ctx context.Context) error {
	metrics.ProxyDeleteVectors.WithLabelValues(
		paramtable.GetStringNodeID(),
		dt.req.GetDbName(),
		dt.req.GetCollectionName(),
	).Add(float64(dt.count))
	return nil
}

type DeleteRunner struct {
	initRequestOnce sync.Once
	req             *milvuspb.DeleteRequest
	result          *milvuspb.MutationResult
	// userPlanIsSimple: the user's filter names primary keys only (delete by ids).
	userPlanIsSimple bool
	node             taskmodel.TaskNode
	metaCache        Cache

	// channel
	vChannels []vChan

	idAllocator     allocator.Interface
	tsoAllocatorIns tsoAllocator
	limiter         types.Limiter

	// delete info
	schema       *schemaInfo
	dbID         UniqueID
	collectionID UniqueID
	partitionIDs []UniqueID
	plan         *planpb.PlanNode

	// for query
	viewQueryClient mutationQueryClient
	queryUsage      *querymeter.ReadUsageAccumulator
	meterWrite      bool

	// task queue
	queue *scheduler.DmTaskQueue

	allQueryCnt atomic.Int64
	writeBytes  atomic.Int64

	scannedRemoteBytes atomic.Int64
	scannedTotalBytes  atomic.Int64
}

// NewDeleteRunner constructs a delete runner. Its dependencies are passed in
// explicitly because most of them (queue, limiter, allocators) are not part of
// the taskmodel.TaskNode contract.
func NewDeleteRunner(node taskmodel.TaskNode, request *milvuspb.DeleteRequest, metaCache Cache, idAllocator allocator.Interface, tsoAllocatorIns tsoAllocator, queue *scheduler.DmTaskQueue, limiter types.Limiter) *DeleteRunner {
	return &DeleteRunner{
		req:             request,
		node:            node,
		metaCache:       metaCache,
		idAllocator:     idAllocator,
		tsoAllocatorIns: tsoAllocatorIns,
		queue:           queue,
		limiter:         limiter,
	}
}

// SetViewQueryClient selects the QueryView execution path for complex deletes.
func (dr *DeleteRunner) SetViewQueryClient(client queryclient.Client) {
	dr.viewQueryClient, _ = client.(mutationQueryClient)
}

// EnableQueryReadUsage opts in to planned QueryView reads.
func (dr *DeleteRunner) EnableQueryReadUsage() {
	dr.queryUsage = &querymeter.ReadUsageAccumulator{}
}

func (dr *DeleteRunner) EnableWriteUsage() {
	dr.meterWrite = true
}

func (dr *DeleteRunner) QueryReadBytes() (int64, bool) {
	if dr.queryUsage == nil {
		return 0, false
	}
	return dr.queryUsage.Bytes()
}

func (dr *DeleteRunner) WriteBytes() int64 {
	return dr.writeBytes.Load()
}

// Result returns the mutation result after execution.
func (dr *DeleteRunner) Result() *milvuspb.MutationResult {
	return dr.result
}

// AllQueryCnt returns the total number of queries counted across shards.
func (dr *DeleteRunner) AllQueryCnt() int64 {
	return dr.allQueryCnt.Load()
}

// ScannedRemoteBytes returns the scanned remote bytes across shards.
func (dr *DeleteRunner) ScannedRemoteBytes() int64 {
	return dr.scannedRemoteBytes.Load()
}

// ScannedTotalBytes returns the scanned total bytes across shards.
func (dr *DeleteRunner) ScannedTotalBytes() int64 {
	return dr.scannedTotalBytes.Load()
}

// Request returns the delete request.
func (dr *DeleteRunner) Request() *milvuspb.DeleteRequest {
	return dr.req
}

func (dr *DeleteRunner) GetMetaCache() Cache {
	return dr.metaCache
}

func (dr *DeleteRunner) Init(ctx context.Context) error {
	var err error

	collName := dr.req.GetCollectionName()
	log := mlog.With(
		mlog.FieldDbName(dr.req.GetDbName()),
		mlog.FieldCollectionName(collName),
	)
	if err := dql.ValidateCollectionName(collName); err != nil {
		return ErrWithLog(log, "Invalid collection name", err)
	}

	db, err := dr.GetMetaCache().GetDatabaseInfo(ctx, dr.req.GetDbName())
	if err != nil {
		return err
	}
	dr.dbID = db.DBID

	collectionID, err := dr.GetMetaCache().GetCollectionID(ctx, dr.req.GetDbName(), collName)
	if err != nil {
		return ErrWithLog(log, "Failed to get collection id", err)
	}
	dr.collectionID = collectionID
	colInfo, err := dr.GetMetaCache().GetCollectionInfo(ctx, dr.req.GetDbName(), collName, dr.collectionID)
	if err != nil {
		return ErrWithLog(log, "Failed to get collection info", err)
	}

	dr.schema = colInfo.Schema
	if err := common.CheckNamespaceUnsupported(dr.req.Namespace); err != nil {
		return err
	}
	if err := dql.ValidateTextStorageV3Enabled(dr.schema.CollectionSchema); err != nil {
		return ErrWithLog(log, "TEXT field requires StorageV3", err)
	}
	if err := dql.ValidateNoBlobField(dr.schema.CollectionSchema); err != nil {
		return ErrWithLog(log, "BLOB field is not supported yet", err)
	}

	colTimezone := dql.GetColTimezone(colInfo)
	// Count the user's filter before the rewriter changes it.
	var exprFeatures featureusage.FeatureSet
	visitorArgs := &planparserv2.ParserVisitorArgs{Timezone: colTimezone, OnParsedExpr: dql.ExprFeatureObserver(&exprFeatures)}

	parseDeletePlan := func(expr string) (*planpb.PlanNode, error) {
		start := time.Now()
		plan, err := planparserv2.CreateRetrievePlanArgs(dr.schema.SchemaHelper, expr, dr.req.GetExprTemplateValues(), visitorArgs)
		if err != nil {
			metrics.ProxyParseExpressionLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), "delete", metrics.FailLabel).Observe(float64(time.Since(start).Microseconds()) / 1000.0)
			return nil, merr.WrapErrAsInputError(dql.WrapPlanCreationError(err, "failed to create delete plan"))
		}
		metrics.ProxyParseExpressionLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), "delete", metrics.SuccessLabel).Observe(float64(time.Since(start).Microseconds()) / 1000.0)
		return plan, nil
	}

	userPlan, err := parseDeletePlan(dr.req.GetExpr())
	if err != nil {
		return err
	}
	dql.RecordExprTemplateFeatures(&exprFeatures, dr.req.GetExprTemplateValues())
	if planparserv2.IsAlwaysTruePlan(userPlan) {
		return merr.WrapErrAsInputError(merr.WrapErrParameterInvalidMsg("delete plan can't be empty or always true : %s", dr.req.GetExpr()))
	}
	dr.plan = userPlan
	if featureusage.Enabled() {
		dr.userPlanIsSimple = isSimpleDeletePlan(userPlan)
	}

	// Approximate membership_match filters carrying an MBF1 blob must not drive
	// deletes: a false positive would
	// remove rows outside the user's set (design doc
	// 20260707-bloom-filter-expression). Exact Roaring/MRB1 kinds are
	// allowed; anything whose kind cannot be proven exact is rejected.
	if planparserv2.PlanContainsMembershipFilterUnsafeForDelete(dr.plan) {
		return merr.WrapErrAsInputError(merr.WrapErrParameterInvalidMsg(
			"membership_match with an approximate bloom filter blob cannot be used in delete expressions"))
	}

	// Set partitionIDs, could be empty if no partition name specified and no partition key
	dr.partitionIDs = nil
	partName := dr.req.GetPartitionName()
	if dr.schema.IsPartitionKeyCollection() {
		if len(partName) > 0 {
			return merr.WrapErrParameterInvalidMsg("not support manually specifying the partition names if partition key mode is used")
		}
		expr, err := exprutil.ParseExprFromPlan(dr.plan)
		if err != nil {
			return err
		}
		partitionKeys := exprutil.ParseKeys(expr, exprutil.PartitionKey)
		hashedPartitionNames, err := dql.AssignPartitionKeys(ctx, dr.GetMetaCache(), dr.req.GetDbName(), dr.req.GetCollectionName(), dr.schema.CollectionSchema, partitionKeys)
		if err != nil {
			return err
		}
		dr.partitionIDs, err = dql.GetPartitionIDs(ctx, dr.GetMetaCache(), dr.req.GetDbName(), dr.req.GetCollectionName(), hashedPartitionNames)
		if err != nil {
			return err
		}
	} else if len(partName) > 0 {
		// static validation
		if err := dql.ValidatePartitionTag(partName, true); err != nil {
			return ErrWithLog(log, "Invalid partition name", err)
		}

		// dynamic validation
		partID, err := dr.GetMetaCache().GetPartitionID(ctx, dr.req.GetDbName(), collName, partName)
		if err != nil {
			return ErrWithLog(log, "Failed to get partition id", err)
		}
		dr.partitionIDs = []UniqueID{partID} // only one partID
	}

	// set vchannels from the collection info pinned above
	dr.vChannels = colInfo.VChannels

	dr.result = &milvuspb.MutationResult{
		Status: merr.Success(),
		IDs: &schemapb.IDs{
			IdField: nil,
		},
	}
	return nil
}

func (dr *DeleteRunner) Run(ctx context.Context) error {
	isSimple, pk, numRow := getPrimaryKeysFromPlan(dr.schema.CollectionSchema, dr.plan)
	recordDeleteMode(dr.userPlanIsSimple)
	if isSimple {
		// if could get delete.primaryKeys from delete expr
		err := dr.simpleDelete(ctx, pk, numRow)
		if err != nil {
			return err
		}
	} else {
		// if get complex delete expr
		// need query from querynode before delete
		err := dr.complexDelete(ctx)
		if err != nil {
			mlog.Warn(ctx, "complex delete failed,but delete some data", mlog.Int64("count", dr.result.DeleteCnt), mlog.String("expr", dr.req.GetExpr()))
			return err
		}
	}
	return nil
}

func (dr *DeleteRunner) produce(ctx context.Context, primaryKeys *schemapb.IDs, partitionID UniqueID) (*DeleteTask, error) {
	// Preserve lazy initialization when producing the first task.
	dr.initRequestOnce.Do(func() {
		if dr.req.Base == nil {
			dr.req.Base = commonpbutil.NewMsgBase()
		}
		dr.req.Base.MsgType = commonpb.MsgType_Delete
		dr.req.Base.SourceID = paramtable.GetNodeID()
	})

	dt := &DeleteTask{
		baseTask:     baseTask{MetaCache: dr.GetMetaCache()},
		ctx:          ctx,
		Condition:    NewTaskCondition(ctx),
		req:          dr.req,
		idAllocator:  dr.idAllocator,
		schema:       dr.schema,
		collectionID: dr.collectionID,
		partitionID:  partitionID,
		vChannels:    dr.vChannels,
		primaryKeys:  primaryKeys,
		dbID:         dr.dbID,
	}
	if err := dr.queue.Enqueue(dt); err != nil {
		mlog.Error(ctx, "Failed to enqueue delete task: "+err.Error())
		return nil, err
	}

	return dt, nil
}

// mutationQueryClient is the complete, embedded Query entry used by write callers.
type mutationQueryClient interface {
	Query(context.Context, *queryclient.QueryRequest) (*queryclient.QueryResponse, error)
}

func (dr *DeleteRunner) complexDelete(ctx context.Context) error {
	if dr.viewQueryClient == nil {
		return merr.WrapErrServiceInternalMsg("view query client is not initialized")
	}
	ts, err := dr.tsoAllocatorIns.AllocOne(ctx)
	if err != nil {
		return err
	}
	outFields, _ := translatePkOutputFields(dr.schema.CollectionSchema)
	request := &queryclient.QueryRequest{
		Req: &milvuspb.QueryRequest{
			DbName:             dr.req.GetDbName(),
			CollectionName:     dr.req.GetCollectionName(),
			Expr:               dr.req.GetExpr(),
			ExprTemplateValues: dr.req.GetExprTemplateValues(),
			OutputFields:       outFields,
			ConsistencyLevel:   dr.req.GetConsistencyLevel(),
			QueryParams:        []*commonpb.KeyValuePair{{Key: dql.CollectionID, Value: strconv.FormatInt(dr.collectionID, 10)}},
		},
		RequireComplete:    true,
		BarrierMVCC:        ts,
		BarrierMVCCOnRetry: dr.tsoAllocatorIns.AllocOne,
		Options: queryclient.RequestOptions{
			QueryLabel:       metrics.DeleteQueryLabel,
			WrapReadRetry:    taskmodel.RunDMLReadRetry,
			CollectReadUsage: dr.queryUsage != nil,
			SkipFeatureCount: true,
		},
	}
	if part := dr.req.GetPartitionName(); part != "" {
		request.Req.PartitionNames = []string{part}
	}
	// All shards, including zero-hit shards, must finish before producing a write.
	response, err := dr.viewQueryClient.Query(ctx, request)
	if err != nil {
		return err
	}
	if err := merr.CheckRPCCall(response.Results, nil); err != nil {
		return err
	}
	meta := response.Meta
	if meta.CollectionID != dr.collectionID {
		return merr.WrapErrCollectionNotFound(dr.collectionID)
	}
	if dr.queryUsage != nil {
		if err := dr.queryUsage.Add(meta.ReadUsage); err != nil {
			return err
		}
	}
	dr.allQueryCnt.Add(meta.AllCount)
	dr.scannedRemoteBytes.Add(meta.StorageCost.ScannedRemoteBytes)
	dr.scannedTotalBytes.Add(meta.StorageCost.ScannedTotalBytes)
	if len(response.Results.GetFieldsData()) == 0 {
		return nil
	}
	pkSchema, err := typeutil.GetPrimaryFieldSchema(meta.ReadSchema)
	if err != nil {
		return err
	}
	pk, err := typeutil.GetPrimaryFieldData(response.Results.GetFieldsData(), pkSchema)
	if err != nil {
		return err
	}
	primaryKeys, err := parsePrimaryFieldData2IDs(pk)
	if err != nil {
		return err
	}
	numRows := typeutil.GetSizeOfIDs(primaryKeys)
	if numRows == 0 {
		return nil
	}
	// Use the routing and schema of the final successful attempt for the mutation.
	dr.partitionIDs, dr.vChannels = meta.PartitionIDs, meta.VChannels
	if meta.ReadSchema != dr.schema.CollectionSchema {
		dr.schema, err = schemautil.NewSchemaInfo(meta.ReadSchema)
		if err != nil {
			return err
		}
	}
	if dr.limiter != nil {
		if err := dr.limiter.Alloc(ctx, dr.dbID, map[int64][]int64{dr.collectionID: dr.partitionIDs}, internalpb.RateType_DMLDelete, proto.Size(primaryKeys)); err != nil {
			return err
		}
	}
	return dr.simpleDelete(ctx, primaryKeys, int64(numRows))
}

func (dr *DeleteRunner) simpleDelete(ctx context.Context, pk *schemapb.IDs, numRow int64) error {
	partitionID := common.AllPartitionsID
	if len(dr.partitionIDs) == 1 {
		partitionID = dr.partitionIDs[0]
	}
	mlog.Debug(ctx, "get primary keys from expr",
		mlog.Int64("len of primary keys", numRow),
		mlog.FieldCollectionID(dr.collectionID),
		mlog.FieldPartitionID(partitionID))

	task, err := dr.produce(ctx, pk, partitionID)
	if err != nil {
		mlog.Warn(ctx, "produce delete task failed")
		return err
	}

	err = task.WaitToFinish()
	if err == nil {
		dr.result.DeleteCnt = task.count
		dr.result.Timestamp = task.sessionTS
		if dr.meterWrite {
			dr.writeBytes.Add(primaryKeyBytes(pk))
		}
	}
	return err
}

// isSimpleDeletePlan reports whether getPrimaryKeysFromPlan would take the
// simple-delete path for plan, from the plan shape alone, without copying
// the primary keys out.
func isSimpleDeletePlan(plan *planpb.PlanNode) bool {
	isPKType := func(t schemapb.DataType) bool {
		return t == schemapb.DataType_Int64 || t == schemapb.DataType_VarChar
	}
	switch expr := plan.GetQuery().GetPredicates().GetExpr().(type) {
	case *planpb.Expr_TermExpr:
		info := expr.TermExpr.GetColumnInfo()
		return info.GetIsPrimaryKey() && isPKType(info.GetDataType())
	case *planpb.Expr_UnaryRangeExpr:
		info := expr.UnaryRangeExpr.GetColumnInfo()
		return expr.UnaryRangeExpr.GetOp() == planpb.OpType_Equal && info.GetIsPrimaryKey() && isPKType(info.GetDataType())
	}
	return false
}

func getPrimaryKeysFromPlan(schema *schemapb.CollectionSchema, plan *planpb.PlanNode) (isSimpleDelete bool, pks *schemapb.IDs, pkCount int64) {
	var err error
	// simple delete request with "pk in [a, b]"
	termExpr, ok := plan.Node.(*planpb.PlanNode_Query).Query.Predicates.Expr.(*planpb.Expr_TermExpr)
	if ok {
		if !termExpr.TermExpr.GetColumnInfo().GetIsPrimaryKey() {
			return false, nil, 0
		}

		pks, pkCount, err = getPrimaryKeysFromTermExpr(schema, termExpr)
		if err != nil {
			return false, nil, 0
		}
		return true, pks, pkCount
	}

	// simple delete with "pk == a"
	unaryRangeExpr, ok := plan.Node.(*planpb.PlanNode_Query).Query.Predicates.Expr.(*planpb.Expr_UnaryRangeExpr)
	if ok {
		if unaryRangeExpr.UnaryRangeExpr.GetOp() != planpb.OpType_Equal || !unaryRangeExpr.UnaryRangeExpr.GetColumnInfo().GetIsPrimaryKey() {
			return false, nil, 0
		}

		pks, err = getPrimaryKeysFromUnaryRangeExpr(schema, unaryRangeExpr)
		if err != nil {
			return false, nil, 0
		}
		return true, pks, 1
	}

	return false, nil, 0
}

func getPrimaryKeysFromUnaryRangeExpr(schema *schemapb.CollectionSchema, unaryRangeExpr *planpb.Expr_UnaryRangeExpr) (pks *schemapb.IDs, err error) {
	pks = &schemapb.IDs{}
	switch unaryRangeExpr.UnaryRangeExpr.GetColumnInfo().GetDataType() {
	case schemapb.DataType_Int64:
		pks.IdField = &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{
				Data: []int64{unaryRangeExpr.UnaryRangeExpr.GetValue().GetInt64Val()},
			},
		}
	case schemapb.DataType_VarChar:
		pks.IdField = &schemapb.IDs_StrId{
			StrId: &schemapb.StringArray{
				Data: []string{unaryRangeExpr.UnaryRangeExpr.GetValue().GetStringVal()},
			},
		}
	default:
		return pks, merr.WrapErrParameterInvalidMsg("invalid field data type specifyed in simple delete expr")
	}

	return pks, nil
}

func getPrimaryKeysFromTermExpr(schema *schemapb.CollectionSchema, termExpr *planpb.Expr_TermExpr) (pks *schemapb.IDs, pkCount int64, err error) {
	pks = &schemapb.IDs{}
	pkCount = int64(len(termExpr.TermExpr.Values))
	switch termExpr.TermExpr.ColumnInfo.GetDataType() {
	case schemapb.DataType_Int64:
		ids := make([]int64, 0)
		for _, v := range termExpr.TermExpr.Values {
			ids = append(ids, v.GetInt64Val())
		}
		pks.IdField = &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{
				Data: ids,
			},
		}
	case schemapb.DataType_VarChar:
		ids := make([]string, 0)
		for _, v := range termExpr.TermExpr.Values {
			ids = append(ids, v.GetStringVal())
		}
		pks.IdField = &schemapb.IDs_StrId{
			StrId: &schemapb.StringArray{
				Data: ids,
			},
		}
	default:
		return pks, 0, merr.WrapErrParameterInvalidMsg("invalid field data type specifyed in simple delete expr")
	}

	return pks, pkCount, nil
}
