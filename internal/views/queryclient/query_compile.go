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

package queryclient

import (
	"cmp"
	"context"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/exprutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timestamptz"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// The frontend parses each predicate once per binding. Serialization waits
// until routing and any expression-based reference lookup have completed.
type queryCompiler struct {
	QueryProjection
	outputIDs  []int64
	distance   *calcDistanceSpec
	req        *QueryRequest
	schema     *schemautil.SchemaInfo
	pk         *schemapb.FieldSchema
	plan       *planpb.PlanNode
	timezone   string
	reduceType reduce.IReduceType
}

func (q *queryCompiler) prepare(ctx context.Context, meta *CollectionMetadata) error {
	req, schema := q.req, meta.Schema
	q.schema = schema
	if req.ValidateReadSchema != nil {
		if err := req.ValidateReadSchema(schema); err != nil {
			return err
		}
	}
	if err := ValidateTextStorageV3Enabled(schema.CollectionSchema); err != nil {
		return err
	}
	if err := ValidateNoBlobField(schema.CollectionSchema); err != nil {
		return err
	}
	if req.Limit != typeutil.Unlimited || req.Offset != 0 {
		if err := ValidateMaxQueryResultWindow(req.Offset, req.Limit, meta.QueryMode == common.QueryModeLargeTopK); err != nil {
			return merr.Wrap(err, "invalid max query result window")
		}
	}
	if len(req.OrderBy) > 0 {
		if req.Limit == typeutil.Unlimited {
			return merr.WrapErrParameterInvalidMsg("ORDER BY requires explicit limit")
		}
		if req.Iterator != nil {
			return merr.WrapErrParameterInvalidMsg("ORDER BY with iterator is not supported")
		}
	}
	q.timezone = req.Timezone
	if q.timezone == "" {
		zone, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(common.TimezoneKey, meta.Properties)
		q.timezone = cmp.Or(zone, common.DefaultTimezone)
	} else if !timestamptz.IsTimezoneValid(q.timezone) {
		return merr.WrapErrParameterInvalidMsg("unknown or invalid IANA Time Zone ID: %s", q.timezone)
	}
	var err error
	q.pk, err = schema.GetPkField()
	if err != nil {
		return err
	}
	if req.IDs != nil {
		if req.Expr != "" || req.IDs.GetIdField() == nil || (req.IDs.GetIntId() != nil && q.pk.GetDataType() != schemapb.DataType_Int64) ||
			(req.IDs.GetStrId() != nil && q.pk.GetDataType() != schemapb.DataType_VarChar) {
			return merr.WrapErrParameterInvalidMsg("query IDs must match the primary key and cannot be combined with an expression")
		}
		q.plan = planparserv2.CreateRequeryPlan(q.pk, req.IDs)
	} else {
		start := time.Now()
		q.plan, err = planparserv2.CreateRetrievePlanArgs(schema.SchemaHelper, req.Expr, req.TemplateValues,
			&planparserv2.ParserVisitorArgs{Timezone: q.timezone, OnParsedExpr: req.Observer.OnParsedExpr})
		if observe := req.Observer.OnParse; observe != nil {
			observe(time.Since(start), err)
		}
		if err != nil {
			if req.Purpose == DeleteRead {
				return merr.WrapErrAsInputError(WrapPlanCreationError(err, "failed to create delete plan"))
			}
			return WrapPlanCreationError(err, "failed to create query plan")
		}
	}
	collectExecFeatureBits(q.plan, req.CollectFeatureBits)
	if req.Purpose == DeleteRead {
		if err := ValidateDeletePlan(q.plan, req.Expr); err != nil {
			return err
		}
	}
	return q.prepareProjection()
}

// ValidateDeletePlan also runs after a rebind, before a new read can produce
// keys for the mutation. Approximate membership is unsafe for deletes.
func ValidateDeletePlan(plan *planpb.PlanNode, expr string) error {
	if planparserv2.IsAlwaysTruePlan(plan) {
		return merr.WrapErrAsInputError(merr.WrapErrParameterInvalidMsg("delete plan can't be empty or always true : %s", expr))
	}
	if planparserv2.PlanContainsMembershipFilterUnsafeForDelete(plan) {
		return merr.WrapErrAsInputError(merr.WrapErrParameterInvalidMsg("membership_match with an approximate bloom filter blob cannot be used in delete expressions"))
	}
	return nil
}

func (spec *IteratorSpec) cursor(pkType schemapb.DataType) (*planpb.QueryIteratorCursor, error) {
	if spec.LastPK == nil {
		if spec.LastElementOffset != 0 {
			return nil, merr.WrapErrParameterInvalidMsg("query iterator offset requires a last primary key")
		}
		cursor := spec.QueryCursor
		if cursor == nil {
			return nil, nil
		}
		if cursor.GetLastElementOffset() < 0 || (cursor.LastIntPk != nil) == (cursor.LastStrPk != nil) ||
			(cursor.LastIntPk != nil && pkType != schemapb.DataType_Int64) || (cursor.LastStrPk != nil && pkType != schemapb.DataType_VarChar) {
			return nil, merr.WrapErrParameterInvalidMsg("invalid query iterator cursor for primary key type %s", pkType)
		}
		return cursor, nil
	}
	if spec.LastElementOffset < 0 || spec.QueryCursor != nil {
		return nil, merr.WrapErrParameterInvalidMsg("invalid query iterator cursor")
	}
	cursor := &planpb.QueryIteratorCursor{LastElementOffset: spec.LastElementOffset}
	switch pkType {
	case schemapb.DataType_Int64:
		last, err := strconv.ParseInt(*spec.LastPK, 0, 64)
		if err != nil {
			return nil, merr.WrapErrParameterInvalid("int64 primary key", *spec.LastPK, "value for query iterator last primary key is invalid")
		}
		cursor.LastIntPk = &last
	case schemapb.DataType_VarChar:
		cursor.LastStrPk = spec.LastPK
	default:
		return nil, merr.WrapErrParameterInvalidMsg("unsupported primary key type %s for query iterator cursor", pkType.String())
	}
	return cursor, nil
}

func (q *queryCompiler) prepareProjection() error {
	req, plan := q.req, q.plan
	if err := q.Prepare(req, q.schema, plan); err != nil {
		return err
	}
	query := plan.GetQuery()
	query.Limit = req.Limit + req.Offset
	q.reduceType = reduce.IReduceNoOrder
	if req.Iterator != nil {
		q.reduceType = reduce.IReduceInOrder
		if req.Iterator.ReduceStopForBest {
			q.reduceType = reduce.IReduceInOrderForBest
		}
		cursor, err := req.Iterator.cursor(q.pk.GetDataType())
		if err != nil {
			return err
		}
		query.QueryIteratorCursor = cursor
	}
	if planparserv2.IsAlwaysTruePlan(plan) && query.Limit == typeutil.Unlimited && len(q.Aggregates) == 0 {
		return merr.WrapErrParameterInvalidMsg("empty expression should be used with limit")
	}
	// Keep the scan projection separate from the extra vector fetched only
	// for distance calculation on the worker.
	q.outputIDs = plan.OutputFieldIds
	if err := q.prepareCalcDistanceSpec(); err != nil {
		return err
	}
	if q.hasCountStar() && req.Limit != typeutil.Unlimited && len(query.GroupByFieldIds) == 0 {
		return merr.WrapErrParameterInvalidMsg("count entities with pagination is not allowed")
	}
	return nil
}

func (q *queryCompiler) compile(ctx context.Context, b *boundRead, vector []byte) (*internalpb.RetrieveRequest, error) {
	plan := q.plan
	if q.distance != nil && q.distance.Expression != "" {
		// Only the main_query node sees the extracted vector. Keep the
		// prepared plan immutable even for an empty sparse reference.
		plan = proto.CloneOf(plan)
		plan.GetQuery().CalcDistance.RefVectors = [][]byte{vector}
	}
	return q.req.retrieveRequest(ctx, b.ReadBinding, q.schema, plan, q.outputIDs, q.reduceType)
}

// Both ordinary queries and Search refills encode a private plan against the
// selected binding. The projection excludes any worker-only distance vector.
func (req *QueryRequest) retrieveRequest(ctx context.Context, b *frame.ReadBinding, schema *schemautil.SchemaInfo, plan *planpb.PlanNode, outputIDs []int64, reduceType reduce.IReduceType) (*internalpb.RetrieveRequest, error) {
	query := plan.GetQuery()
	payload, _, err := MarshalPlanWithMembershipFilterSizeLimit(plan, 0)
	if err != nil {
		return nil, err
	}
	if observe := req.Observer.OnBound; observe != nil {
		observe(b)
	}
	node := paramtable.GetNodeID()
	r := &internalpb.RetrieveRequest{
		Base:  &commonpb.MsgBase{MsgType: commonpb.MsgType_Retrieve, SourceID: node, Timestamp: b.BeginTs},
		ReqID: node, DbID: req.DBID, CollectionID: b.CollectionID, PartitionIDs: b.PartitionIDs, SchemaVersion: b.ReadSchema.GetVersion(),
		SerializedExprPlan: payload, OutputFieldsId: outputIDs, Limit: query.Limit, IgnoreGrowing: req.IgnoreGrowing,
		ConsistencyLevel: b.ConsistencyLevel, GuaranteeTimestamp: b.GuaranteeTimestamp, IsIterator: b.IsIterator,
		CollectionTtlTimestamps: b.CollectionTTLTimestamps, EntityTtlPhysicalTime: b.EntityTTLPhysicalTime,
		Username: req.Username, QueryLabel: metrics.QueryLabel, CollectQueryReadUsage: req.CollectReadUsage,
		GroupByFieldIds: query.GroupByFieldIds, Aggregates: query.Aggregates, OrderByFields: query.OrderByFields,
		ReduceType: int32(reduceType), ReduceStopForBest: reduceType == reduce.IReduceInOrderForBest,
	}
	if req.MessageID != nil {
		r.Base.MsgID, err = req.MessageID()
		if err != nil {
			return nil, err
		}
	}
	if req.Purpose == DeleteRead {
		r.QueryLabel = metrics.DeleteQueryLabel
		return r, nil
	}
	if req.Time.hasRetainedPlans() {
		r.QueryLabel = metrics.ReQueryLabel
	}
	if req.Purpose == UpsertRead {
		r.QueryLabel = metrics.UpsertQueryLabel
	}
	for _, name := range req.ReadFields {
		field, err := schema.SchemaHelper.GetFieldFromName(name)
		if err != nil {
			return nil, merr.WrapErrServiceInternalMsg("missing conditional upsert read field %q", name)
		}
		r.QueryReadFieldIds = append(r.QueryReadFieldIds, field.GetFieldID())
	}
	r.PkFilter = common.PkFilterNoPkFilter
	if query.Predicates != nil && exprutil.HasOptimizablePkPredicate(query.Predicates) {
		r.PkFilter = common.PkFilterHasPkFilter
	}
	if b.IsIterator || req.Time.BarrierMVCC != 0 {
		r.MvccTimestamp = b.BarrierMVCC
	}
	if deadline, ok := ctx.Deadline(); ok {
		r.TimeoutTimestamp = tsoutil.ComposeTSByTime(deadline)
	}
	return r, nil
}

func (q *queryCompiler) purpose(b *boundRead) frame.QueryPurpose {
	switch {
	case agg.HasPercentile(q.plan.GetQuery().GetAggregates()):
		return frame.QueryPercentile
	case b.RetainedPlans != nil:
		return frame.QueryRetained
	case q.req.Purpose.isDML():
		return frame.QueryDML
	default:
		return frame.QueryOrdinary
	}
}

// collectExecFeatureBits asks segcore to record the execution features of a
// plan. Only a counted request pays for recording; every other plan leaves
// the option off and segcore records nothing.
func collectExecFeatureBits(plan *planpb.PlanNode, count bool) {
	if !count || plan == nil {
		return
	}
	if plan.PlanOptions == nil {
		plan.PlanOptions = &planpb.PlanOption{}
	}
	plan.PlanOptions.CollectFeatureBits = true
}
