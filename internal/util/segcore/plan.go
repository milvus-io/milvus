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

package segcore

/*
#cgo pkg-config: milvus_core

#include "common/type_c.h"
#include "segcore/collection_c.h"
#include "segcore/segment_c.h"
#include "segcore/plan_c.h"
*/
import "C"

import (
	"unsafe"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SearchPlan is a wrapper of the underlying C-structure C.CSearchPlan
type SearchPlan struct {
	cSearchPlan C.CSearchPlan
}

func deletePlaceholderGroup(group unsafe.Pointer) {
	C.DeletePlaceholderGroup(C.CPlaceholderGroup(group))
}

func createSearchPlanByExpr(col *CCollection, expr []byte) (*SearchPlan, error) {
	if len(expr) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("empty expression plan")
	}
	var cPlan C.CSearchPlan
	status := C.CreateSearchPlanByExpr(col.rawPointer(), unsafe.Pointer(&expr[0]), (C.int64_t)(len(expr)), &cPlan)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return nil, merr.Wrap(err, "Create Plan by expr failed")
	}
	return &SearchPlan{cSearchPlan: cPlan}, nil
}

func (plan *SearchPlan) GetTopK() int64 {
	topK := C.GetTopK(plan.cSearchPlan)
	return int64(topK)
}

func (plan *SearchPlan) GetGroupSize() int64 {
	groupSize := C.GetGroupSize(plan.cSearchPlan)
	return int64(groupSize)
}

func (plan *SearchPlan) SetTakeForOutputAllowed(allowed bool) {
	C.SetSearchPlanTakeForOutputAllowed(plan.cSearchPlan, C.bool(allowed))
}

func (plan *SearchPlan) setMetricType(metricType string) {
	cmt := C.CString(metricType)
	defer C.free(unsafe.Pointer(cmt))
	C.SetMetricType(plan.cSearchPlan, cmt)
}

func (plan *SearchPlan) GetMetricType() string {
	cMetricType := C.GetMetricType(plan.cSearchPlan)
	defer C.free(unsafe.Pointer(cMetricType))
	metricType := C.GoString(cMetricType)
	return metricType
}

func (plan *SearchPlan) HasTargetEntries() bool {
	return bool(C.HasTargetEntries(plan.cSearchPlan))
}

// FeatureBits returns the execution feature bits the plan recorded across
// every segment it ran on (featureusage.SetExecBits decodes them), or 0 when
// the plan does not collect them. Read it after the searches finish and
// before the plan is deleted.
func (plan *SearchPlan) FeatureBits() uint64 {
	return uint64(C.GetSearchPlanFeatureBits(plan.cSearchPlan))
}

func (plan *SearchPlan) delete() {
	C.DeleteSearchPlan(plan.cSearchPlan)
}

type SearchRequest struct {
	plan                  *SearchPlan
	cPlaceholderGroup     C.CPlaceholderGroup
	msgID                 int64
	searchFieldID         int64
	mvccTimestamp         typeutil.Timestamp
	consistencyLevel      commonpb.ConsistencyLevel
	collectionTTL         typeutil.Timestamp
	entityTTLPhysicalTime typeutil.Timestamp
	filterOnly            bool // If true, only execute filter and return valid count (for two-stage search Stage 1)
	enableExprCache       bool // If true, enable expression filter cache for two-stage search
	// Shared with the copies that WithPlaceholderGroup makes.
	scorers *parsedScorers
}

func NewSearchRequest(collection *CCollection, req *querypb.SearchRequest, placeholderGrp []byte) (*SearchRequest, error) {
	metricType := req.GetReq().GetMetricType()
	expr := req.Req.SerializedExprPlan
	plan, err := createSearchPlanByExpr(collection, expr)
	if err != nil {
		return nil, err
	}

	if len(placeholderGrp) == 0 {
		plan.delete()
		return nil, merr.WrapErrParameterInvalidMsg("empty search request")
	}

	metricTypeInPlan := plan.GetMetricType()
	if len(metricType) != 0 && metricType != metricTypeInPlan {
		plan.delete()
		return nil, merr.WrapErrParameterInvalid(metricTypeInPlan, metricType, "metric type not match")
	}

	var fieldID C.int64_t
	status := C.GetFieldID(plan.cSearchPlan, &fieldID)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		plan.delete()
		return nil, merr.Wrap(err, "get fieldID from plan failed")
	}

	group, err := plan.parsePlaceholderGroup(placeholderGrp)
	if err != nil {
		plan.delete()
		return nil, err
	}

	cl := req.GetReq().GetConsistencyLevel()

	return &SearchRequest{
		plan:                  plan,
		cPlaceholderGroup:     group,
		msgID:                 req.GetReq().GetBase().GetMsgID(),
		searchFieldID:         int64(fieldID),
		mvccTimestamp:         req.GetReq().GetMvccTimestamp(),
		consistencyLevel:      cl,
		collectionTTL:         req.GetReq().GetCollectionTtlTimestamps(),
		entityTTLPhysicalTime: req.GetReq().GetEntityTtlPhysicalTime(),
		filterOnly:            req.GetFilterOnly(),
		enableExprCache:       req.GetEnableExprCache(),
		scorers:               &parsedScorers{},
	}, nil
}

func (plan *SearchPlan) parsePlaceholderGroup(blob []byte) (C.CPlaceholderGroup, error) {
	var group C.CPlaceholderGroup
	status := C.ParsePlaceholderGroup(plan.cSearchPlan, unsafe.Pointer(&blob[0]), C.int64_t(len(blob)), &group)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return nil, merr.Wrap(err, "parser searchRequest failed")
	}
	return group, nil
}

// WithPlaceholderGroup borrows the immutable plan and request metadata for
// one scan. The callback may use the private placeholders until it returns.
func (req *SearchRequest) WithPlaceholderGroup(blob []byte, visit func(*SearchRequest) error) error {
	group, err := req.PreparePlaceholders(blob)
	if err != nil {
		return err
	}
	defer group.Release()
	return group.Visit(visit)
}

// PreparedPlaceholders owns only the parsed vectors. The plan remains
// borrowed from the original request, which must outlive every Visit.
type PreparedPlaceholders struct{ scan SearchRequest }

func (req *SearchRequest) PreparePlaceholders(blob []byte) (*PreparedPlaceholders, error) {
	if len(blob) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("empty search vector placeholder")
	}
	group, err := req.plan.parsePlaceholderGroup(blob)
	if err != nil {
		return nil, err
	}
	scan := *req
	scan.cPlaceholderGroup = group
	return &PreparedPlaceholders{scan: scan}, nil
}

// Visit gives each concurrent segment its own request metadata. As in
// searchSegmentsAttempt, the plan and const PlaceholderGroup are borrowed.
// The callback must neither delete nor retain the request.
func (p *PreparedPlaceholders) Visit(visit func(*SearchRequest) error) error {
	scan := p.scan
	return visit(&scan)
}

func (p *PreparedPlaceholders) Release() {
	deletePlaceholderGroup(unsafe.Pointer(p.scan.cPlaceholderGroup))
}

func (req *SearchRequest) GetNumOfQuery() int64 {
	numQueries := C.GetNumOfQueries(req.cPlaceholderGroup)
	return int64(numQueries)
}

func (req *SearchRequest) MVCC() typeutil.Timestamp {
	return req.mvccTimestamp
}

func (req *SearchRequest) Plan() *SearchPlan {
	return req.plan
}

func (req *SearchRequest) PlaceholderGroup() unsafe.Pointer {
	return unsafe.Pointer(req.cPlaceholderGroup)
}

func (req *SearchRequest) SearchFieldID() int64 {
	return req.searchFieldID
}

func (req *SearchRequest) FilterOnly() bool {
	return req.filterOnly
}

func (req *SearchRequest) EnableExprCache() bool {
	return req.enableExprCache
}

// FeatureBits returns the execution feature bits of the request's plan.
func (req *SearchRequest) FeatureBits() uint64 {
	if req == nil || req.plan == nil {
		return 0
	}
	return req.plan.FeatureBits()
}

func (req *SearchRequest) Delete() {
	if req.scorers != nil {
		req.scorers.release()
	}
	if req.plan != nil {
		req.plan.delete()
	}
	deletePlaceholderGroup(unsafe.Pointer(req.cPlaceholderGroup))
}

// RetrievePlan is a wrapper of the underlying C-structure C.CRetrievePlan
type RetrievePlan struct {
	cRetrievePlan         C.CRetrievePlan
	Timestamp             typeutil.Timestamp
	msgID                 int64 // only used to debug.
	maxLimitSize          int64
	ignoreNonPk           bool
	candidateMode         bool
	returnDistance        bool
	consistencyLevel      commonpb.ConsistencyLevel
	collectionTTL         typeutil.Timestamp
	entityTTLPhysicalTime typeutil.Timestamp
}

func NewRetrievePlan(col *CCollection,
	expr []byte,
	timestamp typeutil.Timestamp,
	msgID int64,
	consistencylevel commonpb.ConsistencyLevel,
	collectionTTL typeutil.Timestamp,
	entityTTLPhysicalTime typeutil.Timestamp,
) (*RetrievePlan, error) {
	if col.rawPointer() == nil {
		return nil, merr.WrapErrServiceInternalMsg("collection is released")
	}
	var cPlan C.CRetrievePlan
	status := C.CreateRetrievePlanByExpr(col.rawPointer(), unsafe.Pointer(&expr[0]), (C.int64_t)(len(expr)), &cPlan)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return nil, merr.Wrap(err, "Create retrieve plan by expr failed")
	}
	maxLimitSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	return &RetrievePlan{
		cRetrievePlan:         cPlan,
		Timestamp:             timestamp,
		msgID:                 msgID,
		maxLimitSize:          maxLimitSize,
		consistencyLevel:      consistencylevel,
		collectionTTL:         collectionTTL,
		entityTTLPhysicalTime: entityTTLPhysicalTime,
	}, nil
}

// EnableCandidateMode prepares a candidate read before segment fan-out.
// Candidate offsets remain complete; Grep limits text scanning separately.
// The caller supplies the execution budget. The Query limit and projection
// remain unchanged, including for subsequent explicit reads by offsets.
func (plan *RetrievePlan) EnableCandidateMode() error {
	status := C.SetRetrievePlanMode(plan.cRetrievePlan, C.RetrieveModeCandidates)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return merr.Wrap(err, "enable candidate retrieve mode")
	}
	plan.ignoreNonPk = true
	plan.candidateMode = true
	return nil
}

// IsCandidateMode reports whether Retrieve exports QueryScan offsets only.
func (plan *RetrievePlan) IsCandidateMode() bool {
	return plan.candidateMode
}

func (plan *RetrievePlan) ShouldIgnoreNonPk() bool {
	return bool(C.ShouldIgnoreNonPk(plan.cRetrievePlan))
}

func (plan *RetrievePlan) SetIgnoreNonPk(ignore bool) {
	plan.ignoreNonPk = ignore || plan.candidateMode
}

func (plan *RetrievePlan) SetTakeForOutputAllowed(allowed bool) {
	C.SetRetrievePlanTakeForOutputAllowed(plan.cRetrievePlan, C.bool(allowed))
}

func (plan *RetrievePlan) IsIgnoreNonPk() bool {
	return plan.ignoreNonPk
}

// SetReturnDistance records whether the query requests a calc_distance column.
// It lets the segments layer decide the transport (protobuf vs Arrow) without
// re-unmarshalling the serialized expr plan. Set by the QueryNode once, from
// the already-parsed planpb.PlanNode.
func (plan *RetrievePlan) SetReturnDistance(returnDistance bool) {
	plan.returnDistance = returnDistance
}

// GetReturnDistance reports whether the query requests a calc_distance column.
func (plan *RetrievePlan) GetReturnDistance() bool {
	return plan.returnDistance
}

// FeatureBits returns the execution feature bits the plan recorded across
// every segment it ran on, or 0 when the plan does not collect them.
func (plan *RetrievePlan) FeatureBits() uint64 {
	return uint64(C.GetRetrievePlanFeatureBits(plan.cRetrievePlan))
}

func (plan *RetrievePlan) MsgID() int64 {
	return plan.msgID
}

func (plan *RetrievePlan) Delete() {
	C.DeleteRetrievePlan(plan.cRetrievePlan)
}
