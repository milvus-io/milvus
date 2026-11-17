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

package dql

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/explain"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	maxIndexHintCount      = 64
	maxIndexHintNameLength = 256
)

type parsedIndexHint struct {
	names     []string
	strict    bool
	hasHint   bool
	hasStrict bool
}

type resolvedHintItem struct {
	name     string
	fieldID  int64
	indexID  int64
	jsonPath string
	isJSON   bool
}

type collectionIndexes struct {
	ByName map[string]*indexpb.IndexInfo
	ByID   map[int64]*indexpb.IndexInfo
}

type hintResolver struct {
	schema                     *schemapb.CollectionSchema
	fetched                    bool
	colIndexes                 *collectionIndexes
	fetchErr                   error
	outerInheritedCols         []planparserv2.ReferencedColumn
	anySubInheritedStrictOuter bool
	strictItems                map[int64]resolvedHintItem
	explainHints               []explain.HintSpec
}

var indexLookupGroup conc.Singleflight[*collectionIndexes]

func dedupHintNames(names []string) []string {
	if len(names) <= 1 {
		return names
	}
	seen := make(map[string]struct{}, len(names))
	out := make([]string, 0, len(names))
	for _, name := range names {
		if _, dup := seen[name]; !dup {
			seen[name] = struct{}{}
			out = append(out, name)
		}
	}
	return out
}

func parseHintNamesJSON(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if !strings.HasPrefix(trimmed, "[") {
		return nil, merr.WrapErrParameterInvalidMsg(
			"%s must be a JSON array of strings", IndexHintsKey)
	}
	var items []any
	if err := json.Unmarshal([]byte(trimmed), &items); err != nil {
		return nil, merr.WrapErrParameterInvalidErr(
			err, "invalid %s JSON array", IndexHintsKey)
	}
	if len(items) > maxIndexHintCount {
		return nil, merr.WrapErrParameterInvalidMsg(
			"%s contains %d entries, exceeding maximum allowed count %d",
			IndexHintsKey, len(items), maxIndexHintCount)
	}
	var names []string
	for _, item := range items {
		str, ok := item.(string)
		if !ok {
			return nil, merr.WrapErrParameterInvalidMsg(
				"%s elements must be strings", IndexHintsKey)
		}
		if str = strings.TrimSpace(str); str != "" {
			if len(str) > maxIndexHintNameLength {
				return nil, merr.WrapErrParameterInvalidMsg(
					"%s element length %d exceeds maximum allowed length %d",
					IndexHintsKey, len(str), maxIndexHintNameLength)
			}
			if names == nil {
				names = make([]string, 0, len(items))
			}
			names = append(names, str)
		}
	}
	return dedupHintNames(names), nil
}

func parseStrictBoolString(raw string) (bool, error) {
	s := strings.TrimSpace(raw)
	if strings.EqualFold(s, "false") {
		return false, nil
	}
	if strings.EqualFold(s, "true") {
		return true, nil
	}
	return false, merr.WrapErrParameterInvalidMsg(
		"invalid %s %q: expected boolean true or false", IndexHintStrictKey, raw)
}

func parseIndexHintParams(params []*commonpb.KeyValuePair) (parsedIndexHint, error) {
	var out parsedIndexHint

	if rawParams, err := funcutil.GetAttrByKeyFromRepeatedKV(ParamsKey, params); err == nil && rawParams != "" {
		if strings.Contains(rawParams, IndexHintsKey) || strings.Contains(rawParams, IndexHintStrictKey) {
			var nested map[string]json.RawMessage
			if json.Unmarshal([]byte(rawParams), &nested) == nil {
				_, hasNestedHints := nested[IndexHintsKey]
				_, hasNestedStrict := nested[IndexHintStrictKey]
				if hasNestedHints || hasNestedStrict {
					return parsedIndexHint{}, merr.WrapErrParameterInvalidMsg(
						"%s cannot contain %s or %s; pass them as top-level parameters",
						ParamsKey, IndexHintsKey, IndexHintStrictKey)
				}
			}
		}
	}

	if topVal, err := funcutil.GetAttrByKeyFromRepeatedKV(IndexHintsKey, params); err == nil {
		names, parseErr := parseHintNamesJSON(topVal)
		if parseErr != nil {
			return parsedIndexHint{}, parseErr
		}
		out.names = names
		out.hasHint = true
	}

	if topStrict, err := funcutil.GetAttrByKeyFromRepeatedKV(IndexHintStrictKey, params); err == nil {
		strict, parseErr := parseStrictBoolString(topStrict)
		if parseErr != nil {
			return parsedIndexHint{}, parseErr
		}
		out.strict = strict
		out.hasStrict = true
	}

	return out, nil
}

// mergeIndexHint combines outer HybridSearch defaults with inner SubSearch
// overrides: inner sub-request settings take precedence when explicitly set.
// An explicit empty sub-request index_hints=[] without an explicit sub-level
// index_hint_strict opts out of an inherited outer strict hint.
func mergeIndexHint(outer, sub parsedIndexHint) ([]string, bool) {
	names := outer.names
	if sub.hasHint {
		names = sub.names
	}
	strict := outer.strict
	if sub.hasStrict {
		strict = sub.strict
	} else if sub.hasHint && len(sub.names) == 0 {
		strict = false
	}
	return names, strict
}

// indexHintNames returns the deduplicated hinted index names in priority order
// and whether strict mode was asked for. An absent or empty hint yields no names.
func indexHintNames(params []*commonpb.KeyValuePair) ([]string, bool, error) {
	parsed, err := parseIndexHintParams(params)
	if err != nil {
		return nil, false, err
	}
	return parsed.names, parsed.strict, nil
}

var errIndexHintLookupTimeout = errors.New("index hint lookup exceeded proxy.metaCacheFillTimeout")

func classifyIndexHintLookupError(rpcCtx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if context.Cause(rpcCtx) == errIndexHintLookupTimeout &&
		(errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded) {
		return merr.WrapErrServiceUnavailableErr(err, "%s", errIndexHintLookupTimeout)
	}
	if status.Code(err) == codes.Unavailable {
		return merr.WrapErrServiceUnavailableErr(err, "mixCoord ListIndexes unavailable")
	}
	return err
}

func fetchCollectionIndexes(
	ctx context.Context,
	mixCoord types.MixCoordClient,
	collectionID int64,
) (*collectionIndexes, error) {
	resp, err := mixCoord.ListIndexes(ctx, &indexpb.ListIndexesRequest{
		CollectionID: collectionID,
	})
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, merr.WrapErrServiceInternalMsg("mixCoord ListIndexes returned nil response for collection %d", collectionID)
	}
	if err = merr.Error(resp.GetStatus()); err != nil {
		return nil, err
	}
	infos := resp.GetIndexInfos()
	byName := make(map[string]*indexpb.IndexInfo, len(infos))
	byID := make(map[int64]*indexpb.IndexInfo, len(infos))
	for _, info := range infos {
		if info == nil {
			continue
		}
		if name := info.GetIndexName(); name != "" {
			byName[name] = info
		}
		if id := info.GetIndexID(); id != 0 {
			byID[id] = info
		}
	}
	return &collectionIndexes{
		ByName: byName,
		ByID:   byID,
	}, nil
}

// resolveCollectionIndexes queries mixCoord.ListIndexes directly (without caching),
// coalescing concurrent in-flight lookups for the same collection via singleflight
// under an isolated RPC context so one caller's cancellation or short deadline
// does not poison concurrent followers.
func resolveCollectionIndexes(
	ctx context.Context,
	node taskmodel.TaskNode,
	collectionID int64,
) (*collectionIndexes, error) {
	if node == nil || node.MixCoord() == nil {
		return nil, merr.WrapErrServiceInternalMsg("mixCoord client is unavailable")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mixCoord := node.MixCoord()
	key := fmt.Sprintf("%p:%d", mixCoord, collectionID)
	ch := indexLookupGroup.DoChan(key, func() (*collectionIndexes, error) {
		rpcCtx := trace.ContextWithSpan(context.Background(), trace.SpanFromContext(ctx))
		rpcCtx, cancel := context.WithTimeoutCause(
			rpcCtx,
			paramtable.Get().ProxyCfg.MetaCacheFillTimeout.GetAsDuration(time.Second),
			errIndexHintLookupTimeout,
		)
		defer cancel()
		col, err := fetchCollectionIndexes(rpcCtx, mixCoord, collectionID)
		if err != nil {
			return nil, classifyIndexHintLookupError(rpcCtx, err)
		}
		return col, nil
	})
	select {
	case res := <-ch:
		return res.Val, res.Err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func newHintResolver(schema *schemapb.CollectionSchema) *hintResolver {
	return &hintResolver{schema: schema}
}

func (r *hintResolver) resolveItems(
	ctx context.Context,
	node taskmodel.TaskNode,
	collectionID int64,
	names []string,
	strict bool,
) ([]resolvedHintItem, []explain.HintSpec, error) {
	if len(names) == 0 {
		return nil, nil, nil
	}
	if !r.fetched {
		r.colIndexes, r.fetchErr = resolveCollectionIndexes(ctx, node, collectionID)
		r.fetched = true
	}
	if r.fetchErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, nil, ctxErr
		}
		if strict {
			return nil, nil, merr.Wrapf(r.fetchErr, "failed to resolve %s", IndexHintsKey)
		}
		mlog.RatedWarn(ctx, 10, "index hints ignored: cannot resolve index names",
			mlog.FieldCollectionID(collectionID),
			mlog.String("hint", IndexHintsKey),
			mlog.Err(r.fetchErr))
		specs := make([]explain.HintSpec, len(names))
		for i, name := range names {
			specs[i] = explain.HintSpec{
				IndexName:     name,
				IgnoredReason: "lookup_failed",
			}
		}
		return nil, specs, nil
	}

	byName := r.colIndexes.ByName
	items := make([]resolvedHintItem, 0, len(names))
	specs := make([]explain.HintSpec, 0, len(names))
	for _, name := range names {
		info, ok := byName[name]
		if !ok {
			if strict {
				return nil, nil, merr.WrapErrParameterInvalidMsg("%s names unknown index %q", IndexHintsKey, name)
			}
			mlog.RatedWarn(ctx, 10, "index hint ignored: unknown index name",
				mlog.FieldCollectionID(collectionID),
				mlog.String("index_name", name))
			specs = append(specs, explain.HintSpec{
				IndexName:     name,
				IgnoredReason: "unknown_index",
			})
			continue
		}
		field := typeutil.GetField(r.schema, info.GetFieldID())
		if field != nil && typeutil.IsVectorType(field.GetDataType()) {
			if strict {
				return nil, nil, merr.WrapErrParameterInvalidMsg("%s names vector index %q; only scalar indexes are supported", IndexHintsKey, name)
			}
			mlog.RatedWarn(ctx, 10, "index hint ignored: vector index is not supported",
				mlog.FieldCollectionID(collectionID),
				mlog.String("index_name", name))
			specs = append(specs, explain.HintSpec{
				IndexName:     name,
				IgnoredReason: "vector_index",
			})
			continue
		}
		if visible, _ := common.IsIndexVisible(info.GetIndexParams()...); !visible {
			if strict {
				return nil, nil, merr.WrapErrParameterInvalidMsg("%s names invisible index %q", IndexHintsKey, name)
			}
			mlog.RatedWarn(ctx, 10, "index hint ignored: index is not visible",
				mlog.FieldCollectionID(collectionID),
				mlog.String("index_name", name))
			specs = append(specs, explain.HintSpec{
				IndexName:     name,
				IgnoredReason: "invisible_index",
			})
			continue
		}
		isJSON := field != nil && field.GetDataType() == schemapb.DataType_JSON
		var jsonPath string
		if isJSON {
			if indexparams.IsJSONFlatIndex(schemapb.DataType_JSON, info.GetIndexParams()) {
				if strict {
					return nil, nil, merr.WrapErrParameterInvalidMsg("%s names unsupported flat JSON index %q", IndexHintsKey, name)
				}
				mlog.RatedWarn(ctx, 10, "index hint ignored: flat JSON index is not supported",
					mlog.FieldCollectionID(collectionID),
					mlog.String("index_name", name))
				specs = append(specs, explain.HintSpec{
					IndexName:     name,
					IgnoredReason: "unsupported_index",
				})
				continue
			}
			jsonPath, _ = funcutil.GetAttrByKeyFromRepeatedKV(common.JSONPathKey, info.GetIndexParams())
		}
		items = append(items, resolvedHintItem{
			name:     name,
			fieldID:  info.GetFieldID(),
			indexID:  info.GetIndexID(),
			jsonPath: jsonPath,
			isJSON:   isJSON,
		})
		specs = append(specs, explain.HintSpec{
			IndexName: name,
			IndexID:   info.GetIndexID(),
		})
	}
	return items, specs, nil
}

func hintMatchesAnyReferencedColumn(item resolvedHintItem, cols []planparserv2.ReferencedColumn) bool {
	for _, col := range cols {
		if hintMatchesReferencedColumn(item, col) {
			return true
		}
	}
	return false
}

func (r *hintResolver) apply(
	ctx context.Context,
	node taskmodel.TaskNode,
	collectionID int64,
	plan *planpb.PlanNode,
	names []string,
	strict bool,
	checkReferenced bool,
) error {
	r.explainHints = nil
	if len(names) == 0 || plan == nil {
		return nil
	}
	items, specs, err := r.resolveItems(ctx, node, collectionID, names, strict)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		r.explainHints = specs
		return nil
	}
	cols := planparserv2.CollectPlanFilterColumns(plan)
	if strict {
		if checkReferenced {
			if err := checkStrictHintTargetsReferenced(items, cols); err != nil {
				return err
			}
		}
		if r.strictItems == nil {
			r.strictItems = make(map[int64]resolvedHintItem, len(items))
		}
		for _, item := range items {
			r.strictItems[item.indexID] = item
		}
	}
	byID := make(map[int64]resolvedHintItem, len(items))
	for _, item := range items {
		byID[item.indexID] = item
	}
	for i := range specs {
		if specs[i].IgnoredReason != "" {
			continue
		}
		if item, ok := byID[specs[i].IndexID]; ok && !hintMatchesAnyReferencedColumn(item, cols) {
			specs[i].IgnoredReason = "unreferenced"
		}
	}
	r.explainHints = specs

	hints := make([]*planpb.IndexHint, len(items))
	for i, item := range items {
		hints[i] = &planpb.IndexHint{
			FieldId: item.fieldID,
			IndexId: item.indexID,
		}
	}
	if plan.GetPlanOptions() == nil {
		plan.PlanOptions = &planpb.PlanOption{}
	}
	plan.PlanOptions.IndexHints = hints
	plan.PlanOptions.IndexHintStrict = strict
	return nil
}

func (r *hintResolver) applyHybridSubSearch(
	ctx context.Context,
	node taskmodel.TaskNode,
	collectionID int64,
	plan *planpb.PlanNode,
	outer parsedIndexHint,
	sub parsedIndexHint,
	isIterativeFilter bool,
) error {
	r.explainHints = nil
	hintNames, hintStrict := mergeIndexHint(outer, sub)
	if hintStrict && len(hintNames) == 0 {
		return merr.WrapErrParameterInvalidMsg("%s=true requires non-empty %s", IndexHintStrictKey, IndexHintsKey)
	}
	if len(hintNames) > 0 && isIterativeFilter {
		return merr.WrapErrParameterInvalidMsg("index_hints cannot be combined with iterative_filter hint")
	}
	// Sub-request hints must be referenced in that sub-request's own filter;
	// outer HybridSearch hints are checked across all inheriting strict sub-requests.
	if err := r.apply(ctx, node, collectionID, plan, hintNames, hintStrict, sub.hasHint); err != nil {
		return err
	}
	if !sub.hasHint && len(outer.names) > 0 && hintStrict {
		r.anySubInheritedStrictOuter = true
		r.outerInheritedCols = append(r.outerInheritedCols, planparserv2.CollectPlanFilterColumns(plan)...)
	}
	return nil
}

func (r *hintResolver) validateHybridOuterInherited(
	ctx context.Context,
	node taskmodel.TaskNode,
	collectionID int64,
	outer parsedIndexHint,
) error {
	if outer.hasHint && len(outer.names) == 0 && outer.strict {
		return merr.WrapErrParameterInvalidMsg("%s=true requires non-empty %s", IndexHintStrictKey, IndexHintsKey)
	}
	if !r.anySubInheritedStrictOuter {
		if len(outer.names) > 0 {
			// Validate outer index names even when every sub-request overrides
			// the outer hint so typos in strict outer hints are still caught.
			if _, _, err := r.resolveItems(ctx, node, collectionID, outer.names, outer.strict); err != nil {
				return err
			}
		}
		return nil
	}
	outerResolvedHints, _, err := r.resolveItems(ctx, node, collectionID, outer.names, true)
	if err != nil {
		return err
	}
	return checkStrictHintTargetsReferenced(outerResolvedHints, r.outerInheritedCols)
}

func hintMatchesReferencedColumn(item resolvedHintItem, col planparserv2.ReferencedColumn) bool {
	if item.fieldID != col.FieldID {
		return false
	}
	if !item.isJSON {
		return true
	}
	return item.jsonPath == col.JSONPath
}

func checkStrictHintTargetsReferenced(items []resolvedHintItem, cols []planparserv2.ReferencedColumn) error {
	for _, item := range items {
		matched := false
		for _, col := range cols {
			if hintMatchesReferencedColumn(item, col) {
				matched = true
				break
			}
		}
		if !matched {
			return merr.WrapErrParameterInvalidMsg(
				"%s index %q (strict mode) targets a field or JSON path not referenced in filter expression",
				IndexHintsKey, item.name)
		}
	}
	return nil
}

// applyIndexHint resolves the hinted index names to (field, index) entries and
// attaches them to the plan, preserving the user's priority order.
func applyIndexHint(
	ctx context.Context,
	node taskmodel.TaskNode,
	collectionID int64,
	schema *schemapb.CollectionSchema,
	plan *planpb.PlanNode,
	params []*commonpb.KeyValuePair,
) error {
	_, err := applyQueryIndexHint(ctx, node, collectionID, schema, plan, params)
	return err
}

func applyQueryIndexHint(
	ctx context.Context,
	node taskmodel.TaskNode,
	collectionID int64,
	schema *schemapb.CollectionSchema,
	plan *planpb.PlanNode,
	params []*commonpb.KeyValuePair,
) (*hintResolver, error) {
	names, strict, err := indexHintNames(params)
	if err != nil {
		return nil, err
	}
	if strict && len(names) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("%s=true requires non-empty %s", IndexHintStrictKey, IndexHintsKey)
	}
	if len(names) == 0 || plan == nil {
		return nil, nil
	}
	r := newHintResolver(schema)
	if err := r.apply(ctx, node, collectionID, plan, names, strict, true); err != nil {
		return nil, err
	}
	return r, nil
}

func applySearchIndexHint(
	ctx context.Context,
	node taskmodel.TaskNode,
	collectionID int64,
	schema *schemapb.CollectionSchema,
	plan *planpb.PlanNode,
	params []*commonpb.KeyValuePair,
	isIterativeFilter bool,
) (*hintResolver, error) {
	names, strict, err := indexHintNames(params)
	if err != nil {
		return nil, err
	}
	if strict && len(names) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("%s=true requires non-empty %s", IndexHintStrictKey, IndexHintsKey)
	}
	if len(names) > 0 && isIterativeFilter {
		return nil, merr.WrapErrParameterInvalidMsg("index_hints cannot be combined with iterative_filter hint")
	}
	if len(names) == 0 || plan == nil {
		return nil, nil
	}
	r := newHintResolver(schema)
	if err := r.apply(ctx, node, collectionID, plan, names, strict, true); err != nil {
		return nil, err
	}
	return r, nil
}

const (
	segcoreStrictHintErrPrefix = "index_hints cannot be satisfied on field "
	segcoreStrictModeMarker    = ", strict mode): "
	segcoreSegmentMarker       = ", segment "
)

func parseSegcoreStrictHintFailure(msg string) (fieldID int64, jsonPath string, indexID int64, rawReason string, ok bool) {
	start := strings.Index(msg, segcoreStrictHintErrPrefix)
	if start < 0 {
		return 0, "", 0, "", false
	}
	rest := msg[start+len(segcoreStrictHintErrPrefix):]
	strictPos := strings.Index(rest, segcoreStrictModeMarker)
	if strictPos < 0 {
		return 0, "", 0, "", false
	}
	head := rest[:strictPos]
	tail := rest[strictPos+len(segcoreStrictModeMarker):]

	sp := strings.IndexByte(head, ' ')
	if sp <= 0 {
		return 0, "", 0, "", false
	}
	var err error
	fieldID, err = strconv.ParseInt(head[:sp], 10, 64)
	if err != nil {
		return 0, "", 0, "", false
	}
	mid := head[sp:]

	var idPart string
	switch {
	case strings.HasPrefix(mid, " path '"):
		afterPathPrefix := mid[len(" path '"):]
		idxPos := strings.LastIndex(afterPathPrefix, "' (index ")
		if idxPos < 0 {
			return 0, "", 0, "", false
		}
		jsonPath = afterPathPrefix[:idxPos]
		idPart = afterPathPrefix[idxPos+len("' (index "):]
	case strings.HasPrefix(mid, " (index "):
		idPart = mid[len(" (index "):]
	default:
		return 0, "", 0, "", false
	}

	segPos := strings.Index(idPart, segcoreSegmentMarker)
	if segPos <= 0 {
		return 0, "", 0, "", false
	}
	indexID, err = strconv.ParseInt(idPart[:segPos], 10, 64)
	if err != nil {
		return 0, "", 0, "", false
	}
	if _, err = strconv.ParseInt(idPart[segPos+len(segcoreSegmentMarker):], 10, 64); err != nil {
		return 0, "", 0, "", false
	}

	if nl := strings.IndexAny(tail, "\r\n"); nl >= 0 {
		tail = tail[:nl]
	}
	if arrow := strings.Index(tail, "->"); arrow >= 0 {
		tail = tail[:arrow]
	}
	if colon := strings.IndexByte(tail, ':'); colon >= 0 {
		tail = tail[:colon]
	}
	rawReason = strings.TrimSpace(tail)
	return fieldID, jsonPath, indexID, rawReason, true
}

func normalizeStrictHintReason(raw string) string {
	switch raw {
	case "capability_mismatch", "expression requires raw data scan":
		return "unsupported_op"
	case "literal_not_supported":
		return "unsupported_literal"
	case "value_type_mismatch":
		return "type_mismatch"
	case "json_path_not_covered":
		return "path_uncovered"
	case "index_unusable", "candidate_needs_refine", "flat_json_required":
		return "unusable"
	case "no_index_on_field":
		return "no_index"
	default:
		if raw == "" {
			return "unknown"
		}
		return raw
	}
}

func decodeJSONPointerTokens(ptr string) []string {
	if len(ptr) == 0 || ptr[0] != '/' {
		return nil
	}
	parts := strings.Split(ptr[1:], "/")
	for i, p := range parts {
		parts[i] = typeutil.UnescapeJSONPointerToken(p)
	}
	return parts
}

func formatStrictHintTarget(schema *schemapb.CollectionSchema, fieldID int64, jsonPath string) string {
	field := typeutil.GetField(schema, fieldID)
	if field != nil && field.GetIsDynamic() {
		tokens := decodeJSONPointerTokens(jsonPath)
		switch len(tokens) {
		case 0:
			return "dynamic field"
		case 1:
			return fmt.Sprintf("field %q", tokens[0])
		default:
			return fmt.Sprintf("field %q path %q", tokens[0], typeutil.EncodeJSONPointer(tokens[1:]))
		}
	}
	fieldName := "unknown"
	if field != nil && field.GetName() != "" {
		fieldName = field.GetName()
	}
	if jsonPath != "" {
		return fmt.Sprintf("field %q path %q", fieldName, jsonPath)
	}
	return fmt.Sprintf("field %q", fieldName)
}

// translateStrictHintError rewrites Segcore strict-hint failures (which carry
// internal field_id, index_id, and segment_id) into a client-facing
// ErrParameterInvalid message naming the user's index and field/path with
// normalized short decline reasons.
func translateStrictHintError(
	err error,
	schema *schemapb.CollectionSchema,
	strictItems map[int64]resolvedHintItem,
) (error, bool) {
	if err == nil || len(strictItems) == 0 {
		return err, false
	}
	fieldID, jsonPath, indexID, rawReason, ok := parseSegcoreStrictHintFailure(err.Error())
	if !ok {
		return err, false
	}
	indexName := strconv.FormatInt(indexID, 10)
	if item, found := strictItems[indexID]; found {
		if item.name != "" {
			indexName = item.name
		}
		fieldID = item.fieldID
		if item.isJSON && item.jsonPath != "" {
			jsonPath = item.jsonPath
		}
	}
	targetDesc := formatStrictHintTarget(schema, fieldID, jsonPath)
	return merr.WrapErrParameterInvalidMsg(
		"%s index %q on %s cannot be satisfied (strict mode): %s",
		IndexHintsKey,
		indexName,
		targetDesc,
		normalizeStrictHintReason(rawReason),
	), true
}
