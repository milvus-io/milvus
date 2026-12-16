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

package meta

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// PK-ready policy values for dataCoord.segmentPKReadyPolicy (design §5.3).
// auto is the default and resolves pk_indexed-preferred (decision 2026-12-03);
// the other values are explicit collection-level policies.
const (
	pkReadyPolicyAuto      = "auto"
	pkReadyPolicySorted    = "sorted"
	pkReadyPolicyPkIndexed = "pk_indexed"
	pkReadyPolicyEither    = "either"
	pkReadyPolicyNone      = "none"
)

// segmentReadiness is the shared write-time readiness predicate for segment
// change staging (design §5.3). It is prepared once per collection to cache the
// schema-derived index / sort / stats / schema requirements, then evaluates a
// candidate member against the same sources of truth the async pipeline uses:
//
//   - data: the segment has rows and is Flushed/Flushing with a footprint (binlogs or a
//     V3 manifest);
//   - index: every target index on the collection is Finished for the segment,
//     unless the collection has no index requirement or the small sorted-leaf
//     exemption applies;
//   - sort: the segment satisfies the collection's PK-ready policy
//     (dataCoord.segmentPKReadyPolicy: sorted / pk_indexed / either / none)
//     when the gate applies and the collection is not external;
//   - stats: text / JSON-key stats have been written back (the same needDo*
//     artifact checks also used by statsInspector, without scheduling gates);
//   - schema: the segment's SchemaVersion is not behind the collection's.
//
// A segment is "ready" when every term passes. Ready never reads IsInvisible:
// staged members stay IsInvisible=true through STAGED→READY (the flip happens
// at publish), so visibility must not gate readiness. The predicate is safe for
// concurrent evaluation: indexMeta guards itself, and the prepared schema
// fields are immutable.
type segmentReadiness struct {
	collectionID int64
	collection   *CollectionInfo

	// Index term.
	HasIndex       bool
	TargetFieldIDs []int64

	// Sort term: how a segment earns PK-lookup readiness. The collection-level
	// policy (design §5.3) is resolved once from dataCoord.segmentPKReadyPolicy
	// (auto resolves pk_indexed-preferred via EnableSortCompaction);
	// RequireSorted is the gate boolean — none removes the gate entirely, every
	// other policy gates on when the collection is not external.
	RequireSorted bool
	pkPolicy      string

	// PK lookup term. pkFieldID is the collection's primary field ID, used to
	// address the system PK lookup index row (negative IndexID -(pkFieldID)) in
	// segment index meta (design §System PK index identity). Zero when the
	// collection has no primary field; the catalog query then never matches.
	pkFieldID int64

	// Stats term.
	RequireTextStats     bool
	textStatsFieldIDs    []int64
	RequireJSONKeyStats  bool
	jsonKeyStatsFieldIDs []int64

	// Schema term.
	SchemaVersion int32

	// Shared source of truth for the index term.
	indexMeta            SegmentIndexCatalog
	minRowsToEnableIndex int64
}

// prepareReadiness builds the per-collection readiness predicate. It returns
// nil when the collection is unknown or schema-less; callers (the
// groupInspector and the legacy read-time compatibility path) must treat a nil
// predicate as "no group staged for this collection" and keep the group-less
// visibility rules.
func (m *Meta) PrepareReadiness(collection *CollectionInfo) *segmentReadiness {
	if collection == nil || collection.Schema == nil {
		return nil
	}
	policy := resolvePKReadyPolicy()
	r := &segmentReadiness{
		collectionID:         collection.ID,
		collection:           collection,
		indexMeta:            m.IndexCatalog,
		SchemaVersion:        collection.Schema.GetVersion(),
		RequireSorted:        policy != pkReadyPolicyNone && !collection.IsExternal(),
		pkPolicy:             policy,
		minRowsToEnableIndex: Params.DataCoordCfg.MinSegmentNumRowsToEnableIndex.GetAsInt64(),
	}

	vectorFields := typeutil.GetVectorFieldSchemas(collection.Schema)
	vectorFieldIDs := make([]UniqueID, 0, len(vectorFields))
	for _, field := range vectorFields {
		vectorFieldIDs = append(vectorFieldIDs, field.GetFieldID())
	}
	jsonEnabled := IsJSONKeyStatsEnabledForCollection(collection.Schema)
	// Include match-enabled VarChar fields and JSON key stats in readiness.
	// Unfrozen no-raw-data collections build both TextIndexJob and
	// JsonKeyIndexJob during the mutable build phase and wait for them at
	// Freeze; frozen collections never schedule new stats tasks.
	for _, field := range typeutil.GetAllFieldSchemas(collection.Schema) {
		if typeutil.IsTextMatchEnabled(field) {
			r.textStatsFieldIDs = append(r.textStatsFieldIDs, field.GetFieldID())
		}
		if jsonEnabled && typeutil.IsJSONType(field.GetDataType()) {
			r.jsonKeyStatsFieldIDs = append(r.jsonKeyStatsFieldIDs, field.GetFieldID())
		}
	}
	r.RequireTextStats = len(r.textStatsFieldIDs) > 0
	r.RequireJSONKeyStats = len(r.jsonKeyStatsFieldIDs) > 0

	// PK lookup term: resolve the primary field so the pk_indexed branch can
	// address the system PK lookup index row in segment index meta (negative
	// IndexID -(pkFieldID), design §System PK index identity). A collection
	// without a primary field leaves the ID at its zero value, and the catalog
	// query never matches a real row.
	if pkSchema, err := typeutil.GetPrimaryFieldSchema(collection.Schema); err == nil {
		r.pkFieldID = pkSchema.GetFieldID()
	}

	// Index term: all vector fields, struct vector sub-fields included, must be
	// indexed; when DVForceAllIndexReady every scalar-indexed field must be too
	// (the same target set as FilterInIndexedSegments). A pure-scalar
	// collection, with no top-level or sub-field vector, leaves the vector set
	// empty: the term would otherwise be vacuously satisfied, so degrade to
	// "every scalar index on the collection is Finished" (design §5.3, O3).
	if m.IndexCatalog != nil && m.IndexCatalog.HasIndex(collection.ID) {
		r.HasIndex = true
		r.TargetFieldIDs = append(r.TargetFieldIDs, vectorFieldIDs...)
		if len(vectorFieldIDs) == 0 || Params.DataCoordCfg.DVForceAllIndexReady.GetAsBool() {
			// Keep unresolved definitions in this prepared target set. Their
			// classification may become physical after the schema cache warms.
			for _, index := range m.IndexCatalog.GetIndexesForCollection(collection.ID, "") {
				r.TargetFieldIDs = append(r.TargetFieldIDs, index.FieldID)
			}
		}
	}
	return r
}

// Ready reports whether the segment satisfies every readiness term. A nil
// segment is never ready.
func (r *segmentReadiness) Ready(segment *SegmentInfo) bool {
	if segment == nil {
		return false
	}
	return r.DataReady(segment) &&
		r.IndexReady(segment) &&
		r.PKLookupReady(segment) &&
		r.StatsReady(segment) &&
		r.SchemaReady(segment)
}

// Predicate returns the readiness evaluation as a function, the form the
// legacy read-time compatibility path consumes (design §Implementation Notes:
// segmentReadiness.Prepare(collection) -> func(segment) bool).
func (r *segmentReadiness) Predicate() func(*SegmentInfo) bool {
	return r.Ready
}

// dataReady requires a nonempty segment in a flush state with a data footprint.
// It deliberately does NOT require !IsInvisible: staged members are still
// invisible through STAGED→READY and the flip happens at publish.
func (r *segmentReadiness) DataReady(segment *SegmentInfo) bool {
	if !IsFlushState(segment.GetState()) || segment.GetNumOfRows() <= 0 {
		return false
	}
	return len(segment.GetBinlogs()) > 0 || segment.GetManifestPath() != ""
}

// indexReady requires every target index Finished unless the collection has no
// index requirement or the small sorted leaf is exempt. The no-index exemption
// uses the "skipNoIndexCollection=true" semantics (on a no-index collection a
// child may be published as soon as its data is complete), a behavior fix over
// the read-time FilterInIndexedSegments fallback (design §5.3).
func (r *segmentReadiness) IndexReady(segment *SegmentInfo) bool {
	if !r.HasIndex {
		return true
	}
	if r.segmentIndexed(segment) {
		return true
	}
	return r.smallExempt(segment)
}

// segmentIndexed reports whether every target index on the collection is in
// Finished state for this segment.
func (r *segmentReadiness) segmentIndexed(segment *SegmentInfo) bool {
	indexed := r.indexMeta.GetIndexedSegments(r.collectionID, []UniqueID{segment.GetID()}, r.TargetFieldIDs)
	return len(indexed) > 0
}

// smallExempt is the small sorted-leaf exemption: a sorted segment below the
// MinSegmentNumRowsToEnableIndex threshold may serve queries without an index
// (mirrors retrieveQuerySegments, handler.go).
func (r *segmentReadiness) smallExempt(segment *SegmentInfo) bool {
	return segment.GetIsSorted() &&
		segment.GetNumOfRows() < r.minRowsToEnableIndex
}

// resolvePKReadyPolicy returns the effective collection-level PK-ready policy
// from dataCoord.segmentPKReadyPolicy (design §5.3). auto (or an empty value)
// is the pk_indexed-preferred default (decision 2026-12-03): with sort
// compaction enabled it resolves to either — a persisted pk_indexed artifact
// is accepted while legacy sorted segments stay tolerated through the
// migration window (today no artifact exists, so either == sorted
// byte-for-byte for existing deployments); with sort compaction disabled it
// resolves to none, preserving the legacy no-gate behavior verbatim. An
// unknown value degrades to the legacy fallback rather than guess: an operator
// typo never over-permits readiness.
func resolvePKReadyPolicy() string {
	policy := Params.DataCoordCfg.SegmentPKReadyPolicy.GetValue()
	switch policy {
	case pkReadyPolicySorted, pkReadyPolicyPkIndexed, pkReadyPolicyEither, pkReadyPolicyNone:
		return policy
	case pkReadyPolicyAuto, "": // auto: pk_indexed-preferred default
		if EnableSortCompaction() {
			return pkReadyPolicyEither
		}
		return pkReadyPolicyNone
	default: // unknown value -> legacy fallback
		if EnableSortCompaction() {
			return pkReadyPolicySorted
		}
		return pkReadyPolicyNone
	}
}

// PKLookupReady is the policy dispatch over the old SortReady (design §5.3):
// a segment can serve PK queries when the collection's PK-ready policy accepts
// one of the access paths —
//
//   - sorted (data_sorted, the legacy default): physically PK-ordered, the PK
//     column is the access path — the legacy
//     `GetIsSorted() || GetIsSortedByNamespace()` logic, byte-identical for
//     existing collections; a pk_indexed artifact does not exempt;
//   - pk_indexed (STL_SORT): the system PK lookup index is Finished in
//     segment index meta — a `SegmentIndex` row with IndexID = -(pkFieldID),
//     State=Finished (design R1; the negative identity is the discriminator,
//     DataCoord only publishes Finished for a plan whose build_pk_index
//     directive was set, so a Finished row always carries a usable
//     implementation). A missing or unfinished row grants nothing: a bug or
//     legacy metadata must not earn the exemption; a data_sorted segment does
//     not exempt;
//   - either: sorted OR pk_indexed — accepts segments upgraded from the legacy
//     sorted layout while the fleet migrates to the index strategy;
//   - none: no PK-ready gate — every segment is ready (today's behavior when
//     sort compaction is disabled).
//
// When the resolved policy leaves the gate off (none), or the collection is
// external, every segment is ready.
func (r *segmentReadiness) PKLookupReady(segment *SegmentInfo) bool {
	if !r.RequireSorted {
		return true
	}
	// data_sorted is the legacy access path; pk_indexed is served by segment
	// index meta (design R1/R2) — the segment index catalog, not a SegmentInfo
	// mirror, is the authority.
	dataSorted := segment.GetIsSorted() || segment.GetIsSortedByNamespace()
	pkIndexed := r.indexMeta != nil &&
		r.indexMeta.GetPKLookupIndexReady(r.collectionID, segment.GetID(), r.pkFieldID)
	switch r.pkPolicy {
	case pkReadyPolicySorted:
		return dataSorted
	case pkReadyPolicyPkIndexed:
		return pkIndexed
	case pkReadyPolicyEither:
		return dataSorted || pkIndexed
	}
	// resolvePKReadyPolicy never returns none/auto/unknown here (they gate off
	// or degrade to sorted); keep the strictest fallback as a defense in depth.
	return dataSorted
}

// statsReady checks produced artifacts independently of scheduling eligibility.
// An unsorted segment that the stats scheduler skips is still missing stats.
func (r *segmentReadiness) StatsReady(segment *SegmentInfo) bool {
	if !r.RequireTextStats && !r.RequireJSONKeyStats {
		return true
	}
	if r.RequireTextStats {
		if !hasRequiredTextStats(segment, r.textStatsFieldIDs) {
			return false
		}
	}
	if r.RequireJSONKeyStats && !r.jsonKeyStatsConverged(segment) {
		return false
	}
	return true
}

// jsonKeyStatsConverged reports whether the JSON-key stats requirement is
// satisfied for the segment. External collections only build JSON-key stats on
// V3 manifest segments; a non-buildable segment never gets a task (mirroring
// statsInspector's capability gate) and is therefore exempt.
func (r *segmentReadiness) jsonKeyStatsConverged(segment *SegmentInfo) bool {
	if r.collection.IsExternal() && !CanBuildExternalJSONKeyIndex(segment) {
		return true
	}
	return hasRequiredJSONKeyStats(segment, r.jsonKeyStatsFieldIDs)
}

// schemaReady requires the segment to carry the collection's current schema
// version. A staged member behind the collection version can never catch up
// (schema-bump materialization only targets visible segments, design C23), so
// the groupInspector must treat a persistent schema miss as FAILED/ABORTED
// rather than wait; this predicate only reports the miss.
func (r *segmentReadiness) SchemaReady(segment *SegmentInfo) bool {
	return segment.GetSchemaVersion() >= r.SchemaVersion
}

// IsJSONKeyStatsEnabled reports whether global JSON key stats building is
// enabled, independent of a collection's frozen state.
func IsJSONKeyStatsEnabled() bool {
	return Params.CommonCfg.EnabledJSONKeyStats.GetAsBool() && Params.DataCoordCfg.JSONStatsTriggerCount.GetAsInt() != 0
}

// IsJSONKeyStatsEnabledForCollection includes the legacy zero-count kill switch.
func IsJSONKeyStatsEnabledForCollection(schema *schemapb.CollectionSchema) bool {
	return IsJSONKeyStatsEnabled() && !typeutil.IsExternalCollectionNoRawDataFrozen(schema)
}
