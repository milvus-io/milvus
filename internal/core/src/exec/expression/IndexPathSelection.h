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

#pragma once

#include <algorithm>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "common/QueryInfo.h"
#include "common/Types_fwd.h"
#include "exec/expression/IndexDeclineReason.h"
#include "index/Families.h"
#include "index/contracts/query/INgramReader.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/ISpatialReader.h"
#include "segcore/indexing/FieldIndexCapability.h"

// Metadata-only execution-path selection. Choose an entry whose capabilities
// satisfy the expression without pinning payloads, casting reader objects, or
// probing support by exception. Native operator enums are mapped by expression
// construction at the plan boundary.
//
// Prefer a usable index; otherwise scan the raw or shredded column. This does
// not compare cold-index fetch cost with an already-resident column scan.
// TODO: add such cost modeling separately if needed. Metadata-only literal/type
// constraints live in ExprIndexRequirement; reader-specific guards are queried
// on the chosen reader interface after metadata selection.

namespace milvus::exec {

// Execution path for expression evaluation. Determines how the expression
// result bitmap is produced.
//
// MOVED HERE FROM `exec/expression/Expr.h:54` so that the enum and the function
// that decides it live together, and so that nothing on the decision path needs
// to include the expression kernels.
enum class ExprExecPath {
    RawData,      // brute-force scan of the raw column
    ScalarIndex,  // a selected index reader interface
    PkIndex,      // segment_->pk_range / search_ids
    TextIndex,    // the text-match interface
    // Shredded JSON column scan, not an index lookup. Kept distinct while execution
    // uses JsonKeyStats directly. TODO: fold this into RawData when typed JSON
    // sub-columns use the ordinary column-access interface.
    JsonStats,
    Constant,  // result known without reading a column or an index
};

// Query interface required by this expression, from index/contracts/.
enum class RequiredReader {
    Predicate,     // IScalarPredicateReader<T>: In / NotIn / Range
    PatternMatch,  // IPatternMatchReader or INgramReader: LIKE / regex family
    TextMatch,     // ITextMatchReader
    Spatial,       // ISpatialReader   — candidate family, caps.exact == false
    Null,  // INullReader      — checked after family-capability selection
    ValueLookup,  // IScalarValueReader<T>
    JsonPath,     // IJsonIndexReader
};

// Everything the decision needs from the EXPRESSION side. All of it is known at
// plan time; none of it requires touching an index object.
struct ExprIndexRequirement {
    FieldId field_id;
    RequiredReader reader{RequiredReader::Predicate};

    // The value type the predicate is expressed in. For an element-level ARRAY
    // expression this is the element type, not `DataType::ARRAY`.
    DataType value_type{DataType::NONE};

    // JSON Pointer encodes the document root as an empty string, so path
    // emptiness cannot distinguish a root-path JSON predicate from a
    // non-JSON field.
    bool is_json_field{false};

    // Empty unless the expression addresses a JSON path. The path selects among
    // capability metadata; inventory identity is `(field, persisted/local id)`.
    std::string json_path;

    // Projected JSON distinguishes a scalar cast from an array-element cast
    // even when both expose the same scalar value type.
    bool json_array_cast{false};

    // Whether execution can refine a candidate superset. If false, an entry with
    // caps.exact == false is unusable and selection must fall back to RawData.
    bool accepts_candidates{true};

    // Ordered comparison (>, >=, <, <=), as opposed to equality / IN / NotIn. Both
    // arrive as RequiredReader::Predicate, but the family priority differs: a range
    // wants SORT (binary search) over BITMAP, while equality wants BITMAP over the
    // rest.
    bool is_range{false};

    // Pattern literals: what the index has to be able to answer. Filled by pattern
    // leaves so selection can apply the same rule the reader would apply after a pin
    // (an NGRAM index refuses a literal shorter than min_gram), keeping the pin a
    // single attempt.
    bool has_pattern{false};
    index::PatternOp pattern_op{index::PatternOp::Match};
    std::string pattern;

    // Whole-array comparison (`arr == [1, 2]` / `arr != [1, 2]`). Exclude
    // bitmap before pinning: ExecArrayEqualForIndex evaluates the whole
    // segment without bitmap_input and verifies candidates via random Take,
    // which underperforms masked sequential scan on low-cardinality columns.
    bool is_whole_array{false};

    // Ordered query-level index hints. Null or empty means rule-based selection.
    const std::vector<IndexHintOption>* index_hints{nullptr};

    // The upstream operator already handed down candidate offsets
    // (`has_offset_input_`). Some paths are unavailable then — e.g. today's
    // `CanUseNgramIndex()` (exec/expression/UnaryExpr.cpp:2346) refuses.
    bool has_offset_input{false};

    // Element-level predicates (e.g., MATCH_ANY on StructArray sub-fields)
    // require an element-domain index (`caps.nested == true`). Legacy
    // row-domain indexes must not be selected and must fall back to RawData.
    bool require_nested{false};

    // Consider only indexes of this family (index/Families.h); empty means any.
    // For expressions whose cost depends on how the index looks values up.
    std::string_view family;
};

struct HintRejectRecord {
    int64_t index_id{0};
    DeclineReason reason{DeclineReason::None};
};

// Return value of GetIndexRequirement(): either a valid metadata requirement
// or the specific DeclineReason explaining why index selection is bypassed.
struct IndexRequirementResult {
    std::optional<ExprIndexRequirement> req;
    DeclineReason decline_reason{DeclineReason::CapabilityMismatch};

    IndexRequirementResult() = default;

    IndexRequirementResult(ExprIndexRequirement r)
        : req(std::move(r)), decline_reason(DeclineReason::None) {
    }

    static IndexRequirementResult
    Declined(DeclineReason reason) noexcept {
        IndexRequirementResult out;
        out.decline_reason = reason;
        return out;
    }

    bool
    has_value() const noexcept {
        return req.has_value();
    }

    const ExprIndexRequirement&
    operator*() const noexcept {
        return *req;
    }

    ExprIndexRequirement&
    operator*() noexcept {
        return *req;
    }

    const ExprIndexRequirement*
    operator->() const noexcept {
        return &*req;
    }

    ExprIndexRequirement*
    operator->() noexcept {
        return &*req;
    }
};

struct ExecPathDecision {
    ExprExecPath path{ExprExecPath::RawData};

    // Most specific gate rejection across candidates on this field (for explain).
    DeclineReason fallback_reason{DeclineReason::None};
    // Per-hint decline reasons recorded for loaded hinted candidates on this
    // target (empty when no hint targets this field/path).
    std::vector<HintRejectRecord> hint_rejects;
    // All eligible inventory entries ordered best-first (preserving lowest
    // IndexIdentity on ties). Callers with post-pin runtime guards walk this
    // list once without re-running metadata selection.
    std::vector<segcore::IndexKey> candidates;
};

struct IndexAccess {
    HintTarget target;
    bool consumed_hint{false};
    std::vector<HintRejectRecord> hint_rejects;

    DeclineReason
    ReasonForHint(int64_t index_id) const noexcept {
        for (const auto& rec : hint_rejects) {
            if (rec.index_id == index_id && rec.reason != DeclineReason::None) {
                return rec.reason;
            }
        }
        return DeclineReason::CapabilityMismatch;
    }
};

inline HintTarget
HintTargetFromRegistration(const segcore::IndexRegistration& reg) {
    const bool is_json =
        reg.json_cast_type.data_type() != JsonCastType::DataType::UNKNOWN;
    return HintTarget{
        .field_id = reg.key.field_id,
        .is_json = is_json,
        .json_path = is_json ? reg.json_path : std::string{},
    };
}

inline bool
HasHintForField(const std::vector<IndexHintOption>* index_hints,
                FieldId field_id) {
    if (index_hints == nullptr || index_hints->empty()) {
        return false;
    }
    return std::any_of(index_hints->begin(),
                       index_hints->end(),
                       [&](const IndexHintOption& hint) {
                           return hint.field_id == field_id.get();
                       });
}

inline bool
HasHintForField(const ExprIndexRequirement& req) {
    if (req.reader == RequiredReader::TextMatch ||
        req.reader == RequiredReader::ValueLookup) {
        return false;
    }
    return HasHintForField(req.index_hints, req.field_id);
}

inline int
HintRank(const ExprIndexRequirement& req,
         const segcore::IndexCapabilityEntry& entry) {
    if (req.index_hints == nullptr || entry.key.field_id != req.field_id) {
        return -1;
    }
    const bool path_matches = req.is_json_field
                                  ? entry.json_path == req.json_path
                                  : entry.json_path.empty();
    if (!path_matches) {
        return -1;
    }
    for (size_t i = 0; i < req.index_hints->size(); ++i) {
        const auto& hint = (*req.index_hints)[i];
        if (hint.field_id == entry.key.field_id.get() &&
            entry.key.identity ==
                segcore::IndexIdentity::PreBuiltIndex(hint.index_id)) {
            return static_cast<int>(i);
        }
    }
    return -1;
}

// Pure function of requirements and metadata: no pin, cast, or exception probe.
// TODO: consolidate the base and subclass path-selection logic in Expr,
// UnaryExpr, TermExpr, BinaryRangeExpr, NullExpr, ExistsExpr, JsonContainsExpr,
// GIS expressions, BloomFilterExpr, and RoaringFilterExpr. Family support is a
// caps read; expression literal/type checks populate ExprIndexRequirement.
// Runtime literal-dependent guards still belong on the selected reader.
namespace index_path_detail {

inline DataType
NormalizeJsonValueType(DataType type) {
    if (type == DataType::INT8 || type == DataType::INT16 ||
        type == DataType::INT32 || type == DataType::INT64 ||
        type == DataType::FLOAT || type == DataType::DOUBLE) {
        return DataType::DOUBLE;
    }
    if (type == DataType::STRING || type == DataType::TEXT) {
        return DataType::VARCHAR;
    }
    return type;
}

inline bool
InvertedSupportsPatternOp(index::PatternOp op) {
    return op == index::PatternOp::Match || op == index::PatternOp::PrefixMatch;
}

inline bool
SupportsWholeArrayPredicate(std::string_view family,
                            const index::ReaderCaps& caps) {
    return caps.predicate && family != index::families::kBitmap;
}

inline bool
SupportsPatternOp(std::string_view family,
                  const index::ReaderCaps& caps,
                  std::optional<index::PatternOp> op) {
    if (caps.ngram_candidates) {
        return true;
    }
    if (!caps.pattern_match) {
        return false;
    }
    if (op.has_value() && family == index::families::kInverted &&
        !InvertedSupportsPatternOp(*op)) {
        return false;
    }
    return true;
}

inline bool
PatternOpNeedsCandidateRefine(std::string_view family,
                              const index::ReaderCaps& caps,
                              std::optional<index::PatternOp> op) {
    if (caps.ngram_candidates) {
        return true;
    }
    return op.has_value() && family == index::families::kFmIndex &&
           (*op == index::PatternOp::Match ||
            *op == index::PatternOp::RegexMatch);
}

// Single-phase exact pattern lookups worth promoting into the indexed tier
// ahead of unindexed scalar predicates during conjunction reordering.
inline bool
SupportsFastExactPatternLookup(std::string_view family,
                               const index::ReaderCaps& caps,
                               index::PatternOp op) {
    if (!SupportsPatternOp(family, caps, op) ||
        PatternOpNeedsCandidateRefine(family, caps, op)) {
        return false;
    }
    if (op == index::PatternOp::PrefixMatch) {
        return true;
    }
    return (op == index::PatternOp::InnerMatch ||
            op == index::PatternOp::PostfixMatch) &&
           family == index::families::kFmIndex;
}

inline bool
ReaderMatches(const ExprIndexRequirement& req,
              const segcore::IndexCapabilityEntry& entry) {
    const auto& caps = entry.caps;
    if (req.is_whole_array &&
        !SupportsWholeArrayPredicate(entry.family, caps)) {
        return false;
    }
    // Containment and NGRAM need projection validity even under compound NOT;
    // EXISTS uses independent path metadata.
    const bool incompatible =
        req.is_json_field && entry.incompatible_json_projection_validity;
    switch (req.reader) {
        case RequiredReader::Predicate:
            return caps.predicate && !(req.json_array_cast && incompatible);
        case RequiredReader::PatternMatch:
            if (caps.ngram_candidates && incompatible) {
                return false;
            }
            return SupportsPatternOp(
                entry.family,
                caps,
                req.has_pattern
                    ? std::optional<index::PatternOp>(req.pattern_op)
                    : std::nullopt);
        case RequiredReader::TextMatch:
            return caps.text_match;
        case RequiredReader::Spatial:
            return caps.spatial;
        case RequiredReader::Null:
            return caps.nested == req.require_nested &&
                   (caps.predicate || caps.pattern_match ||
                    caps.ngram_candidates || caps.spatial || caps.json_paths);
        case RequiredReader::ValueLookup:
            return caps.value_lookup && caps.cheap_value_lookup;
        case RequiredReader::JsonPath:
            return caps.json_paths;
    }
    return false;
}

inline bool
PathMatches(const ExprIndexRequirement& req,
            const segcore::IndexCapabilityEntry& entry) {
    if (!req.is_json_field) {
        return entry.json_path.empty() && entry.json_cast_type.data_type() ==
                                              JsonCastType::DataType::UNKNOWN;
    }
    return entry.json_path == req.json_path;
}

// AdaptIndexType builds a TIMESTAMPTZ index over its INT64 storage, so the
// registered value type of such an index is either type. Scalar requirements
// compare storage types.
inline DataType
ScalarIndexStorageType(DataType type) {
    return type == DataType::TIMESTAMPTZ ? DataType::INT64 : type;
}

inline bool
ValueTypeMatches(const ExprIndexRequirement& req,
                 const segcore::IndexCapabilityEntry& entry) {
    if (req.value_type == DataType::NONE) {
        return true;
    }
    const bool matches =
        req.is_json_field
            ? entry.value_type == NormalizeJsonValueType(req.value_type)
            : ScalarIndexStorageType(entry.value_type) ==
                  ScalarIndexStorageType(req.value_type);
    if (!matches) {
        return false;
    }
    if (!req.is_json_field) {
        return true;
    }
    const auto cast_shape = entry.json_cast_type.data_type();
    if (cast_shape == JsonCastType::DataType::UNKNOWN) {
        // Legacy projected JSON metadata may not carry the cast-shape
        // sidecar.  Its ordinary scalar predicate remains usable, but an
        // array-element query must not guess that an unknown cast was ARRAY_*.
        return !req.json_array_cast;
    }
    return (cast_shape == JsonCastType::DataType::ARRAY) == req.json_array_cast;
}

// Whether this index can answer the specific literal of the query. Only families whose
// reader refuses literals need an entry here; the rule is shared with the reader (see
// AcceptsNgramLiteral) so selection and execution cannot drift apart.
inline bool
LiteralSupported(const ExprIndexRequirement& req,
                 const segcore::IndexCapabilityEntry& entry) {
    if (!req.has_pattern || entry.family != index::families::kNgram ||
        entry.params.ngram.min_gram == 0) {
        return true;
    }
    return index::AcceptsNgramLiteral(
        req.pattern, req.pattern_op, entry.params.ngram.min_gram);
}

inline bool
NeedsCandidateRefine(const ExprIndexRequirement& req,
                     std::string_view family,
                     const index::ReaderCaps& caps) {
    if (req.reader == RequiredReader::PatternMatch) {
        return PatternOpNeedsCandidateRefine(
            family,
            caps,
            req.has_pattern ? std::optional<index::PatternOp>(req.pattern_op)
                            : std::nullopt);
    }
    return !caps.exact && (req.reader == RequiredReader::Predicate ||
                           req.reader == RequiredReader::Spatial);
}

inline bool
NeedsCandidateRefine(const ExprIndexRequirement& req,
                     const segcore::IndexCapabilityEntry& entry) {
    return NeedsCandidateRefine(req, entry.family, entry.caps);
}

// Static family preference within one capability class. It only breaks ties
// between entries that satisfy all capability and path gates, so it can never
// make the selector choose a reader for an operator it cannot serve.
// Indexes are compared by the registry family key carried in the metadata, so
// no payload is opened to answer this.
inline int
FamilyPriority(const ExprIndexRequirement& req, const std::string& family) {
    const bool is_bitmap = family == index::families::kBitmap;
    const bool is_inverted = family == index::families::kInverted;
    const bool is_sort = family == index::families::kSort;
    const bool is_bsi = family == index::families::kBsi;
    const bool is_marisa = family == index::families::kMarisa;
    const bool is_fmindex = family == index::families::kFmIndex;
    const bool is_ngram = family == index::families::kNgram;
    const bool is_rtree = family == index::families::kRTree;
    switch (req.reader) {
        case RequiredReader::Predicate:
            if (req.is_range) {
                // Ordered comparison: sort > inverted > bsi > bitmap > marisa
                if (is_sort)
                    return 5;
                if (is_inverted)
                    return 4;
                if (is_bsi)
                    return 3;
                if (is_bitmap)
                    return 2;
                if (is_marisa)
                    return 1;
                return 0;
            }
            // Equality / IN / NotIn / contains:
            // bitmap > inverted > sort > marisa > bsi
            if (is_bitmap)
                return 5;
            if (is_inverted)
                return 4;
            if (is_sort)
                return 3;
            if (is_marisa)
                return 2;
            if (is_bsi)
                return 1;
            return 0;
        case RequiredReader::ValueLookup:
            // Cheap reverse lookup: sort > bitmap (offset_cache) > marisa
            if (is_sort)
                return 3;
            if (is_bitmap)
                return 2;
            if (is_marisa)
                return 1;
            return 0;
        case RequiredReader::PatternMatch:
            if (req.has_pattern &&
                req.pattern_op == index::PatternOp::PrefixMatch) {
                // Prefix match: sort > marisa > inverted > fmindex > bitmap > ngram
                if (is_sort)
                    return 6;
                if (is_marisa)
                    return 5;
                if (is_inverted)
                    return 4;
                if (is_fmindex)
                    return 3;
                if (is_bitmap)
                    return 2;
                if (is_ngram)
                    return 1;
                return 0;
            }
            if (req.has_pattern &&
                (req.pattern_op == index::PatternOp::InnerMatch ||
                 req.pattern_op == index::PatternOp::PostfixMatch)) {
                // Substring / suffix: single-phase exact FMINDEX first
                // (falling through to NGRAM when ShouldUseForOp declines
                // high-hit literals), ahead of dictionary scans.
                if (is_fmindex)
                    return 5;
                if (is_ngram)
                    return 4;
                if (is_sort)
                    return 3;
                if (is_bitmap)
                    return 2;
                if (is_marisa)
                    return 1;
                return 0;
            }
            // General LIKE (Match) / RegexMatch:
            // ngram > fmindex > sort > inverted (Match only) > bitmap > marisa
            if (is_ngram)
                return 6;
            if (is_fmindex)
                return 5;
            if (is_sort)
                return 4;
            if (is_inverted)
                return 3;
            if (is_bitmap)
                return 2;
            if (is_marisa)
                return 1;
            return 0;
        case RequiredReader::Null:
            // Prefer lightweight materialized validity bitmaps; marisa scans
            // 8N-byte str_ids per call.
            if (is_bitmap)
                return 8;
            if (is_sort)
                return 7;
            if (is_bsi)
                return 6;
            if (is_inverted)
                return 5;
            if (is_fmindex)
                return 4;
            if (is_ngram)
                return 3;
            if (is_rtree)
                return 2;
            if (is_marisa)
                return 1;
            return 0;
        case RequiredReader::JsonPath:
            // Typed JSON EXISTS reads JsonPathIndex::exists_ directly; prefer
            // lightweight in-memory readers ahead of Tantivy directories.
            if (is_bitmap)
                return 5;
            if (is_sort)
                return 4;
            if (is_marisa)
                return 3;
            if (is_inverted)
                return 2;
            if (is_ngram)
                return 1;
            return 0;
        case RequiredReader::TextMatch:
            return family == index::families::kText ? 1 : 0;
        case RequiredReader::Spatial:
            return is_rtree ? 1 : 0;
    }
    return 0;
}

using ParamRankTuple = std::tuple<int, int64_t, int64_t>;

// Zero-I/O tie-break among same-family indexes with distinct build parameters.
inline ParamRankTuple
ParamRank(const ExprIndexRequirement& req,
          const segcore::IndexCapabilityEntry& entry) {
    if (entry.family == index::families::kNgram) {
        const bool exact_inner =
            req.has_pattern &&
            index::IsExactNgramLiteral(req.pattern,
                                       req.pattern_op,
                                       entry.params.ngram.min_gram,
                                       entry.params.ngram.max_gram);
        return {exact_inner ? 1 : 0,
                static_cast<int64_t>(entry.params.ngram.max_gram),
                static_cast<int64_t>(entry.params.ngram.min_gram)};
    }
    if (entry.family == index::families::kFmIndex) {
        return {0,
                -entry.params.fmindex.sa_sample_rate,
                -entry.params.fmindex.block_bytes};
    }
    return {0, 0, 0};
}

}  // namespace index_path_detail

inline ExecPathDecision
DetermineExecPath(const ExprIndexRequirement& req,
                  const segcore::FieldIndexCapability& capabilities) {
    const bool has_field_hint = HasHintForField(req);

    using CandidateRank =
        std::tuple<int, int, int, int, index_path_detail::ParamRankTuple>;
    struct RankedCandidate {
        CandidateRank rank;
        segcore::IndexKey key;
    };
    std::vector<RankedCandidate> ranked;
    DeclineReason best_reject = DeclineReason::None;
    std::vector<HintRejectRecord> hint_rejects;
    bool saw_field_entry = false;
    for (const auto& entry : capabilities.entries()) {
        // Internal PK lookup indexes serve only the dedicated PkIndex path and
        // must never participate in general scalar index selection.
        if (entry.key.field_id != req.field_id ||
            entry.pk_index_type != segcore::PkIndexType::UNKNOWN) {
            continue;
        }
        saw_field_entry = true;
        const int hint_rank = has_field_hint ? HintRank(req, entry) : -1;
        const bool needs_refine =
            index_path_detail::NeedsCandidateRefine(req, entry);
        const auto reject = [&](DeclineReason reason) {
            if (reason > best_reject) {
                best_reject = reason;
            }
            if (hint_rank >= 0) {
                if (const auto pre_id = entry.key.identity.pre_built_id();
                    pre_id.has_value()) {
                    hint_rejects.push_back(HintRejectRecord{.index_id = *pre_id,
                                                            .reason = reason});
                }
            }
        };
        if (!req.family.empty() && entry.family != req.family) {
            reject(DeclineReason::CapabilityMismatch);
            continue;
        }
        if (!index_path_detail::PathMatches(req, entry)) {
            reject(DeclineReason::JsonPathNotCovered);
            continue;
        }
        if (req.require_nested && !entry.caps.nested) {
            reject(DeclineReason::CapabilityMismatch);
            continue;
        }
        if (!index_path_detail::ReaderMatches(req, entry)) {
            reject(DeclineReason::CapabilityMismatch);
            continue;
        }
        if (needs_refine && !req.accepts_candidates) {
            reject(DeclineReason::CandidatesNeedRefine);
            continue;
        }
        if (req.has_offset_input &&
            req.reader == RequiredReader::PatternMatch &&
            entry.caps.ngram_candidates) {
            reject(DeclineReason::CapabilityMismatch);
            continue;
        }
        if (!index_path_detail::ValueTypeMatches(req, entry)) {
            reject(DeclineReason::ValueTypeMismatch);
            continue;
        }
        if (!index_path_detail::LiteralSupported(req, entry)) {
            reject(DeclineReason::LiteralNotSupported);
            continue;
        }
        // Hint priority precedes rule-based preference; remaining ties are
        // broken by exactness, family priority, same-family parameter rank,
        // and ascending IndexIdentity via std::stable_sort.
        const int exact_rank =
            (req.reader != RequiredReader::PatternMatch && !needs_refine) ? 1
                                                                          : 0;
        const CandidateRank rank{
            hint_rank >= 0 ? 1 : 0,
            hint_rank >= 0 ? -hint_rank : 0,
            exact_rank,
            index_path_detail::FamilyPriority(req, entry.family),
            index_path_detail::ParamRank(req, entry),
        };
        ranked.push_back(RankedCandidate{.rank = rank, .key = entry.key});
    }
    if (ranked.empty()) {
        const DeclineReason reason =
            !saw_field_entry ? DeclineReason::NoIndexOnField : best_reject;
        // One line per expression node per segment, at DEBUG: the FeatureBit
        // accounting already counts the fallback, this only explains it.
        LOG_DEBUG("scalar index fallback, fieldID:{}, reader:{}, reason:{}",
                  req.field_id.get(),
                  static_cast<int>(req.reader),
                  DeclineReasonName(reason));
        return {
            .path = ExprExecPath::RawData,
            .fallback_reason = reason,
            .hint_rejects = std::move(hint_rejects),
        };
    }

    std::stable_sort(
        ranked.begin(),
        ranked.end(),
        [](const RankedCandidate& lhs, const RankedCandidate& rhs) {
            return lhs.rank > rhs.rank;
        });
    std::vector<segcore::IndexKey> candidates;
    candidates.reserve(ranked.size());
    for (auto& item : ranked) {
        candidates.push_back(std::move(item.key));
    }
    return {
        .path = req.reader == RequiredReader::TextMatch
                    ? ExprExecPath::TextIndex
                    : ExprExecPath::ScalarIndex,
        .fallback_reason = best_reject,
        .hint_rejects = std::move(hint_rejects),
        .candidates = std::move(candidates),
    };
}

// Per-call eligibility cannot live in ReaderCaps. Ngram min-length checks and
// FM count-first cost guards depend on the concrete literal, so ask the chosen
// selected query interface after metadata-only selection. A false answer requests
// a fallback; it is not an unsupported-operation exception.

}  // namespace milvus::exec
