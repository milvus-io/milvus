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

#include <cstdint>
#include <string>
#include <tuple>

#include "common/Types.h"

namespace milvus {

// Why a candidate index was not usable for one leaf (or why evaluation
// bypassed storage scan). Gate rejection reasons are ordered by gate
// specificity so later-gate declines compare higher directly. Kept independent
// of legacy exec::Expr so V1, V2, and ExplainRecorder share it.
enum class DeclineReason : uint8_t {
    None = 0,
    // Nothing to choose from: the field carries no index entry on this segment.
    NoIndexOnField,
    // Pre-selection / bypass states (never compared across candidates).
    Cached,
    SchemaNotNullable,
    ConstantFolded,
    FlatJsonRequired,
    // Candidate gate rejection reasons, ordered strictly by gate specificity so
    // later-gate declines compare higher directly:
    // The index covers a different JSON path than the leaf asks for.
    JsonPathNotCovered,
    // The index cannot serve this kind of predicate at all (family capability).
    CapabilityMismatch,
    // The index serves predicates of another value type.
    ValueTypeMismatch,
    // The index returns a superset and the leaf cannot refine it.
    CandidatesNeedRefine,
    // The index refused this literal (for example NGRAM shorter than min_gram).
    LiteralNotSupported,
    // Reached past metadata gates and failed post-pin runtime validation.
    IndexUnusable,
};

inline const char*
ToString(DeclineReason reason) {
    switch (reason) {
        case DeclineReason::NoIndexOnField:
            return "no_index_on_field";
        case DeclineReason::JsonPathNotCovered:
            return "json_path_not_covered";
        case DeclineReason::CapabilityMismatch:
            return "capability_mismatch";
        case DeclineReason::ValueTypeMismatch:
            return "value_type_mismatch";
        case DeclineReason::CandidatesNeedRefine:
            return "candidate_needs_refine";
        case DeclineReason::LiteralNotSupported:
            return "literal_not_supported";
        case DeclineReason::FlatJsonRequired:
            return "flat_json_required";
        case DeclineReason::IndexUnusable:
            return "index_unusable";
        case DeclineReason::Cached:
            return "cached";
        case DeclineReason::SchemaNotNullable:
            return "schema_not_nullable";
        case DeclineReason::ConstantFolded:
            return "constant_folded";
        case DeclineReason::None:
        default:
            return "none";
    }
}

struct IndexDecision {
    FieldId field_id{0};
    bool used_index{false};
    int64_t index_id{0};
    std::string family;
    bool nested{false};
    std::string path;
    DeclineReason decline_reason{DeclineReason::None};

    bool
    SameGroup(const IndexDecision& other) const {
        return std::tie(field_id,
                        used_index,
                        index_id,
                        nested,
                        family,
                        path,
                        decline_reason) == std::tie(other.field_id,
                                                    other.used_index,
                                                    other.index_id,
                                                    other.nested,
                                                    other.family,
                                                    other.path,
                                                    other.decline_reason);
    }
};

// Per-hint outcome on a single segment, ordered from least to most specific so
// multiple clauses targeting the same column fold via std::max.
enum class HintOutcome : uint8_t {
    None = 0,
    Skipped,
    Cached,
    SchemaNotNullable,
    ConstantFolded,
    JsonPathNotCovered,
    CapabilityMismatch,
    ValueTypeMismatch,
    IndexUnusable,
    LiteralNotSupported,
    Superseded,
    Used,
};

inline HintOutcome
HintOutcomeFromDecline(DeclineReason reason) noexcept {
    switch (reason) {
        case DeclineReason::Cached:
            return HintOutcome::Cached;
        case DeclineReason::SchemaNotNullable:
            return HintOutcome::SchemaNotNullable;
        case DeclineReason::ConstantFolded:
            return HintOutcome::ConstantFolded;
        case DeclineReason::JsonPathNotCovered:
            return HintOutcome::JsonPathNotCovered;
        case DeclineReason::CapabilityMismatch:
            return HintOutcome::CapabilityMismatch;
        case DeclineReason::ValueTypeMismatch:
            return HintOutcome::ValueTypeMismatch;
        case DeclineReason::IndexUnusable:
        case DeclineReason::CandidatesNeedRefine:
        case DeclineReason::FlatJsonRequired:
            return HintOutcome::IndexUnusable;
        case DeclineReason::LiteralNotSupported:
            return HintOutcome::LiteralNotSupported;
        case DeclineReason::NoIndexOnField:
        case DeclineReason::None:
            return HintOutcome::None;
    }
    return HintOutcome::None;
}

}  // namespace milvus
