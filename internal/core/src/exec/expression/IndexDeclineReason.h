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

#include "common/Types.h"

namespace milvus {
class Schema;
}  // namespace milvus

namespace milvus::exec {

struct HintTarget {
    FieldId field_id{0};
    bool is_json{false};
    std::string json_path;

    bool
    operator==(const HintTarget&) const = default;

    std::string
    ToString(const Schema* schema) const;
};

// Why a candidate index was not usable for one leaf. Ordered by gate
// specificity so later-gate declines compare higher directly.
enum class DeclineReason : uint8_t {
    None = 0,
    // Nothing to choose from: the field carries no index entry on this segment.
    NoIndexOnField,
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
DeclineReasonName(DeclineReason reason) noexcept {
    switch (reason) {
        case DeclineReason::NoIndexOnField:
            return "no_index";
        case DeclineReason::JsonPathNotCovered:
            return "path_uncovered";
        case DeclineReason::CapabilityMismatch:
            return "unsupported_op";
        case DeclineReason::ValueTypeMismatch:
            return "type_mismatch";
        case DeclineReason::CandidatesNeedRefine:
        case DeclineReason::IndexUnusable:
            return "unusable";
        case DeclineReason::LiteralNotSupported:
            return "unsupported_literal";
        case DeclineReason::None:
        default:
            return "none";
    }
}

}  // namespace milvus::exec
