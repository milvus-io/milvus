// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
#include "grep/GrepJson.h"

#include "common/Json.h"
#include "common/JsonUtils.h"

namespace milvus::grep {
namespace {
// Full() checks this soft group limit before Append(), so one row can overshoot it.
constexpr size_t kMaxJsonPathGroupBytes = 4 * 1024 * 1024;

bool
IsJsonPathMiss(simdjson::error_code err) {
    return err == simdjson::NO_SUCH_FIELD ||
           err == simdjson::INDEX_OUT_OF_BOUNDS ||
           err == simdjson::INCORRECT_TYPE ||
           err == simdjson::INVALID_JSON_POINTER;
}

}  // namespace

JsonPathProjector::JsonPathProjector(std::string_view pointer) {
    AssertInfo(!pointer.empty() && IsValidJsonPointer(pointer),
               "invalid grep JSON pointer");
    // ondemand compares raw JSON keys. Escape quotes and backslashes once
    // so a lookup cannot match across a key's closing quote.
    pointer_.reserve(pointer.size());
    for (char c : pointer) {
        if (c == '"' || c == '\\')
            pointer_.push_back('\\');
        pointer_.push_back(c);
    }
}

void
JsonPathProjector::Reset() {
    spans_.clear();
    arena_.clear();
    if (arena_.capacity() > kMaxJsonPathGroupBytes)
        std::string{}.swap(arena_);
    if (scratch_.capacity() > kMaxJsonPathGroupBytes)
        std::string{}.swap(scratch_);
}

bool
JsonPathProjector::Full() const {
    return !spans_.empty() && arena_.size() >= kMaxJsonPathGroupBytes;
}

bool
JsonPathProjector::Append(std::string_view json_bytes, bool already_padded) {
    if (json_bytes.empty())
        return false;
    if (!already_padded) {
        scratch_.assign(json_bytes);
        scratch_.resize(json_bytes.size() + simdjson::SIMDJSON_PADDING, 0);
        json_bytes = std::string_view(scratch_.data(), json_bytes.size());
    }
    Json doc(json_bytes.data(), json_bytes.size());
    auto result = doc.at<std::string_view>(pointer_);
    const auto err = result.error();
    if (err != simdjson::SUCCESS) {
        if (IsJsonPathMiss(err))
            return false;
        ThrowInfo(SimdjsonParseErrorToErrorCode(err),
                  "grep JSON read failed: {}",
                  simdjson::error_message(err));
    }
    const std::string_view decoded = result.value_unsafe();
    const auto offset = arena_.size();
    arena_.append(decoded.data(), decoded.size());
    spans_.push_back({offset, decoded.size()});
    return true;
}

void
JsonPathProjector::Finish(std::vector<std::string_view>& texts) const {
    for (const auto& span : spans_)
        texts.emplace_back(arena_.data() + span.offset, span.length);
}

}  // namespace milvus::grep
