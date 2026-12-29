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
#include <utility>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include "common/EasyAssert.h"

namespace milvus {

// A logical JSON access path. StoragePointer is deliberately explicit: converting
// a typed path to a JSON Pointer loses its container constraints.
class JsonPath {
 public:
    using Step = std::variant<std::string, int64_t>;
    using Steps = std::vector<Step>;

    JsonPath() = default;

    // Existing ARRAY and legacy JSON callers retain their token representation.
    JsonPath(const std::vector<std::string>& tokens) : tokens_(tokens) {
        BuildPointer();
    }

    explicit JsonPath(Steps steps) : steps_(std::move(steps)) {
        if (steps_->empty()) {
            ThrowInfo(ErrorCode::ExprInvalid,
                      "typed access_path must not be empty");
        }
        for (const auto& step : *steps_) {
            if (const auto* key = std::get_if<std::string>(&step)) {
                tokens_.push_back(*key);
                // The legacy pointer tokenizer drops trailing empty keys.
                // Noncanonical numeric keys ("01", "+1") are safe because
                // JsonValueProjection/JsonBuildMaterializer also use at_pointer,
                // which enforces RFC 6901 array syntax; path_exists alone does not.
                legacy_index_safe_ &= !key->empty() && !IsArrayToken(*key);
            } else {
                const auto index = std::get<int64_t>(step);
                if (index < 0) {
                    ThrowInfo(ErrorCode::ExprInvalid,
                              "typed array index must be nonnegative");
                }
                tokens_.push_back(std::to_string(index));
                legacy_index_safe_ = false;
            }
        }
        BuildPointer();
    }

    bool
    IsTyped() const {
        return steps_.has_value();
    }
    const Steps&
    TypedSteps() const {
        return steps_.value();
    }
    const std::vector<std::string>&
    Tokens() const {
        return tokens_;
    }
    const std::string&
    StoragePointer() const {
        return pointer_;
    }
    bool
    CanUseLegacyIndex() const {
        return legacy_index_safe_;
    }

    std::string
    Identity() const {
        if (!IsTyped()) {
            return "L" + pointer_;
        }
        std::string out = "T1|";
        for (const auto& step : *steps_) {
            if (const auto* key = std::get_if<std::string>(&step)) {
                out += "K" + std::to_string(key->size()) + ":" + *key + "|";
            } else {
                out += "I" + std::to_string(std::get<int64_t>(step)) + "|";
            }
        }
        return out;
    }

 private:
    static bool
    IsArrayToken(const std::string& key) {
        if (key == "0") {
            return true;
        }
        if (key.empty() || key[0] < '1' || key[0] > '9') {
            return false;
        }
        for (auto c : key) {
            if (c < '0' || c > '9') {
                return false;
            }
        }
        return true;
    }

    void
    BuildPointer() {
        for (const auto& token : tokens_) {
            pointer_ += '/';
            for (auto c : token) {
                if (c == '~') {
                    pointer_ += "~0";
                } else if (c == '/') {
                    pointer_ += "~1";
                } else {
                    pointer_ += c;
                }
            }
        }
    }

    std::vector<std::string> tokens_;
    std::optional<Steps> steps_;
    std::string pointer_;
    bool legacy_index_safe_ = true;
};

}  // namespace milvus
