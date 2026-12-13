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
#include "grep/GrepResult.h"

#include <charconv>
#include <limits>
#include <string>
#include <type_traits>

#include <nlohmann/json.hpp>

#include "grep/Grep.h"

namespace milvus::grep {

namespace {

void
AppendNumber(std::string& out, uint64_t value) {
    char digits[std::numeric_limits<uint64_t>::digits10 + 1];
    const auto end = std::to_chars(digits, digits + sizeof(digits), value).ptr;
    out.append(digits, end);
}

}  // namespace

std::string
GrepDetailsView::Serialize(const CheckGrepJsonSize& check_size) const {
    std::string document = "{\"items\":[";
    std::string item;
    constexpr uint64_t suffix_size = 2;  // ]}
    check_size(document.size() + suffix_size);
    for (size_t j = 0; j < result.LineCount(text_index); ++j) {
        item.clear();
        const auto count = result.SpanCount(text_index, j);
        const auto append_offsets = [&](uint64_t Span::*endpoint) {
            item += '[';
            for (size_t k = 0; k < count; ++k) {
                const auto offset = result.GetSpan(text_index, j, k).*endpoint;
                AssertInfo(offset <= static_cast<uint64_t>(
                                         std::numeric_limits<int64_t>::max()),
                           "grep span boundary exceeds Int64");
                if (k != 0) {
                    item += ',';
                }
                AppendNumber(item, offset);
            }
            item += ']';
        };

        // Keep the field order and string escaping of nlohmann::json::dump().
        item += R"({"absolute_offset":)";
        AppendNumber(item, result.LineStartOffset(text_index, j));
        item += R"(,"ends":)";
        append_offsets(&Span::end);
        item += R"(,"line_number":)";
        AppendNumber(item, result.LineNumber(text_index, j));
        item += R"(,"starts":)";
        append_offsets(&Span::start);
        item += R"(,"text":)";
        item +=
            nlohmann::json(std::string(result.Content(text_index, j))).dump();
        item += result.IsMatch(text_index, j) ? R"(,"type":"match"})"
                                              : R"(,"type":"context"})";
        check_size(document.size() + (j != 0) + item.size() + suffix_size);
        if (j != 0) {
            document += ",";
        }
        document += item;
    }
    document += "]}";
    return document;
}

nlohmann::json
GrepCount::ToJson() const {
    return {{"count", count}};
}

nlohmann::json
GrepExists::ToJson() const {
    return nlohmann::json::object();
}

std::string
GrepResult::Serialize(const CheckGrepJsonSize& check_size) const {
    return std::visit(
        [&](const auto& value) -> std::string {
            if constexpr (std::is_same_v<std::decay_t<decltype(value)>,
                                         GrepDetailsView>) {
                return value.Serialize(check_size);
            } else {
                auto encoded = value.ToJson().dump();
                check_size(encoded.size());
                return encoded;
            }
        },
        payload);
}

}  // namespace milvus::grep
