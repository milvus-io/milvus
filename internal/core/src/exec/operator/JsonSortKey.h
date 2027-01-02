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

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

#include "common/Json.h"

namespace milvus::exec {

// Sort keys of JSON scalars, for ORDER BY on a JSON path.
//
// A path can hold a different type in every row, and an integer next to a
// float, so no Milvus scalar type can carry the values without losing order or
// precision. Each scalar is encoded into a string whose bytewise order is the
// sort order. Segcore, QueryNode and Proxy then compare it as an ordinary
// VARCHAR key. Two equal values always produce the same bytes.
//
//   false, true   "b0", "b1"
//   number        "n" + sign + exponent + digits, see AppendJsonNumberSortKey
//   string        "s" + the decoded UTF-8 text
//
// Hence bool < number < string. The keys are valid UTF-8 because protobuf
// carries them as strings. The encoding crosses the wire between nodes of
// different versions, so changing it needs a new plan capability.

// Appends the key of a JSON number token. The key is built from the decimal
// text, not from a double: adjacent integers beyond 2^53 or 2^64 stay distinct,
// and 1, 1.0 and 10e-1 are equal. Throws DataFormatBroken if the token is not a
// JSON number.
//
//   sign      '0' negative, '1' zero, '2' positive. Zero ends here.
//   exponent  E of 0.d1d2d3... * 10^E with d1 != 0, as 8 hex digits of
//             E + 2^31.
//   digits    d1d2d3... without trailing zeros.
//
// For a negative number the exponent and the digits are complemented and '~'
// is appended, so that a larger magnitude sorts first.
//
// Returns false and leaves the key unchanged if E is not an int32, which means
// a magnitude outside [1e-2147483649, 1e2147483647). Such a number has no key,
// and the caller must not treat it as equal to another one.
[[nodiscard]] bool
AppendJsonNumberSortKey(std::string_view token, std::string& key);

// Reads the sort keys of several paths from JSON documents. Each document is
// parsed once, however many paths are read from it.
class JsonSortKeyReader {
 public:
    // pointers are RFC 6901 JSON pointers. They must not be empty.
    explicit JsonSortKeyReader(std::vector<std::string> pointers);

    size_t
    size() const {
        return pointers_.size();
    }

    // Calls emit(i, key) for each path i that holds a scalar in the document.
    // A path is NULL, and not emitted, if it is missing or holds a JSON null,
    // an object or an array: none of these is a scalar to sort by, and one such
    // row must not fail a query over schemaless data. Invalid JSON that is met
    // while reading a path throws, because dropping it would hide corrupted
    // data. simdjson parses lazily, so the rest of the document is unchecked.
    // A number without a sort key throws InvalidParameter: any other result
    // would put its row at a wrong position.
    template <typename Emit>
    void
    Read(std::string_view json, Emit&& emit) {
        if (json.empty()) {
            return;
        }
        Parse(json);
        for (size_t i = 0; i < pointers_.size(); ++i) {
            std::string key;
            if (Extract(i, key)) {
                emit(i, std::move(key));
            }
        }
    }

 private:
    void
    Parse(std::string_view json);

    bool
    Extract(size_t index, std::string& key);

    const std::vector<std::string> pointers_;
    // Reused for every document. simdjson needs readable padding behind the
    // text, which protobuf strings do not guarantee.
    std::string padded_;
    simdjson::ondemand::parser parser_;
    simdjson::ondemand::document document_;
};

}  // namespace milvus::exec
