// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once
#include <string>
#include <string_view>
#include <vector>

#include "simdjson/dom/element.h"

namespace milvus {

// Validate RFC 6901 JSON Pointer syntax: empty selects the whole document;
// nonempty pointers require a leading '/', no embedded NUL, and only ~0/~1
// escapes (preserving empty-key segments such as "/" and "/a/").
bool
IsValidJsonPointer(std::string_view pointer);

// Parse a JSON Pointer into unescaped path segments
std::vector<std::string>
parse_json_pointer(const std::string& pointer);

// Check if a JSON Pointer path exists
bool
path_exists(const simdjson::dom::element& root,
            const std::vector<std::string>& tokens);

// Check if a JSON Pointer path exists in the result of Json::dom_doc(). A
// valid row whose stored bytes are empty has no document (dom_doc() returns an
// error result instead of throwing), so no path exists in it. Taking the result
// keeps callers from converting it to an element, which would throw.
bool
path_exists(const simdjson::simdjson_result<simdjson::dom::element>& root,
            const std::vector<std::string>& tokens);
}  // namespace milvus