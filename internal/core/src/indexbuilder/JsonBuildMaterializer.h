// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <string_view>

#include "indexbuilder/BuildInputMaterializer.h"
#include "simdjson/dom/element.h"
#include "simdjson/dom/parser.h"
#include "simdjson/padded_string.h"

namespace milvus::indexbuilder {

namespace detail {

// Parse a resolved member JSON slice using a caller-owned padded buffer.
// Throws MemAllocateFailed if padded_member allocation failed or was truncated,
// and maps simdjson parse errors via SimdjsonParseErrorToErrorCode.
simdjson::dom::element
ParseResolvedJsonMember(simdjson::dom::parser& parser,
                        std::string_view raw_member,
                        const simdjson::padded_string& padded_member);

}  // namespace detail

BuildInputMaterializerPtr
MakeJsonBuildMaterializer(DataType value_type,
                          int64_t expected_rows,
                          const index::IndexFamily& family,
                          const index::BuildParams& params);

}  // namespace milvus::indexbuilder
