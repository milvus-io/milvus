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

#include <optional>
#include <vector>

#include "common/Types.h"

namespace milvus::index {

class IOrderedRowReader {
 public:
    virtual ~IOrderedRowReader() = default;

    // All visible rows up to limit, in key order. nullopt means abandon the
    // optimization and select from the original mask, never from a prefix.
    virtual std::optional<std::vector<int64_t>>
    TryTopRows(const TargetBitmapView& excluded,
               bool ascending,
               size_t limit) const = 0;
};

}  // namespace milvus::index
