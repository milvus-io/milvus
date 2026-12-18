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
#include <cstdint>
#include <string>
#include <vector>
#include <folly/CancellationToken.h>

#include "common/Schema.h"
#include "milvus-storage/column_groups.h"

namespace milvus::segcore {

// Immutable physical provenance in segment row order.
class SourceLocationMap {
 public:
    static SourceLocationMap
    Build(const Schema& schema,
          const milvus_storage::api::ColumnGroups& groups,
          int64_t row_count);

    std::vector<std::string>
    Resolve(const int64_t* offsets,
            int64_t count,
            size_t max_bytes,
            const folly::CancellationToken& cancel_token = {}) const;

    size_t
    MaxLocationBytes() const;

    size_t
    MemoryUsage() const;

    size_t
    FragmentCount() const;

 private:
    struct Fragment {
        int64_t segment_begin;
        int64_t segment_end;
        int64_t file_begin;
        std::string uri;
    };

    SourceLocationMap() = default;

    std::vector<Fragment> fragments_;
    size_t max_location_bytes_ = 0;
    size_t uri_bytes_ = 0;
};

}  // namespace milvus::segcore
