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

#include "pb/index_cgo_msg.pb.h"

namespace milvus::segcore {
struct JsonStatsLoadPlan {
    int64_t metadata_bytes;
    int64_t shredding_bytes;
    int64_t shared_index_bytes;

    static JsonStatsLoadPlan
    Prepare(const proto::indexcgo::LoadJsonKeyIndexInfo& info) {
        const auto total = info.stats_size();
        const auto& sizes = info.sizes();
        const auto meta = sizes.metadata_bytes();
        const auto columns = sizes.shredding_bytes();
        if (meta <= 0 || meta > total || columns < 0 || columns > total - meta ||
            sizes.shared_index_bytes() != total - meta - columns) {
            // Legacy BSON readers used the entire artifact as their size hint.
            return {0, 0, total};
        }
        return {meta, columns, sizes.shared_index_bytes()};
    }
};
}  // namespace milvus::segcore
