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

#include <cstddef>
#include <cstdint>
#include <limits>

#include "common/EasyAssert.h"
#include "common/Types.h"

namespace milvus::indexbuilder {

// StructElementOffsets uses int32 coordinates and Tantivy reserves INT32_MAX.
// Count logical slots, including nulls, across all batches of one segment.
class StructElementCount {
 public:
    void
    Add(size_t slots) {
        constexpr size_t limit = std::numeric_limits<int32_t>::max() - 1;
        if (slots > limit - count_) {
            ThrowInfo(
                Unsupported,
                "nested scalar index supports at most {} elements, got {} + {}",
                limit,
                count_,
                slots);
        }
        count_ += slots;
    }

 private:
    size_t count_{0};
};

inline void
ValidateStructScalarRows(FieldId field_id,
                         bool field_missing,
                         int64_t decoded_rows,
                         int64_t expected_rows) {
    if (field_missing && decoded_rows == 0 && expected_rows > 0) {
        ThrowInfo(DataIsEmpty,
                  "struct sub-field {} is absent from the segment",
                  field_id.get());
    }
    if (decoded_rows != expected_rows) {
        ThrowInfo(DataFormatBroken,
                  "struct sub-field {} decoded {} of {} segment rows",
                  field_id.get(),
                  decoded_rows,
                  expected_rows);
    }
}

}  // namespace milvus::indexbuilder
