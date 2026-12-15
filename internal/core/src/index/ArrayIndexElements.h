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

#include <type_traits>
#include <vector>

#include "common/ArrayValue.h"
#include "common/FieldData.h"
#include "index/Utils.h"

namespace milvus::index {

// Null rows have no element coordinates. RawValue maps logical row ids
// to the compact payload of a nullable column.
template <typename Visit>
void
VisitArrayRows(const std::vector<FieldDataPtr>& batches, Visit visit) {
    for (const auto& batch : batches) {
        const bool native =
            dynamic_cast<const FieldData<ArrayValue>*>(batch.get()) != nullptr;
        const auto rows = batch->get_num_rows();
        for (int64_t row = 0; row < rows; ++row) {
            if (!batch->is_valid(row)) {
                continue;
            }
            const auto* raw = batch->RawValue(row);
            if (native) {
                const auto& value = *static_cast<const ArrayValue*>(raw);
                if (!value.is_null()) {
                    const auto view = value.View();
                    if (!visit(view, view.size())) {
                        return;
                    }
                }
            } else {
                const auto& array = *static_cast<const Array*>(raw);
                if (!visit(array, array.length())) {
                    return;
                }
            }
        }
    }
}

inline int64_t
CountNestedElements(const std::vector<FieldDataPtr>& batches) {
    int64_t count = 0;
    VisitArrayRows(batches, [&](const auto&, size_t length) {
        count += length;
        CheckNestedIndexElementCount(count, "scalar index");
        return true;
    });
    return count;
}

// Every logical slot advances the id, even when its value is null.
// The callback borrows the value for this call and returns false to stop.
template <typename T, typename Visit>
void
VisitArrayElements(const std::vector<FieldDataPtr>& batches, Visit visit) {
    int64_t offset = 0;
    VisitArrayRows(batches, [&](const auto& array, size_t length) {
        for (size_t i = 0; i < length; ++i, ++offset) {
            bool valid;
            if constexpr (std::is_same_v<std::decay_t<decltype(array)>,
                                         Array>) {
                valid = array.is_element_valid(i);
            } else {
                valid = array.is_valid(i);
            }
            if (valid) {
                const auto value = array.template get_data_unchecked<T>(i);
                if (!visit(offset, &value)) {
                    return false;
                }
            } else if (!visit(offset, nullptr)) {
                return false;
            }
        }
        return true;
    });
}

}  // namespace milvus::index
