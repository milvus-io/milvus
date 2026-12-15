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

// Null rows have no element coordinates. Both FieldData<ArrayValue> and
// FieldData<Array> store rows densely by logical row offset.
template <typename Visit>
void
VisitArrayRows(const std::vector<FieldDataPtr>& batches, Visit visit) {
    for (const auto& batch : batches) {
        AssertInfo(
            batch != nullptr && batch->get_data_type() == DataType::ARRAY,
            "ARRAY index batch has incompatible field data");
        const auto rows = batch->Length();
        const uint8_t* valid_data =
            batch->IsNullable()
                ? static_cast<const uint8_t*>(batch->ValidData())
                : nullptr;
        AssertInfo(!batch->IsNullable() || rows == 0 || valid_data != nullptr,
                   "nullable ARRAY batch has no validity bitmap");
        const bool native =
            dynamic_cast<const FieldData<ArrayValue>*>(batch.get()) != nullptr;
        const auto* native_rows =
            native ? static_cast<const ArrayValue*>(batch->Data()) : nullptr;
        const auto* legacy_rows =
            native ? nullptr : static_cast<const Array*>(batch->Data());
        if (!native) {
            const bool is_legacy_array =
                dynamic_cast<const FieldDataImpl<Array, true>*>(batch.get()) !=
                nullptr;
            AssertInfo(is_legacy_array,
                       "ARRAY batch has unexpected FieldData storage");
        }
        AssertInfo((native ? native_rows != nullptr : legacy_rows != nullptr) ||
                       rows == 0,
                   "ARRAY batch has null data for {} rows",
                   rows);
        for (size_t row = 0; row < rows; ++row) {
            if (valid_data != nullptr &&
                ((valid_data[row >> 3] >> (row & 0x07)) & 1) == 0) {
                continue;
            }
            if (native) {
                const auto& value = native_rows[row];
                if (!value.is_null()) {
                    const auto view = value.View();
                    if (!visit(view, view.size())) {
                        return;
                    }
                }
            } else {
                const auto& array = legacy_rows[row];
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
