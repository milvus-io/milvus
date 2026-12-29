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
#include <string_view>

#include "common/EasyAssert.h"
#include "common/Types_fwd.h"
#include "index/ParamUtils.h"

// Parameter parsing shared by the builder and the loader of the "bsi" family.

namespace milvus::index {

// The value type the build or load parameters name: value_type if present,
// otherwise field_type; nullopt when neither is. Throws DataTypeInvalid when
// the parameters describe something a bit-sliced index does not hold: a type
// other than INT8, INT16, INT32 or INT64, a field_type and a value_type that
// differ, ARRAY elements, or nested input.
inline std::optional<DataType>
ReadBitSlicedIndexValueType(const Config& params) {
    const auto field_type = ReadNullableDataTypeParam(params, "field_type");
    const auto value_type = ReadNullableDataTypeParam(params, "value_type");
    for (const auto type : {field_type, value_type}) {
        if (type.has_value() && *type != DataType::INT8 &&
            *type != DataType::INT16 && *type != DataType::INT32 &&
            *type != DataType::INT64) {
            ThrowInfo(DataTypeInvalid,
                      "bit-sliced index requires an INT8, INT16, INT32 or "
                      "INT64 field, got type {}",
                      static_cast<int>(*type));
        }
    }
    if (field_type.has_value() && value_type.has_value() &&
        *field_type != *value_type) {
        ThrowInfo(DataTypeInvalid,
                  "bit-sliced index field_type {} and value_type {} differ",
                  static_cast<int>(*field_type),
                  static_cast<int>(*value_type));
    }
    for (const auto key : {std::string_view("array_element_type"),
                           std::string_view("element_type")}) {
        const auto type = ReadNullableDataTypeParam(params, key);
        if (type.has_value() && *type != DataType::NONE) {
            ThrowInfo(DataTypeInvalid,
                      "bit-sliced index parameter {} must be NONE, got {}",
                      key,
                      static_cast<int>(*type));
        }
    }
    if (ReadNestedConfigParam(params, "bit-sliced index").value_or(false)) {
        ThrowInfo(DataTypeInvalid,
                  "bit-sliced index does not support nested input");
    }
    return value_type.has_value() ? value_type : field_type;
}

}  // namespace milvus::index
