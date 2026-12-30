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

#include <algorithm>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/FieldData.h"
#include "common/Json.h"

namespace milvus {

class FieldDataJsonImpl : public FieldDataImpl<Json, true> {
 public:
    using FieldDataImpl<Json, true>::FillFieldData;

    explicit FieldDataJsonImpl(DataType data_type,
                               bool nullable,
                               int64_t total_num_rows = 0)
        : FieldDataImpl<Json, true>(1, data_type, nullable, total_num_rows) {
    }

    explicit FieldDataJsonImpl(
        DataType data_type,
        bool nullable,
        int64_t total_num_rows,
        const std::optional<DefaultValueType>& default_value)
        : FieldDataImpl<Json, true>(1, data_type, nullable, total_num_rows) {
        AssertInfo(nullable, "default value field data must be nullable");
        if (default_value.has_value()) {
            AssertInfo(default_value->has_bytes_data(),
                       "json type default_value shall be bytes data");
            default_value_buffer_.emplace(default_value->bytes_data());
            const Json default_json(default_value_buffer_->data(),
                                    default_value_buffer_->size());
            std::fill(data_.begin(), data_.end(), default_json);
        } else {
            std::fill(valid_data_.begin(), valid_data_.end(), 0x00);
            null_count_ = total_num_rows;
        }
        length_ = total_num_rows;
    }

    explicit FieldDataJsonImpl(DataType data_type,
                               bool nullable,
                               FixedVector<Json>&& data)
        : FieldDataImpl<Json, true>(1, data_type, nullable, std::move(data)) {
    }

    int64_t
    DataSize() const override {
        int64_t data_size = 0;
        for (size_t offset = 0; offset < length(); ++offset) {
            data_size += data_[offset].data().size();
        }

        return data_size;
    }

    int64_t
    DataSize(ssize_t offset) const override {
        AssertInfo(offset < get_num_rows(),
                   "field data subscript out of range");
        AssertInfo(offset < length(),
                   "subscript position don't has valid value");
        return data_[offset].data().size();
    }

    void
    FillFieldData(const std::shared_ptr<arrow::Array> array) override {
        if (!(array->type()->id() == arrow::Type::type::BINARY)) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "inconsistent data type, expected: {}, got: {}",
                      "BINARY",
                      array->type()->ToString());
        }
        auto json_array = std::dynamic_pointer_cast<arrow::BinaryArray>(array);
        FillFieldData(json_array);
    }

    void
    FillFieldData(const std::shared_ptr<arrow::BinaryArray>& array) override {
        auto n = array->length();
        if (n == 0) {
            return;
        }

        std::lock_guard lck(tell_mutex_);
        if (length_ + n > get_num_rows()) {
            resize_field_data(length_ + n);
        }

        auto i = 0;
        for (const auto& json : *array) {
            if (!json.has_value()) {
                i++;
                continue;
            }
            data_[length_ + i++] = Json(simdjson::padded_string(json.value()));
        }
        AppendArrowValidity(*array);
        length_ += n;
    }

    // only for test
    void
    add_json_data(const std::vector<Json>& json) {
        std::lock_guard lck(tell_mutex_);
        if (length_ + json.size() > get_num_rows()) {
            resize_field_data(length_ + json.size());
        }

        for (size_t i = 0; i < json.size(); ++i) {
            data_[length_ + i] = json[i];
        }
        if (IsNullable()) {
            AppendValidity(nullptr, 0, json.size());
        }
        length_ += json.size();
    }

 private:
    // Constructed before the FieldData is published so default-value fills do
    // not allocate while holding tell_mutex_. All default rows share this
    // immutable buffer for the lifetime of the FieldData.
    std::optional<simdjson::padded_string> default_value_buffer_;
};

template <>
class FieldData<Json> : public FieldDataJsonImpl {
 public:
    static_assert(IsScalar<std::string> || std::is_same_v<std::string, PkType>);
    explicit FieldData(DataType data_type,
                       bool nullable,
                       int64_t buffered_num_rows = 0)
        : FieldDataJsonImpl(data_type, nullable, buffered_num_rows) {
    }

    explicit FieldData(DataType data_type,
                       bool nullable,
                       int64_t num_rows,
                       const std::optional<DefaultValueType>& default_value)
        : FieldDataJsonImpl(data_type, nullable, num_rows, default_value) {
    }

    explicit FieldData(DataType data_type,
                       bool nullable,
                       FixedVector<Json>&& inner_data)
        : FieldDataJsonImpl(data_type, nullable, std::move(inner_data)) {
    }
};

}  // namespace milvus
