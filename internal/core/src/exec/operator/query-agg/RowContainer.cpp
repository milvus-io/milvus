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

#include "RowContainer.h"

#include <string.h>
#include <cstdint>
#include <memory>

#include "common/BitUtil.h"
#include "common/Vector.h"
#include "exec/operator/query-agg/Aggregate.h"

namespace milvus {
namespace exec {

namespace {

int32_t
KeyAlignment(DataType type) {
    if (IsStringDataType(type) || type == DataType::ARRAY) {
        return alignof(void*);
    }

    switch (type) {
        case DataType::BOOL:
            return alignof(bool);
        case DataType::INT8:
            return alignof(int8_t);
        case DataType::INT16:
            return alignof(int16_t);
        case DataType::INT32:
            return alignof(int32_t);
        case DataType::INT64:
        case DataType::TIMESTAMPTZ:
            return alignof(int64_t);
        case DataType::FLOAT:
        case DataType::VECTOR_FLOAT:
            return alignof(float);
        case DataType::DOUBLE:
            return alignof(double);
        case DataType::VECTOR_BINARY:
            return alignof(uint8_t);
        case DataType::VECTOR_FLOAT16:
            return alignof(float16);
        case DataType::VECTOR_BFLOAT16:
            return alignof(bfloat16);
        case DataType::VECTOR_INT8:
            return alignof(int8);
        default:
            return 1;
    }
}

}  // namespace

RowContainer::RowContainer(const std::vector<DataType>& keyTypes,
                           const std::vector<Accumulator>& accumulators,
                           const std::vector<DataType>& keyElementTypes)
    : keyTypes_(keyTypes),
      keyElementTypes_(keyElementTypes),
      accumulators_(accumulators) {
    if (keyElementTypes_.empty()) {
        keyElementTypes_.resize(keyTypes_.size(), DataType::NONE);
    }
    AssertInfo(keyElementTypes_.size() == keyTypes_.size(),
               "RowContainer element type count {} must match key type count "
               "{}",
               keyElementTypes_.size(),
               keyTypes_.size());
    int32_t offset = 0;
    bool isVariableWidth = false;
    int idx = 0;
    for (auto type : keyTypes_) {
        if (type == DataType::ARRAY) {
            AssertInfo(keyElementTypes_[idx] != DataType::NONE,
                       "RowContainer ARRAY column {} must specify an element "
                       "type",
                       idx);
        } else {
            AssertInfo(keyElementTypes_[idx] == DataType::NONE,
                       "RowContainer non-ARRAY column {} must not specify "
                       "element type {}",
                       idx,
                       keyElementTypes_[idx]);
        }
        bool varLength = !IsFixedSizeType(type);
        isVariableWidth |= varLength;
        const auto key_alignment = KeyAlignment(type);
        offset = milvus::bits::roundUp(offset, key_alignment);
        alignment_ = combineAlignments(key_alignment, alignment_);
        if (varLength) {
            variable_offsets_.emplace_back(offset);
            variable_idxes_.emplace_back(idx);
        }
        offsets_.push_back(offset);
        if (IsStringDataType(type) || type == DataType::ARRAY) {
            offset += sizeof(void*);
        } else {
            offset += GetDataTypeSize(type, 1);
        }
        idx++;
    }
    const int32_t firstAggregateOffset = offset;
    for (const auto& accumulator : accumulators) {
        isVariableWidth |= !accumulator.isFixedSize();
        alignment_ = combineAlignments(accumulator.alignment(), alignment_);
    }

    // set up 1 null-bit for each key or accumulator
    auto null_bit_count = keyTypes_.size() + accumulators.size();
    flagBytes_ = milvus::bits::nBytes(null_bit_count);
    offset += flagBytes_;

    for (const auto& accumulator : accumulators) {
        offset = milvus::bits::roundUp(offset, accumulator.alignment());
        offsets_.push_back(offset);
        offset += accumulator.fixedWidthSize();
    }
    AssertInfo(offsets_.size() == keyTypes_.size() + accumulators.size(),
               "wrong size of offsets in RowContainer");
    if (isVariableWidth) {
        rowSizeOffset_ = offset;
        offset += sizeof(uint32_t);
    }
    fixedRowSize_ = milvus::bits::roundUp(offset, alignment_);
    for (auto i = 0; i < offsets_.size(); i++) {
        rowColumns_.emplace_back(offsets_[i], firstAggregateOffset * 8 + i);
    }
}

RowContainer::~RowContainer() {
    clear();
}

char*
RowContainer::initializeRow(char* row) {
    std::memset(row, 0, fixedRowSize_);
    return row;
}

char*
RowContainer::newRow() {
    std::unique_ptr<char[]> row(new char[fixedRowSize_]);
    initializeRow(row.get());
    rows_.emplace_back(row.get());
    ++numRows_;
    return row.release();
}

void
RowContainer::store(const milvus::ColumnVectorPtr& column_data,
                    milvus::vector_size_t index,
                    char* row,
                    int32_t column_index) {
    auto numKeys = keyTypes_.size();
    bool isKey = column_index < numKeys;
    AssertInfo(isKey || accumulators_.empty(),
               "Should only store into rows for key");
    auto rowColumn = rowColumns_[column_index];
    AssertInfo(column_data->type() == keyTypes_[column_index],
               "RowContainer column type {} does not match expected type {}",
               column_data->type(),
               keyTypes_[column_index]);
    AssertInfo(column_data->element_type() == keyElementTypes_[column_index],
               "RowContainer column element type {} does not match expected "
               "element type {}",
               column_data->element_type(),
               keyElementTypes_[column_index]);
    MILVUS_DYNAMIC_TYPE_DISPATCH(storeWithNull,
                                 keyTypes_[column_index],
                                 column_data,
                                 index,
                                 row,
                                 rowColumn.offset(),
                                 rowColumn.nullByte(),
                                 rowColumn.nullMask());
}

Accumulator::Accumulator(milvus::exec::Aggregate* aggregate)
    : isFixedSize_(false), fixedSize_(0), alignment_(0) {
    AssertInfo(aggregate != nullptr,
               "Input aggregate for accumulator cannot be nullptr!");
    isFixedSize_ = aggregate->isFixedSize();
    fixedSize_ = aggregate->accumulatorFixedWidthSize();
    alignment_ = aggregate->accumulatorAlignmentSize();
}

}  // namespace exec
}  // namespace milvus
