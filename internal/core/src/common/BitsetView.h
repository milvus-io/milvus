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

#include <fmt/core.h>

#include <boost_ext/dynamic_bitset_ext.hpp>
#include <deque>
#include <exception>

#include "bitset/detail/element_wise.h"
#include "common/Types.h"
#include "common/EasyAssert.h"
#include "knowhere/bitsetview.h"

namespace milvus {

using CandidateEvaluatorView = knowhere::CandidateEvaluatorView;
using CandidateEvalStatus = knowhere::CandidateEvalStatus;
using FilterStrategy = knowhere::FilterStrategy;

class BitsetView : public knowhere::BitsetView {
 public:
    BitsetView() = default;
    ~BitsetView() = default;

    BitsetView(const std::nullptr_t value)  // NOLINT
        : knowhere::BitsetView(value) {     // NOLINT
    }

    BitsetView(const uint8_t* data, size_t num_bits)
        : knowhere::BitsetView(data, num_bits) {  // NOLINT
    }

    BitsetView(const BitsetType& bitset)  // NOLINT
        : BitsetView((uint8_t*)(bitset.data()), bitset.size()) {
    }

    BitsetView(const BitsetTypePtr& bitset_ptr) {  // NOLINT
        if (bitset_ptr) {
            *this = BitsetView(*bitset_ptr);
        }
    }

    // Return whether all bits are set (vacuously true when empty).
    bool
    all() const {
        if (!is_bitmap()) {
            return mandatory_data() != nullptr && num_bits() != 0 &&
                   bitset::detail::ElementWiseBitsetPolicy<uint8_t>::op_all(
                       mandatory_data(), 0, num_bits());
        }
        if (empty()) {
            return true;
        }
        if (has_out_ids()) {
            for (size_t i = 0; i < size(); ++i) {
                if (!test(i)) {
                    return false;
                }
            }
            return true;
        }
        return bitset::detail::ElementWiseBitsetPolicy<uint8_t>::op_all(
            data(), 0, size());
    }

    // Return whether no bit is set (vacuously true when empty).
    bool
    none() const {
        if (!is_bitmap()) {
            return false;
        }
        if (empty()) {
            return true;
        }
        if (has_out_ids()) {
            for (size_t i = 0; i < size(); ++i) {
                if (test(i)) {
                    return false;
                }
            }
            return true;
        }
        return bitset::detail::ElementWiseBitsetPolicy<uint8_t>::op_none(
            data(), 0, size());
    }

    BitsetView
    subview(size_t offset, size_t size) const {
        AssertInfo(is_bitmap(), "deferred filter bitset cannot be subviewed");
        if (empty()) {
            return {};
        }

        AssertInfo(
            (offset & 0x7) == 0, "offset {} is not divisible by 8", offset);
        AssertInfo(offset + size <= this->size(),
                   "index out of range, offset={}, size={}, bitset.size={}",
                   offset,
                   size,
                   this->size());
        return {data() + (offset >> 3), size};
    }

    void
    attach_in_filter(const CandidateEvaluatorView* evaluator) {
        try {
            set_candidate_evaluator(evaluator, FilterStrategy::In);
        } catch (const std::exception& e) {
            ThrowInfo(ErrorCode::InvalidParameter,
                      "failed to attach in_filter candidate evaluator: {}",
                      e.what());
        }
    }
};

}  // namespace milvus
