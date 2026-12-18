// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once

#include "common/Types.h"
#include "common/Vector.h"
namespace milvus {
namespace common {

class ThreeValuedLogicOp {
 public:
    static void
    Not(const ColumnVectorPtr& left) {
        auto* data = static_cast<uint64_t*>(left->GetRawData());
        if (left->GetValidityKind() == ValidityKind::AllValid) {
            TargetBitmapView(data, left->size()).flip();
            return;
        }
        for (size_t i = 0; i < WordCount(*left); ++i) {
            data[i] = ~data[i] & left->ValidityWord(i);
        }
    }

    static void
    And(const ColumnVectorPtr& left, const ColumnVectorPtr& right) {
        Combine<true>(*left, *right);
    }

    static void
    Or(const ColumnVectorPtr& left, const ColumnVectorPtr& right) {
        Combine<false>(*left, *right);
    }

 private:
    // ColumnVector bitmaps own whole uint64_t words and start at bit 0.
    // Padding is outside the logical size and never participates in a row.
    static size_t
    WordCount(const ColumnVector& v) {
        return (v.size() + 63) / 64;
    }

    template <bool IsAnd>
    static void
    Combine(ColumnVector& left, const ColumnVector& right) {
        AssertInfo(left.size() == right.size(), "bitmap sizes differ");
        auto* dst = static_cast<uint64_t*>(left.GetRawData());
        const auto* rhs = static_cast<const uint64_t*>(right.GetRawData());
        if (left.GetValidityKind() == ValidityKind::AllValid &&
            right.GetValidityKind() == ValidityKind::AllValid) {
            for (size_t i = 0; i < WordCount(left); ++i) {
                dst[i] = IsAnd ? dst[i] & rhs[i] : dst[i] | rhs[i];
            }
            return;
        }

        // Both valid, or one operand determines the answer on its own
        // (FALSE for AND, TRUE for OR). Read both inputs before writing
        // either output, including when left and right alias.
        auto* valid = static_cast<uint64_t*>(left.GetValidRawData());
        for (size_t i = 0; i < WordCount(left); ++i) {
            const auto a = dst[i], b = rhs[i];
            const auto av = valid[i], bv = right.ValidityWord(i);
            valid[i] =
                (av & bv) | (av & (IsAnd ? ~a : a)) | (bv & (IsAnd ? ~b : b));
            dst[i] = IsAnd ? a & b : a | b;
        }
    }
};
}  // namespace common
}  // namespace milvus
