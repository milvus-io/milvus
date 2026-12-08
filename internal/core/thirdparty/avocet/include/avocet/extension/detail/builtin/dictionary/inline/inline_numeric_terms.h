// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <optional>
#include <vector>
#include <span>
#include "avocet/extension/detail/builtin/base/numeric_key.h"
#include "avocet/extension/detail/builtin/base/term_descriptor.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
// Payload only: the enclosing directory supplies the type, count and component extents.
// Validate and measure without allocating; callers select inline layout by this size.
uint64_t
MeasureInlineNumericTerms(std::span<const TermDescriptor> terms,
                          uint64_t documents,
                          uint64_t posting_bytes,
                          NumericKeyType type,
                          milvus::OpContext* context = nullptr);
std::vector<uint8_t>
EncodeInlineNumericTerms(std::span<const TermDescriptor> terms,
                         uint64_t documents,
                         uint64_t posting_bytes,
                         NumericKeyType type,
                         milvus::OpContext* context = nullptr);

/** @brief Validated numeric terms borrowed directly from immutable metadata.
 * No expanded keys or descriptor arrays. Source bytes outlive this view; the view
 * outlives its cursors. Boolean keys are implicit in a two-bit presence mask.
 */
class InlineNumericTermsView {
 public:
    InlineNumericTermsView(std::span<const uint8_t> bytes,
                           uint64_t terms,
                           uint64_t documents,
                           uint64_t posting_bytes,
                           NumericKeyType type,
                           milvus::OpContext* context = nullptr);

    size_t
    TermCount() const noexcept {
        return terms_;
    }

    std::optional<TermDescriptor>
    Find(int64_t order_key) const;

    class Cursor {
     public:
        std::optional<TermDescriptor>
        Next();

     private:
        friend class InlineNumericTermsView;
        explicit Cursor(const InlineNumericTermsView* view);
        const InlineNumericTermsView* view_;
        size_t next_ = 0;
        size_t descriptor_;
    };

    Cursor
    Iterate() const {
        return Cursor(this);
    }

 private:
    size_t
    KeyBytes() const;
    int64_t
    Key(size_t index) const;
    std::span<const uint8_t> bytes_;
    size_t terms_;
    NumericKeyType type_;
};
}  // namespace avocet::detail
