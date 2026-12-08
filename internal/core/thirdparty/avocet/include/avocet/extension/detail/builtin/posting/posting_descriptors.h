// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <string_view>
#include <vector>
#include <span>
#include <array>
#include "avocet/extension/detail/builtin/base/term_descriptor.h"

namespace avocet::detail {
/** @brief Encode 1..512 posting descriptors without their keys or positions.
 * The outer block owns count and component extents. A small block may expand;
 * its writer chooses this encoding only when smaller than legacy descriptors.
 */
std::vector<uint8_t>
EncodePostingDescriptors(std::span<const TermDescriptor> terms,
                         uint64_t documents,
                         uint64_t posting_bytes);
std::vector<uint8_t>
EncodePostingDescriptors(std::span<const ByteTermDescriptor> terms,
                         uint64_t documents,
                         uint64_t posting_bytes);

/** @brief Validated descriptors borrowed from immutable encoded rows.
 * Construction checks every row without heap allocation. Bytes outlive the view;
 * At is independent of access order and does not allocate or read external data.
 */
class PostingDescriptorView {
 public:
    PostingDescriptorView(std::span<const uint8_t> bytes,
                          size_t count,
                          uint64_t documents,
                          uint64_t posting_bytes);

    // The caller supplies the corresponding key; ordinal must be below count.
    TermDescriptor
    At(size_t ordinal, int64_t key) const;
    KeyTermDescriptor<std::string_view>
    At(size_t ordinal, std::string_view key) const;

 private:
    friend class Int64BlockView;
    friend class ByteBlockView;

    // The block owner may rebind descriptors already validated under immutable bytes.
    PostingDescriptorView(std::span<const uint8_t> bytes, size_t count);
    std::array<uint64_t, 5>
    ValuesAt(size_t ordinal) const;
    std::span<const uint8_t> bytes_;

    struct Column {
        uint64_t base = 0;
        uint8_t width = 0;
        uint8_t offset = 0;
    };

    std::array<Column, 5> columns_{};
    size_t count_;
    size_t row_bytes_ = 0;
};
}  // namespace avocet::detail
