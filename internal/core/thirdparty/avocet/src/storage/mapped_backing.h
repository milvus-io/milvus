// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstdint>
#include <span>
#include <string>
#include "folly/File.h"
#include "avocet/components.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {

/** @brief Fixed-size, anonymous cache backing with a stable read-only mapping.
 * The cache owner serializes overlapping writes/discards and keeps bytes pinned
 * while borrowed. Disjoint ranges can load concurrently. This is not storage
 * publication: failed writes leave unspecified bytes and must not be published.
 */
class MappedBacking {
 public:
    MappedBacking(uint64_t size,
                  CacheBacking kind,
                  const std::string& directory = {});
    ~MappedBacking();
    MappedBacking(const MappedBacking&) = delete;
    MappedBacking&
    operator=(const MappedBacking&) = delete;

    uint64_t
    Size() const noexcept;
    uint64_t
    PageSize() const noexcept;
    void
    WriteAt(uint64_t offset,
            std::span<const uint8_t> bytes,
            milvus::OpContext* context);

    // Caller must have loaded and pinned this range; holes are not valid data.
    std::span<const uint8_t>
    Bytes(uint64_t offset, uint64_t length) const;

    // Page-aligned range, except that the final page may end at Size(). The
    // owner must not refund resource charges unless this call succeeds.
    void
    Discard(uint64_t offset, uint64_t length);

 private:
    void
    CheckRange(uint64_t offset, uint64_t length) const;
    folly::File file_;
    uint64_t size_ = 0;
    uint64_t page_size_ = 0;
    uint64_t mapped_size_ = 0;
    const uint8_t* mapping_ = nullptr;
};
}  // namespace avocet::detail
