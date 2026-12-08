// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <span>
#include "folly/coro/Task.h"
#include "avocet/components.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
/** @brief Immutable component bounds with request-local positioned reads.
 * No shared seek state or payload cache. The caller owns its bounded destination
 * and borrowed request context through completion; failure invalidates output.
 */
class EntryReader {
 public:
    explicit EntryReader(EntrySource source);
    uint64_t
    Size() const noexcept;

    // Bound each source request; short reads still retry until output is filled.
    void
    ReadAt(uint64_t offset,
           std::span<uint8_t> output,
           milvus::OpContext* context,
           size_t max_read_bytes = 64 * 1024) const;

    // Requires an async-capable source. Reader, output and context must outlive
    // the task; cancellation stops new reads only after the current IO drains.
    folly::coro::Task<void>
    ReadAtAsync(uint64_t offset,
                std::span<uint8_t> output,
                milvus::OpContext* context,
                size_t max_read_bytes = 64 * 1024) const;

    // Only for a complete entry. Partial reads do not imply integrity verification.
    void
    Verify(std::span<const uint8_t> complete_entry) const;

    // For a streaming pass over every byte, in component order.
    void
    VerifyWholeChecksum(uint64_t processed_bytes, uint32_t finalized_crc) const;

 private:
    void
    ValidateRead(uint64_t offset, size_t size, size_t max_read_bytes) const;
    EntrySource source_;
};
}  // namespace avocet::detail
