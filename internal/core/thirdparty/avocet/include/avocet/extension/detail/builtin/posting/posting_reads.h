// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <optional>
#include <span>
#include "avocet/extension/detail/builtin/base/term_descriptor.h"
#include "avocet/extension/detail/builtin/posting/cached_posting_cursor.h"

namespace avocet::detail {
/** @brief Query-owned posting header and group preparation; owns no resources.
 * Storage/context outlive cursors. Opening memory outlives the vector/header leases;
 * seek-batch scratch is borrowed only for the call. Returned cursors retain their pins.
 * lead is a valid clause index for multi-cursor batches. Discard partial state on error.
 */
struct PostingReads {
    // Validate a term and prepare its header; inline singletons need no I/O.
    // Returned cursor borrows storage/context and owns its header lease.
    static CachedPostingCursor
    Open(CachedStorage& storage,
         uint64_t posting_bytes,
         const ByteTermDescriptor& term,
         uint64_t max_batch_bytes,
         milvus::OpContext* context);

    // Return cursors in clause order after validation and batched header preparation.
    // Include a bounded single-group payload when its full range fits the pin budget.
    // Shared header owners and the returned vector use memory, which must outlive them.
    static std::pmr::vector<CachedPostingCursor>
    OpenBatch(CachedStorage& storage,
              uint64_t posting_bytes,
              std::span<const ByteTermDescriptor> terms,
              uint64_t max_batch_bytes,
              milvus::OpContext* context,
              std::pmr::memory_resource& memory);

    // Prepare follower groups for a known lead candidate. Later seeks must use >= target.
    // Cursors share storage/context/budget; each retains its own group pins. No I/O for
    // singletons, EOF or groups already open. Discard all cursors after an exception.
    // An inclusive docID bound needs no further batch preparation; nullopt means recheck.
    static std::optional<uint32_t>
    PrepareSeekBatch(std::span<CachedPostingCursor> cursors,
                     size_t lead,
                     uint32_t target,
                     std::pmr::memory_resource& memory);

    // Fresh cursors only: batch a cold lead's first group with follower groups selected
    // by its descriptor's first docID. Preserve the first-document consistency check.
    // An inline/ready lead needs no joint batch; nullopt resumes follower planning.
    // Otherwise return the same inclusive bound as PrepareSeekBatch.
    static std::optional<uint32_t>
    PrepareInitialSeekBatch(std::span<CachedPostingCursor> cursors,
                            size_t lead,
                            std::pmr::memory_resource& memory);

 private:
    static std::optional<uint32_t>
    PrepareGroups(std::span<CachedPostingCursor> cursors,
                  size_t lead,
                  uint32_t target,
                  std::pmr::memory_resource& memory,
                  bool initial);
};
}  // namespace avocet::detail
