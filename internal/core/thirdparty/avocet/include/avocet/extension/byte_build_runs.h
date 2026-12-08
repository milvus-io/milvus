// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <vector>
#include <span>
#include "avocet/extension/build_payload.h"
#include "avocet/extension/byte_range.h"
#include "avocet/extension/byte_build_record.h"
#include <optional>

namespace avocet::detail {
struct KeyDocument;

struct ByteRunMetadata {
    extension::ByteRange payload;
    uint64_t records;
    uint32_t max_key_bytes;
    uint32_t checksum;
};

/** @brief Forward scan of a temporary sorted run; borrow its stationary owner.
 * Returned keys last until the next Next call. No context is retained. The
 * final record validates the complete CRC; partial scans do not validate the tail.
 * Failure consumes the cursor and aborts its source. Not thread-safe.
 */
class ByteBuildRunCursor {
 public:
    ByteBuildRunCursor(const ByteBuildRunCursor&) = delete;
    ByteBuildRunCursor&
    operator=(const ByteBuildRunCursor&) = delete;
    ByteBuildRunCursor(ByteBuildRunCursor&& other) noexcept;
    ByteBuildRunCursor&
    operator=(ByteBuildRunCursor&&) = delete;
    std::optional<ByteKeyDocument>
    Next(milvus::OpContext* context = nullptr);

 private:
    friend class ByteBuildRuns;
    ByteBuildRunCursor(BuildPayload& input, const ByteRunMetadata& metadata);
    void
    Fill(milvus::OpContext* context);
    void
    Read(std::span<uint8_t> bytes, milvus::OpContext* context);
    BuildPayload* input_;
    size_t position_, end_;
    uint64_t remaining_;
    uint32_t checksum_, crc_ = ~0u;
    bool failed_ = false;
    std::vector<uint8_t> buffer_, key_;
    size_t used_ = 0, valid_ = 0;
};

/** @brief Own sorted byte-key runs in at most two anonymous local files.
 * Appends borrow input only through the call. Merge preserves all duplicate
 * key/docID/position triples and makes the result repeatedly scannable. No input
 * sort is performed here. Mutation/read failures consume the store unless an
 * active append Batch restores it. max_disk_bytes bounds both live files,
 * including buffered tails and conservatively reserved failed append extents.
 * Merge heap is <= two 64KiB output buffers, fan_in input
 * buffers of <=64KiB and actual max-key bytes each, plus O(fan_in) metadata.
 * The active run writer also uses a fixed 64KiB stack buffer for batched CRC/I/O.
 * This excludes caller input, allocator overhead and file pages. No mmap/fsync,
 * public format or cache registration. Each live Scan cursor separately owns one
 * read buffer and max-key scratch. Not thread-safe; cursors borrow this owner.
 */
class ByteBuildRuns {
 public:
    /** @brief Borrow the stationary owner until commit or destruction.
     * Uncommitted destruction restores prior runs without allocation or I/O.
     * Owns a copy of the old buffered tail (at most 64KiB); only one batch may
     * exist and Merge is forbidden while it is active. Not thread-safe.
     */
    class Batch {
     public:
        Batch(const Batch&) = delete;
        Batch&
        operator=(const Batch&) = delete;
        Batch(Batch&& other) noexcept;
        Batch&
        operator=(Batch&&) = delete;
        ~Batch();

        // Commit only a successful append sequence; cancellation leaves rollback armed.
        void
        Commit(milvus::OpContext* context = nullptr);

     private:
        friend class ByteBuildRuns;
        explicit Batch(ByteBuildRuns& owner);
        ByteBuildRuns* owner_;
        BuildPayload::AppendCheckpoint checkpoint_;
        size_t runs_;
    };

    ByteBuildRuns(std::string directory,
                  uint32_t max_key_bytes,
                  size_t merge_fan_in = 8,
                  uint64_t max_disk_bytes = UINT64_MAX);
    ByteBuildRuns(const ByteBuildRuns&) = delete;
    ByteBuildRuns&
    operator=(const ByteBuildRuns&) = delete;

    // Snapshot before any batch mutation; failure leaves the existing store usable.
    Batch
    BeginBatch(milvus::OpContext* context = nullptr);
    void
    AppendSortedRun(std::span<const ByteKeyDocument> records,
                    milvus::OpContext* context = nullptr);
    void
    AppendSortedRun(std::span<const ByteKeyOffsetDocument> records,
                    std::span<const char> arena,
                    milvus::OpContext* context = nullptr);

    // Numeric order keys use eight ordered bytes and position zero; borrow only through this call.
    void
    AppendSortedRun(std::span<const KeyDocument> records,
                    milvus::OpContext* context = nullptr);
    void
    Merge(milvus::OpContext* context = nullptr);
    ByteBuildRunCursor
    Scan(milvus::OpContext* context = nullptr);

 private:
    template <class Record, class KeyOf>
    void
    AppendRecords(std::span<const Record> records,
                  KeyOf key_of,
                  milvus::OpContext* context);
    enum class State { Appending, Sorted, Failed };
    std::string directory_;
    BuildPayload payload_;
    uint32_t max_key_bytes_;
    size_t fan_in_;
    uint64_t disk_limit_;
    size_t runs_ = 0;
    uint64_t reserved_bytes_ = 0;
    bool batch_active_ = false;
    State state_ = State::Appending;
};
}  // namespace avocet::detail

namespace avocet::extension {
using detail::ByteBuildRuns;
using detail::ByteBuildRunCursor;
}  // namespace avocet::extension
