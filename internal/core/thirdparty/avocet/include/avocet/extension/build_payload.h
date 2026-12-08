// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>
#include "folly/File.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
class ByteBuildRuns;
/** @brief Build bytes with append and bounded backfill, owned in heap or an anonymous local file.
 * Seal binds a stable read-only view. Any failed mutation consumes the writer;
 * discard it rather than publishing partial bytes. Allocation failures retain std::bad_alloc.
 * No cache registration or fsync:
 * these are disposable build bytes, not durable index publication. Not thread-safe.
 */
class BuildPayload {
 public:
    // Empty directory selects heap; otherwise require an existing absolute directory.
    explicit BuildPayload(const std::string& directory = {},
                          milvus::OpContext* context = nullptr);
    BuildPayload(const BuildPayload&) = delete;
    BuildPayload&
    operator=(const BuildPayload&) = delete;
    BuildPayload(BuildPayload&&) noexcept = default;
    BuildPayload&
    operator=(BuildPayload&&) noexcept = default;

    // Borrow bytes through this call; file mode retains at most 64 KiB in heap.
    void
    Append(std::span<const uint8_t> bytes, milvus::OpContext* context);

    // Overwrite an already appended range; never extend or flush the buffered tail.
    void
    Patch(size_t offset,
          std::span<const uint8_t> bytes,
          milvus::OpContext* context);

    // Read appended bytes before Seal, without flushing/mapping; failure consumes writer.
    void
    ReadAt(size_t offset, std::span<uint8_t> bytes, milvus::OpContext* context);

    // Permanently prevent publishing an unfinished writer; does not affect sealed bytes.
    void
    Abort() noexcept {
        if (state_ == State::Appending)
            state_ = State::Failed;
    }

    // Transfer an unsealed heap payload once, without allocation or copying; rejects files.
    std::vector<uint8_t>
    TakeHeapBytes(milvus::OpContext* context);

    // compact_heap preserves callers that shrink their final vector; may copy heap bytes.
    void
    Seal(milvus::OpContext* context, bool compact_heap = false);

    // Borrow only after Seal; ownership can move while these bytes are borrowed.
    std::span<const uint8_t>
    Bytes() const;

    size_t
    Size() const noexcept {
        return (file_ ? file_size_ : 0) + heap_.size();
    }

    // Conservatively count every mapped page, not just currently resident pages.
    size_t
    MemoryUsage() const noexcept {
        return heap_.capacity() + (mapping_ ? mapping_.get_deleter().size : 0);
    }

 private:
    friend class ByteBuildRuns;

    // Internal append-only rollback; no existing bytes may be patched after saving.
    struct AppendCheckpoint {
        std::vector<uint8_t> tail;
        size_t file_size;
    };

    // Capture the buffered tail before appending a new unpublished run.
    AppendCheckpoint
    SaveAppendCheckpoint() const;

    // Restore logical visibility without I/O; the run owner accounts for unused file tails.
    void
    RestoreAppendCheckpoint(AppendCheckpoint&& checkpoint) noexcept;

 private:
    // Flush at most 64 KiB; only called inside an operation that poisons failures.
    void
    Flush(milvus::OpContext* context);

    // Positional writes share short-write, cancellation and syscall error handling.
    void
    WriteFile(size_t offset,
              std::span<const uint8_t> bytes,
              milvus::OpContext* context);

    struct Unmap {
        size_t size = 0;
        void
        operator()(const uint8_t* pointer) const noexcept;
    };
    enum class State { Appending, Sealed, Failed, Consumed };
    std::vector<uint8_t> heap_;
    folly::File file_;
    std::unique_ptr<const uint8_t, Unmap> mapping_{nullptr, Unmap{}};
    size_t file_size_ = 0;
    State state_ = State::Appending;
};
}  // namespace avocet::detail

namespace avocet::extension {
using detail::BuildPayload;
}  // namespace avocet::extension
