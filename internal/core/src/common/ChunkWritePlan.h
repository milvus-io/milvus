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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <variant>
#include <vector>

#include "folly/coro/Task.h"

namespace milvus::storage {
class PositionedFileWriter;
}

namespace milvus {

class ArrayChunkWriter;
class ChunkBitmap;
class MmapChunkTarget;

/** @brief Owns temporary serialization bytes and retains borrowed sources until
 * positioned writes complete. Build once, then execute without modifying it.
 */
class ChunkWritePlan {
 public:
    static constexpr size_t kBlockBytes = 1024 * 1024;
    static constexpr size_t kMaxBufferBytes = 2 * kBlockBytes;

    // Copies ephemeral bytes; consecutive copies share one metadata range.
    void
    AppendCopy(const void* data, size_t size);
    // The source must remain valid through WriteAsync; retain its owner below.
    void
    AppendView(const void* data, size_t size);
    void
    AppendZeros(size_t size);
    // Expands Arrow's packed boolean values while filling each output block.
    void
    AppendBooleans(const uint8_t* bits, size_t bit_offset, size_t count);
    void
    KeepAlive(std::shared_ptr<const void> owner);

    size_t
    Size() const noexcept {
        return size_;
    }
    // Borrows this plan and writer until completion. At most two 1 MiB buffers
    // exist. Both workers drain before errors propagate. Pool writes run inline
    // so a caller already running on LocalFileIOPool cannot deadlock itself.
    [[nodiscard]] folly::coro::Task<void>
    WriteAsync(storage::PositionedFileWriter& writer) const;

 private:
    friend class MmapChunkTarget;
    friend class ChunkBitmap;

    void
    AppendBitmap(const ChunkBitmap& bitmap, size_t bytes);

    friend class ChunkWritePlanTestAccessor;

    // Borrows an ARRAY payload as one range, using the writer's row offsets.
    void
    AppendArrayPayload(const ArrayChunkWriter& writer, size_t size);

    struct Booleans {
        const uint8_t* bits;
        size_t offset;
    };
    // size_t refers into copied_; monostate represents zero-fill.
    using Source = std::variant<const uint8_t*,
                                size_t,
                                std::monostate,
                                Booleans,
                                const ChunkBitmap*,
                                const ArrayChunkWriter*>;
    struct Piece {
        size_t offset;
        size_t size;
        Source source;
    };
    // Contiguous sources can be used both directly and in mixed blocks.
    const uint8_t*
    Data(const Piece& piece) const noexcept;

    const Piece*
    FindPiece(size_t offset) const;

    void
    CopyPieces(const Piece* piece,
               size_t offset,
               void* data,
               size_t size) const;

    void
    CheckAppend(size_t size) const;

    size_t size_{0};
    std::vector<Piece> pieces_;
    std::vector<uint8_t> copied_;
    std::vector<std::shared_ptr<const void>> owners_;
};

}  // namespace milvus
