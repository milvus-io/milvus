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
#include <span>
#include <variant>
#include <vector>

namespace milvus {

class ArrayChunkWriter;
class ChunkBitmap;
class MmapChunkTarget;

// Describes the serialized chunk. Retain borrowed sources until all reads finish.
class ChunkWritePlan {
 public:
    static constexpr size_t kBlockBytes = 1024 * 1024;
    // Budget one scratch block for each of the two concurrent write loops.
    static constexpr size_t kMaxBufferBytes = 2 * kBlockBytes;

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

    // Returns null if the range needs assembly from multiple or encoded pieces.
    const uint8_t*
    ContiguousData(size_t offset, size_t size) const;

    void
    CopyTo(size_t offset, std::span<uint8_t> output) const;

 private:
    friend class MmapChunkTarget;
    friend class ChunkBitmap;

    void
    AppendBitmap(const ChunkBitmap& bitmap, size_t bytes);

    // Borrows an ARRAY payload as one range, using the writer's row offsets.
    void
    AppendArrayPayload(const ArrayChunkWriter& writer, size_t size);

    struct Booleans {
        const uint8_t* bits;
        size_t offset;
    };
    // monostate represents zero-fill.
    using Source = std::variant<const uint8_t*,
                                std::monostate,
                                Booleans,
                                const ChunkBitmap*,
                                const ArrayChunkWriter*>;
    struct Piece {
        size_t offset;
        size_t size;
        Source source;
    };

    const Piece*
    FindPiece(size_t offset, size_t size) const;

    void
    CheckAppend(size_t size) const;

    size_t size_{0};
    std::vector<Piece> pieces_;
    std::vector<std::shared_ptr<const void>> owners_;
};

}  // namespace milvus
