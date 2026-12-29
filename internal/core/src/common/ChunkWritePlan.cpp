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

#include "common/ChunkWritePlan.h"

#include <algorithm>
#include <cstring>
#include <iterator>
#include <limits>
#include <utility>

#include "common/ChunkWriter.h"
#include "common/EasyAssert.h"

namespace milvus {

void
ChunkWritePlan::CheckAppend(size_t size) const {
    AssertInfo(size <= std::numeric_limits<size_t>::max() - size_,
               "Chunk write plan size overflows");
}

void
ChunkWritePlan::AppendView(const void* data, size_t size) {
    if (size == 0)
        return;
    CheckAppend(size);
    AssertInfo(data != nullptr, "Cannot borrow null chunk data");
    const auto* bytes = static_cast<const uint8_t*>(data);
    pieces_.push_back({size_, size, bytes});
    size_ += size;
}

void
ChunkWritePlan::AppendBitmap(const ChunkBitmap& bitmap, size_t bytes) {
    CheckAppend(bytes);
    pieces_.push_back({size_, bytes, &bitmap});
    size_ += bytes;
}

void
ChunkWritePlan::AppendArrayPayload(const ArrayChunkWriter& writer,
                                   size_t size) {
    if (size == 0)
        return;
    CheckAppend(size);
    pieces_.push_back({size_, size, &writer});
    size_ += size;
}

void
ChunkWritePlan::AppendZeros(size_t size) {
    if (size == 0)
        return;
    CheckAppend(size);
    if (!pieces_.empty() &&
        std::holds_alternative<std::monostate>(pieces_.back().source)) {
        pieces_.back().size += size;
    } else {
        pieces_.push_back({size_, size, std::monostate{}});
    }
    size_ += size;
}

void
ChunkWritePlan::AppendBooleans(const uint8_t* bits,
                               size_t bit_offset,
                               size_t count) {
    if (count == 0)
        return;
    CheckAppend(count);
    AssertInfo(bits != nullptr &&
                   count <= std::numeric_limits<size_t>::max() - bit_offset,
               "Invalid chunk boolean range");
    pieces_.push_back({size_, count, Booleans{bits, bit_offset}});
    size_ += count;
}

void
ChunkWritePlan::KeepAlive(std::shared_ptr<const void> owner) {
    owners_.push_back(std::move(owner));
}

const ChunkWritePlan::Piece*
ChunkWritePlan::FindPiece(size_t offset, size_t size) const {
    AssertInfo(offset <= size_ && size <= size_ - offset,
               "Chunk range exceeds plan size");
    if (!size)
        return nullptr;
    return &*std::prev(
        std::ranges::upper_bound(pieces_, offset, {}, &Piece::offset));
}

const uint8_t*
ChunkWritePlan::ContiguousData(size_t offset, size_t size) const {
    const auto* piece = FindPiece(offset, size);
    if (!piece || size > piece->size - (offset - piece->offset))
        return nullptr;
    const auto* view = std::get_if<const uint8_t*>(&piece->source);
    return view ? *view + (offset - piece->offset) : nullptr;
}

void
ChunkWritePlan::CopyTo(size_t offset, std::span<uint8_t> output) const {
    const auto* piece = FindPiece(offset, output.size());
    while (!output.empty()) {
        const auto within = offset - piece->offset;
        const auto count = std::min(output.size(), piece->size - within);
        auto* out = output.data();
        if (const auto* view = std::get_if<const uint8_t*>(&piece->source)) {
            std::memcpy(out, *view + within, count);
        } else if (const auto* bits = std::get_if<Booleans>(&piece->source)) {
            for (size_t i = 0; i < count; ++i) {
                const auto bit = bits->offset + within + i;
                out[i] = (bits->bits[bit / 8] >> (bit % 8)) & 1;
            }
        } else if (const auto* bitmap =
                       std::get_if<const ChunkBitmap*>(&piece->source)) {
            (*bitmap)->Copy(within, {out, count});
        } else if (const auto* array =
                       std::get_if<const ArrayChunkWriter*>(&piece->source)) {
            (*array)->CopyPayload(within, {out, count});
        } else {
            std::memset(out, 0, count);
        }
        output = output.subspan(count);
        offset += count;
        ++piece;
    }
}

}  // namespace milvus
