// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "position/position_list.h"
#include "position/position_codec.h"
#include "base/context.h"
#include "storage/build_payload.h"
#include <algorithm>
#include <limits>

namespace avocet::detail {
namespace {
constexpr uint64_t kBlockSize = 256, kBlocksPerGroup = 32;
constexpr uint64_t kBlockHeader = 6, kGroupEntry = 12;
constexpr uint64_t kMinBlockBytes = 8, kMaxBlockBytes = 1095;

[[noreturn]] void
Corrupt(const char* message) {
    throw milvus::SegcoreError(milvus::DataFormatBroken, message);
}

uint64_t
Blocks(uint64_t count) {
    return count / kBlockSize + (count % kBlockSize != 0);
}

uint64_t
DirectoryGroups(uint64_t blocks) {
    return blocks > kBlocksPerGroup
               ? blocks / kBlocksPerGroup + (blocks % kBlocksPerGroup != 0)
               : 0;
}

uint64_t
Read(std::span<const uint8_t> bytes, uint64_t offset, unsigned width) {
    if (offset > bytes.size() || width > bytes.size() - offset)
        Corrupt("Avocet position metadata is truncated");
    uint64_t value = 0;
    for (unsigned i = 0; i < width; ++i)
        value |= uint64_t{bytes[offset + i]} << (8 * i);
    return value;
}

void
Write(std::span<uint8_t> bytes, size_t offset, uint64_t value, unsigned width) {
    for (unsigned i = 0; i < width; ++i)
        bytes[offset + i] = static_cast<uint8_t>(value >> (8 * i));
}

bool
ValidExtent(uint64_t bytes, uint64_t blocks) {
    return bytes >= blocks * kMinBlockBytes &&
           (blocks > UINT64_MAX / kMaxBlockBytes ||
            bytes <= blocks * kMaxBlockBytes);
}
}  // namespace

PositionListEncoder::PositionListEncoder(BuildPayload& payload,
                                         uint64_t count,
                                         milvus::OpContext* context)
    : payload_(payload), start_(payload.Size()), count_(count) {
    try {
        CheckCancelled(context);
        std::array<uint8_t, 8> header{};
        Write(header, 0, Blocks(count_), 8);
        payload_.Append(header, context);

        static constexpr std::array<uint8_t, 4096> zeros{};
        for (size_t remaining = PositionListHeaderSize(count_) - header.size();
             remaining;) {
            const auto count = std::min(remaining, zeros.size());
            payload_.Append(std::span(zeros).first(count), context);
            remaining -= count;
        }
    } catch (...) {
        payload_.Abort();
        throw;
    }
}

PositionListEncoder::~PositionListEncoder() {
    if (state_ != State::Finished)
        payload_.Abort();
}

void
PositionListEncoder::AddBlock(std::span<const uint32_t> positions,
                              milvus::OpContext* context) {
    try {
        if (state_ != State::Appending)
            throw milvus::SegcoreError(
                milvus::UnexpectedError,
                "Avocet position encoder is no longer writable");
        CheckCancelled(context);
        if (positions.empty() ||
            positions.size() != std::min(kBlockSize, count_ - added_))
            throw milvus::SegcoreError(
                milvus::UnexpectedError,
                "Avocet position block disagrees with remaining count");

        const auto body = EncodePositionBlock(positions, previous_);
        std::array<uint8_t, kBlockHeader> header{};
        Write(header, 0, uint64_t{positions.back()} - previous_, 4);
        Write(header, 4, body.size(), 2);
        payload_.Append(header, context);
        payload_.Append(body, context);

        const auto block = added_ / kBlockSize;
        added_ += positions.size();
        if (DirectoryGroups(Blocks(count_)) &&
            ((block + 1) % kBlocksPerGroup == 0 || added_ == count_)) {
            const size_t offset =
                start_ + 8 + (block / kBlocksPerGroup) * kGroupEntry;
            std::array<uint8_t, kGroupEntry> entry{};
            Write(entry, 0, positions.back(), 4);
            Write(entry,
                  4,
                  payload_.Size() - start_ - PositionListHeaderSize(count_),
                  8);
            payload_.Patch(offset, entry, context);
        }

        previous_ = positions.back();
        CheckCancelled(context);
    } catch (...) {
        state_ = State::Failed;
        payload_.Abort();
        throw;
    }
}

Region
PositionListEncoder::Finish(milvus::OpContext* context) {
    try {
        if (state_ != State::Appending || added_ != count_)
            throw milvus::SegcoreError(
                milvus::UnexpectedError,
                "Avocet position encoder is incomplete or no longer writable");
        CheckCancelled(context);

        state_ = State::Finished;
        return {start_, payload_.Size() - start_};
    } catch (...) {
        state_ = State::Failed;
        payload_.Abort();
        throw;
    }
}

Region
AppendPositionList(BuildPayload& payload,
                   std::span<const uint32_t> positions,
                   milvus::OpContext* context) {
    PositionListEncoder encoder(payload, positions.size(), context);
    for (size_t begin = 0; begin < positions.size(); begin += kBlockSize)
        encoder.AddBlock(
            positions.subspan(
                begin, std::min(size_t{kBlockSize}, positions.size() - begin)),
            context);

    return encoder.Finish(context);
}

}  // namespace avocet::detail

namespace avocet::extension {
using detail::BuildPayload;
using detail::AppendPositionList;
using detail::CheckCancelled;
using detail::DecodePositionBlock;
using detail::Read;
using detail::Corrupt;
using detail::Blocks;
using detail::DirectoryGroups;
using detail::ValidExtent;
using detail::kBlockSize;
using detail::kBlocksPerGroup;
using detail::kBlockHeader;
using detail::kGroupEntry;

uint64_t
PositionListHeaderSize(uint64_t count) {
    // count/256 bounds blocks to 2^56, so directory arithmetic cannot overflow.
    return 8 + DirectoryGroups(Blocks(count)) * kGroupEntry;
}

std::vector<uint8_t>
EncodePositionList(std::span<const uint32_t> positions,
                   milvus::OpContext* context) {
    BuildPayload payload;
    AppendPositionList(payload, positions, context);
    return payload.TakeHeapBytes(context);
}

PositionListLayout::PositionListLayout(std::span<const uint8_t> header,
                                       uint64_t list_bytes,
                                       uint64_t count,
                                       uint32_t last,
                                       milvus::OpContext* context)
    : header_(header), list_bytes_(list_bytes), count_(count), last_(last) {
    CheckCancelled(context);
    const auto blocks = Blocks(count);
    if (header.size() != PositionListHeaderSize(count) ||
        list_bytes < header.size() || Read(header, 0, 8) != blocks)
        Corrupt("Avocet position list header or block count is invalid");

    const auto payload = list_bytes - header.size();
    if (!count) {
        if (payload || last)
            Corrupt("Avocet empty position list has payload or last position");
        return;
    }
    if (!ValidExtent(payload, blocks))
        Corrupt("Avocet position list extent is invalid");

    uint64_t previous_end = 0;
    uint32_t previous_last = 0;
    const auto groups = DirectoryGroups(blocks);
    for (uint64_t i = 0; i < groups; ++i) {
        if (i % 1024 == 0)
            CheckCancelled(context);
        const auto group_last = Read(header, 8 + i * kGroupEntry, 4);
        const auto end = Read(header, 12 + i * kGroupEntry, 8);
        const auto group_blocks =
            std::min(kBlocksPerGroup, blocks - i * kBlocksPerGroup);
        if (group_last < previous_last || group_last > last ||
            end <= previous_end || end > payload ||
            !ValidExtent(end - previous_end, group_blocks))
            Corrupt("Avocet position group range or extent is invalid");
        previous_last = group_last;
        previous_end = end;
    }

    if (groups && (previous_last != last || previous_end != payload))
        Corrupt("Avocet position directory does not cover its list");
    CheckCancelled(context);
}

uint64_t
PositionListLayout::GroupCount() const noexcept {
    return count_ / 8192 + (count_ % 8192 != 0);
}

PositionGroup
PositionListLayout::Group(uint64_t index) const {
    if (index >= GroupCount())
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet position group index is out of bounds");
    if (Blocks(count_) <= kBlocksPerGroup)
        return {header_.size(), list_bytes_ - header_.size(), count_, 0, last_};

    const auto previous =
        index ? Read(header_, 8 + (index - 1) * kGroupEntry, 4) : 0;
    const auto begin =
        index ? Read(header_, 12 + (index - 1) * kGroupEntry, 8) : 0;
    const auto end = Read(header_, 12 + index * kGroupEntry, 8);
    return {header_.size() + begin,
            end - begin,
            std::min(uint64_t{8192}, count_ - index * 8192),
            static_cast<uint32_t>(previous),
            static_cast<uint32_t>(Read(header_, 8 + index * kGroupEntry, 4))};
}

PositionCursor::PositionCursor(std::span<const uint8_t> bytes,
                               uint64_t count,
                               uint32_t last,
                               milvus::OpContext* context,
                               PositionEncoding encoding)
    : bytes_(bytes), count_(count), last_(last), encoding_(encoding) {
    if (encoding == PositionEncoding::Block) {
        CheckCancelled(context);
        if (count < 2 || count > 256 || bytes.size() < 2 || bytes.size() > 1089)
            Corrupt("Avocet short position block extent is invalid");
        return;
    }
    if (encoding != PositionEncoding::List)
        Corrupt("Avocet position encoding is invalid");

    const auto size = PositionListHeaderSize(count);
    if (size > bytes.size())
        Corrupt("Avocet position directory is truncated");
    blocks_offset_ = next_offset_ = static_cast<size_t>(size);
    (void)PositionListLayout(
        bytes.first(blocks_offset_), bytes.size(), count, last, context);
}

PositionCursor::PositionCursor(PositionCursor&& other) noexcept
    : bytes_(other.bytes_),
      count_(other.count_),
      last_(other.last_),
      encoding_(other.encoding_),
      blocks_offset_(other.blocks_offset_),
      next_offset_(other.next_offset_),
      next_block_(other.next_block_),
      previous_(other.previous_),
      buffered_(other.buffered_),
      position_(other.position_) {
    const auto initialized =
        encoding_ == PositionEncoding::Decoded ? count_ : buffered_;
    std::copy_n(other.decoded_.data(), initialized, decoded_.data());
}

[[noreturn]] void
PositionCursor::InvalidDecodedCount() {
    throw milvus::SegcoreError(milvus::UnexpectedError,
                               "Avocet position reader returned an invalid count");
}

PositionCursor
PositionCursor::FromGroup(std::span<const uint8_t> bytes,
                          const PositionGroup& group) {
    return PositionCursor(bytes, group);
}

PositionCursor::PositionCursor(std::span<const uint8_t> bytes,
                               const PositionGroup& group)
    : bytes_(bytes),
      count_(group.count),
      last_(group.last),
      previous_(group.previous) {
    if (bytes.size() != group.length || !count_ || count_ > 8192 ||
        previous_ > last_ || !ValidExtent(bytes.size(), Blocks(count_)))
        Corrupt("Avocet position group metadata is invalid");
}

bool
PositionCursor::LoadAtLeast(uint32_t target) {
    buffered_ = position_ = 0;
    if (encoding_ == PositionEncoding::Block) {
        if (next_block_ || target > last_) {
            next_block_ = 1;
            return false;
        }
        next_block_ = 1;
        DecodePositionBlock(
            bytes_, 0, last_, std::span(decoded_).first(count_));
        buffered_ = count_;
        if (decoded_[0] < target)
            position_ = std::lower_bound(decoded_.begin() + 1,
                                         decoded_.begin() + buffered_,
                                         target) -
                        decoded_.begin();
        return true;
    }

    if (encoding_ == PositionEncoding::Decoded) {
        if (next_block_ || target > last_) {
            next_block_ = 1;
            return false;
        }
        next_block_ = 1;
        buffered_ = count_;
        if (decoded_[0] < target)
            position_ = std::lower_bound(decoded_.begin() + 1,
                                         decoded_.begin() + buffered_,
                                         target) -
                        decoded_.begin();
        return true;
    }

    const auto blocks = Blocks(count_);
    while (next_block_ < blocks) {
        const auto group = next_block_ / kBlocksPerGroup;
        const auto group_end =
            blocks > kBlocksPerGroup
                ? blocks_offset_ + Read(bytes_, 12 + group * kGroupEntry, 8)
                : bytes_.size();
        const auto group_last = blocks > kBlocksPerGroup
                                    ? Read(bytes_, 8 + group * kGroupEntry, 4)
                                    : last_;
        if (next_offset_ > group_end || group_end - next_offset_ < kBlockHeader)
            Corrupt("Avocet position block header exceeds its group");

        const auto last = uint64_t{previous_} + Read(bytes_, next_offset_, 4);
        const auto length = Read(bytes_, next_offset_ + 4, 2);
        const auto body = next_offset_ + kBlockHeader;
        const auto count =
            std::min(kBlockSize, count_ - next_block_ * kBlockSize);
        if (last > group_last || length < 2 || length > 1089 ||
            length > group_end - body)
            Corrupt("Avocet position block range or extent is invalid");

        const auto end = body + length;
        const bool final = (next_block_ + 1) % kBlocksPerGroup == 0 ||
                           next_block_ + 1 == blocks;
        if ((final && (end != group_end || last != group_last)) ||
            (!final && end >= group_end))
            Corrupt("Avocet position block disagrees with its group");

        const auto previous = previous_;
        previous_ = static_cast<uint32_t>(last);
        next_offset_ = end;
        ++next_block_;

        if (last >= target) {
            DecodePositionBlock(bytes_.subspan(body, length),
                                previous,
                                previous_,
                                std::span(decoded_).first(count));
            buffered_ = count;
            if (decoded_[0] < target)
                position_ = std::lower_bound(decoded_.begin() + 1,
                                             decoded_.begin() + buffered_,
                                             target) -
                            decoded_.begin();
            return true;
        }
    }
    return false;
}

std::optional<uint32_t>
PositionCursor::Next() {
    if (position_ < buffered_ || position_ == SIZE_MAX)
        ++position_;
    if (position_ == buffered_)
        LoadAtLeast(0);
    return Current();
}

const uint32_t*
PositionCursor::SeekRemaining(uint32_t target) {
    if (position_ == SIZE_MAX) {
        position_ = 0;
        if (decoded_[0] >= target)
            return &decoded_[0];
    }

    if (position_ < buffered_) {
        if (decoded_[buffered_ - 1] < target) {
            position_ = buffered_;
        } else {
            // Nearby seeks are common in phrase matching; grow a local search window first.
            const auto begin = position_;
            size_t step = 1;
            while (step < buffered_ - begin && decoded_[begin + step] < target)
                step *= 2;

            // The previous probe is below target; refine that bound without rechecking it.
            auto lower = begin + step / 2;
            for (auto jump = step / 4; jump; jump /= 2) {
                const auto probe = lower + jump;
                if (probe < buffered_ && decoded_[probe] < target)
                    lower = probe;
            }
            position_ = lower + 1;
        }
        if (position_ < buffered_)
            return &decoded_[position_];
    }

    const auto blocks = Blocks(count_);
    if (next_block_ == blocks || target > last_) {
        next_block_ = blocks;
        buffered_ = position_ = 0;
        return nullptr;
    }

    // Locate the first reachable group without decoding the position blocks skipped on the way.
    if (blocks > kBlocksPerGroup) {
        uint64_t begin = 0, end = DirectoryGroups(blocks);
        while (begin < end) {
            const auto middle = begin + (end - begin) / 2;
            if (Read(bytes_, 8 + middle * kGroupEntry, 4) < target)
                begin = middle + 1;
            else
                end = middle;
        }

        const auto block = begin * kBlocksPerGroup;
        if (block > next_block_) {
            next_block_ = block;
            previous_ = Read(bytes_, 8 + (begin - 1) * kGroupEntry, 4);
            next_offset_ = blocks_offset_ +
                           Read(bytes_, 12 + (begin - 1) * kGroupEntry, 8);
        }
    }

    LoadAtLeast(target);
    return position_ < buffered_ ? &decoded_[position_] : nullptr;
}
}  // namespace avocet::extension
