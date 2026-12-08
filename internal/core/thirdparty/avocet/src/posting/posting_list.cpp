// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <folly/lang/Bits.h>
#include "posting/posting_list.h"
#include "base/byte_codec.h"
#include "storage/build_payload.h"

#include <algorithm>

#include "common/EasyAssert.h"
#include "posting/posting_codec.h"
#include "base/context.h"

namespace avocet::detail {
namespace {
constexpr uint32_t kBlockSize = 256;
constexpr uint32_t kBlocksPerGroup = 32;
constexpr size_t kBlockHeaderSize = 6;
constexpr size_t kMaxBlockBodySize = 1085;
constexpr size_t kGroupEntrySize = 8;
using byte_codec::Read;

size_t
GroupEntrySize(bool positions) {
    return kGroupEntrySize + (positions ? 8 : 0);
}

size_t
BlockHeaderSize(bool positions) {
    return kBlockHeaderSize + (positions ? 8 : 0);
}

[[noreturn]] void
Corrupt(const char* message) {
    throw milvus::SegcoreError(milvus::DataFormatBroken, message);
}

uint32_t
ReadLE(std::span<const uint8_t> bytes, size_t offset, unsigned width) {
    if (offset > bytes.size() || width > bytes.size() - offset) {
        Corrupt("Avocet posting list metadata is truncated");
    }
    if (width == 4)
        return folly::Endian::little(
            folly::loadUnaligned<uint32_t>(bytes.data() + offset));
    if (width == 2)
        return folly::Endian::little(
            folly::loadUnaligned<uint16_t>(bytes.data() + offset));
    return static_cast<uint32_t>(Read(bytes, offset, width));
}

void
WriteLE(std::span<uint8_t> bytes,
        size_t offset,
        uint64_t value,
        unsigned width) {
    for (unsigned i = 0; i < width; ++i) {
        bytes[offset + i] = static_cast<uint8_t>(value >> (8 * i));
    }
}

uint32_t
DirectoryGroupCount(uint32_t block_count) {
    return block_count > kBlocksPerGroup
               ? (block_count + kBlocksPerGroup - 1) / kBlocksPerGroup
               : 0;
}
}  // namespace

PostingListEncoder::PostingListEncoder(BuildPayload& payload,
                                       uint64_t document_frequency,
                                       bool with_positions,
                                       milvus::OpContext* context)
    : payload_(payload),
      start_(payload.Size()),
      document_frequency_(document_frequency),
      with_positions_(with_positions) {
    try {
        CheckCancelled(context);
        if (document_frequency > (uint64_t{1} << 32))
            throw milvus::SegcoreError(
                milvus::Unsupported,
                "Avocet posting list exceeds the docID domain");

        std::array<uint8_t, 4> header{};
        WriteLE(
            header, 0, (document_frequency + kBlockSize - 1) / kBlockSize, 4);
        payload_.Append(header, context);

        // Reserve the directory before streaming bodies; group ends are patched as they become known.
        static constexpr std::array<uint8_t, 4096> zeros{};
        size_t remaining =
            PostingListHeaderSize(document_frequency, with_positions) -
            header.size();
        while (remaining != 0) {
            const auto count = std::min(remaining, zeros.size());
            payload_.Append(std::span(zeros).first(count), context);
            remaining -= count;
        }
    } catch (...) {
        payload_.Abort();
        throw;
    }
}

PostingListEncoder::~PostingListEncoder() {
    if (state_ != State::Finished)
        payload_.Abort();
}

void
PostingListEncoder::AddBlock(std::span<const uint32_t> documents,
                             std::optional<uint64_t> position_length,
                             milvus::OpContext* context) {
    try {
        if (state_ != State::Appending)
            throw milvus::SegcoreError(
                milvus::UnexpectedError,
                "Avocet posting encoder is no longer writable");
        CheckCancelled(context);
        if (documents.empty() ||
            documents.size() !=
                std::min(uint64_t{kBlockSize},
                         document_frequency_ - documents_added_))
            throw milvus::SegcoreError(
                milvus::UnexpectedError,
                "Avocet posting block disagrees with remaining DF");
        if (position_length.has_value() != with_positions_ ||
            (position_length &&
             (*position_length == 0 ||
              *position_length > UINT64_MAX - position_end_)))
            throw milvus::SegcoreError(
                milvus::UnexpectedError,
                "Avocet position group length or cumulative offset is invalid");

        const auto body = EncodePostingBlock(documents, previous_);
        const auto header_size =
            PostingListHeaderSize(document_frequency_, with_positions_);
        const auto block_header = BlockHeaderSize(with_positions_);
        const auto offset = payload_.Size() - start_;
        if (offset - header_size > UINT32_MAX - block_header - body.size())
            throw milvus::SegcoreError(
                milvus::Unsupported,
                "Avocet posting list offsets exceed uint32");

        std::array<uint8_t, 14> header{};
        WriteLE(header,
                0,
                static_cast<uint32_t>(documents.back() - previous_ - 1),
                4);
        WriteLE(header, 4, body.size(), 2);
        if (position_length) {
            WriteLE(header, 6, *position_length, 8);
            position_end_ += *position_length;
        }
        payload_.Append(std::span(header).first(block_header), context);
        payload_.Append(body, context);

        // Publish cumulative ends only after the complete block has been appended.
        const auto block = documents_added_ / kBlockSize;
        documents_added_ += documents.size();
        if (header_size > 4 && ((block + 1) % kBlocksPerGroup == 0 ||
                                documents_added_ == document_frequency_)) {
            const auto group_offset =
                4 + (block / kBlocksPerGroup) * GroupEntrySize(with_positions_);
            std::array<uint8_t, 16> entry{};
            WriteLE(entry, 0, documents.back(), 4);
            WriteLE(entry, 4, payload_.Size() - start_ - header_size, 4);
            if (position_length)
                WriteLE(entry, 8, position_end_, 8);
            payload_.Patch(
                start_ + group_offset,
                std::span(entry).first(GroupEntrySize(with_positions_)),
                context);
        }

        previous_ = documents.back();
        CheckCancelled(context);
    } catch (...) {
        state_ = State::Failed;
        payload_.Abort();
        throw;
    }
}

Region
PostingListEncoder::Finish(milvus::OpContext* context) {
    try {
        if (state_ != State::Appending ||
            documents_added_ != document_frequency_)
            throw milvus::SegcoreError(
                milvus::UnexpectedError,
                "Avocet posting encoder is incomplete or no longer writable");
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
AppendPostingList(BuildPayload& payload,
                  std::span<const uint32_t> documents,
                  std::optional<std::span<const uint64_t>> position_lengths,
                  milvus::OpContext* context) {
    PostingListEncoder encoder(
        payload, documents.size(), position_lengths.has_value(), context);
    const auto blocks = (documents.size() + kBlockSize - 1) / kBlockSize;
    if (position_lengths && position_lengths->size() != blocks)
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet position lengths disagree with posting blocks");

    for (size_t begin = 0; begin < documents.size(); begin += kBlockSize) {
        encoder.AddBlock(
            documents.subspan(
                begin, std::min(size_t{kBlockSize}, documents.size() - begin)),
            position_lengths
                ? std::optional((*position_lengths)[begin / kBlockSize])
                : std::nullopt,
            context);
    }

    return encoder.Finish(context);
}

}  // namespace avocet::detail

namespace avocet::extension {
using detail::BuildPayload;
using detail::AppendPostingList;
using detail::CheckCancelled;
using detail::DecodePostingBlock;
using detail::BitsetPostingBlock;
using detail::Region;
using detail::Read;
using detail::ReadLE;
using detail::Corrupt;
using detail::DirectoryGroupCount;
using detail::GroupEntrySize;
using detail::BlockHeaderSize;
using detail::kBlockSize;
using detail::kBlocksPerGroup;
using detail::kBlockHeaderSize;
using detail::kMaxBlockBodySize;

std::vector<uint8_t>
EncodePostingList(std::span<const uint32_t> documents,
                  std::optional<std::span<const uint64_t>> position_lengths,
                  milvus::OpContext* context) {
    BuildPayload payload;
    AppendPostingList(payload, documents, position_lengths, context);
    return payload.TakeHeapBytes(context);
}

PostingListInfo
InspectPostingList(std::span<const uint8_t> remaining,
                   uint64_t df,
                   bool with_positions,
                   milvus::OpContext* context) {
    CheckCancelled(context);
    const auto header_bytes = PostingListHeaderSize(df, with_positions);
    const auto blocks = ReadLE(remaining, 0, 4);
    if (header_bytes > remaining.size() ||
        blocks != (df + kBlockSize - 1) / kBlockSize)
        Corrupt(
            "Avocet posting inspection header is truncated or disagrees with "
            "DF");

    PostingListInfo result{
        header_bytes,
        0,
        0,
        with_positions ? std::optional<uint64_t>(0) : std::nullopt};
    const auto groups = DirectoryGroupCount(blocks);
    if (groups) {
        const auto last = header_bytes - GroupEntrySize(with_positions);
        result.max_docid = ReadLE(remaining, last, 4);
        result.bytes += ReadLE(remaining, last + 4, 4);
        if (with_positions)
            result.position_bytes = Read(remaining, last + 8, 8);
        if (result.bytes > remaining.size())
            Corrupt("Avocet posting inspection extent exceeds component");
    } else {
        const auto block_header = BlockHeaderSize(with_positions);
        uint64_t next_docid = 0;
        for (uint32_t block = 0; block < blocks; ++block) {
            CheckCancelled(context);
            if (result.bytes > remaining.size() ||
                remaining.size() - result.bytes < block_header)
                Corrupt("Avocet posting inspection block header is truncated");

            const auto offset = static_cast<size_t>(result.bytes);
            const uint64_t last = next_docid + ReadLE(remaining, offset, 4);
            const auto length = ReadLE(remaining, offset + 4, 2);
            const auto count = std::min(uint64_t{kBlockSize},
                                        df - uint64_t{block} * kBlockSize);
            if (last > UINT32_MAX || last + 1 - next_docid < count || !length ||
                length > kMaxBlockBodySize ||
                length > remaining.size() - offset - block_header)
                Corrupt(
                    "Avocet posting inspection block range or extent is "
                    "invalid");

            if (with_positions) {
                const auto positions = Read(remaining, offset + 6, 8);
                if (positions < 1 ||
                    positions > UINT64_MAX - *result.position_bytes)
                    Corrupt(
                        "Avocet posting inspection position length is invalid "
                        "or overflows");
                *result.position_bytes += positions;
            }

            result.bytes += block_header + length;
            result.max_docid = static_cast<uint32_t>(last);
            next_docid = last + 1;
        }
    }

    // The shared cursor validates the directory and decodes at most 256 docIDs for the real minimum.
    PostingCursor cursor(remaining.first(static_cast<size_t>(result.bytes)),
                         df,
                         result.max_docid,
                         result.position_bytes,
                         context);
    result.min_docid = cursor.Next().value_or(0);
    if (df && uint64_t{result.min_docid} + df - 1 > result.max_docid)
        Corrupt("Avocet posting inspection docID range cannot contain DF");
    CheckCancelled(context);
    return result;
}

size_t
PostingListHeaderSize(uint64_t df, bool with_positions) {
    if (df > (uint64_t{1} << 32))
        Corrupt("Avocet posting DF exceeds its coordinate domain");
    const auto blocks =
        static_cast<uint32_t>((df + kBlockSize - 1) / kBlockSize);
    return 4 + DirectoryGroupCount(blocks) * GroupEntrySize(with_positions);
}

PostingListLayout::PostingListLayout(std::span<const uint8_t> header,
                                     uint64_t list_bytes,
                                     uint64_t df,
                                     uint32_t max_docid,
                                     std::optional<uint64_t> position_bytes,
                                     milvus::OpContext* context)
    : header_(header),
      list_bytes_(list_bytes),
      document_frequency_(df),
      max_docid_(max_docid),
      block_count_(ReadLE(header, 0, 4)),
      position_bytes_(position_bytes) {
    CheckCancelled(context);
    const auto extra = position_bytes ? 8u : 0u;
    const auto group_entry = GroupEntrySize(position_bytes.has_value());
    if (header.size() !=
            PostingListHeaderSize(df, position_bytes.has_value()) ||
        list_bytes < header.size() ||
        block_count_ != (df + kBlockSize - 1) / kBlockSize ||
        (df != 0 && df - 1 > max_docid)) {
        Corrupt(
            "Avocet posting list header, count or maximum docID is invalid");
    }

    const auto payload_size = list_bytes - header.size();
    if (df == 0) {
        if (payload_size != 0 || max_docid != 0 ||
            position_bytes.value_or(0) != 0)
            Corrupt("Avocet empty posting list has payload or maximum docID");
        return;
    }
    if (payload_size > UINT32_MAX ||
        payload_size < uint64_t{block_count_} * (7 + extra) ||
        payload_size > uint64_t{block_count_} * (1091 + extra)) {
        Corrupt("Avocet posting list payload length is invalid");
    }
    if (position_bytes && *position_bytes < block_count_)
        Corrupt("Avocet positions extent is too short for posting documents");

    uint64_t previous_position_end = 0;
    int64_t previous_last = -1;
    uint32_t previous_end = 0;
    const auto groups = DirectoryGroupCount(block_count_);
    for (uint32_t group = 0; group < groups; ++group) {
        if (group % 1024 == 0)
            CheckCancelled(context);
        const size_t offset = 4 + group * group_entry;
        const auto last = ReadLE(header, offset, 4);
        const auto end = ReadLE(header, offset + 4, 4);
        const auto blocks =
            std::min(kBlocksPerGroup, block_count_ - group * kBlocksPerGroup);
        const auto rank = uint64_t{group} * kBlocksPerGroup * kBlockSize;
        const auto count = std::min(uint64_t{blocks} * kBlockSize, df - rank);
        if (last <= previous_last ||
            static_cast<uint64_t>(last - previous_last) < count ||
            last > max_docid || end <= previous_end || end > payload_size ||
            end - previous_end < blocks * (7 + extra) ||
            end - previous_end > blocks * (1091 + extra)) {
            Corrupt("Avocet posting group range or extent is invalid");
        }

        if (position_bytes) {
            const auto position_end = Read(header, offset + 8, 8);
            if (position_end < previous_position_end ||
                position_end > *position_bytes ||
                position_end - previous_position_end < blocks)
                Corrupt("Avocet posting position directory extent is invalid");
            previous_position_end = position_end;
        }
        previous_last = last;
        previous_end = end;
    }

    if (groups != 0 &&
        (previous_last != max_docid || previous_end != payload_size ||
         (position_bytes && previous_position_end != *position_bytes))) {
        Corrupt("Avocet posting directory does not cover its list");
    }
    CheckCancelled(context);
}

size_t
PostingListLayout::GroupCount() const noexcept {
    return (block_count_ + kBlocksPerGroup - 1) / kBlocksPerGroup;
}

PostingGroup
PostingListLayout::Group(size_t index) const {
    if (index >= GroupCount()) {
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet posting group index is out of bounds");
    }
    if (block_count_ <= kBlocksPerGroup) {
        return {header_.size(),
                list_bytes_ - header_.size(),
                document_frequency_,
                -1,
                max_docid_};
    }

    const auto group_entry = GroupEntrySize(position_bytes_.has_value());
    const int64_t previous =
        index == 0 ? -1
                   : static_cast<int64_t>(
                         ReadLE(header_, 4 + (index - 1) * group_entry, 4));
    const auto begin =
        index == 0 ? 0 : ReadLE(header_, 4 + (index - 1) * group_entry + 4, 4);
    const auto end = ReadLE(header_, 4 + index * group_entry + 4, 4);
    const auto count =
        std::min(uint64_t{kBlocksPerGroup} * kBlockSize,
                 document_frequency_ - index * kBlocksPerGroup * kBlockSize);
    return {header_.size() + begin,
            end - begin,
            count,
            previous,
            ReadLE(header_, 4 + index * group_entry, 4)};
}

std::optional<Region>
PostingListLayout::GroupPositions(size_t index) const {
    if (index >= GroupCount())
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet posting group index is out of bounds");
    if (!position_bytes_)
        return std::nullopt;
    if (block_count_ <= kBlocksPerGroup)
        return Region{0, *position_bytes_};

    const auto size = GroupEntrySize(true);
    const auto begin = index ? Read(header_, 12 + (index - 1) * size, 8) : 0;
    const auto end = Read(header_, 12 + index * size, 8);
    return Region{begin, end - begin};
}

PostingCursor::PostingCursor(std::span<const uint8_t> bytes,
                             uint64_t df,
                             uint32_t max_docid,
                             std::optional<uint64_t> position_bytes,
                             milvus::OpContext* context)
    : bytes_(bytes),
      document_frequency_(df),
      max_docid_(max_docid),
      block_count_(ReadLE(bytes, 0, 4)),
      blocks_offset_(PostingListHeaderSize(df, position_bytes.has_value())),
      next_offset_(blocks_offset_),
      position_end_(position_bytes) {
    if (blocks_offset_ > bytes.size())
        Corrupt("Avocet posting group directory is truncated");
    (void)PostingListLayout(bytes.first(blocks_offset_),
                            bytes.size(),
                            df,
                            max_docid,
                            position_bytes,
                            context);
}

PostingCursor::PostingCursor(uint32_t document) noexcept
    : document_frequency_(1),
      max_docid_(document),
      block_count_(1),
      blocks_offset_(0),
      next_offset_(0) {
}

PostingCursor
PostingCursor::FromGroup(std::span<const uint8_t> bytes,
                         const PostingGroup& group,
                         std::optional<Region> positions) {
    if (bytes.size() != group.length)
        Corrupt("Avocet posting group buffer length is invalid");
    return PostingCursor(bytes,
                         group.document_frequency,
                         group.max_docid,
                         group.previous_docid,
                         positions);
}

PostingCursor::PostingCursor(std::span<const uint8_t> bytes,
                             uint64_t df,
                             uint32_t max_docid,
                             int64_t previous_docid,
                             std::optional<Region> positions)
    : bytes_(bytes),
      document_frequency_(df),
      max_docid_(max_docid),
      block_count_(0),
      blocks_offset_(0),
      next_offset_(0),
      previous_(previous_docid) {
    if (df == 0 || df > uint64_t{kBlocksPerGroup} * kBlockSize ||
        previous_docid < -1 || previous_docid >= max_docid ||
        static_cast<uint64_t>(max_docid - previous_docid) < df) {
        Corrupt("Avocet posting group count or coordinate range is invalid");
    }

    block_count_ = static_cast<uint32_t>((df + kBlockSize - 1) / kBlockSize);
    const auto extra = positions ? 8u : 0u;
    if (positions) {
        if (positions->length > UINT64_MAX - positions->offset ||
            positions->length < block_count_)
            Corrupt("Avocet posting group's position range is invalid");
        next_position_offset_ = positions->offset;
        position_end_ = positions->offset + positions->length;
    }
    if (bytes.size() < uint64_t{block_count_} * (7 + extra) ||
        bytes.size() > uint64_t{block_count_} * (1091 + extra)) {
        Corrupt("Avocet posting group payload length is invalid");
    }
}

bool
PostingCursor::LoadAtLeast(uint32_t target, bool seek) {
    bitset_.reset();
    buffered_ = 0;
    position_ = 0;

    // Encoded constructors reject empty bytes; only the inline docID uses this state.
    if (bytes_.empty() && document_frequency_ == 1) {
        if (next_block_ == block_count_)
            return false;
        next_block_ = block_count_;
        decoded_[0] = max_docid_;
        buffered_ = target <= max_docid_ ? 1 : 0;
        return buffered_ != 0;
    }

    const auto group_entry = GroupEntrySize(position_end_.has_value());
    const auto block_header = BlockHeaderSize(position_end_.has_value());
    while (next_block_ < block_count_) {
        const auto group = next_block_ / kBlocksPerGroup;
        const bool has_groups = block_count_ > kBlocksPerGroup;
        const auto group_end =
            has_groups ? blocks_offset_ +
                             ReadLE(bytes_, 4 + group * group_entry + 4, 4)
                       : bytes_.size();
        const auto group_last = has_groups
                                    ? ReadLE(bytes_, 4 + group * group_entry, 4)
                                    : max_docid_;
        if (next_offset_ > group_end ||
            group_end - next_offset_ < block_header) {
            Corrupt("Avocet posting block header exceeds its group");
        }

        // The complete header is within the validated group extent above.
        const auto* header = bytes_.data() + next_offset_;
        const uint64_t last =
            static_cast<uint64_t>(previous_ + 1) +
            folly::Endian::little(folly::loadUnaligned<uint32_t>(header));
        const auto length =
            folly::Endian::little(folly::loadUnaligned<uint16_t>(header + 4));
        const size_t body_offset = next_offset_ + block_header;
        const auto count =
            std::min(uint64_t{kBlockSize},
                     document_frequency_ -
                         static_cast<uint64_t>(next_block_) * kBlockSize);
        if (last > group_last ||
            last + 1 - static_cast<uint64_t>(previous_ + 1) < count ||
            length == 0 || length > kMaxBlockBodySize ||
            length > group_end - body_offset) {
            Corrupt("Avocet posting block range or extent is invalid");
        }

        const size_t end = body_offset + length;
        const bool final_in_group = (next_block_ + 1) % kBlocksPerGroup == 0 ||
                                    next_block_ + 1 == block_count_;
        if (final_in_group && (end != group_end || last != group_last)) {
            Corrupt("Avocet posting block disagrees with group endpoint");
        }
        if (!final_in_group && (end >= group_end || last >= group_last)) {
            Corrupt("Avocet posting block leaves no space for the next block");
        }

        if (position_end_) {
            const auto group_position_end =
                has_groups ? Read(bytes_, 12 + group * group_entry, 8)
                           : *position_end_;
            const auto position_length = folly::Endian::little(
                folly::loadUnaligned<uint64_t>(header + 6));
            if (next_position_offset_ > group_position_end ||
                position_length < 1 ||
                position_length > group_position_end - next_position_offset_)
                Corrupt("Avocet posting block position length is invalid");
            const auto position_end = next_position_offset_ + position_length;
            if ((final_in_group && position_end != group_position_end) ||
                (!final_in_group && position_end >= group_position_end))
                Corrupt(
                    "Avocet posting block position range disagrees with "
                    "directory");
            next_position_offset_ = position_end;
            current_position_length_ = position_length;
        }

        const auto previous = previous_;
        previous_ = last;
        next_offset_ = end;
        ++next_block_;

        if (last >= target) {
            if (seek) {
                bitset_ = BitsetPostingBlock::TryOpen(
                    bytes_.subspan(body_offset, length), previous, last, count);
                if (bitset_) {
                    bitset_seeks_ = 1;
                    const auto hit = *bitset_->Seek(target);
                    position_ = hit.second;
                    buffered_ = position_ + 1;
                    decoded_[position_] = hit.first;
                    return true;
                }
            }

            DecodePostingBlock(bytes_.subspan(body_offset, length),
                               previous,
                               static_cast<uint32_t>(last),
                               std::span(decoded_).first(count));
            buffered_ = count;
            position_ =
                std::lower_bound(
                    decoded_.begin(), decoded_.begin() + buffered_, target) -
                decoded_.begin();
            return true;
        }
    }
    return false;
}

std::optional<uint32_t>
PostingCursor::Next() {
    Materialize();

    if (position_ < buffered_) {
        ++position_;
    }
    if (position_ == buffered_) {
        LoadAtLeast(0);
    }
    return Current();
}

std::span<const uint32_t>
PostingCursor::NextBatch() {
    Materialize();
    if (position_ < buffered_)
        ++position_;
    if (position_ == buffered_ && !LoadAtLeast(0))
        return {};

    const auto result =
        std::span(decoded_).subspan(position_, buffered_ - position_);
    position_ = buffered_ - 1;
    return result;
}

const uint32_t*
PostingCursor::SeekRemaining(uint32_t target) {
    if (bitset_) {
        // A compressed block exposes only its current hit to the inline fast path.
        position_ = buffered_ - 1;
        // Sparse probes stay compressed; repeated probes amortize a full block decode.
        if (target <= bitset_->LastDocument() && ++bitset_seeks_ >= 8) {
            Materialize();
            return Seek(target);
        }
        if (const auto hit = bitset_->Seek(target)) {
            position_ = hit->second;
            buffered_ = position_ + 1;
            decoded_[position_] = hit->first;
            return &decoded_[position_];
        }
        bitset_.reset();
        buffered_ = position_ = 0;
    }

    if (position_ < buffered_) {
        position_ = std::lower_bound(decoded_.begin() + position_,
                                     decoded_.begin() + buffered_,
                                     target) -
                    decoded_.begin();
        if (position_ < buffered_) {
            return &decoded_[position_];
        }
    }

    if (next_block_ == block_count_ || target > max_docid_) {
        next_block_ = block_count_;
        buffered_ = position_ = 0;
        return nullptr;
    }

    // Skip whole groups by their maxima, then scan only the selected group's block headers.
    if (block_count_ > kBlocksPerGroup) {
        const auto group_entry = GroupEntrySize(position_end_.has_value());
        uint32_t begin = 0;
        uint32_t end = DirectoryGroupCount(block_count_);
        while (begin < end) {
            const auto middle = begin + (end - begin) / 2;
            if (ReadLE(bytes_, 4 + middle * group_entry, 4) < target) {
                begin = middle + 1;
            } else {
                end = middle;
            }
        }

        const uint32_t block = begin * kBlocksPerGroup;
        if (block > next_block_) {
            next_block_ = block;
            previous_ = ReadLE(bytes_, 4 + (begin - 1) * group_entry, 4);
            next_offset_ = blocks_offset_ +
                           ReadLE(bytes_, 4 + (begin - 1) * group_entry + 4, 4);
            if (position_end_)
                next_position_offset_ =
                    Read(bytes_, 12 + (begin - 1) * group_entry, 8);
        }
    }

    LoadAtLeast(target, true);
    return position_ < buffered_ ? &decoded_[position_] : nullptr;
}

void
PostingCursor::Materialize() {
    if (!bitset_)
        return;
    bitset_->Decode(decoded_);
    buffered_ = decoded_.size();
    bitset_.reset();
}

}  // namespace avocet::extension
