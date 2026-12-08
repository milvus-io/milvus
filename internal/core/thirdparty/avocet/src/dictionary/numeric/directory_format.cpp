// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/numeric/directory_format.h"
#include "posting/term_descriptor_codec.h"
#include "base/byte_codec.h"
#include "base/error.h"

#include <algorithm>
#include <bit>
#include <cstring>
#include <type_traits>
#include "common/EasyAssert.h"
#include "base/context.h"

namespace avocet::detail {
namespace {
constexpr uint16_t kTermsPerBlock = 512;
using byte_codec::Append;
using byte_codec::Read;

template <class BlockAt>
void
ValidateDirectory(uint64_t documents,
                  uint64_t terms,
                  uint64_t dictionary_bytes,
                  uint64_t posting_bytes,
                  size_t count,
                  BlockAt block_at,
                  NumericKeyType key_type,
                  std::optional<int64_t> max_key,
                  bool compact_descriptors,
                  milvus::ErrorCode code,
                  milvus::OpContext* context = nullptr) {
    CheckCancelled(context);
    if (!KnownKeyType(key_type) || documents > (uint64_t{1} << 32) ||
        count > UINT32_MAX || terms < count ||
        terms > uint64_t{count} * kTermsPerBlock ||
        (documents == 0 && terms != 0) ||
        (terms == 0 && (dictionary_bytes != 0 || posting_bytes != 0)) ||
        dictionary_bytes <
            (compact_descriptors ? count * 32 : count * 19 + terms * 13) ||
        (compact_descriptors && !max_key) ||
        (max_key && (terms == 0 || !KeyInDomain(*max_key, key_type)))) {
        ThrowError(code, "Avocet directory counts or byte sizes are invalid");
    }

    uint64_t end = 0;
    int64_t previous = 0;
    for (size_t i = 0; i < count; ++i) {
        if (i % 4096 == 0)
            CheckCancelled(context);
        const auto b = block_at(i);
        if (!KeyInDomain(b.first_key, key_type) || b.region.offset != end ||
            b.region.length < 32 || b.region.length > 65536 ||
            end > dictionary_bytes ||
            b.region.length > dictionary_bytes - end ||
            (i != 0 && b.first_key <= previous)) {
            ThrowError(code,
                       "Avocet directory block order or reference is invalid");
        }
        end += b.region.length;
        previous = b.first_key;
    }

    if (end != dictionary_bytes)
        ThrowError(code, "Avocet directory does not cover dictionary bytes");
    if (max_key && *max_key < previous)
        ThrowError(code, "Avocet directory maximum precedes its last block");
}

// Read an unaligned little-endian key word without eight scalar byte loads.
uint64_t
KeyWord(std::span<const uint8_t> bytes, size_t offset) {
    if constexpr (std::endian::native != std::endian::little)
        return Read(bytes, offset, 8);
    if (offset > bytes.size() || bytes.size() - offset < 8)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet numeric key word is truncated");
    uint64_t value;
    std::memcpy(&value, bytes.data() + offset, sizeof(value));
    return value;
}

// Borrow packed bits directly; a key can straddle nine bytes at width 63.
uint64_t
Delta(std::span<const uint8_t> bytes,
      size_t index,
      unsigned width,
      size_t column) {
    const auto bit = index * width;
    const unsigned shift = bit % 8;
    const auto offset = column + bit / 8;

    // Every valid column has at least one 13-byte descriptor after it; mask
    // lookahead bits so the fixed-width load needs no variable byte loop.
    auto value = KeyWord(bytes, offset) >> shift;
    if (shift + width > 64)
        value |= uint64_t{bytes[offset + 8]} << (64 - shift);
    return value & ((uint64_t{1} << width) - 1);
}

uint64_t
Delta(std::span<const uint8_t> bytes, size_t index) {
    return Delta(bytes, index, bytes[19], 20 + ((bytes[10] & 4) != 0));
}

// The validated block owns no decoded key array.
int64_t
Key(std::span<const uint8_t> bytes, size_t index) {
    if ((bytes[10] & 1) == 0)
        return std::bit_cast<int64_t>(KeyWord(bytes, 11 + index * 8));
    const unsigned shift = (bytes[10] & 4) ? bytes[20] : 0;
    return std::bit_cast<int64_t>(KeyWord(bytes, 11) +
                                  (Delta(bytes, index) << shift));
}

// Binary-search a validated key column, with block constants outside the loop.
size_t
LowerBoundKeys(std::span<const uint8_t> bytes,
               int64_t key,
               size_t begin,
               size_t end) {
    const auto search = [&](auto key_at) {
        while (begin < end) {
            const auto middle = begin + (end - begin) / 2;
            if (key_at(middle) < key)
                begin = middle + 1;
            else
                end = middle;
        }
        return begin;
    };
    if (!(bytes[10] & 1))
        return search([&](size_t i) {
            return std::bit_cast<int64_t>(KeyWord(bytes, 11 + i * 8));
        });

    // Dispatch once so block constants stay outside the binary-search loop.
    const auto base = KeyWord(bytes, 11);
    const unsigned width = bytes[19];
    const bool shifted = (bytes[10] & 4) != 0;
    const unsigned shift = shifted ? bytes[20] : 0;
    const size_t column = 20 + shifted;
    return search([&](size_t i) {
        return std::bit_cast<int64_t>(
            base + (Delta(bytes, i, width, column) << shift));
    });
}

// Validate column extent before any indexed access or descriptor parsing.
size_t
ValidateKeys(std::span<const uint8_t> bytes, size_t count) {
    const auto length = Read(bytes, 2, 8);
    const auto codec = Read(bytes, 10, 1);
    if (codec > 7 || codec == 4 || codec == 6)
        ThrowError(milvus::Unsupported,
                   "Avocet numeric key codec is unsupported");
    if (length > bytes.size() - 10)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet numeric key column is truncated");

    if ((codec & 1) == 0) {
        if (length != 1 + count * 8)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet raw key column length is invalid");
    } else {
        const auto width = Read(bytes, 19, 1);
        const bool shifted = (codec & 4) != 0;
        const auto shift = shifted ? Read(bytes, 20, 1) : 0;
        if (width == 0 || width > 63 ||
            (shifted && (shift == 0 || shift > 63 || width + shift > 64)) ||
            length != 10 + shifted + (count * width + 7) / 8 ||
            length >= 1 + count * 8)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet packed key column length or width is invalid");

        const auto remaining = count * width % 8;
        if ((remaining && (bytes[9 + length] >> remaining) != 0) ||
            Delta(bytes, 0) != 0 ||
            std::bit_width(Delta(bytes, count - 1)) != width)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet packed key column is not canonical");

        const auto base = Read(bytes, 11, 8) ^ (uint64_t{1} << 63);
        if (shifted) {
            bool has_odd_delta = false;
            for (size_t i = 1; i < count && !has_odd_delta; ++i)
                has_odd_delta = (Delta(bytes, i) & 1) != 0;
            if (!has_odd_delta ||
                length >= 10 + (count * (width + shift) + 7) / 8)
                ThrowError(
                    milvus::DataFormatBroken,
                    "Avocet shifted key column is not canonical or smaller");
        }

        // Intermediate overflow also violates the strict key ordering below.
        if ((Delta(bytes, count - 1) << shift) > UINT64_MAX - base)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet packed key overflows its signed domain");
    }
    return 10 + length;
}
}  // namespace

std::vector<uint8_t>
EncodeDirectory(const IndexDirectory& d) {
    if (!IsSortedDictionary(d.kind))
        ThrowError(milvus::UnexpectedError,
                   "Avocet numeric directory kind is invalid");
    ValidateDirectory(
        d.document_count,
        d.term_count,
        d.dictionary_bytes,
        d.posting_bytes,
        d.blocks.size(),
        [&](size_t i) { return d.blocks[i]; },
        d.key_type,
        d.max_key,
        d.compact_descriptors || d.shifted_keys,
        milvus::UnexpectedError);

    std::vector<uint8_t> bytes;
    bytes.reserve(kIndexDirectoryHeaderBytes + d.blocks.size() * 24 +
                  (d.max_key ? 8 : 0));
    AppendDirectoryPrefix(bytes,
                          d,
                          static_cast<uint8_t>(d.key_type),
                          d.shifted_keys          ? 4
                          : d.compact_descriptors ? 3
                          : d.max_key             ? 2
                                                  : 1,
                          d.kind);
    Append(bytes, d.blocks.size(), 4);

    for (const auto& b : d.blocks) {
        Append(bytes, b.region.offset, 8);
        Append(bytes, b.region.length, 8);
    }

    for (const auto& b : d.blocks)
        Append(bytes, std::bit_cast<uint64_t>(b.first_key), 8);
    if (d.max_key)
        Append(bytes, std::bit_cast<uint64_t>(*d.max_key), 8);
    return bytes;
}

uint64_t
DirectoryEncodedSize(std::span<const uint8_t> bytes) {
    const auto kind = ValidateDirectoryHeader(bytes, 4, std::nullopt);
    if (!IsSortedDictionary(kind) ||
        !KnownKeyType(static_cast<NumericKeyType>(Read(bytes, 13, 1))))
        ThrowError(milvus::Unsupported,
                   "Avocet numeric directory kind or key type is unsupported");
    return kIndexDirectoryHeaderBytes + Read(bytes, 48, 4) * 24 +
           (Read(bytes, 8, 4) >= 2 ? 8 : 0);
}

IndexDirectory
DecodeDirectory(std::span<const uint8_t> bytes) {
    const IndexDirectoryView view(bytes);
    IndexDirectory d{view.DocumentCount(),
                     view.TermCount(),
                     view.DictionaryBytes(),
                     view.PostingBytes(),
                     {},
                     view.KeyType(),
                     view.MaxKey(),
                     view.Kind(),
                     view.CompactDescriptors(),
                     view.ShiftedKeys()};

    d.blocks.reserve(view.BlockCount());
    for (size_t i = 0; i < view.BlockCount(); ++i)
        d.blocks.push_back(view.Block(i));
    return d;
}

IndexDirectoryView::IndexDirectoryView(std::span<const uint8_t> bytes,
                                       milvus::OpContext* context)
    : bytes_(bytes) {
    if (bytes.size() != DirectoryEncodedSize(bytes))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet index directory length disagrees with block count");

    document_count_ = Read(bytes, 16, 8);
    term_count_ = Read(bytes, 24, 8);
    dictionary_bytes_ = Read(bytes, 32, 8);
    posting_bytes_ = Read(bytes, 40, 8);
    block_count_ = Read(bytes, 48, 4);

    ValidateDirectory(
        document_count_,
        term_count_,
        dictionary_bytes_,
        posting_bytes_,
        block_count_,
        [this](size_t i) { return Block(i); },
        KeyType(),
        MaxKey(),
        CompactDescriptors(),
        milvus::DataFormatBroken,
        context);
}

NumericKeyType
IndexDirectoryView::KeyType() const noexcept {
    return static_cast<NumericKeyType>(bytes_[13]);
}

uint64_t
IndexDirectoryView::DocumentCount() const noexcept {
    return document_count_;
}

uint64_t
IndexDirectoryView::TermCount() const noexcept {
    return term_count_;
}

uint64_t
IndexDirectoryView::DictionaryBytes() const noexcept {
    return dictionary_bytes_;
}

uint64_t
IndexDirectoryView::PostingBytes() const noexcept {
    return posting_bytes_;
}

size_t
IndexDirectoryView::BlockCount() const noexcept {
    return block_count_;
}

std::optional<int64_t>
IndexDirectoryView::MaxKey() const {
    return bytes_[8] >= 2 ? std::optional{std::bit_cast<int64_t>(
                                Read(bytes_, bytes_.size() - 8, 8))}
                          : std::nullopt;
}

DictionaryBlock
IndexDirectoryView::Block(size_t index) const {
    if (index >= block_count_)
        ThrowError(milvus::UnexpectedError,
                   "Avocet directory block index is out of bounds");
    return {std::bit_cast<int64_t>(
                Read(bytes_,
                     kIndexDirectoryHeaderBytes + block_count_ * 16 + index * 8,
                     8)),
            {Read(bytes_, kIndexDirectoryHeaderBytes + index * 16, 8),
             Read(bytes_, kIndexDirectoryHeaderBytes + index * 16 + 8, 8)}};
}

std::optional<size_t>
IndexDirectoryView::FindBlock(int64_t key) const {
    size_t begin = 0, end = block_count_;
    while (begin < end) {
        const auto middle = begin + (end - begin) / 2;
        const auto first = std::bit_cast<int64_t>(
            Read(bytes_,
                 kIndexDirectoryHeaderBytes + block_count_ * 16 + middle * 8,
                 8));
        if (first <= key)
            begin = middle + 1;
        else
            end = middle;
    }
    return begin == 0 ? std::nullopt : std::optional<size_t>{begin - 1};
}

std::pair<size_t, bool>
IndexDirectoryView::ResidentLowerBound(std::span<const uint8_t> dictionary,
                                       int64_t key) const {
    const auto block_bytes = [&](size_t block) {
        const auto offset = kIndexDirectoryHeaderBytes + block * 16;
        return dictionary.subspan(Read(bytes_, offset, 8),
                                  Read(bytes_, offset + 8, 8));
    };
    const auto result = [&](size_t ordinal) {
        return std::pair{
            ordinal,
            ordinal < term_count_ && Key(block_bytes(ordinal / kTermsPerBlock),
                                         ordinal % kTermsPerBlock) == key};
    };

    size_t begin = 0, end = term_count_;
    while (begin < end) {
        const auto block = begin / kTermsPerBlock;
        if (block == (end - 1) / kTermsPerBlock)
            return result(block * kTermsPerBlock +
                          LowerBoundKeys(block_bytes(block),
                                         key,
                                         begin % kTermsPerBlock,
                                         (end - 1) % kTermsPerBlock + 1));

        const auto middle = begin + (end - begin) / 2;
        if (Key(block_bytes(middle / kTermsPerBlock), middle % kTermsPerBlock) <
            key)
            begin = middle + 1;
        else
            end = middle;
    }
    return result(begin);
}

std::vector<uint8_t>
EncodeInt64Block(std::span<const TermDescriptor> terms,
                 uint64_t documents,
                 uint64_t posting_bytes) {
    if (terms.empty() || terms.size() > kTermsPerBlock) {
        ThrowError(milvus::UnexpectedError,
                   "Avocet dictionary block term count is invalid");
    }

    size_t descriptor_bytes = 0;
    for (size_t i = 0; i < terms.size(); ++i) {
        ValidateTerm(
            terms[i], documents, posting_bytes, milvus::UnexpectedError);
        if (i != 0 && terms[i].key <= terms[i - 1].key)
            ThrowError(milvus::UnexpectedError,
                       "Avocet block keys must increase");
        descriptor_bytes += DescriptorBytes(terms[i].document_frequency);
    }

    const auto base = std::bit_cast<uint64_t>(terms.front().key);
    unsigned width =
        std::bit_width(std::bit_cast<uint64_t>(terms.back().key) - base);
    auto packed_bytes = 10 + (terms.size() * width + 7) / 8;

    // Common trailing zero bits in every delta can be stored once as a shift.
    uint64_t combined = 0;
    for (const auto& term : terms)
        combined |= std::bit_cast<uint64_t>(term.key) - base;
    unsigned shift = combined ? std::countr_zero(combined) : 0;
    const auto shifted_bytes = 11 + (terms.size() * (width - shift) + 7) / 8;
    if (shift && shifted_bytes < std::min(packed_bytes, 1 + terms.size() * 8)) {
        width -= shift;
        packed_bytes = shifted_bytes;
    } else {
        shift = 0;
    }
    const bool packed = packed_bytes < 1 + terms.size() * 8;
    const auto column_bytes = packed ? packed_bytes : 1 + terms.size() * 8;

    // Choose key and posting-metadata compression independently; neither should expand its column.
    const auto descriptors =
        EncodePostingDescriptors(terms, documents, posting_bytes);
    const bool compact = descriptors.size() < descriptor_bytes;
    if (compact)
        descriptor_bytes = descriptors.size();

    std::vector<uint8_t> bytes;
    bytes.reserve(10 + column_bytes + descriptor_bytes);
    Append(bytes, terms.size(), 2);
    Append(bytes, column_bytes, 8);
    Append(bytes, (packed ? 1 : 0) | (compact ? 2 : 0) | (shift ? 4 : 0), 1);

    if (packed) {
        Append(bytes, base, 8);
        Append(bytes, width, 1);
        if (shift)
            Append(bytes, shift, 1);
        bytes.resize(10 + column_bytes, 0);
        for (size_t i = 0; i < terms.size(); ++i) {
            const auto delta =
                (std::bit_cast<uint64_t>(terms[i].key) - base) >> shift;
            size_t bit = i * width;
            for (unsigned consumed = 0; consumed < width;) {
                const unsigned bit_offset = bit % 8;
                const unsigned take =
                    std::min(8 - bit_offset, width - consumed);
                bytes[20 + (shift != 0) + bit / 8] |=
                    ((delta >> consumed) & ((1u << take) - 1)) << bit_offset;
                bit += take;
                consumed += take;
            }
        }
    } else {
        for (const auto& term : terms)
            Append(bytes, std::bit_cast<uint64_t>(term.key), 8);
    }

    if (compact)
        bytes.insert(bytes.end(), descriptors.begin(), descriptors.end());
    else
        for (const auto& term : terms) AppendDescriptor(bytes, term);
    return bytes;
}

Int64BlockView::Int64BlockView(std::span<const uint8_t> bytes,
                               uint64_t documents,
                               uint64_t posting_bytes,
                               NumericKeyType key_type)
    : bytes_(bytes), term_count_(static_cast<uint16_t>(Read(bytes, 0, 2))) {
    if (bytes.size() > 65536 || term_count_ == 0 ||
        term_count_ > kTermsPerBlock) {
        ThrowError(milvus::DataFormatBroken,
                   "Avocet dictionary block header is invalid");
    }

    size_t cursor = ValidateKeys(bytes, term_count_);
    if (bytes[10] & 2)
        compact_.emplace(
            bytes.subspan(cursor), term_count_, documents, posting_bytes);

    int64_t previous = 0;
    for (size_t i = 0; i < term_count_; ++i) {
        const auto key = Key(bytes, i);
        if (!KeyInDomain(key, key_type))
            ThrowError(milvus::DataFormatBroken,
                       "Avocet block key is outside its logical type");
        if (i != 0 && key <= previous)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet block keys are not ordered");
        if (!compact_)
            ValidateTerm(ParseDescriptor(bytes, cursor, key),
                         documents,
                         posting_bytes,
                         milvus::DataFormatBroken);
        previous = key;
    }

    if (!compact_ && cursor != bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet dictionary block has trailing bytes");
}

Int64BlockView::Int64BlockView(std::span<const uint8_t> validated_bytes)
    : bytes_(validated_bytes),
      term_count_(static_cast<uint16_t>(Read(validated_bytes, 0, 2))) {
    if (bytes_[10] & 2)
        compact_ = PostingDescriptorView(
            bytes_.subspan(10 + Read(bytes_, 2, 8)), term_count_);
}

size_t
Int64BlockView::TermCount() const noexcept {
    return term_count_;
}

int64_t
Int64BlockView::FirstKey() const {
    return Key(bytes_, 0);
}

int64_t
Int64BlockView::LastKey() const {
    return Key(bytes_, term_count_ - 1);
}

size_t
Int64BlockView::LowerBound(int64_t key) const {
    return LowerBoundKeys(bytes_, key, 0, term_count_);
}

std::optional<TermDescriptor>
Int64BlockView::Find(int64_t key) const {
    const auto begin = LowerBound(key);
    if (begin == term_count_ || Key(bytes_, begin) != key)
        return {};
    return DescriptorAt(begin, key);
}

TermDescriptor
Int64BlockView::DescriptorAt(size_t ordinal, int64_t key) const {
    if (compact_)
        return compact_->At(ordinal, key);
    size_t cursor = 10 + Read(bytes_, 2, 8);
    for (size_t i = 0; i < ordinal; ++i)
        (void)ParseDescriptor(bytes_, cursor, int64_t{0});
    return ParseDescriptor(bytes_, cursor, key);
}

Int64BlockView::RangeCursor::RangeCursor(
    std::span<const uint8_t> bytes,
    size_t begin,
    size_t end,
    std::optional<PostingDescriptorView> compact)
    : bytes_(bytes),
      next_(begin),
      end_(end),
      descriptor_(10 + Read(bytes, 2, 8)),
      compact_(std::move(compact)) {
    if (!compact_)
        for (size_t i = 0; i < begin; ++i)
            (void)ParseDescriptor(bytes_, descriptor_, int64_t{0});
}

Int64BlockView::RangeCursor
Int64BlockView::Select(const avocet::Range<int64_t>& range) const {
    auto first = range.lower ? LowerBound(range.lower->value) : size_t{0};
    auto last =
        range.upper ? LowerBound(range.upper->value) : size_t{term_count_};
    if (range.lower && !range.lower->inclusive && first < term_count_ &&
        Key(bytes_, first) == range.lower->value)
        ++first;
    if (range.upper && range.upper->inclusive && last < term_count_ &&
        Key(bytes_, last) == range.upper->value)
        ++last;
    if (first >= last)
        return RangeCursor(bytes_, 0, 0, compact_);
    return SelectOrdinals(first, last);
}

Int64BlockView::RangeCursor
Int64BlockView::SelectOrdinals(size_t begin, size_t end) const {
    return RangeCursor(bytes_, begin, end, compact_);
}

std::optional<TermDescriptor>
Int64BlockView::RangeCursor::Next() {
    if (next_ == end_)
        return std::nullopt;
    if (compact_) {
        const auto ordinal = next_++;
        return compact_->At(ordinal, Key(bytes_, ordinal));
    }
    return ParseDescriptor(bytes_, descriptor_, Key(bytes_, next_++));
}

// Scan the selected docID column without constructing unused keys and descriptors.
bool
Int64BlockView::TryUnionSingletons(RangeCursor& cursor,
                                   std::span<uint64_t> bitmap,
                                   milvus::OpContext* context) const {
    if (!compact_ || compact_->columns_[0].base != 0 ||
        compact_->columns_[0].width != 0)
        return false;

    const auto column = compact_->columns_[1];
    const auto bytes = compact_->bytes_;
    const auto row_bytes = compact_->row_bytes_;
    const auto end = cursor.end_;
    const auto collect = [&](auto width) {
        for (size_t ordinal = cursor.next_; ordinal < end; ++ordinal) {
            CheckCancelled(context);
            const auto row = 45 + ordinal * row_bytes;
            const auto document =
                column.base + Read(bytes, row + column.offset, width);
            bitmap[document / 64] |= uint64_t{1} << (document % 64);
        }
    };
    switch (column.width) {
        case 0:
            collect(std::integral_constant<unsigned, 0>{});
            break;
        case 1:
            collect(std::integral_constant<unsigned, 1>{});
            break;
        case 2:
            collect(std::integral_constant<unsigned, 2>{});
            break;
        case 3:
            collect(std::integral_constant<unsigned, 3>{});
            break;
        case 4:
            collect(std::integral_constant<unsigned, 4>{});
            break;
        default:
            collect(column.width);
            break;
    }
    cursor.next_ = end;
    return true;
}

Int64BlockView
IndexDirectoryView::DecodeBlock(size_t block_index,
                                std::span<const uint8_t> bytes) const {
    const auto block = Block(block_index);
    if (bytes.size() > 10 &&
        (bytes[10] == 2 || bytes[10] == 3 || bytes[10] == 7) &&
        !CompactDescriptors())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet compact descriptors require a v3 directory");
    if (bytes.size() > 10 && (bytes[10] == 5 || bytes[10] == 7) &&
        !ShiftedKeys())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet shifted keys require a v4 directory");

    const Int64BlockView view(
        bytes, DocumentCount(), PostingBytes(), KeyType());
    const auto others = BlockCount() - 1;
    const auto max_key = MaxKey();
    if ((block_index == others && max_key && view.LastKey() != *max_key) ||
        view.FirstKey() != block.first_key ||
        (block_index + 1 < BlockCount() &&
         view.LastKey() >= Block(block_index + 1).first_key) ||
        view.TermCount() + others > TermCount() ||
        view.TermCount() + others * 512 < TermCount())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet dictionary block disagrees with its directory");
    return view;
}

}  // namespace avocet::detail
