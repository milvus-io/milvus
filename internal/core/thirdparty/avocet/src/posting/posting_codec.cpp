// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "posting/posting_codec.h"

#include <algorithm>
#include <array>
#include <bit>
#include <limits>

#include <folly/lang/Bits.h>

#if defined(__x86_64__) && !defined(AVOCET_DISABLE_AVX2)
#include <immintrin.h>
#endif

#include "common/EasyAssert.h"

namespace avocet::detail {
namespace {
constexpr uint8_t kRun = 0;
constexpr uint8_t kFor = 1;
constexpr uint8_t kBitset = 2;
constexpr uint8_t kTail = 3;
constexpr size_t kBlockSize = 256;

#if defined(__x86_64__) && !defined(AVOCET_DISABLE_AVX2)
// Exact 256-value payload, width 1..25; keep cross-group sums in 64 bits.
__attribute__((target("avx2"))) void
DecodePackedAvx2(const uint8_t* data,
                 unsigned width,
                 uint32_t* output,
                 int64_t& last,
                 uint32_t& combined_gaps) noexcept {
    const auto positions = _mm256_mullo_epi32(
        _mm256_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7), _mm256_set1_epi32(width));
    const bool narrow = width <= 2;
    const auto shifts =
        narrow ? positions : _mm256_and_si256(positions, _mm256_set1_epi32(7));
    const uint32_t mask = (uint32_t{1} << width) - 1;
    alignas(32) std::array<uint8_t, 32> shuffle_bytes;
    for (unsigned lane = 0; lane < 8; ++lane)
        for (unsigned byte = 0; byte < 4; ++byte)
            shuffle_bytes[4 * lane + byte] =
                lane * width / 8 - (lane < 4 ? 0 : width / 2) + byte;

    const auto shuffle = _mm256_load_si256(
        reinterpret_cast<const __m256i*>(shuffle_bytes.data()));
    const size_t bytes = kBlockSize * width / 8;
    const size_t lookahead = narrow ? width : width / 2 + 16;
    size_t i = 0, cursor = 0;
    auto combined = _mm256_setzero_si256();
    for (; i < kBlockSize && cursor + lookahead <= bytes;
         i += 8, cursor += width) {
        __m256i words;
        if (narrow) {
            // Eight narrow gaps occupy exactly one or two bytes, including the last group.
            const uint32_t packed =
                width == 1 ? data[cursor]
                           : folly::Endian::little(
                                 folly::loadUnaligned<uint16_t>(data + cursor));
            words = _mm256_set1_epi32(packed);
        } else {
            const auto low = _mm_loadu_si128(
                reinterpret_cast<const __m128i*>(data + cursor));
            const auto high = _mm_loadu_si128(
                reinterpret_cast<const __m128i*>(data + cursor + width / 2));
            words = _mm256_shuffle_epi8(_mm256_set_m128i(high, low), shuffle);
        }

        const auto gaps = _mm256_and_si256(_mm256_srlv_epi32(words, shifts),
                                           _mm256_set1_epi32(mask));
        combined = _mm256_or_si256(combined, gaps);
        auto prefix = _mm256_add_epi32(gaps, _mm256_set1_epi32(1));
        prefix = _mm256_add_epi32(prefix, _mm256_slli_si256(prefix, 4));
        prefix = _mm256_add_epi32(prefix, _mm256_slli_si256(prefix, 8));
        auto carry = _mm256_shuffle_epi32(prefix, _MM_SHUFFLE(3, 3, 3, 3));

        // Zero the low half; add its total to every lane of the high half.
        carry = _mm256_permute2x128_si256(carry, carry, 0x08);
        prefix = _mm256_add_epi32(prefix, carry);
        const auto documents =
            _mm256_add_epi32(prefix, _mm256_set1_epi32(static_cast<int>(last)));
        last += static_cast<uint32_t>(_mm256_extract_epi32(prefix, 7));
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(output + i), documents);
    }

    alignas(32) std::array<uint32_t, 8> combined_lanes;
    _mm256_store_si256(reinterpret_cast<__m256i*>(combined_lanes.data()),
                       combined);
    for (const auto gap : combined_lanes) combined_gaps |= gap;

    uint64_t pending = 0;
    unsigned bits = 0;
    for (; i < kBlockSize; ++i) {
        while (bits < width) {
            pending |= uint64_t{data[cursor++]} << bits;
            bits += 8;
        }
        const auto gap = static_cast<uint32_t>(pending & mask);
        combined_gaps |= gap;
        last += uint64_t{gap} + 1;
        output[i] = static_cast<uint32_t>(last);
        pending >>= width;
        bits -= width;
    }
}
#endif

[[noreturn]] void
Corrupt(const char* message) {
    throw milvus::SegcoreError(milvus::DataFormatBroken, message);
}

uint64_t
BitsetWord(std::span<const uint8_t> bits, size_t offset) {
    const auto size = std::min(size_t{8}, bits.size() - offset);
    if (size == 8)
        return folly::Endian::little(
            folly::loadUnaligned<uint64_t>(bits.data() + offset));

    uint64_t word = 0;
    for (size_t i = 0; i < size; ++i)
        word |= uint64_t{bits[offset + i]} << (8 * i);
    return word;
}
}  // namespace

std::vector<uint8_t>
EncodePostingBlock(std::span<const uint32_t> documents, int64_t previous) {
    if (documents.empty() || documents.size() > kBlockSize || previous < -1 ||
        previous > UINT32_MAX) {
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet posting block input is invalid");
    }

    std::array<uint32_t, kBlockSize> gaps;
    uint32_t max_gap = 0;
    auto last = previous;
    for (size_t i = 0; i < documents.size(); ++i) {
        if (documents[i] <= last) {
            throw milvus::SegcoreError(
                milvus::UnexpectedError,
                "Avocet posting block docIDs must increase");
        }

        // gap-1 represents even the first docID UINT32_MAX without 33 bits.
        gaps[i] = static_cast<uint32_t>(documents[i] - last - 1);
        max_gap = std::max(max_gap, gaps[i]);
        last = documents[i];
    }

    if (documents.size() < kBlockSize) {
        std::vector<uint8_t> body;
        body.reserve(1 + (documents.size() + 3) / 4 + documents.size() * 4);
        body.push_back(kTail);
        for (size_t begin = 0; begin < documents.size(); begin += 4) {
            const auto count = std::min(size_t{4}, documents.size() - begin);
            const auto control = body.size();
            body.push_back(0);
            for (size_t i = 0; i < count; ++i) {
                const auto value = gaps[begin + i];
                const unsigned bytes =
                    std::max(1u, (std::bit_width(value) + 7) / 8);
                body[control] |= (bytes - 1) << (2 * i);
                for (unsigned byte = 0; byte < bytes; ++byte) {
                    body.push_back(static_cast<uint8_t>(value >> (8 * byte)));
                }
            }
        }
        return body;
    }

    if (max_gap == 0) {
        return {kRun};
    }

    // A full block chooses between gap packing and a bitmap by encoded size.
    const auto width = std::bit_width(max_gap);
    const size_t for_size = 2 + kBlockSize * width / 8;
    const uint64_t range = documents.back() - previous;
    const uint64_t bitmap_size = 1 + (range + 7) / 8;
    if (bitmap_size < for_size) {
        std::vector<uint8_t> body(static_cast<size_t>(bitmap_size), 0);
        body[0] = kBitset;
        for (const auto document : documents) {
            const auto bit = static_cast<uint64_t>(document - previous - 1);
            body[1 + bit / 8] |= uint8_t{1} << (bit % 8);
        }
        return body;
    }

    std::vector<uint8_t> body;
    body.reserve(for_size);
    body.push_back(kFor);
    body.push_back(static_cast<uint8_t>(width));

    uint64_t pending = 0;
    unsigned bits = 0;
    for (const auto gap : gaps) {
        pending |= static_cast<uint64_t>(gap) << bits;
        bits += width;
        while (bits >= 8) {
            body.push_back(static_cast<uint8_t>(pending));
            pending >>= 8;
            bits -= 8;
        }
    }
    return body;
}

void
DecodePostingBlock(std::span<const uint8_t> body,
                   int64_t previous,
                   uint32_t last_docid,
                   std::span<uint32_t> output) {
    // All lengths/coordinates here originate in persisted block metadata.
    if (output.empty() || output.size() > kBlockSize || previous < -1 ||
        previous > UINT32_MAX || last_docid <= previous || body.empty()) {
        Corrupt("Avocet posting block metadata is invalid");
    }
    const auto kind = body.front();
    if ((output.size() < kBlockSize && kind != kTail) ||
        (output.size() == kBlockSize && kind == kTail)) {
        Corrupt("Avocet posting block kind disagrees with count");
    }

    size_t cursor = 1;
    auto read_byte = [&]() {
        if (cursor == body.size()) {
            Corrupt("Avocet posting block is truncated");
        }
        return body[cursor++];
    };

    int64_t last = previous;

    // The final endpoint validates the monotone 64-bit sum for the whole block.
    auto append = [&](size_t index, uint32_t gap) {
        const uint64_t document = static_cast<uint64_t>(last + 1) + gap;
        output[index] = static_cast<uint32_t>(document);
        last = document;
    };

    switch (kind) {
        case kRun:
            if (body.size() != 1 || last_docid - previous != kBlockSize) {
                Corrupt("Avocet RUN block range or length is invalid");
            }
            for (size_t i = 0; i < output.size(); ++i) {
                append(i, 0);
            }
            break;
        case kFor: {
            const auto width = read_byte();
            if (width == 0 || width > 32 ||
                body.size() != 2 + kBlockSize * width / 8) {
                Corrupt("Avocet FOR block width or length is invalid");
            }

            uint32_t combined_gaps = 0;
#if defined(__x86_64__) && !defined(AVOCET_DISABLE_AVX2)
            if (width <= 25 && __builtin_cpu_supports("avx2")) {
                DecodePackedAvx2(
                    body.data() + 2, width, output.data(), last, combined_gaps);
                cursor = body.size();
            } else
#endif
                if (width <= 2) {
                // A byte holds whole gaps; constant shifts avoid per-document refills.
                const auto unpack = [&]<unsigned bits>() {
                    size_t index = 0;
                    for (; cursor < body.size(); ++cursor) {
                        const auto packed = body[cursor];
                        for (unsigned shift = 0; shift < 8; shift += bits) {
                            const uint32_t gap =
                                (packed >> shift) & ((1u << bits) - 1);
                            combined_gaps |= gap;
                            append(index++, gap);
                        }
                    }
                };
                if (width == 1)
                    unpack.template operator()<1>();
                else
                    unpack.template operator()<2>();
            } else {
                const uint64_t mask = (uint64_t{1} << width) - 1;
                uint64_t pending = 0;
                unsigned bits = 0;
                static_assert(kBlockSize % 32 == 0);
                for (size_t i = 0; i < output.size(); ++i) {
                    if (bits < width) {
                        // Exact payload length guarantees a complete 32-bit refill.
                        const auto word = folly::Endian::little(
                            folly::loadUnaligned<uint32_t>(body.data() +
                                                           cursor));
                        pending |= uint64_t{word} << bits;
                        cursor += 4;
                        bits += 32;
                    }
                    const auto gap = static_cast<uint32_t>(pending & mask);
                    combined_gaps |= gap;
                    append(i, gap);
                    pending >>= width;
                    bits -= width;
                }
            }

            if (std::bit_width(combined_gaps) != width) {
                Corrupt("Avocet FOR block uses a noncanonical width");
            }
            break;
        }
        case kBitset: {
            const uint64_t range = last_docid - previous;
            const uint64_t bytes = (range + 7) / 8;

            // A bitmap is selected only when smaller than a full FOR block.
            if (bytes >= 1025 || body.size() != 1 + bytes) {
                Corrupt("Avocet BITSET block length is invalid");
            }

            // Validate padding once, and capacity once per word before writing.
            // Expanding 64-bit words avoids per-document byte/range checks while
            // retaining the same exact count, endpoint and corruption contract.
            if (range % 8 && (body.back() >> (range % 8)) != 0)
                Corrupt("Avocet BITSET block has excess bits");

            size_t count = 0;
            for (size_t byte = 0; byte < bytes; byte += 8) {
                const auto size = std::min(uint64_t{8}, bytes - byte);
                uint64_t value = 0;
                if (size == 8) {
                    value = folly::Endian::little(
                        folly::loadUnaligned<uint64_t>(body.data() + 1 + byte));
                } else {
                    for (size_t i = 0; i < size; ++i)
                        value |= uint64_t{body[1 + byte + i]} << (8 * i);
                }
                if (static_cast<size_t>(std::popcount(value)) >
                    output.size() - count)
                    Corrupt("Avocet BITSET block has excess bits");

                const auto base =
                    static_cast<uint64_t>(previous + 1) + byte * 8;
                while (value != 0) {
                    output[count++] =
                        static_cast<uint32_t>(base + std::countr_zero(value));
                    value &= value - 1;
                }
            }

            cursor = body.size();
            if (count != output.size()) {
                Corrupt("Avocet BITSET block count is invalid");
            }
            last = output.back();
            break;
        }
        case kTail:
            for (size_t begin = 0; begin < output.size(); begin += 4) {
                const auto count = std::min(size_t{4}, output.size() - begin);
                const auto control = read_byte();
                if ((static_cast<unsigned>(control) >> (2 * count)) != 0) {
                    Corrupt(
                        "Avocet TAIL block has nonzero unused control bits");
                }

                // Equal two-bit lengths permit four statically sized reads.
                if (count == 4 && (control & 0x3f) == (control >> 2)) {
                    const auto uniform = [&]<unsigned bytes>() {
                        if (4 * bytes > body.size() - cursor)
                            Corrupt("Avocet posting block is truncated");
                        for (size_t i = 0; i < 4; ++i) {
                            const auto* data = body.data() + cursor + i * bytes;
                            uint32_t value;
                            if constexpr (bytes == 1)
                                value = data[0];
                            else if constexpr (bytes == 2)
                                value = folly::Endian::little(
                                    folly::loadUnaligned<uint16_t>(data));
                            else if constexpr (bytes == 3)
                                value =
                                    folly::Endian::little(
                                        folly::loadUnaligned<uint16_t>(data)) |
                                    (uint32_t{data[2]} << 16);
                            else
                                value = folly::Endian::little(
                                    folly::loadUnaligned<uint32_t>(data));
                            if constexpr (bytes > 1)
                                if (value < (uint32_t{1} << (8 * (bytes - 1))))
                                    Corrupt(
                                        "Avocet TAIL block has a noncanonical "
                                        "integer");
                            append(begin + i, value);
                        }
                        cursor += 4 * bytes;
                    };
                    switch (control & 3) {
                        case 0:
                            uniform.template operator()<1>();
                            break;
                        case 1:
                            uniform.template operator()<2>();
                            break;
                        case 2:
                            uniform.template operator()<3>();
                            break;
                        case 3:
                            uniform.template operator()<4>();
                            break;
                    }
                    continue;
                }

                for (size_t i = 0; i < count; ++i) {
                    const unsigned bytes = 1 + ((control >> (2 * i)) & 3);
                    uint32_t value = 0;
                    if (bytes > body.size() - cursor) {
                        Corrupt("Avocet posting block is truncated");
                    }
                    const auto* data = body.data() + cursor;

                    // Mask lookahead bytes only when the complete read stays in this body.
                    if (body.size() - cursor >= 4) {
                        value = folly::Endian::little(
                                    folly::loadUnaligned<uint32_t>(data)) &
                                (UINT32_MAX >> (8 * (4 - bytes)));
                    } else {
                        switch (bytes) {
                            case 1:
                                value = data[0];
                                break;
                            case 2:
                                value = folly::Endian::little(
                                    folly::loadUnaligned<uint16_t>(data));
                                break;
                            case 3:
                                value =
                                    folly::Endian::little(
                                        folly::loadUnaligned<uint16_t>(data)) |
                                    (uint32_t{data[2]} << 16);
                                break;
                            case 4:
                                value = folly::Endian::little(
                                    folly::loadUnaligned<uint32_t>(data));
                                break;
                        }
                    }
                    cursor += bytes;
                    constexpr std::array<uint32_t, 4> minimum{
                        0, 256, 65536, 16777216};
                    if (value < minimum[bytes - 1]) {
                        Corrupt("Avocet TAIL block has a noncanonical integer");
                    }
                    append(begin + i, value);
                }
            }
            break;
        default:
            Corrupt("Avocet posting block kind is unknown");
    }

    if (cursor != body.size() || last != last_docid) {
        Corrupt("Avocet posting block length or last docID is inconsistent");
    }
}

std::optional<BitsetPostingBlock>
BitsetPostingBlock::TryOpen(std::span<const uint8_t> body,
                            int64_t previous,
                            uint32_t last,
                            size_t count) {
    if (body.empty() || body.front() != kBitset)
        return std::nullopt;
    if (count != kBlockSize || previous < -1 || previous >= last)
        Corrupt("Avocet BITSET block metadata is invalid");

    const uint64_t range = last - previous;
    const auto bytes = (range + 7) / 8;
    if (bytes >= 1025 || body.size() != 1 + bytes)
        Corrupt("Avocet BITSET block length is invalid");
    if (range % 8 && (body.back() >> (range % 8)))
        Corrupt("Avocet BITSET block has excess bits");

    const auto bits = body.subspan(1);
    size_t actual = 0;
    for (size_t i = 0; i < bits.size(); i += 8)
        actual += std::popcount(BitsetWord(bits, i));
    if (actual != count || !(bits.back() & (1u << ((range - 1) % 8))))
        Corrupt("Avocet BITSET block count or last docID is inconsistent");

    BitsetPostingBlock block;
    block.body_ = body;
    block.previous_ = previous;
    block.last_ = last;
    return block;
}

std::optional<std::pair<uint32_t, size_t>>
BitsetPostingBlock::Seek(uint32_t target) const {
    if (target > last_)
        return std::nullopt;

    const auto bits = body_.subspan(1);
    const uint64_t base = previous_ + 1;
    const auto bit = target > base ? target - base : 0;
    const size_t offset = (bit / 64) * 8;
    size_t rank = 0;
    for (size_t i = 0; i < offset; i += 8)
        rank += std::popcount(BitsetWord(bits, i));

    auto word = BitsetWord(bits, offset);
    const auto mask = UINT64_MAX << (bit % 64);
    rank += std::popcount(word & ~mask);
    word &= mask;
    size_t current = offset;
    while (!word) {
        current += 8;
        word = BitsetWord(bits, current);
    }

    return std::pair{
        static_cast<uint32_t>(base + current * 8 + std::countr_zero(word)),
        rank};
}

void
BitsetPostingBlock::Decode(std::span<uint32_t> output) const {
    DecodePostingBlock(body_, previous_, last_, output);
}
}  // namespace avocet::detail
