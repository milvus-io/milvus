// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include "posting/term_descriptor_codec.h"
#include "base/byte_codec.h"

#include "dictionary/numeric/directory_format.h"
#include <algorithm>
#include <array>
#include <bit>
#include <iostream>
#include <random>
#include <stdexcept>

namespace {
thread_local bool reject_allocation = false;
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t bytes) {
    if (reject_allocation)
        throw std::bad_alloc();
    return __real__Znwm(bytes);
}

namespace {
using namespace avocet::detail;
using byte_codec::Append;
using byte_codec::Read;

void
Require(bool ok, const char* message) {
    if (!ok)
        throw std::runtime_error(message);
}

template <class F>
void
Broken(F action, milvus::ErrorCode code = milvus::DataFormatBroken) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == code, "wrong codec error category");
        return;
    }
    throw std::runtime_error("bad numeric column accepted");
}

std::vector<TermDescriptor>
Terms(std::span<const int64_t> keys) {
    std::vector<TermDescriptor> terms;
    terms.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto doc = static_cast<uint32_t>(i);
        terms.push_back({keys[i], 1, doc, doc, {0, 0}});
    }
    return terms;
}

// Independent legacy writer also supplies the comparison view for every case.
std::vector<uint8_t>
Raw(std::span<const TermDescriptor> terms) {
    std::vector<uint8_t> bytes;
    Append(bytes, terms.size(), 2);
    Append(bytes, 1 + 8 * terms.size(), 8);
    Append(bytes, 0, 1);
    for (const auto& term : terms)
        Append(bytes, std::bit_cast<uint64_t>(term.key), 8);
    for (const auto& term : terms) AppendDescriptor(bytes, term);
    return bytes;
}

void
Check(std::span<const int64_t> keys) {
    const auto terms = Terms(keys);
    const auto bytes = EncodeInt64Block(terms, keys.size(), 0);
    const auto raw = Raw(terms);
    Require(bytes.size() <= raw.size(), "numeric compression expanded a block");

    reject_allocation = true;
    const Int64BlockView compact(bytes, keys.size(), 0),
        legacy(raw, keys.size(), 0);
    bool ok =
        compact.FirstKey() == keys.front() && compact.LastKey() == keys.back();
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto a = compact.Find(keys[i]), b = legacy.Find(keys[i]);
        ok = ok && a && b && a->min_docid == i && b->min_docid == i;
        if (i % 13 == 0) {
            auto cursor = compact.Select(
                {avocet::RangeBound<int64_t>{keys[i], false}, {}});
            for (size_t j = i + 1; j < keys.size(); ++j) {
                const auto term = cursor.Next();
                ok = ok && term && term->key == keys[j];
            }
            ok = ok && !cursor.Next();
        }
        if (keys[i] != INT64_MAX &&
            (i + 1 == keys.size() || keys[i + 1] != keys[i] + 1))
            ok = ok && !compact.Find(keys[i] + 1);
    }
    reject_allocation = false;
    Require(ok, "packed lookup/range differs from original keys");

    auto cursor = Int64BlockView(bytes, keys.size(), 0).Select({});
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto term = cursor.Next();
        Require(term && term->key == keys[i] && term->min_docid == i,
                "cursor retained a destroyed block view");
    }
    Require(!cursor.Next(), "cursor exceeded its block");
}

void
GoldenAndSavings() {
    const auto terms = Terms(std::array<int64_t, 2>{-2, 1});
    const auto bytes = EncodeInt64Block(terms, 2, 0);
    const std::vector<uint8_t> column{
        1, 254, 255, 255, 255, 255, 255, 255, 255, 2, 12};
    Require(Read(bytes, 2, 8) == column.size(),
            "numeric L2 keys are still raw");
    Require(std::equal(column.begin(), column.end(), bytes.begin() + 10),
            "packed column golden differs");

    std::array<int64_t, 512> dense{};
    for (size_t i = 0; i < dense.size(); ++i)
        dense[i] = static_cast<int64_t>(i) - 256;
    const auto encoded = EncodeInt64Block(Terms(dense), 512, 0);
    Require(Read(encoded, 2, 8) == 586,
            "512 dense keys should occupy 586 bytes including codec");
    Require(encoded[10] == 3 && encoded.size() == 1665,
            "numeric L2 still writes legacy descriptors");

    IndexDirectory d{
        512, 512, encoded.size(), 0, {{dense.front(), {0, encoded.size()}}}};
    d.max_key = dense.back();
    d.compact_descriptors = true;
    const auto directory = EncodeDirectory(d);
    Require(IndexDirectoryView(directory).DictionaryBytes() == encoded.size(),
            "L1 rejected compressed L2 extent");
    Check(dense);

    const auto extremes = EncodeInt64Block(
        Terms(std::array<int64_t, 2>{INT64_MIN, INT64_MAX}), 2, 0);
    Require(extremes[10] == 0, "wide key range should retain raw codec");

    const auto dense_terms = Terms(dense);
    reject_allocation = true;
    bool failed = false;
    try {
        (void)EncodeInt64Block(dense_terms, 512, 0);
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    reject_allocation = false;
    Require(failed && EncodeInt64Block(dense_terms, 512, 0) == encoded,
            "allocation failure corrupted repeat encoding");
}

void
WidthsAndDomains() {
    std::mt19937_64 random(1742);
    for (unsigned width = 1; width <= 64; ++width) {
        const uint64_t maximum =
            width == 64 ? UINT64_MAX : (uint64_t{1} << width) - 1;
        for (uint64_t base :
             {uint64_t{0}, (UINT64_MAX - maximum) / 2, UINT64_MAX - maximum}) {
            std::vector<uint64_t> offsets{0, maximum};
            for (size_t i = 0; i < 510; ++i)
                offsets.push_back(random() & maximum);
            std::sort(offsets.begin(), offsets.end());
            offsets.erase(std::unique(offsets.begin(), offsets.end()),
                          offsets.end());
            std::vector<int64_t> keys;
            keys.reserve(offsets.size());
            for (auto offset : offsets)
                keys.push_back(std::bit_cast<int64_t>((base + offset) ^
                                                      (uint64_t{1} << 63)));
            Check(keys);
        }
    }

    for (int64_t key : {INT64_MIN, int64_t{0}, INT64_MAX})
        Check(std::array{key});

    auto bytes =
        EncodeInt64Block(Terms(std::array<int64_t, 2>{127, 128}), 2, 0);
    Broken([&] { Int64BlockView view(bytes, 2, 0, NumericKeyType::Int8); });

    bytes = EncodeInt64Block(Terms(std::array<int64_t, 2>{-1, 0}), 2, 0);
    Broken([&] { Int64BlockView view(bytes, 2, 0, NumericKeyType::Float64); });
}

// Shared low zero bits carry no information, including in promoted Float32 keys.
void
ShiftedKeySavings() {
    for (unsigned shape = 0; shape < 4; ++shape) {
        std::array<int64_t, 512> keys;
        for (uint32_t i = 0; i < keys.size(); ++i) {
            const auto value = std::bit_cast<float>(0x3f800000u + i);
            keys[i] = shape == 0   ? ToOrderKey(value)
                      : shape == 1 ? ToOrderKey(-value)
                      : shape == 2
                          ? int64_t{i} * 16 - 4096
                          : std::bit_cast<int64_t>((uint64_t{i} << 55) ^
                                                   (uint64_t{1} << 63));
        }
        std::sort(keys.begin(), keys.end());
        const auto bytes = EncodeInt64Block(Terms(keys), keys.size(), 0);
        Require(Read(bytes, 2, 8) <= 600,
                "numeric key column still stores shared low zero bits");
        Check(keys);
    }
}

void
ShiftedWidths() {
    std::mt19937_64 random(93724);
    for (unsigned shift : {1, 7, 8, 24, 29, 32, 55, 63}) {
        for (unsigned width : {1, 7, 8, 9, 31, 32, 63}) {
            if (width + shift > 64)
                continue;
            const auto maximum = (uint64_t{1} << width) - 1;
            std::vector<int64_t> keys{INT64_MIN};
            keys.reserve(512);
            for (size_t i = 0; i < 510; ++i)
                keys.push_back(std::bit_cast<int64_t>(
                    ((random() & maximum) << shift) ^ (uint64_t{1} << 63)));
            keys.push_back(std::bit_cast<int64_t>((maximum << shift) ^
                                                  (uint64_t{1} << 63)));
            std::sort(keys.begin(), keys.end());
            keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
            Check(keys);
        }
    }
}

// Independent bytes exercise the new reader without trusting the writer.
void
ShiftedGoldenAndCorruption() {
    std::array<int64_t, 8> keys;
    for (size_t i = 0; i < keys.size(); ++i)
        keys[i] = -4 + static_cast<int64_t>(i) * (1 << 20);
    const auto terms = Terms(keys);
    std::vector<uint8_t> bytes;
    Append(bytes, 8, 2);
    Append(bytes, 14, 8);
    Append(bytes, 5, 1);
    Append(bytes, std::bit_cast<uint64_t>(int64_t{-4}), 8);
    Append(bytes, 3, 1);
    Append(bytes, 20, 1);
    bytes.insert(bytes.end(), {0x88, 0xc6, 0xfa});
    for (const auto& term : terms) AppendDescriptor(bytes, term);

    const Int64BlockView view(bytes, 8, 0);
    for (size_t i = 0; i < keys.size(); ++i)
        Require(view.Find(keys[i]) && view.Find(keys[i])->min_docid == i,
                "independent shifted golden differs");

    for (size_t n = 0; n < bytes.size(); ++n)
        Broken([&] { Int64BlockView bad{std::span(bytes).first(n), 8, 0}; });

    for (auto [offset, value] :
         std::array<std::pair<size_t, uint8_t>, 11>{{{19, 0},
                                                     {19, 64},
                                                     {19, 65},
                                                     {20, 0},
                                                     {20, 64},
                                                     {20, 65},
                                                     {20, 62},
                                                     {21, 0x89},
                                                     {21, 0x80},
                                                     {23, 0x1a},
                                                     {2, 13}}}) {
        auto bad = bytes;
        bad[offset] = value;
        Broken([&] { Int64BlockView invalid(bad, 8, 0); });
    }

    for (uint8_t codec : {4, 6, 8}) {
        auto bad = bytes;
        bad[10] = codec;
        Broken([&] { Int64BlockView invalid(bad, 8, 0); }, milvus::Unsupported);
    }

    auto bad = bytes;
    for (size_t i = 11; i < 19; ++i) bad[i] = 255;
    bad[18] = 127;
    Broken([&] { Int64BlockView invalid(bad, 8, 0); });

    // Same values with a non-maximal shift must not be accepted as canonical.
    bad = bytes;
    bad[2] = 15;
    bad[19] = 4;
    bad[20] = 19;
    bad.erase(bad.begin() + 21, bad.begin() + 24);
    bad.insert(bad.begin() + 21, {0x20, 0x64, 0xa8, 0xec});
    Broken([&] { Int64BlockView invalid(bad, 8, 0); });

    bad = bytes;
    bad[0] = 7;
    bad[23] = 0x1a;
    bad.resize(bad.size() - 13);
    Require(Int64BlockView(bad, 8, 0).LastKey() == keys[6],
            "padding fixture differs");

    bad[23] |= 0x80;
    Broken([&] { Int64BlockView invalid(bad, 8, 0); });

    std::mt19937 random(79213);
    for (size_t i = 0; i < 10000; ++i) {
        bad = bytes;
        bad[random() % bad.size()] ^= static_cast<uint8_t>(1 + random() % 255);
        try {
            const Int64BlockView mutated(bad, 8, 0);
            std::vector<TermDescriptor> decoded;
            auto cursor = mutated.Select({});
            while (auto term = cursor.Next()) decoded.push_back(*term);
            const auto raw = Raw(decoded);
            const Int64BlockView oracle(raw, 8, 0);
            for (const auto& term : decoded)
                Require(oracle.Find(term.key)->min_docid ==
                            mutated.Find(term.key)->min_docid,
                        "shifted mutation lookup differs");
        } catch (const milvus::SegcoreError& error) {
            Require(error.get_error_code() == milvus::DataFormatBroken ||
                        error.get_error_code() == milvus::Unsupported,
                    "shifted corruption changed category");
        }
    }
}

void
CompactCorruption() {
    std::array<int64_t, 512> keys{};
    std::mt19937 random(85329);
    for (bool packed : {false, true}) {
        for (size_t i = 0; i < keys.size(); ++i)
            keys[i] = packed
                          ? static_cast<int64_t>(i)
                          : std::bit_cast<int64_t>(((uint64_t{i} << 55) | i) ^
                                                   (uint64_t{1} << 63));

        const auto bytes = EncodeInt64Block(Terms(keys), keys.size(), 0);
        Require(bytes[10] == (packed ? 3 : 2),
                "compact descriptor fixture has the wrong key codec");

        for (size_t n = 0; n < bytes.size(); ++n)
            Broken([&] {
                Int64BlockView view{std::span(bytes).first(n), keys.size(), 0};
            });

        auto bad = bytes;
        bad.push_back(0);
        Broken([&] { Int64BlockView view(bad, keys.size(), 0); });

        const auto begin = 10 + Read(bytes, 2, 8);
        for (size_t i = 0; i < 1000; ++i) {
            bad = bytes;
            bad[begin + random() % (bad.size() - begin)] ^=
                static_cast<uint8_t>(1 + random() % 255);
            try {
                const Int64BlockView view(bad, keys.size(), 0);
                auto cursor = view.Select({});
                std::array<TermDescriptor, 512> decoded;
                for (auto& term : decoded) {
                    const auto next = cursor.Next();
                    Require(next.has_value(), "compact cursor ended early");
                    term = *next;
                }
                Require(!cursor.Next() &&
                            EncodeInt64Block(decoded, keys.size(), 0) == bad,
                        "accepted a noncanonical compact block");
            } catch (const milvus::SegcoreError& e) {
                Require(e.get_error_code() == milvus::DataFormatBroken,
                        "compact corruption changed error category");
            }
        }
    }
}

void
Corruption() {
    const auto bytes =
        EncodeInt64Block(Terms(std::array<int64_t, 3>{-3, 0, 2}), 3, 0);
    for (size_t n = 0; n < bytes.size(); ++n)
        Broken([&] { Int64BlockView view{std::span(bytes).first(n), 3, 0}; });

    for (size_t offset : {size_t{2}, size_t{19}, size_t{20}}) {
        auto bad = bytes;
        bad[offset] = 255;
        Broken([&] { Int64BlockView view(bad, 3, 0); });
    }

    for (unsigned width : {0u, 64u, 65u}) {
        auto bad = bytes;
        bad[19] = width;
        Broken([&] { Int64BlockView view(bad, 3, 0); });
    }

    auto bad = bytes;
    bad[10] = 99;
    Broken([&] { Int64BlockView view(bad, 3, 0); }, milvus::Unsupported);

    bad = bytes;
    bad[21] |= 0x80;
    Broken([&] { Int64BlockView view(bad, 3, 0); });  // Nonzero padding.

    bad = bytes;
    bad[20] |= 1;
    Broken(
        [&] { Int64BlockView view(bad, 3, 0); });  // First delta must be zero.

    bad = bytes;
    bad[20] = 0;
    bad[21] = 0;
    Broken([&] { Int64BlockView view(bad, 3, 0); });  // Duplicate keys.

    bad = bytes;
    for (size_t i = 11; i < 19; ++i) bad[i] = 255;
    bad[18] = 127;
    Broken([&] { Int64BlockView view(bad, 3, 0); });  // Signed key overflow.

    std::mt19937 random(39182);
    for (size_t i = 0; i < 10000; ++i) {
        bad = bytes;
        bad[random() % bad.size()] ^= static_cast<uint8_t>(1 + random() % 255);
        try {
            Int64BlockView view(bad, 3, 0);
            auto cursor = view.Select({});
            std::vector<TermDescriptor> decoded;
            while (auto term = cursor.Next()) decoded.push_back(*term);
            Require(EncodeInt64Block(decoded, 3, 0) == bad,
                    "accepted noncanonical packed block");
        } catch (const milvus::SegcoreError& e) {
            Require(e.get_error_code() == milvus::DataFormatBroken ||
                        e.get_error_code() == milvus::Unsupported,
                    "mutation changed error category");
        }
    }
}
}  // namespace

TEST(AvocetNumericBlockCodec, Contracts) {
    try {
        GoldenAndSavings();
        ShiftedKeySavings();
        ShiftedGoldenAndCorruption();
        ShiftedWidths();
        WidthsAndDomains();
        CompactCorruption();
        Corruption();
    } catch (...) {
        reject_allocation = false;
        throw;
    }
}
