// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "engine/engine_footer.h"
#include "common/EasyAssert.h"
#include <algorithm>
#include <array>
#include <cstring>
#include <iostream>
#include <random>
#include <stdexcept>
#include <sys/mman.h>
#include <unistd.h>

namespace {
size_t allocations = 0;
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    ++allocations;
    return __real__Znwm(size);
}

namespace {
using namespace avocet;
using namespace avocet::detail;

void
Require(bool value, const char* message) {
    if (!value)
        throw std::runtime_error(message);
}

template <class F>
void
Fails(F action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& error) {
        Require(error.get_error_code() == code, "wrong footer error category");
        return;
    }
    throw std::runtime_error("expected footer failure");
}

void
Same(const EngineFooter& a, const EngineFooter& b) {
    Require(a.key_type == b.key_type && a.read_policy == b.read_policy &&
                a.format == b.format && a.document_count == b.document_count &&
                a.term_count == b.term_count &&
                a.dictionary_bytes == b.dictionary_bytes &&
                a.dictionary_index_bytes == b.dictionary_index_bytes &&
                a.posting_bytes == b.posting_bytes &&
                a.position_bytes == b.position_bytes,
            "footer fields differ");
}

const std::array<uint8_t, 72> kGolden{
    'A', 'V', 'O', 'C', 'E', 'T', 'F', 'T', 1, 0, 0, 0, 9, 2, 3,    1,    1, 0,
    0,   0,   1,   0,   0,   0,   3,   2,   1, 0, 0, 0, 0, 0, 0x34, 0x12, 0, 0,
    0,   0,   0,   0,   0,   0,   1,   0,   0, 0, 0, 0, 0, 2, 0,    0,    0, 0,
    0,   0,   0,   0,   4,   0,   0,   0,   0, 0, 0, 0, 8, 0, 0,    0,    0, 0};

EngineFooter
Fixture() {
    return {ByteKeyType::Utf8,
            ReadPolicy::OnDemand,
            DictionaryFormat::SortedBlocks,
            0x10203,
            0x1234,
            0x10000,
            0x200,
            0x40000,
            0x80000};
}

void
Put(std::span<uint8_t> bytes, size_t offset, uint64_t value, size_t width) {
    for (size_t i = 0; i < width; ++i) {
        bytes[offset + i] = value % 256;
        value /= 256;
    }
}

EngineKeyType
Key(uint8_t tag) {
    if (tag <= 7)
        return static_cast<NumericKeyType>(tag);
    return static_cast<ByteKeyType>(tag);
}

void
GoldenAndCombinations() {
    const auto before = allocations;
    Require(EncodeEngineFooter(Fixture()) == kGolden,
            "footer golden bytes differ");
    Same(DecodeEngineFooter(kGolden), Fixture());
    Require(allocations == before,
            "footer encode/decode allocated heap storage");

    for (uint8_t key = 1; key <= 9; ++key)
        for (auto mode : {ReadPolicy::Pinned, ReadPolicy::OnDemand})
            for (auto format : {DictionaryFormat::BoolSlots,
                                DictionaryFormat::Flat,
                                DictionaryFormat::SortedBlocks,
                                DictionaryFormat::BlockTree}) {
                auto value = Fixture();
                value.key_type = Key(key);
                value.read_policy = mode;
                value.format = format;
                value.term_count = 2;
                value.position_bytes.reset();
                value.dictionary_index_bytes =
                    format == DictionaryFormat::SortedBlocks ? 64 : 0;
                const bool valid =
                    (key == 2) == (format == DictionaryFormat::BoolSlots) &&
                    (format != DictionaryFormat::SortedBlocks ||
                     mode == ReadPolicy::OnDemand) &&
                    (format != DictionaryFormat::BlockTree ||
                     mode == ReadPolicy::Pinned);

                auto raw = kGolden;
                raw[12] = key;
                raw[13] = mode == ReadPolicy::Pinned ? 1 : 2;
                raw[14] = static_cast<uint8_t>(format);
                raw[15] = 0;
                Put(raw, 32, 2, 8);
                Put(raw, 48, value.dictionary_index_bytes, 8);
                Put(raw, 64, 0, 8);

                if (valid) {
                    const auto before = allocations;
                    Require(EncodeEngineFooter(value) == raw,
                            "mode/type/format wire encoding differs");
                    Same(DecodeEngineFooter(raw), value);
                    Require(allocations == before,
                            "valid footer combination allocated");
                } else {
                    Fails([&] { EncodeEngineFooter(value); },
                          milvus::UnexpectedError);
                    Fails([&] { DecodeEngineFooter(raw); },
                          milvus::DataFormatBroken);
                }
            }

    for (auto mode : {ReadPolicy::Pinned, ReadPolicy::OnDemand}) {
        auto value = Fixture();
        value.read_policy = mode;
        value.format = DictionaryFormat::Flat;
        value.dictionary_index_bytes = 0;
        value.document_count = uint64_t{1} << 32;
        Same(DecodeEngineFooter(EncodeEngineFooter(value)), value);
        value.document_count = 0;
        value.term_count = 0;
        value.dictionary_bytes = 0;
        value.posting_bytes = 0;
        value.position_bytes = 0;
        Same(DecodeEngineFooter(EncodeEngineFooter(value)), value);
        const auto positioned = EncodeEngineFooter(value);
        value.position_bytes.reset();
        Require(EncodeEngineFooter(value) != positioned,
                "empty positions presence was lost");
        Same(DecodeEngineFooter(EncodeEngineFooter(value)), value);
    }
}

void
Malformed() {
    for (size_t length = 0; length < kGolden.size(); ++length)
        Fails([&] { DecodeEngineFooter(std::span(kGolden).first(length)); },
              milvus::DataFormatBroken);

    std::array<uint8_t, 73> extra{};
    std::copy(kGolden.begin(), kGolden.end(), extra.begin());
    Fails([&] { DecodeEngineFooter(extra); }, milvus::DataFormatBroken);
    for (size_t i = 0; i < 8; ++i) {
        auto raw = kGolden;
        raw[i] ^= 0x80;
        Fails([&] { DecodeEngineFooter(raw); }, milvus::DataFormatBroken);
    }

    for (size_t offset : {size_t{8}, size_t{16}, size_t{20}})
        for (uint64_t version : {0ull, 2ull, 0xffffffffull}) {
            auto raw = kGolden;
            Put(raw, offset, version, 4);
            Fails([&] { DecodeEngineFooter(raw); }, milvus::Unsupported);
        }

    for (size_t offset : {size_t{12}, size_t{13}, size_t{14}})
        for (uint8_t tag : {uint8_t{0}, uint8_t{255}}) {
            auto raw = kGolden;
            raw[offset] = tag;
            Fails([&] { DecodeEngineFooter(raw); }, milvus::Unsupported);
        }

    for (unsigned bit = 1; bit < 8; ++bit) {
        auto raw = kGolden;
        raw[15] |= uint8_t{1} << bit;
        Fails([&] { DecodeEngineFooter(raw); }, milvus::Unsupported);
    }

    for (auto [offset, value] : std::array<std::pair<size_t, uint64_t>, 5>{
             {{24, (uint64_t{1} << 32) + 1},
              {24, 0},
              {32, 0},
              {40, 0},
              {48, 0}}}) {
        auto raw = kGolden;
        Put(raw, offset, value, 8);
        Fails([&] { DecodeEngineFooter(raw); }, milvus::DataFormatBroken);
    }

    auto raw = kGolden;
    raw[15] = 0;
    Fails([&] { DecodeEngineFooter(raw); }, milvus::DataFormatBroken);

    raw = kGolden;
    raw[12] = 8;
    Fails([&] { DecodeEngineFooter(raw); }, milvus::DataFormatBroken);

    auto value = Fixture();
    value.document_count = 0;
    Fails([&] { EncodeEngineFooter(value); }, milvus::UnexpectedError);

    value = Fixture();
    value.read_policy = static_cast<ReadPolicy>(99);
    Fails([&] { EncodeEngineFooter(value); }, milvus::UnexpectedError);

    value = Fixture();
    value.key_type = static_cast<NumericKeyType>(9);
    Fails([&] { EncodeEngineFooter(value); }, milvus::UnexpectedError);

    value = Fixture();
    value.key_type = static_cast<ByteKeyType>(1);
    Fails([&] { EncodeEngineFooter(value); }, milvus::UnexpectedError);

    value = Fixture();
    value.format = static_cast<DictionaryFormat>(99);
    Fails([&] { EncodeEngineFooter(value); }, milvus::UnexpectedError);

    raw = kGolden;
    raw[12] = 2;
    raw[13] = 1;
    raw[14] = 1;
    raw[15] = 0;
    Put(raw, 48, 0, 8);
    Put(raw, 64, 0, 8);
    Put(raw, 32, 3, 8);
    Fails([&] { DecodeEngineFooter(raw); }, milvus::DataFormatBroken);
}

void
RandomAndBoundaries() {
    std::mt19937_64 rng(20261119);
    for (size_t i = 0; i < 10000; ++i) {
        auto value = Fixture();
        value.document_count = 1 + (rng() & 0xffffffffu);
        value.dictionary_bytes = rng();
        value.term_count = std::min(rng(), value.dictionary_bytes);
        value.dictionary_index_bytes = rng() | 1;
        value.posting_bytes = value.term_count ? rng() : 0;
        value.position_bytes = value.term_count ? rng() : 0;
        Same(DecodeEngineFooter(EncodeEngineFooter(value)), value);
    }

    const auto page_size = sysconf(_SC_PAGESIZE);
    Require(page_size > 72, "page size unavailable");
    const size_t page = static_cast<size_t>(page_size);
    auto* memory = static_cast<uint8_t*>(mmap(nullptr,
                                              2 * page,
                                              PROT_READ | PROT_WRITE,
                                              MAP_PRIVATE | MAP_ANONYMOUS,
                                              -1,
                                              0));
    Require(memory != MAP_FAILED, "footer mmap failed");

    struct Unmap {
        void* data;
        size_t length;

        ~Unmap() {
            munmap(data, length);
        }
    } unmap{memory, 2 * page};

    for (size_t offset : {size_t{0}, size_t{1}, size_t{7}, page - 72}) {
        std::memcpy(memory + offset, kGolden.data(), 72);
        Require(mprotect(memory + page, page, PROT_NONE) == 0,
                "footer guard failed");
        Same(DecodeEngineFooter({memory + offset, 72}), Fixture());
    }

    auto owned = DecodeEngineFooter({memory + page - 72, 72});
    Require(mprotect(memory, page, PROT_NONE) == 0,
            "footer input protection failed");
    Same(owned, Fixture());
    Fails([&] { DecodeEngineFooter({memory, 71}); }, milvus::DataFormatBroken);
}
}  // namespace

TEST(AvocetEngineFooter, Contracts) {
    GoldenAndCombinations();
    Malformed();
    RandomAndBoundaries();
}
