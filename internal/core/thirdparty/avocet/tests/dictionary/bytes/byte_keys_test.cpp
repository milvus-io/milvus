// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/bytes/byte_keys.h"

#include <algorithm>
#include <array>
#include <iostream>
#include <new>
#include <random>
#include <set>
#include <string>
#include <sys/mman.h>
#include "common/EasyAssert.h"

namespace {
thread_local bool reject_allocation = false;

struct NoAllocation {
    NoAllocation() {
        reject_allocation = true;
    }

    ~NoAllocation() {
        reject_allocation = false;
    }
};
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t bytes) {
    if (reject_allocation)
        throw std::bad_alloc();
    return __real__Znwm(bytes);
}

namespace {
using namespace avocet::detail;
using namespace std::literals;

int
Compare(std::string_view a, std::string_view b) {
    for (size_t i = 0; i < std::min(a.size(), b.size()); ++i) {
        const auto x = static_cast<unsigned char>(a[i]);
        const auto y = static_cast<unsigned char>(b[i]);
        if (x != y)
            return x < y ? -1 : 1;
    }
    return a.size() == b.size() ? 0 : (a.size() < b.size() ? -1 : 1);
}

template <class Action>
bool
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& error) {
        return error.get_error_code() == code;
    }
    return false;
}

const std::array<std::string_view, 7> kKeys{
    ""sv, "\0"sv, "a"sv, "a\0"sv, "a\xff"sv, "\x80"sv, "\xff"sv};
const std::vector<uint8_t> kBytes{
    1, 0, 7, 0, 8, 0, 0, 0, 0, 0,   0,   0, 0,   0,   0,   0,
    1, 0, 0, 0, 2, 0, 0, 0, 4, 0,   0,   0, 6,   0,   0,   0,
    7, 0, 0, 0, 8, 0, 0, 0, 0, 'a', 'a', 0, 'a', 255, 128, 255};

bool
CheckLookup(const ByteKeyBlockView& view,
            std::span<const std::string_view> keys,
            std::string_view query) {
    size_t lower = 0, upper = 0;
    for (auto key : keys) {
        lower += Compare(key, query) < 0;
        upper += Compare(key, query) <= 0;
    }

    const auto found = view.Find(query);
    return view.LowerBound(query) == lower && view.UpperBound(query) == upper &&
           (lower != upper ? found == std::optional<size_t>(lower) : !found);
}

bool
CheckFixedBytes() {
    if (EncodeByteKeys(kKeys) != kBytes)
        return false;

    NoAllocation guard;
    const ByteKeyBlockView view(kBytes);
    if (view.KeyCount() != kKeys.size())
        return false;

    size_t offset = 8 + 4 * (kKeys.size() + 1);
    for (size_t i = 0; i < kKeys.size(); ++i) {
        const auto key = view.KeyAt(i);
        if (key != kKeys[i] ||
            key.data() !=
                reinterpret_cast<const char*>(kBytes.data() + offset) ||
            !CheckLookup(view, kKeys, key))
            return false;
        offset += key.size();
    }

    for (auto key : {"\0\0"sv, "a\0\0"sv, "aa"sv, "\x7f"sv, "\xff\xff"sv})
        if (!CheckLookup(view, kKeys, key))
            return false;
    return true;
}

bool
CheckNarrowOffsets() {
    const std::vector<uint8_t> golden{
        4, 0, 7, 0, 8, 0, 0, 0, 0, 0,   0,   0, 1,   0,   2,   0,
        4, 0, 6, 0, 7, 0, 8, 0, 0, 'a', 'a', 0, 'a', 255, 128, 255};

    if (EncodeByteKeys(kKeys, false, true) != golden)
        return false;

    {
        NoAllocation guard;
        const ByteKeyBlockView view(golden);
        for (size_t i = 0; i < kKeys.size(); ++i)
            if (view.KeyAt(i) != kKeys[i] ||
                !CheckLookup(view, kKeys, kKeys[i]))
                return false;
        if (!CheckLookup(view, kKeys, "ab"))
            return false;
    }

    for (size_t length = 0; length < golden.size(); ++length)
        if (!Fails(
                [&] { ByteKeyBlockView view{std::span(golden).first(length)}; },
                milvus::DataFormatBroken))
            return false;

    for (size_t at : {size_t{8}, size_t{12}, size_t{22}, size_t{23}}) {
        auto bytes = golden;
        bytes[at] = 255;
        if (!Fails([&] { ByteKeyBlockView view(bytes); },
                   milvus::DataFormatBroken))
            return false;
    }

    auto oversized = golden;
    oversized[6] = 1;
    if (!Fails([&] { ByteKeysEncodedSize(oversized); },
               milvus::DataFormatBroken))
        return false;

    for (size_t payload : {65535u, 65536u}) {
        const std::string a(32767, 'a'), b(payload - 32767, 'b');
        const std::array<std::string_view, 2> keys{a, b};
        const auto bytes = EncodeByteKeys(keys, false, true);
        if (bytes[0] != (payload == 65535 ? 4 : 1) ||
            bytes.size() != 8 + (payload == 65535 ? 2 : 4) * 3 + payload)
            return false;
        NoAllocation guard;
        const ByteKeyBlockView view(bytes);
        if (!CheckLookup(view, keys, a) || !CheckLookup(view, keys, b))
            return false;
    }

    std::mt19937 random(8719);
    for (size_t i = 0; i < 10000; ++i) {
        auto bytes = golden;
        bytes[random() % bytes.size()] = random();
        try {
            const ByteKeyBlockView view(bytes);
            std::vector<std::string_view> keys;
            for (size_t j = 0; j < view.KeyCount(); ++j)
                keys.push_back(view.KeyAt(j));
            for (auto key : keys)
                if (!CheckLookup(view, keys, key))
                    return false;
        } catch (const milvus::SegcoreError& e) {
            if (e.get_error_code() != milvus::DataFormatBroken &&
                e.get_error_code() != milvus::Unsupported)
                return false;
        }
    }
    return true;
}

bool
CheckFixedStride() {
    const std::vector<uint8_t> bytes{
        3, 0, 3, 0, 2, 0, 0, 0, 'a', 0, 'a', 255, 128, 0};
    const std::array<std::string_view, 3> keys{"a\0"sv, "a\xff"sv, "\x80\0"sv};

    if (EncodeByteKeys(keys, true) != bytes)
        return false;

    const ByteKeyBlockView view(bytes);
    NoAllocation guard;
    if (view.KeyCount() != 3 || ByteKeysEncodedSize(bytes) != bytes.size())
        return false;

    for (size_t i = 0; i < keys.size(); ++i)
        if (view.KeyAt(i) != keys[i] || !CheckLookup(view, keys, keys[i]))
            return false;
    return CheckLookup(view, keys, "a"sv) && CheckLookup(view, keys, "b"sv);
}

bool
CheckFixedStrideDomains() {
    for (size_t count : {0, 1, 2, 511, 512}) {
        std::vector<std::string> owned;
        owned.reserve(count);
        for (size_t i = 0; i < count; ++i)
            owned.push_back(std::string{char(i >> 8), char(i), '\0'});
        const std::vector<std::string_view> keys(owned.begin(), owned.end());
        const auto bytes = EncodeByteKeys(keys, true);
        if (bytes.size() != 8 + 3 * count || bytes[0] != 3)
            return false;
        {
            NoAllocation guard;
            const ByteKeyBlockView view(bytes);
            if (view.KeyCount() != count)
                return false;
            for (size_t i = 0; i < count; ++i)
                if (view.KeyAt(i) != keys[i] ||
                    !CheckLookup(view, keys, keys[i]))
                    return false;
        }
        for (size_t length = 0; length < bytes.size(); ++length)
            if (!Fails(
                    [&] {
                        ByteKeyBlockView bad{std::span(bytes).first(length)};
                    },
                    milvus::DataFormatBroken))
                return false;
    }

    const std::array<std::string_view, 1> empty_key{""};
    const auto empty = EncodeByteKeys(empty_key, true);
    if (empty.size() != 8 || ByteKeyBlockView(empty).Find("") != 0 ||
        EncodeByteKeys(kKeys, true) != kBytes)
        return false;

    const std::array<std::vector<uint8_t>, 6> malformed{
        {{3, 0, 0, 0, 1, 0, 0, 0},          // Empty column with a stride.
         {3, 0, 2, 0, 0, 0, 0, 0},          // Duplicate empty keys.
         {3, 0, 1, 2, 0, 0, 0, 0},          // More than 512 keys.
         {3, 0, 0, 2, 255, 255, 255, 255},  // Expanded payload over uint32.
         {3, 0, 2, 0, 1, 0, 0, 0, 'b', 'a'},
         {3, 0, 2, 0, 1, 0, 0, 0, 'a', 'a'}}};
    for (const auto& bytes : malformed)
        if (!Fails([&] { ByteKeyBlockView bad(bytes); },
                   milvus::DataFormatBroken))
            return false;

    auto flags = empty;
    flags[1] = 1;
    if (!Fails([&] { ByteKeyBlockView bad(flags); }, milvus::Unsupported))
        return false;

    const std::array<uint8_t, 8> maximum{3, 0, 1, 0, 255, 255, 255, 255};
    if (ByteKeysEncodedSize(maximum) != uint64_t{UINT32_MAX} + 8)
        return false;

    std::mt19937 random(0x53545244);
    const auto original =
        EncodeByteKeys(std::array{"aa"sv, "ab"sv, "ba"sv}, true);
    for (size_t i = 0; i < 10000; ++i) {
        auto bytes = original;
        for (size_t j = 0; j <= i % 4; ++j)
            bytes[random() % bytes.size()] = random();
        try {
            const ByteKeyBlockView view(bytes);
            std::vector<std::string_view> keys;
            keys.reserve(view.KeyCount());
            for (size_t k = 0; k < view.KeyCount(); ++k)
                keys.push_back(view.KeyAt(k));
            if (EncodeByteKeys(keys, bytes[0] == 3) != bytes)
                return false;
            for (auto key : keys)
                if (!CheckLookup(view, keys, key))
                    return false;
        } catch (const milvus::SegcoreError& error) {
            if (error.get_error_code() != milvus::DataFormatBroken &&
                error.get_error_code() != milvus::Unsupported)
                return false;
        }
    }
    return true;
}

bool
CheckEmpty() {
    const std::vector<uint8_t> empty{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
    const std::vector<uint8_t> empty_key{
        1, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
    if (EncodeByteKeys({}) != empty ||
        EncodeByteKeys(std::span(kKeys).first(1)) != empty_key ||
        EncodeByteKeys(std::array{std::string_view{}}) != empty_key)
        return false;

    NoAllocation guard;
    const ByteKeyBlockView a(empty), b(empty_key);
    return a.KeyCount() == 0 && !a.Find("") && a.LowerBound("") == 0 &&
           a.UpperBound("") == 0 && b.KeyCount() == 1 &&
           b.Find(std::string_view{}) == 0 && b.KeyAt(0).empty() &&
           b.UpperBound("") == 1;
}

bool
CheckRandomAndLarge() {
    std::mt19937 random(0x42595445);
    for (size_t count : {1, 2, 511, 512}) {
        const auto less = [](const std::string& a, const std::string& b) {
            return Compare(a, b) < 0;
        };
        std::set<std::string, decltype(less)> values(less);
        values.emplace();
        if (count > 2) {
            const std::string prefix(70001, 'x');
            values.insert(prefix);
            values.insert(prefix + '\0');
            values.insert(prefix + '\xff');
            values.emplace("中文");
            values.emplace("🙂");
            for (unsigned byte = 0; byte < 256; ++byte)
                values.emplace(1, static_cast<char>(byte));
        }
        while (values.size() < count) {
            std::string value(random() % 80, '\0');
            for (char& byte : value) byte = static_cast<char>(random());
            values.insert(std::move(value));
        }

        const std::vector<std::string> owned(values.begin(), values.end());
        std::vector<std::string_view> keys(owned.begin(), owned.end());
        const auto bytes = EncodeByteKeys(keys);

        std::vector<std::string> queries = owned;
        for (size_t i = 0; i < 2000; ++i) {
            std::string query(random() % 90, '\0');
            for (char& byte : query) byte = static_cast<char>(random());
            queries.push_back(std::move(query));
        }
        NoAllocation guard;

        const ByteKeyBlockView view(bytes);
        if (view.KeyCount() != count)
            return false;
        for (size_t i = 0; i < keys.size(); ++i)
            if (view.KeyAt(i) != keys[i])
                return false;

        for (const auto& query : queries)
            if (!CheckLookup(view, keys, query))
                return false;
    }
    return true;
}

bool
CheckMalformed() {
    for (size_t length = 0; length < kBytes.size(); ++length)
        if (!Fails(
                [&] { ByteKeyBlockView view{std::span(kBytes).first(length)}; },
                milvus::DataFormatBroken))
            return false;

    for (size_t offset : {2, 3, 4, 7, 8, 12, 16, 20, 36}) {
        auto bytes = kBytes;
        bytes[offset] = 255;
        if (!Fails([&] { ByteKeyBlockView view(bytes); },
                   milvus::DataFormatBroken))
            return false;
    }

    for (size_t offset : {0, 1}) {
        auto bytes = kBytes;
        bytes[offset] = 2;
        if (!Fails([&] { ByteKeyBlockView view(bytes); }, milvus::Unsupported))
            return false;
    }

    auto bytes = kBytes;
    bytes.push_back(0);
    if (!Fails([&] { ByteKeyBlockView view(bytes); }, milvus::DataFormatBroken))
        return false;

    bytes = kBytes;
    bytes[46] = 0;  // Non-increasing keys, with otherwise valid offsets.
    if (!Fails([&] { ByteKeyBlockView view(bytes); }, milvus::DataFormatBroken))
        return false;

    bytes = kBytes;
    bytes[16] = 0;  // A second empty key.
    if (!Fails([&] { ByteKeyBlockView view(bytes); }, milvus::DataFormatBroken))
        return false;

    const std::array<std::string_view, 2> duplicate{"same", "same"},
        reversed{"b", "a"};
    const std::vector<std::string_view> excessive(513, "a");
    const ByteKeyBlockView view(kBytes);
    return Fails([&] { EncodeByteKeys(duplicate); }, milvus::UnexpectedError) &&
           Fails([&] { EncodeByteKeys(reversed); }, milvus::UnexpectedError) &&
           Fails([&] { EncodeByteKeys(excessive); }, milvus::UnexpectedError) &&
           Fails([&] { view.KeyAt(7); }, milvus::UnexpectedError) &&
           Fails([&] { view.KeyAt(SIZE_MAX); }, milvus::UnexpectedError);
}

bool
CheckExtentOverflow() {
    // Reserve address space without touching physical pages or reading the keys.
    constexpr size_t size = uint64_t{1} << 32;
    void* memory = mmap(nullptr,
                        size,
                        PROT_READ,
                        MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE,
                        -1,
                        0);
    if (memory == MAP_FAILED)
        return false;

    const auto* data = static_cast<const char*>(memory);
    const std::array too_long{std::string_view(data, size)};
    const std::array total_too_long{std::string_view(data, size - 1), "x"sv};

    const bool rejected =
        Fails([&] { EncodeByteKeys(too_long); }, milvus::UnexpectedError) &&
        Fails([&] { EncodeByteKeys(total_too_long); }, milvus::UnexpectedError);
    return munmap(memory, size) == 0 && rejected;
}

bool
CheckMutations() {
    std::mt19937 random(0x4b455953);
    for (size_t i = 0; i < 10000; ++i) {
        auto bytes = kBytes;
        for (size_t j = 0; j <= i % 4; ++j)
            bytes[random() % bytes.size()] = random();
        try {
            const ByteKeyBlockView view(bytes);
            std::vector<std::string_view> keys;
            keys.reserve(view.KeyCount());
            for (size_t k = 0; k < view.KeyCount(); ++k)
                keys.push_back(view.KeyAt(k));
            if (EncodeByteKeys(keys) != bytes)
                return false;
            for (auto key : keys)
                if (!CheckLookup(view, keys, key))
                    return false;
        } catch (const milvus::SegcoreError& error) {
            if (error.get_error_code() != milvus::DataFormatBroken &&
                error.get_error_code() != milvus::Unsupported)
                return false;
        }
    }
    return true;
}
}  // namespace

TEST(AvocetByteKeys, Contracts) {
    for (auto [name, check] :
         {std::pair<const char*, bool (*)()>{"fixed bytes", CheckFixedBytes},
          {"narrow offsets", CheckNarrowOffsets},
          {"fixed stride", CheckFixedStride},
          {"fixed stride domains", CheckFixedStrideDomains},
          {"empty", CheckEmpty},
          {"random/large", CheckRandomAndLarge},
          {"malformed", CheckMalformed},
          {"extent overflow", CheckExtentOverflow},
          {"mutations", CheckMutations}}) {
        if (!check()) {
            std::cerr << name << " failed\n";
            FAIL() << "contract check failed";
        }
    }
}
