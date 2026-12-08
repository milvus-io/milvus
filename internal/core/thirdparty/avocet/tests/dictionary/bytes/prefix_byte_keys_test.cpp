// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/bytes/prefix_byte_keys.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <memory>
#include <new>
#include <random>
#include <set>
#include <string>
#include <sys/mman.h>
#include <unistd.h>
#include "common/EasyAssert.h"

namespace {
thread_local bool reject_allocation = false;
thread_local bool count_comparisons = false;
thread_local size_t comparisons = 0;
thread_local size_t key_reads = 0;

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

extern "C" int
__real_memcmp(const void*, const void*, size_t);

extern "C" int
__wrap_memcmp(const void* a, const void* b, size_t bytes) {
    if (count_comparisons)
        ++comparisons;
    return __real_memcmp(a, b, bytes);
}

extern "C" std::string_view
__real__ZNK6avocet6detail16ByteKeyBlockView5KeyAtEm(
    const avocet::detail::ByteKeyBlockView*, size_t);

extern "C" std::string_view
__wrap__ZNK6avocet6detail16ByteKeyBlockView5KeyAtEm(
    const avocet::detail::ByteKeyBlockView* view, size_t ordinal) {
    if (count_comparisons)
        ++key_reads;
    return __real__ZNK6avocet6detail16ByteKeyBlockView5KeyAtEm(view, ordinal);
}

namespace {
using namespace avocet::detail;
using namespace std::literals;
const std::array<std::string_view, 3> kKeys{"prefix", "prefixA", "prefixB"};
const std::vector<uint8_t> kEncoded{
    2, 0, 0, 0, 6, 0, 0, 0, 'p', 'r', 'e', 'f', 'i', 'x', 1, 0, 3, 0, 2,   0,
    0, 0, 0, 0, 0, 0, 0, 0, 0,   0,   1,   0,   0,   0,   2, 0, 0, 0, 'A', 'B'};

template <class Action>
bool
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        return e.get_error_code() == code;
    }
    return false;
}

int
Compare(std::string_view a, std::string_view b) {
    for (size_t i = 0; i < std::min(a.size(), b.size()); ++i) {
        const auto x = static_cast<unsigned char>(a[i]),
                   y = static_cast<unsigned char>(b[i]);
        if (x != y)
            return x < y ? -1 : 1;
    }
    return a.size() == b.size() ? 0 : (a.size() < b.size() ? -1 : 1);
}

bool
SizeMatches(std::span<const std::string_view> keys) {
    for (bool narrow : {false, true})
        for (bool fixed : {false, true}) {
            const auto encoded = EncodePrefixByteKeys(keys, fixed, narrow);
            NoAllocation guard;
            if (PrefixByteKeysBuildSize(keys, fixed, narrow) != encoded.size())
                return false;
        }
    return true;
}

bool
Lookup(const PrefixByteKeyBlockView& view,
       std::span<const std::string_view> keys,
       std::string_view query) {
    size_t lower = 0, upper = 0, prefix_upper = 0;
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto order = Compare(keys[i], query),
                   actual = view.CompareKeyAt(i, query);
        if ((order < 0) != (actual < 0) || (order > 0) != (actual > 0))
            return false;
        lower += order < 0;
        upper += order <= 0;
        prefix_upper += Compare(keys[i].substr(0, query.size()), query) <= 0;
    }

    if (view.UpperBoundPrefix(query, SIZE_MAX) != keys.size())
        return false;
    for (size_t begin = 0; begin <= keys.size(); ++begin)
        if (view.UpperBoundPrefix(query, begin) !=
            std::max(begin, prefix_upper))
            return false;

    return view.LowerBound(query) == lower && view.UpperBound(query) == upper &&
           view.UpperBoundPrefix(query) == prefix_upper &&
           view.Find(query) ==
               (lower == upper ? std::nullopt : std::optional(lower));
}

bool
NarrowThresholds() {
    std::array<std::string, 3> owned{std::string(21845, 'a'),
                                     std::string(21846, 'b'),
                                     std::string(21845, 'c')};
    for (auto& key : owned) key[0] = 'a';
    std::array<std::string_view, 3> keys{owned[0], owned[1], owned[2]};

    const auto bytes = EncodePrefixByteKeys(keys, true, true);
    if (bytes[0] != 2 || bytes[9] != 4 || bytes.size() != 65558 ||
        !SizeMatches(keys))
        return false;

    const PrefixByteKeyBlockView view(bytes);
    for (auto key : keys)
        if (!Lookup(view, keys, key))
            return false;

    for (auto& key : owned) key.resize(21846, key.back());
    keys = {owned[0], owned[1], owned[2]};
    const auto fixed = EncodePrefixByteKeys(keys, true, true);
    if (fixed[0] != 3 || fixed.size() != 65546 || !SizeMatches(keys))
        return false;

    const std::vector<uint8_t> golden{
        2, 0, 0, 0, 6, 0, 0, 0, 'p', 'r', 'e', 'f', 'i', 'x', 4,   0,
        3, 0, 2, 0, 0, 0, 0, 0, 0,   0,   1,   0,   2,   0,   'A', 'B'};

    if (EncodePrefixByteKeys(kKeys, false, true) != golden)
        return false;

    const PrefixByteKeyBlockView narrow(golden);
    for (auto key : kKeys)
        if (!Lookup(narrow, kKeys, key))
            return false;
    return true;
}

bool
GuardedShortPrefixes() {
    const auto page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    const auto allocate = [&] {
        auto* p = static_cast<uint8_t*>(mmap(nullptr,
                                             2 * page,
                                             PROT_READ | PROT_WRITE,
                                             MAP_PRIVATE | MAP_ANONYMOUS,
                                             -1,
                                             0));
        if (p == MAP_FAILED)
            throw std::runtime_error("guarded prefix mmap failed");
        if (mprotect(p + page, page, PROT_NONE) != 0) {
            munmap(p, 2 * page);
            throw std::runtime_error("guarded prefix mprotect failed");
        }
        return p;
    };
    const auto release = [page](uint8_t* p) { munmap(p, 2 * page); };
    const std::unique_ptr<uint8_t, decltype(release)> column(allocate(),
                                                             release),
        query(allocate(), release);

    // Place both keys and probes against guard pages to expose word reads past either buffer.
    enum class Shape { Equal, ShortVariable, WideVariable };
    for (const auto common : {""sv, "\x80\0\xff"sv}) {
        for (size_t width = 1; width <= 17; ++width) {
            for (const auto shape :
                 {Shape::Equal, Shape::ShortVariable, Shape::WideVariable}) {
                std::vector<std::string> owned;
                for (unsigned i = 0; i < 31; ++i) {
                    size_t length = width;
                    if (shape == Shape::ShortVariable)
                        length = i == 0 ? 0 : 1 + (7 * i) % (width + 1);
                    else if (shape == Shape::WideVariable)
                        length += (7 * i) % 5;
                    std::string key(length, '\xff');
                    if (length)
                        key[0] = static_cast<char>(8 * i);
                    if (length > 1)
                        key[1] = static_cast<char>(i % 2 ? 0 : 0x80);
                    owned.push_back(std::string(common) + key);
                }

                const std::vector<std::string_view> keys(owned.begin(),
                                                         owned.end());
                for (bool narrow : {false, true})
                    for (bool fixed : {false, true}) {
                        const auto encoded =
                            EncodePrefixByteKeys(keys, fixed, narrow);
                        auto* start = column.get() + page - encoded.size();
                        std::copy(encoded.begin(), encoded.end(), start);
                        const PrefixByteKeyBlockView view(
                            {start, encoded.size()});
                        if (view.Prefix() != common)
                            return false;

                        for (size_t length = 0; length <= width + 1; ++length) {
                            for (unsigned leading :
                                 {0U, 8U, 120U, 128U, 240U, 255U}) {
                                std::string value(length, '\xff');
                                if (length)
                                    value[0] = static_cast<char>(leading);
                                if (length > 1 && leading != 255)
                                    value[1] = '\0';
                                value.insert(0, common);
                                auto* q = query.get() + page - value.size();
                                std::copy(value.begin(), value.end(), q);
                                const std::string_view prefix(
                                    reinterpret_cast<const char*>(q),
                                    value.size());

                                size_t expected = 0;
                                for (auto key : keys)
                                    expected +=
                                        Compare(key.substr(0, prefix.size()),
                                                prefix) <= 0;

                                NoAllocation guard;
                                for (size_t begin = 0; begin <= keys.size();
                                     ++begin) {
                                    comparisons = 0;
                                    key_reads = 0;
                                    count_comparisons = true;
                                    const auto actual =
                                        view.UpperBoundPrefix(prefix, begin);
                                    count_comparisons = false;
                                    if (actual != std::max(begin, expected))
                                        return false;
                                    if (key_reads) {
                                        std::cerr << "prefix reread "
                                                     "column layout\n";
                                        return false;
                                    }

                                    const bool short_word =
                                        length &&
                                        ((width >= 4 && length <= 4) ||
                                         (width >= 8 && length <= 8));
                                    if (shape != Shape::ShortVariable &&
                                        short_word &&
                                        comparisons >
                                            (common.empty() ? 0U : 1U)) {
                                        std::cerr
                                            << "short prefix called memcmp\n";
                                        return false;
                                    }
                                }
                            }
                        }
                    }
            }
        }
    }
    return true;
}

bool
FixedAndLegacy() {
    if (!SizeMatches(kKeys) || EncodePrefixByteKeys(kKeys) != kEncoded)
        return false;
    const auto legacy = EncodeByteKeys(kKeys);
    if (kEncoded.size() + 4 != legacy.size())
        return false;

    NoAllocation guard;
    const PrefixByteKeyBlockView view(kEncoded), raw(legacy);
    if (view.Prefix() != "prefix" || !raw.Prefix().empty() ||
        view.KeyCount() != 3 || view.SuffixAt(0) != "" ||
        view.SuffixAt(1) != "A" || view.SuffixAt(2) != "B" ||
        PrefixByteKeysEncodedSize(kEncoded) != kEncoded.size() ||
        PrefixByteKeysEncodedSize(legacy) != legacy.size())
        return false;

    for (auto q : {""sv,
                   "prefi"sv,
                   "prefix"sv,
                   "prefix\0"sv,
                   "prefixA"sv,
                   "prefixAA"sv,
                   "prefixB"sv,
                   "prefixC"sv,
                   "prefiy"sv,
                   "prefiw"sv})
        if (!Lookup(view, kKeys, q) || !Lookup(raw, kKeys, q))
            return false;

    return view.Prefix().data() ==
               reinterpret_cast<const char*>(kEncoded.data() + 8) &&
           view.SuffixAt(1).data() ==
               reinterpret_cast<const char*>(kEncoded.data() + 38);
}

bool
FixedSuffixes() {
    const std::vector<uint8_t> bytes{2,   0,   0,   0,   6,   0,   0,  0, 'p',
                                     'r', 'e', 'f', 'i', 'x', 3,   0,  3, 0,
                                     1,   0,   0,   0,   'A', 'B', 'C'};
    const std::array<std::string_view, 3> keys{"prefixA", "prefixB", "prefixC"};

    if (!SizeMatches(keys) || EncodePrefixByteKeys(keys, true) != bytes ||
        EncodePrefixByteKeys(kKeys, true) != kEncoded)
        return false;

    const PrefixByteKeyBlockView view(bytes);
    NoAllocation guard;
    const PrefixByteKeyBlockView raw{std::span(bytes).subspan(14)};
    return raw.Find("B") == 1 && view.Prefix() == "prefix" &&
           view.SuffixAt(2) == "C" &&
           PrefixByteKeysEncodedSize(bytes) == bytes.size() &&
           Lookup(view, keys, "prefixB") && Lookup(view, keys, "prefixBB") &&
           Lookup(view, keys, "prefix") && Lookup(view, keys, "prefiy");
}

bool
FixedSuffixDomains() {
    for (const auto& prefix : {std::string("prefix/"),
                               std::string(70001, 'x'),
                               std::string("\0\xff\x80", 3)}) {
        std::vector<std::string> owned;
        owned.reserve(512);
        for (size_t i = 0; i < 512; ++i)
            owned.push_back(prefix + char(i >> 8) + char(i));
        const std::vector<std::string_view> keys(owned.begin(), owned.end());
        if (!SizeMatches(keys))
            return false;
        const auto bytes = EncodePrefixByteKeys(keys, true);
        if (bytes.size() != 16 + prefix.size() + 1024)
            return false;
        NoAllocation guard;
        const PrefixByteKeyBlockView view(bytes);
        for (size_t i = 0; i < keys.size(); ++i)
            if (view.Find(keys[i]) != i || view.LowerBound(keys[i]) != i ||
                view.UpperBound(keys[i]) != i + 1)
                return false;
        for (auto query : {keys.front(), keys[keys.size() / 2], keys.back()})
            if (!Lookup(view, keys, query) ||
                !Lookup(view, keys, query.substr(0, query.size() - 1)))
                return false;
    }

    const std::array<std::string_view, 3> unicode{
        "路径/中", "路径/丰", "路径/串"};
    const auto bytes = EncodePrefixByteKeys(unicode, true);
    {
        NoAllocation guard;
        const PrefixByteKeyBlockView view(bytes);
        if (view.Prefix() != "路径/\xe4\xb8"sv ||
            !Lookup(view, unicode, "路径/丰") ||
            !Lookup(view, unicode, "路径/串A"))
            return false;
    }

    for (size_t length = 0; length < bytes.size(); ++length)
        if (!Fails(
                [&] {
                    PrefixByteKeyBlockView bad{std::span(bytes).first(length)};
                },
                milvus::DataFormatBroken))
            return false;
    return true;
}

bool
Fallback() {
    for (const auto keys : {std::vector<std::string_view>{},
                            {""},
                            {"single"},
                            {"", "long"},
                            {"a", "z"},
                            {"abcdefgh0", "abcdefgh1"},
                            {"abcd0", "abcd1", "abcd2"}}) {
        if (!SizeMatches(keys))
            return false;
        const auto bytes = EncodePrefixByteKeys(keys);
        if (bytes != EncodeByteKeys(keys))
            return false;
        NoAllocation guard;
        const PrefixByteKeyBlockView view(bytes);
        if (view.KeyCount() != keys.size() || !view.Prefix().empty())
            return false;
        for (auto key : keys)
            if (!Lookup(view, keys, key))
                return false;
        if (!Lookup(view, keys, "missing"))
            return false;
    }

    const std::array<std::string_view, 2> boundary{"abcdefghi0", "abcdefghi1"};
    return SizeMatches(boundary) && EncodePrefixByteKeys(boundary).size() + 1 ==
                                        EncodeByteKeys(boundary).size();
}

bool
BinaryAndLong() {
    std::mt19937 random(0x50524658);
    for (const auto prefix : {std::string("\0\xff\x80/prefix", 10),
                              std::string(70001, 'x'),
                              std::string("unicode/\xe4\xb8", 10)}) {
        for (size_t count : {size_t{2}, size_t{511}, size_t{512}}) {
            std::set<std::string> values;
            values.insert(prefix);
            while (values.size() < count) {
                std::string key = prefix;
                for (size_t i = 0, n = 1 + random() % 10; i < n; ++i)
                    key.push_back(static_cast<char>(random()));
                values.insert(std::move(key));
            }

            const std::vector<std::string> owned(values.begin(), values.end());
            const std::vector<std::string_view> keys(owned.begin(),
                                                     owned.end());
            if (!SizeMatches(keys))
                return false;
            const auto bytes = EncodePrefixByteKeys(keys);
            if (bytes.size() >= EncodeByteKeys(keys).size())
                return false;

            std::vector<std::string> queries{
                prefix.substr(0, prefix.size() - 1),
                prefix + '\0',
                prefix + '\xff',
                "",
                "zzz"};
            for (size_t i = 0; i < 64; ++i) {
                std::string query = prefix;
                for (size_t j = 0, n = random() % 12; j < n; ++j)
                    query.push_back(static_cast<char>(random()));
                queries.push_back(std::move(query));
            }
            NoAllocation guard;

            const PrefixByteKeyBlockView view(bytes);
            if (view.KeyCount() != count || view.Prefix() != prefix)
                return false;
            for (size_t i = 0; i < count; ++i) {
                if (view.SuffixAt(i) != keys[i].substr(prefix.size()) ||
                    view.Find(keys[i]) != i || view.LowerBound(keys[i]) != i ||
                    view.UpperBound(keys[i]) != i + 1)
                    return false;
            }

            for (const auto& query : queries)
                if (!Lookup(view, keys, query))
                    return false;
        }
    }

    // The longest byte prefix may split a UTF-8 scalar; the column does not validate UTF-8.
    const std::array<std::string_view, 3> unicode{
        "路径/中", "路径/丰", "路径/串"};
    const auto bytes = EncodePrefixByteKeys(unicode);
    const PrefixByteKeyBlockView view(bytes);
    return view.Prefix() == "路径/\xe4\xb8"sv &&
           Lookup(view, unicode, unicode[1]);
}

bool
Malformed() {
    for (size_t length = 0; length < kEncoded.size(); ++length)
        if (!Fails(
                [&] {
                    PrefixByteKeyBlockView v{std::span(kEncoded).first(length)};
                },
                milvus::DataFormatBroken))
            return false;

    for (size_t offset :
         {size_t{0}, size_t{1}, size_t{2}, size_t{3}, size_t{14}, size_t{15}}) {
        auto bytes = kEncoded;
        bytes[offset] = 99;
        if (!Fails([&] { PrefixByteKeyBlockView v(bytes); },
                   milvus::Unsupported))
            return false;
    }

    for (size_t offset : {size_t{4},
                          size_t{7},
                          size_t{16},
                          size_t{17},
                          size_t{18},
                          size_t{22},
                          size_t{26},
                          size_t{30},
                          size_t{34}}) {
        auto bytes = kEncoded;
        bytes[offset] = 255;
        if (!Fails([&] { PrefixByteKeyBlockView v(bytes); },
                   milvus::DataFormatBroken))
            return false;
    }

    auto bytes = kEncoded;
    bytes[4] = 0;
    if (!Fails([&] { PrefixByteKeyBlockView v(bytes); },
               milvus::DataFormatBroken))
        return false;

    bytes = kEncoded;
    bytes.back() = 'A';
    if (!Fails([&] { PrefixByteKeyBlockView v(bytes); },
               milvus::DataFormatBroken))
        return false;

    bytes = kEncoded;
    bytes.push_back(0);
    if (PrefixByteKeysEncodedSize(bytes) != kEncoded.size() ||
        !Fails([&] { PrefixByteKeyBlockView v(bytes); },
               milvus::DataFormatBroken))
        return false;

    for (size_t count : {size_t{0}, size_t{1}}) {
        auto body = EncodeByteKeys(std::span(kKeys).first(count));
        bytes.assign(kEncoded.begin(), kEncoded.begin() + 14);
        bytes.insert(bytes.end(), body.begin(), body.end());
        if (!Fails([&] { PrefixByteKeyBlockView v(bytes); },
                   milvus::DataFormatBroken))
            return false;
    }

    const PrefixByteKeyBlockView view(kEncoded);
    const std::array<std::string_view, 2> duplicate{"same", "same"},
        reversed{"z", "a"};
    const std::vector<std::string_view> excessive(513, "a");
    return Fails([&] { view.SuffixAt(3); }, milvus::UnexpectedError) &&
           Fails([&] { view.CompareKeyAt(SIZE_MAX, ""); },
                 milvus::UnexpectedError) &&
           Fails([&] { EncodePrefixByteKeys(duplicate); },
                 milvus::UnexpectedError) &&
           Fails([&] { EncodePrefixByteKeys(reversed); },
                 milvus::UnexpectedError) &&
           Fails([&] { EncodePrefixByteKeys(excessive); },
                 milvus::UnexpectedError) &&
           Fails([&] { PrefixByteKeysBuildSize(duplicate); },
                 milvus::UnexpectedError) &&
           Fails([&] { PrefixByteKeysBuildSize(reversed); },
                 milvus::UnexpectedError) &&
           Fails([&] { PrefixByteKeysBuildSize(excessive); },
                 milvus::UnexpectedError);
}

bool
Extent() {
    constexpr size_t size = uint64_t{1} << 32;
    void* address = mmap(nullptr,
                         size,
                         PROT_READ,
                         MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE,
                         -1,
                         0);
    if (address == MAP_FAILED)
        return false;

    const auto* data = static_cast<const char*>(address);
    const std::array huge{std::string_view(data, size)};
    const std::array total{std::string_view(data, size - 1), "x"sv};

    const bool rejected =
        Fails([&] { EncodePrefixByteKeys(huge); }, milvus::UnexpectedError) &&
        Fails([&] { EncodePrefixByteKeys(total); }, milvus::UnexpectedError) &&
        Fails([&] { PrefixByteKeysBuildSize(huge); },
              milvus::UnexpectedError) &&
        Fails([&] { PrefixByteKeysBuildSize(total); }, milvus::UnexpectedError);

    if (munmap(address, size) != 0 || !rejected)
        return false;

    // A small encoded column must not bypass the original full-key uint32 domain.
    std::vector<std::string> owned;
    for (size_t i = 0; i < 512; ++i) owned.push_back(std::to_string(1000 + i));

    const std::vector<std::string_view> keys(owned.begin(), owned.end());

    for (bool fixed : {false, true}) {
        const auto suffixes = EncodeByteKeys(keys, fixed);
        constexpr uint32_t prefix = (1 << 23) - 4;
        std::vector<uint8_t> encoded(8 + prefix, 'x');
        std::fill_n(encoded.begin(), 8, 0);
        encoded[0] = 2;
        for (unsigned i = 0; i < 4; ++i)
            encoded[4 + i] = static_cast<uint8_t>(prefix >> (8 * i));
        encoded.insert(encoded.end(), suffixes.begin(), suffixes.end());
        if (!Fails([&] { PrefixByteKeyBlockView v(encoded); },
                   milvus::DataFormatBroken))
            return false;
    }
    return true;
}

bool
Mutations() {
    std::mt19937 random(0x5052464d);
    for (size_t attempt = 0; attempt < 10000; ++attempt) {
        auto bytes = kEncoded;
        for (size_t i = 0; i <= attempt % 4; ++i)
            bytes[random() % bytes.size()] = static_cast<uint8_t>(random());
        try {
            const PrefixByteKeyBlockView view(bytes);
            std::vector<std::string> owned;
            owned.reserve(view.KeyCount());
            for (size_t i = 0; i < view.KeyCount(); ++i)
                owned.push_back(std::string(view.Prefix()) +
                                std::string(view.SuffixAt(i)));
            const std::vector<std::string_view> keys(owned.begin(),
                                                     owned.end());
            if (PrefixByteKeysEncodedSize(bytes) != bytes.size())
                return false;
            for (const auto& key : keys)
                if (!Lookup(view, keys, key))
                    return false;
            if (!Lookup(view, keys, "") || !Lookup(view, keys, "prefixAA"))
                return false;
        } catch (const milvus::SegcoreError& e) {
            if (e.get_error_code() != milvus::DataFormatBroken &&
                e.get_error_code() != milvus::Unsupported)
                return false;
        }
    }
    return true;
}
}  // namespace

TEST(AvocetPrefixByteKeys, Contracts) {
    for (auto [name, check] :
         {std::pair<const char*, bool (*)()>{"fixed/legacy", FixedAndLegacy},
          {"narrow thresholds", NarrowThresholds},
          {"fixed suffixes", FixedSuffixes},
          {"fixed suffix domains", FixedSuffixDomains},
          {"guarded short prefixes", GuardedShortPrefixes},
          {"fallback", Fallback},
          {"binary/long", BinaryAndLong},
          {"malformed", Malformed},
          {"extent", Extent},
          {"mutations", Mutations}}) {
        if (!check()) {
            std::cerr << name << " failed\n";
            FAIL() << "contract check failed";
        }
    }
}
