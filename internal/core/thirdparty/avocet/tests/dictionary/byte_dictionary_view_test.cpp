// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/byte_dictionary_view.h"
#include "engine/built/byte_dictionary.h"
#include "engine/byte_query.h"
#include "storage/cached_storage.h"
#include "support/query_memory_fixture.h"
#include "base/query_memory.h"
#include <sys/mman.h>
#include <unistd.h>
#include "cachinglayer/Manager.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "folly/hash/Checksum.h"
#include <array>
#include <iostream>
#include <stdexcept>
#include <tuple>

namespace {
size_t descriptor_reads = 0;
}

extern "C" avocet::detail::KeyTermDescriptor<std::string_view>
RealDescriptorAt(const void*, size_t, std::string_view) asm(
    "__real__ZNK6avocet6detail21PostingDescriptorView2AtEmSt17basic_string_"
    "viewIcSt11char_traitsIcEE");
extern "C" avocet::detail::KeyTermDescriptor<std::string_view>
WrapDescriptorAt(const void*, size_t, std::string_view) asm(
    "__wrap__ZNK6avocet6detail21PostingDescriptorView2AtEmSt17basic_string_"
    "viewIcSt11char_traitsIcEE");

extern "C" avocet::detail::KeyTermDescriptor<std::string_view>
WrapDescriptorAt(const void* self, size_t ordinal, std::string_view key) {
    ++descriptor_reads;
    return RealDescriptorAt(self, ordinal, key);
}

namespace {
using namespace avocet;
using namespace avocet::detail;
constexpr int64_t kCapacity = 64 * 1024 * 1024;

void
Require(bool value, const char* why) {
    if (!value)
        throw std::runtime_error(why);
}

template <class F>
void
Fails(F action, milvus::ErrorCode code = milvus::DataFormatBroken) {
    try {
        action();
    } catch (const milvus::SegcoreError& error) {
        Require(error.get_error_code() == code, "wrong view error category");
        return;
    }
    throw std::runtime_error("expected view failure");
}

std::optional<std::span<const uint8_t>>
Positions(const ByteDictionary& d) {
    return d.HasPositions() ? std::optional(d.PositionData()) : std::nullopt;
}

void
Queries(const ByteDictionaryView& view) {
    Require(view.DocumentCount() == 4 && view.TermCount() == 3,
            "view counts differ");

    ByteQueryExecutor q(view, nullptr);
    std::array<uint64_t, 1> words{};
    const BitmapView output{words, 4};
    const std::array<std::string_view, 2> terms{"alpha", "beta"};

    q.In(std::span(terms).first(1), output, ResultMode::Overwrite);
    Require(words[0] == 3, "view IN differs");

    q.Range({RangeBound<std::string_view>{"beta", true}, {}},
            output,
            ResultMode::Overwrite);
    Require(words[0] == 5, "view range differs");

    q.Filter({PatternKind::Regex, "^a"}, output, ResultMode::Overwrite);
    Require(words[0] == 3, "view regex differs");

    q.Match(terms, 2, output, ResultMode::Overwrite);
    Require(words[0] == 1, "view match differs");

    q.Fuzzy(std::span(terms).first(1), 0, output, ResultMode::Overwrite);
    Require(words[0] == 3, "view fuzzy differs");

    if (view.HasPositions()) {
        const std::array<uint32_t, 2> offsets{0, 1};
        q.Phrase(terms, offsets, 0, output, ResultMode::Overwrite);
        Require(words[0] == 1, "view phrase differs");
    }
}

ByteDictionary
Fixture(DictionaryKind kind, bool positioned = true) {
    return {{{"alpha", 0, 0},
             {"beta", 0, positioned ? 1u : 0u},
             {"alpha", 1, 0},
             {"gamma", 2, 0}},
            4,
            1024,
            nullptr,
            ByteKeyType::Utf8,
            positioned,
            kind};
}

// Filtering keys must not materialize descriptors for rejected terms.
void
FilteredDescriptors() {
    for (bool positioned : {false, true}) {
        constexpr size_t count = 1025;
        std::vector<std::string> keys;
        keys.reserve(count);
        for (size_t i = 0; i < count; ++i)
            keys.push_back("key" + std::to_string(10000 + i));

        std::vector<ByteKeyDocument> records;
        records.reserve(count);
        for (size_t i = 0; i < count; ++i)
            records.push_back({keys[i], static_cast<uint32_t>(i), 0});

        const ByteDictionary d(
            records, count, 1 << 20, nullptr, ByteKeyType::Utf8, positioned);
        const ByteDirectoryView directory(d.DirectoryData());
        const auto region = directory.Block(0).region;
        Require(
            ByteBlockView(
                d.DictionaryData().subspan(region.offset, region.length),
                count,
                d.PostingData().size(),
                positioned ? std::optional<uint64_t>(d.PositionData().size())
                           : std::nullopt)
                .HasCompactDescriptors(),
            "filter fixture does not exercise compact descriptors");

        for (bool reject_all : {false, true}) {
            auto cursor = d.Select({});
            size_t tested = 0, accepted = 0;
            descriptor_reads = 0;
            while (const auto term = cursor.Next([&](std::string_view key) {
                Require(key == keys[tested], "filter changed ordered keys");
                const auto ordinal = tested++;
                return !reject_all && ordinal % 127 == 0;
            })) {
                Require(term->key == keys[accepted * 127] &&
                            term->max_docid == accepted * 127,
                        "filtered descriptor does not match its key");
                ++accepted;
            }
            Require(tested == count, "filter did not visit every key");
            Require(descriptor_reads == accepted,
                    "rejected keys materialized posting descriptors");
            Require(accepted == (reject_all ? 0 : 9), "filtered count differs");
            Require(!cursor.Next(), "filtered cursor EOF is not sticky");
        }
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());

        auto cursor = d.Select({}, &context);
        size_t calls = 0;
        Fails(
            [&] {
                cursor.Next([&](auto) {
                    if (++calls == count)
                        source.requestCancellation();
                    return false;
                });
            },
            milvus::FollyCancel);

        Require(calls == count, "filter cancellation skipped a key");

        auto fresh = d.Select({});
        Require(fresh.Next()->max_docid == 0,
                "cancelled filter damaged independent cursor");
    }
}

void
RejectedBlockPrefixes() {
    constexpr size_t rejected = 8193;
    std::vector<std::string> keys;
    keys.reserve(rejected + 1);
    for (size_t i = 0; i < rejected; ++i)
        keys.push_back("reject/" + std::to_string(10000 + i));
    keys.push_back("tail/match");

    std::vector<ByteKeyDocument> records;
    records.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i)
        records.push_back({keys[i], static_cast<uint32_t>(i), 0});

    for (auto kind : {DictionaryKind::Sorted, DictionaryKind::SortedResident})
        for (bool positioned : {false, true}) {
            const ByteDictionary d(records,
                                   keys.size(),
                                   1 << 20,
                                   nullptr,
                                   ByteKeyType::Utf8,
                                   positioned,
                                   kind);
            const ByteDirectoryView directory(d.DirectoryData());
            Require(directory.BlockCount() == 17 &&
                        directory.Block(16).first_key == keys[rejected - 1],
                    "prefix fixture must retain a mixed final block");
            using Bound = RangeBound<std::string_view>;

            const std::array<Range<std::string_view>, 4> ranges{
                Range<std::string_view>{},
                {{Bound{keys[123], false}}, {Bound{keys.back(), false}}},
                {{}, {Bound{keys[4096], false}}},
                {{Bound{keys[rejected - 1], true}}, {}}};
            for (size_t i = 0; i < ranges.size(); ++i) {
                auto cursor = d.Select(ranges[i]);
                size_t calls = 0, accepted = 0;
                const KeyFilter filter = [&](std::string_view key) {
                    ++calls;
                    const bool matches = key == keys.back();
                    return KeyFilterResult{matches, matches ? 0U : 7U};
                };
                while (const auto term = cursor.Next(filter)) {
                    Require(
                        term->key == keys.back() && term->max_docid == rejected,
                        "directory skipping lost a boundary match");
                    ++accepted;
                }
                Require(accepted == (i == 0 || i == 3 ? 1U : 0U),
                        "directory skipping changed range membership");
                Require(calls == std::array<size_t, 4>{3, 2, 1, 2}[i],
                        "rejected prefix revisited interior blocks");
                Require(!cursor.Next(), "pruned cursor EOF is not sticky");
            }
        }
}

void
Reopen() {
    for (auto kind : {DictionaryKind::Sorted, DictionaryKind::BlockTree})
        for (auto backing : {CacheBacking::Memory, CacheBacking::LocalFile})
            for (bool positioned : {false, true}) {
                auto d = Fixture(kind, positioned);
                const std::array<std::span<const uint8_t>, 4> parts{
                    d.DirectoryData(),
                    d.DictionaryData(),
                    d.PostingData(),
                    d.PositionData()};
                std::vector<CachedEntry> entries;
                for (auto part : parts)
                    entries.push_back(
                        {{std::make_shared<milvus::MemoryInputStream>(
                              part.data(), part.size()),
                          0,
                          part.size(),
                          ~folly::crc32c(part.data(), part.size())},
                         true});
                auto storage = std::make_unique<CachedStorage>(
                    std::move(entries),
                    backing,
                    backing == CacheBacking::LocalFile ? "/tmp" : "");
                auto lease = storage->PrepareAll(kCapacity, nullptr);
                auto bytes = [&](size_t i) {
                    return lease.Bytes({i, 0, parts[i].size()});
                };
                const ByteDictionaryView view(
                    bytes(0),
                    bytes(1),
                    bytes(2),
                    positioned ? std::optional(bytes(3)) : std::nullopt,
                    ByteKeyType::Utf8);
                storage->Evict();
                Queries(view);
                storage.reset();
                d = ByteDictionary(
                    {},
                    0);  // Only the retained lease now owns the queried bytes.
                Queries(view);
            }
}

void
Invalid() {
    for (auto kind : {DictionaryKind::Sorted, DictionaryKind::BlockTree}) {
        const auto d = Fixture(kind);
        auto open = [&](std::span<const uint8_t> meta,
                        std::span<const uint8_t> dict,
                        std::span<const uint8_t> post,
                        std::optional<std::span<const uint8_t>> pos,
                        ByteKeyType key = ByteKeyType::Utf8) {
            return ByteDictionaryView(meta, dict, post, pos, key);
        };

        Fails(
            [&] {
                open(d.DirectoryData(),
                     d.DictionaryData(),
                     d.PostingData(),
                     {},
                     ByteKeyType::Bytes);
            },
            milvus::Unsupported);

        Fails(
            [&] {
                open(d.DirectoryData(),
                     d.DictionaryData(),
                     d.PostingData(),
                     Positions(d),
                     static_cast<ByteKeyType>(0));
            },
            milvus::UnexpectedError);

        Fails([&] {
            open(d.DirectoryData(),
                 d.DictionaryData().first(d.DictionaryData().size() - 1),
                 d.PostingData(),
                 Positions(d));
        });

        Fails([&] {
            open(d.DirectoryData(),
                 d.DictionaryData(),
                 d.PostingData().first(d.PostingData().size() - 1),
                 Positions(d));
        });

        Fails([&] {
            open(d.DirectoryData(), d.DictionaryData(), d.PostingData(), {});
        });
        Fails([&] {
            open(d.DirectoryData(),
                 d.DictionaryData(),
                 d.PostingData(),
                 d.PositionData().first(d.PositionData().size() - 1));
        });

        for (size_t i = 0; i < d.DirectoryData().size(); ++i)
            Fails([&] {
                open(d.DirectoryData().first(i),
                     d.DictionaryData(),
                     d.PostingData(),
                     Positions(d));
            });

        auto meta = std::vector<uint8_t>(d.DirectoryData().begin(),
                                         d.DirectoryData().end());
        meta[12] = 255;
        Fails(
            [&] {
                open(meta, d.DictionaryData(), d.PostingData(), Positions(d));
            },
            milvus::Unsupported);
        meta[12] = 3;
        if (meta[8] > 2)
            Fails(
                [&] {
                    open(meta,
                         d.DictionaryData(),
                         d.PostingData(),
                         Positions(d));
                },
                milvus::Unsupported);
        meta[8] =
            2;  // Inline uses v2; test its malformed body separately from an unknown version.
        Fails(
            [&] {
                open(meta, d.DictionaryData(), d.PostingData(), Positions(d));
            },
            milvus::DataFormatBroken);
        meta.assign(d.DirectoryData().begin(), d.DirectoryData().end());
        meta[24] = 4;
        Fails([&] {
            open(meta, d.DictionaryData(), d.PostingData(), Positions(d));
        });

        const auto plain = Fixture(kind, false);
        Fails([&] {
            open(plain.DirectoryData(),
                 plain.DictionaryData(),
                 plain.PostingData(),
                 std::span<const uint8_t>{});
        });
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        source.requestCancellation();
        Fails(
            [&] {
                ByteDictionaryView v(d.DirectoryData(),
                                     d.DictionaryData(),
                                     d.PostingData(),
                                     Positions(d),
                                     ByteKeyType::Utf8,
                                     &context);
            },
            milvus::FollyCancel);
    }
}

void
LogicalValidation() {
    for (auto kind : {DictionaryKind::Sorted, DictionaryKind::BlockTree}) {
        // Metadata boundaries are valid Utf8, but a later stored key is not.
        const std::string bad_key("b\xff", 2);
        const ByteDictionary binary({{"a", 0}, {bad_key, 1}},
                                    2,
                                    1024,
                                    nullptr,
                                    ByteKeyType::Bytes,
                                    false,
                                    kind);

        auto meta = std::vector<uint8_t>(binary.DirectoryData().begin(),
                                         binary.DirectoryData().end());
        meta[13] = static_cast<uint8_t>(ByteKeyType::Utf8);
        Fails([&] {
            ByteDictionaryView view(meta,
                                    binary.DictionaryData(),
                                    binary.PostingData(),
                                    {},
                                    ByteKeyType::Utf8);
        });

        ByteDictionaryView raw(binary.DirectoryData(),
                               binary.DictionaryData(),
                               binary.PostingData(),
                               {},
                               ByteKeyType::Bytes);
        Require(raw.Find(bad_key)->max_docid == 1,
                "binary keys were interpreted as Utf8");

        // Equal-sized but mismatching actual block bounds must not be accepted.
        const ByteDictionary left(
            {{"a", 0}}, 1, 1024, nullptr, ByteKeyType::Bytes, false, kind);
        const ByteDictionary right(
            {{"b", 0}}, 1, 1024, nullptr, ByteKeyType::Bytes, false, kind);
        if (kind == DictionaryKind::Sorted)
            Fails([&] {
                ByteDictionaryView view(left.DirectoryData(),
                                        right.DictionaryData(),
                                        {},
                                        {},
                                        ByteKeyType::Bytes);
            });

        for (bool positioned : {false, true}) {
            const ByteDictionary empty(
                {}, 0, 1024, nullptr, ByteKeyType::Utf8, positioned, kind);
            const ByteDictionaryView view(empty.DirectoryData(),
                                          empty.DictionaryData(),
                                          empty.PostingData(),
                                          Positions(empty),
                                          ByteKeyType::Utf8);
            Require(!view.TermCount() && !view.DocumentCount() &&
                        !view.Find("a") && !view.Select({}).Next(),
                    "empty view differs");
            ByteQueryExecutor query(view, nullptr);
            query.Range({}, {{}, 0}, ResultMode::Overwrite);
        }
    }
}

void
BoundedAccess() {
    const auto size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    void* inaccessible =
        mmap(nullptr, size, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    Require(inaccessible != MAP_FAILED, "test mmap failed");
    for (auto kind : {DictionaryKind::Sorted, DictionaryKind::BlockTree}) {
        const auto d = Fixture(kind, false);
        const auto unreadable = std::span(
            static_cast<const uint8_t*>(inaccessible), d.PostingData().size());
        const ByteDictionaryView view(d.DirectoryData(),
                                      d.DictionaryData(),
                                      unreadable,
                                      {},
                                      ByteKeyType::Utf8);
        Require(view.Find("gamma")->max_docid == 2,
                "singleton unexpectedly read posting bytes");

        const auto bad_dictionary =
            std::span(static_cast<const uint8_t*>(inaccessible),
                      d.DictionaryData().size());
        Fails(
            [&] {
                ByteDictionaryView v(d.DirectoryData(),
                                     bad_dictionary,
                                     unreadable,
                                     {},
                                     ByteKeyType::Bytes);
            },
            milvus::Unsupported);

        auto meta = std::vector<uint8_t>(d.DirectoryData().begin(),
                                         d.DirectoryData().end());
        meta[13] = static_cast<uint8_t>(NumericKeyType::Int64);
        Fails(
            [&] {
                ByteDictionaryView v(
                    meta, bad_dictionary, unreadable, {}, ByteKeyType::Utf8);
            },
            milvus::Unsupported);
        Fails([&] {
            ByteDictionaryView v(d.DirectoryData(),
                                 bad_dictionary,
                                 unreadable.first(unreadable.size() - 1),
                                 {},
                                 ByteKeyType::Utf8);
        });
    }
    Require(munmap(inaccessible, size) == 0, "test munmap failed");
}

// Block prefixes can end inside a code point; only prefix + suffix is a UTF-8 key.
void
SplitUtf8Keys() {
    for (const auto& [prefix, tail, valid] :
         std::array<std::tuple<std::string, std::string, bool>, 10>{
             {{"\xc2", "", true},
              {"\xe4", "\x80", true},
              {"\xe4\xb8", "", true},
              {"\xf1", "\x80\x80", true},
              {"\xf0\x9f", "\x80", true},
              {"\xf0\x9f\x98", "", true},
              {"\xc0", "", false},
              {"\xe0\x80", "", false},
              {"\xed\xa0", "", false},
              {"\xf4\x90\x80", "", false}}}) {
        std::vector<std::string> keys;
        keys.reserve(64);
        std::vector<DictionaryTerm> terms;
        terms.reserve(64);
        for (size_t i = 0; i < 64; ++i) {
            keys.push_back(prefix + static_cast<char>(0x80 + i) + tail);
            terms.push_back(
                {keys.back(), {1, 0, static_cast<uint32_t>(i), {}}});
        }

        const auto tree = BuildBlockTree(terms, {64, 0, {}});
        bool split = false;
        for (size_t offset = 0; offset < tree.bytes.size();) {
            const auto rest = std::span(tree.bytes).subspan(offset);
            const auto length = BlockTreeBlockEncodedSize(rest);
            const BlockTreeBlockView block(
                rest.first(length), offset, {64, 0, {}});
            split |= block.Prefix() == prefix;
            offset += length;
        }
        Require(split,
                "UTF-8 fixture did not split a code point across prefix and "
                "suffix");

        const auto meta = EncodeBlockTreeDirectory({64,
                                                    64,
                                                    tree.bytes.size(),
                                                    0,
                                                    tree.terms_index,
                                                    ByteKeyType::Utf8,
                                                    {}});
        avocet::test::Trace scratch;
        auto open = [&] {
            return ByteDictionaryView(
                meta, tree.bytes, {}, {}, ByteKeyType::Utf8, nullptr, &scratch);
        };

        if (valid) {
            const auto view = open();
            for (size_t i = 0; i < keys.size(); ++i) {
                const auto found = view.Find(keys[i]);
                Require(found && found->max_docid == i,
                        "split UTF-8 key lookup differs");
            }
        } else {
            Fails(open);
            auto binary = meta;
            binary[13] = static_cast<uint8_t>(ByteKeyType::Bytes);
            const ByteDictionaryView view(binary,
                                          tree.bytes,
                                          {},
                                          {},
                                          ByteKeyType::Bytes,
                                          nullptr,
                                          &scratch);
            Require(view.TermCount() == 64 && view.Find(keys.back()),
                    "Bytes view rejected a binary key");
        }
        Require(!scratch.used, "UTF-8 validation retained opening scratch");
    }
}

void
OpeningResources() {
    std::vector<std::string> keys;
    keys.reserve(1300);
    for (size_t i = 0; i < 1300; ++i)
        keys.push_back(std::string(300, 'x') + std::to_string(10000 + i));

    std::vector<ByteKeyDocument> records;
    records.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i)
        records.push_back({keys[i], static_cast<uint32_t>(i)});

    const ByteDictionary d(records,
                           keys.size(),
                           1024 * 1024,
                           nullptr,
                           ByteKeyType::Utf8,
                           false,
                           DictionaryKind::BlockTree);

    avocet::test::Trace trace;
    auto open = [&](milvus::OpContext* context,
                    std::pmr::memory_resource* resource) {
        return ByteDictionaryView(d.DirectoryData(),
                                  d.DictionaryData(),
                                  d.PostingData(),
                                  {},
                                  ByteKeyType::Utf8,
                                  context,
                                  resource);
    };

    {
        const auto view = open(nullptr, &trace);
        Require(trace.used == 0, "view retained opening scratch");

        auto cursor = view.Select({});
        std::vector<std::string_view> sorted(keys.begin(), keys.end());
        std::sort(sorted.begin(), sorted.end());
        for (auto key : sorted) {
            auto term = cursor.Next();
            Require(term && term->key == key,
                    "multi-level reopened traversal differs");
            Require(view.Find(key)->max_docid ==
                        static_cast<uint32_t>(
                            std::stoi(std::string(key.substr(300))) - 10000),
                    "reopened exact lookup differs");
        }

        Require(!cursor.Next(), "reopened traversal has extra term");
    }

    const auto calls = trace.calls, peak = trace.peak;
    Require(calls > 0 && peak > 0,
            "BlockTree opening did not exercise scratch");

    for (size_t i = 0; i < calls; ++i) {
        trace.Reset();
        trace.fail_at = i;
        bool failed = false;
        try {
            open(nullptr, &trace);
        } catch (const std::bad_alloc&) {
            failed = true;
        }
        Require(failed && trace.used == 0,
                "opening allocation failure leaked scratch");
        trace.Reset();
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        trace.cancel_at = i;
        trace.cancel = &source;
        Fails([&] { open(&context, &trace); }, milvus::FollyCancel);
        Require(trace.used == 0, "opening cancellation leaked scratch");
    }

    trace.Reset();
    const auto view = [&] {
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        auto result = open(&context, &trace);
        source.requestCancellation();
        return result;
    }();
    Require(view.Find(keys.front())->min_docid == 0,
            "view retained opening context");

    Fails([&] { open(nullptr, nullptr); }, milvus::UnexpectedError);

    QueryMemoryResource exact(peak);
    open(nullptr, &exact);
    Require(exact.Used() == 0, "opening budget was retained");

    QueryMemoryResource small(peak - 1);
    Fails([&] { open(nullptr, &small); }, milvus::InsufficientResource);
    Require(small.Used() == 0, "failed opening budget was retained");
}

}  // namespace

TEST(AvocetByteDictionaryView, Contracts) {
    milvus::cachinglayer::Manager::ConfigureTieredStorage(
        {},
        {kCapacity, kCapacity, kCapacity, kCapacity, kCapacity, kCapacity},
        false,
        true,
        {0, false, 1000},
        std::chrono::milliseconds(0));
    FilteredDescriptors();
    RejectedBlockPrefixes();
    Reopen();
    Invalid();
    LogicalValidation();
    SplitUtf8Keys();
    BoundedAccess();
    OpeningResources();

    auto& manager = milvus::cachinglayer::Manager::GetInstance();
    Require(manager.ReserveLoadingResourceWithTimeout(
                {kCapacity, kCapacity}, std::chrono::milliseconds(0)),
            "view leaked cache resource");
    manager.ReleaseLoadingResource({kCapacity, kCapacity});
    std::cout << "borrowed byte dictionary validation and cached queries "
                 "passed\n";
}
