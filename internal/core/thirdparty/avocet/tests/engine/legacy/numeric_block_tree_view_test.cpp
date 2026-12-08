// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "engine/legacy/numeric_block_tree_view.h"
#include "dictionary/blocktree/block_tree_dictionary.h"
#include "dictionary/blocktree/block_tree_directory.h"
#include "posting/posting_list.h"
#include "base/query_memory.h"
#include "support/query_memory_fixture.h"
#include <array>
#include <bit>
#include <future>
#include <iostream>
#include <limits>
#include <map>
#include <numeric>
#include <random>
#include <stdexcept>
#include <sys/mman.h>
#include <unistd.h>

namespace {
thread_local size_t allocations = 0;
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
using Oracle = std::map<int64_t, std::vector<uint32_t>>;

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

template <class Action>
void
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& error) {
        Require(error.get_error_code() == code,
                "wrong numeric view error category");
        return;
    }
    throw std::runtime_error("expected numeric view failure");
}

struct Fixture {
    std::vector<uint8_t> metadata, dictionary, postings;

    Fixture(const Oracle& model,
            uint64_t documents,
            NumericKeyType type = NumericKeyType::Int64,
            bool narrow = false) {
        std::vector<EncodedInt64> keys;
        keys.reserve(model.size());
        std::vector<DictionaryTerm> terms;
        terms.reserve(model.size());
        for (const auto& [key, docs] : model) {
            keys.push_back(narrow ? EncodeNumericKey(key, type)
                                  : EncodeInt64(key));
            terms.push_back(
                {std::string_view(
                     reinterpret_cast<const char*>(keys.back().data()),
                     narrow ? NumericKeyBytes(type) : 8),
                 {docs.size(),
                  postings.size(),
                  docs.size() == 1 ? std::optional(docs[0]) : std::nullopt,
                  {}}});
            if (docs.size() > 1) {
                const auto encoded = EncodePostingList(docs);
                postings.insert(postings.end(), encoded.begin(), encoded.end());
            }
        }
        auto tree = BuildBlockTree(terms, {documents, postings.size(), {}});
        metadata = EncodeBlockTreeDirectory({documents,
                                             model.size(),
                                             tree.bytes.size(),
                                             postings.size(),
                                             tree.terms_index,
                                             type,
                                             {},
                                             narrow});
        dictionary = std::move(tree.bytes);
    }

    NumericBlockTreeView
    Open(NumericKeyType type = NumericKeyType::Int64) const {
        return {metadata, dictionary, postings, type};
    }
};

void
Basic() {
    const Oracle model{
        {INT64_MIN, {0}}, {-1, {1, 3}}, {0, {2}}, {INT64_MAX, {4}}};
    const Fixture fixture(model, 6);
    const auto view = fixture.Open();
    Require(view.DocumentCount() == 6 && view.TermCount() == 4,
            "numeric view counts differ");
    std::array<uint64_t, 1> bitmap{uint64_t{1} << 5};
    const std::array<int64_t, 4> keys{INT64_MIN, -1, -1, 123};
    view.Union<int64_t>(keys, bitmap, nullptr);
    Require(bitmap[0] == 43,
            "numeric IN lost existing or singleton/posting bits");
    bitmap[0] = 0;
    view.UnionRange(
        {RangeBound<int64_t>{-1, false}, RangeBound<int64_t>{INT64_MAX, true}},
        bitmap,
        nullptr);
    Require(bitmap[0] == 20, "numeric range differs");
    bitmap[0] = 0;
    view.UnionRange(
        {RangeBound<int64_t>{1}, RangeBound<int64_t>{-1}}, bitmap, nullptr);
    Require(!bitmap[0], "inverted range is nonempty");
    const Fixture empty({}, 6);
    empty.Open().UnionRange({}, bitmap, nullptr);
    Require(!bitmap[0], "empty numeric dictionary matched");
}

template <class Predicate>
void
Apply(const Oracle& model, std::span<uint64_t> bitmap, Predicate predicate) {
    for (const auto& [key, docs] : model)
        if (predicate(key))
            for (const auto doc : docs)
                bitmap[doc / 64] |= uint64_t{1} << (doc % 64);
}

void
Model(const Oracle& model,
      uint64_t documents,
      NumericKeyType type,
      bool narrow = false) {
    if (!narrow && NumericKeyBytes(type) < 8)
        Model(model, documents, type, true);

    const Fixture fixture(model, documents, type, narrow);
    const auto view = fixture.Open(type);
    std::vector<int64_t> keys;
    keys.reserve(model.size());
    for (const auto& [key, docs] : model) keys.push_back(key);
    const auto count = keys.size();
    for (size_t i = 0; i < count; ++i) {
        if (keys[i] != INT64_MIN)
            keys.push_back(keys[i] - 1);
        if (keys[i] != INT64_MAX)
            keys.push_back(keys[i] + 1);
    }

    keys.insert(keys.end(), {INT64_MIN, INT64_MAX, -1, 0, 1});
    std::mt19937_64 random(89317);
    for (size_t trial = 0; trial < 120; ++trial) {
        std::vector<uint64_t> expected((documents + 63) / 64,
                                       0xaaaaaaaaaaaaaaaa),
            actual = expected;
        const std::array<int64_t, 4> selected{keys[random() % keys.size()],
                                              keys[random() % keys.size()],
                                              keys[random() % keys.size()],
                                              std::bit_cast<int64_t>(random())};
        Apply(model, expected, [&](int64_t value) {
            return std::ranges::find(selected, value) != selected.end();
        });

        const auto before = allocations;
        view.Union<int64_t>(selected, actual, nullptr);
        Require(before == allocations, "numeric exact query allocated heap");
        Require(actual == expected, "numeric IN differs from input model");

        avocet::Range<int64_t> range;
        if (trial % 4 != 0)
            range.lower = RangeBound<int64_t>{keys[random() % keys.size()],
                                              bool(trial % 2)};
        if (trial % 5 != 0)
            range.upper = RangeBound<int64_t>{keys[random() % keys.size()],
                                              bool(trial % 3)};
        std::fill(expected.begin(), expected.end(), 0);
        actual = expected;
        Apply(model, expected, [&](int64_t value) {
            return (!range.lower || value > range.lower->value ||
                    (value == range.lower->value && range.lower->inclusive)) &&
                   (!range.upper || value < range.upper->value ||
                    (value == range.upper->value && range.upper->inclusive));
        });

        view.UnionRange(range, actual, nullptr);
        Require(actual == expected, "numeric range differs from input model");
    }
}

void
DomainsAndShapes() {
    std::mt19937_64 random(32148);
    constexpr uint64_t documents = 9200;
    for (const auto type : {NumericKeyType::Int64,
                            NumericKeyType::Bool,
                            NumericKeyType::Int8,
                            NumericKeyType::Int16,
                            NumericKeyType::Int32,
                            NumericKeyType::Float32,
                            NumericKeyType::Float64}) {
        Oracle model;
        for (size_t i = 0; i < 800; ++i) {
            int64_t key = std::bit_cast<int64_t>(random());
            if (type == NumericKeyType::Bool)
                key = i % 2;
            else if (type == NumericKeyType::Int8)
                key = int64_t(i % 256) - 128;
            else if (type == NumericKeyType::Int16)
                key = int64_t(random() % 65536) - 32768;
            else if (type == NumericKeyType::Int32)
                key = std::bit_cast<int32_t>(uint32_t(random()));
            else if (type == NumericKeyType::Float32)
                key = ToOrderKey(std::bit_cast<float>(uint32_t(random())));
            else if (type == NumericKeyType::Float64)
                key = ToOrderKey(std::bit_cast<double>(random()));
            auto& docs = model[key];
            for (size_t j = 0, n = 1 + i % 5; j < n; ++j)
                docs.push_back(random() % documents);
        }
        for (auto& [key, docs] : model) {
            std::sort(docs.begin(), docs.end());
            docs.erase(std::unique(docs.begin(), docs.end()), docs.end());
        }
        auto& dense = model[0];
        dense.resize(9000);
        std::iota(dense.begin(), dense.end(), 0);
        Model(model, documents, type);
    }
    for (const auto type : {NumericKeyType::Int64,
                            NumericKeyType::Int8,
                            NumericKeyType::Int16,
                            NumericKeyType::Int32}) {
        const int64_t min = type == NumericKeyType::Int64   ? INT64_MIN
                            : type == NumericKeyType::Int8  ? INT8_MIN
                            : type == NumericKeyType::Int16 ? INT16_MIN
                                                            : INT32_MIN;
        const int64_t max = type == NumericKeyType::Int64   ? INT64_MAX
                            : type == NumericKeyType::Int8  ? INT8_MAX
                            : type == NumericKeyType::Int16 ? INT16_MAX
                                                            : INT32_MAX;
        Model({{min, {0}}, {max, {1}}}, 3, type);
    }
}

template <NumericKey Key>
void
Typed(std::span<const Key> values) {
    Oracle model;
    for (size_t i = 0; i < values.size(); ++i)
        model[ToOrderKey(values[i])].push_back(i);
    const Fixture fixture(model, values.size(), KeyTypeFor<Key>());
    const auto view = fixture.Open(KeyTypeFor<Key>());
    for (const auto value : values) {
        std::array<uint64_t, 1> actual{}, expected{};
        Apply(model, expected, [&](int64_t key) {
            return key == ToOrderKey(value);
        });
        view.template Union<Key>(std::span(&value, 1), actual, nullptr);
        Require(actual == expected, "typed numeric exact query differs");
    }
}

void
TypedQueries() {
    const std::array<bool, 3> booleans{false, true, false};
    Typed<bool>(booleans);
    const std::array<int8_t, 3> i8{INT8_MIN, 0, INT8_MAX};
    Typed<int8_t>(i8);
    const std::array<int16_t, 3> i16{INT16_MIN, 0, INT16_MAX};
    Typed<int16_t>(i16);
    const std::array<int32_t, 3> i32{INT32_MIN, 0, INT32_MAX};
    Typed<int32_t>(i32);
    const std::array<double, 8> f64{
        -0.,
        0.,
        -std::numeric_limits<double>::infinity(),
        std::numeric_limits<double>::infinity(),
        std::bit_cast<double>(uint64_t{0xfff8000000001234}),
        std::bit_cast<double>(uint64_t{0x7ff8000000001234}),
        std::numeric_limits<double>::denorm_min(),
        -std::numeric_limits<double>::denorm_min()};
    Typed<double>(f64);
    const std::array<float, 8> f32{-0.f,
                                   0.f,
                                   -std::numeric_limits<float>::infinity(),
                                   std::numeric_limits<float>::infinity(),
                                   std::bit_cast<float>(uint32_t{0xffc01234}),
                                   std::bit_cast<float>(uint32_t{0x7fc01234}),
                                   std::numeric_limits<float>::denorm_min(),
                                   -std::numeric_limits<float>::denorm_min()};
    Typed<float>(f32);
}

void
Corruption() {
    const Fixture fixture({{0, {0, 1}}, {1, {2}}}, 3);
    Fails([&] { fixture.Open(NumericKeyType::Bool); }, milvus::Unsupported);
    Fails([&] { fixture.Open(static_cast<NumericKeyType>(99)); },
          milvus::UnexpectedError);
    Fails(
        [&] {
            NumericBlockTreeView view(fixture.metadata,
                                      fixture.dictionary,
                                      fixture.postings,
                                      NumericKeyType::Int64,
                                      nullptr,
                                      nullptr);
        },
        milvus::UnexpectedError);

    auto positioned = fixture.metadata;
    positioned[8] = 2;
    positioned.insert(positioned.begin() + 56, 8, 0);
    positioned[56] = 64;
    Fails(
        [&] {
            NumericBlockTreeView view(positioned,
                                      fixture.dictionary,
                                      fixture.postings,
                                      NumericKeyType::Int64);
        },
        milvus::DataFormatBroken);

    for (size_t n = 0; n < fixture.metadata.size(); ++n)
        Fails(
            [&] {
                NumericBlockTreeView view(std::span(fixture.metadata).first(n),
                                          fixture.dictionary,
                                          fixture.postings,
                                          NumericKeyType::Int64);
            },
            milvus::DataFormatBroken);

    for (size_t offset : {24u, 32u, 40u}) {
        auto metadata = fixture.metadata;
        ++metadata[offset];
        Fails(
            [&] {
                NumericBlockTreeView view(metadata,
                                          fixture.dictionary,
                                          fixture.postings,
                                          NumericKeyType::Int64);
            },
            milvus::DataFormatBroken);
    }

    for (size_t length : {0u, 1u, 7u, 9u}) {
        const std::string key(length, 'x');
        const std::array<DictionaryTerm, 1> terms{{{key, {1, 0, 0, {}}}}};
        const auto tree = BuildBlockTree(terms, {1, 0, {}});
        const auto metadata = EncodeBlockTreeDirectory({1,
                                                        1,
                                                        tree.bytes.size(),
                                                        0,
                                                        tree.terms_index,
                                                        NumericKeyType::Int64,
                                                        {}});
        Fails(
            [&] {
                NumericBlockTreeView view(
                    metadata, tree.bytes, {}, NumericKeyType::Int64);
            },
            milvus::DataFormatBroken);
    }
    {
        std::vector<std::string> keys;
        keys.reserve(64);
        std::vector<DictionaryTerm> terms;
        terms.reserve(64);
        for (size_t i = 0; i < 64; ++i) {
            keys.push_back(std::string(9, 'x') + static_cast<char>(i));
            terms.push_back({keys.back(), {1, 0, 0, {}}});
        }
        const auto tree = BuildBlockTree(terms, {1, 0, {}});
        const BlockTreeBlockView first(
            std::span(tree.bytes).first(BlockTreeBlockEncodedSize(tree.bytes)),
            0,
            {1, 0, {}});
        Require(first.Prefix().size() > 8,
                "numeric fixture has no oversized block prefix");
        const auto metadata = EncodeBlockTreeDirectory({1,
                                                        64,
                                                        tree.bytes.size(),
                                                        0,
                                                        tree.terms_index,
                                                        NumericKeyType::Int64,
                                                        {}});
        Fails(
            [&] {
                NumericBlockTreeView view(
                    metadata, tree.bytes, {}, NumericKeyType::Int64);
            },
            milvus::DataFormatBroken);
    }
    for (const auto [type, key] :
         std::array<std::pair<NumericKeyType, int64_t>, 8>{
             {{NumericKeyType::Bool, -1},
              {NumericKeyType::Bool, 2},
              {NumericKeyType::Int8, 128},
              {NumericKeyType::Int16, -32769},
              {NumericKeyType::Int32, int64_t{INT32_MAX} + 1},
              {NumericKeyType::Float64, -1},
              {NumericKeyType::Float32, -1},
              {NumericKeyType::Float32, ToOrderKey(0.1)}}}) {
        const Fixture bad({{key, {0}}}, 1, type);
        Fails([&] { bad.Open(type); }, milvus::DataFormatBroken);
    }
    for (bool narrow : {false, true}) {
        Fixture mismatch(
            {{ToOrderKey(1.f), {0}}}, 1, NumericKeyType::Float32, narrow);
        mismatch.metadata[8] = narrow ? 1 : 3;
        Fails([&] { mismatch.Open(NumericKeyType::Float32); },
              milvus::DataFormatBroken);
    }

    auto broken = fixture;
    broken.postings[0] = 0;
    const auto view = broken.Open();
    std::array<uint64_t, 1> bitmap{};
    const std::array<int64_t, 1> key{0};
    Fails([&] { view.Union<int64_t>(key, bitmap, nullptr); },
          milvus::DataFormatBroken);

    const auto page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    void* memory =
        mmap(nullptr, page, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    Require(memory != MAP_FAILED, "test mmap failed");
    Fails(
        [&] {
            NumericBlockTreeView early(fixture.metadata,
                                       {static_cast<const uint8_t*>(memory),
                                        fixture.dictionary.size()},
                                       fixture.postings,
                                       NumericKeyType::Bool);
        },
        milvus::Unsupported);
    const Fixture singleton({{0, {2}}}, 3);
    auto metadata = singleton.metadata;
    metadata[40] = 1;
    const NumericBlockTreeView inline_only(
        metadata,
        singleton.dictionary,
        {static_cast<const uint8_t*>(memory), 1},
        NumericKeyType::Int64);
    bitmap[0] = 0;
    inline_only.Union<int64_t>(key, bitmap, nullptr);
    Require(bitmap[0] == 4, "singleton read protected posting bytes");
    Require(munmap(memory, page) == 0, "test munmap failed");
    const Fixture maxdoc({{0, {UINT32_MAX}}}, uint64_t{1} << 32);
    Require(maxdoc.Open().DocumentCount() == uint64_t{1} << 32,
            "maximum document domain rejected");
}

template <class Action>
void
BudgetAndCancel(Action action) {
    avocet::test::Trace trace;
    action(nullptr, &trace);
    const auto peak = trace.peak, calls = trace.calls;
    Require(peak && !trace.used,
            "numeric scratch retained or fixture unexercised");

    for (size_t i = 0; i < calls; ++i) {
        trace.Reset();
        trace.fail_at = i;
        bool failed = false;
        try {
            action(nullptr, &trace);
        } catch (const std::bad_alloc&) {
            failed = true;
        }
        Require(failed && !trace.used,
                "numeric allocation failure leaked scratch");

        trace.Reset();
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        trace.cancel = &source;
        trace.cancel_at = i;
        Fails([&] { action(&context, &trace); }, milvus::FollyCancel);
        Require(!trace.used, "numeric cancellation retained scratch");
    }
    trace.Reset();

    QueryMemoryResource exact(peak, &trace);
    action(nullptr, &exact);
    Require(!trace.used && !exact.Used(),
            "numeric exact budget retained scratch");

    QueryMemoryResource small(peak - 1, &trace);
    Fails([&] { action(nullptr, &small); }, milvus::InsufficientResource);
    Require(!trace.used && !small.Used(),
            "numeric insufficient budget retained scratch");
}

void
ResourcesAndConcurrency() {
    Oracle model;
    for (int64_t i = -1000; i < 1000; ++i) model[i] = {uint32_t(i + 1000)};
    const Fixture fixture(model, 2000);
    BudgetAndCancel(
        [&](milvus::OpContext* context, std::pmr::memory_resource* memory) {
            const NumericBlockTreeView view(fixture.metadata,
                                            fixture.dictionary,
                                            fixture.postings,
                                            NumericKeyType::Int64,
                                            context,
                                            memory);
        });
    const auto view = fixture.Open();
    std::vector<uint64_t> bitmap(32);
    {
        avocet::test::Trace trace;
        avocet::test::DefaultResource resource(&trace);
        const std::array<int64_t, 2> keys{0, 1};
        view.Union<int64_t>(keys, bitmap, nullptr);
        Require(!trace.calls, "numeric exact query allocated PMR scratch");
    }
    BudgetAndCancel(
        [&](milvus::OpContext* context, std::pmr::memory_resource* memory) {
            view.UnionRange({}, bitmap, context, memory);
        });
    Fails([&] { view.UnionRange({}, bitmap, nullptr, nullptr); },
          milvus::UnexpectedError);
    Fails([&] { view.UnionRange({}, std::span(bitmap).first(31), nullptr); },
          milvus::UnexpectedError);
    Fails(
        [&] { view.Union<int64_t>({}, std::span(bitmap).first(31), nullptr); },
        milvus::UnexpectedError);

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    source.requestCancellation();
    Fails([&] { view.Union<int64_t>({}, bitmap, &context); },
          milvus::FollyCancel);
    Fails([&] { view.UnionRange({}, bitmap, &context); }, milvus::FollyCancel);

    std::vector<std::future<void>> futures;
    futures.reserve(8);
    for (size_t i = 0; i < 8; ++i)
        futures.push_back(std::async(std::launch::async, [&] {
            std::vector<uint64_t> words(32), expected(32);
            Apply(model, expected, [](auto) { return true; });
            for (size_t j = 0; j < 8; ++j) {
                view.UnionRange({}, words, nullptr);
                Require(words == expected, "concurrent numeric query differs");
            }
        }));
    for (auto& future : futures) future.get();
}
}  // namespace

TEST(AvocetNumericBlockTreeView, Contracts) {
    Basic();
    DomainsAndShapes();
    TypedQueries();
    Corruption();
    ResourcesAndConcurrency();
    std::cout << "numeric BlockTree view passed\n";
}
