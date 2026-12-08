// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/blocktree/block_tree_dictionary.h"
#include "support/query_memory_fixture.h"
#include "base/query_memory.h"
#include <algorithm>
#include <array>
#include <cstring>
#include <future>
#include <iostream>
#include <map>
#include <random>
#include <set>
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
using namespace avocet::detail;
using avocet::test::Trace;
using Range = avocet::Range<std::string_view>;
using Bound = avocet::RangeBound<std::string_view>;
using Terms = std::vector<DictionaryTerm>;
using Keys = std::vector<std::string>;
using Bytes = std::vector<uint8_t>;
constexpr DictionaryDomain domain{1024, 10000000, 10000000};

void
Require(bool value, const char* why) {
    if (!value)
        throw std::runtime_error(why);
}

template <class F>
void
Fails(F action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == code, "wrong range error category");
        return;
    }
    throw std::runtime_error("expected range failure");
}

DictionaryTermMetadata
Meta(size_t i) {
    return {
        i % 7 ? 1u : 2u,
        i * 17,
        i % 7 ? std::optional(static_cast<uint32_t>(i % 1024)) : std::nullopt,
        i * 19};
}

Terms
MakeTerms(const Keys& keys) {
    Terms terms;
    terms.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i)
        terms.push_back({keys[i], Meta(i)});
    return terms;
}

bool
Contains(const Range& range, std::string_view key) {
    if (range.lower && (key < range.lower->value ||
                        (key == range.lower->value && !range.lower->inclusive)))
        return false;
    if (range.upper && (key > range.upper->value ||
                        (key == range.upper->value && !range.upper->inclusive)))
        return false;
    return true;
}

void
Check(const BlockTreeDictionaryView& view,
      const Terms& terms,
      Range range,
      std::pmr::memory_resource* scratch = std::pmr::get_default_resource(),
      milvus::OpContext* context = nullptr) {
    const auto before = allocations;
    auto original = view.Select(range, context, scratch);
    auto cursor = std::move(original);

    for (const auto& expected : terms) {
        if (!Contains(range, expected.key))
            continue;
        const auto actual = cursor.Next();
        Require(actual && actual->key == expected.key &&
                    actual->metadata == expected.metadata,
                "ordered BlockTree fixture differs");
    }

    Require(!cursor.Next() && !cursor.Next(),
            "extra range term or unstable EOF");
    Require(allocations == before,
            "range traversal allocated ordinary heap storage");
}

void
FixedAndBoundaries() {
    const Keys keys{"",
                    std::string(1, '\0'),
                    std::string("\0x", 2),
                    "a",
                    "aa",
                    "ab",
                    "b",
                    std::string("\xe4\xb8\xad", 3),
                    std::string(1, static_cast<char>(0xff))};
    const auto terms = MakeTerms(keys);

    const auto data = BuildBlockTree(terms, domain);
    const BlockTreeDictionaryView view(
        data.bytes, data.root_offset, data.terms_index, domain);

    Check(view, terms, {});

    Keys bounds = keys;
    bounds.insert(bounds.end(),
                  {"aaa", "c", "00", std::string(2, static_cast<char>(0xff))});
    for (const auto& lower : bounds)
        for (const auto& upper : bounds)
            for (bool li : {false, true})
                for (bool ui : {false, true})
                    Check(view, terms, {Bound{lower, li}, Bound{upper, ui}});

    for (const auto& key : bounds)
        for (bool inclusive : {false, true}) {
            Check(view, terms, {Bound{key, inclusive}, {}});
            Check(view, terms, {{}, Bound{key, inclusive}});
        }

    Trace trace;
    {
        avocet::test::DefaultResource scoped(&trace);
        Check(view, terms, {});
    }
    Require(trace.calls && !trace.used,
            "default resource was bypassed or retained");

    QueryMemoryResource zero(0);
    Check(view, terms, {Bound{"z"}, Bound{"a"}}, &zero);
    Check(view, terms, {Bound{"a", false}, Bound{"a"}}, &zero);

    const auto empty = BuildBlockTree({}, domain);
    const BlockTreeDictionaryView empty_view(
        empty.bytes, empty.root_offset, empty.terms_index, domain);
    Check(empty_view, {}, {}, &zero);
    Fails([&] { view.Select({}, nullptr, nullptr); }, milvus::UnexpectedError);
}

void
RandomRanges() {
    std::mt19937_64 random(319948);
    for (size_t trial = 0; trial < 120; ++trial) {
        std::set<std::string> unique;
        const size_t count = 50 + random() % 750;
        while (unique.size() < count) {
            std::string key(trial % 8, 'p');
            const size_t length = 1 + random() % 12;
            for (size_t i = 0; i < length; ++i)
                key.push_back(
                    static_cast<char>(random() % (trial % 2 ? 256 : 8)));
            unique.insert(std::move(key));
        }

        const Keys keys(unique.begin(), unique.end());
        const auto terms = MakeTerms(keys);
        const auto tree = BuildBlockTree(terms, domain);
        const BlockTreeDictionaryView view(
            tree.bytes, tree.root_offset, tree.terms_index, domain);

        Check(view, terms, {});

        for (size_t iteration = 0; iteration < 80; ++iteration) {
            std::string lower = keys[random() % keys.size()],
                        upper = keys[random() % keys.size()];
            if (iteration % 3 == 0)
                lower += static_cast<char>(random() % 256);
            if (iteration % 5 == 0)
                upper.resize(random() % (upper.size() + 1));
            Range range;
            if (random() % 5)
                range.lower = Bound{lower, random() % 2 == 0};
            if (random() % 5)
                range.upper = Bound{upper, random() % 2 == 0};

            Check(view, terms, range);

            std::string prefix = keys[random() % keys.size()];
            prefix.resize(random() % (prefix.size() + 1));
            std::string successor = prefix;
            while (!successor.empty() &&
                   static_cast<uint8_t>(successor.back()) == 255)
                successor.pop_back();
            Range prefix_range{Bound{prefix}, {}};
            if (!successor.empty()) {
                successor.back() = static_cast<char>(
                    static_cast<uint8_t>(successor.back()) + 1);
                prefix_range.upper = Bound{successor, false};
            }

            Check(view, terms, prefix_range);
        }
    }
}

void
DeepAndLong() {
    std::string chain(5000, 'a');
    Terms terms;
    terms.reserve(chain.size());
    for (size_t i = 1; i <= chain.size(); ++i)
        terms.push_back({std::string_view(chain).substr(0, i), Meta(i)});

    const auto tree = BuildBlockTree(terms, domain);
    const BlockTreeDictionaryView view(
        tree.bytes, tree.root_offset, tree.terms_index, domain);

    Trace scratch;
    Check(view, terms, {}, &scratch);
    Require(!scratch.used && scratch.peak < 256 * 1024,
            "deep traversal expanded the dictionary or retained scratch");
    Check(view,
          terms,
          {Bound{std::string_view(chain).substr(0, 2501), false}, {}},
          &scratch);

    const std::string shared((1 << 20) + 3, 'q');
    Keys keys;
    keys.reserve(50);
    for (size_t i = 0; i < 50; ++i)
        keys.push_back(shared + static_cast<char>(i));

    const auto long_terms = MakeTerms(keys);
    const auto long_tree = BuildBlockTree(long_terms, domain);
    const BlockTreeDictionaryView long_view(
        long_tree.bytes, long_tree.root_offset, long_tree.terms_index, domain);

    scratch.Reset();
    Check(long_view, long_terms, {}, &scratch);
    Require(!scratch.used && scratch.peak < 4 * shared.size(),
            "long prefix expanded term keys in scratch");
    Check(long_view,
          long_terms,
          {Bound{keys[11], false}, Bound{keys[37], false}},
          &scratch);

    std::array<std::future<void>, 4> readers;
    for (auto& reader : readers)
        reader = std::async(std::launch::async, [&] {
            Trace local;
            Check(view,
                  terms,
                  {Bound{terms[200].key}, Bound{terms[4000].key, false}},
                  &local);
            Require(!local.used, "concurrent range retained scratch");
        });
    for (auto& reader : readers) reader.get();
}

void
ResourcesAndCancellation() {
    std::string chain(5000, 'x');
    Terms terms;
    terms.reserve(chain.size());
    for (size_t i = 1; i <= chain.size(); ++i)
        terms.push_back({std::string_view(chain).substr(0, i), Meta(i)});

    const auto tree = BuildBlockTree(terms, domain);
    const BlockTreeDictionaryView view(
        tree.bytes, tree.root_offset, tree.terms_index, domain);

    Trace trace;
    Check(view, terms, {}, &trace);
    const auto calls = trace.calls, peak = trace.peak;
    Require(calls > 2 && !trace.used,
            "resource fixture did not grow stack and key");

    QueryMemoryResource exact(peak, &trace);
    Check(view, terms, {}, &exact);
    Require(!exact.Used() && !trace.used, "exact budget retained bytes");

    QueryMemoryResource short_budget(peak - 1, &trace);
    Fails([&] { Check(view, terms, {}, &short_budget); },
          milvus::InsufficientResource);
    Require(!short_budget.Used() && !trace.used,
            "failed budget retained bytes");

    for (size_t i = 0; i < calls; ++i) {
        trace.Reset();
        trace.fail_at = i;
        bool failed = false;
        try {
            Check(view, terms, {}, &trace);
        } catch (const std::bad_alloc&) {
            failed = true;
        }
        Require(failed && !trace.used,
                "allocation failure swallowed or retained memory");
        trace.Reset();
        Check(view, terms, {}, &trace);
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        trace.Reset();
        trace.cancel_at = i;
        trace.cancel = &source;
        Fails([&] { Check(view, terms, {}, &trace, &context); },
              milvus::FollyCancel);
        Require(!trace.used, "cancelled traversal retained memory");
    }

    trace.Reset();
    Check(view, terms, {}, &trace);

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    auto cursor = view.Select({}, &context);
    Require(cursor.Next().has_value(), "range cancellation fixture is empty");

    source.requestCancellation();
    Fails([&] { cursor.Next(); }, milvus::FollyCancel);
    Fails([&] { view.Select({}, &context); }, milvus::FollyCancel);

    Check(view, terms, {});
}

struct Graph {
    Bytes bytes;

    uint64_t
    Add(std::string_view prefix,
        std::initializer_list<BlockTreeEntry> entries,
        bool last = true) {
        const auto offset = bytes.size();
        const auto block =
            EncodeBlockTreeBlock(prefix,
                                 std::span(entries.begin(), entries.size()),
                                 offset,
                                 domain,
                                 last);
        bytes.insert(bytes.end(), block.begin(), block.end());
        return offset;
    }

    Bytes
    Index() const {
        std::map<std::string_view, std::vector<BlockTreeIndexFloor>> groups;
        for (size_t offset = 0; offset < bytes.size();) {
            const auto rest = std::span(bytes).subspan(offset);
            const auto length = BlockTreeBlockEncodedSize(rest);
            Require(length <= rest.size(), "truncated graph block");
            const BlockTreeBlockView block(rest.first(length), offset, domain);
            auto& floors = groups[block.Prefix()];
            std::optional<uint8_t> lead;
            if (!floors.empty()) {
                const auto first = block.Iterate().Next();
                Require(first && !first->suffix.empty(),
                        "empty floor boundary");
                lead = static_cast<uint8_t>(first->suffix.front());
            }
            floors.push_back({lead, offset});
            offset += length;
        }
        std::vector<BlockTreeIndexEntry> entries;
        entries.reserve(groups.size());
        for (const auto& [prefix, floors] : groups)
            entries.push_back({prefix, floors});
        return BuildBlockTreeTermIndex(entries, bytes.size());
    }
};

struct Mapping {
    uint8_t* data;
    size_t length, page;

    explicit Mapping(const Bytes& bytes) {
        const auto size = sysconf(_SC_PAGESIZE);
        Require(size > 0, "page size unavailable");
        page = static_cast<size_t>(size);
        length = (bytes.size() + page - 1) / page * page;
        data = static_cast<uint8_t*>(mmap(nullptr,
                                          length,
                                          PROT_READ | PROT_WRITE,
                                          MAP_PRIVATE | MAP_ANONYMOUS,
                                          -1,
                                          0));
        Require(data != MAP_FAILED, "dictionary mmap failed");
        std::memcpy(data, bytes.data(), bytes.size());
        if (mprotect(data, length, PROT_READ) != 0) {
            munmap(data, length);
            throw std::runtime_error("readonly protection failed");
        }
    }

    ~Mapping() {
        munmap(data, length);
    }

    void
    Protect(size_t begin, size_t end) {
        const auto first = (begin + page - 1) / page * page;
        Require(first + page <= end, "no isolated page in excluded block");
        Require(mprotect(data + first, page, PROT_NONE) == 0,
                "block protection failed");
    }
};

void
PrunedReads() {
    const auto page = sysconf(_SC_PAGESIZE);
    Require(page > 0, "page size unavailable");

    const std::string prefix(static_cast<size_t>(page) * 3, 'g');
    Graph floors;
    const auto first = floors.Add(prefix, {{"a", Meta(1)}}, false);
    const auto middle = floors.Add(prefix, {{"m", Meta(2)}}, false);
    const auto last = floors.Add(prefix, {{"z", Meta(3)}});
    const auto root = floors.Add("", {{prefix, BlockTreeChild{first}}});
    const auto index = floors.Index();

    Mapping mapping(floors.bytes);
    const BlockTreeDictionaryView view(
        {mapping.data, floors.bytes.size()}, root, index, domain);

    Check(view, {}, {Bound{prefix}, Bound{prefix}});
    mapping.Protect(first, middle);
    mapping.Protect(last, root);
    mapping.Protect(root, floors.bytes.size());

    const std::string lower = prefix + "m", upper = prefix + "n";
    Check(view, {{lower, Meta(2)}}, {Bound{lower}, Bound{upper, false}});

    Graph siblings;
    const auto a = siblings.Add("a", {{prefix, Meta(4)}});
    const auto m = siblings.Add("m", {{prefix, Meta(5)}});
    const auto z = siblings.Add("z", {{prefix, Meta(6)}});
    const auto parent = siblings.Add("",
                                     {{"a", BlockTreeChild{a}},
                                      {"m", BlockTreeChild{m}},
                                      {"z", BlockTreeChild{z}}});

    const auto sibling_index = siblings.Index();
    Mapping sibling_mapping(siblings.bytes);
    const BlockTreeDictionaryView sibling_view(
        {sibling_mapping.data, siblings.bytes.size()},
        parent,
        sibling_index,
        domain);

    sibling_mapping.Protect(a, m);
    sibling_mapping.Protect(z, parent);
    const std::string expected = "m" + prefix;
    Check(sibling_view, {{expected, Meta(5)}}, {Bound{"l"}, Bound{"n"}});
    Require(
        mprotect(sibling_mapping.data, sibling_mapping.length, PROT_NONE) == 0,
        "whole dictionary protection failed");

    QueryMemoryResource zero(0);
    Check(sibling_view, {}, {Bound{"z"}, Bound{"a"}}, &zero);
    Check(sibling_view, {}, {Bound{"a", false}, Bound{"a"}}, &zero);
}
}  // namespace

TEST(AvocetBlockTreeRange, Contracts) {
    FixedAndBoundaries();
    RandomRanges();
    DeepAndLong();
    ResourcesAndCancellation();
    PrunedReads();
    std::cout << "BlockTree ordered ranges, 120 random trees, pruned pages "
                 "and resource failures passed\n";
}
