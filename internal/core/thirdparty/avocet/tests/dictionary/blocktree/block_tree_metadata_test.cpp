// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/blocktree/block_tree_metadata.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include <array>
#include <future>
#include <iostream>
#include <random>
#include <stdexcept>

namespace {
thread_local size_t allocations = 0, fail_at = 0;
thread_local folly::CancellationSource* cancel_on_allocation = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (++allocations == fail_at)
        throw std::bad_alloc();
    if (cancel_on_allocation) {
        auto* source = cancel_on_allocation;
        cancel_on_allocation = nullptr;
        source->requestCancellation();
    }
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;
using Bytes = std::vector<uint8_t>;
using Terms = std::vector<DictionaryTermMetadata>;
constexpr uint64_t kDocuments = uint64_t{1} << 32;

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
        Require(e.get_error_code() == code, "wrong metadata error category");
        return;
    }
    throw std::runtime_error("expected metadata failure");
}

Bytes
Words(std::initializer_list<uint64_t> values) {
    Bytes out;
    for (auto value : values) {
        do {
            const uint8_t digit = value % 128;
            value /= 128;
            out.push_back(digit + (value ? 128 : 0));
        } while (value);
    }
    return out;
}

void
CheckRead(const BlockTreeMetadataColumns& columns,
          std::span<const DictionaryTermMetadata> terms,
          DictionaryDomain domain) {
    // Both validation and iteration must work without any ordinary heap allocation.
    const size_t before = allocations;
    {
        const BlockTreeMetadataView view(
            columns.stats, columns.meta, terms.size(), domain);
        Require(view.TermCount() == terms.size(), "wrong term count");
        auto cursor = view.Iterate();
        for (const auto& term : terms)
            Require(cursor.Next() == term, "decoded metadata differs");
        Require(!cursor.Next() && !cursor.Next(), "cursor EOF is not sticky");
    }
    Require(allocations == before, "metadata read allocated heap memory");
}

void
Check(const Terms& terms, DictionaryDomain domain) {
    CheckRead(EncodeBlockTreeMetadata(terms, domain), terms, domain);
}

void
Fixtures() {
    const Terms terms{{300, 40960, {}, {}},
                      {1, 40960, 17, {}},
                      {1, 40960, 18, {}},
                      {7, 41372, {}, {}}};
    const BlockTreeMetadataColumns expected{
        {0xd8, 0x04, 0x03, 0x0e},
        {0x80, 0x80, 0x05, 0x00, 0x11, 0x05, 0xb8, 0x06}};

    const auto encoded = EncodeBlockTreeMetadata(terms, {1000, 50000, {}});
    Require(encoded.stats == expected.stats && encoded.meta == expected.meta,
            "BlockTree stats/meta fixture differs");
    CheckRead(expected, terms, {1000, 50000, {}});

    const Terms positioned{{1, 0, 9, 0},
                           {1, 0, 9, 127},
                           {1, 0, 4, 128},
                           {2, 128, {}, 256},
                           {1, 130, 63, 300}};
    const BlockTreeMetadataColumns expected_positions{
        {5, 4, 1}, {0, 9, 0, 1, 127, 19, 1, 0x80, 0x02, 0x80, 0x01, 4, 63, 44}};

    const auto actual_positions =
        EncodeBlockTreeMetadata(positioned, {64, 130, 301});
    Require(actual_positions.stats == expected_positions.stats &&
                actual_positions.meta == expected_positions.meta,
            "positioned metadata fixture differs");
    CheckRead(expected_positions, positioned, {64, 130, 301});

    CheckRead({{0x80, 0x80, 0x80, 0x80, 0x20}, {0}},
              Terms{{kDocuments, 0, {}, {}}},
              {kDocuments, 1, {}});
    CheckRead({{1}, {0, 0xff, 0xff, 0xff, 0xff, 0x0f}},
              Terms{{1, 0, UINT32_MAX, {}}},
              {kDocuments, 0, {}});

    Check({}, {0, 0, {}});
    Check({}, {0, 0, 0});
    Check({{1, 0, 0, {}}, {1, 0, UINT32_MAX, {}}, {1, 0, 0, {}}, {1, 0, 0, {}}},
          {kDocuments, 0, {}});
    Check({{2, UINT64_MAX / 2, {}, UINT64_MAX - 1},
           {1, UINT64_MAX - 1, 1, UINT64_MAX - 1},
           {1, UINT64_MAX, 0, UINT64_MAX - 1}},
          {2, UINT64_MAX, UINT64_MAX});
    Check({{1, 0, 127, {}}, {1, 128, 128, {}}, {1, 128, 0, {}}},
          {129, 128, {}});
    Check(Terms(48, {1, 0, UINT32_MAX, {}}), {kDocuments, 0, {}});

    // The reader accepts non-RLE singleton stats; the writer always emits runs.
    CheckRead({{2}, {0, 0}}, Terms{{1, 0, 0, {}}}, {1, 0, {}});
}

void
InvalidBuilds() {
    constexpr auto code = milvus::UnexpectedError;
    Fails(
        [] {
            EncodeBlockTreeMetadata(Terms(49, {1, 0, 0, {}}), {1, 0, {}});
        },
        code);
    Fails([] { EncodeBlockTreeMetadata({}, {kDocuments + 1, 0, {}}); }, code);

    const DictionaryDomain domain{10, 100, 100};
    const Terms valid{{2, 10, {}, 10}, {1, 20, 2, 20}};
    const std::array<DictionaryTermMetadata, 10> invalid{{{0, 20, {}, 20},
                                                          {11, 20, {}, 20},
                                                          {2, 20, 2, 20},
                                                          {1, 20, {}, 20},
                                                          {1, 20, 10, 20},
                                                          {2, 100, {}, 20},
                                                          {1, 101, 2, 20},
                                                          {1, 20, 2, {}},
                                                          {1, 20, 2, 100},
                                                          {1, 9, 2, 20}}};

    for (const auto& term : invalid) {
        auto terms = valid;
        terms[1] = term;
        Fails([&] { EncodeBlockTreeMetadata(terms, domain); }, code);
    }

    Fails(
        [] {
            EncodeBlockTreeMetadata(Terms{{1, 0, 0, 0}}, {1, 0, {}});
        },
        code);
    Fails(
        [] {
            EncodeBlockTreeMetadata(Terms{{2, 0, {}, 1}, {2, 0, {}, 0}},
                                    {2, 1, 2});
        },
        code);
    Fails(
        [] {
            EncodeBlockTreeMetadata(Terms{{1, uint64_t{1} << 63, 0, {}}},
                                    {1, UINT64_MAX, {}});
        },
        code);
    Fails(
        [] {
            EncodeBlockTreeMetadata(Terms{{1, 0, 0, {}}}, {0, 0, {}});
        },
        code);
}

void
Broken(const Bytes& stats,
       const Bytes& meta,
       size_t count,
       DictionaryDomain domain = {kDocuments, UINT64_MAX, {}}) {
    Fails([&] { BlockTreeMetadataView view(stats, meta, count, domain); },
          milvus::DataFormatBroken);
}

void
Corruption() {
    Broken({}, {}, 49);
    Broken({}, {}, 0, {kDocuments + 1, 0, {}});
    Broken({0}, {0}, 1);  // zero DF
    Broken(Words({(kDocuments + 1) * 2}), {0}, 1);
    Broken({3}, {0, 0}, 1);  // singleton run exceeds count
    Broken(Words({UINT64_MAX}), {}, 1);

    Broken({1}, {1}, 1);           // singleton delta without predecessor
    Broken({1, 4}, {0, 0, 1}, 2);  // delta for nonsingleton
    Broken({4, 1}, {0, 1}, 2);     // predecessor is nonsingleton
    Broken({3}, {0, 0, 3}, 2);     // negative docID
    Broken({3}, Words({0, UINT32_MAX, 5}), 2);  // overflowing docID
    Broken({3}, Words({0, 0, UINT64_MAX}), 2);  // huge zigzag

    Broken({1}, Words({0, kDocuments}), 1);
    Broken({1}, {0, 1}, 1, {1, 0, {}});  // docID outside domain
    Broken({1}, {2, 0}, 1, {1, 0, {}});  // singleton state past EOF
    Broken({4}, {0}, 1, {2, 0, {}});     // real posting at EOF
    Broken({4}, {0, 0}, 1, {2, 1, 0});   // position at EOF

    Broken({4, 4, 4},
           Words({UINT64_MAX - 1, UINT64_MAX - 1, 4}),
           3);  // docFP sum overflow
    Broken({4, 4}, Words({0, UINT64_MAX - 1, 0, 2}), 2, {2, 1, UINT64_MAX});

    const std::array<Bytes, 4> bad_varints{
        {{0x80},
         {0x80, 0},
         Bytes(10, 0xff),
         {0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 2}}};
    for (const auto& bytes : bad_varints) {
        Broken(bytes, {0}, 1);
        Broken({4}, bytes, 1);
        auto singleton = Bytes{0};
        singleton.insert(singleton.end(), bytes.begin(), bytes.end());
        Broken({1}, singleton, 1);
        Broken({4}, singleton, 1, {2, 1, UINT64_MAX});
    }

    for (bool positions : {false, true}) {
        const DictionaryDomain domain{
            400,
            50000,
            positions ? std::optional<uint64_t>(50000) : std::nullopt};
        Terms terms{{300, 40960, {}, {}},
                    {1, 40960, 17, {}},
                    {1, 40960, 18, {}},
                    {7, 41372, {}, {}}};
        if (positions)
            for (size_t i = 0; i < terms.size(); ++i)
                terms[i].position_file_pointer = 1000 + i * 127;
        auto columns = EncodeBlockTreeMetadata(terms, domain);
        for (size_t length = 0; length < columns.stats.size(); ++length)
            Broken(Bytes(columns.stats.begin(), columns.stats.begin() + length),
                   columns.meta,
                   4,
                   domain);
        for (size_t length = 0; length < columns.meta.size(); ++length)
            Broken(columns.stats,
                   Bytes(columns.meta.begin(), columns.meta.begin() + length),
                   4,
                   domain);
        auto extra = columns.stats;
        extra.push_back(0);
        Broken(extra, columns.meta, 4, domain);
        extra = columns.meta;
        extra.push_back(0);
        Broken(columns.stats, extra, 4, domain);
        Broken(columns.stats, columns.meta, 3, domain);
        Broken(columns.stats, columns.meta, 5, domain);
    }

    Broken({0}, {}, 0);
    Broken({}, {0}, 0);
}

// Independently assemble streams from integer tokens, including singleton runs split
// at arbitrary boundaries. This checks the decoder beyond writer round-trips.
void
RandomStreams() {
    std::mt19937_64 random(2734287);
    for (size_t trial = 0; trial < 2500; ++trial) {
        const bool positions = trial % 2;
        const DictionaryDomain domain{
            kDocuments,
            UINT64_MAX,
            positions ? std::optional<uint64_t>(UINT64_MAX) : std::nullopt};
        Terms terms;
        BlockTreeMetadataColumns columns;
        auto append = [](Bytes& out, uint64_t word) {
            auto bytes = Words({word});
            out.insert(out.end(), bytes.begin(), bytes.end());
        };

        const size_t count = random() % 49;
        uint64_t doc = 0, pos = 0;
        for (size_t i = 0; i < count;) {
            const bool singleton = random() % 2;
            const size_t run = singleton ? 1 + random() % (count - i) : 1;
            const uint64_t df = singleton ? 1 : 2 + random() % (kDocuments - 1);
            append(columns.stats, singleton ? 2 * (run - 1) + 1 : 2 * df);
            for (size_t j = 0; j < run; ++j, ++i) {
                const uint64_t doc_delta = random() % 128;
                const uint64_t pos_delta = random() % 1000000;
                doc += doc_delta;
                pos += pos_delta;
                const std::optional<uint32_t> id =
                    singleton ? std::optional(static_cast<uint32_t>(random()))
                              : std::nullopt;
                if (id && !terms.empty() && terms.back().singleton_docid &&
                    !doc_delta) {
                    const int64_t difference =
                        int64_t{*id} - *terms.back().singleton_docid;
                    append(columns.meta,
                           difference < 0 ? uint64_t(-difference) * 4 - 1
                                          : uint64_t(difference) * 4 + 1);
                } else {
                    append(columns.meta, doc_delta * 2);
                    if (id)
                        append(columns.meta, *id);
                }
                if (positions)
                    append(columns.meta, pos_delta);
                terms.push_back(
                    {df,
                     doc,
                     id,
                     positions ? std::optional(pos) : std::nullopt});
            }
        }
        CheckRead(columns, terms, domain);

        Check(terms, domain);
    }
}

void
LifetimeAndFailures() {
    const Terms terms{{1, 0, 9, 0}, {1, 0, 3, 127}, {400, 128, {}, 256}};
    const DictionaryDomain domain{400, 129, 257};

    const auto columns = EncodeBlockTreeMetadata(terms, domain);
    const BlockTreeMetadataView view(columns.stats, columns.meta, 3, domain);

    auto detached = [&] {
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        BlockTreeMetadataView temporary(
            columns.stats, columns.meta, 3, domain, &context);
        auto cursor = temporary.Iterate();
        source.requestCancellation();
        return cursor;
    }();

    for (const auto& term : terms)
        Require(detached.Next() == term,
                "cursor retained destroyed view or open context");

    auto first = view.Iterate();
    Require(first.Next() == terms[0], "initial cursor failed");
    auto copied = first;
    Require(copied.Next() == terms[1] && first.Next() == terms[1],
            "cursor copy shares progress");

    std::array<std::future<void>, 4> scans;
    for (auto& scan : scans)
        scan = std::async(std::launch::async, [&] {
            for (size_t repeat = 0; repeat < 1000; ++repeat) {
                auto cursor = view.Iterate();
                for (const auto& term : terms)
                    Require(cursor.Next() == term,
                            "shared view cursor differs");
            }
        });
    for (auto& scan : scans) scan.get();

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    auto cancelled = view.Iterate(&context);
    Require(cancelled.Next() == terms[0], "cursor before cancellation failed");

    source.requestCancellation();
    Fails([&] { cancelled.Next(); }, milvus::FollyCancel);
    Fails([&] { EncodeBlockTreeMetadata(terms, domain, &context); },
          milvus::FollyCancel);
    Fails(
        [&] {
            BlockTreeMetadataView invalid({}, {}, 0, {0, 0, {}}, &context);
        },
        milvus::FollyCancel);
    Fails(
        [&] {
            BlockTreeMetadataView empty({}, {}, 0, {0, 0, {}});
            empty.Iterate(&context).Next();
        },
        milvus::FollyCancel);

    for (size_t failure = 1; failure <= 2; ++failure) {
        allocations = 0;
        fail_at = failure;
        bool failed = false;
        try {
            EncodeBlockTreeMetadata(terms, domain);
        } catch (const std::bad_alloc&) {
            failed = true;
        }
        fail_at = 0;
        Require(failed, "encoder allocation failure was swallowed");
        Check(terms, domain);
    }

    folly::CancellationSource during;
    milvus::OpContext during_context(during.getToken());
    cancel_on_allocation = &during;
    Fails([&] { EncodeBlockTreeMetadata(terms, domain, &during_context); },
          milvus::FollyCancel);
    cancel_on_allocation = nullptr;

    Check(terms, domain);
}
}  // namespace

TEST(AvocetBlockTreeMetadata, Contracts) {
    try {
        Fixtures();
        InvalidBuilds();
        Corruption();
        RandomStreams();
        LifetimeAndFailures();
        std::cout << "BlockTree metadata fixtures, 2500 streams, corruption "
                     "and lifetime checks passed\n";
    } catch (...) {
        fail_at = 0;
        cancel_on_allocation = nullptr;
        throw;
    }
}
