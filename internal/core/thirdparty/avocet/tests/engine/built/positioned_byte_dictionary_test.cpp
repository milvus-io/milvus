// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "engine/built/byte_dictionary.h"
#include "engine/byte_query.h"
#include "position/document_positions.h"
#include "position/position_list.h"
#include "posting/posting_list.h"
#include "engine/built/int64_dictionary.h"
#include "common/OpContext.h"
#include "filemanager/OutputStream.h"
#include "filemanager/impl/LocalOutputStream.h"
#include <algorithm>
#include <array>
#include <functional>
#include <iostream>
#include <map>
#include <new>
#include <random>

namespace {
thread_local int64_t allocation_countdown = -1, cancellation_countdown = -1;
thread_local folly::CancellationSource* allocation_cancel = nullptr;
thread_local bool cancellation_triggered = false;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (allocation_countdown == 0)
        throw std::bad_alloc();
    if (allocation_countdown > 0)
        --allocation_countdown;
    if (cancellation_countdown == 0) {
        cancellation_countdown = -1;
        cancellation_triggered = true;
        allocation_cancel->requestCancellation();
    } else if (cancellation_countdown > 0)
        --cancellation_countdown;
    return __real__Znwm(size);
}

namespace {
using namespace avocet;
using namespace avocet::detail;
using Docs = std::map<uint32_t, std::vector<uint32_t>>;
using Oracle = std::map<std::string, Docs>;
static_assert(sizeof(ByteKeyDocument) == 24);
static_assert(sizeof(ByteKeyOffsetDocument) == 24);

void
Require(bool condition, const char* why) {
    if (!condition)
        throw std::runtime_error(why);
}

template <class F>
bool
Fails(F action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        return e.get_error_code() == code;
    }
    return false;
}

struct Output : milvus::OutputStream {
    std::vector<uint8_t> bytes;
    size_t chunk = SIZE_MAX, calls = 0, maximum = 0;
    bool closed = false;
    int failure = -1;
    std::function<void()> on_write;

    size_t
    Tell() const override {
        return bytes.size();
    }

    size_t
    Write(const void* data, size_t size) override {
        ++calls;
        maximum = std::max(maximum, size);
        if (on_write)
            on_write();
        if (failure == 0 && calls > 1)
            throw milvus::SegcoreError(milvus::InsufficientResource,
                                       "injected failure");
        if (failure == 1)
            return 0;
        if (failure == 2)
            return size + 1;
        const auto count = std::min(size, chunk);
        const auto* start = static_cast<const uint8_t*>(data);
        bytes.insert(bytes.end(), start, start + count);
        return count;
    }

    size_t
    Write(int, size_t) override {
        throw std::runtime_error("unexpected fd write");
    }

    void
    Close() override {
        closed = true;
    }
};

struct Outputs {
    Output meta, dict, post, pos;
    ComponentSink sink{meta, dict, post, &pos};

    bool
    Untouched() const {
        return !meta.calls && !dict.calls && !post.calls && !pos.calls;
    }

    bool
    Unclosed() const {
        return !meta.closed && !dict.closed && !post.closed && !pos.closed;
    }
};

void
Verify(const ByteDictionary& d,
       const ByteTermDescriptor& t,
       const Docs& expected) {
    Require(t.document_frequency == expected.size() &&
                t.min_docid == expected.begin()->first &&
                t.max_docid == expected.rbegin()->first &&
                t.positions.has_value(),
            "term metadata differs");

    const auto positions =
        d.PositionData().subspan(t.positions->offset, t.positions->length);
    auto expected_doc = expected.begin();
    const auto verify_document =
        [&](uint32_t document, size_t ordinal, Region region) {
            Require(expected_doc != expected.end() &&
                        expected_doc->first == document,
                    "document coordinate differs");
            const auto count =
                std::min(size_t{256}, expected.size() - (ordinal / 256) * 256);
            const auto bytes = positions.subspan(region.offset, region.length);
            const DocumentPositionGroupView group(
                bytes.first(DocumentPositionHeaderSize(bytes, count)),
                bytes.size(),
                count);
            const auto ref = group.Document(ordinal % 256);
            Require(ref.count == expected_doc->second.size(),
                    "position count differs");
            if (ref.count == 1)
                Require(ref.last == expected_doc->second[0],
                        "inline position differs");
            else {
                PositionCursor cursor(
                    bytes.subspan(ref.list.offset, ref.list.length),
                    ref.count,
                    ref.last,
                    nullptr,
                    ref.encoding);
                for (auto position : expected_doc->second)
                    Require(cursor.Next() == position, "position differs");
                Require(!cursor.Next(), "extra position");
            }
            ++expected_doc;
        };

    if (t.document_frequency == 1) {
        Require(!t.posting.offset && !t.posting.length,
                "singleton posting is external");
        verify_document(t.min_docid, 0, {0, positions.size()});
    } else {
        const auto bytes =
            d.PostingData().subspan(t.posting.offset, t.posting.length);
        PostingCursor cursor(
            bytes, t.document_frequency, t.max_docid, positions.size());
        PostingCursor seek(
            bytes, t.document_frequency, t.max_docid, positions.size());
        size_t ordinal = 0;
        while (const auto document = cursor.Next()) {
            Require(
                cursor.Ordinal() == ordinal && cursor.CurrentPositionGroup(),
                "posting ordinal/reference missing");
            const auto region = *cursor.CurrentPositionGroup();
            if (ordinal % 257 == 0) {
                const auto* found = seek.Seek(*document);
                Require(
                    found && *found == *document && seek.Ordinal() == ordinal,
                    "posting seek differs");
                Require(
                    seek.CurrentPositionGroup()->offset == region.offset &&
                        seek.CurrentPositionGroup()->length == region.length,
                    "seek position region differs");
            }
            verify_document(*document, ordinal++, region);
        }
    }

    Require(expected_doc == expected.end(), "omitted document");
}

void
VerifyDictionary(const ByteDictionary& d,
                 const Oracle& oracle,
                 uint64_t documents,
                 size_t cap) {
    Require(d.TermCount() == oracle.size() && d.DocumentCount() == documents &&
                !d.Find("absent"),
            "dictionary metadata differs");
    ByteDirectoryView directory(d.DirectoryData());
    Require(directory.PositionBytes() == d.PositionData().size(),
            "missing position capability");
    for (size_t i = 0; i < directory.BlockCount(); ++i)
        Require(directory.Block(i).region.length <= cap, "block exceeds cap");

    allocation_countdown = 0;
    try {
        auto range = d.Select({}), copy = d.Select({});
        for (const auto& [key, docs] : oracle) {
            const auto found = d.Find(key), next = range.Next(),
                       other = copy.Next();
            Require(
                found && next && other && next->key == key && other->key == key,
                "lookup/range differs");
            Verify(d, *found, docs);
            Verify(d, *next, docs);
        }
        Require(!range.Next() && !copy.Next(), "extra range result");
    } catch (...) {
        allocation_countdown = -1;
        throw;
    }
    allocation_countdown = -1;
}

void
QueryParity(const ByteDictionary& positioned,
            const ByteDictionary& plain,
            uint64_t documents) {
    ByteQueryExecutor a(positioned, nullptr), b(plain, nullptr);
    std::vector<uint64_t> x((documents + 63) / 64), y(x.size());
    const std::array<std::string_view, 4> keys{
        "shared", "k1001", "shared", "missing"};
    for (auto mode : {ResultMode::Overwrite, ResultMode::Intersect}) {
        const auto compare = [&](auto query) {
            std::fill(x.begin(), x.end(), 0xaaaaaaaaaaaaaaaa);
            y = x;
            query(a, BitmapView{x, documents});
            query(b, BitmapView{y, documents});
            Require(x == y, "positioned ordinary query differs");
        };
        compare([&](auto& q, auto out) { q.In(keys, out, mode); });
        compare([&](auto& q, auto out) {
            q.Range({RangeBound<std::string_view>{"k1000"},
                     RangeBound<std::string_view>{"shared", false}},
                    out,
                    mode);
        });
        compare([&](auto& q, auto out) { q.Prefix("k1", out, mode); });
        for (uint32_t threshold : {1, 2, 3})
            compare([&](auto& q, auto out) {
                q.Match(keys, threshold, out, mode);
            });
        compare([&](auto& q, auto out) { q.Fuzzy(keys, 1, out, mode); });
        for (auto pattern : {Pattern{PatternKind::Suffix, "1"},
                             Pattern{PatternKind::Contains, "10"},
                             Pattern{PatternKind::Like, "k1%1"},
                             Pattern{PatternKind::Regex, "k[12]"}})
            compare([&](auto& q, auto out) { q.Filter(pattern, out, mode); });
    }
}

std::vector<ByteKeyDocument>
Records(const Oracle& oracle) {
    std::vector<ByteKeyDocument> records;
    for (const auto& [key, docs] : oracle)
        for (const auto& [doc, positions] : docs)
            for (auto position : positions)
                records.push_back({key, doc, position});
    std::mt19937 random(1521);
    std::shuffle(records.begin(), records.end(), random);
    return records;
}

void
CheckComponents(const ByteDictionary& d) {
    const auto matches = [&](const Outputs& out) {
        return std::ranges::equal(out.meta.bytes, d.DirectoryData()) &&
               std::ranges::equal(out.dict.bytes, d.DictionaryData()) &&
               std::ranges::equal(out.post.bytes, d.PostingData()) &&
               std::ranges::equal(out.pos.bytes, d.PositionData()) &&
               out.Unclosed();
    };
    Outputs good;
    good.pos.chunk = 97;
    d.WriteComponents(good.sink);
    Require(matches(good) && good.pos.maximum <= 65536,
            "component output differs");

    for (size_t component = 0; component < 4; ++component)
        for (int failure = 0; failure < 4; ++failure) {
            Outputs bad;
            std::array<Output*, 4> streams{
                &bad.pos, &bad.post, &bad.dict, &bad.meta};
            auto& stream = *streams[component];
            stream.failure = failure;
            stream.chunk = 1;
            folly::CancellationSource cancel;
            milvus::OpContext context(cancel.getToken());
            if (failure == 3)
                stream.on_write = [&] { cancel.requestCancellation(); };
            const auto code = failure == 0   ? milvus::InsufficientResource
                              : failure == 1 ? milvus::FileWriteFailed
                              : failure == 2 ? milvus::UnexpectedError
                                             : milvus::FollyCancel;
            Require(
                Fails([&] { d.WriteComponents(bad.sink, &context); }, code) &&
                    bad.Unclosed(),
                "write error category/lifetime differs");
            for (size_t later = component + 1; later < streams.size(); ++later)
                Require(!streams[later]->calls,
                        "write continued after failure");
            Outputs retry;
            d.WriteComponents(retry.sink);
            Require(matches(retry), "write retry differs");
        }
    Outputs missing;
    missing.sink.positions = nullptr;
    Require(Fails([&] { d.WriteComponents(missing.sink); },
                  milvus::UnexpectedError) &&
                missing.Untouched(),
            "missing positions accepted");

    for (size_t i = 0; i < 3; ++i) {
        Outputs alias;
        const std::array<Output*, 3> streams{
            &alias.meta, &alias.dict, &alias.post};
        alias.sink.positions = streams[i];
        Require(Fails([&] { d.WriteComponents(alias.sink); },
                      milvus::UnexpectedError) &&
                    alias.Untouched(),
                "aliased positions accepted");
    }
    Outputs extra;
    Require(Fails([&] { ByteDictionary({}, 0).WriteComponents(extra.sink); },
                  milvus::UnexpectedError) &&
                extra.Untouched(),
            "v1 accepted position output");
    Require(Fails(
                [&] {
                    Int64Dictionary({}, 0).WriteComponents(extra.sink, nullptr);
                },
                milvus::UnexpectedError) &&
                extra.Untouched(),
            "numeric accepted position output");
    folly::CancellationSource canceled;
    canceled.requestCancellation();
    milvus::OpContext context(canceled.getToken());
    Outputs pre;
    Require(Fails([&] { d.WriteComponents(pre.sink, &context); },
                  milvus::FollyCancel) &&
                pre.Untouched(),
            "pre-canceled writer wrote data");
#ifdef __linux__
    Output meta, dict, post;
    milvus::LocalOutputStream full("/dev/full");
    ComponentSink sink{meta, dict, post, &full};
    Require(Fails([&] { d.WriteComponents(sink); }, milvus::FileWriteFailed) &&
                !meta.calls && !dict.calls && !post.calls,
            "real position write failure lost category/order");
#endif
}

void
BuildAndQuery() {
    Oracle oracle;
    for (uint32_t i = 0; i < 2051; ++i)
        oracle["k" + std::to_string(i + 1000)][i % 97] = {0, 0, i};
    oracle[""][2] = {UINT32_MAX};
    oracle["中文"][3] = {0, 2, 2, UINT32_MAX};
    for (uint32_t i = 0; i < 9001; ++i) oracle["shared"][i * 2] = {0, 0, i};

    const auto records = Records(oracle);
    for (size_t cap : {80, 1024, 1024 * 1024}) {
        ByteDictionary d(records, 20011, cap, nullptr, ByteKeyType::Utf8, true);
        VerifyDictionary(d, oracle, 20011, cap);
        auto plain_records = records;
        for (auto& r : plain_records) r.position = 0;
        const ByteDictionary plain(
            std::move(plain_records), 20011, cap, nullptr, ByteKeyType::Utf8);
        QueryParity(d, plain, 20011);
        if (cap == 1024)
            CheckComponents(d);
    }
}

// Sweep failures across multiple position-group flushes and across term changes.
void
GroupBuildFailures() {
    Oracle oracle;
    for (uint32_t doc = 0; doc < 513; ++doc) {
        oracle["a"][doc] = {doc};
        oracle["z"][doc] = {doc + 1};
    }
    for (uint32_t i = 0; i < 513; ++i) oracle["a"][256].push_back(256 + i);
    oracle["a"][512] = {0, 0, 512};
    oracle["z"][511] = {511, 511, 515};
    oracle[""][2] = {0};
    oracle["中文"][3] = {1};

    const auto records = Records(oracle);
    size_t key_bytes = 0;
    for (const auto& record : records) key_bytes += record.key.size();
    std::vector<char> arena;
    arena.reserve(key_bytes);
    std::vector<ByteKeyOffsetDocument> offsets;
    offsets.reserve(records.size());
    for (const auto& record : records) {
        offsets.push_back({.offset = arena.size(),
                           .length = static_cast<uint32_t>(record.key.size()),
                           .document = record.document,
                           .position = record.position});
        arena.insert(arena.end(), record.key.begin(), record.key.end());
    }

    for (auto kind : {DictionaryKind::Sorted, DictionaryKind::BlockTree})
        for (size_t inline_bytes : {size_t{0}, size_t{4096}}) {
            for (bool positioned : {false, true}) {
                auto views = records;
                auto refs = offsets;
                auto borrowed = arena;
                if (!positioned) {
                    for (auto& record : views) record.position = 0;
                    for (auto& record : refs) record.position = 0;
                }
                const ByteDictionary expected(std::move(views),
                                              513,
                                              1024,
                                              nullptr,
                                              ByteKeyType::Utf8,
                                              positioned,
                                              kind,
                                              inline_bytes);
                const ByteDictionary actual(std::move(refs),
                                            borrowed,
                                            513,
                                            1024,
                                            nullptr,
                                            ByteKeyType::Utf8,
                                            positioned,
                                            kind,
                                            inline_bytes);

                std::fill(borrowed.begin(), borrowed.end(), 'x');
                std::vector<char>{}.swap(borrowed);
                Require(std::ranges::equal(expected.DirectoryData(),
                                           actual.DirectoryData()) &&
                            std::ranges::equal(expected.DictionaryData(),
                                               actual.DictionaryData()) &&
                            std::ranges::equal(expected.PostingData(),
                                               actual.PostingData()) &&
                            std::ranges::equal(expected.PositionData(),
                                               actual.PositionData()),
                        "offset input changed encoded components");
                for (const auto& [key, docs] : oracle) {
                    const auto term = actual.Find(key);
                    Require(term.has_value(),
                            "dictionary retained the offset input arena");
                    if (positioned)
                        Verify(actual, *term, docs);
                }
            }

            for (bool use_offsets : {false, true}) {
                const auto build = [&](milvus::OpContext* context) {
                    return use_offsets ? ByteDictionary(offsets,
                                                        arena,
                                                        513,
                                                        1024,
                                                        context,
                                                        ByteKeyType::Utf8,
                                                        true,
                                                        kind,
                                                        inline_bytes)
                                       : ByteDictionary(records,
                                                        513,
                                                        1024,
                                                        context,
                                                        ByteKeyType::Utf8,
                                                        true,
                                                        kind,
                                                        inline_bytes);
                };

                bool succeeded = false;
                for (int64_t n = 0; n < 1000 && !succeeded; ++n) {
                    allocation_countdown = n;

                    try {
                        auto built = build(nullptr);
                        allocation_countdown = -1;
                        for (const auto& [key, docs] : oracle)
                            Verify(built, *built.Find(key), docs);
                        succeeded = true;
                    } catch (const std::bad_alloc&) {
                    } catch (...) {
                        allocation_countdown = -1;
                        throw;
                    }
                    allocation_countdown = -1;
                }
                Require(succeeded,
                        "group allocation failure sweep never completed");

                bool uncanceled = false;
                size_t canceled = 0;
                for (int64_t n = 0; n < 1000 && !uncanceled; ++n) {
                    folly::CancellationSource source;
                    milvus::OpContext context(source.getToken());
                    allocation_cancel = &source;
                    cancellation_countdown = n;
                    cancellation_triggered = false;

                    try {
                        auto built = build(&context);
                        cancellation_countdown = -1;
                        for (const auto& [key, docs] : oracle)
                            Verify(built, *built.Find(key), docs);
                        uncanceled = true;
                    } catch (const milvus::SegcoreError& error) {
                        Require(
                            error.get_error_code() == milvus::FollyCancel &&
                                cancellation_triggered,
                            "group cancellation changed its error category");
                        ++canceled;
                    } catch (...) {
                        cancellation_countdown = -1;
                        allocation_cancel = nullptr;
                        throw;
                    }

                    cancellation_countdown = -1;
                    allocation_cancel = nullptr;
                    Require(!uncanceled || !cancellation_triggered,
                            "group encoder ignored cancellation");
                }

                Require(uncanceled && canceled > 10,
                        "group cancellation sweep incomplete");
            }
        }
}

void
OffsetBounds() {
    const auto build = [](std::vector<ByteKeyOffsetDocument> records,
                          std::span<const char> arena,
                          milvus::OpContext* context = nullptr) {
        return ByteDictionary(std::move(records),
                              arena,
                              1,
                              1024,
                              context,
                              ByteKeyType::Utf8,
                              true,
                              DictionaryKind::Sorted,
                              4096);
    };
    Require(
        build({{.offset = 0, .length = 0, .document = 0, .position = 7}}, {})
            .Find("")
            .has_value(),
        "empty arena key was rejected");
    const std::array<char, 3> arena{'a', 'b', 'c'};
    Require(
        build({{.offset = 3, .length = 0, .document = 0, .position = 7}}, arena)
            .Find("")
            .has_value(),
        "empty key at arena end was rejected");
    for (const auto record :
         {ByteKeyOffsetDocument{.offset = 4, .length = 0, .document = 0},
          ByteKeyOffsetDocument{.offset = 3, .length = 1, .document = 0},
          ByteKeyOffsetDocument{
              .offset = 0, .length = UINT32_MAX, .document = 0},
          ByteKeyOffsetDocument{
              .offset = SIZE_MAX, .length = 1, .document = 0}})
        Require(Fails([&] { build({record}, arena); }, milvus::UnexpectedError),
                "invalid arena reference accepted");
    Require(
        Fails([&] { build({{.offset = 0, .length = 1, .document = 0}}, {}); },
              milvus::UnexpectedError),
        "empty arena was dereferenced");
    const std::array<char, 1> invalid_utf8{static_cast<char>(0xff)};
    Require(Fails(
                [&] {
                    build({{.offset = 0, .length = 1, .document = 0}},
                          invalid_utf8);
                },
                milvus::UnexpectedError),
            "offset input skipped UTF-8 validation");
    Require(
        Fails([&] { build({{.offset = 0, .length = 0, .document = 1}}, {}); },
              milvus::UnexpectedError),
        "offset input skipped docID validation");
    folly::CancellationSource canceled;
    canceled.requestCancellation();
    milvus::OpContext context(canceled.getToken());
    Require(Fails([&] { build({}, {}, &context); }, milvus::FollyCancel),
            "offset build ignored precancel");
}

void
EdgesAndFailures() {
    const ByteDictionary empty({}, 7, 49, nullptr, ByteKeyType::Bytes, true);
    VerifyDictionary(empty, {}, 7, 49);
    Outputs empty_out;
    empty.WriteComponents(empty_out.sink);
    Require(!empty_out.pos.calls && !empty_out.dict.calls &&
                !empty_out.post.calls && empty_out.meta.calls,
            "empty components differ");
    Oracle oracle{{"x", {{UINT32_MAX, {0, 0, UINT32_MAX}}}}};
    auto records = Records(oracle);
    ByteDictionary d(
        records, uint64_t{1} << 32, 50, nullptr, ByteKeyType::Utf8, true);

    ByteDictionary moved(std::move(d));
    ByteDictionary assigned({}, 0);
    assigned = std::move(moved);
    VerifyDictionary(assigned, oracle, uint64_t{1} << 32, 50);

    for (bool external : {false, true}) {
        const size_t overhead = external ? 69 : 49;
        std::string key(128 - overhead, 'x');
        std::vector<ByteKeyDocument> exact{{key, 0, 0}};
        if (external)
            exact.push_back({key, 1, 2});
        Require(ByteDictionary(exact, 2, 128, nullptr, ByteKeyType::Bytes, true)
                        .DictionaryData()
                        .size() == 120,
                "fixed singleton did not save two offsets");
        key.push_back('x');
        for (auto& r : exact) r.key = key;
        Require(Fails(
                    [&] {
                        ByteDictionary bad(
                            exact, 2, 128, nullptr, ByteKeyType::Bytes, true);
                    },
                    milvus::Unsupported),
                "oversized term accepted");
    }
    Require(Fails(
                [] {
                    ByteDictionary bad(
                        {}, 0, 48, nullptr, ByteKeyType::Bytes, true);
                },
                milvus::UnexpectedError),
            "small block cap accepted");
    Require(Fails(
                [] {
                    ByteDictionary bad({{"x", 0, 1}}, 1);
                },
                milvus::UnexpectedError),
            "v1 silently dropped position");
    Require(
        Fails(
            [] {
                ByteDictionary bad(
                    {{"x", 1, 0}}, 1, 1024, nullptr, ByteKeyType::Utf8, true);
            },
            milvus::UnexpectedError),
        "invalid document accepted");
    Require(Fails(
                [] {
                    ByteDictionary bad({{"\xff", 0, 0}},
                                       1,
                                       1024,
                                       nullptr,
                                       ByteKeyType::Utf8,
                                       true);
                },
                milvus::UnexpectedError),
            "invalid Utf8 accepted");
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    milvus::OpContext context(cancel.getToken());
    Require(Fails(
                [&] {
                    ByteDictionary bad(records,
                                       uint64_t{1} << 32,
                                       1024,
                                       &context,
                                       ByteKeyType::Utf8,
                                       true);
                },
                milvus::FollyCancel),
            "build ignored cancellation");
    bool succeeded = false;

    for (int64_t n = 0; n < 100 && !succeeded; ++n) {
        allocation_countdown = n;
        try {
            ByteDictionary built(records,
                                 uint64_t{1} << 32,
                                 1024,
                                 nullptr,
                                 ByteKeyType::Utf8,
                                 true);
            succeeded = true;
        } catch (const std::bad_alloc&) {
        } catch (...) {
            allocation_countdown = -1;
            throw;
        }
        allocation_countdown = -1;
    }
    Require(succeeded, "allocation failure sweep never completed");

    const std::vector<ByteKeyDocument> cancel_records{
        {"a", 0, 4}, {"a", 1, 3}, {"b", 2, 7}, {"a", 0, 0}};
    bool uncanceled = false;
    size_t canceled_builds = 0;
    for (int64_t n = 0; n < 150 && !uncanceled; ++n) {
        folly::CancellationSource source;
        milvus::OpContext operation(source.getToken());
        allocation_cancel = &source;
        cancellation_countdown = n;
        cancellation_triggered = false;
        try {
            ByteDictionary built(
                cancel_records, 3, 80, &operation, ByteKeyType::Utf8, true);
            uncanceled = true;
        } catch (const milvus::SegcoreError& e) {
            Require(e.get_error_code() == milvus::FollyCancel &&
                        cancellation_triggered,
                    "mid-build cancellation lost category");
            ++canceled_builds;
        } catch (...) {
            cancellation_countdown = -1;
            allocation_cancel = nullptr;
            throw;
        }
        cancellation_countdown = -1;
        allocation_cancel = nullptr;
        Require(!uncanceled || !cancellation_triggered,
                "constructor ignored triggered cancellation");
    }
    Require(uncanceled && canceled_builds > 10,
            "mid-build cancellation sweep incomplete");
    std::string borrowed(70001, 'a');
    ByteDictionary owned({{borrowed, 0, 7}, {borrowed, 0, 2}},
                         1,
                         1024 * 1024,
                         nullptr,
                         ByteKeyType::Utf8,
                         true);
    borrowed.assign(borrowed.size(), 'z');
    const std::string original(70001, 'a');
    Verify(owned, *owned.Find(original), Docs{{0, {2, 7}}});
}
}  // namespace

TEST(AvocetPositionedByteDictionary, Contracts) {
    try {
        BuildAndQuery();
        EdgesAndFailures();
        GroupBuildFailures();
        OffsetBounds();
    } catch (...) {
        allocation_countdown = -1;
        throw;
    }
}
