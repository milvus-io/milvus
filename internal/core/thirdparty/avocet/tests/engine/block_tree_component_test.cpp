// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "engine/block_tree_component.h"
#include "engine/engine_footer.h"
#include "base/query_memory.h"
#include "support/query_memory_fixture.h"
#include "filemanager/OutputStream.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <stdexcept>
#include <cstring>
#include <sys/mman.h>
#include <unistd.h>

namespace {
using namespace avocet::detail;
using Bytes = std::vector<uint8_t>;

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

template <class F>
void
Fails(F action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& error) {
        Require(error.get_error_code() == code, "wrong error category");
        return;
    }
    throw std::runtime_error("expected failure");
}

class Output final : public milvus::OutputStream {
 public:
    Bytes bytes;
    size_t calls = 0, max_write = 37, fail_at = SIZE_MAX, largest = 0;
    enum class Failure {
        Throw,
        Zero,
        Overreport,
        Cancel
    } failure = Failure::Throw;
    folly::CancellationSource* cancel = nullptr;

    size_t
    Tell() const override {
        throw std::runtime_error("engine asked for host offset");
    }

    void
    Close() override {
        throw std::runtime_error("engine closed host output");
    }

    size_t
    Write(int, size_t) override {
        throw std::runtime_error("unexpected fd write");
    }

    size_t
    Write(const void* data, size_t size) override {
        largest = std::max(largest, size);
        if (calls++ == fail_at) {
            if (failure == Failure::Throw)
                throw milvus::SegcoreError(milvus::FileWriteFailed,
                                           "injected write failure");
            if (failure == Failure::Zero)
                return 0;
            if (failure == Failure::Overreport)
                return size + 1;
            cancel->requestCancellation();
        }
        const auto n = std::min(size, max_write);
        const auto* p = static_cast<const uint8_t*>(data);
        bytes.insert(bytes.end(), p, p + n);
        return n;
    }
};

struct Fixture {
    std::vector<std::string> keys;
    std::vector<DictionaryTerm> terms;
    BlockTreeData tree;
    Bytes body;
    EngineFooter footer;

    Fixture(std::vector<std::string> input,
            EngineKeyType type = ByteKeyType::Bytes,
            bool positions = false)
        : keys(std::move(input)) {
        std::sort(keys.begin(), keys.end());
        terms.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i)
            terms.push_back(
                {keys[i],
                 {1,
                  0,
                  static_cast<uint32_t>(i),
                  positions ? std::optional<uint64_t>(i) : std::nullopt}});

        const DictionaryDomain domain{
            keys.size(),
            0,
            positions ? std::optional<uint64_t>(keys.size()) : std::nullopt};
        tree = BuildBlockTree(terms, domain);

        Output output;
        output.bytes.assign(7, 0xab);
        WriteBlockTreeComponent(output, tree.bytes, tree.terms_index);
        Require(std::all_of(output.bytes.begin(),
                            output.bytes.begin() + 7,
                            [](uint8_t v) { return v == 0xab; }),
                "writer overwrote host prefix");

        body.assign(output.bytes.begin() + 7, output.bytes.end());
        footer = {type,
                  avocet::ReadPolicy::Pinned,
                  DictionaryFormat::BlockTree,
                  domain.document_count,
                  terms.size(),
                  body.size(),
                  0,
                  0,
                  domain.position_bytes};

        Require(body.size() == BlockTreeComponentSize(tree.bytes.size(),
                                                      tree.terms_index.size()),
                "wrong component size");
        Require(std::equal(tree.bytes.begin(), tree.bytes.end(), body.begin()),
                "writer changed block bytes");
        Require(std::equal(tree.terms_index.begin(),
                           tree.terms_index.end(),
                           body.begin() + tree.bytes.size()),
                "writer changed index bytes");
        for (size_t i = 0; i < 8; ++i)
            Require(body[body.size() - 8 + i] ==
                        static_cast<uint8_t>(
                            uint64_t(tree.terms_index.size()) >> (8 * i)),
                    "wrong little-endian trailer");
    }

    auto
    Open(milvus::OpContext* context = nullptr,
         std::pmr::memory_resource* scratch =
             std::pmr::get_default_resource()) const {
        return OpenBlockTreeComponent(
            EncodeEngineFooter(footer), body, context, scratch);
    }

    void
    Check() const {
        auto view = [&] {
            avocet::test::Trace scratch;
            milvus::OpContext context;
            auto result = Open(&context, &scratch);
            Require(scratch.used == 0, "open retained transient memory");
            return result;
        }();
        Require(view.TermCount() == terms.size(),
                "term count differs from independent input");

        auto cursor = view.Select({});
        for (const auto& term : terms) {
            Require(view.Find(term.key) == term.metadata,
                    "exact lookup differs from input");
            const auto next = cursor.Next();
            Require(next && next->key == term.key &&
                        next->metadata == term.metadata,
                    "range differs from input");
        }
        Require(!cursor.Next() && !view.Find("definitely absent"),
                "unexpected term");

        if (terms.size() > 3) {
            auto range = view.Select({{{terms[1].key, true}},
                                      {{terms[terms.size() - 2].key, false}}});
            for (size_t i = 1; i + 2 < terms.size(); ++i) {
                const auto next = range.Next();
                Require(next && next->key == terms[i].key,
                        "bounded cursor mismatch");
            }
            Require(!range.Next(), "bounded cursor passed upper bound");
        }
    }
};

std::string
Numeric(int64_t value) {
    const auto bytes = EncodeInt64(value);
    return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

void
RoundTrips() {
    Fixture({}).Check();
    Fixture({}, ByteKeyType::Utf8, true).Check();
    Fixture({"", std::string("a\0b", 3), "abc", std::string(1, char(0xff))})
        .Check();
    Fixture({"", "你好", "你们", "好吧"}, ByteKeyType::Utf8, true).Check();

    std::vector<std::string> split_utf8;
    for (unsigned suffix = 0x80; suffix <= 0xbf; ++suffix)
        split_utf8.push_back(std::string{char(0xc3), char(suffix)});
    Fixture(std::move(split_utf8), ByteKeyType::Utf8).Check();
    Fixture({Numeric(-128), Numeric(0), Numeric(127)}, NumericKeyType::Int8)
        .Check();

    std::vector<std::string> keys;
    keys.reserve(32768);
    for (size_t i = 0; i < 32768; ++i)
        keys.push_back(std::string(80, 'a') + std::to_string(i / 64) + "/" +
                       std::to_string(i));
    Fixture large(std::move(keys), ByteKeyType::Utf8);
    large.Check();
    Output out;
    out.max_write = SIZE_MAX;
    WriteBlockTreeComponent(out, large.tree.bytes, large.tree.terms_index);
    Require(out.bytes == large.body && out.largest == 65536,
            "large streaming write was not bounded");
}

void
Malformed() {
    Fixture f({"a", "b", "c"});
    for (size_t n = 0; n < f.body.size(); ++n) {
        Fails(
            [&] {
                OpenBlockTreeComponent(EncodeEngineFooter(f.footer),
                                       std::span(f.body).first(n));
            },
            milvus::DataFormatBroken);
        if (n >= f.footer.term_count) {
            auto footer = f.footer;
            footer.dictionary_bytes = n;
            Fails(
                [&] {
                    OpenBlockTreeComponent(EncodeEngineFooter(footer),
                                           std::span(f.body).first(n));
                },
                milvus::DataFormatBroken);
        }
    }
    for (uint64_t length : {uint64_t{0},
                            uint64_t{1},
                            uint64_t(f.body.size() - 8),
                            uint64_t(f.body.size()),
                            UINT64_MAX}) {
        auto body = f.body;
        for (size_t i = 0; i < 8; ++i)
            body[body.size() - 8 + i] = static_cast<uint8_t>(length >> (8 * i));
        Fails(
            [&] { OpenBlockTreeComponent(EncodeEngineFooter(f.footer), body); },
            milvus::DataFormatBroken);
    }

    auto footer = f.footer;
    ++footer.term_count;
    Fails([&] { OpenBlockTreeComponent(EncodeEngineFooter(footer), f.body); },
          milvus::DataFormatBroken);
    footer = f.footer;
    footer.format = DictionaryFormat::Flat;
    Fails([&] { OpenBlockTreeComponent(EncodeEngineFooter(footer), f.body); },
          milvus::Unsupported);

    auto wrong_index = f.body;
    wrong_index[f.tree.bytes.size()] = 0xff;
    Fails(
        [&] {
            OpenBlockTreeComponent(EncodeEngineFooter(f.footer), wrong_index);
        },
        milvus::DataFormatBroken);

    auto body = f.body;
    body[0] = 0xff;
    Fails([&] { OpenBlockTreeComponent(EncodeEngineFooter(f.footer), body); },
          milvus::DataFormatBroken);
    Fails([&] { f.Open(nullptr, nullptr); }, milvus::UnexpectedError);
    Fixture bad_width({"seven!!"}, NumericKeyType::Int64);
    Fails([&] { bad_width.Open(); }, milvus::DataFormatBroken);
    Fixture bad_domain({Numeric(128)}, NumericKeyType::Int8);
    Fails([&] { bad_domain.Open(); }, milvus::DataFormatBroken);
    Fixture bad_float({Numeric(-1)}, NumericKeyType::Float64);
    Fails([&] { bad_float.Open(); }, milvus::DataFormatBroken);
    Fixture bad_utf8({std::string("\xc3", 1)}, ByteKeyType::Utf8);
    Fails([&] { bad_utf8.Open(); }, milvus::DataFormatBroken);
    Fixture short_positions({"a", "b"}, ByteKeyType::Utf8, true);
    short_positions.footer.position_bytes = 1;
    Fails([&] { short_positions.Open(); }, milvus::DataFormatBroken);
    Require(BlockTreeComponentSize(1, 1) == 10, "size calculation changed");
    Fails([] { BlockTreeComponentSize(0, 1); }, milvus::UnexpectedError);
    Fails([] { BlockTreeComponentSize(1, 0); }, milvus::UnexpectedError);
    Fails([] { BlockTreeComponentSize(UINT64_MAX, 1); },
          milvus::InsufficientResource);
    Fails([] { BlockTreeComponentSize(1, UINT64_MAX - 8); },
          milvus::InsufficientResource);
}

void
MappedInput() {
    Fixture f({"a", "b", "c"});
    const auto page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    Require(f.body.size() < page, "guard-page fixture is too large");
    auto* mapping = static_cast<uint8_t*>(
        mmap(nullptr, page * 3, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
    Require(mapping != MAP_FAILED, "mmap failed");

    struct Unmap {
        void* p;
        size_t n;

        ~Unmap() {
            munmap(p, n);
        }
    } guard{mapping, page * 3};

    Require(mprotect(mapping + page, page, PROT_READ | PROT_WRITE) == 0,
            "mprotect failed");

    // Exercise an unaligned trailer as well as a component ending at an unreadable page.
    for (size_t padding = 0; padding < 8; ++padding) {
        auto* begin = mapping + 2 * page - padding - f.body.size();
        std::memcpy(begin, f.body.data(), f.body.size());
        const auto view = OpenBlockTreeComponent(EncodeEngineFooter(f.footer),
                                                 {begin, f.body.size()});
        Require(view.Find("b") == f.terms[1].metadata, "mapped lookup differs");
    }
}

void
Failures() {
    Fixture f({std::string(100, 'a'), std::string(100, 'b')},
              ByteKeyType::Utf8);
    for (size_t stage = 0; stage < 3; ++stage) {
        for (auto mode : {Output::Failure::Throw,
                          Output::Failure::Zero,
                          Output::Failure::Overreport,
                          Output::Failure::Cancel}) {
            Output out;
            out.max_write = SIZE_MAX;
            out.fail_at = stage;
            out.failure = mode;
            folly::CancellationSource cancel;
            milvus::OpContext context(cancel.getToken());
            out.cancel = &cancel;
            Fails(
                [&] {
                    WriteBlockTreeComponent(
                        out, f.tree.bytes, f.tree.terms_index, &context);
                },
                mode == Output::Failure::Cancel ? milvus::FollyCancel
                : mode == Output::Failure::Overreport
                    ? milvus::UnexpectedError
                    : milvus::FileWriteFailed);
            Output retry;
            WriteBlockTreeComponent(retry, f.tree.bytes, f.tree.terms_index);
            Require(retry.bytes == f.body,
                    "failed serialization poisoned retry inputs");
        }
    }
    avocet::test::Trace trace;
    f.Open(nullptr, &trace);

    const auto calls = trace.calls;
    Require(calls > 0 && trace.used == 0, "scratch measurement invalid");

    for (size_t i = 0; i < calls; ++i) {
        trace.Reset();
        trace.fail_at = i;
        QueryMemoryResource budget(SIZE_MAX, &trace);
        Fails([&] { f.Open(nullptr, &budget); }, milvus::InsufficientResource);
        Require(trace.used == 0 && budget.Used() == 0,
                "failed open leaked scratch");
        trace.Reset();
        folly::CancellationSource cancel;
        milvus::OpContext context(cancel.getToken());
        trace.cancel_at = i;
        trace.cancel = &cancel;
        Fails([&] { f.Open(&context, &trace); }, milvus::FollyCancel);
        Require(trace.used == 0, "cancelled open leaked scratch");
    }
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    milvus::OpContext context(cancel.getToken());
    Fails([&] { f.Open(&context); }, milvus::FollyCancel);
    Output out;
    Fails(
        [&] {
            WriteBlockTreeComponent(
                out, f.tree.bytes, f.tree.terms_index, &context);
        },
        milvus::FollyCancel);
    Require(out.bytes.empty(), "pre-cancelled write touched output");
    f.Check();
}
}  // namespace

TEST(AvocetBlockTreeComponent, Contracts) {
    RoundTrips();
    Malformed();
    MappedInput();
    Failures();
    std::cout << "BlockTree component checks passed\n";
}
