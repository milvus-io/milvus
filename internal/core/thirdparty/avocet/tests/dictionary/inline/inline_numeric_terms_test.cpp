// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include "common/EasyAssert.h"

#include "dictionary/inline/inline_numeric_terms.h"
#include "common/OpContext.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cfenv>
#include <iostream>
#include <random>
#include <stdexcept>

namespace {
thread_local size_t allocations = 0;
thread_local bool fail_next = false;
thread_local folly::CancellationSource* cancel_next = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    ++allocations;
    if (fail_next) {
        fail_next = false;
        throw std::bad_alloc();
    }
    if (cancel_next) {
        auto* source = cancel_next;
        cancel_next = nullptr;
        source->requestCancellation();
    }
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;

void
Require(bool value, const char* message) {
    if (!value)
        throw std::runtime_error(message);
}

template <class Action>
void
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == code,
                "unexpected inline numeric error category");
        return;
    }
    throw std::runtime_error("expected inline numeric rejection");
}

bool
Same(const TermDescriptor& a, const TermDescriptor& b) {
    return a.key == b.key && a.document_frequency == b.document_frequency &&
           a.min_docid == b.min_docid && a.max_docid == b.max_docid &&
           a.posting.offset == b.posting.offset &&
           a.posting.length == b.posting.length;
}

std::vector<TermDescriptor>
Terms(std::vector<int64_t> keys) {
    std::sort(keys.begin(), keys.end());
    keys.erase(std::unique(keys.begin(), keys.end()), keys.end());

    std::vector<TermDescriptor> out;
    out.reserve(keys.size());
    for (const auto key : keys) {
        const bool single = out.size() % 2 == 0;
        out.push_back({key,
                       single ? 1u : 2u,
                       2,
                       single ? 2u : 4u,
                       single ? Region{} : Region{out.size() * 20, 20}});
    }
    return out;
}

void
Check(const std::vector<TermDescriptor>& terms,
      NumericKeyType type,
      size_t width) {
    const uint64_t postings = terms.empty() ? 0 : terms.size() * 20;
    const auto bytes = EncodeInlineNumericTerms(terms, 5, postings, type);

    size_t size = type == NumericKeyType::Bool ? 1 : width * terms.size();
    for (const auto& t : terms) size += t.document_frequency == 1 ? 13 : 33;
    Require(bytes.size() == size &&
                MeasureInlineNumericTerms(terms, 5, postings, type) == size,
            "inline physical width or measurement differs");

    const auto before = allocations;
    const InlineNumericTermsView view(bytes, terms.size(), 5, postings, type);
    Require(view.TermCount() == terms.size(), "inline term count differs");

    auto cursor = view.Iterate();
    for (const auto& term : terms) {
        const auto found = view.Find(term.key), next = cursor.Next();
        Require(found && next && Same(*found, term) && Same(*next, term),
                "inline lookup/iteration differs");
        if (term.key < INT64_MAX) {
            const auto key = term.key + 1;
            const auto expected = std::lower_bound(
                terms.begin(), terms.end(), key, [](const auto& t, int64_t k) {
                    return t.key < k;
                });
            Require(view.Find(key).has_value() ==
                        (expected != terms.end() && expected->key == key),
                    "inline absent lookup differs");
        }
    }
    Require(!cursor.Next() && !cursor.Next(), "inline cursor EOF differs");
    Require(allocations == before,
            "inline view/query allocated decoded storage");

    for (size_t n = 0; n < bytes.size(); ++n)
        Fails(
            [&] {
                InlineNumericTermsView bad{
                    std::span(bytes).first(n), terms.size(), 5, postings, type};
            },
            milvus::DataFormatBroken);

    auto trailing = bytes;
    trailing.push_back(0);
    Fails(
        [&] {
            InlineNumericTermsView bad(
                trailing, terms.size(), 5, postings, type);
        },
        milvus::DataFormatBroken);
}

void
Fixtures() {
    const std::array<TermDescriptor, 2> terms{
        {{0, 1, 2, 2, {}}, {1, 1, 4, 4, {}}}};
    const std::vector<uint8_t> expected{3, 1, 0, 0, 0, 0, 0, 0, 0,
                                        1, 2, 0, 0, 0, 1, 0, 0, 0,
                                        0, 0, 0, 0, 1, 4, 0, 0, 0};

    Require(
        EncodeInlineNumericTerms(terms, 5, 0, NumericKeyType::Bool) == expected,
        "bool must store only presence bits and two descriptors");

    const InlineNumericTermsView view(expected, 2, 5, 0, NumericKeyType::Bool);
    Require(view.Find(0) && view.Find(0)->min_docid == 2 && view.Find(1) &&
                view.Find(1)->min_docid == 4,
            "boolean fixture lookup differs");

    for (unsigned mask = 0; mask < 4; ++mask) {
        std::vector<TermDescriptor> values;
        for (int64_t key = 0; key < 2; ++key)
            if (mask & (1u << key))
                values.push_back({key, 2, 1, 3, {0, 20}});

        const auto bytes = EncodeInlineNumericTerms(
            values, 5, values.empty() ? 0 : 20, NumericKeyType::Bool);
        Require(bytes[0] == mask && bytes.size() == 1 + 33 * values.size(),
                "bool mask or payload width differs");

        const InlineNumericTermsView v(bytes,
                                       values.size(),
                                       5,
                                       values.empty() ? 0 : 20,
                                       NumericKeyType::Bool);
        Require(!v.Find(-1) && !v.Find(2),
                "bool accepted an out-of-domain lookup");
        for (int64_t key = 0; key < 2; ++key)
            Require(v.Find(key).has_value() == bool(mask & (1u << key)),
                    "bool presence differs");
    }
    for (auto type :
         {NumericKeyType::Int8, NumericKeyType::Int16, NumericKeyType::Int32}) {
        const size_t width = type == NumericKeyType::Int8    ? 1
                             : type == NumericKeyType::Int16 ? 2
                                                             : 4;
        const int64_t min = -(int64_t{1} << (width * 8 - 1)), max = -min - 1;
        const std::array<TermDescriptor, 4> values{{{min, 1, 0, 0, {}},
                                                    {-1, 1, 1, 1, {}},
                                                    {0, 1, 2, 2, {}},
                                                    {max, 1, 3, 3, {}}}};

        std::vector<uint8_t> wanted(width * 4, 0);
        wanted[width - 1] = 0x80;
        std::fill_n(wanted.begin() + width, width, 0xff);
        std::fill_n(wanted.begin() + 3 * width, width, 0xff);
        wanted.back() = 0x7f;
        for (uint8_t doc = 0; doc < 4; ++doc) {
            wanted.insert(wanted.end(),
                          {1, 0, 0, 0, 0, 0, 0, 0, 1, doc, 0, 0, 0});
        }

        Require(EncodeInlineNumericTerms(values, 4, 0, type) == wanted,
                "narrow integer fixed bytes differ");
    }

    const std::array<TermDescriptor, 1> f{{{ToOrderKey(1.0f), 1, 0, 0, {}}}};
    const std::vector<uint8_t> expected_float{
        0, 0, 0x80, 0x3f, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0};
    Require(EncodeInlineNumericTerms(f, 1, 0, NumericKeyType::Float32) ==
                expected_float,
            "float32 must use four key bytes");
}

void
Models() {
    std::mt19937_64 random(20261117);
    for (const auto type : {NumericKeyType::Bool,
                            NumericKeyType::Int8,
                            NumericKeyType::Int16,
                            NumericKeyType::Int32,
                            NumericKeyType::Int64,
                            NumericKeyType::Float32,
                            NumericKeyType::Float64}) {
        const size_t width =
            type == NumericKeyType::Bool    ? 0
            : type == NumericKeyType::Int8  ? 1
            : type == NumericKeyType::Int16 ? 2
            : (type == NumericKeyType::Int32 || type == NumericKeyType::Float32)
                ? 4
                : 8;

        Check({}, type, width);

        std::vector<int64_t> keys;
        for (size_t i = 0; i < 256; ++i) {
            int64_t key = std::bit_cast<int64_t>(random());
            if (type == NumericKeyType::Bool)
                key = i % 2;
            else if (type == NumericKeyType::Int8)
                key = int64_t(i) - 128;
            else if (type == NumericKeyType::Int16)
                key = std::bit_cast<int16_t>(uint16_t(random()));
            else if (type == NumericKeyType::Int32)
                key = std::bit_cast<int32_t>(uint32_t(random()));
            else if (type == NumericKeyType::Float32)
                key = ToOrderKey(std::bit_cast<float>(uint32_t(random())));
            if (KeyInDomain(key, type))
                keys.push_back(key);
        }

        if (type == NumericKeyType::Float32) {
            for (uint32_t bits : {0u,
                                  1u,
                                  0x007fffffu,
                                  0x00800000u,
                                  0x7f7fffffu,
                                  0x7f800000u,
                                  0x7fc00001u,
                                  0x7fffffffu,
                                  0x80000001u,
                                  0xff800000u,
                                  0xffc00001u})
                keys.push_back(ToOrderKey(std::bit_cast<float>(bits)));
        }
        if (type == NumericKeyType::Int64)
            keys.insert(keys.end(), {INT64_MIN, -1, 0, INT64_MAX});

        Check(Terms(keys), type, width);
        auto terms = Terms(keys);
        const auto bytes =
            EncodeInlineNumericTerms(terms, 5, terms.size() * 20, type);

        for (size_t trial = 0; trial < 1500; ++trial) {
            auto bad = bytes;
            bad[random() % bad.size()] = random();
            try {
                InlineNumericTermsView view(
                    bad, terms.size(), 5, terms.size() * 20, type);
                std::vector<TermDescriptor> decoded;
                decoded.reserve(terms.size());
                auto cursor = view.Iterate();
                while (auto t = cursor.Next()) decoded.push_back(*t);
                Require(EncodeInlineNumericTerms(
                            decoded, 5, terms.size() * 20, type) == bad,
                        "accepted bytes are not a canonical payload");
            } catch (const milvus::SegcoreError& e) {
                Require(e.get_error_code() == milvus::DataFormatBroken,
                        "mutation returned wrong error");
            }
        }
    }
}

void
Failures() {
    const std::array<TermDescriptor, 1> valid{{{1, 1, 0, 0, {}}}};
    const auto bytes =
        EncodeInlineNumericTerms(valid, 1, 0, NumericKeyType::Bool);

    for (uint8_t mask : {0u, 3u, 4u, 255u}) {
        auto bad = bytes;
        bad[0] = mask;
        Fails(
            [&] {
                InlineNumericTermsView v(bad, 1, 1, 0, NumericKeyType::Bool);
            },
            milvus::DataFormatBroken);
    }
    Fails(
        [&] {
            InlineNumericTermsView v(
                bytes, UINT64_MAX, 1, 0, NumericKeyType::Bool);
        },
        milvus::DataFormatBroken);
    Fails(
        [&] {
            InlineNumericTermsView v(
                bytes, UINT64_MAX, 1, 0, NumericKeyType::Int64);
        },
        milvus::DataFormatBroken);
    Fails(
        [&] { InlineNumericTermsView v(bytes, 1, 0, 0, NumericKeyType::Bool); },
        milvus::DataFormatBroken);
    Fails(
        [&] {
            InlineNumericTermsView v(
                bytes, 1, (uint64_t{1} << 32) + 1, 0, NumericKeyType::Bool);
        },
        milvus::DataFormatBroken);
    Fails(
        [&] { InlineNumericTermsView v(bytes, 1, 1, 0, NumericKeyType(255)); },
        milvus::Unsupported);
    Fails([&] { EncodeInlineNumericTerms(valid, 1, 0, NumericKeyType(255)); },
          milvus::UnexpectedError);

    for (int64_t key : {-1, 2, 128}) {
        auto bad = valid;
        bad[0].key = key;
        Fails(
            [&] { EncodeInlineNumericTerms(bad, 1, 0, NumericKeyType::Bool); },
            milvus::UnexpectedError);
    }

    auto duplicate = std::vector<TermDescriptor>{valid[0], valid[0]};
    Fails(
        [&] {
            EncodeInlineNumericTerms(duplicate, 1, 0, NumericKeyType::Bool);
        },
        milvus::UnexpectedError);

    std::reverse(duplicate.begin(), duplicate.end());
    duplicate[1].key = 0;
    Fails(
        [&] {
            EncodeInlineNumericTerms(duplicate, 1, 0, NumericKeyType::Bool);
        },
        milvus::UnexpectedError);

    const std::array<TermDescriptor, 1> non_float{
        {{ToOrderKey(1.1), 1, 0, 0, {}}}};
    Fails(
        [&] {
            EncodeInlineNumericTerms(non_float, 1, 0, NumericKeyType::Float32);
        },
        milvus::UnexpectedError);

    // Reject negative zero and signaling NaNs before floating-point conversion can raise FE_INVALID.
    for (uint32_t bits : {0x80000000u, 0x7f800001u, 0xff800001u}) {
        auto wire =
            EncodeInlineNumericTerms(valid, 1, 0, NumericKeyType::Int32);
        for (size_t i = 0; i < 4; ++i) wire[i] = bits >> (i * 8);
        std::feclearexcept(FE_ALL_EXCEPT);
        Fails(
            [&] {
                InlineNumericTermsView v(
                    wire, 1, 1, 0, NumericKeyType::Float32);
            },
            milvus::DataFormatBroken);
        Require(!(std::fetestexcept(FE_INVALID)),
                "signaling NaN was converted before wire validation");
    }

    const std::array<TermDescriptor, 1> highest{
        {{0, 1, UINT32_MAX, UINT32_MAX, {}}}};
    const auto last = EncodeInlineNumericTerms(
        highest, uint64_t{1} << 32, 0, NumericKeyType::Bool);
    const InlineNumericTermsView all(
        last, 1, uint64_t{1} << 32, 0, NumericKeyType::Bool);
    Require(all.Find(0)->max_docid == UINT32_MAX, "full docID domain lost");

    folly::CancellationSource cancel;
    milvus::OpContext context(cancel.getToken());
    cancel.requestCancellation();
    Fails(
        [&] {
            EncodeInlineNumericTerms(
                valid, 1, 0, NumericKeyType::Bool, &context);
        },
        milvus::FollyCancel);
    Fails(
        [&] {
            InlineNumericTermsView v(
                bytes, 1, 1, 0, NumericKeyType::Bool, &context);
        },
        milvus::FollyCancel);

    fail_next = true;
    try {
        (void)EncodeInlineNumericTerms(valid, 1, 0, NumericKeyType::Bool);
        Require(false, "allocation injection failed");
    } catch (const std::bad_alloc&) {
    }

    folly::CancellationSource mid;
    milvus::OpContext mid_context(mid.getToken());
    cancel_next = &mid;
    Fails(
        [&] {
            EncodeInlineNumericTerms(
                valid, 1, 0, NumericKeyType::Bool, &mid_context);
        },
        milvus::FollyCancel);
    Require(
        EncodeInlineNumericTerms(valid, 1, 0, NumericKeyType::Bool) == bytes,
        "retry after failure differs");
}
}  // namespace

TEST(AvocetInlineNumericTerms, Contracts) {
    Fixtures();
    Models();
    Failures();
    std::cout << "inline numeric fixtures, domains, corruption and "
                 "allocation checks passed\n";
}
