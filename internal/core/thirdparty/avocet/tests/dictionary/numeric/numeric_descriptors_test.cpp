// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include "base/byte_codec.h"

#include "posting/posting_descriptors.h"

#include <algorithm>
#include <array>
#include <iostream>
#include <random>
#include <stdexcept>

namespace {
thread_local bool reject_allocation = false;
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t bytes) {
    if (reject_allocation)
        throw std::bad_alloc();
    return __real__Znwm(bytes);
}

namespace {
using namespace avocet::detail;

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

template <class F>
void
Fails(F action, milvus::ErrorCode code = milvus::DataFormatBroken) {
    try {
        action();
    } catch (const milvus::SegcoreError& error) {
        Require(error.get_error_code() == code, "wrong descriptor error code");
        return;
    }
    throw std::runtime_error("invalid descriptor accepted");
}

void
MetadataReads() {
    for (size_t offset = 0; offset < 16; ++offset) {
        for (unsigned width = 0; width <= 8; ++width) {
            std::vector<uint8_t> bytes(offset + width);
            for (size_t i = 0; i < bytes.size(); ++i) bytes[i] = 0x81 + 37 * i;
            uint64_t expected = 0;
            for (unsigned i = 0; i < width; ++i)
                expected |= uint64_t{bytes[offset + i]} << (8 * i);
            reject_allocation = true;
            const auto actual = byte_codec::Read(bytes, offset, width);
            reject_allocation = false;
            Require(actual == expected, "unaligned metadata read differs");
            for (unsigned available = 0; available < width; ++available)
                Fails([&] {
                    byte_codec::Read(std::span(bytes).first(offset + available),
                                     offset,
                                     width);
                });
            Fails([&] { byte_codec::Read(bytes, bytes.size() + 1, width); });
            Fails([&] { byte_codec::Read(bytes, SIZE_MAX, width); });
        }
    }
    Require(byte_codec::Read({}, 0, 0) == 0,
            "empty metadata field read memory");
}

bool
Same(const TermDescriptor& a, const TermDescriptor& b) {
    return a.key == b.key && a.document_frequency == b.document_frequency &&
           a.min_docid == b.min_docid && a.max_docid == b.max_docid &&
           a.posting.offset == b.posting.offset &&
           a.posting.length == b.posting.length;
}

std::vector<uint8_t>
Check(std::span<const TermDescriptor> terms,
      uint64_t documents,
      uint64_t postings) {
    const auto bytes = EncodePostingDescriptors(terms, documents, postings);

    reject_allocation = true;
    const PostingDescriptorView view(bytes, terms.size(), documents, postings);
    bool ok = true;
    for (size_t i = 0; i < terms.size(); ++i) {
        const auto at = (i * 17) % terms.size();
        ok &= Same(view.At(at, terms[at].key), terms[at]);
        ok &=
            Same(view.At(terms.size() - i - 1, terms[terms.size() - i - 1].key),
                 terms[terms.size() - i - 1]);
    }
    reject_allocation = false;
    Require(ok, "descriptor random access differs from input");

    Fails([&] { view.At(terms.size(), 0); }, milvus::UnexpectedError);
    return bytes;
}

void
SavingsAndGolden() {
    std::vector<TermDescriptor> terms;
    terms.reserve(512);
    for (uint32_t i = 0; i < 512; ++i)
        terms.push_back({i, 1, 1000000 + i, 1000000 + i, {0, 0}});

    const auto bytes = EncodePostingDescriptors(terms, 1000512, 0);
    Require(bytes.size() == 45 + 512 * 2,
            "singleton descriptor block still stores 13 bytes per term");
    Check(terms, 1000512, 0);

    const std::array<TermDescriptor, 2> golden{
        {{-1, 1, 258, 258, {0, 0}}, {5, 1, 513, 513, {0, 0}}}};
    std::vector<uint8_t> expected(47, 0);
    expected[9] = 2;
    expected[10] = 1;
    expected[17] = 1;
    expected[46] = 255;

    Require(Check(golden, 514, 0) == expected, "descriptor golden differs");

    for (uint32_t i = 0; i < 512; ++i)
        terms[i] = {i, 2, 4 * i, 4 * i + 1, {11 * i, 11}};
    Require(Check(terms, 2048, 512 * 11).size() == 45 + 512 * 4,
            "repeated DF and lengths were not shared");

    for (uint32_t i = 0; i < 512; i += 2)
        terms[i] = {i, 1, 4 * i, 4 * i, {0, 0}};
    Require(Check(terms, 2048, 512 * 11).size() < 512 * 13,
            "mixed descriptors did not compress");

    reject_allocation = true;
    bool failed = false;
    try {
        (void)EncodePostingDescriptors(terms, 2048, 512 * 11);
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    reject_allocation = false;
    Require(failed, "allocation injection did not reach descriptor encoder");
    Check(terms, 2048, 512 * 11);
}

void
WidthsAndDomains() {
    for (unsigned width = 0; width <= 8; ++width) {
        const uint64_t delta = width ? uint64_t{1} << (8 * (width - 1)) : 0;
        const std::array<TermDescriptor, 2> offsets{
            {{0, 2, 0, 1, {0, 11}}, {1, 2, 0, 1, {delta, 11}}}};
        const auto encoded = Check(offsets, 2, UINT64_MAX);
        Require(encoded[35] == width, "posting offset width differs");
        auto lengths = offsets;
        lengths[1].posting = {0, 11 + delta};
        Require(Check(lengths, 2, UINT64_MAX)[44] == width,
                "posting length width differs");
    }

    const std::array<TermDescriptor, 3> boundary{
        {{INT64_MIN, uint64_t{1} << 32, 0, UINT32_MAX, {0, 117440516}},
         {0, 1, UINT32_MAX, UINT32_MAX, {0, 0}},
         {INT64_MAX, 2, UINT32_MAX - 1, UINT32_MAX, {UINT64_MAX - 11, 11}}}};
    Check(boundary, uint64_t{1} << 32, UINT64_MAX);
    Check(std::span(boundary).subspan(1, 1), uint64_t{1} << 32, 0);

    const std::array<TermDescriptor, 2> maximum_length{
        {{0, 2, 0, 1, {0, 11}}, {1, 2, 0, 1, {0, UINT64_MAX}}}};
    Check(maximum_length, 2, UINT64_MAX);
    Check(std::span(maximum_length).subspan(1), 2, UINT64_MAX);

    std::mt19937_64 random(31047);
    for (size_t count :
         {size_t{1}, size_t{2}, size_t{31}, size_t{257}, size_t{512}}) {
        std::vector<TermDescriptor> terms;
        terms.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            const auto lo = static_cast<uint32_t>(random() % 1000000);
            const auto df = 1 + random() % 16;
            terms.push_back(
                {static_cast<int64_t>(i),
                 df,
                 lo,
                 static_cast<uint32_t>(lo + df - 1),
                 df == 1 ? Region{0, 0} : Region{random() % 1000000, 11}});
        }
        Check(terms, 1000016, 1000011);
    }
}

void
Corruption() {
    const std::array<TermDescriptor, 2> terms{
        {{0, 1, 1, 1, {0, 0}}, {1, 2, 2, 3, {0, 11}}}};
    const auto bytes = Check(terms, 4, 11);

    for (size_t n = 0; n < bytes.size(); ++n)
        Fails([&] {
            PostingDescriptorView v{std::span(bytes).first(n), 2, 4, 11};
        });

    auto bad = bytes;
    bad.push_back(0);
    Fails([&] { PostingDescriptorView v(bad, 2, 4, 11); });

    for (size_t column = 0; column < 5; ++column) {
        bad = bytes;
        bad[column * 9 + 8] = 9;
        Fails([&] { PostingDescriptorView v(bad, 2, 4, 11); });
        bad = bytes;
        std::fill_n(bad.begin() + column * 9, 8, uint8_t{255});
        Fails([&] { PostingDescriptorView v(bad, 2, 4, 11); });
    }

    Fails([&] { PostingDescriptorView v(bytes, 0, 4, 11); });
    Fails([&] { PostingDescriptorView v(bytes, 513, 4, 11); });
    Fails([&] { PostingDescriptorView v(bytes, 2, 3, 11); });
    Fails([&] { PostingDescriptorView v(bytes, 2, 4, 10); });
    Fails([&] { PostingDescriptorView v(bytes, 2, 0, 11); });
    Fails([&] {
        PostingDescriptorView v(bytes, 2, (uint64_t{1} << 32) + 1, 11);
    });
    Fails(
        [&] {
            EncodePostingDescriptors(std::span<const TermDescriptor>{}, 4, 11);
        },
        milvus::UnexpectedError);

    const std::vector<TermDescriptor> excess(513, terms.front());
    Fails([&] { EncodePostingDescriptors(excess, 4, 11); },
          milvus::UnexpectedError);

    for (size_t field = 0; field < 4; ++field) {
        auto invalid = terms;
        if (field == 0)
            invalid[0].document_frequency = 0;
        if (field == 1)
            invalid[0].max_docid = 4;
        if (field == 2)
            invalid[0].posting.length = 11;
        if (field == 3)
            invalid[1].posting.offset = UINT64_MAX;
        Fails([&] { EncodePostingDescriptors(invalid, 4, 11); },
              milvus::UnexpectedError);
    }

    const std::array<TermDescriptor, 2> nearby{
        {{0, 1, 258, 258, {0, 0}}, {1, 1, 259, 259, {0, 0}}}};
    bad = EncodePostingDescriptors(nearby, 260, 0);
    --bad[9];
    ++bad[45];
    ++bad[46];
    Fails([&] { PostingDescriptorView v(bad, 2, 260, 0); });

    bad = EncodePostingDescriptors(nearby, 260, 0);
    bad[17] = 2;
    bad.resize(49);
    bad[46] = 0;
    bad[47] = 1;
    bad[48] = 0;
    Fails([&] { PostingDescriptorView v(bad, 2, 260, 0); });

    std::mt19937 random(172991);
    for (size_t i = 0; i < 10000; ++i) {
        bad = bytes;
        bad[random() % bad.size()] ^= static_cast<uint8_t>(1 + random() % 255);
        try {
            const PostingDescriptorView v(bad, 2, 4, 11);
            const std::array decoded{v.At(0, 0), v.At(1, 1)};
            Require(EncodePostingDescriptors(decoded, 4, 11) == bad,
                    "noncanonical descriptor bytes accepted");
        } catch (const milvus::SegcoreError& error) {
            Require(error.get_error_code() == milvus::DataFormatBroken,
                    "corruption changed descriptor error category");
        }
    }
}
}  // namespace

TEST(AvocetNumericDescriptors, Contracts) {
    try {
        MetadataReads();
        SavingsAndGolden();
        WidthsAndDomains();
        Corruption();
    } catch (...) {
        reject_allocation = false;
        throw;
    }
}
