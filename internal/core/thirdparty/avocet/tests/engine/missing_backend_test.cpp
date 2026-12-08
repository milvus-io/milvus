// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include <array>

#include "avocet/inverted_build.h"
#include "avocet/inverted_index.h"
#include "common/EasyAssert.h"
#include "cachinglayer/Manager.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "filemanager/impl/MemoryOutputStream.h"
#include "folly/coro/BlockingWait.h"
#include "folly/hash/Checksum.h"

namespace {
TEST(AvocetMissingBackend, ResidentFilesOpenWithoutExtensions) {
    constexpr int64_t capacity = 128 * 1024 * 1024;
    milvus::cachinglayer::Manager::ConfigureTieredStorage(
        {},
        {capacity, capacity, capacity, capacity, capacity, capacity},
        false,
        true,
        {0, false, 1000},
        std::chrono::milliseconds(0));
    const auto check = []<avocet::EngineKey Key>(const auto& keys,
                                                 bool fst = false) {
        for (size_t inline_bytes : {size_t{0}, size_t{4096}}) {
            avocet::BuildSpec spec{avocet::ReadPolicy::Pinned, 2};
            spec.max_inline_dictionary_bytes = inline_bytes;
            if (fst)
                spec.resident_byte_dictionary =
                    avocet::ResidentByteDictionary::Fst;
            avocet::InvertedIndexBuilder<Key> builder(spec, {});
            const std::array<uint64_t, 3> offsets{0, 1, 2};
            builder.AddDocuments({keys, offsets}, nullptr);
            auto built = std::move(builder).Finish(nullptr);
            milvus::MemoryOutputStream directory, dictionary, postings;
            avocet::ComponentSink sink{directory, dictionary, postings};
            built.WriteComponents(sink, nullptr);
            const auto entry = [](const milvus::MemoryOutputStream& output) {
                const auto data = output.GetData();
                return avocet::EntrySource{
                    std::make_shared<milvus::MemoryInputStream>(data.data(),
                                                                data.size()),
                    0,
                    data.size(),
                    ~folly::crc32c(data.data(), data.size())};
            };
            const avocet::ComponentSource source{
                entry(directory), entry(dictionary), entry(postings)};
            for (bool async : {false, true}) {
                auto index =
                    async ? folly::coro::blockingWait(
                                avocet::OpenInvertedIndexAsync<Key>(
                                    source, {}, nullptr))
                          : avocet::OpenInvertedIndex<Key>(source, {}, nullptr);
                std::array<uint64_t, 1> bits{0};
                auto view = index->CreateView(nullptr);
                index.reset();
                view->Execute(avocet::In<Key>{{keys.data(), 1}}, {bits, 2});
                EXPECT_EQ(bits[0], 1);
            }
        }
    };
    check.template operator()<bool>(std::array<bool, 2>{false, true});
    check.template operator()<int64_t>(std::array<int64_t, 2>{2, 5});
    check.template operator()<double>(std::array<double, 2>{2.5, 5.5});
    const std::array<std::string_view, 2> words{"cat", "dog"};
    check.template operator()<avocet::Bytes>(words);
    check.template operator()<avocet::Utf8>(words);
    check.template operator()<avocet::Utf8>(words, true);
}

TEST(AvocetMissingBackend, UnknownSelectionNeverFallsBack) {
    for (const auto key : {"avocet_backend", "avocet_build_mode"}) {
        for (const auto id : {"", "unregistered-extension"}) {
            try {
                avocet::InvertedIndexBuilder<int64_t> builder(
                    {avocet::ReadPolicy::Pinned, 0}, {{key, id}});
                FAIL() << "unknown backend was accepted";
            } catch (const milvus::SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), milvus::Unsupported);
            }
        }
    }
}

TEST(AvocetMissingBackend, ResidentWorksAndUnregisteredPolicyIsUnavailable) {
    const std::array<int64_t, 2> keys{2, 5};
    const std::array<uint64_t, 3> offsets{0, 1, 2};
    avocet::InvertedIndexBuilder<int64_t> resident(
        {avocet::ReadPolicy::Pinned, 2}, {});
    resident.AddDocuments({keys, offsets}, nullptr);
    auto built = std::move(resident).Finish(nullptr);
    auto index = std::move(built).IntoIndex<int64_t>(nullptr);
    std::array<uint64_t, 1> bits{0};
    index->CreateView(nullptr)->Execute(avocet::In<int64_t>{{keys.data(), 1}},
                                        {bits, 2});
    EXPECT_EQ(bits[0], 1);

    const auto unsupported = [](auto&& call) {
        try {
            call();
            FAIL() << "unregistered backend was used";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), milvus::Unsupported);
        }
    };
    unsupported([] {
        avocet::InvertedIndexBuilder<int64_t> unavailable(
            {avocet::ReadPolicy::OnDemand, 2},
            {{"avocet_backend", "unregistered-extension"}});
    });

    // Shared encoding supplies an on-demand file without registering a matching backend.
    avocet::InvertedEngineBuilder<int64_t> encoder(
        {avocet::ReadPolicy::OnDemand, 2});
    encoder.AddDocuments({keys, offsets}, nullptr);
    auto encoded = std::move(encoder).Finish(nullptr);
    milvus::MemoryOutputStream directory, dictionary, postings;
    avocet::ComponentSink sink{directory, dictionary, postings};
    encoded.WriteComponents(sink, nullptr);
    const auto entry = [](const milvus::MemoryOutputStream& output) {
        const auto data = output.GetData();
        return avocet::EntrySource{std::make_shared<milvus::MemoryInputStream>(
                                       data.data(), data.size()),
                                   0,
                                   data.size(),
                                   ~folly::crc32c(data.data(), data.size())};
    };
    const avocet::ComponentSource source{
        entry(directory), entry(dictionary), entry(postings)};
    unsupported(
        [&] { (void)avocet::OpenInvertedIndex<int64_t>(source, {}, nullptr); });
    unsupported([&] {
        (void)folly::coro::blockingWait(
            avocet::OpenInvertedIndexAsync<int64_t>(source, {}, nullptr));
    });
}
}  // namespace
