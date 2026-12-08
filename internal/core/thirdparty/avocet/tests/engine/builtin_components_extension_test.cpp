// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "avocet/extension/builtin_components.h"
#include "avocet/extension/builtin_query.h"
#include "avocet/extension/builtin_builder.h"
#include "common/OpContext.h"
#include "cachinglayer/Manager.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "filemanager/impl/MemoryOutputStream.h"
#include "folly/coro/BlockingWait.h"
#include "folly/hash/Checksum.h"
#include <gtest/gtest.h>
#include <array>

namespace {
using namespace avocet;
struct Input final : milvus::MemoryInputStream {
    explicit Input(std::vector<uint8_t> data)
        : MemoryInputStream(data.data(), data.size()), bytes(std::move(data)) {
    }
    size_t
    ReadAt(void* output, size_t offset, size_t size) override {
        ++reads;
        return MemoryInputStream::ReadAt(output, offset, size);
    }
    std::vector<uint8_t> bytes;
    size_t reads = 0;
};
struct Files {
    std::array<milvus::MemoryOutputStream, 4> output;
    std::array<std::shared_ptr<Input>, 4> input;
    ComponentSource
    Source(bool positioned) {
        std::array<EntrySource, 4> entries;
        for (size_t i = 0; i < entries.size(); ++i) {
            const auto data = output[i].GetData();
            input[i] = std::make_shared<Input>(
                std::vector<uint8_t>(data.begin(), data.end()));
            entries[i] = {input[i],
                          0,
                          data.size(),
                          ~folly::crc32c(data.data(), data.size())};
        }
        return {entries[0],
                entries[1],
                entries[2],
                positioned ? std::optional(entries[3]) : std::nullopt};
    }
};
class BuiltinComponents : public ::testing::Test {
 protected:
    void
    SetUp() override {
        constexpr int64_t capacity = 64 * 1024 * 1024;
        milvus::cachinglayer::Manager::ConfigureTieredStorage(
            {},
            {capacity, capacity, capacity, capacity, capacity, capacity},
            false,
            true,
            {0, false, 1000},
            std::chrono::milliseconds(0));
    }
};

template <EngineKey Key>
void
Check(bool positioned = false) {
    const std::array<uint64_t, 4> offsets{0, 1, 1, 2};
    const std::array<uint32_t, 2> positions{0, 0};
    const std::array<KeyValue<Key>, 2> keys = [] {
        if constexpr (NumericKey<Key>)
            return std::array<int64_t, 2>{7, 7};
        else
            return std::array<std::string_view, 2>{"term", "term"};
    }();
    for (const auto mode : {ReadPolicy::Pinned, ReadPolicy::OnDemand})
        for (const size_t inline_bytes : {size_t{0}, size_t{4096}})
            for (const auto backing :
                 {CacheBacking::Memory, CacheBacking::LocalFile})
                for (bool async : {false, true}) {
                    BuildSpec spec{mode, 3};
                    spec.max_inline_dictionary_bytes = inline_bytes;
                    spec.with_positions = positioned;
                    auto builder = extension::CreateBuiltinBuilder<Key>(spec);
                    DocumentBatch<Key> batch{keys, offsets};
                    if constexpr (std::same_as<Key, Utf8>)
                        if (positioned)
                            batch.positions = positions;
                    builder->AddDocuments(batch, nullptr);
                    auto built = std::move(*builder).Finish(nullptr);
                    Files files;
                    ComponentSink sink{files.output[0],
                                       files.output[1],
                                       files.output[2],
                                       positioned ? &files.output[3] : nullptr};
                    built->WriteComponents(sink, nullptr);
                    LoadConfig config;
                    config.backing = backing;
                    if (backing == CacheBacking::LocalFile)
                        config.local_directory = "/tmp";
                    auto prepare = [&](ComponentSource source,
                                       milvus::OpContext* context) {
                        if constexpr (NumericKey<Key>) {
                            return async
                                       ? folly::coro::blockingWait(
                                             extension::
                                                 PrepareNumericComponentsAsync(
                                                     std::move(source),
                                                     config,
                                                     context,
                                                     extension::NumericKeyType::
                                                         Int64))
                                       : extension::PrepareNumericComponents(
                                             std::move(source),
                                             config,
                                             context,
                                             extension::NumericKeyType::Int64);
                        } else {
                            constexpr auto type =
                                std::same_as<Key, Utf8>
                                    ? extension::ByteKeyType::Utf8
                                    : extension::ByteKeyType::Bytes;
                            return async ? folly::coro::blockingWait(
                                               extension::
                                                   PrepareByteComponentsAsync(
                                                       std::move(source),
                                                       config,
                                                       context,
                                                       type))
                                         : extension::PrepareByteComponents(
                                               std::move(source),
                                               config,
                                               context,
                                               type);
                        }
                    };
                    auto components =
                        prepare(files.Source(positioned), nullptr);
                    std::visit(
                        [](const auto& directory) {
                            EXPECT_EQ(directory.DocumentCount(), 3);
                            EXPECT_EQ(directory.TermCount(), 1);
                        },
                        components.directory);
                    // Opening metadata never fetches dictionary/posting/position payloads.
                    for (size_t i = 1; i < files.input.size(); ++i)
                        EXPECT_EQ(files.input[i]->reads, 0);
                    auto moved = std::move(components);
                    EXPECT_FALSE(moved.metadata_bytes.empty());
                    EXPECT_EQ(
                        moved.pinned.Bytes({0, 0, moved.metadata_bytes.size()})
                            .data(),
                        moved.metadata_bytes.data());
                    auto bad = files.Source(positioned);
                    ++bad.dictionary.length;
                    EXPECT_THROW((void)prepare(std::move(bad), nullptr),
                                 milvus::SegcoreError);
                    folly::CancellationSource cancel;
                    milvus::OpContext context(cancel.getToken());
                    cancel.requestCancellation();
                    EXPECT_THROW(
                        (void)prepare(files.Source(positioned), &context),
                        milvus::SegcoreError);
                }
}
TEST_F(BuiltinComponents, NumericMetadataOnlyOwnershipAndFailures) {
    Check<int64_t>();
}
TEST_F(BuiltinComponents, ByteMetadataOnlyOwnershipAndFailures) {
    Check<Bytes>();
}
TEST_F(BuiltinComponents, PositionedMetadataOnlyOwnershipAndFailures) {
    Check<Utf8>(true);
}
}  // namespace
