// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "composed_backend.h"
#include "avocet/extension/index_header.h"
#include "cachinglayer/Manager.h"
#include "common/OpContext.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "filemanager/impl/MemoryOutputStream.h"
#include "folly/coro/BlockingWait.h"
#include "folly/hash/Checksum.h"
#include <gtest/gtest.h>
#include <array>
#include <tuple>

namespace {
using namespace avocet;
class Environment final : public ::testing::Environment {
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
        extension::RegisterInvertedBackend<Bytes>(
            "example-composed", examples::MakeComposedBackend());
    }
};
const auto* environment = ::testing::AddGlobalTestEnvironment(new Environment);
struct Input final : milvus::MemoryInputStream {
    explicit Input(std::vector<uint8_t> bytes)
        : milvus::MemoryInputStream(bytes.data(), bytes.size()),
          bytes(std::move(bytes)) {
    }
    std::vector<uint8_t> bytes;
};
struct Files {
    milvus::MemoryOutputStream directory, dictionary, postings;
    ComponentSink
    Sink() {
        return {directory, dictionary, postings, nullptr};
    }
    ComponentSource
    Source() const {
        const auto entry = [](const auto& output) {
            auto input = std::make_shared<Input>(std::vector<uint8_t>(
                output.GetData().begin(), output.GetData().end()));
            return EntrySource{
                input,
                0,
                input->bytes.size(),
                ~folly::crc32c(input->bytes.data(), input->bytes.size())};
        };
        return {
            entry(directory), entry(dictionary), entry(postings), std::nullopt};
    }
};
IndexBuildResult
Build(uint32_t count,
      const std::string& directory,
      const std::string& posting,
      const std::string& dictionary = "fst") {
    BuildSpec spec{ReadPolicy::Pinned, count};
    spec.payload_directory = directory;
    spec.max_input_bytes = 1024 * 1024;
    InvertedIndexBuilder<Bytes> builder(spec,
                                        {{"avocet_backend", "example-composed"},
                                         {"posting_format", posting},
                                         {"dictionary_format", dictionary}});
    for (uint32_t row = 0; row < count; ++row) {
        const std::string unique = "key" + std::to_string(row);
        const std::array<std::string_view, 4> keys{
            "all", "all", unique, "even"};
        const uint64_t end = row % 7 == 0 ? 0 : (row % 2 == 0 ? 4 : 3);
        const std::array<uint64_t, 2> offsets{0, end};
        builder.AddDocuments({std::span(keys).first(end), offsets}, nullptr);
    }
    return std::move(builder).Finish(nullptr);
}
void
Check(const std::shared_ptr<InvertedIndex<Bytes>>& index, uint32_t count) {
    ASSERT_EQ(index->Count(), count);
    auto view = index->CreateView(nullptr);
    std::vector<uint64_t> bits((count + 63) / 64);
    const std::array<std::string_view, 1> all{"all"};
    view->Execute(In<Bytes>{all}, {bits, count});
    for (uint32_t row = 0; row < count; ++row)
        EXPECT_EQ(bool(bits[row / 64] & (uint64_t{1} << (row % 64))),
                  row % 7 != 0);
    const std::array<std::string_view, 1> even{"even"};
    view->Execute(In<Bytes>{even}, {bits, count});
    for (uint32_t row = 0; row < count; ++row)
        EXPECT_EQ(bool(bits[row / 64] & (uint64_t{1} << (row % 64))),
                  row % 7 != 0 && row % 2 == 0);
    const std::array<std::string_view, 1> singleton{"key19"};
    view->Execute(In<Bytes>{singleton}, {bits, count});
    for (uint32_t row = 0; row < count; ++row)
        EXPECT_EQ(bool(bits[row / 64] & (uint64_t{1} << (row % 64))),
                  row == 19);
    view->Execute(Pattern{PatternKind::Regex, "^key(19|20)$"}, {bits, count});
    for (uint32_t row = 0; row < count; ++row)
        EXPECT_EQ(bool(bits[row / 64] & (uint64_t{1} << (row % 64))),
                  row == 19 || row == 20);
    view->Execute(Range<Bytes>{RangeBound<Bytes>{"key19", false},
                               RangeBound<Bytes>{"key19", false}},
                  {bits, count});
    EXPECT_TRUE(std::all_of(
        bits.begin(), bits.end(), [](auto word) { return word == 0; }));
}
class ComposedBackend
    : public ::testing::TestWithParam<std::tuple<std::string, std::string>> {
 protected:
    const std::string&
    Posting() const {
        return std::get<0>(GetParam());
    }
    const std::string&
    Dictionary() const {
        return std::get<1>(GetParam());
    }
};

TEST_P(ComposedBackend, BuildsWritesAndReopensMultipleTermsAndGroups) {
    for (const auto count : {0u, 1u, 600u}) {
        for (const std::string directory :
             {std::string{}, std::string{"/tmp"}}) {
            auto result = Build(count, directory, Posting(), Dictionary());
            Files files;
            auto sink = files.Sink();
            result.WriteComponents(sink, nullptr);
            const auto info = InspectInvertedIndex(files.Source(), nullptr);
            EXPECT_EQ(info.dictionary_format.id,
                      Dictionary() == "sorted" ? "example.bytes.sorted"
                                               : "example.bytes.fst");
            EXPECT_EQ(info.posting_format.id,
                      Posting() == "raw32" ? "example.postings.raw32"
                                           : "avocet.postings");
            if (Posting() == "raw32") {
                size_t all_docs = 0, even_docs = 0;
                for (uint32_t row = 0; row < count; ++row) {
                    if (row % 7 == 0)
                        continue;
                    ++all_docs;
                    even_docs += row % 2 == 0;
                }
                EXPECT_EQ(files.postings.Tell(),
                          4 * ((all_docs > 1 ? all_docs : 0) +
                               (even_docs > 1 ? even_docs : 0)));
            }
            auto index = std::move(result).IntoIndex<Bytes>(nullptr);
            Check(index, count);
            for (const auto backing :
                 {CacheBacking::Memory, CacheBacking::LocalFile}) {
                LoadConfig config;
                config.backing = backing;
                if (backing == CacheBacking::LocalFile)
                    config.local_directory = "/tmp";
                Check(OpenInvertedIndex<Bytes>(files.Source(), config, nullptr),
                      count);
                Check(folly::coro::blockingWait(OpenInvertedIndexAsync<Bytes>(
                          files.Source(), config, nullptr)),
                      count);
            }
        }
    }
}
TEST_P(ComposedBackend, RejectsInputBudgetsAndUnsupportedReadPolicys) {
    BuildSpec spec{ReadPolicy::Pinned, 1};
    spec.max_input_bytes = 0;
    InvertedIndexBuilder<Bytes> builder(spec,
                                        {{"avocet_backend", "example-composed"},
                                         {"posting_format", Posting()},
                                         {"dictionary_format", Dictionary()}});
    const std::array<std::string_view, 1> keys{"value"};
    const std::array<uint64_t, 2> offsets{0, 1};
    EXPECT_THROW(builder.AddDocuments({keys, offsets}, nullptr),
                 milvus::SegcoreError);
    EXPECT_THROW(std::move(builder).Finish(nullptr), milvus::SegcoreError);
    spec.read_policy = ReadPolicy::OnDemand;
    EXPECT_THROW(
        (InvertedIndexBuilder<Bytes>(spec,
                                     {{"avocet_backend", "example-composed"},
                                      {"posting_format", Posting()},
                                      {"dictionary_format", Dictionary()}})),
        milvus::SegcoreError);
}

template <class Action>
void
ExpectCode(Action action, milvus::ErrorCode expected) {
    try {
        action();
        FAIL() << "expected typed error";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), expected);
    }
}
TEST_P(ComposedBackend, FailurePathsPreserveCodesAndReusableBuildResult) {
    auto result = Build(600, {}, Posting(), Dictionary());
    size_t writes = 0;
    ComponentWriter failing = [&](ComponentKind,
                                  const ComponentProducer& produce) {
        if (++writes == 2)
            throw milvus::SegcoreError(milvus::FileWriteFailed,
                                       "injected component write failure");
        milvus::MemoryOutputStream output;
        produce(output);
    };
    ExpectCode([&] { result.WriteComponents(failing, nullptr); },
               milvus::FileWriteFailed);
    EXPECT_EQ(writes, 2);
    Files files;
    auto sink = files.Sink();
    result.WriteComponents(sink, nullptr);
    Check(OpenInvertedIndex<Bytes>(files.Source(), {}, nullptr), 600);
    auto corrupt = files.Source();
    auto input = std::dynamic_pointer_cast<Input>(corrupt.postings.input);
    input->bytes.back() ^= 1;
    ExpectCode([&] { OpenInvertedIndex<Bytes>(corrupt, {}, nullptr); },
               milvus::DataFormatBroken);
    ExpectCode(
        [&] {
            folly::coro::blockingWait(
                OpenInvertedIndexAsync<Bytes>(corrupt, {}, nullptr));
        },
        milvus::DataFormatBroken);
    auto unknown_version = files.Source();
    auto version_directory =
        std::dynamic_pointer_cast<Input>(unknown_version.index_directory.input);
    const auto prefix = extension::IndexHeaderSize(version_directory->bytes);
    auto header = extension::DecodeIndexHeader(
        std::span(version_directory->bytes).first(prefix));
    header.index.posting_format.version = 99;
    const auto encoded = extension::EncodeIndexHeader(header);
    ASSERT_EQ(encoded.size(), prefix);
    std::copy(encoded.begin(), encoded.end(), version_directory->bytes.begin());
    unknown_version.index_directory.crc32c = ~folly::crc32c(
        version_directory->bytes.data(), version_directory->bytes.size());
    ExpectCode([&] { OpenInvertedIndex<Bytes>(unknown_version, {}, nullptr); },
               milvus::Unsupported);
    auto truncated = files.Source();
    --truncated.dictionary.length;
    ExpectCode([&] { OpenInvertedIndex<Bytes>(truncated, {}, nullptr); },
               milvus::DataFormatBroken);
    auto invalid_metadata = files.Source();
    auto directory = std::dynamic_pointer_cast<Input>(
        invalid_metadata.index_directory.input);
    const auto header_size = extension::IndexHeaderSize(directory->bytes);
    std::fill_n(directory->bytes.begin() + header_size, 8, uint8_t{255});
    invalid_metadata.index_directory.crc32c =
        ~folly::crc32c(directory->bytes.data(), directory->bytes.size());
    ExpectCode([&] { OpenInvertedIndex<Bytes>(invalid_metadata, {}, nullptr); },
               milvus::DataFormatBroken);
    LoadConfig limited;
    limited.max_resident_bytes = 0;
    ExpectCode(
        [&] { OpenInvertedIndex<Bytes>(files.Source(), limited, nullptr); },
        milvus::InsufficientResource);
    folly::CancellationSource cancel;
    milvus::OpContext ctx(cancel.getToken());
    cancel.requestCancellation();
    ExpectCode([&] { OpenInvertedIndex<Bytes>(files.Source(), {}, &ctx); },
               milvus::FollyCancel);
    ExpectCode([&] { result.WriteComponents(sink, &ctx); },
               milvus::FollyCancel);
    // Early cancellation must not consume the result.
    ExpectCode([&] { std::move(result).IntoIndex<Bytes>(&ctx); },
               milvus::FollyCancel);
    Check(std::move(result).IntoIndex<Bytes>(nullptr), 600);
}
TEST_P(ComposedBackend, BinaryKeysRangeAndViewOwnership) {
    BuildSpec spec{ReadPolicy::Pinned, 3};
    InvertedIndexBuilder<Bytes> builder(spec,
                                        {{"avocet_backend", "example-composed"},
                                         {"posting_format", Posting()},
                                         {"dictionary_format", Dictionary()}});
    const std::string binary("\xff\0", 2);
    const std::array<std::string_view, 2> keys{"", binary};
    const std::array<uint64_t, 4> offsets{0, 1, 2, 2};
    builder.AddDocuments({keys, offsets}, nullptr);
    auto result = std::move(builder).Finish(nullptr);
    Files files;
    auto sink = files.Sink();
    result.WriteComponents(sink, nullptr);
    auto index = OpenInvertedIndex<Bytes>(files.Source(), {}, nullptr);
    auto view = index->CreateView(nullptr);
    index.reset();
    std::array<uint64_t, 1> bits{};
    view->Execute(In<Bytes>{keys}, {bits, 3});
    EXPECT_EQ(bits[0], 3);
    view->Execute(Range<Bytes>{RangeBound<Bytes>{binary, true}, std::nullopt},
                  {bits, 3});
    EXPECT_EQ(bits[0], 2);
    view->Execute(Pattern{PatternKind::Prefix, binary}, {bits, 3});
    EXPECT_EQ(bits[0], 2);
    view->Execute(Pattern{PatternKind::Prefix, ""}, {bits, 3});
    EXPECT_EQ(bits[0], 3);
}
INSTANTIATE_TEST_SUITE_P(
    PostingCombinations,
    ComposedBackend,
    ::testing::Combine(::testing::Values("compressed", "raw32"),
                       ::testing::Values("fst", "sorted")));

TEST(ComposedBackendOptions, DefaultsToCompressedAndRejectsUnknownSelection) {
    BuildSpec spec{ReadPolicy::Pinned, 0};
    InvertedIndexBuilder<Bytes> default_builder(
        spec, {{"avocet_backend", "example-composed"}});
    auto result = std::move(default_builder).Finish(nullptr);
    Files files;
    auto sink = files.Sink();
    result.WriteComponents(sink, nullptr);
    EXPECT_EQ(InspectInvertedIndex(files.Source(), nullptr).posting_format.id,
              "avocet.postings");
    ExpectCode(
        [&] {
            InvertedIndexBuilder<Bytes> builder(
                spec,
                {{"avocet_backend", "example-composed"},
                 {"posting_format", "unknown"}});
        },
        milvus::InvalidParameter);
}
TEST(ComposedBackendOptions, RawPostingOrderingIsCheckedBeforeBitmapWrites) {
    auto result = Build(600, {}, "raw32");
    Files files;
    auto sink = files.Sink();
    result.WriteComponents(sink, nullptr);
    auto source = files.Source();
    auto posting = std::dynamic_pointer_cast<Input>(source.postings.input);
    ASSERT_GE(posting->bytes.size(), 8);
    std::copy_n(posting->bytes.begin(), 4, posting->bytes.begin() + 4);
    source.postings.crc32c =
        ~folly::crc32c(posting->bytes.data(), posting->bytes.size());
    // Open checks bounds; the first query checks the visited raw block's ordering.
    auto index = OpenInvertedIndex<Bytes>(source, {}, nullptr);
    auto view = index->CreateView(nullptr);
    std::array<uint64_t, 10> bits{};
    const std::array<std::string_view, 1> keys{"all"};
    ExpectCode([&] { view->Execute(In<Bytes>{keys}, {bits, 600}); },
               milvus::DataFormatBroken);
}

TEST(ComposedBackendOptions, SortedDictionaryRejectsCorruptRowsAndKeyOrder) {
    auto result = Build(600, {}, "raw32", "sorted");
    Files files;
    auto sink = files.Sink();
    result.WriteComponents(sink, nullptr);
    for (const size_t field : {size_t{0}, size_t{16}, size_t{32}}) {
        auto source = files.Source();
        auto dictionary =
            std::dynamic_pointer_cast<Input>(source.dictionary.input);
        ASSERT_GE(dictionary->bytes.size(), 40);
        // Offset out of range, zero DF, or singleton metadata for a multi-doc term.
        std::fill_n(dictionary->bytes.begin() + field,
                    8,
                    field == 0 ? uint8_t{255} : uint8_t{0});
        source.dictionary.crc32c =
            ~folly::crc32c(dictionary->bytes.data(), dictionary->bytes.size());
        ExpectCode([&] { OpenInvertedIndex<Bytes>(source, {}, nullptr); },
                   milvus::DataFormatBroken);
        ExpectCode(
            [&] {
                folly::coro::blockingWait(
                    OpenInvertedIndexAsync<Bytes>(source, {}, nullptr));
            },
            milvus::DataFormatBroken);
    }
    auto source = files.Source();
    auto dictionary = std::dynamic_pointer_cast<Input>(source.dictionary.input);
    uint64_t second_key = 0;
    for (size_t byte = 0; byte < 8; ++byte)
        second_key |= uint64_t(dictionary->bytes[40 + byte]) << (byte * 8);
    ASSERT_LT(second_key, dictionary->bytes.size());
    dictionary->bytes[second_key] = 0;
    source.dictionary.crc32c =
        ~folly::crc32c(dictionary->bytes.data(), dictionary->bytes.size());
    ExpectCode([&] { OpenInvertedIndex<Bytes>(source, {}, nullptr); },
               milvus::DataFormatBroken);
}
TEST(ComposedBackendOptions, RejectsUnknownDictionarySelection) {
    BuildSpec spec{ReadPolicy::Pinned, 0};
    ExpectCode(
        [&] {
            InvertedIndexBuilder<Bytes> builder(
                spec,
                {{"avocet_backend", "example-composed"},
                 {"dictionary_format", "unknown"}});
        },
        milvus::InvalidParameter);
}
}  // namespace
