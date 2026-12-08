// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "storage/LoadScheduling.h"

#include "index/test_utils/AvocetTestBackends.h"
#include <gtest/gtest.h>
#include <arrow/filesystem/localfs.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <cstring>
#include <fstream>
#include <future>
#include <functional>
#include <mutex>
#include <memory_resource>
#include <numeric>
#include <optional>
#include "cachinglayer/Manager.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"
#include "folly/executors/ManualExecutor.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "filemanager/impl/MemoryOutputStream.h"
#include "storage/PackedIndexFile.h"
#include "storage/AsyncLoadExecutor.h"
#include "storage/LocalFileIOPool.h"
#include "storage/Crc32cUtil.h"
#include "storage/IndexEntryDirectStreamWriter.h"
#include "storage/IndexEntryEncryptedLocalWriter.h"
#include "storage/artifact/LocalDirectory.h"
#include "index/Families.h"
#include "index/IndexLoadInput.h"
#include "index/Meta.h"
#include "index/PackedIndexLoad.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/INgramReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/ITextMatchReader.h"
#include "index/test_utils/IndexCacheTestUtils.h"
#include "indexbuilder/BuildSession.h"
#include "indexbuilder/IndexBuildCapiAdapter.h"
#include "storage/InsertData.h"
#include "storage/PayloadReader.h"
#include "storage/Util.h"

namespace milvus::storage::test {
namespace {
class Cipher final : public plugin::IEncryptor, public plugin::IDecryptor {
 public:
    bool wrong_size = false;
    bool fail = false;
    std::function<void()> on_decrypt;
    std::string
    Encrypt(const std::string& s) const override {
        return Encrypt(s.data(), s.size());
    }
    std::string
    Encrypt(std::string_view s) const override {
        return Encrypt(s.data(), s.size());
    }
    std::string
    Encrypt(const void* p, size_t n) const override {
        std::string out("TEST");
        const auto* bytes = static_cast<const char*>(p);
        for (size_t i = 0; i < n; ++i) out.push_back(bytes[i] ^ 0x5a);
        return out;
    }
    std::string
    Decrypt(const std::string& s) const override {
        return Decrypt(s.data(), s.size());
    }
    std::string
    Decrypt(std::string_view s) const override {
        return Decrypt(s.data(), s.size());
    }
    std::string
    Decrypt(const void* p, size_t n) const override {
        if (on_decrypt)
            on_decrypt();
        if (fail)
            ThrowInfo(FileReadFailed, "injected decrypt failure");
        if (n < 4 || std::memcmp(p, "TEST", 4))
            ThrowInfo(DataFormatBroken, "bad cipher prefix");
        const auto* bytes = static_cast<const char*>(p);
        std::string out;
        out.reserve(n - 4);
        for (size_t i = 4; i < n; ++i) out.push_back(bytes[i] ^ 0x5a);
        if (wrong_size)
            out.push_back('x');
        return out;
    }
    std::string
    GetKey() const override {
        return "key";
    }
};
class Plugin final : public plugin::ICipherPlugin {
 public:
    std::string
    getPluginName() const override {
        return "CipherPlugin";
    }
    std::shared_ptr<Cipher> cipher = std::make_shared<Cipher>();
    bool null_decryptor = false;
    void
    Update(int64_t, int64_t, const std::string&) override {
    }
    std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>
    GetEncryptor(int64_t, int64_t) const override {
        return {cipher, "edek"};
    }
    std::shared_ptr<plugin::IDecryptor>
    GetDecryptor(int64_t ez,
                 int64_t collection,
                 const std::string& edek) const override {
        EXPECT_EQ(ez, 11);
        EXPECT_EQ(collection, 22);
        EXPECT_EQ(edek, "edek");
        return null_decryptor ? nullptr : cipher;
    }

    std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>
    GetEncryptorForKeyset(int64_t ez,
                          int64_t collection,
                          const std::string&) override {
        return GetEncryptor(ez, collection);
    }

    std::shared_ptr<plugin::IDecryptor>
    GetDecryptorForKeyset(int64_t ez,
                          int64_t collection,
                          const std::string&,
                          const std::string& edek) const override {
        return GetDecryptor(ez, collection, edek);
    }
};
class Input final : public MemoryInputStream {
 public:
    explicit Input(std::string data)
        : Input(std::vector<uint8_t>(data.begin(), data.end())) {
    }
    explicit Input(std::vector<uint8_t> data)
        : MemoryInputStream(data.data(), data.size()), bytes(std::move(data)) {
    }
    std::vector<uint8_t> bytes;
    std::mutex mutex;
    std::vector<std::pair<size_t, size_t>> reads;
    size_t limit = SIZE_MAX;
    bool fail = false;
    bool async_only = false;
    bool overreport = false;
    bool defer_reads = false;
    std::atomic<size_t> async_calls{0};
    struct Pending {
        void* output;
        size_t offset, size;
        folly::Promise<size_t> completion;
    };
    std::optional<Pending> pending;
    std::optional<std::pair<size_t, size_t>> fail_range;
    std::function<void(size_t, size_t)> on_read;
    size_t
    ReadAt(void* p, size_t offset, size_t n) override {
        if (async_only)
            ThrowInfo(UnexpectedError, "sync read on asynchronous entry path");
        return CompleteRead(p, offset, n);
    }
    folly::SemiFuture<size_t>
    ReadAtAsync(void* p, size_t offset, size_t n) override {
        ++async_calls;
        if (defer_reads) {
            if (pending)
                ThrowInfo(UnexpectedError, "overlapping deferred test reads");
            pending.emplace(Pending{p, offset, n, {}});
            return pending->completion.getSemiFuture();
        }
        return folly::makeSemiFutureWith(
            [=, this] { return CompleteRead(p, offset, n); });
    }
    void
    CompletePending() {
        auto read = std::move(*pending);
        pending.reset();
        read.completion.setWith(
            [&] { return CompleteRead(read.output, read.offset, read.size); });
    }
    size_t
    CompleteRead(void* p, size_t offset, size_t n) {
        std::lock_guard lock(mutex);
        reads.emplace_back(offset, n);
        if (on_read)
            on_read(offset, n);
        if (fail || (fail_range && offset < fail_range->second &&
                     offset + n > fail_range->first))
            ThrowInfo(FileReadFailed, "injected input failure");
        if (overreport)
            return n + 1;
        return MemoryInputStream::ReadAt(p, offset, std::min(n, limit));
    }
};
template <typename F>
void
ExpectCode(F&& f, ErrorCode code) {
    try {
        f();
        FAIL() << "expected " << code;
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), code);
    }
}
class PackedIndexFileTest : public testing::TestWithParam<bool> {
 protected:
    static void
    SetUpTestSuite() {
        constexpr int64_t cap = 128 * 1024 * 1024;
        cachinglayer::Manager::ConfigureTieredStorage(
            {},
            {cap, cap, cap, cap, cap, cap},
            false,
            true,
            {0, false, 1000},
            std::chrono::milliseconds(0));
    }
    std::shared_ptr<Plugin> plugin = std::make_shared<Plugin>();
    std::string payload = std::string(32 * 4096 + 77, 'x');
    std::shared_ptr<Input>
    Write() {
        for (size_t i = 0; i < payload.size(); ++i)
            payload[i] = static_cast<char>(i % 251);
        return WriteEntries([&](IndexEntryWriter& writer) {
            writer.WriteEntry("data", payload.data(), payload.size());
            writer.WriteEntry("empty", "", 0);
            writer.PutMeta("inverted_engine", "avocet");
        });
    }
    std::shared_ptr<Input>
    WriteEntries(const std::function<void(IndexEntryWriter&)>& write) {
        if (!GetParam()) {
            auto output = std::make_shared<MemoryOutputStream>();
            IndexEntryDirectStreamWriter writer(output);
            write(writer);
            writer.Finish();
            const auto data = output->GetData();
            return std::make_shared<Input>(std::string(
                reinterpret_cast<const char*>(data.data()), data.size()));
        }
        auto directory = LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "packed-input-XXXXXX",
            "packed input test");
        auto fs = std::make_shared<arrow::fs::LocalFileSystem>();
        const auto path = directory->Path() + "/index.v3";
        IndexEntryEncryptedLocalWriter writer(
            path, fs, plugin, 11, 22, directory->Path() + "/stage", 4096);
        write(writer);
        writer.Finish();
        std::ifstream file(path, std::ios::binary);
        return std::make_shared<Input>(
            std::string(std::istreambuf_iterator<char>(file),
                        std::istreambuf_iterator<char>()));
    }
    // Preserve the writer's extents while replacing only metadata plaintext and CRC.
    std::shared_ptr<Input>
    WriteRawMetadata(std::string raw) {
        auto input = WriteEntries([&](IndexEntryWriter& writer) {
            writer.PutMeta("padding", std::string(raw.size(), ' '));
        });
        const auto [directory, encryption] =
            ReadIndexEntryDirectory(input, input->Size(), {});
        const auto& entry = directory.At(MILVUS_V3_META_ENTRY_NAME);
        raw.resize(entry.plaintext_size, ' ');
        if (const auto* plain = std::get_if<PlainEntrySource>(&entry.source)) {
            std::copy(raw.begin(),
                      raw.end(),
                      input->bytes.begin() + plain->remote_offset);
        } else {
            for (const auto& slice :
                 std::get<EncryptedEntrySource>(entry.source).slices) {
                const auto encrypted = plugin->cipher->Encrypt(
                    raw.data() + slice.plaintext_offset, slice.plaintext_bytes);
                AssertInfo(encrypted.size() == slice.remote_bytes,
                           "test cipher changed its extent");
                std::copy(encrypted.begin(),
                          encrypted.end(),
                          input->bytes.begin() + slice.remote_offset);
            }
        }
        const auto size = IndexEntryDirectorySize(
            std::span(input->bytes).last(MILVUS_V3_FOOTER_SIZE), input->Size());
        const auto offset = input->Size() - MILVUS_V3_FOOTER_SIZE - size;
        auto json = nlohmann::json::parse(input->bytes.begin() + offset,
                                          input->bytes.begin() + offset + size);
        for (auto& value : json.at("entries"))
            if (value.at("name") == MILVUS_V3_META_ENTRY_NAME)
                value["crc32"] =
                    Crc32cToHex(Crc32cValue(raw.data(), raw.size()));
        const auto encoded = json.dump();
        AssertInfo(encoded.size() == size, "test directory changed its extent");
        std::copy(
            encoded.begin(), encoded.end(), input->bytes.begin() + offset);
        return input;
    }
    std::shared_ptr<PackedIndexFile>
    Open(const std::shared_ptr<Input>& input,
         folly::CancellationToken token = {}) {
        return PackedIndexFile::Open(input, 22, plugin, token);
    }
    // Force a directory supplement and multiple encrypted metadata slices.
    std::shared_ptr<Input>
    WriteMetadataSpanningReads() {
        return WriteEntries([](IndexEntryWriter& writer) {
            writer.PutMeta("padding", std::string(9000, 'm'));
            for (size_t i = 0; i < 128; ++i)
                writer.WriteEntry(
                    std::string(1024, 'n') + std::to_string(i), "", 0);
        });
    }
};

TEST_P(PackedIndexFileTest, NativeIndexQueriesThroughEntryDecryption) {
    LocalFileIOPool::GetInstance().Configure(1);
    auto reset_io =
        folly::makeGuard([] { LocalFileIOPool::GetInstance().Configure(0); });
    using namespace milvus::index;
    // Exceed native cache read-ahead so a point query can demonstrate lazy I/O.
    constexpr size_t rows = 400000;
    std::vector<int64_t> values(rows);
    std::iota(values.begin(), values.end(), 0);
    auto valid = std::make_unique<bool[]>(rows);
    std::fill_n(valid.get(), rows, true);
    valid[1] = 0;
    for (const auto mode : milvus::index::test::AvocetTestBackendIds()) {
        for (const bool mmap : {false, true}) {
            SCOPED_TRACE(std::string(mode) + (mmap ? "/mmap" : "/heap"));
            Config params{{FIELD_ID, 1},
                          {"field_type", static_cast<int>(DataType::INT64)},
                          {"value_type", static_cast<int>(DataType::INT64)},
                          {"nested", false},
                          {SCALAR_INDEX_ENGINE_VERSION, 6},
                          {AVOCET_BUILD_MODE, mode},
                          {INDEX_NUM_ROWS_KEY, rows}};
            auto builder =
                BuilderRegistry<ScalarBuildInput<int64_t>>::Instance().Create(
                    families::kInverted, params);
            ASSERT_NE(builder, nullptr);
            const ScalarBuildBatch<int64_t> batch{
                values, ValidityView::FromExpanded(valid.get())};
            auto artifact = std::move(*builder).Build({{&batch, 1}});
            auto input = WriteEntries(
                [&](IndexEntryWriter& writer) { artifact->Serialize(writer); });
            ASSERT_GT(input->bytes.size(), 1024 * 1024);
            artifact.reset();
            auto file = Open(input);
            input->reads.clear();
            LoadOptions options;
            params.erase(AVOCET_BUILD_MODE);
            options.params = params;
            options.enable_mmap = mmap;
            auto owner = LoaderRegistry::Instance()
                             .Lookup(families::kInverted)
                             .Load({OpenedIndexSource{PackedIndexSource{file}},
                                    options,
                                    index::test::TestIndexCacheConfig()});
            auto reader = owner->CreateReader(nullptr);
            input->async_only = true;
            folly::CancellationSource cancel;
            OpContext operation(cancel.getToken());
            auto cancelled_reader = owner->CreateReader(&operation);
            file.reset();
            owner.reset();
            const auto& predicates =
                dynamic_cast<const IScalarPredicateReader<int64_t>&>(*reader);
            const int64_t key = 77777;
            if (GetParam() &&
                std::string_view(mode) == AVOCET_TEST_BACKEND_ID) {
                input->fail = true;
                ExpectCode([&] { predicates.In(1, &key); }, FileReadFailed);
                input->fail = false;
                plugin->cipher->fail = true;
                ExpectCode([&] { predicates.In(1, &key); }, FileReadFailed);
                plugin->cipher->fail = false;
                plugin->cipher->wrong_size = true;
                ExpectCode([&] { predicates.In(1, &key); }, DataFormatBroken);
                plugin->cipher->wrong_size = false;
                plugin->cipher->on_decrypt = [&] {
                    cancel.requestCancellation();
                };
                ExpectCode(
                    [&] {
                        dynamic_cast<const IScalarPredicateReader<int64_t>&>(
                            *cancelled_reader)
                            .In(1, &key);
                    },
                    FollyCancel);
                plugin->cipher->on_decrypt = {};
            }
            cancelled_reader.reset();
            const auto hits = predicates.In(1, &key);
            EXPECT_EQ(hits.size(), rows);
            EXPECT_EQ(hits.count(), 1);
            EXPECT_TRUE(hits[key]);
            EXPECT_EQ(
                dynamic_cast<const INullReader&>(*reader).IsNull().count(), 1);
            size_t read_bytes = 0;
            for (const auto& [offset, bytes] : input->reads) {
                read_bytes += bytes;
                if (GetParam())
                    EXPECT_LE(bytes, 4100);
            }
            EXPECT_GT(read_bytes, 0);
            if (std::string_view(mode) == AVOCET_TEST_BACKEND_ID)
                EXPECT_LT(read_bytes, input->bytes.size());
            EXPECT_GT(input->async_calls.load(), 0);
            std::weak_ptr<Input> lifetime = input;
            input.reset();
            EXPECT_FALSE(lifetime.expired());
            const int64_t next = 88888;
            EXPECT_TRUE(predicates.In(1, &next)[next]);
            reader.reset();
            EXPECT_TRUE(lifetime.expired());
        }
    }
}

TEST_P(PackedIndexFileTest, StringFamiliesQueryThroughEntryDecryption) {
    LocalFileIOPool::GetInstance().Configure(1);
    auto reset_io =
        folly::makeGuard([] { LocalFileIOPool::GetInstance().Configure(0); });
    using namespace milvus::index;
    // Distinct terms and repeated positions span multiple encrypted slices.
    constexpr size_t rows = 4096, hit = 2222, reversed = 3333;
    std::vector<std::string> text;
    text.reserve(rows);
    for (size_t row = 0; row < rows; ++row) {
        text.push_back("token" + std::to_string(row) +
                       (row == hit || row == 1 ? " quick fox"
                        : row == reversed      ? " fox quick"
                                               : " quick brown fox"));
    }
    auto valid = std::make_unique<bool[]>(rows);
    std::fill_n(valid.get(), rows, true);
    valid[1] = false;
    const std::vector<std::string_view> values(text.begin(), text.end());
    for (const auto* family : {families::kText, families::kNgram}) {
        for (const auto* mode : milvus::index::test::AvocetTestBackendIds()) {
            for (const bool mmap : {false, true}) {
                SCOPED_TRACE(std::string(family) + "/" + mode +
                             (mmap ? "/mmap" : "/heap"));
                Config params{{FIELD_ID, 101},
                              {"field_type", DataType::VARCHAR},
                              {"value_type", DataType::VARCHAR},
                              {"nested", false},
                              {SCALAR_INDEX_ENGINE_VERSION, 6},
                              {AVOCET_BUILD_MODE, mode},
                              {INDEX_NUM_ROWS_KEY, rows}};
                if (family == families::kText)
                    params["analyzer_params"] = R"({"tokenizer":"standard"})";
                if (family == families::kNgram) {
                    params[MIN_GRAM] = 2;
                    params[MAX_GRAM] = 3;
                }
                auto builder =
                    BuilderRegistry<
                        ScalarBuildInput<std::string_view>>::Instance()
                        .Create(family, params);
                ASSERT_NE(builder, nullptr);
                const ScalarBuildBatch<std::string_view> batch{
                    values, ValidityView::FromExpanded(valid.get())};
                auto artifact = std::move(*builder).Build({{&batch, 1}});
                auto input = WriteEntries([&](IndexEntryWriter& writer) {
                    artifact->Serialize(writer);
                });
                artifact.reset();
                auto file = Open(input);
                std::pair<size_t, size_t> positions_range;
                if (family == families::kText) {
                    ASSERT_TRUE(file->Directory().HasEntry(AVOCET_POSITIONS));
                    const auto& entry = file->Directory().At(AVOCET_POSITIONS);
                    EXPECT_GT(entry.plaintext_size, 4096);
                    if (const auto* plain =
                            std::get_if<PlainEntrySource>(&entry.source)) {
                        positions_range = {
                            plain->remote_offset,
                            plain->remote_offset + entry.plaintext_size};
                    } else {
                        const auto& slices =
                            std::get<EncryptedEntrySource>(entry.source).slices;
                        ASSERT_GT(slices.size(), 1);
                        positions_range = {slices.front().remote_offset,
                                           slices.back().remote_offset +
                                               slices.back().remote_bytes};
                    }
                }
                params.erase(AVOCET_BUILD_MODE);
                LoadOptions options;
                options.params = params;
                options.enable_mmap = mmap;
                auto owner = LoaderRegistry::Instance().Lookup(family).Load(
                    {OpenedIndexSource{PackedIndexSource{file}},
                     options,
                     index::test::TestIndexCacheConfig()});
                auto reader = owner->CreateReader(nullptr);
                input->async_only = true;
                folly::CancellationSource cancel;
                OpContext operation(cancel.getToken());
                auto cancelled = owner->CreateReader(&operation);
                file.reset();
                owner.reset();
                const auto query = [&](const IIndexReaderBase& current) {
                    if (family == families::kText)
                        return dynamic_cast<const ITextMatchReader&>(current)
                            .PhraseMatchQuery("quick fox", 0);
                    const auto& ngram =
                        dynamic_cast<const INgramReader&>(current);
                    TargetBitmap candidates(rows, true);
                    EXPECT_TRUE(
                        ngram.CanHandle("quick fox", PatternOp::InnerMatch));
                    ngram.Candidates(
                        "quick fox", PatternOp::InnerMatch, candidates);
                    EXPECT_TRUE(candidates[hit]);
                    EXPECT_FALSE(candidates[1]);
                    // The consumer still refines ngram candidates against raw values.
                    for (size_t row = 0; row < rows; ++row)
                        if (!valid[row] ||
                            text[row].find("quick fox") == std::string::npos)
                            candidates[row] = false;
                    return candidates;
                };
                if (GetParam() &&
                    std::string_view(mode) == AVOCET_TEST_BACKEND_ID) {
                    input->fail = true;
                    ExpectCode([&] { query(*reader); }, FileReadFailed);
                    input->fail = false;
                    plugin->cipher->fail = true;
                    ExpectCode([&] { query(*reader); }, FileReadFailed);
                    plugin->cipher->fail = false;
                    plugin->cipher->wrong_size = true;
                    ExpectCode([&] { query(*reader); }, DataFormatBroken);
                    plugin->cipher->wrong_size = false;
                    plugin->cipher->on_decrypt = [&] {
                        cancel.requestCancellation();
                    };
                    ExpectCode([&] { query(*cancelled); }, FollyCancel);
                    plugin->cipher->on_decrypt = {};
                }
                if (family == families::kText &&
                    std::string_view(mode) == AVOCET_TEST_BACKEND_ID) {
                    SCOPED_TRACE("positions entry failure");
                    input->fail_range = positions_range;
                    ExpectCode([&] { query(*reader); }, FileReadFailed);
                    input->fail_range.reset();
                }
                cancelled.reset();
                input->reads.clear();
                const auto hits = query(*reader);
                ASSERT_EQ(hits.size(), rows);
                EXPECT_EQ(hits.count(), 1);
                EXPECT_TRUE(hits[hit]);
                const auto& nulls = dynamic_cast<const INullReader&>(*reader);
                const auto null_mask = nulls.IsNull();
                EXPECT_EQ(null_mask.count(), 1);
                EXPECT_TRUE(null_mask[1]);
                EXPECT_EQ(nulls.IsNotNull().count(), rows - 1);
                if (family == families::kText) {
                    const auto& match =
                        dynamic_cast<const ITextMatchReader&>(*reader);
                    const auto all = match.MatchQuery("quick fox", 2);
                    EXPECT_EQ(all.count(), rows - 1);
                    EXPECT_FALSE(all[1]);
                    const auto reverse_hits =
                        match.PhraseMatchQuery("fox quick", 0);
                    EXPECT_EQ(reverse_hits.count(), 1);
                    EXPECT_TRUE(reverse_hits[reversed]);
                    const auto slop = match.PhraseMatchQuery("quick fox", 1);
                    EXPECT_EQ(slop.count(), rows - 2);
                    EXPECT_FALSE(slop[1]);
                    EXPECT_FALSE(slop[reversed]);
                    const auto fuzzy = match.FuzzyMatchQuery("quik", 1);
                    EXPECT_EQ(fuzzy.count(), rows - 1);
                    EXPECT_FALSE(fuzzy[1]);
                }
                if (GetParam())
                    for (const auto& [offset, bytes] : input->reads)
                        EXPECT_LE(bytes, 4096 + 4);
                EXPECT_GT(input->async_calls.load(), 0);
                std::weak_ptr<Input> lifetime = input;
                input.reset();
                EXPECT_FALSE(lifetime.expired());
                EXPECT_TRUE(query(*reader)[hit]);
                reader.reset();
                EXPECT_TRUE(lifetime.expired());
            }
        }
    }
}

TEST_P(PackedIndexFileTest, PublishedNativeIndexesBoundEncryptedSlices) {
    using namespace milvus::index;
    auto& plugins = PluginLoader::GetInstance();
    auto previous = plugins.getCipherPlugin();
    plugins.registerPluginForTest(plugin);
    auto restore = folly::makeGuard([&] {
        if (previous)
            plugins.registerPluginForTest(previous);
        else
            plugins.unregisterPluginForTest("CipherPlugin");
    });
    auto directory = LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "native-encrypted-publish-XXXXXX",
        "native encrypted publication");
    constexpr size_t rows = 250000;
    std::vector<int64_t> values(rows);
    std::iota(values.begin(), values.end(), 0);
    for (const auto version : {5, 6}) {
        for (const auto mode : milvus::index::test::AvocetTestBackendIds()) {
            if (version == 5 && std::string_view(mode) == "resident")
                continue;
            SCOPED_TRACE(std::to_string(version) + "/" + mode);
            proto::indexcgo::BuildIndexInfo info;
            info.set_collectionid(22);
            info.set_partitionid(2);
            info.set_segmentid(3);
            info.set_buildid(1000);
            info.set_index_version(1);
            info.set_num_rows(rows);
            info.set_current_scalar_index_version(version);
            auto* schema = info.mutable_field_schema();
            schema->set_fieldid(101);
            schema->set_name("values");
            schema->set_data_type(proto::schema::DataType::Int64);
            auto* type = info.add_index_params();
            type->set_key(INDEX_TYPE);
            type->set_value(INVERTED_INDEX_TYPE);
            if (version == 6) {
                auto* build_mode = info.add_index_params();
                build_mode->set_key(AVOCET_BUILD_MODE);
                build_mode->set_value(mode);
            }
            info.mutable_storage_config()->set_storage_type("local");
            info.mutable_storage_config()->set_root_path(directory->Path());
            const auto source = directory->Path() + "/insert/1";
            info.add_insert_files(source);
            if (GetParam()) {
                auto* cipher = info.mutable_storage_plugin_context();
                cipher->set_encryption_zone_id(11);
                cipher->set_collection_id(22);
                cipher->set_encryption_key("test-key");
            }
            auto prepared = indexbuilder::AdaptBuildIndexInfo(
                info, indexbuilder::BuildPurpose::ScalarIndex);
            prepared.request.staging_parent = directory->Path();
            auto data = CreateFieldData(DataType::INT64, DataType::NONE, false);
            data->FillFieldData(values.data(), values.size());
            auto payload_reader = std::make_shared<PayloadReader>(data);
            InsertData insert(payload_reader);
            insert.SetFieldDataMeta(
                prepared.file_manager_context.fieldDataMeta);
            insert.SetTimestamps(0, 100);
            auto bytes = insert.Serialize(StorageType::Remote);
            prepared.file_manager_context.chunkManagerPtr->Write(
                source, bytes.data(), bytes.size());
            indexbuilder::BuildSession session(prepared.request,
                                               prepared.file_manager_context);
            session.BuildFromSource();
            const auto stats = session.Publish();
            ASSERT_EQ(stats.Files().size(), 1);
            std::ifstream published(stats.Files().front().file_name,
                                    std::ios::binary);
            ASSERT_TRUE(published.good());
            auto input = std::make_shared<Input>(
                std::string(std::istreambuf_iterator<char>(published),
                            std::istreambuf_iterator<char>()));
            ASSERT_GE(input->bytes.size(), 32);
            uint32_t directory_size;
            std::memcpy(&directory_size,
                        input->bytes.data() + input->bytes.size() - 4,
                        4);
            ASSERT_LE(directory_size, input->bytes.size() - 32);
            const auto* begin =
                input->bytes.data() + input->bytes.size() - 32 - directory_size;
            const auto metadata =
                nlohmann::json::parse(begin, begin + directory_size);
            if (GetParam()) {
                EXPECT_EQ(metadata.at("slice_size"),
                          version == 6 ? 1024 * 1024 : 16 * 1024 * 1024);
            } else {
                EXPECT_FALSE(metadata.contains("slice_size"));
            }
            auto packed_source = folly::coro::blockingWait(
                OpenPackedIndexStream(input,
                                      22,
                                      version,
                                      false,
                                      proto::common::LoadPriority::HIGH));
            input->reads.clear();
            LoadOptions options;
            options.params = prepared.request.params;
            auto reader =
                LoaderRegistry::Instance()
                    .Lookup(families::kInverted)
                    .Load({OpenedIndexSource{std::move(packed_source)},
                           options,
                           index::test::TestIndexCacheConfig()})
                    ->CreateReader(nullptr);
            const int64_t key = 222222;
            const auto hits =
                dynamic_cast<const IScalarPredicateReader<int64_t>&>(*reader)
                    .In(1, &key);
            EXPECT_EQ(hits.count(), 1);
            EXPECT_TRUE(hits[key]);
            if (GetParam() && version == 6) {
                ASSERT_FALSE(input->reads.empty());
                for (const auto& [offset, count] : input->reads)
                    EXPECT_LE(count, 1024 * 1024 + 4);
            }
        }
    }
}
// Probe only reservations; no heap allocation or source I/O is involved.
bool
ReserveBytes(int64_t bytes) {
    auto& manager = cachinglayer::Manager::GetInstance();
    const bool ok = manager.ReserveLoadingResourceWithTimeout(
        {bytes, 0}, std::chrono::milliseconds(0));
    if (ok)
        manager.ReleaseLoadingResource({bytes, 0});
    return ok;
}
int64_t
FreeBytes() {
    int64_t lo = 0, hi = INT64_MAX;
    while (lo < hi) {
        const auto mid = lo + (hi - lo) / 2 + 1;
        if (ReserveBytes(mid))
            lo = mid;
        else
            hi = mid - 1;
    }
    return lo;
}
TEST_P(PackedIndexFileTest, AsyncOpenPreservesRangesAndFailures) {
    auto input = WriteMetadataSpanningReads();
    auto file = Open(input);
    const auto metadata = file->IndexMeta();
    const auto ranges = input->reads;
    ASSERT_GE(ranges.size(), 4);
    const auto& entry = file->Directory().At(MILVUS_V3_META_ENTRY_NAME);
    const auto start =
        GetParam() ? std::get<EncryptedEntrySource>(entry.source)
                             .slices.front()
                             .remote_offset +
                         4
                   : std::get<PlainEntrySource>(entry.source).remote_offset;
    file.reset();
    const auto free = FreeBytes();
    input->async_only = true;
    const auto open = [&](folly::CancellationToken token = {}) {
        return folly::coro::blockingWait(folly::coro::co_withExecutor(
            ResolveLoadExecutor({}, proto::common::LoadPriority::HIGH),
            PackedIndexFile::OpenAsync(input, 22, plugin, token)));
    };
    input->reads.clear();
    EXPECT_EQ(open()->IndexMeta(), metadata);
    EXPECT_EQ(input->reads, ranges);
    EXPECT_EQ(input->async_calls.load(), ranges.size());
    EXPECT_EQ(FreeBytes(), free);
    input->fail = true;
    ExpectCode([&] { open(); }, FileReadFailed);
    input->fail = false;
    input->overreport = true;
    ExpectCode([&] { open(); }, FileReadFailed);
    input->overreport = false;
    input->limit = 0;
    ExpectCode([&] { open(); }, FileReadFailed);
    input->limit = SIZE_MAX;
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    auto before = input->async_calls.load();
    ExpectCode([&] { open(cancel.getToken()); }, FollyCancel);
    EXPECT_EQ(input->async_calls.load(), before);
    input->bytes[start] ^= 1;
    ExpectCode([&] { open(); }, DataFormatBroken);
    input->bytes[start] ^= 1;
    EXPECT_EQ(FreeBytes(), free);
    auto& manager = cachinglayer::Manager::GetInstance();
    ASSERT_TRUE(manager.ReserveLoadingResourceWithTimeout(
        {free, 0}, std::chrono::milliseconds(0)));
    {
        auto refund = folly::makeGuard([&] {
            manager.ReleaseLoadingResource({free, 0});
        });
        before = input->async_calls.load();
        ExpectCode([&] { open(); }, InsufficientResource);
        // The stack-backed magic read succeeds; directory allocation is denied before I/O.
        EXPECT_EQ(input->async_calls.load(), before + 1);
        EXPECT_EQ(FreeBytes(), 0);
    }
    EXPECT_EQ(open()->IndexMeta(), metadata);
    EXPECT_EQ(FreeBytes(), free);
}

TEST_P(PackedIndexFileTest, AsyncOpenDrainsEveryStageBeforeCancellation) {
    auto input = WriteMetadataSpanningReads();
    const auto metadata = Open(input)->IndexMeta();
    const auto ranges = input->reads;
    ASSERT_GE(ranges.size(), 4);
    const auto free = FreeBytes();
    input->async_only = true;
    // Modes: normal completion, explicit token, inherited coroutine token.
    for (const int mode : {0, 1, 2}) {
        for (const bool fail : {false, true}) {
            for (size_t stage = 0; stage < ranges.size(); ++stage) {
                SCOPED_TRACE(::testing::Message()
                             << mode << "/" << fail << "/" << stage);
                input->defer_reads = true;
                input->fail = false;
                folly::CancellationSource cancel;
                folly::ManualExecutor executor;
                auto task = PackedIndexFile::OpenAsync(
                    input,
                    22,
                    plugin,
                    mode == 1 ? cancel.getToken() : folly::CancellationToken{});
                auto result = folly::coro::co_withCancellation(
                                  mode == 2 ? cancel.getToken()
                                            : folly::CancellationToken{},
                                  std::move(task))
                                  .semi()
                                  .via(&executor);
                executor.drain();
                for (size_t i = 0; i < stage; ++i) {
                    ASSERT_TRUE(input->pending);
                    input->CompletePending();
                    executor.drain();
                }
                ASSERT_TRUE(input->pending);
                EXPECT_EQ(input->pending->offset, ranges[stage].first);
                EXPECT_EQ(input->pending->size, ranges[stage].second);
                const auto during = FreeBytes();
                if (stage != 0)
                    EXPECT_LT(during, free);
                bool other_work = false;
                executor.add([&] { other_work = true; });
                executor.drain();
                EXPECT_TRUE(other_work);
                EXPECT_FALSE(result.isReady());
                if (mode != 0)
                    cancel.requestCancellation();
                executor.drain();
                EXPECT_FALSE(result.isReady());
                EXPECT_EQ(FreeBytes(), during);
                const auto issued = input->async_calls.load();
                input->fail = fail;
                input->CompletePending();
                executor.drain();
                if (mode != 0 || fail) {
                    EXPECT_EQ(input->async_calls.load(), issued);
                    EXPECT_FALSE(input->pending);
                } else {
                    while (input->pending) {
                        input->CompletePending();
                        executor.drain();
                    }
                }
                ASSERT_TRUE(result.isReady());
                if (mode != 0 || fail)
                    ExpectCode([&] { std::move(result).get(); },
                               fail ? FileReadFailed : FollyCancel);
                else
                    EXPECT_EQ(std::move(result).get()->IndexMeta(), metadata);
                EXPECT_EQ(FreeBytes(), free);
                input->fail = false;
                input->defer_reads = false;
                auto reopened =
                    folly::coro::blockingWait(folly::coro::co_withExecutor(
                        ResolveLoadExecutor({},
                                            proto::common::LoadPriority::HIGH),
                        PackedIndexFile::OpenAsync(input, 22, plugin)));
                EXPECT_EQ(reopened->IndexMeta(), metadata);
                reopened.reset();
                EXPECT_EQ(FreeBytes(), free);
            }
        }
    }
}

TEST_P(PackedIndexFileTest, AsyncReadPreservesRangesAndFailures) {
    auto input = Write();
    auto file = Open(input);
    auto stream = file->OpenEntry("data");
    input->async_only = true;
    input->limit = 7;
    constexpr size_t offset = 4090;
    std::array<char, 200> output{};
    const auto read = [&](size_t begin, void* p, size_t n) {
        return folly::coro::blockingWait(stream->ReadAtAsync(p, begin, n));
    };
    size_t copied = 0;
    while (copied < output.size()) {
        const auto count = read(
            offset + copied, output.data() + copied, output.size() - copied);
        ASSERT_GT(count, 0);
        copied += count;
    }
    EXPECT_EQ(std::string(output.data(), output.size()),
              payload.substr(offset, output.size()));
    EXPECT_GT(input->async_calls.load(), 1);
    EXPECT_EQ(stream->Tell(), 0);
    const auto calls = input->async_calls.load();
    EXPECT_EQ(read(0, nullptr, 0), 0);
    EXPECT_EQ(read(SIZE_MAX, nullptr, 1), 0);
    EXPECT_EQ(folly::coro::blockingWait(
                  file->OpenEntry("empty")->ReadAtAsync(nullptr, 0, 1)),
              0);
    EXPECT_EQ(input->async_calls.load(), calls);
    input->limit = SIZE_MAX;
    input->fail = true;
    ExpectCode([&] { read(0, output.data(), output.size()); }, FileReadFailed);
    input->fail = false;
    input->overreport = true;
    ExpectCode([&] { read(0, output.data(), output.size()); }, FileReadFailed);
    input->overreport = false;
    input->limit = 0;
    if (GetParam())
        ExpectCode([&] { read(0, output.data(), output.size()); },
                   FileReadFailed);
    else
        EXPECT_EQ(read(0, output.data(), output.size()), 0);
    input->limit = SIZE_MAX;
    if (GetParam()) {
        plugin->null_decryptor = true;
        ExpectCode([&] { read(0, output.data(), output.size()); },
                   ConfigInvalid);
        plugin->null_decryptor = false;
        plugin->cipher->fail = true;
        ExpectCode([&] { read(0, output.data(), output.size()); },
                   FileReadFailed);
        plugin->cipher->fail = false;
        plugin->cipher->wrong_size = true;
        ExpectCode([&] { read(0, output.data(), output.size()); },
                   DataFormatBroken);
        plugin->cipher->wrong_size = false;
        const auto free = FreeBytes();
        auto& manager = cachinglayer::Manager::GetInstance();
        ASSERT_TRUE(manager.ReserveLoadingResourceWithTimeout(
            {free, 0}, std::chrono::milliseconds(0)));
        const auto before = input->async_calls.load();
        {
            auto refund = folly::makeGuard([&] {
                manager.ReleaseLoadingResource({free, 0});
            });
            ExpectCode([&] { read(0, output.data(), output.size()); },
                       InsufficientResource);
            EXPECT_EQ(input->async_calls.load(), before);
        }
        EXPECT_EQ(FreeBytes(), free);
    }
    EXPECT_EQ(read(offset, output.data(), output.size()), output.size());
    EXPECT_EQ(std::string(output.data(), output.size()),
              payload.substr(offset, output.size()));
}

TEST_P(PackedIndexFileTest, AsyncReadDrainsBeforeCancellation) {
    for (const bool cancel : {false, true}) {
        for (const bool fail : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << "cancel=" << cancel << " fail=" << fail);
            auto input = Write();
            auto file = Open(input);
            auto stream = file->OpenEntry("data");
            file.reset();
            input->async_only = true;
            input->defer_reads = true;
            const auto free = FreeBytes();
            // The fixture writes 4096 plaintext bytes plus a 4-byte cipher prefix.
            const int64_t scratch = GetParam() ? 4100 + 4096 + 1 : 0;
            std::array<char, 200> output{};
            folly::CancellationSource cancellation;
            folly::ManualExecutor executor;
            const auto run = [&]() -> folly::coro::Task<size_t> {
                const auto count = co_await folly::coro::co_withCancellation(
                    folly::CancellationToken{},
                    stream->ReadAtAsync(output.data(), 4090, output.size()));
                if (cancellation.isCancellationRequested())
                    ThrowInfo(FollyCancel,
                              "cancelled after draining entry read");
                co_return count;
            };
            auto result =
                folly::coro::co_withCancellation(cancellation.getToken(), run())
                    .semi()
                    .via(&executor);
            executor.drain();
            bool other_work = false;
            executor.add([&] { other_work = true; });
            executor.drain();
            EXPECT_TRUE(other_work);
            ASSERT_TRUE(input->pending.has_value());
            EXPECT_FALSE(result.isReady());
            EXPECT_EQ(FreeBytes(), free - scratch);
            if (cancel) {
                cancellation.requestCancellation();
                executor.drain();
                EXPECT_FALSE(result.isReady());
                EXPECT_EQ(FreeBytes(), free - scratch);
            }
            input->fail = fail;
            input->CompletePending();
            executor.drain();
            // InputStream has no cancellation token; drain the issued range,
            // including every encrypted slice, before the caller checks cancel.
            while (input->pending) {
                EXPECT_EQ(FreeBytes(), free - scratch);
                input->CompletePending();
                executor.drain();
            }
            ASSERT_TRUE(result.isReady());
            if (fail || cancel) {
                ExpectCode([&] { std::move(result).get(); },
                           fail ? FileReadFailed : FollyCancel);
            } else {
                EXPECT_EQ(std::move(result).get(), output.size());
                EXPECT_EQ(std::string(output.data(), output.size()),
                          payload.substr(4090, output.size()));
            }
            EXPECT_EQ(FreeBytes(), free);
        }
    }
}

TEST_P(PackedIndexFileTest, DirectoryScratchIsAdmittedAndRefunded) {
    for (const bool expanded : {false, true}) {
        SCOPED_TRACE(expanded);
        auto input = WriteEntries([&](IndexEntryWriter& writer) {
            writer.WriteEntry("data", payload.data(), payload.size());
            if (expanded) {
                for (size_t i = 0; i < 128; ++i)
                    writer.WriteEntry(
                        std::string(1024, 'n') + std::to_string(i), "", 0);
            }
        });
        const auto size = input->Size();
        const auto tail = std::min(size, kIndexEntryTailReadBytes);
        const auto directory = IndexEntryDirectorySize(
            std::span(input->bytes).last(MILVUS_V3_FOOTER_SIZE), size);
        const auto full = directory + MILVUS_V3_FOOTER_SIZE;
        ASSERT_EQ(full > tail, expanded);
        const auto free = FreeBytes();
        size_t reads = 0;
        int64_t owners = 0;
        input->on_read = [&](size_t offset, size_t) {
            if (offset == size - tail || (expanded && offset == size - full)) {
                ++reads;
                const auto live = offset == size - tail ? tail : tail + full;
                if (reads == 1) {
                    owners = free - FreeBytes() - static_cast<int64_t>(live);
                    EXPECT_GE(owners,
                              static_cast<int64_t>(sizeof(PackedIndexFile)))
                        << "file owner must be admitted before directory IO";
                }
                EXPECT_EQ(FreeBytes(), free - live - owners);
            }
        };
        EXPECT_EQ(Open(input)->OpenEntry("data")->Size(), payload.size());
        EXPECT_EQ(reads, expanded ? 2 : 1);
        EXPECT_EQ(FreeBytes(), free);
        input->on_read = {};
        auto& manager = cachinglayer::Manager::GetInstance();
        // Deny parsing only after the last directory read has succeeded.
        for (const bool async : {false, true}) {
            SCOPED_TRACE(async);
            int64_t pressure = 0;
            auto refund = folly::makeGuard([&] {
                input->on_read = {};
                input->async_only = false;
                manager.ReleaseLoadingResource({pressure, 0});
            });
            input->reads.clear();
            input->async_only = async;
            input->on_read = [&](size_t offset, size_t) {
                if (offset == (expanded ? size - full : size - tail)) {
                    pressure = FreeBytes();
                    EXPECT_TRUE(manager.ReserveLoadingResourceWithTimeout(
                        {pressure, 0}, std::chrono::milliseconds(0)));
                }
            };
            ExpectCode(
                [&] {
                    if (async)
                        folly::coro::blockingWait(
                            PackedIndexFile::OpenAsync(input, 22, plugin));
                    else
                        Open(input);
                },
                InsufficientResource);
            EXPECT_GT(pressure, 0);
            EXPECT_EQ(input->reads.size(), expanded ? 3 : 2)
                << "denied directory parsing reached metadata payload I/O";
            EXPECT_EQ(FreeBytes(), free - pressure);
        }
        EXPECT_EQ(FreeBytes(), free);
        for (size_t stage = 0; stage < (expanded ? 2 : 1); ++stage) {
            const auto live = stage == 0 ? tail : tail + full;
            const auto offset = stage == 0 ? size - tail : size - full;
            const auto pressure =
                free - owners - static_cast<int64_t>(live) + 1;
            ASSERT_TRUE(manager.ReserveLoadingResourceWithTimeout(
                {pressure, 0}, std::chrono::milliseconds(0)));
            {
                auto refund = folly::makeGuard([&] {
                    manager.ReleaseLoadingResource({pressure, 0});
                });
                input->reads.clear();
                ExpectCode([&] { Open(input); }, InsufficientResource);
                EXPECT_TRUE(std::none_of(
                    input->reads.begin(),
                    input->reads.end(),
                    [&](const auto& read) { return read.first == offset; }));
                EXPECT_EQ(FreeBytes(), free - pressure);
            }
            EXPECT_EQ(FreeBytes(), free);
            input->fail_range = {{offset, offset + 1}};
            ExpectCode([&] { Open(input); }, FileReadFailed);
            input->fail_range.reset();
            EXPECT_EQ(FreeBytes(), free);
            folly::CancellationSource cancel;
            input->on_read = [&](size_t begin, size_t) {
                if (begin == offset)
                    cancel.requestCancellation();
            };
            ExpectCode([&] { Open(input, cancel.getToken()); }, FollyCancel);
            input->on_read = {};
            EXPECT_EQ(FreeBytes(), free);
        }
        {
            auto* previous = std::pmr::set_default_resource(
                std::pmr::null_memory_resource());
            auto restore = folly::makeGuard(
                [&] { std::pmr::set_default_resource(previous); });
            EXPECT_THROW(Open(input), std::bad_alloc);
            EXPECT_EQ(FreeBytes(), free);
        }
        EXPECT_EQ(Open(input)->OpenEntry("data")->Size(), payload.size());
        EXPECT_EQ(FreeBytes(), free);
    }
}

TEST_P(PackedIndexFileTest, DirectoryOwnersAreAdmittedBeforeScratchRelease) {
    auto input = WriteEntries([&](IndexEntryWriter& writer) {
        writer.WriteEntry("data", payload.data(), payload.size());
        for (size_t i = 0; i < 128; ++i)
            writer.WriteEntry(
                std::string(1024, 'n') + std::to_string(i), "", 0);
    });
    const auto [directory, encryption] =
        ReadIndexEntryDirectory(input, input->Size(), {});
    const auto& meta = directory.At(MILVUS_V3_META_ENTRY_NAME);
    const auto metadata_start =
        GetParam() ? std::get<EncryptedEntrySource>(meta.source)
                         .slices.front()
                         .remote_offset
                   : std::get<PlainEntrySource>(meta.source).remote_offset;
    size_t expected = directory.Entries().size() * sizeof(EntryMeta);
    for (const auto& entry : directory.Entries()) {
        expected += entry.name.size() + 1;
        if (const auto* source =
                std::get_if<EncryptedEntrySource>(&entry.source))
            expected += source->slices.size() * sizeof(EncryptedSliceSource);
    }
    if (encryption)
        expected += encryption->edek.size() + 1;
    const auto directory_size = IndexEntryDirectorySize(
        std::span(input->bytes).last(MILVUS_V3_FOOTER_SIZE), input->Size());
    const auto directory_start =
        input->Size() - MILVUS_V3_FOOTER_SIZE - directory_size;
    const std::string original_directory(
        reinterpret_cast<const char*>(input->bytes.data() + directory_start),
        directory_size);
    auto corrupt_json = nlohmann::json::parse(original_directory);
    corrupt_json["entries"].back()["crc32"] = "xxxxxxxx";
    const auto corrupt_directory = corrupt_json.dump();
    ASSERT_EQ(corrupt_directory.size(), directory_size);
    const auto free = FreeBytes();
    for (const bool async : {false, true}) {
        SCOPED_TRACE(async);
        class Scratch final : public std::pmr::memory_resource {
         public:
            size_t used = 0, peak = 0;
            std::function<void()> on_release;
            void*
            do_allocate(size_t bytes, size_t alignment) override {
                auto* p =
                    std::pmr::new_delete_resource()->allocate(bytes, alignment);
                used += bytes;
                peak = std::max(peak, used);
                return p;
            }
            void
            do_deallocate(void* p, size_t bytes, size_t alignment) override {
                if (on_release)
                    on_release();
                used -= bytes;
                std::pmr::new_delete_resource()->deallocate(
                    p, bytes, alignment);
            }
            bool
            do_is_equal(const std::pmr::memory_resource& other)
                const noexcept override {
                return this == &other;
            }
        } scratch;
        auto* previous = std::pmr::set_default_resource(&scratch);
        auto restore = folly::makeGuard([&] {
            input->on_read = {};
            input->async_only = false;
            std::pmr::set_default_resource(previous);
        });
        bool metadata_read = false;
        int64_t peak_owner = 0;
        input->async_only = async;
        input->on_read = [&](size_t offset, size_t) {
            if (offset == metadata_start)
                metadata_read = true;
        };
        scratch.on_release = [&] {
            if (!metadata_read)
                peak_owner = std::max(
                    peak_owner,
                    free - FreeBytes() - static_cast<int64_t>(scratch.used));
        };
        if (async)
            EXPECT_EQ(folly::coro::blockingWait(
                          PackedIndexFile::OpenAsync(input, 22, plugin))
                          ->Directory()
                          .Entries()
                          .size(),
                      directory.Entries().size());
        else
            EXPECT_EQ(Open(input)->Directory().Entries().size(),
                      directory.Entries().size());
        EXPECT_TRUE(metadata_read);
        EXPECT_GE(peak_owner, expected) << "directory storage was not admitted "
                                           "while its parser tree was alive";
        EXPECT_EQ(scratch.used, 0);
        EXPECT_EQ(FreeBytes(), free);

        // The original parse workspace fits, but its overlap with output does not.
        scratch.on_release = {};
        metadata_read = false;
        const auto allowance = static_cast<int64_t>(scratch.peak);
        auto& manager = cachinglayer::Manager::GetInstance();
        const auto pressure = free - allowance;
        ASSERT_GT(pressure, 0);
        ASSERT_TRUE(manager.ReserveLoadingResourceWithTimeout(
            {pressure, 0}, std::chrono::milliseconds(0)));
        {
            auto refund = folly::makeGuard([&] {
                manager.ReleaseLoadingResource({pressure, 0});
            });
            ExpectCode(
                [&] {
                    if (async)
                        folly::coro::blockingWait(
                            PackedIndexFile::OpenAsync(input, 22, plugin));
                    else
                        Open(input);
                },
                InsufficientResource);
            EXPECT_FALSE(metadata_read);
            EXPECT_EQ(scratch.used, 0);
            EXPECT_EQ(FreeBytes(), allowance);
        }
        EXPECT_EQ(FreeBytes(), free);

        folly::CancellationSource cancel;
        scratch.on_release = [&] {
            const auto owners =
                free - FreeBytes() - static_cast<int64_t>(scratch.used);
            if (owners >= static_cast<int64_t>(expected))
                cancel.requestCancellation();
        };
        ExpectCode(
            [&] {
                if (async)
                    folly::coro::blockingWait(PackedIndexFile::OpenAsync(
                        input, 22, plugin, cancel.getToken()));
                else
                    Open(input, cancel.getToken());
            },
            FollyCancel);
        scratch.on_release = {};
        EXPECT_TRUE(cancel.isCancellationRequested());
        EXPECT_FALSE(metadata_read);
        EXPECT_EQ(scratch.used, 0);
        EXPECT_EQ(FreeBytes(), free);

        std::copy(corrupt_directory.begin(),
                  corrupt_directory.end(),
                  input->bytes.begin() + directory_start);
        ExpectCode(
            [&] {
                if (async)
                    folly::coro::blockingWait(
                        PackedIndexFile::OpenAsync(input, 22, plugin));
                else
                    Open(input);
            },
            DataFormatBroken);
        EXPECT_FALSE(metadata_read);
        EXPECT_EQ(scratch.used, 0);
        EXPECT_EQ(FreeBytes(), free);
        std::copy(original_directory.begin(),
                  original_directory.end(),
                  input->bytes.begin() + directory_start);
    }
}

TEST(PackedIndexFileValidationTest,
     DirectoryStorageReservationCoversCopiedContainers) {
    for (const bool encrypted : {false, true}) {
        SCOPED_TRACE(encrypted);
        const std::string name(16, 'n');
        nlohmann::json json = {{"entries",
                                {{{"name", name},
                                  {"offset", 0},
                                  {"size", 32},
                                  {"crc32", "00000000"}}}}};
        if (encrypted) {
            json["__edek__"] = std::string(17, 'e');
            json["__ez_id__"] = "11";
            json["slice_size"] = 4096;
            json["entries"][0]["original_size"] = 32;
            json["entries"][0]["slices"] = {{{"offset", 0}, {"size", 36}}};
        }
        auto raw = json.dump();
        size_t calls = 0, reservation = 0;
        auto parse = [&](std::function<void(size_t)> reserve,
                         folly::CancellationToken token = {}) {
            return ParseIndexEntryDirectory(
                std::span(reinterpret_cast<const uint8_t*>(raw.data()),
                          raw.size()),
                raw.size() + MILVUS_V3_MAGIC_SIZE + MILVUS_V3_FOOTER_SIZE + 64,
                *std::pmr::get_default_resource(),
                token,
                std::move(reserve));
        };
        const auto result = parse([&](size_t bytes) {
            ++calls;
            reservation = bytes;
        });
        ASSERT_EQ(calls, 1);
        const auto& entries = result.first.Entries();
        size_t copied = entries.capacity() * sizeof(EntryMeta) +
                        entries[0].name.capacity() + 1;
        if (encrypted) {
            copied += std::get<EncryptedEntrySource>(entries[0].source)
                          .slices.capacity() *
                      sizeof(EncryptedSliceSource);
            copied += result.second->edek.capacity() + 1;
        }
        EXPECT_GE(reservation, copied);
        EXPECT_EQ(entries[0].name, name);
        folly::CancellationSource cancel;
        ExpectCode(
            [&] {
                parse([&](size_t) { cancel.requestCancellation(); },
                      cancel.getToken());
            },
            FollyCancel);
        json["entries"][0]["crc32"] = "xxxxxxxx";
        raw = json.dump();
        ExpectCode(
            [&] {
                parse([](size_t) {
                    ThrowInfo(InsufficientResource,
                              "injected directory owner refusal");
                });
            },
            InsufficientResource);
        calls = 0;
        ExpectCode([&] { parse([&](size_t) { ++calls; }); }, DataFormatBroken);
        EXPECT_EQ(calls, 1)
            << "corrupt entry did not exercise post-reservation failure";
    }
}

TEST(PackedIndexFileValidationTest, DirectoryJsonUsesBorrowedScratch) {
    class Scratch final : public std::pmr::memory_resource {
     public:
        size_t used = 0, peak = 0, calls = 0, limit = SIZE_MAX;
        size_t fail_at = SIZE_MAX, cancel_at = SIZE_MAX;
        folly::CancellationSource* cancel = nullptr;
        void*
        do_allocate(size_t bytes, size_t alignment) override {
            if (calls++ == fail_at || bytes > limit - used)
                ThrowInfo(InsufficientResource,
                          "injected directory JSON limit");
            auto* result =
                std::pmr::new_delete_resource()->allocate(bytes, alignment);
            used += bytes;
            peak = std::max(peak, used);
            if (cancel && calls - 1 == cancel_at)
                cancel->requestCancellation();
            return result;
        }
        void
        do_deallocate(void* p, size_t bytes, size_t alignment) override {
            std::pmr::new_delete_resource()->deallocate(p, bytes, alignment);
            used -= bytes;
        }
        bool
        do_is_equal(
            const std::pmr::memory_resource& other) const noexcept override {
            return this == &other;
        }
    };
    std::string raw = nlohmann::json{{"entries",
                                      {{{"name", "data"},
                                        {"offset", 0},
                                        {"size", 32},
                                        {"crc32", "00000000"}}}},
                                     {"unknown", std::vector<int>(32768, 0)}}
                          .dump();
    auto parse = [&](Scratch& scratch, folly::CancellationToken token = {}) {
        return ParseIndexEntryDirectory(
            std::span(reinterpret_cast<const uint8_t*>(raw.data()), raw.size()),
            raw.size() + MILVUS_V3_MAGIC_SIZE + MILVUS_V3_FOOTER_SIZE + 32,
            scratch,
            token);
    };
    auto verify = [&](const char* shape) {
        SCOPED_TRACE(shape);
        Scratch scratch;
        auto result = parse(scratch);
        ASSERT_GT(scratch.calls, 0);
        ASSERT_GT(scratch.peak, 0);
        ASSERT_EQ(scratch.used, 0);
        EXPECT_EQ(result.first.At("data").plaintext_size, 32);
        RecordProperty(std::string(shape) + "_peak_bytes",
                       std::to_string(scratch.peak));
        for (size_t i = 0; i < scratch.calls; ++i) {
            SCOPED_TRACE(i);
            Scratch failed;
            failed.fail_at = i;
            ExpectCode([&] { parse(failed); }, InsufficientResource);
            EXPECT_EQ(failed.used, 0);
            folly::CancellationSource cancelled;
            Scratch interrupted;
            interrupted.cancel = &cancelled;
            interrupted.cancel_at = i;
            ExpectCode([&] { parse(interrupted, cancelled.getToken()); },
                       FollyCancel);
            EXPECT_EQ(interrupted.used, 0);
        }
        Scratch limited;
        limited.limit = scratch.peak - 1;
        ExpectCode([&] { parse(limited); }, InsufficientResource);
        EXPECT_EQ(limited.used, 0);
        Scratch exact;
        exact.limit = scratch.peak;
        EXPECT_EQ(parse(exact).first.At("data").plaintext_size, 32);
        EXPECT_EQ(exact.used, 0);
    };
    verify("wide_array");
    const std::string entry =
        R"({"name":"data","offset":0,"size":32,"crc32":"00000000"})";
    const std::string prefix = "{\"entries\":[" + entry + "],\"unknown\":";
    raw = prefix + '"' + std::string(256 * 1024, 'x') + "\"}";
    verify("long_string");
    raw =
        prefix + std::string(20000, '[') + '0' + std::string(20000, ']') + '}';
    verify("deep_array");
    raw = "\xef\xbb\xbf{\"entries\":false,\"entries\":[" + entry + "]}";
    verify("duplicate_fields");
    raw =
        R"({"entries":[{"name":null,"name":"data","offset":-0.5,"size":32.75,"crc32":"00000000"}]})";
    verify("numeric_conversion");
    folly::CancellationSource cancelled;
    cancelled.requestCancellation();
    Scratch untouched;
    ExpectCode([&] { parse(untouched, cancelled.getToken()); }, FollyCancel);
    EXPECT_EQ(untouched.calls, 0);

    const std::vector<std::string> invalid = {
        prefix + '"' + std::string(256 * 1024, 'x'),
        prefix + '"' + std::string(1, char(0xff)) + "\"}",
        prefix + R"("\ud800"})",
        prefix + "[0,]}",
        prefix + "/*comment*/0}",
        "{\"entries\":[" + entry + ',' + entry + "]}",
        R"({"entries":[{"name":"data","offset":1.8446744073709552e19,"size":0,"crc32":"00000000"}]})",
        R"({"entries":[{"name":"data","offset":true,"size":0,"crc32":"00000000"}]})"};
    for (size_t i = 0; i < invalid.size(); ++i) {
        SCOPED_TRACE(i);
        raw = invalid[i];
        Scratch scratch;
        ExpectCode([&] { parse(scratch); }, DataFormatBroken);
        EXPECT_EQ(scratch.used, 0);
    }
    // Returned names survive scratch destruction and clearing the input.
    const std::string name =
        std::string(256 * 1024, 'n') + std::string("目录\0tail", 11);
    raw = nlohmann::json{{"entries",
                          {{{"name", name},
                            {"offset", 0},
                            {"size", 32},
                            {"crc32", "00000000"}}}}}
              .dump();
    IndexEntryDirectory directory;
    {
        Scratch scratch;
        directory = std::move(parse(scratch).first);
        EXPECT_EQ(scratch.used, 0);
    }
    raw.clear();
    EXPECT_EQ(directory.At(name).name, name);
}

TEST_P(PackedIndexFileTest, MetadataScratchIsAdmittedAndRefunded) {
    const std::string padding(256 * 1024, 'x');
    auto input = WriteEntries(
        [&](IndexEntryWriter& writer) { writer.PutMeta("padding", padding); });
    const auto directory = ReadIndexEntryDirectory(input, input->Size(), {});
    const auto& entry = directory.first.At(MILVUS_V3_META_ENTRY_NAME);
    const auto start =
        GetParam() ? std::get<EncryptedEntrySource>(entry.source)
                         .slices.front()
                         .remote_offset
                   : std::get<PlainEntrySource>(entry.source).remote_offset;
    const auto free = FreeBytes();
    const auto bytes = static_cast<int64_t>(entry.plaintext_size);
    ASSERT_GT(free, bytes);
    auto& manager = cachinglayer::Manager::GetInstance();
    size_t reads = 0;
    input->on_read = [&](size_t offset, size_t) {
        if (offset == start) {
            ++reads;
            EXPECT_FALSE(ReserveBytes(free - bytes + 1))
                << "metadata buffer is uncharged during input I/O";
        }
    };
    {
        const auto pressure = free - bytes + 1;
        ASSERT_TRUE(manager.ReserveLoadingResourceWithTimeout(
            {pressure, 0}, std::chrono::milliseconds(0)));
        auto refund = folly::makeGuard([&] {
            manager.ReleaseLoadingResource({pressure, 0});
        });
        ExpectCode([&] { Open(input); }, InsufficientResource);
        EXPECT_EQ(reads, 0) << "denied metadata allocation issued payload I/O";
    }
    EXPECT_TRUE(ReserveBytes(free));
    auto file = Open(input);
    EXPECT_EQ(file->IndexMeta().at("padding"), padding);
    EXPECT_GT(reads, 0);
    file.reset();
    EXPECT_TRUE(ReserveBytes(free)) << "successful open retained scratch";
    input->fail_range = {{start, start + 1}};
    ExpectCode([&] { Open(input); }, FileReadFailed);
    EXPECT_TRUE(ReserveBytes(free));
    input->fail_range.reset();
    folly::CancellationSource cancel;
    input->on_read = [&](size_t offset, size_t) {
        if (offset == start)
            cancel.requestCancellation();
    };
    ExpectCode([&] { Open(input, cancel.getToken()); }, FollyCancel);
    EXPECT_TRUE(ReserveBytes(free));
    input->on_read = {};
    EXPECT_EQ(Open(input)->IndexMeta().at("padding"), padding);
    EXPECT_TRUE(ReserveBytes(free));
    input->bytes[start + (GetParam() ? 4 : 0)] ^= 1;
    ExpectCode([&] { Open(input); }, DataFormatBroken);
    EXPECT_TRUE(ReserveBytes(free)) << "metadata CRC failure retained scratch";
}

TEST_P(PackedIndexFileTest, MetadataParsingObservesCancellation) {
    auto input = WriteEntries([](IndexEntryWriter& writer) {
        writer.PutMeta("numbers", std::vector<int>(4096, 7));
        writer.PutMeta("string", std::string(64 * 1024, 'x'));
    });
    const auto directory = ReadIndexEntryDirectory(input, input->Size(), {});
    const auto& entry = directory.first.At(MILVUS_V3_META_ENTRY_NAME);
    const auto last_read =
        GetParam() ? std::get<EncryptedEntrySource>(entry.source)
                         .slices.back()
                         .remote_offset
                   : std::get<PlainEntrySource>(entry.source).remote_offset;
    const auto free = FreeBytes();
    for (const bool async : {false, true}) {
        SCOPED_TRACE(async);
        class Scratch final : public std::pmr::memory_resource {
         public:
            folly::CancellationSource cancel;
            bool armed = false;
            size_t used = 0, after_read = 0;
            size_t fail_at = SIZE_MAX, cancel_at = SIZE_MAX;
            std::function<void()> observe;
            void*
            do_allocate(size_t bytes, size_t alignment) override {
                const auto call = armed ? after_read++ : SIZE_MAX;
                if (armed && call == fail_at)
                    ThrowInfo(InsufficientResource,
                              "injected metadata JSON allocation failure");
                auto* value =
                    std::pmr::new_delete_resource()->allocate(bytes, alignment);
                used += bytes;
                if (armed && observe)
                    observe();
                if (armed && call == cancel_at)
                    cancel.requestCancellation();
                return value;
            }
            void
            do_deallocate(void* p, size_t bytes, size_t alignment) override {
                used -= bytes;
                std::pmr::new_delete_resource()->deallocate(
                    p, bytes, alignment);
            }
            bool
            do_is_equal(const std::pmr::memory_resource& other)
                const noexcept override {
                return this == &other;
            }
        } scratch;
        auto* previous = std::pmr::set_default_resource(&scratch);
        auto restore = folly::makeGuard([&] {
            input->on_read = {};
            input->async_only = false;
            std::pmr::set_default_resource(previous);
        });
        input->async_only = async;
        input->on_read = [&](size_t offset, size_t) {
            if (offset == last_read)
                scratch.armed = true;
        };
        auto open = [&] {
            if (async)
                return folly::coro::blockingWait(PackedIndexFile::OpenAsync(
                    input, 22, plugin, scratch.cancel.getToken()));
            return Open(input, scratch.cancel.getToken());
        };
        int64_t peak_owner = 0;
        scratch.observe = [&] {
            peak_owner = std::max(
                peak_owner,
                free - FreeBytes() - static_cast<int64_t>(scratch.used));
        };
        EXPECT_EQ(open()->IndexMeta().at("numbers").size(), 4096);
        scratch.observe = {};
        EXPECT_GE(peak_owner, 4096 * sizeof(nlohmann::json))
            << "constructed array was not admitted while parsing later values";
        const auto calls = scratch.after_read;
        ASSERT_GT(calls, 0);
        EXPECT_EQ(scratch.used, 0);
        EXPECT_EQ(FreeBytes(), free);
        for (size_t i = 0; i < calls; ++i) {
            for (const bool cancel : {false, true}) {
                SCOPED_TRACE(i);
                SCOPED_TRACE(cancel);
                scratch.cancel = folly::CancellationSource();
                scratch.armed = false;
                scratch.after_read = 0;
                scratch.fail_at = cancel ? SIZE_MAX : i;
                scratch.cancel_at = cancel ? i : SIZE_MAX;
                ExpectCode([&] { open(); },
                           cancel ? FollyCancel : InsufficientResource);
                EXPECT_GT(scratch.after_read, i);
                EXPECT_EQ(scratch.used, 0);
                EXPECT_EQ(FreeBytes(), free);
            }
        }
    }
}

TEST_P(PackedIndexFileTest, MetadataJsonPreservesValuesAndRejectsCorruption) {
    const auto free = FreeBytes();
    for (
        const std::string raw :
        {R"({"x":[1,{"a":[null,true,false,"text"]}],"x":{"a":[]},"x":7})",
         R"({"z":-0,"u":18446744073709551615,"f":-0.0,"s":"\u0000目录","a":[[],{}]})",
         R"({"key\u0000tail":1,"key\u0000tail":2,"n":-9223372036854775808})",
         "\xef\xbb\xbf{\"x\":0}"}) {
        auto input = WriteRawMetadata(raw);
        const auto expected = nlohmann::json::parse(raw);
        for (const bool async : {false, true}) {
            auto file = async
                            ? folly::coro::blockingWait(
                                  PackedIndexFile::OpenAsync(input, 22, plugin))
                            : Open(input);
            EXPECT_EQ(file->IndexMeta(), expected);
            EXPECT_EQ(file->IndexMeta().dump(), expected.dump());
            for (auto it = expected.begin(); it != expected.end(); ++it)
                EXPECT_EQ(file->IndexMeta().at(it.key()).type(), it->type());
        }
        EXPECT_EQ(FreeBytes(), free);
    }
    for (const std::string raw : std::vector<std::string>{
             "[]",
             "null",
             "{} trailing",
             R"({"x":1e400})",
             R"({"x":"\ud800"})",
             "{\"x\":\"" + std::string(1, char(0xff)) + "\"}",
             "{\"x\":0" + std::string(256 * 1024, '\n')}) {
        auto input = WriteRawMetadata(raw);
        ExpectCode([&] { Open(input); }, DataFormatBroken);
        EXPECT_EQ(FreeBytes(), free);
    }
    constexpr size_t depth = 20000;
    auto input = WriteRawMetadata("{\"x\":" + std::string(depth, '[') + "7" +
                                  std::string(depth, ']') + "}");
    {
        auto file = Open(input);
        const auto* node = &file->IndexMeta().at("x");
        for (size_t i = 0; i < depth; ++i) {
            ASSERT_TRUE(node->is_array());
            ASSERT_EQ(node->size(), 1);
            node = &node->front();
        }
        EXPECT_EQ(*node, 7);
    }
    if (GetParam()) {
        // A tiny ciphertext can claim an unrepresentable plaintext length.
        const nlohmann::json directory = {
            {"__edek__", "edek"},
            {"__ez_id__", "11"},
            {"slice_size", uint64_t{1} << 32},
            {"entries",
             {{{"name", MILVUS_V3_META_ENTRY_NAME},
               {"original_size", uint64_t{1} << 32},
               {"crc32", "00000000"},
               {"slices", {{{"offset", 0}, {"size", 1}}}}}}}};
        const auto encoded = directory.dump();
        std::string file(MILVUS_V3_MAGIC, MILVUS_V3_MAGIC_SIZE);
        file += 'x';
        file += encoded;
        std::array<uint8_t, MILVUS_V3_FOOTER_SIZE> footer{};
        const uint16_t version = MILVUS_V3_FORMAT_VERSION;
        const uint32_t meta_size = 1, directory_size = encoded.size();
        std::memcpy(footer.data(), &version, sizeof(version));
        std::memcpy(footer.data() + 24, &meta_size, sizeof(meta_size));
        std::memcpy(
            footer.data() + 28, &directory_size, sizeof(directory_size));
        file.append(reinterpret_cast<const char*>(footer.data()),
                    footer.size());
        auto oversized = std::make_shared<Input>(std::move(file));
        try {
            Open(oversized);
            FAIL() << "expected JSON reader size limit";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
            EXPECT_NE(std::string(error.what()).find("JSON reader size limit"),
                      std::string::npos);
        }
        EXPECT_EQ(oversized->reads.size(), 2);
    }
    EXPECT_EQ(FreeBytes(), free);
}

TEST_P(PackedIndexFileTest,
       MetadataDuplicateValuesReleaseBudgetBeforeReplacement) {
    std::string raw = "{";
    for (size_t i = 0; i < 32; ++i)
        raw += "\"x\":\"" + std::string(64 * 1024, 'x') + "\",";
    raw += "\"x\":7}";
    auto input = WriteRawMetadata(raw);
    const auto free = FreeBytes();
    auto canonical = WriteRawMetadata(std::string("{\"x\":7}") +
                                      std::string(raw.size() - 7, ' '));
    int64_t expected_owner;
    {
        auto file = Open(canonical);
        expected_owner = free - FreeBytes();
    }
    EXPECT_EQ(FreeBytes(), free);
    const auto allowance = static_cast<int64_t>(input->Size()) + 512 * 1024;
    ASSERT_LT(allowance, free);
    auto& manager = cachinglayer::Manager::GetInstance();
    const auto pressure = free - allowance;
    ASSERT_TRUE(manager.ReserveLoadingResourceWithTimeout(
        {pressure, 0}, std::chrono::milliseconds(0)));
    auto refund = folly::makeGuard([&] {
        manager.ReleaseLoadingResource({pressure, 0});
    });
    {
        auto file = Open(input);
        EXPECT_EQ(file->IndexMeta(), (nlohmann::json{{"x", 7}}));
        EXPECT_EQ(allowance - FreeBytes(), expected_owner)
            << "overwritten JSON values retained their loading reservation";
    }
    EXPECT_EQ(FreeBytes(), allowance);
}

TEST_P(PackedIndexFileTest, MetadataOwnersRetainAndRefundBudget) {
    const std::string value(64 * 1024, 'x');
    constexpr int64_t names = 128, name_bytes = 1024;
    const nlohmann::json nested = {
        {"array", {value, nlohmann::json::array(), {{"key", value}}, nullptr}},
        {"numbers", std::vector<int>(4096, 7)}};
    auto input = WriteEntries([&](IndexEntryWriter& writer) {
        writer.PutMeta("nested", nested);
        writer.WriteEntry("empty", "", 0);
        for (int64_t i = 0; i < names; ++i)
            writer.WriteEntry(
                std::string(name_bytes, 'n') + std::to_string(i), "", 0);
    });
    const auto free = FreeBytes();
    auto file = Open(input);
    const auto remaining = FreeBytes();
    EXPECT_LE(
        remaining,
        free - 2 * static_cast<int64_t>(value.size()) -
            4096 * static_cast<int64_t>(sizeof(nlohmann::json)) -
            names * (name_bytes + static_cast<int64_t>(sizeof(EntryMeta))))
        << "retained metadata capacities are uncharged";
    auto stream = file->OpenEntry("empty");
    const auto with_stream = FreeBytes();
    EXPECT_LT(with_stream, remaining);
    file.reset();
    EXPECT_EQ(FreeBytes(), with_stream)
        << "entry stream lost its file metadata reservation";
    EXPECT_EQ(stream->Size(), 0);
    stream.reset();
    EXPECT_EQ(FreeBytes(), free);
    auto& manager = cachinglayer::Manager::GetInstance();
    const auto usage = free - remaining;
    if (usage <= 0)
        return;
    const auto pressure = free - usage + 1;
    ASSERT_TRUE(manager.ReserveLoadingResourceWithTimeout(
        {pressure, 0}, std::chrono::milliseconds(0)));
    auto refund = folly::makeGuard([&] {
        manager.ReleaseLoadingResource({pressure, 0});
    });
    ExpectCode([&] { Open(input); }, InsufficientResource);
    EXPECT_EQ(FreeBytes(), free - pressure);
}

TEST_P(PackedIndexFileTest, EntryOwnersRetainAndRefundBudget) {
    auto input = Write();
    const auto initial = FreeBytes();
    auto file = Open(input);
    const auto baseline = FreeBytes();
    input->reads.clear();
    auto first = file->OpenEntry("data");
    const auto charge = baseline - FreeBytes();
    ASSERT_GT(charge, 0) << "entry stream object has no owner reservation";
    auto copy = first;
    EXPECT_EQ(FreeBytes(), baseline - charge);
    auto second = file->OpenEntry("empty");
    EXPECT_EQ(FreeBytes(), baseline - 2 * charge);
    ExpectCode([&] { file->OpenEntry("missing"); }, DataFormatBroken);
    EXPECT_EQ(FreeBytes(), baseline - 2 * charge);
    EXPECT_TRUE(input->reads.empty());
    first.reset();
    EXPECT_EQ(FreeBytes(), baseline - 2 * charge);
    copy.reset();
    EXPECT_EQ(FreeBytes(), baseline - charge);
    file.reset();
    EXPECT_EQ(FreeBytes(), baseline - charge)
        << "entry stream must retain the file's metadata reservation";
    EXPECT_EQ(second->Size(), 0);
    second.reset();
    EXPECT_EQ(FreeBytes(), initial);
}

TEST_P(PackedIndexFileTest, EntryAllocationRetainsWeakOwnerBudget) {
    auto input = Write();
    const auto initial = FreeBytes();
    auto file = Open(input);
    const auto baseline = FreeBytes();
    input->reads.clear();
    auto stream = file->OpenEntry("empty");
    const auto charge = baseline - FreeBytes();
    ASSERT_GT(charge, 0);
    std::weak_ptr<InputStream> weak = stream;
    stream.reset();
    EXPECT_TRUE(weak.expired());
    EXPECT_EQ(FreeBytes(), baseline - charge)
        << "a weak owner still retains the shared allocation";
    auto& manager = cachinglayer::Manager::GetInstance();
    const auto pressure = baseline - charge;
    ASSERT_TRUE(manager.ReserveLoadingResourceWithTimeout(
        {pressure, 0}, std::chrono::milliseconds(0)));
    {
        auto refund = folly::makeGuard([&] {
            manager.ReleaseLoadingResource({pressure, 0});
        });
        ExpectCode([&] { file->OpenEntry("empty"); }, InsufficientResource);
        weak.reset();
        EXPECT_EQ(FreeBytes(), charge);
        auto retried = file->OpenEntry("empty");
        EXPECT_EQ(FreeBytes(), 0);
        EXPECT_EQ(retried->Size(), 0);
        retried.reset();
        EXPECT_EQ(FreeBytes(), charge);
    }
    EXPECT_EQ(FreeBytes(), baseline);
    EXPECT_TRUE(input->reads.empty());
    file.reset();
    EXPECT_EQ(FreeBytes(), initial);
}

TEST_P(PackedIndexFileTest, FileControlBlockRetainsWeakOwnerBudget) {
    auto input = Write();
    const auto initial = FreeBytes();
    auto file = Open(input);
    const auto live = FreeBytes();
    std::weak_ptr<PackedIndexFile> weak = file;
    file.reset();
    EXPECT_TRUE(weak.expired());
    EXPECT_GT(FreeBytes(), live) << "file metadata was not released";
    EXPECT_LT(FreeBytes(), initial)
        << "the surviving control block is uncharged";
    weak.reset();
    EXPECT_EQ(FreeBytes(), initial);
}

TEST_P(PackedIndexFileTest, EntryAdmissionFailurePreservesFileAndAllowsRetry) {
    auto input = Write();
    auto file = Open(input);
    const auto baseline = FreeBytes();
    auto stream = file->OpenEntry("empty");
    const auto charge = baseline - FreeBytes();
    ASSERT_GT(charge, 0) << "entry stream object has no owner reservation";
    stream.reset();
    auto& manager = cachinglayer::Manager::GetInstance();
    for (const auto allowance : {int64_t{0}, charge - 1, charge}) {
        SCOPED_TRACE(allowance);
        const auto pressure = baseline - allowance;
        ASSERT_TRUE(manager.ReserveLoadingResourceWithTimeout(
            {pressure, 0}, std::chrono::milliseconds(0)));
        auto refund = folly::makeGuard([&] {
            manager.ReleaseLoadingResource({pressure, 0});
        });
        input->reads.clear();
        ExpectCode([&] { file->OpenEntry("missing"); }, DataFormatBroken);
        if (allowance < charge) {
            ExpectCode([&] { file->OpenEntry("empty"); }, InsufficientResource);
        } else {
            auto exact = file->OpenEntry("empty");
            EXPECT_EQ(FreeBytes(), 0);
            EXPECT_EQ(exact->Size(), 0);
        }
        EXPECT_EQ(FreeBytes(), allowance);
        EXPECT_TRUE(input->reads.empty());
    }
    EXPECT_EQ(FreeBytes(), baseline);
    EXPECT_EQ(file->OpenEntry("data")->Size(), payload.size());
    EXPECT_EQ(FreeBytes(), baseline);
}

TEST_P(PackedIndexFileTest, MetadataWalkScratchIsAdmittedAndRefunded) {
    constexpr size_t depth = 1024;
    nlohmann::json nested = 7;
    for (size_t i = 0; i < depth; ++i) {
        auto parent = nlohmann::json::array();
        parent.push_back(std::move(nested));
        nested = std::move(parent);
    }
    auto input = WriteEntries(
        [&](IndexEntryWriter& writer) { writer.PutMeta("nested", nested); });
    const auto free = FreeBytes();
    auto file = Open(input);
    const auto retained = free - FreeBytes();
    EXPECT_EQ(file->IndexMeta().at("nested"), nested);
    file.reset();
    ASSERT_EQ(FreeBytes(), free);
    // Leave room for the final owner and read/decryption buffers, but not the walk stack.
    const auto allowance = retained + 4 * static_cast<int64_t>(input->Size());
    using Iterator = nlohmann::json::const_iterator;
    ASSERT_LT(allowance, depth * sizeof(std::pair<Iterator, Iterator>));
    const auto pressure = free - allowance;
    ASSERT_GT(pressure, 0);
    auto& manager = cachinglayer::Manager::GetInstance();
    ASSERT_TRUE(manager.ReserveLoadingResourceWithTimeout(
        {pressure, 0}, std::chrono::milliseconds(0)));
    {
        auto refund = folly::makeGuard([&] {
            manager.ReleaseLoadingResource({pressure, 0});
        });
        ExpectCode([&] { Open(input); }, InsufficientResource);
        EXPECT_EQ(FreeBytes(), allowance);
    }
    EXPECT_EQ(FreeBytes(), free);
    EXPECT_EQ(Open(input)->IndexMeta().at("nested"), nested);
    EXPECT_EQ(FreeBytes(), free);
}

TEST_P(PackedIndexFileTest, EncryptedScratchIsAdmittedAndRefunded) {
    if (!GetParam())
        GTEST_SKIP() << "encrypted scratch only";
    auto input = Write();
    auto file = Open(input);
    auto stream = file->OpenEntry("data");
    const auto& slices =
        std::get<EncryptedEntrySource>(file->Directory().At("data").source)
            .slices;
    uint64_t cipher = 0, plain = 0;
    for (const auto& slice : slices) {
        cipher = std::max<uint64_t>(cipher, slice.remote_bytes);
        plain = std::max<uint64_t>(plain, slice.plaintext_bytes);
    }
    const auto reserved = static_cast<int64_t>(cipher + plain + 1);
    const auto free = FreeBytes();
    ASSERT_GT(free, reserved);
    auto& manager = cachinglayer::Manager::GetInstance();
    std::vector<char> output(payload.size());
    const auto before = input->reads.size();
    {
        ASSERT_TRUE(manager.ReserveLoadingResourceWithTimeout(
            {free, 0}, std::chrono::milliseconds(0)));
        auto release = folly::makeGuard([&] {
            manager.ReleaseLoadingResource({free, 0});
        });
        ExpectCode([&] { stream->ReadAt(output.data(), 0, output.size()); },
                   InsufficientResource);
        EXPECT_EQ(input->reads.size(), before)
            << "denied encrypted read issued payload I/O";
    }
    size_t calls = 0;
    auto expected = reserved;
    plugin->cipher->on_decrypt = [&] {
        ++calls;
        EXPECT_TRUE(ReserveBytes(free - expected));
        EXPECT_FALSE(ReserveBytes(free - expected + 1))
            << "decryption buffers are uncharged";
    };
    EXPECT_EQ(stream->ReadAt(output.data(), 0, output.size()), output.size());
    EXPECT_EQ(std::string(output.begin(), output.end()), payload);
    EXPECT_EQ(calls, slices.size());
    const auto& last = slices.back();
    expected = last.remote_bytes + last.plaintext_bytes + 1;
    char tail;
    EXPECT_EQ(stream->ReadAt(&tail, payload.size() - 1, 1), 1);
    EXPECT_EQ(tail, payload.back());
    expected = reserved;
    EXPECT_TRUE(ReserveBytes(free));
    plugin->cipher->wrong_size = true;
    ExpectCode([&] { stream->ReadAt(output.data(), 0, output.size()); },
               DataFormatBroken);
    plugin->cipher->wrong_size = false;
    EXPECT_TRUE(ReserveBytes(free));
    plugin->cipher->fail = true;
    ExpectCode([&] { stream->ReadAt(output.data(), 0, output.size()); },
               FileReadFailed);
    plugin->cipher->fail = false;
    EXPECT_TRUE(ReserveBytes(free));
    plugin->cipher->on_decrypt = [&] { input->fail = true; };
    ExpectCode([&] { stream->ReadAt(output.data(), 0, output.size()); },
               FileReadFailed);
    input->fail = false;
    EXPECT_TRUE(ReserveBytes(free))
        << "later slice failure retained reservation";
    folly::CancellationSource cancel;
    plugin->cipher->on_decrypt = [&] { cancel.requestCancellation(); };
    ExpectCode([&] { Open(input, cancel.getToken()); }, FollyCancel);
    EXPECT_TRUE(ReserveBytes(free));
    plugin->cipher->on_decrypt = {};
    EXPECT_EQ(stream->ReadAt(output.data(), 0, output.size()), output.size());
    EXPECT_EQ(std::string(output.begin(), output.end()), payload);
    EXPECT_TRUE(ReserveBytes(free));
    {
        ASSERT_TRUE(manager.ReserveLoadingResourceWithTimeout(
            {free - reserved, 0}, std::chrono::milliseconds(0)));
        auto refund = folly::makeGuard([&] {
            manager.ReleaseLoadingResource({free - reserved, 0});
        });
        std::promise<void> entered, release;
        auto started = entered.get_future();
        auto ready = release.get_future().share();
        std::atomic<size_t> decrypt_calls{0};
        plugin->cipher->on_decrypt = [&] {
            if (decrypt_calls.fetch_add(1) == 0) {
                entered.set_value();
                ready.wait();
            }
        };
        auto first = std::async(std::launch::async, [&] {
            char byte;
            return stream->ReadAt(&byte, 0, 1);
        });
        auto unblock = folly::makeGuard([&] { release.set_value(); });
        const bool waiting = started.wait_for(std::chrono::seconds(5)) ==
                             std::future_status::ready;
        EXPECT_TRUE(waiting);
        if (waiting) {
            const auto reads = input->reads.size();
            char byte;
            ExpectCode([&] { stream->ReadAt(&byte, 0, 1); },
                       InsufficientResource);
            EXPECT_EQ(input->reads.size(), reads);
        }
        release.set_value();
        unblock.dismiss();
        EXPECT_EQ(first.get(), 1);
        plugin->cipher->on_decrypt = {};
        char byte;
        EXPECT_EQ(stream->ReadAt(&byte, 0, 1), 1);
        EXPECT_EQ(byte, payload[0]);
    }
    EXPECT_TRUE(ReserveBytes(free));
}
TEST_P(PackedIndexFileTest, ReadsOnlyIntersectingRangesAndRetainsOwner) {
    auto input = Write();
    auto file = Open(input);
    EXPECT_EQ(file->IndexMeta()["inverted_engine"], "avocet");
    size_t opened_bytes = 0;
    for (const auto& [offset, bytes] : input->reads) opened_bytes += bytes;
    EXPECT_LT(opened_bytes, payload.size());
    input->reads.clear();
    auto entry = file->OpenEntry("data");
    EXPECT_TRUE(input->reads.empty());
    EXPECT_EQ(entry->Size(), payload.size());
    const auto meta = file->Directory().At("data");
    file.reset();
    char output[32];
    ASSERT_EQ(entry->ReadAt(output, 4090, sizeof(output)), sizeof(output));
    EXPECT_EQ(std::string(output, sizeof(output)),
              payload.substr(4090, sizeof(output)));
    if (GetParam()) {
        const auto& slices = std::get<EncryptedEntrySource>(meta.source).slices;
        ASSERT_EQ(input->reads.size(), 2);
        EXPECT_EQ(input->reads[0],
                  std::make_pair(size_t(slices[0].remote_offset),
                                 slices[0].remote_bytes));
        EXPECT_EQ(input->reads[1],
                  std::make_pair(size_t(slices[1].remote_offset),
                                 slices[1].remote_bytes));
    } else {
        ASSERT_EQ(input->reads.size(), 1);
        EXPECT_EQ(
            input->reads[0],
            std::make_pair(
                size_t(std::get<PlainEntrySource>(meta.source).remote_offset +
                       4090),
                sizeof(output)));
    }
    input.reset();
    EXPECT_EQ(entry->ReadAt(output, payload.size() - 1, sizeof(output)), 1);
    EXPECT_EQ(output[0], payload.back());
}
TEST_P(PackedIndexFileTest, CursorEofEmptyAndIndependentStreams) {
    auto input = Write();
    auto file = Open(input);
    auto a = file->OpenEntry("data"), b = file->OpenEntry("data");
    char bytes[8];
    EXPECT_TRUE(a->Seek(123));
    EXPECT_EQ(a->Read(bytes, 8), 8);
    EXPECT_EQ(std::string(bytes, 8), payload.substr(123, 8));
    EXPECT_EQ(a->Tell(), 131);
    EXPECT_EQ(b->Tell(), 0);
    EXPECT_FALSE(a->Seek(-1));
    EXPECT_FALSE(a->Seek(payload.size() + 1));
    EXPECT_EQ(a->Tell(), 131);
    EXPECT_TRUE(a->Seek(payload.size()));
    EXPECT_TRUE(a->Eof());
    input->reads.clear();
    EXPECT_EQ(a->Read(bytes, 8), 0);
    EXPECT_EQ(a->ReadAt(nullptr, SIZE_MAX, 0), 0);
    EXPECT_EQ(a->ReadAt(bytes, SIZE_MAX, 8), 0);
    auto empty = file->OpenEntry("empty");
    EXPECT_TRUE(empty->Eof());
    EXPECT_EQ(empty->Read(bytes, 8), 0);
    EXPECT_TRUE(input->reads.empty());
    ExpectCode([&] { file->OpenEntry("missing"); }, DataFormatBroken);
}
TEST_P(PackedIndexFileTest, ConcurrentReadAtUsesIndependentScratch) {
    for (const bool async : {false, true}) {
        auto input = Write();
        auto file = Open(input);
        auto entry = file->OpenEntry("data");
        input->async_only = async;
        std::vector<std::future<std::string>> tasks;
        tasks.reserve(16);
        for (size_t i = 0; i < 16; ++i)
            tasks.push_back(std::async(std::launch::async, [entry, i, async] {
                std::string result(5000, '\0');
                const auto count =
                    async
                        ? folly::coro::blockingWait(entry->ReadAtAsync(
                              result.data(), i * 5000, result.size()))
                        : entry->ReadAt(result.data(), i * 5000, result.size());
                EXPECT_EQ(count, result.size());
                return result;
            }));
        for (size_t i = 0; i < tasks.size(); ++i)
            EXPECT_EQ(tasks[i].get(), payload.substr(i * 5000, 5000));
        EXPECT_EQ(entry->Tell(), 0);
    }
}
TEST_P(PackedIndexFileTest, OpenChecksMagicMetadataCrcAndCancellation) {
    auto input = Write();
    auto file = Open(input);
    auto entry = file->OpenEntry("data");
    folly::CancellationSource cancel;
    auto another = Open(input, cancel.getToken());
    cancel.requestCancellation();
    ExpectCode([&] { Open(input, cancel.getToken()); }, FollyCancel);
    char byte;
    EXPECT_EQ(another->OpenEntry("data")->ReadAt(&byte, 0, 1), 1);
    input->bytes[0] ^= 1;
    ExpectCode([&] { Open(input); }, DataFormatBroken);
    input->bytes[0] ^= 1;
    const auto& meta = file->Directory().At("__meta__");
    const size_t pos =
        GetParam() ? std::get<EncryptedEntrySource>(meta.source)
                             .slices[0]
                             .remote_offset +
                         4
                   : std::get<PlainEntrySource>(meta.source).remote_offset;
    input->bytes[pos] ^= 1;
    ExpectCode([&] { Open(input); }, DataFormatBroken);
}
TEST_P(PackedIndexFileTest, PreservesIoFailuresAndAllowsRetry) {
    auto input = Write();
    auto file = Open(input);
    auto entry = file->OpenEntry("data");
    char byte;
    input->fail = true;
    ExpectCode([&] { entry->ReadAt(&byte, 0, 1); }, FileReadFailed);
    input->fail = false;
    EXPECT_EQ(entry->ReadAt(&byte, 0, 1), 1);
    EXPECT_EQ(byte, payload[0]);
    input->limit = 7;
    char short_read[32];
    const auto read = entry->ReadAt(short_read, 4090, sizeof(short_read));
    EXPECT_EQ(read, GetParam() ? sizeof(short_read) : 7u);
    EXPECT_EQ(std::string(short_read, read), payload.substr(4090, read));
    input->limit = 0;
    if (GetParam())
        ExpectCode([&] { entry->ReadAt(&byte, 0, 1); }, FileReadFailed);
    else
        EXPECT_EQ(entry->ReadAt(&byte, 0, 1), 0);
    ExpectCode([&] { Open(input); }, FileReadFailed);
}
TEST_P(PackedIndexFileTest, EncryptedInputRequiresUsableDecryptor) {
    if (!GetParam()) {
        auto file = PackedIndexFile::Open(Write());
        EXPECT_EQ(file->OpenEntry("data")->Size(), payload.size());
        return;
    }
    auto input = Write();
    ExpectCode([&] { PackedIndexFile::Open(input, 22); }, ConfigInvalid);
    plugin->null_decryptor = true;
    ExpectCode([&] { Open(input); }, ConfigInvalid);
    plugin->null_decryptor = false;
    auto file = Open(input);
    auto entry = file->OpenEntry("data");
    char byte;
    plugin->cipher->wrong_size = true;
    ExpectCode([&] { entry->ReadAt(&byte, 0, 1); }, DataFormatBroken);
    plugin->cipher->wrong_size = false;
    plugin->cipher->fail = true;
    ExpectCode([&] { entry->ReadAt(&byte, 0, 1); }, FileReadFailed);
}
TEST(PackedIndexFileValidationTest, RejectsNullAndTruncatedInput) {
    ExpectCode([] { PackedIndexFile::Open(nullptr); }, UnexpectedError);
    ExpectCode(
        [] { PackedIndexFile::Open(std::make_shared<Input>(std::string{})); },
        DataFormatBroken);
}

TEST(PackedIndexFileValidationTest, RejectsInvalidMetadataEvenWithCorrectCrc) {
    for (const std::string replacement : {"[", "null", "[]", "{\"x\":1}"}) {
        SCOPED_TRACE(replacement);
        const auto free = FreeBytes();
        auto output = std::make_shared<MemoryOutputStream>();
        IndexEntryDirectStreamWriter writer(output);
        writer.PutMeta("padding", std::string(50, 'x'));
        writer.Finish();
        const auto raw = output->GetData();
        std::string bytes(reinterpret_cast<const char*>(raw.data()),
                          raw.size());
        uint32_t directory_size;
        std::memcpy(&directory_size, bytes.data() + bytes.size() - 4, 4);
        const auto directory_offset =
            bytes.size() - MILVUS_V3_FOOTER_SIZE - directory_size;
        auto directory = nlohmann::json::parse(
            bytes.substr(directory_offset, directory_size));
        auto& meta = directory["entries"][0];
        ASSERT_EQ(meta["name"], MILVUS_V3_META_ENTRY_NAME);
        const auto offset = meta["offset"].get<size_t>() + MILVUS_V3_MAGIC_SIZE;
        const auto size = meta["size"].get<size_t>();
        ASSERT_LE(replacement.size(), size);
        std::string text = replacement;
        text.resize(size, ' ');
        bytes.replace(offset, size, text);
        meta["crc32"] = Crc32cToHex(Crc32cValue(text.data(), text.size()));
        auto footer = bytes.substr(bytes.size() - MILVUS_V3_FOOTER_SIZE);
        const auto encoded = directory.dump();
        directory_size = encoded.size();
        std::memcpy(footer.data() + footer.size() - 4, &directory_size, 4);
        bytes.resize(directory_offset);
        bytes += encoded;
        bytes += footer;
        auto input = std::make_shared<Input>(std::move(bytes));
        if (replacement.front() == '{') {
            EXPECT_EQ(PackedIndexFile::Open(input)->IndexMeta()["x"], 1);
        } else {
            ExpectCode([&] { PackedIndexFile::Open(input); }, DataFormatBroken);
        }
        EXPECT_TRUE(ReserveBytes(free)) << "JSON validation retained scratch";
    }
}
INSTANTIATE_TEST_SUITE_P(Formats, PackedIndexFileTest, testing::Bool());
}  // namespace
}  // namespace milvus::storage::test
