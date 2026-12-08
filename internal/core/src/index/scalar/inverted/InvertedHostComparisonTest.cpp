// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "index/test_utils/AvocetTestBackends.h"
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <iterator>
#include <limits>
#include <numeric>
#include <type_traits>

#include "filemanager/impl/LocalInputStream.h"
#include "filemanager/impl/LocalOutputStream.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/PackedIndexLoad.h"
#include "folly/coro/BlockingWait.h"
#include "folly/ScopeGuard.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/INullReader.h"
#include "common/OpContext.h"
#include "index/test_utils/IndexCacheTestUtils.h"
#include "index/test_utils/AssertHelpers.h"
#include "milvus-storage/filesystem/fs.h"
#include "storage/IndexEntryDirectStreamWriter.h"
#include "storage/RemoteInputStream.h"
#include "storage/artifact/LocalDirectory.h"

namespace milvus::index::test {
namespace {
using Clock = std::chrono::steady_clock;
constexpr std::string_view kDefaultKeyPrefix =
    "tenant/region/catalog/category/";

// Count physical positioned reads, including LocalInputStream's async adapter.
class CountingInput : public LocalInputStream {
 public:
    using LocalInputStream::LocalInputStream;
    size_t
    ReadAt(void* output, size_t offset, size_t size) override {
        const auto read = LocalInputStream::ReadAt(output, offset, size);
        calls.fetch_add(1, std::memory_order_relaxed);
        bytes.fetch_add(read, std::memory_order_relaxed);
        return read;
    }
    std::atomic<uint64_t> calls{0}, bytes{0};
};

// Match the standalone numeric fixture, with non-monotonic document IDs.
uint64_t
Stride(uint64_t cardinality) {
    uint64_t stride = 48271;
    while (std::gcd(stride, cardinality) != 1) --stride;
    return stride;
}

double
Milliseconds(Clock::time_point start) {
    return std::chrono::duration<double, std::milli>(Clock::now() - start)
        .count();
}

// Read this address space's peak; getrusage may include the pre-exec launcher.
long
PeakRssKiB() {
    static long peak = 0;
    std::ifstream input("/proc/self/status");
    std::string key;
    while (input >> key) {
        if (key == "VmHWM:") {
            long value = 0;
            std::string unit;
            if (!(input >> value >> unit) || value <= 0 || unit != "kB")
                throw std::runtime_error("invalid VmHWM");
            return peak = std::max(peak, value);
        }
        input.ignore(std::numeric_limits<std::streamsize>::max(), '\n');
    }
    throw std::runtime_error("missing VmHWM");
}

void
Report(nlohmann::json record) {
    record["peak_rss_kib"] = PeakRssKiB();
    std::cout << ("AVOCET_BENCH " + record.dump() + "\n") << std::flush;
}

template <typename T = int64_t>
Config
Params(const std::string& mode, const std::filesystem::path& root) {
    constexpr auto type =
        std::is_same_v<T, std::string> ? DataType::VARCHAR : DataType::INT64;
    Config params{{FIELD_ID, 101},
                  {"field_type", static_cast<int>(type)},
                  {"value_type", static_cast<int>(type)},
                  {"nested", false},
                  {"local_dir", root.string()},
                  {SCALAR_INDEX_ENGINE_VERSION, mode == "tantivy" ? 5 : 6}};
    if (mode != "tantivy")
        params["avocet_build_mode"] = mode;
    return params;
}

// Preserve ordinal ordering while giving strings a realistic shared path prefix.
template <typename T>
T
Key(uint64_t ordinal, std::string_view prefix = kDefaultKeyPrefix) {
    if constexpr (std::is_same_v<T, std::string>) {
        const auto suffix = std::to_string(ordinal);
        return std::string(prefix) + std::string(20 - suffix.size(), '0') +
               suffix;
    } else {
        return static_cast<T>(ordinal);
    }
}

// Use the same host builder and packed writer for every engine.
template <typename T = int64_t>
void
Build(const std::filesystem::path& root,
      uint64_t rows,
      uint64_t cardinality,
      const std::string& mode,
      std::string_view prefix = kDefaultKeyPrefix,
      ValidityView validity = {}) {
    ASSERT_FALSE(std::filesystem::exists(root / "index.v3"));
    const auto baseline = PeakRssKiB();
    const auto stride = Stride(cardinality);
    using Value =
        std::conditional_t<std::is_same_v<T, std::string>, std::string_view, T>;
    std::vector<T> input(rows);
    for (uint64_t row = 0; row < rows; ++row)
        input[row] = Key<T>((row * stride) % cardinality, prefix);
    std::vector<std::string_view> views;
    std::span<const Value> values;
    if constexpr (std::is_same_v<T, std::string>) {
        views.reserve(input.size());
        for (const auto& value : input) views.emplace_back(value);
        values = views;
    } else {
        values = input;
    }
    const ScalarBuildBatch<Value> batch{values, validity};
    const auto start = Clock::now();
    auto builder = BuilderRegistry<ScalarBuildInput<Value>>::Instance().Create(
        families::kInverted, Params<T>(mode, root));
    ASSERT_NE(builder, nullptr);
    auto artifact = std::move(*builder).Build({std::span(&batch, 1)});
    const auto build_ms = Milliseconds(start);
    const auto write_start = Clock::now();
    storage::IndexEntryDirectStreamWriter writer(
        std::make_shared<LocalOutputStream>((root / "index.v3").string()));
    artifact->Serialize(writer);
    writer.Finish();
    Report({{"phase", "build"},
            {"mode", mode},
            {"key_type", std::is_same_v<T, std::string> ? "string" : "int64"},
            {"key_prefix",
             std::is_same_v<T, std::string> ? std::string(prefix) : ""},
            {"rows", rows},
            {"cardinality", cardinality},
            {"build_ms", build_ms},
            {"write_ms", Milliseconds(write_start)},
            {"artifact_bytes", std::filesystem::file_size(root / "index.v3")},
            {"baseline_peak_rss_kib", baseline}});
}

// Check every bitmap bit outside the timed query, using the source row formula.
template <typename T = int64_t>
void
Query(const std::filesystem::path& root,
      uint64_t rows,
      uint64_t cardinality,
      const std::string& mode,
      bool mmap,
      std::string_view prefix = kDefaultKeyPrefix,
      int repetitions = 2) {
    const auto baseline = PeakRssKiB();
    const auto start = Clock::now();
    const auto input =
        std::make_shared<CountingInput>((root / "index.v3").string());
    auto source = folly::coro::blockingWait(
        OpenPackedIndexStream(input,
                              0,
                              mode == "tantivy" ? 5 : 6,
                              false,
                              proto::common::LoadPriority::HIGH));
    if (mode == "tantivy") {
        ASSERT_TRUE(source.Metadata().contains(FILE_NAMES));
        ASSERT_FALSE(source.Metadata().contains("inverted_engine"));
    } else {
        ASSERT_EQ(source.Metadata().at(SCALAR_INDEX_ENGINE_VERSION), 6);
        ASSERT_EQ(source.Metadata().at("inverted_engine"), "avocet");
    }
    storage::LoadOptions options;
    options.params = Params<T>(mode, root);
    options.enable_mmap = mmap;
    auto index = LoaderRegistry::Instance()
                     .Lookup(families::kInverted)
                     .Load({OpenedIndexSource{std::move(source)},
                            options,
                            TestIndexCacheConfig()});
    auto owner = index->CreateReader(nullptr);
    ASSERT_EQ(owner->Count(), rows);
    using Value =
        std::conditional_t<std::is_same_v<T, std::string>, std::string_view, T>;
    const auto& reader =
        dynamic_cast<const IScalarPredicateReader<Value>&>(*owner);
    Report({{"phase", "load"},
            {"mode", mode},
            {"key_type", std::is_same_v<T, std::string> ? "string" : "int64"},
            {"key_prefix",
             std::is_same_v<T, std::string> ? std::string(prefix) : ""},
            {"mmap", mmap},
            {"load_ms", Milliseconds(start)},
            {"source_read_at_calls", input->calls.load()},
            {"source_read_at_bytes", input->bytes.load()},
            {"baseline_peak_rss_kib", baseline}});
    const auto stride = Stride(cardinality);
    const auto point_ordinal = cardinality / 2;
    const auto upper_ordinal = std::min(cardinality, point_ordinal + 512);
    const T point_storage = Key<T>(point_ordinal, prefix);
    const T missing_storage = Key<T>(cardinality, prefix);
    const T upper_storage = Key<T>(upper_ordinal, prefix);
    const Value point = point_storage, missing = missing_storage,
                upper = upper_storage;
    const std::array<T, 2> member_storage{Key<T>(0, prefix),
                                          Key<T>(cardinality - 1, prefix)};
    const std::array<Value, 2> members{member_storage[0], member_storage[1]};
    const std::array<const char*, 5> names{
        "point", "missing", "membership", "narrow", "all"};
    for (size_t query = 0; query < names.size(); ++query) {
        for (int repeat = 0; repeat < repetitions; ++repeat) {
            const auto calls = input->calls.load(), bytes = input->bytes.load();
            const auto begin = Clock::now();
            auto actual = [&]() -> TargetBitmap {
                switch (query) {
                    case 0:
                        return reader.In(1, &point);
                    case 1:
                        return reader.In(1, &missing);
                    case 2:
                        return reader.In(2, members.data());
                    case 3:
                        return reader.Range(point, true, upper, false);
                    default:
                        return reader.Range(Key<T>(0, prefix),
                                            CompareOp::GreaterEqual);
                }
            }();
            const auto query_ms = Milliseconds(begin);
            ASSERT_EQ(actual.size(), rows);
            for (uint64_t row = 0; row < rows; ++row) {
                const auto key = (row * stride) % cardinality;
                const bool expected =
                    query == 0   ? key == point_ordinal
                    : query == 1 ? false
                    : query == 2 ? key == 0 || key == cardinality - 1
                    : query == 3 ? key >= point_ordinal && key < upper_ordinal
                                 : true;
                ASSERT_EQ(actual[row], expected)
                    << "mode=" << mode << " query=" << names[query]
                    << " row=" << row;
            }
            Report({{"phase", "query"},
                    {"query", names[query]},
                    {"repeat", repeat},
                    {"query_ms", query_ms},
                    {"source_read_at_calls", input->calls.load() - calls},
                    {"source_read_at_bytes", input->bytes.load() - bytes},
                    {"matches", actual.count()}});
        }
    }
}

// Every request owns its context and Reader while sharing one loaded index.
template <typename T>
void
ConcurrentQuery(const std::filesystem::path& root,
                uint64_t rows,
                uint64_t cardinality,
                const std::string& mode,
                bool mmap,
                bool async) {
    SCOPED_TRACE(::testing::Message()
                 << mode << " mmap=" << mmap << " async=" << async);
    using Value =
        std::conditional_t<std::is_same_v<T, std::string>, std::string_view, T>;
    const auto input =
        std::make_shared<CountingInput>((root / "index.v3").string());
    auto source = folly::coro::blockingWait(
        OpenPackedIndexStream(input,
                              0,
                              mode == "tantivy" ? 5 : 6,
                              async,
                              proto::common::LoadPriority::HIGH));
    storage::LoadOptions options;
    options.params = Params<T>(mode, root);
    options.enable_mmap = mmap;
    auto index = LoaderRegistry::Instance()
                     .Lookup(families::kInverted)
                     .Load({OpenedIndexSource{std::move(source)},
                            options,
                            TestIndexCacheConfig()});
    const auto loaded_reads = input->calls.load();
    std::weak_ptr<IIndex> lifetime = index;
    constexpr size_t workers = 4;
    std::array<OpContext, workers> contexts;
    std::array<IIndexReaderBasePtr, workers> owners;
    for (size_t i = 0; i < workers; ++i) {
        contexts[i].runtime_load_priority = i % 2;
        owners[i] = index->CreateReader(&contexts[i]);
        ASSERT_NE(owners[i], nullptr);
        ASSERT_EQ(owners[i]->Count(), rows);
    }
    folly::CancellationSource cancellation;
    OpContext cancelled_context(cancellation.getToken());
    auto cancelled_owner = index->CreateReader(&cancelled_context);
    EXPECT_EQ(input->calls.load(), loaded_reads);
    std::barrier start(static_cast<std::ptrdiff_t>(workers + 1));
    std::array<std::future<void>, workers> queries;
    const auto stride = Stride(cardinality);
    for (size_t worker = 0; worker < workers; ++worker) {
        queries[worker] = std::async(
            std::launch::async, [&, worker, owner = std::move(owners[worker])] {
                start.arrive_and_wait();
                const auto& reader =
                    dynamic_cast<const IScalarPredicateReader<Value>&>(*owner);
                const auto& nulls = dynamic_cast<const INullReader&>(*owner);
                for (size_t iteration = 0; iteration < 24; ++iteration) {
                    const auto lower =
                        (worker * 971 + iteration * 137) % (cardinality - 33);
                    const std::array<T, 4> storage{Key<T>(lower),
                                                   Key<T>(lower + 17),
                                                   Key<T>(lower),
                                                   Key<T>(cardinality)};
                    const std::array<Value, 4> keys{
                        storage[0], storage[1], storage[2], storage[3]};
                    const T upper_storage = Key<T>(lower + 31);
                    const Value upper = upper_storage;
                    const size_t kind = iteration % 6;
                    const auto actual = [&]() -> TargetBitmap {
                        switch (kind) {
                            case 0:
                                return reader.In(keys.size(), keys.data());
                            case 1:
                                return reader.NotIn(keys.size(), keys.data());
                            case 2:
                                return reader.Range(
                                    keys[0], true, upper, false);
                            case 3:
                                return reader.Range(keys[0],
                                                    CompareOp::NotEqual);
                            case 4:
                                return nulls.IsNull();
                            default:
                                return nulls.IsNotNull();
                        }
                    }();
                    ASSERT_EQ(actual.size(), rows);
                    for (size_t row = 0; row < rows; ++row) {
                        const auto key = (row * stride) % cardinality;
                        const bool valid = row % 17 != 0;
                        const bool member = key == lower || key == lower + 17;
                        const bool expected =
                            kind == 4
                                ? !valid
                                : valid && (kind == 0   ? member
                                            : kind == 1 ? !member
                                            : kind == 2 ? key >= lower &&
                                                              key < lower + 31
                                            : kind == 3 ? key != lower
                                                        : true);
                        ASSERT_EQ(actual[row], expected)
                            << "worker=" << worker << " iteration=" << iteration
                            << " row=" << row;
                    }
                }
            });
    }
    index.reset();
    EXPECT_FALSE(lifetime.expired());
    start.arrive_and_wait();
    if (mode != "tantivy") {
        cancellation.requestCancellation();
        const T key_storage = Key<T>(0);
        const Value key = key_storage;
        try {
            dynamic_cast<const IScalarPredicateReader<Value>&>(*cancelled_owner)
                .In(1, &key);
            ADD_FAILURE() << "cancelled native Reader returned successfully";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FollyCancel);
        }
    }
    cancelled_owner.reset();
    for (auto& query : queries) query.get();
    EXPECT_TRUE(lifetime.expired());
    if (mode == "resident")
        EXPECT_EQ(input->calls.load(), loaded_reads);
    if (mode == AVOCET_TEST_BACKEND_ID)
        EXPECT_GT(input->calls.load(), loaded_reads);
}

// Reopen one nullable packed artifact for every backing and I/O mode.
template <typename T>
void
ConcurrentCorpus() {
    constexpr size_t rows = 8193, cardinality = 4096;
    std::vector<uint8_t> valid((rows + 7) / 8, 0xff);
    for (size_t row = 0; row < rows; row += 17)
        valid[row / 8] &= ~(uint8_t{1} << (row % 8));
    for (const std::string mode :
         milvus::index::test::AvocetTestBackendIds("tantivy")) {
        auto root = storage::LocalDirectory::CreateOwned(
            "/tmp", "inverted-concurrent-XXXXXX", "concurrent packed Readers");
        ASSERT_NO_FATAL_FAILURE(
            Build<T>(root->Path(),
                     rows,
                     cardinality,
                     mode,
                     kDefaultKeyPrefix,
                     ValidityView::FromPacked(valid.data())));
        for (const bool mmap : {false, true})
            for (const bool async : {false, true})
                ASSERT_NO_FATAL_FAILURE(ConcurrentQuery<T>(
                    root->Path(), rows, cardinality, mode, mmap, async));
    }
}

TEST(InvertedHostComparison, ConcurrentNumericReaders) {
    ASSERT_NO_FATAL_FAILURE(ConcurrentCorpus<int64_t>());
}

TEST(InvertedHostComparison, ConcurrentStringReaders) {
    ASSERT_NO_FATAL_FAILURE(ConcurrentCorpus<std::string>());
}

// Explicit scale runs use a driver-owned directory, retained for inspection.
nlohmann::json
ReadFixture(std::filesystem::path& root) {
    const auto* path = std::getenv("AVOCET_HOST_BENCH_ROOT");
    if (!path || !*path)
        throw std::runtime_error("AVOCET_HOST_BENCH_ROOT is required");
    root = path;
    std::ifstream input(root / "fixture.json");
    const auto fixture = nlohmann::json::parse(input);
    const auto rows = fixture.at("rows").get<uint64_t>();
    const auto cardinality = fixture.at("cardinality").get<uint64_t>();
    const auto mode = fixture.at("mode").get<std::string>();
    const auto key_type = fixture.value("key_type", "int64");
    const auto repetitions = fixture.value("query_repeats", uint64_t{2});
    if (rows == 0 || rows > UINT32_MAX || cardinality == 0 ||
        cardinality > rows ||
        (mode != "tantivy" && mode != "resident" &&
         mode != AVOCET_TEST_BACKEND_ID) ||
        (key_type != "int64" && key_type != "string") || repetitions < 2 ||
        repetitions > std::numeric_limits<int>::max())
        throw std::runtime_error("invalid benchmark fixture");
    return fixture;
}

TEST(InvertedHostComparison, SmallCorpus) {
    for (const std::string mode :
         milvus::index::test::AvocetTestBackendIds("tantivy")) {
        auto root = storage::LocalDirectory::CreateOwned(
            "/tmp", "inverted-compare-XXXXXX", "numeric comparison");
        ASSERT_NO_FATAL_FAILURE(Build(root->Path(), 4097, 997, mode));
        for (const bool mmap : {false, true})
            ASSERT_NO_FATAL_FAILURE(Query(root->Path(), 4097, 997, mode, mmap));
    }
}

TEST(InvertedHostComparison, StringCorpus) {
    for (const std::string mode :
         milvus::index::test::AvocetTestBackendIds("tantivy")) {
        auto root = storage::LocalDirectory::CreateOwned(
            "/tmp", "inverted-string-compare-XXXXXX", "string comparison");
        ASSERT_NO_FATAL_FAILURE(
            Build<std::string>(root->Path(), 4097, 997, mode));
        for (const bool mmap : {false, true})
            ASSERT_NO_FATAL_FAILURE(
                Query<std::string>(root->Path(), 4097, 997, mode, mmap));
    }
}

TEST(InvertedHostComparison, UnicodeCorpus) {
    constexpr std::string_view prefix = "租户/华东/目录/分类/😀/";
    ASSERT_EQ(Key<std::string>(42, prefix),
              "租户/华东/目录/分类/😀/00000000000000000042");
    for (const std::string mode :
         milvus::index::test::AvocetTestBackendIds("tantivy")) {
        auto root = storage::LocalDirectory::CreateOwned(
            "/tmp", "inverted-unicode-compare-XXXXXX", "Unicode comparison");
        ASSERT_NO_FATAL_FAILURE(
            Build<std::string>(root->Path(), 4097, 997, mode, prefix));
        for (const bool mmap : {false, true})
            ASSERT_NO_FATAL_FAILURE(Query<std::string>(
                root->Path(), 4097, 997, mode, mmap, prefix));
    }
}

TEST(InvertedHostComparison, DISABLED_Build) {
    std::filesystem::path root;
    const auto fixture = ReadFixture(root);
    if (fixture.value("key_type", "int64") == "string")
        Build<std::string>(
            root,
            fixture.at("rows"),
            fixture.at("cardinality"),
            fixture.at("mode"),
            fixture.value("key_prefix", std::string(kDefaultKeyPrefix)));
    else
        Build(root,
              fixture.at("rows"),
              fixture.at("cardinality"),
              fixture.at("mode"));
}

TEST(InvertedHostComparison, DISABLED_Query) {
    std::filesystem::path root;
    const auto fixture = ReadFixture(root);
    const auto* mmap = std::getenv("AVOCET_HOST_BENCH_MMAP");
    ASSERT_TRUE(mmap && (std::string_view(mmap) == "0" ||
                         std::string_view(mmap) == "1"));
    if (fixture.value("key_type", "int64") == "string")
        Query<std::string>(
            root,
            fixture.at("rows"),
            fixture.at("cardinality"),
            fixture.at("mode"),
            std::string_view(mmap) == "1",
            fixture.value("key_prefix", std::string(kDefaultKeyPrefix)),
            fixture.value("query_repeats", 2));
    else
        Query(root,
              fixture.at("rows"),
              fixture.at("cardinality"),
              fixture.at("mode"),
              std::string_view(mmap) == "1",
              kDefaultKeyPrefix,
              fixture.value("query_repeats", 2));
}

// Explicit integration check: only unique objects in a dedicated test bucket are mutated.
template <typename T>
void
S3FailureRecovery() {
    const auto required = [](const char* name) {
        const auto* value = std::getenv(name);
        if (!value || !*value)
            throw std::runtime_error(std::string(name) + " is required");
        return std::string(value);
    };
    milvus_storage::ArrowFileSystemConfig config;
    config.storage_type = "remote";
    config.address = required("AVOCET_S3_ENDPOINT");
    config.bucket_name = required("AVOCET_S3_BUCKET");
    config.access_key_id = required("MINIO_ACCESS_KEY");
    config.access_key_value = required("MINIO_SECRET_KEY");
    ASSERT_TRUE(config.bucket_name.starts_with("avocet-"));
    const auto filesystem = milvus_storage::CreateArrowFileSystem(config);
    ASSERT_TRUE(filesystem.ok()) << filesystem.status();
    const auto fs = *filesystem;
    // Keep the compressed string dictionary larger than one cold-read slice.
    constexpr uint64_t cardinality =
        std::is_same_v<T, std::string> ? 131072 : 65536;
    constexpr uint64_t rows = cardinality * 2;
    for (const std::string mode : milvus::index::test::AvocetTestBackendIds()) {
        auto root = storage::LocalDirectory::CreateOwned(
            "/tmp", "avocet-s3-fault-XXXXXX", "S3 failure recovery");
        const std::filesystem::path path = root->Path();
        ASSERT_NO_FATAL_FAILURE(Build<T>(path, rows, cardinality, mode));
        std::ifstream file(path / "index.v3", std::ios::binary);
        const std::string original{std::istreambuf_iterator<char>(file), {}};
        ASSERT_FALSE(original.empty());
        auto local = storage::PackedIndexFile::Open(
            std::make_shared<LocalInputStream>((path / "index.v3").string()));
        const auto directory_offset =
            std::get<storage::PlainEntrySource>(
                local->Directory().At(AVOCET_INDEX_DIRECTORY).source)
                .remote_offset;
        const auto& dictionary = local->Directory().At(AVOCET_DICTIONARY);
        const auto dictionary_offset =
            std::get<storage::PlainEntrySource>(dictionary.source)
                .remote_offset;
        const auto dictionary_size = dictionary.plaintext_size;
        local.reset();
        auto corrupted = original;
        corrupted.at(directory_offset) ^= 1;
        const auto prefix = "files/" + path.filename().string();
        const auto info = fs->GetFileInfo(prefix);
        ASSERT_TRUE(info.ok()) << info.status();
        ASSERT_EQ(info->type(), arrow::fs::FileType::NotFound);
        ASSERT_TRUE(fs->CreateDir(prefix).ok());
        auto cleanup = folly::makeGuard([&] {
            const auto status = fs->DeleteDir(prefix);
            EXPECT_TRUE(status.ok()) << status;
        });
        for (const bool mmap : {false, true}) {
            SCOPED_TRACE(::testing::Message() << mode << " mmap=" << mmap);
            const auto key = prefix + (mmap ? "/mmap.v3" : "/memory.v3");
            const auto open = [&] {
                return folly::coro::blockingWait(
                    storage::RemoteInputStream::OpenAsync(fs, key));
            };
            ExpectSegcoreError(ObjectNotExist, [&] { (void)open(); });
            ASSERT_FALSE(::testing::Test::HasFailure());
            auto cleanup_file = folly::makeGuard([&] {
                const auto status = fs->DeleteFile(key);
                EXPECT_TRUE(status.ok()) << status;
            });
            const auto upload = [&](const std::string& bytes) {
                auto result = fs->OpenOutputStream(key);
                ASSERT_TRUE(result.ok()) << result.status();
                auto output = *result;
                ASSERT_TRUE(output->Write(bytes.data(), bytes.size()).ok());
                ASSERT_TRUE(output->Close().ok());
            };
            const auto load = [&] {
                auto source = folly::coro::blockingWait(OpenPackedIndexStream(
                    open(), 0, 6, true, proto::common::LoadPriority::HIGH));
                storage::LoadOptions options;
                options.params = Params<T>(mode, root->Path());
                options.enable_mmap = mmap;
                return LoaderRegistry::Instance()
                    .Lookup(families::kInverted)
                    .Load({OpenedIndexSource{std::move(source)},
                           options,
                           TestIndexCacheConfig()});
            };
            ASSERT_NO_FATAL_FAILURE(upload(corrupted));
            ExpectSegcoreError(DataFormatBroken, [&] { (void)load(); });
            ASSERT_FALSE(::testing::Test::HasFailure());
            ASSERT_NO_FATAL_FAILURE(upload(original));
            auto index = load();
            auto owner = index->CreateReader(nullptr);
            ASSERT_EQ(owner->Count(), rows);
            constexpr size_t workers = 4;
            std::array<OpContext, workers> contexts;
            std::array<IIndexReaderBasePtr, workers> concurrent_owners;
            for (size_t i = 0; i < workers; ++i)
                concurrent_owners[i] = index->CreateReader(&contexts[i]);
            using Value = std::conditional_t<std::is_same_v<T, std::string>,
                                             std::string_view,
                                             T>;
            const auto& reader =
                dynamic_cast<const IScalarPredicateReader<Value>&>(*owner);
            const T point_storage = Key<T>(0);
            const Value point = point_storage;
            const auto stride = Stride(cardinality);
            const auto check = [&](const IScalarPredicateReader<Value>& target,
                                   uint64_t ordinal = 0) {
                const T key_storage = Key<T>(ordinal);
                const Value key = key_storage;
                const auto actual = target.In(1, &key);
                ASSERT_EQ(actual.size(), rows);
                for (uint64_t row = 0; row < rows; ++row)
                    ASSERT_EQ(actual[row],
                              (row * stride) % cardinality == ordinal)
                        << row;
            };
            const auto concurrent_check = [&](bool missing) {
                std::barrier start(static_cast<std::ptrdiff_t>(workers));
                std::array<std::future<void>, workers> queries;
                for (size_t worker = 0; worker < workers; ++worker) {
                    queries[worker] =
                        std::async(std::launch::async, [&, worker] {
                            const auto& target = dynamic_cast<
                                const IScalarPredicateReader<Value>&>(
                                *concurrent_owners[worker]);
                            for (size_t attempt = 0; attempt < 4; ++attempt) {
                                // First contend for one cold key, then read separate regions.
                                const auto ordinal =
                                    attempt < 2
                                        ? 0
                                        : worker * (cardinality / 4) + 17;
                                start.arrive_and_wait();
                                if (missing && mode == AVOCET_TEST_BACKEND_ID) {
                                    const T key_storage = Key<T>(ordinal);
                                    const Value key = key_storage;
                                    ExpectSegcoreError(ObjectNotExist, [&] {
                                        (void)target.In(1, &key);
                                    });
                                } else {
                                    EXPECT_NO_THROW(check(target, ordinal));
                                }
                            }
                        });
                }
                for (auto& query : queries) query.get();
            };
            ASSERT_TRUE(fs->DeleteFile(key).ok());
            concurrent_check(true);
            ASSERT_FALSE(::testing::Test::HasFailure());
            if (mode == AVOCET_TEST_BACKEND_ID) {
                // Failed cold cache loads must not become empty hits or poison the Reader.
                for (int attempt = 0; attempt < 2; ++attempt)
                    ExpectSegcoreError(ObjectNotExist,
                                       [&] { (void)reader.In(1, &point); });
                ASSERT_FALSE(::testing::Test::HasFailure());
            } else {
                ASSERT_NO_FATAL_FAILURE(check(reader));
            }
            ASSERT_NO_FATAL_FAILURE(upload(original));
            concurrent_check(false);
            ASSERT_FALSE(::testing::Test::HasFailure());
            ASSERT_NO_FATAL_FAILURE(check(reader));
            ASSERT_NO_FATAL_FAILURE(check(reader));
            if constexpr (std::is_same_v<T, std::string>) {
                auto broken_body = original;
                if (mode == AVOCET_TEST_BACKEND_ID) {
                    // Keep the directory/CRC intact; the first query reads only one slice.
                    ASSERT_GT(dictionary_size, 1024 * 1024);
                    ASSERT_EQ(
                        static_cast<uint8_t>(original.at(dictionary_offset)),
                        2);
                    for (size_t i = 4; i < 8; ++i)
                        broken_body.at(dictionary_offset + i) = 0;
                } else {
                    broken_body.at(dictionary_offset) ^= 1;
                }
                ASSERT_NO_FATAL_FAILURE(upload(broken_body));
                if (mode == "resident") {
                    ExpectSegcoreError(DataFormatBroken, [&] { (void)load(); });
                } else {
                    auto broken_index = load();
                    const auto broken_owner =
                        broken_index->CreateReader(nullptr);
                    const auto& broken_reader =
                        dynamic_cast<const IScalarPredicateReader<Value>&>(
                            *broken_owner);
                    for (int attempt = 0; attempt < 2; ++attempt)
                        ExpectSegcoreError(DataFormatBroken, [&] {
                            try {
                                (void)broken_reader.In(1, &point);
                            } catch (const SegcoreError& error) {
                                EXPECT_NE(
                                    std::string_view(error.what())
                                        .find(
                                            "Avocet prefix extent is invalid"),
                                    std::string_view::npos);
                                throw;
                            }
                        });
                }
                ASSERT_FALSE(::testing::Test::HasFailure());
                ASSERT_NO_FATAL_FAILURE(upload(original));
                // Corrupt bytes may already be cached; recovery reopens the immutable artifact.
                auto restored_index = load();
                const auto restored_owner =
                    restored_index->CreateReader(nullptr);
                const auto& restored_reader =
                    dynamic_cast<const IScalarPredicateReader<Value>&>(
                        *restored_owner);
                ASSERT_NO_FATAL_FAILURE(check(restored_reader));
                std::cout << "S3_BODY_RECOVERY string " << mode
                          << " mmap=" << mmap << " corrupt/reopen passed\n"
                          << std::flush;
            }
            std::cout << "S3_RECOVERY "
                      << (std::is_same_v<T, std::string> ? "string " : "int64 ")
                      << mode << " mmap=" << mmap
                      << " missing/corrupt/restore passed\n"
                      << std::flush;
        }
    }
}
TEST(InvertedHostComparison, DISABLED_S3FailureRecovery) {
    ASSERT_NO_FATAL_FAILURE(S3FailureRecovery<int64_t>());
    ASSERT_NO_FATAL_FAILURE(S3FailureRecovery<std::string>());
}

}  // namespace
}  // namespace milvus::index::test
