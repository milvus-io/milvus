#include <algorithm>
#include <arrow/io/memory.h>
#include <boost/filesystem.hpp>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <gtest/gtest.h>
#include <limits>
#include <memory>
#include <string>
#include <sys/mman.h>
#include <unistd.h>
#include <utility>
#include <vector>

#include "index/IndexFactory.h"
#include "index/StringIndexSort.h"
#include "milvus-storage/filesystem/fs.h"
#include "pb/plan.pb.h"
#include "storage/ChunkManager.h"
#include "storage/FileManager.h"
#include "storage/IndexEntryDirectStreamWriter.h"
#include "storage/IndexEntryReader.h"
#include "storage/RemoteInputStream.h"
#include "storage/RemoteOutputStream.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "test_utils/Constants.h"
#include "test_utils/indexbuilder_test_utils.h"

constexpr int64_t nb = 100;

namespace milvus {
namespace index {
class StringIndexBaseTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        strs = GenStrArr(nb);
        *str_arr.mutable_data() = {strs.begin(), strs.end()};
    }

 protected:
    std::vector<std::string> strs;
    schemapb::StringArray str_arr;
};

class StringIndexSortTest : public StringIndexBaseTest {};

namespace {

struct StringSortMembershipLoadFixture {
    explicit StringSortMembershipLoadFixture(std::string test_name)
        : root_path(TestLocalPath + "/" + std::move(test_name)) {
        std::filesystem::remove_all(root_path);
        storage::StorageConfig storage_config;
        storage_config.storage_type = "local";
        storage_config.root_path = root_path;
        chunk_manager = storage::CreateChunkManager(storage_config);
        fs = storage::InitArrowFileSystem(storage_config);

        field_schema.set_data_type(proto::schema::DataType::String);
        field_meta = storage::FieldDataMeta{1, 2, 3, 101, field_schema};
        index_meta = storage::IndexMeta{3, 101, 1000, 10000};
        ctx = storage::FileManagerContext(
            field_meta, index_meta, chunk_manager, fs);
    }

    ~StringSortMembershipLoadFixture() {
        std::filesystem::remove_all(root_path);
    }

    std::string root_path;
    proto::schema::FieldSchema field_schema;
    storage::FieldDataMeta field_meta;
    storage::IndexMeta index_meta;
    storage::ChunkManagerPtr chunk_manager;
    milvus_storage::ArrowFileSystemPtr fs;
    storage::FileManagerContext ctx;
};

std::vector<std::string>
StringMembershipRows() {
    std::vector<std::string> rows{"",
                                  "a",
                                  "aa",
                                  "ab",
                                  std::string("a\0b", 3),
                                  std::string("a\0c", 3),
                                  "\x80",
                                  "\xff",
                                  "\xe4\xb8\xad\xe6\x96\x87",
                                  std::string(8192, 'x'),
                                  std::string(8192, 'x') + "a",
                                  std::string(8192, 'x') + "b"};
    for (size_t i = 0; i < 129; ++i) {
        rows.push_back("prefix/" + std::to_string(i % 31));
    }
    std::reverse(rows.begin(), rows.end());
    return rows;
}

void
CheckStringMembership(StringIndexSort& index,
                      const std::vector<std::string>& rows,
                      const bool* valid) {
    std::vector<std::vector<std::string>> queries{
        {},
        {""},
        {"absent"},
        {"a", "a", "aa", "missing"},
        rows,
        {std::string("a\0b", 3), std::string("a\0d", 3), "\x80", "\xff"},
        {std::string(8192, 'x'), std::string(8192, 'x') + "c"},
        std::vector<std::string>(512, "prefix/3")};
    auto sorted = rows;
    std::sort(sorted.begin(), sorted.end());
    queries.push_back(sorted);
    std::reverse(sorted.begin(), sorted.end());
    queries.push_back(sorted);
    ASSERT_EQ(index.Count(), rows.size());
    for (const auto& query : queries) {
        SCOPED_TRACE("query size=" + std::to_string(query.size()));
        const auto original = query;
        const auto* values = query.empty() ? nullptr : query.data();
        const auto in = index.In(query.size(), values);
        const auto not_in = index.NotIn(query.size(), values);
        ASSERT_EQ(in.size(), rows.size());
        ASSERT_EQ(not_in.size(), rows.size());
        for (size_t row = 0; row < rows.size(); ++row) {
            const bool hit =
                std::find(query.begin(), query.end(), rows[row]) != query.end();
            const bool is_valid = !valid || valid[row];
            ASSERT_EQ(in[row], is_valid && hit) << "row=" << row;
            ASSERT_EQ(not_in[row], is_valid && !hit) << "row=" << row;
        }
        EXPECT_EQ(query, original);
    }
}

}  // namespace

TEST(StringIndexSortMembershipTest, ScanOracleAndInputImmutability) {
    for (size_t n : {1, 63, 64, 65, 129, 141}) {
        auto rows = StringMembershipRows();
        rows.resize(n);
        for (int null_mode : {0, 1, 2}) {
            auto valid = std::make_unique<bool[]>(n);
            for (size_t i = 0; i < n; ++i) {
                valid[i] = null_mode == 0 || (null_mode == 1 && i % 3 != 0);
            }
            const bool* validity = null_mode == 0 ? nullptr : valid.get();
            StringIndexSort index;
            index.Build(n, rows.data(), validity);
            CheckStringMembership(index, rows, validity);
        }
    }
}

TEST(StringIndexSortMembershipTest, LegacyAndPackedReloads) {
    StringSortMembershipLoadFixture fixture("string_sort_membership_reload");
    const auto rows = StringMembershipRows();
    auto valid = std::make_unique<bool[]>(rows.size());
    for (bool all_null : {false, true}) {
        SCOPED_TRACE("all_null=" + std::to_string(all_null));
        for (size_t i = 0; i < rows.size(); ++i) {
            valid[i] = !all_null && i % 3 != 0;
        }
        StringIndexSort built(fixture.ctx);
        built.Build(rows.size(), rows.data(), valid.get());
        const auto stats = built.UploadUnified({});
        for (bool mmap : {false, true}) {
            SCOPED_TRACE("mmap=" + std::to_string(mmap));
            Config config;
            if (mmap) {
                config[MMAP_FILE_PATH] = fixture.root_path + "/mmap/membership";
            }
            config[milvus::LOAD_PRIORITY] = proto::common::LoadPriority::HIGH;
            config[INDEX_FILES] = stats->GetIndexFiles();
            StringIndexSort loaded(fixture.ctx);
            loaded.LoadUnified(config);
            CheckStringMembership(loaded, rows, valid.get());
            StringIndexSort legacy(fixture.ctx);
            legacy.Load(built.Serialize({}), config);
            CheckStringMembership(legacy, rows, valid.get());
        }
    }
}

TEST_F(StringIndexSortTest, ConstructorMemory) {
    Config config;
    auto index = milvus::index::CreateStringIndexSort({});
    ASSERT_NE(index, nullptr);
}

TEST_F(StringIndexSortTest, ConstructorMmap) {
    Config config;
    config["mmap_file_path"] = TestLocalPath + "milvus_test";
    auto index = milvus::index::CreateStringIndexSort({});
    ASSERT_NE(index, nullptr);
}

TEST_F(StringIndexSortTest, BuildMemory) {
    Config config;
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(strs.size(), strs.data());
    ASSERT_EQ(index->Count(), nb);
}

TEST_F(StringIndexSortTest, BuildMmap) {
    Config config;
    config["mmap_file_path"] = TestLocalPath + "milvus_test";
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(strs.size(), strs.data());
    ASSERT_EQ(index->Count(), nb);
}

TEST_F(StringIndexSortTest, InMemory) {
    Config config;
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(nb, strs.data());

    // Test with all strings
    auto bitset = index->In(strs.size(), strs.data());
    ASSERT_EQ(bitset.size(), strs.size());
    ASSERT_EQ(bitset.count(), strs.size());

    // Test with subset
    std::vector<std::string> subset = {strs[0], strs[10], strs[20]};
    auto subset_bitset = index->In(subset.size(), subset.data());
    ASSERT_EQ(subset_bitset.size(), strs.size());
    ASSERT_EQ(subset_bitset.count(), 3);
    ASSERT_TRUE(subset_bitset[0]);
    ASSERT_TRUE(subset_bitset[10]);
    ASSERT_TRUE(subset_bitset[20]);
}

TEST_F(StringIndexSortTest, InMmap) {
    Config config;
    config["mmap_file_path"] = TestLocalPath + "milvus_test";
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(nb, strs.data());

    auto bitset = index->In(strs.size(), strs.data());
    ASSERT_EQ(bitset.size(), strs.size());
    ASSERT_EQ(bitset.count(), strs.size());
}

TEST_F(StringIndexSortTest, NotInMemory) {
    Config config;
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(nb, strs.data());

    auto bitset = index->NotIn(strs.size(), strs.data());
    ASSERT_EQ(bitset.size(), strs.size());
    ASSERT_EQ(bitset.count(), 0);

    // Test with non-existing strings
    std::vector<std::string> non_existing = {"non_existing_1",
                                             "non_existing_2"};
    auto non_existing_bitset =
        index->NotIn(non_existing.size(), non_existing.data());
    ASSERT_EQ(non_existing_bitset.size(), strs.size());
    ASSERT_EQ(non_existing_bitset.count(), strs.size());
}

TEST_F(StringIndexSortTest, RangeMemory) {
    Config config;
    auto index = milvus::index::CreateStringIndexSort({});

    // Build with sorted strings for predictable range tests
    std::vector<std::string> sorted_strs = {
        "a", "b", "c", "d", "e", "f", "g", "h", "i", "j"};
    index->Build(sorted_strs.size(), sorted_strs.data());

    // Test LessThan
    auto bitset = index->Range("d", OpType::LessThan);
    ASSERT_EQ(bitset.count(), 3);  // a, b, c

    // Test LessEqual
    auto bitset2 = index->Range("d", OpType::LessEqual);
    ASSERT_EQ(bitset2.count(), 4);  // a, b, c, d

    // Test GreaterThan
    auto bitset3 = index->Range("g", OpType::GreaterThan);
    ASSERT_EQ(bitset3.count(), 3);  // h, i, j

    // Test GreaterEqual
    auto bitset4 = index->Range("g", OpType::GreaterEqual);
    ASSERT_EQ(bitset4.count(), 4);  // g, h, i, j
}

TEST_F(StringIndexSortTest, RangeBetweenMemory) {
    Config config;
    auto index = milvus::index::CreateStringIndexSort({});

    std::vector<std::string> sorted_strs = {
        "a", "b", "c", "d", "e", "f", "g", "h", "i", "j"};
    index->Build(sorted_strs.size(), sorted_strs.data());

    // Test inclusive range
    auto bitset = index->Range("c", true, "g", true);
    ASSERT_EQ(bitset.count(), 5);  // c, d, e, f, g

    // Test exclusive range
    auto bitset2 = index->Range("c", false, "g", false);
    ASSERT_EQ(bitset2.count(), 3);  // d, e, f

    // Test mixed
    auto bitset3 = index->Range("c", true, "g", false);
    ASSERT_EQ(bitset3.count(), 4);  // c, d, e, f
}

TEST_F(StringIndexSortTest, PrefixMatchMemory) {
    Config config;
    auto index = milvus::index::CreateStringIndexSort({});

    std::vector<std::string> test_strs = {
        "apple", "application", "apply", "banana", "band", "cat"};
    index->Build(test_strs.size(), test_strs.data());

    auto bitset = index->PrefixMatch("app");
    ASSERT_EQ(bitset.count(), 3);  // apple, application, apply

    auto bitset2 = index->PrefixMatch("ban");
    ASSERT_EQ(bitset2.count(), 2);  // banana, band

    auto bitset3 = index->PrefixMatch("cat");
    ASSERT_EQ(bitset3.count(), 1);  // cat

    auto bitset4 = index->PrefixMatch("dog");
    ASSERT_EQ(bitset4.count(), 0);  // none
}

TEST_F(StringIndexSortTest, PrefixMatchMmap) {
    Config config;
    config["mmap_file_path"] = TestLocalPath + "milvus_test";
    auto index = milvus::index::CreateStringIndexSort({});

    std::vector<std::string> test_strs = {
        "apple", "application", "apply", "banana", "band", "cat"};
    index->Build(test_strs.size(), test_strs.data());

    auto bitset = index->PrefixMatch("app");
    ASSERT_EQ(bitset.count(), 3);  // apple, application, apply
}

TEST_F(StringIndexSortTest, ReverseLookupMemory) {
    Config config;
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(strs.size(), strs.data());

    for (size_t i = 0; i < strs.size(); ++i) {
        auto result = index->Reverse_Lookup(i);
        ASSERT_TRUE(result.has_value());
        ASSERT_EQ(result.value(), strs[i]);
    }

    // Test invalid offset
    auto result = index->Reverse_Lookup(strs.size() + 100);
    ASSERT_FALSE(result.has_value());
}

TEST_F(StringIndexSortTest, ReverseLookupMmap) {
    Config config;
    config["mmap_file_path"] = TestLocalPath + "milvus_test";
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(strs.size(), strs.data());

    for (size_t i = 0; i < strs.size(); ++i) {
        auto result = index->Reverse_Lookup(i);
        ASSERT_TRUE(result.has_value());
        ASSERT_EQ(result.value(), strs[i]);
    }
}

TEST_F(StringIndexSortTest, SerializeDeserializeMemory) {
    Config config;
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(strs.size(), strs.data());

    // Serialize
    auto binary_set = index->Serialize(config);

    // Create new index and load
    auto new_index = milvus::index::CreateStringIndexSort({});
    new_index->Load(binary_set);

    // Verify data integrity
    ASSERT_EQ(new_index->Count(), strs.size());

    auto bitset = new_index->In(strs.size(), strs.data());
    ASSERT_EQ(bitset.count(), strs.size());

    for (size_t i = 0; i < strs.size(); ++i) {
        auto result = new_index->Reverse_Lookup(i);
        ASSERT_TRUE(result.has_value());
        ASSERT_EQ(result.value(), strs[i]);
    }
}

TEST_F(StringIndexSortTest, SerializeDeserializeMmap) {
    Config config;
    config["mmap_file_path"] = TestLocalPath + "milvus_test";
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(strs.size(), strs.data());

    // Serialize
    auto binary_set = index->Serialize(config);

    // Create new index and load
    auto new_index = milvus::index::CreateStringIndexSort({});
    new_index->Load(binary_set);

    // Verify data integrity
    ASSERT_EQ(new_index->Count(), strs.size());

    auto bitset = new_index->In(strs.size(), strs.data());
    ASSERT_EQ(bitset.count(), strs.size());
}

TEST_F(StringIndexSortTest, NullHandlingMemory) {
    Config config;
    auto index = milvus::index::CreateStringIndexSort({});

    std::unique_ptr<bool[]> valid(new bool[nb]);
    for (int i = 0; i < nb; i++) {
        valid[i] = (i % 2 == 0);  // Half are valid
    }

    index->Build(nb, strs.data(), valid.get());

    // Test IsNull
    auto null_bitset = index->IsNull();
    ASSERT_EQ(null_bitset.count(), nb / 2);

    // Test IsNotNull
    auto not_null_bitset = index->IsNotNull();
    ASSERT_EQ(not_null_bitset.count(), nb / 2);

    // Verify they are complementary
    for (size_t i = 0; i < nb; ++i) {
        ASSERT_NE(null_bitset[i], not_null_bitset[i]);
    }
}

TEST_F(StringIndexSortTest, NullHandlingMmap) {
    Config config;
    config["mmap_file_path"] = TestLocalPath + "milvus_test";
    auto index = milvus::index::CreateStringIndexSort({});

    std::unique_ptr<bool[]> valid(new bool[nb]);
    for (int i = 0; i < nb; i++) {
        valid[i] = (i % 2 == 0);
    }

    index->Build(nb, strs.data(), valid.get());

    auto null_bitset = index->IsNull();
    ASSERT_EQ(null_bitset.count(), nb / 2);

    auto not_null_bitset = index->IsNotNull();
    ASSERT_EQ(not_null_bitset.count(), nb / 2);
}

TEST_F(StringIndexSortTest, MmapLoadAfterSerialize) {
    // Step 1: Build index in memory and serialize
    Config build_config;
    auto index = milvus::index::CreateStringIndexSort({});

    std::vector<std::string> test_strs = {
        "apple",
        "banana",
        "cherry",
        "date",
        "elderberry",
        "fig",
        "grape",
        "honeydew",
        "kiwi",
        "lemon",
        "apple",
        "banana",
        "apple"  // Include duplicates
    };
    index->Build(test_strs.size(), test_strs.data());

    // Serialize the index
    auto binary_set = index->Serialize(build_config);

    // Step 2: Load with mmap configuration
    Config mmap_config;
    mmap_config[MMAP_FILE_PATH] =
        TestLocalPath + "test_string_index_sort_mmap.idx";

    auto mmap_index = milvus::index::CreateStringIndexSort({});
    mmap_index->Load(binary_set, mmap_config);

    // Step 3: Verify functionality with mmap loaded index
    // Test Count
    ASSERT_EQ(mmap_index->Count(), test_strs.size());

    // Test In operation
    std::vector<std::string> search_vals = {"apple", "grape", "lemon"};
    auto bitset = mmap_index->In(search_vals.size(), search_vals.data());
    ASSERT_EQ(bitset.count(),
              5);             // apple appears 3 times, grape once, lemon once
    ASSERT_TRUE(bitset[0]);   // apple
    ASSERT_TRUE(bitset[6]);   // grape
    ASSERT_TRUE(bitset[9]);   // lemon
    ASSERT_TRUE(bitset[10]);  // apple (duplicate)
    ASSERT_TRUE(bitset[12]);  // apple (duplicate)

    // Test NotIn operation
    std::vector<std::string> not_in_vals = {"orange", "pear"};
    auto not_bitset = mmap_index->NotIn(not_in_vals.size(), not_in_vals.data());
    ASSERT_EQ(not_bitset.count(),
              test_strs.size());  // All strings should be in result

    // Test Range operation
    auto range_bitset =
        mmap_index->Range("cherry", milvus::OpType::GreaterEqual);
    ASSERT_EQ(
        range_bitset.count(),
        8);  // cherry, date, elderberry, fig, grape, honeydew, kiwi, lemon

    // Test Range between
    auto range_between = mmap_index->Range("banana", true, "grape", true);
    ASSERT_EQ(range_between.count(),
              7);  // banana(2), cherry, date, elderberry, fig, grape

    // Test PrefixMatch
    std::vector<std::string> prefix_test_strs = {
        "app", "apple", "application", "banana", "band"};
    auto prefix_index = milvus::index::CreateStringIndexSort({});
    prefix_index->Build(prefix_test_strs.size(), prefix_test_strs.data());
    auto prefix_binary = prefix_index->Serialize(build_config);

    Config prefix_mmap_config;
    prefix_mmap_config[MMAP_FILE_PATH] = TestLocalPath + "test_prefix_mmap.idx";
    auto prefix_mmap_index = milvus::index::CreateStringIndexSort({});
    prefix_mmap_index->Load(prefix_binary, prefix_mmap_config);

    auto prefix_bitset = prefix_mmap_index->PrefixMatch("app");
    ASSERT_EQ(prefix_bitset.count(), 3);  // app, apple, application

    // Test Reverse_Lookup
    for (size_t i = 0; i < test_strs.size(); ++i) {
        auto result = mmap_index->Reverse_Lookup(i);
        ASSERT_TRUE(result.has_value());
        ASSERT_EQ(result.value(), test_strs[i]);
    }

    // Clean up temp files
    std::remove((TestLocalPath + "test_string_index_sort_mmap.idx").c_str());
    std::remove((TestLocalPath + "test_prefix_mmap.idx").c_str());
}

TEST_F(StringIndexSortTest, LoadWithoutAssembleMmap) {
    // Build and serialize index
    Config config;
    auto index = milvus::index::CreateStringIndexSort({});

    std::vector<std::string> test_strs = {
        "zebra", "apple", "monkey", "dog", "cat"};
    index->Build(test_strs.size(), test_strs.data());

    auto binary_set = index->Serialize(config);

    // Load without assemble using mmap
    Config mmap_config;
    mmap_config[MMAP_FILE_PATH] =
        TestLocalPath + "test_load_without_assemble.idx";

    auto mmap_index = milvus::index::CreateStringIndexSort({});
    mmap_index->LoadWithoutAssemble(binary_set, mmap_config);

    // Verify the index works correctly
    auto bitset = mmap_index->In(test_strs.size(), test_strs.data());
    ASSERT_EQ(bitset.count(), test_strs.size());

    // Test that all operations work
    auto range_bitset = mmap_index->Range("dog", milvus::OpType::LessEqual);
    ASSERT_EQ(range_bitset.count(), 3);  // apple, cat, dog

    // Clean up
    std::remove((TestLocalPath + "test_load_without_assemble.idx").c_str());
}

TEST_F(StringIndexSortTest, MmapLoadRemovesFilesOnParseFailure) {
    const auto mmap_path = TestLocalPath + "string-sort-raii-test";
    const auto mmap_meta_path = mmap_path + "-meta";
    std::filesystem::remove(mmap_path);
    std::filesystem::remove(mmap_meta_path);

    auto arrow_output = arrow::io::BufferOutputStream::Create().ValueOrDie();
    std::shared_ptr<arrow::io::OutputStream> arrow_output_base = arrow_output;
    auto output = std::make_shared<storage::RemoteOutputStream>(
        std::move(arrow_output_base));
    storage::IndexEntryDirectStreamWriter writer(output);
    writer.PutMeta("version", StringIndexSort::SERIALIZATION_VERSION);
    writer.PutMeta("num_rows", size_t{1});
    writer.PutMeta("is_nested", false);
    const uint64_t invalid_index_data = 0;
    const uint8_t valid_bitset = 1;
    const int32_t idx_to_offset = 0;
    writer.WriteEntry(
        "index_data", &invalid_index_data, sizeof(invalid_index_data));
    writer.WriteEntry("valid_bitset", &valid_bitset, sizeof(valid_bitset));
    writer.WriteEntry("idx_to_offsets", &idx_to_offset, sizeof(idx_to_offset));
    writer.Finish();
    auto packed_data = arrow_output->Finish().ValueOrDie();

    auto arrow_input = std::make_shared<arrow::io::BufferReader>(packed_data);
    std::shared_ptr<arrow::io::RandomAccessFile> random_access_input =
        arrow_input;
    auto input = std::make_shared<storage::RemoteInputStream>(
        std::move(random_access_input));
    auto reader = storage::IndexEntryReader::Open(input, packed_data->size());

    Config config;
    config[MMAP_FILE_PATH] = mmap_path;
    StringIndexSort index;
    EXPECT_THROW(index.LoadEntries(*reader, config), SegcoreError);

    EXPECT_FALSE(std::filesystem::exists(mmap_path));
    EXPECT_FALSE(std::filesystem::exists(mmap_meta_path));
    std::filesystem::remove(mmap_path);
    std::filesystem::remove(mmap_meta_path);
}
}  // namespace index
}  // namespace milvus

TEST(StringIndexSortStandaloneTest, StringIndexSortBuildAndSearch) {
    // Test data
    std::vector<std::string> test_data = {"apple",
                                          "banana",
                                          "cherry",
                                          "date",
                                          "elderberry",
                                          "fig",
                                          "grape",
                                          "honeydew",
                                          "kiwi",
                                          "lemon"};
    auto n = test_data.size();

    // Test Memory mode
    {
        milvus::Config config;
        auto index = milvus::index::CreateStringIndexSort({});
        index->Build(n, test_data.data());

        // Test In operation
        std::vector<std::string> search_vals = {"apple", "grape", "lemon"};
        auto bitset = index->In(search_vals.size(), search_vals.data());
        ASSERT_EQ(bitset.count(), 3);
        ASSERT_TRUE(bitset[0]);  // apple
        ASSERT_TRUE(bitset[6]);  // grape
        ASSERT_TRUE(bitset[9]);  // lemon

        // Test Range operation
        auto range_bitset =
            index->Range("cherry", milvus::OpType::GreaterEqual);
        ASSERT_EQ(
            range_bitset.count(),
            8);  // cherry, date, elderberry, fig, grape, honeydew, kiwi, lemon

        // Test PrefixMatch
        std::vector<std::string> test_data_prefix = {
            "app", "apple", "application", "banana", "band"};
        auto prefix_index = milvus::index::CreateStringIndexSort({});
        prefix_index->Build(test_data_prefix.size(), test_data_prefix.data());
        auto prefix_bitset = prefix_index->PrefixMatch("app");
        ASSERT_EQ(prefix_bitset.count(), 3);  // app, apple, application
    }

    // Test Mmap mode
    {
        milvus::Config config;
        config["mmap_file_path"] = TestLocalPath + "milvus_scalar_test";
        auto index = milvus::index::CreateStringIndexSort({});
        index->Build(n, test_data.data());

        // Test In operation
        std::vector<std::string> search_vals = {"banana", "fig"};
        auto bitset = index->In(search_vals.size(), search_vals.data());
        ASSERT_EQ(bitset.count(), 2);
        ASSERT_TRUE(bitset[1]);  // banana
        ASSERT_TRUE(bitset[5]);  // fig

        // Test NotIn operation
        auto not_bitset = index->NotIn(search_vals.size(), search_vals.data());
        ASSERT_EQ(not_bitset.count(), n - 2);
        ASSERT_FALSE(not_bitset[1]);  // banana should not be in NotIn result
        ASSERT_FALSE(not_bitset[5]);  // fig should not be in NotIn result
    }
}

TEST(StringIndexSortStandaloneTest, StringIndexSortWithNulls) {
    std::vector<std::string> test_data = {
        "alpha", "beta", "gamma", "delta", "epsilon"};

    std::unique_ptr<bool[]> valid_data(new bool[test_data.size()]);
    valid_data[0] = true;
    valid_data[1] = false;
    valid_data[2] = true;
    valid_data[3] = false;
    valid_data[4] = true;
    auto n = test_data.size();

    // Memory mode with nulls
    {
        milvus::Config config;
        auto index = milvus::index::CreateStringIndexSort({});
        index->Build(n, test_data.data(), valid_data.get());

        // Test IsNull
        auto null_bitset = index->IsNull();
        ASSERT_EQ(null_bitset.count(), 2);
        ASSERT_TRUE(null_bitset[1]);  // beta is null
        ASSERT_TRUE(null_bitset[3]);  // delta is null

        // Test IsNotNull
        auto not_null_bitset = index->IsNotNull();
        ASSERT_EQ(not_null_bitset.count(), 3);
        ASSERT_TRUE(not_null_bitset[0]);  // alpha is not null
        ASSERT_TRUE(not_null_bitset[2]);  // gamma is not null
        ASSERT_TRUE(not_null_bitset[4]);  // epsilon is not null

        // Test In with nulls
        std::vector<std::string> search_vals = {"alpha", "beta", "gamma"};
        auto bitset = index->In(search_vals.size(), search_vals.data());
        ASSERT_EQ(bitset.count(), 2);  // Only alpha and gamma (beta is null)
        ASSERT_TRUE(bitset[0]);        // alpha
        ASSERT_FALSE(bitset[1]);       // beta is null
        ASSERT_TRUE(bitset[2]);        // gamma
    }

    // Mmap mode with nulls
    {
        milvus::Config config;
        config["mmap_file_path"] = TestLocalPath + "milvus_scalar_test";
        auto index = milvus::index::CreateStringIndexSort({});
        index->Build(n, test_data.data(), valid_data.get());

        auto null_bitset = index->IsNull();
        ASSERT_EQ(null_bitset.count(), 2);

        auto not_null_bitset = index->IsNotNull();
        ASSERT_EQ(not_null_bitset.count(), 3);
    }
}

TEST(StringIndexSortStandaloneTest, StringIndexSortSerialization) {
    std::vector<std::string> test_data;
    for (int i = 0; i < 100; ++i) {
        test_data.push_back("str_" + std::to_string(i));
    }
    auto n = test_data.size();

    // Test Memory mode serialization
    {
        milvus::Config config;
        auto index = milvus::index::CreateStringIndexSort({});
        index->Build(n, test_data.data());

        // Serialize
        auto binary_set = index->Serialize(config);

        // Create new index and deserialize
        auto new_index = milvus::index::CreateStringIndexSort({});
        new_index->Load(binary_set);

        // Verify the data
        ASSERT_EQ(new_index->Count(), n);

        // Test search on deserialized index
        std::vector<std::string> search_vals = {"str_10", "str_50", "str_90"};
        auto bitset = new_index->In(search_vals.size(), search_vals.data());
        ASSERT_EQ(bitset.count(), 3);

        // Test reverse lookup
        for (size_t i = 0; i < n; ++i) {
            auto result = new_index->Reverse_Lookup(i);
            ASSERT_TRUE(result.has_value());
            ASSERT_EQ(result.value(), test_data[i]);
        }
    }

    // Test Mmap mode serialization
    {
        milvus::Config config;
        config["mmap_file_path"] = TestLocalPath + "milvus_scalar_test";
        auto index = milvus::index::CreateStringIndexSort({});
        index->Build(n, test_data.data());

        // Serialize
        auto binary_set = index->Serialize(config);

        // Create new index and deserialize
        auto new_index = milvus::index::CreateStringIndexSort({});
        new_index->Load(binary_set);

        // Verify the data
        ASSERT_EQ(new_index->Count(), n);

        // Test range query on deserialized index
        auto bitset = new_index->Range("str_20", true, "str_30", true);
        // In lexicographical order: str_20, str_21, ..., str_29, str_3, str_30
        // So we expect more than 11 due to lexicographical ordering
        ASSERT_GT(bitset.count(), 0);
    }
}

// ============== PatternMatch Tests ==============

using milvus::proto::plan::OpType;

TEST(StringIndexSortPatternMatchTest, PatternMatchBasicMemory) {
    std::vector<std::string> test_data = {
        "apple",        // 0
        "application",  // 1
        "apply",        // 2
        "banana",       // 3
        "band",         // 4
        "cat",          // 5
        "category",     // 6
        "dog",          // 7
        "application",  // 8 (duplicate)
        "apple"         // 9 (duplicate)
    };

    milvus::Config config;
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(test_data.size(), test_data.data());

    // Test pattern "app%" - should match apple, application, apply
    {
        auto bitset = index->PatternMatch("app%", OpType::Match);
        ASSERT_EQ(bitset.count(), 5);  // apple(2), application(2), apply(1)
        ASSERT_TRUE(bitset[0]);        // apple
        ASSERT_TRUE(bitset[1]);        // application
        ASSERT_TRUE(bitset[2]);        // apply
        ASSERT_TRUE(bitset[8]);        // application (dup)
        ASSERT_TRUE(bitset[9]);        // apple (dup)
    }

    // Test pattern "app%ion" - should match application only
    {
        auto bitset = index->PatternMatch("app%ion", OpType::Match);
        ASSERT_EQ(bitset.count(), 2);  // application appears twice
        ASSERT_TRUE(bitset[1]);        // application
        ASSERT_TRUE(bitset[8]);        // application (dup)
    }

    // Test pattern "%ana%" - should match banana
    {
        auto bitset = index->PatternMatch("%ana%", OpType::Match);
        ASSERT_EQ(bitset.count(), 1);
        ASSERT_TRUE(bitset[3]);  // banana
    }

    // Test pattern "cat%" - should match cat, category
    {
        auto bitset = index->PatternMatch("cat%", OpType::Match);
        ASSERT_EQ(bitset.count(), 2);
        ASSERT_TRUE(bitset[5]);  // cat
        ASSERT_TRUE(bitset[6]);  // category
    }
}

TEST(StringIndexSortPatternMatchTest, PatternMatchWithUnderscoreMemory) {
    std::vector<std::string> test_data = {
        "abc",   // 0
        "aXc",   // 1
        "a1c",   // 2
        "abcd",  // 3
        "ac",    // 4
        "abbc",  // 5
    };

    milvus::Config config;
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(test_data.size(), test_data.data());

    // Test pattern "a_c" - matches any single character between a and c
    {
        auto bitset = index->PatternMatch("a_c", OpType::Match);
        ASSERT_EQ(bitset.count(), 3);  // abc, aXc, a1c
        ASSERT_TRUE(bitset[0]);        // abc
        ASSERT_TRUE(bitset[1]);        // aXc
        ASSERT_TRUE(bitset[2]);        // a1c
        ASSERT_FALSE(bitset[3]);       // abcd - too long
        ASSERT_FALSE(bitset[4]);       // ac - too short
        ASSERT_FALSE(bitset[5]);       // abbc - two chars between
    }

    // Test pattern "a_c%" - prefix with underscore
    {
        auto bitset = index->PatternMatch("a_c%", OpType::Match);
        ASSERT_EQ(bitset.count(), 4);  // abc, aXc, a1c, abcd
        ASSERT_TRUE(bitset[0]);        // abc
        ASSERT_TRUE(bitset[1]);        // aXc
        ASSERT_TRUE(bitset[2]);        // a1c
        ASSERT_TRUE(bitset[3]);        // abcd
    }
}

TEST(StringIndexSortPatternMatchTest, PatternMatchEscapeMemory) {
    std::vector<std::string> test_data = {
        "100%",        // 0 - contains literal %
        "100percent",  // 1
        "50%off",      // 2 - contains literal %
        "a_b",         // 3 - contains literal _
        "axb",         // 4
        "a%b",         // 5 - contains literal %
        "ab",          // 6
    };

    milvus::Config config;
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(test_data.size(), test_data.data());

    // Test pattern "100\%" - matches literal "100%"
    {
        auto bitset = index->PatternMatch("100\\%", OpType::Match);
        ASSERT_EQ(bitset.count(), 1);
        ASSERT_TRUE(bitset[0]);  // 100%
    }

    // Test pattern "%\%%" - matches strings containing literal %
    {
        auto bitset = index->PatternMatch("%\\%%", OpType::Match);
        ASSERT_EQ(bitset.count(), 3);
        ASSERT_TRUE(bitset[0]);  // 100%
        ASSERT_TRUE(bitset[2]);  // 50%off
        ASSERT_TRUE(bitset[5]);  // a%b
    }

    // Test pattern "a\_b" - matches literal "a_b"
    {
        auto bitset = index->PatternMatch("a\\_b", OpType::Match);
        ASSERT_EQ(bitset.count(), 1);
        ASSERT_TRUE(bitset[3]);  // a_b
    }

    // Test pattern "a\%b" - matches literal "a%b"
    {
        auto bitset = index->PatternMatch("a\\%b", OpType::Match);
        ASSERT_EQ(bitset.count(), 1);
        ASSERT_TRUE(bitset[5]);  // a%b
    }
}

TEST(StringIndexSortPatternMatchTest, PatternMatchNoPrefix) {
    std::vector<std::string> test_data = {
        "hello world",  // 0
        "world hello",  // 1
        "hello",        // 2
        "world",        // 3
        "say hello",    // 4
    };

    milvus::Config config;
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(test_data.size(), test_data.data());

    // Test pattern "%hello" - postfix match (no fixed prefix)
    {
        auto bitset = index->PatternMatch("%hello", OpType::Match);
        ASSERT_EQ(bitset.count(), 3);
        ASSERT_TRUE(bitset[1]);  // world hello
        ASSERT_TRUE(bitset[2]);  // hello
        ASSERT_TRUE(bitset[4]);  // say hello
    }

    // Test pattern "%world%" - inner match (no fixed prefix)
    {
        auto bitset = index->PatternMatch("%world%", OpType::Match);
        ASSERT_EQ(bitset.count(), 3);
        ASSERT_TRUE(bitset[0]);  // hello world
        ASSERT_TRUE(bitset[1]);  // world hello
        ASSERT_TRUE(bitset[3]);  // world
    }
}

TEST(StringIndexSortPatternMatchTest, PatternMatchMmap) {
    std::vector<std::string> test_data = {
        "apple",
        "application",
        "apply",
        "banana",
        "band",
    };

    milvus::Config config;
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(test_data.size(), test_data.data());

    // Serialize and reload with mmap
    auto binary_set = index->Serialize(config);

    milvus::Config mmap_config;
    mmap_config[milvus::index::MMAP_FILE_PATH] =
        TestLocalPath + "test_pattern_match_mmap.idx";

    auto mmap_index = milvus::index::CreateStringIndexSort({});
    mmap_index->Load(binary_set, mmap_config);

    // Test pattern "app%ion"
    {
        auto bitset = mmap_index->PatternMatch("app%ion", OpType::Match);
        ASSERT_EQ(bitset.count(), 1);
        ASSERT_TRUE(bitset[1]);  // application
    }

    // Test pattern "ban%" with underscore
    {
        auto bitset = mmap_index->PatternMatch("ban%", OpType::Match);
        ASSERT_EQ(bitset.count(), 2);  // banana, band
        ASSERT_TRUE(bitset[3]);
        ASSERT_TRUE(bitset[4]);
    }

    std::remove((TestLocalPath + "test_pattern_match_mmap.idx").c_str());
}

TEST(StringIndexSortPatternMatchTest, PatternMatchComplexEscape) {
    std::vector<std::string> test_data = {
        "10%_off",   // 0 - contains both % and _
        "10%aoff",   // 1
        "10%boff",   // 2
        "10a_off",   // 3
        "discount",  // 4
    };

    milvus::Config config;
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(test_data.size(), test_data.data());

    // Test pattern "10\%\_off" - matches literal "10%_off"
    {
        auto bitset = index->PatternMatch("10\\%\\_off", OpType::Match);
        ASSERT_EQ(bitset.count(), 1);
        ASSERT_TRUE(bitset[0]);
    }

    // Test pattern "10\%_off" - matches "10%" followed by any single char and "off"
    {
        auto bitset = index->PatternMatch("10\\%_off", OpType::Match);
        ASSERT_EQ(bitset.count(), 3);  // 10%_off, 10%aoff, 10%boff
        ASSERT_TRUE(bitset[0]);
        ASSERT_TRUE(bitset[1]);
        ASSERT_TRUE(bitset[2]);
    }
}

TEST(StringIndexSortPatternMatchTest, PatternMatchPrefixOp) {
    std::vector<std::string> test_data = {
        "apple",
        "application",
        "banana",
    };

    milvus::Config config;
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(test_data.size(), test_data.data());

    // Test PrefixMatch op - should delegate to PrefixMatch
    auto bitset = index->PatternMatch("app", OpType::PrefixMatch);
    ASSERT_EQ(bitset.count(), 2);  // apple, application
    ASSERT_TRUE(bitset[0]);
    ASSERT_TRUE(bitset[1]);
}

TEST(StringIndexSortPatternMatchTest, PatternMatchDuplicateValues) {
    // Test that duplicate values are handled correctly
    // (each unique value should only be regex-matched once)
    std::vector<std::string> test_data;
    for (int i = 0; i < 1000; ++i) {
        test_data.push_back("repeated_value");
    }
    test_data.push_back("other_value");

    milvus::Config config;
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(test_data.size(), test_data.data());

    // Pattern that matches repeated_value
    auto bitset = index->PatternMatch("repeated%", OpType::Match);
    ASSERT_EQ(bitset.count(), 1000);

    // Pattern that matches other_value
    auto bitset2 = index->PatternMatch("other%", OpType::Match);
    ASSERT_EQ(bitset2.count(), 1);
    ASSERT_TRUE(bitset2[1000]);
}

TEST(StringIndexSortPatternMatchTest, PostfixMatch) {
    std::vector<std::string> test_data = {
        "hello_world",  // 0 - ends with "world"
        "new_world",    // 1 - ends with "world"
        "world_peace",  // 2 - ends with "peace"
        "hello",        // 3
        "world",        // 4 - ends with "world"
    };

    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(test_data.size(), test_data.data());

    // PostfixMatch: find strings ending with "world"
    auto bitset = index->PatternMatch("world", OpType::PostfixMatch);
    ASSERT_EQ(bitset.count(), 3);
    ASSERT_TRUE(bitset[0]);   // hello_world
    ASSERT_TRUE(bitset[1]);   // new_world
    ASSERT_FALSE(bitset[2]);  // world_peace
    ASSERT_FALSE(bitset[3]);  // hello
    ASSERT_TRUE(bitset[4]);   // world

    // PostfixMatch: find strings ending with "peace"
    auto bitset2 = index->PatternMatch("peace", OpType::PostfixMatch);
    ASSERT_EQ(bitset2.count(), 1);
    ASSERT_TRUE(bitset2[2]);  // world_peace
}

TEST(StringIndexSortPatternMatchTest, InnerMatch) {
    std::vector<std::string> test_data = {
        "hello_world",  // 0 - contains "world"
        "new_world",    // 1 - contains "world"
        "world_peace",  // 2 - contains "world"
        "hello",        // 3 - no "world"
        "worldwide",    // 4 - contains "world"
    };

    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(test_data.size(), test_data.data());

    // InnerMatch: find strings containing "world"
    auto bitset = index->PatternMatch("world", OpType::InnerMatch);
    ASSERT_EQ(bitset.count(), 4);
    ASSERT_TRUE(bitset[0]);   // hello_world
    ASSERT_TRUE(bitset[1]);   // new_world
    ASSERT_TRUE(bitset[2]);   // world_peace
    ASSERT_FALSE(bitset[3]);  // hello
    ASSERT_TRUE(bitset[4]);   // worldwide

    // InnerMatch: find strings containing "ello"
    auto bitset2 = index->PatternMatch("ello", OpType::InnerMatch);
    ASSERT_EQ(bitset2.count(), 2);
    ASSERT_TRUE(bitset2[0]);  // hello_world
    ASSERT_FALSE(bitset2[1]);
    ASSERT_FALSE(bitset2[2]);
    ASSERT_TRUE(bitset2[3]);  // hello
    ASSERT_FALSE(bitset2[4]);
}

TEST(StringIndexSortPatternMatchTest, PostfixMatchMmap) {
    std::vector<std::string> test_data = {
        "application",  // 0 - ends with "ion"
        "revolution",   // 1 - ends with "ion"
        "apple",        // 2
    };

    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(test_data.size(), test_data.data());

    // Serialize and reload as mmap
    auto binaryset = index->Serialize({});
    auto mmap_index = milvus::index::CreateStringIndexSort({});
    mmap_index->Load(binaryset, {});

    // PostfixMatch on mmap
    auto bitset = mmap_index->PatternMatch("ion", OpType::PostfixMatch);
    ASSERT_EQ(bitset.count(), 2);
    ASSERT_TRUE(bitset[0]);   // application
    ASSERT_TRUE(bitset[1]);   // revolution
    ASSERT_FALSE(bitset[2]);  // apple
}

TEST(StringIndexSortPatternMatchTest, InnerMatchMmap) {
    std::vector<std::string> test_data = {
        "application",  // 0 - contains "cat"
        "category",     // 1 - contains "cat"
        "dog",          // 2 - no "cat"
    };

    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(test_data.size(), test_data.data());

    // Serialize and reload as mmap
    auto binaryset = index->Serialize({});
    auto mmap_index = milvus::index::CreateStringIndexSort({});
    mmap_index->Load(binaryset, {});

    // InnerMatch on mmap
    auto bitset = mmap_index->PatternMatch("cat", OpType::InnerMatch);
    ASSERT_EQ(bitset.count(), 2);
    ASSERT_TRUE(bitset[0]);   // application
    ASSERT_TRUE(bitset[1]);   // category
    ASSERT_FALSE(bitset[2]);  // dog
}

namespace {

template <typename Fn>
void
ExpectSegcoreErrorCode(Fn&& fn, milvus::ErrorCode expected_code) {
    try {
        fn();
        FAIL() << "Expected SegcoreError with code "
               << static_cast<int>(expected_code);
    } catch (const milvus::SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), expected_code) << err.what();
    }
}

void
WriteUint32At(std::vector<uint8_t>& buf, size_t offset, uint32_t value) {
    std::memcpy(buf.data() + offset, &value, sizeof(uint32_t));
}

void
WriteUint64At(std::vector<uint8_t>& buf, size_t offset, uint64_t value) {
    std::memcpy(buf.data() + offset, &value, sizeof(uint64_t));
}

std::vector<uint8_t>
BuildSyntheticBinary(const std::vector<std::string>& unique_strings,
                     const std::vector<std::vector<uint32_t>>& posting_lists) {
    const uint32_t unique_count = static_cast<uint32_t>(unique_strings.size());
    std::vector<uint8_t> buf;
    buf.resize(sizeof(uint32_t) + unique_count * sizeof(uint32_t));
    WriteUint32At(buf, 0, unique_count);

    size_t string_data_start = buf.size();
    for (uint32_t i = 0; i < unique_count; ++i) {
        uint32_t str_offset =
            static_cast<uint32_t>(buf.size() - string_data_start);
        WriteUint32At(buf, sizeof(uint32_t) + i * sizeof(uint32_t), str_offset);
        uint32_t str_len = static_cast<uint32_t>(unique_strings[i].size());
        size_t pos = buf.size();
        buf.resize(pos + sizeof(uint32_t) + str_len);
        WriteUint32At(buf, pos, str_len);
        if (str_len > 0) {
            std::memcpy(buf.data() + pos + sizeof(uint32_t),
                        unique_strings[i].data(),
                        str_len);
        }
    }

    size_t post_offsets_pos = buf.size();
    buf.resize(post_offsets_pos + unique_count * sizeof(uint32_t));
    size_t post_data_start = buf.size();
    for (uint32_t i = 0; i < unique_count; ++i) {
        uint32_t post_offset =
            static_cast<uint32_t>(buf.size() - post_data_start);
        WriteUint32At(
            buf, post_offsets_pos + i * sizeof(uint32_t), post_offset);
        uint32_t post_len = static_cast<uint32_t>(posting_lists[i].size());
        size_t pos = buf.size();
        buf.resize(pos + sizeof(uint32_t) + post_len * sizeof(uint32_t));
        WriteUint32At(buf, pos, post_len);
        for (uint32_t j = 0; j < post_len; ++j) {
            WriteUint32At(buf,
                          pos + sizeof(uint32_t) + j * sizeof(uint32_t),
                          posting_lists[i][j]);
        }
    }

    size_t magic_pos = buf.size();
    buf.resize(magic_pos + sizeof(uint64_t));
    WriteUint64At(
        buf, magic_pos, milvus::index::StringIndexSort::MAGIC_CODE);
    return buf;
}

void
PwriteAll(int fd, const void* data, size_t size, off_t offset) {
    const auto* bytes = static_cast<const uint8_t*>(data);
    size_t written = 0;
    while (written < size) {
        ssize_t n = ::pwrite(
            fd, bytes + written, size - written, offset + written);
        ASSERT_GT(n, 0);
        written += static_cast<size_t>(n);
    }
}

void
PwriteUint32(int fd, uint32_t value, off_t offset) {
    PwriteAll(fd, &value, sizeof(uint32_t), offset);
}

void
PwriteUint64(int fd, uint64_t value, off_t offset) {
    PwriteAll(fd, &value, sizeof(uint64_t), offset);
}

struct ScopedMmapBuffer {
    uint8_t* data = nullptr;
    size_t size = 0;

    explicit ScopedMmapBuffer(size_t sz) : size(sz) {
        void* ptr = ::mmap(nullptr,
                           size,
                           PROT_READ | PROT_WRITE,
                           MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE,
                           -1,
                           0);
        if (ptr != MAP_FAILED) {
            data = static_cast<uint8_t*>(ptr);
        }
    }

    ~ScopedMmapBuffer() {
        if (data != nullptr) {
            ::munmap(data, size);
        }
    }
};

struct ScopedTempFile {
    std::string path;

    explicit ScopedTempFile(std::string p) : path(std::move(p)) {
        std::filesystem::remove(path);
    }

    ~ScopedTempFile() {
        std::filesystem::remove(path);
    }
};

}  // namespace

TEST(StringIndexSortLargeSectionTest, ParseBinaryDataOver2GiBAnd4GiB) {
    using Impl = milvus::index::StringIndexSortImpl;

    // Case 1: String section > 2 GiB (unaligned end: total_string_size % 4 == 1)
    {
        const uint32_t unique_count = 2;
        const std::string s0 = "alpha";
        const std::string s1 = "zeta_tail_payload";  // len = 17
        const uint32_t s0_off = 0;
        const uint32_t s1_off = 0x80000000U;  // 2 GiB
        const size_t total_string_size =
            static_cast<size_t>(s1_off) + sizeof(uint32_t) + s1.size();
        const size_t string_data_start_off =
            sizeof(uint32_t) + unique_count * sizeof(uint32_t);
        const size_t post_offsets_off =
            string_data_start_off + total_string_size;
        const size_t post_data_start_off =
            post_offsets_off + unique_count * sizeof(uint32_t);
        const size_t post_data_size = 2 * (sizeof(uint32_t) + sizeof(uint32_t));
        const size_t total_size =
            post_data_start_off + post_data_size + sizeof(uint64_t);

        ScopedMmapBuffer mem(total_size);
        ASSERT_NE(mem.data, nullptr);

        uint32_t val = unique_count;
        std::memcpy(mem.data, &val, sizeof(uint32_t));
        std::memcpy(mem.data + sizeof(uint32_t), &s0_off, sizeof(uint32_t));
        std::memcpy(mem.data + 2 * sizeof(uint32_t), &s1_off, sizeof(uint32_t));

        val = static_cast<uint32_t>(s0.size());
        std::memcpy(mem.data + string_data_start_off, &val, sizeof(uint32_t));
        std::memcpy(mem.data + string_data_start_off + sizeof(uint32_t),
                    s0.data(),
                    s0.size());

        val = static_cast<uint32_t>(s1.size());
        std::memcpy(mem.data + string_data_start_off + s1_off,
                    &val,
                    sizeof(uint32_t));
        std::memcpy(mem.data + string_data_start_off + s1_off + sizeof(uint32_t),
                    s1.data(),
                    s1.size());

        const uint32_t p0_off = 0;
        const uint32_t p1_off = 2 * sizeof(uint32_t);
        std::memcpy(mem.data + post_offsets_off, &p0_off, sizeof(uint32_t));
        std::memcpy(mem.data + post_offsets_off + sizeof(uint32_t),
                    &p1_off,
                    sizeof(uint32_t));

        const uint32_t one = 1;
        const uint32_t row0 = 0;
        const uint32_t row1 = 1;
        std::memcpy(mem.data + post_data_start_off, &one, sizeof(uint32_t));
        std::memcpy(mem.data + post_data_start_off + sizeof(uint32_t),
                    &row0,
                    sizeof(uint32_t));
        std::memcpy(mem.data + post_data_start_off + p1_off,
                    &one,
                    sizeof(uint32_t));
        std::memcpy(
            mem.data + post_data_start_off + p1_off + sizeof(uint32_t),
            &row1,
            sizeof(uint32_t));

        const uint64_t magic = milvus::index::StringIndexSort::MAGIC_CODE;
        std::memcpy(mem.data + total_size - sizeof(uint64_t),
                    &magic,
                    sizeof(uint64_t));

        auto parsed = Impl::ParseBinaryData(mem.data, total_size);
        EXPECT_EQ(parsed.unique_count, unique_count);
        EXPECT_EQ(parsed.string_data_size, total_string_size);
        EXPECT_EQ(parsed.post_list_offsets, mem.data + post_offsets_off);
        EXPECT_EQ(parsed.post_list_data_start, mem.data + post_data_start_off);
        EXPECT_EQ(parsed.post_list_data_size, post_data_size);
        EXPECT_EQ(Impl::ReadStringView(parsed, 0), s0);
        EXPECT_EQ(Impl::ReadStringView(parsed, 1), s1);

        std::vector<uint32_t> rows;
        Impl::ForEachPostingListRowId(
            parsed, 1, 2, [&](uint32_t row_id) { rows.push_back(row_id); });
        ASSERT_EQ(rows.size(), 1U);
        EXPECT_EQ(rows[0], 1U);
    }

    // Case 2: Valid u32 start offset near UINT32_MAX whose payload crosses 4 GiB
    {
        const uint32_t unique_count = 2;
        const uint32_t s0_off = 0;
        const uint32_t s1_off = 0xFFFFFF00U;
        const uint32_t s1_len = 512;
        const size_t total_string_size =
            static_cast<size_t>(s1_off) + sizeof(uint32_t) + s1_len;
        const size_t string_data_start_off =
            sizeof(uint32_t) + unique_count * sizeof(uint32_t);
        const size_t post_offsets_off =
            string_data_start_off + total_string_size;
        const size_t post_data_start_off =
            post_offsets_off + unique_count * sizeof(uint32_t);
        const size_t post_data_size = 2 * (sizeof(uint32_t) + sizeof(uint32_t));
        const size_t total_size =
            post_data_start_off + post_data_size + sizeof(uint64_t);

        ScopedMmapBuffer mem(total_size);
        ASSERT_NE(mem.data, nullptr);

        uint32_t val = unique_count;
        std::memcpy(mem.data, &val, sizeof(uint32_t));
        std::memcpy(mem.data + sizeof(uint32_t), &s0_off, sizeof(uint32_t));
        std::memcpy(mem.data + 2 * sizeof(uint32_t), &s1_off, sizeof(uint32_t));

        val = 1;
        std::memcpy(mem.data + string_data_start_off, &val, sizeof(uint32_t));
        mem.data[string_data_start_off + sizeof(uint32_t)] = 'a';

        std::memcpy(mem.data + string_data_start_off + s1_off,
                    &s1_len,
                    sizeof(uint32_t));
        mem.data[string_data_start_off + s1_off + sizeof(uint32_t)] = 'z';

        const uint32_t p0_off = 0;
        const uint32_t p1_off = 2 * sizeof(uint32_t);
        std::memcpy(mem.data + post_offsets_off, &p0_off, sizeof(uint32_t));
        std::memcpy(mem.data + post_offsets_off + sizeof(uint32_t),
                    &p1_off,
                    sizeof(uint32_t));

        const uint32_t one = 1;
        const uint32_t row0 = 0;
        const uint32_t row1 = 1;
        std::memcpy(mem.data + post_data_start_off, &one, sizeof(uint32_t));
        std::memcpy(mem.data + post_data_start_off + sizeof(uint32_t),
                    &row0,
                    sizeof(uint32_t));
        std::memcpy(mem.data + post_data_start_off + p1_off,
                    &one,
                    sizeof(uint32_t));
        std::memcpy(
            mem.data + post_data_start_off + p1_off + sizeof(uint32_t),
            &row1,
            sizeof(uint32_t));

        const uint64_t magic = milvus::index::StringIndexSort::MAGIC_CODE;
        std::memcpy(mem.data + total_size - sizeof(uint64_t),
                    &magic,
                    sizeof(uint64_t));

        auto parsed = Impl::ParseBinaryData(mem.data, total_size);
        EXPECT_EQ(parsed.string_data_size, total_string_size);
        EXPECT_GT(parsed.string_data_size,
                  static_cast<size_t>(std::numeric_limits<uint32_t>::max()));
        EXPECT_EQ(parsed.post_list_offsets, mem.data + post_offsets_off);
        EXPECT_EQ(Impl::ReadStringView(parsed, 1).size(), s1_len);
    }
}

TEST(StringIndexSortLargeSectionTest, SparseMmapFileOver2GiBEndToEndQueries) {
    const uint32_t unique_count = 3;
    const size_t total_num_rows = 3;
    const std::string s0 = "alpha_0";
    const std::string s1 = "beta_mid";
    const std::string s2 = "zeta_tail_unaligned";  // len = 19 (unaligned)
    const uint32_t s0_off = 0;
    const uint32_t s1_off = 12;
    const uint32_t s2_off = 0x80000000U;  // 2 GiB boundary

    const size_t total_string_size =
        static_cast<size_t>(s2_off) + sizeof(uint32_t) + s2.size();
    const size_t string_data_start_off =
        sizeof(uint32_t) + unique_count * sizeof(uint32_t);
    const size_t post_offsets_off = string_data_start_off + total_string_size;
    const size_t post_data_start_off =
        post_offsets_off + unique_count * sizeof(uint32_t);
    const size_t post_data_size =
        unique_count * (sizeof(uint32_t) + sizeof(uint32_t));
    const size_t data_size =
        post_data_start_off + post_data_size + sizeof(uint64_t);
    const size_t aligned_size = ((data_size + 31) / 32) * 32;
    const size_t file_size = aligned_size + 1;

    const std::string filepath =
        TestLocalPath + "string_index_sort_sparse_2gib.idx";
    std::filesystem::create_directories(TestLocalPath);
    ScopedTempFile temp_file(filepath);

    int fd = ::open(filepath.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0644);
    ASSERT_NE(fd, -1);
    ASSERT_EQ(::ftruncate(fd, static_cast<off_t>(file_size)), 0);

    PwriteUint32(fd, unique_count, 0);
    PwriteUint32(fd, s0_off, sizeof(uint32_t));
    PwriteUint32(fd, s1_off, 2 * sizeof(uint32_t));
    PwriteUint32(fd, s2_off, 3 * sizeof(uint32_t));

    PwriteUint32(
        fd, static_cast<uint32_t>(s0.size()), string_data_start_off + s0_off);
    PwriteAll(fd,
              s0.data(),
              s0.size(),
              string_data_start_off + s0_off + sizeof(uint32_t));

    PwriteUint32(
        fd, static_cast<uint32_t>(s1.size()), string_data_start_off + s1_off);
    PwriteAll(fd,
              s1.data(),
              s1.size(),
              string_data_start_off + s1_off + sizeof(uint32_t));

    PwriteUint32(
        fd, static_cast<uint32_t>(s2.size()), string_data_start_off + s2_off);
    PwriteAll(fd,
              s2.data(),
              s2.size(),
              string_data_start_off + s2_off + sizeof(uint32_t));

    for (uint32_t i = 0; i < unique_count; ++i) {
        const uint32_t post_off = i * 2 * sizeof(uint32_t);
        PwriteUint32(fd, post_off, post_offsets_off + i * sizeof(uint32_t));
        PwriteUint32(fd, 1, post_data_start_off + post_off);
        PwriteUint32(
            fd, i, post_data_start_off + post_off + sizeof(uint32_t));
    }
    PwriteUint64(
        fd, milvus::index::StringIndexSort::MAGIC_CODE, data_size - 8);
    ::close(fd);

    for (bool skip_offsets : {true, false}) {
        milvus::index::StringIndexSortMmapImpl impl;
        impl.SetMmapFilePath(filepath);
        milvus::TargetBitmap valid_bitset(total_num_rows, true);
        std::vector<int32_t> idx_to_offsets = {0, 1, 2};
        if (!skip_offsets) {
            std::fill(idx_to_offsets.begin(), idx_to_offsets.end(), -1);
        }

        impl.LoadFromFile(data_size,
                          total_num_rows,
                          valid_bitset,
                          idx_to_offsets,
                          skip_offsets);
        if (!skip_offsets) {
            EXPECT_EQ(idx_to_offsets, (std::vector<int32_t>{0, 1, 2}));
        }

        auto inner = impl.PatternMatch(
            "tail_unal", milvus::proto::plan::OpType::InnerMatch, total_num_rows);
        EXPECT_EQ(inner.count(), 1U);
        EXPECT_TRUE(inner[2]);

        auto postfix = impl.PatternMatch(
            "unaligned", milvus::proto::plan::OpType::PostfixMatch, total_num_rows);
        EXPECT_EQ(postfix.count(), 1U);
        EXPECT_TRUE(postfix[2]);

        auto like_match = impl.PatternMatch(
            "zeta%", milvus::proto::plan::OpType::Match, total_num_rows);
        EXPECT_EQ(like_match.count(), 1U);
        EXPECT_TRUE(like_match[2]);

        auto prefix = impl.PrefixMatch("zeta", total_num_rows);
        EXPECT_EQ(prefix.count(), 1U);
        EXPECT_TRUE(prefix[2]);

        std::vector<std::string> targets = {s0, s2};
        auto in_res = impl.In(targets.size(), targets.data(), total_num_rows);
        EXPECT_EQ(in_res.count(), 2U);
        EXPECT_TRUE(in_res[0]);
        EXPECT_FALSE(in_res[1]);
        EXPECT_TRUE(in_res[2]);

        auto not_in_res = impl.NotIn(
            targets.size(), targets.data(), total_num_rows, valid_bitset);
        EXPECT_EQ(not_in_res.count(), 1U);
        EXPECT_TRUE(not_in_res[1]);

        auto gt =
            impl.Range("gamma", milvus::OpType::GreaterThan, total_num_rows);
        EXPECT_EQ(gt.count(), 1U);
        EXPECT_TRUE(gt[2]);

        auto between =
            impl.Range(s1, true, s2, true, total_num_rows);
        EXPECT_EQ(between.count(), 2U);
        EXPECT_TRUE(between[1]);
        EXPECT_TRUE(between[2]);

        EXPECT_EQ(impl.Reverse_Lookup(0,
                                      total_num_rows,
                                      valid_bitset,
                                      idx_to_offsets.data(),
                                      idx_to_offsets.size()),
                  s0);
        EXPECT_EQ(impl.Reverse_Lookup(2,
                                      total_num_rows,
                                      valid_bitset,
                                      idx_to_offsets.data(),
                                      idx_to_offsets.size()),
                  s2);
    }
}

TEST(StringIndexSortValidationTest, LazyPostingListAndMalformedInputs) {
    using Impl = milvus::index::StringIndexSortImpl;

    // 1. Lazy posting list read: corrupt entry 0's post_list_len without touching entry 1
    {
        auto buf = BuildSyntheticBinary({"alpha", "omega"}, {{0}, {1}});
        auto parsed = Impl::ParseBinaryData(buf.data(), buf.size());
        const size_t post0_len_offset =
            static_cast<size_t>(parsed.post_list_data_start - buf.data());
        WriteUint32At(buf, post0_len_offset, 0x7FFFFFFFU);

        milvus::index::StringIndexSortMmapImpl impl;
        milvus::TargetBitmap valid_bitset(2, true);
        std::vector<int32_t> idx_to_offsets = {0, 1};
        impl.LoadFromBuffer(
            std::move(buf), 2, valid_bitset, idx_to_offsets, true);

        // Non-matching entry 0 must NOT have its posting list read
        auto inner = impl.PatternMatch(
            "meg", milvus::proto::plan::OpType::InnerMatch, 2);
        EXPECT_EQ(inner.count(), 1U);
        EXPECT_TRUE(inner[1]);

        auto postfix = impl.PatternMatch(
            "omega", milvus::proto::plan::OpType::PostfixMatch, 2);
        EXPECT_EQ(postfix.count(), 1U);
        EXPECT_TRUE(postfix[1]);

        auto like_match = impl.PatternMatch(
            "ome%", milvus::proto::plan::OpType::Match, 2);
        EXPECT_EQ(like_match.count(), 1U);
        EXPECT_TRUE(like_match[1]);

        EXPECT_EQ(impl.Reverse_Lookup(0,
                                      2,
                                      valid_bitset,
                                      idx_to_offsets.data(),
                                      idx_to_offsets.size()),
                  "alpha");

        // Matching entry 0 triggers posting-list validation and throws DataFormatBroken
        ExpectSegcoreErrorCode(
            [&]() {
                impl.PatternMatch(
                    "alp", milvus::proto::plan::OpType::InnerMatch, 2);
            },
            milvus::DataFormatBroken);
    }

    // 2. ParseBinaryData boundary and malformed inputs
    {
        ExpectSegcoreErrorCode(
            []() { Impl::ParseBinaryData(nullptr, 16); },
            milvus::DataFormatBroken);
        uint8_t tiny[11] = {0};
        for (size_t sz : {size_t{0}, size_t{4}, size_t{8}, size_t{11}}) {
            ExpectSegcoreErrorCode(
                [&]() { Impl::ParseBinaryData(tiny, sz); },
                milvus::DataFormatBroken);
        }

        auto valid_empty = BuildSyntheticBinary({}, {});
        EXPECT_EQ(
            Impl::ParseBinaryData(valid_empty.data(), valid_empty.size())
                .unique_count,
            0U);

        // unique_count == 0 with extra payload bytes
        std::vector<uint8_t> empty_with_extra(16, 0);
        WriteUint64At(
            empty_with_extra, 8, milvus::index::StringIndexSort::MAGIC_CODE);
        ExpectSegcoreErrorCode(
            [&]() {
                Impl::ParseBinaryData(
                    empty_with_extra.data(), empty_with_extra.size());
            },
            milvus::DataFormatBroken);

        // Wrong magic
        auto bad_magic = BuildSyntheticBinary({"a", "b"}, {{0}, {1}});
        bad_magic.back() ^= 0xFF;
        ExpectSegcoreErrorCode(
            [&]() { Impl::ParseBinaryData(bad_magic.data(), bad_magic.size()); },
            milvus::DataFormatBroken);

        // string_offsets table exceeds payload size
        auto bad_uc = BuildSyntheticBinary({"a", "b"}, {{0}, {1}});
        WriteUint32At(bad_uc, 0, 100);
        ExpectSegcoreErrorCode(
            [&]() { Impl::ParseBinaryData(bad_uc.data(), bad_uc.size()); },
            milvus::DataFormatBroken);

        // last_str_offset OOB
        auto bad_last_str_off = BuildSyntheticBinary({"a", "b"}, {{0}, {1}});
        WriteUint32At(bad_last_str_off, 8, 9999);
        ExpectSegcoreErrorCode(
            [&]() {
                Impl::ParseBinaryData(
                    bad_last_str_off.data(), bad_last_str_off.size());
            },
            milvus::DataFormatBroken);

        // last_str_len OOB
        auto bad_last_str_len = BuildSyntheticBinary({"a", "b"}, {{0}, {1}});
        auto parsed_ref =
            Impl::ParseBinaryData(bad_last_str_len.data(), bad_last_str_len.size());
        const size_t str1_len_off =
            static_cast<size_t>(parsed_ref.string_data_start -
                                bad_last_str_len.data()) +
            Impl::ReadUint32(parsed_ref.string_offsets + sizeof(uint32_t));
        WriteUint32At(bad_last_str_len, str1_len_off, 5000);
        ExpectSegcoreErrorCode(
            [&]() {
                Impl::ParseBinaryData(
                    bad_last_str_len.data(), bad_last_str_len.size());
            },
            milvus::DataFormatBroken);

        // Non-zero first string offset and non-monotonic string offsets
        auto bad_first_str_off = BuildSyntheticBinary({"a", "b"}, {{0}, {1}});
        WriteUint32At(bad_first_str_off, 4, 1);
        ExpectSegcoreErrorCode(
            [&]() {
                Impl::ParseBinaryData(
                    bad_first_str_off.data(), bad_first_str_off.size());
            },
            milvus::DataFormatBroken);

        auto non_mono_str =
            BuildSyntheticBinary({"aa", "bb", "cc"}, {{0}, {1}, {2}});
        WriteUint32At(non_mono_str, 8, 2);  // < prev(0) + 4
        ExpectSegcoreErrorCode(
            [&]() {
                Impl::ParseBinaryData(non_mono_str.data(), non_mono_str.size());
            },
            milvus::DataFormatBroken);

        // Non-monotonic posting list offsets
        auto non_mono_post =
            BuildSyntheticBinary({"aa", "bb", "cc"}, {{0}, {1}, {2}});
        auto p_ref =
            Impl::ParseBinaryData(non_mono_post.data(), non_mono_post.size());
        const size_t post_off_base =
            static_cast<size_t>(p_ref.post_list_offsets - non_mono_post.data());
        WriteUint32At(non_mono_post, post_off_base + sizeof(uint32_t), 2);
        ExpectSegcoreErrorCode(
            [&]() {
                Impl::ParseBinaryData(
                    non_mono_post.data(), non_mono_post.size());
            },
            milvus::DataFormatBroken);

        // Trailing garbage between post_list_data and magic_code
        auto trailing_garbage = BuildSyntheticBinary({"a", "b"}, {{0}, {1}});
        trailing_garbage.insert(
            trailing_garbage.end() - sizeof(uint64_t), 4, 0xAA);
        ExpectSegcoreErrorCode(
            [&]() {
                Impl::ParseBinaryData(
                    trailing_garbage.data(), trailing_garbage.size());
            },
            milvus::DataFormatBroken);
    }

    // 3. Corrupted interior str_len / post_list_len / out-of-range row_id in Memory & Mmap
    {
        auto bad_inner_str = BuildSyntheticBinary({"alpha", "beta"}, {{0}, {1}});
        auto p_ref =
            Impl::ParseBinaryData(bad_inner_str.data(), bad_inner_str.size());
        const size_t str0_off =
            static_cast<size_t>(p_ref.string_data_start - bad_inner_str.data());
        WriteUint32At(bad_inner_str, str0_off, 100);  // exceeds entry 0 budget

        milvus::index::StringIndexSortMemoryImpl mem_impl;
        milvus::TargetBitmap vb(2, true);
        std::vector<int32_t> i2o(2, -1);
        ExpectSegcoreErrorCode(
            [&]() {
                mem_impl.LoadFromData(
                    bad_inner_str.data(), bad_inner_str.size(), 2, vb, i2o);
            },
            milvus::DataFormatBroken);

        milvus::index::StringIndexSortMmapImpl mmap_impl;
        mmap_impl.LoadFromBuffer(
            std::move(bad_inner_str), 2, vb, i2o, true);
        ExpectSegcoreErrorCode(
            [&]() {
                mmap_impl.PatternMatch(
                    "alp", milvus::proto::plan::OpType::InnerMatch, 2);
            },
            milvus::DataFormatBroken);

        // Huge post_list_len must throw DataFormatBroken, never OOM
        auto huge_post = BuildSyntheticBinary({"alpha", "omega"}, {{0}, {1}});
        auto p_ref2 =
            Impl::ParseBinaryData(huge_post.data(), huge_post.size());
        const size_t post0_off = static_cast<size_t>(
            p_ref2.post_list_data_start - huge_post.data());
        WriteUint32At(huge_post, post0_off, 0x7FFFFFFFU);
        ExpectSegcoreErrorCode(
            [&]() {
                mem_impl.LoadFromData(
                    huge_post.data(), huge_post.size(), 2, vb, i2o);
            },
            milvus::DataFormatBroken);

        // Out-of-range row_id rejected both at load time and query time (skip=true)
        auto bad_row = BuildSyntheticBinary({"alpha", "omega"}, {{99}, {1}});
        milvus::index::StringIndexSortMmapImpl mmap_load_check;
        ExpectSegcoreErrorCode(
            [&]() {
                mmap_load_check.LoadFromBuffer(
                    std::vector<uint8_t>(bad_row), 2, vb, i2o, false);
            },
            milvus::DataFormatBroken);

        milvus::index::StringIndexSortMmapImpl mmap_query_check;
        mmap_query_check.LoadFromBuffer(std::move(bad_row), 2, vb, i2o, true);
        ExpectSegcoreErrorCode(
            [&]() {
                mmap_query_check.PatternMatch(
                    "alp", milvus::proto::plan::OpType::InnerMatch, 2);
            },
            milvus::DataFormatBroken);
        ExpectSegcoreErrorCode(
            [&]() {
                std::string target = "alpha";
                mmap_query_check.In(1, &target, 2);
            },
            milvus::DataFormatBroken);
        ExpectSegcoreErrorCode(
            [&]() {
                mmap_query_check.Range("b", milvus::OpType::LessThan, 2);
            },
            milvus::DataFormatBroken);
    }

    // 4. BinarySet metadata validation in LoadWithoutAssemble
    {
        auto index = milvus::index::CreateStringIndexSort({});
        std::vector<std::string> vals = {"a", "b"};
        index->Build(vals.size(), vals.data());
        auto valid_bin = index->Serialize({});
        milvus::Assemble(valid_bin);

        // Truncated index_num_rows
        {
            auto bad_bin = valid_bin;
            std::shared_ptr<uint8_t[]> tiny(new uint8_t[2]{0, 0});
            bad_bin.binary_map_.erase("index_num_rows");
            bad_bin.Append("index_num_rows", tiny, 2);
            auto loaded = milvus::index::CreateStringIndexSort({});
            ExpectSegcoreErrorCode(
                [&]() { loaded->LoadWithoutAssemble(bad_bin, {}); },
                milvus::DataFormatBroken);
        }

        // Truncated valid_bitset
        {
            auto bad_bin = valid_bin;
            std::shared_ptr<uint8_t[]> empty_vb(new uint8_t[1]{0});
            bad_bin.binary_map_.erase("valid_bitset");
            bad_bin.Append("valid_bitset", empty_vb, 0);
            auto loaded = milvus::index::CreateStringIndexSort({});
            ExpectSegcoreErrorCode(
                [&]() { loaded->LoadWithoutAssemble(bad_bin, {}); },
                milvus::DataFormatBroken);
        }
    }

    // 5. Serialization 4 GiB uint32_t bounds guards
    {
        const size_t u32_max = std::numeric_limits<uint32_t>::max();
        EXPECT_NO_THROW(
            Impl::ValidateSerializationOffset(u32_max, "string_data"));
        EXPECT_NO_THROW(
            Impl::ValidateSerializationLength(u32_max, "string"));
        ExpectSegcoreErrorCode(
            [&]() {
                Impl::ValidateSerializationOffset(u32_max + 1, "string_data");
            },
            milvus::ErrorCode::Unsupported);
        ExpectSegcoreErrorCode(
            [&]() {
                Impl::ValidateSerializationLength(u32_max + 1, "post_list");
            },
            milvus::ErrorCode::Unsupported);
    }
}
