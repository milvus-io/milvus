#include <arrow/builder.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <stdint.h>
#include <cstdio>
#include <algorithm>
#include <utility>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <iosfwd>
#include <limits>
#include <unistd.h>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "bitset/bitset.h"
#include "common/FieldData.h"
#include "common/FieldMeta.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "gtest/gtest.h"
#include "index/Meta.h"
#include "index/StringIndexSort.h"
#include "milvus-storage/filesystem/fs.h"
#include "storage/ChunkManager.h"
#include "storage/FileManager.h"
#include "storage/Util.h"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"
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

void
CorruptFirstPostingListRowId(BinarySet& binary_set, uint32_t row_id) {
    milvus::Assemble(binary_set);
    auto index_data = binary_set.GetByName("index_data");
    ASSERT_NE(index_data, nullptr);
    auto* data = index_data->data.get();

    uint32_t unique_count = 0;
    std::memcpy(&unique_count, data, sizeof(uint32_t));
    ASSERT_GT(unique_count, 0);

    auto* string_offsets =
        reinterpret_cast<const uint32_t*>(data + sizeof(uint32_t));
    auto string_data_start = sizeof(uint32_t) + unique_count * sizeof(uint32_t);
    auto last_string_offset = string_offsets[unique_count - 1];
    uint32_t last_string_len = 0;
    std::memcpy(&last_string_len,
                data + string_data_start + last_string_offset,
                sizeof(uint32_t));
    auto post_list_offsets_start = string_data_start + last_string_offset +
                                   sizeof(uint32_t) + last_string_len;
    auto* post_list_offsets =
        reinterpret_cast<const uint32_t*>(data + post_list_offsets_start);
    auto post_list_data_start =
        post_list_offsets_start + unique_count * sizeof(uint32_t);
    auto first_posting_list =
        data + post_list_data_start + post_list_offsets[0];

    uint32_t posting_list_len = 0;
    std::memcpy(&posting_list_len, first_posting_list, sizeof(uint32_t));
    ASSERT_GT(posting_list_len, 0);
    std::memcpy(
        first_posting_list + sizeof(uint32_t), &row_id, sizeof(uint32_t));
}

}  // namespace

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
}  // namespace

namespace {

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

TEST_F(StringIndexSortTest, DirectReverseLookupMemoryAndMmap) {
    const std::vector<std::string> values{
        "", "short", std::string(256, 'x'), std::string("a\0b", 3), "null"};
    const bool valid[] = {true, true, true, true, false};
    auto source = milvus::index::CreateStringIndexSort({});
    source->Build(values.size(), values.data(), valid);
    for (bool mmap : {false, true}) {
        SCOPED_TRACE(mmap);
        auto binary = source->Serialize({});
        Config config;
        auto path = TestLocalPath + "direct_reverse_lookup.idx";
        if (mmap) {
            config[MMAP_FILE_PATH] = path;
        }
        auto index = milvus::index::CreateStringIndexSort({});
        index->Load(binary, config);
        for (size_t offset : {3, 1, 3, 0, 2, 4}) {
            std::string output = "unchanged";
            EXPECT_EQ(index->Reverse_Lookup(offset, output), valid[offset]);
            EXPECT_EQ(output, valid[offset] ? values[offset] : "unchanged");
            auto legacy = index->Reverse_Lookup(offset);
            EXPECT_EQ(legacy.has_value(), valid[offset]);
            if (legacy.has_value()) {
                EXPECT_EQ(*legacy, values[offset]);
            }
        }
        std::string output = "unchanged";
        EXPECT_FALSE(index->Reverse_Lookup(values.size() + 100, output));
        EXPECT_EQ(output, "unchanged");
        if (mmap) {
            std::remove(path.c_str());
        }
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

TEST_F(StringIndexSortTest, LoadRejectsOutOfRangePostingListRowId) {
    std::vector<std::string> values = {"a", "b", "c"};
    auto index = milvus::index::CreateStringIndexSort({});
    index->Build(values.size(), values.data());

    auto memory_binary_set = index->Serialize({});
    CorruptFirstPostingListRowId(memory_binary_set, values.size());
    auto memory_index = milvus::index::CreateStringIndexSort({});
    EXPECT_THROW(memory_index->Load(memory_binary_set), std::runtime_error);

    auto mmap_binary_set = index->Serialize({});
    CorruptFirstPostingListRowId(mmap_binary_set, values.size());
    Config mmap_config;
    mmap_config[MMAP_FILE_PATH] =
        TestLocalPath + "string_index_sort_corrupt_row_id.idx";
    auto mmap_index = milvus::index::CreateStringIndexSort({});
    EXPECT_THROW(mmap_index->Load(mmap_binary_set, mmap_config),
                 std::runtime_error);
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

// ============== Offsets over 4 GiB ==============

namespace milvus::index {
namespace {

using PlanOpType = milvus::proto::plan::OpType;

template <typename Fn>
void
ExpectSegcoreErrorCode(ErrorCode expected, Fn&& fn) {
    try {
        fn();
        FAIL() << "expected SegcoreError with code "
               << static_cast<int>(expected);
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), expected) << e.what();
    }
}

std::vector<uint8_t>
OffsetTable(const std::vector<uint32_t>& offsets) {
    std::vector<uint8_t> bytes(offsets.size() * sizeof(uint32_t));
    if (!offsets.empty()) {
        std::memcpy(bytes.data(), offsets.data(), bytes.size());
    }
    return bytes;
}

std::vector<size_t>
SetRows(const TargetBitmap& bitmap) {
    std::vector<size_t> rows;
    for (size_t i = 0; i < bitmap.size(); ++i) {
        if (bitmap[i]) {
            rows.push_back(i);
        }
    }
    return rows;
}

using Rows = std::vector<size_t>;

}  // namespace

TEST(StringIndexSortOffsetTableTest, TableWithoutWrapKeepsStoredOffsets) {
    const auto bytes = OffsetTable({0, 5, 100, 0xFFFFFFF0U});
    const auto table = StringIndexSortOffsetTable::Scan(bytes.data(), 4);
    EXPECT_EQ(table.WrapCount(), 0);
    EXPECT_EQ(table.Unwrap(0, 0), 0);
    EXPECT_EQ(table.Unwrap(3, 0xFFFFFFF0U), 0xFFFFFFF0ULL);
    EXPECT_EQ(StringIndexSortOffsetTable::Scan(nullptr, 0).WrapCount(), 0);
}

TEST(StringIndexSortOffsetTableTest, SingleWrapAddsHighBitsFromWrapIndex) {
    // True offsets: 0, 0xFFFFFF00, 0x100000010, 0x100000020.
    const auto bytes = OffsetTable({0, 0xFFFFFF00U, 0x10, 0x20});
    const auto table = StringIndexSortOffsetTable::Scan(bytes.data(), 4);
    EXPECT_EQ(table.WrapCount(), 1);
    EXPECT_EQ(table.Unwrap(1, 0xFFFFFF00U), 0xFFFFFF00ULL);
    EXPECT_EQ(table.Unwrap(2, 0x10), 0x100000010ULL);
    EXPECT_EQ(table.Unwrap(3, 0x20), 0x100000020ULL);
}

TEST(StringIndexSortOffsetTableTest, MultipleWrapsAccumulate) {
    // Each step is 0xC0000000 bytes, so offsets wrap at indexes 2, 3 and 4
    // (true offsets 0x180000000, 0x240000000 and 0x300000000).
    const auto bytes = OffsetTable(
        {0, 0xC0000000U, 0x80000000U, 0x40000000U, 0x00000000U, 0xC0000000U});
    const auto table = StringIndexSortOffsetTable::Scan(bytes.data(), 6);
    EXPECT_EQ(table.WrapCount(), 3);
    EXPECT_EQ(table.Unwrap(1, 0xC0000000U), 0xC0000000ULL);
    EXPECT_EQ(table.Unwrap(2, 0x80000000U), 0x180000000ULL);
    EXPECT_EQ(table.Unwrap(3, 0x40000000U), 0x240000000ULL);
    EXPECT_EQ(table.Unwrap(4, 0), 0x300000000ULL);
    EXPECT_EQ(table.Unwrap(5, 0xC0000000U), 0x3C0000000ULL);
}

TEST(StringIndexSortOffsetTableTest, WrapLandingOnExactMultipleOf4GiB) {
    // The third entry starts exactly at 2^32, so its stored offset is 0.
    const auto bytes = OffsetTable({0, 0xFFFFFFF0U, 0, 8});
    const auto table = StringIndexSortOffsetTable::Scan(bytes.data(), 4);
    EXPECT_EQ(table.WrapCount(), 1);
    EXPECT_EQ(table.Unwrap(2, 0), 0x100000000ULL);
    EXPECT_EQ(table.Unwrap(3, 8), 0x100000008ULL);
}

TEST(StringIndexSortOffsetTableTest, FirstOffsetMustBeZero) {
    const auto bytes = OffsetTable({4, 8});
    ExpectSegcoreErrorCode(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(StringIndexSortOffsetTable::Scan(bytes.data(), 2));
    });
}

TEST(StringIndexSortOffsetTableTest, AdjacentOffsetsCloserThanLengthPrefix) {
    for (const auto& offsets : std::vector<std::vector<uint32_t>>{
             {0, 3}, {0, 8, 8}, {0, 0xFFFFFFFEU, 1}}) {
        const auto bytes = OffsetTable(offsets);
        ExpectSegcoreErrorCode(ErrorCode::DataFormatBroken, [&] {
            static_cast<void>(
                StringIndexSortOffsetTable::Scan(bytes.data(), offsets.size()));
        });
    }
}

namespace {

StringIndexSortPayloadPlan
PlanSizes(const std::vector<size_t>& value_lengths,
          const std::vector<size_t>& posting_rows) {
    return PlanStringIndexSortPayload(
        value_lengths.size(),
        [&](size_t i) { return value_lengths[i]; },
        [&](size_t i) { return posting_rows[i]; });
}

}  // namespace

TEST(StringIndexSortPayloadPlanTest, VersionOneWhenNoOffsetWraps) {
    constexpr size_t kMaxValue = std::numeric_limits<uint32_t>::max() - 4;
    // The second value starts at 2^32 - 1, the largest unwrapped offset.
    const auto plan = PlanSizes({kMaxValue, 1}, {1, 1});
    EXPECT_EQ(plan.version, StringIndexSort::SERIALIZATION_VERSION);
    EXPECT_EQ(plan.bytes, 4 + 8 + (4 + kMaxValue) + (4 + 1) + 8 + 2 * 8 + 8);
}

TEST(StringIndexSortPayloadPlanTest, VersionTwoWhenStringOffsetWraps) {
    constexpr size_t kMaxValue = std::numeric_limits<uint32_t>::max() - 4;
    // The third value starts at 2^32 + 3.
    const auto plan = PlanSizes({kMaxValue, 0, 1}, {1, 1, 1});
    EXPECT_EQ(plan.version, StringIndexSort::WRAPPED_OFFSETS_VERSION);
    EXPECT_EQ(plan.bytes,
              4 + 12 + (4 + kMaxValue) + 4 + (4 + 1) + 12 + 3 * 8 + 8);
}

TEST(StringIndexSortPayloadPlanTest, VersionTwoWhenPostingOffsetWraps) {
    constexpr size_t kMaxRows = (std::numeric_limits<uint32_t>::max() - 4) / 4;
    // 4 + 4 * kMaxRows is 2^32 - 4, so the second posting starts below 2^32.
    EXPECT_EQ(PlanSizes({1, 1}, {kMaxRows, 1}).version,
              StringIndexSort::SERIALIZATION_VERSION);
    EXPECT_EQ(PlanSizes({1, 1, 1}, {kMaxRows, 1, 1}).version,
              StringIndexSort::WRAPPED_OFFSETS_VERSION);
}

TEST(StringIndexSortPayloadPlanTest, FormatLimitsAreUnsupported) {
    constexpr size_t kTooLong = std::numeric_limits<uint32_t>::max() - 3;
    ExpectSegcoreErrorCode(ErrorCode::Unsupported, [&] {
        static_cast<void>(PlanSizes({kTooLong}, {1}));
    });
    constexpr size_t kTooMany = (size_t{1} << 30) - 1;
    ExpectSegcoreErrorCode(ErrorCode::Unsupported, [&] {
        static_cast<void>(PlanSizes({1}, {kTooMany}));
    });
    // Too many unique values is rejected before any entry is visited.
    ExpectSegcoreErrorCode(ErrorCode::Unsupported, [&] {
        static_cast<void>(PlanStringIndexSortPayload(
            static_cast<size_t>(std::numeric_limits<int32_t>::max()) + 1,
            [](size_t) -> size_t { throw std::logic_error("visited"); },
            [](size_t) -> size_t { throw std::logic_error("visited"); }));
    });
}

TEST(StringIndexSortPayloadPlanTest, TooManyRowsIsUnsupported) {
    auto index = CreateStringIndexSort({});
    // The row count is checked before any value is read.
    ExpectSegcoreErrorCode(ErrorCode::Unsupported, [&] {
        index->Build(
            static_cast<size_t>(std::numeric_limits<uint32_t>::max()) + 1,
            nullptr);
    });
}

TEST(StringIndexSortVersionTest, UnwrappedPayloadKeepsVersionOneBytes) {
    std::vector<std::string> values = {"a", "bb", "a"};
    auto index = CreateStringIndexSort({});
    index->Build(values.size(), values.data());
    auto binary_set = index->Serialize({});
    milvus::Assemble(binary_set);

    auto append_u32 = [](std::vector<uint8_t>& out, uint32_t value) {
        const auto* raw = reinterpret_cast<const uint8_t*>(&value);
        out.insert(out.end(), raw, raw + sizeof(value));
    };
    // [count][string offsets][(len, bytes)...][posting offsets]
    // [(count, rows)...][magic]
    std::vector<uint8_t> expected;
    for (uint32_t word : {2U, 0U, 5U}) {
        append_u32(expected, word);
    }
    expected.insert(expected.end(), {1, 0, 0, 0, 'a', 2, 0, 0, 0, 'b', 'b'});
    for (uint32_t word : {0U, 12U, 2U, 0U, 2U, 1U, 1U}) {
        append_u32(expected, word);
    }
    const auto magic = StringIndexSort::MAGIC_CODE;
    const auto* magic_bytes = reinterpret_cast<const uint8_t*>(&magic);
    expected.insert(expected.end(), magic_bytes, magic_bytes + sizeof(magic));

    auto index_data = binary_set.GetByName("index_data");
    ASSERT_NE(index_data, nullptr);
    ASSERT_EQ(static_cast<size_t>(index_data->size), expected.size());
    EXPECT_EQ(
        std::memcmp(index_data->data.get(), expected.data(), expected.size()),
        0);

    auto version = binary_set.GetByName("version");
    ASSERT_NE(version, nullptr);
    uint32_t stored_version = 0;
    std::memcpy(&stored_version, version->data.get(), sizeof(uint32_t));
    EXPECT_EQ(stored_version, StringIndexSort::SERIALIZATION_VERSION);
}

TEST(StringIndexSortVersionTest, LoadAcceptsVersionOneAndTwoOnly) {
    std::vector<std::string> values = {"a", "b", "a"};
    auto index = CreateStringIndexSort({});
    index->Build(values.size(), values.data());
    const std::string key = "a";

    for (const uint32_t version :
         {StringIndexSort::SERIALIZATION_VERSION,
          StringIndexSort::WRAPPED_OFFSETS_VERSION,
          StringIndexSort::WRAPPED_OFFSETS_VERSION + 1}) {
        for (const bool mmap : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << "version " << version << " mmap " << mmap);
            auto binary_set = index->Serialize({});
            milvus::Assemble(binary_set);
            auto version_data = binary_set.GetByName("version");
            ASSERT_NE(version_data, nullptr);
            std::memcpy(version_data->data.get(), &version, sizeof(version));

            Config config;
            if (mmap) {
                config[MMAP_FILE_PATH] = TestLocalPath +
                                         "string_index_sort_version_" +
                                         std::to_string(version) + ".idx";
            }
            auto loaded = CreateStringIndexSort({});
            if (version == StringIndexSort::WRAPPED_OFFSETS_VERSION + 1) {
                ExpectSegcoreErrorCode(ErrorCode::Unsupported, [&] {
                    loaded->LoadWithoutAssemble(binary_set, config);
                });
                continue;
            }
            loaded->LoadWithoutAssemble(binary_set, config);
            EXPECT_EQ(loaded->In(1, &key).count(), 2);
        }
    }
    StringIndexSort::CheckSerializationVersion(
        StringIndexSort::SERIALIZATION_VERSION);
    StringIndexSort::CheckSerializationVersion(
        StringIndexSort::WRAPPED_OFFSETS_VERSION);
    ExpectSegcoreErrorCode(ErrorCode::Unsupported, [] {
        StringIndexSort::CheckSerializationVersion(0);
    });
}

TEST(StringIndexSortVersionTest, PostingSectionSizeMismatchIsDataFormatBroken) {
    std::vector<std::string> values = {"a", "b"};
    auto index = CreateStringIndexSort({});
    index->Build(values.size(), values.data());
    auto binary_set = index->Serialize({});
    milvus::Assemble(binary_set);
    auto index_data = binary_set.GetByName("index_data");
    ASSERT_NE(index_data, nullptr);
    // Layout: [2][0][5][1 'a'][1 'b'][0][8][1 0][1 1][magic]. Claim the last
    // posting list holds 2 rows, so the section overruns the magic code.
    const size_t last_posting_count_at = 4 + 8 + 10 + 8 + 8;
    const uint32_t bad_count = 2;
    std::memcpy(index_data->data.get() + last_posting_count_at,
                &bad_count,
                sizeof(bad_count));
    auto loaded = CreateStringIndexSort({});
    ExpectSegcoreErrorCode(ErrorCode::DataFormatBroken, [&] {
        loaded->LoadWithoutAssemble(binary_set, {});
    });
}

namespace {

struct SparseValue {
    size_t length;
    char first;
    char last;
};

struct SparsePosting {
    // Number of row ids. Only a count of 1 writes its row id; larger lists
    // stay as holes (row id 0).
    size_t count;
    uint32_t row;
};

// Writes a StringIndexSort payload to a sparse file. Only the section headers,
// the first and last byte of each value and the single-row posting lists are
// written; everything else stays as holes. Returns the payload size.
size_t
WriteSparsePayload(int fd,
                   const std::vector<SparseValue>& values,
                   const std::vector<SparsePosting>& postings) {
    auto write_at = [&](size_t offset, const void* data, size_t size) {
        EXPECT_EQ(::pwrite(fd, data, size, static_cast<off_t>(offset)),
                  static_cast<ssize_t>(size));
    };
    auto write_u32 = [&](size_t offset, uint32_t value) {
        write_at(offset, &value, sizeof(value));
    };
    const auto count = static_cast<uint32_t>(values.size());
    const size_t string_offsets = sizeof(uint32_t);
    const size_t string_data = string_offsets + count * sizeof(uint32_t);
    write_u32(0, count);
    size_t section = 0;
    for (size_t i = 0; i < values.size(); ++i) {
        // Stored modulo 2^32, as the writer does.
        write_u32(string_offsets + i * sizeof(uint32_t),
                  static_cast<uint32_t>(section));
        const auto at = string_data + section;
        write_u32(at, static_cast<uint32_t>(values[i].length));
        write_at(at + sizeof(uint32_t), &values[i].first, 1);
        write_at(
            at + sizeof(uint32_t) + values[i].length - 1, &values[i].last, 1);
        section += sizeof(uint32_t) + values[i].length;
    }
    const size_t posting_offsets = string_data + section;
    const size_t posting_data = posting_offsets + count * sizeof(uint32_t);
    section = 0;
    for (size_t i = 0; i < postings.size(); ++i) {
        write_u32(posting_offsets + i * sizeof(uint32_t),
                  static_cast<uint32_t>(section));
        const auto at = posting_data + section;
        write_u32(at, static_cast<uint32_t>(postings[i].count));
        if (postings[i].count == 1) {
            write_u32(at + sizeof(uint32_t), postings[i].row);
        }
        section += sizeof(uint32_t) + postings[i].count * sizeof(uint32_t);
    }
    const size_t magic_at = posting_data + section;
    const auto magic = StringIndexSort::MAGIC_CODE;
    write_at(magic_at, &magic, sizeof(magic));
    const size_t size = magic_at + sizeof(magic);
    // The mmap impl maps the 32-byte aligned size plus one padding byte.
    const size_t mapped = (size + 31) / 32 * 32 + 1;
    EXPECT_EQ(::ftruncate(fd, static_cast<off_t>(mapped)), 0);
    return size;
}

class StringIndexSortSparseFile {
 public:
    explicit StringIndexSortSparseFile(const std::string& name)
        : path_(TestLocalPath + name) {
        std::filesystem::create_directories(TestLocalPath);
        fd_ = ::open(path_.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0600);
    }

    ~StringIndexSortSparseFile() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
        ::unlink(path_.c_str());
    }

    int
    fd() const {
        return fd_;
    }

    const std::string&
    path() const {
        return path_;
    }

 private:
    std::string path_;
    int fd_{-1};
};

}  // namespace

TEST(StringIndexSortOver4GiBTest, MmapStringSectionWithWrappedOffsets) {
    constexpr size_t kFirstBig = (size_t{1} << 32) - 9;
    constexpr size_t kBig = size_t{3} << 30;
    // True string offsets: 0, 5, 2^32, 2^32+5, 7G+9, 10G+13. Entry 2 starts
    // exactly at 4 GiB (stored 0) and entry 5 crosses 8 GiB, so the stored
    // offset table wraps twice.
    const std::vector<SparseValue> values{{1, 'a', 'a'},
                                          {kFirstBig, 'b', 'y'},
                                          {1, 'c', 'c'},
                                          {kBig, 'd', 'z'},
                                          {kBig, 'e', 'z'},
                                          {2, 'f', 'g'}};
    std::vector<SparsePosting> postings;
    for (uint32_t i = 0; i < values.size(); ++i) {
        postings.push_back({1, i});
    }
    constexpr size_t kRows = 7;  // Row 6 is null.

    StringIndexSortSparseFile file("string_index_sort_over_4gib_strings.idx");
    ASSERT_GE(file.fd(), 0);
    const auto size = WriteSparsePayload(file.fd(), values, postings);
    ASSERT_GT(size, size_t{10} << 30);

    TargetBitmap valid(kRows, true);
    valid.reset(6);
    std::vector<int32_t> idx_to_offsets(kRows);
    StringIndexSortMmapImpl impl;
    impl.SetMmapFilePath(file.path());
    impl.LoadFromFile(size, kRows, valid, idx_to_offsets);
    EXPECT_EQ(idx_to_offsets, (std::vector<int32_t>{0, 1, 2, 3, 4, 5, -1}));

    const std::vector<std::string> in_values{"c", "fg", "zz"};
    // Without the row -> ordinal map rows come from postings; with it, from
    // a scan of the map.
    const int32_t* const position_maps[] = {nullptr, idx_to_offsets.data()};
    for (const int32_t* positions : position_maps) {
        SCOPED_TRACE(positions == nullptr ? "postings" : "positions");
        EXPECT_EQ(
            SetRows(impl.In(
                in_values.size(), in_values.data(), kRows, valid, positions)),
            (Rows{2, 5}));
        EXPECT_EQ(
            SetRows(impl.NotIn(1, in_values.data(), kRows, valid, positions)),
            (Rows{0, 1, 3, 4, 5}));
        EXPECT_EQ(
            SetRows(impl.Range(
                "c", milvus::OpType::GreaterEqual, kRows, valid, positions)),
            (Rows{2, 3, 4, 5}));
        EXPECT_EQ(SetRows(impl.Range(
                      "b", milvus::OpType::LessThan, kRows, valid, positions)),
                  (Rows{0}));
        EXPECT_EQ(
            SetRows(impl.Range("c", true, "e", false, kRows, valid, positions)),
            (Rows{2, 3}));
    }
    EXPECT_EQ(SetRows(impl.PrefixMatch("f", kRows)), (Rows{5}));
    EXPECT_EQ(SetRows(impl.PatternMatch("c%", PlanOpType::Match, kRows)),
              (Rows{2}));
    EXPECT_EQ(SetRows(impl.PatternMatch("f_", PlanOpType::Match, kRows)),
              (Rows{5}));
    EXPECT_EQ(SetRows(impl.PatternMatch("z", PlanOpType::PostfixMatch, kRows)),
              (Rows{3, 4}));
    EXPECT_EQ(SetRows(impl.PatternMatch("fg", PlanOpType::PostfixMatch, kRows)),
              (Rows{5}));
    for (const auto& [row, expected] :
         std::vector<std::pair<size_t, std::string>>{
             {0, "a"}, {2, "c"}, {5, "fg"}}) {
        EXPECT_EQ(impl.Reverse_Lookup(row,
                                      kRows,
                                      valid,
                                      idx_to_offsets.data(),
                                      idx_to_offsets.size())
                      .value_or("<null>"),
                  expected);
    }
    EXPECT_FALSE(
        impl.Reverse_Lookup(6, kRows, valid, idx_to_offsets.data(), kRows)
            .has_value());
}

TEST(StringIndexSortOver4GiBTest, MmapPostingSectionWithWrappedOffsets) {
    constexpr size_t kMaxRows = (std::numeric_limits<uint32_t>::max() - 4) / 4;
    // True posting offsets: 0, 2^32-4, 2^32+4. The third offset wraps. The
    // first posting list is a hole of kMaxRows row ids that is never read.
    const std::vector<SparseValue> values{
        {1, 'a', 'a'}, {1, 'b', 'b'}, {1, 'c', 'c'}};
    const std::vector<SparsePosting> postings{{kMaxRows, 0}, {1, 1}, {1, 2}};
    constexpr size_t kRows = 3;

    StringIndexSortSparseFile file("string_index_sort_over_4gib_postings.idx");
    ASSERT_GE(file.fd(), 0);
    const auto size = WriteSparsePayload(file.fd(), values, postings);
    ASSERT_GT(size, size_t{1} << 32);

    TargetBitmap valid(kRows, true);
    std::vector<int32_t> idx_to_offsets{0, 1, 2};
    StringIndexSortMmapImpl impl;
    impl.SetMmapFilePath(file.path());
    // Rebuilding idx_to_offsets would read the large posting list.
    impl.LoadFromFile(size,
                      kRows,
                      valid,
                      idx_to_offsets,
                      /*skip_idx_to_offsets=*/true);

    const std::vector<std::string> in_values{"b", "c"};
    EXPECT_EQ(SetRows(impl.In(
                  in_values.size(), in_values.data(), kRows, valid, nullptr)),
              (Rows{1, 2}));
    EXPECT_EQ(SetRows(impl.Range(
                  "a", milvus::OpType::GreaterThan, kRows, valid, nullptr)),
              (Rows{1, 2}));
    EXPECT_EQ(impl.Reverse_Lookup(2, kRows, valid, idx_to_offsets.data(), kRows)
                  .value_or("<null>"),
              "c");
}

TEST(StringIndexSortOver4GiBTest, LargePayloadWithBrokenOffsetTable) {
    constexpr size_t kBig = size_t{3} << 30;
    // Two big values push the payload over 4 GiB, so the loader scans the
    // offset tables. Then corrupt the first stored string offset.
    const std::vector<SparseValue> values{
        {kBig, 'a', 'a'}, {kBig, 'b', 'b'}, {1, 'c', 'c'}};
    const std::vector<SparsePosting> postings{{1, 0}, {1, 1}, {1, 2}};
    StringIndexSortSparseFile file("string_index_sort_over_4gib_broken.idx");
    ASSERT_GE(file.fd(), 0);
    const auto size = WriteSparsePayload(file.fd(), values, postings);
    ASSERT_GT(size, size_t{1} << 32);
    const uint32_t bad_first_offset = 4;
    ASSERT_EQ(::pwrite(file.fd(),
                       &bad_first_offset,
                       sizeof(bad_first_offset),
                       sizeof(uint32_t)),
              static_cast<ssize_t>(sizeof(bad_first_offset)));

    TargetBitmap valid(3, true);
    std::vector<int32_t> idx_to_offsets(3);
    StringIndexSortMmapImpl impl;
    impl.SetMmapFilePath(file.path());
    ExpectSegcoreErrorCode(ErrorCode::DataFormatBroken, [&] {
        impl.LoadFromFile(size, 3, valid, idx_to_offsets);
    });
}

TEST_F(StringIndexSortTest,
       NestedElementNullableNativeListRoundTripAndAllNull) {
    storage::StorageConfig storage_config;
    storage_config.storage_type = "local";
    storage_config.root_path = TestLocalPath;
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = storage::InitArrowFileSystem(storage_config);

    int64_t build_id = 9200;
    for (const bool all_null : {false, true}) {
        for (const bool enable_mmap : {false, true}) {
            SCOPED_TRACE(
                fmt::format("all_null={} mmap={}", all_null, enable_mmap));
            proto::schema::FieldSchema schema;
            schema.set_fieldid(101);
            schema.set_name("items[tags]");
            schema.set_data_type(proto::schema::DataType::Array);
            schema.set_element_type(proto::schema::DataType::VarChar);
            schema.set_nullable(false);
            schema.set_element_nullable(true);
            const auto meta = FieldMeta::ParseFrom(schema);

            auto child = std::make_shared<arrow::StringBuilder>();
            arrow::ListBuilder list(
                arrow::default_memory_pool(), child, GetArrowDataType(meta));
            ASSERT_TRUE(list.Append().ok());
            if (all_null) {
                ASSERT_TRUE(child->AppendNull().ok());
                ASSERT_TRUE(child->AppendNull().ok());
                ASSERT_TRUE(child->AppendNull().ok());
            } else {
                ASSERT_TRUE(child->Append("aa").ok());
                ASSERT_TRUE(child->AppendNull().ok());
                ASSERT_TRUE(child->Append("bb").ok());
            }
            std::shared_ptr<arrow::Array> arr;
            ASSERT_TRUE(list.Finish(&arr).ok());
            auto fd = storage::CreateFieldData(DataType::ARRAY,
                                               DataType::NONE,
                                               false,
                                               1,
                                               0,
                                               meta.get_array_type_schema());
            fd->FillFieldData(arr);

            storage::FieldDataMeta fm_meta{1, 2, 3, 101, schema};
            storage::IndexMeta idx_meta{3, 101, build_id, 1};
            storage::FileManagerContext ctx(
                fm_meta, idx_meta, chunk_manager, fs);
            auto idx = std::make_shared<StringIndexSort>(ctx, true);
            idx->BuildWithFieldData({fd});
            auto files = idx->UploadUnified({})->GetIndexFiles();

            ctx.set_for_loading_index(true);
            auto loaded = std::make_shared<StringIndexSort>(ctx, true);
            Config cfg;
            cfg["index_files"] = files;
            cfg[milvus::LOAD_PRIORITY] =
                milvus::proto::common::LoadPriority::HIGH;
            if (enable_mmap) {
                cfg[MMAP_FILE_PATH] = fmt::format(
                    "{}/str_elem_null_mmap_{}", TestLocalPath, build_id);
            }
            loaded->LoadUnified(cfg);

            EXPECT_TRUE(loaded->IsNestedIndex());
            EXPECT_EQ(loaded->Count(), 3);
            const auto is_null = loaded->IsNull();
            const std::string key = "aa";
            const auto eq = loaded->In(1, &key);
            const auto neq = loaded->NotIn(1, &key);
            for (size_t i = 0; i < 3; ++i) {
                EXPECT_EQ(bool(is_null[i]), all_null || i == 1) << i;
                EXPECT_EQ(bool(eq[i]), !all_null && i == 0) << i;
                EXPECT_EQ(bool(neq[i]), !all_null && i == 2) << i;
            }
            ++build_id;
        }
    }
}

}  // namespace milvus::index
