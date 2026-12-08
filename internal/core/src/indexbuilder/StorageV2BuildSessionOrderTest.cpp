// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "index/test_utils/AvocetTestBackends.h"
#include <gtest/gtest.h>

#include <arrow/api.h>
#include <parquet/arrow/writer.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>
#include <mutex>
#include <numeric>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/IVectorReader.h"
#include "index/PackedIndexLoad.h"
#include "indexbuilder/index_c.h"
#include "indexbuilder/test_utils/SourceBuildTestUtils.h"
#include "folly/ScopeGuard.h"
#include "knowhere/comp/index_param.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/common/metadata.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "storage/DiskFileManagerImpl.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/test_utils/TrackingFileSystem.h"
#include "segcore/segment_c.h"

namespace milvus::indexbuilder::test {
namespace {

// Distinct, well-spread integer-valued vectors derived from the row ID.
// HNSW recall is unreliable on degenerate inputs such as collinear vectors.
std::array<float, 4>
VectorOf(int64_t row) {
    std::array<float, 4> vector{};
    for (size_t col = 0; col < vector.size(); ++col) {
        // splitmix64 finalizer.
        uint64_t z = (static_cast<uint64_t>(row) * vector.size() + col + 1) *
                     0x9E3779B97F4A7C15ULL;
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
        z ^= z >> 31;
        vector[col] = static_cast<float>(z % 256);
    }
    return vector;
}

class StorageV2BuildSessionOrderTest : public SourceBuildTest {
 protected:
    std::string
    Path(int64_t field_id, int64_t log_id) const {
        return directory_->Path() + "/" + std::to_string(field_id) + "/" +
               std::to_string(log_id);
    }

    void
    WriteColumn(const PreparedBuild& prepared,
                int64_t field_id,
                int64_t log_id,
                const std::shared_ptr<arrow::Array>& values,
                int64_t rows_per_group = 0) const {
        const auto& fs = prepared.file_manager_context.fs;
        ASSERT_TRUE(
            fs->CreateDir(directory_->Path() + "/" + std::to_string(field_id))
                .ok());
        const auto schema = arrow::schema({arrow::field(
            "values",
            values->type(),
            false,
            arrow::key_value_metadata({milvus_storage::ARROW_FIELD_ID_KEY},
                                      {std::to_string(field_id)}))});
        auto sink_result = fs->OpenOutputStream(Path(field_id, log_id));
        ASSERT_TRUE(sink_result.ok()) << sink_result.status().ToString();
        auto sink = sink_result.ValueOrDie();
        auto writer_result = ::parquet::arrow::FileWriter::Open(
            *schema, arrow::default_memory_pool(), sink);
        ASSERT_TRUE(writer_result.ok()) << writer_result.status().ToString();
        auto writer = std::move(writer_result).ValueOrDie();
        milvus_storage::GroupFieldIDList groups;
        groups.AddFieldIDList(milvus_storage::FieldIDList({field_id}));
        milvus_storage::RowGroupMetadataVector row_groups;
        if (rows_per_group == 0)
            rows_per_group = values->length();
        ASSERT_GT(rows_per_group, 0);
        for (int64_t offset = 0; offset < values->length();
             offset += rows_per_group) {
            const auto rows =
                std::min(rows_per_group, values->length() - offset);
            ASSERT_TRUE(writer->NewBufferedRowGroup().ok());
            ASSERT_TRUE(writer
                            ->WriteRecordBatch(*arrow::RecordBatch::Make(
                                schema, rows, {values->Slice(offset, rows)}))
                            .ok());
            row_groups.Add(
                milvus_storage::RowGroupMetadata(rows * 16, rows, offset));
        }
        ASSERT_TRUE(
            writer
                ->AddKeyValueMetadata(arrow::key_value_metadata(
                    {milvus_storage::GROUP_FIELD_ID_LIST_META_KEY,
                     milvus_storage::ROW_GROUP_META_KEY,
                     milvus_storage::STORAGE_VERSION_KEY},
                    {groups.Serialize(), row_groups.Serialize(), "1.0.0"}))
                .ok());
        ASSERT_TRUE(writer->Close().ok());
        ASSERT_TRUE(sink->Close().ok());
    }

    void
    WriteIntegers(const PreparedBuild& prepared,
                  int64_t field_id,
                  int64_t log_id,
                  const std::vector<int64_t>& values) const {
        arrow::Int64Builder builder;
        ASSERT_TRUE(builder.AppendValues(values).ok());
        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        ASSERT_NO_FATAL_FAILURE(WriteColumn(prepared, field_id, log_id, array));
    }
};

class StorageV2NativeCancellationTest
    : public StorageV2BuildSessionOrderTest,
      public testing::WithParamInterface<std::tuple<const char*, bool>> {
 protected:
    // Load through the actual C status boundary when requested, retaining its code.
    void
    Load(BuildSession& session,
         const folly::CancellationToken& token,
         CLoadCancellationSource source) const {
        if (!std::get<1>(GetParam())) {
            session.LoadData(token);
            return;
        }
        const auto status = LoadIndexDataWithCancellation(&session, source);
        const auto release = folly::makeGuard([&] {
            if (status.error_code != Success)
                std::free(const_cast<char*>(status.error_msg));
        });
        if (status.error_code != Success)
            throw SegcoreError(static_cast<ErrorCode>(status.error_code),
                               status.error_msg);
    }

    // Capture names and sizes, so a failed load cannot silently publish files.
    auto
    Files() const {
        std::vector<std::pair<std::string, uintmax_t>> files;
        for (const auto& entry :
             std::filesystem::recursive_directory_iterator(directory_->Path()))
            if (entry.is_regular_file())
                files.emplace_back(entry.path().string(), entry.file_size());
        std::sort(files.begin(), files.end());
        return files;
    }

    void
    CheckCancellation(bool before_read) {
        constexpr int64_t rows = 1024;
        auto prepared =
            Prepare(DataType::INT64,
                    DataType::NONE,
                    false,
                    index::INVERTED_INDEX_TYPE,
                    rows,
                    1,
                    {{index::AVOCET_BUILD_MODE, std::get<0>(GetParam())}},
                    6);
        arrow::Int64Builder builder;
        for (int64_t row = 0; row < rows; ++row)
            ASSERT_TRUE(builder.Append(row).ok());
        std::shared_ptr<arrow::Array> values;
        ASSERT_TRUE(builder.Finish(&values).ok());
        ASSERT_NO_FATAL_FAILURE(
            WriteColumn(prepared, 100, 2, values, rows / 4));
        prepared.request.source = StorageV2BuildSource{{{Path(100, 2)}}};
        auto staging =
            storage::LocalDirectory::CreateOwned(directory_->Path(),
                                                 "cancel-stage-XXXXXX",
                                                 "StorageV2 cancellation");
        prepared.request.staging_parent = staging->Path();
        prepared.request.params["local_dir"] = staging->Path();

        // Two worker blocks, each containing two physical row groups.
        const auto previous_slice =
            FILE_SLICE_SIZE.exchange(DEFAULT_FIELD_MAX_MEMORY_LIMIT / 2);
        const auto restore_slice =
            folly::makeGuard([&] { FILE_SLICE_SIZE.store(previous_slice); });
        auto metadata_reader = milvus_storage::FileRowGroupReader::Make(
            prepared.file_manager_context.fs, Path(100, 2));
        ASSERT_TRUE(metadata_reader.ok());
        const auto metadata =
            (*metadata_reader)->file_metadata()->GetParquetMetadata();
        ASSERT_EQ(metadata->num_row_groups(), 4);
        std::array<int64_t, 2> offsets;
        for (size_t i = 0; i < offsets.size(); ++i) {
            const auto column = metadata->RowGroup(i * 2)->ColumnChunk(0);
            offsets[i] = column->has_dictionary_page()
                             ? column->dictionary_page_offset()
                             : column->data_page_offset();
        }
        ASSERT_TRUE((*metadata_reader)->Close().ok());
        const auto original_fs = prepared.file_manager_context.fs;
        auto workers = std::make_shared<storage::test::WorkerReadState>();
        prepared.file_manager_context.fs =
            std::make_shared<storage::test::TrackingFileSystem>(original_fs,
                                                                workers);
        const auto before_files = Files();
        BuildSession session(prepared.request, prepared.file_manager_context);
        folly::CancellationSource cancellation;
        const auto c_source = NewLoadCancellationSource();
        const auto release_source =
            folly::makeGuard([&] { ReleaseLoadCancellationSource(c_source); });
        const auto cancel = [&] {
            cancellation.requestCancellation();
            CancelLoadCancellationSource(c_source);
        };
        const auto expect_cancelled = [&](auto&& operation) {
            try {
                operation();
                ADD_FAILURE() << "cancelled StorageV2 load succeeded";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), FollyCancel);
            }
        };
        if (before_read) {
            // Count every open as a worker open in this synchronous call.
            workers->caller = std::thread::id{};
            cancel();
            expect_cancelled(
                [&] { Load(session, cancellation.getToken(), c_source); });
            EXPECT_EQ(workers->opened.load(), 0);
        } else {
            std::mutex mutex;
            std::condition_variable cv;
            std::array<bool, 2> entered{};
            std::array<bool, 2> release{};
            workers->before_read = [&](int64_t position, int64_t) {
                const auto found =
                    std::find(offsets.begin(), offsets.end(), position);
                if (found == offsets.end())
                    return arrow::Status::OK();
                std::unique_lock lock(mutex);
                const auto block = found - offsets.begin();
                entered[block] = true;
                cv.notify_all();
                cv.wait(lock, [&] { return release[block]; });
                return arrow::Status::OK();
            };
            auto pending = std::async(std::launch::async, [&] {
                workers->caller = std::this_thread::get_id();
                Load(session, cancellation.getToken(), c_source);
            });
            // Drain even when a fatal test assertion returns early.
            const auto drain = folly::makeGuard([&] {
                {
                    const std::lock_guard lock(mutex);
                    release.fill(true);
                    cv.notify_all();
                }
                if (pending.valid())
                    pending.wait();
            });
            {
                std::unique_lock lock(mutex);
                ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(10), [&] {
                    return entered[0] && entered[1];
                }));
            }
            EXPECT_EQ(workers->active.load(), 2);
            cancel();
            {
                const std::lock_guard lock(mutex);
                release[0] = true;
                cv.notify_all();
            }
            // The first block can now reach the cancelled consumer while the
            // second still owns its file. Cancellation must drain that sibling.
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(10);
            while (workers->active.load() == 2 &&
                   std::chrono::steady_clock::now() < deadline)
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            EXPECT_EQ(workers->active.load(), 1);
            EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(50)),
                      std::future_status::timeout);
            {
                const std::lock_guard lock(mutex);
                release.fill(true);
                cv.notify_all();
            }
            expect_cancelled([&] { pending.get(); });
            EXPECT_EQ(workers->opened.load(), 2);
        }
        EXPECT_EQ(workers->active.load(), 0);
        EXPECT_THROW(session.LoadData(), SegcoreError);
        EXPECT_THROW(session.TryReserveBuild(), SegcoreError);
        EXPECT_THROW(session.Build(), SegcoreError);
        EXPECT_THROW(session.Publish(), SegcoreError);
        EXPECT_EQ(Files(), before_files);
        EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));

        // Recreate the one-shot session, then verify the actual published native index.
        prepared.file_manager_context.fs = original_fs;
        const auto stats = Publish(prepared);
        ASSERT_EQ(stats.Files().size(), 1);
        const auto source = index::InspectPackedIndexFile(
            {stats.Files()[0].file_name},
            prepared.file_manager_context,
            prepared.request.output.storage_namespace,
            nullptr,
            6);
        EXPECT_EQ(source.Metadata().at("inverted_engine"), "avocet");
        EXPECT_EQ(source.Metadata().at(index::SCALAR_INDEX_ENGINE_VERSION), 6);
        for (const bool mmap : {false, true}) {
            const auto reader = Open(prepared, stats, mmap);
            const auto* predicate =
                dynamic_cast<const index::IScalarPredicateReader<int64_t>*>(
                    reader.get());
            ASSERT_NE(predicate, nullptr);
            for (int64_t row = 0; row < rows; ++row) {
                const auto hits = predicate->In(1, &row);
                ASSERT_EQ(hits.size(), rows);
                ASSERT_EQ(hits.count(), 1);
                ASSERT_TRUE(hits[row]);
            }
        }
        EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
    }
};

TEST_P(StorageV2NativeCancellationTest, PrecancelDoesNotOpenParquet) {
    CheckCancellation(true);
}

TEST_P(StorageV2NativeCancellationTest, InflightDrainsAndRebuilds) {
    CheckCancellation(false);
}

INSTANTIATE_TEST_SUITE_P(Avocet,
                         StorageV2NativeCancellationTest,
                         testing::Combine(
                             ::testing::ValuesIn(
                                 milvus::index::test::AvocetTestBackendIds()),
                             testing::Bool()),
                         [](const auto& info) {
                             return std::string(std::get<0>(info.param)) +
                                    (std::get<1>(info.param) ? "Capi" : "Cpp");
                         });

TEST_F(StorageV2BuildSessionOrderTest, BothReadersSortNumericBinlogIds) {
    const auto prepared = Prepare(
        DataType::INT64, DataType::NONE, false, index::ASCENDING_SORT, 4, 1);
    ASSERT_NO_FATAL_FAILURE(WriteIntegers(prepared, 100, 10, {20, 21}));
    ASSERT_NO_FATAL_FAILURE(WriteIntegers(prepared, 100, 2, {10, 11}));
    std::vector<std::vector<std::string>> files{{Path(100, 10), Path(100, 2)}};
    const auto original_files = files;
    const std::vector<int64_t> expected{10, 11, 20, 21};
    const auto values = [](const std::vector<FieldDataPtr>& batches) {
        std::vector<int64_t> output;
        for (const auto& batch : batches) {
            const auto* data = static_cast<const int64_t*>(batch->Data());
            output.insert(output.end(), data, data + batch->get_num_rows());
        }
        return output;
    };
    std::vector<FieldDataPtr> streamed;
    const auto outcome = storage::VisitFieldDataFromStorageV2(
        files,
        100,
        DataType::INT64,
        DataType::NONE,
        1,
        prepared.file_manager_context.fs,
        [&](FieldDataPtr batch) {
            streamed.push_back(std::move(batch));
            return storage::VisitControl::Continue;
        });
    EXPECT_EQ(outcome, storage::VisitOutcome::Exhausted);
    EXPECT_EQ(values(streamed), expected);
    EXPECT_EQ(files, original_files);
    const auto collected =
        storage::GetFieldDatasFromStorageV2(files,
                                            100,
                                            DataType::INT64,
                                            DataType::NONE,
                                            1,
                                            prepared.file_manager_context.fs);
    EXPECT_EQ(values(collected), expected);
    // Keep all caller-owned source metadata unchanged for another field/pass.
    EXPECT_EQ(files, original_files);
}

TEST_F(StorageV2BuildSessionOrderTest, ScalarPredicateUsesNumericBinlogOrder) {
    auto prepared = Prepare(
        DataType::INT64, DataType::NONE, false, index::ASCENDING_SORT, 4, 1);
    ASSERT_NO_FATAL_FAILURE(WriteIntegers(prepared, 100, 2, {10, 11}));
    ASSERT_NO_FATAL_FAILURE(WriteIntegers(prepared, 100, 10, {20, 21}));
    // Lexicographic ordering and request ordering both put log 10 first.
    prepared.request.source =
        StorageV2BuildSource{{{Path(100, 10), Path(100, 2)}}};
    const auto stats = Publish(prepared);
    auto reader = Open(prepared, stats);
    ASSERT_NE(reader, nullptr);
    const auto* predicate =
        dynamic_cast<const index::IScalarPredicateReader<int64_t>*>(
            reader.get());
    ASSERT_NE(predicate, nullptr);
    for (const auto [value, row] :
         {std::pair<int64_t, size_t>{10, 0}, {11, 1}, {20, 2}, {21, 3}}) {
        const auto hits = predicate->In(1, &value);
        ASSERT_EQ(hits.size(), 4);
        EXPECT_EQ(hits.count(), 1);
        EXPECT_TRUE(hits[row]) << "value=" << value;
    }
}

TEST_F(StorageV2BuildSessionOrderTest, VectorAndOptionalFieldKeepRowIds) {
    constexpr int64_t rows = 1024;
    constexpr int64_t dim = 4;
    constexpr int64_t side_field_id = 101;
    const OptFieldT opt_fields{{side_field_id,
                                std::make_tuple("tenant",
                                                DataType::INT64,
                                                DataType::NONE,
                                                std::vector<std::string>{})}};
    auto prepared = Prepare(DataType::VECTOR_FLOAT,
                            DataType::NONE,
                            false,
                            knowhere::IndexEnum::INDEX_HNSW,
                            rows,
                            dim,
                            {{index::METRIC_TYPE, "L2"},
                             {knowhere::indexparam::M, 16},
                             {knowhere::indexparam::EFCONSTRUCTION, 96},
                             {"mv_build_minimum_category_size", 128}});
    // Prepare serializes ordinary index params as strings. Optional-field
    // metadata is a typed config value, as produced by AdaptOptionalFields.
    prepared.request.params[PARTITION_KEY_ISOLATION_KEY] = true;
    prepared.request.params[VEC_OPT_FIELDS] = opt_fields;
    for (const auto [log_id, begin] :
         {std::pair<int64_t, int64_t>{2, 0}, {10, rows / 2}}) {
        arrow::FixedSizeBinaryBuilder builder(
            arrow::fixed_size_binary(dim * sizeof(float)));
        for (int64_t row = begin; row < begin + rows / 2; ++row) {
            const auto vector = VectorOf(row);
            ASSERT_TRUE(
                builder.Append(reinterpret_cast<const uint8_t*>(vector.data()))
                    .ok());
        }
        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        ASSERT_NO_FATAL_FAILURE(WriteColumn(prepared, 100, log_id, array));
        std::vector<int64_t> tenants(rows / 2);
        for (int64_t i = 0; i < rows / 2; ++i) {
            const auto row = begin + i;
            tenants[i] =
                row < rows / 4 || (row >= rows / 2 && row < 5 * rows / 8) ? 2
                : row < rows / 2                                          ? 3
                                                                          : 4;
        }
        ASSERT_NO_FATAL_FAILURE(
            WriteIntegers(prepared, side_field_id, log_id, tenants));
    }
    const std::vector<std::vector<std::string>> files{
        {Path(side_field_id, 10), Path(side_field_id, 2)},
        {Path(100, 10), Path(100, 2)}};
    prepared.request.source = StorageV2BuildSource{files};
    const auto stats = Publish(prepared);
    auto owner = Open(prepared, stats);
    ASSERT_NE(owner, nullptr);
    const auto* vectors =
        dynamic_cast<const index::IVectorReader*>(owner.get());
    ASSERT_NE(vectors, nullptr);
    const std::array<int64_t, 4> ids{0, rows / 2 - 1, rows / 2, rows - 1};
    const auto bytes =
        vectors->GetVector(GenIdsDataset(ids.size(), ids.data()));
    ASSERT_EQ(bytes.size(), ids.size() * dim * sizeof(float));
    std::array<float, 4 * dim> decoded{};
    std::memcpy(decoded.data(), bytes.data(), bytes.size());
    for (size_t i = 0; i < ids.size(); ++i) {
        for (int64_t col = 0; col < dim; ++col) {
            EXPECT_FLOAT_EQ(decoded[i * dim + col], VectorOf(ids[i])[col]);
        }
    }
    // Query tenant == 2, which includes the first log's first half and the
    // second log's first quarter, with the vector of a tenant 2 row in the
    // second log. Knowhere selects the isolated partition from the first
    // unmasked row, so pass the full category filter instead of an empty view.
    constexpr int64_t target = rows / 2 + 3;
    const auto query = VectorOf(target);
    std::vector<uint8_t> excluded((rows + 7) / 8, 0xff);
    std::vector<int64_t> expected_rows;
    for (int64_t row = 0; row < rows; ++row) {
        if (row < rows / 4 || (row >= rows / 2 && row < 5 * rows / 8)) {
            excluded[row / 8] &= static_cast<uint8_t>(~(1U << (row % 8)));
            expected_rows.push_back(row);
        }
    }
    // Request the entire category to use Knowhere's exhaustive search path.
    // This checks every row mapping across both binlogs without depending on
    // approximate HNSW recall for an exact top-1 assertion.
    const auto topk = static_cast<int64_t>(expected_rows.size());
    SearchResult result;
    vectors->Search(GenDataset(1, dim, query.data()),
                    index::VectorSearchParams{
                        .search_params_ = {{knowhere::indexparam::EF, topk}},
                        .metric_type_ = "L2",
                        .topk_ = topk},
                    BitsetView(excluded.data(), rows),
                    result);
    ASSERT_EQ(result.seg_offsets_.size(), expected_rows.size());
    ASSERT_EQ(result.distances_.size(), expected_rows.size());
    EXPECT_EQ(result.seg_offsets_[0], target);
    EXPECT_FLOAT_EQ(result.distances_[0], 0);
    std::sort(result.seg_offsets_.begin(), result.seg_offsets_.end());
    EXPECT_EQ(result.seg_offsets_, expected_rows);

    // Check the optional scalar's physical row IDs independently of HNSW's
    // category ordering, which is not part of its public reader contract.
    storage::MemFileManagerImpl manager(prepared.file_manager_context);
    Config config{{STORAGE_VERSION_KEY, STORAGE_V2},
                  {SEGMENT_INSERT_FILES_KEY, files},
                  {VEC_OPT_FIELDS, opt_fields}};
    auto categories = manager.CacheOptFieldToMemory(config).at(side_field_id);
    ASSERT_EQ(categories.size(), 3);
    std::sort(categories.begin(), categories.end());
    std::vector<uint32_t> first, second, third;
    for (uint32_t row = 0; row < rows; ++row) {
        if (row < rows / 4 || (row >= rows / 2 && row < 5 * rows / 8)) {
            first.push_back(row);
        } else if (row < rows / 2) {
            second.push_back(row);
        } else {
            third.push_back(row);
        }
    }
    EXPECT_EQ(categories[0], first);
    EXPECT_EQ(categories[1], second);
    EXPECT_EQ(categories[2], third);
}

TEST_F(StorageV2BuildSessionOrderTest, DenseDiskCacheUsesNumericBinlogOrder) {
    constexpr int64_t rows = 4;
    constexpr int64_t dim = 4;
    const auto prepared = Prepare(DataType::VECTOR_FLOAT,
                                  DataType::NONE,
                                  false,
                                  "FLAT",
                                  rows,
                                  dim,
                                  {{index::METRIC_TYPE, "L2"}});
    for (const auto [log_id, begin] :
         {std::pair<int64_t, int64_t>{2, 0}, {10, 2}}) {
        arrow::FixedSizeBinaryBuilder builder(
            arrow::fixed_size_binary(dim * sizeof(float)));
        for (int64_t row = begin; row < begin + 2; ++row) {
            const std::array<float, dim> vector{static_cast<float>(row),
                                                static_cast<float>(2 * row),
                                                static_cast<float>(3 * row),
                                                static_cast<float>(4 * row)};
            ASSERT_TRUE(
                builder.Append(reinterpret_cast<const uint8_t*>(vector.data()))
                    .ok());
        }
        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        ASSERT_NO_FATAL_FAILURE(WriteColumn(prepared, 100, log_id, array));
    }
    storage::DiskFileManagerImpl manager(prepared.file_manager_context);
    Config config{
        {STORAGE_VERSION_KEY, STORAGE_V2},
        {SEGMENT_INSERT_FILES_KEY,
         std::vector<std::vector<std::string>>{{Path(100, 10), Path(100, 2)}}},
        {DATA_TYPE_KEY, DataType::VECTOR_FLOAT},
        {ELEMENT_TYPE_KEY, DataType::NONE},
        {DIM_KEY, dim}};
    const auto path = manager.CacheRawDataToDisk<float>(config);
    std::ifstream raw(path, std::ios::binary);
    ASSERT_TRUE(raw.good());
    uint32_t actual_rows = 0, actual_dim = 0;
    raw.read(reinterpret_cast<char*>(&actual_rows), sizeof(actual_rows));
    raw.read(reinterpret_cast<char*>(&actual_dim), sizeof(actual_dim));
    EXPECT_EQ(actual_rows, rows);
    EXPECT_EQ(actual_dim, dim);
    std::array<float, rows * dim> values{};
    raw.read(reinterpret_cast<char*>(values.data()), sizeof(values));
    ASSERT_TRUE(raw.good());
    for (int64_t row = 0; row < rows; ++row) {
        for (int64_t col = 0; col < dim; ++col) {
            EXPECT_FLOAT_EQ(values[row * dim + col],
                            static_cast<float>(row * (col + 1)));
        }
    }
}

TEST_F(StorageV2BuildSessionOrderTest, RejectsNonNumericBinlogBasenames) {
    const auto prepared = Prepare(
        DataType::INT64, DataType::NONE, false, index::ASCENDING_SORT, 1, 1);
    for (const auto name :
         {"not-a-log", "2.parquet", "10suffix", "", "9223372036854775808"}) {
        SCOPED_TRACE(name);
        auto request = prepared.request;
        // A one-file group must be validated even though sorting it needs no
        // comparisons. No source file exists, so validation must precede I/O.
        const std::vector<std::vector<std::string>> files{
            {directory_->Path() + "/100/" + name}};
        request.source = StorageV2BuildSource{files};
        BuildSession session(std::move(request), prepared.file_manager_context);
        try {
            session.BuildFromSource();
            FAIL() << "expected malformed binlog basename to be rejected";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken);
        }
        auto mutable_files = files;
        try {
            storage::GetFieldDatasFromStorageV2(
                mutable_files,
                100,
                DataType::INT64,
                DataType::NONE,
                1,
                prepared.file_manager_context.fs);
            FAIL() << "expected the collecting V2 reader to reject the path";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken);
        }
    }
}

}  // namespace
}  // namespace milvus::indexbuilder::test
