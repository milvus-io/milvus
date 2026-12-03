// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <gtest/gtest.h>

#include "clustering/analyze_c.h"
#include "common/EasyAssert.h"
#include "pb/clustering.pb.h"

#if defined(MILVUS_TEST_CLUSTER_BACKEND) && \
    !__has_include("knowhere/cluster/centroid_drift.h")
#error "MILVUS_TEST_CLUSTER_BACKEND requires knowhere/cluster/centroid_drift.h"
#endif

#ifndef MILVUS_TEST_CLUSTER_BACKEND_NAME
#define MILVUS_TEST_CLUSTER_BACKEND_NAME "UNREGISTERED_CLUSTER_BACKEND"
#endif

#if defined(MILVUS_TEST_CLUSTER_BACKEND) && \
    __has_include("knowhere/cluster/centroid_drift.h")
#include <array>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <future>

#include "clustering/TrainingSample.h"
#include "clustering/ClusterAnalyze.h"
#include "clustering/CentroidDataset.h"
#include "common/Consts.h"
#include "folly/CancellationToken.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/packed/writer.h"
#include "test_utils/ManifestTestUtil.h"
#include "knowhere/operands.h"
#include "knowhere/cluster/cluster_factory.h"
#include "milvus-storage/common/arrow_util.h"
#include "storage/InsertData.h"
#include "storage/Util.h"
#include "storage/loon_ffi/util.h"
#include "test_utils/Constants.h"
#include "test_utils/storage_test_utils.h"
#include "test_utils/indexbuilder_test_utils.h"

namespace milvus::clustering {

namespace {
enum class InputFormat { Binlog, Packed, Manifest };

// A backend may successfully produce IDs with a distance outside the
// persisted squared-distance domain. Drive the production writer via Analyze.
class NegativeDistanceCluster : public knowhere::ClusterNode {
 public:
    knowhere::expected<knowhere::DataSetPtr>
    Train(const knowhere::DataSet&, const knowhere::Config&) override {
        return knowhere::expected<knowhere::DataSetPtr>::Err(
            knowhere::Status::not_implemented, "unused by AssignOnly");
    }
    knowhere::expected<knowhere::DataSetPtr>
    Assign(const knowhere::DataSet&) override {
        return knowhere::expected<knowhere::DataSetPtr>::Err(
            knowhere::Status::not_implemented, "unused by AssignOnly");
    }
    knowhere::expected<knowhere::DataSetPtr>
    GetCentroids() const override {
        return knowhere::expected<knowhere::DataSetPtr>::Err(
            knowhere::Status::not_implemented, "unused by AssignOnly");
    }
    knowhere::Status
    SetCentroids(const knowhere::DataSet&) override {
        return knowhere::Status::success;
    }
    std::unique_ptr<knowhere::Config>
    CreateConfig() const override {
        return knowhere::ClusterFactory::Instance()
            .Create<float>(MILVUS_TEST_CLUSTER_BACKEND_NAME)
            .value()
            .Node()
            ->CreateConfig();
    }
    std::string
    Type() const override {
        return "TEST_NEGATIVE_ASSIGNMENT";
    }
    knowhere::expected<knowhere::DataSetPtr>
    AssignWithDistance(const knowhere::DataSet& rows,
                       const knowhere::Config&) override {
        auto ids = std::make_unique<int64_t[]>(rows.GetRows());
        auto scores = std::make_unique<float[]>(rows.GetRows());
        std::fill_n(scores.get(), rows.GetRows(), -0.25f);
        return knowhere::GenResultDataSet(
            rows.GetRows(), 1, std::move(ids), std::move(scores));
    }
};

// Exercise the native OOM translation without exhausting the host.
class AllocationFailureCluster : public NegativeDistanceCluster {
 public:
    knowhere::expected<knowhere::DataSetPtr>
    AssignWithDistance(const knowhere::DataSet&,
                       const knowhere::Config&) override {
        throw std::bad_alloc();
    }
};

void
ExpectAnalyzeError(const proto::clustering::AnalyzeInfo& info,
                   ErrorCode expected);

template <typename T>
std::shared_ptr<arrow::Array>
VectorColumn(const T* rows, int64_t count) {
    arrow::FixedSizeBinaryBuilder values(
        arrow::fixed_size_binary(2 * sizeof(T)));
    for (int64_t i = 0; i < count; ++i) {
        if (!values.Append(reinterpret_cast<const uint8_t*>(rows + 2 * i))
                 .ok()) {
            throw std::runtime_error("cannot construct packed test input");
        }
    }
    return values.Finish().ValueOrDie();
}

template <typename T>
void
WritePackedInput(const std::shared_ptr<arrow::fs::FileSystem>& fs,
                 const std::string& root,
                 const T* rows,
                 proto::clustering::AnalyzeInfo& info) {
    auto field = [](const std::string& id,
                    std::shared_ptr<arrow::DataType> type) {
        return arrow::field(id,
                            std::move(type),
                            false,
                            arrow::key_value_metadata(
                                {milvus_storage::ARROW_FIELD_ID_KEY}, {id}));
    };
    // Project the second column and restore the numeric log order.
    const auto schema =
        arrow::schema({field("100", arrow::int64()),
                       field("101", arrow::fixed_size_binary(2 * sizeof(T)))});
    auto& files = (*info.mutable_packed_insert_files())[11];
    const auto total = info.num_rows().begin()->second;
    const auto split = total / 2 - 2;
    for (int64_t first : {split, int64_t{0}}) {
        const auto n = first ? total - split : split;
        std::vector<std::string> paths{root + "11/0/" + (first ? "12" : "2")};
        std::vector<std::vector<int>> groups{{0, 1}};
        milvus_storage::StorageConfig config;
        auto opened = milvus_storage::PackedRecordBatchWriter::Make(
            fs, paths, schema, config, groups, 128);
        ASSERT_TRUE(opened.ok()) << opened.status();
        auto writer = std::move(opened).ValueOrDie();
        auto ids =
            arrow::MakeArrayFromScalar(arrow::Int64Scalar(11), n).ValueOrDie();
        ASSERT_TRUE(
            writer
                ->Write(arrow::RecordBatch::Make(
                    schema, n, {ids, VectorColumn(rows + 2 * first, n)}))
                .ok());
        ASSERT_TRUE(writer->Close().ok());
        files.add_insert_files(paths.front());
    }
}

template <typename T>
void
WriteManifestInput(const std::string& root,
                   const T* rows,
                   proto::clustering::AnalyzeInfo& info) {
    auto schema = std::make_shared<Schema>();
    const auto id = schema->AddDebugField(
        "vec",
        static_cast<DataType>(info.field_schema().data_type()),
        2,
        info.metric_type());
    info.mutable_field_schema()->set_fieldid(id.get());
    const auto loon_schema = schema->ConvertToLoonArrowSchema();
    const auto path = root + "manifest";
    int64_t version = 0;
    // Each commit appends a separate physical file to the same manifest.
    for (int first : {0, 10}) {
        const int n = first ? 14 : 10;
        auto batch = arrow::RecordBatch::Make(
            loon_schema, n, {VectorColumn(rows + 2 * first, n)});
        version = test::WriteRecordBatchesToV3(
            schema, path, {batch}, std::to_string(id.get()));
    }
    (*info.mutable_manifest_paths())[11] =
        nlohmann::json{{"base_path", path}, {"ver", version}}.dump();
}

std::string
DeterministicPrefix(const std::string& root,
                    const proto::clustering::AnalyzeInfo& info) {
    auto r = root;
    if (!r.empty() && r.back() != '/') {
        r += '/';
    }
    return r + ANALYZE_ROOT_PATH + "/" + std::to_string(info.buildid()) + "/" +
           std::to_string(info.version()) + "/" +
           std::to_string(info.collectionid()) + "/" +
           std::to_string(info.partitionid()) + "/" +
           std::to_string(info.field_schema().fieldid());
}

void
RunAnalyze(const proto::clustering::AnalyzeInfo& info,
           std::string& centroids_file,
           int64_t& centroids_size) {
    const auto request = info.SerializeAsString();
    CAnalyze job = nullptr;
    const auto status =
        Analyze(&job,
                reinterpret_cast<const uint8_t*>(request.data()),
                request.size(),
                nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    const char* c_path = nullptr;
    centroids_size = 0;
    const auto read = GetAnalyzeResultMeta(job, &c_path, &centroids_size);
    EXPECT_EQ(read.error_code, 0) << read.error_msg;
    if (!read.error_code && c_path) {
        centroids_file = c_path;
    }
    EXPECT_EQ(DeleteAnalyze(job).error_code, 0);
}

void
CancelDuringAssignment(proto::clustering::AnalyzeInfo info,
                       const std::filesystem::path& root) {
    info.set_version(6);

    const auto request = info.SerializeAsString();
    const auto assignment =
        root / ANALYZE_ROOT_PATH / std::to_string(info.buildid()) /
        std::to_string(info.version()) / std::to_string(info.collectionid()) /
        std::to_string(info.partitionid()) /
        std::to_string(info.field_schema().fieldid()) / "11" /
        "assignments.parquet";
    folly::CancellationSource source;
    CAnalyze job = nullptr;
    auto running = std::async(std::launch::async, [&] {
        return AnalyzeWithCancellation(
            &job,
            reinterpret_cast<const uint8_t*>(request.data()),
            request.size(),
            nullptr,
            &source);
    });
    // The writer opens only after the frozen keys are installed. With
    // 300,000 rows we can cancel a live attempt at this boundary.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (!std::filesystem::exists(assignment) &&
           std::chrono::steady_clock::now() < deadline &&
           running.wait_for(std::chrono::milliseconds(1)) !=
               std::future_status::ready) {
    }
    const auto opened = std::filesystem::exists(assignment);
    source.requestCancellation();
    auto stopped = running.get();
    EXPECT_TRUE(opened);
    EXPECT_EQ(stopped.error_code, FollyCancel);
    EXPECT_EQ(job, nullptr);
    if (stopped.error_code) {
        free(const_cast<char*>(stopped.error_msg));
    } else if (job) {
        DeleteAnalyze(job);
    }
}

template <typename T>
void
CheckFrozenAssignment(proto::schema::DataType type,
                      const std::string& metric,
                      InputFormat format,
                      int repetitions = 8,
                      const char* failing_backend = nullptr,
                      ErrorCode expected = DataFormatBroken) {
    const int64_t total = repetitions * 3;
    const bool spans_row_groups =
        total * 8 > milvus_storage::DEFAULT_MAX_ROW_GROUP_SIZE;
    SCOPED_TRACE(metric + "/" + std::to_string(type));
    const std::string root = std::string(TestLocalPath) +
                             "cluster_analyze_frozen/" +
                             std::to_string(static_cast<int>(format)) + "/" +
                             std::to_string(type) + "/" + metric + "/";
    std::filesystem::create_directories(root);
    const auto storage_properties = gen_local_storage_config(root);
    const auto cm = storage::CreateChunkManager(storage_properties);
    const auto fs = storage::InitArrowFileSystem(storage_properties);
    proto::clustering::ClusteringCentroidsStats centroids;
    for (const auto& center :
         {std::array<T, 2>{T(1), T(0)}, std::array<T, 2>{T(0), T(0)}}) {
        auto* key = centroids.add_centroids();
        key->set_dim(2);
        if constexpr (std::is_same_v<T, float>) {
            key->mutable_float_vector()->mutable_data()->Add(center.begin(),
                                                             center.end());
        } else if constexpr (std::is_same_v<T, knowhere::fp16>) {
            key->set_float16_vector(center.data(), sizeof(center));
        } else {
            key->set_bfloat16_vector(center.data(), sizeof(center));
        }
    }
    auto bytes = centroids.SerializeAsString();
    const auto centroid_path = root + "keys";
    cm->Write(centroid_path, bytes.data(), bytes.size());

    proto::clustering::AnalyzeInfo info;
    info.set_buildid(20);
    info.set_collectionid(1);
    info.set_partitionid(2);
    info.set_mode(proto::clustering::AssignOnly);
    info.set_metric_type(metric);
    info.set_cluster_type(MILVUS_TEST_CLUSTER_BACKEND_NAME);
    (*info.mutable_cluster_params())["global_assign_method"] = "bf";
    info.set_centroids_file(centroid_path);
    info.set_dim(2);
    info.set_num_clusters(2);
    info.mutable_field_schema()->set_data_type(type);
    info.mutable_field_schema()->set_fieldid(101);

    auto* storage_config = info.mutable_storage_config();
    storage_config->set_storage_type("local");
    storage_config->set_root_path(root);
    (*info.mutable_num_rows())[11] = total;
    std::vector<T> rows;
    rows.reserve(total * 2);
    for (int i = 0; i < repetitions; ++i) {
        rows.insert(rows.end(), {T(0.125f), T(0), T(1), T(0), T(0), T(0)});
    }
    switch (format) {
        case InputFormat::Binlog: {
            const auto path = root + "3";
            (*info.mutable_insert_files())[11].add_insert_files(path);
            auto field = storage::CreateFieldData(
                static_cast<DataType>(type), DataType::NONE, false, 2);
            field->FillFieldData(rows.data(), total);
            auto reader = std::make_shared<storage::PayloadReader>(field);
            storage::InsertData insert(reader);
            insert.SetFieldDataMeta(gen_field_data_meta(1, 2, 11, 101));
            insert.SetTimestamps(0, 100);
            auto log = insert.Serialize(storage::Remote);
            cm->Write(path, log.data(), log.size());
            break;
        }
        case InputFormat::Packed:
            ASSERT_NO_FATAL_FAILURE(
                WritePackedInput(fs, root, rows.data(), info));
            break;
        case InputFormat::Manifest:
            ASSERT_NO_FATAL_FAILURE(
                WriteManifestInput(root, rows.data(), info));
            break;
    }
    if (format != InputFormat::Binlog && !spans_row_groups) {
        const auto field = info.field_schema().fieldid();
        storage::FileManagerContext context(
            gen_field_data_meta(1, 2, 11, field),
            gen_index_meta(11, field, 20, 1),
            cm,
            fs);
        context.set_loon_ffi_properties(
            MakeInternalProperties(storage_properties));
        TrainingSegment segment{11, total, {}, {}};
        if (format == InputFormat::Manifest) {
            segment.manifest = info.manifest_paths().begin()->second;
        } else {
            const auto& logs =
                info.packed_insert_files().begin()->second.insert_files();
            segment.packed_files.assign(logs.begin(), logs.end());
            storage::SortBinlogPaths(segment.packed_files);
        }
        std::mt19937_64 rng(9);
        T sample[2];
        const auto io = ReadTrainingBlocks(context,
                                           field,
                                           static_cast<DataType>(type),
                                           2,
                                           {segment},
                                           1,
                                           rng,
                                           reinterpret_cast<uint8_t*>(sample),
                                           [] {});
        EXPECT_EQ(io.blocks, 2);
        EXPECT_EQ(io.blocks_read, 1);
        EXPECT_TRUE(io.rows_read == 10 || io.rows_read == 14);
        EXPECT_LE(io.largest_batch_rows, kAnalyzeBatchRows);
        // Check the physical offsets against the original vectors for both
        // storage formats, including ranges that wrap across chunk boundaries.
        for (uint64_t seed = 0; seed < 24; ++seed) {
            ClusterAnalyze inspector(context);
            int64_t previous = -1;
            int64_t measured = 0;
            inspector.VisitSample(
                info,
                5,
                seed,
                [&](int64_t start, const uint8_t* values, int64_t count) {
                    ASSERT_GT(start, previous);
                    ASSERT_LE(start + count, total);
                    EXPECT_EQ(0,
                              std::memcmp(values,
                                          rows.data() + 2 * start,
                                          count * 2 * sizeof(T)));
                    measured += count;
                    previous = start + count - 1;
                });
            EXPECT_EQ(measured, 5);
        }
    }
    if (failing_backend) {
        info.set_version(1);
        info.set_cluster_type(failing_backend);
        ExpectAnalyzeError(info, expected);
        std::filesystem::remove_all(root);
        return;
    }
    for (int version : {1, 2}) {
        info.set_version(version);

        std::string result_centroids;
        int64_t result_size = 0;
        ASSERT_NO_FATAL_FAILURE(
            RunAnalyze(info, result_centroids, result_size));
        EXPECT_EQ(result_centroids, centroid_path);
        const auto path =
            DeterministicPrefix(cm->GetRootPath(), info) + "/11/assignments.parquet";
        auto opened = milvus_storage::MakeArrowFileReader(
            *fs,
            path,
            parquet::default_reader_properties(),
            parquet::default_arrow_reader_properties());
        ASSERT_TRUE(opened.ok()) << opened.status();
        auto reader = std::move(opened).ValueOrDie();
        if (spans_row_groups) {
            ASSERT_GE(reader->num_row_groups(), 3);
        }
        // The consumer batches differ from the producer and storage groups.
        reader->set_batch_size(4093);
        std::unique_ptr<arrow::RecordBatchReader> batches;
        ASSERT_TRUE(reader->GetRecordBatchReader(&batches).ok());
        const bool cosine = metric == "COSINE";
        const std::array<uint32_t, 3> offsets{cosine ? 0u : 1u, 0, 1};
        const std::array<float, 3> distances{cosine ? 0.f : 0.015625f, 0, 0};
        int64_t row = 0;
        for (;;) {
            auto next = batches->Next();
            ASSERT_TRUE(next.ok()) << next.status();
            const auto& batch = next.ValueOrDie();
            if (!batch) {
                break;
            }
            ASSERT_EQ(batch->num_columns(), 2);
            ASSERT_EQ(batch->column(0)->type_id(), arrow::Type::UINT32);
            ASSERT_EQ(batch->column(1)->type_id(), arrow::Type::FLOAT);
            const auto& ids =
                static_cast<const arrow::UInt32Array&>(*batch->column(0));
            const auto& scores =
                static_cast<const arrow::FloatArray&>(*batch->column(1));
            for (int64_t i = 0; i < batch->num_rows(); ++i, ++row) {
                ASSERT_EQ(ids.Value(i), offsets[row % 3]) << row;
                ASSERT_EQ(scores.Value(i), distances[row % 3]) << row;
            }
        }
        EXPECT_EQ(row, total);
    }
    if (spans_row_groups) {
        ASSERT_NO_FATAL_FAILURE(
            CancelDuringAssignment(info, cm->GetRootPath()));
    }
    // A fresh training job exports its own keys without overwriting the
    // frozen file from the preceding two assignment attempts.
    info.set_mode(proto::clustering::TrainAndAssign);
    info.clear_centroids_file();
    (*info.mutable_cluster_params())["global_train_method"] = "bf";
    (*info.mutable_cluster_params())["random_state"] = "42";
    std::string baseline;
    for (int version : {3, 4}) {
        info.set_version(version);

        std::string trained_path;
        int64_t trained_size = 0;
        ASSERT_NO_FATAL_FAILURE(RunAnalyze(info, trained_path, trained_size));
        EXPECT_NE(trained_path, centroid_path);
        ASSERT_GT(trained_size, 0);
        std::string trained_bytes(trained_size, 0);
        ASSERT_EQ(
            cm->Read(trained_path, trained_bytes.data(), trained_bytes.size()),
            trained_bytes.size());
        proto::clustering::ClusteringCentroidsStats trained_stats;
        ASSERT_TRUE(trained_stats.ParseFromString(trained_bytes));
        ASSERT_EQ(trained_stats.num_in_centroid_size(), 2);
        EXPECT_EQ(
            trained_stats.num_in_centroid(0) + trained_stats.num_in_centroid(1),
            total);
        if (version == 3) {
            baseline = std::move(trained_bytes);
        } else {
            EXPECT_EQ(trained_bytes, baseline);
        }
    }
    std::string original(cm->Size(centroid_path), 0);
    cm->Read(centroid_path, original.data(), original.size());
    EXPECT_EQ(original, bytes);
    std::filesystem::remove_all(root);
}
}  // namespace

TEST(ClusterAnalyzeTest, AssignOnlyPreservesFrozenKeysAtTheCgoBoundary) {
    CheckFrozenAssignment<float>(
        proto::schema::FloatVector, "L2", InputFormat::Binlog);
}

TEST(ClusterAnalyzeTest, RejectsNegativeBackendDistanceBeforePublish) {
    [[maybe_unused]] static const auto& registration =
        knowhere::ClusterFactory::Instance().Register<float>(
            "TEST_NEGATIVE_ASSIGNMENT", [](const knowhere::Object&) {
                return knowhere::Cluster<NegativeDistanceCluster>::Create();
            });
    CheckFrozenAssignment<float>(proto::schema::FloatVector,
                                 "L2",
                                 InputFormat::Binlog,
                                 1,
                                 "TEST_NEGATIVE_ASSIGNMENT");
}

TEST(ClusterAnalyzeTest, NativeAllocationFailureReturnsTypedError) {
    [[maybe_unused]] static const auto& registration =
        knowhere::ClusterFactory::Instance().Register<float>(
            "TEST_NATIVE_OOM", [](const knowhere::Object&) {
                return knowhere::Cluster<AllocationFailureCluster>::Create();
            });
    CheckFrozenAssignment<float>(proto::schema::FloatVector,
                                 "L2",
                                 InputFormat::Binlog,
                                 1,
                                 "TEST_NATIVE_OOM",
                                 MemAllocateFailed);
}

TEST(ClusterAnalyzeTest, StorageV2PackedFieldOrderAndBoundedBatches) {
    for (const char* metric : {"L2", "COSINE"}) {
        CheckFrozenAssignment<float>(
            proto::schema::FloatVector, metric, InputFormat::Packed);
        CheckFrozenAssignment<knowhere::fp16>(
            proto::schema::Float16Vector, metric, InputFormat::Packed);
        CheckFrozenAssignment<knowhere::bf16>(
            proto::schema::BFloat16Vector, metric, InputFormat::Packed);
    }
}

TEST(ClusterAnalyzeTest, AssignmentFileStreamsAcrossStorageRowGroups) {
    CheckFrozenAssignment<float>(
        proto::schema::FloatVector, "L2", InputFormat::Packed, 100000);
}

TEST(ClusterAnalyzeTest, StorageV3ManifestUsesMultiplePhysicalChunks) {
    for (const char* metric : {"L2", "COSINE"}) {
        CheckFrozenAssignment<float>(
            proto::schema::FloatVector, metric, InputFormat::Manifest);
        CheckFrozenAssignment<knowhere::fp16>(
            proto::schema::Float16Vector, metric, InputFormat::Manifest);
        CheckFrozenAssignment<knowhere::bf16>(
            proto::schema::BFloat16Vector, metric, InputFormat::Manifest);
    }
}

namespace {
void
ExpectAnalyzeError(const proto::clustering::AnalyzeInfo& info,
                   ErrorCode expected) {
    const auto request = info.SerializeAsString();
    CAnalyze handle = nullptr;
    auto status = Analyze(&handle,
                          reinterpret_cast<const uint8_t*>(request.data()),
                          request.size(),
                          nullptr);
    EXPECT_EQ(status.error_code, expected) << status.error_msg;
    EXPECT_EQ(handle, nullptr);
    if (status.error_code) {
        free(const_cast<char*>(status.error_msg));
    } else if (handle) {
        DeleteAnalyze(handle);
    }
}

template <typename T>
void
CheckVortexAnalyze(proto::schema::DataType type, int dim, int64_t count) {
    SCOPED_TRACE(std::to_string(type) + "/" + std::to_string(dim));
    const auto root = std::string(TestLocalPath) + "cluster_vortex_" +
                      std::to_string(type) + "_" + std::to_string(dim) + "/";
    const auto props = gen_local_storage_config(root);
    auto fs = storage::InitArrowFileSystem(props);
    auto cm = storage::CreateChunkManager(props);
    auto schema = std::make_shared<Schema>();
    const auto id =
        schema->AddDebugField("vector", static_cast<DataType>(type), dim, "L2");
    const auto arrow_schema = schema->ConvertToLoonArrowSchema();
    auto builder =
        arrow::FixedSizeBinaryBuilder(arrow_schema->field(0)->type());
    std::vector<T> row(dim, T(0));
    for (int64_t r = 0; r < count; ++r) {
        row.front() = T(float(r % 4));
        ASSERT_TRUE(
            builder.Append(reinterpret_cast<const uint8_t*>(row.data())).ok());
    }
    const auto base = root + "manifest";
    const auto version = test::WriteRecordBatchesToV3(
        schema,
        base,
        {arrow::RecordBatch::Make(
            arrow_schema, count, {builder.Finish().ValueOrDie()})},
        std::to_string(id.get()),
        {{PROPERTY_WRITER_FORMAT, std::string(LOON_FORMAT_VORTEX)},
         {PROPERTY_WRITER_VORTEX_V2_ROW_GROUP_MAX_SIZE, uint64_t{32} << 20}});
    const auto manifest =
        nlohmann::json{{"base_path", base}, {"ver", version}}.dump();
    const auto reader_props = MakeInternalProperties(props);
    const bool large_chunk = count > kAnalyzeBatchRows;
    if (large_chunk) {
        // Storage normally splits Vortex files at 8192 logical rows.
        // Exercise one indivisible 16 MiB chunk in the worker's actual reader.
        (*reader_props)[PROPERTY_READER_LOGICAL_CHUNK_ROWS] = uint64_t(count);
    }
    auto groups = std::make_shared<milvus_storage::api::ColumnGroups>(
        GetLoonManifest(manifest, reader_props)->columnGroups());
    ASSERT_EQ(groups->size(), 1);
    ASSERT_EQ(groups->front()->format, LOON_FORMAT_VORTEX);
    auto columns =
        std::make_shared<std::vector<std::string>>(1, std::to_string(id.get()));
    auto reader = milvus_storage::api::Reader::create(
        groups, arrow_schema, columns, reader_props);
    auto chunk_reader = reader->get_chunk_reader(0, columns).ValueOrDie();
    ASSERT_EQ(chunk_reader->get_chunk_rows().ValueOrDie(),
              (std::vector<uint64_t>{static_cast<uint64_t>(count)}));
    proto::clustering::AnalyzeInfo info;
    info.set_buildid(21);
    info.set_collectionid(1);
    info.set_partitionid(2);
    info.set_mode(proto::clustering::TrainAndAssign);
    info.set_metric_type("L2");
    info.set_cluster_type(MILVUS_TEST_CLUSTER_BACKEND_NAME);
    (*info.mutable_cluster_params())["global_train_method"] = "bf";
    (*info.mutable_cluster_params())["global_assign_method"] = "bf";
    info.set_dim(dim);
    info.set_num_clusters(2);
    info.mutable_field_schema()->set_data_type(type);
    info.mutable_field_schema()->set_fieldid(id.get());

    info.mutable_storage_config()->set_storage_type("local");
    info.mutable_storage_config()->set_root_path(root);
    (*info.mutable_num_rows())[11] = count;
    (*info.mutable_manifest_paths())[11] = manifest;
    std::string snapshot;
    for (int attempt : {1, 2}) {
        info.set_version(attempt);
        std::string result_centroids;
        int64_t result_size = 0;
        if (large_chunk) {
            storage::FieldDataMeta field{
                1, 2, 0, id.get(), info.field_schema()};
            storage::FileManagerContext context(
                field, gen_index_meta(11, id.get(), 21, attempt), cm, fs);
            context.set_loon_ffi_properties(reader_props);
            if (attempt == 1) {
                ClusterAnalyze sampler(context);
                int64_t sampled = 0;
                sampler.VisitSample(
                    info,
                    count,
                    0,
                    [&](int64_t start, const uint8_t*, int64_t rows) {
                        EXPECT_EQ(start, sampled);
                        EXPECT_GT(rows, 0);
                        EXPECT_LE(rows, kAnalyzeBatchRows);
                        sampled += rows;
                    });
                EXPECT_EQ(sampled, count);
            }
            ClusterAnalyze worker(context);
            worker.Run(info);
            result_centroids = worker.CentroidsPath();
            result_size = worker.CentroidsSize();
        } else {
            ASSERT_NO_FATAL_FAILURE(
                RunAnalyze(info, result_centroids, result_size));
        }
        std::string bytes(cm->Size(result_centroids), 0);
        ASSERT_EQ(cm->Read(result_centroids, bytes.data(), bytes.size()),
                  bytes.size());
        if (attempt == 1) {
            snapshot = bytes;
            info.set_mode(proto::clustering::AssignOnly);
            info.set_centroids_file(result_centroids);
        } else {
            EXPECT_EQ(bytes, snapshot);
        }
        proto::clustering::ClusteringCentroidsStats stats;
        ASSERT_TRUE(stats.ParseFromString(bytes));
        auto keys = BuildTypedCentroidDataset<T>(stats);
        ASSERT_EQ(keys->GetRows(), 2);
        ASSERT_EQ(keys->GetDim(), dim);
        const auto* centers = static_cast<const T*>(keys->GetTensor());
        const auto assign_path =
            DeterministicPrefix(cm->GetRootPath(), info) + "/11/assignments.parquet";
        auto opened = milvus_storage::MakeArrowFileReader(
            *fs,
            assign_path,
            parquet::default_reader_properties(),
            parquet::default_arrow_reader_properties());
        ASSERT_TRUE(opened.ok()) << opened.status();
        std::unique_ptr<arrow::RecordBatchReader> batches;
        ASSERT_TRUE(opened.ValueOrDie()->GetRecordBatchReader(&batches).ok());
        int64_t r = 0;
        while (auto batch = batches->Next().ValueOrDie()) {
            const auto ids =
                std::static_pointer_cast<arrow::UInt32Array>(batch->column(0));
            const auto distances =
                std::static_pointer_cast<arrow::FloatArray>(batch->column(1));
            for (int64_t i = 0; i < batch->num_rows(); ++i, ++r) {
                const auto owner = ids->Value(i);
                ASSERT_LT(owner, 2);
                const auto delta = float(r % 4) - float(centers[owner * dim]);
                const auto other =
                    float(r % 4) - float(centers[(1 - owner) * dim]);
                ASSERT_LE(delta * delta, other * other);
                ASSERT_FLOAT_EQ(distances->Value(i), delta * delta);
            }
        }
        EXPECT_EQ(r, count);
    }
    if (dim == 1 && sizeof(T) == 2) {
        // A sparse local file exercises the wire-size limit before any decode.
        char initial = 0;
        cm->Write(root + "oversize", &initial, 1);
        std::filesystem::resize_file(root + "oversize",
                                     uint64_t{INT32_MAX} + 1);
        info.set_centroids_file(root + "oversize");
        ExpectAnalyzeError(info, DataFormatBroken);
    }
    std::filesystem::remove_all(root);
}
}  // namespace

TEST(ClusterAnalyzeTest, VortexTypedVectorsTrainAndAssign) {
    CheckVortexAnalyze<float>(proto::schema::FloatVector, 2, 24);
    CheckVortexAnalyze<knowhere::fp16>(proto::schema::Float16Vector, 1, 24);
    CheckVortexAnalyze<knowhere::bf16>(proto::schema::BFloat16Vector, 1, 24);
}

TEST(ClusterAnalyzeTest, VortexLargeChunkTrainAndAssign) {
    CheckVortexAnalyze<float>(proto::schema::FloatVector, 128, 32768);
}

TEST(ClusterAnalyzeTest, PreCanceledGlobalAnalyzeReturnsNoHandle) {
    proto::clustering::AnalyzeInfo info;
    info.set_mode(proto::clustering::TrainAndAssign);
    const auto request = info.SerializeAsString();
    folly::CancellationSource source;
    source.requestCancellation();
    CAnalyze handle = reinterpret_cast<CAnalyze>(1);
    auto status = AnalyzeWithCancellation(
        &handle,
        reinterpret_cast<const uint8_t*>(request.data()),
        request.size(),
        nullptr,
        &source);
    EXPECT_EQ(handle, nullptr);
    EXPECT_EQ(status.error_code, FollyCancel);
    if (status.error_code) {
        free(const_cast<char*>(status.error_msg));
    }
}

#else

namespace milvus::clustering {
TEST(ClusterAnalyzeTest, GlobalModesRequireTheRegisteredBackend) {
    proto::clustering::AnalyzeInfo info;
    info.set_cluster_type(MILVUS_TEST_CLUSTER_BACKEND_NAME);
    info.set_metric_type("L2");
    info.set_dim(2);
    info.set_num_clusters(1);
    info.mutable_field_schema()->set_data_type(proto::schema::FloatVector);
    info.mutable_field_schema()->set_fieldid(101);
    info.mutable_storage_config()->set_storage_type("local");
    info.mutable_storage_config()->set_root_path(".");

    (*info.mutable_num_rows())[11] = 1;
    (*info.mutable_insert_files())[11].add_insert_files("11/101/1");
    for (auto mode :
         {proto::clustering::TrainAndAssign, proto::clustering::AssignOnly}) {
        info.set_mode(mode);
        if (mode == proto::clustering::AssignOnly) {
            info.set_centroids_file("keys");
        }
        const auto request = info.SerializeAsString();
        CAnalyze handle = nullptr;
        auto status = Analyze(&handle,
                              reinterpret_cast<const uint8_t*>(request.data()),
                              request.size(),
                              nullptr);
        EXPECT_EQ(handle, nullptr);
        EXPECT_EQ(status.error_code, Unsupported);
        if (status.error_code) {
            free(const_cast<char*>(status.error_msg));
        } else if (handle) {
            DeleteAnalyze(handle);
        }
    }
}
#endif

TEST(ClusterAnalyzeTest, RejectsUnspecifiedAndUnknownModes) {
    proto::clustering::AnalyzeInfo info;
    info.set_buildid(123);
    for (const int mode : {0, 999}) {
        info.set_mode(static_cast<proto::clustering::AnalyzeMode>(mode));
        const auto request = info.SerializeAsString();
        CAnalyze handle = nullptr;
        auto status = Analyze(&handle,
                              reinterpret_cast<const uint8_t*>(request.data()),
                              request.size(),
                              nullptr);
        EXPECT_EQ(handle, nullptr);
        EXPECT_EQ(status.error_code, Unsupported);
        if (status.error_code) {
            free(const_cast<char*>(status.error_msg));
        }
    }
}

TEST(ClusterAnalyzeTest, RejectsMalformedWireRequest) {
    const uint8_t truncated[] = {0xff};
    CAnalyze handle = nullptr;
    auto status = Analyze(&handle, truncated, sizeof(truncated), nullptr);
    EXPECT_EQ(handle, nullptr);
    EXPECT_EQ(status.error_code, DataFormatBroken);
    if (status.error_code) {
        free(const_cast<char*>(status.error_msg));
    }
}
}  // namespace milvus::clustering
