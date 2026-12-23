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

#include <folly/CancellationToken.h>
#include <folly/ScopeGuard.h>
#include <simdjson/padded_string.h>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/TieredStorageConfig.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldData.h"
#include "common/FieldDataInterface.h"
#include "common/IndexMeta.h"
#include "common/LoadSchedulingPriority.h"
#include "common/OpContext.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/Utils.h"
#include "common/Types.h"
#include "gtest/gtest.h"
#include "index/Index.h"
#include "index/IndexFactory.h"
#include "index/IndexInfo.h"
#include "index/JsonScalarIndexWrapper.h"
#include "index/Meta.h"
#include "index/ScalarIndex.h"
#include "index/StringIndexSort.h"
#include "index/TextMatchIndex.h"
#include "index/VectorIndex.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/config.h"
#include "knowhere/dataset.h"
#include "knowhere/version.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/filesystem/observable.h"
#include "pb/common.pb.h"
#include "pb/schema.pb.h"
#include "query/Plan.h"
#include "query/PlanImpl.h"
#include "query/Utils.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentLoadInfo.h"
#include "segcore/SegmentSealed.h"
#include "segcore/Types.h"
#include "segcore/default_fs.h"
#include "segcore/load_index_c.h"
#include "segcore/storagev1translator/SealedIndexTranslator.h"
#include "storage/DiskFileManagerImpl.h"
#include "storage/FileManager.h"
#include "storage/IndexEntryEncryptedLocalWriter.h"
#include "storage/IndexEntryWriter.h"
#include "storage/LoadSequence.h"
#include "storage/LocalChunkManager.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/PluginLoader.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/ThreadPool.h"
#include "storage/ThreadPools.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "test_utils/Constants.h"
#include "test_utils/DataGen.h"
#include "test_utils/PlannerCipherPlugin.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/indexbuilder_test_utils.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::query;
using namespace milvus::segcore;

using milvus::segcore::LoadIndexInfo;

namespace {

class ScopedLazyIndexSlotEnabled {
 public:
    explicit ScopedLazyIndexSlotEnabled(bool enabled)
        : previous_(
              SegcoreConfig::default_config().get_lazy_index_slot_enabled()) {
        SegcoreConfig::default_config().set_lazy_index_slot_enabled(enabled);
    }

    ~ScopedLazyIndexSlotEnabled() {
        SegcoreConfig::default_config().set_lazy_index_slot_enabled(previous_);
    }

 private:
    bool previous_;
};

LoadIndexInfo
MakeLazyIndexInfo(const SchemaPtr& schema,
                  FieldId field_id,
                  std::string index_type,
                  std::string warmup_policy,
                  int64_t index_id = 1) {
    const auto& field_meta = schema->operator[](field_id);
    LoadIndexInfo info;
    info.collection_id = 1;
    info.partition_id = 2;
    info.segment_id = 3;
    info.field_id = field_id.get();
    info.field_type = field_meta.get_data_type();
    info.element_type = field_meta.get_element_type();
    info.enable_mmap = false;
    info.mmap_dir_path = TestMmapPath;
    info.index_id = index_id;
    info.index_build_id = 1000 + index_id;
    info.index_version = 1;
    info.index_params[index::INDEX_TYPE] = std::move(index_type);
    info.index_params[milvus::LOAD_PRIORITY] = "HIGH";
    if (field_meta.is_vector()) {
        info.index_params[knowhere::meta::METRIC_TYPE] =
            field_meta.get_metric_type().value();
    }
    info.index_engine_version = static_cast<IndexVersion>(
        knowhere::Version::GetCurrentVersion().VersionNumber());
    info.schema = field_meta.ToProto();
    info.index_size = 4096;
    info.num_rows = 120;
    info.dim = IsSparseFloatVectorDataType(field_meta.get_data_type())
                   ? 0
                   : (field_meta.is_vector() ? field_meta.get_dim() : 1);
    info.warmup_policy = std::move(warmup_policy);
    info.load_resource_request = LoadResourceRequest{};
    return info;
}

storage::FileManagerContext
MakeLazyIndexFileManagerContext(const LoadIndexInfo& info) {
    auto remote_chunk_manager =
        storage::RemoteChunkManagerSingleton::GetInstance()
            .GetRemoteChunkManager();
    auto fs = segcore::GetDefaultArrowFileSystem();
    AssertInfo(remote_chunk_manager != nullptr,
               "remote chunk manager is not initialized");
    AssertInfo(fs != nullptr, "arrow file system is not initialized");

    storage::FieldDataMeta field_meta{info.collection_id,
                                      info.partition_id,
                                      info.segment_id,
                                      info.field_id,
                                      info.schema};
    storage::IndexMeta index_meta{info.segment_id,
                                  info.field_id,
                                  info.index_build_id,
                                  info.index_version};
    return storage::FileManagerContext(
        field_meta, index_meta, remote_chunk_manager, fs);
}

// Inject failures at the Arrow I/O boundary during metadata inspection.
class MetadataReadFileSystem : public arrow::fs::SubTreeFileSystem {
 public:
    explicit MetadataReadFileSystem(std::shared_ptr<arrow::fs::FileSystem> fs)
        : SubTreeFileSystem("", std::move(fs)) {
    }

    arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>>
    OpenInputFile(const std::string& path) override {
        ++opens;
        ARROW_RETURN_NOT_OK(open_status);
        ARROW_ASSIGN_OR_RAISE(auto file, base_fs()->OpenInputFile(path));
        return std::make_shared<Input>(std::move(file), *this);
    }

    arrow::Status open_status;
    arrow::Status size_status;
    std::function<arrow::Status()> on_first_read;
    int opens = 0;
    int reads = 0;

 private:
    class Input : public milvus_storage::MetricsRandomAccessFile {
     public:
        Input(std::shared_ptr<arrow::io::RandomAccessFile> file,
              MetadataReadFileSystem& fs)
            : MetricsRandomAccessFile(
                  std::move(file),
                  std::make_shared<milvus_storage::FilesystemMetrics>()),
              fs_(fs) {
        }

        arrow::Result<int64_t>
        GetSize() override {
            ARROW_RETURN_NOT_OK(fs_.size_status);
            return MetricsRandomAccessFile::GetSize();
        }

        arrow::Result<int64_t>
        ReadAt(int64_t position, int64_t size, void* out) override {
            auto result = MetricsRandomAccessFile::ReadAt(position, size, out);
            if (++fs_.reads == 1) {
                ARROW_RETURN_NOT_OK(fs_.on_first_read());
            }
            return result;
        }

     private:
        MetadataReadFileSystem& fs_;
    };
};

void
EstimatePackedIndex(const LoadIndexInfo& info,
                    storage::FileManagerContext context,
                    const OpContext& op_ctx) {
    context.set_for_loading_index(true);
    index::CreateIndexInfo create_info{};
    create_info.index_type = info.index_params.at(index::INDEX_TYPE);
    create_info.field_type = info.field_type;
    storagev1translator::SealedIndexTranslator translator(
        create_info,
        &info,
        tracer::TraceContext{},
        std::move(context),
        info.index_params,
        &op_ctx);
}

LoadIndexInfo
MakeUploadedLazyScalarIndexInfo(
    const SchemaPtr& schema,
    FieldId field_id,
    const std::vector<int64_t>& values,
    int64_t index_id,
    const std::string& type = index::ASCENDING_SORT) {
    auto info = MakeLazyIndexInfo(schema, field_id, type, "disable", index_id);
    info.num_rows = values.size();
    info.load_resource_request.reset();
    info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] = "3";

    index::CreateIndexInfo create_info;
    create_info.field_type = info.field_type;
    create_info.index_type = type;
    create_info.scalar_index_engine_version = 3;
    create_info.tantivy_index_version = index::TANTIVY_INDEX_LATEST_VERSION;
    auto index = index::IndexFactory::GetInstance().CreateIndex(
        create_info, MakeLazyIndexFileManagerContext(info));
    index->BuildWithRawDataForUT(values.size(), values.data());
    auto stats = index->UploadUnified({});
    info.index_files = stats->GetIndexFiles();
    info.index_size = stats->GetSerializedSize();
    return info;
}

LoadIndexInfo
MakeUploadedLazyStringIndexInfo(const SchemaPtr& schema,
                                FieldId field_id,
                                const std::vector<std::string>& values,
                                int64_t index_id) {
    auto info = MakeLazyIndexInfo(
        schema, field_id, index::ASCENDING_SORT, "disable", index_id);
    info.num_rows = values.size();
    info.load_resource_request.reset();
    info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] = "3";

    auto index = std::make_unique<index::StringIndexSort>(
        MakeLazyIndexFileManagerContext(info));
    index->Build(values.size(), values.data());
    auto stats = index->UploadUnified({});
    info.index_files = stats->GetIndexFiles();
    info.index_size = stats->GetSerializedSize();
    return info;
}

LoadIndexInfo
MakeUploadedLazyVectorIndexInfo(const SchemaPtr& schema,
                                FieldId field_id,
                                const float* values,
                                size_t value_count,
                                int64_t index_id) {
    auto info = MakeLazyIndexInfo(
        schema, field_id, knowhere::IndexEnum::INDEX_HNSW, "disable", index_id);
    info.num_rows = value_count / info.dim;
    info.load_resource_request.reset();

    index::CreateIndexInfo create_info;
    create_info.field_type = info.field_type;
    create_info.index_type = knowhere::IndexEnum::INDEX_HNSW;
    create_info.metric_type = knowhere::metric::L2;
    create_info.index_engine_version = info.index_engine_version;
    auto index = index::IndexFactory::GetInstance().CreateIndex(
        create_info, MakeLazyIndexFileManagerContext(info));

    Config build_config{{knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
                        {knowhere::meta::DIM, std::to_string(info.dim)},
                        {knowhere::indexparam::HNSW_M, "8"},
                        {knowhere::indexparam::EFCONSTRUCTION, "64"}};
    index->BuildWithDataset(
        knowhere::GenDataSet(info.num_rows, info.dim, values), build_config);
    auto stats = index->Upload();
    info.index_params = GenIndexParams(index.get());
    info.index_params[knowhere::meta::METRIC_TYPE] = knowhere::metric::L2;
    info.index_params[milvus::LOAD_PRIORITY] = "HIGH";
    info.index_files = stats->GetIndexFiles();
    info.index_size = stats->GetSerializedSize();
    return info;
}

LoadIndexInfo
MakeUploadedLazySparseIndexInfo(
    const SchemaPtr& schema,
    FieldId field_id,
    const std::vector<knowhere::sparse::SparseRow<milvus::SparseValueType>>&
        values,
    int64_t index_id) {
    auto info =
        MakeLazyIndexInfo(schema,
                          field_id,
                          knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX,
                          "disable",
                          index_id);
    info.num_rows = values.size();
    info.dim = kTestSparseDim;
    info.load_resource_request.reset();

    index::CreateIndexInfo create_info;
    create_info.field_type = info.field_type;
    create_info.index_type = knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX;
    create_info.metric_type = knowhere::metric::IP;
    create_info.index_engine_version = info.index_engine_version;
    auto index = index::IndexFactory::GetInstance().CreateIndex(
        create_info, MakeLazyIndexFileManagerContext(info));

    auto dataset =
        knowhere::GenDataSet(values.size(), kTestSparseDim, values.data());
    dataset->SetIsSparse(true);
    index->BuildWithDataset(
        dataset,
        generate_build_conf(knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX,
                            knowhere::metric::IP));
    auto stats = index->Upload();
    info.index_params = GenIndexParams(index.get());
    info.index_params[milvus::LOAD_PRIORITY] = "HIGH";
    info.index_files = stats->GetIndexFiles();
    info.index_size = stats->GetSerializedSize();
    return info;
}

LoadIndexInfo
MakeUploadedLazyJsonIndexInfo(const SchemaPtr& schema,
                              FieldId field_id,
                              std::string index_type,
                              std::string path,
                              std::string cast_type,
                              const std::vector<std::string>& raw_json,
                              int64_t index_id) {
    auto info = MakeLazyIndexInfo(
        schema, field_id, std::move(index_type), "disable", index_id);
    info.num_rows = raw_json.size();
    info.index_params[JSON_PATH] = std::move(path);
    info.index_params[JSON_CAST_TYPE] = std::move(cast_type);
    if (info.index_params.at(index::INDEX_TYPE) == index::NGRAM_INDEX_TYPE) {
        info.index_params[index::MIN_GRAM] = "2";
        info.index_params[index::MAX_GRAM] = "3";
    }

    index::CreateIndexInfo create_info;
    create_info.index_type = info.index_params.at(index::INDEX_TYPE);
    create_info.field_type = DataType::JSON;
    create_info.json_cast_type =
        JsonCastType::FromString(info.index_params.at(JSON_CAST_TYPE));
    create_info.json_path = info.index_params.at(JSON_PATH);
    if (create_info.index_type == index::NGRAM_INDEX_TYPE) {
        create_info.ngram_params = index::NgramParams{false, 2, 3};
    }
    auto json_index = index::IndexFactory::GetInstance().CreateJsonIndex(
        create_info, MakeLazyIndexFileManagerContext(info));

    std::vector<milvus::Json> values;
    values.reserve(raw_json.size());
    for (const auto& value : raw_json) {
        values.emplace_back(simdjson::padded_string(value));
    }
    auto field_data =
        std::make_shared<FieldData<milvus::Json>>(DataType::JSON, false);
    field_data->add_json_data(values);
    index::IndexStatsPtr stats;
    if (create_info.index_type == index::NGRAM_INDEX_TYPE) {
        auto ngram_index = std::unique_ptr<index::NgramInvertedIndex>(
            static_cast<index::NgramInvertedIndex*>(json_index.release()));
        ngram_index->BuildWithFieldData({field_data});
        stats = ngram_index->Upload();
    } else {
        AssertInfo(create_info.json_cast_type.data_type() ==
                       JsonCastType::DataType::DOUBLE,
                   "test helper only builds DOUBLE JSON inverted indexes");
        auto typed_index = std::unique_ptr<index::JsonInvertedIndex<double>>(
            static_cast<index::JsonInvertedIndex<double>*>(
                json_index.release()));
        typed_index->BuildWithFieldData({field_data});
        stats = typed_index->Upload();
    }
    info.index_files = stats->GetIndexFiles();
    info.index_size = stats->GetSerializedSize();
    return info;
}

std::tuple<SchemaPtr, FieldId, FieldId>
MakeLazyIndexSchema() {
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    auto scalar_id = schema->AddDebugField("scalar", DataType::INT64);
    auto vector_id = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    schema->set_primary_field_id(pk_id);
    return {schema, scalar_id, vector_id};
}

std::pair<SchemaPtr, FieldId>
MakeLazySparseIndexSchema() {
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    auto sparse_id = schema->AddDebugField(
        "sparse", DataType::VECTOR_SPARSE_U32_F32, 0, knowhere::metric::IP);
    schema->set_primary_field_id(pk_id);
    return {schema, sparse_id};
}

std::pair<SchemaPtr, FieldId>
MakeLazyTextIndexSchema() {
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    FieldId text_id(101);
    std::map<std::string, std::string> params;
    FieldMeta text_field(FieldName("text"),
                         text_id,
                         DataType::VARCHAR,
                         65536,
                         false,
                         true,
                         true,
                         params,
                         std::nullopt);
    schema->AddField(std::move(text_field));
    schema->set_primary_field_id(pk_id);
    return {schema, text_id};
}

std::shared_ptr<proto::indexcgo::LoadTextIndexInfo>
MakeLazyTextIndexInfo(const SchemaPtr& schema,
                      FieldId field_id,
                      std::string warmup_policy,
                      int64_t build_id = 1000) {
    auto info = std::make_shared<proto::indexcgo::LoadTextIndexInfo>();
    info->set_collectionid(1);
    info->set_partitionid(2);
    info->set_fieldid(field_id.get());
    info->set_buildid(build_id);
    info->set_version(1);
    info->set_index_size(4096);
    info->set_enable_mmap(false);
    info->set_warmup_policy(std::move(warmup_policy));
    *info->mutable_schema() = schema->operator[](field_id).ToProto();
    return info;
}

std::shared_ptr<proto::indexcgo::LoadTextIndexInfo>
MakeUploadedLazyTextIndexInfo(const SchemaPtr& schema,
                              FieldId field_id,
                              int64_t build_id,
                              int64_t segment_id) {
    auto info = MakeLazyTextIndexInfo(schema, field_id, "disable", build_id);
    info->set_load_priority(proto::common::LoadPriority::HIGH);

    auto remote_chunk_manager =
        storage::RemoteChunkManagerSingleton::GetInstance()
            .GetRemoteChunkManager();
    auto fs = segcore::GetDefaultArrowFileSystem();
    AssertInfo(remote_chunk_manager != nullptr,
               "remote chunk manager is not initialized");
    AssertInfo(fs != nullptr, "arrow file system is not initialized");

    storage::FieldDataMeta field_meta{info->collectionid(),
                                      info->partitionid(),
                                      segment_id,
                                      info->fieldid(),
                                      info->schema()};
    storage::IndexMeta index_meta{
        segment_id, info->fieldid(), info->buildid(), info->version()};
    storage::FileManagerContext file_manager_context(
        field_meta, index_meta, remote_chunk_manager, fs);
    storage::DiskFileManagerImpl path_resolver(file_manager_context);
    info->set_base_path(path_resolver.GetRemoteTextLogPrefix());
    auto analyzer_params = schema->operator[](field_id).get_analyzer_params();
    auto index = std::make_unique<index::TextMatchIndex>(
        file_manager_context,
        index::TANTIVY_INDEX_LATEST_VERSION,
        "milvus_tokenizer",
        analyzer_params.c_str(),
        "");

    std::vector<std::string> texts = {
        "football basketball", "swimming football", "table tennis"};
    auto field_data =
        storage::CreateFieldData(DataType::VARCHAR, DataType::NONE, false);
    field_data->FillFieldData(texts.data(), texts.size());
    index->BuildIndexFromFieldData({field_data}, false);
    auto stats = index->Upload({});
    for (const auto& file : stats->GetIndexFiles()) {
        info->add_files(file);
    }
    info->set_index_size(stats->GetMemSize());
    return info;
}

ChunkedSegmentSealedImpl*
AsChunkedSealed(const SegmentSealedUPtr& segment) {
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    EXPECT_NE(sealed, nullptr);
    return sealed;
}

void
LoadText(ChunkedSegmentSealedImpl* sealed,
         std::shared_ptr<proto::indexcgo::LoadTextIndexInfo> info) {
    LoadDiff diff;
    diff.text_indexes_to_load.emplace(FieldId(info->fieldid()),
                                      std::move(info));
    sealed->TestApplyLoadDiff(diff);
}

const ChunkedSegmentSealedImpl::TextIndexSlot&
TextSlot(const ChunkedSegmentSealedImpl::RuntimeResourceState& runtime,
         FieldId field) {
    return std::get<ChunkedSegmentSealedImpl::TextIndexSlot>(
        runtime.text_indexes.at(field));
}

LoadIndexInfo
MakeLegacyHybridIndexInfo(const SchemaPtr& schema, FieldId scalar) {
    auto info = MakeLazyIndexInfo(
        schema, scalar, index::HYBRID_INDEX_TYPE, "disable", 114);
    info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] = "2";
    storage::MemFileManagerImpl manager(MakeLazyIndexFileManagerContext(info));
    BinarySet files;
    auto type = std::make_shared<uint8_t[]>(1);
    type[0] = static_cast<uint8_t>(index::ScalarIndexType::BITMAP);
    files.Append(index::INDEX_TYPE, type, 1);
    EXPECT_TRUE(manager.AddFile(files));
    info.index_files = {manager.GetRemoteIndexObjectPrefix() + "/" +
                        index::INDEX_TYPE};
    return info;
}

void
CheckHybridMetadataScheduling(const SchemaPtr& schema, LoadIndexInfo info) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto segment =
        CreateSealedSegment(schema, empty_index_meta, info.segment_id);
    auto* sealed = AsChunkedSealed(segment);
    FieldId field(info.field_id);
    LoadDiff diff;
    diff.indexes_to_load[field].push_back(std::move(info));
    sealed->TestApplyLoadDiff(diff);
    auto snapshot = sealed->TestGetPublishedStateSnapshot();
    const auto& slot = snapshot->runtime->scalar_indexings.at(field);
    ASSERT_FALSE(slot.Peek());

    OpContext background;
    background.runtime_load_priority = LoadSchedulingPriority::Low;
    storage::ScopedLoadSequence outer(&background);
    const auto previous = storage::CurrentLoadSchedulingKey();
    OpContext search;
    search.runtime_load_priority = kUrgentRuntimeLoadPriority;
    using Pool = milvus::ThreadPool;
    size_t submissions = 0;
    const Pool::SubmitHook hook = [&](Pool::SubmitPhase phase) {
        if (phase == Pool::SubmitPhase::kBeforeEnqueue) {
            ++submissions;
            const auto key = storage::CurrentLoadSchedulingKey();
            EXPECT_EQ(key.priority, storage::LoadSchedulingPriority::Urgent);
            EXPECT_EQ(key.sequence, search.sequence_id);
        }
    };
    Pool::SetSubmitHookForTest(&hook);
    auto reset = folly::makeGuard([] { Pool::SetSubmitHookForTest(nullptr); });

    // Get stops before get_cells() can bind its own scheduling context.
    ASSERT_NE(slot.Get(&search), nullptr);
    EXPECT_GT(submissions, 0);
    EXPECT_EQ(storage::CurrentLoadSchedulingKey(), previous);
}

// Hold the initializer until all callers have joined the same attempt.
bool
WaitForWaiters(const IndexSlot& slot, size_t count) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (slot.TestWaiterCount() != count) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

}  // namespace

TEST(SealedLazyIndexSlot, ConcurrentFirstAccessAndIndependentCancellation) {
    std::array<int64_t, 3> values{7, 8, 9};
    auto expected = CreateTestCacheIndex(
        "concurrent-slot",
        GenScalarIndexing<int64_t>(values.size(), values.data()));
    std::atomic<int> attempts{0};
    std::promise<void> started;
    std::promise<void> release;
    auto gate = release.get_future().share();
    IndexSlot slot(3, [&](OpContext*) {
        if (++attempts == 1) {
            started.set_value();
        }
        gate.wait();
        return expected;
    });
    auto initializer =
        std::async(std::launch::async, [&] { return slot.Get(nullptr); });
    started.get_future().wait();
    auto other = std::async(std::launch::async,
                            [copy = slot] { return copy.Get(nullptr); });
    folly::CancellationSource source;
    OpContext ctx(source.getToken());
    auto waiter =
        std::async(std::launch::async, [&] { return slot.Get(&ctx); });
    EXPECT_TRUE(WaitForWaiters(slot, 2));
    source.requestCancellation();
    auto status = waiter.wait_for(std::chrono::seconds(1));
    EXPECT_EQ(slot.Peek(), nullptr);
    release.set_value();
    EXPECT_EQ(status, std::future_status::ready);
    try {
        waiter.get();
        FAIL() << "cancelled waiter obtained a slot";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
    }
    EXPECT_EQ(initializer.get(), expected);
    EXPECT_EQ(other.get(), expected);
    EXPECT_EQ(slot.Peek(), expected);
    EXPECT_EQ(attempts.load(), 1);
}

TEST(SealedLazyIndexSlot, ConcurrentFailureIsSharedOnlyByCurrentAttempt) {
    auto [schema, scalar, vector] = MakeLazyIndexSchema();
    auto info = MakeUploadedLazyScalarIndexInfo(schema, scalar, {7, 8, 9}, 116);
    auto context = MakeLazyIndexFileManagerContext(info);
    auto fs = std::make_shared<MetadataReadFileSystem>(context.fs);
    context.fs = fs;
    fs->on_first_read = [] {
        return milvus_storage::MakeExtendError(
            milvus_storage::ExtendStatusCode::StorageTransientNetwork,
            "metadata read failed");
    };
    std::array<int64_t, 3> values{7, 8, 9};
    auto expected = CreateTestCacheIndex(
        "failed-round",
        GenScalarIndexing<int64_t>(values.size(), values.data()));
    std::atomic<int> attempts{0};
    std::promise<void> started;
    std::promise<void> release;
    auto gate = release.get_future().share();
    IndexSlot slot(3, [&](OpContext*) {
        if (++attempts == 1) {
            started.set_value();
            gate.wait();
        }
        EstimatePackedIndex(info, context, OpContext{});
        return expected;
    });

    auto read = [slot] { return slot.Get(nullptr); };
    std::vector<std::future<IndexSlot::Slot>> readers;
    readers.push_back(std::async(std::launch::async, read));
    started.get_future().wait();
    for (int i = 0; i < 9; ++i) {
        readers.push_back(std::async(std::launch::async, read));
    }
    EXPECT_TRUE(WaitForWaiters(slot, 9));
    release.set_value();

    // Retry before consuming the waiters' futures. All ten original
    // requests must still observe the same exception and error code.
    readers.front().wait();
    EXPECT_EQ(slot.Get(nullptr), expected);
    for (auto& reader : readers) {
        try {
            reader.get();
            ADD_FAILURE() << "unexpected success in the failed attempt";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::StorageTransientError);
            EXPECT_NE(std::string(error.what()).find("metadata read failed"),
                      std::string::npos);
        }
    }
    EXPECT_EQ(attempts.load(), 2);
    EXPECT_EQ(fs->opens, 2);
    EXPECT_EQ(slot.Peek(), expected);
}

TEST(SealedLazyIndexSlot, WaitersTakeOverAfterInitializerCancellation) {
    std::array<int64_t, 3> values{7, 8, 9};
    auto expected = CreateTestCacheIndex(
        "cancel-handoff",
        GenScalarIndexing<int64_t>(values.size(), values.data()));
    for (bool raw_folly_cancel : {false, true}) {
        SCOPED_TRACE(raw_folly_cancel);
        std::atomic<int> attempts{0};
        std::promise<void> started;
        std::promise<void> release;
        auto gate = release.get_future().share();
        folly::CancellationSource source;
        OpContext ctx(source.getToken());
        IndexSlot slot(3, [&](OpContext* caller) {
            if (++attempts == 1) {
                started.set_value();
                gate.wait();
                if (raw_folly_cancel) {
                    throw folly::FutureCancellation();
                }
                CheckCancellation(caller, 3, "test index initialization");
            }
            return expected;
        });
        auto initializer =
            std::async(std::launch::async, [&] { return slot.Get(&ctx); });
        started.get_future().wait();
        auto read = [slot] {
            OpContext waiter;
            return slot.Get(&waiter);
        };
        auto first = std::async(std::launch::async, read);
        auto second = std::async(std::launch::async, read);
        EXPECT_TRUE(WaitForWaiters(slot, 2));
        source.requestCancellation();
        release.set_value();
        if (raw_folly_cancel) {
            EXPECT_THROW(initializer.get(), folly::FutureCancellation);
        } else {
            try {
                initializer.get();
                ADD_FAILURE() << "cancelled initializer obtained a slot";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
            }
        }
        EXPECT_EQ(first.get(), expected);
        EXPECT_EQ(second.get(), expected);
        EXPECT_EQ(attempts.load(), 2);
        EXPECT_EQ(slot.Peek(), expected);
    }
}

TEST(SealedLazyIndexSlot, CancelledInitializerRetainsMetadataUntilSuccess) {
    auto metadata = std::make_shared<int>(0);
    std::weak_ptr<int> captured = metadata;
    std::array<int64_t, 3> values{7, 8, 9};
    auto expected = CreateTestCacheIndex(
        "cancel-retry-slot",
        GenScalarIndexing<int64_t>(values.size(), values.data()));
    folly::CancellationSource source;
    OpContext ctx(source.getToken());
    IndexSlot slot(
        3, [metadata = std::move(metadata), &source, &expected](OpContext*) {
            if (++*metadata == 1) {
                source.requestCancellation();
            }
            return expected;
        });
    EXPECT_THROW(slot.Get(&ctx), SegcoreError);
    EXPECT_EQ(slot.Peek(), nullptr);
    EXPECT_FALSE(captured.expired());
    EXPECT_EQ(slot.Get(nullptr), expected);
    EXPECT_TRUE(captured.expired());
}

TEST(SealedLazyIndexSlot, MissingPackedMetadataCanRetrySlotCreation) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto [schema, scalar, vector] = MakeLazyIndexSchema();
    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = AsChunkedSealed(segment);
    auto info =
        MakeUploadedLazyScalarIndexInfo(schema, scalar, {10, 20, 30}, 102);
    ASSERT_EQ(info.index_files.size(), 1);
    auto manager = storage::RemoteChunkManagerSingleton::GetInstance()
                       .GetRemoteChunkManager();
    const auto path = info.index_files.front();
    std::vector<uint8_t> saved(manager->Size(path));
    ASSERT_EQ(manager->Read(path, saved.data(), saved.size()), saved.size());
    manager->Remove(path);
    auto restore = folly::makeGuard(
        [&] { manager->Write(path, saved.data(), saved.size()); });

    LoadDiff load;
    load.indexes_to_load[scalar].push_back(std::move(info));
    sealed->TestApplyLoadDiff(load);
    auto snapshot = sealed->TestGetPublishedStateSnapshot();
    const auto& slot = snapshot->runtime->scalar_indexings.at(scalar);
    EXPECT_TRUE(sealed->HasIndex(scalar));
    EXPECT_EQ(slot.Peek(), nullptr);
    EXPECT_THROW(sealed->PinIndex(nullptr, scalar), std::exception);
    EXPECT_EQ(slot.Peek(), nullptr);
    manager->Write(path, saved.data(), saved.size());
    restore.dismiss();
    EXPECT_EQ(sealed->PinIndex(nullptr, scalar).size(), 1);
    EXPECT_NE(slot.Peek(), nullptr);
}

TEST(SealedLazyIndexSlot, LegacyHybridMetadataInheritsSearchScheduling) {
    auto [schema, scalar, vector] = MakeLazyIndexSchema();
    CheckHybridMetadataScheduling(schema,
                                  MakeLegacyHybridIndexInfo(schema, scalar));
}

TEST(SealedLazyIndexSlot, CancelledQueuedLegacyHybridReadLeavesIOToWaiter) {
    struct CountingChunkManager : storage::LocalChunkManager {
        using LocalChunkManager::LocalChunkManager;
        using LocalChunkManager::Read;
        uint64_t
        Size(const std::string& path) override {
            ++sizes;
            return LocalChunkManager::Size(path);
        }
        uint64_t
        Read(const std::string& path, void* buf, uint64_t size) override {
            ++reads;
            return LocalChunkManager::Read(path, buf, size);
        }
        std::atomic<int> sizes{0};
        std::atomic<int> reads{0};
    };
    auto [schema, scalar, vector] = MakeLazyIndexSchema();
    auto info = MakeLegacyHybridIndexInfo(schema, scalar);
    auto context = MakeLazyIndexFileManagerContext(info);
    auto manager = std::make_shared<CountingChunkManager>(
        context.chunkManagerPtr->GetRootPath());
    context.chunkManagerPtr = manager;
    std::array<int64_t, 3> values{7, 8, 9};
    auto expected = CreateTestCacheIndex(
        "legacy-hybrid-retry",
        GenScalarIndexing<int64_t>(values.size(), values.data()));
    IndexSlot slot(info.segment_id, [&](OpContext* ctx) {
        auto type = index::IndexFactory::ResolveHybridInternalIndexType(
            info.index_files, context, nullptr, ctx->cancellation_token);
        EXPECT_EQ(type, index::ScalarIndexType::BITMAP);
        return expected;
    });

    // Hold each HIGH worker so cancellation happens after enqueue but before Size.
    auto& pool = ThreadPools::GetThreadPool(ThreadPoolPriority::HIGH);
    std::promise<void> release;
    auto gate = release.get_future().share();
    for (size_t i = 0; i < pool.GetMaxThreadNum(); ++i) {
        std::promise<void> started;
        auto ready = started.get_future();
        pool.Submit([gate, started = std::move(started)]() mutable {
            started.set_value();
            gate.wait_for(std::chrono::seconds(15));
        });
        ASSERT_EQ(ready.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
    }

    folly::CancellationSource source;
    OpContext initializer(source.getToken());
    std::future<IndexSlot::Slot> waiter;
    using Pool = milvus::ThreadPool;
    const Pool::SubmitHook hook = [&](Pool::SubmitPhase phase) {
        if (phase == Pool::SubmitPhase::kAfterEnqueue) {
            waiter = std::async(std::launch::async, [&] {
                OpContext ctx;
                return slot.Get(&ctx);
            });
            EXPECT_TRUE(WaitForWaiters(slot, 1));
            source.requestCancellation();
            release.set_value();
        }
    };
    Pool::SetSubmitHookForTest(&hook);
    auto reset = folly::makeGuard([] { Pool::SetSubmitHookForTest(nullptr); });
    try {
        slot.Get(&initializer);
        FAIL() << "cancelled initializer obtained a slot";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
    }
    ASSERT_TRUE(waiter.valid());
    EXPECT_EQ(waiter.get(), expected);
    EXPECT_EQ(slot.Peek(), expected);
    EXPECT_EQ(manager->sizes.load(), 1);
    EXPECT_EQ(manager->reads.load(), 1);
}

TEST(SealedLazyIndexSlot, EncryptedHybridMetadataInheritsSearchScheduling) {
    auto [schema, scalar, vector] = MakeLazyIndexSchema();
    auto info = MakeLazyIndexInfo(
        schema, scalar, index::HYBRID_INDEX_TYPE, "disable", 115);
    info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] = "3";
    auto context = MakeLazyIndexFileManagerContext(info);
    storage::MemFileManagerImpl manager(context);
    auto cipher =
        std::make_shared<milvus::test::CollectionBoundPlannerCipherPlugin>(
            info.collection_id);
    auto& plugins = storage::PluginLoader::GetInstance();
    plugins.addPluginForTest(cipher);
    auto cleanup = folly::makeGuard([&] { plugins.unload("CipherPlugin"); });
    const auto dir = manager.GetRemoteIndexObjectPrefix();
    ASSERT_TRUE(context.fs->CreateDir(dir).ok());
    const auto path = dir + "/encrypted_hybrid.v3";
    storage::IndexEntryEncryptedLocalWriter writer(
        path,
        context.fs,
        cipher,
        /*ez_id=*/7,
        info.collection_id,
        context.chunkManagerPtr->GetRootPath());
    writer.PutMeta(index::INDEX_TYPE,
                   static_cast<uint8_t>(index::ScalarIndexType::BITMAP));
    writer.Finish();
    info.index_files = {path};
    info.index_size = writer.GetTotalBytesWritten();
    CheckHybridMetadataScheduling(schema, std::move(info));
}

TEST(SealedLazyIndexSlot, PackedMetadataPreservesStorageErrorCodes) {
    auto [schema, scalar, vector] = MakeLazyIndexSchema();
    auto info = MakeUploadedLazyScalarIndexInfo(schema, scalar, {1, 2, 3}, 117);
    auto context = MakeLazyIndexFileManagerContext(info);
    auto fs = std::make_shared<MetadataReadFileSystem>(context.fs);
    context.fs = fs;
    auto expect_error = [&](ErrorCode expected) {
        try {
            EstimatePackedIndex(info, context, OpContext{});
            FAIL() << "metadata inspection succeeded despite a storage failure";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), expected);
        }
    };

    fs->open_status = milvus_storage::MakeExtendError(
        milvus_storage::ExtendStatusCode::StorageTransientThrottling,
        "throttled");
    expect_error(ErrorCode::StorageTransientError);
    fs->open_status = arrow::Status::OK();

    fs->size_status = milvus_storage::MakeExtendError(
        milvus_storage::ExtendStatusCode::StorageTransientTimeout, "timeout");
    expect_error(ErrorCode::StorageTransientError);
    fs->size_status = arrow::Status::OK();

    fs->on_first_read = [] {
        return milvus_storage::MakeExtendError(
            milvus_storage::ExtendStatusCode::AwsErrorAccessDenied,
            "access denied");
    };
    expect_error(ErrorCode::StorageError);
}

TEST(SealedLazyIndexSlot, CancellationStopsPackedMetadataReads) {
    auto [schema, scalar, vector] = MakeLazyIndexSchema();
    auto info = MakeLazyIndexInfo(
        schema, scalar, index::ASCENDING_SORT, "disable", 111);
    info.load_resource_request.reset();
    info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] = "3";
    auto context = MakeLazyIndexFileManagerContext(info);
    storage::MemFileManagerImpl manager(context);
    const std::string filename = "large_directory.v3";
    auto writer = manager.CreateIndexEntryWriterUnified(filename);
    // A directory larger than the 64 KiB tail requires another range read.
    for (int i = 0; i < 128; ++i) {
        writer->WriteEntry(std::string(512, 'x') + std::to_string(i), "a", 1);
    }
    writer->PutMeta(index::INDEX_TYPE,
                    static_cast<uint8_t>(index::ScalarIndexType::STLSORT));
    writer->Finish();
    info.index_files = {manager.GetRemoteIndexObjectPrefix() + "/" + filename};
    info.index_size = writer->GetTotalBytesWritten();

    auto base_fs = context.fs;
    auto control = std::make_shared<MetadataReadFileSystem>(base_fs);
    control->on_first_read = [] { return arrow::Status::OK(); };
    context.fs = control;
    ASSERT_NO_THROW(EstimatePackedIndex(info, context, OpContext{}));
    ASSERT_EQ(control->reads, 2);

    for (const auto& type : {index::ASCENDING_SORT, index::HYBRID_INDEX_TYPE}) {
        SCOPED_TRACE(type);
        info.index_params[index::INDEX_TYPE] = type;
        for (bool fail_read : {false, true}) {
            SCOPED_TRACE(fail_read);
            auto fs = std::make_shared<MetadataReadFileSystem>(base_fs);
            context.fs = fs;
            folly::CancellationSource source;
            OpContext ctx(source.getToken());
            fs->on_first_read = [&] {
                source.requestCancellation();
                return fail_read
                           ? arrow::Status::IOError("cancelled read failed")
                           : arrow::Status::OK();
            };
            try {
                EstimatePackedIndex(info, context, ctx);
                FAIL() << "cancelled metadata inspection succeeded";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
            }
            EXPECT_EQ(fs->opens, 1);
            EXPECT_EQ(fs->reads, 1);
        }
    }
}

TEST(SealedLazyIndexSlot, HybridMetadataFallbackOnlyForNonCancellationErrors) {
    auto [schema, scalar, vector] = MakeLazyIndexSchema();
    auto info = MakeUploadedLazyScalarIndexInfo(
        schema, scalar, {1, 2, 3}, 112, index::HYBRID_INDEX_TYPE);
    auto context = MakeLazyIndexFileManagerContext(info);
    auto fs = std::make_shared<MetadataReadFileSystem>(context.fs);
    context.fs = fs;
    OpContext ctx;
    fs->on_first_read = []() -> arrow::Status {
        throw SegcoreError(ErrorCode::FollyCancel, "reader cancelled");
    };
    try {
        EstimatePackedIndex(info, context, ctx);
        FAIL() << "HYBRID swallowed reader cancellation";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
    }
    EXPECT_EQ(fs->opens, 1);
    EXPECT_EQ(fs->reads, 1);

    fs->reads = fs->opens = 0;
    fs->on_first_read = []() -> arrow::Status {
        throw folly::FutureCancellation();
    };
    EXPECT_THROW(EstimatePackedIndex(info, context, ctx),
                 folly::FutureCancellation);
    EXPECT_EQ(fs->opens, 1);
    EXPECT_EQ(fs->reads, 1);

    fs->reads = fs->opens = 0;
    fs->on_first_read = [] {
        return arrow::Status::IOError("type lookup failed");
    };
    EXPECT_NO_THROW(EstimatePackedIndex(info, context, ctx));
    EXPECT_EQ(fs->opens, 2);
}

TEST(SealedLazyIndexSlot, PrebuiltJsonIndexDoesNotRequireIndexType) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto json = schema->AddDebugField("payload", DataType::JSON);
    schema->set_primary_field_id(pk);
    auto info = MakeUploadedLazyJsonIndexInfo(schema,
                                              json,
                                              index::INVERTED_INDEX_TYPE,
                                              "/score",
                                              "DOUBLE",
                                              {R"({"score": 1.5})"},
                                              113);
    {
        ScopedLazyIndexSlotEnabled disabled(false);
        tracer::TraceContext trace{};
        LoadIndexData(trace, &info);
    }
    ASSERT_NE(info.cache_index, nullptr);
    info.index_params = {{JSON_PATH, "/score"}, {JSON_CAST_TYPE, "DOUBLE"}};
    for (bool lazy : {false, true}) {
        SCOPED_TRACE(lazy);
        ScopedLazyIndexSlotEnabled enabled(lazy);
        auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
        segment->LoadIndex(info);
        auto pinned = AsChunkedSealed(segment)->PinJsonIndex(
            nullptr, json, "/score", DataType::DOUBLE, false, false);
        ASSERT_EQ(pinned.size(), 1);
        EXPECT_NE(pinned.front().get(), nullptr);
    }
}

TEST(SealedLazyIndexSlot, JsonPathReplacementAndDropKeepSiblingsCold) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto json = schema->AddDebugField("payload", DataType::JSON);
    schema->set_primary_field_id(pk);
    auto segment = CreateSealedSegment(schema);
    auto* sealed = AsChunkedSealed(segment);
    auto make_info = [&schema, field = json](std::string path,
                                             std::string cast) {
        auto info = MakeLazyIndexInfo(
            schema, field, index::NGRAM_INDEX_TYPE, "disable");
        info.index_params[JSON_PATH] = std::move(path);
        info.index_params[JSON_CAST_TYPE] = std::move(cast);
        info.index_params[index::MIN_GRAM] = "2";
        info.index_params[index::MAX_GRAM] = "4";
        return info;
    };
    LoadDiff load;
    load.indexes_to_load[json].push_back(make_info("/tags", "ARRAY_VARCHAR"));
    load.indexes_to_load[json].push_back(make_info("/score", "DOUBLE"));
    sealed->TestApplyLoadDiff(load);
    auto first = sealed->TestGetPublishedStateSnapshot()->runtime;
    ASSERT_EQ(first->json_indices.size(), 1);
    EXPECT_EQ(first->json_indices.front().nested_path, "/score");
    EXPECT_TRUE(sealed->HasJsonIndex(json));
    EXPECT_TRUE(
        sealed
            ->PinJsonIndex(
                nullptr, json, "/score", DataType::VARCHAR, false, false)
            .empty());

    LoadDiff replace;
    replace.indexes_to_replace[json].push_back(make_info("/score", "VARCHAR"));
    sealed->TestApplyLoadDiff(replace);
    auto second = sealed->TestGetPublishedStateSnapshot()->runtime;
    EXPECT_TRUE(second->json_indices.empty());
    EXPECT_EQ(second->ngram_indexings.at(json).size(), 2);

    LoadDiff drop;
    drop.json_indexes_to_drop[json].insert("/score");
    sealed->TestApplyLoadDiff(drop);
    auto last = sealed->TestGetPublishedStateSnapshot()->runtime;
    EXPECT_EQ(last->ngram_indexings.at(json).size(), 1);
    EXPECT_EQ(last->ngram_indexings.at(json).at("/tags").Peek(), nullptr);
    EXPECT_EQ(first->json_indices.front().index.Peek(), nullptr);
    EXPECT_EQ(second->ngram_indexings.at(json).at("/score").Peek(), nullptr);
}

TEST(SealedLazyIndexSlot, LegacyNestedIndexStillSkippedDuringLoad) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto [schema, scalar, vector] = MakeLazyIndexSchema();
    auto info =
        MakeLazyIndexInfo(schema, scalar, index::BITMAP_INDEX_TYPE, "disable");
    info.field_type = DataType::ARRAY;
    info.element_type = DataType::VARCHAR;
    info.schema.set_name("items[name]");
    info.schema.set_data_type(proto::schema::DataType::Array);
    info.schema.set_element_type(proto::schema::DataType::VarChar);
    info.index_params[index::LEGACY_ROW_DOMAIN_KEY] = "true";
    info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] = "3";
    info.index_files = {"missing.v3"};
    tracer::TraceContext trace{};
    LoadIndexData(trace, &info);
    EXPECT_TRUE(info.skipped);
    EXPECT_FALSE(info.use_lazy_slot);
    EXPECT_EQ(info.cache_index, nullptr);
}

TEST(SealedLazyIndexSlot, GlobalWarmupRefreshOnlyAffectsLaterLoads) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto& config = cachinglayer::TieredStorageConfig::GetInstance();
    auto previous = config.warmup_policies();
    auto cleanup =
        folly::makeGuard([&] { config.SetWarmupPolicies(previous); });
    auto policies = previous;
    policies.scalarIndexCacheWarmupPolicy = CacheWarmupPolicy_Disable;
    config.SetWarmupPolicies(policies);

    auto [schema, scalar, vector] = MakeLazyIndexSchema();
    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = AsChunkedSealed(segment);
    auto info =
        MakeUploadedLazyScalarIndexInfo(schema, scalar, {10, 20, 30}, 103);
    info.warmup_policy.clear();
    LoadDiff load;
    load.indexes_to_load[scalar].push_back(info);
    sealed->TestApplyLoadDiff(load);
    auto runtime = sealed->TestGetPublishedStateSnapshot()->runtime;
    const auto& slot = runtime->scalar_indexings.at(scalar);
    EXPECT_EQ(slot.Peek(), nullptr);

    policies.scalarIndexCacheWarmupPolicy = CacheWarmupPolicy_Sync;
    config.SetWarmupPolicies(policies);
    EXPECT_FALSE(slot.Get(nullptr)->IsCached(0));
    LoadDiff replace;
    replace.indexes_to_replace[scalar].push_back(std::move(info));
    sealed->TestApplyLoadDiff(replace);
    auto updated = sealed->TestGetPublishedStateSnapshot()->runtime;
    auto eager = updated->scalar_indexings.at(scalar).Peek();
    ASSERT_NE(eager, nullptr);
    EXPECT_TRUE(eager->IsCached(0));
}

TEST(SealedLazyIndexSlot, WarmupPolicy) {
    for (bool enabled : {false, true}) {
        ScopedLazyIndexSlotEnabled guard(enabled);
        for (bool vector : {false, true}) {
            EXPECT_EQ(CanLazyCreateSealedIndexSlot(101, "disable", vector),
                      enabled);
            EXPECT_FALSE(CanLazyCreateSealedIndexSlot(101, "sync", vector));
            EXPECT_FALSE(CanLazyCreateSealedIndexSlot(101, "async", vector));
            EXPECT_FALSE(CanLazyCreateSealedIndexSlot(0, "disable", vector));
            EXPECT_EQ(
                CanLazyCreateSealedIndexSlot(101, "", vector),
                enabled && getCacheWarmupPolicy("", vector, true) ==
                               CacheWarmupPolicy::CacheWarmupPolicy_Disable);
        }
    }
}

TEST(SealedLazyIndexSlot, OnlineLoadFreezesPolicyAtPrepare) {
    auto [schema, scalar_id, vector_id] = MakeLazyIndexSchema();
    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = AsChunkedSealed(segment);
    auto info =
        MakeUploadedLazyScalarIndexInfo(schema, scalar_id, {10, 20, 30}, 101);
    {
        ScopedLazyIndexSlotEnabled enabled(true);
        auto status = AppendIndexV2(CTraceContext{}, &info);
        ASSERT_EQ(status.error_code, Success) << status.error_msg;
        EXPECT_EQ(info.cache_index, nullptr);
    }
    ScopedLazyIndexSlotEnabled disabled(false);
    sealed->LoadIndex(info);
    ASSERT_EQ(CleanLoadedIndex(&info).error_code, Success);
    EXPECT_FALSE(info.use_lazy_slot);
    auto before = sealed->TestGetPublishedStateSnapshot();
    const auto& slot = before->runtime->scalar_indexings.at(scalar_id);
    EXPECT_TRUE(sealed->HasIndex(scalar_id));
    EXPECT_TRUE(sealed->IndexHasRawData(scalar_id));
    EXPECT_EQ(slot.Peek(), nullptr);
    EXPECT_EQ(sealed->PinIndex(nullptr, scalar_id).size(), 1);
    EXPECT_NE(slot.Peek(), nullptr);
    EXPECT_EQ(before, sealed->TestGetPublishedStateSnapshot());

    LoadDiff diff;
    diff.indexes_to_replace[scalar_id].push_back(info);
    sealed->TestApplyLoadDiff(diff);
    const auto after = sealed->TestGetPublishedStateSnapshot();
    EXPECT_NE(after->runtime->scalar_indexings.at(scalar_id).Peek(), nullptr);
}

TEST(SealedLazyIndexSlot, InvalidPackedFileCountFailsBeforePublication) {
    auto [schema, scalar, vector] = MakeLazyIndexSchema();
    for (bool lazy : {false, true}) {
        ScopedLazyIndexSlotEnabled guard(lazy);
        SCOPED_TRACE(lazy);
        for (size_t count : {0, 2}) {
            SCOPED_TRACE(count);
            auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
            auto* sealed = AsChunkedSealed(segment);
            auto before = sealed->TestGetPublishedStateSnapshot();
            auto info = MakeLazyIndexInfo(
                schema, scalar, index::ASCENDING_SORT, "disable");
            info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] = "3";
            info.index_files.assign(count, "missing.v3");
            LoadDiff diff;
            diff.indexes_to_load[scalar].push_back(info);
            try {
                sealed->TestApplyLoadDiff(diff);
                ADD_FAILURE() << "accepted an invalid packed file list";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
            }
            EXPECT_EQ(sealed->TestGetPublishedStateSnapshot(), before);
            EXPECT_FALSE(sealed->HasIndex(scalar));

            auto status = AppendIndexV2(CTraceContext{}, &info);
            ASSERT_NE(status.error_code, Success);
            EXPECT_EQ(status.error_code, ErrorCode::DataFormatBroken);
            std::free(const_cast<char*>(status.error_msg));
            EXPECT_FALSE(info.use_lazy_slot);
            EXPECT_EQ(info.cache_index, nullptr);
        }
    }
}

TEST(SealedLazyIndexSlot, FileCountCheckOnlyAppliesToPackedScalarIndexes) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto [schema, scalar, vector] = MakeLazyIndexSchema();
    auto legacy =
        MakeLazyIndexInfo(schema, scalar, index::ASCENDING_SORT, "disable");
    auto dense = MakeLazyIndexInfo(
        schema, vector, knowhere::IndexEnum::INDEX_HNSW, "disable");
    legacy.index_params[index::SCALAR_INDEX_ENGINE_VERSION] = "2";
    dense.index_params[index::SCALAR_INDEX_ENGINE_VERSION] = "3";
    tracer::TraceContext trace{};
    for (auto* info : {&legacy, &dense}) {
        info->index_files = {"first", "second"};
        LoadIndexData(trace, info);
        EXPECT_TRUE(info->use_lazy_slot);
    }
}

TEST(SealedLazyIndexSlot, RejectsInvalidIndexMetadataBeforePublishing) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto [schema, scalar_id, vector_id] = MakeLazyIndexSchema();
    auto segment = CreateSealedSegment(schema);
    auto* sealed = AsChunkedSealed(segment);

    LoadDiff diff;
    auto info =
        MakeLazyIndexInfo(schema, scalar_id, index::ASCENDING_SORT, "disable");
    info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] = "invalid";
    diff.indexes_to_load[scalar_id].push_back(std::move(info));

    EXPECT_THROW(sealed->TestApplyLoadDiff(diff), std::exception);
    EXPECT_FALSE(sealed->HasIndex(scalar_id));
    EXPECT_TRUE(sealed->TestGetPublishedStateSnapshot()
                    ->runtime->scalar_indexings.empty());
}

TEST(SealedLazyIndexSlot, SortedPrimaryKeySkipsColdIndex) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto [schema, scalar, vector] = MakeLazyIndexSchema();
    auto pk = schema->get_primary_field_id().value();
    auto segment = CreateSealedSegment(
        schema, empty_index_meta, 3, SegcoreConfig::default_config(), true);
    auto* sealed = AsChunkedSealed(segment);
    LoadDiff diff;
    diff.indexes_to_load[pk].push_back(
        MakeLazyIndexInfo(schema, pk, index::ASCENDING_SORT, "disable"));
    sealed->TestApplyLoadDiff(diff);
    EXPECT_FALSE(sealed->HasIndex(pk));
    EXPECT_TRUE(sealed->TestGetPublishedStateSnapshot()
                    ->runtime->scalar_indexings.empty());
}

class SealedLazyScalar : public testing::TestWithParam<std::string> {};

TEST_P(SealedLazyScalar, FirstPinAndDrop) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto [schema, scalar_id, vector_id] = MakeLazyIndexSchema();
    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = AsChunkedSealed(segment);

    const std::vector<int64_t> values = {10, 20, 30, 40, 50, 60};
    LoadDiff diff;
    diff.indexes_to_load[scalar_id].push_back(MakeUploadedLazyScalarIndexInfo(
        schema, scalar_id, values, 11, GetParam()));
    sealed->TestApplyLoadDiff(diff);

    EXPECT_TRUE(sealed->HasIndex(scalar_id));
    EXPECT_EQ(sealed->TestGetPublishedStateSnapshot()
                  ->runtime->scalar_indexings.at(scalar_id)
                  .Peek(),
              nullptr);

    folly::CancellationSource cancellation_source;
    cancellation_source.requestCancellation();
    OpContext cancelled_context(cancellation_source.getToken());
    EXPECT_THROW(sealed->PinIndex(&cancelled_context, scalar_id),
                 std::exception);

    auto pinned_indexes = sealed->PinIndex(nullptr, scalar_id);
    ASSERT_EQ(pinned_indexes.size(), 1);
    auto* scalar_index = const_cast<index::ScalarIndex<int64_t>*>(
        dynamic_cast<const index::ScalarIndex<int64_t>*>(
            pinned_indexes.front().get()));
    ASSERT_NE(scalar_index, nullptr);
    EXPECT_EQ(scalar_index->Count(), values.size());
    int64_t lookup = 30;
    auto matches = scalar_index->In(1, &lookup);
    ASSERT_EQ(matches.size(), values.size());
    EXPECT_TRUE(matches[2]);

    EXPECT_EQ(sealed->PinIndex(nullptr, scalar_id).size(), 1);
    EXPECT_NE(sealed->TestGetPublishedStateSnapshot()
                  ->runtime->scalar_indexings.at(scalar_id)
                  .Peek(),
              nullptr);

    LoadDiff drop;
    drop.indexes_to_drop.insert(scalar_id);
    sealed->TestApplyLoadDiff(drop);
    EXPECT_FALSE(sealed->HasIndex(scalar_id));
}

INSTANTIATE_TEST_SUITE_P(SealedLazyIndexSlot,
                         SealedLazyScalar,
                         testing::Values(index::ASCENDING_SORT,
                                         index::INVERTED_INDEX_TYPE,
                                         index::HYBRID_INDEX_TYPE));

TEST(SealedLazyIndexSlot, LazySparseVectorIndexFirstSearch) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto [schema, sparse_id] = MakeLazySparseIndexSchema();
    constexpr int64_t row_count = 4;
    auto generated = DataGen(schema, row_count);
    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    LoadGeneratedDataIntoSegment(
        generated, segment.get(), false, {sparse_id.get()});
    auto* sealed = AsChunkedSealed(segment);

    using SparseRow = knowhere::sparse::SparseRow<milvus::SparseValueType>;
    std::vector<SparseRow> values;
    values.reserve(row_count);
    for (int64_t i = 0; i < row_count; ++i) {
        values.emplace_back(1);
        values.back().set_at(0, i, static_cast<float>(i + 1));
    }

    LoadDiff diff;
    diff.indexes_to_load[sparse_id].push_back(
        MakeUploadedLazySparseIndexInfo(schema, sparse_id, values, 41));
    sealed->TestApplyLoadDiff(diff);

    EXPECT_TRUE(sealed->HasIndex(sparse_id));
    EXPECT_EQ(sealed->TestGetPublishedStateSnapshot()
                  ->runtime->vector_indexings.at(sparse_id)
                  ->indexing_.Peek(),
              nullptr);

    ScopedSchemaHandle handle(*schema);
    auto plan_str = handle.ParseSearch(
        "", "sparse", 1, knowhere::metric::IP, R"({"drop_ratio_search": 0.0})");
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    proto::common::PlaceholderGroup placeholder_raw;
    auto* placeholder_value = placeholder_raw.add_placeholders();
    placeholder_value->set_tag("$0");
    placeholder_value->set_type(
        proto::common::PlaceholderType::SparseFloatVector);
    placeholder_value->add_values(values.back().data(),
                                  values.back().data_byte_size());
    auto placeholder =
        ParsePlaceholderGroup(plan.get(), placeholder_raw.SerializeAsString());
    auto result = segment->Search(plan.get(), placeholder.get(), MAX_TIMESTAMP);

    EXPECT_NE(sealed->TestGetPublishedStateSnapshot()
                  ->runtime->vector_indexings.at(sparse_id)
                  ->indexing_.Peek(),
              nullptr);
    ASSERT_EQ(result->seg_offsets_.size(), 1);
    ASSERT_EQ(result->distances_.size(), 1);
    EXPECT_EQ(result->seg_offsets_.front(), row_count - 1);
}

TEST(SealedLazyIndexSlot, LazyVectorIndexFirstSearch) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto [schema, scalar_id, vector_id] = MakeLazyIndexSchema();
    constexpr int64_t row_count = 64;
    auto dataset = DataGen(schema, row_count);
    auto vectors = dataset.get_col<float>(vector_id);
    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    LoadGeneratedDataIntoSegment(
        dataset, segment.get(), false, {vector_id.get()});
    auto* sealed = AsChunkedSealed(segment);

    LoadDiff diff;
    diff.indexes_to_load[vector_id].push_back(MakeUploadedLazyVectorIndexInfo(
        schema, vector_id, vectors.data(), vectors.size(), 31));
    sealed->TestApplyLoadDiff(diff);

    EXPECT_TRUE(sealed->HasIndex(vector_id));
    EXPECT_EQ(sealed->TestGetPublishedStateSnapshot()
                  ->runtime->vector_indexings.at(vector_id)
                  ->indexing_.Peek(),
              nullptr);

    ScopedSchemaHandle handle(*schema);
    auto plan_str = handle.ParseSearch(
        "", "vector", 3, knowhere::metric::L2, R"({"ef": 64})");
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    auto placeholder_raw = CreatePlaceholderGroupFromBlob(1, 4, vectors.data());
    auto placeholder =
        ParsePlaceholderGroup(plan.get(), placeholder_raw.SerializeAsString());
    auto result = segment->Search(plan.get(), placeholder.get(), MAX_TIMESTAMP);
    auto warm_result =
        segment->Search(plan.get(), placeholder.get(), MAX_TIMESTAMP);
    EXPECT_EQ(result->seg_offsets_, warm_result->seg_offsets_);
    EXPECT_EQ(result->distances_, warm_result->distances_);
    EXPECT_EQ(segment->get_row_count(), row_count);
    EXPECT_NE(sealed->TestGetPublishedStateSnapshot()
                  ->runtime->vector_indexings.at(vector_id)
                  ->indexing_.Peek(),
              nullptr);
    ASSERT_EQ(result->seg_offsets_.size(), 3);
    ASSERT_EQ(result->distances_.size(), 3);
    EXPECT_EQ(result->seg_offsets_.front(), 0);
    EXPECT_FLOAT_EQ(result->distances_.front(), 0.0F);
}

TEST(SealedLazyIndexSlot, CreateTextIndexPinsLazyStringIndex) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto [schema, text_id] = MakeLazyTextIndexSchema();
    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = AsChunkedSealed(segment);

    const std::vector<std::string> values = {
        "football basketball", "swimming football", "table tennis"};
    LoadDiff diff;
    diff.indexes_to_load[text_id].push_back(
        MakeUploadedLazyStringIndexInfo(schema, text_id, values, 51));
    sealed->TestApplyLoadDiff(diff);

    ASSERT_EQ(sealed->TestGetPublishedStateSnapshot()
                  ->runtime->scalar_indexings.at(text_id)
                  .Peek(),
              nullptr);

    sealed->CreateTextIndex(text_id);

    EXPECT_NE(sealed->TestGetPublishedStateSnapshot()
                  ->runtime->scalar_indexings.at(text_id)
                  .Peek(),
              nullptr);
    auto text_index = sealed->GetTextIndex(nullptr, text_id);
    auto matches = text_index.get()->MatchQuery("football", 1);
    ASSERT_EQ(matches.size(), values.size());
    EXPECT_TRUE(matches[0]);
    EXPECT_TRUE(matches[1]);
    EXPECT_FALSE(matches[2]);
}

TEST(SealedLazyIndexSlot, LazyTextSlotLifecycle) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto [schema, text_id] = MakeLazyTextIndexSchema();
    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = AsChunkedSealed(segment);

    LoadText(sealed, MakeUploadedLazyTextIndexInfo(schema, text_id, 1000, 3));
    EXPECT_FALSE(
        TextSlot(*sealed->TestGetPublishedStateSnapshot()->runtime, text_id)
            .Peek());

    auto text_index = sealed->GetTextIndex(nullptr, text_id);
    auto matches = text_index.get()->MatchQuery("football", 1);
    ASSERT_EQ(matches.size(), 3);
    EXPECT_TRUE(matches[0]);
    EXPECT_TRUE(matches[1]);
    EXPECT_FALSE(matches[2]);

    EXPECT_NE(sealed->GetTextIndex(nullptr, text_id).get(), nullptr);
    EXPECT_TRUE(
        TextSlot(*sealed->TestGetPublishedStateSnapshot()->runtime, text_id)
            .Peek());
}

TEST(SealedLazyIndexSlot, LazyLoadReplacesMaterializedSlot) {
    auto [schema, text_id] = MakeLazyTextIndexSchema();
    auto segment = CreateSealedSegment(schema);
    auto* sealed = AsChunkedSealed(segment);

    {
        ScopedLazyIndexSlotEnabled disabled(false);
        LoadText(sealed,
                 MakeLazyTextIndexInfo(schema, text_id, "disable", 1000));
    }
    ASSERT_TRUE(
        TextSlot(*sealed->TestGetPublishedStateSnapshot()->runtime, text_id)
            .Peek());

    {
        ScopedLazyIndexSlotEnabled enabled(true);
        LoadText(sealed,
                 MakeLazyTextIndexInfo(schema, text_id, "disable", 1001));
    }
    EXPECT_FALSE(
        TextSlot(*sealed->TestGetPublishedStateSnapshot()->runtime, text_id)
            .Peek());
}

TEST(SealedLazyIndexSlot, RejectsInvalidMetadataBeforePublishing) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto [schema, text_id] = MakeLazyTextIndexSchema();
    auto segment = CreateSealedSegment(schema);
    auto* sealed = AsChunkedSealed(segment);
    auto info = MakeLazyTextIndexInfo(schema, text_id, "disable");
    info->mutable_schema()->clear_type_params();

    EXPECT_THROW(LoadText(sealed, info), std::exception);
    EXPECT_TRUE(
        sealed->TestGetPublishedStateSnapshot()->runtime->text_indexes.empty());
}

TEST(SealedLazyIndexSlot, CancelledFirstAccessCanRetry) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto [schema, text_id] = MakeLazyTextIndexSchema();
    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = AsChunkedSealed(segment);
    LoadText(sealed, MakeUploadedLazyTextIndexInfo(schema, text_id, 1073, 3));
    folly::CancellationSource source;
    source.requestCancellation();
    OpContext cancelled(source.getToken());
    EXPECT_THROW(sealed->GetTextIndex(&cancelled, text_id), std::exception);
    auto pinned = sealed->GetTextIndex(nullptr, text_id);
    auto matches = pinned.get()->MatchQuery("football", 1);
    ASSERT_EQ(matches.size(), 3);
    EXPECT_TRUE(matches[0]);
    EXPECT_TRUE(matches[1]);
    EXPECT_FALSE(matches[2]);
}

TEST(SealedLazyIndexSlot, DropAndClearDoNotOpenColdSlots) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto [schema, scalar, vector] = MakeLazyIndexSchema();
    auto segment = CreateSealedSegment(schema);
    auto* sealed = AsChunkedSealed(segment);
    LoadDiff load;
    load.indexes_to_load[scalar].push_back(
        MakeLazyIndexInfo(schema, scalar, index::HYBRID_INDEX_TYPE, "disable"));
    load.indexes_to_load[vector].push_back(MakeLazyIndexInfo(
        schema, vector, knowhere::IndexEnum::INDEX_HNSW, "disable"));
    sealed->TestApplyLoadDiff(load);
    auto runtime = sealed->TestGetPublishedStateSnapshot()->runtime;
    EXPECT_TRUE(sealed->HasIndex(vector));
    EXPECT_FALSE(sealed->HasRawData(vector.get()));
    LoadDiff drop;
    drop.indexes_to_drop.insert(scalar);
    sealed->TestApplyLoadDiff(drop);
    EXPECT_FALSE(sealed->HasIndex(scalar));
    sealed->ClearData();
    EXPECT_EQ(runtime->scalar_indexings.at(scalar).Peek(), nullptr);
    EXPECT_EQ(runtime->vector_indexings.at(vector)->indexing_.Peek(), nullptr);
}

TEST(SealedLazyIndexSlot, TypedJsonAndNgramMaterializeOnTheirFirstPin) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto json = schema->AddDebugField("payload", DataType::JSON);
    schema->set_primary_field_id(pk);
    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = AsChunkedSealed(segment);
    const std::vector<std::string> rows{
        R"({"score": 1.5, "name": "milvus"})",
        R"({"score": 2.5, "name": "vector"})",
        R"({"score": 3.5, "name": "database"})"};

    auto typed = MakeUploadedLazyJsonIndexInfo(
        schema, json, index::INVERTED_INDEX_TYPE, "/score", "DOUBLE", rows, 94);
    auto ngram = MakeUploadedLazyJsonIndexInfo(
        schema, json, index::NGRAM_INDEX_TYPE, "/name", "VARCHAR", rows, 95);
    LoadDiff diff;
    diff.indexes_to_load[json].push_back(std::move(typed));
    diff.indexes_to_load[json].push_back(std::move(ngram));
    sealed->TestApplyLoadDiff(diff);

    auto snapshot = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(snapshot, nullptr);
    ASSERT_EQ(snapshot->runtime->json_indices.size(), 1);
    auto lazy_typed_slot = snapshot->runtime->json_indices.front().index;
    auto lazy_ngram_slot =
        snapshot->runtime->ngram_indexings.at(json).at("/name");
    EXPECT_FALSE(lazy_typed_slot.Peek());
    EXPECT_FALSE(lazy_ngram_slot.Peek());

    auto typed_pin = sealed->PinJsonIndex(
        nullptr, json, "/score", DataType::DOUBLE, false, false);
    ASSERT_EQ(typed_pin.size(), 1);
    EXPECT_NE(typed_pin.front().get(), nullptr);
    EXPECT_TRUE(lazy_typed_slot.Peek());
    EXPECT_FALSE(lazy_ngram_slot.Peek());

    auto ngram_pin = sealed->GetNgramIndexForJson(nullptr, json, "/name");
    EXPECT_NE(ngram_pin.get(), nullptr);
    EXPECT_TRUE(lazy_ngram_slot.Peek());
}

TEST(SealedLazyIndexSlot, TypedJsonMissingArtifactRetriesAtFirstPin) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto json = schema->AddDebugField("payload", DataType::JSON);
    schema->set_primary_field_id(pk);
    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = AsChunkedSealed(segment);
    const std::vector<std::string> rows{
        R"({"score": 1.5})", R"({"score": 2.5})", R"({"score": 3.5})"};
    auto typed = MakeUploadedLazyJsonIndexInfo(
        schema, json, index::INVERTED_INDEX_TYPE, "/score", "DOUBLE", rows, 96);
    ASSERT_FALSE(typed.index_files.empty());
    auto chunk_manager = storage::RemoteChunkManagerSingleton::GetInstance()
                             .GetRemoteChunkManager();
    const auto missing_path = typed.index_files.front();
    std::vector<uint8_t> saved(chunk_manager->Size(missing_path));
    ASSERT_EQ(chunk_manager->Read(missing_path, saved.data(), saved.size()),
              saved.size());
    chunk_manager->Remove(missing_path);
    auto restore_artifact = folly::makeGuard([&] {
        chunk_manager->Write(missing_path, saved.data(), saved.size());
    });

    LoadDiff diff;
    diff.indexes_to_load[json].push_back(std::move(typed));
    sealed->TestApplyLoadDiff(diff);
    auto snapshot = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(snapshot, nullptr);
    ASSERT_EQ(snapshot->runtime->json_indices.size(), 1);
    auto lazy_slot = snapshot->runtime->json_indices.front().index;
    EXPECT_THROW(sealed->PinJsonIndex(
                     nullptr, json, "/score", DataType::DOUBLE, false, false),
                 std::exception);
    auto slot = lazy_slot.Peek();
    ASSERT_NE(slot, nullptr);
    EXPECT_FALSE(slot->IsCached(0));

    chunk_manager->Write(missing_path, saved.data(), saved.size());
    restore_artifact.dismiss();
    auto pinned = sealed->PinJsonIndex(
        nullptr, json, "/score", DataType::DOUBLE, false, false);
    ASSERT_EQ(pinned.size(), 1);
    EXPECT_NE(pinned.front().get(), nullptr);
    EXPECT_EQ(lazy_slot.Peek(), slot);
    EXPECT_TRUE(slot->IsCached(0));
}

TEST(SealedLazyIndexSlot, OldSnapshotMaterializationDoesNotReplaceNewIndex) {
    ScopedLazyIndexSlotEnabled enabled(true);
    auto [schema, scalar_id, vector_id] = MakeLazyIndexSchema();
    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = AsChunkedSealed(segment);
    LoadDiff diff;
    diff.indexes_to_load[scalar_id].push_back(
        MakeUploadedLazyScalarIndexInfo(schema, scalar_id, {10, 20, 30}, 71));
    sealed->TestApplyLoadDiff(diff);
    auto read_snapshot = sealed->CaptureReadSnapshot();
    auto old_runtime = sealed->TestGetPublishedStateSnapshot()->runtime;
    auto frozen_copy = sealed->TestFreezeRuntimeResourceStateCopy(*old_runtime);

    LoadDiff replacement;
    replacement.indexes_to_replace[scalar_id].push_back(
        MakeUploadedLazyScalarIndexInfo(schema, scalar_id, {40, 50, 60}, 72));
    sealed->TestApplyLoadDiff(replacement);
    auto new_runtime = sealed->TestGetPublishedStateSnapshot()->runtime;
    int64_t offset = 0;
    auto old_value = BulkSubscriptWithSnapshot(sealed,
                                               read_snapshot,
                                               nullptr,
                                               scalar_id,
                                               (*schema)[scalar_id],
                                               &offset,
                                               1);
    EXPECT_EQ(old_value->scalars().long_data().data(0), 10);
    auto old_slot = old_runtime->scalar_indexings.at(scalar_id).Peek();
    ASSERT_NE(old_slot, nullptr);
    EXPECT_EQ(old_slot, frozen_copy->scalar_indexings.at(scalar_id).Peek());
    EXPECT_EQ(new_runtime->scalar_indexings.at(scalar_id).Peek(), nullptr);

    auto new_value = sealed->bulk_subscript(nullptr, scalar_id, &offset, 1);
    EXPECT_EQ(new_value->scalars().long_data().data(0), 40);
    auto new_slot = new_runtime->scalar_indexings.at(scalar_id).Peek();
    ASSERT_NE(new_slot, nullptr);
    EXPECT_NE(old_slot, new_slot);

    sealed->ClearData();
    EXPECT_FALSE(sealed->HasIndex(scalar_id));
    EXPECT_EQ(old_runtime->scalar_indexings.at(scalar_id).Get(nullptr),
              old_slot);
    EXPECT_EQ(new_runtime->scalar_indexings.at(scalar_id).Get(nullptr),
              new_slot);
}
