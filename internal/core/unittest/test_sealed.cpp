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

#include "index/test_utils/IndexCacheTestUtils.h"

#include <fmt/core.h>
#include "test_utils/skip_metrics_test_utils.h"
#include <folly/CancellationToken.h>
#include <folly/FBVector.h>
#include <folly/ScopeGuard.h>
#include <folly/coro/BlockingWait.h>
#include <folly/futures/Future.h>
#include <folly/system/ThreadName.h>
#include <nlohmann/json.hpp>
#include <stdlib.h>
#include <time.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <functional>
#include <future>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "NamedType/named_type_impl.hpp"
#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/LoadAdmissionController.h"
#include "cachinglayer/Metrics.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldData.h"
#include "common/FieldDataInterface.h"
#include "common/GeometryCache.h"
#include "common/IndexMeta.h"
#include "common/LoadInfo.h"
#include "common/PrometheusClient.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/Utils.h"
#include "common/Span.h"
#include "common/Types.h"
#include "common/VectorArray.h"
#include "common/VectorTrait.h"
#include "common/protobuf_utils.h"
#include "exec/expression/function/FunctionFactory.h"
#include "gtest/gtest.h"
#include "index/Families.h"
#include "index/IndexTypeAdapter.h"
#include "index/LoadResource.h"
#include "index/contracts/Registry.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "index/contracts/query/ITextMatchReader.h"
#include "index/contracts/query/IVectorReader.h"
#include "indexbuilder/BuildSession.h"
#include "indexbuilder/test_utils/SourceBuildTestUtils.h"
#include "index/Meta.h"
#include "index/SkipIndex.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/config.h"
#include "knowhere/dataset.h"
#include "knowhere/index/index_factory.h"
#include "knowhere/sparse_utils.h"
#include "knowhere/version.h"
#include "milvus-storage/common/extend_status.h"
#include "mmap/ChunkedColumnGroup.h"
#include "pb/common.pb.h"
#include "pb/schema.pb.h"
#include "query/Plan.h"
#include "query/PlanImpl.h"
#include "query/Utils.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegmentLoadInfo.h"
#include "segcore/SegmentResourceEstimator.h"
#include "segcore/SegmentSealed.h"
#include "segcore/Types.h"
#include "segcore/Utils.h"
#include "segcore/default_fs.h"
#include "segcore/reduce/Reduce.h"
#include "segcore/storagev1translator/ChunkTranslator.h"
#include "segcore/storagev1translator/DefaultValueChunkTranslator.h"
#include "segcore/storagev2translator/GroupChunkTranslator.h"
#include "storage/LoadConfig.h"
#include "segcore/storagev2translator/SystemIndexTranslator.h"
#include "storage/FileManager.h"
#include "storage/InsertData.h"
#include "storage/PayloadReader.h"
#include "storage/ThreadPools.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "storage/test_utils/TextPublicationTestUtils.h"
#include "segcore/load_index_c.h"
#include "test_utils/Constants.h"
#include "test_utils/DataGen.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/indexbuilder_test_utils.h"
#include "test_utils/index_test_utils.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::query;
using namespace milvus::segcore;

using milvus::segcore::LoadIndexInfo;

namespace {

class LazyIndexSourceFixture final
    : public indexbuilder::test::SourceBuildTest {
 public:
    using indexbuilder::test::SourceBuildTest::Publish;
    using indexbuilder::test::SourceBuildTest::WriteInsert;

    void
    Initialize() {
        SetUp();
    }

    indexbuilder::PreparedBuild
    Prepare(int64_t build_id,
            DataType field_type,
            DataType element_type,
            bool nullable,
            const std::string& index_type,
            int64_t row_count,
            int64_t dim,
            const Config& params = Config::object()) const {
        auto prepared =
            indexbuilder::test::SourceBuildTest::Prepare(field_type,
                                                         element_type,
                                                         nullable,
                                                         index_type,
                                                         row_count,
                                                         dim,
                                                         params);
        // Publish into the same namespace that sealed loading resolves from
        // LoadIndexInfo, while retaining private source and staging files.
        auto& context = prepared.file_manager_context;
        context.indexMeta.build_id = build_id;
        context.chunkManagerPtr =
            storage::RemoteChunkManagerSingleton::GetInstance()
                .GetRemoteChunkManager();
        context.fs = GetDefaultArrowFileSystem();
        return prepared;
    }

 private:
    void
    TestBody() override {
    }
};

class LazyIndexSlotConfigGuard {
 public:
    explicit LazyIndexSlotConfigGuard(bool enabled)
        : previous_(
              SegcoreConfig::default_config().get_lazy_index_slot_enabled()) {
        SegcoreConfig::default_config().set_lazy_index_slot_enabled(enabled);
    }

    ~LazyIndexSlotConfigGuard() {
        SegcoreConfig::default_config().set_lazy_index_slot_enabled(previous_);
    }

 private:
    bool previous_;
};

std::pair<SchemaPtr, FieldId>
MakeLazyScalarSchema() {
    auto schema = std::make_shared<Schema>();
    auto scalar = schema->AddDebugField("value", DataType::INT64);
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    return {schema, scalar};
}

std::pair<SchemaPtr, FieldId>
MakeLazyVectorSchema(int64_t dim) {
    auto schema = std::make_shared<Schema>();
    auto vector = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    return {schema, vector};
}

LoadIndexInfo
MakeLazyLoadInfo(const SchemaPtr& schema,
                 FieldId field_id,
                 int64_t build_id,
                 const std::string& index_type,
                 const storage::ArtifactStats& stats,
                 int64_t row_count,
                 int64_t dim = 1,
                 MetricType metric_type = knowhere::metric::L2) {
    LoadIndexInfo info{};
    info.collection_id = 1;
    info.partition_id = 2;
    info.segment_id = 3;
    info.field_id = field_id.get();
    info.field_type = schema->operator[](field_id).get_data_type();
    info.element_type = schema->operator[](field_id).get_element_type();
    info.enable_mmap = false;
    info.index_id = build_id;
    info.index_build_id = build_id;
    info.index_version = 1;
    info.index_params[index::INDEX_TYPE] = index_type;
    info.index_params[milvus::LOAD_PRIORITY] = "HIGH";
    if (IsVectorDataType(info.field_type)) {
        info.index_params[knowhere::meta::METRIC_TYPE] = metric_type;
    } else {
        info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] = "3";
    }
    for (const auto& file : stats.Files()) {
        info.index_files.push_back(file.file_name);
    }
    info.index_engine_version = static_cast<IndexVersion>(
        knowhere::Version::GetCurrentVersion().VersionNumber());
    info.schema = schema->operator[](field_id).ToProto();
    info.index_size = stats.MemSize();
    info.num_rows = row_count;
    info.dim = dim;
    info.warmup_policy = "disable";
    info.use_lazy_slot = CanLazyCreateSealedIndexSlot(info);
    return info;
}

IndexKey
OnlyIndexKey(const SegmentInterface& segment, FieldId field_id) {
    const auto registrations = segment.IndexRegistrations(field_id);
    EXPECT_EQ(registrations.size(), 1);
    return registrations.at(0).key;
}

// Source-backed consumer fixtures publish a finished artifact before opening a
// reader. The loader never borrows the BuildSession or its materialized input.
BuiltTestIndex
BuildSourceBackedVectorIndex(Config params,
                             storage::FileManagerContext context,
                             int64_t row_count,
                             const Config& load_params = Config::object(),
                             milvus::OpContext* load_context = nullptr) {
    const auto& schema = context.fieldDataMeta.field_schema;
    const auto field_type = static_cast<DataType>(schema.data_type());
    const auto element_type = static_cast<DataType>(schema.element_type());
    auto files = params.at(INSERT_FILES_KEY).get<std::vector<std::string>>();
    params.erase(INSERT_FILES_KEY);
    context.indexMeta.dim = params.at(DIM_KEY).get<int64_t>();
    params["nullable"] = schema.nullable();
    params["num_rows"] = row_count;
    auto adapted = index::AdaptIndexType(
        {params.at(index::INDEX_TYPE).get<std::string>(),
         field_type,
         element_type,
         knowhere::Version::GetCurrentVersion().VersionNumber(),
         params});

    indexbuilder::BuildRequest request;
    request.family = adapted.family;
    request.params = adapted.params;
    request.value_type = adapted.value_type;
    request.field_id = FieldId(context.fieldDataMeta.field_id);
    request.source = indexbuilder::V1BinlogBuildSource{std::move(files)};
    request.expected_rows = row_count;
    request.staging_parent = TestLocalPath;

    storage::ArtifactStats stats;
    {
        indexbuilder::BuildSession session(request, context);
        session.BuildFromSource();
        stats = session.Publish();
    }
    std::vector<std::string> paths;
    paths.reserve(stats.Files().size());
    for (const auto& file : stats.Files()) {
        paths.push_back(file.file_name);
    }
    storage::LoadOptions options;
    options.params = adapted.params;
    options.params.merge_patch(load_params);
    options.op_ctx = load_context;
    context.set_for_loading_index(true);
    return index::LoaderRegistry::Instance()
        .Lookup(adapted.family)
        .Load({index::IndexFiles{
                   std::move(context),
                   std::move(paths),
                   index::LegacyIndexStorageConfig{
                       adapted.family == index::families::kVectorDisk
                           ? storage::V1SourceLayout::DiskFiles
                           : storage::V1SourceLayout::MemoryEntries}},
               std::move(options),
               milvus::index::test::TestIndexCacheConfig()});
}

std::vector<IndexCapabilityEntry>
TestIndexEntries(const IndexInventory& inventory,
                 FieldId field,
                 std::string_view family = {}) {
    std::vector<IndexCapabilityEntry> entries;
    const auto capability = inventory.ResolveCapability(nullptr, field);
    for (const auto& entry : capability.entries()) {
        if (family.empty() || entry.family == family) {
            entries.push_back(entry);
        }
    }
    return entries;
}

index::IndexPtr
TestIndexOwner(const IndexInventory& inventory,
               FieldId field,
               std::string_view family = {},
               std::string_view path = {}) {
    const auto capability = inventory.ResolveCapability(nullptr, field);
    for (const auto& entry : capability.entries()) {
        if ((family.empty() || entry.family == family) &&
            (path.empty() || entry.json_path == path)) {
            // Drop from a copied inventory exposes the retained Index
            // without creating a reader or changing the tested snapshot.
            auto copy = inventory;
            return copy.Drop(entry.key)->Peek();
        }
    }
    return nullptr;
}

index::IIndexReaderBasePtr
CreateTestTextReader(const SegmentInterface& segment, FieldId field) {
    const auto capability = segment.ResolveIndexCapability(nullptr, field);
    for (const auto& entry : capability.entries()) {
        if (entry.family == index::families::kText) {
            return segment.CreateIndexReader(nullptr, entry.key);
        }
    }
    return {};
}

bool
GetFieldBit(const BitsetType& bitset, FieldId field_id) {
    auto pos = field_id.get() - START_USER_FIELDID;
    AssertInfo(pos >= 0, "invalid field id");
    return bitset[pos];
}

constexpr int64_t kWarmupPkFieldId = START_USER_FIELDID;
constexpr int64_t kWarmupVectorFieldId = START_USER_FIELDID + 1;

auto
SetLoadAsyncReadForTest(bool enabled) {
    auto previous = milvus::storage::LoadAsyncReadEnabled();
    milvus::storage::SetLoadAsyncReadEnabled(enabled);
    return folly::makeGuard(
        [previous] { milvus::storage::SetLoadAsyncReadEnabled(previous); });
}

class LazyColumnGroupConfigGuard {
 public:
    explicit LazyColumnGroupConfigGuard(bool enabled)
        : previous_(
              SegcoreConfig::default_config().get_lazy_column_group_enabled()) {
        SegcoreConfig::default_config().set_lazy_column_group_enabled(enabled);
    }

    ~LazyColumnGroupConfigGuard() {
        SegcoreConfig::default_config().set_lazy_column_group_enabled(
            previous_);
    }

 private:
    bool previous_;
};

void
AddWarmupProperty(milvus::proto::schema::CollectionSchema& schema_proto,
                  const std::string& key,
                  const std::string& value) {
    auto* prop = schema_proto.add_properties();
    prop->set_key(key);
    prop->set_value(value);
}

SchemaPtr
CreateWarmupPolicySchema(bool include_vector, bool nullable_vector = false) {
    milvus::proto::schema::CollectionSchema schema_proto;
    auto* pk_field = schema_proto.add_fields();
    pk_field->set_fieldid(kWarmupPkFieldId);
    pk_field->set_name("pk");
    pk_field->set_data_type(milvus::proto::schema::DataType::Int64);
    pk_field->set_is_primary_key(true);

    if (include_vector) {
        auto* vector_field = schema_proto.add_fields();
        vector_field->set_fieldid(kWarmupVectorFieldId);
        vector_field->set_name("vec");
        vector_field->set_nullable(nullable_vector);
        vector_field->set_data_type(
            milvus::proto::schema::DataType::FloatVector);
        auto* dim = vector_field->add_type_params();
        dim->set_key("dim");
        dim->set_value("4");
    }

    AddWarmupProperty(schema_proto, "warmup.vectorField", "sync");
    AddWarmupProperty(schema_proto, "warmup.vectorIndex", "disable");
    auto schema = Schema::ParseFrom(schema_proto);
    schema->set_schema_version(include_vector ? 200 : 100);
    return schema;
}

std::shared_ptr<milvus_storage::api::ColumnGroups>
MakeWarmupTestColumnGroups() {
    auto column_groups = std::make_shared<milvus_storage::api::ColumnGroups>();
    auto column_group = std::make_shared<milvus_storage::api::ColumnGroup>();
    column_group->columns.emplace_back(std::to_string(kWarmupVectorFieldId));
    column_groups->emplace_back(std::move(column_group));
    return column_groups;
}

class WarmupTestChunkReader : public milvus_storage::api::ChunkReader {
 public:
    WarmupTestChunkReader(size_t column_count,
                          std::shared_ptr<std::atomic<int>> estimate_calls,
                          std::thread::id* chunk_rows_thread = nullptr,
                          std::string* chunk_rows_thread_name = nullptr)
        : column_count_(column_count),
          estimate_calls_(std::move(estimate_calls)),
          chunk_rows_thread_(chunk_rows_thread),
          chunk_rows_thread_name_(chunk_rows_thread_name) {
    }

    size_t
    total_number_of_chunks() const override {
        return 1;
    }

    arrow::Result<std::vector<int64_t>>
    get_chunk_indices(const std::vector<int64_t>& row_indices) override {
        return std::vector<int64_t>(row_indices.size(), 0);
    }

    arrow::Result<std::shared_ptr<arrow::RecordBatch>>
    get_chunk(int64_t) override {
        return arrow::Status::NotImplemented("warmup test chunk reader");
    }

    arrow::Result<std::vector<std::shared_ptr<arrow::RecordBatch>>>
    get_chunks(const std::vector<int64_t>&, size_t) override {
        return arrow::Status::NotImplemented("warmup test chunk reader");
    }

    arrow::Result<std::vector<uint64_t>>
    get_chunk_estimated_size() override {
        return std::vector<uint64_t>{1};
    }

    arrow::Result<std::vector<std::vector<uint64_t>>>
    get_chunk_column_estimated_size() override {
        estimate_calls_->fetch_add(1, std::memory_order_relaxed);
        std::vector<std::vector<uint64_t>> sizes;
        for (size_t i = 0; i < column_count_; ++i) {
            sizes.push_back({i + 1});
        }
        return sizes;
    }

    arrow::Result<std::vector<uint64_t>>
    get_chunk_rows() override {
        if (chunk_rows_thread_ != nullptr) {
            *chunk_rows_thread_ = std::this_thread::get_id();
        }
        if (chunk_rows_thread_name_ != nullptr) {
            *chunk_rows_thread_name_ =
                folly::getCurrentThreadName().value_or("");
        }
        return std::vector<uint64_t>{1};
    }

 private:
    size_t column_count_;
    std::shared_ptr<std::atomic<int>> estimate_calls_;
    std::thread::id* chunk_rows_thread_;
    std::string* chunk_rows_thread_name_;
};

class WarmupTestReader : public milvus_storage::api::Reader {
 public:
    explicit WarmupTestReader(
        std::shared_ptr<milvus_storage::api::ColumnGroups> column_groups,
        bool allow_sync_open = true,
        arrow::Status async_open_status = arrow::Status::OK(),
        std::thread::id* chunk_rows_thread = nullptr,
        std::string* chunk_rows_thread_name = nullptr,
        std::shared_ptr<std::atomic<int>> chunk_reader_calls =
            std::make_shared<std::atomic<int>>(0),
        std::shared_ptr<std::atomic<int>> estimate_calls =
            std::make_shared<std::atomic<int>>(0))
        : column_groups_(std::move(column_groups)),
          allow_sync_open_(allow_sync_open),
          async_open_status_(std::move(async_open_status)),
          chunk_rows_thread_(chunk_rows_thread),
          chunk_rows_thread_name_(chunk_rows_thread_name),
          chunk_reader_calls_(std::move(chunk_reader_calls)),
          estimate_calls_(std::move(estimate_calls)) {
    }

    int
    EstimateCalls() const {
        return estimate_calls_->load(std::memory_order_relaxed);
    }

    std::shared_ptr<milvus_storage::api::ColumnGroups>
    get_column_groups() const override {
        return column_groups_;
    }

    arrow::Result<std::shared_ptr<arrow::RecordBatchReader>>
    get_record_batch_reader(const std::string&) const override {
        return arrow::Status::NotImplemented("warmup test reader");
    }

    arrow::Result<std::unique_ptr<milvus_storage::api::ChunkReader>>
    get_chunk_reader(
        int64_t index,
        const std::shared_ptr<std::vector<std::string>>&) const override {
        chunk_reader_calls_->fetch_add(1, std::memory_order_relaxed);
        if (!allow_sync_open_) {
            return arrow::Status::Invalid(
                "synchronous chunk reader open must not be used");
        }
        return MakeChunkReader(index);
    }

    folly::SemiFuture<
        arrow::Result<std::unique_ptr<milvus_storage::api::ChunkReader>>>
    get_chunk_reader_async(
        int64_t index,
        const std::shared_ptr<std::vector<std::string>>&,
        folly::CancellationToken /*cancellation*/) const override {
        chunk_reader_calls_->fetch_add(1, std::memory_order_relaxed);
        if (!async_open_status_.ok()) {
            return folly::makeSemiFuture(
                arrow::Result<
                    std::unique_ptr<milvus_storage::api::ChunkReader>>(
                    async_open_status_));
        }
        return folly::makeSemiFuture(
            arrow::Result<std::unique_ptr<milvus_storage::api::ChunkReader>>(
                MakeChunkReader(index)));
    }

    arrow::Result<std::shared_ptr<arrow::Table>>
    take(const std::vector<int64_t>&,
         size_t,
         const std::shared_ptr<std::vector<std::string>>&) override {
        return arrow::Status::NotImplemented("warmup test reader");
    }

    void
    set_keyretriever(
        const std::function<std::string(const std::string&)>&) override {
    }

 private:
    std::unique_ptr<milvus_storage::api::ChunkReader>
    MakeChunkReader(int64_t index) const {
        return std::make_unique<WarmupTestChunkReader>(
            column_groups_->at(index)->columns.size(),
            estimate_calls_,
            chunk_rows_thread_,
            chunk_rows_thread_name_);
    }

    std::shared_ptr<milvus_storage::api::ColumnGroups> column_groups_;
    bool allow_sync_open_;
    arrow::Status async_open_status_;
    std::thread::id* chunk_rows_thread_;
    std::string* chunk_rows_thread_name_;
    std::shared_ptr<std::atomic<int>> chunk_reader_calls_;
    std::shared_ptr<std::atomic<int>> estimate_calls_;
};

// Require concurrent MIDDLE opens for the first projection of each group.
class RendezvousTestReader : public WarmupTestReader {
 public:
    RendezvousTestReader(
        std::shared_ptr<milvus_storage::api::ColumnGroups> column_groups,
        int parties)
        : WarmupTestReader(std::move(column_groups)), parties_(parties) {
    }

    arrow::Result<std::unique_ptr<milvus_storage::api::ChunkReader>>
    get_chunk_reader(int64_t index,
                     const std::shared_ptr<std::vector<std::string>>& columns)
        const override {
        if (!folly::getCurrentThreadName().value_or("").starts_with(
                "MIDD_SEGC_POOL")) {
            return arrow::Status::Invalid("expected a MIDDLE worker");
        }
        {
            std::unique_lock lock(mutex_);
            opens.push_back(index);
            cv_.notify_all();
            if (!cv_.wait_for(lock, std::chrono::seconds(10), [&] {
                    return opens.size() >= parties_;
                })) {
                return arrow::Status::Invalid(
                    "chunk reader opens did not run concurrently");
            }
        }
        return WarmupTestReader::get_chunk_reader(index, columns);
    }

    mutable std::vector<int64_t> opens;

 private:
    const size_t parties_;
    mutable std::mutex mutex_;
    mutable std::condition_variable cv_;
};

// Each async open stays pending until the test completes it. Completion ignores
// cancellation, like an already issued blocking read that must be drained.
class ControlledAsyncTestReader : public WarmupTestReader {
 public:
    using OpenResult =
        arrow::Result<std::unique_ptr<milvus_storage::api::ChunkReader>>;
    explicit ControlledAsyncTestReader(
        std::shared_ptr<milvus_storage::api::ColumnGroups> groups)
        : WarmupTestReader(std::move(groups)) {
    }

    folly::SemiFuture<OpenResult>
    get_chunk_reader_async(int64_t index,
                           const std::shared_ptr<std::vector<std::string>>&,
                           folly::CancellationToken) const override {
        std::lock_guard lock(mutex_);
        opens_.push_back(index);
        if (released_) {
            // No estimates should run between the two async open batches.
            EXPECT_EQ(EstimateCalls(), 0);
            return folly::makeSemiFuture<OpenResult>(
                WarmupTestReader::get_chunk_reader(index, nullptr));
        }
        folly::Promise<OpenResult> promise;
        auto future = promise.getSemiFuture();
        pending_.emplace(index, std::move(promise));
        cv_.notify_all();
        return future;
    }

    bool
    WaitForOpens(size_t count) {
        std::unique_lock lock(mutex_);
        return cv_.wait_for(lock, std::chrono::seconds(10), [&] {
            return opens_.size() >= count;
        });
    }

    std::vector<int64_t>
    Opens() const {
        std::lock_guard lock(mutex_);
        return opens_;
    }

    void
    Fail(int64_t index) {
        folly::Promise<OpenResult> promise;
        {
            std::lock_guard lock(mutex_);
            promise = std::move(pending_.at(index));
            pending_.erase(index);
        }
        promise.setValue(arrow::Status::Invalid("injected reader failure"));
    }

    void
    Release() {
        std::map<int64_t, folly::Promise<OpenResult>> pending;
        {
            std::lock_guard lock(mutex_);
            released_ = true;
            pending.swap(pending_);
        }
        for (auto& [index, promise] : pending) {
            promise.setValue(
                WarmupTestReader::get_chunk_reader(index, nullptr));
        }
    }

 private:
    mutable std::mutex mutex_;
    mutable std::condition_variable cv_;
    mutable std::vector<int64_t> opens_;
    mutable std::map<int64_t, folly::Promise<OpenResult>> pending_;
    mutable bool released_{false};
};

class CancellationObservingIndex final : public index::IIndex {
 public:
    explicit CancellationObservingIndex(index::IndexPtr owner)
        : owner_(std::move(owner)) {
    }
    index::IndexMetadata
    Metadata() const override {
        return owner_->Metadata();
    }
    index::IIndexReaderBasePtr
    CreateReader(OpContext* ctx) const override {
        return owner_->CreateReader(ctx);
    }
    void
    CancelWarmup() const override {
        cancellation_.requestCancellation();
        owner_->CancelWarmup();
    }
    folly::CancellationToken
    WarmupToken() const {
        return cancellation_.getToken();
    }

 private:
    index::IndexPtr owner_;
    mutable folly::CancellationSource cancellation_;
};

std::vector<index::IndexPtr>
ResolvedIndexes(const IndexInventory& inventory) {
    std::vector<index::IndexPtr> indexes;
    for (const auto& entry : inventory.SnapshotEntries()) {
        if (auto owner = entry->Peek())
            indexes.push_back(std::move(owner));
    }
    return indexes;
}

}  // namespace

TEST(SealedLazyIndexSlot, EligibilityRequiresDisabledWarmup) {
    LoadIndexInfo info{};
    info.field_id = START_USER_FIELDID + 1;
    info.field_type = DataType::INT64;
    info.warmup_policy = "disable";
    info.index_params[index::INDEX_TYPE] = index::ASCENDING_SORT;

    {
        LazyIndexSlotConfigGuard disabled(false);
        EXPECT_FALSE(CanLazyCreateSealedIndexSlot(info));
    }

    LazyIndexSlotConfigGuard enabled(true);
    EXPECT_TRUE(CanLazyCreateSealedIndexSlot(info));

    for (const auto* warmup : {"sync", "async"}) {
        info.warmup_policy = warmup;
        EXPECT_FALSE(CanLazyCreateSealedIndexSlot(info)) << warmup;
    }
    info.warmup_policy = "disable";

    info.index_params[index::INDEX_TYPE] = index::INVERTED_INDEX_TYPE;
    EXPECT_TRUE(CanLazyCreateSealedIndexSlot(info));
    info.index_params[index::INDEX_TYPE] = index::BITMAP_INDEX_TYPE;
    EXPECT_TRUE(CanLazyCreateSealedIndexSlot(info));
    info.index_params[index::INDEX_TYPE] = index::HYBRID_INDEX_TYPE;
    EXPECT_TRUE(CanLazyCreateSealedIndexSlot(info));

    info.field_type = DataType::JSON;
    info.index_params[index::INDEX_TYPE] = index::INVERTED_INDEX_TYPE;
    info.index_params[JSON_PATH] = "/value";
    for (const auto* cast : {"BOOL",
                             "DOUBLE",
                             "VARCHAR",
                             "ARRAY_BOOL",
                             "ARRAY_DOUBLE",
                             "ARRAY_VARCHAR"}) {
        info.index_params[JSON_CAST_TYPE] = cast;
        EXPECT_TRUE(CanLazyCreateSealedIndexSlot(info)) << cast;
    }

    info.field_type = DataType::VECTOR_FLOAT;
    info.index_params[index::INDEX_TYPE] = knowhere::IndexEnum::INDEX_HNSW;
    EXPECT_TRUE(CanLazyCreateSealedIndexSlot(info));
    info.field_type = DataType::VECTOR_SPARSE_U32_F32;
    info.index_params[index::INDEX_TYPE] =
        knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX;
    EXPECT_TRUE(CanLazyCreateSealedIndexSlot(info));
    info.field_type = DataType::VECTOR_FLOAT;
    info.index_params[index::INDEX_TYPE] =
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT;
    EXPECT_TRUE(CanLazyCreateSealedIndexSlot(info));
}

TEST(SealedLazyIndexSlot, JsonCastJsonHasNoPhysicalIndex) {
    for (const auto* index_type :
         {index::INVERTED_INDEX_TYPE, index::NGRAM_INDEX_TYPE}) {
        LoadIndexInfo info{};
        info.field_id = START_USER_FIELDID + 1;
        info.field_type = DataType::JSON;
        info.index_params = {
            {index::INDEX_TYPE, index_type},
            {JSON_PATH, ""},
            {JSON_CAST_TYPE, "JSON"},
            {LOAD_PRIORITY, "HIGH"},
            {index::MIN_GRAM, "2"},
            {index::MAX_GRAM, "3"},
        };
        try {
            PrepareLazySealedIndexSlot(info);
            FAIL() << "JSON cast JSON must not create a physical index slot";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::Unsupported);
        }
        EXPECT_EQ(info.index, nullptr);
        EXPECT_FALSE(info.lazy_index_factory);
    }
}

TEST(SealedLazyIndexSlot,
     JsonRegistrationUsesRuntimeKindWithoutOpeningArtifact) {
    LazyIndexSlotConfigGuard enabled(true);
    auto schema = std::make_shared<Schema>();
    auto json = schema->AddDebugField("payload", DataType::JSON);
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);

    struct Case {
        std::string index_type;
        std::string persisted_cast;
        IndexKind kind;
        std::string runtime_cast;
    };
    const std::array<Case, 8> cases{{
        {index::NGRAM_INDEX_TYPE, "VARCHAR", IndexKind::Ngram, "VARCHAR"},
        {index::NGRAM_INDEX_TYPE, "ARRAY_VARCHAR", IndexKind::Ngram, "VARCHAR"},
        {index::NGRAM_INDEX_TYPE, "BOOL", IndexKind::Scalar, "BOOL"},
        {index::NGRAM_INDEX_TYPE, "DOUBLE", IndexKind::Scalar, "DOUBLE"},
        {index::INVERTED_INDEX_TYPE, "DOUBLE", IndexKind::Scalar, "DOUBLE"},
        {index::BITMAP_INDEX_TYPE, "BOOL", IndexKind::Scalar, "BOOL"},
        {index::ASCENDING_SORT, "DOUBLE", IndexKind::Scalar, "DOUBLE"},
        {index::HYBRID_INDEX_TYPE,
         "ARRAY_VARCHAR",
         IndexKind::Scalar,
         "ARRAY_VARCHAR"},
    }};
    for (const auto& test : cases) {
        SCOPED_TRACE(test.index_type + "/" + test.persisted_cast);
        auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);

        LoadIndexInfo info{};
        info.field_id = json.get();
        info.field_type = DataType::JSON;
        info.index_id = 7010;
        info.schema = schema->operator[](json).ToProto();
        info.num_rows = 3;
        info.warmup_policy = "disable";
        info.index_params = {
            {index::INDEX_TYPE, test.index_type},
            {JSON_PATH, "/value"},
            {JSON_CAST_TYPE, test.persisted_cast},
            {LOAD_PRIORITY, "HIGH"},
            {index::MIN_GRAM, "2"},
            {index::MAX_GRAM, "3"},
        };
        // No artifact is supplied: load and registration must remain cold.
        ASSERT_TRUE(CanLazyCreateSealedIndexSlot(info));
        ASSERT_NO_THROW(PrepareLazySealedIndexSlot(info));
        ASSERT_NO_THROW(sealed->LoadIndex(info));
        EXPECT_TRUE(info.index_family.empty());
        EXPECT_EQ(info.index_value_type, DataType::NONE);
        EXPECT_EQ(info.index, nullptr);

        const auto registrations = sealed->IndexRegistrations(json);
        ASSERT_EQ(registrations.size(), 1);
        const auto& registration = registrations.front();
        EXPECT_EQ(
            registration.key,
            (IndexKey{json, IndexIdentity::PreBuiltIndex(info.index_id)}));
        EXPECT_EQ(registration.kind, test.kind);
        EXPECT_EQ(registration.json_path, "/value");
        EXPECT_EQ(registration.json_cast_type.ToString(), test.runtime_cast);

        const auto snapshot = sealed->TestGetPublishedStateSnapshot();
        ASSERT_NE(snapshot, nullptr);
        EXPECT_TRUE(ResolvedIndexes(snapshot->runtime->indexes).empty());
        EXPECT_EQ(GetFieldBit(snapshot->index_ready_bitset, json),
                  test.kind == IndexKind::Ngram);
    }
}

TEST(SealedLazyIndexSlot, CleanLoadedIndexClearsLazyFactory) {
    auto [schema, scalar] = MakeLazyScalarSchema();
    LoadIndexInfo info{};
    info.field_id = scalar.get();
    info.field_type = DataType::INT64;
    info.index_params[index::INDEX_TYPE] = index::ASCENDING_SORT;
    info.index_params[milvus::LOAD_PRIORITY] = "HIGH";
    info.schema = schema->operator[](scalar).ToProto();
    info.warmup_policy = "disable";

    PrepareLazySealedIndexSlot(info);
    ASSERT_TRUE(info.lazy_index_factory);
    const auto status = CleanLoadedIndex(static_cast<CLoadIndexInfo>(&info));
    ASSERT_EQ(status.error_code, milvus::Success);
    EXPECT_EQ(info.index, nullptr);
    EXPECT_FALSE(info.lazy_index_factory);
}

TEST(SealedLazyIndexSlot, SortedPrimaryKeyRegistersColdLazyIndex) {
    LazyIndexSlotConfigGuard enabled(true);
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);

    LazyIndexSourceFixture fixture;
    fixture.Initialize();
    const std::vector<int64_t> values{1, 2, 3};
    auto prepared = fixture.Prepare(7003,
                                    DataType::INT64,
                                    DataType::NONE,
                                    false,
                                    index::ASCENDING_SORT,
                                    values.size(),
                                    1);
    auto data = storage::CreateFieldData(
        DataType::INT64, DataType::NONE, false, 1, values.size());
    data->FillFieldData(values.data(), values.size());
    fixture.WriteInsert(prepared, data);
    const auto user_stats = fixture.Publish(prepared);

    const auto dataset = DataGen(schema, values.size());
    // Match SourceBuildTest::Prepare (collection=1, partition=2, segment=3,
    // index_version=1) so eager loading of the published system PK lookup
    // artifact resolves to the same remote path.
    const auto raw =
        PrepareInsertBinlog(1,
                            2,
                            3,
                            dataset,
                            storage::RemoteChunkManagerSingleton::GetInstance()
                                .GetRemoteChunkManager());

    auto make_target = [&](const std::string& warmup,
                           bool include_system_pk_index) {
        proto::segcore::SegmentLoadInfo target;
        target.set_collectionid(1);
        target.set_partitionid(2);
        target.set_segmentid(3);
        target.set_num_of_rows(values.size());
        target.set_storageversion(1);
        for (const auto& [field_id, field_info] : raw.field_infos) {
            if (field_id < START_USER_FIELDID) {
                continue;
            }
            auto* binlog = target.add_binlog_paths();
            binlog->set_fieldid(field_id);
            for (size_t i = 0; i < field_info.insert_files.size(); ++i) {
                auto* file = binlog->add_binlogs();
                file->set_log_path(field_info.insert_files[i]);
                file->set_entries_num(field_info.entries_nums[i]);
                file->set_memory_size(field_info.memory_sizes[i]);
            }
        }
        auto add_idx = [&](int64_t index_id,
                           const storage::ArtifactStats& stats,
                           bool is_system_pk_lookup) {
            auto* idx = target.add_index_infos();
            idx->set_fieldid(pk.get());
            idx->set_indexid(index_id);
            idx->set_buildid(index_id);
            idx->set_index_version(1);
            idx->set_num_rows(values.size());
            idx->set_index_size(stats.MemSize());
            idx->set_current_index_version(
                knowhere::Version::GetCurrentVersion().VersionNumber());
            idx->set_current_scalar_index_version(3);
            for (const auto& f : stats.Files()) {
                idx->add_index_file_paths(f.file_name);
            }
            auto* p = idx->add_index_params();
            p->set_key(index::INDEX_TYPE);
            p->set_value(index::ASCENDING_SORT);
            p = idx->add_index_params();
            p->set_key(milvus::LOAD_PRIORITY);
            p->set_value("HIGH");
            if (!warmup.empty()) {
                p = idx->add_index_params();
                p->set_key("warmup");
                p->set_value(warmup);
            }
            if (is_system_pk_lookup) {
                p = idx->add_index_params();
                p->set_key(index::PK_INDEX_TYPE);
                p->set_value(index::PK_INDEX_TYPE_STL_SORT);
            }
        };
        add_idx(7003, user_stats, false);
        if (include_system_pk_index) {
            auto sys_prepared = fixture.Prepare(7004,
                                                DataType::INT64,
                                                DataType::NONE,
                                                false,
                                                index::ASCENDING_SORT,
                                                values.size(),
                                                1);
            fixture.WriteInsert(sys_prepared, data);
            add_idx(7004, fixture.Publish(sys_prepared), true);
        }
        return target;
    };

    // 1. Sorted INT64 PK: PrepareLoadPlan marks user PK index use_lazy_slot=true
    //    and ExecuteLoadPlan leaves it cold.
    {
        auto segment = CreateSealedSegment(
            schema, empty_index_meta, 3, SegcoreConfig::default_config(), true);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        sealed->SetLoadInfo(make_target("", false));
        OpContext ctx;
        auto plan = sealed->PrepareLoadPlan(&ctx);
        ASSERT_EQ(plan->diff.indexes_to_load.at(pk).size(), 1u);
        EXPECT_TRUE(plan->diff.indexes_to_load.at(pk).front().use_lazy_slot);
        ASSERT_TRUE(sealed->ExecuteLoadPlan(&ctx, *plan));
        EXPECT_TRUE(sealed->HasIndex(pk));
        EXPECT_EQ(sealed->IndexRegistrations(pk).size(), 1u);
        EXPECT_TRUE(
            ResolvedIndexes(
                sealed->TestGetPublishedStateSnapshot()->runtime->indexes)
                .empty());
    }

    // 2. Even with global lazy index slots disabled and warmup="sync", a sorted
    //    INT64 PK user scalar index still stays cold until explicitly needed.
    {
        LazyIndexSlotConfigGuard disabled(false);
        auto segment2 = CreateSealedSegment(
            schema, empty_index_meta, 3, SegcoreConfig::default_config(), true);
        auto* sealed2 = dynamic_cast<ChunkedSegmentSealedImpl*>(segment2.get());
        ASSERT_NE(sealed2, nullptr);
        sealed2->SetLoadInfo(make_target("sync", false));
        OpContext ctx;
        auto plan = sealed2->PrepareLoadPlan(&ctx);
        ASSERT_EQ(plan->diff.indexes_to_load.at(pk).size(), 1u);
        EXPECT_TRUE(plan->diff.indexes_to_load.at(pk).front().use_lazy_slot);
        ASSERT_TRUE(sealed2->ExecuteLoadPlan(&ctx, *plan));
        EXPECT_TRUE(sealed2->HasIndex(pk));
        EXPECT_EQ(sealed2->IndexRegistrations(pk).size(), 1u);
        EXPECT_TRUE(
            ResolvedIndexes(
                sealed2->TestGetPublishedStateSnapshot()->runtime->indexes)
                .empty());
    }

    // 3. Unsorted pk_indexed INT64 PK: system PK lookup index loads eagerly
    //    (use_lazy_slot=false) while the coexisting user scalar index stays cold.
    {
        LazyIndexSlotConfigGuard disabled(false);
        auto segment3 = CreateSealedSegment(schema,
                                            empty_index_meta,
                                            3,
                                            SegcoreConfig::default_config(),
                                            /*is_sorted_by_pk=*/false);
        auto* sealed3 = dynamic_cast<ChunkedSegmentSealedImpl*>(segment3.get());
        ASSERT_NE(sealed3, nullptr);
        sealed3->SetLoadInfo(make_target("sync", true));
        OpContext ctx;
        auto plan = sealed3->PrepareLoadPlan(&ctx);
        const auto& pk_actions = plan->diff.indexes_to_load.at(pk);
        ASSERT_EQ(pk_actions.size(), 2u);
        for (const auto& action : pk_actions) {
            if (action.index_id == 7003) {
                EXPECT_TRUE(action.use_lazy_slot);
            } else {
                EXPECT_EQ(action.index_id, 7004);
                EXPECT_FALSE(action.use_lazy_slot);
            }
        }
        ASSERT_TRUE(sealed3->ExecuteLoadPlan(&ctx, *plan));
        EXPECT_TRUE(sealed3->HasPkIndex());
        EXPECT_EQ(sealed3->IndexRegistrations(pk).size(), 2u);
        // Only the system PK lookup index is resolved eagerly; user index stays cold.
        EXPECT_EQ(
            ResolvedIndexes(
                sealed3->TestGetPublishedStateSnapshot()->runtime->indexes)
                .size(),
            1u);
    }
}

TEST(SealedLazyIndexSlot, ScalarArtifactStaysColdUntilPinAndRetriesCancel) {
    LazyIndexSlotConfigGuard enabled(true);
    auto [schema, scalar] = MakeLazyScalarSchema();
    LazyIndexSourceFixture fixture;
    fixture.Initialize();
    const std::vector<int64_t> values{11, 22, 33};
    auto prepared = fixture.Prepare(7001,
                                    DataType::INT64,
                                    DataType::NONE,
                                    false,
                                    index::ASCENDING_SORT,
                                    values.size(),
                                    1);
    auto data = storage::CreateFieldData(
        DataType::INT64, DataType::NONE, false, 1, values.size());
    data->FillFieldData(values.data(), values.size());
    fixture.WriteInsert(prepared, data);
    auto info = MakeLazyLoadInfo(schema,
                                 scalar,
                                 7001,
                                 index::ASCENDING_SORT,
                                 fixture.Publish(prepared),
                                 values.size());

    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes;
    indexes[scalar].push_back(std::move(info));
    // The prepared action keeps its policy across a config refresh.
    SegcoreConfig::default_config().set_lazy_index_slot_enabled(false);
    sealed->TestLoadBatchIndexes(indexes);
    indexes.clear();  // The factory owns its load metadata.

    auto snapshot = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(snapshot, nullptr);
    ASSERT_NE(snapshot->runtime, nullptr);
    EXPECT_TRUE(ResolvedIndexes(snapshot->runtime->indexes).empty());
    const auto key = OnlyIndexKey(*sealed, scalar);

    folly::CancellationSource cancelled_source;
    cancelled_source.requestCancellation();
    OpContext cancelled(cancelled_source.getToken());
    EXPECT_THROW(sealed->CreateIndexReader(&cancelled, key), std::exception);
    EXPECT_TRUE(ResolvedIndexes(snapshot->runtime->indexes).empty());

    // Existing entries keep their factory when the configuration changes.
    SegcoreConfig::default_config().set_lazy_index_slot_enabled(false);
    auto pin = sealed->CreateIndexReader(nullptr, key);
    ASSERT_TRUE(pin);
    const auto* reader =
        dynamic_cast<const index::IScalarValueReader<int64_t>*>(pin.get());
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(reader->Lookup(1), std::optional<int64_t>(22));
    ASSERT_EQ(ResolvedIndexes(snapshot->runtime->indexes).size(), 1);
}

TEST(SealedLoadBatch, DrainsSubmittedIndexesOnDispatchFailure) {
    std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes;
    indexes[FieldId(100)].resize(2);
    indexes[FieldId(101)].resize(2);
    // Only the first iterated field exists; the next field fails validation
    // after two index tasks have been submitted.
    auto schema = std::make_shared<Schema>();
    const auto first_field = indexes.begin()->first;
    schema->AddField(
        FieldName("pk"), first_field, DataType::INT64, false, std::nullopt);
    schema->set_primary_field_id(first_field);
    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    // Block all workers so the earlier tasks cannot complete before dispatch fails.
    auto& pool = ThreadPools::GetExecutor(ThreadPoolPriority::MIDDLE);
    std::promise<void> release;
    auto released = release.get_future().share();
    std::atomic<size_t> started{0};
    std::vector<folly::SemiFuture<folly::Unit>> blockers;
    const auto workers = pool.numThreads();
    blockers.reserve(workers);
    auto cleanup = folly::makeGuard([&] {
        release.set_value();
        storage::DrainFutures(blockers);
    });
    for (size_t i = 0; i < workers; ++i) {
        blockers.emplace_back(folly::via(&pool, [&] {
                                  ++started;
                                  released.wait();
                              }).semi());
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (started != workers && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(started, workers);
    folly::CancellationSource cancelled;
    cancelled.requestCancellation();
    OpContext ctx(cancelled.getToken());
    auto batch = std::async(std::launch::async, [&] {
        EXPECT_THROW(sealed->TestLoadBatchIndexes(indexes, &ctx),
                     std::exception);
    });
    // Release workers before the async future is destroyed, even if assertions fail.
    auto release_batch = folly::makeGuard([&] {
        release.set_value();
        cleanup.dismiss();
        storage::DrainFutures(blockers);
    });
    const auto queued_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (pool.getPendingTaskCount() < 2 &&
           batch.wait_for(std::chrono::milliseconds(0)) !=
               std::future_status::ready &&
           std::chrono::steady_clock::now() < queued_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(pool.getPendingTaskCount(), 2);
    EXPECT_EQ(batch.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    release.set_value();
    release_batch.dismiss();
    cleanup.dismiss();
    storage::DrainFutures(blockers);
    batch.get();
}

TEST(SealedLazyIndexSlot, DisabledFlagOrSyncWarmupCreatesSlotBeforePin) {
    auto [schema, scalar] = MakeLazyScalarSchema();
    LazyIndexSourceFixture fixture;
    fixture.Initialize();
    const std::vector<int64_t> values{11, 22, 33};
    auto prepared = fixture.Prepare(7007,
                                    DataType::INT64,
                                    DataType::NONE,
                                    false,
                                    index::ASCENDING_SORT,
                                    values.size(),
                                    1);
    auto data = storage::CreateFieldData(
        DataType::INT64, DataType::NONE, false, 1, values.size());
    data->FillFieldData(values.data(), values.size());
    fixture.WriteInsert(prepared, data);
    const auto artifact = MakeLazyLoadInfo(schema,
                                           scalar,
                                           7007,
                                           index::ASCENDING_SORT,
                                           fixture.Publish(prepared),
                                           values.size());

    for (const auto& [flag_enabled, warmup] :
         std::array<std::pair<bool, std::string>, 2>{
             {{false, "disable"}, {true, "sync"}}}) {
        SCOPED_TRACE(::testing::Message() << "flag_enabled=" << flag_enabled
                                          << ", warmup=" << warmup);
        LazyIndexSlotConfigGuard guard(flag_enabled);
        auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        auto info = artifact;
        info.warmup_policy = warmup;
        info.use_lazy_slot = CanLazyCreateSealedIndexSlot(info);
        std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes;
        indexes[scalar].push_back(std::move(info));
        sealed->TestLoadBatchIndexes(indexes);

        auto snapshot = sealed->TestGetPublishedStateSnapshot();
        ASSERT_NE(snapshot, nullptr);
        ASSERT_EQ(ResolvedIndexes(snapshot->runtime->indexes).size(), 1);
        OpContext query_context;
        auto pin = sealed->CreateIndexReader(&query_context,
                                             OnlyIndexKey(*sealed, scalar));
        EXPECT_EQ(query_context.storage_usage.scanned_cold_bytes.load(), 0);
        ASSERT_TRUE(pin);
        const auto* reader =
            dynamic_cast<const index::IScalarValueReader<int64_t>*>(pin.get());
        ASSERT_NE(reader, nullptr);
        EXPECT_EQ(reader->Lookup(2), std::optional<int64_t>(33));
        EXPECT_EQ(query_context.storage_usage.scanned_cold_bytes.load() > 0,
                  warmup != "sync");
    }
}

TEST(SealedLazyIndexSlot, ReplacementKeepsOldSnapshotArtifactUsable) {
    LazyIndexSlotConfigGuard enabled(true);
    auto [schema, scalar] = MakeLazyScalarSchema();
    auto build_info = [&](LazyIndexSourceFixture& fixture,
                          const std::vector<int64_t>& values,
                          int64_t build_id) {
        fixture.Initialize();
        auto prepared = fixture.Prepare(build_id,
                                        DataType::INT64,
                                        DataType::NONE,
                                        false,
                                        index::ASCENDING_SORT,
                                        values.size(),
                                        1);
        auto data = storage::CreateFieldData(
            DataType::INT64, DataType::NONE, false, 1, values.size());
        data->FillFieldData(values.data(), values.size());
        fixture.WriteInsert(prepared, data);
        return MakeLazyLoadInfo(schema,
                                scalar,
                                build_id,
                                index::ASCENDING_SORT,
                                fixture.Publish(prepared),
                                values.size());
    };

    LazyIndexSourceFixture first_fixture;
    LazyIndexSourceFixture replacement_fixture;
    auto first = build_info(first_fixture, {10, 20, 30}, 7004);
    auto replacement = build_info(replacement_fixture, {40, 50, 60}, 7005);
    // Scalar replacement is keyed by logical index_id while index_build_id advances.
    replacement.index_id = first.index_id;

    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes;
    indexes[scalar].push_back(std::move(first));
    sealed->TestLoadBatchIndexes(indexes);
    indexes.clear();
    auto old_snapshot = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(old_snapshot, nullptr);
    const auto old_key = OnlyIndexKey(*sealed, scalar);

    indexes[scalar].push_back(std::move(replacement));
    sealed->TestLoadBatchIndexes(indexes, nullptr, true);
    indexes.clear();
    auto new_snapshot = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(new_snapshot, nullptr);
    const auto new_key = OnlyIndexKey(*sealed, scalar);
    EXPECT_EQ(old_key, new_key);
    EXPECT_TRUE(ResolvedIndexes(old_snapshot->runtime->indexes).empty());
    EXPECT_TRUE(ResolvedIndexes(new_snapshot->runtime->indexes).empty());
    // Readers can open either generation after the owning segment is gone.
    segment.reset();

    auto old_pin =
        old_snapshot->runtime->indexes.CreateIndexReader(nullptr, old_key);
    auto new_pin =
        new_snapshot->runtime->indexes.CreateIndexReader(nullptr, new_key);
    ASSERT_TRUE(old_pin);
    ASSERT_TRUE(new_pin);
    const auto* old_reader =
        dynamic_cast<const index::IScalarValueReader<int64_t>*>(old_pin.get());
    const auto* new_reader =
        dynamic_cast<const index::IScalarValueReader<int64_t>*>(new_pin.get());
    ASSERT_NE(old_reader, nullptr);
    ASSERT_NE(new_reader, nullptr);
    EXPECT_EQ(old_reader->Lookup(0), std::optional<int64_t>(10));
    EXPECT_EQ(new_reader->Lookup(0), std::optional<int64_t>(40));
}

TEST(SealedLazyIndexSlot, InvertedArtifactStaysColdUntilPin) {
    LazyIndexSlotConfigGuard enabled(true);
    auto [schema, scalar] = MakeLazyScalarSchema();
    LazyIndexSourceFixture fixture;
    fixture.Initialize();
    const std::vector<int64_t> values{4, 9, 4};
    auto prepared = fixture.Prepare(7006,
                                    DataType::INT64,
                                    DataType::NONE,
                                    false,
                                    index::INVERTED_INDEX_TYPE,
                                    values.size(),
                                    1);
    auto data = storage::CreateFieldData(
        DataType::INT64, DataType::NONE, false, 1, values.size());
    data->FillFieldData(values.data(), values.size());
    fixture.WriteInsert(prepared, data);
    auto info = MakeLazyLoadInfo(schema,
                                 scalar,
                                 7006,
                                 index::INVERTED_INDEX_TYPE,
                                 fixture.Publish(prepared),
                                 values.size());

    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes;
    indexes[scalar].push_back(std::move(info));
    sealed->TestLoadBatchIndexes(indexes);
    indexes.clear();

    auto snapshot = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(snapshot, nullptr);
    EXPECT_TRUE(ResolvedIndexes(snapshot->runtime->indexes).empty());
    auto pin =
        sealed->CreateIndexReader(nullptr, OnlyIndexKey(*sealed, scalar));
    ASSERT_TRUE(pin);
    const auto* reader =
        dynamic_cast<const index::IScalarPredicateReader<int64_t>*>(pin.get());
    ASSERT_NE(reader, nullptr);
    const auto matches = reader->Range(4, index::CompareOp::Equal);
    ASSERT_EQ(matches.size(), values.size());
    EXPECT_TRUE(matches[0]);
    EXPECT_FALSE(matches[1]);
    EXPECT_TRUE(matches[2]);
    ASSERT_EQ(ResolvedIndexes(snapshot->runtime->indexes).size(), 1);
}

TEST(SealedLazyIndexSlot,
     HybridArtifactResolvesFamilyAndCapsOnCapabilityLookup) {
    LazyIndexSlotConfigGuard enabled(true);
    auto [schema, scalar] = MakeLazyScalarSchema();
    LazyIndexSourceFixture fixture;
    fixture.Initialize();
    const std::vector<int64_t> values{4, 9, 4};
    const Config hybrid_params{{index::BITMAP_INDEX_CARDINALITY_LIMIT, "4"}};
    auto prepared = fixture.Prepare(7009,
                                    DataType::INT64,
                                    DataType::NONE,
                                    false,
                                    index::HYBRID_INDEX_TYPE,
                                    values.size(),
                                    1,
                                    hybrid_params);
    auto data = storage::CreateFieldData(
        DataType::INT64, DataType::NONE, false, 1, values.size());
    data->FillFieldData(values.data(), values.size());
    fixture.WriteInsert(prepared, data);
    auto info = MakeLazyLoadInfo(schema,
                                 scalar,
                                 7009,
                                 index::HYBRID_INDEX_TYPE,
                                 fixture.Publish(prepared),
                                 values.size());
    info.index_params[index::BITMAP_INDEX_CARDINALITY_LIMIT] = "4";

    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes;
    indexes[scalar].push_back(std::move(info));
    sealed->TestLoadBatchIndexes(indexes);
    indexes.clear();

    auto snapshot = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(snapshot, nullptr);
    EXPECT_TRUE(ResolvedIndexes(snapshot->runtime->indexes).empty());
    const auto registrations = sealed->IndexRegistrations(scalar);
    ASSERT_EQ(registrations.size(), 1);
    EXPECT_EQ(registrations.front().kind, IndexKind::Scalar);
    EXPECT_TRUE(ResolvedIndexes(snapshot->runtime->indexes).empty());

    const auto capability = sealed->ResolveIndexCapability(nullptr, scalar);
    ASSERT_EQ(capability.entries().size(), 1);
    const auto& resolved = capability.entries().front();
    EXPECT_EQ(resolved.family, index::families::kBitmap);
    EXPECT_TRUE(resolved.caps.predicate);
    ASSERT_EQ(ResolvedIndexes(snapshot->runtime->indexes).size(), 1);
    OpContext query_context;
    auto pin = sealed->CreateIndexReader(&query_context, resolved.key);
    EXPECT_EQ(query_context.storage_usage.scanned_cold_bytes.load(), 0);
    ASSERT_TRUE(pin);
    const auto* reader =
        dynamic_cast<const index::IScalarPredicateReader<int64_t>*>(pin.get());
    ASSERT_NE(reader, nullptr);
    const auto matches = reader->Range(4, index::CompareOp::Equal);
    EXPECT_GT(query_context.storage_usage.scanned_cold_bytes.load(), 0);
    ASSERT_EQ(matches.size(), values.size());
    EXPECT_TRUE(matches[0]);
    EXPECT_FALSE(matches[1]);
    EXPECT_TRUE(matches[2]);
}

TEST(SealedLazyIndexSlot, HnswArtifactStaysColdUntilPin) {
    LazyIndexSlotConfigGuard enabled(true);
    constexpr int64_t dim = 4;
    auto [schema, vector] = MakeLazyVectorSchema(dim);
    LazyIndexSourceFixture fixture;
    fixture.Initialize();
    const std::vector<float> values{
        0.0F,
        0.0F,
        0.0F,
        0.0F,
        1.0F,
        0.0F,
        0.0F,
        0.0F,
        2.0F,
        0.0F,
        0.0F,
        0.0F,
    };
    const auto row_count = static_cast<int64_t>(values.size() / dim);
    const Config build_params{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
        {knowhere::indexparam::M, "8"},
        {knowhere::indexparam::EFCONSTRUCTION, "32"}};
    auto prepared = fixture.Prepare(7002,
                                    DataType::VECTOR_FLOAT,
                                    DataType::NONE,
                                    false,
                                    knowhere::IndexEnum::INDEX_HNSW,
                                    row_count,
                                    dim,
                                    build_params);
    auto data = storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, false, dim, row_count);
    data->FillFieldData(values.data(), row_count);
    fixture.WriteInsert(prepared, data);
    auto info = MakeLazyLoadInfo(schema,
                                 vector,
                                 7002,
                                 knowhere::IndexEnum::INDEX_HNSW,
                                 fixture.Publish(prepared),
                                 row_count,
                                 dim);

    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes;
    indexes[vector].push_back(std::move(info));
    sealed->TestLoadBatchIndexes(indexes);
    indexes.clear();

    auto snapshot = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(snapshot, nullptr);
    EXPECT_TRUE(ResolvedIndexes(snapshot->runtime->indexes).empty());
    const auto key = OnlyIndexKey(*sealed, vector);
    auto& loaded = cachinglayer::monitor::cache_cell_loaded_count(
        cachinglayer::CellDataType::VECTOR_INDEX,
        cachinglayer::StorageType::MEMORY);
    const auto loaded_before = loaded.Value();
    auto pin = sealed->CreateIndexReader(nullptr, key);
    EXPECT_EQ(loaded.Value(), loaded_before);
    // Even an already resolved Index needs an explicit engine prefetch.
    sealed->prefetch_vector(nullptr, vector);
    EXPECT_EQ(loaded.Value(), loaded_before + 1);
    ASSERT_TRUE(pin);
    const auto* reader = dynamic_cast<const index::IVectorReader*>(pin.get());
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(pin->Count(), row_count);

    auto query = knowhere::GenDataSet(1, dim, values.data());
    index::VectorSearchParams search_params{
        knowhere::Json{{knowhere::indexparam::EF, 16}},
        knowhere::metric::L2,
        1,
        {}};
    SearchResult result;
    reader->Search(query, search_params, nullptr, result);
    ASSERT_EQ(result.distances_.size(), 1);
    EXPECT_FLOAT_EQ(result.distances_.front(), 0.0F);
    ASSERT_EQ(ResolvedIndexes(snapshot->runtime->indexes).size(), 1);
}

TEST(SealedLazyIndexSlot, MRLRefinementRetainsViewAcrossDeferredLoading) {
    constexpr int64_t dim = 4;
    constexpr int64_t rows = 3;
    auto [schema, vector] = MakeLazyVectorSchema(dim);
    LazyIndexSourceFixture fixture;
    fixture.Initialize();
    const std::vector<float> values{0.0F,
                                    0.0F,
                                    10.0F,
                                    0.0F,
                                    0.1F,
                                    0.0F,
                                    0.0F,
                                    0.0F,
                                    2.0F,
                                    0.0F,
                                    0.0F,
                                    0.0F};
    auto prepared =
        fixture.Prepare(7022,
                        DataType::VECTOR_FLOAT,
                        DataType::NONE,
                        false,
                        knowhere::IndexEnum::INDEX_FAISS_IDMAP,
                        rows,
                        dim,
                        {{knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
                         {MRL_DIM_KEY, 2},
                         {WITH_MRL_REFINE_KEY, true}});
    auto data = storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, false, dim, rows);
    data->FillFieldData(values.data(), rows);
    fixture.WriteInsert(prepared, data);
    const auto artifact =
        MakeLazyLoadInfo(schema,
                         vector,
                         7022,
                         knowhere::IndexEnum::INDEX_FAISS_IDMAP,
                         fixture.Publish(prepared),
                         rows,
                         dim);
    for (const bool lazy : {false, true}) {
        SCOPED_TRACE(lazy);
        auto info = artifact;
        info.index_params[MRL_DIM_KEY] = "2";
        info.index_params[WITH_MRL_REFINE_KEY] = "true";
        int searches = 0;
        storage::VectorDataViewScope view = [&values, &searches](OpContext*) {
            ++searches;
            return [&values](size_t id) {
                return static_cast<const void*>(values.data() + id * dim);
            };
        };
        IndexInventory inventory;
        const auto registration =
            MakeSealedIndexRegistration(info).registration;
        if (lazy) {
            PrepareLazySealedIndexSlot(info, view);
            inventory.Register(std::make_shared<IndexInventory::Entry>(
                registration, std::move(info.lazy_index_factory)));
            folly::CancellationSource cancelled;
            cancelled.requestCancellation();
            OpContext ctx(cancelled.getToken());
            EXPECT_THROW(inventory.CreateIndexReader(&ctx, registration.key),
                         std::exception);
            EXPECT_TRUE(ResolvedIndexes(inventory).empty());
        } else {
            milvus::tracer::TraceContext trace{};
            LoadIndexData(trace, &info, nullptr, view);
            inventory.Register(std::make_shared<IndexInventory::Entry>(
                MakeSealedIndexCapability(info), std::move(info.index)));
        }
        view = {};
        auto pin = inventory.CreateIndexReader(nullptr, registration.key);
        ASSERT_TRUE(pin);
        EXPECT_EQ(searches, 0);
        const auto* reader =
            dynamic_cast<const index::IVectorReader*>(pin.get());
        ASSERT_NE(reader, nullptr);
        const std::array<float, dim> query{};
        index::VectorSearchParams params{{}, knowhere::metric::L2, 2, {}};
        for (int attempt = 1; attempt <= 2; ++attempt) {
            SearchResult result;
            reader->Search(knowhere::GenDataSet(1, dim, query.data()),
                           params,
                           nullptr,
                           result);
            ASSERT_EQ(result.seg_offsets_.size(), 2);
            EXPECT_EQ(result.seg_offsets_.front(), 1);
            EXPECT_EQ(searches, attempt);
        }
    }
}

TEST(SealedLazyIndexSlot, MRLRefinementSurvivesLoaderForkRelease) {
    constexpr int64_t rows = 3;
    constexpr int64_t dim = 4;
    auto [schema, vector] = MakeLazyVectorSchema(dim);
    LazyIndexSourceFixture fixture;
    fixture.Initialize();

    // Row 0 has exact prefix match [0, 0] but huge tail [10, 0] (L2^2 = 100).
    // Row 1 has prefix [0.1, 0] and zero tail (L2^2 = 0.01).
    // Row 2 has prefix [2, 0] and zero tail (L2^2 = 4.0).
    const std::vector<float> values{0.0F,
                                    0.0F,
                                    10.0F,
                                    0.0F,
                                    0.1F,
                                    0.0F,
                                    0.0F,
                                    0.0F,
                                    2.0F,
                                    0.0F,
                                    0.0F,
                                    0.0F};
    auto prepared =
        fixture.Prepare(7023,
                        DataType::VECTOR_FLOAT,
                        DataType::NONE,
                        false,
                        knowhere::IndexEnum::INDEX_FAISS_IDMAP,
                        rows,
                        dim,
                        {{knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
                         {MRL_DIM_KEY, 2},
                         {WITH_MRL_REFINE_KEY, true}});
    auto data = storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, false, dim, rows);
    data->FillFieldData(values.data(), rows);
    fixture.WriteInsert(prepared, data);
    const auto artifact =
        MakeLazyLoadInfo(schema,
                         vector,
                         7023,
                         knowhere::IndexEnum::INDEX_FAISS_IDMAP,
                         fixture.Publish(prepared),
                         rows,
                         dim);

    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto dataset = DataGen(schema, rows);

    for (const bool lazy : {false, true}) {
        SCOPED_TRACE(lazy ? "lazy" : "eager");
        LazyIndexSlotConfigGuard guard(lazy);

        auto segment_a = CreateSealedSegment(schema, empty_index_meta);
        auto* sealed_a =
            dynamic_cast<ChunkedSegmentSealedImpl*>(segment_a.get());
        ASSERT_NE(sealed_a, nullptr);

        auto other_info = PrepareInsertBinlog(kCollectionID,
                                              kPartitionID,
                                              kSegmentID,
                                              dataset,
                                              cm,
                                              "",
                                              {vector.get()});
        ASSERT_NO_THROW(segment_a->LoadFieldData(other_info));
        auto vec_info = PrepareSingleFieldInsertBinlog(
            kCollectionID, kPartitionID, kSegmentID, vector.get(), {data}, cm);
        ASSERT_NO_THROW(segment_a->LoadFieldData(vec_info));

        auto info = artifact;
        info.index_params[MRL_DIM_KEY] = "2";
        info.index_params[WITH_MRL_REFINE_KEY] = "true";
        info.index_params["warmup"] = lazy ? "disable" : "sync";
        info.warmup_policy = lazy ? "disable" : "sync";
        info.use_lazy_slot = lazy;

        std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes;
        indexes[vector].push_back(std::move(info));
        sealed_a->TestLoadBatchIndexes(indexes);

        // Pin fork B sharing the loaded index handle, then destroy loader A
        // before searching B.
        auto fork_b = sealed_a->PinReadState();
        segment_a.reset();

        proto::plan::PlanNode node;
        auto* anns = node.mutable_vector_anns();
        anns->set_vector_type(proto::plan::VectorType::FloatVector);
        anns->set_placeholder_tag("$0");
        anns->set_field_id(vector.get());
        auto* qinfo = anns->mutable_query_info();
        qinfo->set_topk(2);
        qinfo->set_metric_type(knowhere::metric::L2);
        qinfo->set_round_decimal(-1);
        qinfo->set_search_params("{}");
        auto plan_str = node.SerializeAsString();
        auto plan = query::CreateSearchPlanByExpr(
            schema, plan_str.data(), plan_str.size());

        proto::common::PlaceholderGroup raw_group;
        auto* ph = raw_group.add_placeholders();
        ph->set_tag("$0");
        ph->set_type(proto::common::PlaceholderType::FloatVector);
        const std::array<float, dim> origin{};
        ph->add_values(origin.data(), origin.size() * sizeof(float));
        auto parsed =
            ParsePlaceholderGroup(plan.get(), raw_group.SerializeAsString());

        auto sr = fork_b->Search(plan.get(), parsed.get(), MAX_TIMESTAMP);
        ASSERT_EQ(sr->seg_offsets_.size(), 2u);
        ASSERT_EQ(sr->distances_.size(), 2u);
        EXPECT_EQ(sr->seg_offsets_[0], 1);
        EXPECT_NEAR(sr->distances_[0], 0.01F, 1e-4F);
        EXPECT_EQ(sr->seg_offsets_[1], 0);
        EXPECT_NEAR(sr->distances_[1], 100.0F, 1e-4F);
    }
}

TEST(SealedLazyIndexSlot, MRLStaysOutOfDeferredGlobalRefine) {
    constexpr int64_t rows = 64;
    constexpr int64_t dim = 32;
    constexpr int64_t mrl_dim = 16;
    constexpr int64_t topk = 4;
    auto [schema, vector] = MakeLazyVectorSchema(dim);
    LazyIndexSourceFixture fixture;
    fixture.Initialize();

    std::vector<float> values(rows * dim);
    for (int64_t r = 0; r < rows; ++r) {
        for (int64_t d = 0; d < dim; ++d) {
            values[r * dim + d] =
                static_cast<float>(r + 1) + static_cast<float>(d) * 0.05F;
        }
    }
    auto data = storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, false, dim, rows);
    data->FillFieldData(values.data(), rows);

    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto dataset = DataGen(schema, rows);

    // Sanity check: the unwrapped base index reports IsIndexRefineEnabled=true.
    {
        auto prepared = fixture.Prepare(
            7023,
            DataType::VECTOR_FLOAT,
            DataType::NONE,
            false,
            knowhere::IndexEnum::INDEX_HNSW_RABITQ,
            rows,
            dim,
            {{knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
             {knowhere::indexparam::M, 16},
             {knowhere::indexparam::EFCONSTRUCTION, 64},
             {knowhere::indexparam::REFINE, true},
             {knowhere::indexparam::REFINE_TYPE, "FP32"}});
        fixture.WriteInsert(prepared, data);
        auto info = MakeLazyLoadInfo(schema,
                                     vector,
                                     7023,
                                     knowhere::IndexEnum::INDEX_HNSW_RABITQ,
                                     fixture.Publish(prepared),
                                     rows,
                                     dim);
        info.index_params[knowhere::indexparam::M] = "16";
        info.index_params[knowhere::indexparam::EFCONSTRUCTION] = "64";
        info.index_params[knowhere::indexparam::REFINE] = "true";
        info.index_params[knowhere::indexparam::REFINE_TYPE] = "FP32";
        info.use_lazy_slot = false;
        auto base_seg = CreateSealedSegment(schema, empty_index_meta);
        auto* base_sealed =
            dynamic_cast<ChunkedSegmentSealedImpl*>(base_seg.get());
        ASSERT_NE(base_sealed, nullptr);
        std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes;
        indexes[vector].push_back(std::move(info));
        base_sealed->TestLoadBatchIndexes(indexes);
        ASSERT_TRUE(base_sealed->IsIndexRefineEnabled(nullptr, vector));
    }

    for (const bool with_refine : {false, true}) {
        SCOPED_TRACE(with_refine ? "with_mrl_refine=true"
                                 : "with_mrl_refine=false");
        const int64_t index_id = with_refine ? 7025 : 7024;
        auto prepared = fixture.Prepare(
            index_id,
            DataType::VECTOR_FLOAT,
            DataType::NONE,
            false,
            knowhere::IndexEnum::INDEX_HNSW_RABITQ,
            rows,
            dim,
            {{knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
             {knowhere::indexparam::M, 16},
             {knowhere::indexparam::EFCONSTRUCTION, 64},
             {knowhere::indexparam::REFINE, true},
             {knowhere::indexparam::REFINE_TYPE, "FP32"},
             {MRL_DIM_KEY, mrl_dim},
             {WITH_MRL_REFINE_KEY, with_refine}});
        fixture.WriteInsert(prepared, data);
        auto info = MakeLazyLoadInfo(schema,
                                     vector,
                                     index_id,
                                     knowhere::IndexEnum::INDEX_HNSW_RABITQ,
                                     fixture.Publish(prepared),
                                     rows,
                                     dim);
        info.index_params[knowhere::indexparam::M] = "16";
        info.index_params[knowhere::indexparam::EFCONSTRUCTION] = "64";
        info.index_params[knowhere::indexparam::REFINE] = "true";
        info.index_params[knowhere::indexparam::REFINE_TYPE] = "FP32";
        info.index_params[MRL_DIM_KEY] = std::to_string(mrl_dim);
        info.index_params[WITH_MRL_REFINE_KEY] = with_refine ? "true" : "false";
        info.use_lazy_slot = false;

        auto segment = CreateSealedSegment(schema, empty_index_meta);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);

        auto other_info = PrepareInsertBinlog(kCollectionID,
                                              kPartitionID,
                                              kSegmentID,
                                              dataset,
                                              cm,
                                              "",
                                              {vector.get()});
        ASSERT_NO_THROW(segment->LoadFieldData(other_info));
        auto vec_info = PrepareSingleFieldInsertBinlog(
            kCollectionID, kPartitionID, kSegmentID, vector.get(), {data}, cm);
        ASSERT_NO_THROW(segment->LoadFieldData(vec_info));

        std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes;
        indexes[vector].push_back(std::move(info));
        sealed->TestLoadBatchIndexes(indexes);

        EXPECT_FALSE(sealed->IsIndexRefineEnabled(nullptr, vector));

        // Simulate global-refine query hook output: ratios > 1 and
        // skip_refine=true.
        proto::plan::PlanNode node;
        auto* anns = node.mutable_vector_anns();
        anns->set_vector_type(proto::plan::VectorType::FloatVector);
        anns->set_placeholder_tag("$0");
        anns->set_field_id(vector.get());
        auto* qinfo = anns->mutable_query_info();
        qinfo->set_topk(topk);
        qinfo->set_metric_type(knowhere::metric::L2);
        qinfo->set_round_decimal(-1);
        qinfo->set_search_params(R"({"ef": 32, "skip_refine": true})");
        qinfo->set_search_topk_ratio(2.0F);
        qinfo->set_refine_topk_ratio(1.5F);
        auto plan_str = node.SerializeAsString();
        auto plan = query::CreateSearchPlanByExpr(
            schema, plan_str.data(), plan_str.size());
        ASSERT_TRUE(plan->plan_node_->search_info_.global_refine_enable_);

        proto::common::PlaceholderGroup raw_group;
        auto* ph = raw_group.add_placeholders();
        ph->set_tag("$0");
        ph->set_type(proto::common::PlaceholderType::FloatVector);
        ph->add_values(values.data(), dim * sizeof(float));
        auto parsed =
            ParsePlaceholderGroup(plan.get(), raw_group.SerializeAsString());

        auto sr = segment->Search(plan.get(), parsed.get(), MAX_TIMESTAMP);
        ASSERT_NE(sr, nullptr);
        // Top-k must NOT be inflated by search_topk_ratio when MRL opts out
        // of deferred global refinement.
        ASSERT_EQ(sr->seg_offsets_.size(), static_cast<size_t>(topk));
        EXPECT_EQ(sr->seg_offsets_[0], 0);

        // ReduceHelper must not attempt deferred global refinement on MRL.
        struct ProbeReduceHelper : ReduceHelper {
            using ReduceHelper::CanUseGlobalRefine;
            using ReduceHelper::ReduceHelper;
        };
        std::vector<SearchResult*> results{sr.get()};
        int64_t slice_nqs[] = {1};
        int64_t slice_topks[] = {topk};
        ProbeReduceHelper helper(results,
                                 plan.get(),
                                 parsed.get(),
                                 slice_nqs,
                                 slice_topks,
                                 1,
                                 nullptr);
        EXPECT_FALSE(helper.CanUseGlobalRefine());
        ASSERT_NO_THROW(helper.PreReduce());
        ASSERT_EQ(sr->seg_offsets_.size(), static_cast<size_t>(topk));
        EXPECT_EQ(sr->seg_offsets_[0], 0);
        EXPECT_NEAR(sr->distances_[0], 0.0F, 1e-4F);
    }
}

class SealedCardinalWarmupTest
    : public ::testing::TestWithParam<std::tuple<bool, std::string>> {};

TEST_P(SealedCardinalWarmupTest, WarmupAndFirstSearch) {
    const auto index_type = knowhere::IndexEnum::INDEX_CARDINAL_TIERED;
    if (!knowhere::IndexFactory::Instance().FeatureCheck(
            index_type, knowhere::feature::LAZY_LOAD)) {
        GTEST_SKIP() << "Cardinal tiered engine is not linked";
    }
    const auto& [lazy_enabled, warmup] = GetParam();
    LazyIndexSlotConfigGuard guard(lazy_enabled);
    constexpr int64_t dim = 32;
    constexpr int64_t row_count = 1024;
    auto [schema, vector] = MakeLazyVectorSchema(dim);
    LazyIndexSourceFixture fixture;
    fixture.Initialize();
    std::vector<float> values(row_count * dim);
    for (int64_t row = 1; row < row_count; ++row) {
        for (int64_t col = 0; col < dim; ++col) {
            values[row * dim + col] = static_cast<float>(row) / row_count +
                                      static_cast<float>(col) / dim;
        }
    }
    const Config build_params{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
        {knowhere::indexparam::M, "16"},
        {knowhere::indexparam::EFCONSTRUCTION, "64"},
        {"index_algo", "GRAPH"}};
    auto prepared = fixture.Prepare(7020,
                                    DataType::VECTOR_FLOAT,
                                    DataType::NONE,
                                    false,
                                    index_type,
                                    row_count,
                                    dim,
                                    build_params);
    auto data = storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, false, dim, row_count);
    data->FillFieldData(values.data(), row_count);
    fixture.WriteInsert(prepared, data);
    auto info = MakeLazyLoadInfo(schema,
                                 vector,
                                 7020,
                                 index_type,
                                 fixture.Publish(prepared),
                                 row_count,
                                 dim);
    // Mirror the C load adapter: both layers receive the index warmup setting.
    info.index_params["warmup"] = warmup;
    info.warmup_policy = warmup;
    info.use_lazy_slot = CanLazyCreateSealedIndexSlot(info);
    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes;
    indexes[vector].push_back(std::move(info));
    sealed->TestLoadBatchIndexes(indexes);
    indexes.clear();

    auto snapshot = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(snapshot, nullptr);
    auto slots = ResolvedIndexes(snapshot->runtime->indexes);
    const bool lazy_creation = lazy_enabled && warmup == "disable";
    ASSERT_EQ(slots.size(), lazy_creation ? 0 : 1);

    auto pin =
        sealed->CreateIndexReader(nullptr, OnlyIndexKey(*sealed, vector));
    ASSERT_TRUE(pin);
    const auto* reader = dynamic_cast<const index::IVectorReader*>(pin.get());
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(pin->Count(), row_count);
    auto query = knowhere::GenDataSet(1, dim, values.data());
    index::VectorSearchParams search_params{
        knowhere::Json{{knowhere::indexparam::EF, 64}, {"index_algo", "GRAPH"}},
        knowhere::metric::L2,
        1,
        {}};
    SearchResult result;
    reader->Search(query, search_params, nullptr, result);
    ASSERT_EQ(result.seg_offsets_.size(), 1);
    EXPECT_EQ(result.seg_offsets_.front(), 0);
    ASSERT_EQ(result.distances_.size(), 1);
    // Cardinal returns quantized distances; compare cold and warm searches.
    SearchResult warmed_result;
    reader->Search(query, search_params, nullptr, warmed_result);
    EXPECT_EQ(warmed_result.seg_offsets_, result.seg_offsets_);
    ASSERT_EQ(warmed_result.distances_.size(), 1);
    EXPECT_FLOAT_EQ(warmed_result.distances_.front(),
                    result.distances_.front());
    slots = ResolvedIndexes(snapshot->runtime->indexes);
    ASSERT_EQ(slots.size(), 1);
}

INSTANTIATE_TEST_SUITE_P(
    WarmupPolicies,
    SealedCardinalWarmupTest,
    ::testing::Combine(::testing::Bool(),
                       ::testing::Values(std::string("disable"),
                                         std::string("sync"),
                                         std::string("async"))),
    [](const ::testing::TestParamInfo<SealedCardinalWarmupTest::ParamType>&
           info) {
        return std::string(std::get<0>(info.param) ? "LazyOn_" : "LazyOff_") +
               std::get<1>(info.param);
    });

TEST(SealedLazyIndexSlot, CardinalMissingArtifactRetriesAtFirstPin) {
    const auto index_type = knowhere::IndexEnum::INDEX_CARDINAL_TIERED;
    if (!knowhere::IndexFactory::Instance().FeatureCheck(
            index_type, knowhere::feature::LAZY_LOAD)) {
        GTEST_SKIP() << "Cardinal tiered engine is not linked";
    }
    LazyIndexSlotConfigGuard guard(true);
    constexpr int64_t dim = 32;
    constexpr int64_t row_count = 1024;
    auto [schema, vector] = MakeLazyVectorSchema(dim);
    LazyIndexSourceFixture fixture;
    fixture.Initialize();
    std::vector<float> values(row_count * dim);
    for (size_t i = 0; i < values.size(); ++i) {
        values[i] = static_cast<float>(i) / values.size();
    }
    const Config build_params{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
        {knowhere::indexparam::M, "16"},
        {knowhere::indexparam::EFCONSTRUCTION, "64"},
        {"index_algo", "GRAPH"}};
    auto prepared = fixture.Prepare(7021,
                                    DataType::VECTOR_FLOAT,
                                    DataType::NONE,
                                    false,
                                    index_type,
                                    row_count,
                                    dim,
                                    build_params);
    auto data = storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, false, dim, row_count);
    data->FillFieldData(values.data(), row_count);
    fixture.WriteInsert(prepared, data);
    auto info = MakeLazyLoadInfo(schema,
                                 vector,
                                 7021,
                                 index_type,
                                 fixture.Publish(prepared),
                                 row_count,
                                 dim);
    info.index_params["warmup"] = "disable";
    ASSERT_FALSE(info.index_files.empty());
    const auto path = info.index_files.front();
    auto chunk_manager = prepared.file_manager_context.chunkManagerPtr;
    std::vector<uint8_t> saved(chunk_manager->Size(path));
    ASSERT_EQ(chunk_manager->Read(path, saved.data(), saved.size()),
              saved.size());
    chunk_manager->Remove(path);
    auto restore_artifact = folly::makeGuard(
        [&] { chunk_manager->Write(path, saved.data(), saved.size()); });

    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes;
    indexes[vector].push_back(std::move(info));
    sealed->TestLoadBatchIndexes(indexes);
    auto snapshot = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(snapshot, nullptr);
    EXPECT_TRUE(ResolvedIndexes(snapshot->runtime->indexes).empty());
    const auto key = OnlyIndexKey(*sealed, vector);
    EXPECT_THROW(
        {
            auto failed = sealed->CreateIndexReader(nullptr, key);
            const auto* reader =
                dynamic_cast<const index::IVectorReader*>(failed.get());
            ASSERT_NE(reader, nullptr);
            failed->Prefetch();
        },
        std::exception);
    // Metadata may already be resolved; the engine load must remain retryable.

    chunk_manager->Write(path, saved.data(), saved.size());
    restore_artifact.dismiss();
    auto pin = sealed->CreateIndexReader(nullptr, key);
    ASSERT_TRUE(pin);
    EXPECT_EQ(pin->Count(), row_count);
    ASSERT_EQ(ResolvedIndexes(snapshot->runtime->indexes).size(), 1);
    auto second = sealed->CreateIndexReader(nullptr, key);
    EXPECT_NE(pin.get(), second.get());
    EXPECT_EQ(second->Count(), row_count);
}

TEST(SealedLazyIndexSlot, SparseInvertedArtifactStaysColdUntilFirstSearch) {
    LazyIndexSlotConfigGuard enabled(true);
    constexpr int64_t dim = 32;
    auto schema = std::make_shared<Schema>();
    auto sparse = schema->AddDebugField(
        "sparse", DataType::VECTOR_SPARSE_U32_F32, dim, knowhere::metric::IP);
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);

    std::array<knowhere::sparse::SparseRow<SparseValueType>, 3> values{
        knowhere::sparse::SparseRow<SparseValueType>(2),
        knowhere::sparse::SparseRow<SparseValueType>(1),
        knowhere::sparse::SparseRow<SparseValueType>(1)};
    values[0].set_at(0, 1, 1.0F);
    values[0].set_at(1, 10, 0.1F);
    values[1].set_at(0, 2, 3.0F);
    values[2].set_at(0, 1, 2.0F);

    LazyIndexSourceFixture fixture;
    fixture.Initialize();
    const Config build_params{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::IP},
        {knowhere::indexparam::DROP_RATIO_BUILD, 0.0}};
    const auto row_count = static_cast<int64_t>(values.size());
    auto prepared =
        fixture.Prepare(7008,
                        DataType::VECTOR_SPARSE_U32_F32,
                        DataType::NONE,
                        false,
                        knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX,
                        row_count,
                        dim,
                        build_params);
    auto data = storage::CreateFieldData(
        DataType::VECTOR_SPARSE_U32_F32, DataType::NONE, false, dim);
    data->FillFieldData(values.data(), row_count);
    fixture.WriteInsert(prepared, data);
    auto info =
        MakeLazyLoadInfo(schema,
                         sparse,
                         7008,
                         knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX,
                         fixture.Publish(prepared),
                         row_count,
                         dim,
                         knowhere::metric::IP);
    info.index_params[knowhere::indexparam::DROP_RATIO_BUILD] = "0.0";

    auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes;
    indexes[sparse].push_back(std::move(info));
    sealed->TestLoadBatchIndexes(indexes);
    indexes.clear();

    auto snapshot = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(snapshot, nullptr);
    EXPECT_TRUE(ResolvedIndexes(snapshot->runtime->indexes).empty());

    auto pin =
        sealed->CreateIndexReader(nullptr, OnlyIndexKey(*sealed, sparse));
    ASSERT_TRUE(pin);
    const auto* reader = dynamic_cast<const index::IVectorReader*>(pin.get());
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(pin->Count(), row_count);

    auto query = knowhere::GenDataSet(1, dim, values.data() + 2);
    query->SetIsSparse(true);
    index::VectorSearchParams search_params{
        {{knowhere::indexparam::DROP_RATIO_SEARCH, 0.0}},
        knowhere::metric::IP,
        1,
        {}};
    SearchResult result;
    reader->Search(query, search_params, nullptr, result);
    ASSERT_EQ(result.seg_offsets_.size(), 1);
    ASSERT_EQ(result.distances_.size(), 1);
    EXPECT_EQ(result.seg_offsets_.front(), 2);
    EXPECT_FLOAT_EQ(result.distances_.front(), 4.0F);
    ASSERT_EQ(ResolvedIndexes(snapshot->runtime->indexes).size(), 1);
}

TEST(SealedLazyIndexSlot, TextArtifactSupportsEagerAndLazySlots) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    auto text = schema->AddDebugVarcharField(FieldName("text"),
                                             DataType::VARCHAR,
                                             64,
                                             true,
                                             true,
                                             true,
                                             analyzer_params,
                                             std::nullopt);
    schema->set_primary_field_id(pk);

    storage::text_test::TextPublicationFixture fixture;
    const auto stats = fixture.Publish(false);
    auto load_config = fixture.LoadConfig(stats, false);
    for (const bool lazy_enabled : {false, true}) {
        SCOPED_TRACE(::testing::Message() << "lazy=" << lazy_enabled);
        LazyIndexSlotConfigGuard guard(lazy_enabled);
        auto info = std::make_shared<proto::indexcgo::LoadTextIndexInfo>();
        info->set_collectionid(1);
        info->set_partitionid(2);
        info->set_fieldid(text.get());
        info->set_buildid(1000);
        info->set_version(1);
        info->set_index_size(stats.MemSize());
        info->set_enable_mmap(false);
        info->set_warmup_policy("disable");
        info->set_load_priority(proto::common::LoadPriority::HIGH);
        info->set_base_path(
            load_config.at(STATS_BASE_PATH_KEY).get<std::string>());
        *info->mutable_schema() = schema->operator[](text).ToProto();
        for (const auto& file : stats.Files()) {
            info->add_files(file.file_name);
        }

        auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        proto::segcore::SegmentLoadInfo load_info;
        load_info.set_segmentid(3);
        load_info.set_num_of_rows(3);
        sealed->SetLoadInfo(load_info);
        const auto action = PreparedTextIndexLoad::Prepare(info);
        SegcoreConfig::default_config().set_lazy_index_slot_enabled(
            !lazy_enabled);
        sealed->TestLoadTextIndexFromFiles(action);
        info.reset();  // A lazy factory must own its load metadata.

        auto snapshot = sealed->TestGetPublishedStateSnapshot();
        ASSERT_NE(snapshot, nullptr);
        const auto registrations = sealed->IndexRegistrations(text);
        ASSERT_EQ(registrations.size(), 1);
        EXPECT_EQ(registrations.front().kind, IndexKind::Text);
        const auto slots = ResolvedIndexes(snapshot->runtime->indexes);
        ASSERT_EQ(slots.size(), lazy_enabled ? 0 : 1);
        // Resolve the optional lazy factory before measuring request creation.
        auto initial_reader =
            sealed->CreateIndexReader(nullptr, registrations.front().key);
        OpContext query_context;
        auto pin = sealed->CreateIndexReader(&query_context,
                                             registrations.front().key);
        EXPECT_EQ(query_context.storage_usage.scanned_cold_bytes.load(), 0);
        ASSERT_TRUE(pin);
        const auto* reader =
            dynamic_cast<const index::ITextMatchReader*>(pin.get());
        ASSERT_NE(reader, nullptr);
        const auto matches = reader->MatchQuery("alpha", 1);
        EXPECT_GT(query_context.storage_usage.scanned_cold_bytes.load(), 0);
        ASSERT_EQ(matches.size(), 3);
        EXPECT_TRUE(matches[0]);
        EXPECT_FALSE(matches[1]);
        EXPECT_FALSE(matches[2]);
        ASSERT_EQ(ResolvedIndexes(snapshot->runtime->indexes).size(), 1);
    }
}

const int64_t ROW_COUNT = 2 * 1000;
const int64_t BIAS = 1000;

using Param = std::string;
class SealedTest : public ::testing::TestWithParam<Param> {
 public:
    void
    SetUp() override {
    }
};

TEST(Sealed, CreateTextIndexFromNullableScalarIndexRawData) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    auto text_fid = schema->AddDebugVarcharField(FieldName("text"),
                                                 DataType::VARCHAR,
                                                 /*max_length=*/65535,
                                                 /*nullable=*/true,
                                                 /*enable_match=*/true,
                                                 /*enable_analyzer=*/true,
                                                 analyzer_params,
                                                 std::nullopt);
    schema->set_primary_field_id(pk_fid);

    std::vector<std::string> values = {
        "alpha", "unused", "alpha", "beta", "unused", "gamma"};
    std::array<bool, 6> valid = {true, false, true, true, false, true};

    auto scalar_index = BuildTestScalarIndex<std::string>(
        index::families::kSort, values.size(), values.data(), valid.data());

    LoadIndexInfo load_info{};
    load_info.field_id = text_fid.get();
    load_info.field_type = DataType::VARCHAR;
    load_info.index_params = GenIndexParams(scalar_index.get());
    SetTestIndexMetadata(load_info, *scalar_index, index::families::kSort);
    load_info.index = CreateTestIndex("nullable-text", std::move(scalar_index));

    auto dataset = DataGen(schema, values.size());
    auto segment = CreateSealedSegment(schema, empty_index_meta, 51599);
    LoadGeneratedDataIntoSegment(
        dataset, segment.get(), false, {text_fid.get()});
    segment->LoadIndex(load_info);

    ASSERT_NO_THROW(segment->CreateTextIndex(text_fid));
    auto text_index = CreateTestTextReader(*segment, text_fid);
    ASSERT_TRUE(text_index);
    const auto* null_reader =
        dynamic_cast<const index::INullReader*>(text_index.get());
    const auto* text_reader =
        dynamic_cast<const index::ITextMatchReader*>(text_index.get());
    ASSERT_NE(null_reader, nullptr);
    ASSERT_NE(text_reader, nullptr);

    auto nulls = null_reader->IsNull();
    ASSERT_EQ(nulls.size(), values.size());
    EXPECT_FALSE(nulls[0]);
    EXPECT_TRUE(nulls[1]);
    EXPECT_FALSE(nulls[2]);
    EXPECT_FALSE(nulls[3]);
    EXPECT_TRUE(nulls[4]);
    EXPECT_FALSE(nulls[5]);

    auto alpha = text_reader->MatchQuery("alpha", 1);
    ASSERT_EQ(alpha.size(), values.size());
    EXPECT_TRUE(alpha[0]);
    EXPECT_FALSE(alpha[1]);
    EXPECT_TRUE(alpha[2]);
    EXPECT_FALSE(alpha[3]);
    EXPECT_FALSE(alpha[4]);
    EXPECT_FALSE(alpha[5]);
}

TEST(Sealed, without_predicate) {
    auto schema = std::make_shared<Schema>();
    auto dim = 4;
    auto topK = 5;
    auto metric_type = knowhere::metric::L2;
    auto fake_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    schema->AddDebugField("age", DataType::FLOAT);
    auto i64_fid = schema->AddDebugField("counter", DataType::INT64);
    schema->set_primary_field_id(i64_fid);

    auto N = ROW_COUNT;

    auto dataset = DataGen(schema, N);
    auto vec_col = dataset.get_col<float>(fake_id);
    for (int64_t i = 0; i < (ROW_COUNT / 2) * dim; ++i) {
        vec_col.push_back(0);
    }
    auto query_ptr = vec_col.data() + BIAS * dim;
    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    segment->PreInsert(N);
    segment->Insert(0,
                    N,
                    dataset.row_ids_.data(),
                    dataset.timestamps_.data(),
                    dataset.SharedRaw());

    ScopedSchemaHandle handle(*schema);
    auto plan_str =
        handle.ParseSearch("", "fakevec", 5, "L2", "{\"nprobe\": 10}", 3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    auto num_queries = 5;
    auto ph_group_raw =
        CreatePlaceholderGroupFromBlob(num_queries, dim, query_ptr);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    Timestamp timestamp = 1000000;

    std::vector<const PlaceholderGroup*> ph_group_arr = {ph_group.get()};

    auto sr = segment->Search(plan.get(), ph_group.get(), timestamp);
    auto pre_result = SearchResultToJson(*sr);
    const auto indexing_type = knowhere::IndexEnum::INDEX_FAISS_IVFFLAT;

    auto build_conf =
        knowhere::Json{{knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
                       {knowhere::meta::DIM, std::to_string(dim)},
                       {knowhere::indexparam::NLIST, "100"}};

    auto search_conf = knowhere::Json{{knowhere::indexparam::NPROBE, 10}};

    auto database =
        knowhere::GenDataSet(N, dim, vec_col.data() + (ROW_COUNT / 2) * dim);
    auto indexing = BuildTestVectorIndex<float>(
        database->GetRows(),
        database->GetDim(),
        static_cast<const float*>(database->GetTensor()),
        indexing_type,
        knowhere::metric::L2,
        build_conf);

    auto vec_index = dynamic_cast<const index::IVectorReader*>(indexing.get());
    EXPECT_EQ(indexing->Count(), N);
    EXPECT_EQ(vec_index->Dim(), dim);
    auto query_dataset = knowhere::GenDataSet(num_queries, dim, query_ptr);

    index::VectorSearchParams searchInfo;
    searchInfo.topk_ = topK;
    searchInfo.metric_type_ = knowhere::metric::L2;
    searchInfo.search_params_ = search_conf;
    SearchResult result;
    vec_index->Search(query_dataset, searchInfo, nullptr, result);
    auto ref_result = SearchResultToJson(result);

    LoadIndexInfo load_info{};
    load_info.field_id = fake_id.get();
    load_info.index_params = GenIndexParams(indexing.get());
    SetTestIndexMetadata(load_info, *indexing, index::families::kVectorMem);
    load_info.field_type = indexing->ValueType();
    load_info.index = CreateTestIndex("test", std::move(indexing));
    load_info.index_params["metric_type"] = "L2";

    // load index for vec field, load raw data for scalar field
    auto sealed_segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    sealed_segment->DropFieldData(fake_id);
    sealed_segment->LoadIndex(load_info);

    sr = sealed_segment->Search(plan.get(), ph_group.get(), timestamp);

    auto post_result = SearchResultToJson(*sr);
    std::cout << "ref_result" << std::endl;
    std::cout << ref_result.dump(1) << std::endl;
    std::cout << "post_result" << std::endl;
    std::cout << post_result.dump(1);
    // ASSERT_EQ(ref_result.dump(1), post_result.dump(1));

    sr = sealed_segment->Search(plan.get(), ph_group.get(), 0);
    EXPECT_EQ(sr->get_total_result_count(), 0);
    sr = sealed_segment->Search(plan.get(),
                                ph_group.get(),
                                timestamp,
                                folly::CancellationToken(),
                                0,
                                100);
    EXPECT_EQ(sr->get_total_result_count(), 0);
}

TEST(Sealed, without_search_ef_less_than_limit) {
    auto schema = std::make_shared<Schema>();
    auto dim = 4;
    auto metric_type = knowhere::metric::L2;
    auto fake_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    schema->AddDebugField("age", DataType::FLOAT);
    auto i64_fid = schema->AddDebugField("counter", DataType::INT64);
    schema->set_primary_field_id(i64_fid);

    auto N = ROW_COUNT;

    auto dataset = DataGen(schema, N);
    auto vec_col = dataset.get_col<float>(fake_id);
    auto query_ptr = vec_col.data() + BIAS * dim;

    ScopedSchemaHandle handle(*schema);
    auto plan_str =
        handle.ParseSearch("", "fakevec", 100, "L2", "{\"ef\": 10}", 3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    auto num_queries = 5;
    auto ph_group_raw =
        CreatePlaceholderGroupFromBlob(num_queries, dim, query_ptr);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    Timestamp timestamp = 1000000;

    const auto indexing_type = knowhere::IndexEnum::INDEX_HNSW;

    auto build_conf =
        knowhere::Json{{knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
                       {knowhere::indexparam::M, "16"},
                       {knowhere::indexparam::EF, "10"}};

    auto database = knowhere::GenDataSet(N, dim, vec_col.data());
    auto indexing = BuildTestVectorIndex<float>(
        database->GetRows(),
        database->GetDim(),
        static_cast<const float*>(database->GetTensor()),
        indexing_type,
        knowhere::metric::L2,
        build_conf);

    LoadIndexInfo load_info{};
    load_info.field_id = fake_id.get();
    load_info.index_params = GenIndexParams(indexing.get());
    SetTestIndexMetadata(load_info, *indexing, index::families::kVectorMem);
    load_info.field_type = indexing->ValueType();
    load_info.index = CreateTestIndex("test", std::move(indexing));
    load_info.index_params["metric_type"] = "L2";

    // load index for vec field, load raw data for scalar field
    auto sealed_segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    sealed_segment->DropFieldData(fake_id);
    sealed_segment->LoadIndex(load_info);

    // Test that search fails when ef parameter is less than top-k
    // HNSW index requires ef to be larger than k for proper search
    bool exception_thrown = false;
    try {
        auto sr = sealed_segment->Search(plan.get(), ph_group.get(), timestamp);
        FAIL() << "Expected exception for invalid ef parameter";
    } catch (const std::exception& e) {
        exception_thrown = true;
        std::string error_msg = e.what();
        ASSERT_TRUE(error_msg.find("ef(10) should be larger than k(100)") !=
                    std::string::npos)
            << "Unexpected error message: " << error_msg;
    }
    ASSERT_TRUE(exception_thrown) << "Expected exception was not thrown";
}

TEST(Sealed, with_predicate) {
    auto schema = std::make_shared<Schema>();
    auto dim = 4;
    auto topK = 5;
    auto metric_type = knowhere::metric::L2;
    auto fake_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto i64_fid = schema->AddDebugField("counter", DataType::INT64);
    schema->set_primary_field_id(i64_fid);

    auto N = ROW_COUNT;

    auto dataset = DataGen(schema, N);
    auto vec_col = dataset.get_col<float>(fake_id);
    auto query_ptr = vec_col.data() + BIAS * dim;
    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    segment->PreInsert(N);
    segment->Insert(0,
                    N,
                    dataset.row_ids_.data(),
                    dataset.timestamps_.data(),
                    dataset.SharedRaw());

    ScopedSchemaHandle handle(*schema);
    // counter >= 1000 AND counter < 1005
    auto plan_str = handle.ParseSearch("counter >= 1000 && counter < 1005",
                                       "fakevec",
                                       5,
                                       "L2",
                                       "{\"nprobe\": 10}",
                                       6);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    auto num_queries = 5;
    auto ph_group_raw =
        CreatePlaceholderGroupFromBlob(num_queries, dim, query_ptr);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    Timestamp timestamp = 1000000;

    std::vector<const PlaceholderGroup*> ph_group_arr = {ph_group.get()};

    auto sr = segment->Search(plan.get(), ph_group.get(), timestamp);
    const auto indexing_type = knowhere::IndexEnum::INDEX_FAISS_IVFFLAT;

    auto build_conf =
        knowhere::Json{{knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
                       {knowhere::meta::DIM, std::to_string(dim)},
                       {knowhere::indexparam::NLIST, "100"}};

    auto database = knowhere::GenDataSet(N, dim, vec_col.data());
    auto indexing = BuildTestVectorIndex<float>(
        database->GetRows(),
        database->GetDim(),
        static_cast<const float*>(database->GetTensor()),
        indexing_type,
        knowhere::metric::L2,
        build_conf);

    auto vec_index = dynamic_cast<const index::IVectorReader*>(indexing.get());
    EXPECT_EQ(indexing->Count(), N);
    EXPECT_EQ(vec_index->Dim(), dim);

    auto query_dataset = knowhere::GenDataSet(num_queries, dim, query_ptr);

    auto search_conf =
        knowhere::Json{{knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
                       {knowhere::indexparam::NPROBE, 10}};
    index::VectorSearchParams searchInfo;
    searchInfo.topk_ = topK;
    searchInfo.metric_type_ = knowhere::metric::L2;
    searchInfo.search_params_ = search_conf;
    SearchResult result;
    vec_index->Search(query_dataset, searchInfo, nullptr, result);

    LoadIndexInfo load_info{};
    load_info.field_id = fake_id.get();
    load_info.index_params = GenIndexParams(indexing.get());
    SetTestIndexMetadata(load_info, *indexing, index::families::kVectorMem);
    load_info.field_type = indexing->ValueType();
    load_info.index = CreateTestIndex("test", std::move(indexing));
    load_info.index_params["metric_type"] = "L2";

    // load index for vec field, load raw data for scalar field
    auto sealed_segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    sealed_segment->DropFieldData(fake_id);
    sealed_segment->LoadIndex(load_info);

    sr = sealed_segment->Search(plan.get(), ph_group.get(), timestamp);

    for (int i = 0; i < num_queries; ++i) {
        auto offset = i * topK;
        ASSERT_EQ(sr->seg_offsets_[offset], BIAS + i);
        ASSERT_EQ(sr->distances_[offset], 0.0);
    }
}

TEST(Sealed, with_predicate_filter_all) {
    auto schema = std::make_shared<Schema>();
    auto dim = 4;
    // auto metric_type = MetricType::METRIC_L2;
    auto metric_type = knowhere::metric::L2;
    auto fake_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto i64_fid = schema->AddDebugField("counter", DataType::INT64);
    schema->set_primary_field_id(i64_fid);

    auto N = ROW_COUNT;

    auto dataset = DataGen(schema, N);
    auto vec_col = dataset.get_col<float>(fake_id);
    auto query_ptr = vec_col.data() + BIAS * dim;
    ScopedSchemaHandle handle(*schema);
    // counter >= 4200 AND counter < 4199 (impossible range, filters all)
    auto plan_str = handle.ParseSearch("counter >= 4200 && counter < 4199",
                                       "fakevec",
                                       5,
                                       "L2",
                                       "{\"nprobe\": 10}",
                                       6);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    auto num_queries = 5;
    auto ph_group_raw =
        CreatePlaceholderGroupFromBlob(num_queries, dim, query_ptr);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    Timestamp timestamp = 1000000;

    std::vector<const PlaceholderGroup*> ph_group_arr = {ph_group.get()};

    const auto ivf_indexing_type = knowhere::IndexEnum::INDEX_FAISS_IVFFLAT;

    auto ivf_build_conf =
        knowhere::Json{{knowhere::meta::DIM, std::to_string(dim)},
                       {knowhere::indexparam::NLIST, "100"},
                       {knowhere::meta::METRIC_TYPE, knowhere::metric::L2}};

    auto database = knowhere::GenDataSet(N, dim, vec_col.data());
    auto ivf_indexing = BuildTestVectorIndex<float>(
        database->GetRows(),
        database->GetDim(),
        static_cast<const float*>(database->GetTensor()),
        ivf_indexing_type,
        knowhere::metric::L2,
        ivf_build_conf);

    auto ivf_vec_index =
        dynamic_cast<const index::IVectorReader*>(ivf_indexing.get());
    EXPECT_EQ(ivf_indexing->Count(), N);
    EXPECT_EQ(ivf_vec_index->Dim(), dim);

    LoadIndexInfo load_info{};
    load_info.field_id = fake_id.get();
    load_info.index_params = GenIndexParams(ivf_indexing.get());
    SetTestIndexMetadata(load_info, *ivf_indexing, index::families::kVectorMem);
    load_info.field_type = ivf_indexing->ValueType();
    load_info.index = CreateTestIndex("test", std::move(ivf_indexing));
    load_info.index_params["metric_type"] = "L2";

    // load index for vec field, load raw data for scalar field
    auto ivf_sealed_segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    ivf_sealed_segment->DropFieldData(fake_id);
    ivf_sealed_segment->LoadIndex(load_info);

    auto sr = ivf_sealed_segment->Search(plan.get(), ph_group.get(), timestamp);
    EXPECT_EQ(sr->unity_topK_, 0);
    EXPECT_EQ(sr->get_total_result_count(), 0);

    auto hnsw_conf =
        knowhere::Json{{knowhere::meta::DIM, std::to_string(dim)},
                       {knowhere::indexparam::HNSW_M, "16"},
                       {knowhere::indexparam::EFCONSTRUCTION, "200"},
                       {knowhere::indexparam::EF, "200"},
                       {knowhere::meta::METRIC_TYPE, knowhere::metric::L2}};

    const auto hnsw_indexing_type = knowhere::IndexEnum::INDEX_HNSW;
    auto hnsw_indexing = BuildTestVectorIndex<float>(
        database->GetRows(),
        database->GetDim(),
        static_cast<const float*>(database->GetTensor()),
        hnsw_indexing_type,
        knowhere::metric::L2,
        hnsw_conf);

    auto hnsw_vec_index =
        dynamic_cast<const index::IVectorReader*>(hnsw_indexing.get());
    EXPECT_EQ(hnsw_indexing->Count(), N);
    EXPECT_EQ(hnsw_vec_index->Dim(), dim);

    LoadIndexInfo hnsw_load_info{};
    hnsw_load_info.field_id = fake_id.get();
    hnsw_load_info.index_params = GenIndexParams(hnsw_indexing.get());
    SetTestIndexMetadata(
        hnsw_load_info, *hnsw_indexing, index::families::kVectorMem);
    hnsw_load_info.field_type = hnsw_indexing->ValueType();
    hnsw_load_info.index = CreateTestIndex("test", std::move(hnsw_indexing));
    hnsw_load_info.index_params["metric_type"] = "L2";

    // load index for vec field, load raw data for scalar field
    auto hnsw_sealed_segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    hnsw_sealed_segment->DropFieldData(fake_id);
    hnsw_sealed_segment->LoadIndex(hnsw_load_info);

    auto sr2 =
        hnsw_sealed_segment->Search(plan.get(), ph_group.get(), timestamp);
    EXPECT_EQ(sr2->unity_topK_, 0);
    EXPECT_EQ(sr2->get_total_result_count(), 0);
}

TEST(Sealed, SegmentInterfaceIsIndexRefineEnabledPropagatesOpContext) {
    auto dim = 4;
    auto N = ROW_COUNT;
    auto metric_type = knowhere::metric::L2;
    auto schema = std::make_shared<Schema>();
    auto fake_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto i64_fid = schema->AddDebugField("counter", DataType::INT64);
    schema->set_primary_field_id(i64_fid);

    auto dataset = DataGen(schema, N);
    auto vec_col = dataset.get_col<float>(fake_id);

    const auto indexing_type = knowhere::IndexEnum::INDEX_HNSW;
    auto build_conf =
        knowhere::Json{{knowhere::meta::DIM, std::to_string(dim)},
                       {knowhere::indexparam::HNSW_M, "16"},
                       {knowhere::indexparam::EFCONSTRUCTION, "200"},
                       {knowhere::indexparam::EF, "200"},
                       {knowhere::meta::METRIC_TYPE, knowhere::metric::L2}};
    auto database = knowhere::GenDataSet(N, dim, vec_col.data());
    auto indexing = BuildTestVectorIndex<float>(
        database->GetRows(),
        database->GetDim(),
        static_cast<const float*>(database->GetTensor()),
        indexing_type,
        knowhere::metric::L2,
        build_conf);
    auto expected_refine_enabled =
        dynamic_cast<const index::IVectorReader*>(indexing.get())
            ->RefineEnabled();

    milvus::OpContext* observed_ctx = nullptr;
    LoadIndexInfo load_info{};
    load_info.field_id = fake_id.get();
    load_info.index_params = GenIndexParams(indexing.get());
    SetTestIndexMetadata(load_info, *indexing, index::families::kVectorMem);
    load_info.field_type = indexing->ValueType();
    load_info.index =
        CreateTestIndex("test", std::move(indexing), &observed_ctx);
    load_info.index_params["metric_type"] = "L2";

    auto sealed_segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    sealed_segment->DropFieldData(fake_id);
    sealed_segment->LoadIndex(load_info);

    auto* segment_interface =
        static_cast<SegmentInterface*>(sealed_segment.get());
    folly::CancellationSource source;
    milvus::OpContext op_context(source.getToken());

    EXPECT_EQ(segment_interface->IsIndexRefineEnabled(&op_context, fake_id),
              expected_refine_enabled);
    EXPECT_EQ(observed_ctx, &op_context);
}

TEST(Sealed, SegmentInterfaceCalcDistByIDsPropagatesOpContext) {
    auto dim = 4;
    auto N = ROW_COUNT;
    auto metric_type = knowhere::metric::L2;
    auto schema = std::make_shared<Schema>();
    auto fake_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto i64_fid = schema->AddDebugField("counter", DataType::INT64);
    schema->set_primary_field_id(i64_fid);

    auto dataset = DataGen(schema, N);
    auto vec_col = dataset.get_col<float>(fake_id);

    const auto indexing_type = knowhere::IndexEnum::INDEX_HNSW;
    auto build_conf =
        knowhere::Json{{knowhere::meta::DIM, std::to_string(dim)},
                       {knowhere::indexparam::HNSW_M, "16"},
                       {knowhere::indexparam::EFCONSTRUCTION, "200"},
                       {knowhere::indexparam::EF, "200"},
                       {knowhere::meta::METRIC_TYPE, knowhere::metric::L2}};
    auto database = knowhere::GenDataSet(N, dim, vec_col.data());
    auto indexing = BuildTestVectorIndex<float>(
        database->GetRows(),
        database->GetDim(),
        static_cast<const float*>(database->GetTensor()),
        indexing_type,
        knowhere::metric::L2,
        build_conf);

    milvus::OpContext* observed_ctx = nullptr;
    LoadIndexInfo load_info{};
    load_info.field_id = fake_id.get();
    load_info.index_params = GenIndexParams(indexing.get());
    SetTestIndexMetadata(load_info, *indexing, index::families::kVectorMem);
    load_info.field_type = indexing->ValueType();
    load_info.index =
        CreateTestIndex("test", std::move(indexing), &observed_ctx);
    load_info.index_params["metric_type"] = "L2";

    auto sealed_segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    sealed_segment->DropFieldData(fake_id);
    sealed_segment->LoadIndex(load_info);

    auto* segment_interface =
        static_cast<SegmentInterface*>(sealed_segment.get());
    auto query_dataset = knowhere::GenDataSet(1, dim, vec_col.data());
    auto seg_offsets = std::array<int64_t, 1>{0};
    auto distances = std::array<float, 1>{0.0F};
    folly::CancellationSource source;
    milvus::OpContext op_context(source.getToken());

    EXPECT_TRUE(segment_interface->CalcDistByIDs(&op_context,
                                                 fake_id,
                                                 query_dataset,
                                                 seg_offsets.data(),
                                                 seg_offsets.size(),
                                                 false,
                                                 distances.data()));
    EXPECT_EQ(observed_ctx, &op_context);
}

TEST(Sealed, LoadFieldData) {
    auto dim = 4;
    auto N = ROW_COUNT;
    auto metric_type = knowhere::metric::L2;
    auto schema = std::make_shared<Schema>();
    auto fakevec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto counter_id = schema->AddDebugField("counter", DataType::INT64);
    auto double_id = schema->AddDebugField("double", DataType::DOUBLE);
    schema->AddDebugField("nothing", DataType::INT32);
    auto str_id = schema->AddDebugField("str", DataType::VARCHAR);
    schema->AddDebugField("int8", DataType::INT8);
    schema->AddDebugField("int16", DataType::INT16);
    schema->AddDebugField("float", DataType::FLOAT);
    schema->AddDebugField("json", DataType::JSON);
    schema->AddDebugField("geometry", DataType::GEOMETRY);
    schema->AddDebugField("array", DataType::ARRAY, DataType::INT64);
    schema->set_primary_field_id(counter_id);
    auto int8_nullable_id =
        schema->AddDebugField("int8_null", DataType::INT8, true);
    auto int16_nullable_id =
        schema->AddDebugField("int16_null", DataType::INT16, true);
    auto int32_nullable_id =
        schema->AddDebugField("int32_null", DataType::INT32, true);
    auto int64_nullable_id =
        schema->AddDebugField("int64_null", DataType::INT64, true);
    auto double_nullable_id =
        schema->AddDebugField("double_null", DataType::DOUBLE, true);
    auto str_nullable_id =
        schema->AddDebugField("str_null", DataType::VARCHAR, true);
    schema->AddDebugField("float_null", DataType::FLOAT, true);

    auto dataset = DataGen(schema, N);

    auto fakevec = dataset.get_col<float>(fakevec_id);

    auto indexing = GenVecIndexing(
        N, dim, fakevec.data(), knowhere::IndexEnum::INDEX_FAISS_IVFFLAT);
    //
    auto segment = CreateSealedSegment(schema);
    Timestamp timestamp = 1000000;
    ScopedSchemaHandle handle(*schema);
    // double >= -1 AND double < 1
    auto plan_str = handle.ParseSearch("double >= -1 && double < 1",
                                       "fakevec",
                                       5,
                                       "L2",
                                       "{\"nprobe\": 10}",
                                       3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    auto num_queries = 5;
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    ASSERT_ANY_THROW(segment->Search(plan.get(), ph_group.get(), timestamp));

    segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    segment->Search(plan.get(), ph_group.get(), timestamp);

    segment->DropFieldData(fakevec_id);
    ASSERT_ANY_THROW(segment->Search(plan.get(), ph_group.get(), timestamp));

    LoadIndexInfo vec_info{};
    vec_info.field_id = fakevec_id.get();
    vec_info.index_params = GenIndexParams(indexing.get());
    SetTestIndexMetadata(vec_info, *indexing, index::families::kVectorMem);
    vec_info.field_type = indexing->ValueType();
    vec_info.index = CreateTestIndex("test", std::move(indexing));
    vec_info.index_params["metric_type"] = knowhere::metric::L2;
    segment->LoadIndex(vec_info);

    ASSERT_EQ(segment->num_chunk(fakevec_id), 1);
    ASSERT_TRUE(segment->IndexRegistrations(double_id).empty());
    ASSERT_TRUE(segment->IndexRegistrations(str_id).empty());
    auto chunk_span1 = segment->chunk_data<int64_t>(nullptr, counter_id, 0);
    auto chunk_span2 = segment->chunk_data<double>(nullptr, double_id, 0);
    auto chunk_span3 =
        segment->get_batch_views<std::string_view>(nullptr, str_id, 0, 0, N);
    auto chunk_span4 =
        segment->chunk_data<int8_t>(nullptr, int8_nullable_id, 0);
    auto chunk_span5 =
        segment->chunk_data<int16_t>(nullptr, int16_nullable_id, 0);
    auto chunk_span6 =
        segment->chunk_data<int32_t>(nullptr, int32_nullable_id, 0);
    auto chunk_span7 =
        segment->chunk_data<int64_t>(nullptr, int64_nullable_id, 0);
    auto chunk_span8 =
        segment->chunk_data<double>(nullptr, double_nullable_id, 0);
    auto chunk_span9 = segment->get_batch_views<std::string_view>(
        nullptr, str_nullable_id, 0, 0, N);

    auto ref1 = dataset.get_col<int64_t>(counter_id);
    auto ref2 = dataset.get_col<double>(double_id);
    auto ref3 = dataset.get_col(str_id)->scalars().string_data().data();
    auto ref4 = dataset.get_col<int8_t>(int8_nullable_id);
    auto ref5 = dataset.get_col<int16_t>(int16_nullable_id);
    auto ref6 = dataset.get_col<int32_t>(int32_nullable_id);
    auto ref7 = dataset.get_col<int64_t>(int64_nullable_id);
    auto ref8 = dataset.get_col<double>(double_nullable_id);
    auto ref9 =
        dataset.get_col(str_nullable_id)->scalars().string_data().data();
    auto valid4 = dataset.get_col_valid(int8_nullable_id);
    auto valid5 = dataset.get_col_valid(int16_nullable_id);
    auto valid6 = dataset.get_col_valid(int32_nullable_id);
    auto valid7 = dataset.get_col_valid(int64_nullable_id);
    auto valid8 = dataset.get_col_valid(double_nullable_id);
    auto valid9 = dataset.get_col_valid(str_nullable_id);
    ASSERT_FALSE(chunk_span1.get().validity());
    ASSERT_FALSE(chunk_span2.get().validity());
    ASSERT_FALSE(chunk_span3.get().second);
    for (int i = 0; i < N; ++i) {
        if (chunk_span1.get().is_valid(i)) {
            ASSERT_EQ(chunk_span1.get().data()[i], ref1[i]);
        }
        if (chunk_span2.get().is_valid(i)) {
            ASSERT_EQ(chunk_span2.get().data()[i], ref2[i]);
        }
        if (!chunk_span3.get().second || chunk_span3.get().second[i]) {
            ASSERT_EQ(chunk_span3.get().first[i], ref3[i]);
        }
        if (chunk_span4.get().is_valid(i)) {
            ASSERT_EQ(chunk_span4.get().data()[i], ref4[i]);
        }
        if (chunk_span5.get().is_valid(i)) {
            ASSERT_EQ(chunk_span5.get().data()[i], ref5[i]);
        }
        if (chunk_span6.get().is_valid(i)) {
            ASSERT_EQ(chunk_span6.get().data()[i], ref6[i]);
        }
        if (chunk_span7.get().is_valid(i)) {
            ASSERT_EQ(chunk_span7.get().data()[i], ref7[i]);
        }
        if (chunk_span8.get().is_valid(i)) {
            ASSERT_EQ(chunk_span8.get().data()[i], ref8[i]);
        }
        if (!chunk_span9.get().second || chunk_span9.get().second[i]) {
            ASSERT_EQ(chunk_span9.get().first[i], ref9[i]);
        }
        ASSERT_EQ(chunk_span4.get().is_valid(i), valid4[i]);
        ASSERT_EQ(chunk_span5.get().is_valid(i), valid5[i]);
        ASSERT_EQ(chunk_span6.get().is_valid(i), valid6[i]);
        ASSERT_EQ(chunk_span7.get().is_valid(i), valid7[i]);
        ASSERT_EQ(chunk_span8.get().is_valid(i), valid8[i]);
        ASSERT_EQ(chunk_span9.get().second[i], valid9[i]);
    }

    auto sr = segment->Search(plan.get(), ph_group.get(), timestamp);
    auto json = SearchResultToJson(*sr);
    std::cout << json.dump(1);
}

TEST(Sealed, ClearData) {
    milvus::exec::expression::FunctionFactory& factory =
        milvus::exec::expression::FunctionFactory::Instance();
    factory.Initialize();
    auto dim = 4;
    auto N = ROW_COUNT;
    auto metric_type = knowhere::metric::L2;
    auto schema = std::make_shared<Schema>();
    auto fakevec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto counter_id = schema->AddDebugField("counter", DataType::INT64);
    auto double_id = schema->AddDebugField("double", DataType::DOUBLE);
    schema->AddDebugField("nothing", DataType::INT32);
    auto str_id = schema->AddDebugField("str", DataType::VARCHAR);
    schema->AddDebugField("int8", DataType::INT8);
    schema->AddDebugField("int16", DataType::INT16);
    schema->AddDebugField("float", DataType::FLOAT);
    schema->AddDebugField("json", DataType::JSON);
    schema->AddDebugField("geometry", DataType::GEOMETRY);
    schema->AddDebugField("array", DataType::ARRAY, DataType::INT64);
    schema->set_primary_field_id(counter_id);

    auto dataset = DataGen(schema, N);

    auto fakevec = dataset.get_col<float>(fakevec_id);

    auto indexing = GenVecIndexing(
        N, dim, fakevec.data(), knowhere::IndexEnum::INDEX_FAISS_IVFFLAT);

    auto segment = CreateSealedSegment(schema);
    Timestamp timestamp = 1000000;
    ScopedSchemaHandle handle(*schema);
    // double >= -1 AND double < 1
    auto plan_str = handle.ParseSearch("double >= -1 && double < 1",
                                       "fakevec",
                                       5,
                                       "L2",
                                       "{\"nprobe\": 10}",
                                       3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    auto num_queries = 5;
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    ASSERT_ANY_THROW(segment->Search(plan.get(), ph_group.get(), timestamp));

    segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    segment->Search(plan.get(), ph_group.get(), timestamp);

    segment->DropFieldData(fakevec_id);
    ASSERT_ANY_THROW(segment->Search(plan.get(), ph_group.get(), timestamp));

    LoadIndexInfo vec_info{};
    vec_info.field_id = fakevec_id.get();
    vec_info.index_params = GenIndexParams(indexing.get());
    SetTestIndexMetadata(vec_info, *indexing, index::families::kVectorMem);
    vec_info.field_type = indexing->ValueType();
    vec_info.index = CreateTestIndex("test", std::move(indexing));
    vec_info.index_params["metric_type"] = knowhere::metric::L2;
    segment->LoadIndex(vec_info);

    ASSERT_EQ(segment->num_chunk(fakevec_id), 1);
    ASSERT_TRUE(segment->IndexRegistrations(double_id).empty());
    ASSERT_TRUE(segment->IndexRegistrations(str_id).empty());
    auto chunk_span1 = segment->chunk_data<int64_t>(nullptr, counter_id, 0);
    auto chunk_span2 = segment->chunk_data<double>(nullptr, double_id, 0);
    auto chunk_span3 =
        segment->get_batch_views<std::string_view>(nullptr, str_id, 0, 0, N);
    auto ref1 = dataset.get_col<int64_t>(counter_id);
    auto ref2 = dataset.get_col<double>(double_id);
    auto ref3 = dataset.get_col(str_id)->scalars().string_data().data();
    ASSERT_FALSE(chunk_span3.get().second);
    for (int i = 0; i < N; ++i) {
        ASSERT_EQ(chunk_span1.get()[i], ref1[i]);
        ASSERT_EQ(chunk_span2.get()[i], ref2[i]);
        ASSERT_EQ(chunk_span3.get().first[i], ref3[i]);
    }

    auto sr = segment->Search(plan.get(), ph_group.get(), timestamp);
    auto json = SearchResultToJson(*sr);
    std::cout << json.dump(1);

    auto sealed_segment = (ChunkedSegmentSealedImpl*)segment.get();
    sealed_segment->ClearData();
    ASSERT_EQ(sealed_segment->get_row_count(), 0);
    ASSERT_EQ(sealed_segment->get_real_count(), 0);
    ASSERT_ANY_THROW(segment->Search(plan.get(), ph_group.get(), timestamp));
}

TEST(Sealed, LoadFieldDataMmap) {
    auto dim = 4;
    auto N = ROW_COUNT;
    auto metric_type = knowhere::metric::L2;
    auto schema = std::make_shared<Schema>();
    auto fakevec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto counter_id = schema->AddDebugField("counter", DataType::INT64);
    auto double_id = schema->AddDebugField("double", DataType::DOUBLE);
    schema->AddDebugField("nothing", DataType::INT32);
    auto str_id = schema->AddDebugField("str", DataType::VARCHAR);
    schema->AddDebugField("int8", DataType::INT8);
    schema->AddDebugField("int16", DataType::INT16);
    schema->AddDebugField("float", DataType::FLOAT);
    schema->AddDebugField("json", DataType::JSON);
    schema->AddDebugField("geometry", DataType::GEOMETRY);
    schema->AddDebugField("array", DataType::ARRAY, DataType::INT64);
    schema->set_primary_field_id(counter_id);

    auto dataset = DataGen(schema, N);

    auto fakevec = dataset.get_col<float>(fakevec_id);

    auto indexing = GenVecIndexing(
        N, dim, fakevec.data(), knowhere::IndexEnum::INDEX_FAISS_IVFFLAT);

    auto segment = CreateSealedSegment(schema);
    Timestamp timestamp = 1000000;
    ScopedSchemaHandle handle(*schema);
    // double >= -1 AND double < 1
    auto plan_str = handle.ParseSearch("double >= -1 && double < 1",
                                       "fakevec",
                                       5,
                                       "L2",
                                       "{\"nprobe\": 10}",
                                       3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    auto num_queries = 5;
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    ASSERT_ANY_THROW(segment->Search(plan.get(), ph_group.get(), timestamp));

    segment = CreateSealedWithFieldDataLoaded(schema, dataset, true);
    segment->Search(plan.get(), ph_group.get(), timestamp);

    segment->DropFieldData(fakevec_id);
    ASSERT_ANY_THROW(segment->Search(plan.get(), ph_group.get(), timestamp));

    LoadIndexInfo vec_info{};
    vec_info.field_id = fakevec_id.get();
    vec_info.index_params = GenIndexParams(indexing.get());
    SetTestIndexMetadata(vec_info, *indexing, index::families::kVectorMem);
    vec_info.field_type = indexing->ValueType();
    vec_info.index = CreateTestIndex("test", std::move(indexing));
    vec_info.index_params["metric_type"] = knowhere::metric::L2;
    segment->LoadIndex(vec_info);

    ASSERT_EQ(segment->num_chunk(fakevec_id), 1);
    ASSERT_TRUE(segment->IndexRegistrations(double_id).empty());
    ASSERT_TRUE(segment->IndexRegistrations(str_id).empty());
    auto chunk_span1 = segment->chunk_data<int64_t>(nullptr, counter_id, 0);
    auto chunk_span2 = segment->chunk_data<double>(nullptr, double_id, 0);
    auto chunk_span3 =
        segment->get_batch_views<std::string_view>(nullptr, str_id, 0, 0, N);
    auto ref1 = dataset.get_col<int64_t>(counter_id);
    auto ref2 = dataset.get_col<double>(double_id);
    auto ref3 = dataset.get_col(str_id)->scalars().string_data().data();
    ASSERT_FALSE(chunk_span3.get().second);
    for (int i = 0; i < N; ++i) {
        ASSERT_EQ(chunk_span1.get()[i], ref1[i]);
        ASSERT_EQ(chunk_span2.get()[i], ref2[i]);
        ASSERT_EQ(chunk_span3.get().first[i], ref3[i]);
    }

    auto sr = segment->Search(plan.get(), ph_group.get(), timestamp);
    auto json = SearchResultToJson(*sr);
    std::cout << json.dump(1);
}

TEST(Sealed, LoadPkScalarIndex) {
    size_t N = ROW_COUNT;
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("counter", DataType::INT64);
    schema->AddDebugField("nothing", DataType::INT32);
    schema->set_primary_field_id(pk_id);

    auto dataset = DataGen(schema, N);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    LoadIndexInfo pk_index{};
    pk_index.field_id = pk_id.get();
    pk_index.field_type = DataType::INT64;
    pk_index.index_params["index_type"] = "STL_SORT";
    auto pk_data = dataset.get_col<int64_t>(pk_id);
    auto index = GenScalarIndexing<int64_t>(N, pk_data.data());
    pk_index.index_params = GenIndexParams(index.get());
    SetTestIndexMetadata(pk_index, *index, index::families::kSort);
    pk_index.index = CreateTestIndex("test", std::move(index));
    segment->LoadIndex(pk_index);
}

TEST(Sealed, LoadScalarIndex) {
    auto dim = 4;
    size_t N = ROW_COUNT;
    auto metric_type = knowhere::metric::L2;
    auto schema = std::make_shared<Schema>();
    auto fakevec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto counter_id = schema->AddDebugField("counter", DataType::INT64);
    auto double_id = schema->AddDebugField("double", DataType::DOUBLE);
    auto nothing_id = schema->AddDebugField("nothing", DataType::INT32);
    schema->set_primary_field_id(counter_id);

    auto dataset = DataGen(schema, N);

    auto fakevec = dataset.get_col<float>(fakevec_id);

    auto indexing = GenVecIndexing(
        N, dim, fakevec.data(), knowhere::IndexEnum::INDEX_FAISS_IVFFLAT);

    Timestamp timestamp = 1000000;
    ScopedSchemaHandle handle(*schema);
    // double >= -1 AND double < 1
    auto plan_str = handle.ParseSearch("double >= -1 && double < 1",
                                       "fakevec",
                                       5,
                                       "L2",
                                       "{\"nprobe\": 10}",
                                       3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    auto num_queries = 5;
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    auto segment = CreateSealedWithFieldDataLoaded(
        schema,
        dataset,
        false,
        GetExcludedFieldIds(schema, {{0, 1, counter_id.get()}}));

    LoadIndexInfo vec_info{};
    vec_info.field_id = fakevec_id.get();
    vec_info.field_type = DataType::VECTOR_FLOAT;
    vec_info.index_params = GenIndexParams(indexing.get());
    SetTestIndexMetadata(vec_info, *indexing, index::families::kVectorMem);
    vec_info.index = CreateTestIndex("test", std::move(indexing));
    vec_info.index_params["metric_type"] = knowhere::metric::L2;
    segment->LoadIndex(vec_info);

    LoadIndexInfo counter_index{};
    counter_index.field_id = counter_id.get();
    counter_index.field_type = DataType::INT64;
    counter_index.index_params["index_type"] = "STL_SORT";
    auto counter_data = dataset.get_col<int64_t>(counter_id);
    auto index = GenScalarIndexing<int64_t>(N, counter_data.data());
    counter_index.index_params = GenIndexParams(index.get());
    SetTestIndexMetadata(counter_index, *index, index::families::kSort);
    counter_index.index = CreateTestIndex("test", std::move(index));
    segment->LoadIndex(counter_index);

    LoadIndexInfo double_index{};
    double_index.field_id = double_id.get();
    double_index.field_type = DataType::DOUBLE;
    double_index.index_params["index_type"] = "STL_SORT";
    auto double_data = dataset.get_col<double>(double_id);
    auto temp1 = GenScalarIndexing<double>(N, double_data.data());
    double_index.index_params = GenIndexParams(temp1.get());
    SetTestIndexMetadata(double_index, *temp1, index::families::kSort);
    double_index.index = CreateTestIndex("test", std::move(temp1));
    segment->LoadIndex(double_index);

    LoadIndexInfo nothing_index{};
    nothing_index.field_id = nothing_id.get();
    nothing_index.field_type = DataType::INT32;
    nothing_index.index_params["index_type"] = "STL_SORT";
    auto nothing_data = dataset.get_col<int32_t>(nothing_id);
    auto temp2 = GenScalarIndexing<int32_t>(N, nothing_data.data());
    nothing_index.index_params = GenIndexParams(temp2.get());
    SetTestIndexMetadata(nothing_index, *temp2, index::families::kSort);
    nothing_index.index = CreateTestIndex("test", std::move(temp2));
    segment->LoadIndex(nothing_index);

    auto sr = segment->Search(plan.get(),
                              ph_group.get(),
                              timestamp,
                              folly::CancellationToken(),
                              0,
                              100000);
    auto json = SearchResultToJson(*sr);
    std::cout << json.dump(1);
}

TEST(Sealed, BulkSubscriptSkipsReaderCreationWhenIndexHasNoRawData) {
    size_t N = ROW_COUNT;
    auto schema = std::make_shared<Schema>();
    auto counter_id = schema->AddDebugField("counter", DataType::INT64);
    auto double_id = schema->AddDebugField("double", DataType::DOUBLE);
    schema->set_primary_field_id(counter_id);

    auto dataset = DataGen(schema, N);
    auto double_col = dataset.get_col<double>(double_id);

    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    // Load a scalar index whose metadata reports no raw data (as INVERTED
    // does). ContextObservingIndex records the OpContext when a reader is
    // actually materialized, so we can assert bulk_subscript never creates one.
    auto index = BuildTestScalarIndex<double>(
        index::families::kInverted, N, double_col.data());
    milvus::OpContext* observed_ctx = nullptr;
    LoadIndexInfo load_info{};
    load_info.field_id = double_id.get();
    load_info.field_type = DataType::DOUBLE;
    load_info.index_params =
        GenIndexParams(index.get(), index::families::kInverted);
    load_info.load_resource_request.emplace();
    load_info.load_resource_request->has_raw_data = false;
    SetTestIndexMetadata(load_info, *index, index::families::kInverted);
    load_info.index = CreateTestIndex("test", std::move(index), &observed_ctx);
    segment->LoadIndex(load_info);
    ASSERT_TRUE(segment->HasIndex(double_id));

    std::vector<int64_t> seg_offsets(N);
    for (int64_t i = 0; i < static_cast<int64_t>(N); i++) {
        seg_offsets[i] = i;
    }

    milvus::OpContext op_ctx;
    auto field_data =
        segment->bulk_subscript(&op_ctx, double_id, seg_offsets.data(), N);

    // Values must be read from the raw column, unchanged.
    ASSERT_TRUE(field_data->has_scalars());
    ASSERT_TRUE(field_data->scalars().has_double_data());
    ASSERT_EQ(field_data->scalars().double_data().data_size(),
              static_cast<int>(N));
    for (size_t i = 0; i < N; i++) {
        ASSERT_EQ(field_data->scalars().double_data().data(i), double_col[i]);
    }
    // The index carries no raw data: bulk_subscript must fall back to the raw
    // column without pinning (and thus materializing) the index.
    ASSERT_EQ(observed_ctx, nullptr);
}

TEST(Sealed, Delete) {
    auto dim = 4;
    auto N = 10;
    auto metric_type = knowhere::metric::L2;
    auto schema = std::make_shared<Schema>();
    auto fakevec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto counter_id = schema->AddDebugField("counter", DataType::INT64);
    schema->AddDebugField("double", DataType::DOUBLE);
    schema->AddDebugField("nothing", DataType::INT32);
    schema->set_primary_field_id(counter_id);

    auto dataset = DataGen(schema, N);

    auto fakevec = dataset.get_col<float>(fakevec_id);

    auto segment = CreateSealedSegment(schema);
    Timestamp timestamp = 1000000;
    ScopedSchemaHandle handle(*schema);
    // double >= -1 AND double < 1
    auto plan_str = handle.ParseSearch("double >= -1 && double < 1",
                                       "fakevec",
                                       5,
                                       "L2",
                                       "{\"nprobe\": 10}",
                                       3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    auto num_queries = 5;
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    ASSERT_ANY_THROW(segment->Search(plan.get(), ph_group.get(), timestamp));

    segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    int64_t row_count = 5;
    std::vector<idx_t> pks{1, 2, 3, 4, 5};
    auto ids = std::make_unique<IdArray>();
    ids->mutable_int_id()->mutable_data()->Add(pks.begin(), pks.end());
    std::vector<Timestamp> timestamps_del{10, 10, 10, 10, 10};

    LoadDeletedRecordInfo info = {timestamps_del.data(), ids.get(), row_count};
    segment->LoadDeletedRecord(info);

    BitsetType bitset(N, false);
    auto bitset_view = BitsetTypeView(bitset);
    segment->mask_with_delete(bitset_view, 10, 11);
    ASSERT_EQ(bitset.count(), pks.size());

    int64_t new_count = 3;
    std::vector<idx_t> new_pks{6, 7, 8};
    auto new_ids = std::make_unique<IdArray>();
    new_ids->mutable_int_id()->mutable_data()->Add(new_pks.begin(),
                                                   new_pks.end());
    std::vector<idx_t> new_timestamps{10, 10, 10};
    segment->Delete(new_count,
                    new_ids.get(),
                    reinterpret_cast<const Timestamp*>(new_timestamps.data()));
}

TEST(Sealed, OverlapDelete) {
    auto dim = 4;
    auto N = 10;
    auto metric_type = knowhere::metric::L2;
    auto schema = std::make_shared<Schema>();
    auto fakevec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto counter_id = schema->AddDebugField("counter", DataType::INT64);
    schema->AddDebugField("double", DataType::DOUBLE);
    schema->AddDebugField("nothing", DataType::INT32);
    schema->set_primary_field_id(counter_id);

    auto dataset = DataGen(schema, N);

    auto fakevec = dataset.get_col<float>(fakevec_id);

    auto segment = CreateSealedSegment(schema);
    Timestamp timestamp = 1000000;
    ScopedSchemaHandle handle(*schema);
    // double >= -1 AND double < 1
    auto plan_str = handle.ParseSearch("double >= -1 && double < 1",
                                       "fakevec",
                                       5,
                                       "L2",
                                       "{\"nprobe\": 10}",
                                       3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    auto num_queries = 5;
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    ASSERT_ANY_THROW(segment->Search(plan.get(), ph_group.get(), timestamp));

    segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    int64_t row_count = 5;
    std::vector<idx_t> pks{1, 2, 3, 4, 5};
    auto ids = std::make_unique<IdArray>();
    ids->mutable_int_id()->mutable_data()->Add(pks.begin(), pks.end());
    std::vector<Timestamp> timestamps_del{10, 10, 10, 10, 10};

    LoadDeletedRecordInfo info = {timestamps_del.data(), ids.get(), row_count};
    segment->LoadDeletedRecord(info);
    ASSERT_EQ(segment->get_deleted_count(), pks.size())
        << "deleted_count=" << segment->get_deleted_count()
        << " pks_count=" << pks.size() << std::endl;

    // Load overlapping delete records
    row_count += 3;
    pks.insert(pks.end(), {6, 7, 8});
    auto new_ids = std::make_unique<IdArray>();
    new_ids->mutable_int_id()->mutable_data()->Add(pks.begin(), pks.end());
    timestamps_del.insert(timestamps_del.end(), {11, 11, 11});
    LoadDeletedRecordInfo overlap_info = {
        timestamps_del.data(), new_ids.get(), row_count};
    segment->LoadDeletedRecord(overlap_info);
    // NOTE: need to change delete timestamp, so not to hit the cache
    ASSERT_EQ(segment->get_deleted_count(), pks.size())
        << "deleted_count=" << segment->get_deleted_count()
        << " pks_count=" << pks.size() << std::endl;
    BitsetType bitset(N, false);
    auto bitset_view = BitsetTypeView(bitset);
    segment->mask_with_delete(bitset_view, 10, 12);
    ASSERT_EQ(bitset.count(), pks.size())
        << "bitset_count=" << bitset.count() << " pks_count=" << pks.size()
        << std::endl;
}

auto
GenMaxFloatVecs(int N, int dim) {
    std::vector<float> vecs;
    for (int i = 0; i < N; i++) {
        for (int j = 0; j < dim; j++) {
            vecs.push_back(std::numeric_limits<float>::max());
        }
    }
    return vecs;
}

auto
GenRandomFloatVecs(int N, int dim) {
    std::vector<float> vecs;
    srand(time(NULL));
    for (int i = 0; i < N; i++) {
        for (int j = 0; j < dim; j++) {
            vecs.push_back(static_cast<float>(rand()) /
                           static_cast<float>(RAND_MAX));
        }
    }
    return vecs;
}

auto
GenQueryVecs(int N, int dim) {
    std::vector<float> vecs;
    for (int i = 0; i < N; i++) {
        for (int j = 0; j < dim; j++) {
            vecs.push_back(1);
        }
    }
    return vecs;
}

TEST(Sealed, BF) {
    auto schema = std::make_shared<Schema>();
    auto dim = 4;
    auto metric_type = "L2";
    auto fake_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto i64_fid = schema->AddDebugField("counter", DataType::INT64);
    schema->set_primary_field_id(i64_fid);

    size_t N = 100000;

    auto dataset = DataGen(schema, N);
    std::cout << fake_id.get() << std::endl;
    auto segment = CreateSealedWithFieldDataLoaded(
        schema, dataset, false, {fake_id.get()});

    auto vec_data = GenRandomFloatVecs(N, dim);
    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, false, dim);
    field_data->FillFieldData(vec_data.data(), N);
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                    kPartitionID,
                                                    kSegmentID,
                                                    fake_id.get(),
                                                    {field_data},
                                                    cm);

    segment->LoadFieldData(load_info);

    auto topK = 1;
    ScopedSchemaHandle handle(*schema);
    auto plan_str =
        handle.ParseSearch("", "fakevec", topK, "L2", "{\"nprobe\": 10}");
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());

    auto num_queries = 10;
    auto query = GenQueryVecs(num_queries, dim);
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, query);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    auto result = segment->Search(plan.get(), ph_group.get(), MAX_TIMESTAMP);
    auto ves = SearchResultToVector(*result);
    // first: offset, second: distance
    EXPECT_GE(ves[0].first, 0);
    EXPECT_LE(ves[0].first, N);
    EXPECT_LE(ves[0].second, dim);
}

TEST(Sealed, BF_Overflow) {
    auto schema = std::make_shared<Schema>();
    auto dim = 4;
    auto metric_type = "L2";
    auto fake_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto i64_fid = schema->AddDebugField("counter", DataType::INT64);
    schema->set_primary_field_id(i64_fid);

    size_t N = 10;

    auto dataset = DataGen(schema, N);
    auto segment = CreateSealedWithFieldDataLoaded(
        schema,
        dataset,
        false,
        GetExcludedFieldIds(schema, {0, 1, i64_fid.get()}));

    auto vec_data = GenMaxFloatVecs(N, dim);
    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, false, dim);
    field_data->FillFieldData(vec_data.data(), N);
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto vec_load_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                        kPartitionID,
                                                        kSegmentID,
                                                        fake_id.get(),
                                                        {field_data},
                                                        cm);
    segment->LoadFieldData(vec_load_info);

    auto topK = 1;
    ScopedSchemaHandle handle(*schema);
    auto plan_str =
        handle.ParseSearch("", "fakevec", topK, "L2", "{\"nprobe\": 10}");
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());

    auto num_queries = 10;
    auto query = GenQueryVecs(num_queries, dim);
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, query);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    auto result = segment->Search(plan.get(), ph_group.get(), MAX_TIMESTAMP);
    auto ves = SearchResultToVector(*result);
    for (int i = 0; i < num_queries; ++i) {
        EXPECT_EQ(ves[i].first, -1);
    }
}

TEST(Sealed, DeleteCount) {
    {
        auto schema = std::make_shared<Schema>();
        auto pk = schema->AddDebugField("pk", DataType::INT64);
        schema->set_primary_field_id(pk);
        // empty segment
        size_t N = 10;

        auto dataset = DataGen(schema, N);
        auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

        int64_t c = 10;
        ASSERT_EQ(segment->get_deleted_count(), 0);

        Timestamp begin_ts = 100;
        auto tss = GenTss(c, begin_ts);
        auto pks = GenPKs(c, N);
        auto status = segment->Delete(c, pks.get(), tss.data());
        ASSERT_TRUE(status.ok());

        ASSERT_EQ(segment->get_deleted_count(), 0);
    }
    {
        auto schema = std::make_shared<Schema>();
        auto pk = schema->AddDebugField("pk", DataType::INT64);
        schema->set_primary_field_id(pk);

        int64_t c = 10;
        auto dataset = DataGen(schema, c);
        auto pks = dataset.get_col<int64_t>(pk);
        auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

        auto iter = std::max_element(pks.begin(), pks.end());
        auto delete_pks = GenPKs(c, *iter);
        Timestamp begin_ts = 100;
        auto tss = GenTss(c, begin_ts);
        auto status = segment->Delete(c, delete_pks.get(), tss.data());
        ASSERT_TRUE(status.ok());

        // 9 of element should be filtered.
        auto cnt = segment->get_deleted_count();
        ASSERT_EQ(cnt, 1);
    }
}

TEST(Sealed, RealCount) {
    milvus::exec::expression::FunctionFactory& factory =
        milvus::exec::expression::FunctionFactory::Instance();
    factory.Initialize();
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto segment = CreateSealedSegment(schema);

    ASSERT_EQ(0, segment->get_real_count());

    int64_t c = 10;
    auto dataset = DataGen(schema, c);
    auto pks = dataset.get_col<int64_t>(pk);
    segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    // no delete.
    ASSERT_EQ(c, segment->get_real_count());

    // delete half.
    auto half = c / 2;
    auto del_ids1 = GenPKs(pks.begin(), pks.begin() + half);
    auto del_tss1 = GenTss(half, c);
    auto status = segment->Delete(half, del_ids1.get(), del_tss1.data());
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(c - half, segment->get_real_count());

    // delete duplicate.
    auto del_tss2 = GenTss(half, c + half);
    status = segment->Delete(half, del_ids1.get(), del_tss2.data());
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(c - half, segment->get_real_count());

    // delete all.
    auto del_ids3 = GenPKs(pks.begin(), pks.end());
    auto del_tss3 = GenTss(c, c + half * 2);
    status = segment->Delete(c, del_ids3.get(), del_tss3.data());
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(0, segment->get_real_count());
}

// Test for DeletedRecord atomic snapshot optimization fast path
// When query_timestamp >= max_delete_timestamp, we can directly use the snapshot bitset
TEST(Sealed, DeleteSnapshotOptimizationFastPath) {
    // Save original value and ensure optimization is enabled
    bool original_value = ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION.load();
    ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION.store(true);

    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);

    int64_t N = 100;
    auto dataset = DataGen(schema, N);
    auto pks = dataset.get_col<int64_t>(pk);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    // Delete some records with timestamps
    int64_t delete_count = 10;
    auto del_ids = GenPKs(pks.begin(), pks.begin() + delete_count);
    Timestamp delete_ts = 1000;
    auto del_tss = GenTss(delete_count, delete_ts);
    auto status = segment->Delete(delete_count, del_ids.get(), del_tss.data());
    ASSERT_TRUE(status.ok());

    // Query with timestamp >= max_delete_ts should use fast path
    BitsetType bitset1(N, false);
    auto bitset_view1 = BitsetTypeView(bitset1);
    Timestamp query_ts_fast =
        delete_ts + delete_count + 100;  // >= max_delete_ts
    segment->mask_with_delete(bitset_view1, N, query_ts_fast);
    ASSERT_EQ(bitset1.count(), delete_count);

    // Query with timestamp < max_delete_ts should use slow path
    BitsetType bitset2(N, false);
    auto bitset_view2 = BitsetTypeView(bitset2);
    Timestamp query_ts_slow =
        delete_ts + 5;  // < max_delete_ts, covers some but not all
    segment->mask_with_delete(bitset_view2, N, query_ts_slow);
    // Should have fewer deletions visible since query_ts is in the middle
    ASSERT_LT(bitset2.count(), delete_count);
    ASSERT_GT(bitset2.count(), 0);

    // Restore original value
    ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION.store(original_value);
}

// Test for DeletedRecord atomic snapshot optimization disabled
TEST(Sealed, DeleteSnapshotOptimizationDisabled) {
    // Save original value and disable optimization
    bool original_value = ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION.load();
    ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION.store(false);

    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);

    int64_t N = 100;
    auto dataset = DataGen(schema, N);
    auto pks = dataset.get_col<int64_t>(pk);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    // Delete some records
    int64_t delete_count = 10;
    auto del_ids = GenPKs(pks.begin(), pks.begin() + delete_count);
    Timestamp delete_ts = 1000;
    auto del_tss = GenTss(delete_count, delete_ts);
    auto status = segment->Delete(delete_count, del_ids.get(), del_tss.data());
    ASSERT_TRUE(status.ok());

    // Query should still work correctly via slow path
    BitsetType bitset(N, false);
    auto bitset_view = BitsetTypeView(bitset);
    Timestamp query_ts = delete_ts + delete_count + 100;
    segment->mask_with_delete(bitset_view, N, query_ts);
    ASSERT_EQ(bitset.count(), delete_count);

    // Restore original value
    ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION.store(original_value);
}

// Test for multiple sequential deletes updating snapshot correctly
TEST(Sealed, DeleteSnapshotMultipleDeletes) {
    bool original_value = ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION.load();
    ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION.store(true);

    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);

    int64_t N = 100;
    auto dataset = DataGen(schema, N);
    auto pks = dataset.get_col<int64_t>(pk);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    // First batch of deletes
    int64_t delete_count1 = 5;
    auto del_ids1 = GenPKs(pks.begin(), pks.begin() + delete_count1);
    Timestamp delete_ts1 = 1000;
    auto del_tss1 = GenTss(delete_count1, delete_ts1);
    auto status =
        segment->Delete(delete_count1, del_ids1.get(), del_tss1.data());
    ASSERT_TRUE(status.ok());

    // Query after first delete batch
    BitsetType bitset1(N, false);
    auto bitset_view1 = BitsetTypeView(bitset1);
    Timestamp query_ts1 = delete_ts1 + delete_count1 + 100;
    segment->mask_with_delete(bitset_view1, N, query_ts1);
    ASSERT_EQ(bitset1.count(), delete_count1);

    // Second batch of deletes
    int64_t delete_count2 = 5;
    auto del_ids2 = GenPKs(pks.begin() + delete_count1,
                           pks.begin() + delete_count1 + delete_count2);
    Timestamp delete_ts2 = 2000;
    auto del_tss2 = GenTss(delete_count2, delete_ts2);
    status = segment->Delete(delete_count2, del_ids2.get(), del_tss2.data());
    ASSERT_TRUE(status.ok());

    // Query after second delete batch - should see all deletes
    BitsetType bitset2(N, false);
    auto bitset_view2 = BitsetTypeView(bitset2);
    Timestamp query_ts2 = delete_ts2 + delete_count2 + 100;
    segment->mask_with_delete(bitset_view2, N, query_ts2);
    ASSERT_EQ(bitset2.count(), delete_count1 + delete_count2);

    // Query with timestamp between batches - should only see first batch
    BitsetType bitset3(N, false);
    auto bitset_view3 = BitsetTypeView(bitset3);
    Timestamp query_ts_between =
        delete_ts1 + delete_count1 + 50;  // Between batch1 and batch2
    segment->mask_with_delete(bitset_view3, N, query_ts_between);
    ASSERT_EQ(bitset3.count(), delete_count1);

    ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION.store(original_value);
}

TEST(Sealed, GetVector) {
    auto dim = 4;
    auto N = ROW_COUNT;
    auto metric_type = knowhere::metric::L2;
    auto schema = std::make_shared<Schema>();
    auto fakevec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto counter_id = schema->AddDebugField("counter", DataType::INT64);
    schema->AddDebugField("int8", DataType::INT8);
    schema->AddDebugField("int16", DataType::INT16);
    schema->AddDebugField("float", DataType::FLOAT);
    schema->set_primary_field_id(counter_id);

    auto dataset = DataGen(schema, N);

    auto fakevec = dataset.get_col<float>(fakevec_id);

    auto indexing = GenVecIndexing(
        N, dim, fakevec.data(), knowhere::IndexEnum::INDEX_FAISS_IVFFLAT);

    auto segment_sealed = CreateSealedSegment(schema);

    LoadIndexInfo vec_info{};
    vec_info.field_id = fakevec_id.get();
    vec_info.index_params = GenIndexParams(indexing.get());
    SetTestIndexMetadata(vec_info, *indexing, index::families::kVectorMem);
    vec_info.field_type = indexing->ValueType();
    vec_info.index = CreateTestIndex("test", std::move(indexing));
    vec_info.index_params["metric_type"] = knowhere::metric::L2;
    segment_sealed->LoadIndex(vec_info);

    auto segment =
        dynamic_cast<ChunkedSegmentSealedImpl*>(segment_sealed.get());

    auto has = segment->HasRawData(vec_info.field_id);
    EXPECT_TRUE(has);

    auto ids_ds = GenRandomIds(N);
    auto result = segment->get_vector(nullptr, fakevec_id, ids_ds->GetIds(), N);

    auto vector = result.get()->mutable_vectors()->float_vector().data();
    EXPECT_TRUE(vector.size() == fakevec.size());
    for (size_t i = 0; i < N; ++i) {
        auto id = ids_ds->GetIds()[i];
        for (size_t j = 0; j < dim; ++j) {
            EXPECT_TRUE(vector[i * dim + j] == fakevec[id * dim + j]);
        }
    }
}

TEST(Sealed, LoadArrayFieldData) {
    auto dim = 4;
    auto N = 10;
    auto metric_type = knowhere::metric::L2;
    auto schema = std::make_shared<Schema>();
    auto fakevec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto counter_id = schema->AddDebugField("counter", DataType::INT64);
    auto array_id =
        schema->AddDebugField("array", DataType::ARRAY, DataType::INT64);
    schema->set_primary_field_id(counter_id);

    auto dataset = DataGen(schema, N);
    auto fakevec = dataset.get_col<float>(fakevec_id);
    auto segment = CreateSealedSegment(schema);

    ScopedSchemaHandle handle(*schema);
    // array contains 1
    auto plan_str = handle.ParseSearch(
        "array_contains(array, 1)", "fakevec", 5, "L2", "{\"nprobe\": 10}", 3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    auto num_queries = 5;
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    segment->Search(plan.get(), ph_group.get(), MAX_TIMESTAMP);

    auto ids_ds = GenRandomIds(N);
    auto s = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    auto int64_result =
        s->bulk_subscript(nullptr, array_id, ids_ds->GetIds(), N);
    auto result_count = int64_result->scalars().array_data().data().size();
    ASSERT_EQ(result_count, N);
}

TEST(Sealed, LoadArrayFieldDataWhenIndexHasRawData) {
    auto dim = 4;
    auto N = 10;
    auto metric_type = knowhere::metric::L2;
    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto counter_id = schema->AddDebugField("counter", DataType::INT64);
    auto array_id =
        schema->AddDebugField("array", DataType::ARRAY, DataType::INT64);
    schema->set_primary_field_id(counter_id);

    auto dataset = DataGen(schema, N);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    auto counter_data = dataset.get_col<int64_t>(counter_id);
    auto indexing = GenScalarIndexing<int64_t>(N, counter_data.data());

    LoadIndexInfo array_index{};
    array_index.field_id = array_id.get();
    array_index.field_type = DataType::ARRAY;
    array_index.element_type = DataType::INT64;
    array_index.index_params = GenIndexParams(indexing.get());
    LoadResourceRequest request{};
    request.has_raw_data = true;
    array_index.load_resource_request = request;
    SetTestIndexMetadata(array_index, *indexing, index::families::kSort);
    array_index.index = CreateTestIndex("array_raw_index", std::move(indexing));
    segment->LoadIndex(array_index);

    auto ids_ds = GenRandomIds(N);
    auto s = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    auto array_result =
        s->bulk_subscript(nullptr, array_id, ids_ds->GetIds(), N);
    ASSERT_EQ(array_result->type(), proto::schema::DataType::Array);
    ASSERT_EQ(array_result->scalars().array_data().data_size(), N);
}

TEST(Sealed, LoadArrayFieldDataWithMMap) {
    auto dim = 4;
    auto N = ROW_COUNT;
    auto metric_type = knowhere::metric::L2;
    auto schema = std::make_shared<Schema>();
    auto fakevec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto counter_id = schema->AddDebugField("counter", DataType::INT64);
    schema->AddDebugField("array", DataType::ARRAY, DataType::INT64);
    schema->set_primary_field_id(counter_id);

    auto dataset = DataGen(schema, N);
    auto fakevec = dataset.get_col<float>(fakevec_id);
    auto segment = CreateSealedSegment(schema);

    ScopedSchemaHandle handle(*schema);
    // array contains 1
    auto plan_str = handle.ParseSearch(
        "array_contains(array, 1)", "fakevec", 5, "L2", "{\"nprobe\": 10}", 3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
    auto num_queries = 5;
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    segment = CreateSealedWithFieldDataLoaded(schema, dataset, true);
    segment->Search(plan.get(), ph_group.get(), MAX_TIMESTAMP);
}

TEST(Sealed, QueryAllFields) {
    auto schema = std::make_shared<Schema>();
    auto metric_type = knowhere::metric::L2;
    auto dim = 4;
    auto bool_field = schema->AddDebugField("bool", DataType::BOOL);
    auto int8_field = schema->AddDebugField("int8", DataType::INT8);
    auto int16_field = schema->AddDebugField("int16", DataType::INT16);
    auto int32_field = schema->AddDebugField("int32", DataType::INT32);
    auto int64_field = schema->AddDebugField("int64", DataType::INT64);
    auto float_field = schema->AddDebugField("float", DataType::FLOAT);
    auto double_field = schema->AddDebugField("double", DataType::DOUBLE);
    auto varchar_field = schema->AddDebugField("varchar", DataType::VARCHAR);
    auto json_field = schema->AddDebugField("json", DataType::JSON);
    auto geometry_field = schema->AddDebugField("geometry", DataType::GEOMETRY);
    auto int_array_field =
        schema->AddDebugField("int_array", DataType::ARRAY, DataType::INT8);
    auto long_array_field =
        schema->AddDebugField("long_array", DataType::ARRAY, DataType::INT64);
    auto bool_array_field =
        schema->AddDebugField("bool_array", DataType::ARRAY, DataType::BOOL);
    auto string_array_field = schema->AddDebugField(
        "string_array", DataType::ARRAY, DataType::VARCHAR);
    auto double_array_field = schema->AddDebugField(
        "double_array", DataType::ARRAY, DataType::DOUBLE);
    auto float_array_field =
        schema->AddDebugField("float_array", DataType::ARRAY, DataType::FLOAT);
    auto vec = schema->AddDebugField(
        "embeddings", DataType::VECTOR_FLOAT, dim, metric_type);
    auto float16_vec = schema->AddDebugField(
        "float16_vec", DataType::VECTOR_FLOAT16, dim, metric_type);
    auto bfloat16_vec = schema->AddDebugField(
        "bfloat16_vec", DataType::VECTOR_BFLOAT16, dim, metric_type);
    auto int8_vec = schema->AddDebugField(
        "int8_vec", DataType::VECTOR_INT8, dim, metric_type);
    schema->set_primary_field_id(int64_field);

    std::map<std::string, std::string> index_params = {
        {"index_type", "IVF_FLAT"},
        {"metric_type", metric_type},
        {"nlist", "128"}};
    std::map<std::string, std::string> type_params = {
        {"dim", std::to_string(dim)}};
    FieldIndexMeta fieldIndexMeta(
        vec, std::move(index_params), std::move(type_params));
    std::map<FieldId, FieldIndexMeta> filedMap = {{vec, fieldIndexMeta}};
    IndexMetaPtr metaPtr =
        std::make_shared<CollectionIndexMeta>(100000, std::move(filedMap));
    auto segment_sealed = CreateSealedSegment(schema, metaPtr);
    auto segment =
        dynamic_cast<ChunkedSegmentSealedImpl*>(segment_sealed.get());

    int64_t dataset_size = 1000;
    auto dataset = DataGen(schema, dataset_size);
    segment_sealed = CreateSealedWithFieldDataLoaded(schema, dataset);
    segment = dynamic_cast<ChunkedSegmentSealedImpl*>(segment_sealed.get());

    auto bool_values = dataset.get_col<bool>(bool_field);
    auto int8_values = dataset.get_col<int8_t>(int8_field);
    auto int16_values = dataset.get_col<int16_t>(int16_field);
    auto int32_values = dataset.get_col<int32_t>(int32_field);
    auto int64_values = dataset.get_col<int64_t>(int64_field);
    auto float_values = dataset.get_col<float>(float_field);
    auto double_values = dataset.get_col<double>(double_field);
    auto varchar_values = dataset.get_col<std::string>(varchar_field);
    auto json_values = dataset.get_col<std::string>(json_field);
    auto geometry_values = dataset.get_col<std::string>(geometry_field);
    auto int_array_values = dataset.get_col<ScalarFieldProto>(int_array_field);
    auto long_array_values =
        dataset.get_col<ScalarFieldProto>(long_array_field);
    auto bool_array_values =
        dataset.get_col<ScalarFieldProto>(bool_array_field);
    auto string_array_values =
        dataset.get_col<ScalarFieldProto>(string_array_field);
    auto double_array_values =
        dataset.get_col<ScalarFieldProto>(double_array_field);
    auto float_array_values =
        dataset.get_col<ScalarFieldProto>(float_array_field);
    auto vector_values = dataset.get_col<float>(vec);
    auto float16_vector_values = dataset.get_col<uint8_t>(float16_vec);
    auto bfloat16_vector_values = dataset.get_col<uint8_t>(bfloat16_vec);
    auto int8_vector_values = dataset.get_col<int8>(int8_vec);

    auto ids_ds = GenRandomIds(dataset_size);
    auto bool_result = segment->bulk_subscript(
        nullptr, bool_field, ids_ds->GetIds(), dataset_size);
    auto int8_result = segment->bulk_subscript(
        nullptr, int8_field, ids_ds->GetIds(), dataset_size);
    auto int16_result = segment->bulk_subscript(
        nullptr, int16_field, ids_ds->GetIds(), dataset_size);
    auto int32_result = segment->bulk_subscript(
        nullptr, int32_field, ids_ds->GetIds(), dataset_size);
    auto int64_result = segment->bulk_subscript(
        nullptr, int64_field, ids_ds->GetIds(), dataset_size);
    auto float_result = segment->bulk_subscript(
        nullptr, float_field, ids_ds->GetIds(), dataset_size);
    auto double_result = segment->bulk_subscript(
        nullptr, double_field, ids_ds->GetIds(), dataset_size);
    auto varchar_result = segment->bulk_subscript(
        nullptr, varchar_field, ids_ds->GetIds(), dataset_size);
    auto json_result = segment->bulk_subscript(
        nullptr, json_field, ids_ds->GetIds(), dataset_size);
    auto geometry_result = segment->bulk_subscript(
        nullptr, geometry_field, ids_ds->GetIds(), dataset_size);
    auto int_array_result = segment->bulk_subscript(
        nullptr, int_array_field, ids_ds->GetIds(), dataset_size);
    auto long_array_result = segment->bulk_subscript(
        nullptr, long_array_field, ids_ds->GetIds(), dataset_size);
    auto bool_array_result = segment->bulk_subscript(
        nullptr, bool_array_field, ids_ds->GetIds(), dataset_size);
    auto string_array_result = segment->bulk_subscript(
        nullptr, string_array_field, ids_ds->GetIds(), dataset_size);
    auto double_array_result = segment->bulk_subscript(
        nullptr, double_array_field, ids_ds->GetIds(), dataset_size);
    auto float_array_result = segment->bulk_subscript(
        nullptr, float_array_field, ids_ds->GetIds(), dataset_size);
    auto vec_result =
        segment->bulk_subscript(nullptr, vec, ids_ds->GetIds(), dataset_size);
    auto float16_vec_result = segment->bulk_subscript(
        nullptr, float16_vec, ids_ds->GetIds(), dataset_size);
    auto bfloat16_vec_result = segment->bulk_subscript(
        nullptr, bfloat16_vec, ids_ds->GetIds(), dataset_size);
    auto int8_vec_result = segment->bulk_subscript(
        nullptr, int8_vec, ids_ds->GetIds(), dataset_size);

    EXPECT_EQ(bool_result->scalars().bool_data().data_size(), dataset_size);
    EXPECT_EQ(int8_result->scalars().int_data().data_size(), dataset_size);
    EXPECT_EQ(int16_result->scalars().int_data().data_size(), dataset_size);
    EXPECT_EQ(int32_result->scalars().int_data().data_size(), dataset_size);
    EXPECT_EQ(int64_result->scalars().long_data().data_size(), dataset_size);
    EXPECT_EQ(float_result->scalars().float_data().data_size(), dataset_size);
    EXPECT_EQ(double_result->scalars().double_data().data_size(), dataset_size);
    EXPECT_EQ(varchar_result->scalars().string_data().data_size(),
              dataset_size);
    EXPECT_EQ(json_result->scalars().json_data().data_size(), dataset_size);
    EXPECT_EQ(geometry_result->scalars().geometry_data().data_size(),
              dataset_size);
    EXPECT_EQ(vec_result->vectors().float_vector().data_size(),
              dataset_size * dim);
    EXPECT_EQ(float16_vec_result->vectors().float16_vector().size(),
              dataset_size * dim * 2);
    EXPECT_EQ(bfloat16_vec_result->vectors().bfloat16_vector().size(),
              dataset_size * dim * 2);
    EXPECT_EQ(int8_vec_result->vectors().int8_vector().size(),
              dataset_size * dim);
    EXPECT_EQ(int_array_result->scalars().array_data().data_size(),
              dataset_size);
    EXPECT_EQ(long_array_result->scalars().array_data().data_size(),
              dataset_size);
    EXPECT_EQ(bool_array_result->scalars().array_data().data_size(),
              dataset_size);
    EXPECT_EQ(string_array_result->scalars().array_data().data_size(),
              dataset_size);
    EXPECT_EQ(double_array_result->scalars().array_data().data_size(),
              dataset_size);
    EXPECT_EQ(float_array_result->scalars().array_data().data_size(),
              dataset_size);

    EXPECT_TRUE(GetFieldDataRowValidData(*bool_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*int8_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*int16_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*int32_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*int64_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*float_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*double_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*varchar_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*json_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*int_array_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*long_array_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*bool_array_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*string_array_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*double_array_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*float_array_result).empty());
}

TEST(Sealed, QueryAllNullableFields) {
    auto schema = std::make_shared<Schema>();
    auto metric_type = knowhere::metric::L2;
    auto dim = 4;
    auto bool_field = schema->AddDebugField("bool", DataType::BOOL, true);
    auto int8_field = schema->AddDebugField("int8", DataType::INT8, true);
    auto int16_field = schema->AddDebugField("int16", DataType::INT16, true);
    auto int32_field = schema->AddDebugField("int32", DataType::INT32, true);
    auto int64_field = schema->AddDebugField("int64", DataType::INT64, false);
    auto float_field = schema->AddDebugField("float", DataType::FLOAT, true);
    auto double_field = schema->AddDebugField("double", DataType::DOUBLE, true);
    auto varchar_field =
        schema->AddDebugField("varchar", DataType::VARCHAR, true);
    auto json_field = schema->AddDebugField("json", DataType::JSON, true);
    auto geometry_field =
        schema->AddDebugField("geometry", DataType::GEOMETRY, true);
    auto int_array_field = schema->AddDebugField(
        "int_array", DataType::ARRAY, DataType::INT8, true);
    auto long_array_field = schema->AddDebugField(
        "long_array", DataType::ARRAY, DataType::INT64, true);
    auto bool_array_field = schema->AddDebugField(
        "bool_array", DataType::ARRAY, DataType::BOOL, true);
    auto string_array_field = schema->AddDebugField(
        "string_array", DataType::ARRAY, DataType::VARCHAR, true);
    auto double_array_field = schema->AddDebugField(
        "double_array", DataType::ARRAY, DataType::DOUBLE, true);
    auto float_array_field = schema->AddDebugField(
        "float_array", DataType::ARRAY, DataType::FLOAT, true);
    auto vec = schema->AddDebugField(
        "embeddings", DataType::VECTOR_FLOAT, dim, metric_type);
    schema->set_primary_field_id(int64_field);

    std::map<std::string, std::string> index_params = {
        {"index_type", "IVF_FLAT"},
        {"metric_type", metric_type},
        {"nlist", "128"}};
    std::map<std::string, std::string> type_params = {
        {"dim", std::to_string(dim)}};
    FieldIndexMeta fieldIndexMeta(
        vec, std::move(index_params), std::move(type_params));
    std::map<FieldId, FieldIndexMeta> filedMap = {{vec, fieldIndexMeta}};
    IndexMetaPtr metaPtr =
        std::make_shared<CollectionIndexMeta>(100000, std::move(filedMap));
    auto segment_sealed = CreateSealedSegment(schema, metaPtr);
    auto segment =
        dynamic_cast<ChunkedSegmentSealedImpl*>(segment_sealed.get());

    int64_t dataset_size = 1000;
    auto dataset = DataGen(schema, dataset_size);
    segment_sealed = CreateSealedWithFieldDataLoaded(schema, dataset);
    segment = dynamic_cast<ChunkedSegmentSealedImpl*>(segment_sealed.get());

    auto bool_values = dataset.get_col<bool>(bool_field);
    auto int8_values = dataset.get_col<int8_t>(int8_field);
    auto int16_values = dataset.get_col<int16_t>(int16_field);
    auto int32_values = dataset.get_col<int32_t>(int32_field);
    auto int64_values = dataset.get_col<int64_t>(int64_field);
    auto float_values = dataset.get_col<float>(float_field);
    auto double_values = dataset.get_col<double>(double_field);
    auto varchar_values = dataset.get_col<std::string>(varchar_field);
    auto json_values = dataset.get_col<std::string>(json_field);
    auto geometry_values = dataset.get_col<std::string>(geometry_field);
    auto int_array_values = dataset.get_col<ScalarFieldProto>(int_array_field);
    auto long_array_values =
        dataset.get_col<ScalarFieldProto>(long_array_field);
    auto bool_array_values =
        dataset.get_col<ScalarFieldProto>(bool_array_field);
    auto string_array_values =
        dataset.get_col<ScalarFieldProto>(string_array_field);
    auto double_array_values =
        dataset.get_col<ScalarFieldProto>(double_array_field);
    auto float_array_values =
        dataset.get_col<ScalarFieldProto>(float_array_field);
    auto vector_values = dataset.get_col<float>(vec);

    auto bool_valid_values = dataset.get_col_valid(bool_field);
    auto int8_valid_values = dataset.get_col_valid(int8_field);
    auto int16_valid_values = dataset.get_col_valid(int16_field);
    auto int32_valid_values = dataset.get_col_valid(int32_field);
    auto float_valid_values = dataset.get_col_valid(float_field);
    auto double_valid_values = dataset.get_col_valid(double_field);
    auto varchar_valid_values = dataset.get_col_valid(varchar_field);
    auto json_valid_values = dataset.get_col_valid(json_field);
    auto geometry_valid_values = dataset.get_col_valid(geometry_field);
    auto int_array_valid_values = dataset.get_col_valid(int_array_field);
    auto long_array_valid_values = dataset.get_col_valid(long_array_field);
    auto bool_array_valid_values = dataset.get_col_valid(bool_array_field);
    auto string_array_valid_values = dataset.get_col_valid(string_array_field);
    auto double_array_valid_values = dataset.get_col_valid(double_array_field);
    auto float_array_valid_values = dataset.get_col_valid(float_array_field);

    auto ids_ds = GenRandomIds(dataset_size);
    auto bool_result = segment->bulk_subscript(
        nullptr, bool_field, ids_ds->GetIds(), dataset_size);
    auto int8_result = segment->bulk_subscript(
        nullptr, int8_field, ids_ds->GetIds(), dataset_size);
    auto int16_result = segment->bulk_subscript(
        nullptr, int16_field, ids_ds->GetIds(), dataset_size);
    auto int32_result = segment->bulk_subscript(
        nullptr, int32_field, ids_ds->GetIds(), dataset_size);
    auto int64_result = segment->bulk_subscript(
        nullptr, int64_field, ids_ds->GetIds(), dataset_size);
    auto float_result = segment->bulk_subscript(
        nullptr, float_field, ids_ds->GetIds(), dataset_size);
    auto double_result = segment->bulk_subscript(
        nullptr, double_field, ids_ds->GetIds(), dataset_size);
    auto varchar_result = segment->bulk_subscript(
        nullptr, varchar_field, ids_ds->GetIds(), dataset_size);
    auto json_result = segment->bulk_subscript(
        nullptr, json_field, ids_ds->GetIds(), dataset_size);
    auto geometry_result = segment->bulk_subscript(
        nullptr, geometry_field, ids_ds->GetIds(), dataset_size);
    auto int_array_result = segment->bulk_subscript(
        nullptr, int_array_field, ids_ds->GetIds(), dataset_size);
    auto long_array_result = segment->bulk_subscript(
        nullptr, long_array_field, ids_ds->GetIds(), dataset_size);
    auto bool_array_result = segment->bulk_subscript(
        nullptr, bool_array_field, ids_ds->GetIds(), dataset_size);
    auto string_array_result = segment->bulk_subscript(
        nullptr, string_array_field, ids_ds->GetIds(), dataset_size);
    auto double_array_result = segment->bulk_subscript(
        nullptr, double_array_field, ids_ds->GetIds(), dataset_size);
    auto float_array_result = segment->bulk_subscript(
        nullptr, float_array_field, ids_ds->GetIds(), dataset_size);
    auto vec_result =
        segment->bulk_subscript(nullptr, vec, ids_ds->GetIds(), dataset_size);

    EXPECT_EQ(bool_result->scalars().bool_data().data_size(), dataset_size);
    EXPECT_EQ(int8_result->scalars().int_data().data_size(), dataset_size);
    EXPECT_EQ(int16_result->scalars().int_data().data_size(), dataset_size);
    EXPECT_EQ(int32_result->scalars().int_data().data_size(), dataset_size);
    EXPECT_EQ(int64_result->scalars().long_data().data_size(), dataset_size);
    EXPECT_EQ(float_result->scalars().float_data().data_size(), dataset_size);
    EXPECT_EQ(double_result->scalars().double_data().data_size(), dataset_size);
    EXPECT_EQ(varchar_result->scalars().string_data().data_size(),
              dataset_size);
    EXPECT_EQ(json_result->scalars().json_data().data_size(), dataset_size);
    EXPECT_EQ(geometry_result->scalars().geometry_data().data_size(),
              dataset_size);
    EXPECT_EQ(vec_result->vectors().float_vector().data_size(),
              dataset_size * dim);
    EXPECT_EQ(int_array_result->scalars().array_data().data_size(),
              dataset_size);
    EXPECT_EQ(long_array_result->scalars().array_data().data_size(),
              dataset_size);
    EXPECT_EQ(bool_array_result->scalars().array_data().data_size(),
              dataset_size);
    EXPECT_EQ(string_array_result->scalars().array_data().data_size(),
              dataset_size);
    EXPECT_EQ(double_array_result->scalars().array_data().data_size(),
              dataset_size);
    EXPECT_EQ(float_array_result->scalars().array_data().data_size(),
              dataset_size);

    for (int64_t i = 0; i < dataset_size; ++i) {
        const auto offset = ids_ds->GetIds()[i];
        if (int8_valid_values[offset]) {
            EXPECT_EQ(int8_result->scalars().int_data().data(i),
                      static_cast<int32_t>(int8_values[offset]));
        }
        if (int16_valid_values[offset]) {
            EXPECT_EQ(int16_result->scalars().int_data().data(i),
                      static_cast<int32_t>(int16_values[offset]));
        }
    }

    EXPECT_EQ(GetFieldDataRowValidData(*bool_result).size(), dataset_size);
    EXPECT_EQ(GetFieldDataRowValidData(*int8_result).size(), dataset_size);
    EXPECT_EQ(GetFieldDataRowValidData(*int16_result).size(), dataset_size);
    EXPECT_EQ(GetFieldDataRowValidData(*int32_result).size(), dataset_size);
    EXPECT_EQ(GetFieldDataRowValidData(*float_result).size(), dataset_size);
    EXPECT_EQ(GetFieldDataRowValidData(*double_result).size(), dataset_size);
    EXPECT_EQ(GetFieldDataRowValidData(*varchar_result).size(), dataset_size);
    EXPECT_EQ(GetFieldDataRowValidData(*json_result).size(), dataset_size);
    EXPECT_EQ(GetFieldDataRowValidData(*geometry_result).size(), dataset_size);
    EXPECT_EQ(GetFieldDataRowValidData(*int_array_result).size(), dataset_size);
    EXPECT_EQ(GetFieldDataRowValidData(*long_array_result).size(),
              dataset_size);
    EXPECT_EQ(GetFieldDataRowValidData(*bool_array_result).size(),
              dataset_size);
    EXPECT_EQ(GetFieldDataRowValidData(*string_array_result).size(),
              dataset_size);
    EXPECT_EQ(GetFieldDataRowValidData(*double_array_result).size(),
              dataset_size);
    EXPECT_EQ(GetFieldDataRowValidData(*float_array_result).size(),
              dataset_size);
}

using VectorArrayTestParam =
    std::tuple<DataType, std::string, int, std::string>;

void
VerifyVectorResults(const VectorFieldProto& result_vec,
                    const VectorFieldProto& expected_vec,
                    DataType element_type) {
    switch (element_type) {
        case DataType::VECTOR_FLOAT: {
            auto result_data = result_vec.float_vector().data();
            auto expected_data = expected_vec.float_vector().data();
            EXPECT_EQ(result_data.size(), expected_data.size());
            for (int64_t i = 0; i < result_data.size(); ++i) {
                EXPECT_NEAR(result_data[i], expected_data[i], 1e-6f);
            }
            break;
        }
        case DataType::VECTOR_BINARY: {
            auto result_data = result_vec.binary_vector();
            auto expected_data = expected_vec.binary_vector();
            EXPECT_EQ(result_data, expected_data);
            break;
        }
        case DataType::VECTOR_FLOAT16: {
            auto result_data = result_vec.float16_vector();
            auto expected_data = expected_vec.float16_vector();
            EXPECT_EQ(result_data, expected_data);
            break;
        }
        case DataType::VECTOR_BFLOAT16: {
            auto result_data = result_vec.bfloat16_vector();
            auto expected_data = expected_vec.bfloat16_vector();
            EXPECT_EQ(result_data, expected_data);
            break;
        }
        case DataType::VECTOR_INT8: {
            auto result_data = result_vec.int8_vector();
            auto expected_data = expected_vec.int8_vector();
            EXPECT_EQ(result_data, expected_data);
            break;
        }
        default:
            break;
    }
}

class SealedVectorArrayTest
    : public ::testing::TestWithParam<VectorArrayTestParam> {
 protected:
    DataType element_type;
    std::string metric_type;
    int dim;
    std::string test_name;

    void
    SetUp() override {
        auto param = GetParam();
        element_type = std::get<0>(param);
        metric_type = std::get<1>(param);
        dim = std::get<2>(param);
        test_name = std::get<3>(param);

        // Ensure dim is valid for binary vectors
        if (element_type == DataType::VECTOR_BINARY) {
            ASSERT_EQ(dim % 8, 0) << "Binary vector dim must be multiple of 8";
        }
    }
};

TEST_P(SealedVectorArrayTest, QueryVectorArrayAllFields) {
    auto schema = std::make_shared<Schema>();
    auto int64_field = schema->AddDebugField("int64", DataType::INT64);
    auto array_vec = schema->AddDebugVectorArrayField(
        "array_vec", element_type, dim, metric_type);
    schema->set_primary_field_id(int64_field);

    std::map<FieldId, FieldIndexMeta> filedMap{};
    IndexMetaPtr metaPtr =
        std::make_shared<CollectionIndexMeta>(100000, std::move(filedMap));

    int64_t dataset_size = 1000;
    auto dataset = DataGen(schema, dataset_size);
    auto segment_sealed = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto segment =
        dynamic_cast<ChunkedSegmentSealedImpl*>(segment_sealed.get());

    auto int64_values = dataset.get_col<int64_t>(int64_field);
    auto array_vec_values = dataset.get_col<VectorFieldProto>(array_vec);

    auto ids_ds = GenRandomIds(dataset_size);
    auto int64_result = segment->bulk_subscript(
        nullptr, int64_field, ids_ds->GetIds(), dataset_size);
    auto array_vector_result = segment->bulk_subscript(
        nullptr, array_vec, ids_ds->GetIds(), dataset_size);

    EXPECT_EQ(int64_result->scalars().long_data().data_size(), dataset_size);
    EXPECT_EQ(array_vector_result->vectors().vector_array().data_size(),
              dataset_size);

    for (int64_t i = 0; i < dataset_size; ++i) {
        auto result_vec =
            array_vector_result->vectors().vector_array().data()[i];
        auto expected_vec = array_vec_values[ids_ds->GetIds()[i]];
        VerifyVectorResults(result_vec, expected_vec, element_type);
    }

    EXPECT_TRUE(GetFieldDataRowValidData(*int64_result).empty());
    EXPECT_TRUE(GetFieldDataRowValidData(*array_vector_result).empty());
}

TEST_P(SealedVectorArrayTest, SearchVectorArray) {
    int64_t collection_id = 1;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t index_build_id = 4000;
    int64_t index_version = 4000;

    auto schema = std::make_shared<Schema>();
    auto int64_field = schema->AddDebugField("int64", DataType::INT64);
    auto array_vec = schema->AddDebugVectorArrayField(
        "array_vec", element_type, dim, metric_type);
    schema->set_primary_field_id(int64_field);

    auto field_meta = milvus::segcore::gen_field_meta(collection_id,
                                                      partition_id,
                                                      segment_id,
                                                      array_vec.get(),
                                                      DataType::VECTOR_ARRAY,
                                                      element_type,
                                                      false);
    auto index_meta = gen_index_meta(
        segment_id, array_vec.get(), index_build_id, index_version);

    std::map<FieldId, FieldIndexMeta> filedMap{};
    IndexMetaPtr metaPtr =
        std::make_shared<CollectionIndexMeta>(100000, std::move(filedMap));

    int64_t dataset_size = 100;
    auto emb_list_len = 2;
    auto dataset = DataGen(schema, dataset_size, 42, 0, 1, emb_list_len);

    // create field data
    std::string root_path = TestLocalPath;
    auto storage_config = gen_local_storage_config(root_path);
    auto cm = storage::CreateChunkManager(storage_config);
    auto fs = milvus::storage::InitArrowFileSystem(storage_config);
    auto vec_array_col = dataset.get_col<VectorFieldProto>(array_vec);
    std::vector<milvus::VectorArray> vector_arrays;
    for (auto& v : vec_array_col) {
        vector_arrays.push_back(milvus::VectorArray(v, false));
    }
    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, element_type, false, dim);
    field_data->FillFieldData(vector_arrays.data(), vector_arrays.size());

    // create sealed segment
    auto segment = CreateSealedSegment(schema);
    auto field_data_info = PrepareSingleFieldInsertBinlog(collection_id,
                                                          partition_id,
                                                          segment_id,
                                                          array_vec.get(),
                                                          {field_data},
                                                          cm);
    segment->LoadFieldData(field_data_info);

    // serialize bin logs
    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    insert_data.SetFieldDataMeta(field_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::Remote);

    auto get_binlog_path = [=](int64_t log_id) {
        return fmt::format("{}{}/{}/{}/{}/{}",
                           TestLocalPath,
                           collection_id,
                           partition_id,
                           segment_id,
                           array_vec.get(),
                           log_id);
    };

    auto log_path = get_binlog_path(0);

    auto cm_w = ChunkManagerWrapper(cm);
    cm_w.Write(log_path, serialized_bytes.data(), serialized_bytes.size());

    storage::FileManagerContext ctx(field_meta, index_meta, cm, fs);
    std::vector<std::string> index_files;

    // create index
    const auto index_metric = metric_type;

    // build index
    Config config;
    config[milvus::index::INDEX_TYPE] = knowhere::IndexEnum::INDEX_HNSW;
    config[INSERT_FILES_KEY] = std::vector<std::string>{log_path};
    config[knowhere::meta::METRIC_TYPE] = index_metric;
    config[knowhere::indexparam::M] = "16";
    config[knowhere::indexparam::EF] = "10";
    config[DIM_KEY] = dim;
    auto emb_list_hnsw_index = BuildSourceBackedVectorIndex(
        config,
        storage::FileManagerContext(field_meta, index_meta, cm, fs),
        dataset_size);

    auto vec_index =
        dynamic_cast<const index::IVectorReader*>(emb_list_hnsw_index.get());
    EXPECT_EQ(emb_list_hnsw_index->Count(), dataset_size * emb_list_len);
    EXPECT_EQ(vec_index->Dim(), dim);

    // search
    auto vec_num = 10;

    // Generate query vectors based on element type
    std::vector<uint8_t> query_vec_bin;
    std::vector<float> query_vec_f32;
    knowhere::DataSetPtr query_dataset;
    if (element_type == DataType::VECTOR_BINARY) {
        auto byte_dim = (dim + 7) / 8;
        auto total_bytes = vec_num * byte_dim;
        query_vec_bin.resize(total_bytes);
        for (size_t i = 0; i < total_bytes; ++i) {
            query_vec_bin[i] = rand() % 256;
        }
        query_dataset =
            knowhere::GenDataSet(vec_num, dim, query_vec_bin.data());
    } else {
        // For float-like types (FLOAT, FLOAT16, BFLOAT16, INT8)
        query_vec_f32 = generate_float_vector(vec_num, dim);
        query_dataset =
            knowhere::GenDataSet(vec_num, dim, query_vec_f32.data());
    }
    std::vector<size_t> query_vec_offsets;
    query_vec_offsets.push_back(0);
    query_vec_offsets.push_back(3);
    query_vec_offsets.push_back(10);
    query_dataset->Set(knowhere::meta::EMB_LIST_OFFSET,
                       const_cast<const size_t*>(query_vec_offsets.data()));
    query_dataset->Set(knowhere::meta::EMB_LIST_COUNT,
                       static_cast<int64_t>(query_vec_offsets.size() - 1));
    query_dataset->Set(knowhere::meta::NQ,
                       static_cast<int64_t>(query_vec_offsets.size() - 1));

    auto search_conf = knowhere::Json{{knowhere::indexparam::NPROBE, 10}};
    index::VectorSearchParams searchInfo;
    searchInfo.topk_ = 5;
    searchInfo.metric_type_ = metric_type;
    searchInfo.search_params_ = search_conf;
    SearchResult result;
    vec_index->Search(query_dataset, searchInfo, nullptr, result);
    auto ref_result = SearchResultToJson(result);
    std::cout << ref_result.dump(1) << std::endl;
    EXPECT_EQ(result.total_nq_, 2);
    EXPECT_EQ(result.distances_.size(), 2 * searchInfo.topk_);

    // create sealed segment
    auto sealed_segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    ScopedSchemaHandle handle(*schema);

    // brute force search
    {
        auto plan_str = handle.ParseSearch(
            "", "array_vec", 5, metric_type, "{\"nprobe\": 10}", 3);
        auto plan =
            CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());

        // Create placeholder based on element type
        milvus::proto::common::PlaceholderGroup ph_group_raw;
        if (element_type == DataType::VECTOR_BINARY) {
            auto byte_dim = (dim + 7) / 8;
            auto total_bytes = vec_num * byte_dim;
            std::vector<uint8_t> query_vec(total_bytes);
            for (size_t i = 0; i < total_bytes; ++i) {
                query_vec[i] = rand() % 256;
            }
            ph_group_raw = CreatePlaceholderGroupFromBlob<EmbListBinaryVector>(
                vec_num, dim, query_vec.data(), query_vec_offsets);
        } else if (element_type == DataType::VECTOR_FLOAT16) {
            std::vector<float> float_vec = generate_float_vector(vec_num, dim);
            std::vector<float16> query_vec(vec_num * dim);
            for (size_t i = 0; i < vec_num * dim; ++i) {
                query_vec[i] = float16(float_vec[i]);
            }
            ph_group_raw = CreatePlaceholderGroupFromBlob<EmbListFloat16Vector>(
                vec_num, dim, query_vec.data(), query_vec_offsets);
        } else if (element_type == DataType::VECTOR_BFLOAT16) {
            std::vector<float> float_vec = generate_float_vector(vec_num, dim);
            std::vector<bfloat16> query_vec(vec_num * dim);
            for (size_t i = 0; i < vec_num * dim; ++i) {
                query_vec[i] = bfloat16(float_vec[i]);
            }
            ph_group_raw =
                CreatePlaceholderGroupFromBlob<EmbListBFloat16Vector>(
                    vec_num, dim, query_vec.data(), query_vec_offsets);
        } else if (element_type == DataType::VECTOR_INT8) {
            std::vector<int8_t> query_vec(vec_num * dim);
            for (size_t i = 0; i < vec_num * dim; ++i) {
                query_vec[i] = static_cast<int8_t>(rand() % 256 - 128);
            }
            ph_group_raw = CreatePlaceholderGroupFromBlob<EmbListInt8Vector>(
                vec_num, dim, query_vec.data(), query_vec_offsets);
        } else {
            std::vector<float> query_vec = generate_float_vector(vec_num, dim);
            ph_group_raw = CreatePlaceholderGroupFromBlob<EmbListFloatVector>(
                vec_num, dim, query_vec.data(), query_vec_offsets);
        }

        auto ph_group =
            ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
        Timestamp timestamp = 1000000;
        std::vector<const PlaceholderGroup*> ph_group_arr = {ph_group.get()};

        auto sr = sealed_segment->Search(plan.get(), ph_group.get(), timestamp);
        auto sr_parsed = SearchResultToJson(*sr);
        std::cout << sr_parsed.dump(1) << std::endl;
    }

    // search with index
    {
        LoadIndexInfo load_info{};
        load_info.field_id = array_vec.get();
        load_info.field_type = DataType::VECTOR_ARRAY;
        load_info.element_type = element_type;
        load_info.index_params = GenIndexParams(emb_list_hnsw_index.get());
        SetTestIndexMetadata(
            load_info, *emb_list_hnsw_index, index::families::kVectorMem);
        load_info.index =
            CreateTestIndex("test", std::move(emb_list_hnsw_index));
        load_info.index_params["metric_type"] = metric_type;

        sealed_segment->DropFieldData(array_vec);
        sealed_segment->LoadIndex(load_info);

        auto plan_str = handle.ParseSearch(
            "", "array_vec", 5, metric_type, "{\"nprobe\": 10}", 3);
        auto plan =
            CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());

        // Create placeholder based on element type
        milvus::proto::common::PlaceholderGroup ph_group_raw;
        if (element_type == DataType::VECTOR_BINARY) {
            auto byte_dim = (dim + 7) / 8;
            auto total_bytes = vec_num * byte_dim;
            std::vector<uint8_t> query_vec(total_bytes);
            for (size_t i = 0; i < total_bytes; ++i) {
                query_vec[i] = rand() % 256;
            }
            ph_group_raw = CreatePlaceholderGroupFromBlob<EmbListBinaryVector>(
                vec_num, dim, query_vec.data(), query_vec_offsets);
        } else if (element_type == DataType::VECTOR_FLOAT16) {
            std::vector<float> float_vec = generate_float_vector(vec_num, dim);
            std::vector<float16> query_vec(vec_num * dim);
            for (size_t i = 0; i < vec_num * dim; ++i) {
                query_vec[i] = float16(float_vec[i]);
            }
            ph_group_raw = CreatePlaceholderGroupFromBlob<EmbListFloat16Vector>(
                vec_num, dim, query_vec.data(), query_vec_offsets);
        } else if (element_type == DataType::VECTOR_BFLOAT16) {
            std::vector<float> float_vec = generate_float_vector(vec_num, dim);
            std::vector<bfloat16> query_vec(vec_num * dim);
            for (size_t i = 0; i < vec_num * dim; ++i) {
                query_vec[i] = bfloat16(float_vec[i]);
            }
            ph_group_raw =
                CreatePlaceholderGroupFromBlob<EmbListBFloat16Vector>(
                    vec_num, dim, query_vec.data(), query_vec_offsets);
        } else if (element_type == DataType::VECTOR_INT8) {
            std::vector<int8_t> query_vec(vec_num * dim);
            for (size_t i = 0; i < vec_num * dim; ++i) {
                query_vec[i] = static_cast<int8_t>(rand() % 256 - 128);
            }
            ph_group_raw = CreatePlaceholderGroupFromBlob<EmbListInt8Vector>(
                vec_num, dim, query_vec.data(), query_vec_offsets);
        } else {
            std::vector<float> query_vec = generate_float_vector(vec_num, dim);
            ph_group_raw = CreatePlaceholderGroupFromBlob<EmbListFloatVector>(
                vec_num, dim, query_vec.data(), query_vec_offsets);
        }

        auto ph_group =
            ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
        Timestamp timestamp = 1000000;
        std::vector<const PlaceholderGroup*> ph_group_arr = {ph_group.get()};

        auto sr = sealed_segment->Search(plan.get(), ph_group.get(), timestamp);
        auto sr_parsed = SearchResultToJson(*sr);
        std::cout << sr_parsed.dump(1) << std::endl;
    }
}

TEST_P(SealedVectorArrayTest, DISABLED_BulkSubscriptVectorArrayFromIndex) {
    int64_t collection_id = 1;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t index_build_id = 5000;
    int64_t index_version = 5000;

    auto schema = std::make_shared<Schema>();
    auto int64_field = schema->AddDebugField("int64", DataType::INT64);
    auto array_vec = schema->AddDebugVectorArrayField(
        "array_vec", element_type, dim, metric_type);
    schema->set_primary_field_id(int64_field);

    auto field_meta = milvus::segcore::gen_field_meta(collection_id,
                                                      partition_id,
                                                      segment_id,
                                                      array_vec.get(),
                                                      DataType::VECTOR_ARRAY,
                                                      element_type,
                                                      false);
    auto index_meta = gen_index_meta(
        segment_id, array_vec.get(), index_build_id, index_version);

    int64_t dataset_size = 100;
    auto emb_list_len = 2;
    auto dataset = DataGen(schema, dataset_size, 42, 0, 1, emb_list_len);

    // prepare field data and binlog
    std::string root_path = TestLocalPath;
    auto storage_config = gen_local_storage_config(root_path);
    auto cm = storage::CreateChunkManager(storage_config);
    auto fs = milvus::storage::InitArrowFileSystem(storage_config);
    auto vec_array_col = dataset.get_col<VectorFieldProto>(array_vec);
    std::vector<milvus::VectorArray> vector_arrays;
    for (auto& v : vec_array_col) {
        vector_arrays.push_back(milvus::VectorArray(v, false));
    }
    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, element_type, false, dim);
    field_data->FillFieldData(vector_arrays.data(), vector_arrays.size());

    auto segment = CreateSealedSegment(schema);
    auto field_data_info = PrepareSingleFieldInsertBinlog(collection_id,
                                                          partition_id,
                                                          segment_id,
                                                          array_vec.get(),
                                                          {field_data},
                                                          cm);
    segment->LoadFieldData(field_data_info);

    auto sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());

    // serialize binlog for index building
    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    insert_data.SetFieldDataMeta(field_meta);
    insert_data.SetTimestamps(0, 100);
    auto serialized_bytes = insert_data.Serialize(storage::Remote);

    auto log_path = fmt::format("{}{}/{}/{}/{}/{}",
                                TestLocalPath,
                                collection_id,
                                partition_id,
                                segment_id,
                                array_vec.get(),
                                0);
    auto cm_w = ChunkManagerWrapper(cm);
    cm_w.Write(log_path, serialized_bytes.data(), serialized_bytes.size());

    // build HNSW index (FLAT base = has_raw_data = true)
    const auto index_metric = metric_type;

    Config config;
    config[milvus::index::INDEX_TYPE] = knowhere::IndexEnum::INDEX_HNSW;
    config[INSERT_FILES_KEY] = std::vector<std::string>{log_path};
    config[knowhere::meta::METRIC_TYPE] = index_metric;
    config[knowhere::indexparam::M] = "16";
    config[knowhere::indexparam::EF] = "10";
    config[DIM_KEY] = dim;
    auto emb_list_hnsw_index = BuildSourceBackedVectorIndex(
        config,
        storage::FileManagerContext(field_meta, index_meta, cm, fs),
        dataset_size);

    // drop field data and load index
    LoadIndexInfo load_info{};
    load_info.field_id = array_vec.get();
    load_info.field_type = DataType::VECTOR_ARRAY;
    load_info.element_type = element_type;
    load_info.index_params = GenIndexParams(emb_list_hnsw_index.get());
    SetTestIndexMetadata(
        load_info, *emb_list_hnsw_index, index::families::kVectorMem);
    load_info.index = CreateTestIndex("test", std::move(emb_list_hnsw_index));
    load_info.index_params["metric_type"] = metric_type;

    segment->DropFieldData(array_vec);
    segment->LoadIndex(load_info);

    // bulk_subscript should now go through get_emb_list -> GetEmbListByIds
    auto ids_ds = GenRandomIds(dataset_size);
    auto result = sealed->bulk_subscript(
        nullptr, array_vec, ids_ds->GetIds(), dataset_size);

    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->vectors().vector_array().data_size(), dataset_size);

    // verify each row's embedding list matches original data
    for (int64_t i = 0; i < dataset_size; ++i) {
        auto result_vec = result->vectors().vector_array().data()[i];
        auto expected_vec = vec_array_col[ids_ds->GetIds()[i]];
        VerifyVectorResults(result_vec, expected_vec, element_type);
    }
}

TEST(SealedVectorArrayNullable, BulkSubscriptEmptyThenSingleVectorArrayRows) {
    constexpr int64_t collection_id = 1;
    constexpr int64_t partition_id = 2;
    constexpr int64_t segment_id = 3;
    constexpr int64_t dim = 8;

    auto schema = std::make_shared<Schema>();
    auto int64_field = schema->AddDebugField("int64", DataType::INT64);
    auto array_vec = schema->AddDebugVectorArrayField("array_vec",
                                                      DataType::VECTOR_FLOAT,
                                                      dim,
                                                      knowhere::metric::MAX_SIM,
                                                      true);
    schema->set_primary_field_id(int64_field);

    VectorFieldProto empty_row;
    empty_row.set_dim(dim);
    empty_row.mutable_float_vector();

    VectorFieldProto single_row;
    single_row.set_dim(dim);
    for (int64_t i = 0; i < dim; ++i) {
        single_row.mutable_float_vector()->add_data(static_cast<float>(i + 1));
    }

    std::vector<milvus::VectorArray> vector_arrays;
    vector_arrays.emplace_back(empty_row, false);
    vector_arrays.emplace_back(single_row, false);

    constexpr int64_t row_count = 2;
    std::vector<uint8_t> valid_bitmap((row_count + 7) / 8, 0);
    valid_bitmap[0] = 0b00000011;

    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, true, dim);
    field_data->FillFieldData(
        vector_arrays.data(), valid_bitmap.data(), row_count, 0);

    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto segment = CreateSealedSegment(schema);
    auto field_data_info = PrepareSingleFieldInsertBinlog(collection_id,
                                                          partition_id,
                                                          segment_id,
                                                          array_vec.get(),
                                                          {field_data},
                                                          cm);
    segment->LoadFieldData(field_data_info);

    auto sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    std::vector<int64_t> offsets = {0, 1};
    auto result = sealed->bulk_subscript(
        nullptr, array_vec, offsets.data(), offsets.size());
    ASSERT_NE(result, nullptr);
    const auto& valid_data = GetFieldDataRowValidData(*result);
    ASSERT_EQ(valid_data.size(), row_count);
    EXPECT_TRUE(valid_data[0]);
    EXPECT_TRUE(valid_data[1]);

    const auto& rows = result->vectors().vector_array().data();
    ASSERT_EQ(rows.size(), row_count);
    EXPECT_EQ(rows.Get(0).float_vector().data_size(), 0);
    ASSERT_EQ(rows.Get(1).float_vector().data_size(), dim);
    EXPECT_FLOAT_EQ(rows.Get(1).float_vector().data(0), 1.0F);
    EXPECT_FLOAT_EQ(rows.Get(1).float_vector().data(dim - 1),
                    static_cast<float>(dim));
}

TEST(SealedVectorArrayNullable,
     DISABLED_BulkSubscriptVectorArrayFromIndexKeepsLogicalRows) {
    int64_t collection_id = 1;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t index_build_id = 5100;
    int64_t index_version = 5100;

    constexpr int64_t dim = 8;
    auto schema = std::make_shared<Schema>();
    auto int64_field = schema->AddDebugField("int64", DataType::INT64);
    auto array_vec = schema->AddDebugVectorArrayField("array_vec",
                                                      DataType::VECTOR_FLOAT,
                                                      dim,
                                                      knowhere::metric::MAX_SIM,
                                                      true);
    schema->set_primary_field_id(int64_field);

    auto field_meta = milvus::segcore::gen_field_meta(collection_id,
                                                      partition_id,
                                                      segment_id,
                                                      array_vec.get(),
                                                      DataType::VECTOR_ARRAY,
                                                      DataType::VECTOR_FLOAT,
                                                      true);
    auto index_meta = gen_index_meta(
        segment_id, array_vec.get(), index_build_id, index_version);

    int64_t dataset_size = 12;
    auto emb_list_len = 2;
    auto dataset = DataGen(schema, dataset_size, 42, 0, 1, emb_list_len);
    auto vec_array_col = dataset.get_col<VectorFieldProto>(array_vec);

    std::vector<uint8_t> valid_bitmap((dataset_size + 7) / 8, 0);
    std::vector<milvus::VectorArray> vector_arrays;
    for (int64_t i = 0; i < dataset_size; ++i) {
        if (i % 3 != 0) {
            valid_bitmap[i >> 3] |= (1 << (i & 0x07));
            vector_arrays.emplace_back(vec_array_col[i], false);
        }
    }

    std::string root_path = TestLocalPath;
    auto storage_config = gen_local_storage_config(root_path);
    auto cm = storage::CreateChunkManager(storage_config);
    auto fs = milvus::storage::InitArrowFileSystem(storage_config);
    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, true, dim);
    field_data->FillFieldData(
        vector_arrays.data(), valid_bitmap.data(), dataset_size, 0);

    auto segment = CreateSealedSegment(schema);
    auto field_data_info = PrepareSingleFieldInsertBinlog(collection_id,
                                                          partition_id,
                                                          segment_id,
                                                          array_vec.get(),
                                                          {field_data},
                                                          cm);
    segment->LoadFieldData(field_data_info);
    auto sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    insert_data.SetFieldDataMeta(field_meta);
    insert_data.SetTimestamps(0, 100);
    auto serialized_bytes = insert_data.Serialize(storage::Remote);

    auto log_path = fmt::format("{}{}/{}/{}/{}/{}",
                                TestLocalPath,
                                collection_id,
                                partition_id,
                                segment_id,
                                array_vec.get(),
                                0);
    auto cm_w = ChunkManagerWrapper(cm);
    cm_w.Write(log_path, serialized_bytes.data(), serialized_bytes.size());

    const auto index_metric = knowhere::metric::MAX_SIM;

    Config config;
    config[milvus::index::INDEX_TYPE] = knowhere::IndexEnum::INDEX_HNSW;
    config[INSERT_FILES_KEY] = std::vector<std::string>{log_path};
    config[knowhere::meta::METRIC_TYPE] = index_metric;
    config[knowhere::indexparam::M] = "16";
    config[knowhere::indexparam::EF] = "10";
    config[DIM_KEY] = dim;
    auto emb_list_hnsw_index = BuildSourceBackedVectorIndex(
        config,
        storage::FileManagerContext(field_meta, index_meta, cm, fs),
        dataset_size);

    auto vec_index =
        dynamic_cast<const index::IVectorReader*>(emb_list_hnsw_index.get());
    ASSERT_NE(vec_index, nullptr);
    EXPECT_TRUE(vec_index->HasValidData());
    EXPECT_EQ(vec_index->ValidCount(), vector_arrays.size());

    LoadIndexInfo load_info{};
    load_info.field_id = array_vec.get();
    load_info.field_type = DataType::VECTOR_ARRAY;
    load_info.element_type = DataType::VECTOR_FLOAT;
    load_info.index_params = GenIndexParams(emb_list_hnsw_index.get());
    SetTestIndexMetadata(
        load_info, *emb_list_hnsw_index, index::families::kVectorMem);
    load_info.index = CreateTestIndex("test", std::move(emb_list_hnsw_index));
    load_info.index_params["metric_type"] = knowhere::metric::MAX_SIM;

    segment->DropFieldData(array_vec);
    segment->LoadIndex(load_info);

    std::vector<int64_t> offsets = {0, 1, 3, 4, 8};
    auto result = sealed->bulk_subscript(
        nullptr, array_vec, offsets.data(), offsets.size());

    ASSERT_NE(result, nullptr);
    const auto& valid_data = GetFieldDataRowValidData(*result);
    ASSERT_EQ(valid_data.size(), offsets.size());
    ASSERT_EQ(result->vectors().vector_array().data_size(), offsets.size());

    for (size_t i = 0; i < offsets.size(); ++i) {
        auto logical_offset = offsets[i];
        auto expected_valid = logical_offset % 3 != 0;
        EXPECT_EQ(valid_data[i], expected_valid);
        const auto& result_vec = result->vectors().vector_array().data(i);
        if (!expected_valid) {
            EXPECT_TRUE(result_vec.has_float_vector());
            EXPECT_EQ(result_vec.float_vector().data_size(), 0);
            continue;
        }
        VerifyVectorResults(
            result_vec, vec_array_col[logical_offset], DataType::VECTOR_FLOAT);
    }
}

TEST(SealedVectorArrayNullable,
     DISABLED_BulkSubscriptAllNullVectorArrayFromIndex) {
    int64_t collection_id = 1;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t index_build_id = 5101;
    int64_t index_version = 5101;

    constexpr int64_t dim = 8;
    constexpr int64_t dataset_size = 8;
    auto schema = std::make_shared<Schema>();
    auto int64_field = schema->AddDebugField("int64", DataType::INT64);
    auto array_vec = schema->AddDebugVectorArrayField("array_vec",
                                                      DataType::VECTOR_FLOAT,
                                                      dim,
                                                      knowhere::metric::MAX_SIM,
                                                      true);
    schema->set_primary_field_id(int64_field);

    auto field_meta = milvus::segcore::gen_field_meta(collection_id,
                                                      partition_id,
                                                      segment_id,
                                                      array_vec.get(),
                                                      DataType::VECTOR_ARRAY,
                                                      DataType::VECTOR_FLOAT,
                                                      true);
    auto index_meta = gen_index_meta(
        segment_id, array_vec.get(), index_build_id, index_version);

    std::string root_path = TestLocalPath;
    auto storage_config = gen_local_storage_config(root_path);
    auto cm = storage::CreateChunkManager(storage_config);
    auto fs = milvus::storage::InitArrowFileSystem(storage_config);
    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, true, dim);
    std::vector<uint8_t> valid_bitmap((dataset_size + 7) / 8, 0);
    std::vector<milvus::VectorArray> vector_arrays;
    field_data->FillFieldData(
        vector_arrays.data(), valid_bitmap.data(), dataset_size, 0);

    auto segment = CreateSealedSegment(schema);
    auto field_data_info = PrepareSingleFieldInsertBinlog(collection_id,
                                                          partition_id,
                                                          segment_id,
                                                          array_vec.get(),
                                                          {field_data},
                                                          cm);
    segment->LoadFieldData(field_data_info);
    auto sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    insert_data.SetFieldDataMeta(field_meta);
    insert_data.SetTimestamps(0, 100);
    auto serialized_bytes = insert_data.Serialize(storage::Remote);

    auto log_path = fmt::format("{}{}/{}/{}/{}/{}",
                                TestLocalPath,
                                collection_id,
                                partition_id,
                                segment_id,
                                array_vec.get(),
                                0);
    auto cm_w = ChunkManagerWrapper(cm);
    cm_w.Write(log_path, serialized_bytes.data(), serialized_bytes.size());

    const auto index_metric = knowhere::metric::MAX_SIM;

    Config config;
    config[milvus::index::INDEX_TYPE] = knowhere::IndexEnum::INDEX_HNSW;
    config[INSERT_FILES_KEY] = std::vector<std::string>{log_path};
    config[knowhere::meta::METRIC_TYPE] = index_metric;
    config[knowhere::indexparam::M] = "16";
    config[knowhere::indexparam::EF] = "10";
    config[DIM_KEY] = dim;
    auto emb_list_hnsw_index = BuildSourceBackedVectorIndex(
        config,
        storage::FileManagerContext(field_meta, index_meta, cm, fs),
        dataset_size);

    auto vec_index =
        dynamic_cast<const index::IVectorReader*>(emb_list_hnsw_index.get());
    ASSERT_NE(vec_index, nullptr);
    EXPECT_TRUE(vec_index->HasValidData());
    EXPECT_EQ(vec_index->ValidCount(), 0);
    EXPECT_TRUE(vec_index->HasRawData());

    LoadIndexInfo load_info{};
    load_info.field_id = array_vec.get();
    load_info.field_type = DataType::VECTOR_ARRAY;
    load_info.element_type = DataType::VECTOR_FLOAT;
    load_info.index_params = GenIndexParams(emb_list_hnsw_index.get());
    SetTestIndexMetadata(
        load_info, *emb_list_hnsw_index, index::families::kVectorMem);
    load_info.index = CreateTestIndex("test", std::move(emb_list_hnsw_index));
    load_info.index_params["metric_type"] = knowhere::metric::MAX_SIM;

    segment->DropFieldData(array_vec);
    segment->LoadIndex(load_info);

    std::vector<int64_t> offsets = {0, 1, 7};
    auto result = sealed->bulk_subscript(
        nullptr, array_vec, offsets.data(), offsets.size());

    ASSERT_NE(result, nullptr);
    const auto& valid_data = GetFieldDataRowValidData(*result);
    ASSERT_EQ(valid_data.size(), offsets.size());
    ASSERT_EQ(result->vectors().vector_array().data_size(), offsets.size());
    for (int i = 0; i < valid_data.size(); ++i) {
        EXPECT_FALSE(valid_data[i]);
        EXPECT_EQ(
            result->vectors().vector_array().data(i).float_vector().data_size(),
            0);
    }
}

TEST(SealedVectorArrayFallback,
     BulkSubscriptVectorArrayFallsBackToFieldDataWhenIndexHasNoRawData) {
    constexpr int64_t collection_id = 1;
    constexpr int64_t partition_id = 2;
    constexpr int64_t segment_id = 3;
    constexpr int64_t index_build_id = 7000;
    constexpr int64_t index_version = 7000;
    constexpr int64_t dataset_size = 100;
    constexpr int64_t emb_list_len = 2;
    constexpr int64_t dim = 4;
    const auto element_type = DataType::VECTOR_FLOAT;
    const auto metric_type = knowhere::metric::MAX_SIM;

    auto schema = std::make_shared<Schema>();
    auto int64_field = schema->AddDebugField("int64", DataType::INT64);
    auto array_vec = schema->AddDebugVectorArrayField(
        "array_vec", element_type, dim, metric_type);
    schema->set_primary_field_id(int64_field);

    auto field_meta = milvus::segcore::gen_field_meta(collection_id,
                                                      partition_id,
                                                      segment_id,
                                                      array_vec.get(),
                                                      DataType::VECTOR_ARRAY,
                                                      element_type,
                                                      false);
    auto index_meta = gen_index_meta(
        segment_id, array_vec.get(), index_build_id, index_version);

    auto dataset = DataGen(schema, dataset_size, 42, 0, 1, emb_list_len);

    std::string root_path = TestLocalPath;
    auto storage_config = gen_local_storage_config(root_path);
    auto cm = storage::CreateChunkManager(storage_config);
    auto fs = milvus::storage::InitArrowFileSystem(storage_config);
    auto vec_array_col = dataset.get_col<VectorFieldProto>(array_vec);
    std::vector<milvus::VectorArray> vector_arrays;
    for (auto& v : vec_array_col) {
        vector_arrays.push_back(milvus::VectorArray(v, false));
    }
    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, element_type, false, dim);
    field_data->FillFieldData(vector_arrays.data(), vector_arrays.size());

    auto segment = CreateSealedSegment(schema);
    auto field_data_info = PrepareSingleFieldInsertBinlog(collection_id,
                                                          partition_id,
                                                          segment_id,
                                                          array_vec.get(),
                                                          {field_data},
                                                          cm);
    segment->LoadFieldData(field_data_info);

    auto sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    insert_data.SetFieldDataMeta(field_meta);
    insert_data.SetTimestamps(0, 100);
    auto serialized_bytes = insert_data.Serialize(storage::Remote);

    auto log_path = fmt::format("{}{}/{}/{}/{}/{}",
                                TestLocalPath,
                                collection_id,
                                partition_id,
                                segment_id,
                                array_vec.get(),
                                0);
    auto cm_w = ChunkManagerWrapper(cm);
    cm_w.Write(log_path, serialized_bytes.data(), serialized_bytes.size());

    const auto index_metric = metric_type;

    Config config;
    config[milvus::index::INDEX_TYPE] = knowhere::IndexEnum::INDEX_HNSW_SQ;
    config[INSERT_FILES_KEY] = std::vector<std::string>{log_path};
    config[knowhere::meta::METRIC_TYPE] = index_metric;
    config[knowhere::indexparam::M] = "16";
    config[knowhere::indexparam::EF] = "10";
    config[knowhere::indexparam::SQ_TYPE] = "SQ8";
    config[DIM_KEY] = dim;
    auto emb_list_hnsw_sq_index = BuildSourceBackedVectorIndex(
        config,
        storage::FileManagerContext(field_meta, index_meta, cm, fs),
        dataset_size);

    auto index_params = GenIndexParams(emb_list_hnsw_sq_index.get());
    index_params["metric_type"] = metric_type;
    auto request = milvus::index::IndexLoadResource(
        DataType::VECTOR_ARRAY,
        element_type,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        0,
        index_params,
        false,
        dataset_size * emb_list_len,
        dim);
    ASSERT_FALSE(request.has_raw_data);

    LoadIndexInfo load_info{};
    load_info.field_id = array_vec.get();
    load_info.field_type = DataType::VECTOR_ARRAY;
    load_info.element_type = element_type;
    load_info.index_params = index_params;
    SetTestIndexMetadata(
        load_info, *emb_list_hnsw_sq_index, index::families::kVectorMem);
    load_info.index =
        CreateTestIndex("test", std::move(emb_list_hnsw_sq_index));

    ASSERT_TRUE(segment->HasFieldData(array_vec));
    segment->LoadIndex(load_info);
    ASSERT_TRUE(segment->HasFieldData(array_vec));

    auto ids_ds = GenRandomIds(dataset_size);
    auto result = sealed->bulk_subscript(
        nullptr, array_vec, ids_ds->GetIds(), dataset_size);

    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->vectors().vector_array().data_size(), dataset_size);

    for (int64_t i = 0; i < dataset_size; ++i) {
        auto result_vec = result->vectors().vector_array().data()[i];
        auto expected_vec = vec_array_col[ids_ds->GetIds()[i]];
        VerifyVectorResults(result_vec, expected_vec, element_type);
    }
}

#ifdef BUILD_DISK_ANN
TEST_P(SealedVectorArrayTest, DISABLED_BulkSubscriptVectorArrayFromDiskIndex) {
    // DiskANN only registers fp32, fp16, bf16
    if (element_type == DataType::VECTOR_BINARY ||
        element_type == DataType::VECTOR_INT8) {
        GTEST_SKIP() << "DiskANN does not support this element type";
    }

    int64_t collection_id = 1;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t index_build_id = 6000;
    int64_t index_version = 6000;

    auto schema = std::make_shared<Schema>();
    auto int64_field = schema->AddDebugField("int64", DataType::INT64);
    auto array_vec = schema->AddDebugVectorArrayField(
        "array_vec", element_type, dim, metric_type);
    schema->set_primary_field_id(int64_field);

    auto field_meta = milvus::segcore::gen_field_meta(collection_id,
                                                      partition_id,
                                                      segment_id,
                                                      array_vec.get(),
                                                      DataType::VECTOR_ARRAY,
                                                      element_type,
                                                      false);
    auto index_meta = gen_index_meta(
        segment_id, array_vec.get(), index_build_id, index_version);

    int64_t dataset_size = 100;
    auto emb_list_len = 2;
    auto dataset = DataGen(schema, dataset_size, 42, 0, 1, emb_list_len);

    // prepare field data and binlog
    std::string root_path = TestLocalPath;
    auto storage_config = gen_local_storage_config(root_path);
    auto cm = storage::CreateChunkManager(storage_config);
    auto fs = milvus::storage::InitArrowFileSystem(storage_config);
    auto vec_array_col = dataset.get_col<VectorFieldProto>(array_vec);
    std::vector<milvus::VectorArray> vector_arrays;
    for (auto& v : vec_array_col) {
        vector_arrays.push_back(milvus::VectorArray(v, false));
    }
    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, element_type, false, dim);
    field_data->FillFieldData(vector_arrays.data(), vector_arrays.size());

    auto segment = CreateSealedSegment(schema);
    auto field_data_info = PrepareSingleFieldInsertBinlog(collection_id,
                                                          partition_id,
                                                          segment_id,
                                                          array_vec.get(),
                                                          {field_data},
                                                          cm);
    segment->LoadFieldData(field_data_info);

    auto sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());

    // serialize binlog for index building
    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    insert_data.SetFieldDataMeta(field_meta);
    insert_data.SetTimestamps(0, 100);
    auto serialized_bytes = insert_data.Serialize(storage::Remote);

    auto log_path = fmt::format("{}{}/{}/{}/{}/{}",
                                TestLocalPath,
                                collection_id,
                                partition_id,
                                segment_id,
                                array_vec.get(),
                                0);
    auto cm_w = ChunkManagerWrapper(cm);
    cm_w.Write(log_path, serialized_bytes.data(), serialized_bytes.size());

    storage::FileManagerContext file_mgr_ctx(field_meta, index_meta, cm, fs);

    Config config;
    config[index::INDEX_TYPE] = knowhere::IndexEnum::INDEX_DISKANN;
    config[INSERT_FILES_KEY] = std::vector<std::string>{log_path};
    config[knowhere::meta::METRIC_TYPE] = metric_type;
    config[DIM_KEY] = dim;
    config[index::DISK_ANN_MAX_DEGREE] = std::to_string(24);
    config[index::DISK_ANN_SEARCH_LIST_SIZE] = std::to_string(56);
    config[index::DISK_ANN_PQ_CODE_BUDGET] = std::to_string(0.001);
    config[index::DISK_ANN_BUILD_DRAM_BUDGET] = std::to_string(2);
    config[index::DISK_ANN_BUILD_THREAD_NUM] = std::to_string(2);
    auto load_conf = generate_load_conf(knowhere::IndexEnum::INDEX_DISKANN,
                                        metric_type,
                                        dataset_size * emb_list_len);
    milvus::OpContext load_context;
    load_context.runtime_load_priority = milvus::LoadSchedulingPriority::High;
    auto loaded_index = BuildSourceBackedVectorIndex(
        config, file_mgr_ctx, dataset_size, load_conf, &load_context);

    // drop field data and load index into segment
    LoadIndexInfo load_info{};
    load_info.field_id = array_vec.get();
    load_info.field_type = DataType::VECTOR_ARRAY;
    load_info.element_type = element_type;
    load_info.index_params =
        GenIndexParams(loaded_index.get(), index::families::kVectorDisk);
    SetTestIndexMetadata(
        load_info, *loaded_index, index::families::kVectorDisk);
    load_info.index = CreateTestIndex("test", std::move(loaded_index));
    load_info.index_params["metric_type"] = metric_type;

    segment->DropFieldData(array_vec);
    segment->LoadIndex(load_info);

    // bulk_subscript should go through get_emb_list -> GetEmbListByIds on disk index
    auto ids_ds = GenRandomIds(dataset_size);
    auto result = sealed->bulk_subscript(
        nullptr, array_vec, ids_ds->GetIds(), dataset_size);

    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->vectors().vector_array().data_size(), dataset_size);

    for (int64_t i = 0; i < dataset_size; ++i) {
        auto result_vec = result->vectors().vector_array().data()[i];
        auto expected_vec = vec_array_col[ids_ds->GetIds()[i]];
        VerifyVectorResults(result_vec, expected_vec, element_type);
    }
}
#endif  // BUILD_DISK_ANN

INSTANTIATE_TEST_SUITE_P(
    VectorArrayTypes,
    SealedVectorArrayTest,
    ::testing::Values(
        std::make_tuple(DataType::VECTOR_FLOAT, "MAX_SIM", 4, "float_max_sim"),
        std::make_tuple(DataType::VECTOR_FLOAT, "MAX_SIM_L2", 4, "float_l2"),
        std::make_tuple(
            DataType::VECTOR_FLOAT16, "MAX_SIM", 4, "float16_max_sim"),
        std::make_tuple(
            DataType::VECTOR_FLOAT16, "MAX_SIM_L2", 4, "float16_l2"),
        std::make_tuple(
            DataType::VECTOR_BFLOAT16, "MAX_SIM", 4, "bfloat16_max_sim"),
        std::make_tuple(
            DataType::VECTOR_BFLOAT16, "MAX_SIM_L2", 4, "bfloat16_l2"),
        std::make_tuple(DataType::VECTOR_INT8, "MAX_SIM", 4, "int8_max_sim"),
        std::make_tuple(DataType::VECTOR_INT8, "MAX_SIM_L2", 4, "int8_l2"),
        std::make_tuple(
            DataType::VECTOR_BINARY, "MAX_SIM_HAMMING", 32, "binary_hamming"),
        std::make_tuple(
            DataType::VECTOR_BINARY, "MAX_SIM_JACCARD", 32, "binary_jaccard")),
    [](const ::testing::TestParamInfo<VectorArrayTestParam>& info) {
        return std::get<3>(info.param);
    });

// ==================== DropFieldData Guard Tests ====================

TEST(SealedDropFieldData, SkipPKField) {
    // DropFieldData should skip dropping PK field data
    auto schema = std::make_shared<Schema>();
    auto dim = 4;
    auto metric_type = knowhere::metric::L2;
    auto vec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_id);

    auto N = 100;
    auto dataset = DataGen(schema, N);

    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    // PK field data should be present
    EXPECT_TRUE(segment->HasFieldData(pk_id));

    // Try to drop PK field - should be skipped
    segment->DropFieldData(pk_id);

    // PK field data should still be present (protected)
    EXPECT_TRUE(segment->HasFieldData(pk_id));
}

TEST(SealedDropFieldData, DropNonPKField) {
    // DropFieldData should successfully drop non-PK, non-column-group fields
    auto schema = std::make_shared<Schema>();
    auto dim = 4;
    auto metric_type = knowhere::metric::L2;
    auto vec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_id);

    auto N = 100;
    auto dataset = DataGen(schema, N);

    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    // Vec field data should be present
    EXPECT_TRUE(segment->HasFieldData(vec_id));

    // Drop vec field - should succeed (not PK, not column group)
    segment->DropFieldData(vec_id);

    // Vec field data should be gone
    EXPECT_FALSE(segment->HasFieldData(vec_id));
}

TEST(SealedDropFieldData, PKFieldStillDropsBinlogIndex) {
    // When dropping PK field, field data is preserved but binlog index
    // (if present) should still be cleared.
    auto schema = std::make_shared<Schema>();
    auto dim = 4;
    auto metric_type = knowhere::metric::L2;
    auto vec_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, metric_type);
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_id);

    auto N = 100;
    auto dataset = DataGen(schema, N);

    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    // PK field data should be present
    EXPECT_TRUE(segment->HasFieldData(pk_id));

    // Drop PK field - field data should remain
    segment->DropFieldData(pk_id);
    EXPECT_TRUE(segment->HasFieldData(pk_id));

    // Drop again - should be a no-op (idempotent)
    segment->DropFieldData(pk_id);
    EXPECT_TRUE(segment->HasFieldData(pk_id));
}

TEST(SealedSegmentReopen, LazySchemaReopenFailsFastWhileReadLeaseActive) {
    auto old_schema = std::make_shared<Schema>();
    auto old_pk_id = old_schema->AddDebugField("pk", DataType::INT64);
    old_schema->set_primary_field_id(old_pk_id);
    old_schema->set_schema_version(100);

    auto new_schema = std::make_shared<Schema>();
    auto new_pk_id = new_schema->AddDebugField("pk", DataType::INT64);
    auto new_field = new_schema->AddDebugField("new_field", DataType::INT64);
    new_schema->set_primary_field_id(new_pk_id);
    new_schema->set_schema_version(200);

    auto dataset = DataGen(old_schema, 1);
    auto segment = CreateSealedWithFieldDataLoaded(old_schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto read_lease = sealed->AcquireReadLease(folly::CancellationToken());
    auto started = std::chrono::steady_clock::now();
    bool rejected = false;
    try {
        sealed->LazyCheckSchema(new_schema, nullptr);
    } catch (const SegcoreError& error) {
        rejected = true;
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyOtherException);
        EXPECT_NE(std::string(error.what()).find("segment read gate busy"),
                  std::string::npos);
    }
    auto elapsed = std::chrono::steady_clock::now() - started;

    EXPECT_TRUE(rejected);
    EXPECT_LT(elapsed, std::chrono::seconds(1));
    EXPECT_FALSE(sealed->TestReadGateWriterPending());
    EXPECT_EQ(sealed->TestGetSchemaSnapshot()->get_schema_version(), 100);

    // The failed lazy publisher must leave the gate open.
    auto second_read_lease =
        sealed->AcquireReadLease(folly::CancellationToken());
    EXPECT_TRUE(second_read_lease->valid());
    read_lease.reset();
    second_read_lease.reset();

    EXPECT_NO_THROW(sealed->LazyCheckSchema(new_schema, nullptr));
    EXPECT_EQ(sealed->TestGetSchemaSnapshot()->get_schema_version(), 200);
    EXPECT_TRUE(sealed->HasFieldData(new_field));
}

TEST(SealedSegmentReopen, LazySchemaReopenDoesNotWaitForReopenMutex) {
    auto old_schema = std::make_shared<Schema>();
    auto old_pk_id = old_schema->AddDebugField("pk", DataType::INT64);
    old_schema->set_primary_field_id(old_pk_id);
    old_schema->set_schema_version(100);

    auto middle_schema = std::make_shared<Schema>();
    auto middle_pk_id = middle_schema->AddDebugField("pk", DataType::INT64);
    middle_schema->AddDebugField("middle_field", DataType::INT64);
    middle_schema->set_primary_field_id(middle_pk_id);
    middle_schema->set_schema_version(200);

    auto newest_schema = std::make_shared<Schema>();
    auto newest_pk_id = newest_schema->AddDebugField("pk", DataType::INT64);
    newest_schema->AddDebugField("middle_field", DataType::INT64);
    newest_schema->AddDebugField("newest_field", DataType::INT64);
    newest_schema->set_primary_field_id(newest_pk_id);
    newest_schema->set_schema_version(300);

    auto dataset = DataGen(old_schema, 1);
    auto segment = CreateSealedWithFieldDataLoaded(old_schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto read_lease = sealed->AcquireReadLease(folly::CancellationToken());
    std::thread explicit_reopen([&] { sealed->Reopen(middle_schema); });

    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!sealed->TestReadGateWriterPending() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    bool writer_pending = sealed->TestReadGateWriterPending();

    bool rejected = false;
    auto started = std::chrono::steady_clock::now();
    if (writer_pending) {
        try {
            sealed->LazyCheckSchema(newest_schema, nullptr);
        } catch (const SegcoreError& error) {
            rejected = true;
            EXPECT_EQ(error.get_error_code(), ErrorCode::FollyOtherException);
            EXPECT_NE(std::string(error.what()).find("segment read gate busy"),
                      std::string::npos);
        }
    }
    auto elapsed = std::chrono::steady_clock::now() - started;

    // Always release and join before asserting so a failure cannot leave a
    // joinable thread behind.
    read_lease.reset();
    explicit_reopen.join();

    ASSERT_TRUE(writer_pending);
    EXPECT_TRUE(rejected);
    EXPECT_LT(elapsed, std::chrono::seconds(1));
    EXPECT_EQ(sealed->TestGetSchemaSnapshot()->get_schema_version(), 200);

    EXPECT_NO_THROW(sealed->LazyCheckSchema(newest_schema, nullptr));
    EXPECT_EQ(sealed->TestGetSchemaSnapshot()->get_schema_version(), 300);
}

TEST(SealedSegmentReopen, ReplayedDeletesSurviveReopen) {
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_id);
    schema->set_schema_version(100);
    auto dataset = DataGen(schema, 10);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto pks = dataset.get_col<int64_t>(pk_id);
    auto ids = std::make_unique<IdArray>();
    ids->mutable_int_id()->add_data(pks[0]);
    std::vector<Timestamp> timestamps{1000};
    LoadDeletedRecordInfo deletes = {timestamps.data(), ids.get(), 1};
    segment->LoadDeletedRecord(deletes);
    ASSERT_EQ(segment->get_deleted_count(), 1);

    // A later reopen must retain deletes; retrying their application is idempotent.
    auto next_schema = std::make_shared<Schema>();
    auto next_pk = next_schema->AddDebugField("pk", DataType::INT64);
    next_schema->set_primary_field_id(next_pk);
    next_schema->set_schema_version(101);
    EXPECT_NO_THROW(sealed->Reopen(next_schema));
    segment->LoadDeletedRecord(deletes);
    EXPECT_EQ(segment->get_deleted_count(), 1);
    BitsetType mask(10, false);
    auto view = BitsetTypeView(mask);
    segment->mask_with_delete(view, 10, 2000);
    EXPECT_EQ(mask.count(), 1);
}

TEST(SealedSegmentReopen, SchemaOnlyReopenPublishesDefaultFilledState) {
    auto old_schema = std::make_shared<Schema>();
    old_schema->AddDebugField("pk", DataType::INT64);
    old_schema->set_primary_field_id(FieldId(100));
    old_schema->set_schema_version(100);

    auto new_schema = std::make_shared<Schema>();
    new_schema->AddDebugField("pk", DataType::INT64);
    new_schema->AddDebugField("new_field", DataType::INT64);
    new_schema->set_primary_field_id(FieldId(100));
    new_schema->set_schema_version(200);

    auto dataset = DataGen(old_schema, 1);
    auto segment = CreateSealedWithFieldDataLoaded(old_schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    EXPECT_NO_THROW(sealed->Reopen(new_schema));
    EXPECT_TRUE(sealed->HasFieldData(FieldId(101)));

    auto snapshot = sealed->TestGetLoadInfoSnapshot();
    EXPECT_TRUE(snapshot->IsFieldFilledWithDefault(FieldId(101)));
}

TEST(SealedSegmentLoad, LoadPublishesDefaultFilledStateAfterCompact) {
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    auto new_field = schema->AddDebugField("new_field", DataType::INT64);
    schema->set_primary_field_id(pk_id);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    const size_t N = 1;
    std::vector<int64_t> pks = {1};
    auto pk_field_data =
        storage::CreateFieldData(DataType::INT64, DataType::NONE, false, 1, N);
    pk_field_data->FillFieldData(pks.data(), N);
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto pk_load_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                       kPartitionID,
                                                       kSegmentID,
                                                       pk_id.get(),
                                                       {pk_field_data},
                                                       cm);

    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(kSegmentID);
    proto.set_partitionid(kPartitionID);
    proto.set_collectionid(kCollectionID);
    proto.set_num_of_rows(N);
    for (const auto& [field_id, field_info] : pk_load_info.field_infos) {
        auto* binlog = proto.add_binlog_paths();
        binlog->set_fieldid(field_id);
        for (int i = 0; i < field_info.insert_files.size(); ++i) {
            auto* log = binlog->add_binlogs();
            log->set_log_path(field_info.insert_files[i]);
            log->set_entries_num(field_info.entries_nums[i]);
            log->set_log_size(field_info.memory_sizes[i]);
        }
    }

    sealed->SetLoadInfo(proto);

    milvus::tracer::TraceContext trace_ctx;
    milvus::OpContext op_ctx;
    ASSERT_NO_THROW(sealed->Load(trace_ctx, &op_ctx));
    EXPECT_TRUE(sealed->HasFieldData(new_field));
    EXPECT_TRUE(
        sealed->TestGetSegmentLoadInfo()->IsFieldFilledWithDefault(new_field));
}

TEST(SealedSegmentLoad, RetainedIndexPreservesDefaultMarkerWithoutColumn) {
    LazyIndexSlotConfigGuard enabled(true);
    auto [schema, scalar] = MakeLazyScalarSchema();
    const auto pk = schema->get_primary_field_id().value();
    auto segment = CreateSealedSegment(schema, nullptr, kSegmentID);
    auto* sealed = static_cast<ChunkedSegmentSealedImpl*>(segment.get());
    proto::segcore::SegmentLoadInfo target;
    target.set_segmentid(kSegmentID);
    target.set_num_of_rows(3);
    target.set_storageversion(1);
    auto* group = target.add_binlog_paths();
    group->set_fieldid(pk.get());
    group->add_binlogs()->set_log_path("/unchanged/pk");
    sealed->SetLoadInfo(target);

    // The independently installed index supplies a schema-evolution field
    // that has no source in either load-info snapshot.
    LoadIndexInfo info{};
    info.field_id = scalar.get();
    info.field_type = DataType::INT64;
    info.schema = (*schema)[scalar].ToProto();
    info.index_id = 7002;
    info.num_rows = 3;
    info.warmup_policy = "disable";
    info.index_params = {{index::INDEX_TYPE, index::ASCENDING_SORT},
                         {LOAD_PRIORITY, "HIGH"}};
    PrepareLazySealedIndexSlot(info);
    sealed->LoadIndex(info);
    ASSERT_TRUE(sealed->IndexHasRawData(scalar));
    auto plan = sealed->PrepareLoadPlan(nullptr, &target);
    EXPECT_TRUE(plan->diff.fields_to_fill_default.empty());
    EXPECT_TRUE(plan->diff.default_field_policies.empty());
    EXPECT_EQ(plan->diff.default_fields_to_mark_only,
              std::vector<FieldId>{scalar});
    EXPECT_TRUE(plan->diff.HasChanges());
    ASSERT_TRUE(sealed->ExecuteLoadPlan(nullptr, *plan));
    // HasFieldData includes the logical marker. Inspect storage separately.
    EXPECT_TRUE(sealed->HasFieldData(scalar));
    EXPECT_FALSE(
        sealed->TestGetPublishedStateSnapshot()->runtime->fields.contains(
            scalar));
    EXPECT_TRUE(
        sealed->TestGetSegmentLoadInfo()->IsFieldFilledWithDefault(scalar));
    auto again = sealed->PrepareLoadPlan(nullptr, &target);
    EXPECT_TRUE(again->diff.fields_to_fill_default.empty());
    EXPECT_TRUE(again->diff.default_fields_to_mark_only.empty());
}

TEST(SealedSegmentLoad, PreparedTextBuildChargesLazyScalarSource) {
    LazyIndexSlotConfigGuard enabled(true);
    auto& config = SegcoreConfig::default_config();
    const auto prefer = config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard(
        [&] { config.set_prefer_field_data_when_index_has_raw_data(prefer); });
    auto schema = MakeLazyVectorSchema(128).first;
    std::map<std::string, std::string> analyzer_params;
    auto text = schema->AddDebugVarcharField(FieldName("body"),
                                             DataType::VARCHAR,
                                             1024,
                                             false,
                                             true,
                                             true,
                                             analyzer_params,
                                             std::nullopt);
    auto segment = CreateSealedSegment(schema, nullptr, kSegmentID, config);
    auto* sealed = static_cast<ChunkedSegmentSealedImpl*>(segment.get());
    proto::segcore::SegmentLoadInfo target;
    target.set_segmentid(kSegmentID);
    target.set_storageversion(2);
    target.set_num_of_rows(100);
    auto* group = target.add_binlog_paths();
    group->set_fieldid(text.get());
    group->add_child_fields(text.get());
    auto* log = group->add_binlogs();
    log->set_log_path("/unused/raw");
    log->set_entries_num(100);
    log->set_memory_size(4096);
    auto* index = target.add_index_infos();
    index->set_fieldid(text.get());
    index->set_indexid(8001);
    index->set_index_size(8192);
    index->set_buildid(8001);
    index->set_current_scalar_index_version(3);
    index->add_index_file_paths("/unused/index");
    auto* param = index->add_index_params();
    param->set_key("index_type");
    param->set_value(milvus::index::MARISA_TRIE);
    param = index->add_index_params();
    param->set_key("warmup");
    param->set_value("disable");
    sealed->SetLoadInfo(target);
    for (bool keep_raw : {false, true}) {
        config.set_prefer_field_data_when_index_has_raw_data(keep_raw);
        auto plan = sealed->PrepareLoadPlan(nullptr);
        auto& diff = plan->diff;
        ASSERT_EQ(diff.text_indexes_to_create.at(text).reads_scalar_index,
                  !keep_raw);
        auto& action = diff.indexes_to_load.at(text).front();
        ASSERT_TRUE(action.use_lazy_slot);
        for (bool mmap : {false, true}) {
            action.enable_mmap = mmap;
            const auto estimate = [&] {
                return EstimateLoadDiffResources(
                           plan->load_info, diff, plan->fields)
                    .profile;
            };
            const auto lazy = estimate();
            action.use_lazy_slot = false;
            const auto eager = estimate();
            action.use_lazy_slot = true;
            auto disk = [](const auto& p) {
                return p.added_usage.disk_bytes + p.private_overhead.disk_bytes;
            };
            if (keep_raw) {
                EXPECT_LT(disk(lazy), disk(eager));
            } else {
                EXPECT_EQ(disk(lazy), disk(eager));
                EXPECT_EQ(lazy.added_usage.memory_bytes,
                          eager.added_usage.memory_bytes);
                EXPECT_EQ(lazy.private_overhead.memory_bytes,
                          eager.private_overhead.memory_bytes);
            }
        }
    }
}

TEST(SealedSegmentLoad, PreparedRawGroupMatchesEstimate) {
    auto& config = SegcoreConfig::default_config();
    const auto prefer = config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard(
        [&] { config.set_prefer_field_data_when_index_has_raw_data(prefer); });
    auto [schema, vec] = MakeLazyVectorSchema(128);
    const auto pk = schema->get_primary_field_id().value();
    auto segment =
        CreateSealedSegment(schema, nullptr, kSegmentID, config, true);
    auto* sealed = static_cast<ChunkedSegmentSealedImpl*>(segment.get());
    proto::segcore::SegmentLoadInfo target;
    target.set_segmentid(kSegmentID);
    target.set_storageversion(1);
    target.set_num_of_rows(1024);
    for (const auto field : {vec, pk}) {
        auto* index = target.add_index_infos();
        index->set_fieldid(field.get());
        index->set_indexid(field.get());
        index->add_index_file_paths("/unused/index");
        auto* param = index->add_index_params();
        param->set_key("index_type");
        param->set_value(field == vec ? "IVF_FLAT" : "STL_SORT");
        if (field == vec) {
            param = index->add_index_params();
            param->set_key("metric_type");
            param->set_value("L2");
        }
        auto* group = target.add_binlog_paths();
        group->set_fieldid(field.get());
        auto* log = group->add_binlogs();
        log->set_log_path("/unused/raw");
        log->set_entries_num(1024);
        log->set_memory_size(field == vec ? 1LL << 30 : 8192);
    }
    sealed->SetLoadInfo(target);
    config.set_prefer_field_data_when_index_has_raw_data(false);
    auto skipped = sealed->PrepareLoadPlan(nullptr);
    ASSERT_TRUE(skipped->load_info.FieldIndexHasRawData(vec));
    ASSERT_FALSE(skipped->load_info.FieldIndexHasRawData(pk));
    ASSERT_EQ(skipped->diff.binlogs_to_load.size(), 1);
    EXPECT_EQ(skipped->diff.binlogs_to_load.front().first,
              std::vector<FieldId>{pk});
    config.set_prefer_field_data_when_index_has_raw_data(true);
    auto retained = sealed->PrepareLoadPlan(nullptr);
    ASSERT_EQ(retained->diff.binlogs_to_load.size(), 2);
    auto estimate = [](const auto& plan) {
        return EstimateLoadDiffResources(plan.load_info, plan.diff, plan.fields)
            .profile.added_usage;
    };
    const auto without_raw = estimate(*skipped);
    const auto with_raw = estimate(*retained);
    EXPECT_GT(with_raw.memory_bytes + with_raw.disk_bytes,
              without_raw.memory_bytes + without_raw.disk_bytes);

    // A grouped projection containing the sorted PK must still be read.
    config.set_prefer_field_data_when_index_has_raw_data(false);
    target.set_storageversion(2);
    target.mutable_binlog_paths()->RemoveLast();
    auto* group = target.mutable_binlog_paths(0);
    group->add_child_fields(vec.get());
    group->add_child_fields(pk.get());
    sealed->SetLoadInfo(target);
    auto mixed = sealed->PrepareLoadPlan(nullptr);
    ASSERT_EQ(mixed->diff.binlogs_to_load.size(), 1);
    EXPECT_EQ(mixed->diff.binlogs_to_load.front().first.size(), 2);
}

TEST(SealedSegmentLoad, StagedIndexCapabilitySkipsUnavailableRawBinlog) {
    LazyIndexSlotConfigGuard enabled(true);
    auto& config = SegcoreConfig::default_config();
    const auto prefer_field_data =
        config.get_prefer_field_data_when_index_has_raw_data();
    auto restore_config = folly::makeGuard([&] {
        config.set_prefer_field_data_when_index_has_raw_data(prefer_field_data);
    });
    config.set_prefer_field_data_when_index_has_raw_data(false);
    auto [schema, scalar] = MakeLazyScalarSchema();
    auto schema_proto = schema->ToProto();
    AddWarmupProperty(schema_proto, "warmup.scalarField", "sync");
    schema = Schema::ParseFrom(schema_proto);
    const auto dataset = DataGen(schema, 3);
    const auto raw =
        PrepareInsertBinlog(kCollectionID,
                            kPartitionID,
                            kSegmentID,
                            dataset,
                            storage::RemoteChunkManagerSingleton::GetInstance()
                                .GetRemoteChunkManager());
    proto::segcore::SegmentLoadInfo target;
    target.set_segmentid(kSegmentID);
    target.set_partitionid(kPartitionID);
    target.set_collectionid(kCollectionID);
    target.set_num_of_rows(3);
    target.set_storageversion(1);
    for (const auto& [field_id, field_info] : raw.field_infos) {
        if (field_id < START_USER_FIELDID) {
            continue;
        }
        auto* binlog = target.add_binlog_paths();
        binlog->set_fieldid(field_id);
        for (size_t i = 0; i < field_info.insert_files.size(); ++i) {
            auto* file = binlog->add_binlogs();
            file->set_log_path(field_id == scalar.get()
                                   ? field_info.insert_files[i] + "-missing"
                                   : field_info.insert_files[i]);
            file->set_entries_num(field_info.entries_nums[i]);
            file->set_memory_size(field_info.memory_sizes[i]);
        }
    }
    auto* index = target.add_index_infos();
    index->set_fieldid(scalar.get());
    index->set_indexid(8001);
    index->set_buildid(8001);
    index->set_current_scalar_index_version(3);
    index->add_index_file_paths("/lazy-index-not-pinned");
    auto* param = index->add_index_params();
    param->set_key(milvus::index::INDEX_TYPE);
    param->set_value(milvus::index::ASCENDING_SORT);
    param = index->add_index_params();
    param->set_key("warmup");
    param->set_value("disable");
    param = index->add_index_params();
    param->set_key(milvus::LOAD_PRIORITY);
    param->set_value("HIGH");
    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetLoadInfo(target);
    OpContext context;
    auto plan = sealed->PrepareLoadPlan(&context);
    config.set_prefer_field_data_when_index_has_raw_data(true);
    ASSERT_TRUE(sealed->ExecuteLoadPlan(&context, *plan));
    config.set_prefer_field_data_when_index_has_raw_data(false);
    EXPECT_TRUE(sealed->HasIndex(scalar));
    EXPECT_FALSE(sealed->HasFieldData(scalar));

    target.mutable_index_infos(0)->set_indexid(8002);
    target.mutable_index_infos(0)->set_buildid(8002);
    for (auto& binlog : *target.mutable_binlog_paths()) {
        if (binlog.fieldid() == scalar.get()) {
            binlog.mutable_binlogs(0)->set_log_path("/replacement-raw-missing");
        }
    }
    ASSERT_NO_THROW(sealed->Reopen(&context, target));
    EXPECT_TRUE(sealed->HasIndex(scalar));
    EXPECT_FALSE(sealed->HasFieldData(scalar));

    // A retained persisted index still supplies raw data when only binlogs change.
    for (auto& binlog : *target.mutable_binlog_paths()) {
        if (binlog.fieldid() == scalar.get()) {
            binlog.mutable_binlogs(0)->set_log_path(
                "/retained-index-raw-missing");
        }
    }
    ASSERT_NO_THROW(sealed->Reopen(&context, target));
    EXPECT_TRUE(sealed->HasIndex(scalar));
    EXPECT_FALSE(sealed->HasFieldData(scalar));

    // Without the target index, the missing raw data must fail the reopen.
    const auto before = sealed->TestGetPublishedStateSnapshot();
    target.clear_index_infos();
    EXPECT_THROW(sealed->Reopen(&context, target), std::exception);
    EXPECT_EQ(sealed->TestGetPublishedStateSnapshot(), before);
}

TEST(SealedSegmentLoad, ReopenOneToTwoScalarIndexesLoadsRawColumnAndRetrieves) {
    LazyIndexSlotConfigGuard enabled(true);
    auto& config = SegcoreConfig::default_config();
    const auto prefer_field_data =
        config.get_prefer_field_data_when_index_has_raw_data();
    auto restore_config = folly::makeGuard([&] {
        config.set_prefer_field_data_when_index_has_raw_data(prefer_field_data);
    });
    config.set_prefer_field_data_when_index_has_raw_data(false);

    auto [schema, scalar] = MakeLazyScalarSchema();
    auto schema_proto = schema->ToProto();
    AddWarmupProperty(schema_proto, "warmup.scalarField", "sync");
    schema = Schema::ParseFrom(schema_proto);

    constexpr int64_t rows = 4;
    const auto dataset = DataGen(schema, rows);
    const auto expected = dataset.get_col<int64_t>(scalar);
    const auto raw =
        PrepareInsertBinlog(kCollectionID,
                            kPartitionID,
                            kSegmentID,
                            dataset,
                            storage::RemoteChunkManagerSingleton::GetInstance()
                                .GetRemoteChunkManager());

    proto::segcore::SegmentLoadInfo target;
    target.set_segmentid(kSegmentID);
    target.set_partitionid(kPartitionID);
    target.set_collectionid(kCollectionID);
    target.set_num_of_rows(rows);
    target.set_storageversion(1);
    for (const auto& [field_id, field_info] : raw.field_infos) {
        if (field_id < START_USER_FIELDID) {
            continue;
        }
        auto* binlog = target.add_binlog_paths();
        binlog->set_fieldid(field_id);
        for (size_t i = 0; i < field_info.insert_files.size(); ++i) {
            auto* file = binlog->add_binlogs();
            file->set_log_path(field_info.insert_files[i]);
            file->set_entries_num(field_info.entries_nums[i]);
            file->set_log_size(field_info.memory_sizes[i]);
            file->set_memory_size(field_info.memory_sizes[i]);
        }
    }

    auto append_lazy_index = [&](int64_t index_id,
                                 const std::string& index_type,
                                 const std::string& warmup,
                                 const std::string& file_path) {
        auto* index = target.add_index_infos();
        index->set_fieldid(scalar.get());
        index->set_indexid(index_id);
        index->set_buildid(index_id);
        index->set_current_scalar_index_version(3);
        index->add_index_file_paths(file_path);
        auto* param = index->add_index_params();
        param->set_key(milvus::index::INDEX_TYPE);
        param->set_value(index_type);
        param = index->add_index_params();
        param->set_key("warmup");
        param->set_value(warmup);
        param = index->add_index_params();
        param->set_key(milvus::LOAD_PRIORITY);
        param->set_value("HIGH");
    };

    // Initial Load with a single raw-data-capable scalar index skips raw data.
    append_lazy_index(
        8101, milvus::index::ASCENDING_SORT, "disable", "/lazy-sort-8101");

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetLoadInfo(target);
    milvus::tracer::TraceContext trace_ctx{};
    OpContext context;
    ASSERT_NO_THROW(sealed->Load(trace_ctx, &context));
    EXPECT_TRUE(sealed->HasIndex(scalar));
    EXPECT_FALSE(sealed->HasFieldData(scalar));
    EXPECT_TRUE(sealed->IndexHasRawData(scalar));
    EXPECT_TRUE(sealed->HasRawData(scalar.get()));

    // Reopen adding a second scalar index on the same field must fetch raw data.
    append_lazy_index(8102,
                      milvus::index::INVERTED_INDEX_TYPE,
                      "disable",
                      "/lazy-inverted-8102");
    ASSERT_NO_THROW(sealed->Reopen(&context, target));
    EXPECT_TRUE(sealed->HasIndex(scalar));
    EXPECT_EQ(sealed->ResolveIndexCapability(nullptr, scalar).entries().size(),
              2u);
    EXPECT_TRUE(sealed->HasFieldData(scalar));
    EXPECT_FALSE(sealed->IndexHasRawData(scalar));
    EXPECT_TRUE(sealed->HasRawData(scalar.get()));

    std::vector<int64_t> offsets = {0, 1, 2, 3};
    const auto field_data =
        sealed->bulk_subscript(&context, scalar, offsets.data(), rows);
    ASSERT_NE(field_data, nullptr);
    ASSERT_TRUE(field_data->has_scalars());
    ASSERT_TRUE(field_data->scalars().has_long_data());
    ASSERT_EQ(field_data->scalars().long_data().data_size(), rows);
    for (int64_t i = 0; i < rows; ++i) {
        EXPECT_EQ(field_data->scalars().long_data().data(i), expected[i]);
    }
}

TEST(SealedSegmentLoad, ReopenMultiIndexPartialFailureDiscardsStagedState) {
    LazyIndexSlotConfigGuard enabled(true);
    auto [schema, scalar] = MakeLazyScalarSchema();
    auto schema_proto = schema->ToProto();
    AddWarmupProperty(schema_proto, "warmup.scalarField", "sync");
    schema = Schema::ParseFrom(schema_proto);

    constexpr int64_t rows = 4;
    const auto dataset = DataGen(schema, rows);
    const auto raw =
        PrepareInsertBinlog(kCollectionID,
                            kPartitionID,
                            kSegmentID,
                            dataset,
                            storage::RemoteChunkManagerSingleton::GetInstance()
                                .GetRemoteChunkManager());

    proto::segcore::SegmentLoadInfo target;
    target.set_segmentid(kSegmentID);
    target.set_partitionid(kPartitionID);
    target.set_collectionid(kCollectionID);
    target.set_num_of_rows(rows);
    target.set_storageversion(1);
    for (const auto& [field_id, field_info] : raw.field_infos) {
        if (field_id < START_USER_FIELDID) {
            continue;
        }
        auto* binlog = target.add_binlog_paths();
        binlog->set_fieldid(field_id);
        for (size_t i = 0; i < field_info.insert_files.size(); ++i) {
            auto* file = binlog->add_binlogs();
            file->set_log_path(field_info.insert_files[i]);
            file->set_entries_num(field_info.entries_nums[i]);
            file->set_log_size(field_info.memory_sizes[i]);
            file->set_memory_size(field_info.memory_sizes[i]);
        }
    }

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetLoadInfo(target);
    milvus::tracer::TraceContext trace_ctx{};
    OpContext context;
    ASSERT_NO_THROW(sealed->Load(trace_ctx, &context));
    ASSERT_FALSE(sealed->HasIndex(scalar));
    const auto before = sealed->TestGetPublishedStateSnapshot();

    // Stage two indexes on the same field in one Reopen batch: the first lazy
    // index succeeds, while the second eager index fails to open its missing
    // artifact. The entire staged state must be discarded atomically.
    auto bad_target = target;
    auto append_index = [&](int64_t index_id,
                            const std::string& index_type,
                            const std::string& warmup,
                            const std::string& file_path) {
        auto* index = bad_target.add_index_infos();
        index->set_fieldid(scalar.get());
        index->set_indexid(index_id);
        index->set_buildid(index_id);
        index->set_current_scalar_index_version(3);
        index->add_index_file_paths(file_path);
        auto* param = index->add_index_params();
        param->set_key(milvus::index::INDEX_TYPE);
        param->set_value(index_type);
        param = index->add_index_params();
        param->set_key("warmup");
        param->set_value(warmup);
        param = index->add_index_params();
        param->set_key(milvus::LOAD_PRIORITY);
        param->set_value("HIGH");
    };
    append_index(
        8201, milvus::index::ASCENDING_SORT, "disable", "/lazy-sort-8201");
    append_index(8202,
                 milvus::index::INVERTED_INDEX_TYPE,
                 "sync",
                 "/missing-inverted-8202");

    EXPECT_THROW(sealed->Reopen(&context, bad_target), std::exception);
    EXPECT_EQ(sealed->TestGetPublishedStateSnapshot(), before);
    EXPECT_FALSE(sealed->HasIndex(scalar));
    EXPECT_TRUE(sealed->IndexRegistrations(scalar).empty());
}

TEST(SealedSegmentReopen, SchemaAwareReopenDiscardsOlderSchema) {
    auto old_schema = std::make_shared<Schema>();
    auto pk_id = old_schema->AddDebugField("pk", DataType::INT64);
    old_schema->set_primary_field_id(pk_id);
    old_schema->set_schema_version(100);

    auto new_schema = std::make_shared<Schema>();
    auto new_pk_id = new_schema->AddDebugField("pk", DataType::INT64);
    auto new_field = new_schema->AddDebugField("new_field", DataType::INT64);
    new_schema->set_primary_field_id(new_pk_id);
    new_schema->set_schema_version(200);

    auto stale_schema = std::make_shared<Schema>();
    auto stale_pk_id = stale_schema->AddDebugField("pk", DataType::INT64);
    stale_schema->set_primary_field_id(stale_pk_id);
    stale_schema->set_schema_version(150);

    auto dataset = DataGen(old_schema, 1);
    auto segment = CreateSealedWithFieldDataLoaded(old_schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    EXPECT_NO_THROW(sealed->Reopen(new_schema));
    ASSERT_TRUE(sealed->TestGetLoadInfoSnapshot()->HasFieldInSchema(new_field));

    proto::segcore::SegmentLoadInfo stale_proto =
        sealed->TestGetSegmentLoadInfo()->GetProto();
    milvus::OpContext op_ctx;
    try {
        sealed->Reopen(&op_ctx, stale_proto, stale_schema);
        FAIL() << "stale reopen should fail";
    } catch (SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), static_cast<ErrorCode>(2046));
    }

    auto snapshot = sealed->TestGetLoadInfoSnapshot();
    EXPECT_TRUE(snapshot->HasFieldInSchema(new_field));
    EXPECT_TRUE(sealed->HasFieldData(new_field));
}

TEST(SealedSegmentReopen, EntrySnapshotPinsReadinessAndOutput) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto value = schema->AddDebugField("value", DataType::INT64);
    schema->set_primary_field_id(pk);
    schema->set_schema_version(100);
    auto dataset = DataGen(schema, 4);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();
    plan.extra_info_opt_.emplace(schema->get_field_id_bitset_size());
    plan.extra_info_opt_->add_involved_field(value);
    auto search = [&](const SegmentReadSnapshotPtr& snapshot) {
        return sealed->SearchWithSnapshot(snapshot,
                                          &plan,
                                          nullptr,
                                          MAX_TIMESTAMP,
                                          {},
                                          0,
                                          0,
                                          0,
                                          /*filter_only=*/true);
    };

    RetrievePlan projection(schema);
    projection.field_ids_ = {value};
    const int64_t offsets[] = {2, 1};
    auto retrieve = [&](const SegmentReadSnapshotPtr& snapshot) {
        return sealed->RetrieveWithSnapshot(
            snapshot, nullptr, &projection, offsets, 2, {});
    };

    // Replay an admitted request without a lease so publication can proceed.
    auto pinned = sealed->CaptureReadSnapshot();
    ASSERT_TRUE(sealed->FieldAccessible(value, pinned));
    auto expected = retrieve(pinned);
    ASSERT_EQ(expected->fields_data_size(), 1);
    sealed->DropFieldData(value);

    auto current = sealed->CaptureReadSnapshot();
    EXPECT_FALSE(sealed->FieldAccessible(value, current));
    EXPECT_THROW(search(current), SegcoreError);
    EXPECT_TRUE(sealed->FieldAccessible(value, pinned));
    auto result = search(pinned);
    EXPECT_EQ(result->read_snapshot_, pinned);
    EXPECT_EQ(result->valid_count_, 4);
    EXPECT_EQ(retrieve(pinned)->fields_data(0).SerializeAsString(),
              expected->fields_data(0).SerializeAsString());
}

TEST(SealedSegmentReopen, PinnedOutputSurvivesFieldRemoval) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto value = schema->AddDebugField("value", DataType::INT64, true);
    auto json = schema->AddDebugField("json", DataType::JSON);
    schema->set_primary_field_id(pk);
    schema->set_schema_version(100);
    auto dataset = DataGen(schema, 4);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto pinned = sealed->ToPublishedState(sealed->CaptureReadSnapshot());
    const int64_t offsets[] = {2, 1, 0};
    const std::vector<std::string> keys = {"int"};
    auto read_value = [&](int64_t count) {
        return sealed->bulk_subscript_from_state(
            pinned, nullptr, value, offsets, count);
    };
    auto read_json = [&](int64_t count) {
        return sealed->bulk_subscript_from_state(
            pinned, nullptr, json, offsets, count, keys);
    };
    auto expected_value = read_value(3);
    auto expected_json = read_json(3);

    auto next_schema = std::make_shared<Schema>();
    auto next_pk = next_schema->AddDebugField("pk", DataType::INT64);
    next_schema->set_primary_field_id(next_pk);
    next_schema->set_schema_version(200);
    sealed->Reopen(next_schema);
    ASSERT_FALSE(sealed->TestGetSchemaSnapshot()->has_field(value));
    ASSERT_FALSE(sealed->TestGetSchemaSnapshot()->has_field(json));

    EXPECT_EQ(read_value(3)->SerializeAsString(),
              expected_value->SerializeAsString());
    EXPECT_EQ(read_json(3)->SerializeAsString(),
              expected_json->SerializeAsString());
    EXPECT_EQ(read_value(0)->type(), proto::schema::DataType::Int64);
    EXPECT_EQ(read_json(0)->type(), proto::schema::DataType::JSON);
}

TEST(SealedSegmentReopen, DropFieldReopenPublishesSchemaAndLoadInfoTogether) {
    auto old_schema = std::make_shared<Schema>();
    auto pk_id = old_schema->AddDebugField("pk", DataType::INT64);
    auto dropped_id = old_schema->AddDebugField("dropped", DataType::INT64);
    old_schema->set_primary_field_id(pk_id);
    old_schema->set_schema_version(100);

    auto dataset = DataGen(old_schema, 4);
    auto segment = CreateSealedWithFieldDataLoaded(old_schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    ASSERT_TRUE(sealed->FieldAccessible(dropped_id));
    ASSERT_TRUE(
        sealed->TestGetLoadInfoSnapshot()->HasFieldInSchema(dropped_id));

    auto new_schema = std::make_shared<Schema>();
    auto new_pk_id = new_schema->AddDebugField("pk", DataType::INT64);
    new_schema->set_primary_field_id(new_pk_id);
    new_schema->set_schema_version(200);

    EXPECT_NO_THROW(sealed->Reopen(new_schema));

    auto schema_snapshot = sealed->TestGetSchemaSnapshot();
    auto load_info_snapshot = sealed->TestGetLoadInfoSnapshot();
    EXPECT_EQ(schema_snapshot->get_schema_version(), 200);
    EXPECT_EQ(schema_snapshot->get_fields().count(dropped_id), 0);
    EXPECT_FALSE(load_info_snapshot->HasFieldInSchema(dropped_id));
    EXPECT_FALSE(sealed->HasFieldData(dropped_id));
    EXPECT_FALSE(sealed->HasIndex(dropped_id));
    EXPECT_FALSE(sealed->FieldAccessible(dropped_id));
}

TEST(SealedSegmentReopen, TextIndexCancellationGuardDoesNotLeakPendingState) {
    std::map<std::string, std::string> analyzer_params;
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    auto text_fid = schema->AddDebugVarcharField(FieldName("text_field"),
                                                 DataType::VARCHAR,
                                                 /*max_length=*/65535,
                                                 /*nullable=*/false,
                                                 /*enable_match=*/true,
                                                 /*enable_analyzer=*/true,
                                                 analyzer_params,
                                                 std::nullopt);
    schema->set_primary_field_id(pk_id);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    EXPECT_FALSE(sealed->TestHasPendingTextIndex(text_fid));
    EXPECT_FALSE(
        sealed->TestGetLoadInfoSnapshot()->HasTextIndexCreated(text_fid));

    sealed->TestRegisterPendingTextIndex(text_fid);

    EXPECT_FALSE(sealed->TestHasPendingTextIndex(text_fid));
    EXPECT_FALSE(
        sealed->TestGetLoadInfoSnapshot()->HasTextIndexCreated(text_fid));
}

TEST(SealedSegmentReopen, RuntimeTextIndexMarkerPublishesToLoadInfoSnapshot) {
    std::map<std::string, std::string> analyzer_params;
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    auto text_fid = schema->AddDebugVarcharField(FieldName("text_field"),
                                                 DataType::VARCHAR,
                                                 /*max_length=*/65535,
                                                 /*nullable=*/false,
                                                 /*enable_match=*/true,
                                                 /*enable_analyzer=*/true,
                                                 analyzer_params,
                                                 std::nullopt);
    schema->set_primary_field_id(pk_id);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(60001);
    proto.set_num_of_rows(0);
    sealed->SetLoadInfo(proto);

    ASSERT_FALSE(
        sealed->TestGetLoadInfoSnapshot()->HasTextIndexCreated(text_fid));
    sealed->TestRecordTextIndexCreated(text_fid);
    EXPECT_TRUE(
        sealed->TestGetLoadInfoSnapshot()->HasTextIndexCreated(text_fid));
}

TEST(SealedSegmentReopen, SchemaOnlyReopenPreservesCreatedTextIndexState) {
    std::map<std::string, std::string> analyzer_params;
    auto old_schema = std::make_shared<Schema>();
    auto pk_id = old_schema->AddDebugField("pk", DataType::INT64);
    auto text_fid = old_schema->AddDebugVarcharField(FieldName("text_field"),
                                                     DataType::VARCHAR,
                                                     /*max_length=*/65535,
                                                     /*nullable=*/false,
                                                     /*enable_match=*/true,
                                                     /*enable_analyzer=*/true,
                                                     analyzer_params,
                                                     std::nullopt);
    auto new_field = FieldId(text_fid.get() + 1);
    old_schema->set_primary_field_id(pk_id);
    old_schema->set_schema_version(100);

    auto new_schema = std::make_shared<Schema>();
    auto new_pk_id = new_schema->AddDebugField("pk", DataType::INT64);
    auto new_text_fid =
        new_schema->AddDebugVarcharField(FieldName("text_field"),
                                         DataType::VARCHAR,
                                         /*max_length=*/65535,
                                         /*nullable=*/false,
                                         /*enable_match=*/true,
                                         /*enable_analyzer=*/true,
                                         analyzer_params,
                                         std::nullopt);
    ASSERT_EQ(new_schema->AddDebugField("new_field", DataType::INT64),
              new_field);
    new_schema->set_primary_field_id(new_pk_id);
    new_schema->set_schema_version(200);
    ASSERT_EQ(text_fid, new_text_fid);

    auto dataset = DataGen(old_schema, 1);
    auto segment = CreateSealedWithFieldDataLoaded(old_schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    sealed->TestRecordTextIndexCreated(text_fid);
    ASSERT_TRUE(
        sealed->TestGetLoadInfoSnapshot()->HasTextIndexCreated(text_fid));

    EXPECT_NO_THROW(sealed->Reopen(new_schema));
    auto snapshot = sealed->TestGetLoadInfoSnapshot();
    EXPECT_TRUE(snapshot->HasTextIndexCreated(text_fid));
    EXPECT_TRUE(snapshot->HasFieldInSchema(new_field));
}

TEST(SealedSegmentReopen, TextBuildUsesPlannedDataPreparation) {
    auto& middle = ThreadPools::GetExecutor(ThreadPoolPriority::MIDDLE);
    const auto previous_threads = middle.numThreads();
    middle.setNumThreads(1);
    auto restore_threads =
        folly::makeGuard([&] { middle.setNumThreads(previous_threads); });
    enum class TextSource { Existing, Load, FillDefault };
    for (const auto preparation :
         {TextSource::Existing, TextSource::Load, TextSource::FillDefault}) {
        SCOPED_TRACE(static_cast<int>(preparation));
        auto make_schema = [](bool with_text, int64_t version) {
            auto schema = std::make_shared<Schema>();
            const auto pk = schema->AddDebugField("pk", DataType::INT64);
            schema->set_primary_field_id(pk);
            schema->set_schema_version(version);
            if (with_text) {
                DefaultValueType default_value;
                default_value.set_string_data("omega");
                std::map<std::string, std::string> analyzer_params;
                schema->AddDebugVarcharField(FieldName("text"),
                                             DataType::VARCHAR,
                                             64,
                                             false,
                                             true,
                                             true,
                                             analyzer_params,
                                             default_value);
            }
            return schema;
        };
        const FieldId text(101);
        const auto initial_schema =
            make_schema(preparation != TextSource::FillDefault, 100);
        const auto target_schema = make_schema(true, 200);
        constexpr int64_t rows = 4;
        auto dataset = DataGen(target_schema, rows);
        for (auto& field : *dataset.raw_->mutable_fields_data()) {
            if (field.field_id() == text.get()) {
                auto* values = field.mutable_scalars()->mutable_string_data();
                for (int i = 0; i < values->data_size(); ++i) {
                    values->set_data(i, "alpha");
                }
            }
        }
        auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();
        const auto raw_load = PrepareInsertBinlog(
            kCollectionID, kPartitionID, kSegmentID, dataset, cm);
        auto initial_load = raw_load;
        if (preparation != TextSource::Existing) {
            initial_load.field_infos.erase(text.get());
        }
        auto segment = CreateSealedSegment(initial_schema);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        sealed->LoadFieldData(initial_load);
        proto::segcore::SegmentLoadInfo previous;
        previous.set_segmentid(kSegmentID);
        previous.set_collectionid(kCollectionID);
        previous.set_partitionid(kPartitionID);
        previous.set_num_of_rows(rows);
        previous.set_storageversion(1);
        auto add_binlog = [](auto& proto, int64_t id, const auto& info) {
            auto* binlog = proto.add_binlog_paths();
            binlog->set_fieldid(id);
            for (size_t i = 0; i < info.insert_files.size(); ++i) {
                auto* file = binlog->add_binlogs();
                file->set_log_path(info.insert_files[i]);
                file->set_entries_num(info.entries_nums[i]);
                file->set_log_size(info.memory_sizes[i]);
            }
        };
        for (const auto& [id, info] : initial_load.field_infos) {
            // The planner must preserve direct-loaded columns absent from metadata.
            if (id != text.get()) {
                add_binlog(previous, id, info);
            }
        }
        sealed->SetLoadInfo(previous);
        const auto before = sealed->TestGetPublishedStateSnapshot();
        auto target = previous;
        if (preparation == TextSource::Load) {
            add_binlog(target, text.get(), raw_load.field_infos.at(text.get()));
        }
        OpContext context;
        ASSERT_NO_THROW(sealed->Reopen(&context, target, target_schema));
        const auto after = sealed->TestGetPublishedStateSnapshot();
        EXPECT_TRUE(after->load_info->HasTextIndexCreated(text));
        EXPECT_FALSE(before->load_info->HasTextIndexCreated(text));
        if (preparation == TextSource::Existing) {
            EXPECT_EQ(before->runtime->fields.at(text),
                      after->runtime->fields.at(text));
        }
        const auto pin = CreateTestTextReader(*sealed, text);
        ASSERT_TRUE(pin);
        const auto* reader =
            dynamic_cast<const index::ITextMatchReader*>(pin.get());
        ASSERT_NE(reader, nullptr);
        const auto matches = reader->MatchQuery(
            preparation == TextSource::FillDefault ? "omega" : "alpha", 1);
        EXPECT_EQ(matches.size(), rows);
        EXPECT_EQ(matches.count(), rows);
    }
}

TEST(SealedSegmentReopen, FailedFieldLoadDoesNotPublishAndCanRetry) {
    const FieldId pk(100);
    const FieldId first(101);
    const FieldId second(102);
    proto::schema::CollectionSchema schema_proto;
    for (const auto field_id : {pk, first, second}) {
        auto* field = schema_proto.add_fields();
        field->set_fieldid(field_id.get());
        field->set_name("field_" + std::to_string(field_id.get()));
        field->set_data_type(proto::schema::DataType::Int64);
        field->set_is_primary_key(field_id == pk);
    }
    // The missing file must be read during Reopen, not deferred until a query.
    AddWarmupProperty(schema_proto, "warmup.scalarField", "sync");
    auto schema = Schema::ParseFrom(schema_proto);
    constexpr int64_t rows = 4;
    auto dataset = DataGen(schema, rows);
    auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    const auto raw = PrepareInsertBinlog(
        kCollectionID, kPartitionID, kSegmentID, dataset, cm);
    auto initial = raw;
    ASSERT_EQ(initial.field_infos.erase(TimestampFieldID.get()), 1);
    initial.field_infos.erase(first.get());
    initial.field_infos.erase(second.get());
    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->LoadFieldData(initial);
    proto::segcore::SegmentLoadInfo previous;
    previous.set_segmentid(kSegmentID);
    previous.set_collectionid(kCollectionID);
    previous.set_partitionid(kPartitionID);
    previous.set_num_of_rows(rows);
    previous.set_storageversion(1);
    auto add_binlog = [](auto& proto, int64_t field, const auto& info) {
        auto* binlog = proto.add_binlog_paths();
        binlog->set_fieldid(field);
        for (size_t i = 0; i < info.insert_files.size(); ++i) {
            auto* file = binlog->add_binlogs();
            file->set_log_path(info.insert_files[i]);
            file->set_entries_num(info.entries_nums[i]);
            file->set_log_size(info.memory_sizes[i]);
        }
    };
    for (const auto& [field, info] : initial.field_infos) {
        add_binlog(previous, field, info);
    }
    sealed->SetLoadInfo(previous);
    ASSERT_EQ(sealed->TestResolveFieldDataWarmupPolicy(
                  second, *sealed->TestGetLoadInfoSnapshot(), schema),
              "sync");
    const auto before = sealed->TestGetPublishedStateSnapshot();
    const auto memory_before = sealed->GetMemoryUsageInBytes();
    auto good_target = previous;
    add_binlog(good_target,
               TimestampFieldID.get(),
               raw.field_infos.at(TimestampFieldID.get()));
    add_binlog(good_target, first.get(), raw.field_infos.at(first.get()));
    add_binlog(good_target, second.get(), raw.field_infos.at(second.get()));
    auto bad_target = good_target;
    // Timestamp accounting and successful field work must stay staged even
    // when another field job fails.
    auto* invalid =
        bad_target.mutable_binlog_paths(bad_target.binlog_paths_size() - 1);
    invalid->mutable_binlogs(0)->set_log_path(
        raw.field_infos.at(second.get()).insert_files.front() + "-missing");
    OpContext context;
    EXPECT_THROW(sealed->Reopen(&context, bad_target), std::exception);
    EXPECT_EQ(sealed->TestGetPublishedStateSnapshot(), before);
    EXPECT_EQ(sealed->GetMemoryUsageInBytes(), memory_before);
    EXPECT_EQ(before->runtime->fields.count(first), 0);
    EXPECT_EQ(before->runtime->fields.count(second), 0);

    ASSERT_NO_THROW(sealed->Reopen(&context, good_target));
    const auto after = sealed->TestGetPublishedStateSnapshot();
    EXPECT_NE(after, before);
    ASSERT_NE(after->runtime->timestamps, nullptr);
    EXPECT_GE(sealed->GetMemoryUsageInBytes(),
              memory_before + sizeof(Timestamp) * rows);
    EXPECT_EQ(after->runtime->fields.at(first)->NumRows(), rows);
    EXPECT_EQ(after->runtime->fields.at(second)->NumRows(), rows);
    EXPECT_EQ(before->runtime->fields.count(first), 0);
    EXPECT_EQ(before->runtime->fields.count(second), 0);
}

// Reproducer for issue #49076.
//
// Reopen on a sealed segment does:
//     SegmentLoadInfo new_seg_load_info(new_load_info, schema_);
//     segment_load_info_ = new_seg_load_info;          // <-- Bug 1
//     diff = current.ComputeDiff(new_seg_load_info);
//     ApplyLoadDiff(op_ctx, new_seg_load_info, diff);  // <-- Bug 2
//
// `created_text_indexes_` is runtime-only (not proto-backed), so the RHS is
// always empty; the copy-assign wipes the member (Bug 1). And any Create
// done during this Reopen writes to the local new_seg_load_info, lost on
// return (Bug 2). A later Reopen's ComputeDiff then re-schedules
// CreateTextIndex for the same field at the same deterministic path,
// racing with the still-live holder and causing
// TantivyError: FileDoesNotExist("meta.json").
TEST(SealedSegmentReopen, TextIndexCreatedWipedByReopen) {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("pk", DataType::INT64);  // 100
    schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);  // 101
    std::map<std::string, std::string> analyzer_params;
    schema->AddDebugVarcharField(FieldName("text_field"),
                                 DataType::VARCHAR,
                                 /*max_length=*/65535,
                                 /*nullable=*/false,
                                 /*enable_match=*/true,
                                 /*enable_analyzer=*/true,
                                 analyzer_params,
                                 std::nullopt);  // 102
    schema->set_primary_field_id(FieldId(100));

    const FieldId text_fid(102);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(49076);
    proto.set_num_of_rows(0);
    sealed->SetLoadInfo(proto);

    // Simulate the state a prior Load would leave behind after running
    // CreateTextIndex for the enable_match field.
    sealed->TestRecordTextIndexCreated(text_fid);
    ASSERT_TRUE(
        sealed->TestGetLoadInfoSnapshot()->HasTextIndexCreated(text_fid));

    // Reopen must preserve the runtime-only created_text_indexes_. Before
    // the fix this fails (member wiped by `segment_load_info_ =
    // new_seg_load_info`); after the fix it passes. The wipe happens before
    // ApplyLoadDiff, so even though ApplyLoadDiff throws here (num_rows_ is
    // unset because no real data was loaded), the state under test is
    // already settled.
    milvus::OpContext op_ctx;
    try {
        sealed->Reopen(&op_ctx, proto);
    } catch (...) {
    }

    EXPECT_TRUE(
        sealed->TestGetLoadInfoSnapshot()->HasTextIndexCreated(text_fid));
}

TEST(SealedSegmentCowState, MiscRuntimeStateFollowsSnapshotLifetime) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    auto payload = schema->AddDebugVarcharField(FieldName("payload"),
                                                DataType::VARCHAR,
                                                1024,
                                                /*nullable=*/false,
                                                /*enable_match=*/false,
                                                /*enable_analyzer=*/false,
                                                analyzer_params,
                                                std::nullopt);
    schema->set_primary_field_id(pk);

    constexpr int64_t row_count = 8;
    auto dataset = DataGen(schema, row_count);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto old_state = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(old_state->runtime, nullptr);
    EXPECT_EQ(old_state->runtime->row_count, row_count);
    EXPECT_EQ(old_state->runtime->mmap_field_ids.count(payload), 0);
    ASSERT_EQ(old_state->runtime->variable_fields_avg_size.count(payload), 1);
    auto old_avg_size =
        old_state->runtime->variable_fields_avg_size.at(payload).avg_bytes;

    auto next_runtime = sealed->TestCloneMutableRuntimeResourceState();
    next_runtime->row_count = row_count + 1;
    next_runtime->mmap_field_ids.insert(payload);
    next_runtime->variable_fields_avg_size[payload] = {row_count + 1, 123};
    sealed->TestPublishRuntimeResourceState(std::move(next_runtime));

    auto new_state = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(new_state->runtime, nullptr);
    EXPECT_EQ(new_state->runtime->row_count, row_count + 1);
    EXPECT_EQ(new_state->runtime->mmap_field_ids.count(payload), 1);
    EXPECT_EQ(
        new_state->runtime->variable_fields_avg_size.at(payload).avg_bytes,
        123);

    EXPECT_EQ(old_state->runtime->row_count, row_count);
    EXPECT_EQ(old_state->runtime->mmap_field_ids.count(payload), 0);
    EXPECT_EQ(
        old_state->runtime->variable_fields_avg_size.at(payload).avg_bytes,
        old_avg_size);
}

TEST(SealedSegmentCowState,
     DropFieldDataPreservesAvgSizeForSchemaRetainedField) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    auto payload = schema->AddDebugVarcharField(FieldName("payload"),
                                                DataType::VARCHAR,
                                                1024,
                                                /*nullable=*/false,
                                                /*enable_match=*/false,
                                                /*enable_analyzer=*/false,
                                                analyzer_params,
                                                std::nullopt);
    schema->set_primary_field_id(pk);

    constexpr int64_t row_count = 8;
    auto dataset = DataGen(schema, row_count);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    sealed->set_field_avg_size(payload, 1, 128);
    auto old_state = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(old_state->runtime, nullptr);
    ASSERT_EQ(old_state->runtime->fields.count(payload), 1);
    ASSERT_EQ(old_state->runtime->variable_fields_avg_size.count(payload), 1);
    auto old_avg_info =
        old_state->runtime->variable_fields_avg_size.at(payload);
    ASSERT_GT(old_avg_info.avg_bytes, 0);

    sealed->DropFieldData(payload);

    auto new_state = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(new_state->runtime, nullptr);
    EXPECT_EQ(new_state->runtime->fields.count(payload), 0);
    ASSERT_EQ(new_state->runtime->variable_fields_avg_size.count(payload), 1);
    EXPECT_EQ(new_state->runtime->variable_fields_avg_size.at(payload),
              old_avg_info);

    EXPECT_EQ(old_state->runtime->fields.count(payload), 1);
    EXPECT_EQ(old_state->runtime->variable_fields_avg_size.at(payload),
              old_avg_info);
}

TEST(SealedSegmentCowState, StagedTextIndexIsInvisibleBeforePublish) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    auto text = schema->AddDebugVarcharField(FieldName("text"),
                                             DataType::VARCHAR,
                                             /*max_length=*/65535,
                                             /*nullable=*/false,
                                             /*enable_match=*/true,
                                             /*enable_analyzer=*/true,
                                             analyzer_params,
                                             std::nullopt);
    schema->set_primary_field_id(pk);

    auto dataset = DataGen(schema, 4);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto published_before = sealed->TestGetPublishedStateSnapshot();
    ASSERT_EQ(
        TestIndexEntries(
            published_before->runtime->indexes, text, index::families::kText)
            .size(),
        0);

    auto staged_runtime = sealed->TestCloneMutableRuntimeResourceState();
    sealed->TestCreateTextIndexWithSchema(
        text, schema, nullptr, false, staged_runtime.get());

    EXPECT_EQ(
        TestIndexEntries(staged_runtime->indexes, text, index::families::kText)
            .size(),
        1);
    EXPECT_EQ(
        TestIndexEntries(
            published_before->runtime->indexes, text, index::families::kText)
            .size(),
        0);
    EXPECT_FALSE(CreateTestTextReader(*sealed, text));
    EXPECT_FALSE(sealed->TestGetLoadInfoSnapshot()->HasTextIndexCreated(text));
}

TEST(SealedSegmentCowState, PublishedTextIndexFollowsSnapshotLifetime) {
    auto old_schema = std::make_shared<Schema>();
    auto pk = old_schema->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    auto text = old_schema->AddDebugVarcharField(FieldName("text"),
                                                 DataType::VARCHAR,
                                                 /*max_length=*/65535,
                                                 /*nullable=*/false,
                                                 /*enable_match=*/true,
                                                 /*enable_analyzer=*/true,
                                                 analyzer_params,
                                                 std::nullopt);
    old_schema->set_primary_field_id(pk);
    old_schema->set_schema_version(100);

    auto dataset = DataGen(old_schema, 4);
    auto segment = CreateSealedWithFieldDataLoaded(old_schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto before_create = sealed->TestGetPublishedStateSnapshot();
    sealed->CreateTextIndex(text);
    auto published_with_index = sealed->TestGetPublishedStateSnapshot();
    ASSERT_EQ(TestIndexEntries(
                  before_create->runtime->indexes, text, index::families::kText)
                  .size(),
              0);
    ASSERT_EQ(TestIndexEntries(published_with_index->runtime->indexes,
                               text,
                               index::families::kText)
                  .size(),
              1);
    EXPECT_TRUE(published_with_index->load_info->HasTextIndexCreated(text));

    auto old_pin = CreateTestTextReader(*sealed, text);
    ASSERT_NE(old_pin.get(), nullptr);

    // The completed translator transfers once; subsequent pins reuse its cell.
    auto second_pin = CreateTestTextReader(*sealed, text);
    ASSERT_NE(second_pin.get(), nullptr);

    auto new_schema = std::make_shared<Schema>();
    auto new_pk = new_schema->AddDebugField("pk", DataType::INT64);
    new_schema->set_primary_field_id(new_pk);
    new_schema->set_schema_version(200);
    sealed->Reopen(new_schema);

    auto published_after_drop = sealed->TestGetPublishedStateSnapshot();
    EXPECT_EQ(TestIndexEntries(published_after_drop->runtime->indexes,
                               text,
                               index::families::kText)
                  .size(),
              0);
    EXPECT_FALSE(CreateTestTextReader(*sealed, text));
    EXPECT_NE(old_pin.get(), nullptr);
    EXPECT_EQ(TestIndexEntries(published_with_index->runtime->indexes,
                               text,
                               index::families::kText)
                  .size(),
              1);
}

TEST(SealedSegmentCowState,
     SystemReadyMustNotBeVisibleBeforeTimestampIsPublished) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    schema->set_primary_field_id(pk);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto before = sealed->TestGetPublishedStateSnapshot();
    ASSERT_FALSE(before->system_field_ready);
    ASSERT_TRUE(before->runtime == nullptr ||
                before->runtime->fields.count(TimestampFieldID) == 0);

    sealed->TestPublishSystemFieldState();

    auto after = sealed->TestGetPublishedStateSnapshot();
    EXPECT_FALSE(after->system_field_ready)
        << "system readiness must be derived from published timestamp state";
    EXPECT_TRUE(after->runtime == nullptr ||
                after->runtime->fields.count(TimestampFieldID) == 0);
}

TEST(SealedSegmentCowState, ReopenNextStateMustNotInheritStaleFieldReadyBit) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto payload = schema->AddDebugField("payload", DataType::INT64);
    schema->set_primary_field_id(pk);
    schema->set_schema_version(100);

    auto dataset = DataGen(schema, 1);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto current = sealed->TestGetPublishedStateSnapshot();
    ASSERT_TRUE(GetFieldBit(current->field_data_ready_bitset, payload));

    auto next_runtime = sealed->TestCloneMutableRuntimeResourceState();
    next_runtime->fields.erase(payload);
    next_runtime->struct_element_offsets_map.erase(payload);

    ChunkedSegmentSealedImpl::StateDelta delta;
    delta.fields = current->fields;
    delta.load_info = current->load_info;
    delta.runtime =
        sealed->TestFreezeRuntimeResourceState(std::move(next_runtime));
    delta.commit_ts = current->commit_ts;

    auto next = sealed->TestBuildNextPublishedState(current, delta);
    EXPECT_FALSE(GetFieldBit(next->field_data_ready_bitset, payload))
        << "field readiness must be rebuilt from published runtime";
}

TEST(SealedSegmentCowState, ReopenNextStateMustNotInheritStaleVectorIndexBit) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto vec = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    schema->set_primary_field_id(pk);
    schema->set_schema_version(100);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    sealed->TestPublishVectorIndexFacts(vec,
                                        /*ready=*/true,
                                        /*binlog_ready=*/false,
                                        /*has_raw_data=*/false);

    auto current = sealed->TestGetPublishedStateSnapshot();
    ASSERT_TRUE(GetFieldBit(current->index_ready_bitset, vec));
    ASSERT_FALSE(GetFieldBit(current->binlog_index_bitset, vec));
    ASSERT_TRUE(current->published_index_has_raw_data.count(vec));
    ASSERT_FALSE(current->published_index_has_raw_data.at(vec));

    ChunkedSegmentSealedImpl::StateDelta delta;
    delta.fields = current->fields;
    delta.load_info = current->load_info;
    delta.runtime = current->runtime;
    delta.commit_ts = current->commit_ts;
    delta.published_index_ready_bitset =
        BitsetType(current->published_index_ready_bitset.size());
    delta.published_binlog_index_ready_bitset =
        BitsetType(current->published_binlog_index_ready_bitset.size());
    delta.published_index_has_raw_data = std::unordered_map<FieldId, bool>{};

    auto next = sealed->TestBuildNextPublishedState(current, delta);
    EXPECT_FALSE(GetFieldBit(next->index_ready_bitset, vec))
        << "vector index readiness must be rebuilt from published vector facts";
    EXPECT_FALSE(GetFieldBit(next->binlog_index_bitset, vec));
    EXPECT_TRUE(next->index_has_raw_data.find(vec) ==
                next->index_has_raw_data.end());
}

TEST(SealedSegmentCowState, DropShrunkHighestFieldStateDoesNotReadPastBitset) {
    auto old_schema = std::make_shared<Schema>();
    auto old_pk = old_schema->AddDebugField("pk", DataType::INT64);
    auto dropped_vec = old_schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    old_schema->set_primary_field_id(old_pk);
    old_schema->set_schema_version(100);

    auto new_schema = std::make_shared<Schema>();
    auto new_pk = new_schema->AddDebugField("pk", DataType::INT64);
    new_schema->set_primary_field_id(new_pk);
    new_schema->set_schema_version(200);

    auto segment = CreateSealedSegment(old_schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    sealed->TestPublishVectorIndexFacts(dropped_vec,
                                        /*ready=*/true,
                                        /*binlog_ready=*/false,
                                        /*has_raw_data=*/true);
    auto current = sealed->TestGetPublishedStateSnapshot();
    ASSERT_EQ(current->index_ready_bitset.size(), 2);
    ASSERT_TRUE(current->published_index_has_raw_data.count(dropped_vec));

    ChunkedSegmentSealedImpl::StateDelta delta;
    delta.fields = std::make_shared<const SealedFieldLayout>(
        new_schema, LoadScope::FromLegacySchema(*new_schema));
    delta.load_info = std::make_shared<const SegmentLoadInfo>(
        current->load_info->GetProto(), new_schema);
    delta.runtime = current->runtime;
    delta.commit_ts = current->commit_ts;

    auto staged_drop_field =
        sealed->TestBuildNextPublishedState(current, delta);
    ASSERT_EQ(staged_drop_field->index_ready_bitset.size(), 1);
    ASSERT_TRUE(
        staged_drop_field->published_index_has_raw_data.count(dropped_vec));
    ASSERT_NO_THROW(
        sealed->TestDropFieldFromState(*staged_drop_field, dropped_vec));
    EXPECT_FALSE(
        staged_drop_field->published_index_has_raw_data.count(dropped_vec));
    EXPECT_TRUE(staged_drop_field->index_has_raw_data.find(dropped_vec) ==
                staged_drop_field->index_has_raw_data.end());

    auto staged_drop_index =
        sealed->TestBuildNextPublishedState(current, delta);
    ASSERT_EQ(staged_drop_index->index_ready_bitset.size(), 1);
    ASSERT_TRUE(
        staged_drop_index->published_index_has_raw_data.count(dropped_vec));
    ASSERT_NO_THROW(
        sealed->TestDropIndexFromState(*staged_drop_index, dropped_vec));
    EXPECT_FALSE(
        staged_drop_index->published_index_has_raw_data.count(dropped_vec));
    EXPECT_TRUE(staged_drop_index->index_has_raw_data.find(dropped_vec) ==
                staged_drop_index->index_has_raw_data.end());
}

TEST(SealedSegmentCowState, StagedVectorIndexLoadUsesResizedNewSchemaBitset) {
    auto old_schema = std::make_shared<Schema>();
    auto old_pk = old_schema->AddDebugField("pk", DataType::INT64);
    old_schema->set_primary_field_id(old_pk);
    old_schema->set_schema_version(100);

    auto new_schema = std::make_shared<Schema>();
    auto new_pk = new_schema->AddDebugField("pk", DataType::INT64);
    auto new_vec = new_schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    new_schema->set_primary_field_id(new_pk);
    new_schema->set_schema_version(200);

    auto segment = CreateSealedSegment(old_schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto current = sealed->TestGetPublishedStateSnapshot();
    ASSERT_EQ(current->index_ready_bitset.size(), 1);
    ASSERT_FALSE(current->fields->has_field(new_vec));

    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    auto staged_load_info = std::make_shared<const SegmentLoadInfo>(
        current->load_info->GetProto(), new_schema);
    ChunkedSegmentSealedImpl::StateDelta initial_delta;
    initial_delta.fields = std::make_shared<const SealedFieldLayout>(
        new_schema, LoadScope::FromLegacySchema(*new_schema));
    initial_delta.load_info = staged_load_info;
    initial_delta.runtime = sealed->TestFreezeRuntimeResourceState(runtime);
    initial_delta.commit_ts = current->commit_ts;
    auto staged = sealed->TestBuildNextPublishedState(current, initial_delta);

    ASSERT_EQ(staged->index_ready_bitset.size(), 2);
    ASSERT_FALSE(GetFieldBit(staged->index_ready_bitset, new_vec));

    const std::array<float, 4> vector_values{0.0F, 0.0F, 0.0F, 0.0F};
    auto indexing =
        BuildTestVectorIndex<float>(1,
                                    4,
                                    vector_values.data(),
                                    knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                                    knowhere::metric::L2,
                                    Config{{knowhere::indexparam::NLIST, 1}});

    LoadIndexInfo load_info{};
    load_info.field_id = new_vec.get();
    load_info.index_params = GenIndexParams(indexing.get());
    load_info.index_params["metric_type"] = knowhere::metric::L2;
    SetTestIndexMetadata(load_info, *indexing, index::families::kVectorMem);
    load_info.field_type = indexing->ValueType();
    load_info.index = CreateTestIndex("staged-vector", std::move(indexing));
    load_info.load_resource_request = LoadResourceRequest{0, 0, 0, 0, true};

    ChunkedSegmentSealedImpl::StateDelta final_delta;
    final_delta.fields = std::make_shared<const SealedFieldLayout>(
        new_schema, LoadScope::FromLegacySchema(*new_schema));
    final_delta.load_info = staged_load_info;
    final_delta.commit_ts = current->commit_ts;

    ASSERT_NO_THROW(sealed->TestStageLoadIndexThenPublish(
        load_info,
        false,
        new_schema,
        runtime,
        staged.get(),
        current,
        final_delta,
        [&] {
            auto published_after_staged_load =
                sealed->TestGetPublishedStateSnapshot();
            EXPECT_FALSE(
                published_after_staged_load->fields->has_field(new_vec));
            EXPECT_EQ(published_after_staged_load->index_ready_bitset.size(),
                      1);
            EXPECT_FALSE(sealed->TestVectorIndexReady(new_vec));

            EXPECT_TRUE(GetFieldBit(staged->index_ready_bitset, new_vec));
            EXPECT_TRUE(staged->published_index_has_raw_data.at(new_vec));
        }));
    auto final_state = sealed->TestGetPublishedStateSnapshot();
    EXPECT_TRUE(GetFieldBit(final_state->index_ready_bitset, new_vec));
    EXPECT_TRUE(final_state->index_has_raw_data.at(new_vec));
    EXPECT_TRUE(sealed->TestVectorIndexReady(new_vec));
}

TEST(SealedSegmentCowState,
     WarmupResolverHandlesAddedVectorAbsentFromPublishedBitset) {
    auto old_schema = CreateWarmupPolicySchema(/*include_vector=*/false);
    auto new_schema = CreateWarmupPolicySchema(/*include_vector=*/true);
    const FieldId vec(kWarmupVectorFieldId);

    auto segment = CreateSealedSegment(old_schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto current = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(current, nullptr);
    ASSERT_LE(current->binlog_index_bitset.size(), 1);
    ASSERT_FALSE(current->fields->has_field(vec));

    SegmentLoadInfo staged_load_info(current->load_info->GetProto(),
                                     new_schema);
    auto [has_field_warmup, field_warmup_policy] =
        new_schema->WarmupPolicy(vec, /*is_vector=*/true, /*is_index=*/false);
    ASSERT_TRUE(has_field_warmup);
    ASSERT_EQ(field_warmup_policy, "sync");

    std::string resolved;
    ASSERT_NO_THROW(resolved = sealed->TestResolveFieldDataWarmupPolicy(
                        vec, staged_load_info, new_schema));
    EXPECT_EQ(resolved, "disable");
}

TEST(SealedSegmentCowState, FieldTranslatorsRequireExplicitMmapWritebackMode) {
    using storagev1translator::ChunkTranslator;
    using storagev1translator::DefaultValueChunkTranslator;
    using storagev2translator::GroupChunkTranslator;

    EXPECT_FALSE(
        (std::is_constructible_v<ChunkTranslator,
                                 int64_t,
                                 FieldMeta,
                                 FieldDataInfo,
                                 std::vector<ChunkTranslator::FileInfo>,
                                 bool,
                                 bool,
                                 proto::common::LoadPriority,
                                 std::string>));
    EXPECT_FALSE((std::is_constructible_v<DefaultValueChunkTranslator,
                                          int64_t,
                                          FieldMeta,
                                          FieldDataInfo,
                                          bool,
                                          bool,
                                          std::string>));
    EXPECT_FALSE((std::is_constructible_v<
                  GroupChunkTranslator,
                  int64_t,
                  GroupChunkType,
                  std::unordered_map<FieldId, FieldMeta>,
                  FieldDataInfo,
                  milvus_storage::ArrowFileSystemPtr,
                  std::vector<std::string>,
                  std::vector<milvus_storage::RowGroupMetadataVector>,
                  bool,
                  bool,
                  int64_t,
                  proto::common::LoadPriority,
                  std::string>));
}

TEST(SealedSegmentCowState,
     StagedStorageV2ColumnGroupUsesVectorIndexWarmupForNoIndexVector) {
    auto async_load_guard = SetLoadAsyncReadForTest(false);
    auto schema = CreateWarmupPolicySchema(/*include_vector=*/true);
    const FieldId vec(kWarmupVectorFieldId);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    proto::segcore::SegmentLoadInfo load_proto;
    load_proto.set_segmentid(1006);
    load_proto.set_num_of_rows(1);
    SegmentLoadInfo segment_load_info(load_proto, schema);

    ASSERT_EQ(sealed->TestResolveFieldDataWarmupPolicy(
                  vec, segment_load_info, schema),
              "disable");

    auto column_groups = MakeWarmupTestColumnGroups();
    auto reader = std::make_shared<WarmupTestReader>(
        column_groups,
        /*allow_sync_open=*/true,
        milvus_storage::MakeExtendError(
            milvus_storage::ExtendStatusCode::StorageTransientTimeout,
            "async chunk reader open must not be used"));
    auto column = sealed->TestStageLoadColumnGroupWithReader(
        column_groups,
        std::make_shared<milvus_storage::api::Properties>(),
        /*index=*/0,
        {vec},
        segment_load_info,
        schema,
        std::move(reader));

    auto proxy_column = std::dynamic_pointer_cast<ProxyChunkColumn>(column);
    ASSERT_NE(proxy_column, nullptr);
    EXPECT_EQ(proxy_column->TestCacheWarmupPolicy(),
              CacheWarmupPolicy::CacheWarmupPolicy_Disable);
}

TEST(SealedSegmentCowState,
     StagedStorageV2ColumnGroupUsesAsyncReaderWhenAsyncEnabled) {
    auto async_load_guard = SetLoadAsyncReadForTest(true);
    auto schema = CreateWarmupPolicySchema(/*include_vector=*/true);
    const FieldId vec(kWarmupVectorFieldId);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    proto::segcore::SegmentLoadInfo load_proto;
    load_proto.set_segmentid(1007);
    load_proto.set_num_of_rows(1);
    SegmentLoadInfo segment_load_info(load_proto, schema);

    auto column_groups = MakeWarmupTestColumnGroups();
    auto reader = std::make_shared<WarmupTestReader>(column_groups,
                                                     /*allow_sync_open=*/false,
                                                     arrow::Status::OK());
    auto column = sealed->TestStageLoadColumnGroupWithReader(
        column_groups,
        std::make_shared<milvus_storage::api::Properties>(),
        /*index=*/0,
        {vec},
        segment_load_info,
        schema,
        std::move(reader));

    EXPECT_NE(std::dynamic_pointer_cast<ProxyChunkColumn>(column), nullptr);
}

TEST(SealedSegmentCowState,
     StagedStorageV2ColumnGroupPreparesCacheSlotOnMiddlePool) {
    auto async_load_guard = SetLoadAsyncReadForTest(true);
    auto schema = CreateWarmupPolicySchema(/*include_vector=*/true);
    const FieldId vec(kWarmupVectorFieldId);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    proto::segcore::SegmentLoadInfo load_proto;
    load_proto.set_segmentid(1008);
    load_proto.set_num_of_rows(1);
    SegmentLoadInfo segment_load_info(load_proto, schema);

    const auto caller_thread = std::this_thread::get_id();
    std::thread::id chunk_rows_thread = caller_thread;
    std::string chunk_rows_thread_name;
    auto column_groups = MakeWarmupTestColumnGroups();
    auto reader = std::make_shared<WarmupTestReader>(column_groups,
                                                     /*allow_sync_open=*/true,
                                                     arrow::Status::OK(),
                                                     &chunk_rows_thread,
                                                     &chunk_rows_thread_name);
    ASSERT_NO_THROW(sealed->TestStageLoadColumnGroupWithReader(
        column_groups,
        std::make_shared<milvus_storage::api::Properties>(),
        /*index=*/0,
        {vec},
        segment_load_info,
        schema,
        std::move(reader)));

    EXPECT_NE(chunk_rows_thread, caller_thread);
    EXPECT_TRUE(chunk_rows_thread_name.starts_with("MIDD_SEGC_POOL"))
        << chunk_rows_thread_name;
}

TEST(SealedSegmentCowState,
     StagedLazyManifestDefersChunkReaderAndSizeEstimate) {
    auto schema = CreateWarmupPolicySchema(/*include_vector=*/true);
    const FieldId vec(kWarmupVectorFieldId);
    for (bool lazy_enabled : {false, true}) {
        for (bool async_enabled : {false, true}) {
            SCOPED_TRACE(::testing::Message() << "lazy=" << lazy_enabled
                                              << ", async=" << async_enabled);
            LazyColumnGroupConfigGuard lazy_group_guard(lazy_enabled);
            auto async_guard = SetLoadAsyncReadForTest(async_enabled);
            // The vector belongs to the staged schema, not the published one.
            auto segment = CreateSealedSegment(
                CreateWarmupPolicySchema(/*include_vector=*/false),
                nullptr,
                1007,
                SegcoreConfig::default_config());
            auto* sealed =
                dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
            ASSERT_NE(sealed, nullptr);
            proto::segcore::SegmentLoadInfo load_proto;
            load_proto.set_segmentid(1007);
            load_proto.set_num_of_rows(1);
            load_proto.set_storageversion(STORAGE_V3);
            load_proto.set_manifest_path("test-manifest");
            SegmentLoadInfo segment_load_info(load_proto, schema);

            auto open_calls = std::make_shared<std::atomic<int>>(0);
            auto estimate_calls = std::make_shared<std::atomic<int>>(0);
            auto column_groups = MakeWarmupTestColumnGroups();
            auto async_status = async_enabled
                                    ? arrow::Status::OK()
                                    : milvus_storage::MakeExtendError(
                                          milvus_storage::ExtendStatusCode::
                                              StorageTransientTimeout,
                                          "unexpected async reader open");
            auto reader = std::make_shared<WarmupTestReader>(column_groups,
                                                             !async_enabled,
                                                             async_status,
                                                             nullptr,
                                                             nullptr,
                                                             open_calls,
                                                             estimate_calls);
            auto columns = sealed->TestStageLoadColumnGroupsWithReader(
                column_groups,
                std::make_shared<milvus_storage::api::Properties>(),
                {{0, {vec}}},
                /*lazy_cg_field_ids=*/{},
                segment_load_info,
                schema,
                std::move(reader));
            ASSERT_EQ(columns.size(), 1);
            auto column =
                std::dynamic_pointer_cast<ProxyChunkColumn>(columns.front());
            ASSERT_NE(column, nullptr);
            EXPECT_EQ(column->IsLazy(), lazy_enabled);
            EXPECT_EQ(column->IsMaterialized(), !lazy_enabled);
            EXPECT_EQ(open_calls->load(), lazy_enabled ? 0 : 1);
            EXPECT_EQ(estimate_calls->load(), lazy_enabled ? 0 : 1);

            // An installed factory must keep its mode across config changes.
            milvus::storage::SetLoadAsyncReadEnabled(!async_enabled);
            SegcoreConfig::default_config().set_lazy_column_group_enabled(
                !lazy_enabled);
            EXPECT_EQ(column->num_chunks(), 1);
            EXPECT_EQ(open_calls->load(), 1);
            EXPECT_EQ(estimate_calls->load(), 1);
        }
    }
}

TEST(SealedSegmentCowState, MixedManifestTasksOnlyPreopenRegularReaders) {
    LazyColumnGroupConfigGuard lazy_group_guard(true);
    const auto previous =
        cachinglayer::TieredStorageConfig::GetInstance().GetSnapshot();
    auto restore_warmup = folly::makeGuard([&] {
        cachinglayer::Manager::UpdateConfig(
            previous.loading_timeout,
            previous.warmup_loading_timeout,
            previous.storage_usage_tracking_enabled,
            previous.warmup_policies);
    });
    auto policies = previous.warmup_policies;
    policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    policies.scalarIndexCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    cachinglayer::Manager::UpdateConfig(previous.loading_timeout,
                                        previous.warmup_loading_timeout,
                                        previous.storage_usage_tracking_enabled,
                                        policies);

    auto schema = CreateWarmupPolicySchema(/*include_vector=*/true);
    const FieldId vec(kWarmupVectorFieldId);
    const FieldId pk(kWarmupPkFieldId);
    for (bool async_enabled : {false, true}) {
        SCOPED_TRACE(async_enabled);
        auto async_guard = SetLoadAsyncReadForTest(async_enabled);
        auto segment = CreateSealedSegment(schema, nullptr, 1009);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        proto::segcore::SegmentLoadInfo load_proto;
        load_proto.set_segmentid(1009);
        load_proto.set_num_of_rows(1);
        load_proto.set_storageversion(STORAGE_V3);
        load_proto.set_manifest_path("test-manifest");
        SegmentLoadInfo load_info(load_proto, schema);
        auto column_groups = MakeWarmupTestColumnGroups();
        column_groups->at(0)->columns.push_back(std::to_string(pk.get()));
        auto open_calls = std::make_shared<std::atomic<int>>(0);
        auto estimate_calls = std::make_shared<std::atomic<int>>(0);
        auto reader = std::make_shared<WarmupTestReader>(
            column_groups,
            !async_enabled,
            async_enabled
                ? arrow::Status::OK()
                : milvus_storage::MakeExtendError(
                      milvus_storage::ExtendStatusCode::StorageTransientTimeout,
                      "unexpected async reader open"),
            nullptr,
            nullptr,
            open_calls,
            estimate_calls);
        // The leading lazy task must not shift the regular reader's assignment.
        auto columns = sealed->TestStageLoadColumnGroupsWithReader(
            column_groups,
            std::make_shared<milvus_storage::api::Properties>(),
            /*eager_cg_field_ids=*/{},
            {{0, {vec}}, {0, {pk}}},
            load_info,
            schema,
            std::move(reader));
        ASSERT_EQ(columns.size(), 2);
        auto lazy = std::dynamic_pointer_cast<ProxyChunkColumn>(columns[0]);
        auto regular = std::dynamic_pointer_cast<ProxyChunkColumn>(columns[1]);
        ASSERT_NE(lazy, nullptr);
        ASSERT_NE(regular, nullptr);
        EXPECT_TRUE(lazy->IsLazy());
        EXPECT_FALSE(lazy->IsMaterialized());
        EXPECT_FALSE(regular->IsLazy());
        EXPECT_TRUE(regular->IsMaterialized());
        EXPECT_EQ(open_calls->load(), 1);
        EXPECT_EQ(estimate_calls->load(), 1);
        EXPECT_EQ(lazy->DataByteSize(), 1);
        EXPECT_EQ(open_calls->load(), 2);
        EXPECT_EQ(estimate_calls->load(), 1);
    }
}

TEST(SealedSegmentCowState, InterimBuildDoesNotOpenLazyNullableVector) {
    auto schema = CreateWarmupPolicySchema(/*include_vector=*/true,
                                           /*nullable_vector=*/true);
    const FieldId vec(kWarmupVectorFieldId);
    FieldIndexMeta vector_meta(
        vec,
        {{"index_type", knowhere::IndexEnum::INDEX_FAISS_IVFFLAT},
         {"metric_type", knowhere::metric::L2}},
        {{"dim", "4"}});
    auto index_meta = std::make_shared<CollectionIndexMeta>(
        100000, std::map<FieldId, FieldIndexMeta>{{vec, vector_meta}});
    auto config = SegcoreConfig::default_config();
    config.set_lazy_column_group_enabled(true);
    config.set_enable_interim_segment_index(true);
    config.set_dense_vector_intermin_index_type(
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC);
    config.set_nlist(1);
    constexpr int64_t rows = 64;  // Above the interim build threshold (39).
    for (bool async_enabled : {false, true}) {
        SCOPED_TRACE(async_enabled);
        auto async_guard = SetLoadAsyncReadForTest(async_enabled);
        auto segment = CreateSealedSegment(schema, index_meta, 1011, config);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        const auto layout = sealed->TestGetPublishedStateSnapshot()->fields;
        proto::segcore::SegmentLoadInfo load_proto;
        load_proto.set_segmentid(1011);
        load_proto.set_num_of_rows(rows);
        load_proto.set_storageversion(STORAGE_V3);
        load_proto.set_manifest_path("test-manifest");
        SegmentLoadInfo load_info(load_proto, layout);
        auto groups = MakeWarmupTestColumnGroups();
        auto open_calls = std::make_shared<std::atomic<int>>(0);
        auto reader = std::make_shared<WarmupTestReader>(
            groups, true, arrow::Status::OK(), nullptr, nullptr, open_calls);

        const auto columns = sealed->TestStageLoadColumnGroupsWithReader(
            groups,
            std::make_shared<milvus_storage::api::Properties>(),
            /*eager_cg_field_ids=*/{},
            {{0, {vec}}},
            load_info,
            layout,
            std::move(reader));
        ASSERT_EQ(columns.size(), 1);
        const auto proxy =
            std::dynamic_pointer_cast<ProxyChunkColumn>(columns[0]);
        ASSERT_NE(proxy, nullptr);
        EXPECT_TRUE(proxy->IsLazy());
        EXPECT_FALSE(proxy->IsMaterialized());
        EXPECT_EQ(open_calls->load(), 0);
    }
}

TEST(SealedSegmentCowState, StagedManifestTasksShareColumnGroupSizeEstimate) {
    LazyColumnGroupConfigGuard lazy_group_guard(false);
    auto async_guard = SetLoadAsyncReadForTest(false);
    auto schema = std::make_shared<Schema>();
    auto first = schema->AddDebugField("first", DataType::INT64);
    auto second = schema->AddDebugField("second", DataType::INT64);

    auto segment = CreateSealedSegment(
        schema, nullptr, 1008, SegcoreConfig::default_config());
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    proto::segcore::SegmentLoadInfo load_proto;
    load_proto.set_segmentid(1008);
    load_proto.set_num_of_rows(1);
    load_proto.set_storageversion(STORAGE_V3);
    load_proto.set_manifest_path("test-manifest");
    SegmentLoadInfo segment_load_info(load_proto, schema);

    auto column_groups = std::make_shared<milvus_storage::api::ColumnGroups>();
    auto column_group = std::make_shared<milvus_storage::api::ColumnGroup>();
    column_group->columns = {std::to_string(first.get()),
                             std::to_string(second.get())};
    column_groups->push_back(std::move(column_group));

    auto chunk_reader_calls = std::make_shared<std::atomic<int>>(0);
    auto estimate_calls = std::make_shared<std::atomic<int>>(0);
    auto reader = std::make_shared<WarmupTestReader>(column_groups,
                                                     true,
                                                     arrow::Status::OK(),
                                                     nullptr,
                                                     nullptr,
                                                     chunk_reader_calls,
                                                     estimate_calls);
    std::vector<ColumnGroupLoadAction> tasks = {
        {0, {first}},
        {0, {second}},
    };
    auto columns = sealed->TestStageLoadColumnGroupsWithReader(
        column_groups,
        std::make_shared<milvus_storage::api::Properties>(),
        /*eager_cg_field_ids=*/{},
        std::move(tasks),
        segment_load_info,
        schema,
        std::move(reader));

    ASSERT_EQ(columns.size(), 2);
    // Both projections share one estimate during loading.
    EXPECT_EQ(chunk_reader_calls->load(std::memory_order_relaxed), 2);
    EXPECT_EQ(estimate_calls->load(std::memory_order_relaxed), 1);

    SegcoreConfig::default_config().set_lazy_column_group_enabled(true);
    for (bool concurrent : {false, true}) {
        SCOPED_TRACE(concurrent);
        chunk_reader_calls->store(0, std::memory_order_relaxed);
        estimate_calls->store(0, std::memory_order_relaxed);
        auto lazy_reader =
            std::make_shared<WarmupTestReader>(column_groups,
                                               true,
                                               arrow::Status::OK(),
                                               nullptr,
                                               nullptr,
                                               chunk_reader_calls,
                                               estimate_calls);
        std::weak_ptr<WarmupTestReader> captured_reader = lazy_reader;
        columns = sealed->TestStageLoadColumnGroupsWithReader(
            column_groups,
            std::make_shared<milvus_storage::api::Properties>(),
            /*eager_cg_field_ids=*/{},
            {{0, {first}}, {0, {second}}},
            segment_load_info,
            schema,
            std::move(lazy_reader));
        ASSERT_EQ(columns.size(), 2);
        EXPECT_EQ(chunk_reader_calls->load(), 0);
        EXPECT_EQ(estimate_calls->load(), 0);

        if (concurrent) {
            std::promise<void> start;
            auto ready = start.get_future().share();
            auto first_read = std::async(std::launch::async, [&] {
                ready.wait();
                return columns[0]->DataByteSize();
            });
            auto second_read = std::async(std::launch::async, [&] {
                ready.wait();
                return columns[1]->DataByteSize();
            });
            start.set_value();
            EXPECT_EQ(first_read.get(), 1);
            EXPECT_EQ(second_read.get(), 2);
        } else {
            EXPECT_EQ(columns[0]->DataByteSize(), 1);
            EXPECT_EQ(chunk_reader_calls->load(), 1);
            EXPECT_EQ(estimate_calls->load(), 1);
            // The unmaterialized sibling still owns the shared inputs.
            EXPECT_FALSE(captured_reader.expired());
            EXPECT_EQ(columns[1]->DataByteSize(), 2);
        }
        EXPECT_EQ(chunk_reader_calls->load(), 2);
        EXPECT_EQ(estimate_calls->load(), 1);
        EXPECT_TRUE(captured_reader.expired());
    }
}

TEST(SealedSegmentCowState, SyncReaderPreopenRecordsLoadStages) {
    LazyColumnGroupConfigGuard lazy_guard(false);
    auto async_guard = SetLoadAsyncReadForTest(false);
    auto schema = std::make_shared<Schema>();
    auto first = schema->AddDebugField("first", DataType::INT64);
    auto second = schema->AddDebugField("second", DataType::INT64);
    auto groups = std::make_shared<milvus_storage::api::ColumnGroups>();
    auto group = std::make_shared<milvus_storage::api::ColumnGroup>();
    group->columns = {std::to_string(first.get()),
                      std::to_string(second.get())};
    groups->push_back(std::move(group));
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(1013);
    info.set_num_of_rows(1);
    SegmentLoadInfo load_info(info, schema);

    auto sample_counts = [](const std::string& result) {
        std::map<std::string, uint64_t> counts;
        for (const auto& family :
             milvus::monitor::getPrometheusClient().GetRegistry().Collect()) {
            if (family.name != "internal_core_query_stage_duration_seconds") {
                continue;
            }
            for (const auto& metric : family.metric) {
                std::string stage;
                bool matches = false;
                for (const auto& label : metric.label) {
                    if (label.name == "stage") {
                        stage = label.value;
                    } else if (label.name == "result") {
                        matches = label.value == result;
                    }
                }
                if (matches) {
                    counts[stage] = metric.histogram.sample_count;
                }
            }
        }
        return counts;
    };

    auto check = [&](bool split, bool succeed) {
        SCOPED_TRACE(split);
        std::vector<ColumnGroupLoadAction> actions = {{0, {first}}};
        if (split) {
            actions.push_back({0, {second}});
        }
        const auto result = succeed ? "success" : "error";
        SCOPED_TRACE(result);
        auto segment = CreateSealedSegment(schema, nullptr, 1013);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        auto load = [&] {
            sealed->TestStageLoadColumnGroupsWithReader(
                groups,
                std::make_shared<milvus_storage::api::Properties>(),
                /*eager_cg_field_ids=*/{},
                actions,
                load_info,
                schema,
                std::make_shared<WarmupTestReader>(groups, succeed));
        };
        auto before = sample_counts(result);
        if (succeed) {
            ASSERT_NO_THROW(load());
        } else {
            EXPECT_THROW(load(), SegcoreError);
        }
        // A split group adds one preopen worker and one wait. If it fails,
        // neither projection is submitted.
        const auto workers = split && succeed ? 3 : 1;
        const auto waits = split && succeed ? 2 : 1;
        auto after = sample_counts(result);
        for (const auto* stage :
             {"load_column_group_queue", "load_column_group_run"}) {
            EXPECT_EQ(after[stage] - before[stage], workers) << stage;
        }
        EXPECT_EQ(after["load_column_groups_wait"] -
                      before["load_column_groups_wait"],
                  waits);
    };
    for (bool succeed : {false, true}) {
        check(/*split=*/false, succeed);
        check(/*split=*/true, succeed);
    }
}

TEST(SealedSegmentCowState, SplitManifestGroupsShareColdOpenSlots) {
    LazyColumnGroupConfigGuard lazy_guard(false);
    auto async_guard = SetLoadAsyncReadForTest(true);
    auto& admission = cachinglayer::LoadAdmissionController::GetInstance();
    const auto previous_slots = admission.CapacitySlots();
    auto restore =
        folly::makeGuard([&] { admission.SetCapacitySlots(previous_slots); });
    admission.SetCapacitySlots(2);

    auto schema = std::make_shared<Schema>();
    auto groups = std::make_shared<milvus_storage::api::ColumnGroups>();
    std::vector<ColumnGroupLoadAction> actions;
    for (int group : {0, 1}) {
        auto cg = std::make_shared<milvus_storage::api::ColumnGroup>();
        const int count = group == 0 ? 13 : 1;
        for (int i = 0; i < count; ++i) {
            auto id = schema->AddDebugField(
                "col_" + std::to_string(actions.size()), DataType::INT64);
            cg->columns.push_back(std::to_string(id.get()));
            actions.push_back({group, {id}});
        }
        groups->push_back(std::move(cg));
    }
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(1012);
    info.set_num_of_rows(1);
    info.set_storageversion(STORAGE_V3);
    info.set_manifest_path("test-manifest");
    SegmentLoadInfo load_info(info, schema);
    for (bool fail_first : {false, true}) {
        SCOPED_TRACE(fail_first);
        auto segment = CreateSealedSegment(schema, nullptr, 1012);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        auto reader = std::make_shared<ControlledAsyncTestReader>(groups);
        auto load = std::async(std::launch::async, [&] {
            return sealed->TestStageLoadColumnGroupsWithReader(
                groups,
                std::make_shared<milvus_storage::api::Properties>(),
                {},
                actions,
                load_info,
                schema,
                reader);
        });
        auto release = folly::makeGuard([&] { reader->Release(); });
        // Neither open has completed. Both physical groups must be able
        // to progress, even with 13 projections queued for the first one.
        ASSERT_TRUE(reader->WaitForOpens(2));
        auto opened = reader->Opens();
        std::sort(opened.begin(), opened.end());
        ASSERT_EQ(opened, (std::vector<int64_t>{0, 1}));
        if (fail_first) {
            reader->Fail(0);
        }
        reader->Release();
        release.dismiss();
        if (fail_first) {
            EXPECT_THROW(load.get(), SegcoreError);
            EXPECT_EQ(reader->Opens().size(), 2);
            EXPECT_EQ(reader->EstimateCalls(), 0);
        } else {
            auto columns = load.get();
            ASSERT_EQ(columns.size(), actions.size());
            EXPECT_EQ(reader->EstimateCalls(), 2);
            auto opens = reader->Opens();
            EXPECT_EQ(std::count(opens.begin(), opens.end(), 0), 13);
            EXPECT_EQ(std::count(opens.begin(), opens.end(), 1), 1);
            EXPECT_EQ(columns.front()->DataByteSize(), 1);
            EXPECT_EQ(columns[12]->DataByteSize(), 13);
            EXPECT_EQ(columns.back()->DataByteSize(), 1);
        }
    }
}

TEST(SealedSegmentCowState, StagedEagerAndLazyManifestTasksOpenInOneBatch) {
    LazyColumnGroupConfigGuard lazy_group_guard(false);
    auto async_guard = SetLoadAsyncReadForTest(false);
    auto schema = std::make_shared<Schema>();
    auto eager = schema->AddDebugField("eager", DataType::INT64);
    auto lazy = schema->AddDebugField("lazy", DataType::INT64);

    auto segment = CreateSealedSegment(
        schema, nullptr, 1010, SegcoreConfig::default_config());
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    proto::segcore::SegmentLoadInfo load_proto;
    load_proto.set_segmentid(1010);
    load_proto.set_num_of_rows(1);
    load_proto.set_storageversion(STORAGE_V3);
    load_proto.set_manifest_path("test-manifest");
    SegmentLoadInfo segment_load_info(load_proto, schema);

    auto column_groups = std::make_shared<milvus_storage::api::ColumnGroups>();
    for (const auto field_id : {eager, lazy}) {
        auto column_group =
            std::make_shared<milvus_storage::api::ColumnGroup>();
        column_group->columns = {std::to_string(field_id.get())};
        column_groups->push_back(std::move(column_group));
    }

    auto reader =
        std::make_shared<RendezvousTestReader>(column_groups, /*parties=*/2);
    // A serial lazy batch would leave the eager worker waiting alone.
    auto columns = sealed->TestStageLoadColumnGroupsWithReader(
        column_groups,
        std::make_shared<milvus_storage::api::Properties>(),
        {{0, {eager}}},
        {{1, {lazy}}},
        segment_load_info,
        schema,
        reader);

    ASSERT_EQ(reader->opens.size(), 2);
    EXPECT_NE(reader->opens[0], reader->opens[1]);
    ASSERT_EQ(columns.size(), 2);
    EXPECT_EQ(columns[0]->DataByteSize(), 1);
    EXPECT_EQ(columns[1]->DataByteSize(), 1);
}

TEST(SealedSegmentCowState, ResolvesVortexColumnGroupLocalFormatFallback) {
    const FieldId pk(100);
    const FieldId raw(101);
    const FieldId vortex(102);

    auto schema = std::make_shared<Schema>();
    schema->AddField(FieldMeta(FieldName("pk"),
                               pk,
                               DataType::INT64,
                               false,
                               std::nullopt,
                               "",
                               LOCAL_FORMAT_RAW));
    schema->AddField(FieldMeta(FieldName("raw"),
                               raw,
                               DataType::INT64,
                               false,
                               std::nullopt,
                               "",
                               LOCAL_FORMAT_RAW));
    schema->AddField(FieldMeta(FieldName("vortex"),
                               vortex,
                               DataType::INT64,
                               false,
                               std::nullopt,
                               "",
                               LOCAL_FORMAT_VORTEX));
    schema->set_primary_field_id(pk);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto column_group = std::make_shared<milvus_storage::api::ColumnGroup>();
    column_group->format = LOON_FORMAT_VORTEX;

    column_group->columns = {schema->get_storage_column_name(vortex)};
    EXPECT_EQ(
        sealed->TestResolveVortexColumnGroupLocalFormat(column_group, schema),
        VortexColumnGroupLocalFormat::Vortex);
    column_group->columns = {schema->get_storage_column_name(raw),
                             schema->get_storage_column_name(vortex)};
    EXPECT_EQ(
        sealed->TestResolveVortexColumnGroupLocalFormat(column_group, schema),
        VortexColumnGroupLocalFormat::Default);
    column_group->columns = {schema->get_storage_column_name(pk),
                             schema->get_storage_column_name(vortex)};
    EXPECT_EQ(
        sealed->TestResolveVortexColumnGroupLocalFormat(column_group, schema),
        VortexColumnGroupLocalFormat::Raw);

    column_group->format = "parquet";
    column_group->columns = {schema->get_storage_column_name(vortex)};
    EXPECT_EQ(
        sealed->TestResolveVortexColumnGroupLocalFormat(column_group, schema),
        VortexColumnGroupLocalFormat::Default);
    column_group->columns = {schema->get_storage_column_name(pk)};
    EXPECT_EQ(
        sealed->TestResolveVortexColumnGroupLocalFormat(column_group, schema),
        VortexColumnGroupLocalFormat::Raw);
}

TEST(SealedSegmentCowState, ResolvesCompleteVortexGroupsPerSchemaSnapshot) {
    milvus::proto::schema::CollectionSchema schema_proto;
    schema_proto.set_external_source("s3://bucket/path");
    schema_proto.set_external_spec(R"({"format":"parquet"})");
    auto add_field = [&](int64_t id,
                         const std::string& column,
                         const std::string& local_format) {
        auto* field = schema_proto.add_fields();
        field->set_fieldid(id);
        field->set_name("field_" + std::to_string(id));
        field->set_data_type(milvus::proto::schema::DataType::Int64);
        field->set_external_field(column);
        auto* param = field->add_type_params();
        param->set_key("local_format");
        param->set_value(local_format);
        return field;
    };
    add_field(100, "id", LOCAL_FORMAT_RAW)->set_is_primary_key(true);
    add_field(101, "shared", LOCAL_FORMAT_VORTEX);
    add_field(102, "shared", LOCAL_FORMAT_VORTEX);
    add_field(103, "direct", LOCAL_FORMAT_VORTEX);
    add_field(104, "raw", LOCAL_FORMAT_RAW);

    auto schema = Schema::ParseFrom(schema_proto);
    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto groups = std::make_shared<milvus_storage::api::ColumnGroups>();
    auto add_group = [&](const std::string& format,
                         std::vector<std::string> columns) {
        auto group = std::make_shared<milvus_storage::api::ColumnGroup>();
        group->format = format;
        group->columns = std::move(columns);
        groups->push_back(std::move(group));
    };
    add_group("parquet", {"direct"});
    add_group(LOON_FORMAT_VORTEX, {});
    add_group(LOON_FORMAT_VORTEX, {"shared"});
    add_group(LOON_FORMAT_VORTEX, {"direct"});
    add_group(LOON_FORMAT_VORTEX, {"direct", "raw"});
    add_group(LOON_FORMAT_VORTEX, {"999"});
    add_group(LOON_FORMAT_VORTEX, {"direct", "999"});
    add_group(LOON_FORMAT_VORTEX, {"id", "direct"});
    add_group("parquet", {"id"});
    // Numeric field-id fallback does not establish a physical-name match.
    add_group(LOON_FORMAT_VORTEX, {"103"});
    using Format = VortexColumnGroupLocalFormat;
    const std::vector<Format> expected = {Format::Default,
                                          Format::Default,
                                          Format::Vortex,
                                          Format::Vortex,
                                          Format::Default,
                                          Format::Default,
                                          Format::Default,
                                          Format::Raw,
                                          Format::Raw,
                                          Format::Default};
    EXPECT_EQ(sealed->TestResolveVortexColumnGroupLocalFormats(groups, schema),
              expected);

    proto::segcore::SegmentLoadInfo load_proto;
    load_proto.set_manifest_path("/test/manifest");
    SegmentLoadInfo load_info(load_proto, schema);
    load_info.SetColumnGroupsForTesting(groups);
    LoadDiff diff;
    diff.column_groups_to_load = {{2, {FieldId(101)}}, {7, {FieldId(100)}}};
    diff.column_groups_to_lazyload = {{2, {FieldId(102)}}};
    diff.column_groups_to_lazyreplace = {{3, {FieldId(103)}}};
    const auto physical =
        sealed->TestPrepareLoadActions(load_info, diff, schema);
    EXPECT_EQ(physical.column_group_formats, expected);
    EXPECT_TRUE(physical.column_groups_to_lazyload.empty());
    ASSERT_EQ(physical.column_groups_to_load.size(), 2);
    auto expect_projection = [](const auto& actual, const auto& expected) {
        EXPECT_EQ(actual.group_id, expected.group_id);
        EXPECT_EQ(actual.field_ids, expected.field_ids);
    };
    expect_projection(physical.column_groups_to_load[0],
                      diff.column_groups_to_load[1]);
    EXPECT_EQ(physical.column_groups_to_load[1].group_id, 2);
    EXPECT_EQ(physical.column_groups_to_load[1].field_ids,
              (std::vector<FieldId>{FieldId(101), FieldId(102)}));
    ASSERT_EQ(physical.column_groups_to_lazyreplace.size(), 1);
    expect_projection(physical.column_groups_to_lazyreplace.front(),
                      diff.column_groups_to_lazyreplace.front());
    // Logical actions retain their original projections for offsets/retirement.
    EXPECT_EQ(diff.column_groups_to_load[0].field_ids,
              (std::vector<FieldId>{FieldId(101)}));
    EXPECT_EQ(diff.column_groups_to_lazyload[0].field_ids,
              (std::vector<FieldId>{FieldId(102)}));

    diff.column_groups_to_replace = {{2, {FieldId(102)}}};
    const auto replacement =
        sealed->TestPrepareLoadActions(load_info, diff, schema);
    ASSERT_EQ(replacement.column_groups_to_replace.size(), 1);
    expect_projection(replacement.column_groups_to_replace[0],
                      physical.column_groups_to_load[1]);
    ASSERT_EQ(replacement.column_groups_to_load.size(), 1);
    expect_projection(replacement.column_groups_to_load[0],
                      physical.column_groups_to_load[0]);

    // Vortex materializes the whole group even for a lazy projection.
    ASSERT_EQ(replacement.column_groups_to_lazyreplace.size(), 1);
    replacement.ForEachColumnGroup(
        [](const auto& action) { EXPECT_FALSE(action.defer_payload); });
    const auto& action = replacement.column_groups_to_lazyreplace.front();
    EXPECT_EQ(replacement.column_group_formats.at(action.group_id),
              Format::Vortex);
    EXPECT_FALSE(action.policy.lazy_materialization);

    SegmentLoadInfo scoped_info(load_proto, schema, LoadScope({101}));
    scoped_info.SetColumnGroupsForTesting(groups);
    LoadDiff scoped_diff;
    scoped_diff.column_groups_to_load = {{2, {FieldId(101)}}};
    const auto scoped =
        sealed->TestPrepareLoadActions(scoped_info, scoped_diff, schema);
    EXPECT_EQ(scoped.schema_fields_to_drop,
              (std::vector<FieldId>{FieldId(102)}));
    EXPECT_EQ(scoped.loaded_column_fields,
              (std::unordered_set<FieldId>{FieldId(101)}));
    EXPECT_EQ(scoped.column_groups_to_load[0].field_ids,
              (std::vector<FieldId>{FieldId(101), FieldId(102)}));

    auto& mmap_config = storage::MmapManager::GetInstance().GetMmapConfig();
    const auto old_growing_mmap = mmap_config.growing_enable_mmap;
    auto restore_mmap = folly::makeGuard(
        [&] { mmap_config.growing_enable_mmap = old_growing_mmap; });
    mmap_config.growing_enable_mmap = true;
    LoadDiff interim_diff;
    interim_diff.interim_indexes_to_build = {{FieldId(101)}};
    const auto disabled =
        sealed->TestPrepareLoadActions(load_info, interim_diff, schema);
    EXPECT_TRUE(disabled.interim_indexes_to_build.empty());
    mmap_config.growing_enable_mmap = false;
    EXPECT_TRUE(disabled.interim_indexes_to_build.empty());

    const auto saved_scalar_mmap = mmap_config.scalar_field_enable_mmap;
    const auto saved_populate = mmap_config.mmap_populate;
    const auto saved_writeback = mmap_config.mmap_writeback;
    auto restore_field_policy = folly::makeGuard([&] {
        mmap_config.scalar_field_enable_mmap = saved_scalar_mmap;
        mmap_config.mmap_populate = saved_populate;
        mmap_config.mmap_writeback = saved_writeback;
    });
    mmap_config.scalar_field_enable_mmap = true;
    mmap_config.mmap_populate = true;
    mmap_config.mmap_writeback = true;
    LoadDiff policy_diff;
    policy_diff.column_groups_to_load = {{2, {FieldId(101)}}};
    policy_diff.binlogs_to_load = {{{FieldId(101)}, {}}};
    policy_diff.fields_to_fill_default = {FieldId(102), FieldId(104)};
    const auto captured =
        sealed->TestPrepareLoadActions(load_info, policy_diff, schema);
    mmap_config.scalar_field_enable_mmap = false;
    mmap_config.mmap_populate = false;
    mmap_config.mmap_writeback = false;
    // Whole-group expansion supplies 102. Only 104 needs a default column.
    EXPECT_EQ(captured.fields_to_fill_default,
              std::vector<FieldId>{FieldId(104)});
    EXPECT_EQ(captured.default_fields_to_mark_only,
              std::vector<FieldId>{FieldId(102)});
    EXPECT_FALSE(captured.default_field_policies.contains(FieldId(102)));
    const auto& loaded_group = captured.column_groups_to_load.at(0);
    EXPECT_EQ(loaded_group.group_id, 2);
    EXPECT_EQ(loaded_group.field_ids,
              (std::vector<FieldId>{FieldId(101), FieldId(102)}));
    const auto& group_policy = loaded_group.policy.fields;
    for (const auto* policy :
         {&group_policy,
          &captured.binlog_policies.at({FieldId(101)}),
          &captured.default_field_policies.at(FieldId(104))}) {
        EXPECT_TRUE(policy->enable_mmap);
        EXPECT_TRUE(policy->mmap_populate);
        EXPECT_TRUE(policy->mmap_writeback);
        EXPECT_FALSE(policy->warmup_policy.empty());
    }
    EXPECT_EQ(captured.default_field_policies.at(FieldId(104)).warmup_policy,
              "disable");
    const auto next_policy =
        sealed->TestPrepareLoadActions(load_info, policy_diff, schema);
    EXPECT_FALSE(
        next_policy.default_field_policies.at(FieldId(104)).enable_mmap);

    auto& cache_config = cachinglayer::TieredStorageConfig::GetInstance();
    const auto saved_warmup = cache_config.warmup_policies();
    auto& lazy_config = SegcoreConfig::default_config();
    const auto saved_lazy_groups = lazy_config.get_lazy_column_group_enabled();
    auto restore_group_policy = folly::makeGuard([&] {
        cache_config.SetWarmupPolicies(saved_warmup);
        lazy_config.set_lazy_column_group_enabled(saved_lazy_groups);
    });
    lazy_config.set_lazy_column_group_enabled(true);
    auto warmup = saved_warmup;
    warmup.scalarFieldCacheWarmupPolicy = CacheWarmupPolicy_Sync;
    warmup.scalarIndexCacheWarmupPolicy = CacheWarmupPolicy_Sync;
    cache_config.SetWarmupPolicies(warmup);
    load_proto.set_storageversion(STORAGE_V3);
    SegmentLoadInfo lazy_info(load_proto, schema);
    lazy_info.SetColumnGroupsForTesting(groups);
    LoadDiff pk_diff;
    pk_diff.column_groups_to_replace = {{7, {FieldId(100)}}};
    const auto pk_plan =
        sealed->TestPrepareLoadActions(lazy_info, pk_diff, schema);
    EXPECT_EQ(pk_plan.pk_index_warmup, "sync");
    LoadDiff lazy_diff;
    lazy_diff.column_groups_to_load = {{0, {FieldId(103)}}};
    const auto eager_plan =
        sealed->TestPrepareLoadActions(lazy_info, lazy_diff, schema);
    warmup.scalarFieldCacheWarmupPolicy = CacheWarmupPolicy_Disable;
    cache_config.SetWarmupPolicies(warmup);
    EXPECT_FALSE(
        eager_plan.column_groups_to_load.at(0).policy.lazy_materialization);
    EXPECT_EQ(
        eager_plan.column_groups_to_load.at(0).policy.fields.warmup_policy,
        "sync");
    const auto lazy_plan =
        sealed->TestPrepareLoadActions(lazy_info, lazy_diff, schema);
    EXPECT_TRUE(
        lazy_plan.column_groups_to_load.at(0).policy.lazy_materialization);
    EXPECT_EQ(lazy_plan.column_groups_to_load.at(0).policy.fields.warmup_policy,
              "disable");

    // A Raw alias excludes its entire group, including a Vortex-only projection.
    schema_proto.mutable_fields(2)->mutable_type_params(0)->set_value(
        LOCAL_FORMAT_RAW);
    auto next_schema = Schema::ParseFrom(schema_proto);
    auto next_expected = expected;
    next_expected[2] = Format::Default;
    EXPECT_EQ(
        sealed->TestResolveVortexColumnGroupLocalFormats(groups, next_schema),
        next_expected);
    EXPECT_EQ(sealed->TestResolveVortexColumnGroupLocalFormats(groups, schema),
              expected);

    // Physical layout keeps alias/format metadata even outside a View scope,
    // and remains valid after its preparing Schema is destroyed.
    auto layout = std::make_shared<const SealedFieldLayout>(next_schema,
                                                            LoadScope({101}));
    next_schema.reset();
    EXPECT_FALSE(layout->has_field(FieldId(102)));
    EXPECT_EQ(layout->ResolveColumnFieldIds("shared"),
              (std::vector<FieldId>{FieldId(101), FieldId(102)}));
    EXPECT_FALSE(layout->IsVortexColumn("shared"));
    EXPECT_TRUE(layout->IsVortexColumn("direct"));
    EXPECT_EQ(sealed->TestResolveVortexColumnGroupLocalFormats(groups, layout),
              next_expected);
}

TEST(SealedSegmentCowState, PlannedVectorIndexSkipsInterim) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto vec = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    schema->set_primary_field_id(pk);

    std::map<std::string, std::string> index_params = {
        {"index_type", knowhere::IndexEnum::INDEX_FAISS_IVFFLAT},
        {"metric_type", knowhere::metric::L2},
        {"nlist", "64"}};
    std::map<std::string, std::string> type_params = {{"dim", "4"}};
    FieldIndexMeta field_index_meta(
        vec, std::move(index_params), std::move(type_params));
    std::map<FieldId, FieldIndexMeta> field_indexes = {{vec, field_index_meta}};
    IndexMetaPtr index_meta =
        std::make_shared<CollectionIndexMeta>(100000, std::move(field_indexes));

    auto config = SegcoreConfig::default_config();
    config.set_enable_interim_segment_index(true);
    config.set_chunk_rows(1024);
    config.set_dense_vector_intermin_index_type(
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC);
    config.set_nlist(16);
    config.set_nprobe(16);

    auto dataset = DataGen(schema, 1000);
    auto data_segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto* data_sealed =
        dynamic_cast<ChunkedSegmentSealedImpl*>(data_segment.get());
    ASSERT_NE(data_sealed, nullptr);
    auto data_runtime = data_sealed->TestCloneMutableRuntimeResourceState();
    ASSERT_TRUE(data_runtime->fields.count(vec));
    auto loaded_column = data_runtime->GetChunkColumn(vec);
    auto row_count = dataset.raw_->num_rows();

    auto unstaged_segment = CreateSealedSegment(schema, index_meta, 0, config);
    auto* unstaged =
        dynamic_cast<ChunkedSegmentSealedImpl*>(unstaged_segment.get());
    ASSERT_NE(unstaged, nullptr);
    ASSERT_TRUE(
        unstaged->TestGenerateInterimIndex(vec, row_count, loaded_column));
    auto existing_interim = unstaged->TestGetPublishedStateSnapshot()
                                ->runtime->vec_binlog_config.at(vec);
    EXPECT_FALSE(
        unstaged->TestGenerateInterimIndex(vec, row_count, loaded_column));
    EXPECT_EQ(unstaged->TestGetPublishedStateSnapshot()
                  ->runtime->vec_binlog_config.at(vec),
              existing_interim);

    auto segment = CreateSealedSegment(schema, index_meta, 0, config);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto current = sealed->TestGetPublishedStateSnapshot();
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    auto staged_load_info = std::make_shared<const SegmentLoadInfo>(
        current->load_info->GetProto(), schema);
    ChunkedSegmentSealedImpl::StateDelta initial_delta;
    initial_delta.fields = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    initial_delta.load_info = staged_load_info;
    initial_delta.runtime = sealed->TestFreezeRuntimeResourceState(runtime);
    initial_delta.commit_ts = current->commit_ts;
    auto staged = sealed->TestBuildNextPublishedState(current, initial_delta);

    const auto vector_values = dataset.get_col<float>(vec);
    auto indexing =
        BuildTestVectorIndex<float>(row_count,
                                    4,
                                    vector_values.data(),
                                    knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                                    knowhere::metric::L2,
                                    Config{{knowhere::indexparam::NLIST, 16}});

    LoadIndexInfo load_info{};
    load_info.field_id = vec.get();
    load_info.index_params = GenIndexParams(indexing.get());
    load_info.index_params["metric_type"] = knowhere::metric::L2;
    SetTestIndexMetadata(load_info, *indexing, index::families::kVectorMem);
    load_info.field_type = indexing->ValueType();
    load_info.index =
        CreateTestIndex("staged-real-vector", std::move(indexing));
    load_info.load_resource_request = LoadResourceRequest{0, 0, 0, 0, true};

    ChunkedSegmentSealedImpl::StateDelta final_delta;
    final_delta.fields = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    final_delta.load_info = staged_load_info;
    final_delta.commit_ts = current->commit_ts;

    proto::segcore::SegmentLoadInfo target_proto;
    target_proto.set_segmentid(0);
    target_proto.set_num_of_rows(row_count);
    target_proto.set_storageversion(1);
    auto* binlog = target_proto.add_binlog_paths();
    binlog->set_fieldid(vec.get());
    auto* file = binlog->add_binlogs();
    file->set_log_path("planned-vector-field");
    file->set_entries_num(row_count);
    auto* formal_index = target_proto.add_index_infos();
    formal_index->set_fieldid(vec.get());
    formal_index->set_indexid(1001);
    formal_index->set_buildid(1001);
    formal_index->add_index_file_paths("planned-vector-index");
    for (const auto& [key, value] : load_info.index_params) {
        auto* param = formal_index->add_index_params();
        param->set_key(key);
        param->set_value(value);
    }
    auto target_layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema), index_meta);
    SegmentLoadInfo target_info(target_proto, target_layout);
    const auto plan = target_info.GetLoadDiff(target_layout);
    ASSERT_TRUE(plan.indexes_to_load.contains(vec));
    ASSERT_TRUE(plan.interim_indexes_to_build.empty());
    ASSERT_FALSE(sealed->TestVectorIndexReady(vec));

    ASSERT_NO_THROW(sealed->TestStageLoadIndexThenPublish(
        load_info,
        false,
        schema,
        runtime,
        staged.get(),
        current,
        final_delta,
        [&] {
            EXPECT_FALSE(runtime->vec_binlog_config.contains(vec));
            EXPECT_TRUE(GetFieldBit(staged->index_ready_bitset, vec));
            EXPECT_FALSE(GetFieldBit(staged->binlog_index_bitset, vec));
            EXPECT_TRUE(staged->published_index_has_raw_data.at(vec));
        }));

    auto final_state = sealed->TestGetPublishedStateSnapshot();
    EXPECT_TRUE(GetFieldBit(final_state->index_ready_bitset, vec));
    EXPECT_FALSE(GetFieldBit(final_state->binlog_index_bitset, vec));
    EXPECT_TRUE(final_state->index_has_raw_data.at(vec));
    EXPECT_FALSE(final_state->runtime->vec_binlog_config.contains(vec));
    EXPECT_TRUE(sealed->TestVectorIndexReady(vec));
}

TEST(SealedSegmentReopen, NewRawVectorBuildsPlannedInterim) {
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("pk", DataType::INT64);
    const auto vec = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    schema->set_primary_field_id(pk);
    FieldIndexMeta vector_meta(
        vec,
        {{"index_type", knowhere::IndexEnum::INDEX_FAISS_IVFFLAT},
         {"metric_type", knowhere::metric::L2},
         {"nlist", "16"}},
        {{"dim", "4"}});
    auto index_meta = std::make_shared<CollectionIndexMeta>(
        100000, std::map<FieldId, FieldIndexMeta>{{vec, vector_meta}});
    auto config = SegcoreConfig::default_config();
    config.set_enable_interim_segment_index(true);
    config.set_chunk_rows(1024);
    config.set_dense_vector_intermin_index_type(
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC);
    config.set_nlist(16);
    config.set_nprobe(16);
    constexpr int64_t rows = 1000;
    const auto dataset = DataGen(schema, rows);
    auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto raw_load = PrepareInsertBinlog(
        kCollectionID, kPartitionID, kSegmentID, dataset, cm);
    auto initial_load = raw_load;
    initial_load.field_infos.erase(vec.get());
    auto segment = CreateSealedSegment(schema, index_meta, kSegmentID, config);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->LoadFieldData(initial_load);
    const auto vectors = dataset.get_col<float>(vec);
    proto::segcore::SegmentLoadInfo previous;
    previous.set_segmentid(kSegmentID);
    previous.set_collectionid(kCollectionID);
    previous.set_partitionid(kPartitionID);
    previous.set_num_of_rows(rows);
    previous.set_storageversion(1);
    for (const auto& [id, info] : initial_load.field_infos) {
        auto* binlog = previous.add_binlog_paths();
        binlog->set_fieldid(id);
        for (size_t i = 0; i < info.insert_files.size(); ++i) {
            auto* file = binlog->add_binlogs();
            file->set_log_path(info.insert_files[i]);
            file->set_entries_num(info.entries_nums[i]);
            file->set_log_size(info.memory_sizes[i]);
        }
    }
    sealed->SetLoadInfo(previous);
    const auto before = sealed->TestGetPublishedStateSnapshot();
    ASSERT_FALSE(before->runtime->fields.contains(vec));

    auto target = previous;
    auto* added = target.add_binlog_paths();
    added->set_fieldid(vec.get());
    const auto& vector_data = raw_load.field_infos.at(vec.get());
    for (size_t i = 0; i < vector_data.insert_files.size(); ++i) {
        auto* file = added->add_binlogs();
        file->set_log_path(vector_data.insert_files[i]);
        file->set_entries_num(vector_data.entries_nums[i]);
        file->set_log_size(vector_data.memory_sizes[i]);
    }
    OpContext ctx;
    ASSERT_NO_THROW(sealed->Reopen(&ctx, target));
    const auto after = sealed->TestGetPublishedStateSnapshot();
    EXPECT_TRUE(after->runtime->fields.contains(vec));
    EXPECT_FALSE(GetFieldBit(after->index_ready_bitset, vec));
    EXPECT_TRUE(GetFieldBit(after->binlog_index_bitset, vec));
    EXPECT_TRUE(after->runtime->vec_binlog_config.contains(vec));
    const int64_t offsets[] = {0, rows - 1};
    const auto result = sealed->bulk_subscript(nullptr, vec, offsets, 2);
    const auto& loaded = result->vectors().float_vector().data();
    ASSERT_EQ(loaded.size(), 8);
    for (int i = 0; i < 4; ++i) {
        EXPECT_FLOAT_EQ(loaded.Get(i), vectors[i]);
        EXPECT_FLOAT_EQ(loaded.Get(4 + i), vectors[(rows - 1) * 4 + i]);
    }

    // Prepared Reopen must plan the same interim rebuild as ordinary
    // Reopen when the source column is replaced, without opening the file.
    auto replacement_info = target;
    auto* replacement_binlog = replacement_info.mutable_binlog_paths(
        replacement_info.binlog_paths_size() - 1);
    replacement_binlog->mutable_binlogs(0)->set_log_path(
        "/not/read/in/prepare");
    const auto prepared =
        sealed->PrepareLoadPlan(&ctx, &replacement_info, nullptr);
    ASSERT_EQ(prepared->diff.binlogs_to_replace.size(), 1);
    EXPECT_EQ(prepared->diff.binlogs_to_replace.front().first,
              std::vector<FieldId>{vec});
    EXPECT_EQ(prepared->diff.interim_indexes_to_build,
              (std::vector<std::vector<FieldId>>{{vec}}));
}

TEST(SealedSegmentReopen, ReplacedBinlogsRetiresAndRebuildsRetainedInterim) {
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("pk", DataType::INT64);
    const auto vec = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    schema->set_primary_field_id(pk);
    FieldIndexMeta vector_meta(
        vec,
        {{"index_type", knowhere::IndexEnum::INDEX_FAISS_IVFFLAT},
         {"metric_type", knowhere::metric::L2},
         {"nlist", "16"}},
        {{"dim", "4"}});
    auto index_meta = std::make_shared<CollectionIndexMeta>(
        100000, std::map<FieldId, FieldIndexMeta>{{vec, vector_meta}});
    auto config = SegcoreConfig::default_config();
    config.set_enable_interim_segment_index(true);
    config.set_chunk_rows(1024);
    config.set_dense_vector_intermin_index_type(
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC);
    config.set_nlist(16);
    config.set_nprobe(16);
    constexpr int64_t rows = 1000;
    auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    // The initial load builds and retains an interim index for the vector
    // field; the replacement carries different vectors in new binlog files.
    const auto dataset_old = DataGen(schema, rows, 42);
    const auto dataset_new = DataGen(schema, rows, 43);
    auto load_old = PrepareInsertBinlog(
        kCollectionID, kPartitionID, kSegmentID, dataset_old, cm);
    auto load_new = PrepareInsertBinlog(kCollectionID,
                                        kPartitionID,
                                        kSegmentID + 1,
                                        dataset_new,
                                        cm,
                                        "",
                                        {},
                                        TestRemotePath + "replaced_");
    auto segment = CreateSealedSegment(schema, index_meta, kSegmentID, config);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->LoadFieldData(load_old);

    proto::segcore::SegmentLoadInfo previous;
    previous.set_segmentid(kSegmentID);
    previous.set_collectionid(kCollectionID);
    previous.set_partitionid(kPartitionID);
    previous.set_num_of_rows(rows);
    previous.set_storageversion(1);
    auto append_binlog_paths = [](proto::segcore::SegmentLoadInfo& info,
                                  const LoadFieldDataInfo& load) {
        for (const auto& [id, field_info] : load.field_infos) {
            auto* binlog = info.add_binlog_paths();
            binlog->set_fieldid(id);
            for (size_t i = 0; i < field_info.insert_files.size(); ++i) {
                auto* file = binlog->add_binlogs();
                file->set_log_path(field_info.insert_files[i]);
                file->set_entries_num(field_info.entries_nums[i]);
                file->set_log_size(field_info.memory_sizes[i]);
            }
        }
    };
    append_binlog_paths(previous, load_old);
    sealed->SetLoadInfo(previous);
    const auto before = sealed->TestGetPublishedStateSnapshot();
    ASSERT_TRUE(GetFieldBit(before->binlog_index_bitset, vec));
    const auto retained_config = before->runtime->vec_binlog_config.at(vec);

    auto target = previous;
    target.clear_binlog_paths();
    auto load_pk_only = load_old;
    load_pk_only.field_infos.erase(vec.get());
    append_binlog_paths(target, load_pk_only);
    auto load_vec_new = load_new;
    load_vec_new.field_infos.erase(pk.get());
    load_vec_new.field_infos.erase(RowFieldID.get());
    load_vec_new.field_infos.erase(TimestampFieldID.get());
    append_binlog_paths(target, load_vec_new);

    OpContext ctx;
    ASSERT_NO_THROW(sealed->Reopen(&ctx, target));
    const auto after = sealed->TestGetPublishedStateSnapshot();
    EXPECT_TRUE(after->runtime->fields.contains(vec));
    EXPECT_FALSE(GetFieldBit(after->index_ready_bitset, vec));
    EXPECT_TRUE(GetFieldBit(after->binlog_index_bitset, vec));
    // The stale interim index bound to the old column must be rebuilt.
    EXPECT_TRUE(after->runtime->vec_binlog_config.contains(vec));
    EXPECT_NE(after->runtime->vec_binlog_config.at(vec), retained_config);

    const auto new_vectors = dataset_new.get_col<float>(vec);
    const int64_t offsets[] = {0, rows - 1};
    const auto result = sealed->bulk_subscript(nullptr, vec, offsets, 2);
    const auto& loaded = result->vectors().float_vector().data();
    ASSERT_EQ(loaded.size(), 8);
    for (int i = 0; i < 4; ++i) {
        EXPECT_FLOAT_EQ(loaded.Get(i), new_vectors[i]);
        EXPECT_FLOAT_EQ(loaded.Get(4 + i), new_vectors[(rows - 1) * 4 + i]);
    }
}

TEST(SealedSegmentCowState,
     StagedVectorIndexRetiresPublishedWarmupOnlyAfterPublish) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto vec = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    schema->set_primary_field_id(pk);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto create_index = [] {
        const std::array<float, 4> values{0.0F, 0.0F, 0.0F, 0.0F};
        return BuildTestVectorIndex<float>(
            1,
            4,
            values.data(),
            knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
            knowhere::metric::L2,
            Config{{knowhere::indexparam::NLIST, 1}});
    };

    auto published_index_impl = create_index();
    auto published_index_params = GenIndexParams(published_index_impl.get());
    LoadIndexInfo published_index{};
    SetTestIndexMetadata(
        published_index, *published_index_impl, index::families::kVectorMem);
    published_index.field_type = DataType::VECTOR_FLOAT;
    auto published_cache_index = std::make_shared<CancellationObservingIndex>(
        std::move(published_index_impl.index));
    auto published_warmup_token = published_cache_index->WarmupToken();
    ASSERT_FALSE(published_warmup_token.isCancellationRequested());

    published_index.field_id = vec.get();
    published_index.index_params = std::move(published_index_params);
    published_index.index_params["metric_type"] = knowhere::metric::L2;
    published_index.index = published_cache_index;
    published_index.load_resource_request =
        LoadResourceRequest{0, 0, 0, 0, true};
    sealed->LoadIndex(published_index);

    auto stage_replacement = [&](bool fail_before_publish) {
        auto current = sealed->TestGetPublishedStateSnapshot();
        auto runtime = sealed->TestCloneMutableRuntimeResourceState();
        auto staged = sealed->TestBuildNextPublishedState(
            current,
            {current->fields,
             current->load_info,
             sealed->TestFreezeRuntimeResourceState(runtime),
             current->commit_ts});

        auto replacement_impl = create_index();
        LoadIndexInfo replacement{};
        replacement.field_id = vec.get();
        replacement.index_params = GenIndexParams(replacement_impl.get());
        replacement.index_params["metric_type"] = knowhere::metric::L2;
        SetTestIndexMetadata(
            replacement, *replacement_impl, index::families::kVectorMem);
        replacement.field_type = replacement_impl->ValueType();
        replacement.index = CreateTestIndex(
            fail_before_publish ? "rolled-back-vector" : "replacement-vector",
            std::move(replacement_impl));
        replacement.load_resource_request =
            LoadResourceRequest{0, 0, 0, 0, true};

        ChunkedSegmentSealedImpl::StateDelta final_delta;
        final_delta.fields = current->fields;
        final_delta.load_info = current->load_info;
        final_delta.commit_ts = current->commit_ts;

        auto stage_and_publish = [&] {
            sealed->TestStageLoadIndexThenPublish(
                replacement,
                true,
                current->fields,
                runtime,
                staged.get(),
                current,
                final_delta,
                [&] {
                    auto published = sealed->TestGetPublishedStateSnapshot();
                    ASSERT_EQ(TestIndexOwner(published->runtime->indexes,
                                             vec,
                                             index::families::kVectorMem),
                              published_cache_index);
                    EXPECT_FALSE(
                        published_warmup_token.isCancellationRequested());
                    if (fail_before_publish) {
                        throw std::runtime_error("abort staged publish");
                    }
                });
        };

        if (fail_before_publish) {
            EXPECT_THROW(stage_and_publish(), std::runtime_error);
        } else {
            EXPECT_NO_THROW(stage_and_publish());
        }
    };

    stage_replacement(true);
    EXPECT_FALSE(published_warmup_token.isCancellationRequested());
    auto after_rollback = sealed->TestGetPublishedStateSnapshot();
    ASSERT_EQ(
        TestIndexOwner(
            after_rollback->runtime->indexes, vec, index::families::kVectorMem),
        published_cache_index);

    stage_replacement(false);
    EXPECT_TRUE(published_warmup_token.isCancellationRequested());
    auto after_publish = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(
        TestIndexOwner(
            after_publish->runtime->indexes, vec, index::families::kVectorMem),
        published_cache_index);
}

TEST(SealedSegmentCowState, ReplaceScalarIndexStagesRuntimeUntilFinalPublish) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto payload = schema->AddDebugField("payload", DataType::INT64);
    schema->set_primary_field_id(pk);

    auto dataset = DataGen(schema, 4);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    // A field carries one entry per indexID: reusing the id of the loaded index is
    // what makes the second load replace it instead of adding a sibling.
    constexpr int64_t kPayloadIndexId = 1;
    LoadIndexInfo first_index{};
    first_index.field_id = payload.get();
    first_index.field_type = DataType::INT64;
    first_index.index_id = kPayloadIndexId;
    first_index.index_params["index_type"] = "STL_SORT";
    auto payload_data = dataset.get_col<int64_t>(payload);
    auto first_impl = GenScalarIndexing<int64_t>(dataset.raw_->num_rows(),
                                                 payload_data.data());
    first_index.index_params = GenIndexParams(first_impl.get());
    SetTestIndexMetadata(first_index, *first_impl, index::families::kSort);
    first_index.index = CreateTestIndex("first", std::move(first_impl));
    auto first_cache_index = first_index.index;
    sealed->LoadIndex(first_index);

    auto before = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(before, nullptr);
    ASSERT_NE(before->runtime, nullptr);
    ASSERT_TRUE(TestIndexEntries(before->runtime->indexes, payload).size() > 0);
    auto published_before_replace = TestIndexOwner(
        before->runtime->indexes, payload, index::families::kSort);
    ASSERT_EQ(published_before_replace, first_cache_index);

    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    ASSERT_TRUE(TestIndexEntries(runtime->indexes, payload).size() > 0);
    auto stale_runtime_index =
        TestIndexOwner(runtime->indexes, payload, index::families::kSort);
    ASSERT_EQ(stale_runtime_index, first_cache_index);

    LoadIndexInfo replacement_index{};
    replacement_index.field_id = payload.get();
    replacement_index.field_type = DataType::INT64;
    replacement_index.index_id = kPayloadIndexId;
    replacement_index.index_params["index_type"] = "STL_SORT";
    auto replacement_impl = GenScalarIndexing<int64_t>(dataset.raw_->num_rows(),
                                                       payload_data.data());
    replacement_index.index_params = GenIndexParams(replacement_impl.get());
    SetTestIndexMetadata(
        replacement_index, *replacement_impl, index::families::kSort);
    replacement_index.index =
        CreateTestIndex("replacement", std::move(replacement_impl));
    auto replacement_cache_index = replacement_index.index;

    sealed->TestLoadIndex(replacement_index, true, runtime.get());

    ASSERT_TRUE(TestIndexEntries(runtime->indexes, payload).size() > 0);
    EXPECT_EQ(runtime->indexes.Entries().size(), 1);
    auto updated_runtime_index =
        TestIndexOwner(runtime->indexes, payload, index::families::kSort);
    EXPECT_EQ(updated_runtime_index, replacement_cache_index);
    EXPECT_NE(updated_runtime_index, stale_runtime_index);

    auto staged_only = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(staged_only, nullptr);
    ASSERT_NE(staged_only->runtime, nullptr);
    ASSERT_TRUE(
        TestIndexEntries(staged_only->runtime->indexes, payload).size() > 0);
    EXPECT_EQ(
        TestIndexOwner(
            staged_only->runtime->indexes, payload, index::families::kSort),
        first_cache_index);

    ChunkedSegmentSealedImpl::StateDelta delta;
    delta.fields = staged_only->fields;
    delta.load_info = staged_only->load_info;
    delta.runtime = sealed->TestFreezeRuntimeResourceState(std::move(runtime));
    delta.commit_ts = staged_only->commit_ts;

    auto next = sealed->TestBuildNextPublishedState(staged_only, delta);
    ASSERT_NE(next, nullptr);
    ASSERT_NE(next->runtime, nullptr);
    EXPECT_EQ(next->runtime->indexes.Entries().size(), 1);
    ASSERT_TRUE(TestIndexEntries(next->runtime->indexes, payload).size() > 0);
    auto published_runtime_index =
        TestIndexOwner(next->runtime->indexes, payload, index::families::kSort);
    EXPECT_EQ(published_runtime_index, replacement_cache_index);
    EXPECT_NE(published_runtime_index, stale_runtime_index);
    EXPECT_EQ(TestIndexEntries(
                  next->runtime->indexes, payload, index::families::kNgram)
                  .size(),
              0);
}

TEST(SealedSegmentCowState, ReplacePkStateIsInvisibleUntilFinalPublish) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);

    auto old_dataset = DataGen(schema, 4);
    auto segment = CreateSealedWithFieldDataLoaded(schema, old_dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto replacement_dataset = DataGen(schema,
                                       4,
                                       /*seed=*/314159,
                                       /*ts_offset=*/0,
                                       /*repeat_count=*/1,
                                       /*array_len=*/10,
                                       /*group_count=*/1,
                                       /*random_pk=*/true);
    auto replacement_segment =
        CreateSealedWithFieldDataLoaded(schema, replacement_dataset);
    auto* replacement_sealed =
        dynamic_cast<ChunkedSegmentSealedImpl*>(replacement_segment.get());
    ASSERT_NE(replacement_sealed, nullptr);

    auto old_pks = old_dataset.get_col<int64_t>(pk);
    auto replacement_pks = replacement_dataset.get_col<int64_t>(pk);
    auto old_only =
        std::find_if(old_pks.begin(), old_pks.end(), [&](int64_t value) {
            return std::find(replacement_pks.begin(),
                             replacement_pks.end(),
                             value) == replacement_pks.end();
        });
    auto replacement_only = std::find_if(
        replacement_pks.begin(), replacement_pks.end(), [&](int64_t value) {
            return std::find(old_pks.begin(), old_pks.end(), value) ==
                   old_pks.end();
        });
    ASSERT_NE(old_only, old_pks.end());
    ASSERT_NE(replacement_only, replacement_pks.end());
    PkType old_pk = *old_only;
    PkType replacement_pk = *replacement_only;

    auto current = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(current->runtime->pk_index_slot, nullptr);
    ASSERT_TRUE(sealed->Contain(old_pk));
    ASSERT_FALSE(sealed->Contain(replacement_pk));
    auto old_pk_index_slot = current->runtime->pk_index_slot;

    auto replacement_state =
        replacement_sealed->TestGetPublishedStateSnapshot();
    auto replacement_column = replacement_state->runtime->fields.at(pk);

    auto stage_replacement = [&](bool fail_before_publish) {
        auto runtime = sealed->TestCloneMutableRuntimeResourceState();
        ChunkedSegmentSealedImpl::StateDelta initial_delta;
        initial_delta.fields = current->fields;
        initial_delta.load_info = current->load_info;
        initial_delta.runtime = sealed->TestFreezeRuntimeResourceState(runtime);
        initial_delta.commit_ts = current->commit_ts;
        auto staged =
            sealed->TestBuildNextPublishedState(current, initial_delta);

        ChunkedSegmentSealedImpl::StateDelta final_delta;
        final_delta.fields = current->fields;
        final_delta.load_info = current->load_info;
        final_delta.commit_ts = current->commit_ts;

        auto stage_and_publish = [&] {
            sealed->TestStageLoadFieldDataThenPublish(
                pk,
                replacement_column,
                replacement_dataset.raw_->num_rows(),
                DataType::INT64,
                schema,
                runtime,
                staged.get(),
                current,
                final_delta,
                [&] {
                    ASSERT_NE(runtime->pk_index_slot, nullptr);
                    EXPECT_NE(runtime->pk_index_slot,
                              current->runtime->pk_index_slot);

                    auto still_published =
                        sealed->TestGetPublishedStateSnapshot();
                    EXPECT_EQ(still_published, current);
                    EXPECT_TRUE(sealed->Contain(old_pk));
                    EXPECT_FALSE(sealed->Contain(replacement_pk));
                    if (fail_before_publish) {
                        throw std::runtime_error("abort staged PK publish");
                    }
                });
        };

        if (fail_before_publish) {
            EXPECT_THROW(stage_and_publish(), std::runtime_error);
        } else {
            EXPECT_NO_THROW(stage_and_publish());
        }
    };

    stage_replacement(true);
    EXPECT_EQ(sealed->TestGetPublishedStateSnapshot(), current);
    EXPECT_TRUE(sealed->Contain(old_pk));
    EXPECT_FALSE(sealed->Contain(replacement_pk));

    stage_replacement(false);
    auto published = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(published, current);
    EXPECT_NE(published->runtime->pk_index_slot,
              current->runtime->pk_index_slot);
    EXPECT_FALSE(sealed->Contain(old_pk));
    EXPECT_TRUE(sealed->Contain(replacement_pk));

    EXPECT_EQ(current->runtime->pk_index_slot, old_pk_index_slot);
}

TEST(PkIndexTranslatorTest, EmptyRawPrimaryKey) {
    const auto group = std::make_shared<ChunkedColumnGroup>(
        std::make_unique<TestGroupChunkTranslator>(
            1,
            std::vector<int64_t>{},
            "empty_pk",
            std::vector<std::unique_ptr<GroupChunk>>{}));
    ASSERT_EQ(group->num_chunks(), 0);

    for (const auto type : {DataType::INT64, DataType::VARCHAR}) {
        Schema schema;
        const auto pk = schema.AddDebugField("pk", type);
        const auto column =
            std::make_shared<ProxyChunkColumn>(group, pk, schema[pk]);
        const bool is_int64 = type == DataType::INT64;
        for (const bool sorted : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << "is_int64=" << is_int64 << ", sorted=" << sorted);
            storagev2translator::PkIndexTranslator translator(
                1, column, type, sorted);
            const auto cells = translator.get_cells(nullptr, {0});
            ASSERT_EQ(cells.size(), 1u);
            const auto& cell = cells.front().second;
            ASSERT_NE(cell, nullptr);
            EXPECT_TRUE(cell->empty_pks());
            EXPECT_EQ(cell->has_int64_pk_index(), is_int64);
            ASSERT_EQ(cell->has_pk2offset(), !sorted);
            if (!sorted) {
                // find() also verifies that the empty map was sealed.
                const auto key =
                    is_int64 ? PkType{int64_t{1}} : PkType{std::string("a")};
                EXPECT_TRUE(cell->pk2offset().find(key).empty());
            }
        }
    }
}

TEST(PkIndexTranslatorTest, SortedVarcharWarmsRawCellsWithoutRetainingPins) {
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("pk", DataType::VARCHAR);
    schema->set_primary_field_id(pk);
    auto segment = CreateTwoChunkSealed(
        schema, DataGen(schema, 2), DataGen(schema, 2, 43, 2));
    const auto column = segment->GetColumn(pk);
    ASSERT_NE(column, nullptr);
    const int64_t offsets[] = {0, 2};
    column->ManualEvictCache();
    for (const auto row : offsets) {
        ASSERT_FALSE(column->CellsLoaded(&row, 1));
    }

    storagev2translator::PkIndexTranslator translator(
        1, column, DataType::VARCHAR, /*is_sorted_by_pk=*/true);
    const auto cells = translator.get_cells(nullptr, {0});
    ASSERT_EQ(cells.size(), 1u);
    EXPECT_FALSE(cells.front().second->has_pk2offset());
    EXPECT_TRUE(column->CellsLoaded(offsets, 2));

    column->ManualEvictCache();
    for (const auto row : offsets) {
        EXPECT_FALSE(column->CellsLoaded(&row, 1));
    }
}

TEST(SealedSegmentCowState, PublishPrimaryKeyWithoutChunkStorage) {
    for (const auto type : {DataType::INT64, DataType::VARCHAR}) {
        auto schema = std::make_shared<Schema>();
        const auto pk = schema->AddDebugField("pk", type);
        schema->set_primary_field_id(pk);
        constexpr int64_t rows = 4;
        auto segment = CreateSealedWithFieldDataLoaded(
            schema, DataGen(schema, rows, /*seed=*/17, 0, /*repeat_count=*/2));
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);

        // Force two scan batches on a real column without ChunkStorage.
        auto config = SegcoreConfig::default_config();
        config.set_chunk_rows(2);
        auto source = CreateGrowingSegment(schema, empty_index_meta, 1, config);
        const auto data = DataGen(schema, rows);
        const auto start = source->PreInsert(rows);
        // Insert moves VARCHAR primary keys out of its input.
        source->Insert(start,
                       rows,
                       data.row_ids_.data(),
                       data.timestamps_.data(),
                       std::make_shared<InsertRecordProto>(*data.raw_));
        const auto column = source->GetColumn(pk);
        ASSERT_NE(column, nullptr);
        ASSERT_EQ(std::dynamic_pointer_cast<ChunkStorage>(column), nullptr);

        const auto current = sealed->TestGetPublishedStateSnapshot();
        const auto old = sealed->CaptureReadSnapshot();
        auto runtime = sealed->TestCloneMutableRuntimeResourceState();
        ChunkedSegmentSealedImpl::StateDelta delta;
        delta.runtime = runtime;
        auto staged = sealed->TestBuildNextPublishedState(current, delta);
        sealed->TestStageLoadFieldDataThenPublish(
            pk,
            column,
            rows,
            type,
            schema,
            runtime,
            staged.get(),
            current,
            delta,
            [&] { EXPECT_NE(sealed->GetColumn(pk), column); });

        EXPECT_EQ(sealed->GetColumn(pk), column);
        EXPECT_EQ(sealed->GetDataScanResources(pk).first, column);
        EXPECT_EQ(old->GetColumn(pk), current->runtime->fields.at(pk).get());
        const auto read = sealed->CaptureReadSnapshot();
        EXPECT_EQ(read->GetColumn(pk), column.get());
        const auto [bound, metrics] = read->GetDataScanResources(pk);
        EXPECT_EQ(bound, column);
        EXPECT_FALSE(metrics.HasMetrics());
        EXPECT_FALSE(sealed->GetFieldSkipMetrics(pk).HasMetrics());
        EXPECT_EQ(runtime->memory_size +
                      current->runtime->fields.at(pk)->DataByteSize(),
                  current->runtime->memory_size);

        // Each key must resolve to its segment offset, even in the second batch.
        const auto check_pk_lookup = [&](const auto& keys) {
            for (int64_t row = 0; row < rows; ++row) {
                SCOPED_TRACE(row);
                EXPECT_TRUE(sealed->Contain(keys[row]));
                BitsetType matches(rows, false);
                sealed->search_pks(matches, {keys[row]}, nullptr);
                EXPECT_EQ(matches.count(), 1);
                EXPECT_TRUE(matches[row]);
            }
        };
        const int64_t offsets[] = {3, 0, 3};
        const auto result = sealed->bulk_subscript(nullptr, pk, offsets, 3);
        if (type == DataType::INT64) {
            const auto keys = data.get_col<int64_t>(pk);
            check_pk_lookup(keys);
            for (int i = 0; i < 3; ++i) {
                EXPECT_EQ(result->scalars().long_data().data(i),
                          keys[offsets[i]]);
            }
        } else {
            const auto keys = data.get_col<std::string>(pk);
            check_pk_lookup(keys);
            for (int i = 0; i < 3; ++i) {
                EXPECT_EQ(result->scalars().string_data().data(i),
                          keys[offsets[i]]);
            }
        }
        try {
            (void)sealed->num_chunk(pk);
            FAIL() << "expected a physical chunk access error";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::Unsupported);
        }
    }
}

TEST(SealedSegmentCowState, ReplaceProxyColumnClearsStaleSkipMetrics) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto payload = schema->AddDebugField("payload", DataType::INT64);
    schema->set_primary_field_id(pk);

    auto old_dataset = DataGen(schema, 4);
    auto segment = CreateSealedWithFieldDataLoaded(schema, old_dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    InstallTestSkipMetrics(
        sealed,
        payload,
        {std::make_shared<index::IntFieldChunkMetrics<int64_t>>(
            0, 10, nullptr)});
    auto old_view = sealed->GetFieldSkipMetrics(payload);
    ASSERT_TRUE(old_view.CanSkipUnaryRange<int64_t>(
        0, proto::plan::OpType::GreaterThan, 100));

    auto replacement_dataset = DataGen(schema, 4, /*seed=*/271828);
    auto replacement_segment =
        CreateSealedWithFieldDataLoaded(schema, replacement_dataset);
    auto* replacement_sealed =
        dynamic_cast<ChunkedSegmentSealedImpl*>(replacement_segment.get());
    ASSERT_NE(replacement_sealed, nullptr);
    auto replacement_state =
        replacement_sealed->TestGetPublishedStateSnapshot();
    auto replacement_column = replacement_state->runtime->fields.at(payload);

    auto current = sealed->TestGetPublishedStateSnapshot();
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    ChunkedSegmentSealedImpl::StateDelta initial_delta;
    initial_delta.fields = current->fields;
    initial_delta.load_info = current->load_info;
    initial_delta.runtime = sealed->TestFreezeRuntimeResourceState(runtime);
    initial_delta.commit_ts = current->commit_ts;
    auto staged = sealed->TestBuildNextPublishedState(current, initial_delta);

    ChunkedSegmentSealedImpl::StateDelta final_delta;
    final_delta.fields = current->fields;
    final_delta.load_info = current->load_info;
    final_delta.commit_ts = current->commit_ts;

    sealed->TestStageLoadFieldDataThenPublish(
        payload,
        replacement_column,
        replacement_dataset.raw_->num_rows(),
        DataType::INT64,
        schema,
        runtime,
        staged.get(),
        current,
        final_delta,
        [&] {
            auto staged_view = FieldSkipMetricsView::FromProvider(
                runtime->GetChunkColumn(payload));
            EXPECT_FALSE(staged_view.CanSkipUnaryRange<int64_t>(
                0, proto::plan::OpType::GreaterThan, 100));
            EXPECT_TRUE(
                sealed->GetFieldSkipMetrics(payload).CanSkipUnaryRange<int64_t>(
                    0, proto::plan::OpType::GreaterThan, 100));
        });

    EXPECT_FALSE(
        sealed->GetFieldSkipMetrics(payload).CanSkipUnaryRange<int64_t>(
            0, proto::plan::OpType::GreaterThan, 100));
    EXPECT_TRUE(old_view.CanSkipUnaryRange<int64_t>(
        0, proto::plan::OpType::GreaterThan, 100));
}

TEST(SealedSegmentCowState, ClearPublishedStateDropsRuntimeSnapshot) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto payload = schema->AddDebugField("payload", DataType::INT64);
    schema->set_primary_field_id(pk);

    auto dataset = DataGen(schema, 1);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto before = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(before, nullptr);
    ASSERT_NE(before->runtime, nullptr);
    ASSERT_TRUE(before->runtime->fields.count(payload) > 0);

    sealed->TestClearPublishedState();

    auto after = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(after, nullptr);
    EXPECT_EQ(after->runtime, nullptr);
    EXPECT_FALSE(GetFieldBit(after->field_data_ready_bitset, payload));
}

TEST(SealedSegmentCowState, JsonIndexStagesAndFollowsSnapshotLifetime) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto json = schema->AddDebugField("payload", DataType::JSON);
    schema->set_primary_field_id(pk);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    std::array<double, 4> values = {1, 2, 3, 4};
    auto indexing = BuildTestScalarIndex<double>(
        index::families::kInverted, values.size(), values.data());
    constexpr int64_t kJsonIndexId = 1;
    LoadIndexInfo load_info{};
    load_info.field_id = json.get();
    load_info.field_type = DataType::JSON;
    load_info.index_id = kJsonIndexId;
    load_info.index_params = {
        {index::INDEX_TYPE, index::INVERTED_INDEX_TYPE},
        {JSON_PATH, "a"},
        {JSON_CAST_TYPE, "DOUBLE"},
    };
    SetTestIndexMetadata(load_info, *indexing, index::families::kInverted);
    load_info.index = CreateTestIndex("json-runtime", std::move(indexing));
    auto loaded_index = load_info.index;

    auto current = sealed->TestGetPublishedStateSnapshot();
    ASSERT_TRUE(TestIndexEntries(
                    current->runtime->indexes, json, index::families::kInverted)
                    .empty());
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    ChunkedSegmentSealedImpl::StateDelta initial_delta;
    initial_delta.fields = current->fields;
    initial_delta.load_info = current->load_info;
    initial_delta.runtime = sealed->TestFreezeRuntimeResourceState(runtime);
    initial_delta.commit_ts = current->commit_ts;
    auto staged = sealed->TestBuildNextPublishedState(current, initial_delta);

    ChunkedSegmentSealedImpl::StateDelta final_delta;
    final_delta.fields = current->fields;
    final_delta.load_info = current->load_info;
    final_delta.commit_ts = current->commit_ts;
    sealed->TestStageLoadIndexThenPublish(
        load_info,
        false,
        schema,
        runtime,
        staged.get(),
        current,
        final_delta,
        [&] {
            EXPECT_EQ(TestIndexEntries(
                          runtime->indexes, json, index::families::kInverted)
                          .size(),
                      1);
            EXPECT_TRUE(TestIndexEntries(current->runtime->indexes,
                                         json,
                                         index::families::kInverted)
                            .empty());
            EXPECT_FALSE(sealed->HasJsonIndex(json));
        });

    auto published = sealed->TestGetPublishedStateSnapshot();
    ASSERT_EQ(TestIndexEntries(
                  published->runtime->indexes, json, index::families::kInverted)
                  .size(),
              1);
    EXPECT_EQ(
        TestIndexOwner(
            published->runtime->indexes, json, index::families::kInverted),
        loaded_index);
    EXPECT_TRUE(sealed->HasJsonIndex(json));
}

TEST(SealedSegmentCowState, JsonIndexReplaceScalarWithNgramErasesScalarPath) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto json = schema->AddDebugField("payload", DataType::JSON);
    schema->set_primary_field_id(pk);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    std::array<double, 4> values = {1, 2, 3, 4};
    // The indexID is the identity of a loaded index: replacing one means loading
    // the new index under the id of the index it displaces.
    constexpr int64_t kSiblingIndexId = 1;
    constexpr int64_t kReplacedIndexId = 2;
    auto make_load_info = [&](std::string key,
                              int64_t index_id,
                              std::string path,
                              bool is_ngram) {
        LoadIndexInfo info{};
        info.field_id = json.get();
        info.field_type = DataType::JSON;
        info.index_id = index_id;
        info.index_params = {
            {index::INDEX_TYPE,
             is_ngram ? index::NGRAM_INDEX_TYPE : index::INVERTED_INDEX_TYPE},
            {JSON_PATH, std::move(path)},
            // A JSON path index always carries a cast type; an ngram one is
            // VARCHAR by construction.
            {JSON_CAST_TYPE, is_ngram ? "VARCHAR" : "DOUBLE"},
        };
        const std::array<std::string, 4> text_values = {
            "alpha", "beta", "gamma", "delta"};
        auto indexing =
            is_ngram
                ? BuildTestScalarIndex<std::string>(
                      index::families::kNgram,
                      text_values.size(),
                      text_values.data(),
                      nullptr,
                      Config{{index::FIELD_ID, json.get()},
                             {index::MIN_GRAM, 2},
                             {index::MAX_GRAM, 3}})
                : BuildTestScalarIndex<double>(
                      index::families::kInverted, values.size(), values.data());
        SetTestIndexMetadata(
            info,
            *indexing,
            is_ngram ? index::families::kNgram : index::families::kInverted);
        info.index = CreateTestIndex(std::move(key), std::move(indexing));
        return info;
    };

    auto sibling = make_load_info("json-scalar-b", kSiblingIndexId, "b", false);
    auto sibling_index = sibling.index;
    sealed->LoadIndex(sibling);

    auto original =
        make_load_info("json-scalar-a", kReplacedIndexId, "a", false);
    auto original_index = original.index;
    sealed->LoadIndex(original);

    auto current = sealed->TestGetPublishedStateSnapshot();
    ASSERT_EQ(TestIndexEntries(
                  current->runtime->indexes, json, index::families::kInverted)
                  .size(),
              2);
    EXPECT_TRUE(TestIndexEntries(
                    current->runtime->indexes, json, index::families::kNgram)
                    .empty());
    EXPECT_FALSE(GetFieldBit(current->index_ready_bitset, json));

    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    ChunkedSegmentSealedImpl::StateDelta initial_delta;
    initial_delta.fields = current->fields;
    initial_delta.load_info = current->load_info;
    initial_delta.runtime = sealed->TestFreezeRuntimeResourceState(runtime);
    initial_delta.commit_ts = current->commit_ts;
    auto staged = sealed->TestBuildNextPublishedState(current, initial_delta);

    auto replacement =
        make_load_info("json-ngram-a", kReplacedIndexId, "a", true);
    auto replacement_index = replacement.index;
    ChunkedSegmentSealedImpl::StateDelta final_delta;
    final_delta.fields = current->fields;
    final_delta.load_info = current->load_info;
    final_delta.commit_ts = current->commit_ts;
    sealed->TestStageLoadIndexThenPublish(
        replacement,
        true,
        schema,
        runtime,
        staged.get(),
        current,
        final_delta,
        [&] {
            ASSERT_EQ(TestIndexEntries(
                          runtime->indexes, json, index::families::kInverted)
                          .size(),
                      1);
            EXPECT_EQ(TestIndexEntries(
                          runtime->indexes, json, index::families::kInverted)
                          .front()
                          .json_path,
                      "b");
            EXPECT_EQ(TestIndexOwner(
                          runtime->indexes, json, index::families::kInverted),
                      sibling_index);
            ASSERT_EQ(TestIndexEntries(
                          runtime->indexes, json, index::families::kNgram)
                          .size(),
                      1);
            ASSERT_NE(TestIndexOwner(
                          runtime->indexes, json, index::families::kNgram, "a"),
                      nullptr);
            EXPECT_EQ(TestIndexOwner(
                          runtime->indexes, json, index::families::kNgram, "a"),
                      replacement_index);
            EXPECT_TRUE(GetFieldBit(staged->index_ready_bitset, json));

            ASSERT_EQ(
                TestIndexEntries(
                    current->runtime->indexes, json, index::families::kInverted)
                    .size(),
                2);
            EXPECT_TRUE(TestIndexEntries(current->runtime->indexes,
                                         json,
                                         index::families::kNgram)
                            .empty());
        });

    auto published = sealed->TestGetPublishedStateSnapshot();
    ASSERT_EQ(TestIndexEntries(
                  published->runtime->indexes, json, index::families::kInverted)
                  .size(),
              1);
    EXPECT_EQ(TestIndexEntries(
                  published->runtime->indexes, json, index::families::kInverted)
                  .front()
                  .json_path,
              "b");
    EXPECT_EQ(
        TestIndexOwner(
            published->runtime->indexes, json, index::families::kInverted),
        sibling_index);
    ASSERT_EQ(TestIndexEntries(
                  published->runtime->indexes, json, index::families::kNgram)
                  .size(),
              1);
    EXPECT_EQ(
        TestIndexOwner(
            published->runtime->indexes, json, index::families::kNgram, "a"),
        replacement_index);
    EXPECT_TRUE(GetFieldBit(published->index_ready_bitset, json));

    ASSERT_EQ(TestIndexEntries(
                  current->runtime->indexes, json, index::families::kInverted)
                  .size(),
              2);
    auto old_path = TestIndexOwner(
        current->runtime->indexes, json, index::families::kInverted, "a");
    ASSERT_NE(old_path, nullptr);
    EXPECT_EQ(old_path, original_index);
}

TEST(SealedSegmentCowState, JsonIndexReplaceNgramWithScalarErasesNgramPath) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto json = schema->AddDebugField("payload", DataType::JSON);
    schema->set_primary_field_id(pk);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    std::array<double, 4> values = {1, 2, 3, 4};
    // The indexID is the identity of a loaded index: replacing one means loading
    // the new index under the id of the index it displaces.
    constexpr int64_t kSiblingIndexId = 1;
    constexpr int64_t kReplacedIndexId = 2;
    auto make_load_info = [&](std::string key,
                              int64_t index_id,
                              std::string path,
                              bool is_ngram) {
        LoadIndexInfo info{};
        info.field_id = json.get();
        info.field_type = DataType::JSON;
        info.index_id = index_id;
        info.index_params = {
            {index::INDEX_TYPE,
             is_ngram ? index::NGRAM_INDEX_TYPE : index::INVERTED_INDEX_TYPE},
            {JSON_PATH, std::move(path)},
            // A JSON path index always carries a cast type; an ngram one is
            // VARCHAR by construction.
            {JSON_CAST_TYPE, is_ngram ? "VARCHAR" : "DOUBLE"},
        };
        const std::array<std::string, 4> text_values = {
            "alpha", "beta", "gamma", "delta"};
        auto indexing =
            is_ngram
                ? BuildTestScalarIndex<std::string>(
                      index::families::kNgram,
                      text_values.size(),
                      text_values.data(),
                      nullptr,
                      Config{{index::FIELD_ID, json.get()},
                             {index::MIN_GRAM, 2},
                             {index::MAX_GRAM, 3}})
                : BuildTestScalarIndex<double>(
                      index::families::kInverted, values.size(), values.data());
        SetTestIndexMetadata(
            info,
            *indexing,
            is_ngram ? index::families::kNgram : index::families::kInverted);
        info.index = CreateTestIndex(std::move(key), std::move(indexing));
        return info;
    };

    auto sibling = make_load_info("json-scalar-b", kSiblingIndexId, "b", false);
    auto sibling_index = sibling.index;
    sealed->LoadIndex(sibling);

    auto original = make_load_info("json-ngram-a", kReplacedIndexId, "a", true);
    auto original_index = original.index;
    sealed->LoadIndex(original);

    auto current = sealed->TestGetPublishedStateSnapshot();
    ASSERT_EQ(TestIndexEntries(
                  current->runtime->indexes, json, index::families::kInverted)
                  .size(),
              1);
    ASSERT_EQ(TestIndexEntries(
                  current->runtime->indexes, json, index::families::kNgram)
                  .size(),
              1);
    EXPECT_EQ(
        TestIndexOwner(
            current->runtime->indexes, json, index::families::kNgram, "a"),
        original_index);
    EXPECT_TRUE(GetFieldBit(current->index_ready_bitset, json));

    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    ChunkedSegmentSealedImpl::StateDelta initial_delta;
    initial_delta.fields = current->fields;
    initial_delta.load_info = current->load_info;
    initial_delta.runtime = sealed->TestFreezeRuntimeResourceState(runtime);
    initial_delta.commit_ts = current->commit_ts;
    auto staged = sealed->TestBuildNextPublishedState(current, initial_delta);

    auto replacement =
        make_load_info("json-scalar-a", kReplacedIndexId, "a", false);
    auto replacement_index = replacement.index;
    ChunkedSegmentSealedImpl::StateDelta final_delta;
    final_delta.fields = current->fields;
    final_delta.load_info = current->load_info;
    final_delta.commit_ts = current->commit_ts;
    sealed->TestStageLoadIndexThenPublish(
        replacement,
        true,
        schema,
        runtime,
        staged.get(),
        current,
        final_delta,
        [&] {
            EXPECT_TRUE(TestIndexEntries(
                            runtime->indexes, json, index::families::kNgram)
                            .empty());
            ASSERT_EQ(TestIndexEntries(
                          runtime->indexes, json, index::families::kInverted)
                          .size(),
                      2);
            auto replacement_path = TestIndexOwner(
                runtime->indexes, json, index::families::kInverted, "a");
            ASSERT_NE(replacement_path, nullptr);
            EXPECT_EQ(replacement_path, replacement_index);
            EXPECT_FALSE(GetFieldBit(staged->index_ready_bitset, json));

            ASSERT_EQ(
                TestIndexEntries(
                    current->runtime->indexes, json, index::families::kNgram)
                    .size(),
                1);
            EXPECT_EQ(TestIndexOwner(current->runtime->indexes,
                                     json,
                                     index::families::kNgram,
                                     "a"),
                      original_index);
        });

    auto published = sealed->TestGetPublishedStateSnapshot();
    EXPECT_TRUE(TestIndexEntries(
                    published->runtime->indexes, json, index::families::kNgram)
                    .empty());
    ASSERT_EQ(TestIndexEntries(
                  published->runtime->indexes, json, index::families::kInverted)
                  .size(),
              2);
    auto sibling_path = TestIndexOwner(
        published->runtime->indexes, json, index::families::kInverted, "b");
    ASSERT_NE(sibling_path, nullptr);
    EXPECT_EQ(sibling_path, sibling_index);
    auto replacement_path = TestIndexOwner(
        published->runtime->indexes, json, index::families::kInverted, "a");
    ASSERT_NE(replacement_path, nullptr);
    EXPECT_EQ(replacement_path, replacement_index);
    EXPECT_FALSE(GetFieldBit(published->index_ready_bitset, json));

    ASSERT_EQ(TestIndexEntries(
                  current->runtime->indexes, json, index::families::kNgram)
                  .size(),
              1);
    EXPECT_EQ(
        TestIndexOwner(
            current->runtime->indexes, json, index::families::kNgram, "a"),
        original_index);
}

TEST(SealedSegmentCowState, JsonStatsLivesInRuntimeSnapshot) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto json = schema->AddDebugField("payload", DataType::JSON);
    schema->set_primary_field_id(pk);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto current = sealed->TestGetPublishedStateSnapshot();
    auto load_runtime = sealed->TestCloneMutableRuntimeResourceState();
    load_runtime->json_stats[json] = nullptr;

    ChunkedSegmentSealedImpl::StateDelta load_delta;
    load_delta.fields = current->fields;
    load_delta.load_info = current->load_info;
    load_delta.runtime =
        sealed->TestFreezeRuntimeResourceState(std::move(load_runtime));
    load_delta.commit_ts = current->commit_ts;

    auto after_load = sealed->TestBuildNextPublishedState(current, load_delta);
    ASSERT_NE(after_load, nullptr);
    ASSERT_NE(after_load->runtime, nullptr);
    ASSERT_EQ(after_load->runtime->json_stats.count(json), 1);

    auto drop_runtime =
        std::make_shared<ChunkedSegmentSealedImpl::RuntimeResourceState>(
            *after_load->runtime);
    ASSERT_EQ(drop_runtime->json_stats.count(json), 1);
    drop_runtime->json_stats.erase(json);

    ChunkedSegmentSealedImpl::StateDelta delta;
    delta.fields = after_load->fields;
    delta.load_info = after_load->load_info;
    delta.runtime =
        sealed->TestFreezeRuntimeResourceState(std::move(drop_runtime));
    delta.commit_ts = after_load->commit_ts;

    auto next = sealed->TestBuildNextPublishedState(after_load, delta);
    ASSERT_NE(next, nullptr);
    ASSERT_NE(next->runtime, nullptr);
    EXPECT_EQ(next->runtime->json_stats.count(json), 0);
}

TEST(SealedSegmentCowState, ExternalSyntheticFieldsUseStagedLoadInfoRows) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    schema->set_external_source("s3://bucket/data");
    schema->set_external_spec(R"({"format":"parquet"})");

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    proto::segcore::SegmentLoadInfo published_proto;
    published_proto.set_segmentid(1001);
    published_proto.set_num_of_rows(3);
    sealed->SetLoadInfo(published_proto);

    proto::segcore::SegmentLoadInfo staged_proto;
    staged_proto.set_segmentid(1001);
    staged_proto.set_num_of_rows(7);
    SegmentLoadInfo staged_load_info(staged_proto, schema);

    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    sealed->TestSynthesizeExternalSystemFields(
        staged_load_info, schema, runtime.get());

    ASSERT_TRUE(runtime->fields.count(pk) > 0);
    ASSERT_NE(runtime->timestamps, nullptr);
    EXPECT_EQ(runtime->timestamps->size(), 7);
    EXPECT_EQ((*runtime->timestamps)[0], 0);
    EXPECT_EQ((*runtime->timestamps)[6], 0);

    auto published = sealed->TestGetPublishedStateSnapshot();
    ASSERT_NE(published, nullptr);
    ASSERT_NE(published->load_info, nullptr);
    EXPECT_EQ(published->load_info->GetNumOfRows(), 3);
}

TEST(SealedSegmentCowState, ExternalZeroRowsClearsStagedPkState) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    schema->set_external_source("s3://bucket/data");
    schema->set_external_spec(R"({"format":"parquet"})");

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    proto::segcore::SegmentLoadInfo nonempty_proto;
    nonempty_proto.set_segmentid(1005);
    nonempty_proto.set_num_of_rows(7);
    SegmentLoadInfo nonempty_load_info(nonempty_proto, schema);
    sealed->TestSynthesizeExternalSystemFields(
        nonempty_load_info, schema, runtime.get());
    ASSERT_TRUE(runtime->fields.count(pk) > 0);
    ASSERT_NE(runtime->virtual_pk2offset, nullptr);

    proto::segcore::SegmentLoadInfo empty_proto;
    empty_proto.set_segmentid(1005);
    empty_proto.set_num_of_rows(0);
    SegmentLoadInfo empty_load_info(empty_proto, schema);
    sealed->TestSynthesizeExternalSystemFields(
        empty_load_info, schema, runtime.get());

    EXPECT_EQ(runtime->fields.count(pk), 0);
    EXPECT_EQ(runtime->pk_index_slot, nullptr);
    ASSERT_NE(runtime->virtual_pk2offset, nullptr);
    EXPECT_FALSE(runtime->virtual_pk2offset->contain(PkType{int64_t{0}}));
    ASSERT_NE(runtime->timestamps, nullptr);
    EXPECT_TRUE(runtime->timestamps->empty());
}

TEST(SealedSegmentCowState,
     PublishRuntimeStateRecomputesExternalSystemFieldReady) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    schema->set_external_source("s3://bucket/data");
    schema->set_external_spec(R"({"format":"parquet"})");

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    proto::segcore::SegmentLoadInfo published_proto;
    published_proto.set_segmentid(1002);
    published_proto.set_num_of_rows(7);
    sealed->SetLoadInfo(published_proto);

    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    SegmentLoadInfo staged_load_info(published_proto, schema);
    sealed->TestSynthesizeExternalSystemFields(
        staged_load_info, schema, runtime.get());

    auto current = sealed->TestGetPublishedStateSnapshot();
    auto next = sealed->TestBuildNextPublishedState(
        current,
        {current->fields,
         current->load_info,
         sealed->TestFreezeRuntimeResourceState(std::move(runtime)),
         current->commit_ts});

    ASSERT_NE(next, nullptr);
    EXPECT_TRUE(next->system_field_ready);
    ASSERT_NE(next->runtime, nullptr);
    ASSERT_NE(next->runtime->timestamps, nullptr);
    EXPECT_EQ(next->runtime->timestamps->size(), 7);
    EXPECT_EQ((*next->runtime->timestamps)[0], 0);
}

TEST(SealedSegmentCowState,
     ExternalPublicLoadColumnGroupsUsesStagedRuntimeForSyntheticFields) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    schema->set_external_source("s3://bucket/data");
    schema->set_external_spec(R"({"format":"parquet"})");

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    proto::segcore::SegmentLoadInfo published_proto;
    published_proto.set_segmentid(1003);
    published_proto.set_num_of_rows(3);
    sealed->SetLoadInfo(published_proto);

    proto::segcore::SegmentLoadInfo staged_proto;
    staged_proto.set_segmentid(1003);
    staged_proto.set_num_of_rows(7);
    SegmentLoadInfo staged_load_info(staged_proto, schema);

    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    sealed->TestSynthesizeExternalSystemFields(
        staged_load_info, schema, runtime.get());

    auto current = sealed->TestGetPublishedStateSnapshot();
    auto next = sealed->TestBuildNextPublishedState(
        current,
        {current->fields,
         current->load_info,
         sealed->TestFreezeRuntimeResourceState(std::move(runtime)),
         current->commit_ts});

    ASSERT_NE(next, nullptr);
    ASSERT_NE(next->runtime, nullptr);
    auto it = next->runtime->fields.find(pk);
    ASSERT_TRUE(it != next->runtime->fields.end());
    ASSERT_NE(it->second, nullptr);
    EXPECT_TRUE(next->system_field_ready);
}

TEST(SealedSegmentCowState, ExternalSynthesizeRequiresRuntime) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    schema->set_external_source("s3://bucket/data");
    schema->set_external_spec(R"({"format":"parquet"})");

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    proto::segcore::SegmentLoadInfo published_proto;
    published_proto.set_segmentid(1004);
    published_proto.set_num_of_rows(3);
    sealed->SetLoadInfo(published_proto);

    SegmentLoadInfo staged_load_info(published_proto, schema);
    EXPECT_ANY_THROW(sealed->TestSynthesizeExternalSystemFields(
        staged_load_info, schema, nullptr));
}

// Losing the cache on freeze silently falls back to parsing WKB per query.
TEST(SealedSegmentCowState, FreezePreservesGeometryCaches) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    auto cache = std::make_shared<milvus::exec::SimpleGeometryCache>();
    const auto geo_field = FieldId(101);
    runtime->geometry_caches[geo_field] = cache;

    auto frozen =
        ChunkedSegmentSealedImpl::TestFreezeRuntimeResourceStateCopy(*runtime);
    ASSERT_NE(frozen, nullptr);
    auto it = frozen->geometry_caches.find(geo_field);
    ASSERT_TRUE(it != frozen->geometry_caches.end());
    // Same cache, not a fresh empty one: the frozen state must keep the
    // populated instance the caller already filled.
    EXPECT_EQ(it->second, cache);
}

TEST(SealedSegmentCowState, ExternalWrapperSynthesizeRequiresRuntime) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    schema->set_external_source("s3://bucket/data");
    schema->set_external_spec(R"({"format":"parquet"})");

    auto segment = CreateSealedSegment(schema);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    proto::segcore::SegmentLoadInfo published_proto;
    published_proto.set_segmentid(1005);
    published_proto.set_num_of_rows(3);
    sealed->SetLoadInfo(published_proto);

    EXPECT_ANY_THROW(sealed->TestSynthesizeExternalSystemFields(nullptr));
}
