// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "segcore/SegmentResourceEstimator.h"

#include <array>
#include <cstdlib>
#include <limits>
#include <optional>
#include <string>

#include "gtest/gtest.h"
#include "common/ChunkWriter.h"
#include "index/LoadResource.h"
#include "knowhere/version.h"
#include "mmap/VortexColumn.h"
#include "mmap/VortexColumnGroup.h"
#include "tantivy-wrapper.h"
#include "storage/Util.h"
#include "segcore/memory_planner.h"
#include "segcore/segment_resource_c.h"
#include "storage/EntryStreamUtils.h"
#include "cachinglayer/LoadAdmissionController.h"
#include "storage/ThreadPools.h"
#include "storage/FileWriter.h"
#include "storage/LoadConfig.h"
#include "storage/LocalFileIOPool.h"

namespace milvus::segcore {
namespace {

CLoadResourceUsage
PrivatePeak(const CLoadResourceProfile& profile) {
    return {
        profile.added_usage.memory_bytes +
            profile.private_overhead.memory_bytes,
        profile.added_usage.disk_bytes + profile.private_overhead.disk_bytes};
}

class SegmentResourceEstimatorTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        old_async_ = storage::LoadAsyncReadEnabled();
        old_window_ = storage::LoadFieldDataReadWindowSizeBytes();
        old_file_workers_ =
            storage::LocalFileIOPool::GetInstance().GetWorkerCount();
        old_slots_ = cachinglayer::LoadAdmissionController::GetInstance()
                         .CapacitySlots();
        storage::SetLoadAsyncReadEnabled(false);
        old_budget_ = cachinglayer::LoadAdmissionController::GetInstance()
                          .CapacityBytes();
        cachinglayer::LoadAdmissionController::SetLoadTransientBudgetBytes(1);
    }

    void
    TearDown() override {
        cachinglayer::LoadAdmissionController::SetLoadTransientBudgetBytes(
            old_budget_);
        cachinglayer::LoadAdmissionController::GetInstance().SetCapacitySlots(
            old_slots_);
        storage::SetLoadAsyncReadEnabled(old_async_);
        storage::SetLoadFieldDataReadWindowSizeBytes(old_window_);
        storage::LocalFileIOPool::GetInstance().Configure(old_file_workers_);
    }

    proto::cgo::SegmentLoadResources*
    AddFieldSegment(proto::cgo::BatchLoadResourceRequest& request,
                    proto::schema::DataType type,
                    int64_t bytes,
                    int64_t rows = 10,
                    int64_t storage_version = 3) {
        auto* segment = request.add_segments();
        segment->set_storage_version(storage_version);
        auto* field = segment->mutable_schema()->add_fields();
        field->set_fieldid(100);
        field->set_data_type(type);
        auto* group = segment->add_fields();
        group->set_fieldid(100);
        auto* binlog = group->add_binlogs();
        binlog->set_memory_size(bytes);
        binlog->set_entries_num(rows);
        binlog->set_log_path("/must/not/read/field");
        return segment;
    }

    // Adapt the shared stateless fixtures to the metadata captured by Prepare.
    LoadDiffResourceEstimate
    EstimateFixtureDiff(const proto::cgo::BatchLoadResourceRequest& request,
                        const SegmentLoadInfo& target,
                        LoadDiff diff,
                        const SealedFieldLayoutPtr& layout,
                        double text_expansion = 1,
                        double json_expansion = 1,
                        double string_json_factor = 1) {
        const auto& input = request.segments(0);
        auto info = target.GetProto();
        info.set_storageversion(input.storage_version());
        if (input.storage_version() == 3) {
            *info.mutable_estimate_column_groups() = input.fields();
        } else {
            *info.mutable_binlog_paths() = input.fields();
        }
        for (auto id : diff.fields_to_fill_default) {
            diff.default_field_policies.try_emplace(id);
        }
        diff.field_mmap_defaults = {request.mmap_scalar_field(),
                                    request.mmap_vector_field()};
        return EstimateLoadDiffResources(
            SegmentLoadInfo(std::move(info), layout),
            diff,
            layout,
            {text_expansion, json_expansion, string_json_factor});
    }

    // Exercise reader and writer peaks through the same LoadDiff path as QN.
    std::vector<LoadDiffResourceEstimate>
    EstimateFieldLoads(const proto::cgo::BatchLoadResourceRequest& batch,
                       double factor = 1) {
        std::vector<LoadDiffResourceEstimate> result;
        result.reserve(batch.segments_size());
        for (const auto& segment : batch.segments()) {
            proto::cgo::BatchLoadResourceRequest request;
            request.set_mmap_scalar_field(batch.mmap_scalar_field());
            request.set_mmap_vector_field(batch.mmap_vector_field());
            auto* input = request.add_segments();
            *input = segment;
            auto* schema = input->mutable_schema();
            for (auto& field : *schema->mutable_fields()) {
                field.set_name(std::to_string(field.fieldid()));
                if (field.data_type() == proto::schema::FloatVector) {
                    auto* dim = field.add_type_params();
                    dim->set_key("dim");
                    dim->set_value("4");
                } else if (field.data_type() == proto::schema::VarChar) {
                    auto* length = field.add_type_params();
                    length->set_key("max_length");
                    length->set_value("1024");
                }
            }
            auto* pk = schema->add_fields();
            pk->set_fieldid(999);
            pk->set_name("pk");
            pk->set_data_type(proto::schema::Int64);
            pk->set_is_primary_key(true);
            const auto parsed = Schema::ParseFrom(*schema);
            auto layout = std::make_shared<const SealedFieldLayout>(
                parsed, LoadScope::FromLegacySchema(*parsed));
            SegmentLoadInfo target(proto::segcore::SegmentLoadInfo{}, layout);
            LoadDiff diff;
            for (const auto& group : input->fields()) {
                std::vector<FieldId> ids;
                ids.reserve(group.child_fields_size());
                for (auto id : group.child_fields()) {
                    ids.emplace_back(id);
                }
                diff.binlogs_to_load.emplace_back(std::move(ids), group);
            }
            result.push_back(EstimateFixtureDiff(
                request, target, diff, layout, 1, 1, factor));
        }
        return result;
    }

    size_t old_file_workers_;
    size_t old_budget_;
    size_t old_slots_;
    bool old_async_;
    int64_t old_window_;
};

TEST_F(SegmentResourceEstimatorTest, SharedReadLimitUsesSlotsAndByteBudget) {
    storage::SetLoadAsyncReadEnabled(true);
    auto& admission = cachinglayer::LoadAdmissionController::GetInstance();
    admission.SetCapacitySlots(2);
    cachinglayer::LoadAdmissionController::SetLoadTransientBudgetBytes(0);
    storage::SetLoadFieldDataReadWindowSizeBytes(1);
    EXPECT_EQ(SharedLoadOverheadLimit().memory_bytes,
              2 * FieldDataLoadBatchTargetBytes());
    storage::SetLoadFieldDataReadWindowSizeBytes(64LL << 20);
    EXPECT_EQ(SharedLoadOverheadLimit().memory_bytes, 256ULL << 20);
    EXPECT_EQ(SharedLoadOverheadLimit().disk_bytes, 0);
    cachinglayer::LoadAdmissionController::SetLoadTransientBudgetBytes(48ULL
                                                                       << 20);
    EXPECT_EQ(SharedLoadOverheadLimit().memory_bytes, 48ULL << 20);
    admission.SetCapacitySlots(0);
    cachinglayer::LoadAdmissionController::SetLoadTransientBudgetBytes(0);
    EXPECT_EQ(SharedLoadOverheadLimit().memory_bytes,
              std::numeric_limits<uint64_t>::max());
}

TEST_F(SegmentResourceEstimatorTest, EagerV1PrimaryIndex) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 8000, 1000, 1);
    auto* pk = input->mutable_schema()->mutable_fields(0);
    pk->set_name("pk");
    pk->set_is_primary_key(true);
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    LoadDiff diff;
    diff.binlogs_to_load.emplace_back(std::vector<FieldId>{FieldId(100)},
                                      input->fields(0));
    for (bool sorted : {false, true}) {
        proto::segcore::SegmentLoadInfo proto;
        proto.set_num_of_rows(1000);
        diff.pk_index_warmup = "disable";
        diff.pk_index_sorted = sorted;
        SegmentLoadInfo target(proto, layout);
        const auto estimate =
            EstimateFixtureDiff(request, target, diff, layout);
        EXPECT_EQ(estimate.non_evictable.memory_bytes, 8000);
        const auto& profile = estimate.profile;
        EXPECT_EQ(profile.added_usage.memory_bytes, sorted ? 16000 : 24000);
        EXPECT_EQ(profile.private_overhead.memory_bytes, 16000);
    }
}

TEST_F(SegmentResourceEstimatorTest, GroupedPrimaryIndexUsesCapturedWarmup) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 8000, 1000, 1);
    auto* pk = input->mutable_schema()->mutable_fields(0);
    pk->set_name("pk");
    pk->set_is_primary_key(true);
    request.set_mmap_scalar_field(true);
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo info;
    info.set_num_of_rows(1000);
    SegmentLoadInfo target(info, layout);
    for (int version : {2, 3}) {
        input->set_storage_version(version);
        LoadDiff diff;
        if (version == 2) {
            diff.binlogs_to_load.emplace_back(
                std::vector<FieldId>{FieldId(100)}, input->fields(0));
        } else {
            diff.column_groups_to_replace.push_back({0, {FieldId(100)}});
        }
        diff.pk_index_warmup = "disable";
        const auto cold = EstimateFixtureDiff(request, target, diff, layout);
        diff.pk_index_warmup = "sync";
        const auto sync = EstimateFixtureDiff(request, target, diff, layout);
        EXPECT_EQ(sync.profile.added_usage.memory_bytes,
                  cold.profile.added_usage.memory_bytes + 16000);
        EXPECT_EQ(sync.non_evictable.memory_bytes,
                  cold.non_evictable.memory_bytes + 8000);
        EXPECT_EQ(sync.profile.added_usage.disk_bytes,
                  cold.profile.added_usage.disk_bytes);
    }
}

TEST_F(SegmentResourceEstimatorTest, EmptyDiffHasNoLoadingCost) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 1000);
    input->mutable_schema()->mutable_fields(0)->set_name("pk");
    input->mutable_schema()->mutable_fields(0)->set_is_primary_key(true);
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo proto;
    SegmentLoadInfo target(proto, layout);
    const auto profile = EstimateFixtureDiff(request, target, {}, layout);
    EXPECT_EQ(PrivatePeak(profile.profile).memory_bytes, 0);
    EXPECT_EQ(PrivatePeak(profile.profile).disk_bytes, 0);
    EXPECT_EQ(profile.profile.shared_overhead.memory_bytes, 0);
}

TEST_F(SegmentResourceEstimatorTest, JsonStatsDiffUsesCapturedMemoryMetadata) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 0);
    auto* pk = input->mutable_schema()->mutable_fields(0);
    pk->set_name("pk");
    pk->set_is_primary_key(true);
    auto* json = input->mutable_schema()->add_fields();
    json->set_fieldid(101);
    json->set_name("json");
    json->set_data_type(proto::schema::JSON);
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    // The original estimate request has no stats; manifest resolution populated
    // only the native target. File bytes deliberately differ from memory bytes.
    proto::segcore::SegmentLoadInfo info;
    auto& stats = (*info.mutable_jsonkeystatslogs())[101];
    stats.set_fieldid(101);
    stats.set_memory_size(1000);
    stats.set_log_size(100);
    SegmentLoadInfo target(info, layout);
    for (bool mmap : {false, true}) {
        for (bool replace : {false, true}) {
            LoadDiff diff;
            auto load = target.ConvertJsonKeyStatsToLoadJsonKeyIndexInfo(
                stats, FieldId(101), layout);
            load->set_enable_mmap(mmap);
            (replace ? diff.json_stats_to_replace : diff.json_stats_to_load)
                .emplace(FieldId(101), load);
            const auto estimate =
                EstimateFixtureDiff(request, target, diff, layout, 1, 1.5);
            EXPECT_EQ(estimate.profile.added_usage.memory_bytes,
                      mmap ? 0 : 1500);
            EXPECT_EQ(estimate.profile.private_overhead.memory_bytes, 0);
            EXPECT_EQ(estimate.profile.private_overhead.disk_bytes, 0);
            EXPECT_EQ(estimate.profile.added_usage.disk_bytes, mmap ? 1500 : 0);
            EXPECT_EQ(estimate.profile.shared_overhead.memory_bytes, 0);
        }
    }
    stats.set_memory_size(0);
    SegmentLoadInfo encoded(info, layout);
    auto action = encoded.ConvertJsonKeyStatsToLoadJsonKeyIndexInfo(
        stats, FieldId(101), layout);
    LoadDiff only_file;
    only_file.json_stats_to_load.emplace(FieldId(101), action);
    action->set_enable_mmap(false);
    EXPECT_EQ(EstimateFixtureDiff(request, encoded, only_file, layout, 1, 1.5)
                  .profile.added_usage.memory_bytes,
              150);
    action->set_enable_mmap(true);
    EXPECT_EQ(EstimateFixtureDiff(request, encoded, only_file, layout, 1, 0.5)
                  .profile.added_usage.disk_bytes,
              100);
    LoadDiff unchanged;
    const auto retained =
        EstimateFixtureDiff(request, target, unchanged, layout);
    EXPECT_EQ(PrivatePeak(retained.profile).memory_bytes, 0);
    EXPECT_EQ(PrivatePeak(retained.profile).disk_bytes, 0);
    unchanged.json_stats_to_drop.insert(FieldId(101));
    const auto dropped =
        EstimateFixtureDiff(request, target, unchanged, layout);
    EXPECT_EQ(PrivatePeak(dropped.profile).memory_bytes, 0);
    EXPECT_EQ(PrivatePeak(dropped.profile).disk_bytes, 0);
}

TEST_F(SegmentResourceEstimatorTest, TextDiffChargesNewReaderAndElementBitmap) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 1000);
    auto* pk = input->mutable_schema()->mutable_fields(0);
    pk->set_name("pk");
    pk->set_is_primary_key(true);
    auto* parent = input->mutable_schema()->add_struct_array_fields();
    parent->set_fieldid(101);
    parent->set_name("items");
    auto* field = parent->add_fields();
    field->set_fieldid(102);
    field->set_name("items[description]");
    field->set_data_type(proto::schema::Array);
    field->set_element_type(proto::schema::VarChar);
    auto* capacity = field->add_type_params();
    capacity->set_key("max_capacity");
    capacity->set_value("64");

    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo proto;
    proto.set_num_of_rows(65);
    auto& stats = (*proto.mutable_textstatslogs())[102];
    stats.set_fieldid(102);
    stats.set_memory_size(500);
    SegmentLoadInfo target(proto, layout);

    const auto retained = EstimateFixtureDiff(request, target, {}, layout);
    EXPECT_EQ(PrivatePeak(retained.profile).memory_bytes, 0);
    EXPECT_EQ(PrivatePeak(retained.profile).disk_bytes, 0);

    LoadDiff diff;
    auto load = std::make_shared<proto::indexcgo::LoadTextIndexInfo>();
    load->set_index_size(1000);
    constexpr auto resident = index::kScalarIndexFixedResidentBytes + 520u;
    for (const auto file : {"text-legacy", "text.v3"}) {
        load->clear_files();
        load->add_files(file);
        for (bool mmap : {false, true}) {
            load->set_enable_mmap(mmap);
            diff.text_indexes_to_load[FieldId(102)] =
                PreparedTextIndexLoad::Prepare(load);
            const auto estimate =
                EstimateFixtureDiff(request, target, diff, layout, 1.5);
            EXPECT_GE(PrivatePeak(estimate.profile).memory_bytes,
                      resident + (mmap ? 0 : 1500));
            EXPECT_EQ(PrivatePeak(estimate.profile).disk_bytes, 1500);
            EXPECT_EQ(estimate.non_evictable.memory_bytes, 0);
        }
    }
    stats.set_memory_size(0);
    stats.set_log_size(2048);
    load->set_index_size(0);
    load->set_enable_mmap(true);
    diff.text_indexes_to_load[FieldId(102)] =
        PreparedTextIndexLoad::Prepare(load);
    SegmentLoadInfo encoded(proto, layout);
    EXPECT_GE(EstimateFixtureDiff(request, encoded, diff, layout, 0.5)
                  .profile.added_usage.disk_bytes,
              2048);
}

TEST_F(SegmentResourceEstimatorTest, DefaultStructTextSourceOnlyWhenScanned) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 0);
    auto* pk = input->mutable_schema()->mutable_fields(0);
    pk->set_name("pk");
    pk->set_is_primary_key(true);
    auto* parent = input->mutable_schema()->add_struct_array_fields();
    parent->set_fieldid(101);
    parent->set_name("items");
    auto* field = parent->add_fields();
    field->set_fieldid(102);
    field->set_name("items[description]");
    field->set_data_type(proto::schema::Array);
    field->set_element_type(proto::schema::VarChar);
    field->set_element_nullable(true);
    auto* capacity = field->add_type_params();
    capacity->set_key("max_capacity");
    capacity->set_value("64");
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo info;
    info.set_num_of_rows(1000);
    SegmentLoadInfo target(info, layout);
    const FieldId id(102);
    LoadDiff diff;
    diff.fields_to_fill_default.push_back(id);
    request.set_mmap_scalar_field(true);
    const auto deferred = EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_EQ(PrivatePeak(deferred.profile).disk_bytes, 0);
    EXPECT_EQ(PrivatePeak(deferred.profile).memory_bytes, 0);

    auto& build = diff.text_indexes_to_create[id];
    const auto fallback = EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_GE(fallback.profile.added_usage.disk_bytes,
              64000 * sizeof(uint32_t));
    build.element_count = 0;
    const auto empty = EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_GE(empty.profile.added_usage.disk_bytes, 1000 * sizeof(uint64_t));
    EXPECT_LT(empty.profile.added_usage.disk_bytes,
              1000 * sizeof(uint64_t) + 1024);
    EXPECT_GE(empty.profile.private_overhead.memory_bytes,
              tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES);
    build.element_count = 3000;
    const auto mapped = EstimateFixtureDiff(request, target, diff, layout);
    const auto bytes = mapped.profile.added_usage.disk_bytes;
    EXPECT_GE(bytes, 1000 * sizeof(uint64_t) + 3000 * sizeof(uint32_t));
    EXPECT_LT(bytes, fallback.profile.added_usage.disk_bytes);
    EXPECT_EQ(mapped.non_evictable.disk_bytes, bytes);
    EXPECT_GT(mapped.profile.private_overhead.memory_bytes,
              tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES);

    request.set_mmap_scalar_field(false);
    const auto heap = EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_EQ(heap.profile.added_usage.disk_bytes, 0);
    EXPECT_EQ(heap.profile.added_usage.memory_bytes,
              mapped.profile.added_usage.memory_bytes + bytes);
}

TEST_F(SegmentResourceEstimatorTest, DiffSkipsOnlyLazyIndexSlots) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::FloatVector, 1024);
    auto* dim = input->mutable_schema()->mutable_fields(0)->add_type_params();
    dim->set_key("dim");
    dim->set_value("4");
    auto* pk = input->mutable_schema()->add_fields();
    pk->set_fieldid(101);
    pk->set_name("pk");
    pk->set_data_type(proto::schema::Int64);
    pk->set_is_primary_key(true);
    auto* field = input->mutable_schema()->add_fields();
    field->set_fieldid(102);
    field->set_name("description");
    field->set_data_type(proto::schema::VarChar);
    auto* length = field->add_type_params();
    length->set_key("max_length");
    length->set_value("1024");
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    SegmentLoadInfo target(proto::segcore::SegmentLoadInfo{}, layout);
    LoadDiff diff;
    auto& scalar = diff.indexes_to_load[FieldId(101)].emplace_back();
    scalar.schema = *pk;
    scalar.index_params = {{"index_type", "INVERTED"}};
    scalar.index_size = 1024;
    scalar.warmup_policy = "disable";
    auto peak = [&] {
        return PrivatePeak(
            EstimateFixtureDiff(request, target, diff, layout).profile);
    };
    const auto eager = peak();
    EXPECT_GT(eager.memory_bytes, 0);

    auto& vector = diff.indexes_to_replace[FieldId(100)].emplace_back();
    vector.schema = input->schema().fields(0);
    vector.index_params = {{"index_type", "FLAT"}, {"metric_type", "L2"}};
    vector.index_size = 1024;
    vector.use_lazy_slot = true;
    auto text = std::make_shared<proto::indexcgo::LoadTextIndexInfo>();
    text->set_index_size(1024);
    diff.text_indexes_to_load[FieldId(102)] = {text, true};
    const auto mixed = peak();
    EXPECT_EQ(mixed.memory_bytes, eager.memory_bytes);
    EXPECT_EQ(mixed.disk_bytes, eager.disk_bytes);

    scalar.use_lazy_slot = true;
    const auto lazy = peak();
    EXPECT_EQ(lazy.memory_bytes, 0);
    EXPECT_EQ(lazy.disk_bytes, 0);
}

TEST_F(SegmentResourceEstimatorTest, TextBuildSharesGroupPayloadOnly) {
    for (bool mixed_mmap : {false, true}) {
        proto::cgo::BatchLoadResourceRequest request;
        auto* input = AddFieldSegment(request, proto::schema::Int64, 1000);
        auto* pk = input->mutable_schema()->mutable_fields(0);
        pk->set_name("pk");
        pk->set_is_primary_key(true);
        auto* group = input->add_fields();
        group->add_binlogs()->set_memory_size(1000);
        LoadDiff diff;
        for (int64_t id : {101, 102}) {
            auto* field = input->mutable_schema()->add_fields();
            field->set_fieldid(id);
            field->set_name("text_" + std::to_string(id));
            field->set_data_type(proto::schema::VarChar);
            auto* length = field->add_type_params();
            length->set_key("max_length");
            length->set_value("200");
            auto* mmap = field->add_type_params();
            mmap->set_key("mmap.enabled");
            mmap->set_value(mixed_mmap && id == 102 ? "true" : "false");
            group->add_child_fields(id);
            diff.text_indexes_to_create.emplace(
                FieldId(id), TextIndexBuildInfo{mixed_mmap && id == 102, {}});
        }
        // Pair the larger writer scratch with each field in turn, regardless
        // of which one is visited first by the estimator.
        for (int nullable : {1, 2}) {
            auto* fields = input->mutable_schema()->mutable_fields();
            fields->Mutable(1)->set_nullable(nullable == 1);
            fields->Mutable(2)->set_nullable(nullable == 2);
            auto schema = Schema::ParseFrom(input->schema());
            auto layout = std::make_shared<const SealedFieldLayout>(
                schema, LoadScope::FromLegacySchema(*schema));
            proto::segcore::SegmentLoadInfo info;
            info.set_num_of_rows(100);
            SegmentLoadInfo target(info, layout);
            const auto fixed =
                EstimateFixtureDiff(request, target, diff, layout)
                    .non_evictable;
            EXPECT_EQ(fixed.memory_bytes,
                      tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES +
                          index::kScalarIndexFixedResidentBytes + 16u +
                          200 * sizeof(size_t) +
                          (mixed_mmap && nullable == 2 ? 0 : 1400));
            EXPECT_EQ(fixed.disk_bytes, mixed_mmap ? 1400 : 0);
            fields->Mutable(nullable)->set_nullable(false);
        }
        auto schema = Schema::ParseFrom(input->schema());
        auto layout = std::make_shared<const SealedFieldLayout>(
            schema, LoadScope::FromLegacySchema(*schema));
        proto::segcore::SegmentLoadInfo info;
        info.set_num_of_rows(100);
        SegmentLoadInfo target(info, layout);
        auto estimate = EstimateFixtureDiff(request, target, diff, layout);
        const auto resident = 2 * (index::kScalarIndexFixedResidentBytes + 16u);
        EXPECT_EQ(PrivatePeak(estimate.profile).memory_bytes,
                  resident + (mixed_mmap ? 1400 : 1800) + 1000 +
                      tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES);
        EXPECT_EQ(PrivatePeak(estimate.profile).disk_bytes,
                  mixed_mmap ? 1400 : 0);
        // Two builds share one retained physical file, independent of the
        // destination modes and the decoded descriptor size.
        auto vortex = diff;
        for (auto& [id, build] : vortex.text_indexes_to_create) {
            build.retained_vortex =
                RetainedVortexSource{FieldId(101), 749, true};
        }
        const auto scanned =
            EstimateFixtureDiff(request, target, vortex, layout);
        EXPECT_EQ(scanned.profile.added_usage.disk_bytes,
                  estimate.profile.added_usage.disk_bytes + 749);
        EXPECT_EQ(scanned.profile.added_usage.memory_bytes,
                  estimate.profile.added_usage.memory_bytes);
        EXPECT_EQ(scanned.profile.private_overhead.memory_bytes,
                  tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES);
        vortex.struct_offsets_to_build["items"].retained_vortex =
            RetainedVortexSource{FieldId(101), 749, true};
        EXPECT_EQ(EstimateFixtureDiff(request, target, vortex, layout)
                      .profile.added_usage.disk_bytes,
                  scanned.profile.added_usage.disk_bytes);
        diff.fields_to_fill_default.push_back(FieldId(102));
        LoadDiff defaults_only;
        defaults_only.fields_to_fill_default = diff.fields_to_fill_default;
        const auto defaults =
            EstimateFixtureDiff(request, target, defaults_only, layout);
        estimate = EstimateFixtureDiff(request, target, diff, layout);
        EXPECT_EQ(PrivatePeak(estimate.profile).memory_bytes -
                      PrivatePeak(defaults.profile).memory_bytes,
                  resident + (mixed_mmap ? 1400 : 1800) + 1000 +
                      tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES);
        EXPECT_EQ(PrivatePeak(estimate.profile).disk_bytes -
                      PrivatePeak(defaults.profile).disk_bytes,
                  mixed_mmap ? 400 : 0);
    }
}

TEST_F(SegmentResourceEstimatorTest,
       TextDiffReservesLocalBuildFromRetainedColumn) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 1000);
    auto* pk = input->mutable_schema()->mutable_fields(0);
    pk->set_name("pk");
    pk->set_is_primary_key(true);

    LoadDiff diff;
    for (const int64_t field_id : {101, 102}) {
        auto* field = input->mutable_schema()->add_fields();
        field->set_fieldid(field_id);
        field->set_name("text_" + std::to_string(field_id));
        field->set_data_type(proto::schema::VarChar);
        auto* length = field->add_type_params();
        length->set_key("max_length");
        length->set_value("200");
        auto* mmap = field->add_type_params();
        mmap->set_key("mmap.enabled");
        mmap->set_value(field_id == 101 ? "true" : "false");
        auto* group = input->add_fields();
        group->add_child_fields(field_id);
        group->add_binlogs()->set_memory_size(1000);
        diff.text_indexes_to_create.emplace(
            FieldId(field_id), TextIndexBuildInfo{field_id == 101, {}});
    }

    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo proto;
    proto.set_num_of_rows(100);
    SegmentLoadInfo target(proto, layout);
    const auto estimate = EstimateFixtureDiff(request, target, diff, layout);
    constexpr auto scratch = tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES;
    constexpr auto payload = 1000u + 100u * sizeof(uint32_t);
    constexpr auto resident = 2 * (index::kScalarIndexFixedResidentBytes + 16u);
    EXPECT_EQ(estimate.non_evictable.memory_bytes,
              scratch + resident / 2 + payload);
    EXPECT_EQ(estimate.non_evictable.disk_bytes, payload);
    auto both_mapped = diff;
    both_mapped.text_indexes_to_create.at(FieldId(102)).enable_mmap = true;
    const auto sequential =
        EstimateFixtureDiff(request, target, both_mapped, layout);
    EXPECT_EQ(sequential.non_evictable.disk_bytes, payload);
    EXPECT_EQ(sequential.profile.added_usage.disk_bytes, 2 * payload);
    EXPECT_EQ(sequential.non_evictable.memory_bytes, scratch + resident / 2);
    EXPECT_EQ(estimate.profile.added_usage.memory_bytes, resident + payload);
    EXPECT_EQ(estimate.profile.private_overhead.memory_bytes, scratch + 2000);
    EXPECT_EQ(PrivatePeak(estimate.profile).disk_bytes, payload);
    EXPECT_EQ(PrivatePeak(estimate.profile).memory_bytes,
              resident + payload + scratch + 2000);

    // The retained column is mapped even though its new index is on heap.
    auto cold = diff;
    cold.text_indexes_to_create.erase(FieldId(101));
    cold.text_indexes_to_create.at(FieldId(102)).retained_source_mmap = true;
    const auto mapped = EstimateFixtureDiff(request, target, cold, layout);
    EXPECT_EQ(mapped.profile.added_usage.disk_bytes, 1000);
    EXPECT_GT(mapped.profile.shared_overhead.memory_bytes, 0);
    auto unsized = request;
    unsized.mutable_segments(0)->mutable_fields(2)->clear_binlogs();
    const auto fallback = EstimateFixtureDiff(unsized, target, cold, layout);
    EXPECT_EQ(fallback.profile.added_usage.disk_bytes, 100 * 200);
    EXPECT_GT(fallback.profile.shared_overhead.memory_bytes, 0);

    // A charged scalar index supplies one batch, without a second raw column.
    diff.text_indexes_to_create.at(FieldId(101)).reads_scalar_index = true;
    auto& scalar = diff.indexes_to_load[FieldId(101)].emplace_back();
    scalar.schema = input->schema().fields(1);
    scalar.index_params = {{"index_type", index::MARISA_TRIE}};
    scalar.index_size = 1024;
    scalar.use_lazy_slot = true;
    const auto small = EstimateFixtureDiff(request, target, diff, layout);
    auto* source = input->mutable_fields(1)->mutable_binlogs(0);
    source->set_memory_size(1LL << 30);
    const auto gather = EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_GT(gather.non_evictable.memory_bytes, scratch);
    EXPECT_LT(gather.non_evictable.memory_bytes, scratch + (1 << 20));
    EXPECT_EQ(gather.profile.private_overhead.memory_bytes,
              small.profile.private_overhead.memory_bytes);
}

TEST_F(SegmentResourceEstimatorTest, MmapTextBuildReservesHeapSourceOnce) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 1000);
    input->mutable_schema()->mutable_fields(0)->set_is_primary_key(true);
    auto* group = input->add_fields();
    group->set_fieldid(
        100);  // Group IDs are not field IDs when children exist.
    group->add_binlogs()->set_memory_size(4096);
    LoadDiff diff;
    for (int64_t id : {101, 102}) {
        auto* field = input->mutable_schema()->add_fields();
        field->set_fieldid(id);
        field->set_name("text_" + std::to_string(id));
        field->set_data_type(proto::schema::VarChar);
        auto* length = field->add_type_params();
        length->set_key("max_length");
        length->set_value("200");
        group->add_child_fields(id);
        diff.text_indexes_to_create.emplace(FieldId(id),
                                            TextIndexBuildInfo{true, {}});
    }
    auto* vector = input->mutable_schema()->add_fields();
    vector->set_fieldid(103);
    vector->set_name("vector");
    vector->set_data_type(proto::schema::FloatVector);
    auto* dim = vector->add_type_params();
    dim->set_key("dim");
    dim->set_value("16");
    group->add_child_fields(103);
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo info;
    info.set_num_of_rows(100);
    SegmentLoadInfo target(info, layout);
    const auto retained = EstimateFixtureDiff(request, target, diff, layout);
    const auto scratch = tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES;
    const auto resident = 2 * (index::kScalarIndexFixedResidentBytes + 16u);
    EXPECT_EQ(PrivatePeak(retained.profile).memory_bytes,
              resident + scratch + 4096);

    // One new projection already charges the shared descriptor's heap payload.
    diff.binlogs_to_load.emplace_back(std::vector<FieldId>{FieldId(101)},
                                      *group);
    const auto loaded = EstimateFixtureDiff(request, target, diff, layout);
    auto raw_diff = diff;
    raw_diff.text_indexes_to_create.clear();
    const auto raw = EstimateFixtureDiff(request, target, raw_diff, layout);
    EXPECT_EQ(PrivatePeak(loaded.profile).memory_bytes -
                  PrivatePeak(raw.profile).memory_bytes,
              resident + scratch);

    // Both text sources are new mmap projections. Neither needs a heap copy.
    request.set_mmap_scalar_field(true);
    diff.binlogs_to_load.front().first.push_back(FieldId(102));
    auto mapped_raw = diff;
    mapped_raw.text_indexes_to_create.clear();
    const auto mapped_columns =
        EstimateFixtureDiff(request, target, mapped_raw, layout);
    const auto mapped_build =
        EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_EQ(PrivatePeak(mapped_build.profile).memory_bytes -
                  PrivatePeak(mapped_columns.profile).memory_bytes,
              resident + scratch);
    request.set_mmap_scalar_field(false);

    // Mmap vector projection does not cover the retained heap text source.
    diff.binlogs_to_load.clear();
    request.set_mmap_vector_field(true);
    diff.binlogs_to_load.emplace_back(std::vector<FieldId>{FieldId(103)},
                                      *group);
    auto vector_only = diff;
    vector_only.text_indexes_to_create.clear();
    const auto vector_raw =
        EstimateFixtureDiff(request, target, vector_only, layout);
    const auto vector_build =
        EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_EQ(PrivatePeak(vector_build.profile).memory_bytes -
                  PrivatePeak(vector_raw.profile).memory_bytes,
              resident + scratch + 4096);

    // An unrelated PK happens to have the same ID as the source group.
    diff.binlogs_to_load.clear();
    diff.binlogs_to_load.emplace_back(std::vector<FieldId>{FieldId(100)},
                                      input->fields(0));
    auto pk_only = diff;
    pk_only.text_indexes_to_create.clear();
    const auto pk_raw = EstimateFixtureDiff(request, target, pk_only, layout);
    const auto pk_build = EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_EQ(PrivatePeak(pk_build.profile).memory_bytes -
                  PrivatePeak(pk_raw.profile).memory_bytes,
              resident + scratch + 4096);

    diff.binlogs_to_load.clear();
    request.set_mmap_scalar_field(true);
    const auto mapped = EstimateFixtureDiff(request, target, diff, layout);
    // Changing defaults does not prove the retained column was mmap-backed.
    EXPECT_EQ(PrivatePeak(mapped.profile).memory_bytes,
              resident + scratch + 4096);
}

TEST_F(SegmentResourceEstimatorTest, DiffUsesCapturedSchemaAndMmap) {
    cachinglayer::LoadAdmissionController::GetInstance().SetCapacitySlots(1);
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 1000);
    auto* mmap = input->mutable_schema()->add_properties();
    mmap->set_key("mmap.enabled");
    mmap->set_value("true");
    auto* pk = input->mutable_schema()->add_fields();
    pk->set_fieldid(101);
    pk->set_name("pk");
    pk->set_data_type(proto::schema::Int64);
    pk->set_is_primary_key(true);
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo proto;
    SegmentLoadInfo target(proto, layout);
    LoadDiff diff;
    diff.binlogs_to_load.emplace_back(std::vector<FieldId>{FieldId(100)},
                                      input->fields(0));
    input->mutable_schema()
        ->Clear();  // A later collection snapshot dropped the field.
    const auto profile = EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_EQ(PrivatePeak(profile.profile).memory_bytes,
              storage::FileWriter::GetBufferSize());
    EXPECT_EQ(PrivatePeak(profile.profile).disk_bytes, 1000);
}

TEST_F(SegmentResourceEstimatorTest, DiffUsesCapturedNodeMmapDefault) {
    cachinglayer::LoadAdmissionController::GetInstance().SetCapacitySlots(1);
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 1000);
    input->mutable_schema()->mutable_fields(0)->set_name("pk");
    input->mutable_schema()->mutable_fields(0)->set_is_primary_key(true);
    const auto schema = Schema::ParseFrom(input->schema());
    const auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo info;
    info.set_storageversion(input->storage_version());
    SegmentLoadInfo target(info, layout);
    LoadDiff diff;
    diff.binlogs_to_load.emplace_back(std::vector<FieldId>{FieldId(100)},
                                      input->fields(0));
    for (const bool mmap : {false, true}) {
        diff.field_mmap_defaults = {mmap, false};
        const auto estimate = EstimateLoadDiffResources(target, diff, layout);
        EXPECT_EQ(PrivatePeak(estimate.profile).memory_bytes,
                  mmap ? storage::FileWriter::GetBufferSize() : 1000);
        EXPECT_EQ(PrivatePeak(estimate.profile).disk_bytes, mmap ? 1000 : 0);
    }
}

TEST_F(SegmentResourceEstimatorTest, CapturedManifestStatsAreNotLoadPaths) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 1000);
    auto* pk = input->mutable_schema()->mutable_fields(0);
    pk->set_name("pk");
    pk->set_is_primary_key(true);
    const auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo info;
    info.set_storageversion(3);
    info.set_manifest_path("manifest");
    auto* group = info.add_estimate_column_groups();
    group->set_fieldid(7);
    group->add_child_fields(100);
    group->add_binlogs()->set_memory_size(12345);
    SegmentLoadInfo target(info, layout);
    EXPECT_EQ(target.GetBinlogPathCount(), 0);
    LoadDiff diff;
    diff.column_groups_to_load.emplace_back(7,
                                            std::vector<FieldId>{FieldId(100)});
    EXPECT_EQ(EstimateLoadDiffResources(target, diff, layout)
                  .profile.added_usage.memory_bytes,
              12345);
    target.CompactRuntimeInfoForManifest();
    EXPECT_TRUE(target.GetProto().estimate_column_groups().empty());
}

TEST_F(SegmentResourceEstimatorTest,
       BM25SkippingOnlyAppliesToStatelessEstimates) {
    cachinglayer::LoadAdmissionController::GetInstance().SetCapacitySlots(1);
    for (const bool function_output : {false, true}) {
        for (const bool prefer_raw : {false, true}) {
            proto::cgo::BatchLoadResourceRequest request;
            request.set_prefer_field_data_when_index_has_raw_data(prefer_raw);
            auto* input = AddFieldSegment(
                request, proto::schema::SparseFloatVector, 4096);
            auto* field = input->mutable_schema()->mutable_fields(0);
            field->set_name("sparse");
            field->set_is_function_output(function_output);
            auto* pk = input->mutable_schema()->add_fields();
            pk->set_fieldid(101);
            pk->set_name("pk");
            pk->set_data_type(proto::schema::Int64);
            pk->set_is_primary_key(true);
            if (function_output) {
                auto* function = input->mutable_schema()->add_functions();
                function->set_type(proto::schema::BM25);
                function->add_output_field_ids(100);
            }
            auto* index = input->add_indexes();
            *index->mutable_field() = *field;
            index->set_index_file_size(128);
            index->set_num_rows(10);
            (*index->mutable_index_params())["index_type"] = "SPARSE_WAND";
            (*index->mutable_index_params())["metric_type"] = "BM25";
            const auto schema = Schema::ParseFrom(input->schema());
            const auto layout = std::make_shared<const SealedFieldLayout>(
                schema, LoadScope::FromLegacySchema(*schema));
            const auto binlog = input->fields(0);
            input->clear_fields();
            const auto index_only =
                EstimateSegmentResources(request)[0].final_memory_bytes;
            *input->add_fields() = binlog;
            const auto expected =
                index_only + ((function_output && !prefer_raw) ? 0 : 4096);
            EXPECT_EQ(EstimateSegmentResources(request)[0].final_memory_bytes,
                      expected);

            if (function_output) {
                auto* function = input->mutable_schema()->mutable_functions(0);
                function->clear_output_field_ids();
                function->add_output_field_names("sparse");
                EXPECT_EQ(
                    EstimateSegmentResources(request)[0].final_memory_bytes,
                    expected);
            }
            // Prepared estimates use the diff even without BM25 function metadata.
            input->mutable_schema()->clear_functions();
            proto::segcore::SegmentLoadInfo info;
            info.set_num_of_rows(10);
            SegmentLoadInfo target(info, layout);
            LoadDiff diff;
            diff.binlogs_to_load.emplace_back(
                std::vector<FieldId>{FieldId(100)}, binlog);
            const auto plan =
                EstimateFixtureDiff(request, target, diff, layout);
            // Explicit diff projections are never skipped a second time.
            const auto offsets =
                11 * (sizeof(std::string_view) + sizeof(uint64_t));
            EXPECT_EQ(plan.profile.added_usage.memory_bytes, 4096);
            EXPECT_EQ(plan.profile.private_overhead.memory_bytes, offsets);
            EXPECT_EQ(plan.profile.shared_overhead.memory_bytes, 4096);
        }
    }
}

TEST_F(SegmentResourceEstimatorTest, DiffInterimEstimateFollowsPlannedBuilds) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::FloatVector, 1000);
    auto* dim = input->mutable_schema()->mutable_fields(0)->add_type_params();
    dim->set_key("dim");
    dim->set_value("4");
    auto* pk = input->mutable_schema()->add_fields();
    pk->set_fieldid(101);
    pk->set_name("pk");
    pk->set_data_type(proto::schema::Int64);
    pk->set_is_primary_key(true);
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo proto;
    SegmentLoadInfo target(proto, layout);
    LoadDiff diff;
    diff.binlogs_to_replace.emplace_back(std::vector<FieldId>{FieldId(100)},
                                         input->fields(0));
    EXPECT_EQ(EstimateFixtureDiff(request, target, diff, layout)
                  .resources.interim_index_bytes,
              0);
    diff.interim_indexes_to_build.push_back({FieldId(100)});
    EXPECT_EQ(EstimateFixtureDiff(request, target, diff, layout)
                  .resources.interim_index_bytes,
              1000);
}

TEST_F(SegmentResourceEstimatorTest, SplitV2BinlogSharesOnlyResidency) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 1000, 10, 2);
    auto* pk = input->mutable_schema()->mutable_fields(0);
    pk->set_name("pk");
    pk->set_is_primary_key(true);
    auto* field = input->mutable_schema()->add_fields();
    field->set_fieldid(101);
    field->set_name("value");
    field->set_data_type(proto::schema::JSON);
    auto* source = input->mutable_fields(0);
    source->set_fieldid(7);
    source->add_child_fields(100);
    source->add_child_fields(101);
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    SegmentLoadInfo target(proto::segcore::SegmentLoadInfo{}, layout);
    LoadDiff diff;
    diff.binlogs_to_load.emplace_back(std::vector<FieldId>{FieldId(100)},
                                      *source);
    diff.binlogs_to_replace.emplace_back(std::vector<FieldId>{FieldId(101)},
                                         *source);
    auto estimate = [&] {
        return EstimateFixtureDiff(request, target, diff, layout).profile;
    };
    const auto profile = estimate();
    EXPECT_EQ(profile.added_usage.memory_bytes, 1000);
    EXPECT_EQ(profile.shared_overhead.memory_bytes, 2000);
    auto expanded = [&] {
        return EstimateFixtureDiff(request, target, diff, layout, 1, 1, 2)
            .profile.added_usage.memory_bytes;
    };
    EXPECT_EQ(expanded(), 2000);
    std::swap(diff.binlogs_to_load.front(), diff.binlogs_to_replace.front());
    EXPECT_EQ(expanded(), 2000);
    diff.binlogs_to_replace.front().second.mutable_binlogs(0)->set_log_path(
        "/must/not/read/other");
    EXPECT_EQ(estimate().added_usage.memory_bytes, 2000);
}

TEST_F(SegmentResourceEstimatorTest, InterimProjectionsShareSourceAllowance) {
    for (const bool fallback : {false, true}) {
        proto::cgo::BatchLoadResourceRequest request;
        auto* input = AddFieldSegment(request, proto::schema::Int64, 128 << 20);
        auto* pk = input->mutable_schema()->mutable_fields(0);
        pk->set_name("pk");
        pk->set_is_primary_key(true);
        auto* source = input->mutable_fields(0);
        source->set_fieldid(fallback ? 70 : 7);
        source->add_child_fields(100);
        LoadDiff diff;
        for (int64_t id = 101; id <= 116; ++id) {
            auto* field = input->mutable_schema()->add_fields();
            field->set_fieldid(id);
            field->set_name(std::to_string(id));
            field->set_data_type(proto::schema::FloatVector);
            auto* dim = field->add_type_params();
            dim->set_key("dim");
            dim->set_value("4");
            source->add_child_fields(id);
            diff.column_groups_to_lazyload.emplace_back(
                7, std::vector<FieldId>{FieldId(id)});
            diff.interim_indexes_to_build.push_back({FieldId(id)});
        }
        const auto schema = Schema::ParseFrom(input->schema());
        const auto layout = std::make_shared<const SealedFieldLayout>(
            schema, LoadScope::FromLegacySchema(*schema));
        SegmentLoadInfo target(proto::segcore::SegmentLoadInfo{}, layout);
        auto estimate = [&] {
            return EstimateFixtureDiff(request, target, diff, layout)
                .resources.interim_index_bytes;
        };
        EXPECT_EQ(estimate(), 128 << 20);
        // Non-interim fields in the same projection must not cause another charge.
        diff.column_groups_to_load.emplace_back(
            7, std::vector<FieldId>{FieldId(100)});
        EXPECT_EQ(estimate(), 128 << 20);
        diff.column_groups_to_replace.emplace_back(
            7, std::vector<FieldId>{FieldId(101)});
        EXPECT_EQ(estimate(), 256 << 20);
    }
}

TEST_F(SegmentResourceEstimatorTest, InterimFallbackExcludesUnrelatedSources) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::FloatVector, 1024);
    auto* vector = input->mutable_schema()->mutable_fields(0);
    vector->set_name("vector");
    auto* dim = vector->add_type_params();
    dim->set_key("dim");
    dim->set_value("4");
    auto* pk = input->mutable_schema()->add_fields();
    pk->set_fieldid(101);
    pk->set_name("pk");
    pk->set_data_type(proto::schema::Int64);
    pk->set_is_primary_key(true);
    auto* scalar_source = input->add_fields();
    scalar_source->set_fieldid(101);
    scalar_source->add_binlogs()->set_memory_size(4096);
    const auto schema = Schema::ParseFrom(input->schema());
    const auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    SegmentLoadInfo target(proto::segcore::SegmentLoadInfo{}, layout);
    LoadDiff diff;
    diff.column_groups_to_load.emplace_back(
        7, std::vector<FieldId>{FieldId(100), FieldId(101)});
    diff.interim_indexes_to_build.push_back({FieldId(100)});
    EXPECT_EQ(EstimateFixtureDiff(request, target, diff, layout)
                  .resources.interim_index_bytes,
              1024);
    // Without descriptor metadata retain the synthesized vector-size allowance.
    input->clear_fields();
    diff.column_groups_to_load.front().field_ids = {FieldId(100)};
    auto info = proto::segcore::SegmentLoadInfo{};
    info.set_num_of_rows(10);
    SegmentLoadInfo synthetic(info, layout);
    EXPECT_EQ(EstimateFixtureDiff(request, synthetic, diff, layout)
                  .resources.interim_index_bytes,
              160);
}

TEST_F(SegmentResourceEstimatorTest, DiffPreservesIndexEncryptionState) {
    cachinglayer::LoadAdmissionController::SetLoadTransientBudgetBytes(0);
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 1000);
    auto* pk = input->mutable_schema()->add_fields();
    pk->set_fieldid(101);
    pk->set_name("pk");
    pk->set_data_type(proto::schema::Int64);
    pk->set_is_primary_key(true);
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo proto;
    SegmentLoadInfo target(proto, layout);
    LoadDiff diff;
    LoadIndexInfo index{};
    index.schema = input->schema().fields(0);
    index.index_size = 64 * 1024 * 1024;
    index.num_rows = 10;
    index.index_params = {{"index_type", "INVERTED"},
                          {"scalar_index_engine_version", "3"}};
    uint64_t plain_peak = 0;
    for (const bool encrypted : {false, true}) {
        index.encrypted = encrypted;
        diff.indexes_to_load[FieldId(100)] = {index};
        const auto estimate =
            EstimateFixtureDiff(request, target, diff, layout);
        auto* supplied = input->add_indexes();
        *supplied->mutable_field() = index.schema;
        supplied->set_index_file_size(index.index_size);
        supplied->set_num_rows(index.num_rows);
        for (const auto& [key, value] : index.index_params) {
            (*supplied->mutable_index_params())[key] = value;
        }
        supplied->set_encryption_state(
            encrypted ? proto::index::INDEX_ENCRYPTION_ENCRYPTED
                      : proto::index::INDEX_ENCRYPTION_PLAIN);
        input->clear_fields();
        EXPECT_EQ(estimate.resources.final_memory_bytes,
                  EstimateSegmentResources(request)[0].final_memory_bytes);
        input->clear_indexes();
        if (encrypted) {
            EXPECT_GT(PrivatePeak(estimate.profile).memory_bytes, plain_peak);
        } else {
            plain_peak = PrivatePeak(estimate.profile).memory_bytes;
        }
    }
}

TEST_F(SegmentResourceEstimatorTest, DiffLoadsOnlyChangedBinlogProjection) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 1000, 10, 2);
    input->mutable_schema()->mutable_fields(0)->set_name("pk");
    input->mutable_schema()->mutable_fields(0)->set_is_primary_key(true);
    auto* field = input->mutable_schema()->add_fields();
    field->set_fieldid(101);
    field->set_name("unchanged");
    field->set_data_type(proto::schema::Int64);
    auto* unchanged = input->add_fields();
    unchanged->set_fieldid(101);
    unchanged->add_binlogs()->set_memory_size(9000);
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo proto;
    SegmentLoadInfo target(proto, layout);
    LoadDiff diff;
    diff.binlogs_to_replace.emplace_back(std::vector<FieldId>{FieldId(100)},
                                         input->fields(0));
    const auto profile = EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_EQ(PrivatePeak(profile.profile).memory_bytes, 1000);
    EXPECT_EQ(PrivatePeak(profile.profile).disk_bytes, 0);
    EXPECT_EQ(profile.profile.shared_overhead.memory_bytes, 1000);
}

TEST_F(SegmentResourceEstimatorTest, SinglePlanCapsScratchButNotNewResources) {
    const uint64_t budget = FieldDataLoadBatchTargetBytes();
    cachinglayer::LoadAdmissionController::SetLoadTransientBudgetBytes(budget);
    cachinglayer::LoadAdmissionController::GetInstance().SetCapacitySlots(1);
    for (const bool mmap : {false, true}) {
        for (const int files : {1, 16}) {
            proto::cgo::BatchLoadResourceRequest request;
            auto* input = AddFieldSegment(
                request, proto::schema::Int64, budget / 4, 1, 2);
            auto* field = input->mutable_schema()->mutable_fields(0);
            field->set_name("pk");
            field->set_is_primary_key(true);
            auto* group = input->mutable_fields(0);
            const auto file = group->binlogs(0);
            for (int i = 1; i < files; ++i) {
                *group->add_binlogs() = file;
            }
            auto schema = Schema::ParseFrom(input->schema());
            auto layout = std::make_shared<const SealedFieldLayout>(
                schema, LoadScope::FromLegacySchema(*schema));
            proto::segcore::SegmentLoadInfo info;
            SegmentLoadInfo target(info, layout);
            LoadDiff diff;
            diff.binlogs_to_load.emplace_back(
                std::vector<FieldId>{FieldId(100)}, *group);
            request.set_mmap_scalar_field(mmap);
            const auto profile =
                EstimateFixtureDiff(request, target, diff, layout);
            const auto resident = files * budget / 4;
            EXPECT_EQ(profile.profile.added_usage.memory_bytes,
                      mmap ? 0 : resident);
            EXPECT_EQ(profile.profile.added_usage.disk_bytes,
                      mmap ? resident : 0);
            EXPECT_EQ(profile.profile.private_overhead.memory_bytes,
                      mmap ? storage::FileWriter::GetBufferSize() : 0);
            EXPECT_EQ(profile.profile.private_overhead.disk_bytes, 0);
            EXPECT_EQ(profile.profile.shared_overhead.memory_bytes, resident);
            EXPECT_EQ(profile.profile.shared_overhead.disk_bytes, 0);
        }
    }
}

TEST_F(SegmentResourceEstimatorTest, DiffBudgetsUnresolvedLazyProjections) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 0);
    auto* pk = input->mutable_schema()->mutable_fields(0);
    pk->set_name("pk");
    pk->set_is_primary_key(true);
    auto* geometry = input->mutable_schema()->add_fields();
    geometry->set_fieldid(101);
    geometry->set_name("geometry");
    geometry->set_data_type(proto::schema::Geometry);
    auto* group = input->mutable_fields(0);
    group->set_fieldid(0);
    group->add_child_fields(101);
    constexpr int64_t bytes = 4096;
    group->mutable_binlogs(0)->set_memory_size(bytes);
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo proto;
    SegmentLoadInfo target(proto, layout);

    for (const bool replace : {false, true}) {
        SCOPED_TRACE(replace);
        LoadDiff diff;
        auto& groups = replace ? diff.column_groups_to_lazyreplace
                               : diff.column_groups_to_lazyload;
        groups.emplace_back(0, std::vector<FieldId>{FieldId(101)});
        for (const bool mmap : {false, true}) {
            SCOPED_TRACE(mmap);
            request.set_mmap_scalar_field(mmap);
            const auto estimate =
                EstimateFixtureDiff(request, target, diff, layout);
            const auto& added = estimate.profile.added_usage;
            EXPECT_GE(mmap ? added.disk_bytes : added.memory_bytes, bytes);
        }
    }
}

TEST_F(SegmentResourceEstimatorTest,
       PreparedDeferredProjectionOnlyChargesMetadata) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 1 << 20);
    auto* pk = input->mutable_schema()->mutable_fields(0);
    pk->set_name("pk");
    pk->set_is_primary_key(true);
    auto* field = input->mutable_schema()->add_fields();
    field->set_fieldid(101);
    field->set_name("value");
    field->set_data_type(proto::schema::Int64);
    input->mutable_fields(0)->set_fieldid(0);
    input->mutable_fields(0)->add_child_fields(101);
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo proto;
    SegmentLoadInfo target(proto, layout);
    for (const bool replace : {false, true}) {
        for (const bool eager : {false, true}) {
            for (const bool mmap : {false, true}) {
                request.set_mmap_scalar_field(mmap);
                LoadDiff diff;
                auto& groups = replace
                                   ? (eager ? diff.column_groups_to_replace
                                            : diff.column_groups_to_lazyreplace)
                                   : (eager ? diff.column_groups_to_load
                                            : diff.column_groups_to_lazyload);
                groups.emplace_back(0, std::vector<FieldId>{FieldId(101)});
                const auto full =
                    EstimateFixtureDiff(request, target, diff, layout);
                groups.front().policy.lazy_materialization = true;
                const auto materialized =
                    EstimateFixtureDiff(request, target, diff, layout);
                groups.front().defer_payload = true;
                const auto lazy =
                    EstimateFixtureDiff(request, target, diff, layout);
                const auto metadata = PrivatePeak(lazy.profile);
                EXPECT_EQ(lazy.profile.shared_overhead.memory_bytes, 0);
                EXPECT_GT(metadata.memory_bytes, 0);
                EXPECT_EQ(materialized.non_evictable.memory_bytes,
                          metadata.memory_bytes);
                EXPECT_EQ(materialized.profile.added_usage.memory_bytes,
                          full.profile.added_usage.memory_bytes +
                              metadata.memory_bytes);
                EXPECT_EQ(lazy.non_evictable.memory_bytes,
                          metadata.memory_bytes);
                EXPECT_LT(metadata.memory_bytes, 1 << 20);
                EXPECT_EQ(metadata.disk_bytes, 0);
                EXPECT_GT(full.profile.shared_overhead.memory_bytes, 0);
            }
        }
    }
}

TEST_F(SegmentResourceEstimatorTest,
       NumericGroupMatchRequiresAllProjectionFields) {
    for (const bool field_keyed : {false, true}) {
        proto::cgo::BatchLoadResourceRequest request;
        auto* input = AddFieldSegment(request, proto::schema::Int64, 4096);
        auto* pk = input->mutable_schema()->mutable_fields(0);
        pk->set_name("pk");
        pk->set_is_primary_key(true);
        auto* field = input->mutable_schema()->add_fields();
        field->set_fieldid(101);
        field->set_name("other");
        field->set_data_type(proto::schema::Int64);
        auto* selected = input->mutable_fields(0);
        if (!field_keyed) {
            selected->set_fieldid(7);
            selected->add_child_fields(100);
        }
        auto* collision = input->add_fields();
        collision->set_fieldid(0);
        collision->add_binlogs()->set_memory_size(8);
        if (!field_keyed) {
            collision->add_child_fields(101);
        }
        const auto schema = Schema::ParseFrom(input->schema());
        const auto layout = std::make_shared<const SealedFieldLayout>(
            schema, LoadScope::FromLegacySchema(*schema));
        proto::segcore::SegmentLoadInfo info;
        SegmentLoadInfo target(info, layout);
        LoadDiff diff;
        diff.column_groups_to_load.emplace_back(
            0, std::vector<FieldId>{FieldId(100)});
        auto result = EstimateFixtureDiff(request, target, diff, layout);
        EXPECT_EQ(PrivatePeak(result.profile).memory_bytes, 4096);
        EXPECT_EQ(result.profile.shared_overhead.memory_bytes, 4096);
        if (!field_keyed) {
            // A partial match must not bypass the membership fallback either.
            diff.column_groups_to_load[0].field_ids.push_back(FieldId(101));
            result = EstimateFixtureDiff(request, target, diff, layout);
            EXPECT_EQ(PrivatePeak(result.profile).memory_bytes, 4104);
        }
    }
}

TEST_F(SegmentResourceEstimatorTest, NegativeIndexSizeRejectedAtCBoundary) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 0);
    auto* index = input->add_indexes();
    *index->mutable_field() = input->schema().fields(0);
    index->add_index_files("/must/not/read/index");
    index->set_index_file_size(-1);
    index->set_num_rows(10);
    (*index->mutable_index_params())["index_type"] = "INVERTED";
    (*index->mutable_index_params())["scalar_index_engine_version"] = "3";
    const auto serialized = request.SerializeAsString();
    auto* output = CreateProtoLayout();
    const auto status = EstimateSegmentResourcesFromSerializedInfo(
        reinterpret_cast<const uint8_t*>(serialized.data()),
        serialized.size(),
        1,
        output);
    EXPECT_NE(status.error_code, 0);
    if (status.error_msg != nullptr) {
        EXPECT_NE(std::string(status.error_msg)
                      .find("negative field resource metadata"),
                  std::string::npos);
        free(const_cast<char*>(status.error_msg));
    }
    ReleaseProtoLayout(output);
}

TEST_F(SegmentResourceEstimatorTest, GroupLookupKeepsFirstDescriptor) {
    cachinglayer::LoadAdmissionController::GetInstance().SetCapacitySlots(1);
    const auto writer = storage::FileWriter::GetBufferSize();
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 4096);
    auto* pk = input->mutable_schema()->mutable_fields(0);
    pk->set_name("pk");
    pk->set_is_primary_key(true);
    input->mutable_fields(0)->set_fieldid(7);
    input->mutable_fields(0)->add_child_fields(100);
    const auto schema = Schema::ParseFrom(input->schema());
    const auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo proto;
    SegmentLoadInfo target(proto, layout);
    LoadDiff diff;
    diff.column_groups_to_load.emplace_back(7,
                                            std::vector<FieldId>{FieldId(100)});
    auto* duplicate = input->add_fields();
    duplicate->set_fieldid(7);
    duplicate->add_child_fields(100);
    duplicate->add_binlogs()->set_memory_size(8192);
    for (const bool mmap : {false, true}) {
        request.set_mmap_scalar_field(mmap);
        auto result = EstimateFixtureDiff(request, target, diff, layout);
        EXPECT_EQ(PrivatePeak(result.profile).memory_bytes,
                  mmap ? writer : 4096);
        EXPECT_EQ(PrivatePeak(result.profile).disk_bytes, mmap ? 4096 : 0);
        // A different projection must resolve its own descriptor.
        duplicate->set_fieldid(8);
        diff.column_groups_to_lazyreplace.emplace_back(
            8, std::vector<FieldId>{FieldId(100)});
        result = EstimateFixtureDiff(request, target, diff, layout);
        EXPECT_EQ(PrivatePeak(result.profile).memory_bytes,
                  mmap ? writer : 12288);
        EXPECT_EQ(PrivatePeak(result.profile).disk_bytes, mmap ? 12288 : 0);
        diff.column_groups_to_lazyreplace.clear();
        duplicate->set_fieldid(7);
    }
}

TEST_F(SegmentResourceEstimatorTest,
       WideGroupMembershipSupportsRepeatedProjections) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 4096);
    auto* pk = input->mutable_schema()->mutable_fields(0);
    pk->set_name("pk");
    pk->set_is_primary_key(true);
    auto* group = input->mutable_fields(0);
    group->set_fieldid(7);
    group->clear_binlogs();
    for (int i = 0; i < 1024; ++i) {
        auto* log = group->add_binlogs();
        log->set_entries_num(1);
        if (i % 2 == 0) {
            log->set_memory_size(4);
        } else {
            log->set_log_size(4);
        }
    }
    std::vector<FieldId> ids;
    ids.reserve(256);
    for (int64_t id = 100; id < 356; ++id) {
        if (id != 100) {
            auto* field = input->mutable_schema()->add_fields();
            field->set_fieldid(id);
            field->set_name(std::to_string(id));
            field->set_data_type(proto::schema::Int64);
        }
        group->add_child_fields(id);
        ids.emplace_back(id);
    }
    const auto schema = Schema::ParseFrom(input->schema());
    const auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo info;
    SegmentLoadInfo target(info, layout);
    LoadDiff diff;
    diff.column_groups_to_load.emplace_back(7, ids);
    std::reverse(ids.begin(), ids.end());
    diff.column_groups_to_replace.emplace_back(7, ids);
    auto estimate = EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_EQ(PrivatePeak(estimate.profile).memory_bytes, 8192);
    EXPECT_EQ(estimate.profile.shared_overhead.memory_bytes, 8192);
    diff.column_groups_to_load.clear();
    diff.column_groups_to_replace.clear();
    for (const auto id : ids) {
        diff.column_groups_to_lazyload.emplace_back(7,
                                                    std::vector<FieldId>{id});
    }
    estimate = EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_EQ(PrivatePeak(estimate.profile).memory_bytes, 4096);
    EXPECT_EQ(estimate.profile.shared_overhead.memory_bytes, 256 * 4096);
    group->mutable_binlogs(1)->set_memory_size(-1);
    EXPECT_ANY_THROW(EstimateFixtureDiff(request, target, diff, layout));
}

TEST_F(SegmentResourceEstimatorTest,
       DisjointProjectionsShareResidencyNotScratch) {
    cachinglayer::LoadAdmissionController::GetInstance().SetCapacitySlots(1);
    const auto writer = storage::FileWriter::GetBufferSize();
    for (const bool fallback : {false, true}) {
        for (const int mmap_mode : {0, 1, 2}) {
            const bool all_mmap = mmap_mode == 1;
            const bool mixed_mmap = mmap_mode == 2;
            const auto writer_bytes = mmap_mode == 0 ? 0 : writer;
            proto::cgo::BatchLoadResourceRequest request;
            request.set_mmap_scalar_field(all_mmap);
            auto* input = AddFieldSegment(request, proto::schema::Int64, 4096);
            auto* pk = input->mutable_schema()->mutable_fields(0);
            pk->set_name("pk");
            pk->set_is_primary_key(true);
            auto* group = input->mutable_fields(0);
            group->set_fieldid(fallback ? 70 : 7);
            group->add_child_fields(100);
            for (int64_t id : {101, 102}) {
                auto* field = input->mutable_schema()->add_fields();
                field->set_fieldid(id);
                field->set_name(std::to_string(id));
                field->set_data_type(proto::schema::Int64);
                if (mixed_mmap && id == 102) {
                    auto* mmap = field->add_type_params();
                    mmap->set_key("mmap.enabled");
                    mmap->set_value("true");
                }
                group->add_child_fields(id);
            }
            const auto schema = Schema::ParseFrom(input->schema());
            const auto layout = std::make_shared<const SealedFieldLayout>(
                schema, LoadScope::FromLegacySchema(*schema));
            proto::segcore::SegmentLoadInfo info;
            SegmentLoadInfo target(info, layout);
            LoadDiff diff;
            diff.column_groups_to_load.emplace_back(
                7, std::vector<FieldId>{FieldId(100)});
            diff.column_groups_to_lazyload.emplace_back(
                7, std::vector<FieldId>{FieldId(101)});
            diff.column_groups_to_lazyreplace.emplace_back(
                7, std::vector<FieldId>{FieldId(102)});
            auto estimate = EstimateFixtureDiff(request, target, diff, layout);
            EXPECT_EQ(PrivatePeak(estimate.profile).memory_bytes,
                      writer_bytes + (all_mmap ? 0 : 4096));
            EXPECT_EQ(PrivatePeak(estimate.profile).disk_bytes,
                      mmap_mode != 0 ? 4096 : 0);
            EXPECT_EQ(estimate.profile.shared_overhead.memory_bytes, 3 * 4096);
            // A repeated field can require a second allocation, even in one descriptor.
            diff.column_groups_to_replace.emplace_back(
                7, std::vector<FieldId>{FieldId(101)});
            estimate = EstimateFixtureDiff(request, target, diff, layout);
            EXPECT_EQ(PrivatePeak(estimate.profile).memory_bytes,
                      writer_bytes + (all_mmap ? 0 : 8192));
            EXPECT_EQ(PrivatePeak(estimate.profile).disk_bytes,
                      all_mmap ? 8192 : (mixed_mmap ? 4096 : 0));
            EXPECT_EQ(estimate.profile.shared_overhead.memory_bytes, 4 * 4096);
        }
    }
}

TEST_F(SegmentResourceEstimatorTest,
       FallbackProjectionsShareOnlyCommonDescriptors) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 4096);
    auto* pk = input->mutable_schema()->mutable_fields(0);
    pk->set_name("pk");
    pk->set_is_primary_key(true);
    input->mutable_fields(0)->add_child_fields(100);
    input->mutable_fields(0)->add_child_fields(101);
    for (int64_t id : {101, 102}) {
        auto* field = input->mutable_schema()->add_fields();
        field->set_fieldid(id);
        field->set_name(std::to_string(id));
        field->set_data_type(proto::schema::Int64);
    }
    auto* second = input->add_fields();
    second->set_fieldid(102);
    second->add_binlogs()->set_memory_size(2048);
    const auto schema = Schema::ParseFrom(input->schema());
    const auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo info;
    SegmentLoadInfo target(info, layout);
    LoadDiff diff;
    diff.column_groups_to_load.emplace_back(
        7, std::vector<FieldId>{FieldId(100), FieldId(102)});
    diff.column_groups_to_lazyload.emplace_back(
        8, std::vector<FieldId>{FieldId(101)});
    const auto estimate = EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_EQ(PrivatePeak(estimate.profile).memory_bytes, 4096 + 2048);
    EXPECT_EQ(estimate.profile.shared_overhead.memory_bytes, 2 * 4096 + 2048);
}

TEST_F(SegmentResourceEstimatorTest, ManifestProjectionSizesAndRows) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 0);
    auto* pk = input->mutable_schema()->mutable_fields(0);
    pk->set_name("pk");
    pk->set_is_primary_key(true);
    input->clear_fields();
    for (int id : {101, 102}) {
        auto* field = input->mutable_schema()->add_fields();
        field->set_fieldid(id);
        field->set_name(std::to_string(id));
        field->set_data_type(
            static_cast<proto::schema::DataType>(DataType::TEXT));
    }
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo proto;
    proto.set_num_of_rows(1000);
    SegmentLoadInfo target(proto, layout);
    LoadDiff diff;
    diff.column_groups_to_load.emplace_back(
        7, std::vector<FieldId>{FieldId(101), FieldId(102)});
    const auto baseline =
        EstimateFixtureDiff(request, target, diff, layout).profile;
    EXPECT_EQ(baseline.added_usage.memory_bytes, 48000);
    EXPECT_EQ(baseline.shared_overhead.memory_bytes, 48000);
    LoadDiff vortex;
    vortex.column_groups_to_load.emplace_back(
        0, diff.column_groups_to_load.front().field_ids);
    vortex.column_group_formats = {VortexColumnGroupLocalFormat::Vortex};
    request.set_mmap_scalar_field(true);
    const auto physical =
        EstimateFixtureDiff(request, target, vortex, layout).profile;
    EXPECT_EQ(physical.added_usage.disk_bytes, 48000);
    EXPECT_GT(physical.added_usage.memory_bytes, 0);
    EXPECT_EQ(physical.shared_overhead.memory_bytes, 0);
    EXPECT_EQ(physical.private_overhead.memory_bytes, 0);
    auto groups = std::make_shared<milvus_storage::api::ColumnGroups>();
    auto vortex_group = std::make_shared<milvus_storage::api::ColumnGroup>();
    auto& file = vortex_group->files.emplace_back();
    file.path = "sized.vortex";
    file.start_index = 0;
    file.end_index = 1000;
    file.Set<uint64_t>(milvus_storage::api::kPropertyFileSize, 12345);
    file.Set<uint64_t>(milvus_storage::api::kPropertyFooterSize, 256);
    groups->push_back(vortex_group);
    SegmentLoadInfo cached(proto, layout);
    cached.SetCachedManifestMetadata({groups, {}});
    vortex.field_mmap_defaults = {true, false};
    const auto mapped =
        EstimateLoadDiffResources(cached, vortex, layout).profile;
    EXPECT_EQ(mapped.added_usage.disk_bytes, 12345);
    EXPECT_GE(mapped.added_usage.memory_bytes,
              physical.added_usage.memory_bytes + 256);
    EXPECT_EQ(mapped.shared_overhead.memory_bytes, 0);
    EXPECT_GT(mapped.private_overhead.memory_bytes, 0);
    file.end_index = 500;
    file.Set<uint64_t>(milvus_storage::api::kPropertyFileSize, 40000);
    auto& unsized = vortex_group->files.emplace_back();
    unsized.path = "unsized.vortex";
    unsized.start_index = 500;
    unsized.end_index = 1000;
    EXPECT_EQ(EstimateLoadDiffResources(cached, vortex, layout)
                  .profile.added_usage.disk_bytes,
              40000 + 24000);
    request.set_mmap_scalar_field(false);
    EXPECT_GT(baseline.private_overhead.memory_bytes, 0);
    LoadDiff build;
    build.text_indexes_to_create.emplace(FieldId(101),
                                         TextIndexBuildInfo{true, {}});
    const auto retained =
        EstimateFixtureDiff(request, target, build, layout).profile;
    EXPECT_EQ(retained.added_usage.disk_bytes, 1000 * (24 + 4));
    EXPECT_EQ(
        retained.private_overhead.memory_bytes,
        tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES + 1000 * 24 + 1001 * 4);
    auto* unrelated = input->add_fields();
    unrelated->set_fieldid(100);
    unrelated->add_binlogs()->set_memory_size(8000);
    EXPECT_EQ(EstimateFixtureDiff(request, target, diff, layout)
                  .profile.added_usage.memory_bytes,
              baseline.added_usage.memory_bytes);
    input->clear_fields();
    for (int id : {101, 102}) {
        auto* group = input->add_fields();
        group->set_fieldid(id);
        auto* log = group->add_binlogs();
        log->set_entries_num(1000);
        if (id == 101)
            log->set_memory_size(24000);
    }
    const auto mixed =
        EstimateFixtureDiff(request, target, diff, layout).profile;
    EXPECT_EQ(mixed.added_usage.memory_bytes,
              baseline.added_usage.memory_bytes);
    EXPECT_EQ(mixed.private_overhead.memory_bytes,
              baseline.private_overhead.memory_bytes);
    input->mutable_fields()->RemoveLast();
    input->mutable_fields(0)->mutable_binlogs(0)->set_memory_size(100000);
    EXPECT_EQ(EstimateFixtureDiff(request, target, diff, layout)
                  .profile.added_usage.memory_bytes,
              124000);
    input->clear_fields();
    auto* group = input->add_fields();
    group->set_fieldid(7);
    group->add_child_fields(101);
    group->add_child_fields(102);
    group->add_binlogs()->set_entries_num(1000);
    diff.column_groups_to_load.front().field_ids.pop_back();
    diff.column_groups_to_replace.emplace_back(
        7, std::vector<FieldId>{FieldId(102)});
    const auto split =
        EstimateFixtureDiff(request, target, diff, layout).profile;
    EXPECT_EQ(split.added_usage.memory_bytes,
              baseline.added_usage.memory_bytes);
    EXPECT_GT(split.shared_overhead.memory_bytes, 0);
}

TEST_F(SegmentResourceEstimatorTest, MissingGroupsShareWholeInputFallback) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 4096);
    input->mutable_schema()->mutable_fields(0)->set_name("pk");
    input->mutable_schema()->mutable_fields(0)->set_is_primary_key(true);
    for (int64_t id : {101, 102}) {
        auto* field = input->mutable_schema()->add_fields();
        field->set_fieldid(id);
        field->set_name(std::to_string(id));
        field->set_data_type(proto::schema::Int64);
    }
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo proto;
    SegmentLoadInfo target(proto, layout);
    LoadDiff diff;
    diff.column_groups_to_load.emplace_back(0,
                                            std::vector<FieldId>{FieldId(101)});
    const auto one = EstimateFixtureDiff(request, target, diff, layout);
    diff.column_groups_to_lazyreplace.emplace_back(
        1, std::vector<FieldId>{FieldId(102)});
    const auto two = EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_EQ(PrivatePeak(two.profile).memory_bytes,
              PrivatePeak(one.profile).memory_bytes);
    EXPECT_EQ(PrivatePeak(two.profile).disk_bytes,
              PrivatePeak(one.profile).disk_bytes);

    // Field-keyed metadata should select only the matching field's logs.
    input->mutable_fields(0)->set_fieldid(101);
    auto* second = input->add_fields();
    second->set_fieldid(102);
    second->add_binlogs()->set_memory_size(8192);
    diff.column_groups_to_lazyreplace.clear();
    const auto matched = EstimateFixtureDiff(request, target, diff, layout);
    EXPECT_EQ(PrivatePeak(matched.profile).memory_bytes,
              PrivatePeak(one.profile).memory_bytes);

    input->mutable_fields()->RemoveLast();
    input->mutable_fields(0)->set_fieldid(100);
    for (int i : {1, 2}) {
        auto* option =
            input->mutable_schema()->mutable_fields(i)->add_type_params();
        option->set_key("mmap.enabled");
        option->set_value(i == 1 ? "true" : "false");
    }
    schema = Schema::ParseFrom(input->schema());
    layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    SegmentLoadInfo mixed_target(proto, layout);
    diff.column_groups_to_lazyreplace.emplace_back(
        1, std::vector<FieldId>{FieldId(102)});
    const auto mixed = EstimateFixtureDiff(request, mixed_target, diff, layout);
    EXPECT_EQ(PrivatePeak(mixed.profile).disk_bytes, 4096);
    EXPECT_GE(PrivatePeak(mixed.profile).memory_bytes, 4096);
    EXPECT_EQ(mixed.resources.mmap_field_count, 1);
    input->mutable_schema()
        ->mutable_fields(2)
        ->mutable_type_params(0)
        ->set_value("true");
    schema = Schema::ParseFrom(input->schema());
    layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    SegmentLoadInfo mmap_target(proto, layout);
    const auto mapped = EstimateFixtureDiff(request, mmap_target, diff, layout);
    EXPECT_EQ(PrivatePeak(mapped.profile).disk_bytes, 4096);
    EXPECT_EQ(mapped.resources.mmap_field_count, 2);
}

TEST_F(SegmentResourceEstimatorTest,
       MembershipFallbackDeduplicatesDescriptors) {
    cachinglayer::LoadAdmissionController::GetInstance().SetCapacitySlots(1);
    const auto writer = storage::FileWriter::GetBufferSize();
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 1000000);
    input->mutable_schema()->mutable_fields(0)->set_name("pk");
    input->mutable_schema()->mutable_fields(0)->set_is_primary_key(true);
    for (int64_t id : {101, 102, 103}) {
        auto* field = input->mutable_schema()->add_fields();
        field->set_fieldid(id);
        field->set_name(std::to_string(id));
        field->set_data_type(proto::schema::Int64);
    }
    auto* group = input->add_fields();
    group->set_fieldid(5000);
    for (int64_t id : {101, 102, 101}) {
        group->add_child_fields(id);
    }
    group->add_binlogs()->set_memory_size(4096);
    group = input->add_fields();
    group->set_fieldid(5001);
    group->add_child_fields(102);
    group->add_child_fields(103);
    group->add_binlogs()->set_memory_size(2048);
    const auto schema = Schema::ParseFrom(input->schema());
    const auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo info;
    SegmentLoadInfo target(info, layout);
    LoadDiff diff;
    diff.column_groups_to_load.emplace_back(
        0, std::vector<FieldId>{FieldId(103), FieldId(101), FieldId(102)});
    // Reuse the same membership index for a second projection.
    diff.column_groups_to_replace.emplace_back(
        1, std::vector<FieldId>{FieldId(103)});
    for (const bool mmap : {false, true}) {
        request.set_mmap_scalar_field(mmap);
        const auto estimate =
            EstimateFixtureDiff(request, target, diff, layout);
        EXPECT_EQ(PrivatePeak(estimate.profile).memory_bytes,
                  mmap ? writer : 8192);
        EXPECT_EQ(PrivatePeak(estimate.profile).disk_bytes, mmap ? 8192 : 0);
    }
}

TEST_F(SegmentResourceEstimatorTest, BulkDefaultsIgnoreSuppliedFieldSizes) {
    constexpr int count = 512;
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 0);
    input->clear_fields();
    input->mutable_schema()->mutable_fields(0)->set_name("pk");
    input->mutable_schema()->mutable_fields(0)->set_is_primary_key(true);
    LoadDiff diff;
    for (int64_t id = 101; id < 101 + count; ++id) {
        auto* field = input->mutable_schema()->add_fields();
        field->set_fieldid(id);
        field->set_name(std::to_string(id));
        field->set_data_type(proto::schema::Int64);
        field->set_nullable(true);
        diff.fields_to_fill_default.push_back(FieldId(id));
        if (id % 2 == 1) {
            auto* group = input->add_fields();
            group->set_fieldid(id);
            group->add_binlogs()->set_memory_size(999999);
        }
    }
    auto* duplicate = input->add_fields();
    duplicate->set_fieldid(101);
    duplicate->add_binlogs()->set_memory_size(17);
    const auto schema = Schema::ParseFrom(input->schema());
    const auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo info;
    info.set_num_of_rows(10);
    SegmentLoadInfo target(info, layout);
    for (const int version : {1, 2, 3}) {
        input->set_storage_version(version);
        for (const bool mmap : {false, true}) {
            request.set_mmap_scalar_field(mmap);
            const auto estimate =
                EstimateFixtureDiff(request, target, diff, layout);
            constexpr uint64_t cell =
                10 * sizeof(int64_t) + 2;  // validity bitmap
            const auto scratch =
                cell + (mmap ? storage::FileWriter::GetBufferSize() : 0);
            EXPECT_EQ(estimate.profile.added_usage.memory_bytes,
                      mmap ? 0 : count * cell);
            EXPECT_EQ(estimate.profile.added_usage.disk_bytes,
                      mmap ? count * cell : 0);
            EXPECT_EQ(estimate.profile.private_overhead.memory_bytes, scratch);
            EXPECT_EQ(estimate.non_evictable.memory_bytes,
                      scratch + (mmap ? 0 : count * cell));
            EXPECT_EQ(estimate.non_evictable.disk_bytes,
                      mmap ? count * cell : 0);
            EXPECT_EQ(estimate.profile.shared_overhead.memory_bytes, 0);
        }
    }
}

TEST_F(SegmentResourceEstimatorTest,
       UnknownV2InspectionDoesNotLeakAcrossGroups) {
    proto::cgo::BatchLoadResourceRequest request;
    request.set_mmap_vector_field(true);
    auto* input = AddFieldSegment(request, proto::schema::VarChar, 1000, 10, 2);
    auto* vector = input->mutable_schema()->add_fields();
    vector->set_fieldid(101);
    vector->set_data_type(proto::schema::FloatVector);
    input->mutable_fields(0)->set_fieldid(0);
    proto::segcore::FieldBinlog group = input->fields(0);
    group.set_fieldid(100);
    *input->add_fields() = group;
    group.set_fieldid(1);
    group.mutable_binlogs(0)->set_entries_num(20);
    group.mutable_binlogs(0)->set_memory_size(2000);
    *input->add_fields() = group;
    const auto original = EstimateSegmentResources(request);
    input->mutable_fields()->SwapElements(0, 1);
    EXPECT_EQ(original, EstimateSegmentResources(request));
}

TEST_F(SegmentResourceEstimatorTest, AllNullDenseDefaultHasNoVectorPayload) {
    constexpr int64_t rows = 1000000;
    proto::cgo::BatchLoadResourceRequest request;
    auto* input = AddFieldSegment(request, proto::schema::Int64, 0, rows);
    input->mutable_schema()->mutable_fields(0)->set_is_primary_key(true);
    auto* field = input->mutable_schema()->add_fields();
    field->set_fieldid(101);
    field->set_name("vec");
    field->set_data_type(proto::schema::FloatVector);
    field->set_nullable(true);
    auto* dim = field->add_type_params();
    dim->set_key("dim");
    dim->set_value("768");
    auto schema = Schema::ParseFrom(input->schema());
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo info;
    info.set_num_of_rows(rows);
    SegmentLoadInfo target(info, layout);
    LoadDiff diff;
    diff.fields_to_fill_default.push_back(FieldId(101));
    for (bool mmap : {false, true}) {
        request.set_mmap_vector_field(mmap);
        const auto estimate =
            EstimateFixtureDiff(request, target, diff, layout);
        constexpr auto bitmap = (rows + 7) / 8;
        const auto scratch = bitmap + (rows + 1) * sizeof(int32_t) +
                             (mmap ? storage::FileWriter::GetBufferSize() : 0);
        EXPECT_EQ(estimate.profile.added_usage.memory_bytes, mmap ? 0 : bitmap);
        EXPECT_EQ(estimate.profile.added_usage.disk_bytes, mmap ? bitmap : 0);
        EXPECT_EQ(estimate.non_evictable.memory_bytes,
                  scratch + (mmap ? 0 : bitmap));
        EXPECT_EQ(estimate.non_evictable.disk_bytes, mmap ? bitmap : 0);
        EXPECT_EQ(estimate.profile.private_overhead.memory_bytes, scratch);
    }
}

TEST_F(SegmentResourceEstimatorTest, NullVectorArrayDefaultsMatchChunkStorage) {
    for (const bool mmap : {false, true}) {
        for (const bool element_nullable : {false, true}) {
            for (const int64_t rows : {1, 9, 1000000}) {
                proto::cgo::BatchLoadResourceRequest request;
                request.set_mmap_vector_field(mmap);
                auto* input =
                    AddFieldSegment(request, proto::schema::Int64, 0, rows);
                input->clear_fields();
                auto* pk = input->mutable_schema()->mutable_fields(0);
                pk->set_name("pk");
                pk->set_is_primary_key(true);
                auto* field = input->mutable_schema()->add_fields();
                field->set_fieldid(101);
                field->set_name("vectors");
                field->set_data_type(proto::schema::ArrayOfVector);
                field->set_element_type(proto::schema::FloatVector);
                field->set_nullable(true);
                field->set_element_nullable(element_nullable);
                auto* dim = field->add_type_params();
                dim->set_key("dim");
                dim->set_value("128");
                auto schema = Schema::ParseFrom(input->schema());
                auto layout = std::make_shared<const SealedFieldLayout>(
                    schema, LoadScope::FromLegacySchema(*schema));
                proto::segcore::SegmentLoadInfo info;
                info.set_num_of_rows(rows);
                SegmentLoadInfo target(info, layout);
                LoadDiff diff;
                diff.fields_to_fill_default.push_back(FieldId(101));

                auto builder =
                    storage::CreateArrowBuilder((*layout)[FieldId(101)]);
                ASSERT_TRUE(builder->AppendNulls(rows).ok());
                const auto array = builder->Finish();
                ASSERT_TRUE(array.ok());
                VectorArrayChunkWriter writer(
                    128, DataType::VECTOR_FLOAT, true, element_nullable);
                const auto [bytes, count] = writer.calculate_size({*array});
                ASSERT_EQ(count, rows);
                const auto estimate =
                    EstimateFixtureDiff(request, target, diff, layout);
                EXPECT_EQ(estimate.profile.shared_overhead.memory_bytes, 0);
                EXPECT_EQ(PrivatePeak(estimate.profile).disk_bytes,
                          mmap ? bytes : 0);
                EXPECT_EQ(estimate.resources.final_memory_bytes,
                          mmap ? 0 : bytes);

                EXPECT_EQ(estimate.non_evictable.memory_bytes,
                          PrivatePeak(estimate.profile).memory_bytes);
                EXPECT_EQ(estimate.non_evictable.disk_bytes, mmap ? bytes : 0);

                // Struct child buffers are built only when accessed.
                if (element_nullable) {
                    field->set_name("items[vectors]");
                    schema = Schema::ParseFrom(input->schema());
                    layout = std::make_shared<const SealedFieldLayout>(
                        schema, LoadScope::FromLegacySchema(*schema));
                    SegmentLoadInfo struct_target(info, layout);
                    const auto deferred = EstimateFixtureDiff(
                        request, struct_target, diff, layout);
                    EXPECT_EQ(deferred.profile.shared_overhead.memory_bytes, 0);
                    EXPECT_EQ(PrivatePeak(deferred.profile).memory_bytes, 0);
                    EXPECT_EQ(PrivatePeak(deferred.profile).disk_bytes, 0);
                    EXPECT_EQ(deferred.non_evictable.memory_bytes, 0);
                    EXPECT_EQ(deferred.non_evictable.disk_bytes, 0);
                    EXPECT_EQ(deferred.resources.final_memory_bytes, 0);
                    EXPECT_EQ(deferred.resources.final_disk_bytes, 0);
                }
            }
        }
    }
}

TEST_F(SegmentResourceEstimatorTest, DefaultStringsUseValueBytesNotMaxLength) {
    for (const bool mmap : {false, true}) {
        for (const bool nullable : {false, true}) {
            for (const std::optional<std::string>& value :
                 {std::optional<std::string>{},
                  std::optional<std::string>{""},
                  std::optional<std::string>{"abc"},
                  std::optional<std::string>{"默认"}}) {
                if (!nullable && !value) {
                    continue;
                }
                for (const int64_t rows : {10, 1000000}) {
                    for (const int64_t version : {1, 2, 3}) {
                        auto estimate = [&](const std::string& max_length,
                                            bool supplied = false) {
                            proto::cgo::BatchLoadResourceRequest request;
                            request.set_mmap_scalar_field(mmap);
                            auto* input = AddFieldSegment(request,
                                                          proto::schema::Int64,
                                                          0,
                                                          rows,
                                                          version);
                            input->clear_fields();
                            auto* pk =
                                input->mutable_schema()->mutable_fields(0);
                            pk->set_name("pk");
                            pk->set_is_primary_key(true);
                            auto* field = input->mutable_schema()->add_fields();
                            field->set_fieldid(101);
                            field->set_name("default_string");
                            field->set_data_type(proto::schema::VarChar);
                            field->set_nullable(nullable);
                            auto* param = field->add_type_params();
                            param->set_key("max_length");
                            param->set_value(max_length);
                            if (value) {
                                field->mutable_default_value()->set_string_data(
                                    *value);
                            }
                            auto schema = Schema::ParseFrom(input->schema());
                            auto layout =
                                std::make_shared<const SealedFieldLayout>(
                                    schema,
                                    LoadScope::FromLegacySchema(*schema));
                            proto::segcore::SegmentLoadInfo info;
                            info.set_num_of_rows(rows);
                            SegmentLoadInfo target(info, layout);
                            LoadDiff diff;
                            diff.fields_to_fill_default.push_back(FieldId(101));
                            if (supplied) {
                                auto* existing = input->add_fields();
                                existing->set_fieldid(101);
                                existing->add_binlogs()->set_memory_size(1);
                            }
                            const auto estimate = EstimateFixtureDiff(
                                request, target, diff, layout);
                            EXPECT_GT(
                                estimate.profile.private_overhead.memory_bytes,
                                0);
                            EXPECT_EQ(
                                estimate.non_evictable.memory_bytes,
                                PrivatePeak(estimate.profile).memory_bytes);
                            EXPECT_EQ(estimate.non_evictable.disk_bytes,
                                      PrivatePeak(estimate.profile).disk_bytes);
                            return estimate.resources;
                        };
                        const auto small = estimate("16");
                        const auto large = estimate("65535");
                        EXPECT_EQ(large, estimate("65535", true));
                        EXPECT_EQ(small, large);
                        const auto resident = mmap ? large.final_disk_bytes
                                                   : large.final_memory_bytes;
                        const auto payload = rows * (value ? value->size() : 0);
                        if (rows == 10) {
                            // One string chunk: 11 offsets, padding, and optional bitmap.
                            EXPECT_EQ(resident,
                                      payload + 44 + 1 + (nullable ? 2 : 0));
                        } else {
                            EXPECT_GT(resident, 0);
                            EXPECT_LT(resident, 600 * 1024);
                        }
                        EXPECT_EQ(mmap ? large.final_memory_bytes
                                       : large.final_disk_bytes,
                                  0);
                    }
                }
            }
        }
    }
}

TEST_F(SegmentResourceEstimatorTest, OversizedFieldTasksAreIndependent) {
    proto::cgo::BatchLoadResourceRequest request;
    const auto bytes = 2 * FieldDataLoadBatchTargetBytes();
    for (int i = 0; i < 3; ++i) {
        AddFieldSegment(request, proto::schema::Int64, bytes);
    }
    const auto result = EstimateFieldLoads(request);
    ASSERT_EQ(result.size(), 3);
    for (const auto& segment : result) {
        EXPECT_EQ(segment.profile.added_usage.memory_bytes, bytes);
        EXPECT_EQ(segment.profile.shared_overhead.memory_bytes, bytes);
    }
}

TEST_F(SegmentResourceEstimatorTest, SyncReadDemandIsUncapped) {
    const auto target = FieldDataLoadBatchTargetBytes();
    const auto budget = target / 4;
    cachinglayer::LoadAdmissionController::SetLoadTransientBudgetBytes(budget);
    proto::cgo::BatchLoadResourceRequest request;
    auto* segment =
        AddFieldSegment(request, proto::schema::Int64, target / 8, 10, 2);
    auto* group = segment->mutable_fields(0);
    for (int i = 1; i < 16; ++i) {
        auto* log = group->add_binlogs();
        log->set_memory_size(target / 8);
        log->set_entries_num(10);
    }
    const auto result = EstimateFieldLoads(request);
    EXPECT_EQ(result[0].profile.shared_overhead.memory_bytes, 2 * target);

    // The profile also reports a single oversized file in full.
    group->clear_binlogs();
    auto* log = group->add_binlogs();
    log->set_memory_size(2 * budget);
    log->set_entries_num(10);
    EXPECT_EQ(
        EstimateFieldLoads(request)[0].profile.shared_overhead.memory_bytes,
        2 * budget);
}

TEST_F(SegmentResourceEstimatorTest,
       LegacyV2UnknownMembersReserveFieldScratch) {
    for (const auto group_id : {0, 1, 7}) {
        proto::cgo::BatchLoadResourceRequest request;
        request.set_mmap_vector_field(true);
        auto* segment =
            AddFieldSegment(request, proto::schema::VarChar, 1000, 10, 2);
        auto* vector = segment->mutable_schema()->add_fields();
        vector->set_fieldid(101);
        vector->set_data_type(proto::schema::FloatVector);
        auto* group = segment->mutable_fields(0);
        group->set_fieldid(group_id);
        const auto unknown = EstimateFieldLoads(request)[0];
        EXPECT_EQ(unknown.resources.final_memory_bytes, 1000);
        EXPECT_EQ(unknown.resources.final_disk_bytes, 1000);
        EXPECT_EQ(unknown.resources.timestamp_memory_bytes, 80);
        // Reserve at least the VarChar offsets, without opening the binlog.
        EXPECT_GE(unknown.profile.private_overhead.memory_bytes, 44);

        group->add_child_fields(100);
        const auto resolved = EstimateFieldLoads(request)[0];
        EXPECT_EQ(resolved.resources.final_memory_bytes, 1000);
        EXPECT_EQ(resolved.resources.final_disk_bytes, 0);
        EXPECT_EQ(resolved.resources.timestamp_memory_bytes, 0);
        EXPECT_GE(unknown.profile.private_overhead.memory_bytes,
                  resolved.profile.private_overhead.memory_bytes);
    }
}

TEST_F(SegmentResourceEstimatorTest, LegacyFieldReadsStayPrivate) {
    proto::cgo::BatchLoadResourceRequest request;
    for (int i = 0; i < 3; ++i) {
        AddFieldSegment(request, proto::schema::Int64, 1000, 10, 0);
    }
    const auto result = EstimateFieldLoads(request);
    for (const auto& segment : result) {
        EXPECT_EQ(segment.profile.added_usage.memory_bytes, 1000);
        EXPECT_EQ(segment.profile.private_overhead.memory_bytes, 1000);
    }
}

TEST_F(SegmentResourceEstimatorTest, ExplicitVectorMmapOverridesDefault) {
    for (const auto enabled : {false, true}) {
        proto::cgo::BatchLoadResourceRequest request;
        request.set_mmap_vector_field(!enabled);
        auto* segment =
            AddFieldSegment(request, proto::schema::FloatVector, 1024);
        auto* setting =
            segment->mutable_schema()->mutable_fields(0)->add_type_params();
        setting->set_key("mmap.enabled");
        setting->set_value(enabled ? "true" : "false");
        const auto usage = EstimateSegmentResources(request)[0];
        EXPECT_EQ(usage.final_memory_bytes, enabled ? 0 : 1024);
        EXPECT_EQ(usage.final_disk_bytes, enabled ? 1024 : 0);
        EXPECT_EQ(usage.mmap_field_count, enabled ? 1 : 0);
    }
}

TEST_F(SegmentResourceEstimatorTest, OffsetsAreNotCappedByReadBudget) {
    proto::cgo::BatchLoadResourceRequest request;
    AddFieldSegment(request, proto::schema::VarChar, 1000, 10);
    const auto usage = EstimateFieldLoads(request)[0];
    EXPECT_EQ(usage.profile.added_usage.memory_bytes, 1000);
    EXPECT_EQ(usage.profile.shared_overhead.memory_bytes, 1000);
    EXPECT_GE(usage.profile.private_overhead.memory_bytes, 44);
}

TEST_F(SegmentResourceEstimatorTest,
       MixedColumnGroupUsesExplicitFalseOverDefaults) {
    proto::cgo::BatchLoadResourceRequest request;
    request.set_mmap_vector_field(true);
    request.set_mmap_scalar_field(true);
    auto* segment = AddFieldSegment(request, proto::schema::FloatVector, 1024);
    auto* field = segment->mutable_schema()->add_fields();
    field->set_fieldid(101);
    field->set_data_type(proto::schema::Int64);
    auto* setting = field->add_type_params();
    setting->set_key("mmap.enabled");
    setting->set_value("false");
    auto* group = segment->mutable_fields(0);
    group->set_fieldid(500);
    group->add_child_fields(100);
    group->add_child_fields(101);
    const auto usage = EstimateSegmentResources(request)[0];
    EXPECT_EQ(usage.final_memory_bytes, 1024);
    EXPECT_EQ(usage.final_disk_bytes, 0);
}

TEST_F(SegmentResourceEstimatorTest, CollectionMmapOverridesDefault) {
    for (const auto enabled : {false, true}) {
        proto::cgo::BatchLoadResourceRequest request;
        request.set_mmap_scalar_field(!enabled);
        auto* segment = AddFieldSegment(request, proto::schema::Int64, 1024);
        auto* setting = segment->mutable_schema()->add_properties();
        setting->set_key("mmap.enabled");
        setting->set_value(enabled ? "true" : "false");
        const auto usage = EstimateSegmentResources(request)[0];
        EXPECT_EQ(usage.final_memory_bytes, enabled ? 0 : 1024);
        EXPECT_EQ(usage.final_disk_bytes, enabled ? 1024 : 0);
    }
}

TEST_F(SegmentResourceEstimatorTest, MixedColumnGroupUsesAnyExplicitMmap) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* segment = AddFieldSegment(request, proto::schema::FloatVector, 1024);
    auto* vector_setting =
        segment->mutable_schema()->mutable_fields(0)->add_type_params();
    vector_setting->set_key("mmap.enabled");
    vector_setting->set_value("false");
    auto* scalar = segment->mutable_schema()->add_fields();
    scalar->set_fieldid(101);
    scalar->set_data_type(proto::schema::Int64);
    auto* scalar_setting = scalar->add_type_params();
    scalar_setting->set_key("mmap.enabled");
    scalar_setting->set_value("true");
    auto* group = segment->mutable_fields(0);
    group->add_child_fields(100);
    group->add_child_fields(101);
    auto usage = EstimateSegmentResources(request)[0];
    EXPECT_EQ(usage.final_memory_bytes, 0);
    EXPECT_EQ(usage.final_disk_bytes, 1024);

    segment->mutable_schema()->mutable_fields(0)->clear_type_params();
    scalar->clear_type_params();
    request.set_mmap_vector_field(true);
    request.set_mmap_scalar_field(false);
    usage = EstimateSegmentResources(request)[0];
    EXPECT_EQ(usage.final_memory_bytes, 0);
    EXPECT_EQ(usage.final_disk_bytes, 1024);
}

TEST_F(SegmentResourceEstimatorTest, SparseWriterScratchSurvivesSmallBudget) {
    proto::cgo::BatchLoadResourceRequest request;
    AddFieldSegment(request, proto::schema::SparseFloatVector, 1000, 10);
    const auto usage = EstimateFieldLoads(request)[0];
    EXPECT_GE(usage.profile.private_overhead.memory_bytes, 24 * 11);
}

TEST_F(SegmentResourceEstimatorTest, VectorArrayScratchUsesElementWidth) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* segment =
        AddFieldSegment(request, proto::schema::ArrayOfVector, 1000, 10);
    auto* field = segment->mutable_schema()->mutable_fields(0);
    field->set_element_type(proto::schema::BinaryVector);
    auto* dim = field->add_type_params();
    dim->set_key("dim");
    dim->set_value("8");
    const auto narrow =
        EstimateFieldLoads(request)[0].profile.private_overhead.memory_bytes;
    field->set_element_type(proto::schema::FloatVector);
    dim->set_value("128");
    const auto wide =
        EstimateFieldLoads(request)[0].profile.private_overhead.memory_bytes;
    EXPECT_GT(narrow, wide);
    EXPECT_GE(wide, 164 + 32);
}

TEST_F(SegmentResourceEstimatorTest, StatelessEstimatesOnlyResidency) {
    proto::cgo::BatchLoadResourceRequest request;
    AddFieldSegment(request, proto::schema::VarChar, 1000);
    request.set_mmap_vector_field(true);
    AddFieldSegment(request, proto::schema::FloatVector, 2048);
    const auto loading = EstimateFieldLoads(request);
    const auto final = EstimateSegmentResources(request);
    ASSERT_EQ(final.size(), loading.size());
    for (size_t i = 0; i < final.size(); ++i) {
        EXPECT_EQ(final[i].final_memory_bytes,
                  loading[i].resources.final_memory_bytes);
        EXPECT_EQ(final[i].final_disk_bytes,
                  loading[i].resources.final_disk_bytes);
        EXPECT_EQ(final[i].timestamp_memory_bytes,
                  loading[i].resources.timestamp_memory_bytes);
    }
}

TEST_F(SegmentResourceEstimatorTest, RawIndexPreservesManifestScalarCapacity) {
    for (const auto version : {1, 2, 3}) {
        for (const bool mmap : {false, true}) {
            SCOPED_TRACE(version);
            SCOPED_TRACE(mmap);
            proto::cgo::BatchLoadResourceRequest request;
            request.set_mmap_scalar_field(mmap);
            auto* segment = AddFieldSegment(
                request, proto::schema::Int64, 1000, 10, version);
            segment->set_has_manifest(version == 3);
            auto* index = segment->add_indexes();
            *index->mutable_field() = segment->schema().fields(0);
            index->add_index_files("/must/not/read/index.v3");
            index->set_index_file_size(4096);
            index->set_num_rows(10);
            index->set_current_scalar_index_version(3);
            (*index->mutable_index_params())["index_type"] = "STL_SORT";
            const auto raw = EstimateSegmentResources(request)[0];
            index->clear_index_files();
            const auto manifest_backed = EstimateSegmentResources(request)[0];
            EXPECT_EQ(manifest_backed.final_memory_bytes,
                      raw.final_memory_bytes);
            EXPECT_EQ(manifest_backed.final_disk_bytes, raw.final_disk_bytes);
            request.set_prefer_field_data_when_index_has_raw_data(true);
            const auto eager = EstimateSegmentResources(request)[0];
            EXPECT_EQ(eager.final_memory_bytes - raw.final_memory_bytes,
                      version == 3 || mmap ? 0 : 1000);
            EXPECT_EQ(eager.final_disk_bytes - raw.final_disk_bytes,
                      version == 3 || !mmap ? 0 : 1000);
            request.set_prefer_field_data_when_index_has_raw_data(false);
            segment->clear_fields();
            const auto index_only = EstimateSegmentResources(request)[0];
            EXPECT_EQ(raw.final_memory_bytes - index_only.final_memory_bytes,
                      version == 3 && !mmap ? 1000 : 0);
            EXPECT_EQ(raw.final_disk_bytes - index_only.final_disk_bytes,
                      version == 3 && mmap ? 1000 : 0);
        }
    }
}

TEST_F(SegmentResourceEstimatorTest, ReportsCostsPerSegment) {
    proto::cgo::BatchLoadResourceRequest request;
    request.set_mmap_vector_field(true);
    AddFieldSegment(request, proto::schema::FloatVector, 1024);
    auto* timestamp = AddFieldSegment(request, proto::schema::Int64, 80);
    timestamp->mutable_schema()->mutable_fields(0)->set_fieldid(1);
    timestamp->mutable_fields(0)->set_fieldid(1);
    const auto result = EstimateSegmentResources(request);
    EXPECT_EQ(result[0].final_disk_bytes, 1024);
    EXPECT_EQ(result[0].mmap_field_count, 1);
    EXPECT_EQ(result[1].timestamp_memory_bytes, 80);
}

TEST_F(SegmentResourceEstimatorTest, ReadDemandCanExceedExecutorBound) {
    cachinglayer::LoadAdmissionController::SetLoadTransientBudgetBytes(0);
    proto::cgo::BatchLoadResourceRequest request;
    const auto bytes = 2 * FieldDataLoadBatchTargetBytes();
    cachinglayer::LoadAdmissionController::GetInstance().SetCapacitySlots(0);
    const auto workers = ThreadPools::GetLoadExecutorWorkers();
    const auto count = workers + 2;
    auto* segment = AddFieldSegment(request, proto::schema::Int64, bytes);
    const auto group = segment->fields(0);
    for (int64_t i = 1; i < count; ++i) {
        *segment->add_fields() = group;
    }
    const auto usage = EstimateFieldLoads(request)[0];
    EXPECT_EQ(usage.profile.shared_overhead.memory_bytes, count * bytes);
}

TEST_F(SegmentResourceEstimatorTest, AsyncMmapUsesWriterExecutor) {
    storage::SetLoadAsyncReadEnabled(true);
    auto& admission = cachinglayer::LoadAdmissionController::GetInstance();
    admission.SetCapacitySlots(3);
    storage::LocalFileIOPool::GetInstance().Configure(1);
    proto::cgo::BatchLoadResourceRequest request;
    request.set_mmap_scalar_field(true);
    auto* segment = AddFieldSegment(request, proto::schema::Int64, 1000);
    const auto group = segment->fields(0);
    for (int64_t i = 1; i < 5; ++i) {
        *segment->add_fields() = group;
    }
    const auto writer = storage::FileWriter::GetBufferSize();
    // Reads retain their admission leases while queued for one finalizer.
    // The writer buffer is not charged to the byte budget.
    for (const auto budget : {0, 2000, 500}) {
        SCOPED_TRACE(budget);
        admission.SetCapacityBytes(budget);
        const auto result = EstimateFieldLoads(request);
        EXPECT_EQ(result[0].profile.private_overhead.memory_bytes, writer);
        EXPECT_EQ(result[0].profile.added_usage.disk_bytes, 5000);
    }
    // With more admitted windows, the one-thread finalizer still owns only
    // one writer buffer. A disabled pool falls back to the async executor.
    admission.SetCapacitySlots(5);
    admission.SetCapacityBytes(2000);
    EXPECT_EQ(
        EstimateFieldLoads(request)[0].profile.private_overhead.memory_bytes,
        writer);
    storage::LocalFileIOPool::GetInstance().Configure(0);
    EXPECT_GE(
        EstimateFieldLoads(request)[0].profile.private_overhead.memory_bytes,
        writer);
}

TEST_F(SegmentResourceEstimatorTest, AsyncReadDemandIndependentOfSlots) {
    storage::SetLoadAsyncReadEnabled(true);
    auto& admission = cachinglayer::LoadAdmissionController::GetInstance();
    admission.SetCapacityBytes(0);
    proto::cgo::BatchLoadResourceRequest request;
    constexpr uint64_t bytes = 1000;
    auto* segment = AddFieldSegment(request, proto::schema::Int64, bytes);
    const auto group = segment->fields(0);
    for (int64_t i = 1; i < 5; ++i) {
        *segment->add_fields() = group;
    }
    admission.SetCapacitySlots(2);
    EXPECT_EQ(
        EstimateFieldLoads(request)[0].profile.shared_overhead.memory_bytes,
        5 * bytes);
    admission.SetCapacitySlots(4);
    EXPECT_EQ(
        EstimateFieldLoads(request)[0].profile.shared_overhead.memory_bytes,
        5 * bytes);
}

TEST_F(SegmentResourceEstimatorTest, DroppedFieldsDoNotReserveResources) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* segment = AddFieldSegment(request, proto::schema::Int64, 1000);
    segment->mutable_fields(0)->set_fieldid(101);
    const auto usage = EstimateSegmentResources(request)[0];
    EXPECT_EQ(usage.final_memory_bytes, 0);
}

TEST_F(SegmentResourceEstimatorTest, TimestampIsReportedSeparately) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* segment = AddFieldSegment(request, proto::schema::Int64, 80, 10);
    segment->mutable_schema()->mutable_fields(0)->set_fieldid(1);
    segment->mutable_fields(0)->set_fieldid(1);
    const auto usage = EstimateSegmentResources(request)[0];
    EXPECT_EQ(usage.final_memory_bytes, 80);
    EXPECT_EQ(usage.timestamp_memory_bytes, 80);
}

TEST_F(SegmentResourceEstimatorTest, StringJSONMemoryFactor) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* segment = AddFieldSegment(request, proto::schema::VarChar, 1000);
    EXPECT_EQ(EstimateSegmentResources(request)[0].final_memory_bytes, 1000);
    EXPECT_EQ(EstimateSegmentResources(request, 1.5)[0].final_memory_bytes,
              1500);
    EXPECT_EQ(
        EstimateFieldLoads(request, 1.5)[0].profile.added_usage.memory_bytes,
        1500);
    segment->set_external_collection(true);
    EXPECT_EQ(EstimateSegmentResources(request, 1.5)[0].final_memory_bytes,
              2000);
    request.set_mmap_scalar_field(true);
    EXPECT_EQ(EstimateSegmentResources(request, 1.5)[0].final_disk_bytes, 1000);
}

TEST_F(SegmentResourceEstimatorTest, ExternalVortexKeepsMetadataWithoutWarmup) {
    auto schema = std::make_shared<Schema>();
    schema->set_external_source("s3://bucket/data");
    schema->set_external_spec(R"({"format":"vortex"})");
    schema->set_primary_field_id(schema->AddDebugField("pk", DataType::INT64));
    const auto id = schema->AddDebugField("value", DataType::INT64);
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo info;
    info.set_storageversion(3);
    info.set_num_of_rows(10);
    info.set_estimated_bytes_per_row(100);
    auto groups = std::make_shared<milvus_storage::api::ColumnGroups>();
    auto group = std::make_shared<milvus_storage::api::ColumnGroup>();
    groups->push_back(group);
    group->columns.push_back("value");
    auto& file = group->files.emplace_back();
    file.start_index = 0;
    file.end_index = 10;
    file.Set<uint64_t>(milvus_storage::api::kPropertyFooterSize, 8192);
    SegmentLoadInfo target(std::move(info), layout);
    target.SetCachedManifestMetadata({groups, {}});
    LoadDiff diff;
    diff.load_external_manifest = true;
    diff.column_group_formats = {VortexColumnGroupLocalFormat::Vortex};
    diff.column_groups_to_lazyload.push_back({0, {id}, {}, true});
    const auto cold = EstimateLoadDiffResources(target, diff, layout);
    EXPECT_GT(cold.non_evictable.memory_bytes, 8192);
    const auto sweep = cold.profile.private_overhead.memory_bytes;
    EXPECT_GT(sweep, 0);
    EXPECT_EQ(cold.profile.added_usage.memory_bytes + sweep,
              cold.non_evictable.memory_bytes);
    EXPECT_EQ(cold.profile.shared_overhead.memory_bytes, 0);
    file.Set<uint64_t>(milvus_storage::api::kPropertyFooterSize, 0);
    file.Set<uint64_t>(milvus_storage::api::kPropertyFileSize, 32768);
    EXPECT_EQ(EstimateLoadDiffResources(target, diff, layout)
                  .non_evictable.memory_bytes,
              cold.non_evictable.memory_bytes + 32768 - 8192);
    file.Set<uint64_t>(milvus_storage::api::kPropertyFooterSize, 8192);
    auto& action = diff.column_groups_to_lazyload.front();
    action.policy.fields.enable_mmap = true;
    EXPECT_EQ(EstimateLoadDiffResources(target, diff, layout)
                  .profile.added_usage.disk_bytes,
              0);
    action.defer_payload = false;
    const auto mapped = EstimateLoadDiffResources(target, diff, layout);
    EXPECT_EQ(mapped.profile.added_usage.disk_bytes, 32768);
    EXPECT_EQ(mapped.profile.added_usage.memory_bytes,
              cold.profile.added_usage.memory_bytes);
    action.policy.fields.enable_mmap = false;
    const auto eager = EstimateLoadDiffResources(target, diff, layout);
    EXPECT_EQ(eager.non_evictable.memory_bytes,
              cold.non_evictable.memory_bytes);
    EXPECT_EQ(eager.profile.added_usage.memory_bytes,
              cold.profile.added_usage.memory_bytes + 32768);
    action.policy.reuse_vortex = RetainedVortexSource{id, 32768, false, 1, 1};
    action.defer_payload = true;
    const auto reused = EstimateLoadDiffResources(target, diff, layout);
    EXPECT_GT(reused.non_evictable.memory_bytes, 0);
    EXPECT_EQ(reused.profile.private_overhead.memory_bytes, 0);
    EXPECT_LT(reused.non_evictable.memory_bytes,
              cold.non_evictable.memory_bytes - 8192);
    EXPECT_EQ(reused.profile.added_usage.memory_bytes,
              reused.non_evictable.memory_bytes);
    ++action.policy.reuse_vortex->file_count;
    EXPECT_EQ(
        EstimateLoadDiffResources(target, diff, layout)
            .non_evictable.memory_bytes,
        reused.non_evictable.memory_bytes + VortexColumn::FileStateSize());
    --action.policy.reuse_vortex->file_count;
    action.defer_payload = false;
    EXPECT_EQ(EstimateLoadDiffResources(target, diff, layout)
                  .profile.added_usage.memory_bytes,
              reused.profile.added_usage.memory_bytes + 32768);
    action.policy.reuse_vortex.reset();
    file.Set<uint64_t>(milvus_storage::api::kPropertyFileSize, 512);
    EXPECT_EQ(EstimateLoadDiffResources(target, diff, layout)
                  .profile.added_usage.memory_bytes,
              cold.profile.added_usage.memory_bytes + 1000);

    // A second slice shares the backing but adds metadata and sweep scratch.
    action.policy.fields.enable_mmap = true;
    file.path = "shared.vortex";
    file.end_index = 5;
    file.Set<uint64_t>(milvus_storage::api::kPropertyFileSize, 32768);
    group->files.push_back(file);
    auto& tail = group->files.back();
    tail.start_index = 5;
    tail.end_index = 10;
    const auto sliced = EstimateLoadDiffResources(target, diff, layout);
    EXPECT_EQ(sliced.profile.added_usage.disk_bytes,
              mapped.profile.added_usage.disk_bytes);
    EXPECT_EQ(sliced.profile.private_overhead.memory_bytes,
              mapped.profile.private_overhead.memory_bytes + sweep);
    EXPECT_EQ(sliced.non_evictable.memory_bytes,
              mapped.non_evictable.memory_bytes + sweep +
                  sizeof(VortexColumnGroup::Slice) + sizeof(int64_t));
    group->files.front().Set<uint64_t>(milvus_storage::api::kPropertyFooterSize,
                                       0);
    EXPECT_EQ(EstimateLoadDiffResources(target, diff, layout)
                  .non_evictable.memory_bytes,
              sliced.non_evictable.memory_bytes + 32768 - 8192);
}

TEST_F(SegmentResourceEstimatorTest, ExternalMarginRequiresRawRead) {
    auto schema = std::make_shared<Schema>();
    schema->set_external_source("s3://bucket/data");
    schema->set_external_spec(R"({"format":"parquet"})");
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    proto::segcore::SegmentLoadInfo info;
    info.set_storageversion(3);
    info.set_num_of_rows(10);
    auto* sample = info.add_estimate_column_groups();
    sample->set_fieldid(pk.get());
    sample->add_binlogs()->set_memory_size(1000);
    SegmentLoadInfo target(std::move(info), layout);
    LoadDiff diff;
    diff.load_external_manifest = true;
    auto estimate = [&](double factor) {
        return EstimateLoadDiffResources(
                   target, diff, layout, {1, 1, 1, factor})
            .profile;
    };
    EXPECT_EQ(estimate(2).private_overhead.memory_bytes, 0);
    diff.column_groups_to_lazyload.emplace_back(0, std::vector<FieldId>{pk});
    auto& policy = diff.column_groups_to_lazyload.front().policy;
    EXPECT_EQ(estimate(1.5).private_overhead.memory_bytes, 500);
    auto compact = target.GetProto();
    compact.clear_estimate_column_groups();
    compact.set_estimated_bytes_per_row(100);
    const auto fallback =
        EstimateLoadDiffResources(SegmentLoadInfo(std::move(compact), layout),
                                  diff,
                                  layout,
                                  {1, 1, 1, 1.5});
    EXPECT_EQ(fallback.profile.added_usage.memory_bytes, 1000);
    EXPECT_EQ(fallback.profile.private_overhead.memory_bytes, 500);
    EXPECT_EQ(estimate(0.8).private_overhead.memory_bytes, 0);
    EXPECT_EQ(estimate(2).added_usage.memory_bytes, 1000);
    policy.fields.enable_mmap = true;
    EXPECT_EQ(estimate(2).added_usage.disk_bytes, 1000);
    EXPECT_EQ(estimate(2).added_usage.memory_bytes, 0);
    diff.column_groups_to_load.push_back({1, {pk}});
    EXPECT_EQ(estimate(2).added_usage.memory_bytes, 1000);
    EXPECT_EQ(estimate(2).added_usage.disk_bytes, 1000);
    diff.column_groups_to_load.clear();
    EXPECT_EQ(estimate(2).private_overhead.memory_bytes, 1000);
    diff.column_groups_to_lazyload.front().defer_payload = true;
    EXPECT_EQ(estimate(2).private_overhead.memory_bytes, 0);
    EXPECT_EQ(estimate(2).added_usage.disk_bytes, 0);
}

TEST_F(SegmentResourceEstimatorTest, ExternalStatelessIncludesResidency) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* segment = AddFieldSegment(request, proto::schema::Int64, 1000);
    segment->set_external_collection(true);
    const auto usage = EstimateSegmentResources(request)[0];
    EXPECT_EQ(usage.final_memory_bytes, 1000);
}

TEST_F(SegmentResourceEstimatorTest, MissingMemorySizeFallsBackToLogSize) {
    proto::cgo::BatchLoadResourceRequest request;
    auto* segment = AddFieldSegment(request, proto::schema::Int64, 0);
    segment->mutable_fields(0)->mutable_binlogs(0)->set_log_size(4096);
    const auto usage = EstimateSegmentResources(request)[0];
    EXPECT_EQ(usage.final_memory_bytes, 4096);
    EXPECT_GE(
        EstimateFieldLoads(request)[0].profile.shared_overhead.memory_bytes,
        4096);
}

TEST_F(SegmentResourceEstimatorTest,
       NegativeMetadataFailsAndLargeSumsSaturate) {
    proto::cgo::BatchLoadResourceRequest request;
    AddFieldSegment(request, proto::schema::Int64, -1);
    EXPECT_ANY_THROW(EstimateSegmentResources(request));
    request.clear_segments();
    auto* segment = AddFieldSegment(
        request, proto::schema::Int64, std::numeric_limits<int64_t>::max());
    const auto group = segment->fields(0);
    for (int64_t i = 1; i < 3; ++i) {
        *segment->add_fields() = group;
    }
    const auto usage = EstimateSegmentResources(request)[0];
    EXPECT_EQ(usage.final_memory_bytes, std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(
        EstimateFieldLoads(request)[0].profile.shared_overhead.memory_bytes,
        std::numeric_limits<uint64_t>::max());
}

TEST_F(SegmentResourceEstimatorTest, CBoundaryPreservesVectorIndexParameters) {
    for (const auto* type : {"FLAT", "GPU_CAGRA", "GPU_CUVS_CAGRA"}) {
        SCOPED_TRACE(type);
        proto::cgo::BatchLoadResourceRequest request;
        auto* segment =
            AddFieldSegment(request, proto::schema::FloatVector, 160, 10);
        auto* field = segment->mutable_schema()->mutable_fields(0);
        auto* dim = field->add_type_params();
        dim->set_key("dim");
        dim->set_value("4");
        auto* index = segment->add_indexes();
        *index->mutable_field() = *field;
        index->add_index_files("/must/not/read/vector.index");
        index->set_index_file_size(160);
        index->set_num_rows(10);
        (*index->mutable_index_params())["index_type"] = type;
        (*index->mutable_index_params())["metric_type"] = "L2";
        (*index->mutable_index_params())["adapt_for_cpu"] = "true";
        request.set_prefer_field_data_when_index_has_raw_data(true);

        const auto serialized = request.SerializeAsString();
        auto* output = CreateProtoLayout();
        const auto status = EstimateSegmentResourcesFromSerializedInfo(
            reinterpret_cast<const uint8_t*>(serialized.data()),
            serialized.size(),
            1,
            output);
        EXPECT_EQ(status.error_code, 0)
            << (status.error_msg == nullptr ? "" : status.error_msg);
        if (status.error_code == 0) {
            proto::cgo::BatchLoadResourceResponse response;
            EXPECT_TRUE(response.ParseFromArray(
                output->blob, static_cast<int>(output->size)));
            EXPECT_EQ(response.segments_size(), 1);
            if (response.segments_size() == 1) {
                EXPECT_GT(response.segments(0).final_memory_bytes(), 0);
            }
        }
        if (status.error_code != 0) {
            free(const_cast<char*>(status.error_msg));
        }
        ReleaseProtoLayout(output);
    }
}

TEST_F(SegmentResourceEstimatorTest,
       CBoundaryRejectsInvalidSerializedMetadata) {
    auto* output = CreateProtoLayout();
    const uint8_t invalid[] = {0xff};
    const auto status =
        EstimateSegmentResourcesFromSerializedInfo(invalid, 1, 1, output);
    EXPECT_NE(status.error_code, 0);
    free(const_cast<char*>(status.error_msg));
    ReleaseProtoLayout(output);
}

TEST_F(SegmentResourceEstimatorTest,
       MultiScalarIndexAndPrimaryKeyKeepRawColumnInEstimate) {
    auto make_request = [](int64_t pk_mem,
                           int64_t val_mem,
                           bool two_val_indexes,
                           bool has_manifest) {
        proto::cgo::BatchLoadResourceRequest request;
        auto* segment = request.add_segments();
        segment->set_has_manifest(has_manifest);

        auto* pk = segment->mutable_schema()->add_fields();
        pk->set_fieldid(100);
        pk->set_name("pk");
        pk->set_data_type(proto::schema::VarChar);
        pk->set_is_primary_key(true);
        auto* pk_len = pk->add_type_params();
        pk_len->set_key("max_length");
        pk_len->set_value("64");

        auto* val = segment->mutable_schema()->add_fields();
        val->set_fieldid(101);
        val->set_name("val");
        val->set_data_type(proto::schema::VarChar);
        auto* val_len = val->add_type_params();
        val_len->set_key("max_length");
        val_len->set_value("64");

        auto* pk_binlog = segment->add_fields();
        pk_binlog->set_fieldid(100);
        auto* pk_log = pk_binlog->add_binlogs();
        pk_log->set_memory_size(pk_mem);
        pk_log->set_log_size(pk_mem);
        pk_log->set_entries_num(10);

        auto* val_binlog = segment->add_fields();
        val_binlog->set_fieldid(101);
        auto* val_log = val_binlog->add_binlogs();
        val_log->set_memory_size(val_mem);
        val_log->set_log_size(val_mem);
        val_log->set_entries_num(10);

        // Raw-data TRIE index on primary key must never skip PK raw column.
        auto* pk_idx = segment->add_indexes();
        *pk_idx->mutable_field() = *pk;
        pk_idx->set_index_file_size(50);
        pk_idx->set_num_rows(10);
        (*pk_idx->mutable_index_params())["index_type"] = "TRIE";

        // Raw-data TRIE index on non-PK scalar field.
        auto* val_idx1 = segment->add_indexes();
        *val_idx1->mutable_field() = *val;
        val_idx1->set_index_file_size(50);
        val_idx1->set_num_rows(10);
        (*val_idx1->mutable_index_params())["index_type"] = "TRIE";

        if (two_val_indexes) {
            auto* val_idx2 = segment->add_indexes();
            *val_idx2->mutable_field() = *val;
            val_idx2->set_index_file_size(50);
            val_idx2->set_num_rows(10);
            (*val_idx2->mutable_index_params())["index_type"] = "STL_SORT";
        }
        return request;
    };

    // Single raw-data scalar index skips non-PK raw column in non-manifest mode,
    // while PK raw column is always retained.
    const auto single_zero_val =
        EstimateSegmentResources(make_request(400, 0, false, false))[0];
    const auto single_with_val =
        EstimateSegmentResources(make_request(400, 600, false, false))[0];
    EXPECT_EQ(single_with_val.final_memory_bytes,
              single_zero_val.final_memory_bytes);
    const auto single_zero_pk =
        EstimateSegmentResources(make_request(0, 600, false, false))[0];
    EXPECT_GT(single_with_val.final_memory_bytes,
              single_zero_pk.final_memory_bytes);

    // Two scalar indexes on non-PK field keep its raw column loaded.
    const auto multi_zero_val =
        EstimateSegmentResources(make_request(400, 0, true, false))[0];
    const auto multi_with_val =
        EstimateSegmentResources(make_request(400, 600, true, false))[0];
    EXPECT_GT(multi_with_val.final_memory_bytes,
              multi_zero_val.final_memory_bytes);

    // Manifest mode never skips scalar raw columns even with a single raw index.
    const auto manifest_zero_val =
        EstimateSegmentResources(make_request(400, 0, false, true))[0];
    const auto manifest_with_val =
        EstimateSegmentResources(make_request(400, 600, false, true))[0];
    EXPECT_GT(manifest_with_val.final_memory_bytes,
              manifest_zero_val.final_memory_bytes);
}

TEST_F(SegmentResourceEstimatorTest, VectorArraySkipPolicyMatchesLoader) {
    struct Cfg {
        std::string vec_name = "frames[emb]";
        bool element_nullable = false;
        bool sibling_in_schema = true;
        bool sibling_binlog = true;
        bool empty_sibling_binlog = false;
        bool colocated = false;
        bool external = false;
        proto::schema::DataType sibling_type = proto::schema::Array;
        proto::schema::DataType sibling_elem = proto::schema::Int64;
    };
    auto add_binlog = [](proto::segcore::FieldBinlog* group, int64_t mem) {
        auto* log = group->add_binlogs();
        log->set_memory_size(mem);
        log->set_log_size(mem);
        log->set_entries_num(10);
    };
    auto make_request = [&](const Cfg& cfg, int64_t vec_mem) {
        proto::cgo::BatchLoadResourceRequest request;
        auto* seg = request.add_segments();
        seg->set_storage_version(3);
        seg->set_has_manifest(true);
        seg->set_external_collection(cfg.external);

        auto* schema = seg->mutable_schema();
        auto add_field = [&](int64_t id,
                             const std::string& name,
                             proto::schema::DataType dt,
                             proto::schema::DataType elem =
                                 proto::schema::None) {
            auto* f = schema->add_fields();
            f->set_fieldid(id);
            f->set_name(name);
            f->set_data_type(dt);
            if (elem != proto::schema::None) {
                f->set_element_type(elem);
            }
            if (dt == proto::schema::ArrayOfVector) {
                auto* d = f->add_type_params();
                d->set_key("dim");
                d->set_value("4");
            }
            return f;
        };
        add_field(100, "pk", proto::schema::Int64)->set_is_primary_key(true);
        if (cfg.sibling_in_schema) {
            add_field(101,
                      "frames[label]",
                      cfg.sibling_type,
                      (cfg.sibling_type == proto::schema::Array ||
                       cfg.sibling_type == proto::schema::ArrayOfVector)
                          ? cfg.sibling_elem
                          : proto::schema::None);
        }
        auto* vec = add_field(102,
                              cfg.vec_name,
                              proto::schema::ArrayOfVector,
                              proto::schema::FloatVector);
        vec->set_element_nullable(cfg.element_nullable);

        auto* pk_grp = seg->add_fields();
        pk_grp->set_fieldid(100);
        add_binlog(pk_grp, 200);
        if (cfg.colocated) {
            auto* grp = seg->add_fields();
            grp->set_fieldid(10);
            grp->add_child_fields(101);
            grp->add_child_fields(102);
            add_binlog(grp, 200 + vec_mem);
        } else {
            if (cfg.sibling_binlog) {
                auto* sib_grp = seg->add_fields();
                sib_grp->set_fieldid(101);
                if (!cfg.empty_sibling_binlog) {
                    add_binlog(sib_grp, 200);
                }
            }
            auto* vec_grp = seg->add_fields();
            vec_grp->set_fieldid(102);
            add_binlog(vec_grp, vec_mem);
        }
        auto* idx = seg->add_indexes();
        *idx->mutable_field() = *vec;
        idx->set_index_file_size(128);
        idx->set_index_engine_version(
            knowhere::Version::GetCurrentVersion().VersionNumber());
        idx->set_num_rows(10);
        (*idx->mutable_index_params())["index_type"] = "HNSW";
        (*idx->mutable_index_params())["metric_type"] = "MAX_SIM";
        return request;
    };
    auto check_skip = [&](const Cfg& cfg, bool expected_skip) {
        const auto zero = EstimateSegmentResources(make_request(cfg, 0))[0];
        const auto large = EstimateSegmentResources(make_request(cfg, 4096))[0];
        if (expected_skip) {
            EXPECT_EQ(large.final_memory_bytes, zero.final_memory_bytes);
        } else {
            EXPECT_GT(large.final_memory_bytes, zero.final_memory_bytes);
        }
    };

    check_skip({}, true);
    check_skip({.sibling_in_schema = false}, false);
    check_skip({.sibling_binlog = false}, false);
    check_skip({.empty_sibling_binlog = true}, false);
    check_skip({.sibling_type = proto::schema::ArrayOfVector,
                .sibling_elem = proto::schema::FloatVector},
               false);
    check_skip({.sibling_type = proto::schema::Int64}, false);
    check_skip({.vec_name = "standalone_emb"}, false);
    check_skip({.element_nullable = true}, false);
    check_skip({.external = true}, false);
    check_skip({.colocated = true}, false);
}

TEST_F(SegmentResourceEstimatorTest,
       VectorArrayDiffDefaultFilledSiblingDoesNotSkipRaw) {
    auto run = [&](bool sibling_is_default, int64_t vec_mem) {
        proto::schema::CollectionSchema schema_proto;
        auto* pk = schema_proto.add_fields();
        pk->set_fieldid(100);
        pk->set_name("pk");
        pk->set_data_type(proto::schema::Int64);
        pk->set_is_primary_key(true);
        auto* st = schema_proto.add_struct_array_fields();
        st->set_fieldid(200);
        st->set_name("items");
        auto* sib = st->add_fields();
        sib->set_fieldid(101);
        sib->set_name("items[tag]");
        sib->set_data_type(proto::schema::Array);
        sib->set_element_type(proto::schema::Int64);
        sib->set_nullable(true);
        auto* vec = st->add_fields();
        vec->set_fieldid(102);
        vec->set_name("items[emb]");
        vec->set_data_type(proto::schema::ArrayOfVector);
        vec->set_element_type(proto::schema::FloatVector);
        auto* dim = vec->add_type_params();
        dim->set_key("dim");
        dim->set_value("4");

        auto schema = Schema::ParseFrom(schema_proto);
        auto layout = std::make_shared<const SealedFieldLayout>(
            schema, LoadScope::FromLegacySchema(*schema));

        proto::segcore::SegmentLoadInfo info;
        info.set_segmentid(1);
        info.set_num_of_rows(10);
        info.set_storageversion(3);
        info.set_manifest_path("/manifest/v3");
        auto cgs = std::make_shared<milvus_storage::api::ColumnGroups>();
        auto add_group = [&](int64_t fid, int64_t mem, const char* path) {
            auto* f = info.add_estimate_column_groups();
            f->set_fieldid(fid);
            f->add_child_fields(fid);
            auto* log = f->add_binlogs();
            log->set_memory_size(mem);
            log->set_log_size(mem);
            log->set_entries_num(10);
            auto cg = std::make_shared<milvus_storage::api::ColumnGroup>();
            cg->columns = {std::to_string(fid)};
            cg->format = "parquet";
            cg->files.emplace_back().path = path;
            cgs->push_back(std::move(cg));
        };
        add_group(100, 200, "/cg/pk");
        if (!sibling_is_default) {
            add_group(101, 200, "/cg/sib");
        }
        add_group(102, vec_mem, "/cg/vec");
        auto* idx = info.add_index_infos();
        idx->set_fieldid(102);
        idx->set_indexid(9001);
        idx->set_buildid(9001);
        idx->set_index_size(128);
        idx->set_current_index_version(
            knowhere::Version::GetCurrentVersion().VersionNumber());
        idx->add_index_file_paths("/idx/102");
        auto* it = idx->add_index_params();
        it->set_key("index_type");
        it->set_value("HNSW");
        auto* mt = idx->add_index_params();
        mt->set_key("metric_type");
        mt->set_value("MAX_SIM");
        auto* dp = idx->add_index_params();
        dp->set_key("dim");
        dp->set_value("4");

        proto::segcore::SegmentLoadInfo empty_proto;
        empty_proto.set_storageversion(3);
        empty_proto.set_manifest_path("/manifest/empty");
        SegmentLoadInfo empty(empty_proto, layout);
        empty.SetColumnGroupsForTesting(
            std::make_shared<milvus_storage::api::ColumnGroups>());
        SegmentLoadInfo target(info, layout);
        target.SetColumnGroupsForTesting(std::move(cgs));
        auto diff = empty.ComputeDiff(target, layout);
        if (sibling_is_default) {
            EXPECT_EQ(diff.fields_to_fill_default,
                      std::vector<FieldId>{FieldId(101)});
        } else {
            EXPECT_TRUE(diff.fields_to_fill_default.empty());
        }
        for (const auto id : diff.fields_to_fill_default) {
            diff.default_field_policies.try_emplace(id);
        }
        diff.indexes_to_load[FieldId(102)].clear();
        auto& load_idx = diff.indexes_to_load[FieldId(102)].emplace_back();
        load_idx.field_id = 102;
        load_idx.field_type = DataType::VECTOR_ARRAY;
        load_idx.element_type = DataType::VECTOR_FLOAT;
        load_idx.schema = *vec;
        load_idx.index_size = 128;
        load_idx.index_engine_version =
            knowhere::Version::GetCurrentVersion().VersionNumber();
        load_idx.index_params = {{"index_type", "HNSW"},
                                 {"metric_type", "MAX_SIM"}};
        return EstimateLoadDiffResources(target, diff, layout)
            .profile.added_usage.memory_bytes;
    };

    // End-to-end ComputeDiff + EstimateLoadDiffResources coverage:
    // Live ARRAY sibling allows skipping VECTOR_ARRAY raw column;
    // default-filled ARRAY sibling must NOT allow skipping VECTOR_ARRAY raw.
    // Use positive memory sizes so EstimateLoadDiffResources does not treat 0
    // as missing binlog metadata and fall back to FallbackFieldWidth.
    EXPECT_EQ(run(/*sibling_is_default=*/false, 4096),
              run(/*sibling_is_default=*/false, 256));
    EXPECT_GT(run(/*sibling_is_default=*/true, 4096),
              run(/*sibling_is_default=*/true, 256));
}

TEST_F(SegmentResourceEstimatorTest,
       VectorArrayMixedOrderDefaultSiblingDoesNotSkipRaw) {
    auto make_request = [](int64_t vec_mem) {
        proto::cgo::BatchLoadResourceRequest request;
        auto* seg = request.add_segments();
        seg->set_storage_version(3);
        seg->set_has_manifest(true);

        auto* schema = seg->mutable_schema();
        auto* sib = schema->add_fields();
        sib->set_fieldid(101);
        sib->set_name("items[tag]");
        sib->set_data_type(proto::schema::Array);
        sib->set_element_type(proto::schema::Int64);
        auto* vec = schema->add_fields();
        vec->set_fieldid(102);
        vec->set_name("items[emb]");
        vec->set_data_type(proto::schema::ArrayOfVector);
        vec->set_element_type(proto::schema::FloatVector);
        auto* dim = vec->add_type_params();
        dim->set_key("dim");
        dim->set_value("4");

        // Place ARRAY sibling at field_index=0 BEFORE real VECTOR_ARRAY at
        // field_index=1 to verify defaults_by_field_index is order-independent.
        auto add_field_log = [&](int64_t fid, int64_t mem) {
            auto* f = seg->add_fields();
            f->set_fieldid(fid);
            auto* log = f->add_binlogs();
            log->set_memory_size(mem);
            log->set_log_size(mem);
            log->set_entries_num(10);
        };
        add_field_log(101, 200);
        add_field_log(102, vec_mem);

        auto* idx = seg->add_indexes();
        *idx->mutable_field() = *vec;
        idx->set_index_file_size(128);
        idx->set_index_engine_version(
            knowhere::Version::GetCurrentVersion().VersionNumber());
        idx->set_num_rows(10);
        (*idx->mutable_index_params())["index_type"] = "HNSW";
        (*idx->mutable_index_params())["metric_type"] = "MAX_SIM";
        return request;
    };

    const std::array<int, 1> default_at_front{0};
    const auto with_default_zero =
        EstimateSegmentResourcesWithDefaultFieldIndicesForTesting(
            make_request(0), default_at_front)[0];
    const auto with_default_large =
        EstimateSegmentResourcesWithDefaultFieldIndicesForTesting(
            make_request(4096), default_at_front)[0];
    EXPECT_GT(with_default_large.final_memory_bytes,
              with_default_zero.final_memory_bytes);

    const auto with_live_zero =
        EstimateSegmentResourcesWithDefaultFieldIndicesForTesting(
            make_request(0), {})[0];
    const auto with_live_large =
        EstimateSegmentResourcesWithDefaultFieldIndicesForTesting(
            make_request(4096), {})[0];
    EXPECT_EQ(with_live_large.final_memory_bytes,
              with_live_zero.final_memory_bytes);
}

}  // namespace
}  // namespace milvus::segcore
