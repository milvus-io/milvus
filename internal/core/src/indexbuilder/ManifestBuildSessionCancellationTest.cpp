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
#include <dlfcn.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <map>
#include <optional>
#include <string>
#include <tuple>

#include "folly/ScopeGuard.h"
#include "index/PackedIndexLoad.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "indexbuilder/index_c.h"
#include "indexbuilder/test_utils/SourceBuildTestUtils.h"
#include "milvus-storage/column_groups.h"
#include "milvus-storage/transaction/transaction.h"
#include "milvus-storage/writer.h"
#include "segcore/segment_c.h"
#include "storage/loon_ffi/util.h"

namespace milvus::indexbuilder::test {
namespace {

class ManifestNativeCancellationTest
    : public SourceBuildTest,
      public testing::WithParamInterface<std::tuple<const char*, bool>> {
 protected:
    static constexpr int64_t kRows = 1024;

    // Use a real writer/transaction and the production manifest adapter.
    void
    PrepareManifest() {
        base_ = directory_->Path() + "/manifest-input";
        const auto schema =
            arrow::schema({arrow::field("100", arrow::int64(), false)});
        auto properties = std::make_shared<milvus_storage::api::Properties>();
        const auto set = [&](const char* key, const char* value) {
            milvus_storage::api::SetValue(*properties, key, value);
        };
        set(PROPERTY_FS_STORAGE_TYPE, LOON_FS_TYPE_LOCAL);
        set(PROPERTY_FS_ROOT_PATH, kLoonLocalFSRootPath);
        set(PROPERTY_WRITER_POLICY, LOON_COLUMN_GROUP_POLICY_SCHEMA_BASED);
        set(PROPERTY_WRITER_SCHEMA_BASE_PATTERNS, "100");
        set(PROPERTY_WRITER_FORMAT, LOON_FORMAT_PARQUET);
        auto policy =
            milvus_storage::api::ColumnGroupPolicy::create_column_group_policy(
                properties, schema);
        ASSERT_TRUE(policy.ok()) << policy.status().ToString();
        auto writer = milvus_storage::api::Writer::create(
            base_, schema, std::move(policy).ValueOrDie(), properties);
        arrow::Int64Builder values;
        for (int64_t row = 0; row < kRows; ++row)
            ASSERT_TRUE(values.Append(row).ok());
        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(values.Finish(&array).ok());
        ASSERT_TRUE(
            writer->write(arrow::RecordBatch::Make(schema, kRows, {array}))
                .ok());
        auto closed = writer->close();
        ASSERT_TRUE(closed.ok()) << closed.status().ToString();
        const auto groups = std::move(closed).ValueOrDie();
        ASSERT_EQ(groups->size(), 1);
        ASSERT_EQ(groups->at(0)->files.size(), 1);
        data_file_ = groups->at(0)->files[0].path;
        ASSERT_TRUE(std::filesystem::exists(data_file_));
        auto fs =
            milvus_storage::FilesystemCache::getInstance().get(properties);
        ASSERT_TRUE(fs.ok()) << fs.status().ToString();
        auto transaction = milvus_storage::api::transaction::Transaction::Open(
            fs.ValueOrDie(), base_);
        ASSERT_TRUE(transaction.ok()) << transaction.status().ToString();
        transaction.ValueOrDie()->AppendFiles(*groups);
        auto committed = transaction.ValueOrDie()->Commit();
        ASSERT_TRUE(committed.ok()) << committed.status().ToString();

        proto::indexcgo::BuildIndexInfo info;
        info.set_collectionid(1);
        info.set_partitionid(2);
        info.set_segmentid(3);
        info.set_buildid(1000);
        info.set_index_version(1);
        info.set_num_rows(kRows);
        info.set_dim(1);
        info.set_current_scalar_index_version(6);
        info.set_storage_version(STORAGE_V3);
        info.set_manifest(
            Config{{"base_path", base_}, {"ver", committed.ValueOrDie()}}
                .dump());
        auto* field = info.mutable_field_schema();
        field->set_fieldid(100);
        field->set_name("values");
        field->set_data_type(proto::schema::DataType::Int64);
        auto* type = info.add_index_params();
        type->set_key(index::INDEX_TYPE);
        type->set_value(index::INVERTED_INDEX_TYPE);
        auto* mode = info.add_index_params();
        mode->set_key(index::AVOCET_BUILD_MODE);
        mode->set_value(std::get<0>(GetParam()));
        auto* config = info.mutable_storage_config();
        config->set_storage_type("local");
        config->set_root_path(directory_->Path());
        prepared_.emplace(AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex));
        ASSERT_TRUE(std::holds_alternative<ManifestBuildSource>(
            prepared_->request.source));
        ASSERT_NE(prepared_->file_manager_context.loon_ffi_properties, nullptr);
        staging_ =
            storage::LocalDirectory::CreateOwned(directory_->Path(),
                                                 "manifest-cancel-XXXXXX",
                                                 "manifest cancellation");
        prepared_->request.staging_parent = staging_->Path();
        prepared_->request.params["local_dir"] = staging_->Path();
        prepared_->request.params["num_rows"] = kRows;
        prepared_->request.params["nullable"] = false;
    }

    // Inspect the C status directly; the native entry returns the same category.
    ErrorCode
    Load(BuildSession& session,
         const folly::CancellationToken& token,
         CLoadCancellationSource source) const {
        if (std::get<1>(GetParam())) {
            const auto status = LoadIndexDataWithCancellation(&session, source);
            const auto free = folly::makeGuard([&] {
                if (status.error_code != Success)
                    std::free(const_cast<char*>(status.error_msg));
            });
            return static_cast<ErrorCode>(status.error_code);
        }
        try {
            session.LoadData(token);
            return Success;
        } catch (const SegcoreError& error) {
            return error.get_error_code();
        }
    }

    // These small fixture snapshots compare contents, including the manifest.
    auto
    InputFiles() const {
        std::map<std::string, std::string> contents;
        for (const auto& entry :
             std::filesystem::recursive_directory_iterator(base_)) {
            if (!entry.is_regular_file())
                continue;
            std::ifstream file(entry.path(), std::ios::binary);
            contents.emplace(
                entry.path().string(),
                std::string(std::istreambuf_iterator<char>(file), {}));
        }
        return contents;
    }

    // Count only this fixture's source descriptor, not process-wide allocator state.
    size_t
    SourceDescriptors() const {
        size_t count = 0;
#ifdef __linux__
        for (const auto& entry :
             std::filesystem::directory_iterator("/proc/self/fd")) {
            std::error_code error;
            const auto path =
                std::filesystem::read_symlink(entry.path(), error);
            if (!error && path == data_file_)
                ++count;
        }
#endif
        return count;
    }

    void
    CheckFailed(BuildSession& session) {
        EXPECT_THROW(session.LoadData(), SegcoreError);
        EXPECT_THROW(session.TryReserveBuild(), SegcoreError);
        EXPECT_THROW(session.Build(), SegcoreError);
        EXPECT_THROW(session.Publish(), SegcoreError);
        EXPECT_TRUE(std::filesystem::is_empty(staging_->Path()));
    }

    // Verify the rebuilt artifact through the production loader and both cache backings.
    void
    BuildAndCheck(BuildSession& session) {
        session.Build();
        const auto stats = session.Publish();
        ASSERT_EQ(stats.Files().size(), 1);
        const auto source = index::InspectPackedIndexFile(
            {stats.Files()[0].file_name},
            prepared_->file_manager_context,
            prepared_->request.output.storage_namespace,
            nullptr,
            6);
        EXPECT_EQ(source.Metadata().at("inverted_engine"), "avocet");
        EXPECT_EQ(source.Metadata().at(index::SCALAR_INDEX_ENGINE_VERSION), 6);
        for (const bool mmap : {false, true}) {
            const auto reader = Open(*prepared_, stats, mmap);
            const auto* predicate =
                dynamic_cast<const index::IScalarPredicateReader<int64_t>*>(
                    reader.get());
            ASSERT_NE(predicate, nullptr);
            for (int64_t row = 0; row < kRows; ++row) {
                const auto hits = predicate->In(1, &row);
                ASSERT_EQ(hits.size(), kRows);
                ASSERT_EQ(hits.count(), 1);
                ASSERT_TRUE(hits[row]);
            }
        }
        EXPECT_TRUE(std::filesystem::is_empty(staging_->Path()));
    }

    void
    PausedRead(bool cancel) {
        if (!std::getenv("AVOCET_MANIFEST_CANCEL_PROBE"))
            GTEST_SKIP() << "requires standalone Linux manifest read probe";
        const auto arm = reinterpret_cast<bool (*)(const char*)>(
            dlsym(RTLD_DEFAULT, "AvocetManifestReadArm"));
        const auto wait = reinterpret_cast<bool (*)()>(
            dlsym(RTLD_DEFAULT, "AvocetManifestReadWait"));
        const auto release = reinterpret_cast<void (*)()>(
            dlsym(RTLD_DEFAULT, "AvocetManifestReadRelease"));
        const auto disarm = reinterpret_cast<size_t (*)()>(
            dlsym(RTLD_DEFAULT, "AvocetManifestReadDisarm"));
        ASSERT_NE(arm, nullptr);
        ASSERT_NE(wait, nullptr);
        ASSERT_NE(release, nullptr);
        ASSERT_NE(disarm, nullptr);
        ASSERT_NO_FATAL_FAILURE(PrepareManifest());
        const auto input = InputFiles();
        const auto descriptors = SourceDescriptors();
        BuildSession session(prepared_->request,
                             prepared_->file_manager_context);
        folly::CancellationSource cancellation;
        const auto source = NewLoadCancellationSource();
        const auto free_source =
            folly::makeGuard([&] { ReleaseLoadCancellationSource(source); });
        ASSERT_TRUE(arm(data_file_.c_str()));
        const auto reset = folly::makeGuard([&] { EXPECT_EQ(disarm(), 0); });
        auto pending = std::async(std::launch::async, [&] {
            return Load(session, cancellation.getToken(), source);
        });
        const auto drain = folly::makeGuard([&] {
            release();
            if (pending.valid())
                pending.wait();
        });
        ASSERT_TRUE(wait());
        EXPECT_GT(SourceDescriptors(), descriptors);
        if (cancel) {
            cancellation.requestCancellation();
            CancelLoadCancellationSource(source);
        }
        EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(50)),
                  std::future_status::timeout);
        release();
        EXPECT_EQ(pending.get(), cancel ? FollyCancel : Success);
        EXPECT_EQ(disarm(), 0);
        EXPECT_EQ(SourceDescriptors(), descriptors);
        EXPECT_EQ(InputFiles(), input);
        if (cancel) {
            CheckFailed(session);
            BuildSession retry(prepared_->request,
                               prepared_->file_manager_context);
            ASSERT_EQ(Load(retry, {}, nullptr), Success);
            ASSERT_NO_FATAL_FAILURE(BuildAndCheck(retry));
        } else {
            ASSERT_NO_FATAL_FAILURE(BuildAndCheck(session));
        }
        EXPECT_EQ(InputFiles(), input);
    }

    std::string base_;
    std::string data_file_;
    std::optional<PreparedBuild> prepared_;
    std::shared_ptr<storage::LocalDirectory> staging_;
};

TEST_P(ManifestNativeCancellationTest, RoundTrip) {
    ASSERT_NO_FATAL_FAILURE(PrepareManifest());
    const auto input = InputFiles();
    BuildSession session(prepared_->request, prepared_->file_manager_context);
    ASSERT_EQ(Load(session, {}, nullptr), Success);
    ASSERT_NO_FATAL_FAILURE(BuildAndCheck(session));
    EXPECT_EQ(InputFiles(), input);
}

TEST_P(ManifestNativeCancellationTest, PrecancelCannotPublish) {
    ASSERT_NO_FATAL_FAILURE(PrepareManifest());
    const auto input = InputFiles();
    BuildSession session(prepared_->request, prepared_->file_manager_context);
    folly::CancellationSource cancellation;
    cancellation.requestCancellation();
    const auto source = NewLoadCancellationSource();
    const auto free =
        folly::makeGuard([&] { ReleaseLoadCancellationSource(source); });
    CancelLoadCancellationSource(source);
    EXPECT_EQ(Load(session, cancellation.getToken(), source), FollyCancel);
    CheckFailed(session);
    EXPECT_EQ(InputFiles(), input);
    BuildSession retry(prepared_->request, prepared_->file_manager_context);
    ASSERT_EQ(Load(retry, {}, nullptr), Success);
    ASSERT_NO_FATAL_FAILURE(BuildAndCheck(retry));
}

TEST_P(ManifestNativeCancellationTest, PausedReadCancelsAndRebuilds) {
    PausedRead(true);
}

TEST_P(ManifestNativeCancellationTest, PausedReadCompletesWithoutCancellation) {
    PausedRead(false);
}

INSTANTIATE_TEST_SUITE_P(Avocet,
                         ManifestNativeCancellationTest,
                         testing::Combine(
                             ::testing::ValuesIn(
                                 milvus::index::test::AvocetTestBackendIds()),
                             testing::Bool()),
                         [](const auto& info) {
                             return std::string(std::get<0>(info.param)) +
                                    (std::get<1>(info.param) ? "Capi" : "Cpp");
                         });
}  // namespace
}  // namespace milvus::indexbuilder::test
