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

#include "common/StorageTrace.h"

#include <arrow/util/io_util.h>
#include <folly/OperationCancelled.h>
#include <folly/ScopeGuard.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/futures/Future.h>
#include <gtest/gtest.h>
#include <opentelemetry/trace/provider.h>

#include <array>
#include <string>

#include "milvus-storage/filesystem/fs.h"

namespace milvus::tracer {
namespace {

TEST(StorageTraceTest, CopiesAndValidatesBorrowedIDs) {
    std::array<uint8_t, 16> trace_id{1};
    std::array<uint8_t, 8> span_id{2};
    CTraceContext source{trace_id.data(), span_id.data(), 1};
    auto parent = CopyTraceContext(source);
    trace_id.fill(0);
    EXPECT_FALSE(CopyTraceContext(source).HasValue());
    span_id.fill(0);
    trace_id[0] = 3;
    EXPECT_FALSE(CopyTraceContext(source).HasValue());
    EXPECT_FALSE(CopyTraceContext({trace_id.data(), nullptr, 1}).HasValue());
    EXPECT_FALSE(CopyTraceContext({}).HasValue());
    EXPECT_TRUE(parent.HasValue());
    EXPECT_EQ(parent.trace_id[0], 1);
    EXPECT_EQ(parent.span_id[0], 2);
    EXPECT_EQ(parent.trace_flags, 1);
}

auto
RestoreTracing() {
    return folly::makeGuard([previous = trace::Provider::GetTracerProvider(),
                             enabled = IsTraceEnabled()] {
        milvus_storage::tracing::SetTracerProvider(nullptr);
        TraceConfig original{};
        original.exporter = enabled ? "stdout" : "noop";
        initTelemetry(original);
        trace::Provider::SetTracerProvider(previous);
    });
}

TEST(StorageTraceTest, UnparentedWorkerRestoresTemporaryRootAcrossDisable) {
    auto restore = RestoreTracing();
    TraceConfig config{};
    config.exporter = "stdout";
    ConfigureTrace(config);
    folly::RequestContextScopeGuard no_context(nullptr);
    folly::CPUThreadPoolExecutor pool(1);
    folly::via(&pool, [] {
        EXPECT_EQ(folly::RequestContext::try_get(), nullptr);
        StorageTrace scope("unparented", {});
        AutoSpan temporary("Retrieve", GetRootSpan(), true);
        EXPECT_TRUE(temporary.GetSpan()->GetContext().IsValid());
        ConfigureTrace({});
    }).get();
    EXPECT_TRUE(folly::via(&pool, [] { return GetTraceID().empty(); }).get());
    ConfigureTrace(config);
    folly::via(&pool, [] {
        EXPECT_FALSE(GetRootSpan());
        StorageTrace next("unparented", {});
        EXPECT_TRUE(GetTraceID().empty());
    }).get();
}

TEST(StorageTraceTest, WorkerRestoresParentAcrossCancellationAndDisable) {
    auto restore = RestoreTracing();
    TraceConfig config{};
    config.exporter = "stdout";
    ConfigureTrace(config);

    auto dir = arrow::internal::TemporaryDir::Make("storage-trace-");
    ASSERT_TRUE(dir.ok());
    milvus_storage::ArrowFileSystemConfig local;
    local.root_path = (*dir)->path().ToString();
    auto fs = milvus_storage::CreateArrowFileSystem(local);
    ASSERT_TRUE(fs.ok());
    std::array<uint8_t, 16> trace_id{1};
    std::array<uint8_t, 8> span_id{2};
    auto parent = CopyTraceContext({trace_id.data(), span_id.data(), 1});
    folly::CPUThreadPoolExecutor pool(1);
    auto open = [&] { return (*fs)->OpenInputFile("missing").ok(); };

    testing::internal::CaptureStdout();
    auto restore_stdout =
        folly::makeGuard([] { testing::internal::GetCapturedStdout(); });
    std::string root_id;
    {
        StorageTrace root("outer", parent);
        const auto context = root.Span()->GetContext();
        ASSERT_TRUE(context.IsSampled());
        root_id = BytesToHexStr(context.span_id().Id().data(), span_id.size());
        {
            StorageTrace nested("missing-parent", {});
            EXPECT_FALSE(open());
        }
        EXPECT_EQ(GetRootSpan(), root.Span());
        // Exercise the actual Folly handoff, including masking on a reused
        // worker, exception unwinding, and restoration of the caller's parent.
        folly::via(&pool, [&] {
            try {
                StorageTrace masked("missing-parent", {});
                EXPECT_FALSE(open());
                throw folly::OperationCancelled();
            } catch (const folly::OperationCancelled&) {
            }
            EXPECT_FALSE(open());
        }).get();
        auto unsampled = parent;
        unsampled.trace_flags = 0;
        folly::via(&pool, [&] {
            StorageTrace scope("unsampled", unsampled);
            auto context = scope.Span()->GetContext();
            EXPECT_TRUE(context.IsValid());
            EXPECT_FALSE(context.trace_flags().IsSampled());
            EXPECT_FALSE(open());
        }).get();
    }
    EXPECT_FALSE(folly::via(&pool, open).get());
    folly::via(&pool, [&] {
        StorageTrace scope("before-disable", parent);
        EXPECT_EQ(GetRootSpan(), scope.Span());
        ConfigureTrace({});
    }).get();
    EXPECT_FALSE(IsTraceEnabled());
    EXPECT_TRUE(folly::via(&pool, [] { return GetTraceID().empty(); }).get());
    ConfigureTrace(config);
    EXPECT_FALSE(folly::via(&pool, [] { return GetRootSpan(); }).get());
    ConfigureTrace({});
    {
        StorageTrace disabled("disabled", parent);
        EXPECT_FALSE(open());
    }
    auto output = testing::internal::GetCapturedStdout();
    restore_stdout.dismiss();
    auto first = output.find("storage.fs.open");
    ASSERT_NE(first, std::string::npos) << output;
    EXPECT_EQ(output.find("storage.fs.open", first + 1), std::string::npos);
    // The native span ID must also appear as the filesystem span's parent.
    ASSERT_NE(output.find(root_id), std::string::npos) << output;
    EXPECT_NE(output.find(root_id, output.find(root_id) + 1), std::string::npos)
        << output;
    EXPECT_NE(output.find("01000000000000000000000000000000"),
              std::string::npos);
    EXPECT_NE(output.find("outer"), std::string::npos);
    EXPECT_EQ(output.find("missing-parent"), std::string::npos);
    EXPECT_EQ(output.find("unsampled"), std::string::npos);
    EXPECT_EQ(output.find("disabled"), std::string::npos);
}

}  // namespace
}  // namespace milvus::tracer
