// Copyright 2023 Zilliz
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "segcore/packed_reader_c.h"
#include "segcore/default_fs.h"

#include <arrow/c/bridge.h>
#include <arrow/status.h>
#include <arrow/table.h>
#include <algorithm>
#include <cstdlib>
#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "arrow/c/abi.h"
#include "arrow/record_batch.h"
#include "arrow/result.h"
#include "common/CGoCatch.h"
#include "common/EasyAssert.h"
#include "common/type_c.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/ffi_c.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "milvus-storage/packed/reader.h"
#include "milvus-storage/properties.h"
#include "monitor/scope_metric.h"
#include "storage/KeyRetriever.h"
#include "storage/PluginLoader.h"
#include "storage/Util.h"
#include "storage/loon_ffi/util.h"
#include "storage/plugin/PluginInterface.h"
#include "storage/StatusToErrorCode.h"

namespace {

arrow::Result<std::shared_ptr<const milvus_storage::api::Properties>>
ConvertLoonProperties(const LoonProperties* properties) {
    if (properties == nullptr) {
        return arrow::Status::Invalid("properties is null");
    }
    std::shared_ptr<const milvus_storage::api::Properties> converted;
    auto opt = milvus_storage::api::ConvertFFIProperties(converted, properties);
    if (opt != std::nullopt) {
        return arrow::Status::Invalid("failed to parse properties: ", *opt);
    }
    return converted;
}

milvus_storage::ArrowFileSystemPtr
GetFsFromStorageConfig(const CStorageConfig& c_storage_config) {
    return milvus::storage::InitArrowFileSystem(
        MakeStorageProperties(c_storage_config));
}

// Reads one file by its own schema and row groups. The footer also lists the
// other files of the same write, but they are not needed here.
class PackedColumnReader final : public arrow::RecordBatchReader {
 public:
    PackedColumnReader(std::shared_ptr<milvus_storage::FileRowGroupReader> file,
                       int row_groups)
        : file_(std::move(file)), remaining_(row_groups) {
    }

    std::shared_ptr<arrow::Schema>
    schema() const override {
        return file_->schema();
    }

    arrow::Status
    ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
        while (true) {
            if (batches_) {
                ARROW_RETURN_NOT_OK(batches_->ReadNext(out));
                if (*out) {
                    return arrow::Status::OK();
                }
                batches_.reset();
            }
            if (remaining_ == 0) {
                out->reset();
                return arrow::Status::OK();
            }
            std::shared_ptr<arrow::Table> table;
            ARROW_RETURN_NOT_OK(file_->ReadNextRowGroup(&table));
            if (!table) {
                return arrow::Status::Invalid("Missing packed row group");
            }
            --remaining_;
            // The footer metadata grows with the file, and every exported batch
            // would carry a copy of it.
            batches_ = std::make_unique<arrow::TableBatchReader>(
                table->ReplaceSchemaMetadata(nullptr));
            batches_->set_chunksize(milvus_storage::DEFAULT_READ_BATCH_SIZE);
        }
    }

    arrow::Status
    Close() override {
        batches_.reset();
        return file_->Close();
    }

 private:
    std::shared_ptr<milvus_storage::FileRowGroupReader> file_;
    int remaining_;
    std::unique_ptr<arrow::TableBatchReader> batches_;
};

}  // namespace

CStatus
NewPackedReaderWithStorageConfig(char** paths,
                                 int64_t num_paths,
                                 struct ArrowSchema* schema,
                                 const int64_t buffer_size,
                                 const bool eager_prebuffer,
                                 CStorageConfig c_storage_config,
                                 CPackedReader* c_packed_reader,
                                 CPluginContext* c_plugin_context) {
    SCOPE_CGO_CALL_METRIC();

    try {
        auto truePaths = std::vector<std::string>(paths, paths + num_paths);

        auto trueFs = GetFsFromStorageConfig(c_storage_config);
        if (!trueFs) {
            return milvus::FailureCStatus(
                milvus::ErrorCode::FileReadFailed,
                "[StorageV2] Failed to get filesystem");
        }
        auto schema_result = arrow::ImportSchema(schema);
        if (!schema_result.ok()) {
            // A malformed C-ABI schema from the Go side; ValueOrDie would
            // abort the process instead of returning a classified status.
            ThrowInfo(
                milvus::storage::ArrowStatusToErrorCode(schema_result.status()),
                "failed to import arrow schema: {}",
                schema_result.status().ToString());
        }
        auto trueSchema = schema_result.ValueUnsafe();
        auto reader_properties =
            milvus::storage::GetReaderProperties(c_plugin_context);

        auto reader = std::make_unique<milvus_storage::PackedRecordBatchReader>(
            trueFs,
            truePaths,
            trueSchema,
            buffer_size,
            reader_properties,
            milvus::storage::GetArrowReaderProperties(eager_prebuffer));
        *c_packed_reader =
            static_cast<arrow::RecordBatchReader*>(reader.release());
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
NewPackedReaderWithProperties(char** paths,
                              int64_t num_paths,
                              struct ArrowSchema* schema,
                              const int64_t buffer_size,
                              const bool eager_prebuffer,
                              const LoonProperties* c_properties,
                              const char* filesystem_path,
                              CPackedReader* c_packed_reader,
                              CPluginContext* c_plugin_context) {
    SCOPE_CGO_CALL_METRIC();

    try {
        auto truePaths = std::vector<std::string>(paths, paths + num_paths);
        auto properties_result = ConvertLoonProperties(c_properties);
        if (!properties_result.ok()) {
            return milvus::FailureCStatus(
                milvus::ErrorCode::FileReadFailed,
                properties_result.status().ToString());
        }
        auto properties = properties_result.ValueOrDie();
        auto fs_result = milvus_storage::FilesystemCache::getInstance().get(
            properties, filesystem_path != nullptr ? filesystem_path : "");
        if (!fs_result.ok()) {
            auto error = milvus_storage::ToSegcoreError(fs_result.status());
            return milvus::FailureCStatus(&error);
        }
        auto trueFs = fs_result.ValueOrDie();
        auto schema_result = arrow::ImportSchema(schema);
        if (!schema_result.ok()) {
            // A malformed C-ABI schema from the Go side; ValueOrDie would
            // abort the process instead of returning a classified status.
            ThrowInfo(
                milvus::storage::ArrowStatusToErrorCode(schema_result.status()),
                "failed to import arrow schema: {}",
                schema_result.status().ToString());
        }
        auto trueSchema = schema_result.ValueUnsafe();
        auto reader_properties =
            milvus::storage::GetReaderProperties(c_plugin_context);

        auto reader = std::make_unique<milvus_storage::PackedRecordBatchReader>(
            trueFs,
            truePaths,
            trueSchema,
            buffer_size,
            reader_properties,
            milvus::storage::GetArrowReaderProperties(eager_prebuffer));
        *c_packed_reader =
            static_cast<arrow::RecordBatchReader*>(reader.release());
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
NewPackedReader(char** paths,
                int64_t num_paths,
                struct ArrowSchema* schema,
                const int64_t buffer_size,
                const bool eager_prebuffer,
                CPackedReader* c_packed_reader,
                CPluginContext* c_plugin_context) {
    SCOPE_CGO_CALL_METRIC();

    try {
        auto truePaths = std::vector<std::string>(paths, paths + num_paths);
        auto trueFs = milvus::segcore::GetDefaultArrowFileSystem();
        if (!trueFs) {
            return milvus::FailureCStatus(
                milvus::ErrorCode::FileReadFailed,
                "[StorageV2] Failed to get filesystem");
        }
        auto schema_result = arrow::ImportSchema(schema);
        if (!schema_result.ok()) {
            // A malformed C-ABI schema from the Go side; ValueOrDie would
            // abort the process instead of returning a classified status.
            ThrowInfo(
                milvus::storage::ArrowStatusToErrorCode(schema_result.status()),
                "failed to import arrow schema: {}",
                schema_result.status().ToString());
        }
        auto trueSchema = schema_result.ValueUnsafe();

        auto reader_properties =
            milvus::storage::GetReaderProperties(c_plugin_context);

        auto reader = std::make_unique<milvus_storage::PackedRecordBatchReader>(
            trueFs,
            truePaths,
            trueSchema,
            buffer_size,
            reader_properties,
            milvus::storage::GetArrowReaderProperties(eager_prebuffer));
        *c_packed_reader =
            static_cast<arrow::RecordBatchReader*>(reader.release());
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
ReadNext(CPackedReader c_packed_reader,
         struct ArrowArray* out_array,
         struct ArrowSchema* out_schema) {
    SCOPE_CGO_CALL_METRIC();

    *out_array = {};
    *out_schema = {};

    try {
        auto packed_reader =
            static_cast<arrow::RecordBatchReader*>(c_packed_reader);
        std::shared_ptr<arrow::RecordBatch> record_batch;
        auto status = packed_reader->ReadNext(&record_batch);
        if (!status.ok()) {
            auto error = milvus_storage::ToSegcoreError(status);
            return milvus::FailureCStatus(&error);
        }
        if (record_batch == nullptr) {
            // end of file
            return milvus::SuccessCStatus();
        }
        auto export_status =
            arrow::ExportRecordBatch(*record_batch, out_array, out_schema);
        if (!export_status.ok()) {
            return milvus::FailureCStatus(milvus::ErrorCode::FileReadFailed,
                                          export_status.ToString());
        }
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
CloseReader(CPackedReader c_packed_reader) {
    SCOPE_CGO_CALL_METRIC();

    try {
        auto packed_reader =
            static_cast<arrow::RecordBatchReader*>(c_packed_reader);
        packed_reader->Close();
        delete packed_reader;
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
GetPackedFileFieldIDs(char** paths,
                      int64_t num_paths,
                      const CStorageConfig* c_storage_config,
                      CPluginContext* c_plugin_context,
                      int64_t** field_ids,
                      int64_t** field_counts) {
    SCOPE_CGO_CALL_METRIC();

    *field_ids = nullptr;
    *field_counts = nullptr;
    try {
        auto fs = c_storage_config != nullptr
                      ? GetFsFromStorageConfig(*c_storage_config)
                      : milvus::segcore::GetDefaultArrowFileSystem();
        if (!fs) {
            return milvus::FailureCStatus(
                milvus::ErrorCode::FileReadFailed,
                "[StorageV2] Failed to get filesystem");
        }
        auto reader_properties =
            milvus::storage::GetReaderProperties(c_plugin_context);

        std::vector<int64_t> ids;
        std::vector<int64_t> counts;
        counts.reserve(num_paths);
        for (int64_t i = 0; i < num_paths; ++i) {
            auto file_ids = milvus::storage::GetPackedFileColumnFieldIDs(
                fs, paths[i], reader_properties);
            ids.insert(ids.end(), file_ids.begin(), file_ids.end());
            counts.push_back(static_cast<int64_t>(file_ids.size()));
        }

        auto* out_counts = static_cast<int64_t*>(
            std::malloc(sizeof(int64_t) * std::max<size_t>(counts.size(), 1)));
        auto* out_ids = static_cast<int64_t*>(
            std::malloc(sizeof(int64_t) * std::max<size_t>(ids.size(), 1)));
        if (out_counts == nullptr || out_ids == nullptr) {
            std::free(out_counts);
            std::free(out_ids);
            return milvus::FailureCStatus(milvus::ErrorCode::MemAllocateFailed,
                                          "failed to allocate field id output");
        }
        std::copy(counts.begin(), counts.end(), out_counts);
        std::copy(ids.begin(), ids.end(), out_ids);
        *field_counts = out_counts;
        *field_ids = out_ids;
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
NewPackedColumnReader(const char* path,
                      const CStorageConfig* config,
                      CPluginContext* plugin,
                      int64_t buffer_size,
                      bool eager_prebuffer,
                      CPackedReader* out) {
    SCOPE_CGO_CALL_METRIC();

    *out = nullptr;
    try {
        auto fs = config != nullptr
                      ? GetFsFromStorageConfig(*config)
                      : milvus::segcore::GetDefaultArrowFileSystem();
        if (!fs) {
            return milvus::FailureCStatus(
                milvus::ErrorCode::FileReadFailed,
                "[StorageV2] Failed to get filesystem");
        }
        auto result = milvus_storage::FileRowGroupReader::Make(
            fs,
            path,
            nullptr,
            buffer_size,
            milvus::storage::GetReaderProperties(plugin),
            milvus::storage::GetArrowReaderProperties(eager_prebuffer));
        if (!result.ok()) {
            auto error = milvus_storage::ToSegcoreError(result.status());
            return milvus::FailureCStatus(&error);
        }
        auto file = result.ValueOrDie();
        const auto row_groups = file->file_metadata()->num_row_groups();
        if (row_groups > 0) {
            auto status = file->SetRowGroupOffsetAndCount(0, row_groups);
            if (!status.ok()) {
                auto error = milvus_storage::ToSegcoreError(status);
                return milvus::FailureCStatus(&error);
            }
        }
        auto reader =
            std::make_unique<PackedColumnReader>(std::move(file), row_groups);
        *out = static_cast<arrow::RecordBatchReader*>(reader.release());
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}
