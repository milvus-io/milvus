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
#include <algorithm>
#include <cstdlib>
#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "arrow/c/abi.h"
#include "arrow/record_batch.h"
#include "arrow/result.h"
#include "common/CGoCatch.h"
#include "common/EasyAssert.h"
#include "common/type_c.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/common/arrow_util.h"
#include "parquet/arrow/reader.h"
#include "milvus-storage/ffi_c.h"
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

// A zero-initialized ArrowSchema requests discovery for one self-described file.
// The same argument returns its schema and footer metadata to the caller.
arrow::Result<std::shared_ptr<arrow::Schema>>
ReaderSchema(struct ArrowSchema* schema,
             const milvus_storage::ArrowFileSystemPtr& fs,
             const std::vector<std::string>& paths,
             const parquet::ReaderProperties& properties,
             bool eager_prebuffer) {
    if (schema->release != nullptr) {
        return arrow::ImportSchema(schema);
    }
    if (paths.size() != 1) {
        return arrow::Status::Invalid(
            "schema discovery requires one packed file");
    }
    ARROW_ASSIGN_OR_RAISE(
        auto file,
        milvus_storage::MakeArrowFileReader(
            *fs,
            paths[0],
            properties,
            milvus::storage::GetArrowReaderProperties(eager_prebuffer)));
    std::shared_ptr<arrow::Schema> stored;
    ARROW_RETURN_NOT_OK(file->GetSchema(&stored));
    stored = stored->WithMetadata(
        file->parquet_reader()->metadata()->key_value_metadata());
    ARROW_RETURN_NOT_OK(arrow::ExportSchema(*stored, schema));
    return stored;
}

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
        auto reader_properties =
            milvus::storage::GetReaderProperties(c_plugin_context);
        auto schema_result = ReaderSchema(
            schema, trueFs, truePaths, reader_properties, eager_prebuffer);
        if (!schema_result.ok()) {
            auto error = milvus_storage::ToSegcoreError(schema_result.status());
            return milvus::FailureCStatus(&error);
        }
        auto trueSchema = schema_result.ValueUnsafe();

        auto result = milvus_storage::PackedRecordBatchReader::Make(
            trueFs,
            truePaths,
            trueSchema,
            buffer_size,
            reader_properties,
            milvus::storage::GetArrowReaderProperties(eager_prebuffer));
        if (!result.ok()) {
            auto error = milvus_storage::ToSegcoreError(result.status());
            return milvus::FailureCStatus(&error);
        }
        *c_packed_reader = result.MoveValueUnsafe().release();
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
        auto reader_properties =
            milvus::storage::GetReaderProperties(c_plugin_context);
        auto schema_result = ReaderSchema(
            schema, trueFs, truePaths, reader_properties, eager_prebuffer);
        if (!schema_result.ok()) {
            auto error = milvus_storage::ToSegcoreError(schema_result.status());
            return milvus::FailureCStatus(&error);
        }
        auto trueSchema = schema_result.ValueUnsafe();

        auto result = milvus_storage::PackedRecordBatchReader::Make(
            trueFs,
            truePaths,
            trueSchema,
            buffer_size,
            reader_properties,
            milvus::storage::GetArrowReaderProperties(eager_prebuffer));
        if (!result.ok()) {
            auto error = milvus_storage::ToSegcoreError(result.status());
            return milvus::FailureCStatus(&error);
        }
        *c_packed_reader = result.MoveValueUnsafe().release();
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
        auto reader_properties =
            milvus::storage::GetReaderProperties(c_plugin_context);
        auto schema_result = ReaderSchema(
            schema, trueFs, truePaths, reader_properties, eager_prebuffer);
        if (!schema_result.ok()) {
            auto error = milvus_storage::ToSegcoreError(schema_result.status());
            return milvus::FailureCStatus(&error);
        }
        auto trueSchema = schema_result.ValueUnsafe();

        auto result = milvus_storage::PackedRecordBatchReader::Make(
            trueFs,
            truePaths,
            trueSchema,
            buffer_size,
            reader_properties,
            milvus::storage::GetArrowReaderProperties(eager_prebuffer));
        if (!result.ok()) {
            auto error = milvus_storage::ToSegcoreError(result.status());
            return milvus::FailureCStatus(&error);
        }
        *c_packed_reader = result.MoveValueUnsafe().release();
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
            static_cast<milvus_storage::PackedRecordBatchReader*>(
                c_packed_reader);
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
            static_cast<milvus_storage::PackedRecordBatchReader*>(
                c_packed_reader);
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
