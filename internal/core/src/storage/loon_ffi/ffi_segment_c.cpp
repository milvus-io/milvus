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

#include "storage/loon_ffi/ffi_segment_c.h"

#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>

#include <cstdlib>
#include <cstring>
#include <exception>
#include <memory>
#include <new>
#include <string>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "milvus-storage/ffi_internal/arrow_import.h"
#include "milvus-storage/ffi_internal/bridge.h"
#include "milvus-storage/ffi_internal/result.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/properties.h"
#include "milvus-storage/segment/segment_reader.h"
#include "milvus-storage/segment/segment_writer.h"
#include "milvus-storage/transaction/transaction.h"
#include "storage/KeyRetriever.h"
#include "storage/loon_ffi/util.h"

namespace {

int
SegcoreErrorCodeToLoonCode(milvus::ErrorCode code) {
    switch (code) {
        case milvus::ErrorCode::InvalidParameter:
            return LOON_INVALID_ARGS;
        case milvus::ErrorCode::Unsupported:
            return LOON_NOT_SUPPORT;
        case milvus::ErrorCode::StorageTransientError:
            return LOON_TRANSIENT_SERVICE;
        default:
            return LOON_GOT_EXCEPTION;
    }
}

template <typename Fn>
LoonFFIResult
RunSegmentFFI(Fn&& fn) {
    try {
        return fn();
    } catch (const milvus::SegcoreError& e) {
        RETURN_ERROR(SegcoreErrorCodeToLoonCode(e.get_error_code()), e.what());
    } catch (const std::bad_alloc& e) {
        RETURN_ERROR(LOON_MEMORY_ERROR, e.what());
    } catch (const std::exception& e) {
        RETURN_ERROR(LOON_GOT_EXCEPTION, e.what());
    } catch (...) {
        RETURN_ERROR(LOON_GOT_EXCEPTION, "unknown exception");
    }
    RETURN_UNREACHABLE();
}

milvus_storage::KeyRetriever
MakePluginKeyRetriever(const CPluginContext* c_plugin_context) {
    if (c_plugin_context == nullptr) {
        return nullptr;
    }
    auto key_retriever =
        std::make_shared<milvus::storage::KeyRetriever>(c_plugin_context);
    return [key_retriever](const std::string& metadata) -> std::string {
        return key_retriever->GetKey(metadata);
    };
}

milvus_storage::segment::SegmentReaderConfig
ConvertReaderConfig(const LoonSegmentReaderConfig* config,
                    const milvus_storage::api::Properties& properties) {
    milvus_storage::segment::SegmentReaderConfig cpp_config;
    cpp_config.properties = properties;
    if (config->read_buffer_size > 0) {
        cpp_config.read_buffer_size =
            static_cast<size_t>(config->read_buffer_size);
    }
    for (size_t i = 0; i < config->num_lob_columns; i++) {
        const auto& tc = config->lob_columns[i];
        milvus_storage::lob_column::LobColumnConfig lob_config;
        lob_config.field_id = tc.field_id;
        if (tc.lob_base_path) {
            lob_config.lob_base_path = tc.lob_base_path;
        }
        lob_config.properties = properties;
        cpp_config.lob_columns[tc.field_id] = std::move(lob_config);
    }
    return cpp_config;
}

milvus_storage::segment::SegmentWriterConfig
ConvertWriterConfig(const LoonSegmentWriterConfig* config,
                    const milvus_storage::api::Properties& properties) {
    milvus_storage::segment::SegmentWriterConfig cpp_config;
    cpp_config.segment_path = config->segment_path;
    cpp_config.properties = properties;
    for (size_t i = 0; i < config->num_lob_columns; i++) {
        const auto& tc = config->lob_columns[i];
        milvus_storage::lob_column::LobColumnConfig lob_config;
        lob_config.field_id = tc.field_id;
        if (tc.lob_base_path) {
            lob_config.lob_base_path = tc.lob_base_path;
        }
        lob_config.inline_threshold =
            tc.inline_threshold > 0 ? tc.inline_threshold : 256;
        lob_config.max_lob_file_bytes = tc.max_lob_file_bytes > 0
                                            ? tc.max_lob_file_bytes
                                            : 64 * 1024 * 1024;
        lob_config.flush_threshold_bytes = tc.flush_threshold_bytes > 0
                                               ? tc.flush_threshold_bytes
                                               : 16 * 1024 * 1024;
        lob_config.rewrite_mode = tc.rewrite_mode;
        lob_config.properties = properties;
        cpp_config.lob_columns[tc.field_id] = std::move(lob_config);
    }
    return cpp_config;
}

}  // namespace

LoonFFIResult
OpenFFISegmentReader(const char* segment_path,
                     int64_t version,
                     struct ArrowSchema* schema_raw,
                     const char** needed_columns,
                     int64_t num_columns,
                     const LoonSegmentReaderConfig* config,
                     const LoonProperties* properties,
                     const CPluginContext* c_plugin_context,
                     CFFISegmentReader* out_handle) {
    if (!segment_path || !schema_raw || !config || !properties || !out_handle) {
        RETURN_ERROR(LOON_INVALID_ARGS,
                     "Invalid arguments: segment_path, schema_raw, config, "
                     "properties, and out_handle must not be null");
    }
    if (num_columns < 0 || (num_columns > 0 && !needed_columns)) {
        RETURN_ERROR(LOON_INVALID_ARGS,
                     "Invalid arguments: invalid needed_columns/num_columns");
    }
    if (config->num_lob_columns > 0 && !config->lob_columns) {
        RETURN_ERROR(LOON_INVALID_ARGS,
                     "Invalid arguments: lob_columns must not be null when "
                     "num_lob_columns > 0");
    }
    for (int64_t i = 0; i < num_columns; i++) {
        if (!needed_columns[i]) {
            RETURN_ERROR(LOON_INVALID_ARGS,
                         "Invalid arguments: needed_columns contains null");
        }
    }

    return RunSegmentFFI([&]() -> LoonFFIResult {
        milvus_storage::api::Properties props_map;
        if (auto opt = milvus_storage::api::ConvertFFIProperties(props_map,
                                                                 properties)) {
            RETURN_ERROR(LOON_INVALID_PROPERTIES,
                         "Failed to parse properties: ",
                         opt->c_str());
        }

        auto schema_result = arrow::ImportSchema(schema_raw);
        RETURN_ARROW_ERROR_IF(schema_result.status(),
                              LOON_ARROW_ERROR,
                              schema_result.status().ToString());
        auto schema = std::move(schema_result).ValueOrDie();

        SetReadBatchBytes(props_map, config->read_buffer_size);
        auto cpp_config = ConvertReaderConfig(config, props_map);
        cpp_config.key_retriever = MakePluginKeyRetriever(c_plugin_context);

        std::vector<std::string> columns;
        if (needed_columns && num_columns > 0) {
            columns.reserve(static_cast<size_t>(num_columns));
            for (int64_t i = 0; i < num_columns; i++) {
                columns.emplace_back(needed_columns[i]);
            }
        }

        auto fs_result = milvus_storage::FilesystemCache::getInstance().get(
            props_map, segment_path);
        RETURN_ARROW_ERROR_IF(fs_result.status(),
                              LOON_ARROW_ERROR,
                              fs_result.status().ToString());
        auto fs = std::move(fs_result).ValueOrDie();

        auto txn_result = milvus_storage::api::transaction::Transaction::Open(
            fs,
            segment_path,
            version,
            milvus_storage::api::transaction::FailResolver,
            1);
        RETURN_ARROW_ERROR_IF(txn_result.status(),
                              LOON_ARROW_ERROR,
                              txn_result.status().ToString());
        auto manifest_result = txn_result.ValueOrDie()->GetManifest();
        RETURN_ARROW_ERROR_IF(manifest_result.status(),
                              LOON_ARROW_ERROR,
                              manifest_result.status().ToString());

        auto reader_result = milvus_storage::segment::SegmentReader::Open(
            fs,
            std::move(manifest_result).ValueOrDie(),
            schema,
            columns,
            cpp_config);
        RETURN_ARROW_ERROR_IF(reader_result.status(),
                              LOON_ARROW_ERROR,
                              reader_result.status().ToString());

        *out_handle = static_cast<CFFISegmentReader>(
            std::move(reader_result).ValueOrDie().release());
        RETURN_SUCCESS();
    });
}

LoonFFIResult
GetFFISegmentReaderSchema(CFFISegmentReader handle,
                          struct ArrowSchema* out_schema) {
    if (!handle || !out_schema) {
        RETURN_ERROR(
            LOON_INVALID_ARGS,
            "Invalid arguments: handle and out_schema must not be null");
    }

    return RunSegmentFFI([&]() -> LoonFFIResult {
        auto* reader =
            static_cast<milvus_storage::segment::SegmentReader*>(handle);
        auto status = arrow::ExportSchema(*reader->schema(), out_schema);
        RETURN_ARROW_ERROR_IF(status, LOON_ARROW_ERROR, status.ToString());
        RETURN_SUCCESS();
    });
}

LoonFFIResult
ReadNextFFISegmentReader(CFFISegmentReader handle,
                         struct ArrowArray* out_array,
                         bool* out_eof) {
    if (!handle || !out_array || !out_eof) {
        RETURN_ERROR(LOON_INVALID_ARGS,
                     "Invalid arguments: handle, out_array, and out_eof must "
                     "not be null");
    }

    return RunSegmentFFI([&]() -> LoonFFIResult {
        *out_eof = false;
        auto* reader =
            static_cast<milvus_storage::segment::SegmentReader*>(handle);
        std::shared_ptr<arrow::RecordBatch> batch;
        auto status = reader->ReadNext(&batch);
        RETURN_ARROW_ERROR_IF(status, LOON_ARROW_ERROR, status.ToString());
        if (batch == nullptr) {
            *out_eof = true;
            RETURN_SUCCESS();
        }
        status = arrow::ExportRecordBatch(*batch, out_array);
        RETURN_ARROW_ERROR_IF(status, LOON_ARROW_ERROR, status.ToString());
        RETURN_SUCCESS();
    });
}

void
CloseFFISegmentReader(CFFISegmentReader handle) {
    delete static_cast<milvus_storage::segment::SegmentReader*>(handle);
}

LoonFFIResult
NewFFISegmentWriterWithPluginContext(struct ArrowSchema* schema_raw,
                                     const LoonSegmentWriterConfig* config,
                                     const LoonProperties* properties,
                                     const CPluginContext* c_plugin_context,
                                     CFFISegmentWriter* out_handle) {
    if (!schema_raw || !config || !config->segment_path || !properties ||
        !out_handle) {
        RETURN_ERROR(LOON_INVALID_ARGS,
                     "Invalid arguments: schema_raw, config, segment_path, "
                     "properties, and out_handle must not be null");
    }
    if (config->num_lob_columns > 0 && !config->lob_columns) {
        RETURN_ERROR(LOON_INVALID_ARGS,
                     "Invalid arguments: lob_columns must not be null when "
                     "num_lob_columns > 0");
    }

    return RunSegmentFFI([&]() -> LoonFFIResult {
        milvus_storage::api::Properties props_map;
        if (auto opt = milvus_storage::api::ConvertFFIProperties(props_map,
                                                                 properties)) {
            RETURN_ERROR(LOON_INVALID_PROPERTIES,
                         "Failed to parse properties: ",
                         opt->c_str());
        }

        auto schema_result = arrow::ImportSchema(schema_raw);
        RETURN_ARROW_ERROR_IF(schema_result.status(),
                              LOON_ARROW_ERROR,
                              schema_result.status().ToString());
        auto schema = std::move(schema_result).ValueOrDie();

        auto cpp_config = ConvertWriterConfig(config, props_map);
        cpp_config.key_retriever = MakePluginKeyRetriever(c_plugin_context);

        auto fs_result = milvus_storage::FilesystemCache::getInstance().get(
            props_map, cpp_config.segment_path);
        RETURN_ARROW_ERROR_IF(fs_result.status(),
                              LOON_ARROW_ERROR,
                              fs_result.status().ToString());

        auto writer_result = milvus_storage::segment::SegmentWriter::Create(
            std::move(fs_result).ValueOrDie(), schema, cpp_config);
        RETURN_ARROW_ERROR_IF(writer_result.status(),
                              LOON_ARROW_ERROR,
                              writer_result.status().ToString());

        *out_handle = static_cast<CFFISegmentWriter>(
            std::move(writer_result).ValueOrDie().release());
        RETURN_SUCCESS();
    });
}

LoonFFIResult
WriteFFISegmentWriter(CFFISegmentWriter handle, struct ArrowArray* array) {
    if (!handle || !array) {
        RETURN_ERROR(LOON_INVALID_ARGS,
                     "Invalid arguments: handle and array must not be null");
    }

    return RunSegmentFFI([&]() -> LoonFFIResult {
        auto* writer =
            static_cast<milvus_storage::segment::SegmentWriter*>(handle);
        auto rb_result = milvus_storage::ImportWriterBatch(
            array, writer->GetOriginalSchema());
        RETURN_ARROW_ERROR_IF(rb_result.status(),
                              LOON_ARROW_ERROR,
                              rb_result.status().ToString());
        auto status = writer->Write(std::move(rb_result).ValueOrDie());
        RETURN_ARROW_ERROR_IF(status, LOON_ARROW_ERROR, status.ToString());
        RETURN_SUCCESS();
    });
}

LoonFFIResult
FlushFFISegmentWriter(CFFISegmentWriter handle) {
    if (!handle) {
        RETURN_ERROR(LOON_INVALID_ARGS,
                     "Invalid arguments: handle must not be null");
    }

    return RunSegmentFFI([&]() -> LoonFFIResult {
        auto* writer =
            static_cast<milvus_storage::segment::SegmentWriter*>(handle);
        auto status = writer->Flush();
        RETURN_ARROW_ERROR_IF(status, LOON_ARROW_ERROR, status.ToString());
        RETURN_SUCCESS();
    });
}

LoonFFIResult
CloseFFISegmentWriter(CFFISegmentWriter handle,
                      LoonSegmentWriteOutput* out_output) {
    if (!handle || !out_output) {
        RETURN_ERROR(
            LOON_INVALID_ARGS,
            "Invalid arguments: handle and out_output must not be null");
    }

    return RunSegmentFFI([&]() -> LoonFFIResult {
        auto* writer =
            static_cast<milvus_storage::segment::SegmentWriter*>(handle);
        auto result = writer->Close();
        RETURN_ARROW_ERROR_IF(
            result.status(), LOON_ARROW_ERROR, result.status().ToString());

        auto output = std::move(result).ValueOrDie();
        if (!output.column_groups) {
            RETURN_ERROR(LOON_LOGICAL_ERROR,
                         "SegmentWriter::Close returned null column_groups");
        }
        LoonSegmentWriteOutput c_output{};
        auto export_st = milvus_storage::column_groups_export(
            *output.column_groups, &c_output.column_groups);
        RETURN_ARROW_ERROR_IF(
            export_st, LOON_LOGICAL_ERROR, export_st.ToString());
        c_output.rows_written = output.rows_written;

        // Match the 3.0 allocation contract of loon_segment_write_output_free.
        if (!output.lob_files.empty()) {
            c_output.lob_files = static_cast<LoonLobFileInfo*>(
                std::calloc(output.lob_files.size(), sizeof(LoonLobFileInfo)));
            if (!c_output.lob_files) {
                loon_column_groups_destroy(c_output.column_groups);
                RETURN_ERROR(LOON_MEMORY_ERROR, "Failed to allocate LOB files");
            }
            for (const auto& file : output.lob_files) {
                auto& lob = c_output.lob_files[c_output.num_lob_files];
                lob.path = ::strdup(file.path.c_str());
                if (!lob.path) {
                    loon_segment_write_output_free(&c_output);
                    loon_column_groups_destroy(c_output.column_groups);
                    RETURN_ERROR(LOON_MEMORY_ERROR, "Failed to copy LOB path");
                }
                lob.field_id = file.field_id;
                lob.total_rows = file.total_rows;
                lob.valid_rows = file.valid_rows;
                lob.file_size_bytes = file.file_size_bytes;
                ++c_output.num_lob_files;
            }
        }
        c_output.text_summaries = output.text_summaries.data();
        c_output.num_text_summaries = output.text_summaries.size();
        *out_output = c_output;
        RETURN_SUCCESS();
    });
}

void
DestroyFFISegmentWriter(CFFISegmentWriter handle) {
    delete static_cast<milvus_storage::segment::SegmentWriter*>(handle);
}
