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

#include "segcore/json_stats/parquet_writer.h"

#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_primitive.h>
#include <algorithm>
#include <exception>
#include <new>
#include <utility>

#include "arrow/array/builder_base.h"
#include "milvus-storage/packed/writer.h"
#include "storage/StatusToErrorCode.h"

namespace milvus::index {

JsonStatsParquetWriter::JsonStatsParquetWriter(
    std::shared_ptr<arrow::fs::FileSystem> fs,
    milvus_storage::StorageConfig& storage_config,
    size_t buffer_size,
    size_t batch_size,
    std::shared_ptr<parquet::WriterProperties> writer_props,
    size_t max_batch_bytes)
    : fs_(fs),
      storage_config_(storage_config),
      buffer_size_(buffer_size),
      batch_size_(batch_size),
      max_batch_bytes_(max_batch_bytes),
      writer_props_(writer_props),
      unflushed_row_count_(0),
      all_row_count_(0) {
}

JsonStatsParquetWriter::~JsonStatsParquetWriter() {
    try {
        auto status = Close();
        if (!status.ok()) {
            LOG_WARN("failed to close json stats parquet writer: {}",
                     status.ToString());
        }
    } catch (const std::exception& e) {
        LOG_WARN("failed to close json stats parquet writer: {}", e.what());
    }
}

arrow::Status
JsonStatsParquetWriter::Close() {
    if (!packed_writer_) {
        return arrow::Status::OK();
    }
    auto flush_status = Flush();
    if (!flush_status.ok()) {
        return flush_status;
    }
    auto writer = std::move(packed_writer_);
    return writer->Close();
}

arrow::Status
JsonStatsParquetWriter::Flush() {
    auto res = WriteCurrentBatch();
    if (!res.ok()) {
        return res.status();
    }
    return arrow::Status::OK();
}

void
JsonStatsParquetWriter::UpdatePathSizeMap(
    const std::vector<std::shared_ptr<arrow::Array>>& arrays) {
    auto index = 0;
    for (const auto& group : column_groups_) {
        const auto& path = file_paths_[index];
        for (const auto& column_index : group) {
            size_t size = GetArrowArrayMemorySize(arrays[column_index]);
            path_size_map_[path] += size;
            total_size_ += size;
        }
        index++;
    }
}

arrow::Result<size_t>
JsonStatsParquetWriter::WriteCurrentBatch() {
    if (unflushed_row_count_ == 0) {
        return 0;
    }

    std::vector<std::shared_ptr<arrow::Array>> arrays;
    arrays.reserve(builders_.size());
    for (auto& builder : builders_) {
        std::shared_ptr<arrow::Array> array;
        auto status = builder->Finish(&array);
        if (!status.ok()) {
            return status;
        }
        arrays.push_back(std::move(array));
        builder->Reset();
    }

    UpdatePathSizeMap(arrays);

    auto batch = arrow::RecordBatch::Make(
        schema_, unflushed_row_count_, std::move(arrays));
    auto status = packed_writer_->Write(batch);
    if (!status.ok()) {
        return status;
    }

    ++written_batch_count_;
    auto res = unflushed_row_count_;
    unflushed_row_count_ = 0;
    unflushed_bytes_ = 0;
    return res;
}

void
JsonStatsParquetWriter::Init(ParquetWriteContext context) {
    schema_ = std::move(context.schema);
    builders_ = std::move(context.builders);
    builders_map_ = std::move(context.builders_map);
    kv_metadata_ = std::move(context.kv_metadata);
    column_groups_ = std::move(context.column_groups);
    file_paths_ = std::move(context.file_paths);
    auto result = milvus_storage::PackedRecordBatchWriter::Make(fs_,
                                                                file_paths_,
                                                                schema_,
                                                                storage_config_,
                                                                column_groups_,
                                                                buffer_size_);
    if (!result.ok()) {
        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(result),
                  "[StorageV2] Failed to create packed writer: {}",
                  result.status().ToString());
    }
    packed_writer_ = result.ValueOrDie();
    for (const auto& [key, value] : kv_metadata_) {
        (void)packed_writer_->AddUserMetadata(key, value);
    }
}

size_t
JsonStatsParquetWriter::AddCurrentRow() {
    unflushed_row_count_++;
    all_row_count_++;
    // Flush only between rows so every builder holds the same row count.
    if (unflushed_row_count_ >= batch_size_ ||
        unflushed_bytes_ >= max_batch_bytes_) {
        auto result = WriteCurrentBatch();
        if (!result.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(result),
                      "failed to write current json stats parquet batch: {}",
                      result.status().ToString());
        }
    }
    return all_row_count_;
}

void
JsonStatsParquetWriter::AppendSharedRow(const uint8_t* data, size_t length) {
    auto builder = builders_.at(builders_.size() - 1);
    auto shared_builder =
        std::static_pointer_cast<arrow::BinaryBuilder>(builder);

    if (length == 0) {
        auto status = shared_builder->AppendNull();
        if (!status.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                      "failed to append null data");
        }
    } else {
        auto status = shared_builder->Append(data, length);
        if (!status.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                      "failed to append binary data");
        }
        unflushed_bytes_ += length;
    }
}

void
JsonStatsParquetWriter::AppendValue(const std::string& key,
                                    const std::string& value) {
    auto it = builders_map_.find(key);
    if (it == builders_map_.end()) {
        ThrowInfo(
            ErrorCode::UnexpectedError, "builder for key {} not found", key);
    }

    auto& builder = it->second;
    auto ast = AppendJsonStatsValueToBuilder(value, builder);
    if (!ast.ok()) {
        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(ast),
                  "failed to append data to builder");
    }
    unflushed_bytes_ += JsonStatsVariableWidthBytes(value, *builder);
}

void
JsonStatsParquetWriter::AppendNullValue(const std::string& key) {
    auto it = builders_map_.find(key);
    if (it == builders_map_.end()) {
        ThrowInfo(
            ErrorCode::UnexpectedError, "builder for key {} not found", key);
    }

    auto status = it->second->AppendNull();
    if (!status.ok()) {
        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                  "failed to append null data to builder");
    }
}

void
JsonStatsParquetWriter::AppendRow(
    const std::map<std::string, std::string>& row_data) {
    for (const auto& [key, value] : row_data) {
        auto it = builders_map_.find(key);
        if (it == builders_map_.end()) {
            ThrowInfo(ErrorCode::UnexpectedError,
                      "builder for key {} not found",
                      key);
        }

        auto& builder = it->second;
        auto status = AppendJsonStatsValueToBuilder(value, builder);
        if (!status.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                      "failed to append data to builder");
        }
        unflushed_bytes_ += JsonStatsVariableWidthBytes(value, *builder);
    }

    AddCurrentRow();
}

arrow::Status
JsonStatsParquetWriter::AppendRecordBatch(
    const std::shared_ptr<arrow::RecordBatch>& batch) {
    if (batch == nullptr) {
        return arrow::Status::Invalid(
            "cannot append a null json stats record batch");
    }
    if (schema_ == nullptr || packed_writer_ == nullptr) {
        return arrow::Status::Invalid(
            "json stats parquet writer is not initialized");
    }
    if (schema_->num_fields() != batch->num_columns()) {
        return arrow::Status::Invalid(
            "json stats record batch column count does not match writer "
            "schema");
    }
    if (!schema_->Equals(*batch->schema(), true)) {
        return arrow::Status::Invalid(
            "json stats record batch schema does not match writer schema");
    }
    auto validate_status = batch->Validate();
    if (!validate_status.ok()) {
        return validate_status;
    }

    if (batch->num_rows() == 0) {
        return arrow::Status::OK();
    }

    // Preserve row order if a caller switches from the row-oriented API to
    // pre-materialized record batches. The parallel JSON-stats path does not
    // normally have pending builder rows.
    if (unflushed_row_count_ > 0) {
        auto result = WriteCurrentBatch();
        if (!result.ok()) {
            return result.status();
        }
    }

    // MaterializeKeyStatsRange already produced complete Arrow arrays. Pass
    // them straight through so the writer does not copy every value into a
    // second set of builders merely to finish those builders back into arrays.
    // Keep batch_size_ as an upper bound for a single write; Slice shares the
    // original buffers and therefore remains zero-copy.
    const auto max_batch_rows = static_cast<int64_t>(batch_size_);
    int64_t offset = 0;
    while (offset < batch->num_rows()) {
        const auto rows_to_write =
            std::min(max_batch_rows, batch->num_rows() - offset);
        auto slice = offset == 0 && rows_to_write == batch->num_rows()
                         ? batch
                         : batch->Slice(offset, rows_to_write);
        auto status = packed_writer_->Write(slice);
        if (!status.ok()) {
            return status;
        }
        ++written_batch_count_;
        offset += rows_to_write;
    }

    // Account for the original arrays once. Multiple zero-copy slices share
    // these buffers, so accounting each slice would overstate their size.
    UpdatePathSizeMap(batch->columns());
    all_row_count_ += static_cast<size_t>(batch->num_rows());
    return arrow::Status::OK();
}

arrow::Status
AppendJsonStatsValueToBuilder(
    const std::string& value,
    const std::shared_ptr<arrow::ArrayBuilder>& builder) {
    auto type_id = builder->type()->id();

    arrow::Status ast;
    try {
        switch (type_id) {
            case arrow::Type::INT8: {
                auto int8_builder =
                    std::static_pointer_cast<arrow::Int8Builder>(builder);
                ast = int8_builder->Append(ConvertValue<int8_t>(value));
                break;
            }
            case arrow::Type::INT16: {
                auto int16_builder =
                    std::static_pointer_cast<arrow::Int16Builder>(builder);
                ast = int16_builder->Append(ConvertValue<int16_t>(value));
                break;
            }
            case arrow::Type::INT32: {
                auto int32_builder =
                    std::static_pointer_cast<arrow::Int32Builder>(builder);
                ast = int32_builder->Append(ConvertValue<int32_t>(value));
                break;
            }
            case arrow::Type::INT64: {
                auto int64_builder =
                    std::static_pointer_cast<arrow::Int64Builder>(builder);
                ast = int64_builder->Append(ConvertValue<int64_t>(value));
                break;
            }
            case arrow::Type::FLOAT: {
                auto float_builder =
                    std::static_pointer_cast<arrow::FloatBuilder>(builder);
                ast = float_builder->Append(ConvertValue<float>(value));
                break;
            }
            case arrow::Type::DOUBLE: {
                auto double_builder =
                    std::static_pointer_cast<arrow::DoubleBuilder>(builder);
                ast = double_builder->Append(ConvertValue<double>(value));
                break;
            }
            case arrow::Type::BOOL: {
                auto bool_builder =
                    std::static_pointer_cast<arrow::BooleanBuilder>(builder);
                ast = bool_builder->Append(ConvertValue<bool>(value));
                break;
            }
            case arrow::Type::STRING: {
                auto string_builder =
                    std::static_pointer_cast<arrow::StringBuilder>(builder);
                ast = string_builder->Append(value);
                break;
            }
            case arrow::Type::BINARY: {
                auto binary_builder =
                    std::static_pointer_cast<arrow::BinaryBuilder>(builder);
                ast = binary_builder->Append(value.data(), value.size());
                break;
            }
            default:
                ThrowInfo(ErrorCode::Unsupported,
                          "Unsupported JSON type: {} for value {}",
                          type_id,
                          value);
        }
    } catch (const std::bad_alloc&) {
        throw;
    } catch (const SegcoreError&) {
        throw;
    } catch (const std::exception& e) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "failed to append data to builder: {}",
                  e.what());
    }
    return ast;
}

}  // namespace milvus::index
