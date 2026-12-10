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

#pragma once

#include "storage/loon_ffi/property_singleton.h"
#include "storage/loon_ffi/util.h"
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>
#include "segcore/default_fs.h"

#include "arrow/record_batch.h"
#include "common/FieldMeta.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "milvus-storage/column_groups.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/manifest.h"
#include "milvus-storage/properties.h"
#include "milvus-storage/reader.h"
#include "milvus-storage/segment/segment_writer.h"
#include "milvus-storage/transaction/transaction.h"
#include "milvus-storage/writer.h"
#include "storage/Util.h"
#include "DataGen.h"

namespace milvus::test {

// Generate a schema_based column group pattern from a Schema.
// Mirrors Go's SelectedDataTypePolicy + RemanentShortPolicy:
//   - Each vector field -> its own group
//   - All scalar fields -> one group
// Pattern format: groups separated by ",", columns within a group by "|".
inline std::string
GenerateColumnGroupPattern(const SchemaPtr& schema) {
    std::vector<std::string> scalar_ids;
    std::vector<std::string> vector_groups;

    for (const auto& field_id : schema->get_field_ids()) {
        const auto& meta = (*schema)[field_id];
        auto id_str = schema->is_external_collection()
                          ? schema->get_storage_column_name(field_id)
                          : std::to_string(field_id.get());
        if (IsVectorDataType(meta.get_data_type())) {
            vector_groups.push_back(id_str);
        } else {
            scalar_ids.push_back(id_str);
        }
    }

    std::string pattern;
    if (!scalar_ids.empty()) {
        for (size_t i = 0; i < scalar_ids.size(); ++i) {
            if (i > 0) {
                pattern += "|";
            }
            pattern += scalar_ids[i];
        }
    }
    for (const auto& vg : vector_groups) {
        if (!pattern.empty()) {
            pattern += ",";
        }
        pattern += vg;
    }
    return pattern;
}

// Write caller-provided Arrow batches through the storage V3 writer. Tests for
// native lists and TEXT LOBs share the production Loon schema and writer.
inline int64_t
WriteRecordBatchesToV3(
    const SchemaPtr& schema,
    const std::string& base_path,
    const std::vector<std::shared_ptr<arrow::RecordBatch>>& batches,
    const std::string& column_group_pattern = "") {
    std::filesystem::create_directories(base_path);
    auto loon_schema = schema->ConvertToLoonArrowSchema();
    milvus_storage::api::Properties props;
    milvus_storage::api::SetValue(
        props, PROPERTY_FS_STORAGE_TYPE, LOON_FS_TYPE_LOCAL);
    milvus_storage::api::SetValue(
        props, PROPERTY_FS_ROOT_PATH, kLoonLocalFSRootPath);
    milvus_storage::api::SetValue(props,
                                  PROPERTY_WRITER_POLICY,
                                  column_group_pattern.empty()
                                      ? LOON_COLUMN_GROUP_POLICY_SINGLE
                                      : LOON_COLUMN_GROUP_POLICY_SCHEMA_BASED);
    if (!column_group_pattern.empty()) {
        milvus_storage::api::SetValue(props,
                                      PROPERTY_WRITER_SCHEMA_BASE_PATTERNS,
                                      column_group_pattern.c_str());
    }
    milvus_storage::api::SetValue(
        props, PROPERTY_WRITER_FORMAT, LOON_FORMAT_PARQUET);
    milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
        .ApplyParquetBackend(props);
    auto shared_properties =
        std::make_shared<const milvus_storage::api::Properties>(
            std::move(props));
    milvus_storage::segment::SegmentWriterConfig config;
    config.segment_path = base_path;
    config.properties = shared_properties;
    auto writer_fields = loon_schema->fields();
    for (const auto field_id : schema->get_field_ids()) {
        if ((*schema)[field_id].get_data_type() != DataType::TEXT) {
            continue;
        }
        milvus_storage::lob_column::LobColumnConfig lob;
        lob.field_id = field_id.get();
        lob.lob_base_path = (std::filesystem::path(base_path).parent_path() /
                             "lobs" / std::to_string(field_id.get()))
                                .string();
        lob.properties = shared_properties;
        config.lob_columns.emplace(field_id.get(), std::move(lob));
        // SegmentWriter copies TEXT field metadata when replacing utf8 with
        // binary LOB references. Match the field ID metadata supplied by the
        // production Go record builder, retaining the Loon type and ordering.
        auto index = loon_schema->GetFieldIndex(std::to_string(field_id.get()));
        auto field = writer_fields[index];
        auto metadata = field->metadata()
                            ? field->metadata()->Copy()
                            : std::make_shared<arrow::KeyValueMetadata>();
        auto status = metadata->Set(milvus_storage::ARROW_FIELD_ID_KEY,
                                    std::to_string(field_id.get()));
        AssertInfo(status.ok(), "failed to set TEXT field ID metadata");
        writer_fields[index] = field->WithMetadata(std::move(metadata));
    }
    auto writer_schema = arrow::schema(writer_fields);
    auto writer_result = milvus_storage::segment::SegmentWriter::Create(
        segcore::GetDefaultArrowFileSystem(), writer_schema, config);
    AssertInfo(writer_result.ok(),
               "failed to create storage V3 test writer: {}",
               writer_result.status().ToString());
    auto writer = std::move(writer_result).ValueOrDie();
    for (const auto& batch : batches) {
        AssertInfo(batch->schema()->Equals(*loon_schema, true),
                   "storage V3 test batch schema mismatch");
        auto status = batch->ValidateFull();
        AssertInfo(status.ok(),
                   "invalid storage V3 test batch: {}",
                   status.ToString());
        status = writer->Write(arrow::RecordBatch::Make(
            writer_schema, batch->num_rows(), batch->columns()));
        AssertInfo(status.ok(),
                   "failed to write storage V3 test batch: {}",
                   status.ToString());
    }
    auto close_result = writer->Close();
    AssertInfo(close_result.ok(),
               "failed to close storage V3 test writer: {}",
               close_result.status().ToString());
    auto output = std::move(close_result).ValueOrDie();
    auto transaction_result =
        milvus_storage::api::transaction::Transaction::Open(
            milvus::segcore::GetDefaultArrowFileSystem(), base_path);
    AssertInfo(transaction_result.ok(),
               "failed to open storage V3 test transaction: {}",
               transaction_result.status().ToString());
    auto transaction = std::move(transaction_result).ValueOrDie();
    transaction->AppendFiles(*output.column_groups);
    for (const auto& lob : output.lob_files) {
        transaction->AddLobFile(lob);
    }
    auto commit_result = transaction->Commit();
    AssertInfo(commit_result.ok(),
               "failed to commit storage V3 test segment: {}",
               commit_result.status().ToString());
    return commit_result.ValueOrDie();
}

// Generates V3 segment data using real milvus-storage APIs.
// Writes actual Parquet files + manifest to base_path.
class V3SegmentTestData {
 public:
    V3SegmentTestData(const SchemaPtr& schema,
                      int64_t n_batch,
                      int64_t per_batch,
                      int64_t dim,
                      const std::string& root_path,
                      const std::string& base_path,
                      const std::string& column_group_pattern = "",
                      bool file_per_batch = false)
        : schema_(schema),
          // Keys are complete paths: the loon local filesystem is rooted at
          // "/" and base_path lives under root_path (see LoonFSRootPath).
          base_path_((std::filesystem::path(root_path) / base_path).string()),
          root_path_(root_path) {
        std::filesystem::create_directories(base_path_);

        // Convert schema to Arrow schemas
        auto arrow_schema = schema_->ConvertToArrowSchema();
        loon_schema_ = schema_->ConvertToLoonArrowSchema();
        if (schema_->is_external_collection()) {
            arrow::FieldVector fields;
            for (size_t i = 0; i < schema_->get_field_ids().size(); ++i) {
                const auto field_id = schema_->get_field_ids()[i];
                fields.push_back(loon_schema_->field(i)->WithName(
                    schema_->get_storage_column_name(field_id)));
            }
            loon_schema_ = arrow::schema(fields);
        }

        // Generate data batches and remap to Loon schema
        std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
        batches.reserve(n_batch);
        for (int64_t i = 0; i < n_batch; ++i) {
            auto dataset = milvus::segcore::DataGen(schema_, per_batch, 42 + i);
            auto batch = milvus::segcore::ConvertToArrowRecordBatch(
                dataset, dim, arrow_schema);
            // Remap to storage names (field IDs internally, mappings externally).
            // Both schemas iterate field_ids_ in the same order. Nullable
            // dense vectors use variable-length binary in Loon storage, so
            // normalize their generated fixed-size-binary arrays first.
            auto columns = batch->columns();
            for (int column_index = 0; column_index < columns.size();
                 ++column_index) {
                if (columns[column_index]->type_id() ==
                        arrow::Type::FIXED_SIZE_BINARY &&
                    loon_schema_->field(column_index)->type()->id() ==
                        arrow::Type::BINARY) {
                    columns[column_index] =
                        milvus::storage::ConvertFixedSizeBinaryToBinary(
                            {columns[column_index]})
                            .front();
                }
            }
            auto loon_batch = arrow::RecordBatch::Make(
                loon_schema_, batch->num_rows(), std::move(columns));
            batches.push_back(std::move(loon_batch));
        }
        total_rows_ = n_batch * per_batch;

        // Set up Writer properties with schema_based column group policy
        auto pattern = column_group_pattern.empty()
                           ? GenerateColumnGroupPattern(schema_)
                           : column_group_pattern;
        milvus_storage::api::Properties props;
        milvus_storage::api::SetValue(
            props, PROPERTY_FS_STORAGE_TYPE, LOON_FS_TYPE_LOCAL);
        milvus_storage::api::SetValue(
            props, PROPERTY_FS_ROOT_PATH, kLoonLocalFSRootPath);
        milvus_storage::api::SetValue(props,
                                      PROPERTY_WRITER_POLICY,
                                      LOON_COLUMN_GROUP_POLICY_SCHEMA_BASED);
        milvus_storage::api::SetValue(
            props, PROPERTY_WRITER_SCHEMA_BASE_PATTERNS, pattern.c_str());
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
            .ApplyParquetBackend(props);

        // Rolling each batch gives tests distinct small row groups.
        if (file_per_batch) {
            milvus_storage::api::SetValue(
                props, PROPERTY_WRITER_FILE_ROLLING_SIZE, "1");
        }

        auto shared_properties =
            std::make_shared<const milvus_storage::api::Properties>(
                std::move(props));
        auto policy_result =
            milvus_storage::api::ColumnGroupPolicy::create_column_group_policy(
                shared_properties, loon_schema_);
        AssertInfo(policy_result.ok(),
                   "Failed to create column group policy: {}",
                   policy_result.status().ToString());
        auto policy = std::move(policy_result).ValueOrDie();

        // Write data using Writer API
        auto writer = milvus_storage::api::Writer::create(
            base_path_, loon_schema_, std::move(policy), shared_properties);
        for (auto& batch : batches) {
            auto status = writer->write(batch);
            AssertInfo(
                status.ok(), "Failed to write batch: {}", status.ToString());
            if (file_per_batch) {
                status = writer->flush();
                AssertInfo(status.ok(),
                           "Failed to flush batch: {}",
                           status.ToString());
            }
        }
        auto close_result = writer->close();
        AssertInfo(close_result.ok(),
                   "Failed to close writer: {}",
                   close_result.status().ToString());
        auto column_groups = std::move(close_result).ValueOrDie();

        // Commit manifest via Transaction
        auto fs = milvus::segcore::GetDefaultArrowFileSystem();
        auto txn_result =
            milvus_storage::api::transaction::Transaction::Open(fs, base_path_);
        AssertInfo(txn_result.ok(),
                   "Failed to open transaction: {}",
                   txn_result.status().ToString());
        auto txn = std::move(txn_result).ValueOrDie();
        txn->AppendFiles(*column_groups);
        auto commit_result = txn->Commit();
        AssertInfo(commit_result.ok(),
                   "Failed to commit transaction: {}",
                   commit_result.status().ToString());
        committed_version_ = commit_result.ValueOrDie();

        // Read back from manifest to get the committed column groups
        auto read_txn_result =
            milvus_storage::api::transaction::Transaction::Open(
                fs, base_path_, committed_version_);
        AssertInfo(read_txn_result.ok(),
                   "Failed to open read transaction: {}",
                   read_txn_result.status().ToString());
        auto read_txn = std::move(read_txn_result).ValueOrDie();
        auto manifest_result = read_txn->GetManifest();
        AssertInfo(manifest_result.ok(),
                   "Failed to get manifest: {}",
                   manifest_result.status().ToString());
        auto manifest = manifest_result.ValueOrDie();
        column_groups_ = std::make_shared<milvus_storage::api::ColumnGroups>(
            manifest->columnGroups());
    }

    ~V3SegmentTestData() {
        // if (std::filesystem::exists(base_path_)) {
        //     std::filesystem::remove_all(base_path_);
        // }
    }

    // Non-copyable, non-movable
    V3SegmentTestData(const V3SegmentTestData&) = delete;
    V3SegmentTestData&
    operator=(const V3SegmentTestData&) = delete;
    V3SegmentTestData(V3SegmentTestData&&) = delete;
    V3SegmentTestData&
    operator=(V3SegmentTestData&&) = delete;

    std::unique_ptr<milvus_storage::api::ChunkReader>
    CreateChunkReader(int64_t cg_index,
                      const std::shared_ptr<std::vector<std::string>>&
                          needed_columns = nullptr) const {
        milvus_storage::api::Properties reader_props;
        milvus_storage::api::SetValue(
            reader_props, PROPERTY_FS_STORAGE_TYPE, LOON_FS_TYPE_LOCAL);
        milvus_storage::api::SetValue(
            reader_props, PROPERTY_FS_ROOT_PATH, kLoonLocalFSRootPath);
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
            .ApplyParquetBackend(reader_props);
        auto reader = milvus_storage::api::Reader::create(
            column_groups_,
            loon_schema_,
            needed_columns,
            std::make_shared<const milvus_storage::api::Properties>(
                reader_props));
        auto result = reader->get_chunk_reader(cg_index);
        AssertInfo(result.ok(),
                   "Failed to create chunk reader for cg_index {}: {}",
                   cg_index,
                   result.status().ToString());
        return std::move(result).ValueOrDie();
    }

    std::unordered_map<FieldId, FieldMeta>
    GetFieldMetas(int64_t cg_index) const {
        std::unordered_map<FieldId, FieldMeta> result;
        const auto& cg = column_groups_->at(cg_index);
        for (const auto& col_name : cg->columns) {
            auto fid = schema_->ResolveColumnFieldId(col_name);
            result.emplace(fid, (*schema_)[fid]);
        }
        return result;
    }

    std::unordered_map<FieldId, FieldMeta>
    GetAllFieldMetas() const {
        return schema_->get_fields();
    }

    std::shared_ptr<arrow::Schema>
    GetLoonSchema() const {
        return loon_schema_;
    }

    std::shared_ptr<milvus_storage::api::ColumnGroups>
    GetColumnGroups() const {
        return column_groups_;
    }

    int64_t
    TotalRows() const {
        return total_rows_;
    }

    int64_t
    NumColumnGroups() const {
        return static_cast<int64_t>(column_groups_->size());
    }

    const std::string&
    BasePath() const {
        return base_path_;
    }

    int64_t
    Version() const {
        return committed_version_;
    }

    std::string
    ManifestPathJson() const {
        return "{\"base_path\":\"" + base_path_ +
               "\",\"ver\":" + std::to_string(committed_version_) + "}";
    }

 private:
    SchemaPtr schema_;
    std::shared_ptr<arrow::Schema> loon_schema_;
    std::shared_ptr<milvus_storage::api::ColumnGroups> column_groups_;
    std::string base_path_;
    std::string root_path_;
    int64_t total_rows_ = 0;
    int64_t committed_version_ = 0;
};

}  // namespace milvus::test
