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

#include <folly/ExceptionWrapper.h>
#include <stddef.h>
#include <stdint.h>
#include <algorithm>
#include <any>
#include <functional>
#include <initializer_list>
#include <istream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include "bitset/bitset.h"
#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/Utils.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldData.h"
#include "common/OpContext.h"
#include "common/Span.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/bson_view.h"
#include "common/jsmn.h"
#include "common/protobuf_utils.h"
#include "folly/FBVector.h"
#include "glog/logging.h"
#include "index/Meta.h"
#include "index/SkipIndex.h"
#include "segcore/json_stats/bson_inverted.h"
#include "segcore/json_stats/parquet_writer.h"
#include "segcore/json_stats/utils.h"
#include "log/Log.h"
#include "mmap/ChunkedColumnFilter.h"
#include "mmap/ColumnGetter.h"
#include "pb/common.pb.h"
#include "pb/schema.pb.h"
#include "storage/ChunkManager.h"
#include "storage/DiskFileManagerImpl.h"
#include "storage/FileManager.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/artifact/ArtifactStats.h"

class JsonStatsGroupByTestAccessor;
class CollectSingleJsonStatsInfoAccessor;
class CollectKeyInfoAccessor;
class BuildKeyStatsAccessor;
// Forward declaration of test accessor in global namespace for friend declaration
class TraverseJsonForBuildStatsAccessor;
class JsonStatsProjectionTestAccessor;
class JsonStatsScanTestAccessor;

namespace milvus::index {

struct JsonStatsParquetMetadata;

struct JsonStatsFieldDataSlice {
    FieldDataPtr data;
    int64_t local_begin;
    int64_t row_count;
};

struct JsonStatsRowRange {
    int64_t global_begin;
    int64_t row_count;
    std::vector<JsonStatsFieldDataSlice> slices;
};

std::vector<JsonStatsRowRange>
CreateJsonStatsRowRanges(const std::vector<FieldDataPtr>& field_datas,
                         int64_t max_rows_per_range);

// Segment-owned JSON shredding layout and per-path statistics, not a scalar
// predicate index. Execution uses its concrete shredding/shared-data accessors.
// ManifestGroupTranslator and runtime JSON layout ownership keep it in segcore;
// its namespace remains milvus::index pending a separate type/namespace cleanup.
//
// TODO: integrate typed sub-columns with ordinary column interfaces and unify
// their chunk-skipping statistics. This class still has its own Build/Serialize/
// Upload/Load pipeline rather than storage::Artifact. JSON layout routing and
// sub-column promotion are not implemented by merely moving this class.
class JsonKeyStats {
    friend class ::JsonStatsGroupByTestAccessor;

 public:
    cachinglayer::ResourceUsage
    CellByteSize() const {
        return {0, 0};
    }

    static constexpr int64_t kDefaultWriteBatchSize = 81920;

    explicit JsonKeyStats(
        const storage::FileManagerContext& ctx,
        bool is_load,
        int64_t json_stats_max_shredding_columns = 1024,
        double json_stats_shredding_ratio_threshold = 0.3,
        int64_t json_stats_write_batch_size = kDefaultWriteBatchSize,
        uint32_t tantivy_index_version = TANTIVY_INDEX_LATEST_VERSION,
        size_t json_stats_max_batch_bytes = kJsonStatsMaxBatchBytes);

    ~JsonKeyStats();

 public:
    // Build/persist/load methods used directly by indexbuilder and segment loading.
    // This class is not wired to storage::Artifact or LoaderRegistry; its
    // independent pipeline remains until the column-layout integration is
    // implemented.
    void
    BuildWithFieldData(const std::vector<FieldDataPtr>& datas, bool nullable);

    void
    Load(milvus::tracer::TraceContext ctx,
         const Config& config = {},
         OpContext* op_ctx = nullptr);

    void
    Build(const Config& config = {});

    BinarySet
    Serialize(const Config& config);

    storage::ArtifactStats
    Upload(const Config& config = {});

    // ---- Self-description ----------------------------------------------------
    int64_t
    Count() const {
        return num_rows_;
    }

    // Query access is through ExecutorForShreddingData and ExecuteForSharedData on
    // the concrete layout object, not scalar-index predicate virtual methods.

 public:
    // A query-local reader for one exact scalar path. A missing value means
    // "read raw JSON", not JSON null: typed validity also excludes other
    // types, absent paths and legacy empty strings. Returned keys own data.
    class ShreddingReader {
     public:
        using Value = std::variant<bool, int64_t, std::string>;

        std::optional<Value>
        Get(int64_t row_id);

     private:
        friend class JsonKeyStats;
        ShreddingReader(std::shared_ptr<ColumnInterface> column,
                        JSONType type,
                        milvus::OpContext* ctx);

        std::shared_ptr<ColumnInterface> column_;
        using Readers = std::variant<ColumnGetter<bool>,
                                     ColumnGetter<int64_t>,
                                     ColumnGetter<std::string_view>>;
        Readers reader_;
    };

    // Checks path/type eligibility without loading stats. A supported path
    // still needs a matching typed column before a reader can be created.
    static bool
    IsShreddingReaderSupported(const std::string& pointer, JSONType type);

    // Returns nullptr for unsupported paths/types or a path without a typed
    // column. Storage failures and inconsistent row counts propagate.
    std::unique_ptr<ShreddingReader>
    CreateShreddingReader(const std::string& pointer,
                          JSONType type,
                          int64_t segment_rows,
                          milvus::OpContext* ctx = nullptr) const;

    cachinglayer::PinWrapper<BsonInvertedIndex*>
    GetBsonIndex(milvus::OpContext* op_ctx) const {
        if (bson_index_cache_slot_ == nullptr) {
            return cachinglayer::PinWrapper<BsonInvertedIndex*>(nullptr);
        }
        auto ca = cachinglayer::SemiInlineGet(
            bson_index_cache_slot_->PinCells(op_ctx, {0}));
        auto index = ca->get_cell_of(0);
        return cachinglayer::PinWrapper<BsonInvertedIndex*>(std::move(ca),
                                                            index);
    }

    void
    ExecuteForSharedData(
        milvus::OpContext* op_ctx,
        cachinglayer::PinWrapper<BsonInvertedIndex*>& bson_index_cache,
        const std::string& path,
        std::function<void(BsonView bson, uint32_t row_id, uint32_t offset)>
            func) {
        if (bson_index_cache.get() == nullptr) {
            bson_index_cache = GetBsonIndex(op_ctx);
        }
        if (bson_index_cache.get() == nullptr || shared_column_ == nullptr) {
            return;
        }
        bson_index_cache.get()->TermQuery(
            path,
            [this, &func, op_ctx](const uint32_t* row_id_array,
                                  const uint32_t* offset_array,
                                  const int64_t array_len) {
                if (array_len == 0) {
                    return;
                }
                TakeOptions options;
                options.offsets = OffsetView::From(row_id_array, array_len);
                options.target_type = TargetType::StringView;
                options.pin_policy = TakePinPolicy::Batch;
                auto result = shared_column_->Take(op_ctx, options);
                AssertInfo(result != nullptr,
                           "BSON shared column does not support string take");
                const auto values = result->Access<std::string_view>();
                for (int64_t i = 0; i < array_len; ++i) {
                    const auto bytes =
                        values[i].value.value_or(std::string_view{});
                    func(
                        BsonView(reinterpret_cast<const uint8_t*>(bytes.data()),
                                 bytes.size()),
                        row_id_array[i],
                        offset_array[i]);
                }
            });
    }

    int64_t
    ExecutorForGettingValid(milvus::OpContext* op_ctx,
                            const std::string& path,
                            TargetBitmapView valid_res) {
        size_t processed_size = 0;
        // if path is not in shredding_columns_, return 0
        if (shredding_columns_.find(path) == shredding_columns_.end()) {
            return processed_size;
        }
        const auto& column = shredding_columns_.at(path);
        const auto num_rows = column->NumRows();
        AssertInfo(num_rows == valid_res.size(),
                   "Column rows {} differ from validity output size {}",
                   num_rows,
                   valid_res.size());
        if (!column->IsNullable() || num_rows == 0) {
            return num_rows;
        }
        auto cursor =
            column->Scan(op_ctx, ScanOptions::ForData(0, TargetType::None));
        AssertInfo(cursor != nullptr,
                   "Shredding column {} does not support validity scan",
                   path);
        ScanBatch batch;
        while (processed_size < num_rows) {
            const auto remaining = num_rows - processed_size;
            AssertInfo(
                cursor->Next(remaining, ScanReadMode::ValidityOnly, &batch) &&
                    batch.row_id_start == processed_size && batch.size > 0 &&
                    batch.size <= remaining,
                "Incomplete shredding validity scan at {}",
                processed_size);
            batch.validity.ApplyMask(valid_res + processed_size, batch.size);
            processed_size += batch.size;
        }
        AssertInfo(processed_size == valid_res.size(),
                   "Processed size {} is not equal to num_rows {}",
                   processed_size,
                   valid_res.size());
        return processed_size;
    }

    // Mark unresolved rows in `resolved` whose shredded column value is valid.
    // Fully resolved physical cells are skipped via Seek before pinning.
    int64_t
    ExecutorForUnresolvedValid(milvus::OpContext* op_ctx,
                               const std::string& path,
                               TargetBitmapView resolved) {
        if (shredding_columns_.find(path) == shredding_columns_.end()) {
            return 0;
        }
        const auto& column = shredding_columns_.at(path);
        column->Prepare(op_ctx);
        const auto num_rows = column->NumRows();
        AssertInfo(num_rows == resolved.size(),
                   "Column rows {} differ from resolved bitmap size {}",
                   num_rows,
                   resolved.size());
        if (num_rows == 0) {
            return 0;
        }
        if (!column->IsNullable()) {
            resolved.set();
            return num_rows;
        }
        auto first = resolved.find_first(false);
        if (!first.has_value()) {
            return num_rows;
        }
        auto cursor =
            column->Scan(op_ctx,
                         ScanOptions::ForData(static_cast<int64_t>(*first),
                                              TargetType::None));
        AssertInfo(cursor != nullptr,
                   "Shredding column {} does not support validity scan",
                   path);
        ScanBatch batch;
        size_t processed_size = *first;
        while (processed_size < num_rows) {
            if (resolved[processed_size]) {
                const auto next =
                    resolved.view(processed_size, num_rows - processed_size)
                        .find_first(false);
                if (!next) {
                    return num_rows;
                }
                processed_size += *next;
                cursor->Seek(static_cast<int64_t>(processed_size));
            }
            const auto remaining = num_rows - processed_size;
            AssertInfo(
                cursor->Next(remaining, ScanReadMode::ValidityOnly, &batch) &&
                    batch.row_id_start ==
                        static_cast<int64_t>(processed_size) &&
                    batch.size > 0 &&
                    static_cast<size_t>(batch.size) <= remaining,
                "Incomplete shredding validity scan at {}",
                processed_size);
            auto dst = resolved.view(processed_size, batch.size);
            if (!batch.validity) {
                dst.set();
            } else {
                TargetBitmap batch_valid(batch.size, true);
                TargetBitmapView batch_valid_view(batch_valid);
                batch.validity.ApplyMask(batch_valid_view, batch.size);
                dst |= batch_valid_view;
            }
            processed_size += batch.size;
        }
        return num_rows;
    }

    template <typename T, typename FUNC, typename... ValTypes>
    int64_t
    ExecutorForShreddingData(
        milvus::OpContext* op_ctx,
        // path is field_name in shredding_columns_
        const std::string& path,
        FUNC func,
        std::function<bool(const milvus::SkipIndex&, std::string, int)>
            skip_func,
        TargetBitmapView res,
        TargetBitmapView valid_res,
        ValTypes... values) {
        milvus::detail::ColumnFilterPtr filter;
        if (skip_func) {
            filter = std::make_shared<milvus::detail::ColumnFilter>(
                milvus::detail::ColumnFilter::MetricsSource::
                    PreloadedStatistics,
                [&](int64_t cell_id) {
                    return skip_func(skip_index_, path, cell_id);
                });
        }
        return ScanShreddingData<T>(
            op_ctx, path, func, filter, nullptr, res, valid_res, values...);
    }

    // EXISTS has already resolved the rows set in resolved. Skip their entire
    // physical cells before pinning payload or validity; the callback still
    // receives resolved to avoid parsing those rows in mixed cells.
    template <typename T, typename FUNC>
    int64_t
    ExecutorForUnresolvedShreddingData(milvus::OpContext* op_ctx,
                                       const std::string& path,
                                       FUNC func,
                                       TargetBitmapView res,
                                       TargetBitmapView valid_res,
                                       TargetBitmapView resolved) {
        return ScanShreddingData<T>(
            op_ctx, path, func, nullptr, &resolved, res, valid_res, resolved);
    }

 private:
    template <typename T, typename FUNC, typename... ValTypes>
    int64_t
    ScanShreddingData(milvus::OpContext* op_ctx,
                      const std::string& path,
                      FUNC& func,
                      milvus::detail::ColumnFilterPtr filter,
                      const TargetBitmapView* resolved,
                      TargetBitmapView res,
                      TargetBitmapView valid_res,
                      ValTypes... values) {
        int64_t processed_size = 0;
        // if path is not in shredding_columns_, return 0
        if (shredding_columns_.find(path) == shredding_columns_.end()) {
            return processed_size;
        }
        const auto& column = shredding_columns_.at(path);
        if (resolved) {
            column->Prepare(op_ctx);
        }
        const auto num_rows = column->NumRows();
        AssertInfo(!resolved || resolved->size() >= num_rows,
                   "Resolved bitmap is shorter than shredding column {}",
                   path);
        AssertInfo(res.size() >= num_rows && valid_res.size() >= num_rows,
                   "Shredding scan output is shorter than column {} rows {}",
                   path,
                   num_rows);
        auto options =
            ColumnInterface::ScanOptions::ForData(0, TargetTypeOf<T>());
        options.filter = std::move(filter);
        auto cursor = column->Scan(op_ctx, options);
        AssertInfo(cursor != nullptr,
                   "Shredding column {} does not support data scan",
                   path);
        ColumnInterface::ScanBatch batch;
        // Bound temporary string/BSON view arrays. Fixed-width values borrow
        // the chunk's span without materializing a view array, so let Scan
        // stop at physical chunk boundaries rather than repinning every 8192
        // rows under ResultOwned. The full-column output bitmap is unchanged.
        const int64_t max_batch_size = std::is_arithmetic_v<T>
                                           ? num_rows
                                           : DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE;
        while (processed_size < num_rows) {
            if (resolved && (*resolved)[processed_size]) {
                // EXISTS already knows these rows, including their validity.
                // Seek before Next so a fully resolved block is never pinned.
                const auto next =
                    resolved->view(processed_size, num_rows - processed_size)
                        .find_first(false);
                if (!next) {
                    return num_rows;
                }
                processed_size += *next;
                cursor->Seek(processed_size);
            }
            if (!cursor->Next(max_batch_size,
                              ColumnInterface::ScanReadMode::DataAndValidity,
                              &batch)) {
                break;
            }
            AssertInfo(batch.row_id_start == processed_size && batch.size > 0 &&
                           batch.size <= max_batch_size &&
                           batch.size <= num_rows - processed_size,
                       "Invalid shredding scan batch at {}: start {}, size {}",
                       processed_size,
                       batch.row_id_start,
                       batch.size);
            auto batch_res = res + processed_size;
            auto batch_valid_res = valid_res + processed_size;
            if (!batch.data_skipped) {
                func(batch.values.template data_as<T>(),
                     batch.validity,
                     batch.size,
                     batch_res,
                     batch_valid_res,
                     values...);
            } else if (batch.validity) {
                // Skipping data must preserve both incoming bits for valid
                // rows and the stats column's real NULLs (not raw JSON's).
                for (int64_t i = 0; i < batch.size; ++i) {
                    if (!batch.validity[i]) {
                        batch_res[i] = false;
                        batch_valid_res[i] = false;
                    }
                }
            }
            // Consume borrowed values before advancing the cursor again.
            processed_size += batch.size;
        }
        AssertInfo(processed_size == num_rows,
                   "Processed size {} is not equal to num_rows {}",
                   processed_size,
                   num_rows);
        return processed_size;
    }

 public:
    // Legacy typed string columns cannot distinguish empty strings from null.
    // This reports whether a path is lossless. Scalar filters accept legacy
    // false negatives, while EXISTS resolves remaining rows against raw JSON in
    // either polarity. Shared BSON strings are lossless.
    bool
    CanUseForPath(const std::string& pointer, bool include_descendants) const {
        if (preserves_empty_strings_) {
            return true;
        }
        // Scalar comparisons only read the exact path. EXISTS also depends
        // on descendants, whose lost empty strings can make a parent exist.
        const auto fields = include_descendants
                                ? GetShreddingFieldsWithPrefix(pointer)
                                : GetShreddingFields(pointer);
        for (const auto& field : fields) {
            if (shred_field_data_type_map_.at(field) == JSONType::STRING) {
                return false;
            }
        }
        return true;
    }

    std::set<std::string>
    GetShreddingFields(const std::string& pointer) const {
        std::set<std::string> fields;
        const auto it = key_field_map_.find(pointer);
        if (it != key_field_map_.end()) {
            for (const auto& field : it->second) {
                if (shred_field_data_type_map_.find(field) !=
                    shred_field_data_type_map_.end()) {
                    fields.insert(field);
                }
            }
        }
        return fields;
    }

    // return all shredding fields whose pointers start with the given prefix
    // for example, prefix "/a/b" will include fields for "/a/b" and "/a/b/..."
    std::set<std::string>
    GetShreddingFieldsWithPrefix(const std::string& prefix) const {
        std::set<std::string> fields;
        for (const auto& [path, field_names] : key_field_map_) {
            if (path.size() >= prefix.size() &&
                path.compare(0, prefix.size(), prefix) == 0 &&
                (path.size() == prefix.size() || path[prefix.size()] == '/')) {
                for (const auto& field : field_names) {
                    if (shred_field_data_type_map_.find(field) !=
                        shred_field_data_type_map_.end()) {
                        fields.insert(field);
                    }
                }
            }
        }
        return fields;
    }

    std::string
    GetShreddingField(const std::string& pointer, JSONType type) const {
        auto fields = key_field_map_.find(pointer);
        if (fields == key_field_map_.end()) {
            return "";
        }
        for (const auto& field : fields->second) {
            auto field_type = shred_field_data_type_map_.find(field);
            if (field_type != shred_field_data_type_map_.end() &&
                field_type->second == type) {
                return field;
            }
        }
        return "";
    }

    void
    PrefetchTypedColumns(OpContext* ctx,
                         const std::string& pointer,
                         std::initializer_list<JSONType> types) const;

    void
    PrefetchExistsColumns(OpContext* ctx, const std::string& pointer) const;

    bool
    HasAllShreddingFields(const std::string& pointer,
                          std::initializer_list<JSONType> types) {
        if (types.size() == 0) {
            return false;
        }
        for (auto type : types) {
            if (GetShreddingField(pointer, type).empty()) {
                return false;
            }
        }
        return true;
    }

    std::set<std::string>
    GetShreddingFields(const std::string& pointer,
                       std::vector<JSONType> types) {
        std::set<std::string> fields;
        if (key_field_map_.find(pointer) == key_field_map_.end()) {
            return fields;
        }
        for (const auto& field : key_field_map_[pointer]) {
            if (shred_field_data_type_map_.find(field) !=
                    shred_field_data_type_map_.end() &&
                std::find(types.begin(),
                          types.end(),
                          shred_field_data_type_map_[field]) != types.end()) {
                fields.insert(field);
            }
        }
        return fields;
    }

    JSONType
    GetShreddingJsonType(const std::string& field_name) {
        if (shred_field_data_type_map_.find(field_name) !=
            shred_field_data_type_map_.end()) {
            return shred_field_data_type_map_[field_name];
        }
        return JSONType::UNKNOWN;
    }

 private:
    void
    PrefetchBsonIndex(OpContext* ctx) const;

    void
    CollectSingleJsonStatsInfo(std::string_view json_str,
                               std::map<JsonKey, KeyStatsInfo>& infos);

    std::string
    PrintKeyInfo(const std::map<JsonKey, KeyStatsInfo>& infos) {
        std::stringstream ss;
        for (const auto& [key, info] : infos) {
            ss << key.ToString() << " -> " << info.ToString() << "\t";
        }
        return ss.str();
    }

    // Keep the original serial implementation for differential tests.
    std::map<JsonKey, KeyStatsInfo>
    CollectKeyInfo(const std::vector<FieldDataPtr>& field_datas, bool nullable);

    std::map<JsonKey, KeyStatsInfo>
    CollectKeyInfo(const std::vector<JsonStatsRowRange>& row_ranges,
                   bool nullable);

    void
    TraverseJsonForStats(const char* json,
                         jsmntok* tokens,
                         int& index,
                         std::vector<std::string>& path,
                         std::map<JsonKey, KeyStatsInfo>& infos);

    void
    AddKeyStatsInfo(const std::vector<std::string>& paths,
                    JSONType type,
                    uint8_t* value,
                    std::map<JsonKey, KeyStatsInfo>& infos);

    std::string
    PrintJsonKeyLayoutType(const std::map<JsonKey, JsonKeyLayoutType>& infos) {
        std::stringstream ss;
        std::unordered_map<JsonKeyLayoutType, std::vector<std::string>>
            type_to_keys;
        for (const auto& [key, type] : infos) {
            type_to_keys[type].push_back(key.ToString());
        }
        for (const auto& [type, keys] : type_to_keys) {
            ss << ToString(type) << " -> [" << Join(keys, ", ") << "]\n";
        }
        return ss.str();
    }

    std::map<JsonKey, JsonKeyLayoutType>
    ClassifyJsonKeyLayoutType(const std::map<JsonKey, KeyStatsInfo>& infos);

    // Keep the original serial implementation for differential tests.
    void
    BuildKeyStats(const std::vector<JsonStatsRowRange>& row_ranges,
                  bool nullable);

    void
    BuildKeyStatsParallel(const std::vector<JsonStatsRowRange>& row_ranges,
                          bool nullable);

    static size_t
    EstimateJsonStatsMaterializeReservationBytes(const JsonStatsRowRange& range,
                                                 const arrow::Schema& schema);

    struct MaterializedChunk {
        // Consecutive batches covering the range in row order; each keeps its
        // string and binary columns below the Arrow 32-bit offset limit.
        std::vector<std::shared_ptr<arrow::RecordBatch>> record_batches;
        std::map<std::string, std::vector<int64_t>> bson_postings;
        size_t memory_bytes;
    };

    MaterializedChunk
    MaterializeKeyStatsRange(
        const JsonStatsRowRange& range,
        bool nullable,
        const std::shared_ptr<arrow::Schema>& schema) const;

    void
    BuildKeyStatsForRow(std::string_view json_str, uint32_t row_id);

    void
    BuildKeyStatsForNullRow();

    std::string
    GetShreddingDir();

    std::string
    GetSharedKeyIndexDir();

    std::string
    GetMetaFilePath();

    void
    WriteMetaFile();

    void
    LoadMetaFile(const std::string& remote_path, OpContext* ctx);

    void
    AddKeyStats(const std::vector<std::string>& path,
                JSONType type,
                const std::string& value,
                std::map<JsonKey, std::string>& values) const;

    bool
    ParseJsonForBuildStats(std::string_view json_str,
                           std::map<JsonKey, std::string>& values) const;

    void
    TraverseJsonForBuildStats(const char* json,
                              jsmntok* tokens,
                              int& index,
                              std::vector<std::string>& path,
                              std::map<JsonKey, std::string>& values) const;

    bool
    IsBoolean(const std::string& str) const {
        return str == "true" || str == "false";
    }

    bool
    IsInt64(const std::string& str) const {
        std::istringstream iss(str);
        int64_t num;
        iss >> num;

        return !iss.fail() && iss.eof();
    }

    bool
    IsFloat(const std::string& str) const {
        try {
            std::stof(str);
            return true;
        } catch (const std::invalid_argument&) {
            return false;
        } catch (const std::out_of_range&) {
            return false;
        }
    }

    bool
    IsDouble(const std::string& str) const {
        try {
            std::stod(str);
            return true;
        } catch (const std::invalid_argument&) {
            return false;
        } catch (const std::out_of_range&) {
            return false;
        }
    }

    bool
    IsNull(const std::string& str) const {
        return str == "null";
    }

    JSONType
    getType(const std::string& str) const {
        if (IsBoolean(str)) {
            return JSONType::BOOL;
            // TODO: add int8, int16, int32 support
            // now we only support int64 for build performance
            // } else if (IsInt8(str)) {
            //     return JSONType::INT8;
            // } else if (IsInt16(str)) {
            //     return JSONType::INT16;
            // } else if (IsInt32(str)) {
            //     return JSONType::INT32;
        } else if (IsInt64(str)) {
            return JSONType::INT64;
        } else if (IsFloat(str)) {
            return JSONType::FLOAT;
        } else if (IsDouble(str)) {
            return JSONType::DOUBLE;
        } else if (IsNull(str)) {
            return JSONType::NONE;
        }
        LOG_DEBUG("unknown json type for string: {}", str);
        return JSONType::UNKNOWN;
    }

    void
    LoadShreddingData(const std::vector<std::string>& index_files,
                      const std::string& warmup_policy,
                      OpContext* ctx);

    void
    ParseParquetSchema(const std::shared_ptr<arrow::Schema>& schema);

    void
    ParseParquetLayout(
        const std::string& file,
        const std::shared_ptr<const arrow::KeyValueMetadata>& metadata);

    void
    LoadColumnGroup(int64_t column_group_id,
                    const std::vector<int64_t>& file_ids,
                    const std::string& warmup_policy,
                    const std::string& override_prefix,
                    std::span<const JsonStatsParquetMetadata> metadata,
                    OpContext* ctx);

    std::vector<JsonStatsParquetMetadata>
    LoadShreddingMeta(
        const std::vector<std::pair<int64_t, std::vector<int64_t>>>&
            sorted_files,
        const std::string& override_prefix,
        OpContext* ctx);

    std::string
    AddBucketName(const std::string& remote_prefix);

    void
    LoadSharedKeyIndex(const std::vector<std::string>& shared_key_index_files,
                       bool enable_mmap,
                       int64_t index_size,
                       const std::string& warmup_policy,
                       OpContext* ctx);

 private:
    proto::schema::FieldSchema schema_;
    int64_t segment_id_;
    int64_t field_id_;
    mutable std::mutex mtx_;
    int64_t num_rows_{0};
    bool is_built_ = false;
    std::string path_;
    milvus::storage::FileManagerContext file_manager_context_;
    milvus::storage::ChunkManagerPtr rcm_;
    std::shared_ptr<milvus::storage::MemFileManagerImpl> mem_file_manager_;
    std::shared_ptr<milvus::storage::DiskFileManagerImpl> disk_file_manager_;
    int64_t max_shredding_columns_;
    double shredding_ratio_threshold_;
    int64_t write_batch_size_;
    size_t max_batch_bytes_{kJsonStatsMaxBatchBytes};

    std::map<JsonKey, JsonKeyLayoutType> key_types_;
    std::set<JsonKey> shared_keys_;
    std::set<JsonKey> column_keys_;
    std::shared_ptr<JsonStatsParquetWriter> parquet_writer_;
    std::shared_ptr<BsonInvertedIndex> bson_inverted_index_;
    std::string shard_;
    // cache slot for bson inverted index when using translator
    std::shared_ptr<milvus::cachinglayer::CacheSlot<BsonInvertedIndex>>
        bson_index_cache_slot_;

    milvus::proto::common::LoadPriority load_priority_;
    // some meta cache for searching
    // json_path -> [json_path_int, json_path_string, ...], only for shredding columns
    std::unordered_map<std::string, std::set<std::string>> key_field_map_;
    // field_name -> data_type, such as json_path_int -> JSONType::INT64, only for real shredding columns
    std::unordered_map<std::string, JSONType> shred_field_data_type_map_;
    // field_name -> field_id, such as json_path_int -> 1001
    std::unordered_map<std::string, int64_t> field_name_to_id_map_;
    // field_id -> field_name, such as 1001 -> json_path_int
    std::unordered_map<int64_t, std::string> field_id_to_name_map_;
    // field_name vector, the sequece is the same as the order of files
    std::vector<std::string> field_names_;
    // field_name -> column
    mutable std::unordered_map<std::string,
                               std::shared_ptr<milvus::ColumnInterface>>
        shredding_columns_;
    std::string mmap_filepath_;

    std::string shared_column_field_name_;
    std::shared_ptr<milvus::ColumnInterface> shared_column_;
    // TODO: unify this per-layout chunk-skipping statistic with ordinary column
    // zone maps when typed sub-columns use the shared column interface. Keeping
    // separate copies duplicates the same pruning concept.
    SkipIndex skip_index_;

    // Meta file for storing layout type map and other metadata
    JsonStatsMeta json_stats_meta_;
    bool preserves_empty_strings_{false};
    int64_t meta_file_size_{0};

    // Friend accessor for unit tests to call private methods safely.
    friend class ::TraverseJsonForBuildStatsAccessor;
    friend class ::CollectSingleJsonStatsInfoAccessor;
    friend class ::CollectKeyInfoAccessor;
    friend class ::BuildKeyStatsAccessor;
    friend class ::JsonStatsProjectionTestAccessor;
    friend class ::JsonStatsScanTestAccessor;
};

}  // namespace milvus::index
