// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Copyright (C) 2019-2026 Zilliz. All rights reserved.

#include "clustering/TrainingSample.h"

#include <algorithm>
#include <cstring>
#include <numeric>
#include <optional>

#include <arrow/api.h>
#include <parquet/arrow/schema.h>
#include "common/EasyAssert.h"
#include "milvus-storage/common/arrow_util.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/reader.h"
#include "storage/KeyRetriever.h"
#include "storage/PluginLoader.h"
#include "storage/StatusToErrorCode.h"
#include "storage/Util.h"
#include "storage/loon_ffi/util.h"

namespace milvus::clustering {
namespace {

struct BlockSlice {
    size_t id;
    int64_t offset;
    int64_t count;
};

void
Check(const arrow::Status& status, const char* operation) {
    if (!status.ok()) {
        ThrowInfo(storage::ArrowStatusToErrorCode(status),
                  "{}: {}",
                  operation,
                  status.ToString());
    }
}

template <typename T>
T
Unwrap(arrow::Result<T> result, const char* operation) {
    Check(result.status(), operation);
    return std::move(result).ValueOrDie();
}

std::vector<BlockSlice>
Select(const std::vector<uint64_t>& rows,
       int64_t total,
       int64_t samples,
       std::mt19937_64& random) {
    if (samples <= 0 || samples > total) {
        ThrowInfo(DataFormatBroken,
                  "Invalid Analyze sample size {} for {} rows",
                  samples,
                  total);
    }
    std::vector<size_t> order(rows.size());
    std::iota(order.begin(), order.end(), 0);
    std::shuffle(order.begin(), order.end(), random);
    const int64_t start =
        std::uniform_int_distribution<int64_t>(0, total - 1)(random);
    const int64_t end = start + std::min(samples, total - start);
    const int64_t wrap = samples - (end - start);
    std::vector<BlockSlice> selected;
    int64_t lo = 0;
    for (auto id : order) {
        const int64_t hi = lo + static_cast<int64_t>(rows[id]);
        const int64_t pos = std::max(lo, start);
        const int64_t tail = std::max<int64_t>(0, std::min(hi, end) - pos);
        const int64_t head = std::max<int64_t>(0, std::min(hi, wrap) - lo);
        if (tail || head) {
            selected.push_back({id, tail ? pos - lo : 0, tail + head});
        }
        lo = hi;
    }
    std::sort(selected.begin(),
              selected.end(),
              [](const auto& a, const auto& b) { return a.id < b.id; });
    return selected;
}

struct ManifestColumn {
    std::shared_ptr<milvus_storage::api::ColumnGroups> groups;
    size_t index;
};

ManifestColumn
ManifestField(const storage::FileManagerContext& context,
              const std::string& path,
              const std::string& column_name) {
    AssertInfo(context.loon_ffi_properties,
               "missing Analyze manifest reader properties");
    auto groups = std::make_shared<milvus_storage::api::ColumnGroups>(
        GetLoonManifest(path, context.loon_ffi_properties)->columnGroups());
    for (size_t i = 0; i < groups->size(); ++i) {
        const auto& names = groups->at(i)->columns;
        if (std::find(names.begin(), names.end(), column_name) != names.end())
            return {std::move(groups), i};
    }
    ThrowInfo(
        DataFormatBroken, "Analyze field {} absent from manifest", column_name);
}

std::unique_ptr<milvus_storage::api::ChunkReader>
OpenChunks(const storage::FileManagerContext& context,
           const ManifestColumn& column,
           const std::string& column_name,
           DataType data_type,
           int dim,
           bool nullable) {
    const auto field = storage::CreateArrowSchema(data_type, dim, nullable)
                           ->field(0)
                           ->WithName(column_name);
    auto columns = std::make_shared<std::vector<std::string>>(1, column_name);
    auto reader =
        milvus_storage::api::Reader::create(column.groups,
                                            arrow::schema({field}),
                                            columns,
                                            context.loon_ffi_properties);
    AssertInfo(reader, "cannot open Analyze manifest reader");
    if (storage::PluginLoader::GetInstance().getCipherPlugin()) {
        reader->set_keyretriever([](const std::string& meta) {
            return storage::KeyRetriever().GetKey(meta);
        });
    }
    return Unwrap(reader->get_chunk_reader(column.index, columns),
                  "open Analyze chunk reader");
}

int
FindVectorLeaf(parquet::arrow::FileReader& reader,
               const std::string& name,
               bool manifest) {
    int leaf = -1;
    for (const auto& field : reader.manifest().schema_fields) {
        const auto& meta = field.field->metadata();
        if (manifest ? field.field->name() == name
                     : meta && meta->Get(milvus_storage::ARROW_FIELD_ID_KEY)
                                       .ValueOr("") == name) {
            leaf = field.column_index;
            break;
        }
    }
    if (leaf < 0) {
        ThrowInfo(DataFormatBroken,
                  "Parquet Analyze vector field {} is missing",
                  name);
    }
    return leaf;
}

}  // namespace

int64_t
TrainingSampleRows(int64_t rows, int64_t clusters, double sample_ratio) {
    if (clusters <= 0 || rows < clusters) {
        ThrowInfo(DataFormatBroken,
                  "frozen Analyze input has fewer rows than keys");
    }
    if (!(sample_ratio > 0.0 && sample_ratio <= 1.0)) {
        sample_ratio = 0.10;
    }
    int64_t ratio_rows = static_cast<int64_t>(
        std::ceil(static_cast<double>(rows) * sample_ratio));
    return std::min(rows, std::max(clusters, ratio_rows));
}

TrainingReadStats
ReadTrainingBlocks(const storage::FileManagerContext& context,
                   int64_t field_id,
                   DataType data_type,
                   int dim,
                   bool nullable,
                   const std::vector<TrainingSegment>& segments,
                   int64_t sample_rows,
                   std::mt19937_64& random,
                   uint8_t* destination,
                   const std::function<void()>& check_canceled,
                   const BinlogVisitor& visit_binlog) {
    const int64_t row_bytes = GetDataTypeSize(data_type, dim);
    if (row_bytes <= 0 || dim <= 0)
        ThrowInfo(DataFormatBroken, "invalid Analyze sample vector width");
    struct Block {
        size_t segment;
        size_t file;
        int64_t group;
        int leaf;
        int64_t start;
        int64_t physical_rows;
        int64_t segment_start = 0;
    };
    struct ParquetFile {
        std::shared_ptr<arrow::fs::FileSystem> fs;
        std::string path;
    };
    const auto name = std::to_string(field_id);
    std::vector<ParquetFile> parquet_files;
    std::vector<std::optional<ManifestColumn>> plugins(segments.size());
    auto properties = storage::GetArrowReaderProperties(false);
    properties.set_batch_size(kAnalyzeBatchRows);
    properties.set_pre_buffer(false);
    auto open = [&](const ParquetFile& file) {
        return Unwrap(
            milvus_storage::MakeArrowFileReader(*file.fs,
                                                file.path,
                                                storage::GetReaderProperties(),
                                                properties),
            "open Analyze packed input");
    };
    std::vector<Block> blocks;
    std::vector<uint64_t> rows;
    int64_t total = 0;
    for (size_t s = 0; s < segments.size(); ++s) {
        check_canceled();
        const auto& input = segments[s];
        int64_t accounted = 0;
        auto append = [&](uint64_t count, Block block) {
            check_canceled();
            if (input.rows < accounted ||
                count > static_cast<uint64_t>(input.rows - accounted))
                ThrowInfo(DataFormatBroken,
                          "Analyze block counts exceed segment {}",
                          input.id);
            block.segment_start = accounted;
            accounted += count;
            blocks.push_back(block);
            rows.push_back(count);
        };
        auto parquet_file = [&](ParquetFile file,
                                int64_t start,
                                std::optional<int64_t> end) {
            check_canceled();
            auto reader = open(file);
            auto metadata = reader->parquet_reader()->metadata();
            const auto last = end.value_or(metadata->num_rows());
            if (start < 0 || last < start || last > metadata->num_rows())
                ThrowInfo(DataFormatBroken,
                          "Invalid Analyze Parquet fragment in {}",
                          file.path);
            const int leaf = FindVectorLeaf(*reader, name, end.has_value());
            int64_t lo = 0;
            for (int g = 0; g < metadata->num_row_groups(); ++g) {
                const auto n = metadata->RowGroup(g)->num_rows();
                if (n < 0 || n > metadata->num_rows() - lo)
                    ThrowInfo(DataFormatBroken,
                              "Invalid Analyze Parquet group length");
                const auto hi = lo + n;
                const auto first = std::max(lo, start);
                const auto take = std::min(hi, last) - first;
                if (take > 0)
                    append(take,
                           {s, parquet_files.size(), g, leaf, first - lo, n});
                lo = hi;
            }
            parquet_files.push_back(std::move(file));
        };
        if (!input.manifest.empty()) {
            auto column = ManifestField(context, input.manifest, name);
            auto& group = column.groups->at(column.index);
            if (group->format == LOON_FORMAT_PARQUET) {
                for (const auto& file : group->files) {
                    auto fs = Unwrap(
                        milvus_storage::FilesystemCache::getInstance().get(
                            context.loon_ffi_properties, file.path),
                        "open Analyze manifest filesystem");
                    auto uri =
                        Unwrap(milvus_storage::StorageUri::Parse(file.path),
                               "parse Analyze manifest object path");
                    parquet_file({std::move(fs), std::move(uri.key)},
                                 file.start_index,
                                 file.end_index);
                }
            } else {
                auto reader =
                    OpenChunks(context, column, name, data_type, dim, nullable);
                auto counts = Unwrap(reader->get_chunk_rows(),
                                     "read Analyze manifest chunk rows");
                for (size_t g = 0; g < counts.size(); ++g) {
                    if (counts[g] > INT64_MAX)
                        ThrowInfo(DataFormatBroken,
                                  "Analyze manifest chunk size overflows");
                    append(counts[g],
                           {s,
                            0,
                            static_cast<int64_t>(g),
                            -1,
                            0,
                            static_cast<int64_t>(counts[g])});
                }
                plugins[s] = std::move(column);
            }
        } else if (!input.packed_files.empty()) {
            for (const auto& path : input.packed_files)
                parquet_file({context.fs, path}, 0, std::nullopt);
        } else if (input.rows > 0) {
            append(input.rows, {s, 0, 0, -1, 0, input.rows});
        }
        if (accounted != input.rows || input.rows > INT64_MAX - total) {
            ThrowInfo(DataFormatBroken,
                      "Invalid frozen Analyze row count for segment {}",
                      input.id);
        }
        total += input.rows;
    }

    TrainingReadStats stats{blocks.size()};
    size_t current_segment = segments.size(), current_file = 0;
    std::unique_ptr<milvus_storage::api::ChunkReader> chunks;
    std::unique_ptr<parquet::arrow::FileReader> packed;
    for (const auto& slice : Select(rows, total, sample_rows, random)) {
        check_canceled();
        const auto& block = blocks[slice.id];
        const auto& input = segments[block.segment];
        const int64_t block_rows = rows[slice.id];
        const auto tail = std::min(slice.count, block_rows - slice.offset);
        const auto head = slice.count - tail;
        int64_t seen = 0;
        auto consume = [&](int64_t n, const RowAccessor& row_at) {
            check_canceled();
            if (n < 0 || n > block.physical_rows - seen || (n && !row_at))
                ThrowInfo(DataFormatBroken,
                          "Invalid Analyze training block length");
            stats.largest_batch_rows = std::max(stats.largest_batch_rows, n);
            const int64_t end = seen + n;
            auto copy_overlap = [&](int64_t first, int64_t last) {
                auto begin = std::max(first, seen);
                auto count = std::min(last, end) - begin;
                for (int64_t offset = 0; offset < count; ++offset) {
                    if ((offset & 1023) == 0) {
                        check_canceled();
                    }
                    const auto* row_ptr = row_at(begin - seen + offset);
                    if (row_ptr == nullptr) {
                        continue;  // Skip NULL vector row
                    }
                    if (destination != nullptr) {
                        std::memcpy(destination,
                                    row_ptr,
                                    static_cast<size_t>(row_bytes));
                        destination += row_bytes;
                    }
                    ++stats.valid_rows_sampled;
                }
            };
            if (head)
                copy_overlap(block.start, block.start + head);
            copy_overlap(block.start + slice.offset,
                         block.start + slice.offset + tail);
            seen = end;
        };
        auto consume_batch = [&](const std::shared_ptr<arrow::RecordBatch>&
                                     batch) {
            if (!batch || batch->num_columns() != 1) {
                ThrowInfo(DataFormatBroken,
                          "Invalid projected Analyze vector column");
            }
            const auto& col = batch->column(0);
            if (!col || (!nullable && col->null_count() != 0)) {
                ThrowInfo(DataFormatBroken,
                          "Invalid projected Analyze vector column");
            }
            if (col->type_id() == arrow::Type::FIXED_SIZE_BINARY) {
                if (col->type()->byte_width() != row_bytes) {
                    ThrowInfo(DataFormatBroken,
                              "Invalid projected Analyze vector column");
                }
                const auto& values =
                    static_cast<const arrow::FixedSizeBinaryArray&>(*col);
                const bool has_nulls = values.null_count() > 0;
                const uint8_t* base = values.raw_values();
                consume(values.length(), [&](int64_t r) -> const uint8_t* {
                    if (has_nulls && values.IsNull(r)) {
                        return nullptr;
                    }
                    return base + r * row_bytes;
                });
                return;
            }
            if (nullable && col->type_id() == arrow::Type::BINARY) {
                const auto& values =
                    static_cast<const arrow::BinaryArray&>(*col);
                const bool has_nulls = values.null_count() > 0;
                for (int64_t i = 0; i < values.length(); ++i) {
                    if (has_nulls && values.IsNull(i)) {
                        continue;
                    }
                    if (static_cast<int64_t>(values.value_length(i)) !=
                        row_bytes) {
                        ThrowInfo(DataFormatBroken,
                                  "Invalid projected Analyze nullable vector "
                                  "byte width {}, expected {}",
                                  values.value_length(i),
                                  row_bytes);
                    }
                }
                consume(values.length(), [&](int64_t r) -> const uint8_t* {
                    if (has_nulls && values.IsNull(r)) {
                        return nullptr;
                    }
                    const auto view = values.GetView(r);
                    if (view.data() == nullptr ||
                        static_cast<int64_t>(view.size()) != row_bytes) {
                        ThrowInfo(
                            DataFormatBroken,
                            "Invalid projected Analyze nullable vector row");
                    }
                    return reinterpret_cast<const uint8_t*>(view.data());
                });
                return;
            }
            if (nullable && col->type_id() == arrow::Type::LARGE_BINARY) {
                const auto& values =
                    static_cast<const arrow::LargeBinaryArray&>(*col);
                const bool has_nulls = values.null_count() > 0;
                for (int64_t i = 0; i < values.length(); ++i) {
                    if (has_nulls && values.IsNull(i)) {
                        continue;
                    }
                    if (values.value_length(i) != row_bytes) {
                        ThrowInfo(DataFormatBroken,
                                  "Invalid projected Analyze nullable vector "
                                  "byte width {}, expected {}",
                                  values.value_length(i),
                                  row_bytes);
                    }
                }
                consume(values.length(), [&](int64_t r) -> const uint8_t* {
                    if (has_nulls && values.IsNull(r)) {
                        return nullptr;
                    }
                    const auto view = values.GetView(r);
                    if (view.data() == nullptr ||
                        static_cast<int64_t>(view.size()) != row_bytes) {
                        ThrowInfo(
                            DataFormatBroken,
                            "Invalid projected Analyze nullable vector row");
                    }
                    return reinterpret_cast<const uint8_t*>(view.data());
                });
                return;
            }
            ThrowInfo(DataFormatBroken,
                      "Invalid projected Analyze vector column");
        };
        if (current_segment != block.segment) {
            packed.reset();
            chunks.reset();
            current_segment = block.segment;
        }
        if (plugins[block.segment]) {
            if (!chunks)
                chunks = OpenChunks(context,
                                    *plugins[block.segment],
                                    name,
                                    data_type,
                                    dim,
                                    nullable);
            consume_batch(Unwrap(chunks->get_chunk(block.group),
                                 "read sampled Analyze chunk"));
        } else if (block.leaf >= 0) {
            if (!packed || current_file != block.file) {
                packed = open(parquet_files[block.file]);
                current_file = block.file;
            }
            std::unique_ptr<arrow::RecordBatchReader> batches;
            Check(packed->GetRecordBatchReader(
                      {static_cast<int>(block.group)}, {block.leaf}, &batches),
                  "open sampled Analyze row group");
            for (;;) {
                check_canceled();
                auto batch =
                    Unwrap(batches->Next(), "read sampled Analyze batch");
                if (!batch)
                    break;
                consume_batch(batch);
            }
        } else {
            AssertInfo(visit_binlog, "missing Analyze V1 reader");
            visit_binlog(input.id, consume);
        }
        if (seen != block.physical_rows)
            ThrowInfo(DataFormatBroken,
                      "Analyze block length differs from frozen row count");
        ++stats.blocks_read;
        stats.rows_read += seen;
    }
    return stats;
}
}  // namespace milvus::clustering
