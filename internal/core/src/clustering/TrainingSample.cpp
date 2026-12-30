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

void
SelectIntoSegment(const std::vector<size_t>& seg_block_ids,
                  const std::vector<uint64_t>& rows,
                  int64_t seg_total,
                  int64_t seg_samples,
                  std::mt19937_64& random,
                  std::vector<BlockSlice>& selected) {
    if (seg_samples <= 0 || seg_total <= 0 || seg_block_ids.empty()) {
        return;
    }
    if (seg_samples > seg_total) {
        ThrowInfo(DataFormatBroken,
                  "Invalid Analyze segment sample size {} for {} rows",
                  seg_samples,
                  seg_total);
    }
    std::vector<size_t> order = seg_block_ids;
    std::shuffle(order.begin(), order.end(), random);
    const int64_t start =
        std::uniform_int_distribution<int64_t>(0, seg_total - 1)(random);
    const int64_t end = start + std::min(seg_samples, seg_total - start);
    const int64_t wrap = seg_samples - (end - start);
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
}

std::vector<BlockSlice>
SelectProportional(size_t num_segments,
                   const std::vector<int64_t>& seg_rows,
                   const std::vector<size_t>& block_segments,
                   const std::vector<uint64_t>& rows,
                   int64_t total,
                   int64_t samples,
                   std::mt19937_64& random) {
    if (samples <= 0 || samples > total) {
        ThrowInfo(DataFormatBroken,
                  "Invalid Analyze sample size {} for {} rows",
                  samples,
                  total);
    }
    std::vector<std::vector<size_t>> seg_blocks(num_segments);
    for (size_t id = 0; id < rows.size(); ++id) {
        if (rows[id] > 0) {
            seg_blocks[block_segments[id]].push_back(id);
        }
    }

    struct RemainderEntry {
        long double remainder;
        uint64_t tie_breaker;
        size_t seg_idx;
    };
    std::vector<int64_t> quotas(num_segments, 0);
    std::vector<RemainderEntry> remainders;
    remainders.reserve(num_segments);
    int64_t allocated = 0;
    for (size_t s = 0; s < num_segments; ++s) {
        const int64_t n = seg_rows[s];
        if (n <= 0) {
            continue;
        }
        const long double exact =
            (static_cast<long double>(n) * static_cast<long double>(samples)) /
            static_cast<long double>(total);
        const int64_t base =
            std::min<int64_t>(n, static_cast<int64_t>(std::floor(exact)));
        quotas[s] = base;
        allocated += base;
        if (base < n) {
            remainders.push_back(
                {exact - static_cast<long double>(base), random(), s});
        }
    }
    const int64_t deficit = samples - allocated;
    if (deficit > 0) {
        if (static_cast<size_t>(deficit) > remainders.size()) {
            ThrowInfo(DataFormatBroken,
                      "Analyze proportional sample quota deficit {} exceeds "
                      "eligible segments {}",
                      deficit,
                      remainders.size());
        }
        std::sort(remainders.begin(),
                  remainders.end(),
                  [](const RemainderEntry& a, const RemainderEntry& b) {
                      if (a.remainder != b.remainder) {
                          return a.remainder > b.remainder;
                      }
                      return a.tie_breaker > b.tie_breaker;
                  });
        for (int64_t i = 0; i < deficit; ++i) {
            ++quotas[remainders[static_cast<size_t>(i)].seg_idx];
        }
    }

    std::vector<BlockSlice> selected;
    for (size_t s = 0; s < num_segments; ++s) {
        if (quotas[s] > 0) {
            SelectIntoSegment(
                seg_blocks[s], rows, seg_rows[s], quotas[s], random, selected);
        }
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

std::optional<ManifestColumn>
ManifestField(const storage::FileManagerContext& context,
              const std::string& path,
              const std::string& column_name,
              bool nullable) {
    AssertInfo(context.loon_ffi_properties,
               "missing Analyze manifest reader properties");
    auto groups = std::make_shared<milvus_storage::api::ColumnGroups>(
        GetLoonManifest(path, context.loon_ffi_properties)->columnGroups());
    for (size_t i = 0; i < groups->size(); ++i) {
        const auto& names = groups->at(i)->columns;
        if (std::find(names.begin(), names.end(), column_name) != names.end())
            return ManifestColumn{std::move(groups), i};
    }
    if (nullable) {
        return std::nullopt;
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
               bool manifest,
               bool nullable) {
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
        if (nullable) {
            return -2;
        }
        ThrowInfo(DataFormatBroken,
                  "Parquet Analyze vector field {} is missing",
                  name);
    }
    return leaf;
}

}  // namespace

int64_t
TrainingSampleRows(int64_t rows,
                   double sample_ratio,
                   int64_t train_size_limit_bytes,
                   int64_t row_bytes) {
    if (rows <= 0) {
        ThrowInfo(DataFormatBroken,
                  "frozen Analyze input must have positive rows, got {}",
                  rows);
    }
    if (!(sample_ratio > 0.0 && sample_ratio <= 1.0)) {
        sample_ratio = 0.10;
    }
    const int64_t ratio_rows = std::max<int64_t>(
        1,
        std::min<int64_t>(rows,
                          static_cast<int64_t>(std::ceil(
                              static_cast<double>(rows) * sample_ratio))));
    if (train_size_limit_bytes > 0 && row_bytes > 0) {
        const uint64_t cap_u64 =
            std::max<uint64_t>(1ULL,
                               static_cast<uint64_t>(train_size_limit_bytes) /
                                   static_cast<uint64_t>(row_bytes));
        const int64_t limit_rows = static_cast<int64_t>(
            std::min<uint64_t>(static_cast<uint64_t>(rows), cap_u64));
        return std::min<int64_t>(ratio_rows, limit_rows);
    }
    return ratio_rows;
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
    std::vector<size_t> block_segments;
    std::vector<int64_t> seg_rows(segments.size(), 0);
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
            block_segments.push_back(s);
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
            const int leaf =
                FindVectorLeaf(*reader, name, end.has_value(), nullable);
            if (leaf == -2) {
                const auto n = last - start;
                if (n > 0) {
                    append(n, {s, 0, 0, -2, 0, n});
                }
                return;
            }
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
            auto maybe_col =
                ManifestField(context, input.manifest, name, nullable);
            if (!maybe_col.has_value()) {
                if (input.rows > 0) {
                    append(input.rows, {s, 0, 0, -2, 0, input.rows});
                }
            } else {
                auto& column = *maybe_col;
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
                    auto reader = OpenChunks(
                        context, column, name, data_type, dim, nullable);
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
        seg_rows[s] = input.rows;
        total += input.rows;
    }

    TrainingReadStats stats{blocks.size()};
    size_t current_segment = segments.size(), current_file = 0;
    std::unique_ptr<milvus_storage::api::ChunkReader> chunks;
    std::unique_ptr<parquet::arrow::FileReader> packed;
    for (const auto& slice : SelectProportional(segments.size(),
                                                seg_rows,
                                                block_segments,
                                                rows,
                                                total,
                                                sample_rows,
                                                random)) {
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
        if (block.leaf == -2) {
            consume(block.physical_rows,
                    [](int64_t) -> const uint8_t* { return nullptr; });
        } else if (plugins[block.segment]) {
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
