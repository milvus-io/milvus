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

#pragma once

#include <cstdint>
#include <functional>
#include <random>
#include <string>
#include <vector>

#include "storage/FileManager.h"

namespace milvus::clustering {

inline constexpr int64_t kAnalyzeBatchRows = 8192;

struct TrainingReadStats {
    size_t blocks = 0;
    size_t blocks_read = 0;
    int64_t rows_read = 0;
    int64_t valid_rows_sampled = 0;
    int64_t largest_batch_rows = 0;
};

struct TrainingSegment {
    int64_t id;
    int64_t rows;
    std::vector<std::string> packed_files;
    std::string manifest;
};

// RowAccessor returns a pointer to row_bytes for valid logical row r in [0, logical_rows),
// or nullptr when logical row r is NULL.
using RowAccessor = std::function<const uint8_t*(int64_t)>;
using TrainingBatchVisitor =
    std::function<void(int64_t logical_rows, const RowAccessor& row_at)>;
using BinlogVisitor = std::function<void(int64_t, const TrainingBatchVisitor&)>;

int64_t
TrainingSampleRows(int64_t rows,
                   double sample_ratio = 0.10,
                   int64_t train_size_limit_bytes = 0,
                   int64_t row_bytes = 0);

// Select physical V2 row groups and V3 chunks across the entire frozen input.
// NULL vector rows are automatically skipped; destination (when non-null) has space
// for up to sample_rows * row_bytes, and stats.valid_rows_sampled reports the exact
// number of non-null vectors written into destination.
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
                   const BinlogVisitor& visit_binlog = {});

}  // namespace milvus::clustering
