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
    int64_t largest_batch_rows = 0;
};

struct TrainingSegment {
    int64_t id;
    int64_t rows;
    std::vector<std::string> packed_files;
    std::string manifest;
};

using TrainingBatchVisitor = std::function<void(const uint8_t*, int64_t)>;
using BinlogVisitor = std::function<void(int64_t, const TrainingBatchVisitor&)>;

int64_t
TrainingSampleRows(int64_t rows,
                   int64_t clusters,
                   int64_t max_train_bytes = 0,
                   int64_t row_bytes = 0,
                   double sample_ratio = 0.10);

// Select physical V2 row groups and V3 chunks across the entire frozen input.
// A V1 segment is one logical block streamed with the existing binlog reader.
TrainingReadStats
ReadTrainingBlocks(const storage::FileManagerContext& context,
                   int64_t field_id,
                   DataType data_type,
                   int dim,
                   const std::vector<TrainingSegment>& segments,
                   int64_t sample_rows,
                   std::mt19937_64& random,
                   uint8_t* destination,
                   const std::function<void()>& check_canceled,
                   const BinlogVisitor& visit_binlog = {},
                   const std::function<void(int64_t, const uint8_t*, int64_t)>&
                       visit_sample = {});

}  // namespace milvus::clustering
