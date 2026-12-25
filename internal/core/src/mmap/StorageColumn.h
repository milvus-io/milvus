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

#include <mutex>

#include "common/FieldMeta.h"
#include "milvus-storage/column_loader.h"
#include "mmap/ColumnInterface.h"

namespace milvus {

// A sealed column backed by Storage's single-field accessor.
class StorageColumn final : public ColumnInterface {
 public:
    StorageColumn(FieldMeta field_meta,
                  milvus_storage::api::LoadedColumn column);

    static bool
    Supports(const FieldMeta& field);

    const milvus_storage::api::LoadedColumn&
    Loaded() const {
        return loaded_;
    }

    ScanResult
    Scan(OpContext* ctx, const ScanOptions& options) const override;

    TakeResultPtr
    Take(OpContext* ctx, TakeOptions options) const override;

    ChunkReadMode
    GetChunkReadMode(TargetType target) const override;

    RowRange
    GetChunkRowRange(OpContext* ctx, int64_t row) const override;

    bool
    IsNullable() const override {
        return field_.is_nullable();
    }

    size_t
    NumRows() const override {
        return loaded_.num_rows;
    }

    bool
    CoversRowPrefix(OpContext*, size_t rows) const override {
        return rows <= NumRows();
    }

    size_t
    DataByteSize() const override {
        // No column payload is resident between requests.
        return 0;
    }

    bool
    CellsLoaded(const int64_t*, int64_t count) const override {
        return count == 0;
    }

 private:
    class Cursor;

    const std::vector<int64_t>&
    Boundaries(OpContext* ctx) const;

    const FieldMeta field_;
    const milvus_storage::api::LoadedColumn loaded_;
    mutable std::once_flag metadata_once_;
    mutable std::vector<int64_t> boundaries_;
};

}  // namespace milvus
