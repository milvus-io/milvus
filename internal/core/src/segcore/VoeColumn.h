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

#include <memory>
#include <optional>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include "common/Types.h"
#include "mmap/ColumnInterface.h"

namespace milvus {
class ChunkStorage;
class StructElementOffsetsSealed;
namespace segcore {

class SegmentLoadInfo;
class SealedFieldLayout;

// A column's structure data belongs to the read snapshot. Reopen may replace
// it without replacing the underlying binlog column.
class VoeColumn {
 public:
    using Bindings = std::unordered_map<FieldId, std::shared_ptr<VoeColumn>>;
    using Rows = ColumnInterface::ArrayLengthRows;

    // The root covers segment rows. For a child, the caller knows its
    // position count from the parent mapping in the same snapshot.
    struct Domain {
        size_t level;
        int64_t size;
    };

    static void
    Bind(OpContext* ctx,
         const SegmentLoadInfo& info,
         const SealedFieldLayout& layout,
         const std::unordered_map<FieldId, std::shared_ptr<ChunkStorage>>&
             fields,
         Bindings& bindings);

    // nullopt asks the caller to replay the entire range/Take on its binlog
    // column. Neither partial bits nor cursor movement escape a failed read.
    std::optional<TargetBitmap>
    ReadValidity(OpContext* ctx,
                 const Rows& rows,
                 std::optional<Domain> domain = {}) const;

    std::optional<std::vector<int64_t>>
    ReadArrayLengths(OpContext* ctx,
                     const Rows& rows,
                     std::optional<Domain> domain = {}) const;

    // nullopt allows retry after an open failure. A null column means the
    // snapshot has no materialized array at this path.
    std::optional<std::unique_ptr<VoeColumn>>
    BindJsonArray(OpContext* ctx,
                  int64_t field,
                  const std::string& pointer) const;

    std::shared_ptr<StructElementOffsetsSealed>
    ReadStructOffsets(OpContext* ctx, int64_t rows) const;

    bool
    SameRoot(const VoeColumn& other) const {
        return levels_.front().offsets == other.levels_.front().offsets &&
               levels_.front().validity == other.levels_.front().validity;
    }

 private:
    struct Group;
    struct Stream;
    struct Level {
        std::shared_ptr<Stream> validity;
        std::shared_ptr<Stream> offsets;
    };

    VoeColumn(std::shared_ptr<Group> group, int64_t version)
        : group_(std::move(group)), version_(version) {
    }

    bool
    Prepare(OpContext* ctx, Stream& value, int64_t size) const;

    template <typename Consume>
    bool
    Read(OpContext* ctx,
         Stream& value,
         const Rows& rows,
         int64_t size,
         Consume consume) const;

    // Immutable files can survive Reopen. The diagnostic version cannot.
    const std::shared_ptr<Group> group_;
    // A backfilled Struct child can own its inner streams separately.
    std::shared_ptr<Group> child_group_;
    const int64_t version_;
    std::vector<Level> levels_;
};

}  // namespace segcore
}  // namespace milvus
