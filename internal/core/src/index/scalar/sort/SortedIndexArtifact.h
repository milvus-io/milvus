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

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "common/Types.h"
#include "index/scalar/sort/IndexStructure.h"
#include "index/scalar/sort/SortedStringPostingList.h"
#include "storage/artifact/Artifact.h"
#include "storage/artifact/FileSink.h"

// Numeric and string artifacts remain separate because their persisted layouts
// differ.

namespace milvus::index {

struct SortedStringPackedPlan {
    size_t bytes{0};
    uint32_t version{0};
};

// Computes the packed sorted-string payload size and the format version to
// persist: sort_format::kStringWrappedVersion iff a stored offset wraps.
// Takes the byte length of each value and the row count of each posting.
// Throws Unsupported if a value or posting exceeds a packed-format limit.
SortedStringPackedPlan
PlanSortedStringPayload(const std::vector<size_t>& value_sizes,
                        const std::vector<size_t>& posting_sizes);

struct BlockPolicy {
    bool by_rows;
    size_t limit;
};

class SortedArtifact : public storage::Artifact {
 public:
    virtual void
    SerializeBlocks(storage::IndexEntryWriter& writer,
                    BlockPolicy policy) const = 0;
};

template <typename T>
class SortedIndexArtifact final : public SortedArtifact {
 public:
    // `exact_offsets`: `idx_to_offsets` holds -1 for every invalid coordinate
    // and a position in [0, data.size()) for every valid one. The single-cell
    // V3 layout then records sort_format::kIdxToOffsetsExact.
    SortedIndexArtifact(std::vector<IndexStructure<T>> data,
                        TargetBitmap valid_bitset,
                        std::vector<int32_t> idx_to_offsets,
                        size_t total_num_rows,
                        bool nested,
                        bool exact_offsets);

    ~SortedIndexArtifact() override;

    void
    SerializeBlocks(storage::IndexEntryWriter& writer,
                    BlockPolicy policy) const override;

    void
    Serialize(storage::FileSink& sink) const override;
    void
    Serialize(storage::IndexEntryWriter& writer) const override;

 private:
    // Share encoding while selecting the existing format at compile time.
    template <typename Output>
    void
    SerializeImpl(Output& sink) const;

    std::vector<IndexStructure<T>> data_;
    TargetBitmap valid_bitset_;
    std::vector<int32_t> idx_to_offsets_;
    size_t total_num_rows_{0};
    bool nested_{false};
    bool exact_offsets_{false};
};

class SortedStringIndexArtifact final : public SortedArtifact {
 public:
    SortedStringIndexArtifact(
        std::vector<std::string> unique_values,
        std::vector<SortedStringPostingList> posting_lists,
        TargetBitmap valid_bitset,
        std::vector<int32_t> idx_to_offsets,
        size_t total_num_rows,
        bool nested);

    ~SortedStringIndexArtifact() override;

    void
    SerializeBlocks(storage::IndexEntryWriter& writer,
                    BlockPolicy policy) const override;

    void
    Serialize(storage::FileSink& sink) const override;
    void
    Serialize(storage::IndexEntryWriter& writer) const override;

 private:
    // Share encoding while selecting the existing format at compile time.
    template <typename Output>
    void
    SerializeImpl(Output& sink) const;

    std::vector<std::string> unique_values_;
    std::vector<SortedStringPostingList> posting_lists_;
    TargetBitmap valid_bitset_;
    std::vector<int32_t> idx_to_offsets_;
    size_t total_num_rows_{0};
    bool nested_{false};
};

}  // namespace milvus::index
