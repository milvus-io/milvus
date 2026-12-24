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

#include "mmap/ColumnInterface.h"
#include "segcore/AckResponder.h"
#include "segcore/ConcurrentVector.h"

namespace milvus::segcore {

// One field, shared by the insert record and readers. Reserving and publishing
// a row range is a segment operation, never a side effect of a column write.
class GrowingColumn final : public ColumnInterface,
                            public std::enable_shared_from_this<GrowingColumn> {
 public:
    GrowingColumn(const FieldMeta& field,
                  std::unique_ptr<VectorBase> storage,
                  ThreadSafeValidDataPtr validity,
                  std::shared_ptr<const AckResponder> published)
        : field_(field),
          storage_(std::move(storage)),
          validity_(std::move(validity)),
          published_(std::move(published)) {
    }

    ScanResult
    Scan(OpContext*, const ScanOptions& options) const override;

    TakeResultPtr
    Take(OpContext*, TakeOptions options) const override;

    void
    ReadArrayLengths(OpContext*,
                     const ArrayLengthRows& rows,
                     const ArrayLengthConsumer& consume) const override;

    bool
    IsNullable() const override {
        return validity_ != nullptr;
    }

    size_t
    NumRows() const override {
        return published_->GetAck();
    }

    size_t
    DataByteSize() const override {
        // SegmentGrowingImpl accounts for growing data on insert and load.
        return 0;
    }

    bool
    CoversRowPrefix(OpContext*, size_t count) const override {
        return count <= NumRows();
    }

    bool
    CellsLoaded(const int64_t* offsets, int64_t count) const override;

    VectorBase&
    Storage() const {
        return *storage_;
    }

    const ThreadSafeValidDataPtr&
    Validity() const {
        return validity_;
    }

    void
    WriteRange(int64_t offset, int64_t count, const DataArray& data) {
        if (validity_) {
            validity_->set_data_raw(offset, count, &data, field_);
        }
        storage_->set_data_raw(offset, count, &data, field_);
    }

 private:
    class Cursor;
    class Result;
    class Reader;

    bool
    Supports(TargetType target) const;

    ChunkReadMode
    GetChunkReadMode(TargetType target) const override;

    FieldMeta field_;
    std::unique_ptr<VectorBase> storage_;
    ThreadSafeValidDataPtr validity_;
    std::shared_ptr<const AckResponder> published_;
};

}  // namespace milvus::segcore
