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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "common/EasyAssert.h"
#include "index/contracts/IIndex.h"

namespace milvus::index {

// An opaque lifetime pin on ONE published Index version and its coverage.
// Count, validity/offset mapping and dependency lifetimes belong to that record;
// the family decides whether the query engine itself is immutable. Copies retain
// the record; moves leave the source empty. Reader references and query-interface
// pointers must not outlive the pin. See README.md.
class GrowingIndexSnapshotPin {
 public:
    GrowingIndexSnapshotPin() = default;

    explicit operator bool() const noexcept {
        return snapshot_ != nullptr;
    }

    const IIndexReaderBase&
    Reader() const {
        AssertInfo(snapshot_ != nullptr,
                   "reader access through an empty snapshot pin");
        return *reader_;
    }

    // Segment row prefix [0, end), NOT the reader's local ID cardinality.
    // An empty pin covers no rows, but is distinct from a published empty reader.
    int64_t
    CoveredRowEnd() const noexcept {
        return snapshot_ ? snapshot_->covered_row_end : 0;
    }

 private:
    friend class IGrowingIndex;

    struct Snapshot {
        Snapshot(IndexPtr value, int64_t end)
            : index(std::move(value)), covered_row_end(end) {
        }

        const IndexPtr index;
        const int64_t covered_row_end;
    };

    GrowingIndexSnapshotPin(std::shared_ptr<const Snapshot> snapshot,
                            milvus::OpContext* op_ctx,
                            std::optional<int64_t> query_row_end)
        : snapshot_(std::move(snapshot)),
          reader_(snapshot_
                      ? (query_row_end ? snapshot_->index->CreateReaderForRows(
                                             op_ctx, *query_row_end)
                                       : snapshot_->index->CreateReader(op_ctx))
                      : nullptr) {
    }

    // Copies of this pin share its request reader; separate pins create their
    // own readers while retaining the same published Index version.
    std::shared_ptr<const Snapshot> snapshot_;
    std::shared_ptr<const IIndexReaderBase> reader_;
};

// Segment uniquely owns this long-lived publisher. Append input and query
// capabilities are independent mixins, not subclasses per reader capability.
class IGrowingIndex {
 public:
    virtual ~IGrowingIndex() = default;

    // Writer-side maintenance hook for deferred publishers such as Tantivy
    // and R-Tree. Callers may invoke it before pinning, but committing is not
    // intrinsically required to pin an already published record. Synchronous
    // publishers need no publication work here and must not wait for their
    // in-flight Build/Add. Errors propagate instead of being masked by an old
    // generation; a vector owner only checks an already published poison.
    virtual void
    CommitIfNeeded() {
    }

    // Optional raw-backed accelerators observe an already visible prefix.
    // This notification must neither wait for a build nor fail the write.
    virtual void
    OnRawDataReady(int64_t row_end) noexcept {
    }

    // For an already-built owner, force every successfully accepted row into a
    // published read record before returning. Load/reopen use this stronger
    // boundary; interval-based query commits continue to use CommitIfNeeded().
    // An owner below its build threshold may remain unbuilt with an empty pin.
    // Optional raw-backed sorted owners remain cold while a background build
    // is pending/failed. Flush requests a rebuild without waiting; request pins
    // cover the visible boundary with sorted prefix plus raw tail. Their build
    // failures do not propagate through write visibility or query maintenance.
    // A vector owner whose first cold Build fails may do the same even at or
    // above the threshold, but only while no engine was ever published and the
    // complete raw source remains available for query fallback and a later
    // Build attempt. Flush must not turn either safe raw fallback into a
    // partially published Index. Once an engine is built, Add failure is
    // terminal and propagates; it cannot be treated as raw fallback.
    virtual void
    Flush() = 0;

    // Pin a published version and create a request reader without index I/O.
    // op_ctx is borrowed until this pin and all its copies are released.
    virtual GrowingIndexSnapshotPin
    PinSnapshot(milvus::OpContext* op_ctx = nullptr,
                std::optional<int64_t> query_row_end = std::nullopt) const {
        AssertInfo(!query_row_end || *query_row_end >= 0,
                   "growing query row bound must be nonnegative");
        std::shared_ptr<const GrowingIndexSnapshotPin::Snapshot> snapshot;
        {
            std::lock_guard<std::mutex> lock(snapshot_mutex_);
            snapshot = snapshot_;
        }
        return GrowingIndexSnapshotPin(
            std::move(snapshot), op_ctx, query_row_end);
    }

    virtual DataType
    ValueType() const = 0;
    virtual std::string
    Family() const = 0;

    // Report tracked index-owned allocation bytes, including storage retained
    // by older pins. Excludes borrowed raw columns; this is not process RSS.
    // nullopt means unavailable, not zero. Implementations must support
    // concurrent append/read and must not load, charge or refund resources here.
    virtual std::optional<size_t>
    MemoryUsage() const {
        return std::nullopt;
    }

 protected:
    static GrowingIndexSnapshotPin
    MakeSnapshotPin(IndexPtr index,
                    int64_t covered_row_end,
                    milvus::OpContext* op_ctx) {
        return GrowingIndexSnapshotPin(
            std::make_shared<const GrowingIndexSnapshotPin::Snapshot>(
                std::move(index), covered_row_end),
            op_ctx,
            covered_row_end);
    }

    // The writer must serialize append/publication work and supply an Index
    // record whose Count, validity/offset mapping, dependency lifetime and
    // Segment coverage are fixed together. Completing a higher reserved range
    // does not close an earlier hole. Null rows count toward coverage; element
    // cardinality does not determine row coverage. Tantivy/R-Tree records bind
    // immutable engine views. A Knowhere record may bind one live Add/Search
    // engine, provided every operation obeys the record's fixed physical prefix
    // and the engine supplies its own Add/Search concurrency safety. `const`
    // alone does not provide either guarantee. The pin freezes the logical and
    // physical prefix metadata, not the ANN hits produced later by a shared
    // live engine. If constructing, validating, or allocating this publication
    // fails, the current record remains intact; a retry publishes the already
    // accepted engine state and must not repeat Add.
    void
    PublishSnapshot(IndexPtr index, int64_t covered_row_end) {
        AssertInfo(index != nullptr && covered_row_end >= 0,
                   "invalid growing snapshot publication");
        std::shared_ptr<const GrowingIndexSnapshotPin::Snapshot> next =
            std::make_shared<const GrowingIndexSnapshotPin::Snapshot>(
                std::move(index), covered_row_end);
        {
            std::lock_guard<std::mutex> lock(snapshot_mutex_);
            AssertInfo(
                !snapshot_ || covered_row_end >= snapshot_->covered_row_end,
                "growing snapshot coverage must not decrease");
            snapshot_.swap(next);
        }
        // Drop the previous publication outside the lock. Existing pins retain
        // it independently, including after the IGrowingIndex is destroyed.
    }

 private:
    mutable std::mutex snapshot_mutex_;
    std::shared_ptr<const GrowingIndexSnapshotPin::Snapshot> snapshot_;
};

// Non-owning input views. Append must consume/copy borrowed storage before it
// returns. Null validity means all rows valid. These batches represent flat
// rows; nested column ingestion needs an explicit offsets/validity view and
// must not silently interpret element count as row_count.
template <typename T>
struct ScalarBatch {
    size_t row_count;
    const T* values;
    const bool* valid;
};

using TextBatch = ScalarBatch<std::string_view>;

// T is the physical element type for dense input and a sparse-row type for
// sparse input. Dense input contains row_count * dim elements; sparse input
// contains row_count row objects. dim is the schema/batch dimension respectively.
template <typename T>
struct VectorBatch {
    size_t row_count;
    const T* values;
    int64_t dim;
    const bool* valid;
};

template <typename Batch>
class IAppendable {
 public:
    virtual ~IAppendable() = default;

    // row_begin is a Segment row offset. Success means input was accepted,
    // not necessarily published. Failure must not publish input that was not
    // completely accepted; an earlier committed generation may still finish
    // publication. Partial engine writes require recovery before a later
    // publication. A retry of a wholly accepted immutable Segment row range
    // completes pending recovery/publication without adding it again. The
    // caller must not supply different payload for an already accepted range.
    virtual void
    Append(int64_t row_begin, const Batch& batch) = 0;
};

}  // namespace milvus::index
