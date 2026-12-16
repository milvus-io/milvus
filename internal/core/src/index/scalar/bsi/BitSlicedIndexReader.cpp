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

#include "index/scalar/bsi/BitSlicedIndexReader.h"

#include <mutex>
#include <utility>

#include "cachinglayer/Utils.h"
#include "common/EasyAssert.h"
#include "index/contracts/query/IIndexReaderBase.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/scalar/ScalarIndexUtils.h"

namespace milvus::index {
namespace {

template <BitSlicedIndexValue T>
class CachedBitSlicedIndex final
    : public IIndex,
      public std::enable_shared_from_this<CachedBitSlicedIndex<T>> {
 public:
    using Slot = cachinglayer::CacheSlot<BitSlicedIndex<T>>;

    CachedBitSlicedIndex(std::shared_ptr<Slot> slot, int64_t count)
        : slot_(std::move(slot)), count_(count) {
        AssertInfo(slot_ != nullptr, "bit-sliced index requires a cache slot");
        AssertInfo(count_ >= 0, "bit-sliced index count must not be negative");
    }

    IndexMetadata
    Metadata() const override {
        return {kBitSlicedIndexCaps, Domain::Row, CppDataType<T>(), count_};
    }

    IIndexReaderBasePtr
    CreateReader(milvus::OpContext* op_ctx) const override;

    void
    CancelWarmup() const override {
        slot_->CancelWarmup();
    }

    bool
    IsCached() const override {
        return slot_->IsCached(0);
    }

    // The kernel, loaded if the cache does not hold it. The returned pointer
    // keeps it in the cache for as long as it is held.
    std::shared_ptr<const BitSlicedIndex<T>>
    Pin(milvus::OpContext* op_ctx) const {
        std::shared_ptr<const BitSlicedIndex<T>> kernel;
        if (const auto* resident = slot_->TryBorrowCell(0)) {
            // The slot never evicts this cell, so keeping the slot alive is
            // enough.
            kernel = {slot_, resident};
        } else {
            auto pin =
                cachinglayer::SemiInlineGet(slot_->PinCells(op_ctx, {0}));
            const auto* cell = pin->get_ith_cell(0);
            kernel = {std::move(pin), cell};
        }
        AssertInfo(
            kernel != nullptr && kernel->Count() == static_cast<size_t>(count_),
            "bit-sliced index storage disagrees with index metadata");
        return kernel;
    }

 private:
    std::shared_ptr<Slot> slot_;
    int64_t count_;
};

template <BitSlicedIndexValue T>
class BitSlicedIndexReader final : public IIndexReaderBase,
                                   public IScalarPredicateReader<T>,
                                   public INullReader {
 public:
    BitSlicedIndexReader(std::shared_ptr<const CachedBitSlicedIndex<T>> index,
                         milvus::OpContext* op_ctx)
        : index_(std::move(index)), op_ctx_(op_ctx) {
    }

    // IIndexReaderBase
    void
    Prefetch(milvus::OpContext* ctx = nullptr) const override {
        static_cast<void>(Kernel(ctx));
    }

    ReaderCaps
    Caps() const override {
        return kBitSlicedIndexCaps;
    }

    Domain
    CoordDomain() const override {
        return Domain::Row;
    }

    int64_t
    Count() const override {
        return *index_->Metadata().count;
    }

    DataType
    ValueType() const override {
        return CppDataType<T>();
    }

    // IScalarPredicateReader<T>
    TargetBitmap
    In(size_t n, const T* values) const override {
        return Kernel().In(n, values);
    }

    TargetBitmap
    NotIn(size_t n, const T* values) const override {
        return Kernel().NotIn(n, values);
    }

    TargetBitmap
    Range(const T& value, CompareOp op) const override {
        return Kernel().Range(value, op);
    }

    TargetBitmap
    Range(const T& lo, bool lo_inc, const T& hi, bool hi_inc) const override {
        return Kernel().Range(lo, lo_inc, hi, hi_inc);
    }

    // INullReader
    TargetBitmap
    IsNull() const override {
        return Kernel().IsNull();
    }

    TargetBitmap
    IsNotNull() const override {
        return Kernel().IsNotNull();
    }

 private:
    // Pinned on first use, at most once, also when queries run concurrently.
    const BitSlicedIndex<T>&
    Kernel(milvus::OpContext* ctx = nullptr) const {
        std::call_once(pin_once_, [this, ctx] {
            kernel_ = index_->Pin(ctx ? ctx : op_ctx_);
        });
        return *kernel_;
    }

    std::shared_ptr<const CachedBitSlicedIndex<T>> index_;
    milvus::OpContext* const op_ctx_;
    mutable std::once_flag pin_once_;
    mutable std::shared_ptr<const BitSlicedIndex<T>> kernel_;
};

template <BitSlicedIndexValue T>
IIndexReaderBasePtr
CachedBitSlicedIndex<T>::CreateReader(milvus::OpContext* op_ctx) const {
    return std::make_unique<BitSlicedIndexReader<T>>(this->shared_from_this(),
                                                     op_ctx);
}

}  // namespace

template <BitSlicedIndexValue T>
IndexPtr
CreateBitSlicedIndex(
    std::shared_ptr<cachinglayer::CacheSlot<BitSlicedIndex<T>>> slot,
    int64_t count) {
    return std::make_shared<CachedBitSlicedIndex<T>>(std::move(slot), count);
}

template IndexPtr
CreateBitSlicedIndex<int8_t>(
    std::shared_ptr<cachinglayer::CacheSlot<BitSlicedIndex<int8_t>>> slot,
    int64_t count);
template IndexPtr
CreateBitSlicedIndex<int16_t>(
    std::shared_ptr<cachinglayer::CacheSlot<BitSlicedIndex<int16_t>>> slot,
    int64_t count);
template IndexPtr
CreateBitSlicedIndex<int32_t>(
    std::shared_ptr<cachinglayer::CacheSlot<BitSlicedIndex<int32_t>>> slot,
    int64_t count);
template IndexPtr
CreateBitSlicedIndex<int64_t>(
    std::shared_ptr<cachinglayer::CacheSlot<BitSlicedIndex<int64_t>>> slot,
    int64_t count);

}  // namespace milvus::index
