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
#include <memory>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "common/Types.h"
#include "common/Vector.h"

namespace milvus {

/**
 * @brief A bitmap that may hold no storage.
 *
 * A bitmap whose bits are all zero is kept without storage (all zero). The
 * read accessors answer from that state directly, so a bitmap that never
 * gets a bit set never allocates. The raw bits are reachable only through
 * Materialize(), which makes every allocation site explicit.
 *
 * Operators use it for the exclusion mask they exchange: bit i set means row
 * (or element) i is excluded. That mask has no validity; operators normalize
 * UNKNOWN to "excluded" before handing it downstream. In the common "no
 * filter, no delete" case nothing is excluded and nothing is allocated.
 *
 * Not thread safe: like any operator output it is owned by one driver.
 */
class LazyBitmap {
 public:
    // A bitmap of `size` zero bits. Allocates no storage.
    static LazyBitmap
    MakeAllZero(size_t size) {
        return LazyBitmap(size);
    }

    LazyBitmap(const LazyBitmap&) = delete;
    LazyBitmap&
    operator=(const LazyBitmap&) = delete;

    LazyBitmap(LazyBitmap&& other) noexcept
        : size_(std::exchange(other.size_, 0)),
          data_(std::exchange(other.data_, nullptr)),
          owned_(std::move(other.owned_)),
          owner_(std::move(other.owner_)) {
    }

    LazyBitmap&
    operator=(LazyBitmap&& other) noexcept {
        if (this != &other) {
            size_ = std::exchange(other.size_, 0);
            data_ = std::exchange(other.data_, nullptr);
            owned_ = std::move(other.owned_);
            owner_ = std::move(other.owner_);
        }
        return *this;
    }

    // Takes ownership of the bitmap and its backing buffer.
    explicit LazyBitmap(TargetBitmap&& bits)
        : size_(bits.size()), data_(bits.data()), owned_(std::move(bits)) {
    }

    // The owner keeps data alive. The buffer must be exclusively writable
    // for the lifetime of the mask. Never borrow a shared immutable posting.
    static LazyBitmap
    Borrow(std::shared_ptr<const void> owner, void* data, size_t size) {
        AssertInfo(data != nullptr || size == 0,
                   "LazyBitmap cannot borrow null storage");
        LazyBitmap bitmap(size);
        bitmap.data_ = data;
        bitmap.owner_ = std::move(owner);
        return bitmap;
    }

    size_t
    size() const {
        return size_;
    }

    // True once the bitmap has storage. It is about the storage, not the
    // bits: a materialized bitmap may still have no bit set. Use none() to
    // ask about the bits.
    bool
    IsMaterialized() const {
        return data_ != nullptr;
    }

    // No bit is set.
    bool
    none() const {
        return data_ == nullptr || view().none();
    }

    // Every bit is set.
    bool
    all() const {
        if (data_ == nullptr) {
            return size_ == 0;
        }
        return view().all();
    }

    // Number of set bits.
    size_t
    count() const {
        return data_ == nullptr ? 0 : view().count();
    }

    // Returns the writable bits, allocating a zeroed bitmap first if this is
    // still all zero. Call this only when the bits themselves are needed: to
    // set them, or to hand the storage to code that takes a bitmap.
    //
    // This is a temporary way out. Handing out the storage forces the
    // allocation, so callers should move to operations on LazyBitmap itself
    // and stop taking the bits.
    TargetBitmapView
    Materialize() {
        if (data_ == nullptr && size_ > 0) {
            owned_ = TargetBitmap(size_);
            data_ = owned_.data();
        }
        return view();
    }

 private:
    explicit LazyBitmap(size_t size) : size_(size) {
    }

    TargetBitmapView
    view() const {
        return TargetBitmapView(data_, size_);
    }

    size_t size_;
    // Null while the bitmap is all zero.
    void* data_{nullptr};
    TargetBitmap owned_;
    // Only borrowed buffers need an external owner.
    std::shared_ptr<const void> owner_;
};

/**
 * @brief Carries a LazyBitmap through the operator pipeline as the single
 * child of a RowVector. Operators use it for their exclusion mask.
 */
class LazyBitmapVector final : public BaseVector {
 public:
    explicit LazyBitmapVector(LazyBitmap&& bitmap)
        : BaseVector(DataType::INT8, bitmap.size()),
          bitmap_(std::move(bitmap)) {
    }

    LazyBitmap&
    bitmap() {
        return bitmap_;
    }

    const LazyBitmap&
    bitmap() const {
        return bitmap_;
    }

    void
    resize(vector_size_t, bool = true) override {
        AssertInfo(false, "Cannot resize a LazyBitmapVector");
    }

    VectorPtr
    cloneEmpty(vector_size_t size) const override {
        return std::make_shared<LazyBitmapVector>(
            LazyBitmap::MakeAllZero(size));
    }

 private:
    LazyBitmap bitmap_;
};

using LazyBitmapVectorPtr = std::shared_ptr<LazyBitmapVector>;

// Wraps a bitmap into the RowVector shape operators exchange.
inline RowVectorPtr
MakeLazyBitmapOutput(LazyBitmap&& bitmap) {
    return std::make_shared<RowVector>(std::vector<VectorPtr>{
        std::make_shared<LazyBitmapVector>(std::move(bitmap))});
}

// Returns the LazyBitmapVector held by `vector` (either `vector` itself or
// the first child of a RowVector), or nullptr if there is none.
inline LazyBitmapVectorPtr
TryGetLazyBitmapVector(const VectorPtr& vector) {
    if (auto bitmap = std::dynamic_pointer_cast<LazyBitmapVector>(vector)) {
        return bitmap;
    }
    if (auto row = std::dynamic_pointer_cast<RowVector>(vector)) {
        if (!row->childrens().empty()) {
            return std::dynamic_pointer_cast<LazyBitmapVector>(row->child(0));
        }
    }
    return nullptr;
}

// Same as TryGetLazyBitmapVector, but the bitmap must be there.
inline LazyBitmapVectorPtr
GetLazyBitmapVector(const VectorPtr& vector) {
    auto bitmap = TryGetLazyBitmapVector(vector);
    AssertInfo(bitmap != nullptr, "operator input must carry a LazyBitmap");
    return bitmap;
}

}  // namespace milvus
