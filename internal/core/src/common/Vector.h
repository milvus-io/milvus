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

#include "common/BitmapValidity.h"
#include "common/EasyAssert.h"
#include "Types.h"
#include "bitset/bitset.h"
#include "common/FieldData.h"
#include "common/FieldDataInterface.h"
#include "common/Types.h"

namespace milvus {
class BaseVector;
using VectorPtr = std::shared_ptr<BaseVector>;

/**
 * @brief base class for different type vector  
 * @todo implement full null value support
 */
class BaseVector {
 public:
    BaseVector(DataType data_type,
               size_t length,
               std::optional<size_t> null_count = std::nullopt)
        : type_kind_(data_type), length_(length), null_count_(null_count) {
    }
    virtual ~BaseVector() = default;

    int64_t
    size() const {
        return length_;
    }

    DataType
    type() const {
        return type_kind_;
    }

    int32_t
    elementSize() const {
        return GetDataTypeSize(type_kind_);
    };

    size_t
    nullCount() const {
        return null_count_.has_value() ? null_count_.value() : 0;
    }

    virtual void
    resize(vector_size_t newSize, bool setNotNull = true) {
        length_ = newSize;
    }

    /// Resets non-reusable buffers and updates child vectors by calling
    /// BaseVector::prepareForReuse.
    /// Base implementation checks and resets nulls buffer if needed. Keeps the
    /// nulls buffer if singly-referenced, mutable and has at least one null bit set.
    virtual void
    prepareForReuse();

    /// Creates a new empty instance of the same dynamic type with the given size.
    /// Used when cloning non-unique vectors to preserve the dynamic type.
    virtual VectorPtr
    cloneEmpty(vector_size_t size) const = 0;

 protected:
    DataType type_kind_;
    size_t length_;
    // todo: use null_count to skip some bitset operate
    std::optional<size_t> null_count_;
};

/**
 * SimpleVector abstracts over various Columnar Storage Formats,
 * it is used in custom functions.
 */
class SimpleVector : public BaseVector {
 public:
    SimpleVector(DataType data_type,
                 size_t length,
                 std::optional<size_t> null_count = std::nullopt)
        : BaseVector(data_type, length, null_count) {
    }

    virtual void*
    RawValueAt(size_t index, size_t size_of_element) = 0;

    virtual bool
    ValidAt(size_t index) = 0;
};

/**
 * @brief Single vector for scalar types
 * @todo using memory pool && buffer replace FieldData
 */
class ColumnVector final : public SimpleVector {
 public:
    ColumnVector(DataType data_type,
                 size_t length,
                 std::optional<size_t> null_count = std::nullopt,
                 DataType element_type = DataType::NONE)
        : SimpleVector(data_type, length, null_count),
          is_bitmap_(false),
          element_type_(element_type),
          valid_values_(length,
                        !null_count.has_value() || null_count.value() == 0) {
        if (data_type == DataType::ARRAY) {
            AssertInfo(element_type_ != DataType::NONE,
                       "ARRAY ColumnVector must specify an element type");
            values_ = std::make_shared<FieldData<Array>>(length, element_type_);
        } else {
            AssertInfo(
                element_type_ == DataType::NONE,
                "non-ARRAY ColumnVector type {} must not specify element "
                "type {}",
                data_type,
                element_type_);
            values_ = InitScalarFieldData(data_type, false, length);
        }
    }

    //    ColumnVector(FixedVector<bool>&& data)
    //        : BaseVector(DataType::BOOL, data.size()) {
    //        values_ =
    //            std::make_shared<FieldData<bool>>(DataType::BOOL, std::move(data));
    //    }

    // the size is the number of bits
    // TODO: separate the usage of bitmap from scalar field data
    ColumnVector(TargetBitmap&& bitmap, TargetBitmap&& valid_bitmap)
        : SimpleVector(DataType::INT8, bitmap.size()),
          is_bitmap_(true),
          valid_values_(std::move(valid_bitmap)) {
        values_ = std::make_shared<FieldBitsetImpl<uint8_t>>(DataType::INT8,
                                                             std::move(bitmap));
    }

    ColumnVector(TargetBitmap&& bitmap, BitmapValidity validity)
        : ColumnVector(std::move(bitmap), TargetBitmap{}) {
        SetValidity(std::move(validity));
    }

    ColumnVector(std::shared_ptr<const TargetBitmap> posting,
                 BitmapValidity validity)
        : SimpleVector(DataType::INT8, posting->size()),
          is_bitmap_(true),
          posting_(std::move(posting)) {
        SetValidity(std::move(validity));
    }

    ColumnVector(FieldDataPtr&& value,
                 TargetBitmap&& valid_bitmap,
                 size_t null_count,
                 DataType element_type = DataType::NONE)
        : SimpleVector(value ? value->get_data_type() : DataType::NONE,
                       value ? value->Length() : 0),
          is_bitmap_(false),
          element_type_(element_type),
          valid_values_(std::move(valid_bitmap)) {
        AssertInfo(value, "ColumnVector value cannot be null");
        AssertInfo(valid_values_.size() == length_,
                   "ColumnVector valid bitmap size {} must match length {}",
                   valid_values_.size(),
                   length_);
        AssertInfo(null_count <= length_,
                   "ColumnVector null count {} must not exceed length {}",
                   null_count,
                   length_);
        if (type() == DataType::ARRAY) {
            auto array_data =
                std::dynamic_pointer_cast<FieldData<Array>>(value);
            AssertInfo(array_data != nullptr,
                       "ARRAY ColumnVector requires FieldData<Array> backing");
            if (element_type_ == DataType::NONE) {
                element_type_ = array_data->get_element_type();
            }
            AssertInfo(element_type_ != DataType::NONE,
                       "ARRAY ColumnVector must specify an element type");
            AssertInfo(array_data->get_element_type() == element_type_,
                       "ARRAY FieldData element type {} does not match "
                       "ColumnVector element type {}",
                       array_data->get_element_type(),
                       element_type_);
        } else {
            AssertInfo(
                element_type_ == DataType::NONE,
                "non-ARRAY ColumnVector type {} must not specify element "
                "type {}",
                type(),
                element_type_);
        }
        values_ = std::move(value);
        null_count_ =
            null_count > 0 ? std::optional<size_t>(null_count) : std::nullopt;
    }

    ~ColumnVector() override = default;

    void*
    RawValueAt(size_t index, size_t size_of_element) override {
        return reinterpret_cast<char*>(GetRawData()) + index * size_of_element;
    }

    template <typename T>
    T
    ValueAt(size_t index) const {
        return ValueAtRef<T>(index);
    }

    // Like ValueAt, but returns a reference instead of a copy. The reference
    // is valid only while this vector is alive and unchanged.
    template <typename T>
    const T&
    ValueAtRef(size_t index) const {
        AssertInfo(index < length_, "ValueAtRef index out of range");
        return *(reinterpret_cast<const T*>(GetRawData()) + index);
    }

    template <typename T>
    void
    SetValueAt(size_t index, const T& value) {
        AssertInfo(index < length_, "SetValueAt index out of range");
        if constexpr (std::is_same_v<T, Array>) {
            AssertInfo(type() == DataType::ARRAY,
                       "Array value requires ARRAY ColumnVector");
            AssertInfo(value.get_element_type() == element_type_,
                       "ARRAY value element type {} does not match column "
                       "element type {}",
                       value.get_element_type(),
                       element_type_);
        }
        *(reinterpret_cast<T*>(GetRawData()) + index) = value;
    }

    void
    nullAt(size_t index) {
        MaterializeValidity();
        // Update null_count_ when setting a value to null
        if (valid_values_[index]) {
            // Was valid, now null: increment count
            null_count_ = null_count_.value_or(0) + 1;
        }
        valid_values_.set(index, false);
    }

    void
    clearNullAt(size_t index) {
        MaterializeValidity();
        // Update null_count_ when clearing a null value
        if (!valid_values_[index]) {
            // Was null, now valid: decrement count
            if (null_count_.has_value()) {
                null_count_ =
                    (null_count_.value() > 0) ? null_count_.value() - 1 : 0;
            }
        }
        valid_values_.set(index, true);
    }

    bool
    ValidAt(size_t index) override {
        if (!validity_) {
            return valid_values_[index];
        }
        return validity_->bits ? (*validity_->bits)[index]
                               : validity_->kind == ValidityKind::AllValid;
    }

    const uint64_t*
    BitmapWords() const {
        return posting_ ? posting_->data()
                        : static_cast<const uint64_t*>(values_->Data());
    }

    // Read-only pointers (including BitmapWords) are valid until the next
    // mutation or detach. Writers must have exclusive access to this column.
    const void*
    GetRawData() const {
        return posting_ ? posting_->data() : values_->Data();
    }

    void*
    GetRawData() {
        return MutableRawData();
    }

    void*
    MutableRawData() {
        if (posting_) {
            values_ = std::make_shared<FieldBitsetImpl<uint8_t>>(
                DataType::INT8, posting_->clone());
            posting_.reset();
        }
        return values_->Data();
    }

    void*
    GetValidRawData() {
        MaterializeValidity();
        return valid_values_.data();
    }

    // A writable mask has no cached statistics. Treat it as mixed even
    // when the caller has just filled it with ones.
    ValidityKind
    GetValidityKind() const {
        return validity_ ? validity_->kind : ValidityKind::Mixed;
    }

    uint64_t
    ValidityWord(size_t i) const {
        if (!validity_) {
            return valid_values_.data()[i];
        }
        if (validity_->bits) {
            return validity_->bits->data()[i];
        }
        return validity_->kind == ValidityKind::AllValid ? ~uint64_t{0} : 0;
    }

    void
    SetValidity(BitmapValidity validity) {
        AssertInfo(is_bitmap_ &&
                       (validity.kind == ValidityKind::Mixed
                            ? validity.bits && validity.bits->size() == length_
                            : !validity.bits),
                   "invalid bitmap validity");
        valid_values_ = TargetBitmap{};
        validity_ = std::move(validity);
        null_count_.reset();
    }

    template <typename As>
    const As*
    RawAsValues() const {
        return static_cast<const As*>(GetRawData());
    }

    template <typename As>
    As*
    RawAsValues() {
        return static_cast<As*>(MutableRawData());
    }

    bool
    IsBitmap() const {
        return is_bitmap_;
    }

    DataType
    element_type() const {
        return element_type_;
    }

    void
    resize(vector_size_t new_size, bool setNotNull = true) override {
        AssertInfo(!is_bitmap_, "Cannot resize bitmap column vector");
        auto old_size = length_;
        BaseVector::resize(new_size, setNotNull);
        if (type() == DataType::ARRAY) {
            auto array_data =
                std::dynamic_pointer_cast<FieldData<Array>>(values_);
            AssertInfo(array_data != nullptr,
                       "ARRAY ColumnVector requires FieldData<Array> backing");
            array_data->resize_array_data(new_size);
        } else {
            ResizeScalarFieldData(type(), new_size, values_);
        }

        if (new_size > old_size) {
            // Growing: new bits are added
            valid_values_.resize(new_size);
            if (setNotNull) {
                // All new bits are set to valid (true), no nulls added
                for (auto i = old_size; i < new_size; ++i) {
                    valid_values_.set(i, true);
                }
                // null_count_ unchanged (no new nulls)
            } else {
                // New bits default to null (false)
                for (auto i = old_size; i < new_size; ++i) {
                    valid_values_.set(i, false);
                }
                // Update null_count_: add (new_size - old_size) nulls
                null_count_ = null_count_.value_or(0) + (new_size - old_size);
            }
        } else if (new_size < old_size) {
            // Shrinking: need to count nulls in removed range and subtract
            size_t removed_nulls = 0;
            for (auto i = new_size; i < old_size; ++i) {
                if (!valid_values_[i]) {
                    ++removed_nulls;
                }
            }
            valid_values_.resize(new_size);
            // Update null_count_: subtract removed nulls
            if (removed_nulls > 0 && null_count_.has_value()) {
                null_count_ = (null_count_.value() >= removed_nulls)
                                  ? null_count_.value() - removed_nulls
                                  : 0;
            }
        }
        // If new_size == old_size, no change needed
    }

    void
    append(const ColumnVector& other) {
        // Validate that both vectors have the same type
        AssertInfo(type() == other.type(),
                   "Cannot append ColumnVector with different type: {} != {}",
                   static_cast<int>(type()),
                   static_cast<int>(other.type()));
        AssertInfo(element_type_ == other.element_type_,
                   "Cannot append ColumnVector with different element type: {} "
                   "!= {}",
                   element_type_,
                   other.element_type_);

        AssertInfo(!is_bitmap_ && !other.is_bitmap_,
                   "Cannot append bitmap vectors");
        auto old_size = length_;
        values_->FillFieldData(other.GetRawData(), other.size());

        auto values_length = values_->Length();
        AssertInfo(values_length >= old_size,
                   "ColumnVector append length mismatch: values_length {} < "
                   "old_size {}",
                   values_length,
                   old_size);
        length_ = values_length;
        valid_values_.resize(length_);

        // Copy validity from other
        for (size_t i = 0; i < other.size(); ++i) {
            valid_values_.set(old_size + i, other.valid_values_[i]);
        }

        // Update null_count_ by accumulating the original null_count_ and other's null count
        size_t other_nulls = 0;
        if (other.null_count_.has_value()) {
            // Use cached null_count_ if available
            other_nulls = other.null_count_.value();
        } else {
            // Compute null count from other.valid_values_ if not cached
            for (size_t i = 0; i < other.size(); ++i) {
                if (!other.valid_values_[i]) {
                    ++other_nulls;
                }
            }
        }

        // Accumulate null counts
        size_t total_nulls = null_count_.value_or(0) + other_nulls;
        null_count_ = (total_nulls > 0) ? std::optional<size_t>{total_nulls}
                                        : std::nullopt;
    }

    VectorPtr
    cloneEmpty(vector_size_t size) const override {
        return std::make_shared<ColumnVector>(
            type(), size, std::nullopt, element_type_);
    }

    // Check if all rows are definitely TRUE (valid=1, data=1)
    // Uses early termination for efficiency
    // Can only be called when ColumnVector is a bitmap
    bool
    AllTrue() const {
        AssertInfo(is_bitmap_, "AllTrue can only be called on bitmap vectors");
        const size_t len = length_;
        if (len == 0) {
            return true;
        }

        const uint64_t* data = BitmapWords();

        const size_t num_full_words = len / 64;
        const size_t tail_bits = len % 64;

        // For AllTrue: every bit must have valid=1 AND data=1
        // (data & valid) == all_ones implies both are all 1s
        constexpr uint64_t all_ones = ~0ULL;

        // Process full 64-bit words with early termination
        for (size_t i = 0; i < num_full_words; ++i) {
            if ((data[i] & ValidityWord(i)) != all_ones) {
                return false;
            }
        }

        // Process remaining bits (if any)
        if (tail_bits > 0) {
            const uint64_t mask = (1ULL << tail_bits) - 1;
            if (((data[num_full_words] & ValidityWord(num_full_words)) &
                 mask) != mask) {
                return false;
            }
        }

        return true;
    }

    // Check if all rows are definitely FALSE (valid=1, data=0)
    // Uses early termination for efficiency
    // Can only be called when ColumnVector is a bitmap
    bool
    AllFalse() const {
        AssertInfo(is_bitmap_, "AllFalse can only be called on bitmap vectors");
        const size_t len = length_;
        if (len == 0) {
            return true;
        }

        const uint64_t* data = BitmapWords();

        const size_t num_full_words = len / 64;
        const size_t tail_bits = len % 64;

        // For AllFalse: every bit must have valid=1 AND data=0
        // (valid & ~data) == all_ones means all bits are definitely FALSE
        constexpr uint64_t all_ones = ~0ULL;

        // Process full 64-bit words with early termination
        for (size_t i = 0; i < num_full_words; ++i) {
            if ((ValidityWord(i) & ~data[i]) != all_ones) {
                return false;
            }
        }

        // Process remaining bits (if any)
        if (tail_bits > 0) {
            const uint64_t mask = (1ULL << tail_bits) - 1;
            if (((ValidityWord(num_full_words) & ~data[num_full_words]) &
                 mask) != mask) {
                return false;
            }
        }

        return true;
    }

 private:
    void
    MaterializeValidity() {
        if (validity_) {
            valid_values_ =
                validity_->bits
                    ? validity_->bits->clone()
                    : TargetBitmap(length_,
                                   validity_->kind == ValidityKind::AllValid);
            validity_.reset();
        }
    }

    std::optional<BitmapValidity> validity_;
    bool is_bitmap_;  // TODO: remove the field after implementing BitmapVector
    DataType element_type_{DataType::NONE};
    FieldDataPtr values_;
    std::shared_ptr<const TargetBitmap> posting_;
    TargetBitmap valid_values_;  // false means the value is null
};

using ColumnVectorPtr = std::shared_ptr<ColumnVector>;

template <typename T>
class ConstantVector : public SimpleVector {
 public:
    ConstantVector(DataType data_type,
                   size_t length,
                   const T& val,
                   std::optional<size_t> null_count = std::nullopt)
        : SimpleVector(data_type, length),
          val_(val),
          is_null_(null_count.has_value() && null_count.value() > 0) {
    }

    void*
    RawValueAt(size_t _index, size_t _size_of_element) override {
        return &val_;
    }

    bool
    ValidAt(size_t _index) override {
        return !is_null_;
    }

    const T&
    GetValue() const {
        return val_;
    }

    bool
    IsNull() const {
        return is_null_;
    }

    VectorPtr
    cloneEmpty(vector_size_t size) const override {
        return std::make_shared<ConstantVector<T>>(
            type(), size, val_, std::nullopt);
    }

 private:
    T val_;
    bool is_null_;
};

/**
 * @brief Multi vectors for scalar types
 * mainly using it to pass internal result in segcore scalar engine system
 */
class RowVector : public BaseVector {
 public:
    RowVector(std::vector<DataType>& data_types,
              size_t length,
              std::optional<size_t> null_count = std::nullopt)
        : BaseVector(DataType::ROW, length, null_count) {
        for (auto& type : data_types) {
            children_values_.emplace_back(
                std::make_shared<ColumnVector>(type, length));
        }
    }

    RowVector(const std::vector<VectorPtr>& children)
        : BaseVector(DataType::ROW, 0) {
        for (auto& child : children) {
            children_values_.push_back(child);
            if (child->size() > length_) {
                length_ = child->size();
            }
        }
    }

    RowVector(std::vector<VectorPtr>&& children)
        : BaseVector(DataType::ROW, 0), children_values_(std::move(children)) {
        for (auto& child : children_values_) {
            if (child->size() > length_) {
                length_ = child->size();
            }
        }
    }

    RowVector(std::vector<VectorPtr> children, size_t length)
        : BaseVector(DataType::ROW, length),
          children_values_(std::move(children)) {
        for (const auto& child : children_values_) {
            AssertInfo(child && child->size() == length,
                       "RowVector children must have {} rows",
                       length);
        }
    }

    RowVector(const RowTypePtr& rowType,
              size_t size,
              std::optional<size_t> nullCount = std::nullopt)
        : BaseVector(DataType::ROW, size, nullCount) {
        auto column_count = rowType->column_count();
        for (auto i = 0; i < column_count; i++) {
            auto column_type = rowType->column_type(i);
            children_values_.emplace_back(std::make_shared<ColumnVector>(
                column_type,
                size,
                std::nullopt,
                rowType->column_element_type(i)));
        }
    }

    const std::vector<VectorPtr>&
    childrens() const {
        return children_values_;
    }

    VectorPtr
    child(int index) const {
        assert(index < children_values_.size());
        return children_values_[index];
    }

    void
    resize(vector_size_t new_size, bool setNotNull = true) override;

    VectorPtr
    cloneEmpty(vector_size_t size) const override {
        std::vector<VectorPtr> children;
        children.reserve(children_values_.size());
        for (const auto& child : children_values_) {
            children.emplace_back(child->cloneEmpty(size));
        }
        return std::make_shared<RowVector>(std::move(children), size);
    }

 private:
    std::vector<VectorPtr> children_values_;
};

using RowVectorPtr = std::shared_ptr<RowVector>;
}  // namespace milvus
