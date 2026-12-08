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

#include "index/scalar/inverted/InvertedIndexReader.h"

#include <algorithm>
#include <limits>
#include <string>
#include <type_traits>
#include <utility>

#include "common/EasyAssert.h"
#include "index/scalar/AvocetOptions.h"
#include "common/RegexQuery.h"
#include "common/Utils.h"
#include "storage/artifact/LocalDirectory.h"

namespace milvus::index {
namespace {

std::string
OwnString(std::string_view value) {
    return value.empty() ? std::string{}
                         : std::string(value.data(), value.size());
}

template <typename T>
bool
CompatibleReaderType(DataType type) {
    if constexpr (std::is_same_v<T, std::string_view>) {
        return IsStringDataType(type);
    } else if constexpr (std::is_same_v<T, int64_t>) {
        return type == DataType::INT64 || type == DataType::TIMESTAMPTZ;
    } else if constexpr (std::is_same_v<T, bool>) {
        return type == DataType::BOOL;
    } else if constexpr (std::is_same_v<T, int8_t>) {
        return type == DataType::INT8;
    } else if constexpr (std::is_same_v<T, int16_t>) {
        return type == DataType::INT16;
    } else if constexpr (std::is_same_v<T, int32_t>) {
        return type == DataType::INT32;
    } else if constexpr (std::is_same_v<T, float>) {
        return type == DataType::FLOAT;
    } else if constexpr (std::is_same_v<T, double>) {
        return type == DataType::DOUBLE;
    }
    return false;
}

int64_t
ToUsageBytes(size_t bytes) {
    if (bytes > static_cast<size_t>(std::numeric_limits<int64_t>::max())) {
        ThrowInfo(DataFormatBroken,
                  "inverted reader resource size exceeds int64 domain");
    }
    return static_cast<int64_t>(bytes);
}

bool
RegexCallback(void* context, const uint8_t* term, uintptr_t length) {
    const auto* matcher = static_cast<const PartialRegexMatcher*>(context);
    return (*matcher)(std::string_view(reinterpret_cast<const char*>(term),
                                       static_cast<size_t>(length)));
}

void
AddUsageBytes(size_t& total, size_t bytes) {
    if (bytes > std::numeric_limits<size_t>::max() - total) {
        ThrowInfo(DataFormatBroken, "inverted reader memory size overflows");
    }
    total += bytes;
}

}  // namespace

InvertedIndexData::InvertedIndexData(int64_t count,
                                     const std::vector<size_t>& null_offsets,
                                     DataType value_type,
                                     bool nested)
    : value_type_(value_type), nested_(nested), count_(count) {
    size_t previous = 0;
    bool first = true;
    for (const auto offset : null_offsets) {
        if ((!first && offset <= previous) || (!nested_ && offset >= count_)) {
            ThrowInfo(DataFormatBroken,
                      "invalid inverted null offset {} for count {}",
                      offset,
                      count_);
        }
        previous = offset;
        first = false;
    }

    // See the valid_bitmap_ declaration: materialize validity once here so no
    // query replays the offsets, and keep the all-valid case allocation-free.
    if (nested_ || null_offsets.empty()) {
        all_valid_ = true;
    } else {
        valid_bitmap_ = TargetBitmap(count_, true);
        for (const auto offset : null_offsets) {
            valid_bitmap_.reset(offset);
        }
    }
}

cachinglayer::ResourceUsage
InvertedIndexData::CellByteSize() const {
    size_t bytes = sizeof(*this);
    AddUsageBytes(bytes, valid_bitmap_.size_in_bytes());
    if (json_exists) {
        AddUsageBytes(bytes, sizeof(TargetBitmap));
        AddUsageBytes(bytes, json_exists->size_in_bytes());
    }
    return {ToUsageBytes(bytes), 0};
}

template <typename T>
InvertedIndexStorage<T>::InvertedIndexStorage(
    std::shared_ptr<storage::LocalDirectory> directory,
    Engine engine,
    std::shared_ptr<const std::vector<size_t>> null_offsets,
    DataType value_type,
    bool nested,
    bool mmap,
    size_t engine_bytes,
    size_t engine_path_bytes)
    : directory_(std::move(directory)),
      engine_(std::move(engine)),
      mmap_(mmap),
      engine_bytes_(engine_bytes),
      engine_path_bytes_(engine_path_bytes) {
    AssertInfo(null_offsets != nullptr,
               "inverted reader requires immutable null offsets");
    AssertInfo(CompatibleReaderType<T>(value_type),
               "inverted reader type {} does not match its interface",
               static_cast<int>(value_type));
    AssertInfo(!mmap_ || directory_ != nullptr,
               "mmap inverted reader requires a directory owner");
    const auto count = std::visit(
        [](const auto& engine) -> int64_t {
            AssertInfo(engine != nullptr, "inverted reader requires an engine");
            if constexpr (std::is_same_v<typename std::decay_t<
                                             decltype(engine)>::element_type,
                                         NativeEngine>) {
                return engine->Count();
            } else {
                return engine->count();
            }
        },
        engine_);
    data_ = InvertedIndexData(count, *null_offsets, value_type, nested);
}

template <typename T>
InvertedIndex<T>::InvertedIndex(
    std::shared_ptr<storage::LocalDirectory> directory,
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
    std::shared_ptr<const std::vector<size_t>> null_offsets,
    DataType value_type,
    bool nested,
    bool mmap,
    size_t engine_bytes,
    size_t engine_path_bytes)
    : InvertedIndex(
          std::make_shared<InvertedIndexStorage<T>>(std::move(directory),
                                                    std::move(engine),
                                                    std::move(null_offsets),
                                                    value_type,
                                                    nested,
                                                    mmap,
                                                    engine_bytes,
                                                    engine_path_bytes)) {
}

template <typename T>
InvertedIndex<T>::InvertedIndex(
    std::shared_ptr<const InvertedIndexStorage<T>> storage)
    : storage_(std::move(storage)) {
    AssertInfo(std::get<std::shared_ptr<const InvertedIndexStorage<T>>>(
                   storage_) != nullptr,
               "inverted index requires storage");
}

template <typename T>
InvertedIndex<T>::InvertedIndex(
    std::shared_ptr<cachinglayer::CacheSlot<InvertedIndexStorage<T>>> slot,
    IndexMetadata metadata,
    std::shared_ptr<cachinglayer::CacheSlot<InvertedIndexData>> data_slot)
    : storage_(CachedStorage{std::move(slot), metadata, std::move(data_slot)}) {
    AssertInfo(std::get<CachedStorage>(storage_).slot != nullptr,
               "inverted index requires a cache slot");
    AssertInfo(!metadata.count || *metadata.count >= 0,
               "inverted index count must not be negative");
}

template <typename T>
InvertedIndex<T>::InvertedIndex(
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> reader,
    std::shared_ptr<cachinglayer::CacheSlot<InvertedIndexData>> data_slot,
    IndexMetadata metadata)
    : storage_(
          CachedTantivy{std::move(reader), std::move(data_slot), metadata}) {
    const auto& cached = std::get<CachedTantivy>(storage_);
    AssertInfo(CompatibleReaderType<T>(metadata.value_type),
               "inverted metadata type does not match its predicate interface");
    AssertInfo(cached.reader && cached.data_slot,
               "inverted index requires reader and host data resources");
    AssertInfo(!metadata.count || *metadata.count >= 0,
               "inverted index count must not be negative");
}

template <typename T>
std::shared_ptr<const InvertedIndexStorage<T>>
InvertedIndex<T>::PinStorage(milvus::OpContext* op_ctx) const {
    if (const auto* resident =
            std::get_if<std::shared_ptr<const InvertedIndexStorage<T>>>(
                &storage_)) {
        return *resident;
    }
    const auto& cached = std::get<CachedStorage>(storage_);
    std::shared_ptr<const InvertedIndexStorage<T>> storage;
    if (const auto* resident = cached.slot->TryBorrowCell(0)) {
        storage = {cached.slot, resident};
    } else {
        auto pin =
            cachinglayer::SemiInlineGet(cached.slot->PinCells(op_ctx, {0}));
        const auto* cell = pin->get_ith_cell(0);
        storage = {std::move(pin), cell};
    }
    AssertInfo(storage != nullptr &&
                   (!cached.metadata.count ||
                    storage->data_.count_ == *cached.metadata.count) &&
                   storage->data_.value_type_ == cached.metadata.value_type &&
                   storage->data_.nested_ == cached.metadata.caps.nested,
               "inverted storage disagrees with index metadata");
    return storage;
}

template <typename T>
std::shared_ptr<const InvertedIndexData>
InvertedIndex<T>::PinData(
    milvus::OpContext* op_ctx,
    const std::shared_ptr<const InvertedIndexStorage<T>>& initialized) const {
    const auto* cached = std::get_if<CachedStorage>(&storage_);
    const auto* tantivy = std::get_if<CachedTantivy>(&storage_);
    const auto slot = tantivy  ? tantivy->data_slot
                      : cached ? cached->data_slot
                               : nullptr;
    if (!slot) {
        return {initialized, &initialized->data_};
    }
    std::shared_ptr<const InvertedIndexData> data;
    if (const auto* resident = slot->TryBorrowCell(0)) {
        data = {slot, resident};
    } else {
        auto pin = cachinglayer::SemiInlineGet(slot->PinCells(op_ctx, {0}));
        const auto* cell = pin->get_ith_cell(0);
        data = {std::move(pin), cell};
    }
    const auto metadata = Metadata();
    AssertInfo((!metadata.count || data->count_ == *metadata.count) &&
                   data->value_type_ == metadata.value_type &&
                   data->nested_ == metadata.caps.nested,
               "inverted host data disagrees with index metadata");
    if (initialized) {
        AssertInfo(data->count_ == initialized->data_.count_ &&
                       data->value_type_ == initialized->data_.value_type_ &&
                       data->nested_ == initialized->data_.nested_,
                   "inverted host data disagrees with initialized index");
    }
    return data;
}

template <typename T>
void
InvertedIndex<T>::CancelWarmup() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_)) {
        cached->slot->CancelWarmup();
        if (cached->data_slot)
            cached->data_slot->CancelWarmup();
    } else if (const auto* cached = std::get_if<CachedTantivy>(&storage_)) {
        cached->reader->CancelWarmup();
        cached->data_slot->CancelWarmup();
    }
}

template <typename T>
IndexMetadata
InvertedIndex<T>::Metadata() const {
    if (const auto* cached = std::get_if<CachedTantivy>(&storage_))
        return cached->metadata;
    if (const auto* cached = std::get_if<CachedStorage>(&storage_))
        return cached->metadata;
    const auto& storage =
        *std::get<std::shared_ptr<const InvertedIndexStorage<T>>>(storage_);
    return {ReaderCaps{.predicate = true,
                       .pattern_match = std::is_same_v<T, std::string_view>,
                       .nested = storage.data_.nested_,
                       .exact = !storage.data_.nested_},
            storage.data_.nested_ ? Domain::Element : Domain::Row,
            storage.data_.value_type_,
            static_cast<int64_t>(storage.data_.count_)};
}

template <typename T>
IIndexReaderBasePtr
InvertedIndex<T>::CreateReader(milvus::OpContext* op_ctx) const {
    return IIndexReaderBasePtr(
        new InvertedIndexReader<T>(this->shared_from_this(), op_ctx));
}

template <typename T>
InvertedIndexReader<T>::InvertedIndexReader(
    std::shared_ptr<storage::LocalDirectory> directory,
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
    std::shared_ptr<const std::vector<size_t>> null_offsets,
    DataType value_type,
    bool nested,
    bool mmap,
    size_t engine_bytes,
    size_t engine_path_bytes)
    : InvertedIndexReader(
          std::make_shared<InvertedIndex<T>>(std::move(directory),
                                             std::move(engine),
                                             std::move(null_offsets),
                                             value_type,
                                             nested,
                                             mmap,
                                             engine_bytes,
                                             engine_path_bytes),
          nullptr) {
}

template <typename T>
InvertedIndexReader<T>::InvertedIndexReader(
    std::shared_ptr<const InvertedIndex<T>> index, milvus::OpContext* op_ctx)
    : index_(std::move(index)), op_ctx_(op_ctx) {
}

template <typename T>
int64_t
InvertedIndexStorage<T>::MemoryUsage() const {
    size_t total = sizeof(InvertedIndexStorage<T>);
    std::visit(
        [&total](const auto& engine) { AddUsageBytes(total, sizeof(*engine)); },
        engine_);
    AddUsageBytes(total, engine_path_bytes_);
    AddUsageBytes(total, data_.valid_bitmap_.size_in_bytes());
    if (data_.json_exists) {
        AddUsageBytes(total, sizeof(TargetBitmap));
        AddUsageBytes(total, data_.json_exists->size_in_bytes());
    }
    if (directory_ != nullptr) {
        AddUsageBytes(total, directory_->HeapBytes());
    }
    if (!mmap_) {
        AddUsageBytes(total, engine_bytes_);
    }
    return ToUsageBytes(total);
}

template <typename T>
cachinglayer::ResourceUsage
InvertedIndexStorage<T>::CellByteSize() const {
    return {MemoryUsage(), mmap_ ? ToUsageBytes(engine_bytes_) : 0};
}

template <typename T>
const std::shared_ptr<const InvertedIndexData>&
InvertedIndexReader<T>::GetData() const {
    std::call_once(data_once_, [this] {
        if (const auto* cached =
                std::get_if<typename InvertedIndex<T>::CachedTantivy>(
                    &index_->storage_)) {
            auto view = cached->reader->CreateView(op_ctx_);
            auto data = index_->PinData(op_ctx_, nullptr);
            data_ = std::move(data);
            tantivy_view_ = std::move(view);
            return;
        }
        auto storage = index_->PinStorage(op_ctx_);
        std::unique_ptr<avocet::InvertedIndexView<NativeKey>> native;
        std::optional<milvus::tantivy::TantivyIndexView> tantivy;
        if (const auto* engine = std::get_if<std::shared_ptr<
                typename InvertedIndexStorage<T>::NativeEngine>>(
                &storage->engine_)) {
            native =
                (*engine)->CreateView(op_ctx_, AvocetSearchOptions(op_ctx_));
        } else {
            tantivy =
                std::get<std::shared_ptr<milvus::tantivy::TantivyIndexWrapper>>(
                    storage->engine_)
                    ->CreateView(op_ctx_);
        }
        auto data = index_->PinData(op_ctx_, storage);
        data_ = std::move(data);
        native_view_ = std::move(native);
        tantivy_view_ = std::move(tantivy);
    });
    return data_;
}

template <typename T>
const std::shared_ptr<const InvertedIndexData>&
InvertedIndexReader<T>::GetQueryData() const {
    const auto& data = GetData();
    if (!std::holds_alternative<typename InvertedIndex<T>::CachedTantivy>(
            index_->storage_))
        return data;
    std::call_once(query_once_, [&] {
        // Validity queries may bind only host data; predicates need both domains.
        if (tantivy_view_) {
            AssertInfo(tantivy_view_->count() == data->count_,
                       "inverted reader count disagrees with host data");
        }
    });
    return data;
}

template <typename T>
InvertedIndexReader<T>::~InvertedIndexReader() = default;

template <typename T>
ReaderCaps
InvertedIndexReader<T>::Caps() const {
    return index_->Metadata().caps;
}

template <typename T>
Domain
InvertedIndexReader<T>::CoordDomain() const {
    return index_->Metadata().domain;
}

template <typename T>
int64_t
InvertedIndexReader<T>::Count() const {
    if (const auto count = index_->Metadata().count)
        return *count;
    return GetData()->count_;
}

template <typename T>
DataType
InvertedIndexReader<T>::ValueType() const {
    return index_->Metadata().value_type;
}

template <typename T>
TargetBitmap
InvertedIndexReader<T>::ExecuteNative(const avocet::Query<NativeKey>& query,
                                      size_t count) const {
    TargetBitmap result(count);
    // The new bitmap is zero-filled; Union avoids clearing it again for IN.
    native_view_->Execute(
        query,
        {{result.data(), result.size_in_elements()}, result.size()},
        avocet::ResultMode::Union);
    return result;
}

template <typename T>
TargetBitmap
InvertedIndexReader<T>::In(size_t n, const T* values) const {
    const auto& pin = GetQueryData();
    return InWithData(*pin, n, values);
}

template <typename T>
TargetBitmap
InvertedIndexReader<T>::InWithData(const InvertedIndexData& data,
                                   size_t n,
                                   const T* values) const {
    AssertInfo(n == 0 || values != nullptr,
               "inverted In received null values with non-zero count");
    if (native_view_) {
        return ExecuteNative(avocet::In<NativeKey>{{values, n}}, data.count_);
    }
    TargetBitmap result(data.count_);
    if (n == 0) {
        return result;
    }
    if constexpr (std::is_same_v<T, std::string_view>) {
        std::vector<std::string> owned;
        owned.reserve(n);
        for (size_t i = 0; i < n; ++i) {
            owned.push_back(OwnString(values[i]));
        }
        tantivy_view_->terms_query(owned.data(), owned.size(), &result);
    } else {
        tantivy_view_->terms_query(values, n, &result);
    }
    return result;
}

template <typename T>
void
InvertedIndexReader<T>::ApplyValidityMask(const InvertedIndexData& data,
                                          TargetBitmap& bitset) const {
    if (data.all_valid_) {
        return;
    }
    AssertInfo(data.valid_bitmap_.size() == bitset.size(),
               "inverted validity bitmap size {} does not match result size "
               "{}",
               data.valid_bitmap_.size(),
               bitset.size());
    bitset &= data.valid_bitmap_;
}

template <typename T>
TargetBitmap
InvertedIndexReader<T>::NotIn(size_t n, const T* values) const {
    const auto& pin = GetQueryData();
    const auto& data = *pin;
    auto result = InWithData(data, n, values);
    result.flip();
    ApplyValidityMask(data, result);
    return result;
}

template <typename T>
TargetBitmap
InvertedIndexReader<T>::Range(const T& value, CompareOp op) const {
    const auto& pin = GetQueryData();
    const auto& data = *pin;
    if (op == CompareOp::Equal) {
        return InWithData(data, 1, &value);
    }
    if (op == CompareOp::NotEqual) {
        auto result = InWithData(data, 1, &value);
        result.flip();
        ApplyValidityMask(data, result);
        return result;
    }

    if (native_view_) {
        avocet::Range<NativeKey> range;
        switch (op) {
            case CompareOp::GreaterThan:
            case CompareOp::GreaterEqual:
                range.lower = {value, op == CompareOp::GreaterEqual};
                break;
            case CompareOp::LessThan:
            case CompareOp::LessEqual:
                range.upper = {value, op == CompareOp::LessEqual};
                break;
            default:
                ThrowInfo(OpTypeInvalid,
                          "unsupported inverted comparison operator {}",
                          static_cast<int>(op));
        }
        return ExecuteNative(range, data.count_);
    }

    TargetBitmap result(data.count_);
    if constexpr (std::is_same_v<T, std::string_view>) {
        const auto owned = OwnString(value);
        switch (op) {
            case CompareOp::GreaterThan:
                tantivy_view_->lower_bound_range_query(owned, false, &result);
                break;
            case CompareOp::GreaterEqual:
                tantivy_view_->lower_bound_range_query(owned, true, &result);
                break;
            case CompareOp::LessThan:
                tantivy_view_->upper_bound_range_query(owned, false, &result);
                break;
            case CompareOp::LessEqual:
                tantivy_view_->upper_bound_range_query(owned, true, &result);
                break;
            default:
                ThrowInfo(OpTypeInvalid,
                          "unsupported inverted comparison operator {}",
                          static_cast<int>(op));
        }
    } else {
        switch (op) {
            case CompareOp::GreaterThan:
                tantivy_view_->lower_bound_range_query(value, false, &result);
                break;
            case CompareOp::GreaterEqual:
                tantivy_view_->lower_bound_range_query(value, true, &result);
                break;
            case CompareOp::LessThan:
                tantivy_view_->upper_bound_range_query(value, false, &result);
                break;
            case CompareOp::LessEqual:
                tantivy_view_->upper_bound_range_query(value, true, &result);
                break;
            default:
                ThrowInfo(OpTypeInvalid,
                          "unsupported inverted comparison operator {}",
                          static_cast<int>(op));
        }
    }
    return result;
}

template <typename T>
TargetBitmap
InvertedIndexReader<T>::Range(const T& lo,
                              bool lo_inc,
                              const T& hi,
                              bool hi_inc) const {
    const auto& pin = GetQueryData();
    const auto& data = *pin;
    if (native_view_) {
        return ExecuteNative(
            avocet::Range<NativeKey>{avocet::RangeBound<NativeKey>{lo, lo_inc},
                                     avocet::RangeBound<NativeKey>{hi, hi_inc}},
            data.count_);
    }
    TargetBitmap result(data.count_);
    if constexpr (std::is_same_v<T, std::string_view>) {
        const auto owned_lo = OwnString(lo);
        const auto owned_hi = OwnString(hi);
        tantivy_view_->range_query(owned_lo, owned_hi, lo_inc, hi_inc, &result);
    } else {
        tantivy_view_->range_query(lo, hi, lo_inc, hi_inc, &result);
    }
    return result;
}

template <typename T>
bool
InvertedIndexReader<T>::ShouldUseForOpImpl(PatternOp op,
                                           std::string_view) const {
    switch (op) {
        case PatternOp::Match:
        case PatternOp::PrefixMatch:
            return true;
        case PatternOp::PostfixMatch:
        case PatternOp::InnerMatch:
        case PatternOp::RegexMatch:
            return false;
    }
    return false;
}

template <typename T>
TargetBitmap
InvertedIndexReader<T>::PatternMatchImpl(std::string_view pattern,
                                         PatternOp op) const {
    const auto& pin = GetQueryData();
    const auto& data = *pin;
    if constexpr (std::is_same_v<T, std::string_view>) {
        if (native_view_) {
            avocet::PatternKind kind;
            switch (op) {
                case PatternOp::PrefixMatch:
                    kind = avocet::PatternKind::Prefix;
                    break;
                case PatternOp::PostfixMatch:
                    kind = avocet::PatternKind::Suffix;
                    break;
                case PatternOp::InnerMatch:
                    kind = avocet::PatternKind::Contains;
                    break;
                case PatternOp::Match:
                    kind = avocet::PatternKind::Like;
                    break;
                case PatternOp::RegexMatch:
                    kind = avocet::PatternKind::Regex;
                    break;
                default:
                    ThrowInfo(OpTypeInvalid,
                              "unsupported inverted pattern operator {}",
                              static_cast<int>(op));
            }
            return ExecuteNative(avocet::Pattern{kind, pattern}, data.count_);
        }
    }
    const auto owned = OwnString(pattern);
    switch (op) {
        case PatternOp::PrefixMatch: {
            TargetBitmap result(data.count_);
            tantivy_view_->prefix_query(owned, &result);
            return result;
        }
        case PatternOp::PostfixMatch:
            return PatternQuery(data, "%" + EscapeLikePattern(owned));
        case PatternOp::InnerMatch:
            return PatternQuery(data, "%" + EscapeLikePattern(owned) + "%");
        case PatternOp::Match:
            return PatternQuery(data, owned);
        case PatternOp::RegexMatch: {
            TargetBitmap result(data.count_);
            PartialRegexMatcher matcher(owned);
            tantivy_view_->regex_match_query(&matcher, RegexCallback, &result);
            return result;
        }
    }
    ThrowInfo(OpTypeInvalid,
              "unsupported inverted pattern operator {}",
              static_cast<int>(op));
}

template <typename T>
TargetBitmap
InvertedIndexReader<T>::PatternQuery(const InvertedIndexData& data,
                                     std::string_view pattern) const {
    PatternMatchTranslator translator;
    const auto regex = translator(OwnString(pattern));
    TargetBitmap result(data.count_);
    tantivy_view_->regex_query(regex, &result);
    return result;
}

template <typename T>
TargetBitmap
InvertedIndexReader<T>::IsNull() const {
    const auto& pin = GetData();
    const auto& data = *pin;
    if (data.all_valid_) {
        return TargetBitmap(data.count_);
    }
    auto result = data.valid_bitmap_.clone();
    result.flip();
    return result;
}

template <typename T>
TargetBitmap
InvertedIndexReader<T>::IsNotNull() const {
    const auto& pin = GetData();
    const auto& data = *pin;
    if (data.all_valid_) {
        return TargetBitmap(data.count_, true);
    }
    return data.valid_bitmap_.clone();
}

#define INSTANTIATE_INVERTED_READER(T)      \
    template class InvertedIndexStorage<T>; \
    template class InvertedIndex<T>;        \
    template class InvertedIndexReader<T>;
INSTANTIATE_INVERTED_READER(bool)
INSTANTIATE_INVERTED_READER(int8_t)
INSTANTIATE_INVERTED_READER(int16_t)
INSTANTIATE_INVERTED_READER(int32_t)
INSTANTIATE_INVERTED_READER(int64_t)
INSTANTIATE_INVERTED_READER(float)
INSTANTIATE_INVERTED_READER(double)
INSTANTIATE_INVERTED_READER(std::string_view)
#undef INSTANTIATE_INVERTED_READER

}  // namespace milvus::index
