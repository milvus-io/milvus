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

#include "index/scalar/sort/SortedIndexBuilder.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <map>
#include <optional>
#include <type_traits>
#include <utility>
#include <unordered_set>

#include "common/EasyAssert.h"
#include "index/scalar/ScalarIndexUtils.h"
#include "index/Families.h"
#include "index/ParamUtils.h"
#include "index/Utils.h"
#include "index/contracts/Registry.h"
#include "index/scalar/sort/SortedIndexArtifact.h"
#include "index/scalar/sort/SortedIndexFormat.h"

namespace milvus::index {
namespace {

bool
ParseNested(const Config& params) {
    return ReadNestedConfigParam(params, "sorted").value_or(false);
}

SortedBuildParams
ParseBuildParams(const Config& params,
                 DataType default_type,
                 bool array_builder) {
    SortedBuildParams result;
    result.nested = ParseNested(params);
    result.field_type =
        ReadDataTypeParam(params, "field_type")
            .value_or(array_builder ? DataType::ARRAY : default_type);
    const auto array_element_type =
        ReadDataTypeParam(params, "array_element_type")
            .value_or(DataType::NONE);
    const auto legacy_element_type =
        ReadDataTypeParam(params, "element_type").value_or(DataType::NONE);
    if (array_element_type != DataType::NONE &&
        legacy_element_type != DataType::NONE &&
        !ScalarValueTypesMatch(array_element_type, legacy_element_type)) {
        ThrowInfo(DataTypeInvalid,
                  "sorted array_element_type {} conflicts with element_type "
                  "{}",
                  static_cast<int>(array_element_type),
                  static_cast<int>(legacy_element_type));
    }
    const auto element_type = array_element_type != DataType::NONE
                                  ? array_element_type
                                  : legacy_element_type;
    const auto configured =
        ReadDataTypeParam(params, "value_type").value_or(DataType::NONE);

    if (array_builder && result.field_type != DataType::ARRAY) {
        ThrowInfo(DataTypeInvalid,
                  "sorted ArrayView input requires ARRAY field_type, got {}",
                  static_cast<int>(result.field_type));
    }
    if (result.field_type == DataType::JSON) {
        if (result.nested) {
            ThrowInfo(DataTypeInvalid,
                      "nested sorted input requires ARRAY field_type");
        }
        if (element_type != DataType::NONE) {
            ThrowInfo(DataTypeInvalid,
                      "sorted JSON field conflicts with element type {}",
                      static_cast<int>(element_type));
        }
        if (configured == DataType::NONE || configured == DataType::ARRAY ||
            configured == DataType::JSON) {
            ThrowInfo(DataTypeInvalid,
                      "sorted JSON input requires a concrete cast "
                      "value_type");
        }
        result.value_type = configured;
    } else if (result.field_type == DataType::ARRAY) {
        if (array_builder && result.nested) {
            ThrowInfo(DataTypeInvalid,
                      "nested ARRAY sorted input must use typed flattened "
                      "elements");
        }
        if (!array_builder && !result.nested) {
            ThrowInfo(DataTypeInvalid,
                      "non-nested ARRAY sorted input must use ArrayView");
        }
        if (configured != DataType::NONE && configured != DataType::ARRAY &&
            element_type != DataType::NONE &&
            !ScalarValueTypesMatch(configured, element_type)) {
            ThrowInfo(DataTypeInvalid,
                      "sorted ARRAY value_type {} conflicts with element type "
                      "{}",
                      static_cast<int>(configured),
                      static_cast<int>(element_type));
        }
        result.value_type =
            element_type != DataType::NONE
                ? element_type
                : (configured != DataType::NONE && configured != DataType::ARRAY
                       ? configured
                       : default_type);
    } else {
        if (result.nested) {
            ThrowInfo(DataTypeInvalid,
                      "nested sorted input requires ARRAY field_type");
        }
        if (element_type != DataType::NONE) {
            ThrowInfo(DataTypeInvalid,
                      "sorted scalar field_type {} conflicts with element "
                      "type {}",
                      static_cast<int>(result.field_type),
                      static_cast<int>(element_type));
        }
        if (configured == DataType::ARRAY) {
            ThrowInfo(DataTypeInvalid,
                      "sorted scalar input cannot use ARRAY value_type");
        }
        if (configured != DataType::NONE &&
            !ScalarValueTypesMatch(configured, result.field_type)) {
            ThrowInfo(DataTypeInvalid,
                      "sorted value_type {} conflicts with field_type {}",
                      static_cast<int>(configured),
                      static_cast<int>(result.field_type));
        }
        result.value_type =
            configured != DataType::NONE ? configured : result.field_type;
    }
    if (result.value_type == DataType::NONE ||
        result.value_type == DataType::ARRAY) {
        ThrowInfo(DataTypeInvalid,
                  "sorted input requires a concrete value type");
    }
    return result;
}

template <typename T>
void
ValidateTypedBuildParams(SortedBuildParams& params) {
    const auto cpp_type = CppDataType<T>();
    if (params.field_type == DataType::NONE) {
        params.field_type = cpp_type;
    }
    if (params.field_type == DataType::JSON &&
        (params.value_type == DataType::NONE ||
         params.value_type == DataType::ARRAY ||
         params.value_type == DataType::JSON)) {
        ThrowInfo(DataTypeInvalid,
                  "sorted JSON input requires a concrete cast value_type");
    }
    if (params.value_type == DataType::NONE ||
        (params.value_type == DataType::ARRAY &&
         params.field_type == DataType::ARRAY && params.nested)) {
        params.value_type = cpp_type;
    }
    if (params.field_type == DataType::ARRAY) {
        if (!params.nested) {
            ThrowInfo(DataTypeInvalid,
                      "non-nested ARRAY sorted input must use ArrayView");
        }
    } else if (params.nested) {
        ThrowInfo(DataTypeInvalid,
                  "nested sorted input requires ARRAY field_type");
    } else if (params.field_type != DataType::JSON &&
               !ScalarValueTypesMatch(params.field_type, cpp_type)) {
        ThrowInfo(DataTypeInvalid,
                  "sorted typed input {} conflicts with field_type {}",
                  static_cast<int>(cpp_type),
                  static_cast<int>(params.field_type));
    }
    if (!ScalarValueTypesMatch(params.value_type, cpp_type)) {
        ThrowInfo(DataTypeInvalid,
                  "sorted typed input {} conflicts with value_type {}",
                  static_cast<int>(cpp_type),
                  static_cast<int>(params.value_type));
    }
}

void
CheckAppend(size_t current, size_t count) {
    constexpr auto kLimit =
        static_cast<size_t>(std::numeric_limits<int32_t>::max());
    if (current > kLimit || count > kLimit - current) {
        ThrowInfo(Unsupported,
                  "sorted index coordinate count {} + {} exceeds int32 "
                  "domain",
                  current,
                  count);
    }
}

template <typename T>
std::vector<int32_t>
MakeNumericOffsets(const std::vector<IndexStructure<T>>& data, size_t count) {
    std::vector<int32_t> result(count, -1);
    if (data.size() >
        static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
        ThrowInfo(Unsupported,
                  "sorted index has too many value entries: {}",
                  data.size());
    }
    for (size_t i = 0; i < data.size(); ++i) {
        const auto row = data[i].idx_;
        AssertInfo(row >= 0 && static_cast<size_t>(row) < count,
                   "sorted row coordinate {} is outside [0, {})",
                   row,
                   count);
        result[static_cast<size_t>(row)] = static_cast<int32_t>(i);
    }
    return result;
}

void
AppendStringPosting(
    std::map<std::string, SortedStringPostingList, std::less<>>& postings,
    std::string_view value,
    uint32_t coordinate) {
    auto found = postings.lower_bound(value);
    if (found == postings.end() || found->first != value) {
        found = postings.emplace_hint(
            found, std::string(value), SortedStringPostingList{});
    }
    found->second.push_back(coordinate);
}

std::vector<int32_t>
MakeStringOffsets(const std::vector<SortedStringPostingList>& postings,
                  size_t count) {
    if (postings.size() >
        static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
        ThrowInfo(Unsupported,
                  "sorted string index has too many unique values: {}",
                  postings.size());
    }
    std::vector<int32_t> result(count, -1);
    for (size_t value = 0; value < postings.size(); ++value) {
        for (auto row : postings[value]) {
            AssertInfo(static_cast<size_t>(row) < count,
                       "sorted string row coordinate {} is outside [0, {})",
                       row,
                       count);
            result[row] = static_cast<int32_t>(value);
        }
    }
    return result;
}

template <typename T>
T
ArrayValue(const ArrayView& array, int index) {
    if constexpr (std::is_same_v<T, std::string_view>) {
        return array.get_data_unchecked<std::string_view>(index);
    } else {
        return array.get_data_unchecked<T>(index);
    }
}

}  // namespace

template <typename T>
SortedIndexBuilder<T>::SortedIndexBuilder(SortedBuildParams params)
    : params_(std::move(params)) {
    ValidateTypedBuildParams<T>(params_);
}

template <typename T>
SortedIndexBuilder<T>::~SortedIndexBuilder() = default;

template <typename T>
storage::ArtifactPtr
SortedIndexBuilder<T>::Build(const ScalarBuildInput<T>& input) && {
    size_t total_values = 0;
    size_t valid_values = 0;
    for (const auto& batch : input.batches) {
        const auto n = batch.values.size();
        CheckAppend(total_values, n);
        total_values += n;
        if (!batch.validity) {
            valid_values += n;
        } else {
            for (size_t i = 0; i < n; ++i) {
                valid_values += batch.validity[i];
            }
        }
    }
    data_.reserve(valid_values);
    for (const auto& batch : input.batches) {
        const auto n = batch.values.size();
        CheckAppend(total_num_rows_, n);
        validity_.resize(total_num_rows_ + n, true);
        for (size_t i = 0; i < n; ++i) {
            const auto coordinate = total_num_rows_ + i;
            const bool is_valid = !batch.validity || batch.validity[i];
            if (is_valid) {
                data_.emplace_back(batch.values[i],
                                   static_cast<int32_t>(coordinate));
            } else {
                validity_.reset(coordinate);
            }
        }
        total_num_rows_ += n;
    }
    if (total_num_rows_ == 0) {
        ThrowInfo(DataIsEmpty, "sorted index cannot build empty input");
    }
    std::sort(data_.begin(), data_.end());
    auto offsets = MakeNumericOffsets(data_, total_num_rows_);
    auto artifact =
        std::make_unique<SortedIndexArtifact<T>>(std::move(data_),
                                                 std::move(validity_),
                                                 std::move(offsets),
                                                 total_num_rows_,
                                                 params_.nested);
    return artifact;
}

SortedStringIndexBuilder::SortedStringIndexBuilder(SortedBuildParams params)
    : params_(std::move(params)) {
    ValidateTypedBuildParams<std::string_view>(params_);
}

SortedStringIndexBuilder::~SortedStringIndexBuilder() = default;

storage::ArtifactPtr
SortedStringIndexBuilder::Build(
    const ScalarBuildInput<std::string_view>& input) && {
    for (const auto& batch : input.batches) {
        const auto n = batch.values.size();
        CheckAppend(total_num_rows_, n);
        validity_.resize(total_num_rows_ + n, true);
        for (size_t i = 0; i < n; ++i) {
            const auto coordinate = total_num_rows_ + i;
            const bool is_valid = !batch.validity || batch.validity[i];
            if (is_valid) {
                AppendStringPosting(postings_,
                                    batch.values[i],
                                    static_cast<uint32_t>(coordinate));
            } else {
                validity_.reset(coordinate);
            }
        }
        total_num_rows_ += n;
    }
    if (total_num_rows_ == 0) {
        ThrowInfo(DataIsEmpty, "sorted string index cannot build empty input");
    }
    std::vector<std::string> values;
    std::vector<SortedStringPostingList> postings;
    values.reserve(postings_.size());
    postings.reserve(postings_.size());
    for (auto& [value, rows] : postings_) {
        values.push_back(std::move(value));
        postings.push_back(std::move(rows));
    }
    auto offsets = MakeStringOffsets(postings, total_num_rows_);
    auto artifact =
        std::make_unique<SortedStringIndexArtifact>(std::move(values),
                                                    std::move(postings),
                                                    std::move(validity_),
                                                    std::move(offsets),
                                                    total_num_rows_,
                                                    params_.nested);
    decltype(postings_)().swap(postings_);
    return artifact;
}

class SortedArrayIndexBuilder::Impl {
 public:
    virtual ~Impl() = default;

    virtual void
    AddRow(const ArrayView& value, int32_t coordinate) = 0;

    virtual storage::ArtifactPtr
    Finish(TargetBitmap validity, size_t count) = 0;
};

namespace {

// NaNs have no position in the sorted order. Omit the posting, never
// the row: validity is independent of the number of matching elements.
template <typename T, typename Visitor>
void
VisitArrayPostings(const ArrayView& array, Visitor visit) {
    for (int i = 0; i < array.length(); ++i) {
        const auto element = ArrayValue<T>(array, i);
        if constexpr (std::is_floating_point_v<T>) {
            if (std::isnan(element)) {
                continue;
            }
        }
        visit(element);
    }
}

template <typename T>
class NumericArrayBuilderImpl final : public SortedArrayIndexBuilder::Impl {
 public:
    void
    AddRow(const ArrayView& value, int32_t coordinate) override {
        VisitArrayPostings<T>(
            value, [&](T element) { data_.emplace_back(element, coordinate); });
    }

    storage::ArtifactPtr
    Finish(TargetBitmap validity, size_t count) override {
        std::sort(data_.begin(), data_.end());
        auto offsets = MakeNumericOffsets(data_, count);
        return std::make_unique<SortedIndexArtifact<T>>(std::move(data_),
                                                        std::move(validity),
                                                        std::move(offsets),
                                                        count,
                                                        false);
    }

 private:
    std::vector<IndexStructure<T>> data_;
};

class StringArrayBuilderImpl final : public SortedArrayIndexBuilder::Impl {
 public:
    void
    AddRow(const ArrayView& value, int32_t coordinate) override {
        for (int i = 0; i < value.length(); ++i) {
            AppendStringPosting(postings_,
                                ArrayValue<std::string_view>(value, i),
                                static_cast<uint32_t>(coordinate));
        }
    }

    storage::ArtifactPtr
    Finish(TargetBitmap validity, size_t count) override {
        std::vector<std::string> values;
        std::vector<SortedStringPostingList> postings;
        values.reserve(postings_.size());
        postings.reserve(postings_.size());
        for (auto& [value, rows] : postings_) {
            values.push_back(std::move(value));
            postings.push_back(std::move(rows));
        }
        auto offsets = MakeStringOffsets(postings, count);
        return std::make_unique<SortedStringIndexArtifact>(std::move(values),
                                                           std::move(postings),
                                                           std::move(validity),
                                                           std::move(offsets),
                                                           count,
                                                           false);
    }

 private:
    std::map<std::string, SortedStringPostingList, std::less<>> postings_;
};

std::unique_ptr<SortedArrayIndexBuilder::Impl>
MakeArrayImpl(DataType element_type) {
    switch (element_type) {
        case DataType::BOOL:
            return std::make_unique<NumericArrayBuilderImpl<bool>>();
        case DataType::INT8:
            return std::make_unique<NumericArrayBuilderImpl<int8_t>>();
        case DataType::INT16:
            return std::make_unique<NumericArrayBuilderImpl<int16_t>>();
        case DataType::INT32:
            return std::make_unique<NumericArrayBuilderImpl<int32_t>>();
        case DataType::INT64:
        case DataType::TIMESTAMPTZ:
            return std::make_unique<NumericArrayBuilderImpl<int64_t>>();
        case DataType::FLOAT:
            return std::make_unique<NumericArrayBuilderImpl<float>>();
        case DataType::DOUBLE:
            return std::make_unique<NumericArrayBuilderImpl<double>>();
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
            return std::make_unique<StringArrayBuilderImpl>();
        default:
            ThrowInfo(DataTypeInvalid,
                      "unsupported ARRAY element type {} for sorted index",
                      static_cast<int>(element_type));
    }
}

}  // namespace

SortedArrayIndexBuilder::SortedArrayIndexBuilder(SortedBuildParams params)
    : params_(std::move(params)) {
    if (params_.nested) {
        ThrowInfo(DataTypeInvalid,
                  "nested ARRAY sorted input must be flattened into typed "
                  "elements");
    }
    if (params_.field_type != DataType::NONE &&
        params_.field_type != DataType::ARRAY) {
        ThrowInfo(DataTypeInvalid,
                  "sorted ArrayView input requires ARRAY field_type, got {}",
                  static_cast<int>(params_.field_type));
    }
    if (params_.value_type == DataType::NONE ||
        params_.value_type == DataType::ARRAY) {
        ThrowInfo(DataTypeInvalid,
                  "sorted ARRAY builder requires a concrete element type");
    }
    params_.field_type = DataType::ARRAY;
    impl_ = MakeArrayImpl(params_.value_type);
}

SortedArrayIndexBuilder::~SortedArrayIndexBuilder() = default;

storage::ArtifactPtr
SortedArrayIndexBuilder::Build(const ScalarBuildInput<ArrayView>& input) && {
    for (const auto& batch : input.batches) {
        const auto n = batch.values.size();
        for (size_t i = 0; i < n; ++i) {
            if ((!batch.validity || batch.validity[i]) &&
                !ScalarValueTypesMatch(batch.values[i].get_element_type(),
                                       params_.value_type)) {
                ThrowInfo(DataTypeInvalid,
                          "ARRAY element type {} does not match sorted type {}",
                          static_cast<int>(batch.values[i].get_element_type()),
                          static_cast<int>(params_.value_type));
            }
        }
        CheckAppend(total_num_rows_, n);
        validity_.resize(total_num_rows_ + n, true);
        for (size_t i = 0; i < n; ++i) {
            const auto coordinate = total_num_rows_ + i;
            const bool is_valid = !batch.validity || batch.validity[i];
            if (!is_valid) {
                validity_.reset(coordinate);
                continue;
            }
            impl_->AddRow(batch.values[i], static_cast<int32_t>(coordinate));
        }
        total_num_rows_ += n;
    }
    if (total_num_rows_ == 0) {
        ThrowInfo(DataIsEmpty, "sorted ARRAY index cannot build empty input");
    }
    auto artifact = impl_->Finish(std::move(validity_), total_num_rows_);
    impl_.reset();
    return artifact;
}

namespace {

// Each child writes the existing sorted layout in block-local coordinates.
class BlockWriter final : public storage::IndexEntryWriter {
 public:
    BlockWriter(storage::IndexEntryWriter& parent, size_t id)
        : parent_(parent), id_(id) {
    }
    void
    WriteEntry(const std::string& name,
               const void* bytes,
               size_t size) override {
        parent_.WriteEntry(sort_format::BlockEntry(id_, name), bytes, size);
    }
    void
    WriteEntry(const std::string& name, int fd, size_t size) override {
        parent_.WriteEntry(sort_format::BlockEntry(id_, name), fd, size);
    }
    size_t
    GetTotalBytesWritten() const override {
        return parent_.GetTotalBytesWritten();
    }
    void
    Finish() override {
    }
    nlohmann::json
    TakeMetadata() {
        return std::move(meta_json_);
    }

 private:
    storage::IndexEntryWriter& parent_;
    size_t id_;
};

class BlockedSortedArtifact final : public storage::Artifact {
 public:
    BlockedSortedArtifact(SortedBuildParams params,
                          size_t rows,
                          std::vector<storage::ArtifactPtr> blocks)
        : params_(params), rows_(rows), blocks_(std::move(blocks)) {
    }
    void
    Serialize(storage::FileSink&) const override {
        ThrowInfo(Unsupported, "row-blocked sorted indexes require packed V3");
    }
    void
    Serialize(storage::IndexEntryWriter& writer) const override {
        auto directory = nlohmann::json::array();
        size_t start = 0;
        for (size_t i = 0; i < blocks_.size(); ++i) {
            BlockWriter block(writer, i);
            const auto& child =
                dynamic_cast<const SortedArtifact&>(*blocks_[i]);
            child.Serialize(block);
            block.PutMeta(std::string(sort_format::kBounds), child.Bounds());
            block.PutMeta(std::string(sort_format::kValidCount),
                          child.ValidCount());
            auto record = block.TakeMetadata();
            record[sort_format::kStartRow] = start;
            start += record.at(sort_format::kNumRows).get<size_t>();
            directory.push_back(std::move(record));
        }
        writer.PutMeta(std::string(sort_format::kBlockVersion),
                       sort_format::kBlockedFormatVersion);
        writer.PutMeta(std::string(sort_format::kValueType),
                       static_cast<int>(params_.value_type));
        writer.PutMeta(std::string(sort_format::kNumRows), rows_);
        writer.PutMeta(std::string(sort_format::kNested), params_.nested);
        writer.PutMeta(std::string(sort_format::kBlocks), std::move(directory));
    }

 private:
    SortedBuildParams params_;
    size_t rows_;
    std::vector<storage::ArtifactPtr> blocks_;
};

struct BlockPolicy {
    bool by_rows;
    size_t limit;
};

BlockPolicy
ParseBlockPolicy(const BuildParams& config) {
    constexpr auto rows = "sort_block_rows";
    constexpr auto bytes = "sort_block_bytes";
    const auto strategy = config.find("sort_block_strategy");
    if (strategy != config.end() && *strategy != "rows" &&
        *strategy != "size") {
        ThrowInfo(InvalidParameter, "sort_block_strategy must be rows or size");
    }
    const bool by_rows =
        strategy == config.end() ? config.contains(rows) : *strategy == "rows";
    if (config.contains(by_rows ? bytes : rows)) {
        ThrowInfo(InvalidParameter, "conflicting STL_SORT block limits");
    }
    const auto key = by_rows ? rows : bytes;
    const auto it = config.find(key);
    if (it == config.end()) {
        return {by_rows,
                by_rows ? sort_format::kRowsPerBlock
                        : sort_format::kDefaultBlockBytes};
    }
    const auto text = it->is_string() ? it->get<std::string>() : it->dump();
    uint32_t limit = 0;
    const auto end = text.data() + text.size();
    const auto parsed = std::from_chars(text.data(), end, limit);
    const uint32_t minimum = by_rows ? 1024 : 64 * 1024;
    if (parsed.ec != std::errc{} || parsed.ptr != end || limit < minimum ||
        limit > INT32_MAX) {
        ThrowInfo(InvalidParameter,
                  "{} must be an integer in [{}, 2147483647]",
                  key,
                  minimum);
    }
    return {by_rows, limit};
}

// Count serialized payload bytes, including bitmap rounding and dictionary
// deduplication. Views borrow the input until the current block is flushed.
class BlockSizer {
 public:
    explicit BlockSizer(DataType type)
        : type_(type),
          strings_(IsStringDataType(type)),
          pair_bytes_(strings_ ? 0
                               : sort_format::DispatchPackedNumeric(
                                     type, []<typename U>() {
                                         return sizeof(IndexStructure<U>);
                                     })) {
    }

    template <typename T>
    size_t
    Append(const T& value, bool valid, size_t rows) {
        if (valid) {
            if constexpr (std::is_same_v<T, ArrayView>) {
                if (!ScalarValueTypesMatch(value.get_element_type(), type_)) {
                    ThrowInfo(DataTypeInvalid,
                              "sorted array element type mismatch");
                }
                if (strings_) {
                    for (int i = 0; i < value.length(); ++i) {
                        AddString(ArrayValue<std::string_view>(value, i));
                    }
                } else if (type_ == DataType::FLOAT) {
                    VisitArrayPostings<float>(
                        value, [&](float) { data_bytes_ += pair_bytes_; });
                } else if (type_ == DataType::DOUBLE) {
                    VisitArrayPostings<double>(
                        value, [&](double) { data_bytes_ += pair_bytes_; });
                } else {
                    data_bytes_ += pair_bytes_ * value.length();
                }
            } else if constexpr (std::is_same_v<T, std::string_view>) {
                AddString(value);
            } else {
                data_bytes_ += sizeof(IndexStructure<T>);
            }
        }
        const size_t aux = rows * sizeof(int32_t);
        if (strings_) {
            return data_bytes_ + sizeof(uint32_t) + sizeof(uint64_t) + aux +
                   (rows + 7) / 8;
        }
        return data_bytes_ + aux + ((rows + 63) / 64) * sizeof(uint64_t);
    }

    void
    Reset() {
        data_bytes_ = 0;
        dictionary_.clear();
    }

 private:
    void
    AddString(std::string_view value) {
        // Two offsets and two lengths per distinct value, one posting per occurrence.
        if (dictionary_.insert(value).second) {
            data_bytes_ += 4 * sizeof(uint32_t) + value.size();
        }
        data_bytes_ += sizeof(uint32_t);
    }

    DataType type_;
    bool strings_;
    size_t pair_bytes_;
    size_t data_bytes_{0};
    std::unordered_set<std::string_view> dictionary_;
};

template <typename T, typename Builder>
class BlockedSortedBuilder final
    : public IArtifactBuilder<ScalarBuildInput<T>> {
 public:
    BlockedSortedBuilder(SortedBuildParams params, BlockPolicy policy)
        : params_(params), policy_(policy) {
    }
    storage::ArtifactPtr
        Build(const ScalarBuildInput<T>& input) &&
        override {
        std::vector<storage::ArtifactPtr> blocks;
        std::vector<ScalarBuildBatch<T>> slices;
        size_t rows = 0;
        size_t buffered = 0;
        BlockSizer sizer(params_.value_type);
        auto flush = [&] {
            sizer.Reset();
            blocks.push_back(Builder(params_).Build({slices}));
            buffered = 0;
            slices.clear();
        };
        for (const auto& batch : input.batches) {
            CheckAppend(rows, batch.values.size());
            rows += batch.values.size();
            size_t begin = 0;
            auto add_slice = [&](size_t end) {
                if (begin < end) {
                    slices.push_back({batch.values.subspan(begin, end - begin),
                                      batch.validity.Subview(begin)});
                    begin = end;
                }
            };
            for (size_t pos = 0; pos < batch.values.size(); ++pos) {
                const bool valid =
                    params_.nested || !batch.validity || batch.validity[pos];
                const auto used =
                    policy_.by_rows
                        ? buffered + 1
                        : sizer.Append(batch.values[pos], valid, buffered + 1);
                if (buffered && used > policy_.limit) {
                    // Never split one coordinate, even for an oversized array.
                    add_slice(pos);
                    flush();
                    if (!policy_.by_rows) {
                        sizer.Append(batch.values[pos], valid, 1);
                    }
                }
                ++buffered;
            }
            add_slice(batch.values.size());
        }
        if (buffered) {
            flush();
        }
        if (rows == 0) {
            ThrowInfo(DataIsEmpty, "sorted index cannot build empty input");
        }
        return std::make_unique<BlockedSortedArtifact>(
            params_, rows, std::move(blocks));
    }

 private:
    SortedBuildParams params_;
    BlockPolicy policy_;
};

template <typename T, typename Builder>
std::unique_ptr<IArtifactBuilder<ScalarBuildInput<T>>>
MakeSortedBuilder(const BuildParams& config, SortedBuildParams params) {
    if (sort_format::EngineVersion(config) >=
        sort_format::kMinBlockedEngineVersion) {
        return std::make_unique<BlockedSortedBuilder<T, Builder>>(
            params, ParseBlockPolicy(config));
    }
    return std::make_unique<Builder>(params);
}

template <typename T>
bool
RegisterSortedBuilder() {
    BuilderRegistry<ScalarBuildInput<T>>::Instance().Register(
        families::kSort, [](const BuildParams& params) {
            return MakeSortedBuilder<T, SortedIndexBuilder<T>>(
                params, ParseBuildParams(params, CppDataType<T>(), false));
        });
    return true;
}

const bool kRegistered =
    RegisterSortedBuilder<bool>() && RegisterSortedBuilder<int8_t>() &&
    RegisterSortedBuilder<int16_t>() && RegisterSortedBuilder<int32_t>() &&
    RegisterSortedBuilder<int64_t>() && RegisterSortedBuilder<float>() &&
    RegisterSortedBuilder<double>();

const bool kStringRegistered = [] {
    BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance().Register(
        families::kSort, [](const BuildParams& params) {
            return MakeSortedBuilder<std::string_view,
                                     SortedStringIndexBuilder>(
                params, ParseBuildParams(params, DataType::VARCHAR, false));
        });
    return true;
}();

const bool kArrayRegistered = [] {
    BuilderRegistry<ScalarBuildInput<ArrayView>>::Instance().Register(
        families::kSort, [](const BuildParams& params) {
            auto parsed = ParseBuildParams(params, DataType::NONE, true);
            if (parsed.value_type == DataType::NONE ||
                parsed.value_type == DataType::ARRAY) {
                ThrowInfo(DataTypeInvalid,
                          "sorted ARRAY builder requires array_element_type");
            }
            return MakeSortedBuilder<ArrayView, SortedArrayIndexBuilder>(
                params, parsed);
        });
    return true;
}();

}  // namespace

#define INSTANTIATE_SORTED_BUILDER(T) template class SortedIndexBuilder<T>;
INSTANTIATE_SORTED_BUILDER(bool)
INSTANTIATE_SORTED_BUILDER(int8_t)
INSTANTIATE_SORTED_BUILDER(int16_t)
INSTANTIATE_SORTED_BUILDER(int32_t)
INSTANTIATE_SORTED_BUILDER(int64_t)
INSTANTIATE_SORTED_BUILDER(float)
INSTANTIATE_SORTED_BUILDER(double)
#undef INSTANTIATE_SORTED_BUILDER

}  // namespace milvus::index
