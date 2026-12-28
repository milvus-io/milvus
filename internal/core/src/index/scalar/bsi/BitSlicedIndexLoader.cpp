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

#include "index/scalar/bsi/BitSlicedIndexLoader.h"

#include <utility>
#include <variant>

#include "cachinglayer/Manager.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/contracts/Registry.h"
#include "index/scalar/bsi/BitSlicedIndexArtifact.h"
#include "index/scalar/bsi/BitSlicedIndexParams.h"
#include "index/scalar/bsi/BitSlicedIndexReader.h"
#include "storage/AsyncIndexEntryReader.h"

namespace milvus::index {
namespace {

// A loader cannot take the type from its input as a builder does, so the
// parameters must name it.
DataType
RequireValueType(const Config& params) {
    const auto type = ReadBitSlicedIndexValueType(params);
    if (!type.has_value()) {
        ThrowInfo(DataTypeInvalid,
                  "bit-sliced index loader requires value_type or field_type");
    }
    return *type;
}

// Calls fn<T>() for the kernel type T that holds `value_type`, one of the four
// types ReadBitSlicedIndexValueType accepts.
template <typename Result, typename F>
Result
DispatchValueType(DataType value_type, F&& fn) {
    switch (value_type) {
        case DataType::INT8:
            return fn.template operator()<int8_t>();
        case DataType::INT16:
            return fn.template operator()<int16_t>();
        case DataType::INT32:
            return fn.template operator()<int32_t>();
        case DataType::INT64:
            return fn.template operator()<int64_t>();
        default:
            ThrowInfo(DataTypeInvalid,
                      "unsupported bit-sliced index value type {}",
                      static_cast<int>(value_type));
    }
}

}  // namespace

BitSlicedIndexLoader::BitSlicedIndexLoader(PackedIndexSource source,
                                           storage::LoadOptions options,
                                           DataType value_type,
                                           int64_t count)
    : source_(std::move(source)),
      options_(std::move(options)),
      value_type_(value_type),
      count_(count) {
}

ReaderCaps
BitSlicedIndexLoader::DeriveCaps(const Config& index_meta) {
    static_cast<void>(RequireValueType(index_meta));
    return kBitSlicedIndexCaps;
}

folly::coro::Task<std::unique_ptr<IndexLoader>>
BitSlicedIndexLoader::Create(OpenedIndexSource source,
                             storage::LoadOptions options) {
    const auto value_type = RequireValueType(options.params);
    if (!std::holds_alternative<PackedIndexSource>(source)) {
        ThrowInfo(DataFormatBroken,
                  "bit-sliced index has no V1/V2 artifact representation");
    }
    auto packed = std::get<PackedIndexSource>(std::move(source));
    const auto rows =
        DispatchValueType<size_t>(value_type, [&packed]<typename T>() {
            return ValidateBitSlicedIndexSource<T>(packed);
        });
    co_return std::unique_ptr<IndexLoader>(
        new BitSlicedIndexLoader(std::move(packed),
                                 std::move(options),
                                 value_type,
                                 static_cast<int64_t>(rows)));
}

IndexPtr
BitSlicedIndexLoader::Load(milvus::OpContext* context,
                           const IndexCacheConfig& cache) {
    AssertInfo(source_.has_value(),
               "bit-sliced index loader was already consumed");
    return DispatchValueType<IndexPtr>(value_type_,
                                       [this, context, &cache]<typename T>() {
                                           return LoadTyped<T>(context, cache);
                                       });
}

template <typename T>
IndexPtr
BitSlicedIndexLoader::LoadTyped(milvus::OpContext* context,
                                const IndexCacheConfig& cache) {
    const bool use_async =
        std::holds_alternative<std::shared_ptr<storage::AsyncIndexEntryReader>>(
            source_->reader);
    // The cache calls this for the first load and again after an eviction; it
    // owns the source from here on.
    auto load = [source = std::move(*source_),
                 options = options_](OpContext* ctx) mutable {
        return LoadBitSlicedIndex<T>(source, options, ctx);
    };
    source_.reset();
    auto slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<BitSlicedIndex<T>>(
            std::make_unique<
                SingleCellIndexStorageTranslator<BitSlicedIndex<T>>>(
                cache, use_async, std::move(load)),
            context);
    return CreateBitSlicedIndex<T>(std::move(slot), count_);
}

namespace {

const bool kBsiLoaderRegistered = [] {
    LoaderRegistry::Instance().Register<BitSlicedIndexLoader>();
    return true;
}();

}  // namespace

}  // namespace milvus::index
