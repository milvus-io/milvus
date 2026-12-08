// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "engine/int64_query.h"

#include "query/query_bitmap.h"
#include "base/context.h"

namespace avocet::detail {
Int64QueryExecutor::Int64QueryExecutor(NumericQuerySource source,
                                       milvus::OpContext* context,
                                       std::pmr::memory_resource* memory)
    : dictionary_(source), context_(context), scratch_(memory) {
}

std::span<uint64_t>
Int64QueryExecutor::Prepare(BitmapView output,
                            ResultMode mode,
                            bool use_output) {
    return PrepareQueryBitmap(scratch_,
                              dictionary_.DocumentCount(),
                              output,
                              mode,
                              context_,
                              use_output);
}

template <NumericKey Key>
void
Int64QueryExecutor::In(std::span<const Key> keys,
                       BitmapView output,
                       ResultMode mode) {
    const auto bitmap =
        Prepare(output, mode, CanUseQueryOutput(keys, output, mode, context_));

    dictionary_.Union<Key>(
        keys, bitmap, context_, scratch_.get_allocator().resource());

    WriteBitmap(bitmap, output, mode, context_);
    CheckCancelled(context_);
}

void
Int64QueryExecutor::Range(const avocet::Range<int64_t>& range,
                          BitmapView output,
                          ResultMode mode) {
    Prepare(output, mode);
    const bool empty =
        (range.lower && range.upper &&
         (range.lower->value > range.upper->value ||
          (range.lower->value == range.upper->value &&
           (!range.lower->inclusive || !range.upper->inclusive)))) ||
        (range.lower && range.lower->value == INT64_MAX &&
         !range.lower->inclusive) ||
        (range.upper && range.upper->value == INT64_MIN &&
         !range.upper->inclusive);

    if (!empty)
        dictionary_.UnionRange(
            range, scratch_, context_, scratch_.get_allocator().resource());

    WriteBitmap(scratch_, output, mode, context_);
    CheckCancelled(context_);
}

template void Int64QueryExecutor::In<bool>(std::span<const bool>,
                                           BitmapView,
                                           ResultMode);
template void Int64QueryExecutor::In<int8_t>(std::span<const int8_t>,
                                             BitmapView,
                                             ResultMode);
template void Int64QueryExecutor::In<int16_t>(std::span<const int16_t>,
                                              BitmapView,
                                              ResultMode);
template void Int64QueryExecutor::In<int32_t>(std::span<const int32_t>,
                                              BitmapView,
                                              ResultMode);
template void Int64QueryExecutor::In<int64_t>(std::span<const int64_t>,
                                              BitmapView,
                                              ResultMode);
template void Int64QueryExecutor::In<double>(std::span<const double>,
                                             BitmapView,
                                             ResultMode);
template void Int64QueryExecutor::In<float>(std::span<const float>,
                                            BitmapView,
                                            ResultMode);
}  // namespace avocet::detail
