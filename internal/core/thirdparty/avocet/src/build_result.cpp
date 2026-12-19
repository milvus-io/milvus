// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/build_result.h"
#include "avocet/cancellation.h"
#include "capture.h"

namespace avocet {

namespace {
[[noreturn]] void
Consumed() {
    throw milvus::SegcoreError(milvus::UnexpectedError,
                               "Avocet build result has already been consumed");
}
}  // namespace

template <ScalarKey Key>
Result<void>
BuildResult<Key>::WriteComponents(const ComponentWriter& writer,
                                  milvus::OpContext* context) const noexcept {
    return detail::Capture([&] {
        if (!impl_)
            Consumed();
        if (!writer)
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Avocet component writer is empty");
        CheckCancelled(context);
        if (validity_)
            validity_->Write(writer, context);
        impl_->WriteComponents(writer, context);
    });
}

template <ScalarKey Key>
Result<std::shared_ptr<Index<Key>>>
BuildResult<Key>::IntoIndex(milvus::OpContext* context) && noexcept {
    return detail::Capture([&] {
        if (!impl_)
            Consumed();
        CheckCancelled(context);
        auto consumed = std::move(impl_);
        return std::move(*consumed).Open(std::move(validity_), context);
    });
}

template class BuildResult<bool>;
template class BuildResult<int8_t>;
template class BuildResult<int16_t>;
template class BuildResult<int32_t>;
template class BuildResult<int64_t>;
template class BuildResult<float>;
template class BuildResult<double>;
template class BuildResult<Bytes>;
template class BuildResult<Utf8>;

}  // namespace avocet
