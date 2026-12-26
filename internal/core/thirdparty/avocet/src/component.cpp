// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/component.h"

#include "avocet/cancellation.h"
#include "common/EasyAssert.h"

namespace avocet::internal {

CheckedComponentProducer::CheckedComponentProducer(
    const ComponentProducer& produce, milvus::OpContext* context, bool has_sink)
    : produce_(produce), context_(context) {
    CheckCancelled(context_);
    if (!has_sink)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet component sink is missing");
}

void
CheckedComponentProducer::operator()(milvus::OutputStream& output) {
    if (++calls_ != 1)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet component producer invoked twice");
    try {
        produce_(output);
    } catch (...) {
        failure_ = std::current_exception();
        throw;
    }
}

void
CheckedComponentProducer::Finish() const {
    if (failure_)
        std::rethrow_exception(failure_);
    if (calls_ != 1)
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet component producer must run exactly once");
    CheckCancelled(context_);
}

}  // namespace avocet::internal
