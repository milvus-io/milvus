// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <exception>

#include "avocet/cancellation.h"
#include "avocet/component.h"

namespace avocet::internal {

template <typename Kind>
void
WriteComponent(const ComponentSink<Kind>& sink,
               Kind kind,
               const ComponentProducer& produce,
               milvus::OpContext* context) {
    CheckCancelled(context);
    if (!sink)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet component sink is missing");

    size_t calls = 0;
    std::exception_ptr failure;
    sink(kind, [&](milvus::OutputStream& output) {
        if (++calls != 1)
            throw milvus::SegcoreError(
                milvus::UnexpectedError,
                "Avocet component producer invoked twice");

        try {
            produce(output);
        } catch (...) {
            failure = std::current_exception();
            throw;
        }
    });

    // A sink must not turn failed serialization into a completed component.
    if (failure)
        std::rethrow_exception(failure);
    if (calls != 1)
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet component producer must run exactly once");
    CheckCancelled(context);
}

}  // namespace avocet::internal
