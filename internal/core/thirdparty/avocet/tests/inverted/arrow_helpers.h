// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <initializer_list>
#include <stdexcept>
#include <utility>

#include <arrow/api.h>

namespace avocet::test {

// Test fixtures fail immediately if Arrow cannot construct the requested data.
inline void
CheckArrow(const arrow::Status& status) {
    if (!status.ok())
        throw std::runtime_error(status.ToString());
}

template <typename T>
T
Take(arrow::Result<T> result) {
    CheckArrow(result.status());
    return std::move(result).ValueOrDie();
}

template <typename Builder, typename Value>
std::shared_ptr<arrow::Array>
Array(std::initializer_list<Value> values) {
    Builder builder;
    for (const auto& value : values) CheckArrow(builder.Append(value));
    return Take(builder.Finish());
}

}  // namespace avocet::test
