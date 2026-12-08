// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "engine/resident_readers.h"
#include "engine/builtin_backend_impl.h"

namespace avocet::detail {
template std::shared_ptr<const extension::InvertedBackend<bool>>
MakeBuiltinBackend<bool, ReadPolicy::Pinned>();
template std::shared_ptr<const extension::InvertedBackend<int8_t>>
MakeBuiltinBackend<int8_t, ReadPolicy::Pinned>();
template std::shared_ptr<const extension::InvertedBackend<int16_t>>
MakeBuiltinBackend<int16_t, ReadPolicy::Pinned>();
template std::shared_ptr<const extension::InvertedBackend<int32_t>>
MakeBuiltinBackend<int32_t, ReadPolicy::Pinned>();
template std::shared_ptr<const extension::InvertedBackend<int64_t>>
MakeBuiltinBackend<int64_t, ReadPolicy::Pinned>();
template std::shared_ptr<const extension::InvertedBackend<float>>
MakeBuiltinBackend<float, ReadPolicy::Pinned>();
template std::shared_ptr<const extension::InvertedBackend<double>>
MakeBuiltinBackend<double, ReadPolicy::Pinned>();
template std::shared_ptr<const extension::InvertedBackend<Bytes>>
MakeBuiltinBackend<Bytes, ReadPolicy::Pinned>();
template std::shared_ptr<const extension::InvertedBackend<Utf8>>
MakeBuiltinBackend<Utf8, ReadPolicy::Pinned>();
}  // namespace avocet::detail
