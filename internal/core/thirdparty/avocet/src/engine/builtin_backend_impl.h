// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "engine/builtin_backend.h"
#include "avocet/extension/builtin_backend.h"

namespace avocet::detail {
template <EngineKey Key, ReadPolicy Mode>
std::shared_ptr<const extension::InvertedBackend<Key>>
MakeBuiltinBackend() {
    return extension::MakeBuiltinBackend<Key, Mode, BuiltinReaders<Mode>>(
        "resident");
}
}  // namespace avocet::detail
