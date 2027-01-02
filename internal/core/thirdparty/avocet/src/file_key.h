// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <span>

#include "avocet/index_file.h"

namespace avocet {

struct FileKey::Access {
    [[nodiscard]] static std::span<const uint8_t>
    Bytes(const FileKey& key) noexcept {
        return {key.bytes_.data(), key.size_};
    }
};

}  // namespace avocet
