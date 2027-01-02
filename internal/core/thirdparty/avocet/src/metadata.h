// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "avocet/config.h"
#include "properties_convert.h"

namespace avocet::internal {

[[noreturn]] void
InvalidMetadata();

const std::string&
Required(const Properties& metadata, const char* name);

template <typename T = uint64_t>
T
Number(const Properties& metadata, const char* name) {
    const auto value = ParseInteger<T>(Required(metadata, name));
    if (!value)
        InvalidMetadata();
    return *value;
}

IndexFamily
ReadFamily(const Properties& metadata);

}  // namespace avocet::internal
