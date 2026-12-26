// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <exception>
#include <type_traits>

#include "avocet/result.h"

namespace avocet::internal {

[[noreturn]] void
InvalidState(const char* message);

// Called only from a catch handler, including after a suspended operation.
[[nodiscard]] folly::Unexpected<Status>
CurrentFailure() noexcept;

template <typename F>
[[nodiscard]] auto
Capture(F&& run) noexcept -> Result<std::invoke_result_t<F>> {
    try {
        if constexpr (std::is_void_v<std::invoke_result_t<F>>) {
            run();
            return folly::unit;
        } else {
            return run();
        }
    } catch (...) {
        return CurrentFailure();
    }
}

}  // namespace avocet::internal
