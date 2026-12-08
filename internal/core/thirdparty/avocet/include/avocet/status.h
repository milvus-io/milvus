// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace avocet {

// Avocet's error categories are independent of the host's numeric codes.
enum class ErrorCode : int32_t {
    Unexpected = 1,
    InvalidParameter,
    InvalidConfiguration,
    Unsupported,
    NotImplemented,
    Cancelled,
    OutOfMemory,
    InsufficientResource,
    CorruptData,
    IO,
    TransientStorage,
    Backend,
};

/** @brief Owned failure information. Success is the value arm of Result<T>.
 * NativeCode preserves a backend diagnostic when available. Use Code() for
 * portable decisions. Message() borrows this status and can be empty on OOM.
 */
class Status final {
 public:
    Status(ErrorCode code,
           std::string_view message,
           int32_t native_code = 0) noexcept;

    [[nodiscard]] ErrorCode
    Code() const noexcept {
        return code_;
    }

    [[nodiscard]] int32_t
    NativeCode() const noexcept {
        return native_code_;
    }

    [[nodiscard]] std::string_view
    Message() const noexcept {
        return message_;
    }

 private:
    ErrorCode code_;
    int32_t native_code_;
    std::string message_;
};

}  // namespace avocet
