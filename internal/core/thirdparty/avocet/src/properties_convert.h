// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <charconv>
#include <concepts>
#include <optional>
#include <string_view>
#include <system_error>

namespace avocet::internal {

/** @brief Parse a complete decimal integer within the range of Integer. */
template <std::integral Integer>
    requires requires(const char* input, Integer& value) {
                 std::from_chars(input, input, value);
             }
[[nodiscard]] std::optional<Integer>
ParseInteger(std::string_view text) noexcept {
    if (text.empty())
        return std::nullopt;

    const auto* end = text.data() + text.size();
    Integer value{};
    const auto [next, error] = std::from_chars(text.data(), end, value);
    if (error != std::errc{} || next != end)
        return std::nullopt;
    return value;
}

/** @brief Parse the lowercase literals true and false. */
[[nodiscard]] constexpr std::optional<bool>
ParseBool(std::string_view text) noexcept {
    if (text == "true")
        return true;
    if (text == "false")
        return false;
    return std::nullopt;
}

}  // namespace avocet::internal
