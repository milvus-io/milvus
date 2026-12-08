// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <algorithm>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace avocet::test {
// Independent DP over byte/codepoint slices; inputs here are valid UTF-8 fixtures.
inline bool
LikeMatches(std::string_view key, std::string_view pattern, bool utf8) {
    const auto units = [utf8](std::string_view value) {
        std::vector<std::string_view> result;
        for (size_t i = 0; i < value.size();) {
            const auto lead = static_cast<unsigned char>(value[i]);
            const size_t size = !utf8 || lead < 0x80 ? 1
                                : lead < 0xe0        ? 2
                                : lead < 0xf0        ? 3
                                                     : 4;
            if (size > value.size() - i)
                throw std::runtime_error("bad LIKE fixture");
            result.push_back(value.substr(i, size));
            i += size;
        }
        return result;
    };

    const auto text = units(key), tokens = units(pattern);
    std::vector<unsigned char> row(text.size() + 1), next(row.size());
    row[0] = 1;
    for (size_t i = 0; i < tokens.size(); ++i) {
        const bool escaped = tokens[i] == "\\";
        if (escaped && ++i == tokens.size())
            throw std::runtime_error("invalid LIKE fixture");

        const auto token = tokens[i];
        std::fill(next.begin(), next.end(), 0);
        if (!escaped && token == "%") {
            next[0] = row[0];
            for (size_t j = 1; j < row.size(); ++j)
                next[j] = row[j] || next[j - 1];
        } else {
            for (size_t j = 1; j < row.size(); ++j)
                next[j] = row[j - 1] &&
                          ((!escaped && token == "_") || token == text[j - 1]);
        }
        row.swap(next);
    }
    return row.back();
}
}  // namespace avocet::test
