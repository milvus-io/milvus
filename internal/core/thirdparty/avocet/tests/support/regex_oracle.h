// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <re2/re2.h>
#include <stdexcept>
#include <string_view>

namespace avocet::test {
// Test-only host-equivalent RE2 matching; does not use Avocet's matcher/options.
class RegexOracle {
 public:
    RegexOracle(std::string_view pattern, bool utf8)
        : regex_(re2::StringPiece(pattern.empty() ? "" : pattern.data(),
                                  pattern.size()),
                 Options(utf8)) {
        if (!regex_.ok())
            throw std::runtime_error("reference regex: " + regex_.error());
    }

    bool
    Matches(std::string_view key) const {
        return re2::RE2::PartialMatch(
            re2::StringPiece(key.empty() ? "" : key.data(), key.size()),
            regex_);
    }

 private:
    static re2::RE2::Options
    Options(bool utf8) {
        re2::RE2::Options options;
        options.set_encoding(utf8 ? re2::RE2::Options::EncodingUTF8
                                  : re2::RE2::Options::EncodingLatin1);
        options.set_dot_nl(true);
        options.set_log_errors(false);
        return options;
    }

    re2::RE2 regex_;
};
}  // namespace avocet::test
