// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/matching/like_matcher.h"
#include "base/context.h"
#include "base/utf8.h"
#include "dictionary/matching/regex_matcher.h"

namespace avocet::detail {
namespace {
std::string
Translate(std::string_view pattern,
          ByteKeyType type,
          milvus::OpContext* context) {
    CheckCancelled(context);
    if (type == ByteKeyType::Utf8)
        ValidateUtf8(pattern, milvus::UnexpectedError, context);

    constexpr std::string_view special = R"(\.+*?()|[]{}^$)";
    std::string expression;
    expression.reserve(pattern.size());
    bool escaped = false;

    for (size_t i = 0; i < pattern.size(); ++i) {
        if (i % 4096 == 0)
            CheckCancelled(context);
        const char byte = pattern[i];
        if (!escaped && byte == '\\') {
            escaped = true;
            continue;
        }
        if (!escaped && byte == '%')
            expression += ".*";
        else if (!escaped && byte == '_')
            expression += '.';
        else {
            if (special.find(byte) != std::string_view::npos)
                expression += '\\';
            expression += byte;
        }
        escaped = false;
    }

    if (escaped)
        throw milvus::SegcoreError(milvus::ExprInvalid,
                                   "Avocet LIKE pattern ends with an escape");
    CheckCancelled(context);
    return expression;
}
}  // namespace

LikeMatcher::LikeMatcher(std::string_view pattern,
                         ByteKeyType key_type,
                         milvus::OpContext* context,
                         int64_t max_regex_memory_bytes)
    : context_(context),
      regex_(Translate(pattern, key_type, context),
             RegexOptions(key_type, max_regex_memory_bytes)) {
    CheckCancelled(context_);
    if (!regex_.ok())
        throw milvus::SegcoreError(
            regex_.error_code() == re2::RE2::ErrorPatternTooLarge
                ? milvus::InsufficientResource
                : milvus::UnexpectedError,
            "Avocet LIKE compilation failed: " + regex_.error());
}

bool
LikeMatcher::Matches(std::string_view key) const {
    CheckCancelled(context_);
    const bool match = re2::RE2::FullMatch(
        re2::StringPiece(key.empty() ? "" : key.data(), key.size()), regex_);
    CheckCancelled(context_);
    return match;
}
}  // namespace avocet::detail
