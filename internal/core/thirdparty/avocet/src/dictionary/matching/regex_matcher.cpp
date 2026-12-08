// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/matching/regex_matcher.h"
#include "base/context.h"
#include "base/utf8.h"
#include <limits>

namespace avocet::detail {
re2::RE2::Options
RegexOptions(ByteKeyType type, int64_t budget) {
    // RE2 splits its budget using max_mem * 2 / 3.
    if ((type != ByteKeyType::Bytes && type != ByteKeyType::Utf8) ||
        budget <= 0 || budget > std::numeric_limits<int64_t>::max() / 2)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet regex configuration is invalid");

    // A zero partition makes RE2 use its default instruction limit.
    if (budget < 3)
        throw milvus::SegcoreError(milvus::InsufficientResource,
                                   "Avocet regex memory budget is too small");
    re2::RE2::Options options;
    options.set_encoding(type == ByteKeyType::Utf8
                             ? re2::RE2::Options::EncodingUTF8
                             : re2::RE2::Options::EncodingLatin1);
    options.set_dot_nl(true);
    options.set_log_errors(false);
    options.set_max_mem(budget);
    return options;
}

namespace {
// Validate the native contract before invoking the regex parser.
re2::StringPiece
CheckedPattern(std::string_view pattern,
               ByteKeyType type,
               milvus::OpContext* context) {
    CheckCancelled(context);
    if (type == ByteKeyType::Utf8)
        ValidateUtf8(pattern, milvus::UnexpectedError, context);
    return {pattern.empty() ? "" : pattern.data(), pattern.size()};
}

// Only parser syntax errors are attributable to the requested expression.
milvus::ErrorCode
CompileError(re2::RE2::ErrorCode code) {
    switch (code) {
        case re2::RE2::ErrorPatternTooLarge:
            return milvus::InsufficientResource;
        case re2::RE2::ErrorBadEscape:
        case re2::RE2::ErrorBadCharClass:
        case re2::RE2::ErrorBadCharRange:
        case re2::RE2::ErrorMissingBracket:
        case re2::RE2::ErrorMissingParen:
        case re2::RE2::ErrorUnexpectedParen:
        case re2::RE2::ErrorTrailingBackslash:
        case re2::RE2::ErrorRepeatArgument:
        case re2::RE2::ErrorRepeatSize:
        case re2::RE2::ErrorRepeatOp:
        case re2::RE2::ErrorBadPerlOp:
        case re2::RE2::ErrorBadNamedCapture:
            return milvus::InvalidParameter;
        default:
            return milvus::UnexpectedError;
    }
}
}  // namespace

RegexMatcher::RegexMatcher(std::string_view pattern,
                           ByteKeyType key_type,
                           milvus::OpContext* context,
                           int64_t max_regex_memory_bytes)
    : context_(context),
      regex_(CheckedPattern(pattern, key_type, context),
             RegexOptions(key_type, max_regex_memory_bytes)) {
    CheckCancelled(context_);
    if (!regex_.ok())
        throw milvus::SegcoreError(
            CompileError(regex_.error_code()),
            "Avocet regex compilation failed: " + regex_.error());
}

bool
RegexMatcher::Matches(std::string_view key) const {
    CheckCancelled(context_);
    const bool match = re2::RE2::PartialMatch(
        re2::StringPiece(key.empty() ? "" : key.data(), key.size()), regex_);
    CheckCancelled(context_);
    return match;
}
}  // namespace avocet::detail
