// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "index/scalar/ngram/NgramTokenStream.h"

#include <boost/locale/utf.hpp>
#include "common/EasyAssert.h"
#include "common/OpContext.h"

namespace milvus::index {
namespace {
// Advance one complete scalar; callers only pass an offset before the end.
size_t
Advance(std::string_view text, size_t offset) {
    auto cursor = text.data() + offset;
    const auto scalar = boost::locale::utf::utf_traits<char>::decode(
        cursor, text.data() + text.size());
    AssertInfo(scalar <= 0x10ffff, "NGRAM input must be valid UTF-8");
    return static_cast<size_t>(cursor - text.data());
}
}  // namespace

NgramTokenStream::NgramTokenStream(std::string_view text,
                                   size_t min_gram,
                                   size_t max_gram,
                                   const OpContext* context)
    : text_(text), min_gram_(min_gram), max_gram_(max_gram), context_(context) {
    CheckCancelled();
    AssertInfo(min_gram > 0 && min_gram <= max_gram, "invalid NGRAM bounds");
    for (size_t offset = 0; offset < text.size();) {
        if (char_count_ % 4096 == 0)
            CheckCancelled();
        offset = Advance(text, offset);
        if (++char_count_ == min_gram)
            min_end_ = offset;
    }
    if (char_count_ >= min_gram) {
        end_ = min_end_;
        length_ = min_gram;
    }
    CheckCancelled();
}

void
NgramTokenStream::CheckCancelled() const {
    if (context_ && context_->cancellation_token.isCancellationRequested())
        ThrowInfo(FollyCancel, "NGRAM tokenization cancelled");
}

std::optional<std::string_view>
NgramTokenStream::Next() {
    CheckCancelled();
    if (length_ == 0)
        return std::nullopt;
    const auto result = text_.substr(begin_, end_ - begin_);
    if (length_ < max_gram_ && end_ < text_.size()) {
        end_ = Advance(text_, end_);
        ++length_;
    } else if (min_end_ == text_.size()) {
        length_ = 0;
    } else {
        begin_ = Advance(text_, begin_);
        min_end_ = Advance(text_, min_end_);
        end_ = min_end_;
        length_ = min_gram_;
    }
    return result;
}
}  // namespace milvus::index
