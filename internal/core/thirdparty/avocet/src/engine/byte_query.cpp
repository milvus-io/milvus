// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "engine/byte_query.h"
#include "dictionary/matching/literal_matcher.h"
#include "dictionary/matching/like_matcher.h"
#include "dictionary/matching/regex_matcher.h"
#include "dictionary/matching/fuzzy_matcher.h"
#include "dictionary/matching/levenshtein_automaton.h"
#include "query/match_counter.h"
#include "query/phrase_query.h"

#include <algorithm>
#include <string>

#include "query/query_bitmap.h"
#include "base/context.h"
#include "base/utf8.h"

namespace avocet::detail {
ByteQueryExecutor::ByteQueryExecutor(ByteQuerySource source,
                                     milvus::OpContext* context,
                                     std::pmr::memory_resource* memory)
    : dictionary_(source), context_(context), scratch_(memory) {
}

ByteKeyType
ByteQueryExecutor::KeyType() const {
    return dictionary_.KeyType();
}

std::span<uint64_t>
ByteQueryExecutor::Prepare(BitmapView output,
                           ResultMode mode,
                           bool use_output) {
    return PrepareQueryBitmap(scratch_,
                              dictionary_.DocumentCount(),
                              output,
                              mode,
                              context_,
                              use_output);
}

namespace {
// Bound cancellation latency while copying potentially large composite keys.
void
AppendBytes(std::pmr::string& target,
            std::string_view bytes,
            milvus::OpContext* context) {
    for (size_t offset = 0; offset < bytes.size();) {
        CheckCancelled(context);
        const auto size = std::min(bytes.size() - offset, size_t{65536});
        target.append(bytes.data() + offset, size);
        offset += size;
    }
}

// Only an unescaped wildcard ends the literal prefix; full LIKE validation stays in the matcher.
void
AppendLikePrefix(std::pmr::string& target,
                 std::string_view pattern,
                 milvus::OpContext* context) {
    for (size_t begin = 0; begin < pattern.size();) {
        CheckCancelled(context);
        size_t end = begin;
        while (end < pattern.size() && pattern[end] != '\\' &&
               pattern[end] != '%' && pattern[end] != '_') {
            if (end % 4096 == 0)
                CheckCancelled(context);
            ++end;
        }

        AppendBytes(target, pattern.substr(begin, end - begin), context);
        if (end == pattern.size() || pattern[end] != '\\' ||
            end + 1 == pattern.size())
            return;
        target.push_back(pattern[end + 1]);
        begin = end + 2;
    }
}

// The returned upper bound borrows storage from upper; all-FF prefixes are unbounded.
avocet::Range<std::string_view>
PrefixRange(std::string_view prefix,
            std::pmr::string& upper,
            milvus::OpContext* context) {
    auto length = prefix.size();
    while (length != 0 &&
           static_cast<unsigned char>(prefix[length - 1]) == 255) {
        if (length % 4096 == 0)
            CheckCancelled(context);
        --length;
    }

    avocet::Range<std::string_view> range{{{prefix, true}}, {}};
    if (length != 0) {
        upper.reserve(length);
        AppendBytes(upper, prefix.substr(0, length), context);
        upper.back() =
            static_cast<char>(static_cast<unsigned char>(upper.back()) + 1);
        range.upper = RangeBound<std::string_view>{upper, false};
    }
    return range;
}

}  // namespace

void
ByteQueryExecutor::In(std::span<const std::string_view> keys,
                      BitmapView output,
                      ResultMode mode) {
    if (KeyType() == ByteKeyType::Utf8)
        for (const auto key : keys)
            ValidateUtf8(key, milvus::UnexpectedError, context_);

    const auto bitmap =
        Prepare(output, mode, CanUseQueryOutput(keys, output, mode, context_));

    dictionary_.Union(
        keys, bitmap, context_, scratch_.get_allocator().resource());

    WriteBitmap(bitmap, output, mode, context_);
    CheckCancelled(context_);
}

void
ByteQueryExecutor::Range(const avocet::Range<std::string_view>& range,
                         BitmapView output,
                         ResultMode mode) {
    if (KeyType() == ByteKeyType::Utf8) {
        if (range.lower)
            ValidateUtf8(range.lower->value, milvus::UnexpectedError, context_);
        if (range.upper)
            ValidateUtf8(range.upper->value, milvus::UnexpectedError, context_);
    }

    ExecuteRange(range, output, mode);
}

void
ByteQueryExecutor::Prefix(std::string_view prefix,
                          BitmapView output,
                          ResultMode mode) {
    CheckCancelled(context_);
    if (KeyType() == ByteKeyType::Utf8)
        ValidateUtf8(prefix, milvus::UnexpectedError, context_);

    std::pmr::string upper(scratch_.get_allocator().resource());

    const auto range = PrefixRange(prefix, upper, context_);

    ExecuteRange(range, output, mode);
}

void
ByteQueryExecutor::Filter(Pattern pattern, BitmapView output, ResultMode mode) {
    CheckCancelled(context_);
    if (pattern.kind == PatternKind::Regex) {
        const RegexMatcher matcher(pattern.value, KeyType(), context_);
        ExecuteRange(
            {}, output, mode, [&](auto key) { return matcher.Matches(key); });
    } else if (pattern.kind == PatternKind::Like) {
        const LikeMatcher matcher(pattern.value, KeyType(), context_);

        std::pmr::string lower(scratch_.get_allocator().resource());

        std::pmr::string upper(scratch_.get_allocator().resource());
        AppendLikePrefix(lower, pattern.value, context_);
        const auto range = lower.empty() ? avocet::Range<std::string_view>{}
                                         : PrefixRange(lower, upper, context_);
        ExecuteRange(range, output, mode, [&](auto key) {
            return matcher.Matches(key);
        });
    } else {
        if (KeyType() == ByteKeyType::Utf8)
            ValidateUtf8(pattern.value, milvus::UnexpectedError, context_);

        const LiteralMatcher matcher(
            pattern, context_, scratch_.get_allocator().resource());
        ExecuteRange(
            {}, output, mode, [&](auto key) { return matcher.Matches(key); });
    }
}

void
ByteQueryExecutor::Filter(PrefixedUtf8Pattern query,
                          BitmapView output,
                          ResultMode mode) {
    CheckCancelled(context_);
    ValidateUtf8(query.pattern.value, milvus::UnexpectedError, context_);

    std::pmr::string lower(scratch_.get_allocator().resource());

    std::pmr::string upper(scratch_.get_allocator().resource());
    auto prefix = query.prefix;
    const bool has_like_prefix = query.pattern.kind == PatternKind::Like &&
                                 !query.pattern.value.empty() &&
                                 query.pattern.value.front() != '%' &&
                                 query.pattern.value.front() != '_';
    if (query.pattern.kind == PatternKind::Prefix || has_like_prefix) {
        AppendBytes(lower, prefix, context_);
        if (query.pattern.kind == PatternKind::Like)
            AppendLikePrefix(lower, query.pattern.value, context_);
        else
            AppendBytes(lower, query.pattern.value, context_);
        prefix = lower;
    }

    const auto range = PrefixRange(prefix, upper, context_);
    const auto execute = [&](const auto& matches) {
        const auto filter = [&](std::string_view key) {
            const auto suffix = key.substr(query.prefix.size());
            ValidateUtf8(suffix, milvus::DataFormatBroken, context_);
            return matches(suffix);
        };

        // ExecuteRange is synchronous; borrowing avoids allocating the larger closure.
        ExecuteRange(range, output, mode, std::cref(filter));
    };

    switch (query.pattern.kind) {
        case PatternKind::Prefix:
            execute([](std::string_view) { return true; });
            break;
        case PatternKind::Regex: {
            const RegexMatcher matcher(
                query.pattern.value, ByteKeyType::Utf8, context_);
            execute([&](auto suffix) { return matcher.Matches(suffix); });
            break;
        }
        case PatternKind::Like: {
            const LikeMatcher matcher(
                query.pattern.value, ByteKeyType::Utf8, context_);
            execute([&](auto suffix) { return matcher.Matches(suffix); });
            break;
        }
        case PatternKind::Suffix:
        case PatternKind::Contains: {
            const LiteralMatcher matcher(
                query.pattern, context_, scratch_.get_allocator().resource());
            execute([&](auto suffix) { return matcher.Matches(suffix); });
            break;
        }
        default:
            throw milvus::SegcoreError(milvus::UnexpectedError,
                                       "Avocet pattern kind is invalid");
    }
}

void
ByteQueryExecutor::Match(std::span<const std::string_view> terms,
                         uint32_t minimum_should_match,
                         BitmapView output,
                         ResultMode mode) {
    if (minimum_should_match <= 1) {
        In(terms, output, mode);
        return;
    }

    for (auto term : terms)
        ValidateUtf8(term, milvus::UnexpectedError, context_);

    if (minimum_should_match == terms.size()) {
        auto* memory = scratch_.get_allocator().resource();
        std::pmr::vector<std::string_view> keys(
            terms.begin(), terms.end(), memory);
        std::sort(keys.begin(), keys.end());
        CheckCancelled(context_);
        keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
        if (keys.size() == 1) {
            In(keys, output, mode);
            return;
        }

        // AND clears absent words. Use independent scratch so Union, shifted
        // outputs, outside tail bits and aliased query text retain their contracts.
        const auto bitmap = Prepare(output, mode);
        dictionary_.All(keys, bitmap, context_, memory);

        WriteBitmap(bitmap, output, mode, context_);
        CheckCancelled(context_);
        return;
    }

    const auto bitmap =
        Prepare(output, mode, CanUseQueryOutput(terms, output, mode, context_));
    if (minimum_should_match <= terms.size()) {
        MatchCounter counts(output.bit_count,
                            minimum_should_match,
                            context_,
                            scratch_.get_allocator().resource());
        dictionary_.Match(terms,
                          bitmap,
                          counts,
                          context_,
                          scratch_.get_allocator().resource());
    }

    WriteBitmap(bitmap, output, mode, context_);
    CheckCancelled(context_);
}

void
ByteQueryExecutor::Fuzzy(std::span<const std::string_view> terms,
                         uint32_t max_edit_distance,
                         BitmapView output,
                         ResultMode mode) {
    const auto distance = CheckedFuzzyDistance(max_edit_distance, context_);
    if (distance == 0 || terms.empty()) {
        In(terms, output, mode);
        return;
    }

    if (dictionary_.SupportsIntersection()) {
        auto* memory = scratch_.get_allocator().resource();
        std::pmr::vector<LevenshteinAutomaton> automata(memory);
        automata.reserve(terms.size());

        for (auto term : terms)
            automata.emplace_back(term, distance, context_, memory);

        Prepare(output, mode);
        dictionary_.Intersect(automata, scratch_, context_, memory);

        WriteBitmap(scratch_, output, mode, context_);
        CheckCancelled(context_);
        return;
    }

    std::pmr::vector<FuzzyMatcher> matchers(
        scratch_.get_allocator().resource());
    matchers.reserve(terms.size());

    for (auto term : terms)
        matchers.emplace_back(
            term, distance, context_, scratch_.get_allocator().resource());

    // Select once per query; the dictionary invokes this filter for every examined key.
    const auto execute = [&](auto& evaluators) {
        ExecuteRange(
            {},
            output,
            mode,
            [&](auto key) -> KeyFilterResult {
                size_t rejected_prefix_bytes = 0;
                bool can_skip = true;
                for (auto& evaluator : evaluators) {
                    const auto result = evaluator.Evaluate(key);
                    if (result.matched)
                        return result;
                    can_skip = can_skip && result.rejected_prefix_bytes != 0;
                    rejected_prefix_bytes = std::max(
                        rejected_prefix_bytes, result.rejected_prefix_bytes);
                }
                return {false, can_skip ? rejected_prefix_bytes : 0};
            },
            [&](std::string_view prefix) {
                for (auto& evaluator : evaluators)
                    if (evaluator.MayMatchPrefix(prefix))
                        return true;
                return false;
            });
    };

    if (distance == 2) {
        // Build every matcher before cursors borrow them; vector growth must not move them.
        std::pmr::vector<FuzzyMatcher::Cursor> cursors(
            scratch_.get_allocator().resource());
        cursors.reserve(matchers.size());
        for (const auto& matcher : matchers) cursors.emplace_back(matcher);
        execute(cursors);
    } else {
        execute(matchers);
    }
}

void
ByteQueryExecutor::Phrase(std::span<const std::string_view> terms,
                          std::span<const uint32_t> offsets,
                          uint32_t slop,
                          BitmapView output,
                          ResultMode mode) {
    CheckCancelled(context_);
    if (terms.size() != offsets.size())
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet phrase term/offset counts differ");
    if (terms.size() <= 1) {
        In(terms, output, mode);
        return;
    }

    for (auto term : terms)
        ValidateUtf8(term, milvus::UnexpectedError, context_);
    if (!dictionary_.HasPositions())
        throw milvus::SegcoreError(milvus::Unsupported,
                                   "Avocet phrase requires stored positions");

    Prepare(output, mode);
    PhraseMatcher matcher(
        terms, offsets, slop, context_, scratch_.get_allocator().resource());
    const auto candidates = mode == ResultMode::Intersect
                                ? std::optional<BitmapView>(output)
                                : std::nullopt;

    dictionary_.Phrase(terms, matcher, scratch_, candidates, context_);

    WriteBitmap(scratch_, output, mode, context_);
    CheckCancelled(context_);
}

void
ByteQueryExecutor::ExecuteRange(const avocet::Range<std::string_view>& range,
                                BitmapView output,
                                ResultMode mode,
                                const KeyFilter& filter,
                                PrefixFilter prefix_filter) {
    Prepare(output, mode);

    dictionary_.UnionRange(range,
                           scratch_,
                           context_,
                           filter,
                           prefix_filter,
                           scratch_.get_allocator().resource());

    WriteBitmap(scratch_, output, mode, context_);
    CheckCancelled(context_);
}
}  // namespace avocet::detail
