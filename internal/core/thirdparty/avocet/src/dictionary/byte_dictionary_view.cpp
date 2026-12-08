// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/byte_dictionary_view.h"
#include "base/error.h"
#include "base/context.h"
#include "base/utf8.h"

namespace avocet::detail {

ByteDirectory
ReadByteDirectory(std::span<const uint8_t> metadata,
                  ByteKeyType expected_type,
                  milvus::OpContext* context) {
    CheckCancelled(context);
    if (expected_type != ByteKeyType::Bytes &&
        expected_type != ByteKeyType::Utf8)
        ThrowError(milvus::UnexpectedError,
                   "Avocet expected byte key type is invalid");

    const auto kind = ValidateDirectoryHeader(metadata, 8, std::nullopt);
    if (metadata[13] != static_cast<uint8_t>(expected_type))
        ThrowError(milvus::Unsupported,
                   "Avocet stored key type differs from byte query type");

    if (IsInlineDictionary(kind))
        return InlineByteDirectoryView(metadata, context);
    if (kind == DictionaryKind::Fst)
        return FstDirectoryView(metadata, context);
    if (kind == DictionaryKind::BlockTree)
        return BlockTreeDirectoryView(metadata, context);
    return ByteDirectoryView(metadata, context);
}

ByteDictionaryView::ByteDictionaryView(
    std::span<const uint8_t> metadata,
    std::span<const uint8_t> dictionary,
    std::span<const uint8_t> postings,
    std::optional<std::span<const uint8_t>> positions,
    ByteKeyType expected_type,
    milvus::OpContext* context,
    std::pmr::memory_resource* scratch)
    : dictionary_bytes_(dictionary),
      posting_bytes_(postings),
      position_bytes_(positions.value_or(std::span<const uint8_t>{})),
      directory_(ReadByteDirectory(metadata, expected_type, context)) {
    if (!scratch)
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte dictionary scratch resource is null");
    std::visit(
        [&](const auto& directory) {
            if (directory.DictionaryBytes() != dictionary.size() ||
                directory.PostingBytes() != postings.size() ||
                directory.PositionBytes().has_value() !=
                    positions.has_value() ||
                (positions && *directory.PositionBytes() != positions->size()))
                ThrowError(
                    milvus::DataFormatBroken,
                    "Avocet byte component lengths disagree with directory");
        },
        directory_);

    if (const auto* directory =
            std::get_if<BlockTreeDirectoryView>(&directory_)) {
        std::pmr::string key(scratch);
        const auto validate_key = [&](std::string_view prefix,
                                      std::string_view suffix) {
            CopyBlockTreeKey(prefix, suffix, key, context);
            ValidateUtf8(key, milvus::DataFormatBroken, context);
        };

        tree_.emplace(
            dictionary,
            directory->RootOffset(),
            directory->TermsIndex(),
            DictionaryDomain{
                DocumentCount(), postings.size(), directory->PositionBytes()},
            context,
            scratch,
            expected_type == ByteKeyType::Utf8
                ? folly::FunctionRef<void(std::string_view, std::string_view)>(
                      validate_key)
                : folly::FunctionRef<void(std::string_view,
                                          std::string_view)>{});

        if (tree_->TermCount() != TermCount())
            ThrowError(milvus::DataFormatBroken,
                       "Avocet BlockTree term count disagrees with directory");
    } else if (const auto* directory =
                   std::get_if<FstDirectoryView>(&directory_)) {
        const auto validate_key = [&](std::string_view key) {
            ValidateUtf8(key, milvus::DataFormatBroken, context);
        };

        fst_.emplace(
            dictionary,
            directory->MetadataBytes(),
            directory->TermCount(),
            DictionaryDomain{
                DocumentCount(), postings.size(), directory->PositionBytes()},
            context,
            scratch,
            expected_type == ByteKeyType::Utf8
                ? folly::FunctionRef<void(std::string_view)>(validate_key)
                : folly::FunctionRef<void(std::string_view)>{});
    } else if (const auto* blocks =
                   std::get_if<ByteDirectoryView>(&directory_)) {
        const auto& directory = *blocks;
        uint64_t terms = 0;
        std::pmr::string key_scratch(scratch);

        for (size_t i = 0; i < directory.BlockCount(); ++i) {
            CheckCancelled(context);
            const auto region = directory.Block(i).region;
            const ByteBlockView block(
                dictionary.subspan(region.offset, region.length),
                DocumentCount(),
                postings.size(),
                directory.PositionBytes(),
                directory.AllowsCompactDescriptors(),
                directory.AllowsFixedWidthKeys(),
                directory.AllowsNarrowOffsets());

            if (expected_type == ByteKeyType::Utf8)
                block.ValidateUtf8(context, key_scratch);
            if (block.CompareFirstKey(directory.Block(i).first_key) != 0 ||
                (i + 1 < directory.BlockCount() &&
                 block.CompareLastKey(directory.Block(i + 1).first_key) >= 0))
                ThrowError(milvus::DataFormatBroken,
                           "Avocet byte block bounds disagree with directory");
            terms += block.TermCount();
        }

        if (terms != TermCount())
            ThrowError(milvus::DataFormatBroken,
                       "Avocet byte term count disagrees with directory");
    }

    CheckCancelled(context);
}

ByteKeyType
ByteDictionaryView::KeyType() const noexcept {
    return std::visit(
        [](const auto& directory) -> ByteKeyType {
            if constexpr (std::same_as<std::decay_t<decltype(directory)>,
                                       BlockTreeDirectoryView>)
                return std::get<ByteKeyType>(directory.KeyType());
            else
                return directory.KeyType();
        },
        directory_);
}

uint64_t
ByteDictionaryView::DocumentCount() const noexcept {
    return std::visit(
        [](const auto& directory) { return directory.DocumentCount(); },
        directory_);
}

bool
ByteDictionaryView::HasPositions() const noexcept {
    return std::visit(
        [](const auto& directory) {
            return directory.PositionBytes().has_value();
        },
        directory_);
}

uint64_t
ByteDictionaryView::TermCount() const noexcept {
    return std::visit(
        [](const auto& directory) { return directory.TermCount(); },
        directory_);
}

std::span<const uint8_t>
ByteDictionaryView::DictionaryData() const noexcept {
    return dictionary_bytes_;
}

std::span<const uint8_t>
ByteDictionaryView::PostingData() const noexcept {
    return posting_bytes_;
}

std::span<const uint8_t>
ByteDictionaryView::PositionData() const noexcept {
    return position_bytes_;
}

ByteBlockView
ByteDictionaryView::Block(size_t index) const {
    const auto& directory = std::get<ByteDirectoryView>(directory_);
    const auto region = directory.Block(index).region;
    return {DictionaryData().subspan(region.offset, region.length),
            directory.PositionBytes().has_value()};
}

ByteTermDescriptor
ByteDictionaryView::Resolve(const DictionaryTerm& term,
                            milvus::OpContext* context) const {
    return ResolveBlockTreeTerm(
        term.key,
        term.metadata,
        DocumentCount(),
        PostingData(),
        HasPositions() ? std::optional(PositionData()) : std::nullopt,
        context);
}

std::optional<ByteTermDescriptor>
ByteDictionaryView::Find(std::string_view key,
                         milvus::OpContext* context) const {
    CheckCancelled(context);
    if (tree_) {
        const auto term = tree_->Find(key, context);
        return term ? std::optional(Resolve({key, *term}, context))
                    : std::nullopt;
    }

    if (fst_) {
        const auto term = fst_->Find(key, context);
        return term ? std::optional(Resolve({key, *term}, context))
                    : std::nullopt;
    }

    if (const auto* inlined = std::get_if<InlineByteDirectoryView>(&directory_))
        return inlined->Find(key, context);

    const auto index = std::get<ByteDirectoryView>(directory_).FindBlock(key);
    return index ? Block(*index).Find(key) : std::nullopt;
}

ByteDictionaryView::IntersectCursor
ByteDictionaryView::Intersect(std::span<const LevenshteinAutomaton> automata,
                              milvus::OpContext* context,
                              std::pmr::memory_resource* scratch) const {
    CheckCancelled(context);
    if (!SupportsIntersection())
        ThrowError(milvus::Unsupported,
                   "Avocet automaton intersection requires a UTF-8 BlockTree");
    return {this, tree_->Intersect(automata, context, scratch), context};
}

std::optional<ByteTermDescriptor>
ByteDictionaryView::IntersectCursor::Next() {
    if (const auto term = cursor_.Next())
        return dictionary_->Resolve(*term, context_);
    return {};
}

ByteDictionaryView::RangeCursor
ByteDictionaryView::Select(const avocet::Range<std::string_view>& range,
                           milvus::OpContext* context,
                           std::pmr::memory_resource* scratch) const {
    CheckCancelled(context);
    if (!scratch)
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte range scratch resource is null");

    if (tree_)
        return {this, tree_->Select(range, context, scratch), context};
    if (fst_)
        return {this, fst_->Select(range, context, scratch), context};
    if (const auto* inlined = std::get_if<InlineByteDirectoryView>(&directory_))
        return {this, inlined->Select(range, context), context};

    const auto& directory = std::get<ByteDirectoryView>(directory_);
    if (range.lower && range.upper) {
        const auto order = range.lower->value.compare(range.upper->value);
        if (order > 0 || (order == 0 &&
                          (!range.lower->inclusive || !range.upper->inclusive)))
            return {this, range, 0, 0, context, scratch};
    }

    size_t begin = 0, end = directory.BlockCount();
    if (range.lower)
        begin = directory.FindBlock(range.lower->value).value_or(0);
    if (range.upper) {
        const auto last = directory.FindBlock(range.upper->value);
        end = last ? *last + 1 : 0;
        if (last && !range.upper->inclusive &&
            directory.Block(*last).first_key == range.upper->value)
            --end;
    }

    return {this, range, std::min(begin, end), end, context, scratch};
}

std::optional<ByteTermDescriptor>
ByteDictionaryView::RangeCursor::Next(const KeyFilter& predicate,
                                      PrefixFilter prefix_filter) {
    CheckCancelled(context_);
    if (fst_cursor_) {
        if (const auto term = fst_cursor_->Next(predicate))
            return dictionary_->Resolve(*term, context_);
        return std::nullopt;
    }

    if (inline_cursor_) {
        while (const auto term = inline_cursor_->Next())
            if (!predicate || predicate(term->key).matched)
                return term;
        return std::nullopt;
    }

    if (tree_cursor_) {
        if (const auto term = tree_cursor_->Next(prefix_filter, predicate))
            return dictionary_->Resolve(*term, context_);
        return std::nullopt;
    }

    while (true) {
        CheckCancelled(context_);
        if (current_) {
            if (auto term = current_->Next(key_scratch_, predicate, context_))
                return term;
            if (!current_->RejectedPrefix().empty())
                next_ = std::min(
                    end_,
                    std::get<ByteDirectoryView>(dictionary_->directory_)
                        .SkipRejectedPrefix(next_, current_->RejectedPrefix()));
            current_.reset();
        }

        if (next_ == end_)
            return std::nullopt;

        auto range = range_;
        if (next_ + 1 < end_)
            range.upper.reset();
        current_ = dictionary_->Block(next_++).Select(range);
        range_.lower.reset();
    }
}
}  // namespace avocet::detail
