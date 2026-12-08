// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/matching/fuzzy_matcher.h"
#include "base/context.h"
#include "base/utf8.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <boost/locale/utf.hpp>

namespace avocet::detail {
uint8_t
CheckedFuzzyDistance(uint32_t distance, milvus::OpContext* context) {
    CheckCancelled(context);
    if (distance > 2)
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Avocet fuzzy edit distance must be at most 2");
    return static_cast<uint8_t>(distance);
}

namespace {
constexpr uint8_t kInfinity =
    3;  // Greater than the maximum supported distance.

std::string_view
CompletePrefix(std::string_view prefix) {
    if (prefix.empty() || static_cast<uint8_t>(prefix.back()) < 0x80)
        return prefix;
    size_t start = prefix.size() - 1;
    while (start && (static_cast<uint8_t>(prefix[start]) & 0xc0) == 0x80)
        --start;
    const auto lead = static_cast<uint8_t>(prefix[start]);
    const size_t width = lead < 0xe0 ? 2 : lead < 0xf0 ? 3 : 4;

    // A partial scalar can still complete in several ways; retain that whole subtree.
    return prefix.size() - start < width ? prefix.substr(0, start) : prefix;
}

// Keep invalid native input distinct from a valid nonmatch.
char32_t
ReadScalar(const char*& cursor, const char* end) {
    const auto scalar =
        boost::locale::utf::utf_traits<char>::decode(cursor, end);
    if (scalar > 0x10ffff)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet fuzzy input is not valid UTF-8");
    return scalar;
}

// Threshold sets share the same match/insert/replace/delete/swap recurrence.
template <unsigned Edits>
std::array<uint64_t, 3>
Advance(const std::array<uint64_t, 3>& previous,
        const std::array<uint64_t, 3>& older,
        uint64_t mask,
        uint64_t previous_mask,
        uint64_t domain) {
    std::array<uint64_t, 3> current{};
    current[0] = (previous[0] << 1) & mask;
    for (unsigned edits = 1; edits <= Edits; ++edits)
        current[edits] =
            (((previous[edits] << 1) & mask) | previous[edits - 1] |
             (previous[edits - 1] << 1) | (current[edits - 1] << 1) |
             ((older[edits - 1] << 2) & previous_mask & (mask << 1))) &
            domain;
    return current;
}

struct Band {
    size_t begin = 0, end = 0;
    std::array<uint8_t, 5> values{};

    uint8_t
    Get(size_t column) const {
        return column < begin || column > end ? kInfinity
                                              : values[column - begin];
    }
};
}  // namespace

FuzzyMatcher::FuzzyMatcher(std::string_view term,
                           uint32_t max_edit_distance,
                           milvus::OpContext* context,
                           std::pmr::memory_resource* memory)
    : context_(context),
      max_edits_(CheckedFuzzyDistance(max_edit_distance, context)),
      term_(DecodeUtf8Scalars(term, milvus::UnexpectedError, context, memory)),
      masks_(memory) {
    if (term_.empty() || term_.size() > 63)
        return;
    CheckCancelled(context_);

    // At most half full, so every scalar lookup reaches its match or an empty slot.
    masks_.resize(std::bit_ceil(2 * term_.size()));
    const auto shift = 32 - std::countr_zero(masks_.size());
    for (size_t i = 0; i < term_.size(); ++i) {
        size_t slot = (uint32_t{term_[i]} * 0x9e3779b1u) >> shift;
        while (masks_[slot].positions && masks_[slot].scalar != term_[i])
            slot = (slot + 1) & (masks_.size() - 1);
        masks_[slot].scalar = term_[i];
        masks_[slot].positions |= uint64_t{1} << (i + 1);
    }
    CheckCancelled(context_);
}

bool
FuzzyMatcher::Matches(std::string_view key) const {
    return Evaluate(key).matched;
}

bool
FuzzyMatcher::MayMatchPrefix(std::string_view prefix) const {
    return Evaluate(CompletePrefix(prefix)).rejected_prefix_bytes == 0;
}

bool
FuzzyMatcher::Cursor::MayMatchPrefix(std::string_view prefix) {
    return Evaluate(CompletePrefix(prefix)).rejected_prefix_bytes == 0;
}

KeyFilterResult
FuzzyMatcher::Evaluate(std::string_view key) const {
    CheckCancelled(context_);
    const auto length = term_.size();
    if (key.empty())
        return length <= max_edits_;
    if (!masks_.empty()) {
        // Select once per key so each scalar uses constant row bounds.
        switch (max_edits_) {
            case 0:
                return EvaluateBits<0>(key);
            case 1:
                return EvaluateBits<1>(key);
            default:
                return EvaluateBits<2>(key);
        }
    }

    // Long queries use a bounded edit-distance band; the third row supports adjacent transpositions.
    std::array<Band, 3> rows;
    rows[0].end = std::min<size_t>(length, max_edits_);
    for (size_t j = 0; j <= rows[0].end; ++j) rows[0].values[j] = j;
    auto cursor = key.data();
    const auto end = cursor + key.size();
    size_t i = 0;
    char32_t previous_scalar = 0;
    size_t rejected_prefix_bytes = 0;

    while (cursor != end) {
        if (i % 256 == 0)
            CheckCancelled(context_);
        ++i;
        const auto scalar = ReadScalar(cursor, end);
        if (i > length && i - length > max_edits_) {
            rejected_prefix_bytes = cursor - key.data();
            break;
        }

        auto& current = rows[i % 3];
        const auto& previous = rows[(i - 1) % 3];
        current.begin = i > max_edits_ ? i - max_edits_ : 0;
        current.end =
            i >= length ? length : i + std::min<size_t>(max_edits_, length - i);
        uint8_t minimum = kInfinity;
        for (size_t j = current.begin; j <= current.end; ++j) {
            unsigned cost = j == 0 ? std::min<size_t>(i, kInfinity)
                                   : std::min({unsigned(previous.Get(j)) + 1,
                                               unsigned(current.Get(j - 1)) + 1,
                                               unsigned(previous.Get(j - 1)) +
                                                   (scalar != term_[j - 1])});
            if (i >= 2 && j >= 2 && scalar == term_[j - 2] &&
                previous_scalar == term_[j - 1])
                cost =
                    std::min(cost, unsigned(rows[(i - 2) % 3].Get(j - 2)) + 1);
            const auto bounded =
                static_cast<uint8_t>(std::min<unsigned>(cost, kInfinity));
            current.values[j - current.begin] = bounded;
            minimum = std::min(minimum, bounded);
        }

        previous_scalar = scalar;

        // A future one-edit swap implies a <=limit cell in this row as well.
        if (minimum > max_edits_) {
            rejected_prefix_bytes = cursor - key.data();
            break;
        }
    }
    CheckCancelled(context_);
    return {rejected_prefix_bytes == 0 && rows[i % 3].Get(length) <= max_edits_,
            rejected_prefix_bytes};
}

template <unsigned Edits>
KeyFilterResult
FuzzyMatcher::EvaluateBits(std::string_view key) const {
    const auto length = term_.size();
    const auto domain =
        length == 63 ? UINT64_MAX : (uint64_t{1} << (length + 1)) - 1;
    const auto shift = 32 - std::countr_zero(masks_.size());
    std::array<uint64_t, 3> previous{}, older{};
    for (unsigned edits = 0; edits <= Edits; ++edits)
        previous[edits] = ((uint64_t{1} << (edits + 1)) - 1) & domain;
    uint64_t previous_mask = 0;
    auto cursor = key.data();
    const auto end = cursor + key.size();

    // At most length + max_edits + 1 scalars can keep any state alive.
    while (cursor != end) {
        const auto scalar = ReadScalar(cursor, end);
        size_t slot = (uint32_t{scalar} * 0x9e3779b1u) >> shift;
        while (masks_[slot].positions && masks_[slot].scalar != scalar)
            slot = (slot + 1) & (masks_.size() - 1);
        const auto mask = masks_[slot].positions;
        const auto current =
            Advance<Edits>(previous, older, mask, previous_mask, domain);
        if (!current[Edits]) {
            CheckCancelled(context_);
            return {false, static_cast<size_t>(cursor - key.data())};
        }

        older = previous;
        previous = current;
        previous_mask = mask;
    }

    CheckCancelled(context_);
    return {bool(previous[Edits] & (uint64_t{1} << length))};
}

FuzzyMatcher::Cursor::Cursor(const FuzzyMatcher& matcher)
    : matcher_(matcher),
      frames_(matcher.term_.get_allocator().resource()),
      prefix_(matcher.term_.get_allocator().resource()) {
    CheckCancelled(matcher_.context_);
    if (matcher_.max_edits_ != 2 || matcher_.masks_.empty())
        return;
    const auto length = matcher_.term_.size();

    // Root, every live prefix and the first dead scalar; UTF-8 uses <=4 bytes/scalar.
    frames_.resize(length + 4);
    CheckCancelled(matcher_.context_);
    prefix_.resize(4 * (length + 3));
    const auto domain =
        length == 63 ? UINT64_MAX : (uint64_t{1} << (length + 1)) - 1;
    for (unsigned edits = 0; edits <= 2; ++edits)
        frames_[0].states[edits] = ((uint64_t{1} << (edits + 1)) - 1) & domain;
    CheckCancelled(matcher_.context_);
}

KeyFilterResult
FuzzyMatcher::Cursor::Evaluate(std::string_view key) {
    CheckCancelled(matcher_.context_);
    if (frames_.empty() || key.empty())
        return matcher_.Evaluate(key);

    // Reuse complete scalar states from the previous key, even when the byte prefix ends mid-scalar.
    size_t common = 0;
    const auto available = std::min(key.size(), frames_[depth_].end);
    while (common < available && key[common] == prefix_[common]) ++common;
    size_t depth = 0;
    while (depth < depth_ && frames_[depth + 1].end <= common) ++depth;
    if (depth && !frames_[depth].states[2])
        return {false, frames_[depth].end};

    auto previous = frames_[depth].states;
    auto older = depth ? frames_[depth - 1].states : std::array<uint64_t, 3>{};
    auto previous_mask = frames_[depth].mask;
    const auto length = matcher_.term_.size();
    const auto domain =
        length == 63 ? UINT64_MAX : (uint64_t{1} << (length + 1)) - 1;
    const auto shift = 32 - std::countr_zero(matcher_.masks_.size());
    auto cursor = key.data() + frames_[depth].end;
    const auto end = key.data() + key.size();

    while (cursor != end) {
        char32_t scalar = static_cast<unsigned char>(*cursor);
        if (scalar < 0x80)
            ++cursor;
        else
            scalar = ReadScalar(cursor, end);
        size_t slot = (uint32_t{scalar} * 0x9e3779b1u) >> shift;
        while (matcher_.masks_[slot].positions &&
               matcher_.masks_[slot].scalar != scalar)
            slot = (slot + 1) & (matcher_.masks_.size() - 1);

        const auto mask = matcher_.masks_[slot].positions;
        const auto current =
            Advance<2>(previous, older, mask, previous_mask, domain);
        const auto bytes = static_cast<size_t>(cursor - key.data());
        frames_[++depth] = {current, mask, bytes};
        if (!current[2]) {
            depth_ = depth;
            std::memcpy(prefix_.data(), key.data(), bytes);
            CheckCancelled(matcher_.context_);
            return {false, bytes};
        }

        older = previous;
        previous = current;
        previous_mask = mask;
    }

    depth_ = depth;
    std::memcpy(prefix_.data(), key.data(), key.size());
    CheckCancelled(matcher_.context_);
    return {bool(previous[2] & (uint64_t{1} << length))};
}
}  // namespace avocet::detail
