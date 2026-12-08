// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/blocktree/block_tree_dictionary.h"
#include "base/error.h"
#include "base/context.h"
#include <algorithm>
#include <bit>

namespace avocet::detail {
namespace {
using Labels = std::array<uint64_t, 4>;

uint64_t
Mask(unsigned first, unsigned last) {
    return (UINT64_MAX << first) & (UINT64_MAX >> (63 - last));
}

void
Allow(Labels& labels, unsigned first, unsigned last) {
    for (unsigned word = first / 64; word <= last / 64; ++word)
        labels[word] |= Mask(word == first / 64 ? first % 64 : 0,
                             word == last / 64 ? last % 64 : 63);
}

bool
Any(const Labels& labels, unsigned first, unsigned last) {
    for (unsigned word = first / 64; word <= last / 64; ++word)
        if (labels[word] & Mask(word == first / 64 ? first % 64 : 0,
                                word == last / 64 ? last % 64 : 63))
            return true;
    return false;
}

// Find the next permitted byte so the block cursor can consume the whole rejected gap.
std::optional<uint8_t>
NextLabel(const Labels& labels, unsigned begin) {
    for (unsigned word = begin / 64; word < labels.size(); ++word) {
        auto bits = labels[word];
        if (word == begin / 64)
            bits &= UINT64_MAX << (begin % 64);
        if (bits)
            return static_cast<uint8_t>(word * 64 + std::countr_zero(bits));
    }
    return {};
}

size_t
NextFloor(const BlockTreeIndexMatch& floors,
          size_t begin,
          const Labels& labels,
          bool accepts_prefix) {
    for (size_t i = begin; i < floors.FloorCount(); ++i) {
        const unsigned lower = i ? *floors.Floor(i).lead : 0;
        const unsigned end =
            i + 1 < floors.FloorCount() ? *floors.Floor(i + 1).lead : 256;
        if ((!i && accepts_prefix) ||
            (lower < end && Any(labels, lower, end - 1)))
            return i;
    }
    return floors.FloorCount();
}
}  // namespace

BlockTreeDictionaryView::IntersectCursor
BlockTreeDictionaryView::Intersect(
    std::span<const LevenshteinAutomaton> automata,
    milvus::OpContext* context,
    std::pmr::memory_resource* scratch) const {
    CheckCancelled(context);
    if (!scratch)
        ThrowError(milvus::UnexpectedError,
                   "Avocet intersection scratch resource is null");
    return IntersectCursor(this, automata, context, scratch);
}

BlockTreeDictionaryView::IntersectCursor::IntersectCursor(
    const BlockTreeDictionaryView* dictionary,
    std::span<const LevenshteinAutomaton> automata,
    milvus::OpContext* context,
    std::pmr::memory_resource* scratch)
    : dictionary_(dictionary),
      automata_(automata),
      context_(context),
      stack_(scratch),
      states_(scratch),
      work_(scratch),
      key_(scratch) {
    if (automata_.empty() || !dictionary_->TermCount())
        return;
    if (automata_.size() > work_.max_size())
        ThrowError(milvus::InsufficientResource,
                   "Avocet intersection has too many automata");

    work_.resize(automata_.size());
    for (size_t i = 0; i < automata_.size(); ++i) {
        if (i % 64 == 0)
            CheckCancelled(context_);
        work_[i] = automata_[i].Start();
    }

    PushGroup(dictionary_->index_.Lookup("", context_));
}

void
BlockTreeDictionaryView::IntersectCursor::PushGroup(
    BlockTreeIndexMatch floors) {
    CheckCancelled(context_);
    Labels labels{};
    bool accepts_prefix = false;
    for (size_t i = 0; i < automata_.size(); ++i) {
        if (i % 64 == 0)
            CheckCancelled(context_);
        accepts_prefix = accepts_prefix || automata_[i].Accept(work_[i]);
        const auto ranges = automata_[i].NextRanges(work_[i]);
        for (size_t j = 0; j < ranges.count; ++j)
            Allow(labels, ranges.ranges[j].min, ranges.ranges[j].max);
    }

    // Only visit floors containing a byte accepted by at least one live automaton.
    const auto first = NextFloor(floors, 0, labels, accepts_prefix);
    if (first == floors.FloorCount())
        return;

    auto [prefix, entries] =
        dictionary_->ReadValidatedBlock(floors.Floor(first).offset, context_);
    if (automata_.size() > (states_.max_size() - states_.size()) / 2 ||
        stack_.size() == stack_.max_size())
        ThrowError(milvus::InsufficientResource,
                   "Avocet intersection frame storage overflows");

    const auto begin = states_.size();
    states_.resize(begin + 2 * automata_.size());
    std::copy(work_.begin(), work_.end(), states_.begin() + begin);
    stack_.push_back({floors, first, prefix, entries, labels, accepts_prefix});
    CheckCancelled(context_);
}

void
BlockTreeDictionaryView::IntersectCursor::Pop() {
    states_.resize(states_.size() - 2 * automata_.size());
    stack_.pop_back();
}

std::optional<DictionaryTerm>
BlockTreeDictionaryView::IntersectCursor::Next() {
    CheckCancelled(context_);
    std::string_view rejected;
    uint8_t minimum_lead = 0;
    while (!stack_.empty()) {
        CheckCancelled(context_);
        auto& frame = stack_.back();
        const auto entry = frame.entries.NextKey(rejected, minimum_lead);
        rejected = {};
        minimum_lead = 0;
        if (!entry) {
            const auto next = NextFloor(frame.floors,
                                        frame.floor + 1,
                                        frame.labels,
                                        frame.accepts_prefix);
            if (next == frame.floors.FloorCount()) {
                Pop();
                continue;
            }
            auto [prefix, entries] = dictionary_->ReadValidatedBlock(
                frame.floors.Floor(next).offset, context_);
            frame.floor = next;
            frame.prefix = prefix;
            frame.entries = entries;
            continue;
        }

        if (!entry->suffix.empty()) {
            const auto lead = static_cast<uint8_t>(entry->suffix.front());
            if (!(frame.labels[lead / 64] & (uint64_t{1} << (lead % 64)))) {
                if (const auto next = NextLabel(frame.labels, lead))
                    minimum_lead = *next;
                else
                    Pop();
                continue;
            }
        }

        if (!entry->child) {
            bool possible = false;
            for (size_t i = 0; i < automata_.size(); ++i) {
                if (i % 64 == 0)
                    CheckCancelled(context_);
                if (automata_[i].MayMatchByteLength(frame.prefix.size() +
                                                    entry->suffix.size())) {
                    possible = true;
                    break;
                }
            }
            if (!possible)
                continue;
        }

        bool live = false;
        size_t examined = 0;
        const auto begin = states_.size() - 2 * automata_.size();
        const auto lead =
            entry->suffix.empty()
                ? 256
                : static_cast<unsigned char>(entry->suffix.front());

        // Reuse ASCII/continuation transitions without splitting the whole-scalar UTF-8 fast path.
        const size_t consumed = lead < 0xc0 ? 1 : 0;
        for (size_t i = 0; i < automata_.size(); ++i) {
            auto state = states_[begin + i];
            if (consumed) {
                auto& cached = states_[begin + automata_.size() + i];
                if (frame.cached_lead != lead)
                    cached = automata_[i].Step(state, lead);
                state = cached;
            }
            const auto result = automata_[i].Advance(
                state, entry->suffix.substr(consumed), context_);
            work_[i] = result.state;
            live = live || result.state.Alive();
            examined = std::max(examined, consumed + result.consumed);
        }
        if (consumed)
            frame.cached_lead = lead;
        if (!live) {
            // Sibling suffixes share immutable bytes, so rejection needs no key copy.
            rejected = entry->suffix.substr(0, examined);
            continue;
        }

        if (entry->child) {
            const auto child = dictionary_->index_.Descend(
                frame.floors, entry->suffix, context_);
            if (child.BlockOffset() != *entry->child)
                ThrowError(milvus::UnexpectedError,
                           "Avocet bound terms index lost child group");
            PushGroup(child);
        } else {
            bool accepted = false;
            for (size_t i = 0; i < automata_.size(); ++i) {
                if (i % 64 == 0)
                    CheckCancelled(context_);
                if (automata_[i].Accept(work_[i])) {
                    accepted = true;
                    break;
                }
            }
            if (!accepted)
                continue;

            CopyBlockTreeKey(frame.prefix, entry->suffix, key_, context_);
            return DictionaryTerm{key_, frame.entries.ReadMetadata()};
        }
    }
    return {};
}
}  // namespace avocet::detail
