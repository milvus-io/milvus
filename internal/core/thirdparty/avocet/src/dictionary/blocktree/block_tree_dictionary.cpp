// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/blocktree/block_tree_dictionary.h"
#include "base/error.h"
#include "base/byte_prefix.h"
#include "base/context.h"
#include "base/byte_codec.h"
#include <algorithm>
#include <array>

namespace avocet::detail {
namespace {

constexpr size_t kMinimumEntries = 25;

struct Pending {
    std::string_view key;
    std::variant<size_t, BlockTreeChild> value;
};

struct IndexGroup {
    std::string_view prefix;
    size_t first, count;
};

struct PrefixRun {
    size_t end_length, pending_start;
};

// Compare a full key without allocating it, including when pruning a child.
int
CompareKey(std::string_view prefix,
           std::string_view suffix,
           std::string_view bound,
           milvus::OpContext* context) {
    for (auto part : {prefix, suffix}) {
        while (!part.empty()) {
            CheckCancelled(context);
            if (bound.empty())
                return 1;
            const auto length =
                std::min({part.size(), bound.size(), size_t{1} << 16});
            const auto order =
                part.substr(0, length).compare(bound.substr(0, length));
            if (order)
                return order;
            part.remove_prefix(length);
            bound.remove_prefix(length);
        }
    }
    return bound.empty() ? 0 : -1;
}

bool
AboveUpper(std::string_view prefix,
           std::string_view suffix,
           const avocet::Range<std::string_view>& range,
           milvus::OpContext* context) {
    if (!range.upper)
        return false;
    const auto order = CompareKey(prefix, suffix, range.upper->value, context);
    return order > 0 || (order == 0 && !range.upper->inclusive);
}

int
Lead(std::string_view suffix) {
    return suffix.empty() ? -1 : static_cast<unsigned char>(suffix.front());
}

struct LoadedBlock {
    BlockTreeBlockView view;
    uint64_t end;
};

std::span<const uint8_t>
BlockBytes(std::span<const uint8_t> bytes,
           uint64_t offset,
           milvus::OpContext* context) {
    CheckCancelled(context);
    if (offset > bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree block offset is outside dictionary");

    const auto rest = bytes.subspan(static_cast<size_t>(offset));
    const auto size = BlockTreeBlockEncodedSize(rest);
    if (size > rest.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree block exceeds dictionary");
    return rest.first(static_cast<size_t>(size));
}

LoadedBlock
ReadBlock(std::span<const uint8_t> bytes,
          uint64_t offset,
          DictionaryDomain domain,
          milvus::OpContext* context) {
    const auto block = BlockBytes(bytes, offset, context);
    return {BlockTreeBlockView(block, offset, domain, context),
            offset + block.size()};
}

struct Group {
    uint64_t begin, end, terms;
    std::string_view prefix;
};
}  // namespace

BlockTreeData
BuildBlockTree(std::span<const DictionaryTerm> terms,
               DictionaryDomain domain,
               milvus::OpContext* context,
               std::pmr::memory_resource* scratch,
               size_t max_block_bytes) {
    CheckCancelled(context);
    if (!scratch)
        ThrowError(milvus::UnexpectedError,
                   "Avocet BlockTree scratch resource is null");
    if (max_block_bytes < kBlockTreeBlockHeaderBytes)
        ThrowError(milvus::UnexpectedError,
                   "Avocet BlockTree block byte cap is too small");

    std::pmr::vector<Pending> pending(scratch);
    std::pmr::vector<PrefixRun> prefixes(scratch);
    pending.reserve(std::min(terms.size(), kBlockTreeMaxEntries * 2));
    prefixes.reserve(std::min(terms.size(), size_t{32}));
    std::pmr::vector<IndexGroup> groups(scratch);
    std::pmr::vector<BlockTreeIndexFloor> floors(scratch);
    groups.reserve(std::min(terms.size(), size_t{127}) + 1);
    floors.reserve(std::min(terms.size(), size_t{127}) + 1);
    BlockTreeData result{{}, 0, {}};

    const auto fill_entries =
        [&](std::string_view prefix,
            size_t first,
            size_t last,
            std::array<BlockTreeEntry, kBlockTreeMaxEntries>& entries) {
            for (size_t i = first; i < last; ++i) {
                const auto& item = pending[i];
                entries[i - first].suffix = item.key.substr(prefix.size());
                if (const auto* term = std::get_if<size_t>(&item.value))
                    entries[i - first].value = terms[*term].metadata;
                else
                    entries[i - first].value =
                        std::get<BlockTreeChild>(item.value);
            }
        };

    // Estimate a candidate before allocating its encoded block; reserve pointer growth for future parents.
    const auto fits = [&](std::string_view prefix,
                          size_t first,
                          size_t last,
                          bool future_parent) {
        if (last - first > kBlockTreeMaxEntries ||
            prefix.size() > max_block_bytes - kBlockTreeBlockHeaderBytes)
            return false;

        std::array<BlockTreeEntry, kBlockTreeMaxEntries> entries;
        fill_entries(prefix, first, last, entries);

        uint64_t suffix_bytes = 0, child_slack = 0;
        for (size_t i = 0; i < last - first; ++i) {
            const auto& entry = entries[i];
            const auto* child = std::get_if<BlockTreeChild>(&entry.value);
            suffix_bytes +=
                byte_codec::VarintSize(uint64_t{entry.suffix.size()} * 2 +
                                       bool(child)) +
                entry.suffix.size();
            if (child) {
                const auto delta_bytes =
                    byte_codec::VarintSize(result.bytes.size() - child->offset);
                suffix_bytes += delta_bytes;
                if (future_parent)
                    child_slack += 10 - delta_bytes;
            }
        }

        if (suffix_bytes > UINT32_MAX || kBlockTreeBlockHeaderBytes +
                                                 uint64_t{prefix.size()} +
                                                 suffix_bytes >
                                             max_block_bytes)
            return false;

        // Valid metadata uses at most 5 stats + 10 pointer + 5 singleton bytes,
        // plus 10 position bytes. Final encoding still validates every entry.
        const uint64_t metadata_bound =
            (last - first) * (domain.position_bytes ? 30 : 20);
        if (kBlockTreeBlockHeaderBytes + uint64_t{prefix.size()} +
                suffix_bytes + child_slack + metadata_bound <=
            max_block_bytes)
            return true;

        return MeasureBlockTreeBlock(prefix,
                                     std::span(entries).first(last - first),
                                     result.bytes.size(),
                                     domain,
                                     context) +
                   child_slack <=
               max_block_bytes;
    };

    auto write_group = [&](std::string_view prefix, size_t start) {
        const auto end = pending.size();
        const uint64_t first_offset = result.bytes.size();
        const size_t first_floor = floors.size();
        auto write_block = [&](size_t first, size_t last) {
            if (last - first > kBlockTreeMaxEntries)
                ThrowError(milvus::UnexpectedError,
                           "Avocet BlockTree grouping exceeded block capacity");

            std::array<BlockTreeEntry, kBlockTreeMaxEntries> entries;
            fill_entries(prefix, first, last, entries);
            const std::optional<uint8_t> lead =
                first == start ? std::nullopt
                               : std::optional(static_cast<uint8_t>(
                                     entries[0].suffix.front()));
            floors.push_back({lead, result.bytes.size()});

            const auto block =
                EncodeBlockTreeBlock(prefix,
                                     std::span(entries).first(last - first),
                                     result.bytes.size(),
                                     domain,
                                     last == end,
                                     context);
            if (block.size() > result.bytes.max_size() - result.bytes.size())
                ThrowError(
                    milvus::InsufficientResource,
                    "Avocet BlockTree dictionary exceeds buffer capacity");

            // shortcut: retain the complete component; stream output when bounded builds are integrated.
            for (size_t offset = 0; offset < block.size();) {
                CheckCancelled(context);
                const auto length =
                    std::min(block.size() - offset, size_t{1} << 20);
                result.bytes.insert(result.bytes.end(),
                                    block.begin() + offset,
                                    block.begin() + offset + length);
                offset += length;
            }
        };

        // Keep equal leading bytes together so each floor can be selected by its first byte.
        size_t floor_start = start;
        for (size_t first = start; first < end;) {
            CheckCancelled(context);
            const int lead = Lead(pending[first].key.substr(prefix.size()));
            size_t last = first + 1;
            while (last < end &&
                   Lead(pending[last].key.substr(prefix.size())) == lead)
                ++last;

            const bool fits_block = fits(prefix, floor_start, last, false);
            const bool count_split = first - floor_start >= kMinimumEntries &&
                                     end - floor_start > kBlockTreeMaxEntries;
            if (first > floor_start && (count_split || !fits_block)) {
                write_block(floor_start, first);
                floor_start = first;
                if (!fits(prefix, first, last, false))
                    ThrowError(
                        milvus::Unsupported,
                        "Avocet BlockTree entry group exceeds block byte cap");
            } else if (!fits_block) {
                ThrowError(
                    milvus::Unsupported,
                    "Avocet BlockTree entry group exceeds block byte cap");
            }
            first = last;
        }

        write_block(floor_start, end);
        groups.push_back({prefix, first_floor, floors.size() - first_floor});

        pending.resize(start);
        pending.push_back({prefix, BlockTreeChild{first_offset}});
        return first_offset;
    };

    std::string_view previous;

    // Sorted input cannot revisit closed prefixes; replace completed subtrees with child references.
    auto close_prefixes = [&](size_t shared) {
        while (!prefixes.empty() && prefixes.back().end_length > shared) {
            CheckCancelled(context);
            const auto run = prefixes.back();
            const size_t lower = prefixes.size() > 1
                                     ? prefixes[prefixes.size() - 2].end_length
                                     : 0;

            // shortcut: use natural prefixes; add synthetic prefix cuts if tighter caps must be admitted.
            if (pending.size() - run.pending_start >= kMinimumEntries ||
                !fits(previous.substr(0, std::max(lower, shared)),
                      run.pending_start,
                      pending.size(),
                      true))
                write_group(previous.substr(0, run.end_length),
                            run.pending_start);
            if (lower < shared) {
                prefixes.back().end_length = shared;
                break;
            }
            prefixes.pop_back();
        }
    };

    for (size_t i = 0; i < terms.size(); ++i) {
        CheckCancelled(context);
        const auto key = terms[i].key;
        if (key.size() > UINT32_MAX)
            ThrowError(milvus::UnexpectedError,
                       "Avocet BlockTree key exceeds uint32 extent");
        if (key.size() > max_block_bytes - kBlockTreeBlockHeaderBytes)
            ThrowError(milvus::Unsupported,
                       "Avocet BlockTree key exceeds block byte cap");

        const size_t shared = CommonPrefix(previous, key, context);
        if (i && (shared == key.size() ||
                  (shared < previous.size() &&
                   static_cast<unsigned char>(previous[shared]) >=
                       static_cast<unsigned char>(key[shared]))))
            ThrowError(milvus::UnexpectedError,
                       "Avocet BlockTree input keys are not strictly ordered");

        close_prefixes(shared);
        if (key.size() > shared) {
            if (!prefixes.empty() &&
                prefixes.back().pending_start == pending.size())
                prefixes.back().end_length = key.size();
            else
                prefixes.push_back({key.size(), pending.size()});
        }
        pending.push_back({key, i});
        previous = key;
    }

    close_prefixes(0);
    result.root_offset = write_group({}, 0);
    std::sort(groups.begin(), groups.end(), [&](const auto& a, const auto& b) {
        CheckCancelled(context);
        return a.prefix.compare(b.prefix) < 0;
    });

    std::pmr::vector<BlockTreeIndexEntry> entries(scratch);
    entries.reserve(groups.size());
    for (const auto& group : groups) {
        CheckCancelled(context);
        entries.push_back(
            {group.prefix,
             std::span(floors).subspan(group.first, group.count)});
    }

    result.terms_index =
        BuildBlockTreeTermIndex(entries, result.bytes.size(), context, scratch);
    CheckCancelled(context);
    return result;
}

BlockTreeDictionaryView::BlockTreeDictionaryView(
    std::span<const uint8_t> bytes,
    uint64_t root,
    std::span<const uint8_t> terms_index,
    DictionaryDomain domain,
    milvus::OpContext* context,
    std::pmr::memory_resource* scratch,
    folly::FunctionRef<void(std::string_view, std::string_view)> validate_key)
    : bytes_(bytes),
      index_(terms_index, bytes.size(), context),
      domain_(domain),
      term_count_(0) {
    CheckCancelled(context);
    if (!scratch)
        ThrowError(milvus::UnexpectedError,
                   "Avocet BlockTree scratch resource is null");
    if (root >= bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree root offset is outside dictionary");
    if (index_.Lookup("", context).BlockOffset() != root)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree root differs from terms index");

    // Track completed subtrees until their parent consumes them, without retaining a tree of heap nodes.
    std::pmr::vector<Group> frontier(scratch);
    uint64_t group_count = 0;
    uint64_t offset = 0;
    while (offset < bytes.size()) {
        auto block = ReadBlock(bytes, offset, domain, context);
        Group group{offset, offset, 0, block.view.Prefix()};
        size_t first_child = frontier.size();
        size_t next_child = first_child;
        const auto match = index_.Lookup(group.prefix, context);
        if (match.PrefixLength() != group.prefix.size() ||
            match.Floor(0).offset != group.begin)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet BlockTree terms index does not identify group");

        size_t floor_ordinal = 0;
        std::string_view previous;
        bool has_previous = false, previous_child = false;
        for (;;) {
            if (block.view.Prefix() != group.prefix)
                ThrowError(milvus::DataFormatBroken,
                           "Avocet BlockTree floor prefixes differ");
            if (!block.view.EntryCount() &&
                (group.begin != 0 || block.end != bytes.size() ||
                 !group.prefix.empty() || !block.view.LastInFloor()))
                ThrowError(milvus::DataFormatBroken,
                           "Avocet BlockTree empty block is not a sole root");
            if (floor_ordinal >= match.FloorCount())
                ThrowError(milvus::DataFormatBroken,
                           "Avocet BlockTree terms index omits floor blocks");

            // Verify both physical floor ordering and the index route to this floor.
            const auto floor = match.Floor(floor_ordinal);
            std::optional<uint8_t> lead;
            bool first = true;
            auto cursor = block.view.Iterate(context);
            while (auto entry = cursor.Next()) {
                if (has_previous &&
                    (previous.compare(entry->suffix) >= 0 ||
                     (previous_child && entry->suffix.starts_with(previous)) ||
                     (first && Lead(previous) >= Lead(entry->suffix))))
                    ThrowError(milvus::DataFormatBroken,
                               "Avocet BlockTree floor suffix ranges overlap");
                if (first && floor_ordinal) {
                    if (entry->suffix.empty())
                        ThrowError(
                            milvus::DataFormatBroken,
                            "Avocet BlockTree floor suffix ranges overlap");
                    lead = static_cast<uint8_t>(entry->suffix.front());
                }
                previous = entry->suffix;
                previous_child =
                    std::holds_alternative<BlockTreeChild>(entry->value);
                has_previous = true;
                first = false;

                if (const auto* child =
                        std::get_if<BlockTreeChild>(&entry->value)) {
                    if (first_child == frontier.size()) {
                        // Physical root offsets stay ordered when a completed subtree replaces its children.
                        const auto found = std::lower_bound(
                            frontier.begin(),
                            frontier.end(),
                            child->offset,
                            [](const Group& candidate, uint64_t value) {
                                return candidate.begin < value;
                            });
                        if (found == frontier.end() ||
                            found->begin != child->offset)
                            ThrowError(
                                milvus::DataFormatBroken,
                                "Avocet BlockTree child has no preceding "
                                "subtree");
                        first_child = next_child =
                            static_cast<size_t>(found - frontier.begin());
                    }
                    if (next_child == frontier.size())
                        ThrowError(
                            milvus::DataFormatBroken,
                            "Avocet BlockTree child has no preceding subtree");
                    const auto& target = frontier[next_child++];
                    if (child->offset != target.begin ||
                        target.end > group.begin ||
                        !target.prefix.starts_with(group.prefix) ||
                        target.prefix.substr(group.prefix.size()) !=
                            entry->suffix)
                        ThrowError(
                            milvus::DataFormatBroken,
                            "Avocet BlockTree child target, extent or prefix "
                            "is invalid");

                    // Consumed subtrees are disjoint physical entries, so total terms cannot exceed byte size.
                    group.terms += target.terms;
                } else {
                    if (validate_key)
                        validate_key(group.prefix, entry->suffix);
                    ++group.terms;
                }
            }

            if (floor.offset != group.end || floor.lead != lead)
                ThrowError(milvus::DataFormatBroken,
                           "Avocet BlockTree terms-index floor differs from "
                           "dictionary");
            ++floor_ordinal;
            group.end = block.end;
            if (block.view.LastInFloor())
                break;
            block = ReadBlock(bytes, group.end, domain, context);
        }

        if (floor_ordinal != match.FloorCount())
            ThrowError(milvus::DataFormatBroken,
                       "Avocet BlockTree terms index has extra floor blocks");
        if (next_child != frontier.size())
            ThrowError(
                milvus::DataFormatBroken,
                "Avocet BlockTree child target, extent or prefix is invalid");

        ++group_count;
        frontier.resize(first_child);
        frontier.push_back(group);
        offset = group.end;
    }

    if (frontier.size() != 1 || frontier[0].begin != root ||
        !frontier[0].prefix.empty())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree dictionary has no unique covering root");
    if (group_count != index_.ValueCount())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree terms index has extra groups");

    term_count_ = frontier[0].terms;
    CheckCancelled(context);
}

std::pair<std::string_view, BlockTreeBlockView::Cursor>
BlockTreeDictionaryView::ReadValidatedBlock(uint64_t offset,
                                            milvus::OpContext* context) const {
    return BlockTreeBlockView::IterateValidated(
        BlockBytes(bytes_, offset, context),
        offset,
        domain_.position_bytes.has_value(),
        context);
}

std::optional<DictionaryTermMetadata>
BlockTreeDictionaryView::Find(std::string_view key,
                              milvus::OpContext* context) const {
    CheckCancelled(context);
    const auto match = index_.Lookup(key, context);
    auto [prefix, cursor] = ReadValidatedBlock(match.BlockOffset(), context);
    if (!key.starts_with(prefix))
        return std::nullopt;

    const auto entry = cursor.FindEntry(key.substr(prefix.size()));
    if (!entry)
        return std::nullopt;
    if (const auto* term = std::get_if<DictionaryTermMetadata>(&entry->value))
        return *term;
    ThrowError(milvus::UnexpectedError,
               "Avocet bound terms index selected an ancestor block");
}

BlockTreeDictionaryView::RangeCursor
BlockTreeDictionaryView::Select(const avocet::Range<std::string_view>& range,
                                milvus::OpContext* context,
                                std::pmr::memory_resource* scratch) const {
    CheckCancelled(context);
    if (!scratch)
        ThrowError(milvus::UnexpectedError,
                   "Avocet BlockTree scratch resource is null");
    return RangeCursor(this, range, context, scratch);
}

BlockTreeDictionaryView::RangeCursor::RangeCursor(
    const BlockTreeDictionaryView* dictionary,
    avocet::Range<std::string_view> range,
    milvus::OpContext* context,
    std::pmr::memory_resource* scratch)
    : dictionary_(dictionary),
      range_(range),
      context_(context),
      stack_(scratch),
      key_(scratch) {
    if (!dictionary_->TermCount())
        return;

    std::string_view common;
    if (range_.lower && range_.upper) {
        const auto order =
            CompareKey(range_.lower->value, {}, range_.upper->value, context_);
        if (order > 0 || (order == 0 && (!range_.lower->inclusive ||
                                         !range_.upper->inclusive)))
            return;
        common = range_.lower->value.substr(
            0,
            CommonPrefix(range_.lower->value, range_.upper->value, context_));
    }

    const auto match = dictionary_->index_.Lookup(common, context_);
    PushGroup(match, common.substr(0, match.PrefixLength()));
    CheckCancelled(context_);
}

void
BlockTreeDictionaryView::RangeCursor::PushGroup(BlockTreeIndexMatch floors,
                                                std::string_view prefix) {
    size_t first = 0;
    if (range_.lower && range_.lower->value.size() > prefix.size() &&
        CompareKey(prefix,
                   {},
                   range_.lower->value.substr(0, prefix.size()),
                   context_) == 0) {
        const auto lead =
            static_cast<uint8_t>(range_.lower->value[prefix.size()]);
        size_t begin = 1, end = floors.FloorCount();
        while (begin < end) {
            const auto middle = begin + (end - begin) / 2;
            if (*floors.Floor(middle).lead <= lead)
                begin = middle + 1;
            else
                end = middle;
        }
        first = begin - 1;
    }

    // The lower bound chooses the first eligible floor; later floors remain on the traversal stack.
    auto [block_prefix, entries] =
        dictionary_->ReadValidatedBlock(floors.Floor(first).offset, context_);
    stack_.push_back({floors, first, block_prefix, entries});
}

void
CopyBlockTreeKey(std::string_view prefix,
                 std::string_view suffix,
                 std::pmr::string& key,
                 milvus::OpContext* context) {
    if (prefix.size() > key.max_size() ||
        suffix.size() > key.max_size() - prefix.size())
        ThrowError(milvus::InsufficientResource,
                   "Avocet BlockTree key exceeds buffer capacity");

    key.clear();
    key.reserve(prefix.size() + suffix.size());
    for (auto part : {prefix, suffix}) {
        while (!part.empty()) {
            CheckCancelled(context);
            const auto length = std::min(part.size(), size_t{1} << 16);
            key.append(part.data(), length);
            part.remove_prefix(length);
        }
    }
}

std::optional<DictionaryTerm>
BlockTreeDictionaryView::RangeCursor::Next(PrefixFilter prefix_filter,
                                           const KeyFilter& predicate) {
    CheckCancelled(context_);

    // Borrow key_ only until the next copy; rejection applies to this predicate invocation.
    std::string_view rejected_prefix;
    while (!stack_.empty()) {
        auto& frame = stack_.back();

        // All active frames are ancestors of the rejected key until the rejection is cleared.
        if (!rejected_prefix.empty() &&
            frame.prefix.size() >= rejected_prefix.size()) {
            CheckCancelled(context_);
            stack_.pop_back();
            continue;
        }

        const auto entry = frame.entries.NextKey(
            rejected_prefix.empty()
                ? std::string_view{}
                : rejected_prefix.substr(frame.prefix.size()));
        if (!entry) {
            if (++frame.floor == frame.floors.FloorCount()) {
                stack_.pop_back();
                continue;
            }

            const auto floor = frame.floors.Floor(frame.floor);
            const char lead = static_cast<char>(*floor.lead);
            if (AboveUpper(frame.prefix,
                           std::string_view(&lead, 1),
                           range_,
                           context_)) {
                stack_.clear();
                return std::nullopt;
            }

            auto [prefix, entries] =
                dictionary_->ReadValidatedBlock(floor.offset, context_);
            frame.prefix = prefix;
            frame.entries = entries;
            continue;
        }

        if (AboveUpper(frame.prefix, entry->suffix, range_, context_)) {
            stack_.clear();
            return std::nullopt;
        }

        const auto child = entry->child;
        if (range_.lower) {
            const auto lower = range_.lower->value;
            const auto order =
                CompareKey(frame.prefix, entry->suffix, lower, context_);
            if (child) {
                if (order < 0 &&
                    (frame.prefix.size() > lower.size() ||
                     entry->suffix.size() >
                         lower.size() - frame.prefix.size() ||
                     CompareKey(
                         frame.prefix,
                         entry->suffix,
                         lower.substr(
                             0, frame.prefix.size() + entry->suffix.size()),
                         context_) != 0))
                    continue;
            } else if (order < 0 || (order == 0 && !range_.lower->inclusive))
                continue;
        }

        // NextKey returned a key outside the rejected interval; sorted traversal cannot revisit it.
        rejected_prefix = {};
        CopyBlockTreeKey(frame.prefix, entry->suffix, key_, context_);
        if (child) {
            if (prefix_filter && !prefix_filter(key_))
                continue;
            const auto match = dictionary_->index_.Lookup(key_, context_);
            if (match.PrefixLength() != key_.size() ||
                match.Floor(0).offset != *child)
                ThrowError(milvus::UnexpectedError,
                           "Avocet bound terms index lost child group");
            PushGroup(match, key_);
        } else {
            if (predicate) {
                const auto result = predicate(key_);
                if (!result.matched) {
                    rejected_prefix = std::string_view(key_).substr(
                        0, result.rejected_prefix_bytes);
                    continue;
                }
            }
            CheckCancelled(context_);
            return DictionaryTerm{key_, frame.entries.ReadMetadata()};
        }
    }

    return std::nullopt;
}
}  // namespace avocet::detail
