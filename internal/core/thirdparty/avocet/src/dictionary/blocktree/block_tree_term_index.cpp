// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/blocktree/block_tree_term_index.h"
#include "base/error.h"
#include "base/byte_prefix.h"
#include "base/byte_codec.h"
#include <array>
#include <bit>

namespace avocet::detail {
namespace {
using byte_codec::Append;

using byte_codec::Read;
constexpr std::array<uint8_t, 8> kHeader{'A', 'V', 'O', 'T', 'I', 'P', 2, 0};
constexpr size_t kNone = SIZE_MAX;

uint8_t
Width(uint64_t value) {
    return (std::bit_width(value | 1) + 7) / 8;
}

uint64_t
FloorBytes(size_t count, size_t width = 8) {
    return count ? width + (width + 1) * (count - 1) : 0;
}

struct Node {
    uint64_t size, own_size;
    std::string_view label;
    std::span<const uint8_t> floors, edges, labels;
    size_t children = 0;
    uint8_t width = 8, floor_width = 8, strategy = 1, min_label = 0;
    bool legacy = true;

    uint64_t
    ChildOffset(size_t ordinal) const {
        return Read(edges, legacy ? ordinal * 9 + 1 : ordinal * width, width);
    }

    uint8_t
    ChildLabel(size_t ordinal) const {
        if (legacy)
            return edges[ordinal * 9];
        if (!ordinal)
            return min_label;
        if (strategy == 1)
            return labels[ordinal - 1];
        if (strategy == 0) {
            size_t label = min_label + ordinal;
            for (size_t i = 1; i < labels.size() && labels[i] <= label; ++i)
                ++label;
            return label;
        }

        for (size_t i = 0; i < labels.size(); ++i) {
            unsigned bits = labels[i];
            const auto count = std::popcount(bits);
            if (ordinal >= count) {
                ordinal -= count;
                continue;
            }
            while (ordinal--) bits &= bits - 1;
            return min_label + i * 8 + std::countr_zero(bits);
        }
        ThrowError(milvus::DataFormatBroken,
                   "Avocet terms-index child ordinal is invalid");
    }

    std::optional<size_t>
    FindChild(uint8_t target) const {
        if (!children)
            return {};
        if (legacy) {
            size_t begin = 0, end = children;
            while (begin < end) {
                const auto middle = begin + (end - begin) / 2;
                if (edges[middle * 9] < target)
                    begin = middle + 1;
                else
                    end = middle;
            }
            if (begin < children && edges[begin * 9] == target)
                return begin;
            return {};
        }

        if (target < min_label)
            return {};
        if (target == min_label)
            return 0;
        if (children == 1)
            return {};

        if (strategy == 2) {
            const size_t bit = target - min_label, byte = bit / 8;
            if (byte >= labels.size() || !(labels[byte] & (1u << (bit % 8))))
                return {};
            size_t rank = 0;
            for (size_t i = 0; i < byte; i += 8)
                rank += std::popcount(
                    Read(labels, i, std::min(size_t{8}, byte - i)));
            return rank + std::popcount(unsigned(labels[byte]) &
                                        ((1u << (bit % 8)) - 1));
        }

        auto values = labels;
        if (strategy == 0) {
            if (target > values.front())
                return {};
            values = values.subspan(1);
        }
        const auto it = std::lower_bound(values.begin(), values.end(), target);
        const bool present = it != values.end() && *it == target;
        const size_t rank = it - values.begin();
        if (strategy == 1)
            return present ? std::optional<size_t>(rank + 1) : std::nullopt;
        return present ? std::nullopt
                       : std::optional<size_t>(target - min_label - rank);
    }
};

Node
ReadNode(std::span<const uint8_t> bytes, uint64_t offset) {
    if (offset > bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet terms-index node offset is invalid");

    const auto rest = bytes.subspan(static_cast<size_t>(offset));
    if (bytes[6] == 1) {
        if (rest.size() < 16)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet terms-index node header is truncated");
        const auto size = Read(rest, 0, 8), label = Read(rest, 8, 4);
        const auto children = Read(rest, 12, 2), floors = Read(rest, 14, 2);
        if (children > 256 || floors > 257 || (!floors && children < 2))
            ThrowError(milvus::DataFormatBroken,
                       "Avocet terms-index node arity is invalid");
        const auto floor_bytes = FloorBytes(floors);
        const uint64_t own = 16 + label + floor_bytes + 9 * children;
        if (size < own || size > rest.size())
            ThrowError(milvus::DataFormatBroken,
                       "Avocet terms-index subtree extent is invalid");
        return {size,
                own,
                {reinterpret_cast<const char*>(rest.data() + 16),
                 static_cast<size_t>(label)},
                rest.subspan(16 + label, floor_bytes),
                rest.subspan(16 + label + floor_bytes, 9 * children),
                {},
                children};
    }

    auto cursor = rest;
    const auto take = [&](size_t count) {
        if (count > cursor.size())
            ThrowError(milvus::DataFormatBroken,
                       "Avocet terms-index node is truncated");
        const auto part = cursor.first(count);
        cursor = cursor.subspan(count);
        return part;
    };

    const uint8_t header = take(1).front();
    Node node{};
    node.legacy = false;
    node.width = (header & 7) + 1;
    node.floor_width = ((header >> 3) & 7) + 1;
    node.strategy = header >> 6;
    node.size = Read(take(node.width), 0, node.width);
    const auto label = byte_codec::ReadVarint(cursor);
    node.children = byte_codec::ReadVarint(cursor);
    const auto floors = byte_codec::ReadVarint(cursor);
    if (label > UINT32_MAX || node.children > 256 || floors > 257 ||
        (!floors && node.children < 2) || node.strategy > 2)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet terms-index compact node fields are invalid");

    const auto key = take(label);
    node.label = {reinterpret_cast<const char*>(key.data()), key.size()};
    node.floors = take(FloorBytes(floors, node.floor_width));
    if (node.children)
        node.min_label = take(1).front();
    if (node.children > 1) {
        const size_t length = take(1).front();
        if (!length || length > 32)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet terms-index routing size is invalid");
        node.labels = take(length);
    } else if (node.strategy != 0) {
        ThrowError(milvus::DataFormatBroken,
                   "Avocet terms-index leaf/single routing is invalid");
    }

    node.edges = take(node.children * node.width);
    node.own_size = rest.size() - cursor.size();
    if (node.size < node.own_size || node.size > rest.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet terms-index subtree extent is invalid");
    return node;
}

void
ValidateRouting(const Node& node) {
    if (node.legacy || node.children < 2)
        return;

    const size_t length = node.labels.size();
    size_t count = 0;
    if (node.strategy == 2) {
        for (auto bits : node.labels) count += std::popcount(bits);
        if (!(node.labels.front() & 1) || !node.labels.back() ||
            node.min_label + 8 * (length - 1) +
                    std::bit_width(node.labels.back()) >
                256)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet terms-index routing bits are invalid");
    } else {
        int previous = node.min_label;
        const int maximum = node.strategy == 0 ? node.labels.front() : 256;
        if (maximum <= previous)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet terms-index routing range is invalid");
        for (size_t i = node.strategy == 0 ? 1 : 0; i < length; ++i) {
            if (node.labels[i] <= previous || node.labels[i] >= maximum)
                ThrowError(milvus::DataFormatBroken,
                           "Avocet terms-index routing labels are not ordered");
            previous = node.labels[i];
        }
        count = node.strategy == 0 ? maximum - node.min_label + 2 - length
                                   : length + 1;
    }

    if (count != node.children)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet terms-index routing count differs");
}

void
ValidateFloors(std::span<const uint8_t> floors,
               uint8_t width,
               uint64_t dictionary_bytes,
               milvus::OpContext* context) {
    if (floors.empty())
        return;

    uint64_t previous = Read(floors, 0, width);
    if (previous >= dictionary_bytes)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet terms-index first floor is outside dictionary");

    int lead = -1;
    for (size_t i = width; i < floors.size(); i += width + 1) {
        CheckCancelled(context);
        const auto offset = Read(floors, i + 1, width);
        if (floors[i] <= lead || offset <= previous ||
            offset >= dictionary_bytes)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet terms-index floors are not ordered or in range");
        lead = floors[i];
        previous = offset;
    }
}

struct BuildNode {
    std::string_view prefix;
    size_t value = kNone, first = kNone, last = kNone;
    uint64_t size = 0;
};

struct Edge {
    size_t child, next = kNone;
};

struct Frame {
    size_t node, next;
};
}  // namespace

std::vector<uint8_t>
BuildBlockTreeTermIndex(std::span<const BlockTreeIndexEntry> entries,
                        uint64_t dictionary_bytes,
                        milvus::OpContext* context,
                        std::pmr::memory_resource* scratch) {
    CheckCancelled(context);
    if (!scratch || entries.empty() || !entries.front().prefix.empty())
        ThrowError(milvus::UnexpectedError,
                   "Avocet terms-index requires a root and scratch resource");
    for (size_t i = 0; i < entries.size(); ++i) {
        CheckCancelled(context);
        const auto& entry = entries[i];
        if (entry.prefix.size() > UINT32_MAX ||
            (i && entries[i - 1].prefix.compare(entry.prefix) >= 0) ||
            entry.floors.empty() || entry.floors.size() > 257 ||
            entry.floors[0].lead)
            ThrowError(milvus::UnexpectedError,
                       "Avocet terms-index prefix or floor count is invalid");
        for (size_t j = 0; j < entry.floors.size(); ++j) {
            const auto& floor = entry.floors[j];
            if (floor.offset >= dictionary_bytes ||
                (j &&
                 (!floor.lead || floor.offset <= entry.floors[j - 1].offset ||
                  (j > 1 && *floor.lead <= *entry.floors[j - 1].lead))))
                ThrowError(milvus::UnexpectedError,
                           "Avocet terms-index floor boundary is invalid");
        }
    }

    std::pmr::vector<BuildNode> nodes(scratch);
    std::pmr::vector<Edge> edges(scratch);
    std::pmr::vector<size_t> path(scratch);

    // Branch nodes add at most one node per value; avoid reserving that full bound for large inputs.
    nodes.reserve(std::min(entries.size(), size_t{128}));
    edges.reserve(std::min(entries.size(), size_t{128}));
    path.reserve(std::min(entries.size(), size_t{32}));
    nodes.push_back({{}, 0});
    path.push_back(0);

    auto append_child = [&](size_t parent, size_t child) {
        const auto edge = edges.size();
        edges.push_back({child});
        if (nodes[parent].last != kNone)
            edges[nodes[parent].last].next = edge;
        else
            nodes[parent].first = edge;
        nodes[parent].last = edge;
    };

    for (size_t i = 1; i < entries.size(); ++i) {
        CheckCancelled(context);
        const auto key = entries[i].prefix;
        const size_t shared = CommonPrefix(entries[i - 1].prefix, key, context);
        while (nodes[path.back()].prefix.size() > shared) path.pop_back();
        if (nodes[path.back()].prefix.size() < shared) {
            const auto parent = path.back(), parent_edge = nodes[parent].last;
            const auto previous = edges[parent_edge].child,
                       branch = nodes.size();
            nodes.push_back({key.substr(0, shared)});
            append_child(branch, previous);
            edges[parent_edge].child = branch;
            path.push_back(branch);
        }

        const auto node = nodes.size();
        nodes.push_back({key, i});
        append_child(path.back(), node);
        path.push_back(node);
    }

    auto child_count = [&](size_t node) {
        size_t count = 0;
        for (size_t edge = nodes[node].first; edge != kNone;
             edge = edges[edge].next)
            ++count;
        return count;
    };

    struct Layout {
        uint64_t own, total;
        size_t children, floors;
        uint8_t width = 1, floor_width = 1, strategy = 0, routing_bytes = 0,
                minimum = 0;
    };

    // Choose routing representation and pointer widths from the completed child sizes.
    const auto layout = [&](size_t ordinal, size_t parent_length) {
        const auto& node = nodes[ordinal];
        Layout out{};
        out.children = child_count(ordinal);
        out.floors =
            node.value == kNone ? 0 : entries[node.value].floors.size();
        if (out.floors)
            out.floor_width = Width(entries[node.value].floors.back().offset);

        uint64_t child_bytes = 0;
        for (size_t edge = node.first; edge != kNone; edge = edges[edge].next) {
            const auto size = nodes[edges[edge].child].size;
            if (size > UINT64_MAX - child_bytes)
                ThrowError(milvus::InsufficientResource,
                           "Avocet terms-index subtree size overflows");
            child_bytes += size;
        }

        if (out.children)
            out.minimum = static_cast<uint8_t>(
                nodes[edges[node.first].child].prefix[node.prefix.size()]);
        if (out.children > 1) {
            const size_t maximum = static_cast<uint8_t>(
                nodes[edges[node.last].child].prefix[node.prefix.size()]);
            const size_t range = maximum - out.minimum + 1;

            // Lucene103 preference on equal sizes: bitset, labels, absent labels.
            out.strategy = 2;
            out.routing_bytes = (range + 7) / 8;
            if (out.children - 1 < out.routing_bytes) {
                out.strategy = 1;
                out.routing_bytes = out.children - 1;
            }
            if (range - out.children + 1 < out.routing_bytes) {
                out.strategy = 0;
                out.routing_bytes = range - out.children + 1;
            }
        }

        const auto label = node.prefix.size() - parent_length;
        const uint64_t fixed = 1 + byte_codec::VarintSize(label) +
                               byte_codec::VarintSize(out.children) +
                               byte_codec::VarintSize(out.floors) + label +
                               FloorBytes(out.floors, out.floor_width) +
                               (out.children ? 1 : 0) +
                               (out.children > 1 ? 1 + out.routing_bytes : 0);
        for (;;) {
            out.own = fixed + (out.children + 1) * out.width;
            if (child_bytes > UINT64_MAX - out.own)
                ThrowError(milvus::InsufficientResource,
                           "Avocet terms-index subtree size overflows");
            out.total = out.own + child_bytes;
            const auto width = Width(out.total);
            if (width == out.width)
                break;
            out.width = width;
        }
        return out;
    };

    // Measure children before parents so each subtree extent is known before serialization.
    std::pmr::vector<Frame> stack(scratch);
    stack.reserve(std::min(nodes.size(), size_t{32}));
    stack.push_back({0, nodes[0].first});
    while (!stack.empty()) {
        CheckCancelled(context);
        auto& frame = stack.back();
        if (frame.next != kNone) {
            const auto child = edges[frame.next].child;
            frame.next = edges[frame.next].next;
            stack.push_back({child, nodes[child].first});
        } else {
            auto& node = nodes[frame.node];
            const auto parent_length =
                stack.size() > 1
                    ? nodes[stack[stack.size() - 2].node].prefix.size()
                    : 0;
            node.size = layout(frame.node, parent_length).total;
            stack.pop_back();
        }
    }

    std::vector<uint8_t> bytes;
    if (nodes[0].size > bytes.max_size() - kHeader.size())
        ThrowError(milvus::InsufficientResource,
                   "Avocet terms-index exceeds addressable buffer size");

    // shortcut: materialize the index output; include this buffer in bounded build admission later.
    bytes.reserve(static_cast<size_t>(nodes[0].size) + kHeader.size());
    bytes.insert(bytes.end(), kHeader.begin(), kHeader.end());

    auto write_node = [&](size_t ordinal, size_t parent_length) {
        const auto& node = nodes[ordinal];
        auto label = node.prefix.substr(parent_length);
        const auto shape = layout(ordinal, parent_length);
        bytes.push_back((shape.width - 1) | ((shape.floor_width - 1) << 3) |
                        (shape.strategy << 6));
        Append(bytes, node.size, shape.width);
        byte_codec::AppendVarint(bytes, label.size());
        byte_codec::AppendVarint(bytes, shape.children);
        byte_codec::AppendVarint(bytes, shape.floors);

        while (!label.empty()) {
            CheckCancelled(context);
            const auto length = std::min(label.size(), size_t{1} << 20);
            bytes.insert(bytes.end(), label.begin(), label.begin() + length);
            label.remove_prefix(length);
        }

        if (shape.floors)
            for (const auto& floor : entries[node.value].floors) {
                if (floor.lead)
                    bytes.push_back(*floor.lead);
                Append(bytes, floor.offset, shape.floor_width);
            }

        if (shape.children)
            bytes.push_back(shape.minimum);
        if (shape.children > 1) {
            bytes.push_back(shape.routing_bytes);
            if (shape.strategy == 2) {
                std::array<uint8_t, 32> bits{};
                for (size_t edge = node.first; edge != kNone;
                     edge = edges[edge].next) {
                    const size_t at =
                        static_cast<uint8_t>(nodes[edges[edge].child]
                                                 .prefix[node.prefix.size()]) -
                        shape.minimum;
                    bits[at / 8] |= 1u << (at % 8);
                }
                bytes.insert(bytes.end(),
                             bits.begin(),
                             bits.begin() + shape.routing_bytes);
            } else {
                unsigned previous = shape.minimum;
                if (shape.strategy == 0)
                    bytes.push_back(
                        static_cast<uint8_t>(nodes[edges[node.last].child]
                                                 .prefix[node.prefix.size()]));
                for (size_t edge = edges[node.first].next; edge != kNone;
                     edge = edges[edge].next) {
                    const unsigned lead = static_cast<uint8_t>(
                        nodes[edges[edge].child].prefix[node.prefix.size()]);
                    if (shape.strategy == 1)
                        bytes.push_back(lead);
                    else
                        while (++previous < lead) bytes.push_back(previous);
                }
            }
        }

        uint64_t relative = shape.own;
        for (size_t edge = node.first; edge != kNone; edge = edges[edge].next) {
            Append(bytes, relative, shape.width);
            relative += nodes[edges[edge].child].size;
        }
    };

    // Emit parents before children; stored child offsets are relative to the parent node.
    write_node(0, 0);
    stack.push_back({0, nodes[0].first});
    while (!stack.empty()) {
        CheckCancelled(context);
        auto& frame = stack.back();
        if (frame.next == kNone) {
            stack.pop_back();
            continue;
        }
        const auto child = edges[frame.next].child;
        frame.next = edges[frame.next].next;
        write_node(child, nodes[frame.node].prefix.size());
        stack.push_back({child, nodes[child].first});
    }

    CheckCancelled(context);
    return bytes;
}

BlockTreeTermIndexView::BlockTreeTermIndexView(std::span<const uint8_t> bytes,
                                               uint64_t dictionary_bytes,
                                               milvus::OpContext* context)
    : bytes_(bytes) {
    CheckCancelled(context);
    if (bytes.size() < kHeader.size() ||
        !std::equal(kHeader.begin(), kHeader.begin() + 6, bytes.begin()))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet terms-index header is invalid");
    if ((bytes[6] != 1 && bytes[6] != 2) || bytes[7] != 0)
        ThrowError(milvus::Unsupported,
                   "Avocet terms-index version or flags are unsupported");

    const auto root = ReadNode(bytes, 8);
    if (root.size != bytes.size() - 8 || !root.label.empty() ||
        root.floors.empty())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet terms-index root is invalid");

    for (uint64_t offset = 8; offset < bytes.size();) {
        CheckCancelled(context);
        const auto node = ReadNode(bytes, offset);
        if (offset != 8 && node.label.empty())
            ThrowError(milvus::DataFormatBroken,
                       "Avocet terms-index child label is empty");
        ValidateRouting(node);
        ValidateFloors(
            node.floors, node.floor_width, dictionary_bytes, context);
        value_count_ += !node.floors.empty();

        uint64_t relative = node.own_size;
        int previous = -1;
        for (size_t edge = 0; edge < node.children; ++edge) {
            CheckCancelled(context);
            if (node.ChildLabel(edge) <= previous ||
                node.ChildOffset(edge) != relative)
                ThrowError(
                    milvus::DataFormatBroken,
                    "Avocet terms-index child table is not contiguous and "
                    "ordered");
            const auto child = ReadNode(bytes, offset + relative);
            if (child.size > node.size - relative || child.label.empty() ||
                static_cast<uint8_t>(child.label.front()) !=
                    node.ChildLabel(edge))
                ThrowError(milvus::DataFormatBroken,
                           "Avocet terms-index child extent or leading byte is "
                           "invalid");
            relative += child.size;
            previous = node.ChildLabel(edge);
        }

        if (relative != node.size)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet terms-index children do not cover subtree");
        offset += node.own_size;
    }
    CheckCancelled(context);
}

BlockTreeIndexFloor
BlockTreeIndexMatch::Floor(size_t ordinal) const {
    if (ordinal >= FloorCount())
        ThrowError(milvus::UnexpectedError,
                   "Avocet terms-index floor ordinal is invalid");
    if (!ordinal)
        return {std::nullopt, Read(floors_, 0, width_)};
    const size_t at = width_ + (width_ + 1) * (ordinal - 1);
    return {floors_[at], Read(floors_, at + 1, width_)};
}

BlockTreeIndexMatch
BlockTreeTermIndexView::Lookup(std::string_view key,
                               milvus::OpContext* context) const {
    CheckCancelled(context);
    const auto root = ReadNode(bytes_, 8);
    auto floors = root.floors;
    auto width = root.floor_width;
    size_t consumed = 0, best_prefix = 0;
    uint64_t offset = 8, best_offset = 8;

    for (;;) {
        CheckCancelled(context);
        const auto node = ReadNode(bytes_, offset);
        if (!key.substr(consumed).starts_with(node.label))
            break;

        consumed += node.label.size();
        if (!node.floors.empty()) {
            floors = node.floors;
            width = node.floor_width;
            best_prefix = consumed;
            best_offset = offset;
        }

        if (consumed == key.size())
            break;
        const auto label = static_cast<uint8_t>(key[consumed]);
        const auto child = node.FindChild(label);
        if (!child)
            break;
        offset += node.ChildOffset(*child);
    }

    // The longest indexed prefix identifies a group; the next byte selects its floor.
    uint64_t block = Read(floors, 0, width);
    if (best_prefix < key.size()) {
        const auto lead = static_cast<uint8_t>(key[best_prefix]);
        size_t begin = 0, end = (floors.size() - width) / (width + 1);
        while (begin < end) {
            const auto middle = begin + (end - begin) / 2;
            if (floors[width + middle * (width + 1)] <= lead)
                begin = middle + 1;
            else
                end = middle;
        }
        if (begin)
            block = Read(floors, (width + 1) * begin, width);
    }

    CheckCancelled(context);
    return {best_prefix, block, floors, width, best_offset};
}

BlockTreeIndexMatch
BlockTreeTermIndexView::Descend(const BlockTreeIndexMatch& parent,
                                std::string_view suffix,
                                milvus::OpContext* context) const {
    CheckCancelled(context);
    if (parent.node_offset_ >= bytes_.size() ||
        suffix.size() > SIZE_MAX - parent.prefix_length_)
        ThrowError(milvus::UnexpectedError,
                   "Avocet terms-index parent or suffix is invalid");

    auto offset = parent.node_offset_;
    auto node = ReadNode(bytes_, offset);
    if (node.floors.data() != parent.floors_.data() ||
        node.floors.size() != parent.floors_.size())
        ThrowError(milvus::UnexpectedError,
                   "Avocet terms-index parent belongs to another view");

    size_t consumed = 0;
    while (consumed < suffix.size()) {
        CheckCancelled(context);
        const auto child =
            node.FindChild(static_cast<uint8_t>(suffix[consumed]));
        if (!child)
            ThrowError(milvus::UnexpectedError,
                       "Avocet bound terms index lost child group");
        offset += node.ChildOffset(*child);
        node = ReadNode(bytes_, offset);
        if (node.label.size() > suffix.size() - consumed)
            ThrowError(milvus::UnexpectedError,
                       "Avocet bound terms index lost child prefix");

        for (size_t at = 0; at < node.label.size();) {
            CheckCancelled(context);
            const auto count = std::min(node.label.size() - at, size_t{65536});
            if (node.label.substr(at, count) !=
                suffix.substr(consumed + at, count))
                ThrowError(milvus::UnexpectedError,
                           "Avocet bound terms index lost child prefix");
            at += count;
        }
        consumed += node.label.size();
    }

    if (node.floors.empty())
        ThrowError(milvus::UnexpectedError,
                   "Avocet child prefix has no dictionary group");
    CheckCancelled(context);
    return {parent.prefix_length_ + suffix.size(),
            Read(node.floors, 0, node.floor_width),
            node.floors,
            node.floor_width,
            offset};
}
}  // namespace avocet::detail
