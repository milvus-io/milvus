// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
// Experimental layouts only: no persisted production format or default changes.
#include <folly/lang/Bits.h>
#include "posting/posting_list.h"
#include "posting/posting_codec.h"
#include <nlohmann/json.hpp>
#include <algorithm>
#include <array>
#include <chrono>
#include <cstring>
#include <iostream>
#include <numeric>
#include <random>
#include <string>

namespace {
using namespace avocet::detail;
using Json = nlohmann::json;
using Clock = std::chrono::steady_clock;
enum class Layout { GroupPacked, GroupScattered, FlatPacked, FlatScattered };
constexpr std::array<const char*, 4> kNames{
    "group_packed", "group_scattered", "flat_packed", "flat_scattered"};

constexpr bool
Grouped(Layout x) {
    return x == Layout::GroupPacked || x == Layout::GroupScattered;
}

constexpr bool
Packed(Layout x) {
    return x == Layout::GroupPacked || x == Layout::FlatPacked;
}

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

// All buffers are generated and checked by this harness before measurement.
template <class T>
T
Read(const std::vector<uint8_t>& b, size_t at) {
    T value;
    std::memcpy(&value, b.data() + at, sizeof(T));
    return folly::Endian::little(value);
}

template <class T>
void
Write(std::vector<uint8_t>& b, size_t at, T value) {
    value = folly::Endian::little(value);
    std::memcpy(b.data() + at, &value, sizeof(T));
}

struct Block {
    uint32_t last;
    int64_t previous;
    size_t begin, end, ordinal;
    uint64_t position_begin, position_end;
};

/** @brief Own one experimental list, using byte-identical production block bodies. */
struct List {
    Layout layout;
    size_t group_size, count, blocks, groups, data_begin, header_size;
    bool positions;
    uint32_t maximum;
    std::vector<uint8_t> bytes;
    size_t body_bytes = 0;

    List(std::span<const uint32_t> docs,
         Layout mode,
         size_t per_group,
         bool pos)
        : layout(mode),
          group_size(per_group),
          count(docs.size()),
          blocks((count + 255) / 256),
          groups(Grouped(mode) && blocks > per_group
                     ? (blocks + per_group - 1) / per_group
                     : 0),
          data_begin(4 + groups * (pos ? 16 : 8)),
          header_size((Packed(mode) ? 8 : 6) + (pos ? 8 : 0)),
          positions(pos),
          maximum(docs.empty() ? 0 : docs.back()),
          bytes(data_begin) {
        Write<uint32_t>(bytes, 0, blocks);
        const std::vector<uint64_t> lengths(blocks, 64);
        const auto original = EncodePostingList(
            docs,
            pos ? std::optional<std::span<const uint64_t>>(lengths)
                : std::nullopt);

        // Reuse production compressed bodies so only header placement and routing differ between layouts.
        size_t source = PostingListHeaderSize(count, pos);
        int64_t previous = -1;
        uint64_t position_end = 0;
        const size_t span =
            Grouped(mode) ? group_size : std::max(size_t{1}, blocks);
        for (size_t first = 0; first < blocks; first += span) {
            const size_t n = std::min(span, blocks - first);
            const size_t table = bytes.size();
            if (Packed(mode))
                bytes.resize(bytes.size() + n * header_size);
            for (size_t j = 0; j < n; ++j) {
                const size_t block = first + j;
                const auto length = Read<uint16_t>(original, source + 4);
                const auto last = docs[std::min(count, (block + 1) * 256) - 1];
                const size_t header =
                    Packed(mode) ? table + j * header_size : bytes.size();
                if (!Packed(mode))
                    bytes.resize(bytes.size() + header_size);
                bytes.insert(
                    bytes.end(),
                    original.begin() + source + 6 + (pos ? 8 : 0),
                    original.begin() + source + 6 + (pos ? 8 : 0) + length);
                body_bytes += length;
                Require(bytes.size() - data_begin <= UINT32_MAX,
                        "experimental posting exceeds u32 offsets");

                if (Packed(mode)) {
                    Write<uint32_t>(bytes, header, last);
                    Write<uint32_t>(
                        bytes, header + 4, bytes.size() - data_begin);
                } else {
                    Write<uint32_t>(
                        bytes, header, uint64_t(last) - uint64_t(previous + 1));
                    Write<uint16_t>(bytes, header + 4, length);
                }

                position_end += 64;
                if (pos)
                    Write<uint64_t>(bytes,
                                    header + (Packed(mode) ? 8 : 6),
                                    Packed(mode) ? position_end : 64);
                previous = last;
                source += 6 + (pos ? 8 : 0) + length;
            }

            if (groups) {
                const size_t at = 4 + (first / group_size) * (pos ? 16 : 8);
                Write<uint32_t>(bytes, at, previous);
                Write<uint32_t>(bytes, at + 4, bytes.size() - data_begin);
                if (pos)
                    Write<uint64_t>(bytes, at + 8, position_end);
            }
        }

        Require(source == original.size(),
                "production body extraction mismatch");
        if (mode == Layout::GroupScattered && per_group == 32)
            Require(bytes == original,
                    "current layout differs from production bytes");
    }
};

/** @brief Forward-only experimental cursor; owns decode scratch and borrows List. */
template <Layout Mode>
class Cursor {
 public:
    explicit Cursor(const List& list)
        : list_(list), next_offset_(list.data_begin) {
    }

    // Find a block without touching its compressed body. Targets never rewind.
    std::optional<Block>
    Locate(uint32_t target) {
        if (current_ && current_->last >= target)
            return current_;
        if (next_ == list_.blocks || target > list_.maximum) {
            next_ = list_.blocks;
            current_.reset();
            return {};
        }

        size_t group = 0, first = 0, past = list_.blocks,
               table = list_.data_begin;
        int64_t group_previous = -1;
        uint64_t group_position = 0;
        if constexpr (Grouped(Mode)) {
            if (list_.groups) {
                size_t lo = next_ / list_.group_size, hi = list_.groups;
                while (lo < hi) {
                    const auto mid = lo + (hi - lo) / 2;
                    if (Read<uint32_t>(list_.bytes,
                                       4 + mid * (list_.positions ? 16 : 8)) <
                        target)
                        lo = mid + 1;
                    else
                        hi = mid;
                }
                group = lo;
                first = group * list_.group_size;
                past = std::min(list_.blocks, first + list_.group_size);
                if (group) {
                    const size_t previous_entry =
                        4 + (group - 1) * (list_.positions ? 16 : 8);
                    table += Read<uint32_t>(list_.bytes, previous_entry + 4);
                    group_previous =
                        Read<uint32_t>(list_.bytes, previous_entry);
                    if (list_.positions)
                        group_position =
                            Read<uint64_t>(list_.bytes, previous_entry + 8);
                }
            }
        }

        // Packed headers permit binary search; scattered headers must be followed in storage order.
        if constexpr (Packed(Mode)) {
            size_t lo = std::max(first, next_), hi = past;
            while (lo < hi) {
                const auto mid = lo + (hi - lo) / 2;
                if (Read<uint32_t>(list_.bytes,
                                   table + (mid - first) * list_.header_size) <
                    target)
                    lo = mid + 1;
                else
                    hi = mid;
            }
            next_ = lo;
            return ReadPacked(
                table, first, past, group_previous, group_position);
        } else {
            if (first > next_) {
                next_ = first;
                next_offset_ = table;
                previous_ = group_previous;
                position_end_ = group_position;
            }

            while (next_ < list_.blocks) {
                auto block = ReadScattered();
                if (block.last >= target) {
                    current_ = block;
                    return block;
                }
            }
            return {};
        }
    }

    // Sequential block access: no binary search for any layout.
    std::optional<Block>
    NextBlock() {
        if (next_ == list_.blocks) {
            current_.reset();
            return {};
        }

        if constexpr (!Packed(Mode)) {
            current_ = ReadScattered();
            return current_;
        } else {
            const size_t first =
                Grouped(Mode) ? next_ / list_.group_size * list_.group_size : 0;
            const size_t past =
                Grouped(Mode) ? std::min(list_.blocks, first + list_.group_size)
                              : list_.blocks;
            size_t table = list_.data_begin;
            int64_t prev = -1;
            uint64_t pos = 0;
            if (first) {
                const size_t entry = 4 + (first / list_.group_size - 1) *
                                             (list_.positions ? 16 : 8);
                table += Read<uint32_t>(list_.bytes, entry + 4);
                prev = Read<uint32_t>(list_.bytes, entry);
                if (list_.positions)
                    pos = Read<uint64_t>(list_.bytes, entry + 8);
            }
            return ReadPacked(table, first, past, prev, pos);
        }
    }

    // Materialize just the selected body with the shared production decoder.
    std::span<const uint32_t>
    Decode(const Block& b) {
        const size_t size =
            std::min(size_t{256}, list_.count - b.ordinal * 256);
        DecodePostingBlock(
            std::span(list_.bytes).subspan(b.begin, b.end - b.begin),
            b.previous,
            b.last,
            std::span(decoded_).first(size));
        decoded_block_ = b.ordinal;
        decoded_position_ = 0;
        return std::span(decoded_).first(size);
    }

    std::optional<uint32_t>
    Seek(uint32_t target) {
        const auto block = Locate(target);
        if (!block)
            return {};
        const size_t size =
            std::min(size_t{256}, list_.count - block->ordinal * 256);
        if (decoded_block_ != block->ordinal)
            Decode(*block);
        const auto end = decoded_.begin() + size;
        if (decoded_[decoded_position_] >= target)
            return decoded_[decoded_position_];
        ++decoded_position_;
        const auto found =
            std::lower_bound(decoded_.begin() + decoded_position_, end, target);
        Require(found != end, "selected block lacks target successor");
        decoded_position_ = found - decoded_.begin();
        return *found;
    }

 private:
    Block
    ReadScattered() {
        const auto& bytes = list_.bytes;
        const size_t header = next_offset_;
        const uint32_t last =
            uint64_t(previous_ + 1) + Read<uint32_t>(bytes, header);
        const size_t begin = header + list_.header_size,
                     end = begin + Read<uint16_t>(bytes, header + 4);
        const uint64_t pos = position_end_;
        if (list_.positions)
            position_end_ += Read<uint64_t>(bytes, header + 6);
        const Block b{last, previous_, begin, end, next_++, pos, position_end_};
        previous_ = last;
        next_offset_ = end;
        return b;
    }

    std::optional<Block>
    ReadPacked(size_t table,
               size_t first,
               size_t past,
               int64_t previous,
               uint64_t position) {
        const size_t at = table + (next_ - first) * list_.header_size;
        size_t begin = table + (past - first) * list_.header_size;
        if (next_ > first) {
            begin = list_.data_begin +
                    Read<uint32_t>(list_.bytes, at - list_.header_size + 4);
            previous = Read<uint32_t>(list_.bytes, at - list_.header_size);
            if (list_.positions)
                position =
                    Read<uint64_t>(list_.bytes, at - list_.header_size + 8);
        }

        current_ =
            Block{Read<uint32_t>(list_.bytes, at),
                  previous,
                  begin,
                  list_.data_begin + Read<uint32_t>(list_.bytes, at + 4),
                  next_++,
                  position,
                  list_.positions ? Read<uint64_t>(list_.bytes, at + 8) : 0};
        return current_;
    }

    const List& list_;
    size_t next_ = 0, next_offset_;
    int64_t previous_ = -1;
    uint64_t position_end_ = 0;
    std::optional<Block> current_;
    std::array<uint32_t, 256> decoded_;
    size_t decoded_block_ = SIZE_MAX, decoded_position_ = 0;
};

// Deterministic gaps exercise RUN, BITSET/FOR and TAIL; no wraparound is allowed.
std::vector<uint32_t>
Documents(size_t count, uint32_t gap, uint32_t start = 0) {
    std::mt19937 rng(777);
    std::vector<uint32_t> docs;
    docs.reserve(count);
    uint64_t doc = start;
    for (size_t i = 0; i < count; ++i) {
        doc += 1 + rng() % gap;
        Require(doc <= UINT32_MAX, "docID overflow");
        docs.push_back(doc);
    }
    return docs;
}

template <Layout Mode>
void
Check(const List& list, std::span<const uint32_t> docs) {
    Cursor<Mode> scan(list);
    size_t ordinal = 0;
    while (const auto block = scan.NextBlock()) {
        const auto decoded = scan.Decode(*block);
        Require(
            std::equal(decoded.begin(), decoded.end(), docs.begin() + ordinal),
            "scan differs from oracle");
        Require(!list.positions ||
                    (block->position_begin == block->ordinal * 64 &&
                     block->position_end == (block->ordinal + 1) * 64),
                "position reference mismatch");
        ordinal += decoded.size();
    }
    Require(ordinal == docs.size(), "scan count mismatch");

    std::vector<uint32_t> targets{0, UINT32_MAX};
    for (size_t i = 0; i < docs.size();
         i += std::max(size_t{1}, docs.size() / 1000)) {
        targets.push_back(docs[i]);
        if (docs[i])
            targets.push_back(docs[i] - 1);
        if (docs[i] != UINT32_MAX)
            targets.push_back(docs[i] + 1);
    }

    for (size_t i = 255; i < docs.size(); i += 256) {
        targets.push_back(docs[i]);
        if (docs[i])
            targets.push_back(docs[i] - 1);
        if (docs[i] != UINT32_MAX)
            targets.push_back(docs[i] + 1);
    }

    std::sort(targets.begin(), targets.end());
    Cursor<Mode> seek(list);
    for (const auto target : targets) {
        const auto it = std::lower_bound(docs.begin(), docs.end(), target);
        const auto result = seek.Seek(target);
        Require(it == docs.end() ? !result : result && *result == *it,
                "Seek differs from lower_bound");
    }

    if (docs.empty() || docs.back() != UINT32_MAX)
        Require(!seek.Seek(0), "EOF is not sticky");
    else
        Require(seek.Seek(UINT32_MAX) == UINT32_MAX,
                "UINT32_MAX treated as EOF");
}

void
Verify() {
    size_t cases = 0;
    for (const size_t count : {0, 1, 255, 256, 257, 8191, 8192, 8193, 65539})
        for (const uint32_t gap : {1, 32, 512})
            for (const bool pos : {false, true})
                for (const size_t group : {8, 16, 32, 64, 128, 256})
                    for (size_t mode = 0; mode < 4; ++mode) {
                        const auto docs = Documents(count, gap);
                        const List list(docs, Layout(mode), group, pos);
                        switch (Layout(mode)) {
#define CHECK(M)                      \
    case Layout::M:                   \
        Check<Layout::M>(list, docs); \
        break
                            CHECK(GroupPacked);
                            CHECK(GroupScattered);
                            CHECK(FlatPacked);
                            CHECK(FlatScattered);
#undef CHECK
                        }
                        ++cases;
                    }

    for (size_t mode = 0; mode < 4; ++mode) {
        const auto docs = Documents(1025, 1, UINT32_MAX - 1025);
        const List list(docs, Layout(mode), 8, true);
        switch (Layout(mode)) {
#define CHECK(M)                      \
    case Layout::M:                   \
        Check<Layout::M>(list, docs); \
        break
            CHECK(GroupPacked);
            CHECK(GroupScattered);
            CHECK(FlatPacked);
            CHECK(FlatScattered);
#undef CHECK
        }
    }

    std::cout << Json{{"correct", true}, {"cases", cases + 4}} << '\n';
}

// Return a consumed checksum; setup and expected-result construction are untimed.
template <Layout Mode>
uint64_t
Run(const List& list,
    std::string_view workload,
    std::span<const uint32_t> targets) {
    uint64_t sum = 0;
    Cursor<Mode> cursor(list);
    if (workload == "scan") {
        while (const auto block = cursor.NextBlock()) {
            for (const auto doc : cursor.Decode(*block)) sum += doc;
        }
    } else if (workload == "locate_random") {
        for (const auto target : targets) {
            Cursor<Mode> fresh(list);
            const auto block = fresh.Locate(target);
            sum += block ? uint64_t(block->last) + 1 : 0;
        }
    } else if (workload == "locate_forward") {
        for (const auto target : targets) {
            const auto block = cursor.Locate(target);
            sum += block ? uint64_t(block->last) + 1 : 0;
        }
    } else {
        for (const auto target : targets) {
            const auto hit = cursor.Seek(target);
            sum += hit ? uint64_t(*hit) + 1 : 0;
        }
    }
    return sum;
}

using Runner = uint64_t (*)(const List&,
                            std::string_view,
                            std::span<const uint32_t>);
constexpr std::array<Runner, 4> kRun{Run<Layout::GroupPacked>,
                                     Run<Layout::GroupScattered>,
                                     Run<Layout::FlatPacked>,
                                     Run<Layout::FlatScattered>};
volatile uint64_t consumed = 0;

// One invocation selects a corpus, keeping process-level CPU affinity external.
void
Measure(size_t count,
        uint32_t gap,
        bool positions,
        size_t rounds,
        std::string_view only) {
    const auto docs = Documents(count, gap);
    std::vector<List> lists;
    lists.reserve(14);
    for (const auto mode : {Layout::GroupPacked, Layout::GroupScattered})
        for (const size_t group : {8, 16, 32, 64, 128, 256})
            lists.emplace_back(docs, mode, group, positions);
    lists.emplace_back(docs, Layout::FlatPacked, 32, positions);
    lists.emplace_back(docs, Layout::FlatScattered, 32, positions);

    const std::array<std::string_view, 6> workloads{"locate_random",
                                                    "locate_forward",
                                                    "seek_100",
                                                    "seek_10000",
                                                    "seek_block",
                                                    "scan"};
    Require(
        only.empty() || std::find(workloads.begin(), workloads.end(), only) !=
                            workloads.end(),
        "unknown workload");

    for (const auto workload : workloads) {
        if (!only.empty() && only != workload)
            continue;
        size_t queries = workload == "seek_10000"      ? 10000
                         : workload == "seek_block"    ? (count + 255) / 256
                         : workload == "locate_random" ? 512
                                                       : 100;
        std::vector<uint32_t> targets;
        targets.reserve(queries);
        if (workload != "scan") {
            for (size_t i = 0; i < queries; ++i) {
                const size_t ordinal =
                    queries == 1 ? 0 : i * (count - 1) / (queries - 1);

                // Alternate hits with gap probes; the independent oracle resolves both.
                targets.push_back(docs[ordinal] -
                                  (i % 2 && docs[ordinal] > 0 ? 1 : 0));
            }
            std::sort(targets.begin(), targets.end());
            if (workload == "locate_random") {
                std::mt19937 rng(19);
                std::shuffle(targets.begin(), targets.end(), rng);
            }
        }

        // Build the oracle from uncompressed docIDs, outside every layout timing.
        uint64_t expected = 0;
        if (workload == "scan")
            expected = std::accumulate(docs.begin(), docs.end(), uint64_t{0});
        else
            for (const auto target : targets) {
                const auto it =
                    std::lower_bound(docs.begin(), docs.end(), target);
                if (workload == "locate_random" ||
                    workload == "locate_forward") {
                    const size_t block = (it - docs.begin()) / 256;
                    expected +=
                        uint64_t(docs[std::min(count, (block + 1) * 256) - 1]) +
                        1;
                } else
                    expected += uint64_t(*it) + 1;
            }

        for (size_t round = 0; round < rounds; ++round) {
            for (size_t order = 0; order < lists.size(); ++order) {
                // Rotate and reverse layout order across rounds to reduce systematic cache-order bias.
                const size_t index =
                    round % 2
                        ? (lists.size() - 1 - order + round / 2) % lists.size()
                        : (order + round / 2) % lists.size();
                const auto& list = lists[index];
                const auto run = kRun[size_t(list.layout)];
                Require(run(list, workload, targets) == expected,
                        "measurement oracle mismatch");

                // Calibrate outside the recorded interval; report all rounds, no best-of selection.
                const auto pilot = Clock::now();
                consumed = run(list, workload, targets);
                const double ns = std::chrono::duration<double, std::nano>(
                                      Clock::now() - pilot)
                                      .count();
                const size_t repeats =
                    std::clamp(size_t(3000000 / std::max(1.0, ns)),
                               size_t{1},
                               size_t{100000});

                uint64_t checksum = 0;
                const auto start = Clock::now();
                for (size_t repeat = 0; repeat < repeats; ++repeat) {
                    asm volatile("" ::: "memory");
                    checksum += run(list, workload, targets);
                }
                const double elapsed = std::chrono::duration<double, std::nano>(
                                           Clock::now() - start)
                                           .count();

                consumed = checksum;
                Require(checksum == expected * repeats,
                        "timed checksum mismatch");

                const size_t operations =
                    workload == "scan" ? count : targets.size();
                std::cout << Json{{"rows", count},
                                  {"gap", gap},
                                  {"position_refs", positions},
                                  {"layout", kNames[size_t(list.layout)]},
                                  {"blocks_per_group",
                                   Grouped(list.layout) ? list.group_size : 0},
                                  {"blocks", list.blocks},
                                  {"groups", list.groups},
                                  {"workload", workload},
                                  {"round", round},
                                  {"repeats", repeats},
                                  {"operations_per_repeat", operations},
                                  {"ns_per_operation",
                                   elapsed / repeats / operations},
                                  {"us_per_pass", elapsed / repeats / 1000},
                                  {"metadata_bytes",
                                   list.bytes.size() - list.body_bytes},
                                  {"body_bytes", list.body_bytes},
                                  {"total_bytes", list.bytes.size()},
                                  {"checksum", expected},
                                  {"decode", "shared_full_block_decoder"}}
                          << '\n';
            }
            std::cout.flush();
        }
    }
}
}  // namespace

int
main(int argc, char** argv) {
    try {
        if (argc == 2 && std::string_view(argv[1]) == "--verify") {
            Verify();
            return 0;
        }
        Require(
            argc == 6 || argc == 7,
            "usage: --measure rows max_gap position_refs rounds [workload]");
        Require(std::string_view(argv[1]) == "--measure", "expected --measure");
        const size_t count = std::stoull(argv[2]), gap = std::stoull(argv[3]),
                     pos = std::stoull(argv[4]), rounds = std::stoull(argv[5]);
        Require(count > 0 && count <= 8388608 && gap > 0 && gap <= 512 &&
                    pos <= 1 && rounds > 0 && rounds <= 21,
                "invalid measurement domain");
        Measure(count, gap, pos, rounds, argc == 7 ? argv[6] : "");
        return 0;
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
