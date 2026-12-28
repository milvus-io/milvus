// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// The row -> sorted position map of ScalarIndexSort (issue #57291): what the
// builders publish when field data marks rows null, and what a load publishes
// for maps written by builds before the fix, whose files lack
// IDX_TO_OFFSETS_EXACT.

#include <gtest/gtest.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/inotify.h>
#endif

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldData.h"
#include "common/FieldMeta.h"
#include "common/Json.h"
#include "common/JsonCastType.h"
#include "common/OpContext.h"
#include "common/Types.h"
#include "fmt/core.h"
#include "folly/CancellationToken.h"
#include "folly/ScopeGuard.h"
#include "glog/logging.h"
#include "index/HybridScalarIndex.h"
#include "index/IndexFactory.h"
#include "index/IndexInfo.h"
#include "index/Meta.h"
#include "index/ScalarIndex.h"
#include "index/ScalarIndexSort.h"
#include "index/SortedPositionScan.h"
#include "index/SortedRowPositions.h"
#include "milvus-storage/filesystem/fs.h"
#include "nlohmann/json.hpp"
#include "pb/common.pb.h"
#include "pb/schema.pb.h"
#include "simdjson/padded_string.h"
#include "storage/ChunkManager.h"
#include "storage/DiskFileManagerImpl.h"
#include "storage/FileManager.h"
#include "storage/IndexEntryWriter.h"
#include "storage/LocalChunkManagerSingleton.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "test_utils/Constants.h"

namespace milvus::index {
namespace {

constexpr int64_t kSegmentId = 3;
constexpr int64_t kFieldId = 101;
constexpr int64_t kIndexVersion = 1;
constexpr char kMappedEntries[] = "stlsort-index";
constexpr char kMappedOffsets[] = "stlsort-meta";

// Index files go to local storage under a root of their own. A mapped load
// writes its files under the local chunk manager root, in a directory named
// by IndexDirPrefix.
class SortOffsetsStorage {
 public:
    explicit SortOffsetsStorage(const std::string& name)
        : root_path_(TestLocalPath + "/" + name) {
        std::filesystem::remove_all(root_path_);
        storage::StorageConfig config;
        config.storage_type = "local";
        config.root_path = root_path_;
        chunk_manager_ = storage::CreateChunkManager(config);
        fs_ = storage::InitArrowFileSystem(config);
    }

    ~SortOffsetsStorage() {
        std::filesystem::remove_all(root_path_);
    }

    storage::FileManagerContext
    Context(proto::schema::DataType type, bool nullable, int64_t build_id) {
        proto::schema::FieldSchema schema;
        schema.set_fieldid(kFieldId);
        schema.set_data_type(type);
        schema.set_nullable(nullable);
        return Context(schema, build_id);
    }

    // `schema` is the schema of field kFieldId.
    storage::FileManagerContext
    Context(const proto::schema::FieldSchema& schema, int64_t build_id) {
        storage::FieldDataMeta field_meta{1, 2, kSegmentId, kFieldId, schema};
        storage::IndexMeta index_meta{
            kSegmentId, kFieldId, build_id, kIndexVersion};
        return storage::FileManagerContext(
            field_meta, index_meta, chunk_manager_, fs_);
    }

 private:
    std::string root_path_;
    storage::ChunkManagerPtr chunk_manager_;
    milvus_storage::ArrowFileSystemPtr fs_;
};

Config
LoadConfig(const std::vector<std::string>& files, bool mmap) {
    Config config;
    config[ENABLE_MMAP] = mmap;
    config[milvus::LOAD_PRIORITY] = proto::common::LoadPriority::HIGH;
    config[INDEX_FILES] = files;
    return config;
}

// Records the entries an index writes.
class CapturingWriter : public storage::IndexEntryWriter {
 public:
    void
    WriteEntry(const std::string& name,
               const void* data,
               size_t size) override {
        const auto* bytes = static_cast<const uint8_t*>(data);
        entries[name].assign(bytes, bytes + size);
        total_ += size;
    }

    void
    WriteEntry(const std::string& name, int, size_t) override {
        ADD_FAILURE() << "unexpected file-backed entry " << name;
    }

    void
    Finish() override {
    }

    size_t
    GetTotalBytesWritten() const override {
        return total_;
    }

    const nlohmann::json&
    Meta() const {
        return meta_json_;
    }

    std::map<std::string, std::vector<uint8_t>> entries;

 private:
    size_t total_ = 0;
};

// Forwards an index's entries to `inner`, with the bytes of the entries named
// in `replace` replaced, or the entry dropped when the replacement is empty.
// Its metadata is forwarded without IDX_TO_OFFSETS_EXACT unless `marked`.
class RewritingWriter : public storage::IndexEntryWriter {
 public:
    using Replacements =
        std::map<std::string, std::optional<std::vector<uint8_t>>>;

    RewritingWriter(std::unique_ptr<storage::IndexEntryWriter> inner,
                    Replacements replace,
                    bool marked)
        : inner_(std::move(inner)),
          replace_(std::move(replace)),
          marked_(marked) {
    }

    void
    WriteEntry(const std::string& name,
               const void* data,
               size_t size) override {
        const auto it = replace_.find(name);
        if (it == replace_.end()) {
            inner_->WriteEntry(name, data, size);
        } else if (it->second.has_value()) {
            inner_->WriteEntry(name, it->second->data(), it->second->size());
        }
    }

    void
    WriteEntry(const std::string& name, int fd, size_t size) override {
        inner_->WriteEntry(name, fd, size);
    }

    void
    Finish() override {
        for (auto it = meta_json_.begin(); it != meta_json_.end(); ++it) {
            if (marked_ || it.key() != IDX_TO_OFFSETS_EXACT) {
                inner_->PutMeta(it.key(), it.value());
            }
        }
        inner_->Finish();
    }

    size_t
    GetTotalBytesWritten() const override {
        return inner_->GetTotalBytesWritten();
    }

    std::optional<bool>
    IsEncrypted() const override {
        return inner_->IsEncrypted();
    }

 private:
    std::unique_ptr<storage::IndexEntryWriter> inner_;
    Replacements replace_;
    bool marked_;
};

template <typename T>
std::vector<uint8_t>
Bytes(const std::vector<T>& values) {
    std::vector<uint8_t> bytes(values.size() * sizeof(T));
    std::memcpy(bytes.data(), values.data(), bytes.size());
    return bytes;
}

template <typename T>
std::vector<T>
Decode(const std::vector<uint8_t>& bytes, size_t count) {
    std::vector<T> values(count);
    std::memcpy(
        values.data(), bytes.data(), std::min(bytes.size(), count * sizeof(T)));
    return values;
}

std::vector<uint8_t>
ReadFileBytes(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    return std::vector<uint8_t>(std::istreambuf_iterator<char>(in), {});
}

// Upload `index` as V3, then write its file again with `replace` applied.
// Unless `marked`, the file lacks IDX_TO_OFFSETS_EXACT, as the files of builds
// before the key do.
template <typename T>
std::vector<std::string>
UploadRewritten(ScalarIndex<T>& index,
                const storage::FileManagerContext& ctx,
                RewritingWriter::Replacements replace,
                bool marked = false) {
    const auto files = index.UploadUnified({})->GetIndexFiles();
    EXPECT_EQ(files.size(), 1);
    storage::MemFileManagerImpl manager(ctx);
    RewritingWriter writer(
        manager.CreateIndexEntryWriterUnified(
            std::filesystem::path(files.front()).filename().string()),
        std::move(replace),
        marked);
    index.WriteEntries(&writer);
    writer.Finish();
    return files;
}

template <typename T>
struct PublishedMap {
    std::vector<IndexStructure<T>> entries;
    std::vector<int32_t> offsets;
};

// The map of an index whose map lives on the heap, as WriteEntries persists
// it.
template <typename T>
PublishedMap<T>
CaptureHeapMap(ScalarIndex<T>& index, size_t rows, size_t valid_rows) {
    CapturingWriter writer;
    index.WriteEntries(&writer);
    const auto& entries = writer.entries["index_data"];
    const auto& offsets = writer.entries["idx_to_offsets"];
    EXPECT_EQ(entries.size(), valid_rows * sizeof(IndexStructure<T>));
    EXPECT_EQ(offsets.size(), rows * sizeof(int32_t));
    return {Decode<IndexStructure<T>>(entries, valid_rows),
            Decode<int32_t>(offsets, rows)};
}

// Whether the file `index` writes carries IDX_TO_OFFSETS_EXACT. The key, when
// written, holds true.
template <typename T>
bool
IsMarked(ScalarIndex<T>& index) {
    CapturingWriter writer;
    index.WriteEntries(&writer);
    const auto& meta = writer.Meta();
    if (!meta.contains(IDX_TO_OFFSETS_EXACT)) {
        return false;
    }
    const auto& mark = meta.at(IDX_TO_OFFSETS_EXACT);
    EXPECT_TRUE(mark.is_boolean() && mark.get<bool>()) << mark.dump();
    return true;
}

// The local directory of an index of `build_id` is this prefix followed by a
// generation.
std::string
IndexDirPrefix(int64_t build_id) {
    return fmt::format(
        "{}_{}_{}_{}_", build_id, kIndexVersion, kSegmentId, kFieldId);
}

// Local directories of the indexes of `build_id` that hold a mapped map.
std::vector<std::filesystem::path>
MappedIndexDirs(int64_t build_id) {
    const auto root =
        std::filesystem::path(storage::LocalChunkManagerSingleton::GetInstance()
                                  .GetChunkManager()
                                  ->GetRootPath()) /
        INDEX_ROOT_PATH;
    const auto prefix = IndexDirPrefix(build_id);
    std::vector<std::filesystem::path> dirs;
    if (!std::filesystem::exists(root)) {
        return dirs;
    }
    for (const auto& entry : std::filesystem::directory_iterator(root)) {
        if (entry.is_directory() &&
            entry.path().filename().string().rfind(prefix, 0) == 0 &&
            std::filesystem::exists(entry.path() / kMappedOffsets)) {
            dirs.push_back(entry.path());
        }
    }
    return dirs;
}

// The map of the only mapped index of `build_id`, read from its local files.
template <typename T>
PublishedMap<T>
ReadMappedMap(const std::filesystem::path& dir,
              size_t rows,
              size_t valid_rows) {
    const auto offsets = ReadFileBytes(dir / kMappedOffsets);
    EXPECT_EQ(offsets.size(), rows * sizeof(int32_t));
    return {Decode<IndexStructure<T>>(ReadFileBytes(dir / kMappedEntries),
                                      valid_rows),
            Decode<int32_t>(offsets, rows)};
}

template <typename T>
std::vector<int32_t>
CurrentOffsets(const std::vector<IndexStructure<T>>& entries, size_t rows) {
    std::vector<int32_t> offsets(rows, -1);
    for (size_t i = 0; i < entries.size(); ++i) {
        const auto row = entries[i].idx_;
        if (row >= 0 && static_cast<size_t>(row) < rows) {
            offsets[row] = static_cast<int32_t>(i);
        }
    }
    return offsets;
}

void
ExpectOffsets(const std::vector<int32_t>& actual,
              const std::vector<int32_t>& expected) {
    ASSERT_EQ(actual.size(), expected.size());
    size_t differ = 0;
    size_t first = actual.size();
    for (size_t row = 0; row < actual.size(); ++row) {
        if (actual[row] != expected[row] && differ++ == 0) {
            first = row;
        }
    }
    EXPECT_EQ(differ, 0) << "first row " << first << " holds position "
                         << actual[first] << ", expected " << expected[first];
}

size_t
CountValid(const std::vector<bool>& valid) {
    return std::count(valid.begin(), valid.end(), true);
}

// The entries hold every valid row once, in value order; each valid row maps
// to its entry's position and each null row to -1.
template <typename T>
void
ExpectCurrentMap(const PublishedMap<T>& map,
                 const std::vector<T>& values,
                 const std::vector<bool>& valid) {
    const auto rows = valid.size();
    ASSERT_EQ(map.entries.size(), CountValid(valid));
    std::vector<bool> seen(rows, false);
    for (size_t i = 0; i < map.entries.size(); ++i) {
        const auto row = map.entries[i].idx_;
        ASSERT_TRUE(row >= 0 && static_cast<size_t>(row) < rows)
            << "entry " << i << " holds row " << row;
        ASSERT_TRUE(valid[row]) << "entry " << i << " holds null row " << row;
        ASSERT_FALSE(seen[row]) << "row " << row << " is held twice";
        seen[row] = true;
        ASSERT_EQ(map.entries[i].a_, values[row]) << "row " << row;
        if (i > 0) {
            ASSERT_LE(map.entries[i - 1].a_, map.entries[i].a_) << i;
        }
    }
    ExpectOffsets(map.offsets, CurrentOffsets(map.entries, rows));
}

template <typename T>
int64_t
HeapByteSize(size_t rows, size_t valid_rows) {
    return rows * sizeof(int32_t) + TargetBitmap(rows).size_in_bytes() +
           valid_rows * sizeof(IndexStructure<T>);
}

template <typename T>
int64_t
MappedByteSize(size_t rows, size_t valid_rows) {
    const auto entry_bytes = valid_rows * sizeof(IndexStructure<T>);
    // Entries are mapped padded to 32 bytes, plus one byte.
    return (entry_bytes + 31) / 32 * 32 + 1 + rows * sizeof(int32_t) +
           TargetBitmap(rows).size_in_bytes();
}

void
ExpectValidity(const TargetBitmap& actual,
               const std::vector<bool>& valid,
               bool flipped,
               const std::string& what) {
    ASSERT_EQ(actual.size(), valid.size()) << what;
    size_t differ = 0;
    for (size_t row = 0; row < valid.size(); ++row) {
        differ += bool(actual[row]) != (valid[row] != flipped) ? 1 : 0;
    }
    EXPECT_EQ(differ, 0) << what;
}

// Every comparison against brute force. With these row counts, a query that
// matches more than an eighth of the rows scans the map and a narrower one
// writes rows from the entries (NumericScanPays); both must occur.
template <typename T>
void
ExpectQueriesMatchBruteForce(ScalarIndex<T>& index,
                             const std::vector<T>& values,
                             const std::vector<bool>& valid) {
    const auto rows = valid.size();
    const auto valid_rows = CountValid(valid);
    ASSERT_EQ(index.Count(), rows);
    ExpectValidity(index.IsNotNull(), valid, false, "IsNotNull");
    ExpectValidity(index.IsNull(), valid, true, "IsNull");

    std::vector<T> domain;
    for (size_t row = 0; row < rows; ++row) {
        if (valid[row]) {
            domain.push_back(values[row]);
        }
    }
    std::sort(domain.begin(), domain.end());
    domain.erase(std::unique(domain.begin(), domain.end()), domain.end());
    ASSERT_FALSE(domain.empty());

    size_t scans = 0;
    size_t writes = 0;
    const auto matches = [&](auto hit) {
        size_t matched = 0;
        for (size_t row = 0; row < rows; ++row) {
            matched += valid[row] && hit(values[row]) ? 1 : 0;
        }
        return matched;
    };
    const auto expect =
        [&](const TargetBitmap& actual, auto hit, const std::string& what) {
            ASSERT_EQ(actual.size(), rows) << what;
            size_t differ = 0;
            size_t first = rows;
            for (size_t row = 0; row < rows; ++row) {
                if (bool(actual[row]) != (valid[row] && hit(values[row])) &&
                    differ++ == 0) {
                    first = row;
                }
            }
            EXPECT_EQ(differ, 0) << what << ": first wrong row " << first;
        };
    // Mirrors SelectPositions: the narrower of the match and its complement
    // is written row by row unless scanning pays.
    const auto count_range_path = [&](size_t matched) {
        if (matched == 0) {
            return;
        }
        const size_t written =
            matched > rows / 2 ? valid_rows - matched : matched;
        ++(detail::NumericScanPays(rows, written) ? scans : writes);
    };
    // Mirrors Membership: adjacent values in value order form one position
    // range, scanned once.
    const auto count_membership_path = [&](const std::vector<T>& set) {
        std::vector<size_t> present;
        for (const auto& value : set) {
            const auto it =
                std::lower_bound(domain.begin(), domain.end(), value);
            if (it != domain.end() && *it == value) {
                present.push_back(it - domain.begin());
            }
        }
        std::sort(present.begin(), present.end());
        present.erase(std::unique(present.begin(), present.end()),
                      present.end());
        size_t ranges = 0;
        for (size_t i = 0; i < present.size(); ++i) {
            ranges += i == 0 || present[i] != present[i - 1] + 1 ? 1 : 0;
        }
        if (ranges == 0) {
            return;
        }
        const auto matched = matches([&](const T& value) {
            return std::binary_search(set.begin(), set.end(), value);
        });
        ++(detail::NumericScanPays(rows, matched, ranges) ? scans : writes);
    };
    const auto expect_membership = [&](std::vector<T> set,
                                       const std::string& what) {
        auto sorted = set;
        std::sort(sorted.begin(), sorted.end());
        const auto hit = [&](const T& value) {
            return std::binary_search(sorted.begin(), sorted.end(), value);
        };
        expect(index.In(set.size(), set.data()), hit, "In " + what);
        expect(
            index.NotIn(set.size(), set.data()),
            [&](const T& value) { return !hit(value); },
            "NotIn " + what);
        count_membership_path(sorted);
    };

    std::vector<T> pivots;
    for (size_t percent : {0, 1, 3, 5, 10, 30, 50, 70, 90, 97, 100}) {
        pivots.push_back(domain[(domain.size() - 1) * percent / 100]);
    }
    pivots.push_back(domain.front() - 1);
    pivots.push_back(domain.back() + 1);
    const std::vector<std::pair<OpType, std::function<bool(T, T)>>> ops{
        {OpType::LessThan, [](T a, T b) { return a < b; }},
        {OpType::LessEqual, [](T a, T b) { return a <= b; }},
        {OpType::GreaterThan, [](T a, T b) { return a > b; }},
        {OpType::GreaterEqual, [](T a, T b) { return a >= b; }}};
    for (size_t i = 0; i < pivots.size(); ++i) {
        const auto pivot = pivots[i];
        const auto what = fmt::format("pivot {}", i);
        // Equal and NotEqual run as one-value In and NotIn.
        expect(
            index.In(1, &pivot),
            [&](const T& value) { return value == pivot; },
            "Equal " + what);
        expect(
            index.NotIn(1, &pivot),
            [&](const T& value) { return value != pivot; },
            "NotEqual " + what);
        count_membership_path({pivot});
        for (const auto& [op, compare] : ops) {
            const auto hit = [&](const T& value) {
                return compare(value, pivot);
            };
            expect(index.Range(pivot, op),
                   hit,
                   fmt::format("Range op {} {}", static_cast<int>(op), what));
            count_range_path(matches(hit));
        }
        for (size_t j = i; j < pivots.size(); ++j) {
            const auto upper = pivots[j];
            for (bool lower_inclusive : {false, true}) {
                for (bool upper_inclusive : {false, true}) {
                    const auto hit = [&](const T& value) {
                        return (lower_inclusive ? pivot <= value
                                                : pivot < value) &&
                               (upper_inclusive ? value <= upper
                                                : value < upper);
                    };
                    expect(index.Range(
                               pivot, lower_inclusive, upper, upper_inclusive),
                           hit,
                           fmt::format("Range {}{}, {}{}",
                                       lower_inclusive ? "[" : "(",
                                       i,
                                       j,
                                       upper_inclusive ? "]" : ")"));
                    if (pivot <= upper) {
                        count_range_path(matches(hit));
                    }
                }
            }
        }
    }
    // IN sets of the first `percent` of the values, every `step`-th one, plus
    // a missing value.
    for (size_t percent : {1, 10, 30, 50, 90, 100}) {
        const auto limit = std::max<size_t>(1, domain.size() * percent / 100);
        for (size_t step : {1, 2, 3}) {
            std::vector<T> set{domain.back() + 1};
            for (size_t i = 0; i < limit; i += step) {
                set.push_back(domain[i]);
            }
            expect_membership(set, fmt::format("{}% step {}", percent, step));
        }
    }
    EXPECT_GT(scans, 0) << "no query scanned the map";
    EXPECT_GT(writes, 0) << "no query wrote rows from the entries";
}

// Reverse lookups read the entry at a row's published position, so they run
// only after the checks of the map passed; a misplaced position reads past
// the entries. `index` answers the queries; `sorted` is the sorted index
// behind it, the same object unless `index` is a hybrid index.
template <typename T>
void
ExpectReverseLookups(const ScalarIndex<T>& index,
                     const ScalarIndexSort<T>& sorted,
                     const std::vector<T>& values,
                     const std::vector<bool>& valid) {
    if (::testing::Test::HasFailure()) {
        return;
    }
    for (size_t row = 0; row < valid.size(); ++row) {
        const auto value = index.Reverse_Lookup(row);
        ASSERT_EQ(value.has_value(), valid[row]) << row;
        if (valid[row]) {
            ASSERT_EQ(*value, values[row]) << row;
        }
        T output{};
        ASSERT_EQ(sorted.Reverse_Lookup(row, output), valid[row]) << row;
        if (valid[row]) {
            ASSERT_EQ(output, values[row]) << row;
        }
    }
}

// The sorted index that answers the queries of `index`.
template <typename T>
ScalarIndexSort<T>*
SortedIndexOf(IndexBase& index) {
    if (auto* hybrid = dynamic_cast<HybridScalarIndex<T>*>(&index)) {
        return dynamic_cast<ScalarIndexSort<T>*>(hybrid->internal_index_.get());
    }
    return dynamic_cast<ScalarIndexSort<T>*>(&index);
}

// The published map, validity, byte size and every query of an index over
// `values` and `valid` whose map is on the heap (`mapped` false) or mapped
// from the local files of `build_id`.
template <typename T>
void
ExpectSortedIndex(IndexBase& base,
                  const std::vector<T>& values,
                  const std::vector<bool>& valid,
                  bool mapped,
                  int64_t build_id) {
    auto* index = dynamic_cast<ScalarIndex<T>*>(&base);
    ASSERT_NE(index, nullptr);
    auto* sorted = SortedIndexOf<T>(base);
    ASSERT_NE(sorted, nullptr);
    const auto rows = valid.size();
    const auto valid_rows = CountValid(valid);
    if (mapped) {
        const auto dirs = MappedIndexDirs(build_id);
        ASSERT_EQ(dirs.size(), 1);
        ExpectCurrentMap(
            ReadMappedMap<T>(dirs.front(), rows, valid_rows), values, valid);
        EXPECT_EQ(sorted->ByteSize(), MappedByteSize<T>(rows, valid_rows));
    } else {
        ExpectCurrentMap(
            CaptureHeapMap<T>(*sorted, rows, valid_rows), values, valid);
        // Entries are reserved for the valid rows only.
        EXPECT_EQ(sorted->ByteSize(), HeapByteSize<T>(rows, valid_rows));
    }
    ExpectQueriesMatchBruteForce(*index, values, valid);
    ExpectReverseLookups(*index, *sorted, values, valid);
}

// The file of `built` carries IDX_TO_OFFSETS_EXACT, and loads of it with the
// map on the heap and mapped pass the checks of ExpectSortedIndex. A load
// publishes the map of a marked file unread, so the checks of the map read
// the map the builder wrote. `create` makes an empty index of the same kind.
template <typename T>
void
ExpectMarkedLoads(IndexBase& built,
                  const std::function<IndexBasePtr()>& create,
                  const std::vector<T>& values,
                  const std::vector<bool>& valid,
                  int64_t build_id) {
    auto* index = dynamic_cast<ScalarIndex<T>*>(&built);
    ASSERT_NE(index, nullptr);
    ASSERT_TRUE(IsMarked(*index));
    const auto files = built.UploadUnified({})->GetIndexFiles();
    for (bool mmap : {false, true}) {
        SCOPED_TRACE(mmap ? "mapped load" : "heap load");
        auto loaded = create();
        loaded->LoadUnified(LoadConfig(files, mmap));
        ExpectSortedIndex(*loaded, values, valid, mmap, build_id);
    }
    EXPECT_TRUE(MappedIndexDirs(build_id).empty());
}

// Build-time checks, then ExpectMarkedLoads.
template <typename T>
void
ExpectRoundTrips(IndexBase& built,
                 const std::function<IndexBasePtr()>& create,
                 const std::vector<T>& values,
                 const std::vector<bool>& valid,
                 int64_t build_id) {
    {
        SCOPED_TRACE("built");
        ExpectSortedIndex(built, values, valid, false, build_id);
    }
    ExpectMarkedLoads<T>(built, create, values, valid, build_id);
}

// `rows` JSON documents of which a quarter hold a number at /a; the others
// lack /a or hold a string there, so the cast to DOUBLE leaves them null.
// Values repeat and are spread over rows out of value order. Row 0 holds a
// number.
std::vector<FieldDataPtr>
SparseJsonChunks(size_t rows,
                 size_t distinct,
                 std::vector<double>& values,
                 std::vector<bool>& valid) {
    std::vector<Json> documents;
    for (size_t row = 0; row < rows; ++row) {
        std::string document;
        switch (row % 8) {
            case 0:
            case 5: {
                const double value =
                    static_cast<double>(row * 389 % rows % distinct) + 0.5;
                document = fmt::format(R"({{"a": {}}})", value);
                values.push_back(value);
                valid.push_back(true);
                break;
            }
            case 1:
            case 3:
            case 6:
                document = R"({"b": 1})";
                values.push_back(0);
                valid.push_back(false);
                break;
            default:
                document = R"({"a": "text"})";
                values.push_back(0);
                valid.push_back(false);
                break;
        }
        documents.emplace_back(simdjson::padded_string(document));
    }
    // Two batches, as several binlogs of a segment arrive.
    std::vector<FieldDataPtr> chunks;
    const auto split = documents.begin() + rows / 3;
    for (const auto& [first, last] : {std::make_pair(documents.begin(), split),
                                      std::make_pair(split, documents.end())}) {
        auto chunk = std::make_shared<FieldData<Json>>(DataType::JSON, false);
        chunk->add_json_data(std::vector<Json>(first, last));
        chunks.push_back(chunk);
    }
    return chunks;
}

void
ExpectJsonPathIndexMatchesBruteForce(const std::string& index_type,
                                     size_t distinct,
                                     int64_t build_id) {
    SortOffsetsStorage storage(fmt::format("sort_offsets_json_{}", build_id));
    const auto ctx = storage.Context(proto::schema::JSON, false, build_id);
    CreateIndexInfo info{};
    info.field_type = DataType::JSON;
    info.index_type = index_type;
    info.json_cast_type = JsonCastType::FromString("DOUBLE");
    info.json_path = "/a";
    const auto create = [&] {
        return IndexFactory::GetInstance().CreateJsonIndex(info, ctx);
    };

    std::vector<double> values;
    std::vector<bool> valid;
    const auto chunks = SparseJsonChunks(1000, distinct, values, valid);
    auto built = create();
    auto* index = dynamic_cast<ScalarIndex<double>*>(built.get());
    ASSERT_NE(index, nullptr);
    index->BuildWithFieldData(chunks);
    if (index_type == HYBRID_INDEX_TYPE) {
        auto* hybrid = dynamic_cast<HybridScalarIndex<double>*>(built.get());
        ASSERT_NE(hybrid, nullptr);
        ASSERT_EQ(hybrid->internal_index_type_, ScalarIndexType::STLSORT);
    }
    ExpectRoundTrips<double>(*built, create, values, valid, build_id);
}

TEST(ScalarIndexSortOffsetsTest, JsonPathSortIndexMatchesBruteForce) {
    ExpectJsonPathIndexMatchesBruteForce(ASCENDING_SORT, 37, 5729101);
}

// Enough distinct values that the hybrid index chooses the sorted index.
TEST(ScalarIndexSortOffsetsTest, JsonPathHybridSortIndexMatchesBruteForce) {
    ASSERT_GE(150, DEFAULT_HYBRID_INDEX_BITMAP_CARDINALITY_LIMIT);
    ExpectJsonPathIndexMatchesBruteForce(HYBRID_INDEX_TYPE, 150, 5729102);
}

std::vector<uint8_t>
PackValidity(const std::vector<bool>& valid, size_t offset) {
    std::vector<uint8_t> bits((offset + valid.size() + 7) / 8, 0);
    for (size_t i = 0; i < valid.size(); ++i) {
        if (valid[i]) {
            const auto bit = offset + i;
            bits[bit / 8] |= static_cast<uint8_t>(1u << (bit % 8));
        }
    }
    return bits;
}

// A nullable field filled by every producer of nullable numeric field data:
// an Arrow batch, four-argument fills with and without a bitmap, and the null
// and default rows of an added field.
TEST(ScalarIndexSortOffsetsTest, NullableFieldBatchesMatchBruteForce) {
    constexpr int64_t build_id = 5729103;
    SortOffsetsStorage storage("sort_offsets_nullable_batches");
    const auto ctx = storage.Context(proto::schema::Int64, true, build_id);
    constexpr size_t kRows = 1024;
    std::vector<int64_t> values;
    std::vector<bool> valid;
    std::vector<FieldDataPtr> chunks;
    const auto append = [&](bool is_valid, int64_t value) {
        values.push_back(is_valid ? value : 0);
        valid.push_back(is_valid);
    };
    const auto value_of = [](size_t row) {
        return static_cast<int64_t>(row * 389 % kRows % 37);
    };

    // An Arrow batch sliced past a leading null.
    {
        arrow::Int64Builder builder;
        ASSERT_TRUE(builder.AppendNull().ok());
        for (size_t i = 0; i < 400; ++i) {
            const auto row = values.size();
            if (row % 3 == 0) {
                ASSERT_TRUE(builder.AppendNull().ok());
                append(false, 0);
            } else {
                ASSERT_TRUE(builder.Append(value_of(row)).ok());
                append(true, value_of(row));
            }
        }
        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto chunk =
            storage::CreateFieldData(DataType::INT64, DataType::NONE, true);
        chunk->FillFieldData(array->Slice(1, 400));
        chunks.push_back(chunk);
    }
    // A four-argument fill from a bitmap that starts at bit 3.
    {
        std::vector<int64_t> batch;
        std::vector<bool> batch_valid;
        for (size_t i = 0; i < 300; ++i) {
            const auto row = values.size();
            const bool is_valid = row % 4 != 1;
            batch.push_back(is_valid ? value_of(row) : -7);
            batch_valid.push_back(is_valid);
            append(is_valid, value_of(row));
        }
        auto chunk =
            storage::CreateFieldData(DataType::INT64, DataType::NONE, true);
        chunk->FillFieldData(
            batch.data(), PackValidity(batch_valid, 3).data(), batch.size(), 3);
        chunks.push_back(chunk);
    }
    // An added field: null rows, then rows holding its default value.
    chunks.push_back(storage::CreateFieldDataFromDefaultValue(
        DataType::INT64, true, 100, std::nullopt));
    for (size_t i = 0; i < 100; ++i) {
        append(false, 0);
    }
    DefaultValueType default_value;
    default_value.set_long_data(42);
    chunks.push_back(storage::CreateFieldDataFromDefaultValue(
        DataType::INT64, true, 100, default_value));
    for (size_t i = 0; i < 100; ++i) {
        append(true, 42);
    }
    // Two four-argument fills into one batch, the second without a bitmap.
    {
        auto chunk =
            storage::CreateFieldData(DataType::INT64, DataType::NONE, true);
        std::vector<int64_t> batch;
        std::vector<bool> batch_valid;
        for (size_t i = 0; i < 62; ++i) {
            const auto row = values.size();
            const bool is_valid = row % 2 == 0;
            batch.push_back(value_of(row));
            batch_valid.push_back(is_valid);
            append(is_valid, value_of(row));
        }
        chunk->FillFieldData(
            batch.data(), PackValidity(batch_valid, 0).data(), batch.size(), 0);
        batch.clear();
        for (size_t i = 0; i < 62; ++i) {
            const auto row = values.size();
            batch.push_back(value_of(row));
            append(true, value_of(row));
        }
        chunk->FillFieldData(batch.data(), nullptr, batch.size(), 0);
        chunks.push_back(chunk);
    }
    ASSERT_EQ(values.size(), kRows);

    const auto create = [&]() -> IndexBasePtr {
        return std::make_unique<ScalarIndexSort<int64_t>>(ctx);
    };
    auto built = create();
    dynamic_cast<ScalarIndexSort<int64_t>&>(*built).BuildWithFieldData(chunks);
    ExpectRoundTrips<int64_t>(*built, create, values, valid, build_id);
}

// A nested index of a nullable ARRAY field whose elements can be null: each
// element is a row of the index, and a null row has no elements. Two batches.
TEST(ScalarIndexSortOffsetsTest, NestedElementsMatchBruteForce) {
    constexpr int64_t build_id = 5729104;
    SortOffsetsStorage storage("sort_offsets_nested");
    proto::schema::FieldSchema schema;
    schema.set_fieldid(kFieldId);
    schema.set_name("items[scores]");
    schema.set_data_type(proto::schema::DataType::Array);
    schema.set_element_type(proto::schema::DataType::Int64);
    schema.set_nullable(true);
    schema.set_element_nullable(true);
    const auto ctx = storage.Context(schema, build_id);
    const auto meta = FieldMeta::ParseFrom(schema);

    std::vector<int64_t> values;
    std::vector<bool> valid;
    std::vector<FieldDataPtr> chunks;
    size_t row = 0;
    for (size_t batch_rows : {200, 312}) {
        auto child = std::make_shared<arrow::Int64Builder>();
        arrow::ListBuilder list(
            arrow::default_memory_pool(), child, GetArrowDataType(meta));
        for (size_t i = 0; i < batch_rows; ++i, ++row) {
            if (row % 11 == 5) {
                ASSERT_TRUE(list.AppendNull().ok());
                continue;
            }
            ASSERT_TRUE(list.Append().ok());
            for (size_t j = 0; j < row % 5; ++j) {
                const auto element = values.size();
                if (element % 4 == 2) {
                    ASSERT_TRUE(child->AppendNull().ok());
                    values.push_back(0);
                    valid.push_back(false);
                } else {
                    const auto value =
                        static_cast<int64_t>(element * 389 % 1000 % 37);
                    ASSERT_TRUE(child->Append(value).ok());
                    values.push_back(value);
                    valid.push_back(true);
                }
            }
        }
        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(list.Finish(&array).ok());
        auto chunk = storage::CreateFieldData(DataType::ARRAY,
                                              DataType::NONE,
                                              true,
                                              1,
                                              0,
                                              meta.get_array_type_schema());
        chunk->FillFieldData(array);
        chunks.push_back(chunk);
    }

    const auto create = [&]() -> IndexBasePtr {
        return std::make_unique<ScalarIndexSort<int64_t>>(ctx, true);
    };
    auto built = create();
    auto& sorted = dynamic_cast<ScalarIndexSort<int64_t>&>(*built);
    sorted.BuildWithFieldData(chunks);
    ASSERT_TRUE(sorted.IsNestedIndex());
    {
        SCOPED_TRACE("built");
        // A nested build reserves an entry for every element, so its byte
        // size is not checked.
        ExpectCurrentMap(
            CaptureHeapMap<int64_t>(sorted, valid.size(), CountValid(valid)),
            values,
            valid);
        ExpectQueriesMatchBruteForce<int64_t>(sorted, values, valid);
        ExpectReverseLookups<int64_t>(sorted, sorted, values, valid);
    }
    ExpectMarkedLoads<int64_t>(*built, create, values, valid, build_id);
}

#ifdef __linux__
// Mappings of this process of files in the local directories of `build_id`,
// whose name contains `name`.
size_t
CountMappings(int64_t build_id, const std::string& name = "") {
    const auto dir =
        fmt::format("/{}/{}", INDEX_ROOT_PATH, IndexDirPrefix(build_id));
    std::ifstream maps("/proc/self/maps");
    std::string line;
    size_t count = 0;
    while (std::getline(maps, line)) {
        const auto at = line.find(dir);
        count += at != std::string::npos &&
                         line.find(name, at + dir.size()) != std::string::npos
                     ? 1
                     : 0;
    }
    return count;
}

// The opens and closes of one file in a directory, in order, read through
// inotify. A close arrives once the last descriptor or mapping of an open
// goes away, as "close_write" if that open allowed writing and
// "close_nowrite" otherwise.
class FileAccessLog {
 public:
    FileAccessLog(const std::string& dir, std::string name)
        : fd_(::inotify_init1(IN_NONBLOCK | IN_CLOEXEC)),
          name_(std::move(name)) {
        EXPECT_GE(fd_, 0) << std::strerror(errno);
        EXPECT_GE(
            ::inotify_add_watch(
                fd_, dir.c_str(), IN_OPEN | IN_CLOSE_WRITE | IN_CLOSE_NOWRITE),
            0)
            << std::strerror(errno);
    }

    ~FileAccessLog() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }

    FileAccessLog(const FileAccessLog&) = delete;
    FileAccessLog&
    operator=(const FileAccessLog&) = delete;

    // The events since the previous call.
    std::vector<std::string>
    Events() const {
        std::vector<std::string> events;
        alignas(inotify_event) char buffer[4096];
        ssize_t bytes = 0;
        while ((bytes = ::read(fd_, buffer, sizeof(buffer))) > 0) {
            for (ssize_t at = 0; at < bytes;) {
                const auto* event =
                    reinterpret_cast<const inotify_event*>(buffer + at);
                at += static_cast<ssize_t>(sizeof(inotify_event) + event->len);
                if (event->len == 0 || name_ != event->name) {
                    continue;
                }
                if (event->mask & IN_OPEN) {
                    events.emplace_back("open");
                }
                if (event->mask & IN_CLOSE_WRITE) {
                    events.emplace_back("close_write");
                }
                if (event->mask & IN_CLOSE_NOWRITE) {
                    events.emplace_back("close_nowrite");
                }
            }
        }
        return events;
    }

 private:
    int fd_;
    std::string name_;
};

// The local directory of the file manager constructed right before this call.
// File managers take directory generations in construction order; a wrong
// guess fails the caller's check that the mapped files are in it.
std::string
PreviousLocalIndexDir(const storage::FileManagerContext& ctx) {
    storage::DiskFileManagerImpl probe(ctx);
    const auto dir =
        std::filesystem::path(probe.GetLocalIndexObjectPrefix()).parent_path();
    const auto leaf = dir.filename().string();
    const auto at = leaf.rfind('_');
    const auto generation = std::stoull(leaf.substr(at + 1));
    return (dir.parent_path() /
            fmt::format("{}_{}", leaf.substr(0, at), generation - 1))
        .string();
}
#endif

// Maps written by builds before the fix. They left null rows at position 0.
// When field data under-reported its nulls, their offset loop also ran past
// the sorted entries and wrote positions at or past the index length over
// some rows, valid or null.
enum class PersistedMap {
    // As the current builder writes it: null rows hold -1.
    Current,
    NullsAtZero,
    // Null rows at positions inside and past the entries.
    NullsAnywhere,
    // Null rows at 0, and positions past the entries over some valid and
    // some null rows.
    Overrun,
};

std::vector<int32_t>
ShapeMap(const std::vector<int32_t>& current,
         const std::vector<bool>& valid,
         PersistedMap kind) {
    const auto index_length = static_cast<int32_t>(CountValid(valid));
    auto offsets = current;
    int32_t past_end = index_length;
    size_t valid_rows = 0;
    size_t null_rows = 0;
    for (size_t row = 0; row < offsets.size(); ++row) {
        if (valid[row]) {
            if (kind == PersistedMap::Overrun && valid_rows++ % 7 == 3) {
                offsets[row] = past_end++;
            }
            continue;
        }
        switch (kind) {
            case PersistedMap::Current:
                break;
            case PersistedMap::NullsAtZero:
                offsets[row] = 0;
                break;
            case PersistedMap::NullsAnywhere:
                offsets[row] = static_cast<int32_t>(
                    null_rows * 7 % static_cast<size_t>(index_length + 3));
                break;
            case PersistedMap::Overrun:
                offsets[row] = null_rows % 5 == 4 ? past_end++ : 0;
                break;
        }
        ++null_rows;
    }
    return offsets;
}

struct PersistedData {
    std::vector<int64_t> values;
    std::vector<bool> valid;
};

// 1024 rows of 37 values, shuffled so row order differs from value order;
// every fifth row is null, or every fifth row is valid.
PersistedData
MakePersistedData(bool majority_null) {
    constexpr size_t kRows = 1024;
    PersistedData data;
    for (size_t row = 0; row < kRows; ++row) {
        data.values.push_back(static_cast<int64_t>(row * 389 % kRows % 37));
        data.valid.push_back((row % 5 == 0) == majority_null);
    }
    return data;
}

std::unique_ptr<ScalarIndexSort<int64_t>>
BuildPersisted(const storage::FileManagerContext& ctx,
               const PersistedData& data) {
    auto valid = std::make_unique<bool[]>(data.valid.size());
    std::copy(data.valid.begin(), data.valid.end(), valid.get());
    auto index = std::make_unique<ScalarIndexSort<int64_t>>(ctx);
    index->Build(data.values.size(), data.values.data(), valid.get());
    return index;
}

// Load an artifact without IDX_TO_OFFSETS_EXACT whose persisted map has
// `kind`'s shape on the heap and mapped, and check what the load publishes,
// its accounting, its local files and every query.
void
ExpectPersistedMapLoad(PersistedMap kind, bool majority_null) {
    const int64_t build_id =
        5729110 + static_cast<int>(kind) * 2 + static_cast<int>(majority_null);
    SortOffsetsStorage storage(fmt::format("sort_offsets_load_{}", build_id));
    const auto ctx = storage.Context(proto::schema::Int64, true, build_id);
    const auto data = MakePersistedData(majority_null);
    const auto rows = data.valid.size();
    const auto valid_rows = CountValid(data.valid);
    auto built = BuildPersisted(ctx, data);
    const auto built_map = CaptureHeapMap<int64_t>(*built, rows, valid_rows);
    const auto current = CurrentOffsets(built_map.entries, rows);
    const auto persisted = ShapeMap(current, data.valid, kind);
    const auto files = UploadRewritten<int64_t>(
        *built, ctx, {{"idx_to_offsets", Bytes(persisted)}});
    // Only a map with a misplaced valid row is rebuilt, to the map of the
    // current builder. Readers mask null rows with validity, so a map whose
    // null rows hold positions is kept.
    const bool rebuilt = kind == PersistedMap::Overrun;

    for (bool mmap : {false, true}) {
        SCOPED_TRACE(mmap ? "mapped" : "heap");
        auto loaded = std::make_unique<ScalarIndexSort<int64_t>>(ctx);
#ifdef __linux__
        std::optional<FileAccessLog> log;
        std::string predicted_dir;
        if (mmap) {
            predicted_dir = PreviousLocalIndexDir(ctx);
            std::filesystem::create_directories(predicted_dir);
            log.emplace(predicted_dir, kMappedOffsets);
        }
#endif
        loaded->LoadUnified(LoadConfig(files, mmap));
#ifdef __linux__
        if (mmap) {
            // After the map is written, a map that needs no rebuild is opened
            // only by its published read-only mapping, which the check reads.
            // A rebuilt map is opened for writing once, after its checked
            // mapping is removed and before its published one is created.
            const std::vector<std::string> expected =
                rebuilt
                    ? std::vector<std::string>{"open",
                                               "close_write",
                                               "open",
                                               "close_nowrite",
                                               "open",
                                               "close_write",
                                               "open"}
                    : std::vector<std::string>{"open", "close_write", "open"};
            EXPECT_EQ(log->Events(), expected);
        }
#endif

        PublishedMap<int64_t> published;
        std::filesystem::path dir;
        if (mmap) {
            const auto dirs = MappedIndexDirs(build_id);
            ASSERT_EQ(dirs.size(), 1);
            dir = dirs.front();
#ifdef __linux__
            ASSERT_TRUE(std::filesystem::equivalent(dir, predicted_dir));
#endif
            published = ReadMappedMap<int64_t>(dir, rows, valid_rows);
            std::vector<std::string> names;
            for (const auto& entry : std::filesystem::directory_iterator(dir)) {
                names.push_back(entry.path().filename().string());
            }
            std::sort(names.begin(), names.end());
            EXPECT_EQ(
                names,
                (std::vector<std::string>{kMappedEntries, kMappedOffsets}));
#ifdef __linux__
            EXPECT_EQ(CountMappings(build_id, kMappedEntries), 1);
            EXPECT_EQ(CountMappings(build_id, kMappedOffsets), 1);
#endif
        } else {
            published = CaptureHeapMap<int64_t>(*loaded, rows, valid_rows);
        }
        ASSERT_EQ(published.entries.size(), built_map.entries.size());
        for (size_t i = 0; i < published.entries.size(); ++i) {
            ASSERT_EQ(published.entries[i].idx_, built_map.entries[i].idx_);
            ASSERT_EQ(published.entries[i].a_, built_map.entries[i].a_);
        }
        ExpectOffsets(published.offsets, rebuilt ? current : persisted);
        ExpectValidity(loaded->IsNotNull(), data.valid, false, "IsNotNull");
        // A rebuild reuses the buffer or file of the persisted map.
        EXPECT_EQ(loaded->ByteSize(),
                  mmap ? MappedByteSize<int64_t>(rows, valid_rows)
                       : HeapByteSize<int64_t>(rows, valid_rows));

        ExpectQueriesMatchBruteForce<int64_t>(*loaded, data.values, data.valid);
        ExpectReverseLookups<int64_t>(
            *loaded, *loaded, data.values, data.valid);

#ifdef __linux__
        if (log) {
            // Drop the events of the reads of the mapped files above.
            log->Events();
        }
#endif
        loaded.reset();
        if (mmap) {
            EXPECT_FALSE(std::filesystem::exists(dir / kMappedEntries));
            EXPECT_FALSE(std::filesystem::exists(dir / kMappedOffsets));
#ifdef __linux__
            EXPECT_EQ(CountMappings(build_id), 0);
            // Destruction releases the published mapping.
            EXPECT_EQ(log->Events(), std::vector<std::string>{"close_nowrite"});
#endif
        }
    }
}

TEST(ScalarIndexSortOffsetsTest, CurrentMapLoadsAsPersisted) {
    for (bool majority_null : {false, true}) {
        SCOPED_TRACE(majority_null ? "majority null" : "minority null");
        ExpectPersistedMapLoad(PersistedMap::Current, majority_null);
    }
}

TEST(ScalarIndexSortOffsetsTest, NullRowsAtZeroLoadAsPersisted) {
    for (bool majority_null : {false, true}) {
        SCOPED_TRACE(majority_null ? "majority null" : "minority null");
        ExpectPersistedMapLoad(PersistedMap::NullsAtZero, majority_null);
    }
}

TEST(ScalarIndexSortOffsetsTest, NullRowsAtAnyPositionLoadAsPersisted) {
    for (bool majority_null : {false, true}) {
        SCOPED_TRACE(majority_null ? "majority null" : "minority null");
        ExpectPersistedMapLoad(PersistedMap::NullsAnywhere, majority_null);
    }
}

TEST(ScalarIndexSortOffsetsTest, OverrunMapIsRebuiltOnLoad) {
    for (bool majority_null : {false, true}) {
        SCOPED_TRACE(majority_null ? "majority null" : "minority null");
        ExpectPersistedMapLoad(PersistedMap::Overrun, majority_null);
    }
}

// Builds before the fix misplace positions only when a null row exists, so a
// map without null rows is published without being read. No builder writes
// the map below, a valid row past the entries; it is published as persisted,
// which shows the load did not read it.
TEST(ScalarIndexSortOffsetsTest, AllValidMapIsPublishedUnread) {
    constexpr int64_t build_id = 5729120;
    SortOffsetsStorage storage("sort_offsets_all_valid");
    const auto ctx = storage.Context(proto::schema::Int64, true, build_id);
    PersistedData data;
    for (size_t row = 0; row < 100; ++row) {
        data.values.push_back(static_cast<int64_t>(row * 7 % 100));
        data.valid.push_back(true);
    }
    auto built = BuildPersisted(ctx, data);
    const auto built_map = CaptureHeapMap<int64_t>(*built, 100, 100);
    auto persisted = CurrentOffsets(built_map.entries, 100);
    persisted[5] = 101;
    const auto files = UploadRewritten<int64_t>(
        *built, ctx, {{"idx_to_offsets", Bytes(persisted)}});
    for (bool mmap : {false, true}) {
        SCOPED_TRACE(mmap ? "mapped" : "heap");
        auto loaded = std::make_unique<ScalarIndexSort<int64_t>>(ctx);
#ifdef __linux__
        std::optional<FileAccessLog> log;
        if (mmap) {
            const auto dir = PreviousLocalIndexDir(ctx);
            std::filesystem::create_directories(dir);
            log.emplace(dir, kMappedOffsets);
        }
#endif
        loaded->LoadUnified(LoadConfig(files, mmap));
#ifdef __linux__
        if (mmap) {
            EXPECT_EQ(
                log->Events(),
                (std::vector<std::string>{"open", "close_write", "open"}));
        }
#endif
        PublishedMap<int64_t> published;
        if (mmap) {
            const auto dirs = MappedIndexDirs(build_id);
            ASSERT_EQ(dirs.size(), 1);
            published = ReadMappedMap<int64_t>(dirs.front(), 100, 100);
        } else {
            published = CaptureHeapMap<int64_t>(*loaded, 100, 100);
        }
        ExpectOffsets(published.offsets, persisted);
        ExpectValidity(loaded->IsNotNull(), data.valid, false, "IsNotNull");
    }
}

// The map of a file that carries IDX_TO_OFFSETS_EXACT is published without
// being read. The map below places valid rows past the entries, which no
// builder writes. Without the key the load finds them and rebuilds the map;
// with the key it publishes the map as persisted, which shows the load did not
// read it.
TEST(ScalarIndexSortOffsetsTest, MarkedMapIsPublishedUnread) {
    constexpr int64_t build_id = 5729121;
    SortOffsetsStorage storage("sort_offsets_marked");
    const auto ctx = storage.Context(proto::schema::Int64, true, build_id);
    const auto data = MakePersistedData(false);
    const auto rows = data.valid.size();
    const auto valid_rows = CountValid(data.valid);
    auto built = BuildPersisted(ctx, data);
    const auto built_map = CaptureHeapMap<int64_t>(*built, rows, valid_rows);
    const auto current = CurrentOffsets(built_map.entries, rows);
    const auto persisted = ShapeMap(current, data.valid, PersistedMap::Overrun);
    for (bool marked : {false, true}) {
        SCOPED_TRACE(marked ? "marked" : "unmarked");
        const auto files = UploadRewritten<int64_t>(
            *built, ctx, {{"idx_to_offsets", Bytes(persisted)}}, marked);
        for (bool mmap : {false, true}) {
            SCOPED_TRACE(mmap ? "mapped" : "heap");
            auto loaded = std::make_unique<ScalarIndexSort<int64_t>>(ctx);
#ifdef __linux__
            std::optional<FileAccessLog> log;
            if (mmap && marked) {
                const auto dir = PreviousLocalIndexDir(ctx);
                std::filesystem::create_directories(dir);
                log.emplace(dir, kMappedOffsets);
            }
#endif
            loaded->LoadUnified(LoadConfig(files, mmap));
#ifdef __linux__
            if (log) {
                // Staged, then mapped read-only; never opened for writing.
                EXPECT_EQ(
                    log->Events(),
                    (std::vector<std::string>{"open", "close_write", "open"}));
            }
#endif
            PublishedMap<int64_t> published;
            if (mmap) {
                const auto dirs = MappedIndexDirs(build_id);
                ASSERT_EQ(dirs.size(), 1);
                published =
                    ReadMappedMap<int64_t>(dirs.front(), rows, valid_rows);
            } else {
                published = CaptureHeapMap<int64_t>(*loaded, rows, valid_rows);
            }
            ExpectOffsets(published.offsets, marked ? persisted : current);
            ExpectValidity(loaded->IsNotNull(), data.valid, false, "IsNotNull");
        }
    }
}

// An index writes IDX_TO_OFFSETS_EXACT only for a map it filled from its
// entries, and only when its entries are on the heap. A map loaded as
// persisted is written without it, even when its file carried it.
TEST(ScalarIndexSortOffsetsTest, OnlyMapsFilledFromEntriesAreMarked) {
    constexpr int64_t build_id = 5729122;
    SortOffsetsStorage storage("sort_offsets_marks");
    const auto ctx = storage.Context(proto::schema::Int64, true, build_id);
    const auto data = MakePersistedData(false);
    const auto rows = data.valid.size();
    auto built = BuildPersisted(ctx, data);
    EXPECT_TRUE(IsMarked(*built));
    const auto current = CurrentOffsets(
        CaptureHeapMap<int64_t>(*built, rows, CountValid(data.valid)).entries,
        rows);
    const auto marks_after_load = [&](const std::vector<std::string>& files) {
        ScalarIndexSort<int64_t> loaded(ctx);
        loaded.LoadUnified(LoadConfig(files, false));
        return IsMarked(loaded);
    };

    for (bool mmap : {false, true}) {
        SCOPED_TRACE(mmap ? "mapped legacy binary set"
                          : "legacy binary set on the heap");
        // The map is computed on the heap either way. A mapped index writes
        // no entries, so its file must not claim positions in them.
        ScalarIndexSort<int64_t> loaded(ctx);
        loaded.Load(built->Serialize({}), LoadConfig({}, mmap));
        EXPECT_EQ(IsMarked(loaded), !mmap);
    }
    EXPECT_TRUE(marks_after_load(UploadRewritten<int64_t>(
        *built,
        ctx,
        {{"idx_to_offsets", std::nullopt}, {"valid_bitset", std::nullopt}})))
        << "computed from the entries";
    EXPECT_TRUE(marks_after_load(UploadRewritten<int64_t>(
        *built,
        ctx,
        {{"idx_to_offsets",
          Bytes(ShapeMap(current, data.valid, PersistedMap::Overrun))}})))
        << "rebuilt from the entries";
    EXPECT_FALSE(marks_after_load(UploadRewritten<int64_t>(*built, ctx, {})))
        << "checked and kept as persisted";
    EXPECT_FALSE(
        marks_after_load(UploadRewritten<int64_t>(*built, ctx, {}, true)))
        << "published unread";
}

template <typename Load>
void
ExpectDataFormatBroken(Load&& load) {
    try {
        load();
        ADD_FAILURE() << "the load accepted an entry outside the rows";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken)
            << error.what();
    }
}

// A persisted entry that names a row outside the rows is a corrupt file on
// every path that fills the map from the entries, and a failed load leaves no
// map file or mapping behind.
TEST(ScalarIndexSortOffsetsTest, EntryOutsideRowsIsDataFormatBroken) {
    constexpr int64_t build_id = 5729130;
    SortOffsetsStorage storage("sort_offsets_entry_outside_rows");
    const auto ctx = storage.Context(proto::schema::Int64, true, build_id);
    const auto data = MakePersistedData(false);
    const auto rows = data.valid.size();
    const auto valid_rows = CountValid(data.valid);
    auto built = BuildPersisted(ctx, data);
    const auto built_map = CaptureHeapMap<int64_t>(*built, rows, valid_rows);
    const auto current = CurrentOffsets(built_map.entries, rows);

    for (int32_t outside : {-1, std::numeric_limits<int32_t>::max()}) {
        SCOPED_TRACE(outside);
        auto entries = built_map.entries;
        entries[7].idx_ = outside;
        const auto entry_bytes = Bytes(entries);

        // A misplaced valid row makes the load rebuild the map from the
        // entries.
        {
            SCOPED_TRACE("rebuild");
            const auto files = UploadRewritten<int64_t>(
                *built,
                ctx,
                {{"index_data", entry_bytes},
                 {"idx_to_offsets",
                  Bytes(
                      ShapeMap(current, data.valid, PersistedMap::Overrun))}});
            for (bool mmap : {false, true}) {
                SCOPED_TRACE(mmap ? "mapped" : "heap");
                ScalarIndexSort<int64_t> loaded(ctx);
                ExpectDataFormatBroken(
                    [&] { loaded.LoadUnified(LoadConfig(files, mmap)); });
                EXPECT_TRUE(MappedIndexDirs(build_id).empty());
#ifdef __linux__
                EXPECT_EQ(CountMappings(build_id, kMappedOffsets), 0);
#endif
            }
        }
        // Without a persisted map, the load computes it from the entries.
        {
            SCOPED_TRACE("no persisted map");
            const auto files =
                UploadRewritten<int64_t>(*built,
                                         ctx,
                                         {{"index_data", entry_bytes},
                                          {"idx_to_offsets", std::nullopt},
                                          {"valid_bitset", std::nullopt}});
            for (bool mmap : {false, true}) {
                SCOPED_TRACE(mmap ? "mapped" : "heap");
                ScalarIndexSort<int64_t> loaded(ctx);
                ExpectDataFormatBroken(
                    [&] { loaded.LoadUnified(LoadConfig(files, mmap)); });
            }
        }
        // A legacy binary set always computes the map from the entries.
        {
            SCOPED_TRACE("legacy");
            auto binary_set = built->Serialize({});
            auto index_data = binary_set.GetByName("index_data");
            ASSERT_NE(index_data, nullptr);
            ASSERT_EQ(static_cast<size_t>(index_data->size),
                      entry_bytes.size());
            std::memcpy(
                index_data->data.get(), entry_bytes.data(), entry_bytes.size());
            for (bool mmap : {false, true}) {
                SCOPED_TRACE(mmap ? "mapped" : "heap");
                ScalarIndexSort<int64_t> loaded(ctx);
                ExpectDataFormatBroken(
                    [&] { loaded.Load(binary_set, LoadConfig({}, mmap)); });
            }
        }
    }
}

// Expect `run` to fail with the cancellation error raised at `operation`.
template <typename Run>
void
ExpectCancelledAt(std::string_view operation, Run&& run) {
    try {
        run();
        ADD_FAILURE() << "not cancelled at " << operation;
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel)
            << error.what();
        EXPECT_NE(std::string_view(error.what()).find(operation),
                  std::string_view::npos)
            << error.what();
    }
}

// The passes over the map check their token once per chunk of rows, before
// they read or write the chunk, and give the result of one pass over every
// row across chunk boundaries.
TEST(ScalarIndexSortOffsetsTest, RowPositionPassesCheckCancellation) {
    constexpr size_t kChunk = detail::kRowsPerCancellationCheck;
    constexpr size_t kRows = 2 * kChunk + 77;
    std::vector<IndexStructure<int64_t>> entries;
    TargetBitmap validity(kRows, false);
    for (size_t row = 0; row < kRows; ++row) {
        if (row % 3 != 1) {
            entries.emplace_back(static_cast<int64_t>(row * 389 % 1000), row);
            validity.set(row);
        }
    }
    std::sort(entries.begin(), entries.end());
    const auto index_length = entries.size();

    std::vector<int32_t> offsets(kRows, 7);
    TargetBitmap filled(kRows, false);
    detail::FillRowPositions(entries.data(),
                             entries.size(),
                             kRows,
                             offsets.data(),
                             &filled,
                             ErrorCode::UnexpectedError,
                             folly::CancellationToken());
    ExpectOffsets(offsets, CurrentOffsets(entries, kRows));
    size_t differ = 0;
    for (size_t row = 0; row < kRows; ++row) {
        differ += bool(filled[row]) != bool(validity[row]) ? 1 : 0;
    }
    EXPECT_EQ(differ, 0);
    EXPECT_EQ(detail::CountMisplacedValidRows(
                  offsets.data(), validity, index_length, {}),
              0);

    // Rows on both sides of each chunk boundary, and the last row, hold
    // positions outside the entries; only the valid ones count.
    auto misplaced = offsets;
    size_t expected = 0;
    size_t written = 0;
    for (size_t row : {size_t{0},
                       kChunk - 2,
                       kChunk - 1,
                       kChunk,
                       kChunk + 1,
                       2 * kChunk - 1,
                       2 * kChunk,
                       2 * kChunk + 1,
                       kRows - 1}) {
        const int32_t outside[] = {-1,
                                   static_cast<int32_t>(index_length),
                                   std::numeric_limits<int32_t>::max()};
        misplaced[row] = outside[written++ % 3];
        expected += validity[row] ? 1 : 0;
    }
    ASSERT_GT(expected, 0);
    ASSERT_LT(expected, written);
    EXPECT_EQ(detail::CountMisplacedValidRows(
                  misplaced.data(), validity, index_length, {}),
              expected);

    folly::CancellationSource cancel;
    cancel.requestCancellation();
    ExpectCancelledAt("check sorted row positions", [&] {
        detail::CountMisplacedValidRows(
            misplaced.data(), validity, index_length, cancel.getToken());
    });
    std::vector<int32_t> untouched(kRows, 7);
    TargetBitmap unmarked(kRows, false);
    ExpectCancelledAt("fill sorted row positions", [&] {
        detail::FillRowPositions(entries.data(),
                                 entries.size(),
                                 kRows,
                                 untouched.data(),
                                 &unmarked,
                                 ErrorCode::DataFormatBroken,
                                 cancel.getToken());
    });
    EXPECT_TRUE(std::all_of(
        untouched.begin(), untouched.end(), [](int32_t v) { return v == 7; }));
    EXPECT_EQ(unmarked.count(), 0);
}

// Requests cancellation when the sorted index logs that it rebuilds a map,
// after the map was checked and before it is written.
class CancelOnRowPositionsRebuild final : public google::LogSink {
 public:
    explicit CancelOnRowPositionsRebuild(folly::CancellationSource cancel)
        : cancel_(std::move(cancel)) {
    }

    void
    send(google::LogSeverity,
         const char*,
         const char*,
         int,
         const std::tm*,
         const char* message,
         size_t length) override {
        if (std::string_view(message, length)
                .find("rebuilding row positions") != std::string_view::npos) {
            cancel_.requestCancellation();
        }
    }

 private:
    folly::CancellationSource cancel_;
};

// The token of the load's op context reaches the check of a persisted map. A
// load cancelled once the check found misplaced valid rows fails before the
// map is written: a mapped map is never opened for writing, and the failed
// load leaves no file or mapping behind.
TEST(ScalarIndexSortOffsetsTest, LoadCancelledAtRebuildWritesNoMap) {
    constexpr int64_t build_id = 5729140;
    SortOffsetsStorage storage("sort_offsets_cancelled_rebuild");
    const auto ctx = storage.Context(proto::schema::Int64, true, build_id);
    const auto data = MakePersistedData(false);
    const auto rows = data.valid.size();
    const auto valid_rows = CountValid(data.valid);
    auto built = BuildPersisted(ctx, data);
    const auto built_map = CaptureHeapMap<int64_t>(*built, rows, valid_rows);
    const auto persisted = ShapeMap(CurrentOffsets(built_map.entries, rows),
                                    data.valid,
                                    PersistedMap::Overrun);
    const auto files = UploadRewritten<int64_t>(
        *built, ctx, {{"idx_to_offsets", Bytes(persisted)}});

    for (bool mmap : {false, true}) {
        SCOPED_TRACE(mmap ? "mapped" : "heap");
        folly::CancellationSource cancel;
        OpContext op_ctx(cancel.getToken());
        CancelOnRowPositionsRebuild sink(cancel);
        google::AddLogSink(&sink);
        auto remove_sink =
            folly::makeGuard([&] { google::RemoveLogSink(&sink); });
        auto loaded = std::make_unique<ScalarIndexSort<int64_t>>(ctx);
#ifdef __linux__
        std::optional<FileAccessLog> log;
        if (mmap) {
            const auto dir = PreviousLocalIndexDir(ctx);
            std::filesystem::create_directories(dir);
            log.emplace(dir, kMappedOffsets);
        }
#endif
        ExpectCancelledAt("rebuild sorted row positions", [&] {
            loaded->LoadUnified(LoadConfig(files, mmap), &op_ctx);
        });
        EXPECT_TRUE(cancel.isCancellationRequested());
        loaded.reset();
        EXPECT_TRUE(MappedIndexDirs(build_id).empty());
#ifdef __linux__
        if (mmap) {
            EXPECT_EQ(CountMappings(build_id), 0);
            // Staged, mapped read-only for the check, and released when the
            // failed index is destroyed.
            EXPECT_EQ(log->Events(),
                      (std::vector<std::string>{
                          "open", "close_write", "open", "close_nowrite"}));
        }
#endif
    }
}

}  // namespace
}  // namespace milvus::index
