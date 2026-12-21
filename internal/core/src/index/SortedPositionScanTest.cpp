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

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/Types.h"
#include "fmt/core.h"
#include "index/Meta.h"
#include "index/ScalarIndexSort.h"
#include "index/StringIndexSort.h"
#include "milvus-storage/filesystem/fs.h"
#include "pb/common.pb.h"
#include "pb/schema.pb.h"
#include "storage/ChunkManager.h"
#include "storage/FileManager.h"
#include "storage/Util.h"
#include "test_utils/Constants.h"

namespace milvus::index {
namespace {

struct PositionScanFixture {
    PositionScanFixture(const std::string& name, proto::schema::DataType type)
        : root_path(TestLocalPath + "/" + name) {
        std::filesystem::remove_all(root_path);
        storage::StorageConfig storage_config;
        storage_config.storage_type = "local";
        storage_config.root_path = root_path;
        chunk_manager = storage::CreateChunkManager(storage_config);
        fs = storage::InitArrowFileSystem(storage_config);
        field_schema.set_data_type(type);
        field_meta = storage::FieldDataMeta{1, 2, 3, 101, field_schema};
        index_meta = storage::IndexMeta{3, 101, 1000, 10000};
        ctx = storage::FileManagerContext(
            field_meta, index_meta, chunk_manager, fs);
    }

    ~PositionScanFixture() {
        std::filesystem::remove_all(root_path);
    }

    std::string root_path;
    proto::schema::FieldSchema field_schema;
    storage::FieldDataMeta field_meta;
    storage::IndexMeta index_meta;
    storage::ChunkManagerPtr chunk_manager;
    milvus_storage::ArrowFileSystemPtr fs;
    storage::FileManagerContext ctx;
};

// Range, IN and NOT IN choose between writing matched rows and scanning the
// row -> position map by how many rows they would write. Cover selectivities
// on both sides of that choice, with one matched position range and several,
// with and without nulls, against brute force. Null rows of some builds map
// to position 0, so the scan must not report them.
template <typename T, typename Index>
void
ExpectComparisonsMatchScan(Index& index,
                           const std::vector<T>& rows,
                           const std::vector<bool>& valid,
                           const std::vector<T>& pivots,
                           const std::vector<std::vector<T>>& sets) {
    const auto expect = [&](const TargetBitmap& actual, auto hit) {
        ASSERT_EQ(actual.size(), rows.size());
        for (size_t row = 0; row < rows.size(); ++row) {
            ASSERT_EQ(actual[row], valid[row] && hit(rows[row])) << row;
        }
    };
    const auto expect_membership = [&](const std::vector<T>& set) {
        const auto hit = [&](const T& value) {
            return std::find(set.begin(), set.end(), value) != set.end();
        };
        const auto* values = set.empty() ? nullptr : set.data();
        expect(index.In(set.size(), values), hit);
        expect(index.NotIn(set.size(), values),
               [&](const T& value) { return !hit(value); });
    };
    for (size_t i = 0; i < pivots.size(); ++i) {
        SCOPED_TRACE("membership=" + std::to_string(i));
        // One value, a prefix of the pivots, and every other pivot from i
        // on: one position range or several, narrow or wide.
        expect_membership({pivots[i]});
        expect_membership(
            std::vector<T>(pivots.begin(), pivots.begin() + i + 1));
        std::vector<T> alternate;
        for (size_t j = i; j < pivots.size(); j += 2) {
            alternate.push_back(pivots[j]);
        }
        expect_membership(alternate);
    }
    for (size_t i = 0; i < sets.size(); ++i) {
        SCOPED_TRACE("set=" + std::to_string(i));
        expect_membership(sets[i]);
    }
    const std::vector<
        std::pair<OpType, std::function<bool(const T&, const T&)>>>
        ops{{OpType::LessThan, std::less<T>()},
            {OpType::LessEqual, std::less_equal<T>()},
            {OpType::GreaterThan, std::greater<T>()},
            {OpType::GreaterEqual, std::greater_equal<T>()}};
    for (size_t i = 0; i < pivots.size(); ++i) {
        const auto& pivot = pivots[i];
        for (const auto& [op, compare] : ops) {
            SCOPED_TRACE("pivot=" + std::to_string(i) +
                         " op=" + std::to_string(static_cast<int>(op)));
            expect(index.Range(pivot, op),
                   [&](const T& value) { return compare(value, pivot); });
        }
        for (size_t j = i; j < pivots.size(); ++j) {
            const auto& hi = pivots[j];
            for (bool lo_inc : {false, true}) {
                for (bool hi_inc : {false, true}) {
                    SCOPED_TRACE("range=" + std::to_string(i) + "," +
                                 std::to_string(j));
                    expect(
                        index.Range(pivot, lo_inc, hi, hi_inc),
                        [&](const T& value) {
                            return (lo_inc ? pivot <= value : pivot < value) &&
                                   (hi_inc ? value <= hi : value < hi);
                        });
                }
            }
        }
    }
}

// Runs the sweep on a built index, then on unified (persisted row map) and
// legacy (rebuilt row map) reloads, in memory and mmap.
template <typename T, typename Index>
void
ExpectAllLayoutsMatchScan(const PositionScanFixture& fixture,
                          const std::vector<T>& rows,
                          const std::vector<T>& pivots,
                          const std::vector<std::vector<T>>& sets) {
    for (bool with_nulls : {false, true}) {
        SCOPED_TRACE(with_nulls ? "nulls" : "no nulls");
        std::vector<bool> valid(rows.size(), true);
        auto valid_data = std::make_unique<bool[]>(rows.size());
        for (size_t row = 0; row < rows.size(); ++row) {
            valid[row] = !with_nulls || row % 5 != 0;
            valid_data[row] = valid[row];
        }
        Index built(fixture.ctx);
        built.Build(rows.size(), rows.data(), valid_data.get());
        {
            SCOPED_TRACE("built");
            ExpectComparisonsMatchScan(built, rows, valid, pivots, sets);
        }
        const auto stats = built.UploadUnified({});
        for (bool mmap : {false, true}) {
            SCOPED_TRACE(mmap ? "mmap" : "memory");
            Config config;
            config[ENABLE_MMAP] = mmap;
            if (mmap) {
                config[MMAP_FILE_PATH] = fixture.root_path + "/mmap/scan";
            }
            config[milvus::LOAD_PRIORITY] = proto::common::LoadPriority::HIGH;
            config[INDEX_FILES] = stats->GetIndexFiles();
            {
                SCOPED_TRACE("unified");
                Index loaded(fixture.ctx);
                loaded.LoadUnified(config);
                ExpectComparisonsMatchScan(loaded, rows, valid, pivots, sets);
            }
            {
                SCOPED_TRACE("legacy");
                Index legacy(fixture.ctx);
                legacy.Load(built.Serialize({}), config);
                ExpectComparisonsMatchScan(legacy, rows, valid, pivots, sets);
            }
        }
    }
}

TEST(SortedPositionScanTest, ComparisonsMatchScanAtEverySelectivity) {
    PositionScanFixture int_fixture("sorted_position_scan_int64",
                                    proto::schema::DataType::Int64);
    PositionScanFixture string_fixture("sorted_position_scan_varchar",
                                       proto::schema::DataType::VarChar);
    constexpr size_t kRows = 1024;
    for (size_t distinct : {size_t{4}, size_t{37}, kRows}) {
        SCOPED_TRACE("distinct=" + std::to_string(distinct));
        std::vector<int64_t> integers;
        std::vector<std::string> strings;
        for (size_t row = 0; row < kRows; ++row) {
            // Shuffle values across rows so row order differs from value
            // order.
            const auto value = (row * 389) % kRows % distinct;
            integers.push_back(static_cast<int64_t>(value));
            strings.push_back(fmt::format("v{:05}", value));
        }
        std::vector<int64_t> integer_pivots;
        std::vector<std::string> string_pivots;
        for (size_t percent : {0, 1, 3, 5, 10, 30, 50, 70, 90, 97, 100}) {
            const auto value = distinct * percent / 100;
            integer_pivots.push_back(static_cast<int64_t>(value));
            string_pivots.push_back(fmt::format("v{:05}", value));
        }
        integer_pivots.push_back(-1);
        string_pivots.push_back("a");
        string_pivots.push_back("w");
        // IN sets over the value domain: adjacent values merge into one
        // position range, values with gaps between them do not. Each takes
        // the first `percent` of the domain, plus a missing value.
        std::vector<std::vector<int64_t>> integer_sets{{}};
        std::vector<std::vector<std::string>> string_sets{{}};
        for (size_t percent : {1, 10, 30, 50, 90, 100}) {
            const auto limit = distinct * percent / 100;
            for (size_t step : {1, 2, 3}) {
                integer_sets.emplace_back(1, -1);
                string_sets.emplace_back(1, "a");
                for (size_t value = 0; value < limit; value += step) {
                    integer_sets.back().push_back(static_cast<int64_t>(value));
                    string_sets.back().push_back(fmt::format("v{:05}", value));
                }
            }
        }
        ExpectAllLayoutsMatchScan<int64_t, ScalarIndexSort<int64_t>>(
            int_fixture, integers, integer_pivots, integer_sets);
        ExpectAllLayoutsMatchScan<std::string, StringIndexSort>(
            string_fixture, strings, string_pivots, string_sets);
    }
}

}  // namespace
}  // namespace milvus::index
