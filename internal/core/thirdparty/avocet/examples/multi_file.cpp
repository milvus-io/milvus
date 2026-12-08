// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

// Run "multi_file write DIR" and "multi_file query DIR" in separate processes.
// See docs/example.md for the input, file layout and expected hits.
#include <arrow/api.h>
#include <folly/hash/Checksum.h>
#include <nlohmann/json.hpp>

#include <algorithm>
#include <array>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "avocet/inverted_index.h"
#include "avocet/inverted/multi_file.h"
#include "filemanager/impl/LocalInputStream.h"
#include "filemanager/impl/LocalOutputStream.h"
#include "support/runtime.h"

namespace {
namespace fs = std::filesystem;
using Key = int64_t;
using Index = avocet::InvertedIndex<Key>;
using Json = nlohmann::json;
constexpr size_t kRows = 1024;

// File names belong to the application. Avocet supplies the logical names.
const std::map<std::string, std::string> kFiles{
    {"index_directory", "index.dir"},
    {"dictionary", "index.dict"},
    {"postings", "index.pst"},
};

// Read back the newly closed file once at write time. A streaming writer
// can instead update the CRC as it writes each chunk.
Json
Describe(const fs::path& path) {
    milvus::LocalInputStream input(path.string());
    std::array<uint8_t, 64 * 1024> buffer;
    uint32_t crc = ~0u;
    for (size_t pos = 0; pos < input.Size();) {
        const auto n = std::min(buffer.size(), input.Size() - pos);
        if (input.ReadAt(buffer.data(), pos, n) != n)
            throw std::ios_base::failure("short read computing CRC-32C");
        crc = folly::crc32c(buffer.data(), n, crc);
        pos += n;
    }
    return {{"length", input.Size()}, {"crc32c", ~crc}};
}

bool
Write(const fs::path& dir) {
    arrow::Int64Builder values;
    if (!values.AppendValues({7, 42, 7, 9}).ok())
        return false;
    // Add distinct keys without changing the matches in the first four rows.
    for (size_t row = 4; row < kRows; ++row) {
        if (!values.Append(static_cast<Key>(100 + row)).ok())
            return false;
    }
    auto rows = values.Finish().ValueOrDie();
    auto builder = Index::Builder::Create({.row_count = kRows}).value();
    builder->AddRows(*rows, nullptr).value();
    auto built = std::move(*builder).Finish(nullptr).value();

    if (!fs::create_directory(dir)) {
        std::cerr << "Choose a new directory for each build.\n";
        return false;
    }
    Json catalog;
    auto write = [&](std::string_view name,
                     const avocet::inverted::FileProducer& produce) {
        const std::string key(name);
        const auto path = dir / kFiles.at(key);
        milvus::LocalOutputStream output(path.string());
        produce(output);
        output.Close();
        catalog["components"][key] = Describe(path);
    };
    avocet::inverted::WriteFiles(*built, write, nullptr).value();
    catalog["properties"] = avocet::inverted::GetFileMetadata(*built).value();

    // Readers only discover completed builds through the final catalog.
    std::ofstream out;
    out.exceptions(std::ios::failbit | std::ios::badbit);
    out.open(dir / "index.json.tmp");
    out << catalog.dump(2) << '\n';
    out.close();
    fs::rename(dir / "index.json.tmp", dir / "index.json");
    return true;
}

bool
Query(const fs::path& dir) {
    std::ifstream in(dir / "index.json");
    if (!in) {
        std::cerr << "Cannot open index.json.\n";
        return false;
    }
    const auto catalog = Json::parse(in);
    auto metadata = catalog.at("properties").get<avocet::Properties>();
    const avocet::LoadConfig config{};
    [[maybe_unused]] auto usage =
        Index::EstimateResources(metadata, config).value();

    auto read = [&](std::string_view logical_name)
        -> std::optional<avocet::inverted::FileRange> {
        const auto& files = catalog.at("components");
        const std::string name(logical_name);
        if (!files.contains(name))
            return std::nullopt;
        const auto& info = files.at(name);
        auto input = std::make_shared<milvus::LocalInputStream>(
            (dir / kFiles.at(name)).string());
        const auto length = info.at("length").get<uint64_t>();
        if (input->Size() != length)
            throw std::ios_base::failure("wrong length for " + name);
        return avocet::inverted::FileRange{
            std::move(input), 0, length, info.at("crc32c").get<uint32_t>()};
    };
    auto opened = avocet::inverted::OpenFiles<Key>(read, config, nullptr);
    if (!opened) {
        std::cerr << opened.error().Message() << '\n';
        return false;
    }
    auto searcher = (*opened)->CreateSearcher(nullptr).value();
    const std::array<Key, 2> wanted{7, 9};
    std::array<uint64_t, (kRows + 63) / 64> hits{};
    searcher
        ->Search(avocet::In<Key>{wanted},
                 avocet::BitmapCollector{{hits, kRows}})
        .value();
    for (size_t row = 0; row < kRows; ++row) {
        if ((hits[row / 64] >> (row % 64)) & 1)
            std::cout << row << '\n';
    }
    return hits[0] == 0b1101 &&
           std::all_of(hits.begin() + 1, hits.end(), [](auto word) {
               return word == 0;
           });
}
}  // namespace

int
main(int argc, char** argv) try {
    if (argc == 3) {
        const std::string_view action(argv[1]);
        if (action == "write")
            return Write(argv[2]) ? 0 : 1;
        if (action == "query") {
            example::InitializeRuntime();
            return Query(argv[2]) ? 0 : 1;
        }
    }
    std::cerr << "Usage: multi_file {write|query} DIR\n";
    return 2;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
