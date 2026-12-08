// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/matching/fuzzy_matcher.h"
#include "base/utf8.h"
#include "common/EasyAssert.h"
#include <charconv>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <string>
#include <vector>

namespace {
void
Require(bool condition) {
    if (!condition)
        throw std::runtime_error("invalid fuzzy fixture");
}

std::string
ReadTerm(std::istream& input) {
    std::string hex;
    Require(bool(input >> hex));
    if (hex == "-")
        return {};
    Require(hex.size() % 2 == 0 && hex.size() <= 2 * 1024 * 1024);
    std::string value(hex.size() / 2, '\0');
    for (size_t i = 0; i < value.size(); ++i) {
        unsigned byte;
        const auto* start = hex.data() + i * 2;
        auto parsed = std::from_chars(start, start + 2, byte, 16);
        Require(parsed.ec == std::errc{} && parsed.ptr == start + 2);
        value[i] = static_cast<char>(byte);
    }
    return value;
}
}  // namespace

int
main(int argc, char** argv) {
    try {
        Require(argc == 3);
        std::ifstream input(argv[1]);
        std::ofstream output(argv[2]);
        size_t count = 0, queries = 0;
        Require(bool(input >> count >> queries) && count > 0 && count <= 8192 &&
                queries <= 10000);

        std::vector<std::string> keys;
        keys.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            keys.push_back(ReadTerm(input));
            avocet::detail::ValidateUtf8(
                keys.back(), milvus::UnexpectedError, nullptr);
        }

        std::vector<uint64_t> bitmap((count + 63) / 64);
        for (size_t q = 0; q < queries; ++q) {
            uint32_t edits;
            Require(bool(input >> edits));
            const avocet::detail::FuzzyMatcher matcher(
                ReadTerm(input), edits, nullptr);
            std::fill(bitmap.begin(), bitmap.end(), 0);
            for (size_t i = 0; i < count; ++i)
                if (matcher.Matches(keys[i]))
                    bitmap[i / 64] |= uint64_t{1} << (i % 64);

            for (auto word : bitmap)
                output << std::hex << std::setw(16) << std::setfill('0') << word
                       << ' ';
            output << '\n';
        }

        std::string trailing;
        Require(!(input >> trailing));
        output.flush();
        Require(bool(output));
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
