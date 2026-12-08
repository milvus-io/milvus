// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "support/regex_oracle.h"
#include <charconv>
#include <cstdint>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <vector>

namespace {
void
Require(bool condition, const char* message) {
    if (!condition)
        throw std::runtime_error(message);
}

std::string
Decode(const std::string& hex) {
    if (hex == "-")
        return {};
    Require(hex.size() % 2 == 0 && hex.size() <= 2 * 1024 * 1024,
            "invalid hex extent");
    std::string bytes(hex.size() / 2, '\0');
    for (size_t i = 0; i < bytes.size(); ++i) {
        unsigned value;
        const auto* start = hex.data() + i * 2;
        auto result = std::from_chars(start, start + 2, value, 16);
        Require(result.ec == std::errc{} && result.ptr == start + 2,
                "invalid hex key");
        bytes[i] = static_cast<char>(value);
    }
    return bytes;
}

struct Term {
    std::string key;
    std::vector<uint64_t> bits;
};
}  // namespace

int
main(int argc, char** argv) {
    try {
        Require(argc == 4, "expected query, term dump and result paths");
        std::ifstream queries(argv[1]), dump(argv[2]);
        std::ofstream output(argv[3]);
        size_t rows = 0, count = 0;
        Require(bool(dump >> rows) && rows > 0 && rows <= 8192,
                "invalid dump row count");
        Require(bool(queries >> count) && count <= 10000,
                "invalid query count");

        std::vector<Term> terms;
        std::string hex;
        while (dump >> hex) {
            Term term{Decode(hex), std::vector<uint64_t>((rows + 63) / 64)};
            for (auto& word : term.bits) {
                std::string token;
                Require(bool(dump >> token) && token.size() == 16,
                        "invalid posting bitmap");
                auto result = std::from_chars(
                    token.data(), token.data() + token.size(), word, 16);
                Require(result.ec == std::errc{} &&
                            result.ptr == token.data() + token.size(),
                        "invalid posting word");
            }
            Require(rows % 64 == 0 || (term.bits.back() >> (rows % 64)) == 0,
                    "invalid trailing bits");
            terms.push_back(std::move(term));
        }
        Require(dump.eof(), "failed to read term dump");

        std::vector<uint64_t> bits((rows + 63) / 64);
        for (size_t q = 0; q < count; ++q) {
            Require(bool(queries >> hex), "missing regex pattern");
            const avocet::test::RegexOracle matcher(Decode(hex), true);
            std::fill(bits.begin(), bits.end(), 0);
            for (const auto& term : terms)
                if (matcher.Matches(term.key))
                    for (size_t word = 0; word < bits.size(); ++word)
                        bits[word] |= term.bits[word];

            for (auto word : bits)
                output << std::hex << std::setw(16) << std::setfill('0') << word
                       << ' ';
            output << '\n';
        }

        Require(!(queries >> hex), "trailing query input");
        output.flush();
        Require(bool(output), "failed to write regex results");
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
