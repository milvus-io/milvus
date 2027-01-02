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

#include "exec/operator/JsonSortKey.h"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <utility>

#include "common/EasyAssert.h"

namespace milvus::exec {
namespace {

constexpr char kBoolTag = 'b';
constexpr char kNumberTag = 'n';
constexpr char kStringTag = 's';

constexpr char kNegative = '0';
constexpr char kZero = '1';
constexpr char kPositive = '2';
// Greater than every complemented digit, so -12 sorts after -123.
constexpr char kNegativeEnd = '~';

// The exponents that a key can hold.
constexpr int64_t kMinExponent = std::numeric_limits<int32_t>::min();
constexpr int64_t kMaxExponent = std::numeric_limits<int32_t>::max();

// Bounds the exponent while it is being read. Adding the number of digits in a
// token neither overflows int64 nor brings a bounded exponent back into range.
constexpr int64_t kMaxParsedExponent = int64_t{1} << 40;

bool
IsDigit(char c) {
    return c >= '0' && c <= '9';
}

// Returns the run of digits at pos and moves pos behind it.
std::string_view
ReadDigits(std::string_view text, size_t& pos) {
    const auto begin = pos;
    while (pos < text.size() && IsDigit(text[pos])) {
        ++pos;
    }
    return text.substr(begin, pos - begin);
}

void
AppendExponent(int64_t exponent, bool negative, std::string& key) {
    auto biased = static_cast<uint32_t>(exponent - kMinExponent);
    if (negative) {
        biased = ~biased;
    }
    constexpr char kHex[] = "0123456789abcdef";
    for (int shift = 28; shift >= 0; shift -= 4) {
        key.push_back(kHex[(biased >> shift) & 0xF]);
    }
}

}  // namespace

bool
AppendJsonNumberSortKey(std::string_view token, std::string& key) {
    // simdjson returns the token together with the whitespace behind it.
    const auto end = token.find_last_not_of(" \t\r\n");
    token = token.substr(0, end == std::string_view::npos ? 0 : end + 1);

    size_t pos = 0;
    const bool negative = !token.empty() && token[0] == '-';
    if (negative) {
        ++pos;
    }
    const auto integer = ReadDigits(token, pos);
    bool valid = !integer.empty() && (integer.size() == 1 || integer[0] != '0');

    std::string_view fraction;
    if (pos < token.size() && token[pos] == '.') {
        ++pos;
        fraction = ReadDigits(token, pos);
        valid = valid && !fraction.empty();
    }

    int64_t exponent = 0;
    if (pos < token.size() && (token[pos] == 'e' || token[pos] == 'E')) {
        ++pos;
        const bool negative_exponent = pos < token.size() && token[pos] == '-';
        if (pos < token.size() && (token[pos] == '-' || token[pos] == '+')) {
            ++pos;
        }
        const auto digits = ReadDigits(token, pos);
        valid = valid && !digits.empty();
        for (const char digit : digits) {
            exponent =
                std::min(exponent * 10 + (digit - '0'), kMaxParsedExponent);
        }
        if (negative_exponent) {
            exponent = -exponent;
        }
    }
    if (!valid || pos != token.size()) {
        ThrowInfo(DataFormatBroken,
                  "invalid JSON number '{}' in ORDER BY path",
                  token);
    }

    std::string digits;
    digits.reserve(integer.size() + fraction.size());
    digits.append(integer).append(fraction);
    const auto first = digits.find_first_not_of('0');

    if (first == std::string::npos) {
        key.push_back(kNumberTag);
        key.push_back(kZero);
        return true;
    }
    const auto last = digits.find_last_not_of('0');
    exponent +=
        static_cast<int64_t>(integer.size()) - static_cast<int64_t>(first);
    if (exponent < kMinExponent || exponent > kMaxExponent) {
        return false;
    }

    key.push_back(kNumberTag);
    key.push_back(negative ? kNegative : kPositive);
    AppendExponent(exponent, negative, key);
    for (size_t i = first; i <= last; ++i) {
        key.push_back(negative ? static_cast<char>('0' + ('9' - digits[i]))
                               : digits[i]);
    }
    if (negative) {
        key.push_back(kNegativeEnd);
    }
    return true;
}

JsonSortKeyReader::JsonSortKeyReader(std::vector<std::string> pointers)
    : pointers_(std::move(pointers)) {
    for (const auto& pointer : pointers_) {
        AssertInfo(!pointer.empty(),
                   "ORDER BY JSON path must not be the whole document");
    }
}

void
JsonSortKeyReader::Parse(std::string_view json) {
    padded_.assign(json.data(), json.size());
    padded_.append(simdjson::SIMDJSON_PADDING, '\0');
    const auto error =
        parser_
            .iterate(std::string_view(padded_.data(), json.size()),
                     padded_.size())
            .get(document_);
    if (error != simdjson::SUCCESS) {
        // The document is user data. Keep it out of the message and the logs.
        ThrowInfo(SimdjsonParseErrorToErrorCode(error),
                  "failed to parse JSON for ORDER BY: {}",
                  simdjson::error_message(error));
    }
}

bool
JsonSortKeyReader::Extract(size_t index, std::string& key) {
    const auto check = [&](simdjson::error_code error) {
        if (error != simdjson::SUCCESS) {
            ThrowInfo(SimdjsonParseErrorToErrorCode(error),
                      "failed to read JSON path {} for ORDER BY: {}",
                      pointers_[index],
                      simdjson::error_message(error));
        }
    };

    // at_pointer() rewinds the document first, so paths can be read in any
    // order. The rewind also releases strings decoded for the previous path.
    simdjson::ondemand::value value;
    const auto found = document_.at_pointer(pointers_[index]).get(value);
    switch (found) {
        case simdjson::NO_SUCH_FIELD:
        case simdjson::INDEX_OUT_OF_BOUNDS:
        case simdjson::INCORRECT_TYPE:
        case simdjson::INVALID_JSON_POINTER:
            // The document has no such path. The last two are returned when a
            // step meets a scalar, or an array where a key was expected.
            return false;
        default:
            check(found);
    }

    simdjson::ondemand::json_type type;
    check(value.type().get(type));
    switch (type) {
        case simdjson::ondemand::json_type::boolean: {
            bool data = false;
            check(value.get_bool().get(data));
            key.push_back(kBoolTag);
            key.push_back(data ? '1' : '0');
            return true;
        }
        case simdjson::ondemand::json_type::number: {
            std::string_view token;
            check(value.raw_json().get(token));
            if (!AppendJsonNumberSortKey(token, key)) {
                // The JSON is valid and every replica holds the same value, so
                // this is a limit of the request and not broken data.
                ThrowInfo(InvalidParameter,
                          "cannot ORDER BY JSON path {}: a selected row has a "
                          "nonzero number whose magnitude is outside the "
                          "supported range [1e-2147483649, 1e2147483647); "
                          "exclude such rows with a filter",
                          pointers_[index]);
            }
            return true;
        }
        case simdjson::ondemand::json_type::string: {
            // Protobuf strings must be UTF-8, so an unpaired surrogate escape
            // becomes the replacement character.
            std::string_view data;
            check(value.get_string(true).get(data));
            key.reserve(data.size() + 1);
            key.push_back(kStringTag);
            key.append(data);
            return true;
        }
        case simdjson::ondemand::json_type::null: {
            // Consuming the token rejects a misspelled literal such as "nul".
            bool is_null = false;
            check(value.is_null().get(is_null));
            return false;
        }
        case simdjson::ondemand::json_type::object:
        case simdjson::ondemand::json_type::array:
            return false;
        default:
            check(simdjson::TAPE_ERROR);
            return false;
    }
}

}  // namespace milvus::exec
