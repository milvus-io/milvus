#pragma once

#include <assert.h>
#include <cmath>
#include <sstream>
#include <fmt/format.h>
#include <set>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <functional>
#include <vector>
#include <type_traits>

#include "common/EasyAssert.h"
#include "tantivy-error.h"
#include "common/Json.h"
#include "tantivy-binding.h"
#include "rust-binding.h"
#include "rust-array.h"
#include "rust-hashmap.h"
#include "index/Utils.h"

namespace milvus::tantivy {

// One query view retains its exact Rust reader independently of its wrapper.
// File-backed opens retain the cleanup owner supplied by their loader.
class TantivyIndexView {
    friend struct TantivyIndexWrapper;

 public:
    inline uint32_t
    count() {
        auto res = RustResultWrapper(tantivy_index_count(ReaderHandle()));
        AssertTantivyOk(res, "failed to get count: {}", res.result_->error);
        return res.result_->value.u32._0;
    }

    inline uint64_t
    index_size_bytes() {
        auto res = RustResultWrapper(tantivy_index_size_bytes(ReaderHandle()));
        AssertTantivyOk(
            res, "failed to get index size bytes: {}", res.result_->error);
        return res.result_->value.u64._0;
    }

 public:
    template <typename T>
    void
    terms_query(const T* terms, uintptr_t len, void* bitset) {
        auto array = [&]() {
            if constexpr (std::is_same_v<T, bool>) {
                return tantivy_terms_query_bool(ReaderHandle(), terms, len, bitset);
            }

            if constexpr (std::is_integral_v<T>) {
                if constexpr (sizeof(T) == sizeof(int64_t)) {
                    return tantivy_terms_query_i64(
                        ReaderHandle(),
                        reinterpret_cast<const int64_t*>(terms),
                        len,
                        bitset);
                } else {
                    // smaller integer should be converted first
                    std::vector<int64_t> buf(len);
                    buf.reserve(len);
                    for (uintptr_t i = 0; i < len; ++i) {
                        buf[i] = static_cast<int64_t>(terms[i]);
                    }
                    return tantivy_terms_query_i64(
                        ReaderHandle(), buf.data(), len, bitset);
                }
            }

            if constexpr (std::is_floating_point_v<T>) {
                if constexpr (sizeof(T) == sizeof(double)) {
                    return tantivy_terms_query_f64(
                        ReaderHandle(),
                        reinterpret_cast<const double*>(terms),
                        len,
                        bitset);
                } else {
                    std::vector<double> buf(len);
                    buf.reserve(len);
                    for (uintptr_t i = 0; i < len; ++i) {
                        buf[i] = static_cast<double>(terms[i]);
                    }
                    return tantivy_terms_query_f64(
                        ReaderHandle(), buf.data(), len, bitset);
                }
            }

            if constexpr (std::is_same_v<T, std::string>) {
                std::vector<const char*> views(len);
                std::vector<size_t> lengths(len);
                for (uintptr_t i = 0; i < len; i++) {
                    views[i] = terms[i].data();
                    lengths[i] = terms[i].size();
                }
                return tantivy_terms_query_keyword_with_len(
                    ReaderHandle(), views.data(), lengths.data(), len, bitset);
            }

            // fmt::format returns a std::string; throwing it means catch
            // (std::exception&) cannot see it, only catch (...). Throw a typed
            // SegcoreError instead.
            ThrowInfo(milvus::ErrorCode::Unsupported,
                      "InvertedIndex.terms_query: unsupported data type: {}",
                      typeid(T).name());
        }();

        auto res = RustResultWrapper(array);
        AssertTantivyOk(
            res, "TantivyIndexWrapper.terms_query: {}", res.result_->error);
        AssertInfo(res.result_->value.tag == Value::Tag::None,
                   "TantivyIndexWrapper.terms_query: invalid result type");
    }

    RustArrayI64Wrapper
    term_query_i64(std::string term) {
        auto array = [&]() {
            return tantivy_term_query_keyword_i64_with_len(
                ReaderHandle(), term.data(), term.size());
        }();

        auto res = RustResultWrapper(array);
        AssertTantivyOk(
            res, "TantivyIndexWrapper.term_query_i64: {}", res.result_->error);
        AssertInfo(res.result_->value.tag == Value::Tag::RustArrayI64,
                   "TantivyIndexWrapper.term_query_i64: invalid result type");
        return RustArrayI64Wrapper(
            std::move(res.result_->value.rust_array_i64._0));
    }

    template <typename T>
    void
    lower_bound_range_query(T lower_bound, bool inclusive, void* bitset) {
        auto array = [&]() {
            if constexpr (std::is_same_v<T, bool>) {
                return tantivy_lower_bound_range_query_bool(
                    ReaderHandle(), static_cast<bool>(lower_bound), inclusive, bitset);
            }

            if constexpr (std::is_integral_v<T>) {
                return tantivy_lower_bound_range_query_i64(
                    ReaderHandle(),
                    static_cast<int64_t>(lower_bound),
                    inclusive,
                    bitset);
            }

            if constexpr (std::is_floating_point_v<T>) {
                return tantivy_lower_bound_range_query_f64(
                    ReaderHandle(),
                    static_cast<double>(lower_bound),
                    inclusive,
                    bitset);
            }

            if constexpr (std::is_same_v<T, std::string>) {
                return tantivy_lower_bound_range_query_keyword_with_len(
                    ReaderHandle(),
                    lower_bound.data(),
                    lower_bound.size(),
                    inclusive,
                    bitset);
            }

            // fmt::format returns a std::string; throwing it means catch
            // (std::exception&) cannot see it, only catch (...). Throw a typed
            // SegcoreError instead.
            ThrowInfo(
                milvus::ErrorCode::Unsupported,
                "InvertedIndex.lower_bound_range_query: unsupported data type: "
                "{}",
                typeid(T).name());
        }();
        auto res = RustResultWrapper(array);
        AssertTantivyOk(res,
                        "TantivyIndexWrapper.lower_bound_range_query: {}",
                        res.result_->error);
        AssertInfo(
            res.result_->value.tag == Value::Tag::None,
            "TantivyIndexWrapper.lower_bound_range_query: invalid result "
            "type");
    }

    template <typename T>
    void
    upper_bound_range_query(T upper_bound, bool inclusive, void* bitset) {
        auto array = [&]() {
            if constexpr (std::is_same_v<T, bool>) {
                return tantivy_upper_bound_range_query_bool(
                    ReaderHandle(), static_cast<bool>(upper_bound), inclusive, bitset);
            }

            if constexpr (std::is_integral_v<T>) {
                return tantivy_upper_bound_range_query_i64(
                    ReaderHandle(),
                    static_cast<int64_t>(upper_bound),
                    inclusive,
                    bitset);
            }

            if constexpr (std::is_floating_point_v<T>) {
                return tantivy_upper_bound_range_query_f64(
                    ReaderHandle(),
                    static_cast<double>(upper_bound),
                    inclusive,
                    bitset);
            }

            if constexpr (std::is_same_v<T, std::string>) {
                return tantivy_upper_bound_range_query_keyword_with_len(
                    ReaderHandle(),
                    upper_bound.data(),
                    upper_bound.size(),
                    inclusive,
                    bitset);
            }

            // fmt::format returns a std::string; throwing it means catch
            // (std::exception&) cannot see it, only catch (...). Throw a typed
            // SegcoreError instead.
            ThrowInfo(
                milvus::ErrorCode::Unsupported,
                "InvertedIndex.upper_bound_range_query: unsupported data type: "
                "{}",
                typeid(T).name());
        }();
        auto res = RustResultWrapper(array);
        AssertTantivyOk(res,
                        "TantivyIndexWrapper.upper_bound_range_query: {}",
                        res.result_->error);
        AssertInfo(
            res.result_->value.tag == Value::Tag::None,
            "TantivyIndexWrapper.upper_bound_range_query: invalid result "
            "type");
    }

    template <typename T>
    void
    range_query(T lower_bound,
                T upper_bound,
                bool lb_inclusive,
                bool ub_inclusive,
                void* bitset) {
        auto array = [&]() {
            if constexpr (std::is_same_v<T, bool>) {
                return tantivy_range_query_bool(ReaderHandle(),
                                                static_cast<bool>(lower_bound),
                                                static_cast<bool>(upper_bound),
                                                lb_inclusive,
                                                ub_inclusive,
                                                bitset);
            }

            if constexpr (std::is_integral_v<T>) {
                return tantivy_range_query_i64(
                    ReaderHandle(),
                    static_cast<int64_t>(lower_bound),
                    static_cast<int64_t>(upper_bound),
                    lb_inclusive,
                    ub_inclusive,
                    bitset);
            }

            if constexpr (std::is_floating_point_v<T>) {
                return tantivy_range_query_f64(ReaderHandle(),
                                               static_cast<double>(lower_bound),
                                               static_cast<double>(upper_bound),
                                               lb_inclusive,
                                               ub_inclusive,
                                               bitset);
            }

            if constexpr (std::is_same_v<T, std::string>) {
                return tantivy_range_query_keyword_with_len(ReaderHandle(),
                                                            lower_bound.data(),
                                                            lower_bound.size(),
                                                            upper_bound.data(),
                                                            upper_bound.size(),
                                                            lb_inclusive,
                                                            ub_inclusive,
                                                            bitset);
            }

            // fmt::format returns a std::string; throwing it means catch
            // (std::exception&) cannot see it, only catch (...). Throw a typed
            // SegcoreError instead.
            ThrowInfo(milvus::ErrorCode::Unsupported,
                      "InvertedIndex.range_query: unsupported data type: {}",
                      typeid(T).name());
        }();
        auto res = RustResultWrapper(array);
        AssertTantivyOk(
            res, "TantivyIndexWrapper.range_query: {}", res.result_->error);
        AssertInfo(res.result_->value.tag == Value::Tag::None,
                   "TantivyIndexWrapper.range_query: invalid result type");
    }

    void
    prefix_query(const std::string& prefix, void* bitset) {
        auto array = tantivy_prefix_query_keyword(
            ReaderHandle(),
            reinterpret_cast<const uint8_t*>(prefix.data()),
            prefix.size(),
            bitset);
        auto res = RustResultWrapper(array);
        AssertTantivyOk(
            res, "TantivyIndexWrapper.prefix_query: {}", res.result_->error);
        AssertInfo(res.result_->value.tag == Value::Tag::None,
                   "TantivyIndexWrapper.prefix_query: invalid result type");
    }

    void
    regex_query(const std::string& pattern, void* bitset) {
        auto array = tantivy_regex_query(
            ReaderHandle(),
            reinterpret_cast<const uint8_t*>(pattern.data()),
            pattern.size(),
            bitset);
        auto res = RustResultWrapper(array);
        AssertTantivyOk(
            res, "TantivyIndexWrapper.regex_query: {}", res.result_->error);
        AssertInfo(res.result_->value.tag == Value::Tag::None,
                   "TantivyIndexWrapper.regex_query: invalid result type");
    }

    void
    regex_match_query(void* matcher_ctx,
                      bool (*matcher)(void*, const uint8_t*, uintptr_t),
                      void* bitset) {
        auto array =
            tantivy_regex_match_query(ReaderHandle(), matcher_ctx, matcher, bitset);
        auto res = RustResultWrapper(array);
        AssertTantivyOk(res,
                        "TantivyIndexWrapper.regex_match_query: {}",
                        res.result_->error);
        AssertInfo(
            res.result_->value.tag == Value::Tag::None,
            "TantivyIndexWrapper.regex_match_query: invalid result type");
    }

    void
    match_query(const std::string& query,
                uintptr_t min_should_match,
                void* bitset) {
        auto array = tantivy_match_query(
            ReaderHandle(), query.c_str(), min_should_match, bitset);
        auto res = RustResultWrapper(array);
        AssertTantivyOk(
            res, "TantivyIndexWrapper.match_query: {}", res.result_->error);
        AssertInfo(res.result_->value.tag == Value::Tag::None,
                   "TantivyIndexWrapper.match_query: invalid result type");
    }

    void
    phrase_match_query(const std::string& query, uint32_t slop, void* bitset) {
        auto array =
            tantivy_phrase_match_query(ReaderHandle(), query.c_str(), slop, bitset);
        auto res = RustResultWrapper(array);
        AssertTantivyOk(res,
                        "TantivyIndexWrapper.phrase_match_query: {}",
                        res.result_->error);
        AssertInfo(
            res.result_->value.tag == Value::Tag::None,
            "TantivyIndexWrapper.phrase_match_query: invalid result type");
    }

    void
    fuzzy_match_query(const std::string& query,
                      uint32_t max_edit_distance,
                      void* bitset) {
        auto array = tantivy_fuzzy_match_query(
            ReaderHandle(), query.c_str(), max_edit_distance, bitset);
        auto res = RustResultWrapper(array);
        AssertTantivyOk(res,
                        "TantivyIndexWrapper.fuzzy_match_query: {}",
                        res.result_->error);
        AssertInfo(
            res.result_->value.tag == Value::Tag::None,
            "TantivyIndexWrapper.fuzzy_match_query: invalid result type");
    }

    void
    ngram_match_query(const std::string& literal,
                      uintptr_t min_gram,
                      uintptr_t max_gram,
                      void* bitset) {
        auto array = tantivy_ngram_match_query(ReaderHandle(),
                                               literal.data(),
                                               literal.size(),
                                               min_gram,
                                               max_gram,
                                               bitset);
        auto res = RustResultWrapper(array);
        AssertTantivyOk(res,
                        "TantivyIndexWrapper.ngram_match_query: {}",
                        res.result_->error);
        AssertInfo(
            res.result_->value.tag == Value::Tag::None,
            "TantivyIndexWrapper.ngram_match_query: invalid result type");
    }

    // Tokenize literals into ngram terms and return them sorted by doc_freq (ascending).
    // For Match type queries like `%xxx%yyy%`, literals = ["xxx", "yyy"].
    // For InnerMatch type queries like `%xxx%`, literals = ["xxx"].
    std::vector<std::string>
    ngram_tokenize(const std::vector<std::string>& literals,
                   uintptr_t min_gram,
                   uintptr_t max_gram) {
        std::vector<const char*> c_literals;
        std::vector<uintptr_t> c_literal_lens;
        c_literals.reserve(literals.size());
        c_literal_lens.reserve(literals.size());
        for (const auto& lit : literals) {
            c_literals.push_back(lit.data());
            c_literal_lens.push_back(lit.size());
        }

        auto array = tantivy_ngram_tokenize(ReaderHandle(),
                                            c_literals.data(),
                                            c_literal_lens.data(),
                                            c_literals.size(),
                                            min_gram,
                                            max_gram);
        auto res = RustResultWrapper(array);
        AssertTantivyOk(
            res, "TantivyIndexWrapper.ngram_tokenize: {}", res.result_->error);
        AssertInfo(res.result_->value.tag == Value::Tag::RustStringArray,
                   "TantivyIndexWrapper.ngram_tokenize: invalid result type");

        // Convert RustStringArray (byte strings with explicit lengths, not
        // NUL-terminated) to std::vector<std::string>
        auto& rust_array = res.result_->value.rust_string_array._0;
        std::vector<std::string> result;
        result.reserve(rust_array.len);
        for (size_t i = 0; i < rust_array.len; i++) {
            result.emplace_back(rust_array.array[i], rust_array.lens[i]);
        }
        return result;
    }

    // Get the posting list for a single ngram term.
    void
    ngram_term_posting_list(const std::string& term, void* bitset) {
        auto array = tantivy_ngram_term_posting_list(
            ReaderHandle(), term.data(), term.size(), bitset);
        auto res = RustResultWrapper(array);
        AssertTantivyOk(res,
                        "TantivyIndexWrapper.ngram_term_posting_list: {}",
                        res.result_->error);
        AssertInfo(
            res.result_->value.tag == Value::Tag::None,
            "TantivyIndexWrapper.ngram_term_posting_list: invalid result type");
    }

 protected:
    struct ReaderState {
        // Destroy the Rust reader before releasing its files.
        std::shared_ptr<const void> backing_owner;
        void* handle = nullptr;
        ~ReaderState() {
            if (handle != nullptr)
                tantivy_free_index_reader(handle);
        }
        ReaderState() = default;
        NO_COPY_OR_ASSIGN(ReaderState);
    };

    TantivyIndexView() = default;
    explicit TantivyIndexView(std::shared_ptr<ReaderState> reader)
        : reader_(std::move(reader)) {
    }
    explicit TantivyIndexView(
        std::function<std::shared_ptr<ReaderState>()> load_reader)
        : load_reader_(std::move(load_reader)) {
    }
    void*
    ReaderHandle() const {
        if (!reader_ && load_reader_) {
            // Keep the loader after failure so the same View can retry.
            reader_ = load_reader_();
            load_reader_ = {};
        }
        return reader_ ? reader_->handle : nullptr;
    }
    mutable std::shared_ptr<ReaderState> reader_;
    mutable std::function<std::shared_ptr<ReaderState>()> load_reader_;
};

}  // namespace milvus::tantivy
