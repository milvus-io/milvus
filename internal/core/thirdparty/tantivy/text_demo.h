#pragma once

#include <cstdlib>
#include <initializer_list>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>

#include "tantivy-binding.h"

struct TextDemoQuery {
    std::string_view text;
    uint64_t expected;
    bool phrase = false;
};

inline void
RunTextDemo(std::initializer_list<std::string_view> docs,
            std::initializer_list<TextDemoQuery> queries,
            const char* analyzer_params = "{}") {
    // Each example fits in a single word. Bit i corresponds to document i.
    if (docs.size() > 64) {
        throw std::invalid_argument("demo supports at most 64 documents");
    }
    auto check = [](RustResult result) {
        if (!result.success) {
            std::runtime_error error(result.error ? result.error
                                                  : "Tantivy error");
            free_rust_result(result);
            throw error;
        }
        auto ptr =
            result.value.tag == Value::Tag::Ptr ? result.value.ptr._0 : nullptr;
        free_rust_result(result);
        return ptr;
    };
    using Handle = std::unique_ptr<void, void (*)(void*)>;
    Handle writer(check(tantivy_create_text_writer("text_demo",
                                                   "",
                                                   7,
                                                   "milvus_tokenizer",
                                                   analyzer_params,
                                                   "",
                                                   1,
                                                   20 * 1024 * 1024,
                                                   true,
                                                   false)),
                  tantivy_free_index_writer);
    int64_t offset = 0;
    for (auto doc : docs) {
        check(tantivy_index_add_string(
            writer.get(),
            reinterpret_cast<const uint8_t*>(doc.data()),
            doc.size(),
            offset++));
    }
    check(tantivy_commit_index(writer.get()));

    // The generic reader requires a callback, but bitmap queries never use it.
    Handle reader(check(tantivy_create_reader_from_writer(
                      writer.get(),
                      [](void*, const uint32_t*, uintptr_t) { std::abort(); })),
                  tantivy_free_index_reader);
    for (auto [text, expected, phrase] : queries) {
        uint32_t coverage = 0;
        Handle query(check(tantivy_prepare_text_match(reader.get(),
                                                      text.data(),
                                                      text.size(),
                                                      phrase,
                                                      phrase ? 0 : 1,
                                                      &coverage)),
                     tantivy_free_text_match);
        uint64_t hits = 0;
        check(tantivy_text_match(
            query.get(), 0, nullptr, {&hits, 1, docs.size()}));
        if (hits != expected) {
            throw std::runtime_error("unexpected hits for " +
                                     std::string(text));
        }
    }
}
