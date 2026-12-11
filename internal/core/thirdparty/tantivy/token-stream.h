#pragma once

#include <string>
#include <utility>

#include "tantivy-binding.h"
#include "rust-array.h"
#include "common/EasyAssert.h"

namespace milvus::tantivy {

using Token = TantivyToken;
struct TokenStream {
 public:
    NO_COPY_OR_ASSIGN(TokenStream);

    TokenStream(void* tokenizer, std::string&& text) : text_(std::move(text)) {
        auto res = RustResultWrapper(
            tantivy_create_token_stream(tokenizer, text_.data(), text_.size()));
        if (!res.result_->success) {
            ThrowInfo(ErrorCode::InvalidParameter,
                      "Token stream creation failed: {}",
                      res.result_->error);
        }
        ptr_ = res.result_->value.ptr._0;
    }

    ~TokenStream() {
        tantivy_free_token_stream(ptr_);
    }

 public:
    bool
    advance() {
        return tantivy_token_stream_advance(ptr_);
    }

    std::string
    get_token() {
        const auto token = get_token_view();
        return std::string(token.token, token.token_len);
    }

    TantivyToken
    get_token_view() {
        return tantivy_token_stream_get_token_view(ptr_);
    }

 private:
    // The Rust stream borrows these bytes until its destructor runs.
    const std::string text_;
    void* ptr_;
};
}  // namespace milvus::tantivy
