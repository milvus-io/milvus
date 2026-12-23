use std::ffi::c_char;

use libc::c_void;
use tantivy::tokenizer::{BoxTokenStream, TextAnalyzer, Token};

use crate::{
    array::RustResult,
    util::{create_binding, free_binding, input_text},
};

// Go's stack copier rejects the dangling data pointer of an empty Rust string.
static EMPTY_TOKEN_BYTE: u8 = 0;

#[repr(C)]
pub struct TantivyToken {
    /// Borrowed until the token stream advances or is freed.
    pub token: *const c_char,
    pub token_len: usize,
    pub start_offset: i64,
    pub end_offset: i64,
    pub position: i64,
    pub position_length: i64,
}

impl TantivyToken {
    pub fn from_token(token: &Token) -> Self {
        let ptr = if token.text.is_empty() {
            std::ptr::from_ref(&EMPTY_TOKEN_BYTE)
        } else {
            token.text.as_ptr()
        };
        TantivyToken {
            token: ptr.cast(),
            token_len: token.text.len(),
            start_offset: token.offset_from as i64,
            end_offset: token.offset_to as i64,
            position: token.position as i64,
            position_length: token.position_length as i64,
        }
    }
}

// Note: the tokenizer and text must be released after the token_stream.
#[no_mangle]
pub extern "C" fn tantivy_create_token_stream(
    tokenizer: *mut c_void,
    text: *const c_char,
    text_len: usize,
) -> RustResult {
    let analyzer = tokenizer as *mut TextAnalyzer;
    unsafe {
        input_text(text, text_len)
            .and_then(|text| crate::analyzer::try_token_stream(&mut *analyzer, text))
            .map(create_binding)
            .into()
    }
}

#[no_mangle]
pub extern "C" fn tantivy_free_token_stream(token_stream: *mut c_void) {
    free_binding::<BoxTokenStream<'_>>(token_stream);
}

#[no_mangle]
pub extern "C" fn tantivy_token_stream_advance(token_stream: *mut c_void) -> bool {
    let real = token_stream as *mut BoxTokenStream<'_>;
    unsafe { (*real).advance() }
}

#[no_mangle]
pub extern "C" fn tantivy_token_stream_get_token_view(token_stream: *mut c_void) -> TantivyToken {
    let real = token_stream as *mut BoxTokenStream<'_>;
    TantivyToken::from_token(unsafe { (*real).token() })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_token_view_borrows_static_storage() {
        let token = Token {
            text: String::new(),
            ..Token::default()
        };
        let view = TantivyToken::from_token(&token);
        assert_eq!(view.token_len, 0);
        assert_eq!(view.token, std::ptr::from_ref(&EMPTY_TOKEN_BYTE).cast());
    }
}
