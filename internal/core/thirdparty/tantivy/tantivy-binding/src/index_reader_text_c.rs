use std::ffi::CStr;

use libc::{c_char, c_void};

use crate::{
    analyzer::create_analyzer, array::RustResult, cstr_to_str, index_reader::IndexReaderWrapper,
    log::init_log, util::input_text,
};

#[no_mangle]
pub extern "C" fn tantivy_match_query(
    ptr: *mut c_void,
    query: *const c_char,
    query_len: usize,
    min_should_match: usize,
    bitset: *mut c_void,
) -> RustResult {
    let real = ptr as *mut IndexReaderWrapper;
    unsafe {
        input_text(query, query_len)
            .and_then(|query| {
                if min_should_match > 1 {
                    (*real).match_query_with_minimum(query, min_should_match, bitset)
                } else {
                    (*real).match_query(query, bitset)
                }
            })
            .into()
    }
}

#[no_mangle]
pub extern "C" fn tantivy_phrase_match_query(
    ptr: *mut c_void,
    query: *const c_char,
    query_len: usize,
    slop: u32,
    bitset: *mut c_void,
) -> RustResult {
    let real = ptr as *mut IndexReaderWrapper;
    unsafe {
        input_text(query, query_len)
            .and_then(|query| (*real).phrase_match_query(query, slop, bitset))
            .into()
    }
}

#[no_mangle]
pub extern "C" fn tantivy_fuzzy_match_query(
    ptr: *mut c_void,
    query: *const c_char,
    query_len: usize,
    max_edit_distance: u32,
    bitset: *mut c_void,
) -> RustResult {
    let real = ptr as *mut IndexReaderWrapper;
    unsafe {
        input_text(query, query_len)
            .and_then(|query| (*real).fuzzy_match_query(query, max_edit_distance, bitset))
            .into()
    }
}

/// `words` must point to `ceil(num_bits / 64)` zeroed words. Bit `i` of the
/// result is bit `i % 64` of word `i / 64`.
#[no_mangle]
pub extern "C" fn tantivy_boolean_match_query(
    ptr: *mut c_void,
    query: *const c_char,
    query_len: usize,
    sparse_ratio: f64,
    reuse_terms: bool,
    words: *mut u64,
    num_bits: usize,
) -> RustResult {
    let real = ptr as *mut IndexReaderWrapper;
    unsafe {
        input_text(query, query_len)
            .and_then(|query| {
                let words: &mut [u64] = if num_bits == 0 {
                    &mut []
                } else {
                    std::slice::from_raw_parts_mut(words, num_bits.div_ceil(64))
                };
                (*real).boolean_match_query(query, sparse_ratio, reuse_terms, words, num_bits)
            })
            .into()
    }
}

#[no_mangle]
pub extern "C" fn tantivy_boolean_match_query_naive(
    ptr: *mut c_void,
    query: *const c_char,
    query_len: usize,
    bitset: *mut c_void,
) -> RustResult {
    let real = ptr as *mut IndexReaderWrapper;
    unsafe {
        input_text(query, query_len)
            .and_then(|query| (*real).boolean_match_query_naive(query, bitset))
            .into()
    }
}

#[no_mangle]
pub extern "C" fn tantivy_register_tokenizer(
    ptr: *mut c_void,
    tokenizer_name: *const c_char,
    analyzer_params: *const c_char,
    analyzer_extra_info: *const c_char,
) -> RustResult {
    init_log();
    let real = ptr as *mut IndexReaderWrapper;
    let tokenizer_name = cstr_to_str!(tokenizer_name);
    let params = cstr_to_str!(analyzer_params);

    let extra_info_str = cstr_to_str!(analyzer_extra_info);
    let analyzer = create_analyzer(params, extra_info_str);
    match analyzer {
        Ok(text_analyzer) => unsafe {
            (*real).register_tokenizer(String::from(tokenizer_name), text_analyzer);
            Ok(()).into()
        },
        Err(err) => RustResult::from_binding_error(&err),
    }
}
