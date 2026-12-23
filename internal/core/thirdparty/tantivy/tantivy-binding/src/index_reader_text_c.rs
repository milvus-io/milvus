use std::ffi::CStr;

use libc::{c_char, c_void};

use crate::{
    analyzer::create_analyzer,
    array::RustResult,
    cstr_to_str,
    index_reader::IndexReaderWrapper,
    log::init_log,
    text_match_cursor::TextMatchCursor,
    util::{create_binding, free_binding, input_text},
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

// Opens a cursor for evaluating tantivy_match_query on chosen documents. The
// result holds a null pointer when this index cannot map document ids to row
// offsets; callers then use tantivy_match_query. Free a non-null cursor with
// tantivy_free_text_match_cursor.
#[no_mangle]
pub extern "C" fn tantivy_create_text_match_cursor(
    ptr: *mut c_void,
    query: *const c_char,
    query_len: usize,
    min_should_match: usize,
) -> RustResult {
    let real = ptr as *mut IndexReaderWrapper;
    unsafe {
        match input_text(query, query_len)
            .and_then(|query| (*real).text_match_cursor(query, min_should_match))
        {
            Ok(Some(cursor)) => RustResult::from_ptr(create_binding(cursor)),
            Ok(None) => RustResult::from_ptr(std::ptr::null_mut()),
            Err(e) => RustResult::from_binding_error(&e),
        }
    }
}

// Sets hits[i] to 1 when docs[i] matches and to 0 otherwise. docs must be in
// ascending order.
#[no_mangle]
pub extern "C" fn tantivy_text_match_cursor_match(
    cursor: *mut c_void,
    docs: *const u32,
    len: usize,
    hits: *mut u8,
) -> RustResult {
    if len == 0 {
        return RustResult::from_success();
    }
    if cursor.is_null() || docs.is_null() || hits.is_null() {
        return RustResult::from_error("text match cursor got a null pointer".to_string());
    }
    let real = cursor as *mut TextMatchCursor;
    unsafe {
        let docs = std::slice::from_raw_parts(docs, len);
        let hits = std::slice::from_raw_parts_mut(hits, len);
        (*real).match_docs(docs, hits).into()
    }
}

#[no_mangle]
pub extern "C" fn tantivy_free_text_match_cursor(cursor: *mut c_void) {
    if !cursor.is_null() {
        free_binding::<TextMatchCursor>(cursor);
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
