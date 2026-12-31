use std::ffi::CStr;

use libc::{c_char, c_void};
use tantivy::query::{MatchRule, PreparedMatch};

use crate::{
    analyzer::create_analyzer,
    array::RustResult,
    cstr_to_str,
    error::{Result, TantivyBindingError},
    index_reader::IndexReaderWrapper,
    log::init_log,
    util::{create_binding, free_binding, input_text},
};

/// Borrowed output. bit_len is the logical length, word_count the allocation
/// in u64s. Existing bits and padding are preserved.
#[repr(C)]
pub struct TextBitmap {
    pub words: *mut u64,
    pub word_count: usize,
    pub bit_len: usize,
}

// Check the structural requirements of from_raw_parts before borrowing
// caller-owned arrays. The caller still owns allocation and aliasing safety.
fn valid_array<T>(ptr: *const T, len: usize) -> bool {
    len == 0
        || (!ptr.is_null()
            && ptr.is_aligned()
            && len <= isize::MAX as usize / std::mem::size_of::<T>()
            && (ptr as usize)
                .checked_add(len * std::mem::size_of::<T>())
                .is_some())
}

impl TextBitmap {
    unsafe fn borrow(&mut self) -> Result<&mut [u64]> {
        let required = self.bit_len.div_ceil(u64::BITS as usize);
        if required > self.word_count
            || self.word_count > isize::MAX as usize / std::mem::size_of::<u64>()
            || !valid_array(self.words, required)
        {
            return Err(TantivyBindingError::InternalError(
                "invalid text bitmap storage".into(),
            ));
        }
        Ok(if required == 0 {
            &mut []
        } else {
            unsafe { std::slice::from_raw_parts_mut(self.words, required) }
        })
    }
}

/// Tokenize once and retain the same index snapshot for ranges and full output.
/// The parameter is the phrase slop or the minimum number of matching terms.
///
/// # Safety
/// The reader must be live and query readable for len bytes. Free the returned
/// handle with tantivy_free_text_match after its last use. coverage must point
/// to a writable u32 and is filled from the same searcher on success.
#[no_mangle]
pub unsafe extern "C" fn tantivy_prepare_text_match(
    reader: *mut c_void,
    query: *const c_char,
    len: usize,
    phrase: bool,
    parameter: u32,
    coverage: *mut u32,
) -> RustResult {
    let reader = reader.cast::<IndexReaderWrapper>();
    if !valid_array(reader, 1) {
        return RustResult::from_error("invalid text reader pointer".into());
    }
    if !valid_array(coverage, 1) {
        return RustResult::from_error("invalid coverage pointer".into());
    }
    if !valid_array(query, len) {
        return RustResult::from_error("invalid text query buffer".into());
    }
    let rule = if phrase {
        MatchRule::Phrase { slop: parameter }
    } else {
        MatchRule::AtLeast(parameter)
    };
    let reader = unsafe { &*reader };
    unsafe { input_text(query, len) }
        .and_then(|q| reader.prepare_text_match(q, rule))
        .map(|(prepared, covered)| {
            unsafe {
                *coverage = covered;
            }
            create_binding(prepared)
        })
        .into()
}

/// OR matching rows into the first output.bit_len bits, preserving padding.
/// A null want requests the full snapshot. It requires start == 0 and enough
/// output bits for all rows. Otherwise bit i in both bitmaps is row start + i.
/// Returns U32(1) on completion or U32(0) with unchanged output when a mask
/// requires a row mapping the index lacks. Discard output on error.
///
/// # Safety
/// The handle must be live and exclusive. Output must be exclusively writable.
/// Each bitmap must contain one initialized u64 per 64 bits, rounded up.
/// A non-null want must not alias the output.
#[no_mangle]
pub unsafe extern "C" fn tantivy_text_match(
    prepared: *mut c_void,
    start: u32,
    want: *const u64,
    mut output: TextBitmap,
) -> RustResult {
    let ptr = prepared.cast::<PreparedMatch>();
    if !valid_array(ptr, 1) {
        return RustResult::from_error("invalid prepared match pointer".into());
    }
    let bits = output.bit_len;
    let words = match unsafe { output.borrow() } {
        Ok(words) => words,
        Err(err) => return RustResult::from_error(err.to_string()),
    };
    let wanted = if want.is_null() {
        None
    } else if words.is_empty() {
        Some(&[][..])
    } else {
        if !valid_array(want, words.len()) {
            return RustResult::from_error("invalid bitmap of wanted rows".into());
        }
        Some(unsafe { std::slice::from_raw_parts(want, words.len()) })
    };
    unsafe { &mut *ptr }
        .match_into(start, wanted, words, bits)
        .map(u32::from)
        .map_err(TantivyBindingError::from)
        .into()
}

/// # Safety
/// The handle must be null or a live, exclusively owned prepared match.
#[no_mangle]
pub unsafe extern "C" fn tantivy_free_text_match(prepared: *mut c_void) {
    if !prepared.is_null() {
        free_binding::<PreparedMatch>(prepared);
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
        Err(err) => RustResult::from_error(err.to_string()),
    }
}
