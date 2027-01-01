use std::ffi::{c_char, c_void, CStr};

use tantivy::tokenizer::TextAnalyzer;

use crate::analyzer::create_analyzer;
use crate::array::RustResult;
use crate::cstr_to_str;
use crate::index_writer::IndexWriterWrapper;
use crate::log::init_log;
use crate::util::create_binding;
use crate::TantivyIndexVersion;

#[no_mangle]
pub extern "C" fn tantivy_create_text_writer(
    field_name: *const c_char,
    path: *const c_char,
    tantivy_index_version: u32,
    analyzer_name: *const c_char,
    analyzer_params: *const c_char,
    analyzer_extra_info: *const c_char,
    num_threads: usize,
    overall_memory_budget_in_bytes: usize,
    in_ram: bool,
    enable_background_merge: bool,
    prepared_analyzer: *const c_void,
) -> RustResult {
    init_log();
    let field_name_str = cstr_to_str!(field_name);
    let path_str = cstr_to_str!(path);
    let name_str = cstr_to_str!(analyzer_name);
    let tantivy_index_version = match TantivyIndexVersion::from_u32(tantivy_index_version) {
        Ok(v) => v,
        Err(e) => return RustResult::from_binding_error(&e),
    };

    // SAFETY: the schema owns this optional TextAnalyzer for the duration of
    // the call. Each index registers its own clone, never a borrowed pointer.
    let analyzer = match unsafe { prepared_analyzer.cast::<TextAnalyzer>().as_ref() } {
        Some(analyzer) => Ok(analyzer.clone()),
        None => create_analyzer(
            cstr_to_str!(analyzer_params),
            cstr_to_str!(analyzer_extra_info),
        ),
    };
    let writer = analyzer.and_then(|analyzer| {
        IndexWriterWrapper::create_text_writer_with_analyzer(
            field_name_str,
            path_str,
            name_str,
            analyzer,
            num_threads,
            overall_memory_budget_in_bytes,
            in_ram,
            enable_background_merge,
            tantivy_index_version,
        )
    });
    match writer {
        Ok(wrapper) => RustResult::from_ptr(create_binding(wrapper)),
        Err(err) => RustResult::from_binding_error_msg(
            &err,
            format!("create tokenizer failed with error: {err}"),
        ),
    }
}

#[test]
fn writers_own_clones_of_the_prepared_analyzer() {
    use crate::{array::Value, index_reader::IndexReaderWrapper, util::set_bitset};
    use serde_json::json;
    use std::{collections::HashSet, ffi::CString};

    // Only the preparing schema knows which cached file belongs to "terms".
    let cache = tempfile::tempdir_in("/tmp").unwrap();
    crate::analyzer::set_options(&json!({"resource_path": "/tmp"}).to_string()).unwrap();
    std::fs::create_dir(cache.path().join("21")).unwrap();
    std::fs::write(cache.path().join("21/stop.txt"), "the\n").unwrap();
    let params = json!({
        "tokenizer": "standard",
        "filter": [{"type": "stop", "stop_words_file": {
            "type": "remote", "resource_name": "terms", "file_name": "stop.txt"
        }}]
    });
    let bindings = json!({
        "storage_name": cache.path().file_name().unwrap().to_str().unwrap(),
        "resource_map": {"terms": 21}
    });
    let prototype = create_analyzer(&params.to_string(), &bindings.to_string()).unwrap();
    let writers = [5, 7].map(|version| {
        let dir = tempfile::tempdir().unwrap();
        let path = CString::new(dir.path().to_str().unwrap()).unwrap();
        let result = tantivy_create_text_writer(
            c"text".as_ptr(),
            path.as_ptr(),
            version,
            c"prepared".as_ptr(),
            c"".as_ptr(),
            c"".as_ptr(),
            1,
            50_000_000,
            false,
            false,
            std::ptr::from_ref(&prototype).cast(),
        );
        let Value::Ptr(ptr) = result.value else {
            panic!("prepared writer failed for V{version}");
        };
        // SAFETY: take ownership of the writer returned by create_binding.
        let writer = unsafe { *Box::from_raw(ptr.cast::<IndexWriterWrapper>()) };
        (dir, writer)
    });
    drop(prototype);
    for (dir, mut writer) in writers {
        writer.add("the quick fox", Some(0)).unwrap();
        writer.finish().unwrap();
        let reader =
            IndexReaderWrapper::load(dir.path().to_str().unwrap(), true, set_bitset).unwrap();
        let mut hits = HashSet::<u32>::new();
        reader
            .terms_query_keyword_strs(&["the"], std::ptr::from_mut(&mut hits).cast())
            .unwrap();
        assert!(hits.is_empty());
        reader
            .terms_query_keyword_strs(&["quick"], std::ptr::from_mut(&mut hits).cast())
            .unwrap();
        assert_eq!(hits, HashSet::from([0]));
    }
}
