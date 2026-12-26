use std::collections::HashSet;
use std::ffi::{c_void, CString};
use std::path::PathBuf;

use serde_json::json;
use tantivy::tokenizer::{TextAnalyzer, Token, TokenStream, MAX_TOKEN_LEN};
use tempfile::TempDir;

use super::morphology::{MorphTokenizer, Morphology};
use crate::analyzer::{create_analyzer, set_options, validate_analyzer};
use crate::analyzer::{try_token_stream, AnalysisErrors};
use crate::array::{free_rust_result, Value};
use crate::error::{Result, TantivyBindingError, TantivyBindingErrorCode};
use crate::index_reader::IndexReaderWrapper;
use crate::index_writer::IndexWriterWrapper;
use crate::token_stream_c::*;
use crate::tokenizer_c::*;
use crate::util::set_bitset;
use crate::TantivyIndexVersion;

#[derive(Clone)]
struct Fails;
impl Morphology for Fails {
    fn analyze(&self, _: &str) -> Result<Vec<Token>> {
        Err(TantivyBindingError::InternalError(
            "injected failure".into(),
        ))
    }
}

#[test]
fn errors_survive_stream_creation_and_do_not_leak_to_next_call() {
    let mut failed = TextAnalyzer::builder(MorphTokenizer(Fails, Default::default())).build();
    let err = tantivy_create_token_stream(&mut failed as *mut _ as *mut c_void, c"abc".as_ptr(), 3);
    assert!(!err.success);
    assert_eq!(err.error_code, TantivyBindingErrorCode::Internal);
    free_rust_result(err);

    let mut good = create_analyzer(r#"{"type":"standard"}"#, "").unwrap();
    assert!(try_token_stream(&mut good, "abc").unwrap().advance());
}

#[test]
fn query_errors_do_not_poison_a_shared_writer_or_consume_worker_errors() {
    let errors = AnalysisErrors::default();
    let failed = TextAnalyzer::builder(MorphTokenizer(Fails, errors.clone())).build();
    let mut query = failed.clone();
    assert!(try_token_stream(&mut query, "bad").is_err());
    errors.check().unwrap();

    let mut worker = failed.clone();
    std::thread::spawn(move || {
        assert!(!worker.token_stream("bad").advance());
    })
    .join()
    .unwrap();
    assert!(try_token_stream(&mut query, "bad").is_err());
    assert!(errors
        .check()
        .unwrap_err()
        .to_string()
        .contains("injected failure"));
    errors.clear();
    errors.check().unwrap();
}

fn install_failing_tokenizer(writer: &mut IndexWriterWrapper) -> TextAnalyzer {
    let errors = AnalysisErrors::default();
    let failing = TextAnalyzer::builder(MorphTokenizer(Fails, errors.clone())).build();
    match writer {
        IndexWriterWrapper::V5(w) => {
            w.analysis_errors = Some(errors);
            w._index.tokenizers().register(
                "test",
                crate::index_writer_v5::adapt_analyzer(failing.clone()),
            );
        }
        IndexWriterWrapper::V7(w) => {
            w.analysis_errors = Some(errors);
            w.index.tokenizers().register("test", failing.clone());
        }
    }
    failing
}

#[test]
fn failed_finish_keeps_the_previous_snapshot() {
    for version in [TantivyIndexVersion::V5, TantivyIndexVersion::V7] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut writer = IndexWriterWrapper::create_text_writer(
            "text", path, "test", STANDARD, "", 1, 50_000_000, false, false, version,
        )
        .unwrap();
        writer.add("before", Some(0)).unwrap();
        writer.commit().unwrap();
        install_failing_tokenizer(&mut writer);
        if version == TantivyIndexVersion::V7 {
            let snapshot = writer.create_snapshot_reader(set_bitset).unwrap();
            let mut found = HashSet::<u32>::new();
            assert!(snapshot
                .match_query("bad", &mut found as *mut _ as *mut c_void)
                .is_err());
            // A failed read of this writer's registry must not fail the next commit.
            writer.commit().unwrap();
        }
        writer.add("bad", Some(1)).unwrap();
        assert!(writer
            .finish()
            .unwrap_err()
            .to_string()
            .contains("injected failure"));
        let reader = IndexReaderWrapper::load(path, true, set_bitset).unwrap();
        assert_eq!(reader.count().unwrap(), 1);
    }
}

#[test]
fn worker_errors_abort_commit_until_rollback() {
    for version in [TantivyIndexVersion::V5, TantivyIndexVersion::V7] {
        for array in [false, true] {
            let dir = TempDir::new().unwrap();
            let path = dir.path().to_str().unwrap();
            let mut writer = IndexWriterWrapper::create_text_writer(
                "text", path, "test", STANDARD, "", 1, 50_000_000, false, false, version,
            )
            .unwrap();

            writer.add("before", Some(0)).unwrap();
            writer.commit().unwrap();
            let failing = install_failing_tokenizer(&mut writer);
            // Only raw strings are queued. Inference fails on the indexing worker.
            if array {
                writer.add_array(["a", "b"], Some(1)).unwrap();
            } else {
                writer.add("input", Some(1)).unwrap();
            }
            for _ in 0..2 {
                let error = writer.commit().unwrap_err();
                assert_eq!(error.code(), TantivyBindingErrorCode::Internal);
                assert!(error.to_string().contains("injected failure"), "{error}");
            }
            assert!(writer.add("uncommitted", Some(2)).is_err());
            writer.rollback().unwrap();
            // A deterministic failure must be reported again when replayed.
            writer.add("input", Some(1)).unwrap();
            assert!(writer
                .commit()
                .unwrap_err()
                .to_string()
                .contains("injected failure"));
            writer.rollback().unwrap();
            let good = create_analyzer(STANDARD, "").unwrap();
            match &writer {
                IndexWriterWrapper::V5(w) => w
                    ._index
                    .tokenizers()
                    .register("test", crate::index_writer_v5::adapt_analyzer(good)),
                IndexWriterWrapper::V7(w) => w.index.tokenizers().register("test", good),
            }
            writer.add("after", Some(1)).unwrap();
            writer.finish().unwrap();

            let reader = IndexReaderWrapper::load(path, true, set_bitset).unwrap();
            assert_eq!(reader.count().unwrap(), 2);
            let mut found = HashSet::<u32>::new();
            let bits = &mut found as *mut _ as *mut c_void;
            reader.register_tokenizer("test".into(), failing);
            assert!(reader.match_query("abc", bits).is_err());
            assert!(reader.phrase_match_query("abc", 0, bits).is_err());
            reader.register_tokenizer("test".into(), create_analyzer(STANDARD, "").unwrap());
            for (query, expected) in [
                ("before", HashSet::from([0u32])),
                ("after", HashSet::from([1u32])),
            ] {
                found.clear();
                // Across commits V5 stores per-segment IDs. The phrase collector
                // resolves the doc_id fast field to the original row offset.
                reader.phrase_match_query(query, 0, bits).unwrap();
                assert_eq!(found, expected, "{version:?}, {query}");
            }
            found.clear();
            reader.match_query("input a b uncommitted", bits).unwrap();
            assert!(found.is_empty());
        }
    }
}

const STANDARD: &str = r#"{"tokenizer":"standard"}"#;

#[test]
fn worker_keeps_tantivy_term_length_behavior() {
    check_long_terms(
        STANDARD,
        &"z".repeat(MAX_TOKEN_LEN),
        &"z".repeat(MAX_TOKEN_LEN + 1),
    );
}

fn check_long_terms(params: &str, accepted: &str, oversized: &str) {
    let mut analyzer = create_analyzer(params, "").unwrap();
    // Keep the normalized Sudachi input under its own u16 limit. A longer
    // suffix would cause a chunk split before the term reaches the writer.
    let text = format!("{oversized} x");
    let mut stream = try_token_stream(&mut analyzer, &text).unwrap();
    assert!(stream.advance());
    assert!(stream.token().text.len() > MAX_TOKEN_LEN);
    assert!(stream.advance());
    assert_eq!(stream.token().text, "x");
    assert_eq!(stream.token().position, 1);
    drop(stream);

    for version in [TantivyIndexVersion::V5, TantivyIndexVersion::V7] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut writer = IndexWriterWrapper::create_text_writer(
            "text", path, "test", params, "", 1, 50_000_000, false, false, version,
        )
        .unwrap();
        writer.add(accepted, Some(0)).unwrap();
        writer.add(text.as_str(), Some(1)).unwrap();
        writer.add_array([oversized, "x"], Some(2)).unwrap();
        if params == STANDARD {
            writer
                .add(format!("p {oversized} q").as_str(), Some(3))
                .unwrap();
        }
        writer.finish().unwrap();
        let reader = IndexReaderWrapper::load(path, true, set_bitset).unwrap();
        reader.register_tokenizer("test".into(), analyzer.clone());
        for (query, expected) in [
            (accepted, HashSet::from([0u32])),
            (oversized, HashSet::new()),
            ("x", HashSet::from([1, 2])),
        ] {
            let mut found = HashSet::<u32>::new();
            reader
                .match_query(query, &mut found as *mut _ as *mut c_void)
                .unwrap();
            assert_eq!(found, expected, "{version:?}, query bytes={}", query.len());
        }
        if params == STANDARD {
            // Skipping an overlong term must not make its neighbors adjacent.
            let mut found = HashSet::<u32>::new();
            let bits = &mut found as *mut _ as *mut c_void;
            reader.phrase_match_query("p q", 0, bits).unwrap();
            assert!(found.is_empty());
            reader.phrase_match_query("p q", 1, bits).unwrap();
            assert_eq!(found, HashSet::from([3]));
        }
    }
}

#[test]
fn unknown_parameters_are_rejected_before_model_initialization() {
    for tokenizer in [
        json!({"type":"sudachi","mode":"D"}),
        json!({"type":"sudachi","path":"customer-path"}),
        json!({"type":"kiwi","library":"customer-path"}),
        json!({"type":"kiwi","filter_pos":"false"}),
    ] {
        let params = json!({"tokenizer":tokenizer}).to_string();
        for err in [
            validate_analyzer(&params, "").unwrap_err(),
            create_analyzer(&params, "").err().unwrap(),
        ] {
            assert_eq!(err.code(), TantivyBindingErrorCode::InvalidArgument);
            assert!(!err.to_string().contains("customer-path"));
        }
    }
}

fn check_native(params: &str, text: &str, expected: &[&str]) {
    let params = CString::new(params).unwrap();
    let result = tantivy_create_analyzer(params.as_ptr(), c"".as_ptr());
    assert!(result.success);
    let Value::Ptr(handle) = result.value else {
        panic!("expected analyzer")
    };
    let cloned = tantivy_clone_analyzer(handle);
    tantivy_free_analyzer(handle);
    let result = tantivy_create_token_stream(cloned, text.as_ptr().cast(), text.len());
    assert!(result.success);
    let Value::Ptr(stream) = result.value else {
        panic!("expected token stream")
    };
    let mut terms = Vec::new();
    while tantivy_token_stream_advance(stream) {
        let v = tantivy_token_stream_get_token_view(stream);
        assert!(text
            .get(v.start_offset as usize..v.end_offset as usize)
            .is_some());
        // Token bytes are only valid until the next advance.
        let bytes = unsafe { std::slice::from_raw_parts(v.token.cast::<u8>(), v.token_len) };
        terms.push(std::str::from_utf8(bytes).unwrap().to_owned());
    }
    tantivy_free_token_stream(stream);
    tantivy_free_analyzer(cloned);
    assert_eq!(terms, expected);
}

fn check_index(params: &str, document: &str, phrase: &str) {
    for version in [TantivyIndexVersion::V5, TantivyIndexVersion::V7] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut writer = IndexWriterWrapper::create_text_writer(
            "text", path, "test", params, "", 1, 50_000_000, false, false, version,
        )
        .unwrap();
        writer.add("unrelated", Some(0)).unwrap();
        writer.add(document, Some(1)).unwrap();
        writer.add_array(["unrelated", document], Some(2)).unwrap();
        writer.finish().unwrap();
        let reader = IndexReaderWrapper::load(path, true, set_bitset).unwrap();
        reader.register_tokenizer("test".into(), create_analyzer(params, "").unwrap());
        let mut found = HashSet::<u32>::new();
        reader
            .phrase_match_query(phrase, 0, &mut found as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(found, HashSet::from([1, 2]), "phrase / {version:?}");
        found.clear();
        reader
            .match_query(phrase, &mut found as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(found, HashSet::from([1, 2]), "match / {version:?}");
    }
}

fn check_surface_order_numbers() {
    let params = r#"{"tokenizer":{"type":"sudachi","form":"surface"}}"#;
    let orders = ["注文⑴明細", "注文⑵明細", "注文 明細", "注文1明細"];
    for version in [TantivyIndexVersion::V5, TantivyIndexVersion::V7] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut writer = IndexWriterWrapper::create_text_writer(
            "text", path, "test", params, "", 1, 50_000_000, false, false, version,
        )
        .unwrap();
        for (i, order) in orders.iter().enumerate() {
            writer.add(*order, Some(i as i64)).unwrap();
        }
        writer.finish().unwrap();
        let reader = IndexReaderWrapper::load(path, true, set_bitset).unwrap();
        reader.register_tokenizer("test".into(), create_analyzer(params, "").unwrap());
        for (i, order) in orders.iter().enumerate() {
            let mut found = HashSet::<u32>::new();
            reader
                .phrase_match_query(order, 0, &mut found as *mut _ as *mut c_void)
                .unwrap();
            assert_eq!(found, HashSet::from([i as u32]), "{order} / {version:?}");
        }
    }
}

// Run in isolation: this test intentionally exercises process-global options.
#[test]
#[ignore = "requires MILVUS_TEST_MORPHOLOGY_ROOT and MILVUS_KIWI_LIBRARY"]
fn morphology_native_pipeline() {
    let path = PathBuf::from(std::env::var_os("MILVUS_TEST_MORPHOLOGY_ROOT").unwrap());
    let empty = TempDir::new().unwrap();
    set_options(&json!({"default_dict_path":empty.path()}).to_string()).unwrap();
    for name in ["sudachi", "kiwi"] {
        let params = json!({"tokenizer":name}).to_string();
        let err = validate_analyzer(&params, "").unwrap_err();
        assert_eq!(err.code(), TantivyBindingErrorCode::Internal);
        assert!(!err.to_string().contains(empty.path().to_str().unwrap()));
    }
    set_options(&json!({"default_dict_path":path}).to_string()).unwrap();
    for (name, phrase, expected) in [
        (
            "sudachi",
            "関西国際空港を歩いた。",
            vec!["関西", "国際", "空港", "歩く"],
        ),
        (
            "kiwi",
            "서울에서 사과를 먹었다.",
            vec!["서울", "사과", "먹"],
        ),
    ] {
        let params = json!({"tokenizer":name,"filter":["lowercase"]}).to_string();
        assert!(validate_analyzer(&params, "").unwrap().is_empty());
        // Old Rust consumers can still read the stream without unwrapping a Result.
        let mut legacy = create_analyzer(&params, "").unwrap();
        let mut terms = Vec::new();
        legacy
            .token_stream(phrase)
            .process(&mut |t| terms.push(t.text.clone()));
        assert_eq!(terms, expected);
        assert!(crate::analyzer::create_index_analyzer(&params, "")
            .unwrap()
            .1
            .is_some());
        check_native(&params, phrase, &expected);
        check_index(&params, phrase, phrase);
        if name == "sudachi" {
            check_index(&params, "猫。\u{2028}犬\u{2029}鳥", "猫 犬 鳥");
            check_surface_order_numbers();
            // Each ㌍ normalizes to カロリー (12 UTF-8 bytes).
            let n = MAX_TOKEN_LEN / "カロリー".len();
            check_long_terms(&params, &"㌍".repeat(n), &"㌍".repeat(n + 1));
            let modified = json!({
                "tokenizer":{"type":name,"mode":"A"},
                "char_filter":[{"type":"mapping","mappings":["&=>ＡＢＣ"]}]
            })
            .to_string();
            let mut analyzer = create_analyzer(&modified, "").unwrap();
            let mut stream = try_token_stream(&mut analyzer, "猫 &").unwrap();
            assert!(stream.advance());
            assert!(stream.advance());
            let token = stream.token();
            assert_eq!(
                (token.text.as_str(), token.offset_from, token.offset_to),
                ("abc", 4, 5)
            );
        }
        let nested = json!({"tokenizer":{"type":"language_identifier","analyzers":{
            "default":{"tokenizer":name}
        }}})
        .to_string();
        assert!(crate::analyzer::create_index_analyzer(&nested, "")
            .unwrap()
            .1
            .is_some());
        check_native(&nested, phrase, &expected);
        check_index(&nested, phrase, phrase);

        // A dormant morphology branch must not make a standard row fail.
        let lang = if name == "sudachi" {
            "Japanese"
        } else {
            "Korean"
        };
        let mixed = json!({"tokenizer":{"type":"language_identifier","analyzers":{
            "default":{"tokenizer":"standard"}, (lang):{"tokenizer":name}
        }}})
        .to_string();
        check_long_terms(
            &mixed,
            &"z".repeat(MAX_TOKEN_LEN),
            &"z".repeat(MAX_TOKEN_LEN + 1),
        );
    }
}
