use std::collections::HashSet;
use std::ffi::{c_void, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::{Mutex, MutexGuard};

use serde_json::json;
use tantivy::tokenizer::{TextAnalyzer, Token, TokenStream, MAX_TOKEN_LEN};
use tempfile::TempDir;

use super::morphology::{MorphTokenizer, Morphology};
use super::sudachi_tokenizer::{analyze_chunks, ChunkError};
use crate::analyzer::{create_analyzer, set_options, validate_analyzer};
use crate::array::Value;
use crate::error::{Result, TantivyBindingErrorCode};
use crate::index_reader::IndexReaderWrapper;
use crate::index_writer::IndexWriterWrapper;
use crate::token_stream_c::*;
use crate::tokenizer_c::*;
use crate::util::set_bitset;
use crate::TantivyIndexVersion;

// The policy applies to every thread, including background index writers.
// Serialize the fault-injection tests and restore the default on exit.
pub(super) struct ErrorPolicyGuard {
    _lock: MutexGuard<'static, ()>,
}

impl Drop for ErrorPolicyGuard {
    fn drop(&mut self) {
        set_options(&json!({"on_error":"panic"}).to_string()).unwrap();
    }
}

pub(super) fn error_policy(value: &str) -> ErrorPolicyGuard {
    static LOCK: Mutex<()> = Mutex::new(());
    let guard = ErrorPolicyGuard {
        _lock: LOCK.lock().unwrap_or_else(|e| e.into_inner()),
    };
    set_options(&json!({"on_error":value}).to_string()).unwrap();
    guard
}

fn chunk_analyzer() -> TextAnalyzer {
    TextAnalyzer::builder(MorphTokenizer(FailsWithinChunk)).build()
}

fn three_chunks(middle: &str) -> String {
    format!("{:<32768}{middle:<32768}right", "left")
}

#[test]
fn shared_error_policy_updates_existing_tokenizers_and_clones() {
    let _guard = error_policy("panic");
    let mut analyzer = chunk_analyzer();
    let mut cloned = analyzer.clone();
    let fails = |a: &mut TextAnalyzer| {
        catch_unwind(AssertUnwindSafe(|| a.token_stream("error").advance())).is_err()
    };
    assert!(fails(&mut analyzer));
    set_options(&json!({"on_error":"empty"}).to_string()).unwrap();
    // Partial updates and rejected values must preserve the active policy.
    set_options(&json!({}).to_string()).unwrap();
    for value in [json!("skip"), json!("PANIC"), json!(false), json!(null)] {
        let error = set_options(&json!({"on_error":value}).to_string()).unwrap_err();
        assert_eq!(error.code(), TantivyBindingErrorCode::InvalidArgument);
        assert!(!analyzer.token_stream("error").advance());
    }
    assert!(!cloned.token_stream("error").advance());
    set_options(&json!({"on_error":"panic"}).to_string()).unwrap();
    assert!(fails(&mut cloned));
}

#[test]
fn analyzer_on_error_refresh_via_native_options() {
    use crate::array::free_rust_result;
    use std::ffi::CStr;

    let _guard = error_policy("panic");
    let mut analyzer = chunk_analyzer();
    let result = tantivy_set_analyzer_options(c"{\"on_error\":\"empty\"}".as_ptr());
    assert!(result.success);
    free_rust_result(result);
    let params = c"{\"on_error\":\"typo\",\"default_dict_path\":\"private-root\"}";
    let result = tantivy_set_analyzer_options(params.as_ptr());
    assert!(!result.success);
    assert_eq!(result.error_code, TantivyBindingErrorCode::InvalidArgument);
    // SAFETY: the result owns the error string until free_rust_result.
    let message = unsafe { CStr::from_ptr(result.error) }.to_str().unwrap();
    assert!(message.contains("function.analyzer.on_error"));
    assert!(!message.contains("private-root"));
    free_rust_result(result);
    assert!(!analyzer.token_stream("error").advance());
}

#[test]
fn sudachi_on_error_applies_to_the_whole_input() {
    let _guard = error_policy("panic");
    let mut analyzer = chunk_analyzer();
    for text in [
        three_chunks("error"),
        three_chunks("panic"),
        "backend panic".to_owned(),
    ] {
        // Deliberately trigger the panic policy only on the Rust caller thread.
        set_options(&json!({"on_error":"panic"}).to_string()).unwrap();
        assert!(catch_unwind(AssertUnwindSafe(|| analyzer.token_stream(&text).advance())).is_err());
        set_options(&json!({"on_error":"empty"}).to_string()).unwrap();
        assert!(!analyzer.token_stream(&text).advance());
        let mut next = analyzer.token_stream("after");
        assert!(next.advance());
        assert_eq!(
            (next.token().text.as_str(), next.token().position),
            ("after", 0)
        );
        assert!(!next.advance());
    }
}

#[test]
fn empty_policy_returns_a_successful_empty_native_stream() {
    let _guard = error_policy("empty");
    let mut analyzer = chunk_analyzer();
    for marker in ["error", "panic"] {
        let text = three_chunks(marker);
        let result = tantivy_create_token_stream(
            (&mut analyzer as *mut TextAnalyzer).cast(),
            text.as_ptr().cast(),
            text.len(),
        );
        assert!(result.success);
        let Value::Ptr(stream) = result.value else {
            panic!("expected a native token stream")
        };
        assert!(!tantivy_token_stream_advance(stream));
        tantivy_free_token_stream(stream);
    }
    assert!(analyzer.token_stream("after").advance());
}

fn check_failed_queries(reader: &IndexReaderWrapper) {
    for query in ["error", "panic"] {
        let mut found = HashSet::<u32>::new();
        let bits = &mut found as *mut _ as *mut c_void;
        reader.match_query(query, bits).unwrap();
        assert!(found.is_empty(), "{query}");
        reader.phrase_match_query(query, 0, bits).unwrap();
        assert!(found.is_empty(), "{query}");
    }
    let mut found = HashSet::<u32>::new();
    reader
        .match_query("before", &mut found as *mut _ as *mut c_void)
        .unwrap();
    assert_eq!(found, HashSet::from([0]));
}

fn register_writer_analyzer(writer: &IndexWriterWrapper, analyzer: TextAnalyzer) {
    match writer {
        IndexWriterWrapper::V5(w) => w
            ._index
            .tokenizers()
            .register("test", crate::index_writer_v5::adapt_analyzer(analyzer)),
        IndexWriterWrapper::V7(w) => w.index.tokenizers().register("test", analyzer),
    }
}

#[test]
fn sudachi_empty_policy_preserves_other_array_values() {
    let _guard = error_policy("empty");
    for version in [TantivyIndexVersion::V5, TantivyIndexVersion::V7] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut writer = IndexWriterWrapper::create_text_writer(
            "text", path, "test", STANDARD, "", 1, 50_000_000, false, false, version,
        )
        .unwrap();
        // Make both marker terms searchable before injecting the failures.
        writer.add("before error panic", Some(0)).unwrap();
        writer.commit().unwrap();

        register_writer_analyzer(&writer, chunk_analyzer());
        let failed = three_chunks("error");
        let panicked = three_chunks("panic");
        writer
            .add_array(
                [
                    "first",
                    failed.as_str(),
                    "middle",
                    panicked.as_str(),
                    "last",
                ],
                Some(1),
            )
            .unwrap();
        writer.add("error", Some(2)).unwrap();
        writer.add("panic", Some(3)).unwrap();
        writer.commit().unwrap();
        if version == TantivyIndexVersion::V7 {
            let snapshot = writer.create_snapshot_reader(set_bitset).unwrap();
            assert_eq!(snapshot.count().unwrap(), 4);
            check_failed_queries(&snapshot);
        }

        // Finish must also succeed with failures in its own uncommitted batch.
        writer
            .add_array(["panic", "kept", "error"], Some(4))
            .unwrap();
        writer.add("after", Some(5)).unwrap();
        writer.finish().unwrap();

        let reader = IndexReaderWrapper::load(path, true, set_bitset).unwrap();
        assert_eq!(reader.count().unwrap(), 6);
        reader.register_tokenizer("test".into(), chunk_analyzer());
        check_failed_queries(&reader);

        // Query with a working tokenizer so an empty query cannot mask a
        // spurious indexed marker. The phrase collector also resolves V5's
        // segment-local document IDs to the original row offsets.
        reader.register_tokenizer("test".into(), create_analyzer(STANDARD, "").unwrap());
        for term in ["left", "right"] {
            let mut found = HashSet::<u32>::new();
            reader
                .match_query(term, &mut found as *mut _ as *mut c_void)
                .unwrap();
            assert!(found.is_empty(), "{version:?}, {term}");
        }
        for (term, row) in [
            ("before", 0u32),
            ("error", 0),
            ("panic", 0),
            ("first", 1),
            ("middle", 1),
            ("last", 1),
            ("kept", 4),
            ("after", 5),
        ] {
            let mut found = HashSet::<u32>::new();
            reader
                .phrase_match_query(term, 0, &mut found as *mut _ as *mut c_void)
                .unwrap();
            assert_eq!(found, HashSet::from([row]), "{version:?}, {term}");
        }
    }
}

const STANDARD: &str = r#"{"tokenizer":"standard"}"#;

#[derive(Clone)]
struct FailsWithinChunk;

impl Morphology for FailsWithinChunk {
    fn analyze(&self, text: &str) -> Result<Vec<Token>> {
        if text == "backend panic" {
            panic!("injected panic outside the chunk loop");
        }
        analyze_chunks(text, |chunk, base, tokens, position| {
            let term = chunk.trim_end();
            if term.is_empty() {
                return Ok(position);
            }
            // Fail after appending a provisional term to exercise rollback.
            tokens.push(Token {
                text: term.to_owned(),
                offset_from: base,
                offset_to: base + term.len(),
                position,
                position_length: 1,
            });
            match term {
                "error" => Err(ChunkError::Tokenization),
                "panic" => panic!("injected Sudachi chunk panic"),
                _ => Ok(position + 1),
            }
        })
    }
}

#[test]
fn sudachi_empty_policy_discards_whole_values_only_on_failure() {
    let _guard = error_policy("empty");
    for version in [TantivyIndexVersion::V5, TantivyIndexVersion::V7] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut writer = IndexWriterWrapper::create_text_writer(
            "text", path, "test", STANDARD, "", 1, 50_000_000, false, false, version,
        )
        .unwrap();
        register_writer_analyzer(&writer, chunk_analyzer());
        for (row, middle) in ["error", "panic", ""].iter().enumerate() {
            // A successful, tokenless middle chunk keeps its neighbors adjacent.
            let text = three_chunks(middle);
            writer.add(text.as_str(), Some(row as i64)).unwrap();
        }
        writer.finish().unwrap();
        let reader = IndexReaderWrapper::load(path, true, set_bitset).unwrap();
        reader.register_tokenizer("test".into(), create_analyzer(STANDARD, "").unwrap());
        for (query, slop, expected) in [
            ("left", 0, HashSet::from([2u32])),
            ("right", 0, HashSet::from([2])),
            ("error", 0, HashSet::new()),
            ("panic", 0, HashSet::new()),
            ("left right", 0, HashSet::from([2])),
            ("left right", 1, HashSet::from([2])),
        ] {
            let mut found = HashSet::<u32>::new();
            reader
                .phrase_match_query(query, slop, &mut found as *mut _ as *mut c_void)
                .unwrap();
            assert_eq!(found, expected, "{version:?}, {query}, slop={slop}");
        }
    }
}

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
    let mut stream = analyzer.token_stream(&text);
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
        json!({"type":"sudachi","on_error":"empty"}),
        json!({"type":"kiwi","on_error":"panic"}),
        json!({"type":"lindera","dict_kind":"ipadic","on_error":"empty"}),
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
    check_index_with_resources(params, "", document, phrase)
}

pub(super) fn check_index_with_resources(
    params: &str,
    extra_info: &str,
    document: &str,
    phrase: &str,
) {
    for version in [TantivyIndexVersion::V5, TantivyIndexVersion::V7] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut writer = IndexWriterWrapper::create_text_writer(
            "text", path, "test", params, extra_info, 1, 50_000_000, false, false, version,
        )
        .unwrap();
        writer.add("unrelated", Some(0)).unwrap();
        writer.add(document, Some(1)).unwrap();
        writer.add_array(["unrelated", document], Some(2)).unwrap();
        writer.finish().unwrap();
        let reader = IndexReaderWrapper::load(path, true, set_bitset).unwrap();
        reader.register_tokenizer("test".into(), create_analyzer(params, extra_info).unwrap());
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

fn check_distinct_phrases(params: &str, documents: &[&str], queries: &[&str]) {
    assert_eq!(documents.len(), queries.len());
    for version in [TantivyIndexVersion::V5, TantivyIndexVersion::V7] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut writer = IndexWriterWrapper::create_text_writer(
            "text", path, "test", params, "", 1, 50_000_000, false, false, version,
        )
        .unwrap();
        for (i, document) in documents.iter().enumerate() {
            writer.add(*document, Some(i as i64)).unwrap();
        }
        writer.finish().unwrap();
        let reader = IndexReaderWrapper::load(path, true, set_bitset).unwrap();
        reader.register_tokenizer("test".into(), create_analyzer(params, "").unwrap());
        for (i, query) in queries.iter().enumerate() {
            let mut found = HashSet::<u32>::new();
            reader
                .phrase_match_query(query, 0, &mut found as *mut _ as *mut c_void)
                .unwrap();
            assert_eq!(found, HashSet::from([i as u32]), "{query} / {version:?}");
        }
    }
}

// Run in isolation: this test intentionally exercises process-global options.
#[test]
#[ignore = "requires MILVUS_TEST_MORPHOLOGY_ROOT and MILVUS_KIWI_LIBRARY"]
fn morphology_native_pipeline() {
    let _guard = error_policy("empty");
    let path = PathBuf::from(std::env::var_os("MILVUS_TEST_MORPHOLOGY_ROOT").unwrap());
    let empty = TempDir::new().unwrap();
    set_options(&json!({"default_dict_path":empty.path()}).to_string()).unwrap();
    for name in ["sudachi", "kiwi"] {
        // Runtime fallback must never hide a missing model during initialization.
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
        let mut analyzer = create_analyzer(&params, "").unwrap();
        let mut terms = Vec::new();
        analyzer
            .token_stream(phrase)
            .process(&mut |t| terms.push(t.text.clone()));
        assert_eq!(terms, expected);
        for on_error in ["panic", "empty"] {
            set_options(&json!({"on_error":on_error}).to_string()).unwrap();
            check_native(&params, phrase, &expected);
        }
        check_index(&params, phrase, phrase);

        // Without packing, the limit would fall in the second city name.
        // A phrase spanning the chosen boundary must still match at slop 0.
        let (text, cities) = if name == "kiwi" {
            (
                " ".repeat(MAX_TOKEN_LEN - "서울。부".len()) + "서울。부산",
                ["서울", "부산"],
            )
        } else {
            (" ".repeat(32_764) + "東京。大阪", ["東京", "大阪"])
        };
        check_native(&params, &text, &cities);
        let mut stream = analyzer.token_stream(&text);
        for (i, city) in cities.iter().enumerate() {
            assert!(stream.advance());
            let t = stream.token();
            assert_eq!(t.position, i);
            assert_eq!(&text[t.offset_from..t.offset_to], *city);
        }
        assert_eq!(stream.token().offset_to, text.len());
        assert!(!stream.advance());
        drop(stream);
        check_index(&params, &text, &cities.join(" "));

        if name == "kiwi" {
            let joined = r#"{"tokenizer":{"type":"kiwi","join_affix":["noun_prefix"]}}"#;
            check_native(joined, "비급여", &["비급여"]);
            check_distinct_phrases(joined, &["비급여", "급여"], &["비급여", "급여"]);
        }
        if name == "sudachi" {
            check_index(&params, "猫。\u{2028}犬\u{2029}鳥", "猫 犬 鳥");
            let orders = ["注文⑴明細", "注文⑵明細", "注文 明細", "注文1明細"];
            check_distinct_phrases(
                r#"{"tokenizer":{"type":"sudachi","form":"surface"}}"#,
                &orders,
                &orders,
            );
            let prices = r#"{"tokenizer":{"type":"sudachi","nfkc_exclude":["㎡"]}}"#;
            check_native(prices, "30㎡10万円", &["30", "m2", "100000", "円"]);
            check_distinct_phrases(
                prices,
                &["賃貸 30㎡10万円/月", "賃貸 30㎡210万円/月"],
                &["10万円", "210万円"],
            );
            let temperatures = ["30℃MAX", "30℉MAX", "30 MAX"];
            check_distinct_phrases(
                r#"{"tokenizer":{"type":"sudachi","form":"surface","nfkc_exclude":["℃","℉"]}}"#,
                &temperatures,
                &temperatures,
            );
            // Each ㌍ normalizes to カロリー (12 UTF-8 bytes).
            let n = MAX_TOKEN_LEN / "カロリー".len();
            check_long_terms(&params, &"㌍".repeat(n), &"㌍".repeat(n + 1));
            let modified = json!({
                "tokenizer":{"type":name,"mode":"A"},
                "char_filter":[{"type":"mapping","mappings":["&=>ＡＢＣ"]}]
            })
            .to_string();
            let mut analyzer = create_analyzer(&modified, "").unwrap();
            let mut stream = analyzer.token_stream("猫 &");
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
