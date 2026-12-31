use std::ffi::c_void;

use tantivy::{
    query::{BooleanQuery, MatchRule, PreparedMatch, Query},
    tokenizer::{TextAnalyzer, TokenStream},
    Searcher, Term,
};

use crate::{
    analyzer::standard_analyzer,
    error::{Result, TantivyBindingError},
    index_reader::IndexReaderWrapper,
};

impl IndexReaderWrapper {
    // A commit can reach the index before it reaches this query's searcher.
    fn text_coverage(&self, searcher: &Searcher) -> u32 {
        self.doc_id_count(searcher.segment_readers().iter().map(|seg| seg.max_doc()))
    }

    fn search_text(&self, query: &dyn Query, bitset: *mut c_void) -> Result<u32> {
        let searcher = self.reader.searcher();
        self.search_in(&searcher, query, bitset)?;
        Ok(self.text_coverage(&searcher))
    }

    // Tokenize `q` with the field's analyzer (falling back to the standard one)
    // and return each token's position and term. A cloned tokenizer keeps the
    // text-match queries thread-safe; this is the one place that tokenizes.
    fn tokenize_terms(&self, q: &str) -> Vec<(usize, Term)> {
        let mut tokenizer = self
            .index
            .tokenizer_for_field(self.field)
            .unwrap_or_else(|_| standard_analyzer(vec![]));
        let mut token_stream = tokenizer.token_stream(q);
        let mut terms = Vec::new();
        while token_stream.advance() {
            let token = token_stream.token();
            terms.push((
                token.position,
                Term::from_field_text(self.field, &token.text),
            ));
        }
        terms
    }

    pub(crate) fn prepare_text_match(
        &self,
        q: &str,
        rule: MatchRule,
    ) -> Result<(PreparedMatch, u32)> {
        let searcher = self.reader.searcher();
        let coverage = self.text_coverage(&searcher);
        let prepared = PreparedMatch::new(searcher, self.field, self.tokenize_terms(q), rule)?;
        let prepared = match self.id_field {
            Some(field) => prepared.with_row_id_field(field),
            None => prepared,
        };
        Ok((prepared, coverage))
    }

    // tokenize the query and OR a fuzzy (edit-distance) term query per token.
    pub(crate) fn fuzzy_match_query(
        &self,
        q: &str,
        max_edit_distance: u32,
        bitset: *mut c_void,
    ) -> Result<u32> {
        // tantivy's fuzzy automaton caps the edit distance at 2. Reject larger
        // values up front: the `as u8` cast below would otherwise wrap (e.g.
        // 256 -> 0) and silently turn a fuzzy query into an exact one.
        if max_edit_distance > 2 {
            return Err(TantivyBindingError::InvalidArgument(format!(
                "max_edit_distance {} exceeds the fuzzy limit of 2",
                max_edit_distance
            )));
        }
        use tantivy::query::FuzzyTermQuery;
        let terms = self.tokenize_terms(q).into_iter().map(|(_, term)| term);
        let query = if max_edit_distance == 0 {
            BooleanQuery::new_multiterms_query(terms.collect())
        } else {
            let queries = terms
                .map(|term| {
                    Box::new(FuzzyTermQuery::new(term, max_edit_distance as u8, true))
                        as Box<dyn Query>
                })
                .collect();
            BooleanQuery::union(queries)
        };
        self.search_text(&query, bitset)
    }

    pub(crate) fn register_tokenizer(&self, tokenizer_name: String, tokenizer: TextAnalyzer) {
        self.index.tokenizers().register(&tokenizer_name, tokenizer)
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, ffi::c_void};

    use tantivy::query::MatchRule::{self, AtLeast, Phrase};
    use tempfile::TempDir;

    use crate::{
        array::{free_rust_result, RustResult, Value},
        index_reader::IndexReaderWrapper,
        index_reader_text_c::{
            tantivy_free_text_match, tantivy_prepare_text_match, tantivy_text_match, TextBitmap,
        },
        index_writer::IndexWriterWrapper,
        util::set_bitset,
        TantivyIndexVersion,
    };

    impl IndexReaderWrapper {
        pub(crate) fn matching_rows(&self, text: &str, rule: MatchRule) -> HashSet<u32> {
            let (mut prepared, count) = self.prepare_text_match(text, rule).unwrap();
            let mut words = vec![0; (count as usize).div_ceil(64)];
            assert!(prepared
                .match_into(0, None, &mut words, count as usize)
                .unwrap());
            (0..count)
                .filter(|&row| words[row as usize / 64] & (1 << (row % 64)) != 0)
                .collect()
        }
    }

    #[test]
    fn text_coverage_uses_the_searcher_that_collected_hits() {
        struct Hits {
            ids: HashSet<u32>,
            reload: Option<tantivy::IndexReader>,
        }
        extern "C" fn collect_and_reload(ctx: *mut c_void, ids: *const u32, len: usize) {
            let hits = unsafe { &mut *ctx.cast::<Hits>() };
            set_bitset((&mut hits.ids as *mut HashSet<u32>).cast(), ids, len);
            if let Some(reader) = hits.reload.take() {
                reader.reload().unwrap();
            }
        }

        let mut writer = IndexWriterWrapper::create_text_writer(
            "text",
            "",
            "default",
            "{}",
            "",
            1,
            50_000_000,
            true,
            false,
            TantivyIndexVersion::V7,
        )
        .unwrap();
        writer.add("target word", Some(0)).unwrap();
        writer
            .add_array(std::iter::empty::<&str>(), Some(1))
            .unwrap();
        writer.commit().unwrap();
        let mut reader = writer.create_reader(collect_and_reload).unwrap();
        reader.reader = reader
            .index
            .reader_builder()
            .reload_policy(tantivy::ReloadPolicy::Manual)
            .try_into()
            .unwrap();
        writer.add("target word", Some(2)).unwrap();
        writer.commit().unwrap();
        assert_eq!(reader.count().unwrap(), 3);

        let mut hits = Hits {
            ids: HashSet::new(),
            reload: None,
        };
        let ctx = (&mut hits as *mut Hits).cast();
        // A full search must report the coverage of its own snapshot, even
        // after the reader advances. Empty results still cover the NULL slot.
        let mut absent = Prepared::new(&mut reader, "absent", false, 1);
        let mut minimum = Prepared::new(&mut reader, "target word", false, 2);
        let mut phrase = Prepared::new(&mut reader, "target word", true, 0);
        assert_eq!(reader.fuzzy_match_query("target", 1, ctx).unwrap(), 2);
        assert_eq!(hits.ids, HashSet::from([0]));
        hits.ids.clear();
        hits.reload = Some(reader.reader.clone());
        assert_eq!(reader.fuzzy_match_query("target", 1, ctx).unwrap(), 2);
        assert!(hits.reload.is_none());
        assert_eq!(hits.ids, HashSet::from([0]));
        for (prepared, expected) in [(&mut absent, 0), (&mut minimum, 1), (&mut phrase, 1)] {
            assert_eq!(prepared.1, 2);
            let mut words = [0];
            assert_handled(prepared.all(&mut words, 2));
            assert_eq!(words, [expected]);
        }
        let mut current = Prepared::new(&mut reader, "target", false, 1);
        assert_eq!(current.1, 3);
        let mut words = [0];
        assert_handled(current.all(&mut words, 3));
        assert_eq!(words, [0b101]);
    }

    #[test]
    fn test_tokenizer_position_mode_phrase_match_after_reopen() {
        use crate::{analyzer::create_analyzer, index_reader::IndexReaderWrapper};
        use serde_json::json;

        for name in ["icu", "thai", "jieba"] {
            for mode in [None, Some("char"), Some("token")] {
                let mut tokenizer = json!({"type": name, "mode": "exact"});
                if let Some(mode) = mode {
                    tokenizer["position_mode"] = json!(mode);
                }
                let params = json!({"tokenizer": tokenizer}).to_string();
                let dir = TempDir::new().unwrap();
                let path = dir.path().to_str().unwrap();
                let mut writer = IndexWriterWrapper::create_text_writer(
                    "text",
                    path,
                    "position_mode",
                    &params,
                    "",
                    1,
                    50_000_000,
                    false,
                    false,
                    TantivyIndexVersion::default_version(),
                )
                .unwrap();
                for (id, text) in ["alpha beta", "alpha x beta", "alpha longer beta"]
                    .iter()
                    .enumerate()
                {
                    writer.add(*text, Some(id as i64)).unwrap();
                }
                writer.commit().unwrap();
                let growing_reader = writer.create_reader(set_bitset).unwrap();
                let reloaded_reader = IndexReaderWrapper::load(path, true, set_bitset).unwrap();
                reloaded_reader.register_tokenizer(
                    "position_mode".to_string(),
                    create_analyzer(&params, "").unwrap(),
                );
                for reader in [&growing_reader, &reloaded_reader] {
                    // ICU and Jieba retain spaces; Thai emits only words.
                    let slop = if name == "thai" { 1 } else { 2 };
                    for (slop, expected) in [
                        (0, vec![0]),
                        (
                            slop,
                            if mode == Some("token") {
                                vec![0, 1, 2]
                            } else if name == "thai" {
                                vec![0]
                            } else {
                                vec![0, 1]
                            },
                        ),
                    ] {
                        let result = reader.matching_rows("alpha beta", Phrase { slop });
                        assert_eq!(
                            result,
                            expected.into_iter().collect(),
                            "{name}: {mode:?}, slop {slop}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_icu_keep_types_preserves_phrase_gaps_after_reopen() {
        use crate::{analyzer::create_analyzer, index_reader::IndexReaderWrapper};
        use serde_json::json;

        for mode in ["char", "token"] {
            let params = json!({"tokenizer": {
                "type": "icu", "position_mode": mode,
                "skip_none": true, "keep_types": ["letter"]
            }})
            .to_string();
            let dir = TempDir::new().unwrap();
            let path = dir.path().to_str().unwrap();
            let mut writer = IndexWriterWrapper::create_text_writer(
                "text",
                path,
                "icu",
                &params,
                "",
                1,
                50_000_000,
                false,
                false,
                TantivyIndexVersion::default_version(),
            )
            .unwrap();
            for (id, text) in ["a b", "a,  b", "a 123 b", "a 🔥 b"].iter().enumerate() {
                writer.add(*text, Some(id as i64)).unwrap();
            }
            writer.commit().unwrap();
            let growing_reader = writer.create_reader(set_bitset).unwrap();
            let reloaded_reader = IndexReaderWrapper::load(path, true, set_bitset).unwrap();
            reloaded_reader
                .register_tokenizer("icu".to_string(), create_analyzer(&params, "").unwrap());
            for reader in [&growing_reader, &reloaded_reader] {
                for (query, expected) in [
                    ("a b", vec![0, 1]),
                    (
                        "a 123 b",
                        if mode == "token" { vec![2, 3] } else { vec![2] },
                    ),
                    ("a 🔥 b", if mode == "token" { vec![2, 3] } else { vec![3] }),
                ] {
                    let result = reader.matching_rows(query, Phrase { slop: 0 });
                    assert_eq!(result, expected.into_iter().collect(), "{mode}: {query}");
                }
            }
        }
    }

    #[test]
    fn test_jeba() {
        let params = "{\"tokenizer\": \"jieba\"}".to_string();
        let dir = TempDir::new().unwrap();

        let mut writer = IndexWriterWrapper::create_text_writer(
            "text",
            dir.path().to_str().unwrap(),
            "jieba",
            &params,
            "",
            1,
            50_000_000,
            false,
            false,
            TantivyIndexVersion::default_version(),
        )
        .unwrap();

        writer.add("网球和滑雪", Some(0)).unwrap();
        writer.add("网球以及滑雪", Some(1)).unwrap();

        writer.commit().unwrap();

        let reader = writer.create_reader(set_bitset).unwrap();
        assert_eq!(
            reader.matching_rows("网球滑雪", Phrase { slop: 1 }),
            HashSet::from([0])
        );
        assert_eq!(
            reader.matching_rows("网球滑雪", Phrase { slop: 2 }),
            HashSet::from([0, 1])
        );
    }

    // jieba also emits the parts of a long word, and the pinyin filter spells out
    // the word and each part: 上海市 has "shang" twice at one position. A
    // decompounder does the same to a word that repeats a part.
    #[test]
    fn test_phrase_match_with_overlapping_tokens() {
        let pinyin = r#"{"tokenizer": "jieba", "filter": ["pinyin"]}"#;
        let decompounder = r#"{"tokenizer": "standard",
            "filter": [{"type": "decompounder", "word_list": ["bank"]}]}"#;
        for (params, texts, phrase, expected) in [
            (pinyin, ["我在上海市工作", "伤害是"], "上海市", vec![0]),
            (pinyin, ["向量数据库", "数据"], "数据库", vec![0]),
            // jieba emits 自弃 before 自暴自弃, so "zi" is at the positions 2, 0, 2.
            (pinyin, ["自暴自弃", "自弃"], "自暴自弃", vec![0]),
            // The phrase needs "san" at three positions, 三十三万 has only two.
            (pinyin, ["三十三三万", "三十三万"], "三十三三万", vec![0]),
            (
                decompounder,
                ["a bankbank", "bankbank a"],
                "a bankbank",
                vec![0],
            ),
            (decompounder, ["bankbank", "note"], "bankbank", vec![0]),
            // A repeated word is at two positions and stays two tokens.
            (decompounder, ["x x", "x y"], "x x", vec![0]),
        ] {
            let dir = TempDir::new().unwrap();
            let mut writer = IndexWriterWrapper::create_text_writer(
                "text",
                dir.path().to_str().unwrap(),
                "doubled",
                params,
                "",
                1,
                50_000_000,
                false,
                false,
                TantivyIndexVersion::default_version(),
            )
            .unwrap();
            for (row, text) in texts.iter().enumerate() {
                writer.add(*text, Some(row as i64)).unwrap();
            }
            writer.commit().unwrap();
            let reader = writer.create_reader(set_bitset).unwrap();
            for slop in [0, 1] {
                let hits = reader.matching_rows(phrase, Phrase { slop });
                assert_eq!(
                    hits,
                    expected.iter().copied().collect(),
                    "{phrase}, slop {slop}"
                );
            }
        }
    }

    #[test]
    fn test_read() {
        let dir = TempDir::new().unwrap();
        let mut writer = IndexWriterWrapper::create_text_writer(
            "text",
            dir.path().to_str().unwrap(),
            "default",
            "",
            "",
            1,
            50_000_000,
            false,
            false,
            TantivyIndexVersion::default_version(),
        )
        .unwrap();

        for i in 0..100000 {
            writer.add("hello world", Some(i)).unwrap();
        }
        writer.commit().unwrap();

        let reader = writer.create_reader(set_bitset).unwrap();

        let res = reader.matching_rows("hello world", AtLeast(1));
        assert_eq!(res, (0..100000).collect::<HashSet<u32>>());
    }

    #[test]
    fn test_minimum_should_match() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut writer = IndexWriterWrapper::create_text_writer(
            "text",
            dir.path().to_str().unwrap(),
            "default",
            "",
            "",
            1,
            50_000_000,
            false,
            false,
            TantivyIndexVersion::default_version(),
        )
        .unwrap();

        // doc ids: 0..4
        writer.add("a b", Some(0)).unwrap();
        writer.add("a c", Some(1)).unwrap();
        writer.add("b c", Some(2)).unwrap();
        writer.add("c", Some(3)).unwrap();
        writer.add("a b c", Some(4)).unwrap();
        writer.commit().unwrap();

        let reader = writer.create_reader(set_bitset).unwrap();

        assert_eq!(
            reader.matching_rows("a b", AtLeast(1)),
            HashSet::from([0, 1, 2, 4])
        );
        assert_eq!(
            reader.matching_rows("a b c", AtLeast(2)),
            HashSet::from([0, 1, 2, 4])
        );
        assert_eq!(
            reader.matching_rows("a b c", AtLeast(3)),
            HashSet::from([4])
        );
        assert!(reader.matching_rows("a b c", AtLeast(10)).is_empty());
    }

    #[test]
    fn test_fuzzy_match_query() {
        let dir = TempDir::new().unwrap();
        let mut writer = IndexWriterWrapper::create_text_writer(
            "text",
            dir.path().to_str().unwrap(),
            "default",
            "",
            "",
            1,
            50_000_000,
            false,
            false,
            TantivyIndexVersion::default_version(),
        )
        .unwrap();

        writer.add("allergy", Some(0)).unwrap();
        writer.add("allergic", Some(1)).unwrap();
        writer.add("apple", Some(2)).unwrap();
        writer.commit().unwrap();

        let reader = writer.create_reader(set_bitset).unwrap();

        // "alergy" is one edit away from "allergy" only.
        let mut res: HashSet<u32> = HashSet::new();
        reader
            .fuzzy_match_query("alergy", 1, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(res, vec![0].into_iter().collect::<HashSet<u32>>());

        // distance 0 is an exact term match, so a typo finds nothing.
        res.clear();
        reader
            .fuzzy_match_query("alergy", 0, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert!(res.is_empty());

        reader
            .fuzzy_match_query(
                "apple allergy apple",
                0,
                std::ptr::from_mut(&mut res).cast(),
            )
            .unwrap();
        assert_eq!(res, HashSet::from([0, 2]));

        // distance 2 still matches only "allergy"; "allergic" is distance 3 away.
        res.clear();
        reader
            .fuzzy_match_query("alergy", 2, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(res, vec![0].into_iter().collect::<HashSet<u32>>());

        // a multi-token query ORs the per-token fuzzy matches.
        res.clear();
        reader
            .fuzzy_match_query("alergy aple", 1, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(res, vec![0, 2].into_iter().collect::<HashSet<u32>>());

        // an out-of-range distance is rejected. 256 is chosen deliberately:
        // `256 as u8 == 0`, so without the guard this would wrap to an exact
        // match and return Ok; the guard must turn it into an error.
        res.clear();
        assert!(reader
            .fuzzy_match_query("alergy", 256, &mut res as *mut _ as *mut c_void)
            .is_err());
    }
    // A reader over one document per text, committed every `per_segment` texts
    // so that the index has several tantivy segments.
    fn text_reader(texts: &[String], per_segment: usize) -> IndexReaderWrapper {
        text_reader_with("", texts, per_segment)
    }

    fn text_reader_with(
        analyzer_params: &str,
        texts: &[String],
        per_segment: usize,
    ) -> IndexReaderWrapper {
        let dir = TempDir::new().unwrap();
        let mut writer = IndexWriterWrapper::create_text_writer(
            "text",
            dir.path().to_str().unwrap(),
            "default",
            analyzer_params,
            "",
            1,
            50_000_000,
            false,
            false,
            TantivyIndexVersion::default_version(),
        )
        .unwrap();
        for (row, text) in texts.iter().enumerate() {
            writer.add(text.as_str(), Some(row as i64)).unwrap();
            if row % per_segment == per_segment - 1 {
                writer.commit().unwrap();
            }
        }
        writer.commit().unwrap();
        writer.create_reader(set_bitset).unwrap()
    }

    fn assert_handled(result: RustResult) {
        assert!(result.success && matches!(result.value, Value::U32(1)));
        free_rust_result(result);
    }

    fn assert_error(result: RustResult) {
        assert!(!result.success);
        assert!(!result.error.is_null());
        free_rust_result(result);
    }

    fn bitmap(words: &mut [u64], bit_len: usize) -> TextBitmap {
        TextBitmap {
            words: words.as_mut_ptr(),
            word_count: words.len(),
            bit_len,
        }
    }

    struct Prepared(*mut c_void, u32);

    impl Prepared {
        fn new(reader: &mut IndexReaderWrapper, q: &str, phrase: bool, parameter: u32) -> Self {
            let query = if q.is_empty() {
                std::ptr::null()
            } else {
                q.as_ptr().cast()
            };
            let mut coverage = u32::MAX;
            let result = unsafe {
                tantivy_prepare_text_match(
                    std::ptr::from_mut(reader).cast(),
                    query,
                    q.len(),
                    phrase,
                    parameter,
                    &mut coverage,
                )
            };
            assert!(result.success);
            let Value::Ptr(ptr) = result.value else {
                panic!("expected a prepared match")
            };
            assert!(!ptr.is_null());
            free_rust_result(result);
            Self(ptr, coverage)
        }

        fn all(&mut self, words: &mut [u64], bits: usize) -> RustResult {
            unsafe { tantivy_text_match(self.0, 0, std::ptr::null(), bitmap(words, bits)) }
        }

        /// Returns whether the index can address rows.
        fn range(&mut self, start: u32, want: &[u64], words: &mut [u64], bits: usize) -> bool {
            assert_eq!(want.len(), bits.div_ceil(64));
            let output = bitmap(words, bits);
            let result = unsafe { tantivy_text_match(self.0, start, want.as_ptr(), output) };
            assert!(result.success);
            let Value::U32(answered @ 0..=1) = result.value else {
                panic!("expected a flag")
            };
            free_rust_result(result);
            answered == 1
        }
    }

    impl Drop for Prepared {
        fn drop(&mut self) {
            unsafe { tantivy_free_text_match(self.0) }
        }
    }

    // Both outputs must agree for analyzers that stack tokens at a position.
    #[test]
    fn prepared_phrase_with_stacked_tokens() {
        let decompounder = r#"{"tokenizer": "standard", "filter": [{"type": "decompounder", "word_list": ["bank"]}]}"#;
        let pinyin = r#"{"tokenizer": "jieba", "filter": ["pinyin"]}"#;
        for (analyzer, texts, phrases) in [
            (
                decompounder,
                ["bank", "bankbank", "bank bank"],
                ["bankbank", "bank bank"],
            ),
            (
                pinyin,
                ["我在上海市工作", "伤害是", "自暴自弃"],
                ["上海市", "自暴自弃"],
            ),
        ] {
            let mut reader = text_reader_with(analyzer, &texts.map(String::from), 3);
            for phrase in phrases {
                for slop in [0, 1] {
                    let mut prepared = Prepared::new(&mut reader, phrase, true, slop);
                    let mut range = [0];
                    let mut full = [0];
                    assert!(prepared.range(0, &[7], &mut range, 3));
                    assert_handled(prepared.all(&mut full, 3));
                    assert_ne!(full, [0], "{phrase} slop {slop}");
                    assert_eq!(range, full, "{phrase} slop {slop}");
                }
            }
        }
    }

    #[test]
    fn direct_bitset_multisegment_or_minimum_and_phrase() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static CALLBACKS: AtomicUsize = AtomicUsize::new(0);
        extern "C" fn count_calls(_: *mut c_void, _: *const u32, _: usize) {
            CALLBACKS.fetch_add(1, Ordering::Relaxed);
        }

        let mut docs = vec!["green".to_owned(); 130];
        for i in [0, 63, 129] {
            docs[i] = "red blue".into();
        }
        docs[64] = "red extra blue".into();
        docs[127] = "blue red".into();
        docs[128] = "red red".into();
        let mut reader = text_reader(&docs, 65);
        reader.set_bitset = count_calls;
        assert_eq!(reader.reader.searcher().segment_readers().len(), 2);
        for (phrase, q, arg, expected) in [
            (
                false,
                "red blue red",
                0,
                &[0usize, 63, 64, 127, 128, 129][..],
            ),
            (false, "red red absent", 2, &[0, 63, 64, 127, 128, 129]),
            (false, "red red blue absent", 3, &[0, 63, 64, 127, 129]),
            (false, "red blue", 2, &[0, 63, 64, 127, 129]),
            (false, "missing", 1, &[]),
            (true, "red blue", 0, &[0, 63, 129]),
            (true, "red blue", 1, &[0, 63, 64, 129]),
            (true, "red red", 0, &[128]),
            (true, "blue", 0, &[0, 63, 64, 127, 129]),
            (true, "", 0, &[]),
        ] {
            // Preserve previous hits, tail padding and the spare capacity.
            let mut words = [4u64, 0, 1 << 63, 0xdead_beef];
            let mut want = words;
            for &id in expected {
                want[id / 64] |= 1u64 << (id % 64);
            }
            let mut prepared = Prepared::new(&mut reader, q, phrase, arg);
            assert_handled(prepared.all(&mut words, docs.len()));
            assert_eq!(words, want, "{q} / {arg}");
        }
        assert_eq!(CALLBACKS.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn prepared_range_then_full_uses_the_same_snapshot() {
        let mut docs = vec!["red".to_owned(); 130];
        docs[65] = "blue".into();
        let mut reader = text_reader(&docs, 65);
        let mut prepared = Prepared::new(&mut reader, "red", false, 1);
        drop(reader);

        // Rows 60, 65 and 124. Extra wanted bits must not leak into the
        // padding or skip hits at the start of the next chunk.
        let mut words = [2, 1 << 60, 0xdead_beef];
        assert!(prepared.range(60, &[(1 << 5) | 1, u64::MAX], &mut words, 65));
        assert_eq!(words, [3, (1 << 60) | 1, 0xdead_beef]);
        let mut tail = [0];
        assert!(prepared.range(125, &[u64::MAX], &mut tail, 5));
        assert_eq!(tail, [0b11111]);

        // Full output must cover all rows, not just a range.
        words = [0; 3];
        assert_error(prepared.all(&mut words, 65));
        assert_eq!(words, [0; 3]);
        assert_handled(prepared.all(&mut words, 130));
        assert_eq!(words, [u64::MAX, u64::MAX ^ 2, 3]);
    }

    #[test]
    fn prepared_match_validates_ffi_buffers() {
        use std::ptr::{from_mut, null, null_mut};

        let mut reader = text_reader(&vec!["red".to_owned(); 65], 65);
        let ptr = from_mut(&mut reader).cast();
        let query = b"red".as_ptr().cast();
        let mut coverage = u32::MAX;
        for (p, q, len) in [
            (null_mut(), query, 3),
            (ptr, null(), 3),
            (ptr, query, usize::MAX),
            (ptr, b"\xff".as_ptr().cast(), 1),
        ] {
            assert_error(unsafe { tantivy_prepare_text_match(p, q, len, false, 1, &mut coverage) });
            assert_eq!(coverage, u32::MAX);
        }
        assert_error(unsafe { tantivy_prepare_text_match(ptr, query, 3, false, 1, null_mut()) });

        let prepared = Prepared::new(&mut reader, "red", false, 1);
        let mut buf = [3u64, 5];
        let out = buf.as_mut_ptr();
        let misaligned = out.cast::<u8>().wrapping_add(1).cast();
        for (words, word_count, bit_len) in [
            (null_mut(), 2, 65),
            (misaligned, 2, 65),
            (out, 1, 65),
            (out, 2, 64),
            (out, usize::MAX, 65),
            (out, 2, usize::MAX),
        ] {
            let output = TextBitmap {
                words,
                word_count,
                bit_len,
            };
            assert_error(unsafe { tantivy_text_match(prepared.0, 0, null(), output) });
            assert_eq!(buf, [3, 5]);
        }
        for (start, want) in [(1, null()), (0, misaligned.cast_const())] {
            let output = bitmap(&mut buf, 65);
            assert_error(unsafe { tantivy_text_match(prepared.0, start, want, output) });
        }
        assert_eq!(buf, [3, 5]);
        let empty = || TextBitmap {
            words: null_mut(),
            word_count: 0,
            bit_len: 0,
        };
        unsafe {
            // A null mask requests the full snapshot, even for zero bits.
            // A non-null empty mask selects an empty chunk.
            let want = std::ptr::dangling::<u64>();
            assert_error(tantivy_text_match(null_mut(), 0, want, empty()));
            assert_error(tantivy_text_match(null_mut(), 0, null(), empty()));
            assert_error(tantivy_text_match(prepared.0, 0, null(), empty()));
            assert_handled(tantivy_text_match(prepared.0, 0, want, empty()));
            let mut reader = text_reader(&[], 1);
            let mut no_terms = Prepared::new(&mut reader, "", false, 0);
            assert_handled(no_terms.all(&mut [], 0));
            tantivy_free_text_match(null_mut());
        }
    }

    #[test]
    fn prepared_match_maps_v5_rows_in_full_results_only() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut writer = IndexWriterWrapper::create_text_writer(
            "text",
            path,
            "default",
            "",
            "",
            1,
            50_000_000,
            false,
            false,
            TantivyIndexVersion::V5,
        )
        .unwrap();
        for (row, text) in [
            (5, "senior engineer"),
            (17, "sales lead"),
            (42, "staff engineer"),
        ] {
            writer.add(text, Some(row)).unwrap();
        }
        writer.finish().unwrap();
        let mut reader = IndexReaderWrapper::load(path, false, set_bitset).unwrap();
        let mut words = [0x0100u64];
        let mut missing = Prepared::new(&mut reader, "missing", false, 1);
        // Reject an undersized bitmap even if the term is absent.
        assert_error(missing.all(&mut words, 2));
        let mut term = Prepared::new(&mut reader, "engineer", false, 1);
        assert!(!term.range(0, &[u64::MAX], &mut words, 43));
        assert_eq!(words, [0x0100]);
        assert_handled(term.all(&mut words, 43));
        assert_eq!(words, [0x0100 | (1 << 5) | (1 << 42)]);

        let mut phrase = Prepared::new(&mut reader, "staff engineer", true, 0);
        words = [0x0100];
        assert!(!phrase.range(0, &[u64::MAX], &mut words, 43));
        // Three local docs do not imply that the mapped ids fit in three bits.
        assert_error(phrase.all(&mut words, 3));
        assert_eq!(words, [0x0100]);
        assert_handled(phrase.all(&mut words, 43));
        assert_eq!(words, [0x0100 | (1 << 42)]);
    }
}
