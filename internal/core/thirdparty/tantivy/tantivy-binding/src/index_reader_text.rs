use std::ffi::c_void;

use tantivy::{
    query::{BooleanQuery, PhraseQuery, Query},
    tokenizer::{TextAnalyzer, TokenStream},
    Searcher, Term,
};

use crate::{
    analyzer::standard_analyzer, error::TantivyBindingError, index_reader::IndexReaderWrapper,
};
use crate::{
    bitset_wrapper::BitsetWrapper, direct_bitset_collector::DirectBitsetCollector, error::Result,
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

    // split the query string into multiple tokens using index's default tokenizer,
    // and then execute the disconjunction of term query.
    pub(crate) fn match_query(&self, q: &str, bitset: *mut c_void) -> Result<u32> {
        let terms: Vec<Term> = self.tokenize_terms(q).into_iter().map(|(_, t)| t).collect();
        let collector = DirectBitsetCollector {
            bitset_wrapper: BitsetWrapper::new(bitset, self.set_bitset),
            terms: terms.clone(),
        };
        let query = BooleanQuery::new_multiterms_query(terms);
        let searcher = self.reader.searcher();
        searcher.search(&query, &collector)?;
        Ok(self.text_coverage(&searcher))
    }

    pub(crate) fn match_query_with_minimum(
        &self,
        q: &str,
        min_should_match: usize,
        bitset: *mut c_void,
    ) -> Result<u32> {
        use tantivy::query::{Occur, TermQuery};
        use tantivy::schema::IndexRecordOption;
        let mut subqueries: Vec<(Occur, Box<dyn tantivy::query::Query>)> = Vec::new();
        for (_, term) in self.tokenize_terms(q) {
            subqueries.push((
                Occur::Should,
                Box::new(TermQuery::new(term, IndexRecordOption::Basic)),
            ));
        }
        let effective_min = std::cmp::max(1, min_should_match);
        let query = BooleanQuery::with_minimum_required_clauses(subqueries, effective_min);
        self.search_text(&query, bitset)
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
        // An edit distance of 0 is exactly a term match. Take the cheaper
        // multiterms path instead of building a Levenshtein automaton per token.
        if max_edit_distance == 0 {
            return self.match_query(q, bitset);
        }
        use tantivy::query::FuzzyTermQuery;
        let distance = max_edit_distance as u8;
        let queries: Vec<Box<dyn tantivy::query::Query>> = self
            .tokenize_terms(q)
            .into_iter()
            .map(|(_, term)| {
                Box::new(FuzzyTermQuery::new(term, distance, true))
                    as Box<dyn tantivy::query::Query>
            })
            .collect();
        // A pure disjunction (OR) over the per-token fuzzy queries.
        let query = BooleanQuery::union(queries);
        self.search_text(&query, bitset)
    }

    // split the query string into multiple tokens using index's default tokenizer,
    // and then execute the disconjunction of term query.
    pub(crate) fn phrase_match_query(
        &self,
        q: &str,
        slop: u32,
        bitset: *mut c_void,
    ) -> Result<u32> {
        let mut terms_with_offset = self.tokenize_terms(q);
        // An analyzer can emit a token twice at one position. One copy is enough,
        // and PhraseQuery would read its posting list once for each copy.
        terms_with_offset.sort_unstable();
        terms_with_offset.dedup();
        if terms_with_offset.len() <= 1 {
            // tantivy will panic when terms.len() <= 1, so we forward to text match instead.
            let terms: Vec<Term> = terms_with_offset.into_iter().map(|(_, t)| t).collect();
            let query = BooleanQuery::new_multiterms_query(terms);
            return self.search_text(&query, bitset);
        }

        let phrase_query = PhraseQuery::new_with_offset_and_slop(terms_with_offset, slop);
        self.search_text(&phrase_query, bitset)
    }

    pub(crate) fn register_tokenizer(&self, tokenizer_name: String, tokenizer: TextAnalyzer) {
        self.index.tokenizers().register(&tokenizer_name, tokenizer)
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, ffi::c_void};

    use tempfile::TempDir;

    use crate::{index_writer::IndexWriterWrapper, util::set_bitset, TantivyIndexVersion};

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
        // No hits still covers both old slots, including the NULL placeholder.
        assert_eq!(reader.match_query("absent", ctx).unwrap(), 2);
        assert!(hits.ids.is_empty());
        assert_eq!(
            reader
                .match_query_with_minimum("target word", 2, ctx)
                .unwrap(),
            2
        );
        assert_eq!(reader.phrase_match_query("target word", 0, ctx).unwrap(), 2);
        assert_eq!(reader.fuzzy_match_query("target", 1, ctx).unwrap(), 2);
        assert_eq!(hits.ids, HashSet::from([0]));
        hits.ids.clear();
        // Reload in the collector, before the query returns its coverage.
        hits.reload = Some(reader.reader.clone());
        assert_eq!(reader.match_query("target", ctx).unwrap(), 2);
        assert!(hits.reload.is_none());
        assert_eq!(hits.ids, HashSet::from([0]));
        hits.ids.clear();
        assert_eq!(reader.match_query("target", ctx).unwrap(), 3);
        assert_eq!(hits.ids, HashSet::from([0, 2]));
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
                        let mut result: HashSet<u32> = HashSet::new();
                        reader
                            .phrase_match_query(
                                "alpha beta",
                                slop,
                                &mut result as *mut _ as *mut c_void,
                            )
                            .unwrap();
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
                    let mut result: HashSet<u32> = HashSet::new();
                    reader
                        .phrase_match_query(query, 0, &mut result as *mut _ as *mut c_void)
                        .unwrap();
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

        let slop = 1;
        let reader = writer.create_reader(set_bitset).unwrap();
        let mut res: HashSet<u32> = HashSet::new();
        reader
            .phrase_match_query("网球滑雪", slop, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(res, vec![0].into_iter().collect::<HashSet<u32>>());

        let slop = 2;
        let mut res: HashSet<u32> = HashSet::new();
        let reader = writer.create_reader(set_bitset).unwrap();
        reader
            .phrase_match_query("网球滑雪", slop, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(res, vec![0, 1].into_iter().collect::<HashSet<u32>>());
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
                let mut hits: HashSet<u32> = HashSet::new();
                reader
                    .phrase_match_query(phrase, slop, &mut hits as *mut _ as *mut c_void)
                    .unwrap();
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

        let mut res: HashSet<u32> = HashSet::new();
        reader
            .match_query("hello world", &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(res, (0..100000).collect::<HashSet<u32>>());
    }

    #[test]
    fn test_min_should_match_match_query() {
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

        // min=1 behaves like union of tokens
        let mut res: HashSet<u32> = HashSet::new();
        reader
            .match_query_with_minimum("a b", 1, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(res, vec![0, 1, 2, 4].into_iter().collect::<HashSet<u32>>());

        // min=2 requires at least two tokens
        res.clear();
        reader
            .match_query_with_minimum("a b c", 2, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(res, vec![0, 1, 2, 4].into_iter().collect::<HashSet<u32>>());

        // min=3 requires all three tokens
        res.clear();
        reader
            .match_query_with_minimum("a b c", 3, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(res, vec![4].into_iter().collect::<HashSet<u32>>());

        // large min should yield empty
        res.clear();
        reader
            .match_query_with_minimum("a b c", 10, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert!(res.is_empty());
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
}
