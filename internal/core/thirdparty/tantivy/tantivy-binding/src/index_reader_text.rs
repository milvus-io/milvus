use std::ffi::c_void;

use tantivy::{
    query::{BooleanQuery, PhraseQuery, TermQuery},
    schema::IndexRecordOption,
    tokenizer::{TextAnalyzer, TokenStream},
    Term,
};

use crate::{
    analyzer::standard_analyzer, error::TantivyBindingError, index_reader::IndexReaderWrapper,
};
use crate::{
    bitset_wrapper::BitsetWrapper, direct_bitset_collector::DirectBitsetCollector, error::Result,
};

impl IndexReaderWrapper {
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
    pub(crate) fn match_query(&self, q: &str, bitset: *mut c_void) -> Result<()> {
        let terms: Vec<Term> = self.tokenize_terms(q).into_iter().map(|(_, t)| t).collect();
        let collector = DirectBitsetCollector {
            bitset_wrapper: BitsetWrapper::new(bitset, self.set_bitset),
            terms: terms.clone(),
        };
        let query = BooleanQuery::new_multiterms_query(terms);
        let searcher = self.reader.searcher();
        searcher
            .search(&query, &collector)
            .map_err(TantivyBindingError::TantivyError)
    }

    pub(crate) fn match_query_with_minimum(
        &self,
        q: &str,
        min_should_match: usize,
        bitset: *mut c_void,
    ) -> Result<()> {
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
        self.search(&query, bitset)
    }

    // tokenize the query and OR a fuzzy (edit-distance) term query per token.
    pub(crate) fn fuzzy_match_query(
        &self,
        q: &str,
        max_edit_distance: u32,
        bitset: *mut c_void,
    ) -> Result<()> {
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
        self.search(&query, bitset)
    }

    // split the query string into multiple tokens using index's default tokenizer,
    // and then execute the disconjunction of term query.
    pub(crate) fn phrase_match_query(&self, q: &str, slop: u32, bitset: *mut c_void) -> Result<()> {
        let terms_with_offset = self.tokenize_terms(q);
        if terms_with_offset.len() <= 1 {
            // tantivy will panic when terms.len() <= 1, so we forward to text match instead.
            let terms: Vec<Term> = terms_with_offset.into_iter().map(|(_, t)| t).collect();
            let query = BooleanQuery::new_multiterms_query(terms);
            return self.search(&query, bitset);
        }

        let phrase_query = PhraseQuery::new_with_offset_and_slop(terms_with_offset, slop);
        self.search(&phrase_query, bitset)
    }

    // Phrase match with prefix-last expansion: all tokens except the last match
    // exactly; the last token is expanded to indexed terms beginning with it.
    // Preserves analyzed positions/gaps and slop semantics. max_expansions caps
    // the per-token prefix expansion (0 = no cap).
    pub(crate) fn phrase_match_query_ext(
        &self,
        q: &str,
        slop: u32,
        prefix_last: bool,
        max_expansions: u32,
        bitset: *mut c_void,
    ) -> Result<()> {
        if !prefix_last {
            return self.phrase_match_query(q, slop, bitset);
        }

        let terms_with_offset = self.tokenize_terms(q);
        if terms_with_offset.is_empty() {
            return Ok(());
        }

        // All tokens but the last match exactly; the last one is the prefix.
        // Keep the last token's analyzed position so position gaps survive.
        let last_idx = terms_with_offset.len() - 1;
        let (last_pos, last_term) = &terms_with_offset[last_idx];
        let last_pos = *last_pos;
        let prefix_text = last_term.value().as_str().unwrap_or_default().to_string();
        let exact_terms = terms_with_offset[..last_idx].to_vec();

        // Enumerate distinct index terms starting with the prefix text, capped
        // at max_expansions.
        let cap = if max_expansions == 0 {
            usize::MAX
        } else {
            max_expansions as usize
        };
        let expanded_terms: Vec<Term> = self
            .collect_dict_terms(&prefix_text, cap, |_| true)?
            .into_iter()
            .map(|t| Term::from_field_text(self.field, &t))
            .collect();

        if expanded_terms.is_empty() {
            return Ok(());
        }

        // Single token with prefix expansion: OR the expanded term queries
        // directly (a single-term PhraseQuery would panic).
        if exact_terms.is_empty() {
            let queries: Vec<Box<dyn tantivy::query::Query>> = expanded_terms
                .into_iter()
                .map(|t| {
                    Box::new(TermQuery::new(t, IndexRecordOption::Basic))
                        as Box<dyn tantivy::query::Query>
                })
                .collect();
            let query = BooleanQuery::union(queries);
            return self.search(&query, bitset);
        }

        // Build one PhraseQuery per expanded term and OR them together.
        let mut queries: Vec<Box<dyn tantivy::query::Query>> = Vec::new();
        for expanded_term in expanded_terms {
            let mut phrase_terms = exact_terms.clone();
            phrase_terms.push((last_pos, expanded_term));
            let phrase_query = PhraseQuery::new_with_offset_and_slop(phrase_terms, slop);
            queries.push(Box::new(phrase_query));
        }

        let query = BooleanQuery::union(queries);
        self.search(&query, bitset)
    }

    // Fuzzy match with prefix protection and AUTO distance.
    // max_edit_distance: -1 means "AUTO" (0-2->0, 3-5->1, 6+->2 edits by token length).
    // prefix_length protects the first N Unicode code points of each analyzed token.
    // max_expansions caps per-token dictionary expansion (0 = no cap).
    pub(crate) fn fuzzy_match_query_ext(
        &self,
        q: &str,
        max_edit_distance: i64,
        prefix_length: u32,
        max_expansions: u32,
        bitset: *mut c_void,
    ) -> Result<()> {
        let terms_with_offset = self.tokenize_terms(q);
        if terms_with_offset.is_empty() {
            return Ok(());
        }

        let cap = if max_expansions == 0 {
            usize::MAX
        } else {
            max_expansions as usize
        };
        let mut all_queries: Vec<Box<dyn tantivy::query::Query>> = Vec::new();

        for (_, term) in &terms_with_offset {
            let term_text = term.value().as_str().unwrap_or_default().to_string();
            let distance = if max_edit_distance < 0 {
                // AUTO: choose distance by analyzed token length (Unicode code points).
                let len = term_text.chars().count() as u32;
                match len {
                    0..=2 => 0,
                    3..=5 => 1,
                    _ => 2,
                }
            } else {
                max_edit_distance as u32
            };

            if distance == 0 {
                // Exact match: protect everything (no edits).
                all_queries.push(Box::new(TermQuery::new(
                    term.clone(),
                    IndexRecordOption::Basic,
                )));
                continue;
            }

            // The first min(prefix_length, token_length) code points are
            // protected: walk only dictionary terms that start with them, and
            // allow edits on the remaining suffix.
            let protected_prefix: String = term_text.chars().take(prefix_length as usize).collect();
            let suffix: Vec<char> = term_text.chars().skip(prefix_length as usize).collect();
            let prefix_len = protected_prefix.len();

            let matched = self.collect_dict_terms(&protected_prefix, cap, |candidate| {
                let candidate_suffix: Vec<char> = candidate[prefix_len..].chars().collect();
                within_edit_distance(&suffix, &candidate_suffix, distance)
            })?;
            for t in matched {
                all_queries.push(Box::new(TermQuery::new(
                    Term::from_field_text(self.field, &t),
                    IndexRecordOption::Basic,
                )));
            }
        }

        if all_queries.is_empty() {
            return Ok(());
        }

        let query = BooleanQuery::union(all_queries);
        self.search(&query, bitset)
    }

    // Collect distinct dictionary terms of this field that start with `prefix`
    // and satisfy `keep`, across all segments, stopping at `cap` terms.
    fn collect_dict_terms<F: Fn(&str) -> bool>(
        &self,
        prefix: &str,
        cap: usize,
        keep: F,
    ) -> Result<std::collections::BTreeSet<String>> {
        let prefix_bytes = prefix.as_bytes();
        let mut found = std::collections::BTreeSet::new();
        let searcher = self.reader.searcher();
        for segment_reader in searcher.segment_readers() {
            let inverted_index = segment_reader.inverted_index(self.field)?;
            let term_dict = inverted_index.terms();
            // Terms are sorted, so start at the prefix and stop once past it.
            let mut stream = term_dict.range().ge(prefix_bytes).into_stream()?;
            while stream.advance() {
                let key = stream.key();
                if !key.starts_with(prefix_bytes) {
                    break;
                }
                let Ok(text) = std::str::from_utf8(key) else {
                    continue;
                };
                if keep(text) {
                    found.insert(text.to_string());
                    if found.len() >= cap {
                        return Ok(found);
                    }
                }
            }
        }
        Ok(found)
    }

    pub(crate) fn register_tokenizer(&self, tokenizer_name: String, tokenizer: TextAnalyzer) {
        self.index.tokenizers().register(&tokenizer_name, tokenizer)
    }
}

// Whether `a` and `b` are within `max` edits (insert, delete, substitute,
// or swap of adjacent characters), compared by Unicode code point.
fn within_edit_distance(a: &[char], b: &[char], max: u32) -> bool {
    let max = max as usize;
    if a.len().abs_diff(b.len()) > max {
        return false;
    }
    let (n, m) = (a.len(), b.len());
    let mut prev2 = vec![0usize; m + 1];
    let mut prev: Vec<usize> = (0..=m).collect();
    let mut cur = vec![0usize; m + 1];
    for i in 1..=n {
        cur[0] = i;
        let mut row_min = cur[0];
        for j in 1..=m {
            let cost = if a[i - 1] == b[j - 1] { 0 } else { 1 };
            let mut v = (prev[j] + 1).min(cur[j - 1] + 1).min(prev[j - 1] + cost);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                v = v.min(prev2[j - 2] + 1);
            }
            cur[j] = v;
            row_min = row_min.min(v);
        }
        if row_min > max {
            return false;
        }
        std::mem::swap(&mut prev2, &mut prev);
        std::mem::swap(&mut prev, &mut cur);
    }
    prev[m] <= max
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, ffi::c_void};

    use tempfile::TempDir;

    use super::within_edit_distance;
    use crate::{index_writer::IndexWriterWrapper, util::set_bitset, TantivyIndexVersion};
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

    #[test]
    fn test_phrase_match_query_ext_prefix_last() {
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

        // Controlled whitespace tokenizer, lowercasing, no stemming/stop words/synonyms.
        writer.add("Senior Engineer", Some(0)).unwrap();
        writer.add("Senior Reengineering", Some(1)).unwrap();
        writer.add("Engineer Senior", Some(2)).unwrap();
        writer.add("Senior Software Engineer", Some(3)).unwrap();
        writer.add("Software Engineer", Some(4)).unwrap();
        writer.commit().unwrap();

        let reader = writer.create_reader(set_bitset).unwrap();

        // "senior eng", prefix_last=true, slop 0 matches "Senior Engineer" only:
        // not "Senior Reengineering", "Engineer Senior" or "Senior Software Engineer".
        let mut res: HashSet<u32> = HashSet::new();
        reader
            .phrase_match_query_ext("senior eng", 0, true, 0, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(res, vec![0].into_iter().collect::<HashSet<u32>>());

        // "senior eng", prefix_last=true, slop 1 matches "Senior Software Engineer"
        res.clear();
        reader
            .phrase_match_query_ext("senior eng", 1, true, 0, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(res, vec![0, 3].into_iter().collect::<HashSet<u32>>());

        // "sen eng", prefix_last=true does NOT match "Senior Engineer" (earlier token exact)
        res.clear();
        reader
            .phrase_match_query_ext("sen eng", 0, true, 0, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert!(res.is_empty());

        // "eng", prefix_last=true matches every "eng..." token, including
        // "Software Engineer", but not "Reengineering".
        res.clear();
        reader
            .phrase_match_query_ext("eng", 0, true, 0, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(res, vec![0, 2, 3, 4].into_iter().collect::<HashSet<u32>>());

        // Legacy phrase match (prefix_last=false) unchanged: exact phrase only
        res.clear();
        reader
            .phrase_match_query_ext("senior eng", 0, false, 0, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert!(res.is_empty());
    }

    #[test]
    fn test_fuzzy_match_query_ext_auto_prefix() {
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

        writer.add("Enginer", Some(0)).unwrap();
        writer.add("Angineer", Some(1)).unwrap();
        writer.add("Engineer", Some(2)).unwrap();
        writer.add("engineer", Some(3)).unwrap();
        writer.add("EnginerX", Some(4)).unwrap();
        writer.add("Engxxxxx", Some(5)).unwrap();
        writer.add("naïve", Some(6)).unwrap();
        writer.commit().unwrap();

        let reader = writer.create_reader(set_bitset).unwrap();

        // "engineer", AUTO(-1), prefix_length=1 matches "Enginer" (1 edit, protected 'E')
        let mut res: HashSet<u32> = HashSet::new();
        reader
            .fuzzy_match_query_ext("engineer", -1, 1, 0, &mut res as *mut _ as *mut c_void)
            .unwrap();
        // "EnginerX" is 2 edits away and AUTO allows 2 for an 8-char token.
        assert_eq!(res, vec![0, 2, 3, 4].into_iter().collect::<HashSet<u32>>());

        // "Angineer" does NOT match (protected prefix 'A' != 'E')
        res.clear();
        reader
            .fuzzy_match_query_ext("engineer", -1, 1, 0, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert!(!res.contains(&1));

        // "Engxxxxx" does NOT match (more than 2 edits needed)
        assert!(!res.contains(&5));

        // AUTO distance boundaries by token length:
        // length 0-2 -> 0 edits, length 3-5 -> 1 edit, length 6+ -> 2 edits
        // "ab" (len 2) with AUTO -> 0 edits, exact match only
        let mut res2: HashSet<u32> = HashSet::new();
        reader
            .fuzzy_match_query_ext("ab", -1, 0, 0, &mut res2 as *mut _ as *mut c_void)
            .unwrap();
        assert!(res2.is_empty()); // no "ab" in index

        // "enginer" (len 7) with AUTO -> 2 edits, prefix_length=0
        let mut res3: HashSet<u32> = HashSet::new();
        reader
            .fuzzy_match_query_ext("enginer", -1, 0, 0, &mut res3 as *mut _ as *mut c_void)
            .unwrap();
        assert!(res3.contains(&0)); // "Enginer" matches with 2 edits
    }

    #[test]
    fn test_fuzzy_match_query_ext_unicode() {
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
        writer.add("naïve", Some(0)).unwrap();
        writer.commit().unwrap();
        let reader = writer.create_reader(set_bitset).unwrap();

        // "naive" (5 code points) with AUTO -> 1 edit; 'i' -> 'ï' is one substitution.
        let mut res: HashSet<u32> = HashSet::new();
        reader
            .fuzzy_match_query_ext("naive", -1, 2, 0, &mut res as *mut _ as *mut c_void)
            .unwrap();
        assert_eq!(res, vec![0].into_iter().collect::<HashSet<u32>>());
    }

    #[test]
    fn test_within_edit_distance() {
        let c = |s: &str| s.chars().collect::<Vec<char>>();
        assert!(within_edit_distance(&c("cat"), &c("cat"), 0));
        assert!(within_edit_distance(&c("cat"), &c("at"), 1)); // deletion
        assert!(within_edit_distance(&c("cat"), &c("cats"), 1)); // insertion
        assert!(within_edit_distance(&c("cat"), &c("cut"), 1)); // substitution
        assert!(within_edit_distance(&c("ab"), &c("ba"), 1)); // transposition
        assert!(!within_edit_distance(&c("cat"), &c("dog"), 2));
        assert!(within_edit_distance(&c("ngineer"), &c("nginer"), 1));
        assert!(within_edit_distance(&c("naive"), &c("naïve"), 1)); // code points
    }
}
