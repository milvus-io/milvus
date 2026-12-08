// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
use std::fs;
use std::io::{BufWriter, Write};
use std::ops::Bound;
use tantivy::collector::DocSetCollector;
use tantivy::query::{BooleanQuery, FuzzyTermQuery, Occur, Query, RangeQuery, RegexQuery, TermQuery, TermSetQuery};
use tantivy::schema::{
    Field, IndexRecordOption, Schema, TextFieldIndexing, TextOptions, FAST, INDEXED,
};
use tantivy::{Index, TantivyDocument, Term};

fn float_value(kind: u64, bits: u64) -> f64 {
    if kind == 7 {
        f32::from_bits(bits as u32) as f64
    } else {
        f64::from_bits(bits)
    }
}
enum Value {
    Numeric(u64),
    Bytes(Vec<u8>),
}
impl Value {
    fn bits(&self) -> u64 {
        match self {
            Self::Numeric(bits) => *bits,
            _ => panic!("expected numeric key"),
        }
    }
    fn text(&self) -> &str {
        std::str::from_utf8(self.bytes()).expect("invalid UTF-8 fixture")
    }
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Bytes(bytes) => bytes,
            _ => panic!("expected byte key"),
        }
    }
}
struct Fixture<'a> {
    words: std::str::SplitWhitespace<'a>,
}
impl Fixture<'_> {
    fn next(&mut self) -> u64 {
        self.words
            .next()
            .expect("truncated fixture")
            .parse()
            .unwrap()
    }
    fn value(&mut self, kind: u64) -> Value {
        if kind != 8 && kind != 9 {
            return Value::Numeric(self.next());
        }
        let hex = self.words.next().expect("truncated byte key");
        if hex == "-" {
            return Value::Bytes(Vec::new());
        }
        assert!(hex.len() % 2 == 0 && hex.len() <= 2 * 1024 * 1024);
        let digit = |b: u8| match b {
            b'0'..=b'9' => b - b'0',
            b'a'..=b'f' => b - b'a' + 10,
            _ => panic!("invalid byte key hex"),
        };
        Value::Bytes(
            hex.as_bytes()
                .chunks_exact(2)
                .map(|pair| (digit(pair[0]) << 4) | digit(pair[1]))
                .collect(),
        )
    }
}
fn term(field: Field, kind: u64, value: &Value) -> Term {
    match kind {
        8 => Term::from_field_bytes(field, value.bytes()),
        9 => Term::from_field_text(field, value.text()),
        2 => Term::from_field_bool(field, value.bits() != 0),
        6 | 7 => Term::from_field_f64(field, float_value(kind, value.bits())),
        _ => Term::from_field_i64(field, value.bits() as i64),
    }
}
fn bound(field: Field, kind: u64, mode: u64, value: &Value) -> Bound<Term> {
    match mode {
        0 => Bound::Unbounded,
        1 => Bound::Included(term(field, kind, value)),
        2 => Bound::Excluded(term(field, kind, value)),
        _ => panic!("invalid bound mode"),
    }
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    assert!(args.len() == 3 || (args.len() == 4 && args[3] == "--dump-terms"),
            "expected fixture/result paths and optional --dump-terms");
    let text = fs::read_to_string(&args[1])?;
    let mut fixture = Fixture {
        words: text.split_whitespace(),
    };
    let kind = fixture.next();
    let rows = fixture.next() as usize;
    let queries = fixture.next() as usize;
    assert!((1..=9).contains(&kind) && rows > 0 && rows <= 8192 && queries <= 10000);
    let mut schema = Schema::builder();
    let field = match kind {
        8 => schema.add_bytes_field("value", INDEXED),
        9 => {
            // Match the binding's Keyword schema, not its analyzed Text schema.
            assert_eq!(tantivy::tokenizer::MAX_TOKEN_LEN, 65530);
            let indexing = TextFieldIndexing::default()
                .set_tokenizer("raw")
                .set_fieldnorms(false)
                .set_index_option(IndexRecordOption::Basic);
            schema.add_text_field(
                "value",
                TextOptions::default().set_indexing_options(indexing),
            )
        }
        2 => schema.add_bool_field("value", INDEXED),
        6 | 7 => schema.add_f64_field("value", INDEXED),
        _ => schema.add_i64_field("value", INDEXED),
    };
    let row_field = schema.add_u64_field("row", FAST);
    let index = Index::create_in_ram(schema.build());
    let mut writer = index.writer_with_num_threads(1, 50_000_000)?;
    for row in 0..rows {
        let count = fixture.next();
        assert!(count <= 512);
        let mut doc = TantivyDocument::new();
        doc.add_u64(row_field, row as u64);
        for _ in 0..count {
            let value = fixture.value(kind);
            match kind {
                8 => doc.add_bytes(field, value.bytes()),
                9 => doc.add_text(field, value.text()),
                2 => doc.add_bool(field, value.bits() != 0),
                6 | 7 => doc.add_f64(field, float_value(kind, value.bits())),
                _ => doc.add_i64(field, value.bits() as i64),
            }
        }
        writer.add_document(doc)?;
    }
    writer.commit()?;
    let reader = index.reader()?;
    let searcher = reader.searcher();
    assert_eq!(searcher.segment_readers().len(), 1);
    assert_eq!(searcher.num_docs() as usize, rows);
    let row_ids = searcher.segment_readers()[0].fast_fields().u64("row")?;
    let mut seen = std::collections::HashSet::new();
    for doc in 0..rows as u32 {
        let row = row_ids.first(doc).expect("missing row coordinate");
        assert!((row as usize) < rows && seen.insert(row));
    }
    let mut output = BufWriter::new(fs::File::create(&args[2])?);
    if args.len() == 4 {
        assert_eq!(kind, 9, "term dump requires Utf8 Keyword");
        assert_eq!(queries, 0, "term dump does not execute queries");
        assert!(fixture.words.next().is_none(), "trailing dump input");
        writeln!(output, "{}", rows)?;
        let inverted = searcher.segment_readers()[0].inverted_index(field)?;
        let mut stream = inverted.terms().stream()?;
        while stream.advance() {
            let mut bitmap = vec![0u64; rows.div_ceil(64)];
            let mut postings = inverted.read_block_postings_from_terminfo(
                stream.value(), IndexRecordOption::Basic)?;
            loop {
                let docs = postings.docs();
                if docs.is_empty() { break; }
                for &doc in docs {
                    let row = row_ids.first(doc).expect("missing posting row") as usize;
                    assert!(row < rows);
                    bitmap[row / 64] |= 1u64 << (row % 64);
                }
                postings.advance();
            }
            if stream.key().is_empty() { write!(output, "-")?; }
            else { for byte in stream.key() { write!(output, "{:02x}", byte)?; } }
            for word in bitmap { write!(output, " {:016x}", word)?; }
            writeln!(output)?;
        }
        output.flush()?;
        return Ok(());
    }

    for _ in 0..queries {
        let op = fixture.next();
        let mut hits = std::collections::HashSet::new();
        match op {
            0 => {
                let count = fixture.next() as usize;
                assert!(count <= 20000);
                let terms: Vec<_> = (0..count)
                    .map(|_| term(field, kind, &fixture.value(kind)))
                    .collect();
                // Match the binding's individual-term and large TermSet paths.
                if count < 10000 {
                    for term in terms {
                        hits.extend(searcher.search(
                            &TermQuery::new(term, IndexRecordOption::Basic),
                            &DocSetCollector,
                        )?);
                    }
                } else {
                    hits = searcher.search(&TermSetQuery::new(terms), &DocSetCollector)?;
                }
            }
            1 => {
                let lm = fixture.next();
                let lo = fixture.value(kind);
                let um = fixture.next();
                let hi = fixture.value(kind);
                // The binding rejects reversed/open-equal numeric float ranges.
                let empty = (kind == 6 || kind == 7) && lm != 0 && um != 0 && {
                    let (l, u) = (float_value(kind, lo.bits()), float_value(kind, hi.bits()));
                    l > u || (l == u && (lm != 1 || um != 1))
                };
                if !empty {
                    let lower = if lm == 0 && um == 0 {
                        // RangeQuery needs a field-bearing term. This is the domain minimum.
                        Bound::Included(match kind {
                            8 => Term::from_field_bytes(field, &[]),
                            9 => Term::from_field_text(field, ""),
                            2 => Term::from_field_bool(field, false),
                            6 | 7 => Term::from_field_f64(field, f64::from_bits(u64::MAX)),
                            _ => Term::from_field_i64(field, i64::MIN),
                        })
                    } else {
                        bound(field, kind, lm, &lo)
                    };
                    hits = searcher.search(
                        &RangeQuery::new(lower, bound(field, kind, um, &hi)),
                        &DocSetCollector,
                    )?;
                }
            }
            2 | 3 | 4 => {
                assert_eq!(kind, 9, "reference literal pattern requires Utf8 Keyword");
                let value = fixture.value(kind);
                let pattern = if op == 2 {
                    format!("{}(.|\\n)*", regex::escape(value.text()))
                } else {
                    // Milvus PostfixMatch: LIKE '%' + escaped literal, then the
                    // RegexQuery.cpp translator's exact metacharacter escaping.
                    let mut pattern = String::from(r"[\s\S]*");
                    for ch in value.text().chars() {
                        if r"\.+*?()|[]{}^$".contains(ch) {
                            pattern.push('\\');
                        }
                        pattern.push(ch);
                    }
                    if op == 4 {
                        pattern.push_str(r"[\s\S]*");
                    }
                    pattern
                };
                hits = searcher.search(
                    &RegexQuery::from_pattern(&pattern, field)?,
                    &DocSetCollector,
                )?;
            }
            5 => {
                assert_eq!(kind, 9, "reference LIKE requires Utf8 Keyword");
                let value = fixture.value(kind);
                let mut pattern = String::new();
                let mut escaped = false;
                for ch in value.text().chars() {
                    if !escaped && ch == '\\' {
                        escaped = true;
                        continue;
                    }
                    if !escaped && ch == '%' {
                        pattern.push_str(r"[\s\S]*");
                    } else if !escaped && ch == '_' {
                        pattern.push_str(r"[\s\S]");
                    } else {
                        if r"\.+*?()|[]{}^$".contains(ch) { pattern.push('\\'); }
                        pattern.push(ch);
                    }
                    escaped = false;
                }
                if escaped { return Err("LIKE pattern ends with an escape".into()); }
                hits = searcher.search(
                    &RegexQuery::from_pattern(&pattern, field)?, &DocSetCollector,
                )?;
            }
            8 => {
                assert_eq!(kind, 9, "Match requires Utf8 terms");
                let minimum = fixture.next();
                let count = fixture.next() as usize;
                assert!(minimum <= u32::MAX as u64 && count <= 100000);
                let clauses: Vec<_> = (0..count).map(|_| {
                    let term = term(field, kind, &fixture.value(kind));
                    (Occur::Should, Box::new(TermQuery::new(term, IndexRecordOption::Basic)) as Box<dyn Query>)
                }).collect();
                let query = BooleanQuery::with_minimum_required_clauses(clauses, minimum.max(1) as usize);
                hits = searcher.search(&query, &DocSetCollector)?;
            }
            7 => {
                assert_eq!(kind, 9, "fuzzy requires Utf8 terms");
                let distance = fixture.next();
                let count = fixture.next() as usize;
                assert!(distance <= 2 && count <= 20000);
                let terms: Vec<_> = (0..count)
                    .map(|_| term(field, kind, &fixture.value(kind))).collect();
                let query = if distance == 0 {
                    BooleanQuery::new_multiterms_query(terms)
                } else {
                    BooleanQuery::union(terms.into_iter().map(|term| {
                        Box::new(FuzzyTermQuery::new(term, distance as u8, true)) as Box<dyn Query>
                    }).collect())
                };
                hits = searcher.search(&query, &DocSetCollector)?;
            }
            _ => panic!("invalid query operation"),
        }
        let mut bitmap = vec![0u64; rows.div_ceil(64)];
        for address in hits {
            assert_eq!(address.segment_ord, 0);
            let row = row_ids
                .first(address.doc_id)
                .expect("missing result coordinate") as usize;
            bitmap[row / 64] |= 1 << (row % 64);
        }
        for word in bitmap {
            write!(output, "{word:016x} ")?;
        }
        writeln!(output)?;
    }
    assert!(fixture.words.next().is_none(), "trailing fixture data");
    output.flush()?;
    Ok(())
}
