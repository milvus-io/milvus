// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
use std::fs;
use std::io::{BufWriter, Write};
use tantivy::collector::{Collector, DocSetCollector};
use tantivy::query::{BooleanQuery, PhraseQuery, Query};
use tantivy::schema::{IndexRecordOption, Schema, TextFieldIndexing, TextOptions, FAST};
use tantivy::tokenizer::{PreTokenizedString, Token};
use tantivy::{Index, TantivyDocument, Term};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    assert_eq!(args.len(), 3, "expected fixture/result paths");
    let text = fs::read_to_string(&args[1])?;
    let mut words = text.split_whitespace();
    let mut next = || words.next().expect("truncated input").parse::<u64>().unwrap();
    let rows = next() as usize;
    let terms = next() as usize;
    let queries = next() as usize;
    assert!(rows > 0 && rows <= 20000 && terms > 0 && terms <= 64 && queries <= 10000);
    let mut schema = Schema::builder();
    let indexing = TextFieldIndexing::default().set_tokenizer("raw")
        .set_fieldnorms(false).set_index_option(IndexRecordOption::WithFreqsAndPositions);
    let field = schema.add_text_field("value", TextOptions::default().set_indexing_options(indexing));
    let row_field = schema.add_u64_field("row", FAST);
    let index = Index::create_in_ram(schema.build());
    let mut writer = index.writer_with_num_threads(1, 50_000_000)?;
    let mut max_raw = 0u64;
    for row in 0..rows {
        let mut tokens = Vec::new();
        for term in 0..terms {
            let count = next() as usize; assert!(count <= 65536);
            let mut previous = 0;
            for _ in 0..count {
                let position = next(); assert!(position >= previous && position <= u32::MAX as u64 - 2);
                previous = position; max_raw = max_raw.max(position);
                tokens.push(Token { offset_from: 0, offset_to: 5, position: position as usize,
                    text: format!("t{term}"), position_length: 1 });
            }
        }
        tokens.sort_by_key(|token| token.position);
        let mut doc = TantivyDocument::new(); doc.add_u64(row_field,row as u64);
        doc.add_pre_tokenized_text(field,PreTokenizedString { text: "token".to_string(), tokens });
        writer.add_document(doc)?;
    }
    writer.commit()?;
    let reader = index.reader()?; let searcher = reader.searcher();
    assert_eq!(searcher.num_docs() as usize,rows);
    assert!(!DocSetCollector.requires_scoring());
    let mut output = BufWriter::new(fs::File::create(&args[2])?); writeln!(output,"{queries} {rows}")?;
    for _ in 0..queries {
        let slop = next(); assert!(slop <= u32::MAX as u64);
        let count = next() as usize; assert!(count <= 64);
        let mut clauses = Vec::with_capacity(count);
        for _ in 0..count {
            let term = next() as usize; let offset = next();
            assert!(term < terms && offset <= u32::MAX as u64 && max_raw+offset <= u32::MAX as u64-2);
            clauses.push((offset as usize,Term::from_field_text(field,&format!("t{term}"))));
        }
        let query: Box<dyn Query> = if clauses.len() <= 1 {
            Box::new(BooleanQuery::new_multiterms_query(clauses.into_iter().map(|(_,term)| term).collect()))
        } else { Box::new(PhraseQuery::new_with_offset_and_slop(clauses,slop as u32)) };
        let hits = searcher.search(query.as_ref(),&DocSetCollector)?;
        let mut result = vec![false;rows];
        for address in hits {
            let segment = searcher.segment_reader(address.segment_ord);
            let row = segment.fast_fields().u64("row")?.first(address.doc_id).expect("missing row") as usize;
            assert!(row < rows && !result[row]); result[row] = true;
        }
        for hit in result { write!(output,"{}",if hit { '1' } else { '0' })?; }
        writeln!(output)?;
    }
    assert!(words.next().is_none(),"trailing input"); output.flush()?; Ok(())
}
