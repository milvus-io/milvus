// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
use std::fs;
use std::io::{BufWriter, Write};
use tantivy::schema::{IndexRecordOption, Schema, TextFieldIndexing, TextOptions, FAST};
use tantivy::tokenizer::{PreTokenizedString, Token};
use tantivy::postings::Postings;
use tantivy::{DocSet, Index, TantivyDocument, Term, TERMINATED};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    assert_eq!(args.len(), 3, "expected fixture and result paths");
    let text = fs::read_to_string(&args[1])?;
    let mut words = text.split_whitespace();
    let mut next = || words.next().expect("truncated input").parse::<u64>().unwrap();
    let rows = next() as usize;
    assert!(rows > 0 && rows <= 20000);
    let mut schema = Schema::builder();
    let indexing = TextFieldIndexing::default().set_tokenizer("raw")
        .set_fieldnorms(false).set_index_option(IndexRecordOption::WithFreqsAndPositions);
    let field = schema.add_text_field("value", TextOptions::default().set_indexing_options(indexing));
    let row_field = schema.add_u64_field("row", FAST);
    let index = Index::create_in_ram(schema.build());
    let mut writer = index.writer_with_num_threads(1, 50_000_000)?;
    for row in 0..rows {
        let count = next() as usize;
        assert!(count <= 65536);
        let mut tokens = Vec::with_capacity(count);
        let mut previous = 0;
        for _ in 0..count {
            let position = next();
            // Avoid the recorder's zero sentinel and end_position + gap overflow.
            assert!(position >= previous && position <= u32::MAX as u64 - 2);
            previous = position;
            tokens.push(Token { offset_from: 0, offset_to: 5, position: position as usize,
                                text: "token".to_string(), position_length: 1 });
        }
        let mut doc = TantivyDocument::new();
        doc.add_u64(row_field, row as u64);
        doc.add_pre_tokenized_text(field, PreTokenizedString { text: "token".to_string(), tokens });
        writer.add_document(doc)?;
    }
    assert!(words.next().is_none(), "trailing input");
    writer.commit()?;
    let reader = index.reader()?;
    let searcher = reader.searcher();
    assert_eq!(searcher.segment_readers().len(), 1);
    assert_eq!(searcher.num_docs() as usize, rows);
    let segment = &searcher.segment_readers()[0];
    let row_ids = segment.fast_fields().u64("row")?;
    let mut seen = vec![false; rows];
    for doc in 0..rows as u32 {
        let row = row_ids.first(doc).expect("missing row") as usize;
        assert!(row < rows && !seen[row]);
        seen[row] = true;
    }
    let mut positions = vec![Vec::<u32>::new(); rows];
    let inverted = segment.inverted_index(field)?;
    if let Some(mut postings) = inverted.read_postings(&Term::from_field_text(field, "token"),
                                                       IndexRecordOption::WithFreqsAndPositions)? {
        while postings.doc() != TERMINATED {
            let row = row_ids.first(postings.doc()).expect("missing posting row") as usize;
            assert!(row < rows && positions[row].is_empty());
            postings.positions(&mut positions[row]);
            assert_eq!(positions[row].len(), postings.term_freq() as usize);
            assert!(!positions[row].is_empty());
            postings.advance();
        }
    }
    let mut output = BufWriter::new(fs::File::create(&args[2])?);
    writeln!(output, "{rows}")?;
    for row in positions {
        write!(output, "{}", row.len())?;
        for position in row { write!(output, " {position}")?; }
        writeln!(output)?;
    }
    output.flush()?;
    Ok(())
}
