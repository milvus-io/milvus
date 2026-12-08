// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
use levenshtein_automata::{Distance, LevenshteinAutomatonBuilder};
use std::io::{BufWriter, Write};

fn term(words: &mut std::str::SplitWhitespace<'_>) -> String {
    let hex = words.next().expect("missing term");
    if hex == "-" { return String::new(); }
    assert!(hex.len() % 2 == 0 && hex.len() <= 2 * 1024 * 1024);
    let bytes: Vec<_> = (0..hex.len()).step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i+2], 16).expect("invalid hex")).collect();
    String::from_utf8(bytes).expect("invalid UTF-8 term")
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    assert_eq!(args.len(), 3);
    let input = std::fs::read_to_string(&args[1])?;
    let mut words = input.split_whitespace();
    let count: usize = words.next().unwrap().parse()?;
    let queries: usize = words.next().unwrap().parse()?;
    assert!(count > 0 && count <= 8192 && queries <= 10000);
    let keys: Vec<_> = (0..count).map(|_| term(&mut words)).collect();
    // The exact crate and transposition setting used by pinned Tantivy FuzzyTermQuery.
    let builders: Vec<_> = (0..=2).map(|d| LevenshteinAutomatonBuilder::new(d, true)).collect();
    let mut output = BufWriter::new(std::fs::File::create(&args[2])?);
    for _ in 0..queries {
        let edits: usize = words.next().unwrap().parse()?;
        assert!(edits <= 2);
        let query = term(&mut words);
        let dfa = builders[edits].build_dfa(&query);
        let mut bitmap = vec![0u64; count.div_ceil(64)];
        for (i, key) in keys.iter().enumerate() {
            if matches!(dfa.eval(key), Distance::Exact(d) if d as usize <= edits) {
                bitmap[i / 64] |= 1u64 << (i % 64);
            }
        }
        for word in bitmap { write!(output, "{:016x} ", word)?; }
        writeln!(output)?;
    }
    assert!(words.next().is_none());
    output.flush()?;
    Ok(())
}
