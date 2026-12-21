//! Evaluates a text match query on chosen documents only.
//!
//! `IndexReaderWrapper::match_query` decodes every posting list of the query
//! terms into a segment-wide bitset. When an earlier predicate has already
//! narrowed a batch to a few candidate rows, nearly all of that work is thrown
//! away. A cursor opens the postings once and seeks each of them to the
//! candidates, so it reads only the blocks that hold them.

use std::collections::HashMap;

use tantivy::{
    postings::SegmentPostings, schema::IndexRecordOption, DocId, DocSet, Searcher, Term, TERMINATED,
};

use crate::error::{Result, TantivyBindingError};

pub(crate) struct TextMatchCursor {
    // Pins the index snapshot that `postings` were opened from.
    searcher: Searcher,
    // Distinct query terms, each with the number of query tokens it stands
    // for. BooleanQuery counts a repeated token once per clause, so
    // minimum_should_match counts it the same way here.
    terms: Vec<(Term, u32)>,
    min_should_match: u32,
    // postings[segment][term]; None when the segment does not hold the term.
    postings: Vec<Vec<Option<SegmentPostings>>>,
    // Highest document looked up so far. Postings only move forward, so a
    // lookup below it reopens them.
    last_doc: Option<DocId>,
    counts: Vec<u32>,
}

impl TextMatchCursor {
    /// `terms` are the analyzed query tokens in query order, duplicates kept.
    pub(crate) fn new(searcher: Searcher, terms: Vec<Term>, min_should_match: u32) -> Result<Self> {
        let mut merged: Vec<(Term, u32)> = Vec::with_capacity(terms.len());
        let mut index: HashMap<Term, usize> = HashMap::with_capacity(terms.len());
        for term in terms {
            match index.get(&term) {
                Some(&i) => merged[i].1 += 1,
                None => {
                    index.insert(term.clone(), merged.len());
                    merged.push((term, 1));
                }
            }
        }
        let mut cursor = TextMatchCursor {
            searcher,
            terms: merged,
            min_should_match: min_should_match.max(1),
            postings: Vec::new(),
            last_doc: None,
            counts: Vec::new(),
        };
        cursor.open()?;
        Ok(cursor)
    }

    fn open(&mut self) -> Result<()> {
        self.postings.clear();
        self.last_doc = None;
        let Some((first, _)) = self.terms.first() else {
            return Ok(());
        };
        let field = first.field();
        for segment in self.searcher.segment_readers() {
            let inverted = segment.inverted_index(field)?;
            let mut per_term = Vec::with_capacity(self.terms.len());
            for (term, _) in &self.terms {
                per_term.push(inverted.read_postings(term, IndexRecordOption::Basic)?);
            }
            self.postings.push(per_term);
        }
        Ok(())
    }

    /// Sets `hits[i]` to 1 when `docs[i]` matches the query and to 0 otherwise.
    /// `docs` must be in ascending order. Lookups are cheapest when each call
    /// starts at or after the last document of the previous call.
    pub(crate) fn match_docs(&mut self, docs: &[DocId], hits: &mut [u8]) -> Result<()> {
        // Both are promises of the calling code, not of a request, so breaking
        // them is an internal error.
        if docs.len() != hits.len() {
            return Err(TantivyBindingError::InternalError(format!(
                "text match cursor got {} documents but {} hit slots",
                docs.len(),
                hits.len()
            )));
        }
        if docs.is_empty() {
            return Ok(());
        }
        if docs.windows(2).any(|w| w[0] > w[1]) {
            return Err(TantivyBindingError::InternalError(
                "text match cursor documents must be in ascending order".to_string(),
            ));
        }
        if matches!(self.last_doc, Some(last) if docs[0] < last) {
            self.open()?;
        }

        let TextMatchCursor {
            terms,
            min_should_match,
            postings,
            counts,
            ..
        } = self;
        counts.clear();
        counts.resize(docs.len(), 0);
        for per_term in postings.iter_mut() {
            for (slot, (_, weight)) in per_term.iter_mut().zip(terms.iter()) {
                let Some(posting) = slot else {
                    continue;
                };
                // Walk the candidates and the posting list together, each one
                // jumping to the other's position, so a list with few
                // documents costs little however many candidates there are.
                let mut i = 0;
                while i < docs.len() {
                    let mut current = posting.doc();
                    if current < docs[i] {
                        current = posting.seek(docs[i]);
                    }
                    if current == TERMINATED {
                        break;
                    }
                    if current == docs[i] {
                        counts[i] += *weight;
                        i += 1;
                    } else {
                        i += docs[i..].partition_point(|&doc| doc < current);
                    }
                }
            }
        }
        for (hit, &count) in hits.iter_mut().zip(counts.iter()) {
            *hit = (count >= *min_should_match) as u8;
        }
        self.last_doc = docs.last().copied();
        Ok(())
    }
}
