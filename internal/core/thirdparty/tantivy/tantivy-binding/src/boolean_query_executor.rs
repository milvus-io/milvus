//! Execution of a parsed boolean text query.

use std::collections::HashMap;
use std::ffi::c_void;
use std::rc::Rc;
use std::sync::Arc;

use tantivy::postings::TermInfo;
use tantivy::query::{AllQuery, BooleanQuery, EmptyQuery, Occur, Query, TermQuery};
use tantivy::schema::IndexRecordOption;
use tantivy::{DocSet, InvertedIndexReader, Term, TERMINATED};

use crate::boolean_query_parser::{parse, BoolExpr};
use crate::error::{Result, TantivyBindingError};
use crate::index_reader::IndexReaderWrapper;

impl IndexReaderWrapper {
    /// Compile the whole tree into one tantivy `BooleanQuery` and let tantivy
    /// run it document at a time. Kept as the benchmark's reference point.
    ///
    /// `NOT` relies on `AllQuery`, which enumerates `0..max_doc` of every
    /// tantivy segment. With user-specified doc ids that is only right for a
    /// single-segment index.
    pub(crate) fn boolean_match_query_naive(&self, q: &str, bitset: *mut c_void) -> Result<()> {
        let query = self.to_tantivy_query(&parse(q)?);
        self.search(query.as_ref(), bitset)
    }

    fn to_tantivy_query(&self, expr: &BoolExpr) -> Box<dyn Query> {
        match expr {
            BoolExpr::Term(text) => {
                let mut terms = self.tokenize_terms(text);
                match terms.len() {
                    0 => Box::new(EmptyQuery),
                    1 => Box::new(TermQuery::new(terms.remove(0).1, IndexRecordOption::Basic)),
                    _ => Box::new(BooleanQuery::new_multiterms_query(
                        terms.into_iter().map(|(_, term)| term).collect(),
                    )),
                }
            }
            BoolExpr::Or(children) => Box::new(BooleanQuery::new(
                children
                    .iter()
                    .map(|child| (Occur::Should, self.to_tantivy_query(child)))
                    .collect(),
            )),
            BoolExpr::And(children) => self.must_query(children),
            BoolExpr::Not(_) => self.must_query(std::slice::from_ref(expr)),
        }
    }

    fn must_query(&self, children: &[BoolExpr]) -> Box<dyn Query> {
        let mut clauses: Vec<(Occur, Box<dyn Query>)> = children
            .iter()
            .map(|child| match child {
                BoolExpr::Not(inner) => (Occur::MustNot, self.to_tantivy_query(inner)),
                _ => (Occur::Must, self.to_tantivy_query(child)),
            })
            .collect();
        if clauses.iter().all(|(occur, _)| *occur == Occur::MustNot) {
            clauses.push((Occur::Must, Box::new(AllQuery)));
        }
        Box::new(BooleanQuery::new(clauses))
    }
}

/// Rows matched by a subtree: a bitmap over `0..num_bits`, or the sorted rows
/// themselves while there are few of them.
enum Rows {
    Bits(Vec<u64>),
    Docs(Vec<u32>),
}

enum Plan {
    Term(usize),
    And(Vec<Plan>),
    Or(Vec<Plan>),
    Not(Box<Plan>),
}

struct TermState {
    /// Dictionary entry per tantivy segment.
    infos: Vec<Option<TermInfo>>,
    doc_freq: usize,
    uses: usize,
    decoded: Option<Rc<Rows>>,
}

/// A posting block holds this many docs. Seeking pays off once there are fewer
/// candidates than blocks, because some blocks are then never decoded.
const DOCS_PER_BLOCK: usize = 128;

struct Executor<'a> {
    reader: &'a IndexReaderWrapper,
    segments: Vec<Arc<InvertedIndexReader>>,
    num_bits: usize,
    /// Fewer matches than this are kept as `Rows::Docs`.
    sparse_limit: f64,
    reuse_terms: bool,
    terms: Vec<TermState>,
    term_ids: HashMap<Term, usize>,
}

#[inline]
fn set_bits(bits: &mut [u64], docs: &[u32]) {
    for &doc in docs {
        bits[doc as usize / 64] |= 1 << (doc % 64);
    }
}

#[inline]
fn contains(bits: &[u64], doc: u32) -> bool {
    bits[doc as usize / 64] >> (doc % 64) & 1 != 0
}

fn take(rows: Rc<Rows>) -> Rows {
    Rc::try_unwrap(rows).unwrap_or_else(|shared| match &*shared {
        Rows::Bits(bits) => Rows::Bits(bits.clone()),
        Rows::Docs(docs) => Rows::Docs(docs.clone()),
    })
}

/// Keep the candidates whose presence in the sorted `docs` equals `present`.
fn retain_sorted(candidates: &mut Vec<u32>, docs: &[u32], present: bool) {
    let mut next = 0;
    candidates.retain(|&doc| {
        while next < docs.len() && docs[next] < doc {
            next += 1;
        }
        (next < docs.len() && docs[next] == doc) == present
    });
}

impl<'a> Executor<'a> {
    fn new(
        reader: &'a IndexReaderWrapper,
        num_bits: usize,
        sparse_ratio: f64,
        reuse_terms: bool,
    ) -> Result<Self> {
        // Everything below treats tantivy doc ids as row offsets.
        if !reader.user_specified_doc_id {
            return Err(TantivyBindingError::InvalidArgument(
                "boolean text match requires a version 7 text index".to_string(),
            ));
        }
        let segments = reader
            .reader
            .searcher()
            .segment_readers()
            .iter()
            .map(|segment| segment.inverted_index(reader.field))
            .collect::<tantivy::Result<Vec<_>>>()?;
        Ok(Executor {
            reader,
            segments,
            num_bits,
            sparse_limit: sparse_ratio * num_bits as f64,
            reuse_terms,
            terms: Vec::new(),
            term_ids: HashMap::new(),
        })
    }

    fn plan(&mut self, expr: &BoolExpr) -> Result<Plan> {
        Ok(match expr {
            BoolExpr::Term(text) => {
                let mut tokens = self
                    .reader
                    .tokenize_terms(text)
                    .into_iter()
                    .map(|(_, term)| self.plan_term(term))
                    .collect::<Result<Vec<_>>>()?;
                // Like text_match: any token matches, no token matches nothing.
                if tokens.len() == 1 {
                    tokens.remove(0)
                } else {
                    Plan::Or(tokens)
                }
            }
            BoolExpr::And(children) => Plan::And(self.plan_all(children)?),
            BoolExpr::Or(children) => Plan::Or(self.plan_all(children)?),
            BoolExpr::Not(child) => Plan::Not(Box::new(self.plan(child)?)),
        })
    }

    fn plan_all(&mut self, children: &[BoolExpr]) -> Result<Vec<Plan>> {
        children.iter().map(|child| self.plan(child)).collect()
    }

    fn plan_term(&mut self, term: Term) -> Result<Plan> {
        if self.reuse_terms {
            if let Some(&id) = self.term_ids.get(&term) {
                self.terms[id].uses += 1;
                return Ok(Plan::Term(id));
            }
        }
        let infos = self
            .segments
            .iter()
            .map(|segment| segment.get_term_info(&term))
            .collect::<std::io::Result<Vec<_>>>()?;
        let id = self.terms.len();
        self.terms.push(TermState {
            doc_freq: infos.iter().flatten().map(|i| i.doc_freq as usize).sum(),
            infos,
            uses: 1,
            decoded: None,
        });
        self.term_ids.insert(term, id);
        Ok(Plan::Term(id))
    }

    /// Upper bound on the matching rows.
    fn estimate(&self, plan: &Plan) -> usize {
        match plan {
            Plan::Term(id) => self.terms[*id].doc_freq,
            Plan::Or(children) => children
                .iter()
                .map(|child| self.estimate(child))
                .sum::<usize>()
                .min(self.num_bits),
            Plan::And(children) => children
                .iter()
                .map(|child| self.estimate(child))
                .min()
                .unwrap_or(0),
            Plan::Not(_) => self.num_bits,
        }
    }

    fn is_sparse(&self, rows: usize) -> bool {
        (rows as f64) < self.sparse_limit
    }

    fn empty_bits(&self) -> Vec<u64> {
        vec![0; self.num_bits.div_ceil(64)]
    }

    fn eval(&mut self, plan: &Plan) -> Result<Rc<Rows>> {
        match plan {
            Plan::Term(id) => self.eval_term(*id),
            Plan::Or(children) => self.eval_or(children),
            Plan::And(children) => self.eval_and(children),
            Plan::Not(child) => {
                let rows = self.eval(child)?;
                Ok(Rc::new(self.complement(rows)))
            }
        }
    }

    fn eval_term(&mut self, id: usize) -> Result<Rc<Rows>> {
        if let Some(decoded) = &self.terms[id].decoded {
            return Ok(decoded.clone());
        }
        let rows = Rc::new(self.decode(&self.terms[id])?);
        if self.terms[id].uses > 1 {
            self.terms[id].decoded = Some(rows.clone());
        }
        Ok(rows)
    }

    fn decode(&self, term: &TermState) -> Result<Rows> {
        if !self.is_sparse(term.doc_freq) {
            let mut bits = self.empty_bits();
            self.for_each_block(term, |block| set_bits(&mut bits, block))?;
            return Ok(Rows::Bits(bits));
        }
        let mut docs = Vec::with_capacity(term.doc_freq);
        self.for_each_block(term, |block| docs.extend_from_slice(block))?;
        // Tantivy segments may interleave row ranges.
        if !docs.is_sorted() {
            docs.sort_unstable();
        }
        Ok(Rows::Docs(docs))
    }

    fn for_each_block(&self, term: &TermState, mut visit: impl FnMut(&[u32])) -> Result<()> {
        for (segment, info) in self.segments.iter().zip(&term.infos) {
            let Some(info) = info else { continue };
            let mut postings =
                segment.read_block_postings_from_terminfo(info, IndexRecordOption::Basic)?;
            while !postings.docs().is_empty() {
                // A growing index may already hold rows past the caller's
                // buffer. Docs ascend, so only a block's tail can be affected.
                let mut block = postings.docs();
                if block[block.len() - 1] as usize >= self.num_bits {
                    block = &block[..block.partition_point(|&doc| (doc as usize) < self.num_bits)];
                }
                visit(block);
                postings.advance();
            }
        }
        Ok(())
    }

    fn eval_or(&mut self, children: &[Plan]) -> Result<Rc<Rows>> {
        let mut bits: Option<Vec<u64>> = None;
        let mut docs: Vec<u32> = Vec::new();
        for child in children {
            let rows = self.eval(child)?;
            let Some(bits) = bits.as_mut() else {
                match take(rows) {
                    Rows::Bits(owned) => bits = Some(owned),
                    Rows::Docs(more) => docs.extend_from_slice(&more),
                }
                continue;
            };
            match &*rows {
                Rows::Bits(more) => bits.iter_mut().zip(more).for_each(|(a, b)| *a |= b),
                Rows::Docs(more) => set_bits(bits, more),
            }
        }
        if bits.is_none() && self.is_sparse(docs.len()) {
            docs.sort_unstable();
            docs.dedup();
            return Ok(Rc::new(Rows::Docs(docs)));
        }
        let mut bits = bits.unwrap_or_else(|| self.empty_bits());
        set_bits(&mut bits, &docs);
        Ok(Rc::new(Rows::Bits(bits)))
    }

    fn eval_and(&mut self, children: &[Plan]) -> Result<Rc<Rows>> {
        let mut required: Vec<&Plan> = Vec::new();
        let mut excluded: Vec<&Plan> = Vec::new();
        for child in children {
            match child {
                Plan::Not(inner) => excluded.push(inner),
                _ => required.push(child),
            }
        }
        required.sort_by_key(|child| self.estimate(child));

        let mut rows = match required.first() {
            Some(first) => take(self.eval(first)?),
            None => self.complement(Rc::new(Rows::Docs(Vec::new()))),
        };
        for child in required.iter().skip(1) {
            if is_empty(&rows) {
                return Ok(Rc::new(rows));
            }
            rows = self.intersect(rows, child)?;
        }
        for child in excluded {
            if is_empty(&rows) {
                break;
            }
            let other = self.eval(child)?;
            match (&mut rows, &*other) {
                (Rows::Bits(a), Rows::Bits(b)) => a.iter_mut().zip(b).for_each(|(a, b)| *a &= !b),
                (Rows::Bits(a), Rows::Docs(b)) => b
                    .iter()
                    .for_each(|&doc| a[doc as usize / 64] &= !(1 << (doc % 64))),
                (Rows::Docs(a), Rows::Bits(b)) => a.retain(|&doc| !contains(b, doc)),
                (Rows::Docs(a), Rows::Docs(b)) => retain_sorted(a, b, false),
            }
        }
        Ok(Rc::new(rows))
    }

    fn intersect(&mut self, rows: Rows, child: &Plan) -> Result<Rows> {
        let mut candidates = match rows {
            Rows::Docs(candidates) => candidates,
            Rows::Bits(mut bits) => {
                let other = self.eval(child)?;
                return Ok(match &*other {
                    Rows::Bits(b) => {
                        bits.iter_mut().zip(b).for_each(|(a, b)| *a &= b);
                        Rows::Bits(bits)
                    }
                    Rows::Docs(docs) => Rows::Docs(
                        docs.iter()
                            .copied()
                            .filter(|&doc| contains(&bits, doc))
                            .collect(),
                    ),
                });
            }
        };
        if let Plan::Term(id) = child {
            let term = &self.terms[*id];
            // A term used again elsewhere is worth decoding once instead.
            if term.uses == 1 && candidates.len() < term.doc_freq / DOCS_PER_BLOCK {
                return Ok(Rows::Docs(self.seek(term, &candidates)?));
            }
        }
        let other = self.eval(child)?;
        match &*other {
            Rows::Bits(bits) => candidates.retain(|&doc| contains(bits, doc)),
            Rows::Docs(docs) => retain_sorted(&mut candidates, docs, true),
        }
        Ok(Rows::Docs(candidates))
    }

    fn seek(&self, term: &TermState, candidates: &[u32]) -> Result<Vec<u32>> {
        let mut found = Vec::new();
        for (segment, info) in self.segments.iter().zip(&term.infos) {
            let Some(info) = info else { continue };
            let mut postings =
                segment.read_postings_from_terminfo(info, IndexRecordOption::Basic)?;
            for &candidate in candidates {
                if postings.doc() < candidate {
                    postings.seek(candidate);
                }
                if postings.doc() == TERMINATED {
                    break;
                }
                if postings.doc() == candidate {
                    found.push(candidate);
                }
            }
        }
        if !found.is_sorted() {
            found.sort_unstable();
        }
        Ok(found)
    }

    fn complement(&self, rows: Rc<Rows>) -> Rows {
        let mut bits = match take(rows) {
            Rows::Bits(bits) => bits,
            Rows::Docs(docs) => {
                let mut bits = self.empty_bits();
                set_bits(&mut bits, &docs);
                bits
            }
        };
        bits.iter_mut().for_each(|word| *word = !*word);
        if self.num_bits % 64 != 0 {
            if let Some(last) = bits.last_mut() {
                *last &= (1 << (self.num_bits % 64)) - 1;
            }
        }
        Rows::Bits(bits)
    }
}

fn is_empty(rows: &Rows) -> bool {
    match rows {
        Rows::Bits(bits) => bits.iter().all(|&word| word == 0),
        Rows::Docs(docs) => docs.is_empty(),
    }
}

impl IndexReaderWrapper {
    /// Evaluate the tree term at a time into `words`, a zeroed bitmap over
    /// `num_bits` rows. A term matching fewer than `sparse_ratio * num_bits`
    /// rows stays a doc list and drives its AND; denser terms become bitmaps.
    /// `reuse_terms` decodes a word that appears several times only once.
    pub(crate) fn boolean_match_query(
        &self,
        q: &str,
        sparse_ratio: f64,
        reuse_terms: bool,
        words: &mut [u64],
        num_bits: usize,
    ) -> Result<()> {
        let expr = parse(q)?;
        let mut executor = Executor::new(self, num_bits, sparse_ratio, reuse_terms)?;
        let plan = executor.plan(&expr)?;
        if let Plan::Term(id) = plan {
            // Nothing to combine, so skip the intermediate rows.
            return executor.for_each_block(&executor.terms[id], |block| set_bits(words, block));
        }
        match &*executor.eval(&plan)? {
            Rows::Bits(bits) => words.copy_from_slice(bits),
            Rows::Docs(docs) => set_bits(words, docs),
        }
        Ok(())
    }
}
