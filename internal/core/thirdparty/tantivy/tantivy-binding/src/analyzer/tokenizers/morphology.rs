//! Eager morphological tokenization with fallible stream creation.
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;

use tantivy::tokenizer::{Token, TokenStream, Tokenizer};

use crate::analyzer::options::{get_options, DEFAULT_DICT_PATH_KEY};
use crate::error::{Result, TantivyBindingError};

/// Only built-in, versioned data lives here. Neither path component comes
/// from a user's analyzer JSON. This is the same base as Lindera's system data.
pub(super) fn resource_dir(name: &str, version: &str) -> Result<PathBuf> {
    let root = get_options(DEFAULT_DICT_PATH_KEY)
        .and_then(|v| v.as_str().map(PathBuf::from))
        .filter(|p| p.is_absolute() && p.parent().is_some())
        .ok_or_else(|| {
            TantivyBindingError::InternalError(
                "analyzer system dictionary directory is not configured".into(),
            )
        })?;
    Ok(root.join(name).join(version))
}

pub(super) trait Morphology: Clone + Send + Sync + 'static {
    fn analyze(&self, text: &str) -> Result<Vec<Token>>;
}

#[derive(Clone)]
pub(super) struct MorphTokenizer<T>(pub(super) T, pub(super) crate::analyzer::AnalysisErrors);

// The worker owns the model output for the current value only. No document
// or serialized token list crosses the indexing queue.
#[derive(Default)]
pub(super) struct MorphStream {
    remaining: std::vec::IntoIter<Token>,
    current: Token,
}

impl TokenStream for MorphStream {
    fn advance(&mut self) -> bool {
        if let Some(token) = self.remaining.next() {
            self.current = token;
            return true;
        }
        false
    }

    fn token(&self) -> &Token {
        &self.current
    }

    fn token_mut(&mut self) -> &mut Token {
        &mut self.current
    }
}

impl<T: Morphology> Tokenizer for MorphTokenizer<T> {
    type TokenStream<'a> = MorphStream;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        let result = catch_unwind(AssertUnwindSafe(|| self.0.analyze(text))).unwrap_or_else(|_| {
            Err(TantivyBindingError::InternalError(
                "morphological analysis failed".into(),
            ))
        });
        match result {
            Ok(tokens) => MorphStream {
                remaining: tokens.into_iter(),
                current: Token::default(),
            },
            Err(error) => {
                self.1.report(error);
                MorphStream::default()
            }
        }
    }
}
