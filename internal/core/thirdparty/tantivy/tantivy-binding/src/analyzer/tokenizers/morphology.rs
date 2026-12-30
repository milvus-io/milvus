//! Analyze a single value before exposing any of its tokens to Tantivy.
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;

use tantivy::tokenizer::{Token, TokenStream, Tokenizer};

use crate::analyzer::options::{empty_on_error, get_options, DEFAULT_DICT_PATH_KEY};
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

// All chunks and tokenizer-internal filters belong to one value. Never
// publish a partial result. Construction errors stay outside this boundary.
pub(super) fn analyze_value<T>(backend: &str, analyze: impl FnOnce() -> Result<Vec<T>>) -> Vec<T> {
    if !empty_on_error() {
        return analyze().unwrap();
    }
    match catch_unwind(AssertUnwindSafe(analyze)) {
        Ok(Ok(tokens)) => tokens,
        Ok(Err(error)) => {
            log::error!(
                "{backend} failed ({:?}), returning an empty token stream",
                error.code()
            );
            Vec::new()
        }
        Err(_) => {
            log::error!("{backend} panicked, returning an empty token stream");
            Vec::new()
        }
    }
}

pub(super) trait Morphology: Clone + Send + Sync + 'static {
    fn analyze(&self, text: &str) -> Result<Vec<Token>>;
}

#[derive(Clone)]
pub(super) struct MorphTokenizer<T>(pub(super) T);

// The worker owns the model output for the current value only. No document
// or serialized token list crosses the indexing queue.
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
        let tokens = analyze_value(std::any::type_name::<T>(), || self.0.analyze(text));
        MorphStream {
            remaining: tokens.into_iter(),
            current: Token::default(),
        }
    }
}
