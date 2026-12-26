//! Tantivy's tokenizer trait returns only a stream. Milvus checks the error
//! for a synchronous call when opening it, or after all indexing workers join.
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use tantivy::tokenizer::{BoxTokenStream, TextAnalyzer};

use crate::error::{Result, TantivyBindingError};

// A growing reader and writer can share one tokenizer registry. Give a query
// its own error destination, even when it uses a clone of the writer analyzer.
// All supported fallible backends complete inference during stream creation.
thread_local! {
    static CALL: Cell<Option<Result<()>>> = const { Cell::new(None) };
}

struct Restore(Option<Result<()>>);

impl Drop for Restore {
    fn drop(&mut self) {
        CALL.set(self.0.take());
    }
}

pub fn try_token_stream<'a>(
    analyzer: &'a mut TextAnalyzer,
    text: &'a str,
) -> Result<BoxTokenStream<'a>> {
    let _restore = Restore(CALL.replace(Some(Ok(()))));
    let stream = analyzer.token_stream(text);
    if let Some(Err(error)) = CALL.take() {
        return Err(error);
    }
    Ok(stream)
}

/// One slot per writer, shared by its worker clones and language branches.
#[derive(Default, Clone)]
pub(crate) struct AnalysisErrors(Arc<Failure>);

#[derive(Default)]
struct Failure {
    // Keep the per-document success path free of locks.
    failed: AtomicBool,
    message: Mutex<Option<String>>,
}

impl AnalysisErrors {
    pub(crate) fn report(&self, error: TantivyBindingError) {
        if let Some(status) = CALL.take() {
            CALL.set(Some(status.and(Err(error))));
            return;
        }
        let mut first = self.0.message.lock().unwrap_or_else(|e| e.into_inner());
        if first.is_none() {
            *first = Some(error.to_string());
            self.0.failed.store(true, Ordering::Release);
            drop(first);
            log::error!("text analysis failed: {error}");
        }
    }

    pub(crate) fn check(&self) -> Result<()> {
        if !self.0.failed.load(Ordering::Acquire) {
            return Ok(());
        }
        match &*self.0.message.lock().unwrap_or_else(|e| e.into_inner()) {
            Some(message) => Err(TantivyBindingError::InternalError(message.clone())),
            None => Ok(()),
        }
    }

    // Rollback joins the workers from the discarded generation first.
    pub(crate) fn clear(&self) {
        let mut first = self.0.message.lock().unwrap_or_else(|e| e.into_inner());
        *first = None;
        self.0.failed.store(false, Ordering::Release);
    }
}
