use tantivy::tokenizer::TextAnalyzer;

use crate::analyzer::create_analyzer;
use crate::error::Result;
use crate::index_writer::IndexWriterWrapper;
use crate::{index_writer_v5, index_writer_v7, TantivyIndexVersion};

impl IndexWriterWrapper {
    pub(crate) fn create_text_writer(
        field_name: &str,
        path: &str,
        analyzer_name: &str,
        analyzer_params: &str,
        analyzer_extra_info: &str,
        num_threads: usize,
        overall_memory_budget_in_bytes: usize,
        in_ram: bool,
        enable_background_merge: bool,
        version: TantivyIndexVersion,
    ) -> Result<IndexWriterWrapper> {
        Self::create_text_writer_with_analyzer(
            field_name,
            path,
            analyzer_name,
            create_analyzer(analyzer_params, analyzer_extra_info)?,
            num_threads,
            overall_memory_budget_in_bytes,
            in_ram,
            enable_background_merge,
            version,
        )
    }

    pub(crate) fn create_text_writer_with_analyzer(
        field_name: &str,
        path: &str,
        analyzer_name: &str,
        analyzer: TextAnalyzer,
        num_threads: usize,
        overall_memory_budget_in_bytes: usize,
        in_ram: bool,
        enable_background_merge: bool,
        version: TantivyIndexVersion,
    ) -> Result<IndexWriterWrapper> {
        match version {
            TantivyIndexVersion::V5 => Ok(IndexWriterWrapper::V5(
                index_writer_v5::IndexWriterWrapperImpl::create_text_writer(
                    field_name,
                    path,
                    analyzer_name,
                    analyzer,
                    num_threads,
                    overall_memory_budget_in_bytes,
                    in_ram,
                    enable_background_merge,
                )?,
            )),
            TantivyIndexVersion::V7 => Ok(IndexWriterWrapper::V7(
                index_writer_v7::IndexWriterWrapperImpl::create_text_writer(
                    field_name,
                    path,
                    analyzer_name,
                    analyzer,
                    num_threads,
                    overall_memory_budget_in_bytes,
                    in_ram,
                    enable_background_merge,
                )?,
            )),
        }
    }
}
