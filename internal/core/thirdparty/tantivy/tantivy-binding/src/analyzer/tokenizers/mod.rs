#[cfg(all(feature = "analyzer-offline", feature = "analyzer-remote-tls"))]
compile_error!("analyzer-offline and analyzer-remote-tls cannot be enabled together");

mod char_filter_tokenizer;
mod char_group_tokenizer;
#[cfg(all(test, not(feature = "analyzer-offline")))]
mod grpc_mock_tests;
#[cfg(not(feature = "analyzer-offline"))]
mod grpc_tokenizer;
mod icu_tokneizer;
mod jieba_tokenizer;
mod kiwi_tokenizer;
mod lang_ident_tokenizer;
mod lindera_tokenizer;
pub(crate) mod morphology;
#[cfg(feature = "analyzer-remote-tls")]
mod morphology_assets;
#[cfg(test)]
mod morphology_tests;
mod ngram_tokenizer_with_chars;
mod position_mode;
mod standard_tokenizer;
mod sudachi_plugins;
mod sudachi_tokenizer;
mod sudachi_user_dictionary;
mod thai_tokenizer;
mod tokenizer;

pub use self::char_filter_tokenizer::CharFilterTokenizer;
pub use self::char_group_tokenizer::CharGroupTokenizer;
#[cfg(not(feature = "analyzer-offline"))]
pub use self::grpc_tokenizer::GrpcTokenizer;
pub use self::icu_tokneizer::IcuTokenizer;
pub use self::jieba_tokenizer::JiebaTokenizer;
pub use self::lang_ident_tokenizer::LangIdentTokenizer;
pub use self::lindera_tokenizer::LinderaTokenizer;
pub use self::ngram_tokenizer_with_chars::NgramTokenizerWithChars;
pub use self::standard_tokenizer::StandardTokenizer;
pub use self::thai_tokenizer::ThaiTokenizer;

pub(crate) use self::tokenizer::*;
