use crate::analyzer::options::FileResourcePathHelper;
use log::warn;
use serde_json as json;
use tantivy::tokenizer::*;
use tantivy::tokenizer::{TextAnalyzer, TextAnalyzerBuilder};

use super::kiwi_tokenizer::KiwiTokenizer;
use super::morphology::MorphTokenizer;
use super::sudachi_tokenizer::SudachiTokenizer;
use super::{
    CharGroupTokenizer, IcuTokenizer, JiebaTokenizer, LangIdentTokenizer, LinderaTokenizer,
    StandardTokenizer, ThaiTokenizer,
};

use crate::error::{Result, TantivyBindingError};

pub fn standard_builder() -> TextAnalyzerBuilder {
    TextAnalyzer::builder(SimpleTokenizer::default()).dynamic()
}

pub fn standard_builder_with_params(
    params: Option<&json::Map<String, json::Value>>,
) -> Result<TextAnalyzerBuilder> {
    let Some(params) = params else {
        return Ok(standard_builder());
    };
    let uax29 = match params.get("uax29") {
        None => false,
        Some(value) => value.as_bool().ok_or_else(|| {
            TantivyBindingError::InvalidArgument(
                "standard tokenizer uax29 must be a boolean".to_string(),
            )
        })?,
    };

    if uax29 {
        Ok(TextAnalyzer::builder(StandardTokenizer::default()).dynamic())
    } else {
        Ok(standard_builder())
    }
}

pub fn whitespace_builder() -> TextAnalyzerBuilder {
    TextAnalyzer::builder(WhitespaceTokenizer::default()).dynamic()
}

pub fn icu_builder(params: Option<&json::Map<String, json::Value>>) -> Result<TextAnalyzerBuilder> {
    let tokenizer = match params {
        Some(params) => IcuTokenizer::from_json(params)?,
        None => IcuTokenizer::new(),
    };
    Ok(TextAnalyzer::builder(tokenizer).dynamic())
}

pub fn thai_builder(
    params: Option<&json::Map<String, json::Value>>,
) -> Result<TextAnalyzerBuilder> {
    let tokenizer = match params {
        Some(params) => ThaiTokenizer::from_json(params)?,
        None => ThaiTokenizer::new(),
    };
    Ok(TextAnalyzer::builder(tokenizer).dynamic())
}

pub fn lang_ident_builder(
    params: Option<&json::Map<String, json::Value>>,
    helper: &mut FileResourcePathHelper,
    fc: fn(
        &json::Map<String, json::Value>,
        helper: &mut FileResourcePathHelper,
    ) -> Result<TextAnalyzer>,
) -> Result<TextAnalyzerBuilder> {
    if params.is_none() {
        return Err(TantivyBindingError::InvalidArgument(format!(
            "lang ident tokenizer must be customized"
        )));
    }
    let tokenizer = LangIdentTokenizer::from_json(params.unwrap(), helper, fc)?;
    Ok(TextAnalyzer::builder(tokenizer).dynamic())
}

pub fn jieba_builder(
    params: Option<&json::Map<String, json::Value>>,
    helper: &mut FileResourcePathHelper,
) -> Result<TextAnalyzerBuilder> {
    if params.is_none() {
        return Ok(TextAnalyzer::builder(JiebaTokenizer::new()).dynamic());
    }
    let tokenizer = JiebaTokenizer::from_json(params.unwrap(), helper)?;
    Ok(TextAnalyzer::builder(tokenizer).dynamic())
}

pub fn lindera_builder(
    params: Option<&json::Map<String, json::Value>>,
    helper: &mut FileResourcePathHelper,
) -> Result<TextAnalyzerBuilder> {
    if params.is_none() {
        return Err(TantivyBindingError::InvalidArgument(format!(
            "lindera tokenizer must be customized"
        )));
    }
    let tokenizer = LinderaTokenizer::from_json(params.unwrap(), helper)?;
    Ok(TextAnalyzer::builder(tokenizer).dynamic())
}

#[cfg(not(feature = "analyzer-offline"))]
pub fn grpc_builder(
    params: Option<&json::Map<String, json::Value>>,
    helper: &mut FileResourcePathHelper,
) -> Result<TextAnalyzerBuilder> {
    if params.is_none() {
        return Err(TantivyBindingError::InvalidArgument(format!(
            "grpc tokenizer must be customized"
        )));
    }
    let tokenizer = super::GrpcTokenizer::from_json(params.unwrap(), helper)?;
    Ok(TextAnalyzer::builder(tokenizer).dynamic())
}

pub fn char_group_builder(
    params: Option<&json::Map<String, json::Value>>,
) -> Result<TextAnalyzerBuilder> {
    if params.is_none() {
        return Err(TantivyBindingError::InvalidArgument(format!(
            "char group tokenizer must be customized"
        )));
    }
    let tokenizer = CharGroupTokenizer::from_json(params.unwrap())?;
    Ok(TextAnalyzer::builder(tokenizer).dynamic())
}

pub fn get_builder_with_tokenizer(
    params: &json::Value,
    helper: &mut FileResourcePathHelper,
    fc: fn(&json::Map<String, json::Value>, &mut FileResourcePathHelper) -> Result<TextAnalyzer>,
) -> Result<TextAnalyzerBuilder> {
    let name;
    let params_map;
    if params.is_string() {
        name = params.as_str().unwrap();
        params_map = None;
    } else {
        let m = params.as_object().unwrap();
        match m.get("type") {
            Some(val) => {
                if !val.is_string() {
                    return Err(TantivyBindingError::InvalidArgument(format!(
                        "tokenizer type should be string"
                    )));
                }
                name = val.as_str().unwrap();
            }
            _ => {
                return Err(TantivyBindingError::InvalidArgument(format!(
                    "customized tokenizer must set type"
                )));
            }
        }
        params_map = Some(m);
    }

    if matches!(name, "lindera" | "sudachi" | "kiwi")
        && params_map.is_some_and(|params| params.contains_key("on_error"))
    {
        return Err(TantivyBindingError::InvalidArgument(
            "set function.analyzer.on_error in milvus.yaml, not in tokenizer parameters".into(),
        ));
    }

    match name {
        "standard" => standard_builder_with_params(params_map),
        "whitespace" => Ok(whitespace_builder()),
        "jieba" => jieba_builder(params_map, helper),
        "lindera" => lindera_builder(params_map, helper),
        "sudachi" => {
            let tokenizer = SudachiTokenizer::from_json(params_map, helper)?;
            Ok(TextAnalyzer::builder(MorphTokenizer(tokenizer)).dynamic())
        }
        "kiwi" => {
            let tokenizer = KiwiTokenizer::from_json(params_map, helper)?;
            Ok(TextAnalyzer::builder(MorphTokenizer(tokenizer)).dynamic())
        }
        "char_group" => char_group_builder(params_map),
        "icu" => icu_builder(params_map),
        "thai" => thai_builder(params_map),
        "language_identifier" => lang_ident_builder(params_map, helper, fc),
        #[cfg(not(feature = "analyzer-offline"))]
        "grpc" => grpc_builder(params_map, helper),
        #[cfg(feature = "analyzer-offline")]
        "grpc" => Err(TantivyBindingError::InvalidArgument(
            "remote gRPC tokenizers are disabled in this offline build".into(),
        )),
        other => {
            warn!("unsupported tokenizer: {}", other);
            Err(TantivyBindingError::InvalidArgument(format!(
                "unsupported tokenizer: {}",
                other
            )))
        }
    }
}

#[cfg(all(test, feature = "analyzer-offline"))]
#[test]
fn offline_analyzer_rejects_remote_grpc() {
    use crate::analyzer::{create_analyzer, validate_analyzer};

    for endpoint in ["http://127.0.0.1:1", "https://127.0.0.1:1"] {
        let params = json::json!({"tokenizer": {"type": "grpc", "endpoint": endpoint}}).to_string();
        for result in [
            validate_analyzer(&params, "").map(|_| ()),
            create_analyzer(&params, "").map(|_| ()),
        ] {
            assert!(matches!(
                result,
                Err(TantivyBindingError::InvalidArgument(message)) if message.contains("offline build")
            ));
        }
    }
}
