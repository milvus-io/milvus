use core::{option::Option::Some, result::Result::Ok};
use jieba_rs;
use lazy_static::lazy_static;
use serde_json as json;
use std::io::BufReader;
use std::sync::Arc;
use tantivy::tokenizer::{Token, TokenStream, Tokenizer};

use super::position_mode::PositionMode;
use crate::analyzer::options::FileResourcePathHelper;
use crate::error::{Result, TantivyBindingError};

lazy_static! {
    static ref JIEBA: Arc<jieba_rs::Jieba> = Arc::new(jieba_rs::Jieba::new());
}

static EXTEND_DEFAULT_DICT: &str = include_str!("../data/jieba/dict.txt.big");

#[allow(dead_code)]
#[derive(Clone)]
pub enum JiebaMode {
    Exact,
    Search,
}

#[derive(Clone)]
pub struct JiebaTokenizer {
    mode: JiebaMode,
    hmm: bool,
    position_mode: PositionMode,
    tokenizer: Arc<jieba_rs::Jieba>,
}

struct TokenSpan {
    offset_from: usize,
    offset_to: usize,
    position: usize,
    position_length: usize,
}

/// Borrows the input text, which must outlive the stream.
///
/// Call `token()` or `token_mut()` only after `advance()` returns `true`.
/// The stream reuses one token, so token views are valid only until the
/// next `advance()` or until the stream is dropped.
pub struct JiebaTokenStream<'a> {
    text: &'a str,
    spans: std::vec::IntoIter<TokenSpan>,
    token: Token,
}

impl TokenStream for JiebaTokenStream<'_> {
    fn advance(&mut self) -> bool {
        let Some(span) = self.spans.next() else {
            return false;
        };

        // Filters may have mutated any field of the previous token.
        self.token.offset_from = span.offset_from;
        self.token.offset_to = span.offset_to;
        self.token.position = span.position;
        self.token.position_length = span.position_length;
        self.token.text.clear();
        self.token
            .text
            .push_str(&self.text[span.offset_from..span.offset_to]);
        true
    }

    fn token(&self) -> &Token {
        &self.token
    }

    fn token_mut(&mut self) -> &mut Token {
        &mut self.token
    }
}

fn get_jieba_dict(
    params: &json::Map<String, json::Value>,
) -> Result<(Vec<String>, Option<String>)> {
    let mut words = Vec::<String>::new();
    // use default dict as default system dict
    let mut system_dict = Some("_default_".to_string());
    match params.get("dict") {
        Some(value) => {
            system_dict = None;
            if !value.is_array() {
                return Err(TantivyBindingError::InvalidArgument(format!(
                    "jieba tokenizer dict must be array"
                )));
            }

            for word in value.as_array().unwrap() {
                if !word.is_string() {
                    return Err(TantivyBindingError::InvalidArgument(format!(
                        "jieba tokenizer dict item must be string"
                    )));
                }
                let text = word.as_str().unwrap().to_string();

                // remove word if word is ""
                // add empty string to tokenizer will case panic
                if text.len() == 0 {
                    continue;
                }

                if text == "_default_" || text == "_extend_default_" {
                    if system_dict.is_some() {
                        return Err(TantivyBindingError::InvalidArgument(format!(
                            "jieba tokenizer dict can only set one system dict"
                        )));
                    }
                    system_dict = Some(text)
                } else {
                    words.push(text);
                }
            }
        }
        _ => {}
    };

    Ok((words, system_dict))
}

fn get_jieba_mode(params: &json::Map<String, json::Value>) -> Result<JiebaMode> {
    match params.get("mode") {
        Some(value) => {
            if !value.is_string() {
                return Err(TantivyBindingError::InvalidArgument(format!(
                    "jieba tokenizer mode must be string"
                )));
            }

            let mode = value.as_str().unwrap();
            match mode {
                "exact" => Ok(JiebaMode::Exact),
                "search" => Ok(JiebaMode::Search),
                _ => Err(TantivyBindingError::InvalidArgument(format!(
                    "jieba tokenizer mode must be \"exact\" or \"search\""
                ))),
            }
        }
        _ => Ok(JiebaMode::Search),
    }
}

fn get_jieba_hmm(params: &json::Map<String, json::Value>) -> Result<bool> {
    match params.get("hmm") {
        Some(value) => {
            if !value.is_boolean() {
                return Err(TantivyBindingError::InvalidArgument(format!(
                    "jieba tokenizer mode must be boolean"
                )));
            }

            return Ok(value.as_bool().unwrap());
        }
        _ => Ok(true),
    }
}

impl JiebaTokenizer {
    pub fn new() -> JiebaTokenizer {
        JiebaTokenizer {
            mode: JiebaMode::Search,
            hmm: true,
            position_mode: PositionMode::Char,
            tokenizer: JIEBA.clone(),
        }
    }

    pub fn from_json(
        params: &json::Map<String, json::Value>,
        helper: &mut FileResourcePathHelper,
    ) -> Result<JiebaTokenizer> {
        let mode = get_jieba_mode(params)?;
        let position_mode = PositionMode::from_json(params.get("position_mode"))?;
        if matches!(mode, JiebaMode::Search) && position_mode == PositionMode::Token {
            return Err(TantivyBindingError::InvalidArgument(
                "jieba tokenizer position_mode \"token\" requires mode \"exact\"; search mode emits overlapping tokens".to_string(),
            ));
        }
        let (words, system_dict) = get_jieba_dict(params)?;

        let mut tokenizer =
            system_dict.map_or(Ok(jieba_rs::Jieba::empty()), |name| match name.as_str() {
                "_default_" => Ok(jieba_rs::Jieba::new()),
                "_extend_default_" => {
                    let mut buf = BufReader::new(EXTEND_DEFAULT_DICT.as_bytes());
                    jieba_rs::Jieba::with_dict(&mut buf).map_err(|e| {
                        TantivyBindingError::InternalError(format!(
                            "failed to load extend default system dict: {}",
                            e
                        ))
                    })
                }
                _ => Err(TantivyBindingError::InternalError(format!(
                    "invalid system dict name: {}",
                    name
                ))),
            })?;

        for word in words {
            tokenizer.add_word(word.as_str(), None, None);
        }

        if let Some(file_params) = params.get("extra_dict_file") {
            helper.with_resource_file(file_params, "jieba extra dict file", |mut reader| {
                tokenizer.load_dict(&mut reader).map_err(|err| match err {
                    jieba_rs::Error::Io(err) => TantivyBindingError::IOError(err),
                    jieba_rs::Error::InvalidDictEntry(_) => TantivyBindingError::InvalidArgument(
                        "jieba dictionary contains an invalid entry".into(),
                    ),
                })
            })?;
        }

        let hmm = get_jieba_hmm(params)?;

        Ok(JiebaTokenizer {
            mode: mode,
            hmm: hmm,
            position_mode,
            tokenizer: Arc::new(tokenizer),
        })
    }

    fn token_spans(&self, text: &str) -> Vec<TokenSpan> {
        let mut indices = text.char_indices().collect::<Vec<_>>();
        indices.push((text.len(), '\0'));
        let ori_tokens = match self.mode {
            JiebaMode::Exact => {
                self.tokenizer
                    .tokenize(text, jieba_rs::TokenizeMode::Default, self.hmm)
            }
            JiebaMode::Search => {
                self.tokenizer
                    .tokenize(text, jieba_rs::TokenizeMode::Search, self.hmm)
            }
        };

        let mut spans = Vec::with_capacity(ori_tokens.len());
        for token in ori_tokens {
            let (position, position_length) = match self.position_mode {
                PositionMode::Char => (token.start, token.end - token.start),
                PositionMode::Token => (spans.len(), 1),
            };
            spans.push(TokenSpan {
                offset_from: indices[token.start].0,
                offset_to: indices[token.end].0,
                position,
                position_length,
            });
        }
        spans
    }
}

impl Tokenizer for JiebaTokenizer {
    type TokenStream<'a> = JiebaTokenStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> JiebaTokenStream<'a> {
        JiebaTokenStream {
            text,
            spans: self.token_spans(text).into_iter(),
            token: Token::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json as json;
    use std::sync::Arc;

    use super::JiebaTokenizer;
    use crate::analyzer::options::{FileResourcePathHelper, ResourceInfo};

    use tantivy::tokenizer::TokenStream;
    use tantivy::tokenizer::Tokenizer;

    fn assert_tokens_after_filter_mutation(
        mode: &str,
        position_mode: &str,
        expected: &[(&str, usize, usize, usize, usize)],
    ) {
        let params = json::json!({
            "dict": ["南京市", "南京", "长江"],
            "mode": mode,
            "position_mode": position_mode,
            "hmm": false
        });
        let mut helper = FileResourcePathHelper::new(Arc::new(ResourceInfo::new()));
        let mut tokenizer =
            JiebaTokenizer::from_json(params.as_object().unwrap(), &mut helper).unwrap();
        let mut stream = tokenizer.token_stream("南京市长江");

        for &(text, from, to, position, length) in expected {
            assert!(stream.advance());
            let token = stream.token_mut();
            assert_eq!(token.text, text);
            assert_eq!((token.offset_from, token.offset_to), (from, to));
            assert_eq!((token.position, token.position_length), (position, length));

            // A downstream filter may rewrite the current token in place.
            token.text.push_str("filtered");
            token.offset_from = usize::MAX;
            token.offset_to = usize::MAX;
            token.position = usize::MAX;
            token.position_length = usize::MAX;
        }
        assert!(!stream.advance());
    }

    #[test]
    fn test_jieba_search_tokens_after_filter_mutation() {
        assert_tokens_after_filter_mutation(
            "search",
            "char",
            &[
                ("南京", 0, 6, 0, 2),
                ("南京市", 0, 9, 0, 3),
                ("长江", 9, 15, 3, 2),
            ],
        );
    }

    #[test]
    fn test_jieba_exact_tokens_after_filter_mutation() {
        assert_tokens_after_filter_mutation(
            "exact",
            "token",
            &[("南京市", 0, 9, 0, 1), ("长江", 9, 15, 1, 1)],
        );
    }

    #[test]
    fn test_jieba_empty_stream() {
        let mut tokenizer = JiebaTokenizer::new();
        let mut stream = tokenizer.token_stream("");
        assert!(!stream.advance());
    }

    #[test]
    fn test_jieba_tokenizer() {
        let params = r#"{
            "type": "jieba"
        }"#;
        let json_param = json::from_str::<json::Map<String, json::Value>>(&params);
        assert!(json_param.is_ok());

        let mut helper = FileResourcePathHelper::new(Arc::new(ResourceInfo::new()));
        let tokenizer = JiebaTokenizer::from_json(&json_param.unwrap(), &mut helper);
        assert!(tokenizer.is_ok(), "error: {}", tokenizer.err().unwrap());
        let mut bining = tokenizer.unwrap();
        let mut stream = bining.token_stream("结巴分词器");

        let mut results = Vec::<String>::new();
        while stream.advance() {
            let token = stream.token();
            results.push(token.text.clone());
        }

        print!("test tokens :{:?}\n", results)
    }

    #[test]
    fn test_jieba_tokenizer_with_dict() {
        let params = r#"{
            "type": "jieba",
            "dict": ["结巴分词器"],
            "mode": "exact",
            "hmm": false
        }"#;
        let json_param = json::from_str::<json::Map<String, json::Value>>(&params);
        assert!(json_param.is_ok());

        let mut helper = FileResourcePathHelper::new(Arc::new(ResourceInfo::new()));
        let tokenizer = JiebaTokenizer::from_json(&json_param.unwrap(), &mut helper);
        assert!(tokenizer.is_ok(), "error: {}", tokenizer.err().unwrap());
        let mut bining = tokenizer.unwrap();
        let mut stream = bining.token_stream("milvus结巴分词器中文测试");

        let mut results = Vec::<String>::new();
        while stream.advance() {
            let token = stream.token();
            results.push(token.text.clone());
        }

        print!("test tokens :{:?}\n", results)
    }

    #[test]
    fn test_jieba_tokenizer_with_extend_default_dict() {
        let params = r#"{
            "type": "jieba",
            "dict": ["_extend_default_"]
        }"#;
        let json_param = json::from_str::<json::Map<String, json::Value>>(&params);
        assert!(json_param.is_ok());

        let mut helper = FileResourcePathHelper::new(Arc::new(ResourceInfo::new()));
        let tokenizer = JiebaTokenizer::from_json(&json_param.unwrap(), &mut helper);
        assert!(tokenizer.is_ok(), "error: {}", tokenizer.err().unwrap());
        let mut bining = tokenizer.unwrap();
        let mut stream = bining.token_stream("milvus結巴分詞器中文測試");

        let mut results = Vec::<String>::new();
        while stream.advance() {
            let token = stream.token();
            results.push(token.text.clone());
        }

        print!("test tokens :{:?}\n", results)
    }
}
