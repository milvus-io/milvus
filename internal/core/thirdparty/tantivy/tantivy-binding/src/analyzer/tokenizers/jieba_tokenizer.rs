use core::{option::Option::Some, result::Result::Ok};
use jieba_rs;
use serde_json as json;
use std::io::BufReader;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use tantivy::tokenizer::{Token, TokenStream, Tokenizer};

use super::position_mode::PositionMode;
use crate::analyzer::options::FileResourcePathHelper;
use crate::error::{Result, TantivyBindingError};

type Dictionary = OnceLock<jieba_rs::Jieba>;

// Pin the same initialization slot before waiting. Even a short-lived
// validation may drop its tokenizer before a waiting constructor resumes.
fn acquire_slot(cache: &Mutex<Weak<Dictionary>>) -> Arc<Dictionary> {
    let mut cached = cache.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(slot) = cached.upgrade() {
        return slot;
    }
    let slot = Arc::new(Dictionary::new());
    *cached = Arc::downgrade(&slot);
    slot
}

fn default_dictionary() -> Arc<Dictionary> {
    static DEFAULT: Mutex<Weak<Dictionary>> = Mutex::new(Weak::new());
    let slot = acquire_slot(&DEFAULT);
    slot.get_or_init(jieba_rs::Jieba::new);
    slot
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
    tokenizer: Arc<Dictionary>,
}

pub struct JiebaTokenStream {
    tokens: Vec<Token>,
    index: usize,
}

impl TokenStream for JiebaTokenStream {
    fn advance(&mut self) -> bool {
        if self.index < self.tokens.len() {
            self.index += 1;
            true
        } else {
            false
        }
    }

    fn token(&self) -> &Token {
        &self.tokens[self.index - 1]
    }

    fn token_mut(&mut self) -> &mut Token {
        &mut self.tokens[self.index - 1]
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
            tokenizer: default_dictionary(),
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

        // add_word and load_dict mutate the dictionary. Only share unmodified defaults.
        if system_dict.as_deref() == Some("_default_")
            && words.is_empty()
            && !params.contains_key("extra_dict_file")
        {
            return Ok(Self {
                mode,
                hmm: get_jieba_hmm(params)?,
                position_mode,
                tokenizer: default_dictionary(),
            });
        }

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
            tokenizer: Arc::new(Dictionary::from(tokenizer)),
        })
    }

    fn tokenize(&self, text: &str) -> Vec<Token> {
        let mut indices = text.char_indices().collect::<Vec<_>>();
        indices.push((text.len(), '\0'));
        let dictionary = self
            .tokenizer
            .get()
            .expect("dictionary initialized at construction");
        let ori_tokens = match self.mode {
            JiebaMode::Exact => {
                dictionary.tokenize(text, jieba_rs::TokenizeMode::Default, self.hmm)
            }
            JiebaMode::Search => {
                dictionary.tokenize(text, jieba_rs::TokenizeMode::Search, self.hmm)
            }
        };

        let mut tokens = Vec::with_capacity(ori_tokens.len());
        for token in ori_tokens {
            let (position, position_length) = match self.position_mode {
                PositionMode::Char => (token.start, token.end - token.start),
                PositionMode::Token => (tokens.len(), 1),
            };
            tokens.push(Token {
                offset_from: indices[token.start].0,
                offset_to: indices[token.end].0,
                position,
                text: String::from(&text[(indices[token.start].0)..(indices[token.end].0)]),
                position_length,
            });
        }
        tokens
    }
}

impl Tokenizer for JiebaTokenizer {
    type TokenStream<'a> = JiebaTokenStream;

    fn token_stream(&mut self, text: &str) -> JiebaTokenStream {
        let tokens = self.tokenize(text);
        JiebaTokenStream { tokens, index: 0 }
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

    #[test]
    fn test_jieba_waiters_pin_initialization_until_last_release() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Barrier, Mutex, Weak};

        // Isolate the cache from parallel tests using the process-wide default.
        let cache = Mutex::new(Weak::new());
        let builds = AtomicUsize::new(0);
        let ready = Barrier::new(8);
        for expected in 1..=2 {
            std::thread::scope(|scope| {
                for _ in 0..8 {
                    scope.spawn(|| {
                        let slot = super::acquire_slot(&cache);
                        // All consumers join before anyone initializes. Each
                        // drops its handle immediately, as validate_analyzer does.
                        ready.wait();
                        slot.get_or_init(|| {
                            builds.fetch_add(1, Ordering::SeqCst);
                            jieba_rs::Jieba::empty()
                        });
                    });
                }
            });
            assert_eq!(builds.load(Ordering::SeqCst), expected);
            assert!(cache.lock().unwrap().upgrade().is_none());
        }
    }

    #[test]
    fn test_jieba_shared_default_dictionary() {
        let mut helper = FileResourcePathHelper::new(Arc::new(ResourceInfo::new()));
        let make = |params: json::Value, helper: &mut FileResourcePathHelper| {
            JiebaTokenizer::from_json(params.as_object().unwrap(), helper).unwrap()
        };
        let object = make(json::json!({"type":"jieba"}), &mut helper);
        let exact = make(
            json::json!({
                "type":"jieba", "dict":["_default_"], "mode":"exact",
                "position_mode":"token", "hmm":false
            }),
            &mut helper,
        );
        assert!(Arc::ptr_eq(&object.tokenizer, &exact.tokenizer));
        let plain = JiebaTokenizer::new();
        assert!(Arc::ptr_eq(&object.tokenizer, &plain.tokenizer));
        assert!(matches!(exact.mode, super::JiebaMode::Exact));
        assert!(!exact.hmm);
        assert_eq!(exact.position_mode, super::PositionMode::Token);
        let text = "南京市长江大桥，Milvus 123";
        assert_eq!(plain.tokenize(text), object.tokenize(text));
    }

    #[test]
    fn test_jieba_custom_dictionaries_stay_private() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("words.txt");
        let word = "米尔维斯向量引擎";
        std::fs::write(&path, format!("{word} 1000000 n\n")).unwrap();
        let mut helper = FileResourcePathHelper::new(Arc::new(ResourceInfo::new()));
        helper.test_root = Some(dir.path().to_owned());
        let plain = JiebaTokenizer::new();
        let baseline = plain.tokenize(word);
        for params in [
            json::json!({"type":"jieba","dict":["_default_",word]}),
            json::json!({"type":"jieba","extra_dict_file":{"type":"local","path":path}}),
        ] {
            let custom =
                JiebaTokenizer::from_json(params.as_object().unwrap(), &mut helper).unwrap();
            assert!(!Arc::ptr_eq(&plain.tokenizer, &custom.tokenizer));
            assert!(custom.tokenize(word).iter().any(|token| token.text == word));
            assert_eq!(plain.tokenize(word), baseline);
        }
        let empty = json::json!({"type":"jieba","dict":[]});
        let empty = JiebaTokenizer::from_json(empty.as_object().unwrap(), &mut helper).unwrap();
        assert!(!Arc::ptr_eq(&plain.tokenizer, &empty.tokenizer));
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
