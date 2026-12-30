use crate::error::{Result, TantivyBindingError};
use pinyin::ToPinyin;
use serde_json as json;
use tantivy::tokenizer::{Token, TokenFilter, TokenStream, Tokenizer};

#[derive(Clone)]
pub struct PinyinOptions {
    // Whether to keep the original token
    keep_original: bool,
    // Whether to keep full pinyin tokens for each chinese character
    keep_full_pinyin: bool,
    // Whether to keep joined full pinyin token for the whole chinese word
    keep_joined_full_pinyin: bool,
    // Whether to keep separate first letter tokens for whole chinese word
    keep_separate_first_letter: bool,
}

impl PinyinOptions {
    pub fn default() -> Self {
        Self {
            keep_original: true,
            keep_full_pinyin: true,
            keep_joined_full_pinyin: false,
            keep_separate_first_letter: false,
        }
    }
}

#[derive(Clone)]
pub struct PinyinFilter {
    options: PinyinOptions,
}

impl Default for PinyinFilter {
    fn default() -> Self {
        Self {
            options: PinyinOptions::default(),
        }
    }
}

impl PinyinFilter {
    pub fn from_json(value: &json::Map<String, json::Value>) -> Result<PinyinFilter> {
        let mut options = PinyinOptions::default();

        if let Some(v) = value.get("keep_original") {
            options.keep_original = v.as_bool().ok_or_else(|| {
                TantivyBindingError::InvalidArgument(
                    "keep_original must be a boolean value".to_string(),
                )
            })?;
        }

        if let Some(v) = value.get("keep_full_pinyin") {
            options.keep_full_pinyin = v.as_bool().ok_or_else(|| {
                TantivyBindingError::InvalidArgument(
                    "keep_full_pinyin must be a boolean value".to_string(),
                )
            })?;
        }

        if let Some(v) = value.get("keep_joined_full_pinyin") {
            options.keep_joined_full_pinyin = v.as_bool().ok_or_else(|| {
                TantivyBindingError::InvalidArgument(
                    "keep_joined_full_pinyin must be a boolean value".to_string(),
                )
            })?;
        }

        if let Some(v) = value.get("keep_separate_first_letter") {
            options.keep_separate_first_letter = v.as_bool().ok_or_else(|| {
                TantivyBindingError::InvalidArgument(
                    "keep_separate_first_letter must be a boolean value".to_string(),
                )
            })?;
        }

        Ok(Self { options })
    }
}

impl TokenFilter for PinyinFilter {
    type Tokenizer<T: Tokenizer> = PinyinFilterWrapper<T>;

    fn transform<T: Tokenizer>(self, tokenizer: T) -> PinyinFilterWrapper<T> {
        PinyinFilterWrapper {
            inner: tokenizer,
            options: self.options,
        }
    }
}

#[derive(Clone)]
pub struct PinyinFilterWrapper<T> {
    inner: T,
    options: PinyinOptions,
}

impl<T: Tokenizer> Tokenizer for PinyinFilterWrapper<T> {
    type TokenStream<'a> = PinyinFilterStream<T::TokenStream<'a>>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        PinyinFilterStream {
            options: self.options.clone(),
            cache: Vec::new(),
            index: 0,
            tail: self.inner.token_stream(text),
            last_position: 0,
            shift: 0,
            pending_shift: 0,
        }
    }
}

pub struct PinyinFilterStream<T> {
    options: PinyinOptions,
    cache: Vec<Token>,
    index: usize,
    tail: T,
    // Position of the last input token, before shifting.
    last_position: usize,
    // How far the syllables emitted so far push the current token back.
    shift: usize,
    // Added to `shift` once the input moves on to a later position.
    pending_shift: usize,
}

impl<T> PinyinFilterStream<T> {
    pub fn cache_clean(&mut self) {
        self.cache.clear();
        self.index = 0;
    }

    fn has_cached_token(&self) -> bool {
        self.index <= self.cache.len()
    }
}

impl<T: TokenStream> TokenStream for PinyinFilterStream<T> {
    fn advance(&mut self) -> bool {
        self.index += 1;
        while !self.has_cached_token() {
            if !self.tail.advance() {
                return false;
            }
            self.cache_clean();
            self.index += 1;

            let mut token = self.tail.token().clone();
            if token.position > self.last_position {
                self.last_position = token.position;
                self.shift += std::mem::take(&mut self.pending_shift);
            }
            token.position += self.shift;

            if self.options.keep_original {
                self.cache.push(token.clone());
            }

            let mut join_pinyin = String::new();
            let mut first_letter = String::new();
            for (index, char) in token.text.as_str().to_pinyin().flatten().enumerate() {
                if self.options.keep_full_pinyin {
                    self.cache.push(Token {
                        text: char.plain().to_string(),
                        offset_from: token.offset_from,
                        offset_to: token.offset_to,
                        position: token.position + index,
                        position_length: 1,
                    });
                    self.pending_shift = self
                        .pending_shift
                        .max((index + 1).saturating_sub(token.position_length));
                }

                if self.options.keep_joined_full_pinyin {
                    join_pinyin.push_str(char.plain());
                }

                if self.options.keep_separate_first_letter {
                    first_letter.push_str(char.first_letter());
                }
            }
            if self.options.keep_joined_full_pinyin && !join_pinyin.is_empty() {
                self.cache.push(Token {
                    text: join_pinyin,
                    offset_from: token.offset_from,
                    offset_to: token.offset_to,
                    position: token.position,
                    position_length: token.position_length,
                })
            }

            if self.options.keep_separate_first_letter && !first_letter.is_empty() {
                self.cache.push(Token {
                    text: first_letter,
                    offset_from: token.offset_from,
                    offset_to: token.offset_to,
                    position: token.position,
                    position_length: token.position_length,
                })
            }
        }

        return true;
    }

    fn token(&self) -> &Token {
        &self.cache[self.index - 1]
    }

    fn token_mut(&mut self) -> &mut Token {
        &mut self.cache[self.index - 1]
    }
}

#[cfg(test)]
mod tests {
    use crate::analyzer::analyzer::create_analyzer;

    fn is_subset<T: PartialEq>(subset: &[T], superset: &[T]) -> bool {
        subset.iter().all(|item| superset.contains(item))
    }

    #[test]
    fn test_pinyin_filter_with_joined_full_pinyin() {
        let params = r#"{
            "tokenizer": "jieba",
            "filter": [{
                "type": "pinyin",
                "keep_original": true,
                "keep_full_pinyin": false,
                "keep_joined_full_pinyin": true,
                "keep_separate_first_letter": false
            }]
        }"#;

        let tokenizer = create_analyzer(&params.to_string(), "");
        assert!(tokenizer.is_ok(), "error: {}", tokenizer.err().unwrap());

        let mut bining = tokenizer.unwrap();
        let mut stream = bining.token_stream("中文测试");

        let mut results = Vec::<String>::new();
        while stream.advance() {
            let token = stream.token();
            results.push(token.text.clone());
        }

        let expected: Vec<String> = vec!["zhongwen".to_string(), "ceshi".to_string()];
        print!("test tokens :{:?}\n", results);
        assert!(is_subset(&expected, &results));
    }

    #[test]
    fn test_pinyin_filter_with_full_pinyin() {
        let params = r#"{
            "tokenizer": "jieba",
            "filter": [{
                "type": "pinyin",
                "keep_original": true,
                "keep_full_pinyin": true,
                "keep_joined_full_pinyin": false,
                "keep_separate_first_letter": false
            }]
        }"#;

        let tokenizer = create_analyzer(&params.to_string(), "");
        assert!(tokenizer.is_ok(), "error: {}", tokenizer.err().unwrap());

        let mut bining = tokenizer.unwrap();
        let mut stream = bining.token_stream("中文测试");

        let mut results = Vec::<String>::new();
        while stream.advance() {
            let token = stream.token();
            results.push(token.text.clone());
        }

        let expected: Vec<String> = vec![
            "zhong".to_string(),
            "wen".to_string(),
            "ce".to_string(),
            "shi".to_string(),
        ];
        println!("test tokens :{:?}", results);
        assert!(is_subset(&expected, &results));
    }

    #[test]
    fn test_pinyin_filter_with_first_letter() {
        let params = r#"{
            "tokenizer": "jieba",
            "filter": [{
                "type": "pinyin",
                "keep_original": true,
                "keep_full_pinyin": false,
                "keep_joined_full_pinyin": false,
                "keep_separate_first_letter": true
            }]
        }"#;

        let tokenizer = create_analyzer(&params.to_string(), "");
        assert!(tokenizer.is_ok(), "error: {}", tokenizer.err().unwrap());

        let mut bining = tokenizer.unwrap();
        let mut stream = bining.token_stream("中文测试");

        let mut results = Vec::<String>::new();
        while stream.advance() {
            let token = stream.token();
            results.push(token.text.clone());
        }

        let expected: Vec<String> = vec!["zw".to_string(), "cs".to_string()];
        print!("test tokens :{:?}\n", results);
        assert!(is_subset(&expected, &results));
    }

    #[test]
    fn test_pinyin_filter_gives_each_syllable_its_own_position() {
        let standard = r#"{"tokenizer": "standard",
            "filter": [{"type": "pinyin", "keep_original": false}]}"#;
        let with_original = r#"{"tokenizer": "standard", "filter": ["pinyin"]}"#;
        let joined = r#"{"tokenizer": "standard", "filter": [{"type": "pinyin",
            "keep_original": false, "keep_full_pinyin": false,
            "keep_joined_full_pinyin": true}]}"#;
        let jieba = r#"{"tokenizer": "jieba",
            "filter": [{"type": "pinyin", "keep_original": false}]}"#;
        for (params, text, expected) in [
            (standard, "四十四", vec![("si", 0), ("shi", 1), ("si", 2)]),
            // The tokens after an expanded one move behind its last syllable.
            (
                standard,
                "四十四 六七 八",
                vec![
                    ("si", 0),
                    ("shi", 1),
                    ("si", 2),
                    ("liu", 3),
                    ("qi", 4),
                    ("ba", 5),
                ],
            ),
            (
                with_original,
                "四十 a",
                vec![("四十", 0), ("si", 0), ("shi", 1), ("a", 2)],
            ),
            // Without separate syllables nothing has to move.
            (joined, "四十四 四十", vec![("sishisi", 0), ("sishi", 1)]),
            // jieba already counts characters, so its positions stay.
            (
                jieba,
                "中文测试",
                vec![("zhong", 0), ("wen", 1), ("ce", 2), ("shi", 3)],
            ),
        ] {
            let mut analyzer = create_analyzer(params, "").unwrap();
            let mut stream = analyzer.token_stream(text);
            let mut tokens = Vec::new();
            while stream.advance() {
                let token = stream.token();
                tokens.push((token.text.clone(), token.position));
            }
            let expected: Vec<_> = expected
                .into_iter()
                .map(|(text, position)| (text.to_string(), position))
                .collect();
            assert_eq!(tokens, expected, "{text}");
        }
    }
}
