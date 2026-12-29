use core::result::Result::Err;
use std::collections::HashSet;
use std::{borrow::Cow, sync::Arc};

use lindera::dictionary::DictionaryKind;
use lindera::mode::Mode;
use lindera::token::Token as LToken;
use tantivy::tokenizer::{Token, TokenStream, Tokenizer};

use lindera::token_filter::japanese_compound_word::JapaneseCompoundWordTokenFilter;
use lindera::token_filter::japanese_keep_tags::JapaneseKeepTagsTokenFilter;
use lindera::token_filter::japanese_stop_tags::JapaneseStopTagsTokenFilter;
use lindera::token_filter::korean_keep_tags::KoreanKeepTagsTokenFilter;
use lindera::token_filter::korean_stop_tags::KoreanStopTagsTokenFilter;
use lindera::token_filter::BoxTokenFilter as LTokenFilter;

use lindera::dictionary::{load_user_dictionary_from_csv, Dictionary, UserDictionary};
use lindera_dictionary::viterbi::Lattice;

use super::chunks::{chunks, Limit};
use crate::analyzer::dict::lindera::load_dictionary_from_kind;
use crate::analyzer::options::{
    get_lindera_download_url, get_options, FileResourcePathHelper, DEFAULT_DICT_PATH_KEY,
};
use crate::error::{Result, TantivyBindingError};
use serde_json as json;
/// Segmenter
#[derive(Clone)]
pub struct LinderaSegmenter {
    /// The segmentation mode to be used by the segmenter.
    /// This determines how the text will be split into segments.
    pub mode: Mode,

    /// The dictionary used for segmenting text. This dictionary contains the necessary
    /// data structures and algorithms to perform morphological analysis and tokenization.
    pub dictionary: Arc<Dictionary>,

    /// An optional user-defined dictionary that can be used to customize the segmentation process.
    /// If provided, this dictionary will be used in addition to the default dictionary to improve
    /// the accuracy of segmentation for specific words or phrases.
    pub user_dictionary: Option<Arc<UserDictionary>>,

    /// Characters used to split input before running the lattice.
    /// Delimiters are retained so token offsets stay aligned with the input.
    pub sentence_split_chars: Arc<[char]>,
}

const DEFAULT_SENTENCE_SPLIT_CHARS: &[char] = &['。', '、', '\n', '\t'];

impl LinderaSegmenter {
    /// Creates a new instance with the specified mode, dictionary, and optional user dictionary.
    pub fn new(
        mode: Mode,
        dictionary: Arc<Dictionary>,
        user_dictionary: Option<UserDictionary>,
        sentence_split_chars: Vec<char>,
    ) -> Self {
        Self {
            mode,
            dictionary,
            user_dictionary: user_dictionary.map(|d| Arc::new(d)),
            sentence_split_chars: sentence_split_chars.into(),
        }
    }

    pub fn segment<'a>(&'a self, text: Cow<'a, str>) -> Result<Vec<LToken<'a>>> {
        let mut tokens: Vec<LToken> = Vec::new();
        let mut lattice = Lattice::default();

        let mut position = 0_usize;
        let mut byte_position = 0_usize;

        // Each configured sentence starts with a fresh budget. With no
        // delimiters, the same bound applies to the entire input.
        let sentences = text
            .split_inclusive(|ch| self.sentence_split_chars.contains(&ch))
            .flat_map(|sentence| chunks(sentence, Limit::INDEX));
        for sentence in sentences {
            if sentence.is_empty() {
                continue;
            }

            lattice.set_text(
                &self.dictionary.prefix_dictionary,
                &self.user_dictionary.as_ref().map(|d| &d.dict),
                &self.dictionary.character_definition,
                &self.dictionary.unknown_dictionary,
                sentence,
                &self.mode,
            );
            lattice.calculate_path_costs(&self.dictionary.connection_cost_matrix, &self.mode);

            let offsets = lattice.tokens_offset();

            for i in 0..offsets.len() {
                let (byte_start, word_id) = offsets[i];
                let byte_end = if i == offsets.len() - 1 {
                    sentence.len()
                } else {
                    let (next_start, _word_id) = offsets[i + 1];
                    next_start
                };

                // retrieve token from its sentence byte positions
                let surface = &sentence[byte_start..byte_end];

                // compute the token's absolute byte positions
                let token_start = byte_position;
                byte_position += surface.len();
                let token_end = byte_position;

                // Use Cow::Owned to ensure the token data can be returned safely
                tokens.push(LToken::new(
                    Cow::Owned(surface.to_string()), // Clone the string here
                    token_start,
                    token_end,
                    position,
                    word_id,
                    &self.dictionary,
                    self.user_dictionary.as_deref(),
                ));

                position += 1;
            }
        }

        Ok(tokens)
    }
}

pub struct LinderaTokenStream<'a> {
    pub tokens: Vec<LToken<'a>>,
    pub token: &'a mut Token,
}

const DICT_KIND_KEY: &str = "dict_kind";
const FILTER_KEY: &str = "filter";
const MODE_KEY: &str = "mode";
const SENTENCE_SPLIT_CHARS_KEY: &str = "sentence_split_chars";
const USER_DICT_KEY: &str = "user_dict";

impl<'a> TokenStream for LinderaTokenStream<'a> {
    fn advance(&mut self) -> bool {
        if self.tokens.is_empty() {
            return false;
        }
        let token = self.tokens.remove(0);
        self.token.text = token.text.to_string();
        self.token.offset_from = token.byte_start;
        self.token.offset_to = token.byte_end;
        self.token.position = token.position;
        self.token.position_length = token.position_length;

        true
    }

    fn token(&self) -> &Token {
        self.token
    }

    fn token_mut(&mut self) -> &mut Token {
        self.token
    }
}

pub struct LinderaTokenizer {
    segmenter: LinderaSegmenter,
    lindera_filters: Vec<LTokenFilter>,
    token: Token,
}

impl Clone for LinderaTokenizer {
    fn clone(&self) -> Self {
        let mut token_filters: Vec<LTokenFilter> = Vec::new();
        for token_filter in self.lindera_filters.iter() {
            token_filters.push(token_filter.box_clone());
        }

        Self {
            segmenter: self.segmenter.clone(),
            lindera_filters: token_filters,
            token: self.token.clone(),
        }
    }
}

impl LinderaTokenizer {
    /// Create a new `LinderaTokenizer`.
    /// This function will create a new `LinderaTokenizer` with json parameters.
    pub fn from_json(
        params: &json::Map<String, json::Value>,
        helper: &mut FileResourcePathHelper,
    ) -> Result<LinderaTokenizer> {
        let kind: DictionaryKind = fetch_lindera_kind(params)?;
        let sentence_split_chars = get_sentence_split_chars(params)?;

        let mode = get_lindera_mode(params)?;
        let dictionary = match params.get("system_resource") {
            Some(reference) => super::morphology_assets::load_lindera(&kind, reference, helper)?,
            None => {
                let build_dir = fetch_dict_build_dir()?;
                let urls = get_lindera_download_url(kind.as_str()).unwrap_or_default();
                load_dictionary_from_kind(&kind, build_dir, urls)?
            }
        };
        let user_dictionary = fetch_lindera_user_dict(&kind, params, helper)?;
        let segmenter =
            LinderaSegmenter::new(mode, dictionary, user_dictionary, sentence_split_chars);
        let mut tokenizer = LinderaTokenizer::from_segmenter(segmenter);

        // append lindera filter
        tokenizer.append_token_filter(&kind, params)?;
        Ok(tokenizer)
    }

    /// Create a new `LinderaTokenizer`.
    /// This function will create a new `LinderaTokenizer` with the specified `lindera::segmenter::Segmenter`.
    pub fn from_segmenter(segmenter: LinderaSegmenter) -> LinderaTokenizer {
        LinderaTokenizer {
            segmenter: segmenter,
            lindera_filters: vec![],
            token: Default::default(),
        }
    }

    pub fn append_token_filter(
        &mut self,
        kind: &DictionaryKind,
        params: &json::Map<String, json::Value>,
    ) -> Result<()> {
        match params.get(FILTER_KEY) {
            Some(v) => {
                let filter_list = v.as_array().ok_or_else(|| {
                    TantivyBindingError::InvalidArgument(format!("lindera filters should be array"))
                })?;

                for filter_params in filter_list {
                    let (name, params) = fetch_lindera_token_filter_params(filter_params)?;
                    let filter = fetch_lindera_token_filter(name, kind, params)?;
                    self.lindera_filters.push(filter);
                }
            }
            _ => {}
        }

        Ok(())
    }
}

impl Tokenizer for LinderaTokenizer {
    type TokenStream<'a> = LinderaTokenStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> LinderaTokenStream<'a> {
        self.token.reset();
        // A filter may change the vector before failing. Expose tokens only
        // after segmentation and every filter have succeeded for this value.
        let tokens = super::morphology::analyze_value("Lindera", || {
            let mut tokens = self.segmenter.segment(Cow::Borrowed(text))?;
            for filter in &self.lindera_filters {
                filter.apply(&mut tokens).map_err(|_| {
                    TantivyBindingError::InternalError("Lindera token filter failed".into())
                })?;
            }
            Ok(tokens)
        });

        LinderaTokenStream {
            tokens,
            token: &mut self.token,
        }
    }
}

trait DictionaryKindParser {
    fn into_dict_kind(self) -> Result<DictionaryKind>;
}

impl DictionaryKindParser for &str {
    fn into_dict_kind(self) -> Result<DictionaryKind> {
        match self {
            "ipadic" => Ok(DictionaryKind::IPADIC),
            "ipadic-neologd" => Ok(DictionaryKind::IPADICNEologd),
            "unidic" => Ok(DictionaryKind::UniDic),
            "ko-dic" => Ok(DictionaryKind::KoDic),
            "cc-cedict" => Ok(DictionaryKind::CcCedict),
            other => Err(TantivyBindingError::InvalidArgument(format!(
                "unsupported lindera dict type: {}",
                other
            ))),
        }
    }
}

fn get_lindera_mode(params: &json::Map<String, json::Value>) -> Result<Mode> {
    match params.get(MODE_KEY) {
        Some(value) => {
            let mode_str = value.as_str().ok_or_else(|| {
                TantivyBindingError::InvalidArgument(format!(
                    "lindera tokenizer mode must be string"
                ))
            })?;
            match mode_str {
                "normal" => Ok(Mode::Normal),
                "decompose" => Ok(Mode::Decompose(Default::default())),
                _ => Err(TantivyBindingError::InvalidArgument(format!(
                    "lindera tokenizer mode must be \"normal\" or \"decompose\", got \"{}\"",
                    mode_str
                ))),
            }
        }
        _ => Ok(Mode::Normal),
    }
}

fn get_sentence_split_chars(params: &json::Map<String, json::Value>) -> Result<Vec<char>> {
    let Some(value) = params.get(SENTENCE_SPLIT_CHARS_KEY) else {
        return Ok(DEFAULT_SENTENCE_SPLIT_CHARS.to_vec());
    };

    let values = value.as_array().ok_or_else(|| {
        TantivyBindingError::InvalidArgument(
            "lindera tokenizer sentence_split_chars must be an array".to_string(),
        )
    })?;

    values
        .iter()
        .map(|value| {
            let text = value.as_str().ok_or_else(|| {
                TantivyBindingError::InvalidArgument(
                    "lindera tokenizer sentence_split_chars item must be a string".to_string(),
                )
            })?;
            let mut chars = text.chars();
            let ch = chars.next().ok_or_else(|| {
                TantivyBindingError::InvalidArgument(
                    "lindera tokenizer sentence_split_chars item must contain exactly one character"
                        .to_string(),
                )
            })?;
            if chars.next().is_some() {
                return Err(TantivyBindingError::InvalidArgument(
                    "lindera tokenizer sentence_split_chars item must contain exactly one character"
                        .to_string(),
                ));
            }
            Ok(ch)
        })
        .collect()
}

fn fetch_lindera_kind(params: &json::Map<String, json::Value>) -> Result<DictionaryKind> {
    params
        .get(DICT_KIND_KEY)
        .ok_or(TantivyBindingError::InvalidArgument(format!(
            "lindera tokenizer dict_kind must be set"
        )))?
        .as_str()
        .ok_or(TantivyBindingError::InvalidArgument(format!(
            "lindera tokenizer dict kind should be string"
        )))?
        .into_dict_kind()
}

fn fetch_lindera_user_dict(
    kind: &DictionaryKind,
    params: &json::Map<String, json::Value>,
    helper: &mut FileResourcePathHelper,
) -> Result<Option<UserDictionary>> {
    let v = match params.get(USER_DICT_KEY) {
        Some(v) => v,
        None => return Ok(None),
    };

    let path = helper.get_resource_path(v, "lindera user dict file")?;
    let ext = path.extension().and_then(|e| e.to_str());
    if !matches!(ext, Some("csv") | Some("bin")) {
        return Err(TantivyBindingError::InvalidArgument(
            "lindera user dict file extension must be csv or bin".into(),
        ));
    }
    let user_dict = match ext {
        Some("csv") if !helper.enforce_file_access => {
            load_user_dictionary_from_csv(kind.clone(), path.as_path())
        }
        Some("csv") => {
            // The CSV parser needs a path; never reopen the caller's file.
            let mut snapshot = tempfile::NamedTempFile::new()?;
            helper.with_resource_file(v, "lindera user dict file", |mut reader| {
                std::io::copy(&mut reader, &mut snapshot)?;
                Ok(())
            })?;
            load_user_dictionary_from_csv(kind.clone(), snapshot.path())
        }
        _ => {
            let bytes = helper.read_resource_file(v, "lindera user dict file")?;
            UserDictionary::load(&bytes)
        }
    }
    .map_err(|_| {
        TantivyBindingError::InvalidArgument("lindera user dictionary is invalid".into())
    })?;
    Ok(Some(user_dict))
}

fn fetch_dict_build_dir() -> Result<String> {
    get_options(DEFAULT_DICT_PATH_KEY).map_or(Ok("/var/lib/milvus/dict/lindera".to_string()), |v| {
        v.as_str()
            .ok_or(TantivyBindingError::InvalidArgument(format!(
                "dict build dir must be string"
            )))
            .map(|s| format!("{}/{}", s, "lindera").to_string())
    })
}

fn fetch_lindera_tags_from_params(
    params: &json::Map<String, json::Value>,
) -> Result<HashSet<String>> {
    params
        .get("tags")
        .ok_or_else(|| {
            TantivyBindingError::InvalidArgument(format!("lindera filter tags must be set"))
        })?
        .as_array()
        .ok_or_else(|| {
            TantivyBindingError::InvalidArgument(format!("lindera filter tags must be array"))
        })?
        .iter()
        .map(|v| {
            v.as_str()
                .ok_or_else(|| {
                    TantivyBindingError::InvalidArgument(format!(
                        "lindera filter tags must be string"
                    ))
                })
                .map(|s| s.to_string())
        })
        .collect::<Result<HashSet<String>>>()
}

fn fetch_japanese_compound_word_token_filter(
    kind: &DictionaryKind,
    params: Option<&json::Map<String, json::Value>>,
) -> Result<LTokenFilter> {
    let filter_param = params.ok_or_else(|| {
        TantivyBindingError::InvalidArgument(format!(
            "lindera japanese compound word filter must use with params"
        ))
    })?;

    let tags: HashSet<String> = fetch_lindera_tags_from_params(filter_param)?;

    let new_tag: Option<String> = filter_param
        .get("new_tag")
        .map(|v| {
            v.as_str()
                .ok_or_else(|| {
                    TantivyBindingError::InvalidArgument(format!(
                        "lindera japanese compound word filter new_tag must be string"
                    ))
                })
                .map(|s| s.to_string())
        })
        .transpose()?;
    Ok(JapaneseCompoundWordTokenFilter::new(kind.clone(), tags, new_tag).into())
}

fn fetch_japanese_keep_tags_token_filter(
    params: Option<&json::Map<String, json::Value>>,
) -> Result<LTokenFilter> {
    Ok(
        JapaneseKeepTagsTokenFilter::new(fetch_lindera_tags_from_params(params.ok_or_else(
            || {
                TantivyBindingError::InvalidArgument(format!(
                    "lindera japanese keep tags filter must use with params"
                ))
            },
        )?)?)
        .into(),
    )
}

fn fetch_japanese_stop_tags_token_filter(
    params: Option<&json::Map<String, json::Value>>,
) -> Result<LTokenFilter> {
    Ok(
        JapaneseStopTagsTokenFilter::new(fetch_lindera_tags_from_params(params.ok_or_else(
            || {
                TantivyBindingError::InvalidArgument(format!(
                    "lindera japanese stop tags filter must use with params"
                ))
            },
        )?)?)
        .into(),
    )
}

fn fetch_korean_keep_tags_token_filter(
    params: Option<&json::Map<String, json::Value>>,
) -> Result<LTokenFilter> {
    Ok(
        KoreanKeepTagsTokenFilter::new(fetch_lindera_tags_from_params(params.ok_or_else(
            || {
                TantivyBindingError::InvalidArgument(format!(
                    "lindera korean keep tags filter must use with params"
                ))
            },
        )?)?)
        .into(),
    )
}

fn fetch_korean_stop_tags_token_filter(
    params: Option<&json::Map<String, json::Value>>,
) -> Result<LTokenFilter> {
    Ok(
        KoreanStopTagsTokenFilter::new(fetch_lindera_tags_from_params(params.ok_or_else(
            || {
                TantivyBindingError::InvalidArgument(format!(
                    "lindera korean stop tags filter must use with params"
                ))
            },
        )?)?)
        .into(),
    )
}

fn fetch_lindera_token_filter_params(
    params: &json::Value,
) -> Result<(&str, Option<&json::Map<String, json::Value>>)> {
    if params.is_string() {
        return Ok((params.as_str().unwrap(), None));
    }

    let kind = params
        .as_object()
        .ok_or_else(|| {
            TantivyBindingError::InvalidArgument(format!(
                "lindera tokenizer filter params must be object"
            ))
        })?
        .get("kind")
        .ok_or_else(|| {
            TantivyBindingError::InvalidArgument(format!("lindera tokenizer filter must have type"))
        })?
        .as_str()
        .ok_or_else(|| {
            TantivyBindingError::InvalidArgument(format!(
                "lindera tokenizer filter type should be string"
            ))
        })?;

    Ok((kind, Some(params.as_object().unwrap())))
}

fn fetch_lindera_token_filter(
    type_name: &str,
    kind: &DictionaryKind,
    params: Option<&json::Map<String, json::Value>>,
) -> Result<LTokenFilter> {
    match type_name {
        "japanese_compound_word" => fetch_japanese_compound_word_token_filter(kind, params),
        "japanese_keep_tags" => fetch_japanese_keep_tags_token_filter(params),
        "japanese_stop_tags" => fetch_japanese_stop_tags_token_filter(params),
        "korean_keep_tags" => fetch_korean_keep_tags_token_filter(params),
        "korean_stop_tags" => fetch_korean_stop_tags_token_filter(params),
        _ => Err(TantivyBindingError::InvalidArgument(format!(
            "unknown lindera filter type"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::{get_sentence_split_chars, LinderaTokenizer, DEFAULT_SENTENCE_SPLIT_CHARS};
    use crate::analyzer::options::{FileResourcePathHelper, ResourceInfo};
    use serde_json as json;
    use std::io::Write;
    use std::sync::Arc;
    use tantivy::tokenizer::Tokenizer;

    fn default_helper() -> FileResourcePathHelper {
        let mut helper = FileResourcePathHelper::new(Arc::new(ResourceInfo::new()));
        helper.test_root = Some(std::env::temp_dir());
        helper
    }

    #[test]
    #[ignore = "requires MILVUS_TEST_LINDERA_ROOT with an installed IPADIC dictionary"]
    fn lindera_on_error_applies_to_live_analyzers_and_clones() {
        use super::super::morphology_tests::error_policy;
        use super::LToken;
        use crate::analyzer::set_options;
        use lindera::{error::LinderaErrorKind, token_filter::TokenFilter};
        use std::panic::{catch_unwind, AssertUnwindSafe};
        use tantivy::tokenizer::TextAnalyzer;

        #[derive(Clone)]
        struct RejectSuffix;
        impl TokenFilter for RejectSuffix {
            fn name(&self) -> &'static str {
                "reject_suffix"
            }

            fn apply(&self, tokens: &mut Vec<LToken<'_>>) -> lindera::LinderaResult<()> {
                // Leave a valid prefix in the buffer on both failure paths.
                if let Some(last) = tokens.pop() {
                    match last.text.as_ref() {
                        "大阪" => {
                            return Err(LinderaErrorKind::Token
                                .with_error(std::io::Error::other("private filter diagnostic")));
                        }
                        "京都" => panic!("injected Lindera filter panic"),
                        _ => tokens.push(last),
                    }
                }
                Ok(())
            }
        }

        let _guard = error_policy("panic");
        let root = std::path::PathBuf::from(std::env::var_os("MILVUS_TEST_LINDERA_ROOT").unwrap());
        set_options(&json::json!({"default_dict_path": root}).to_string()).unwrap();
        let params = json::json!({"type": "lindera", "dict_kind": "ipadic"});
        let mut tokenizer =
            LinderaTokenizer::from_json(params.as_object().unwrap(), &mut default_helper())
                .unwrap();
        tokenizer.lindera_filters.push(RejectSuffix.into());
        let mut analyzer = TextAnalyzer::builder(tokenizer).build();
        let mut cloned = analyzer.clone();
        let inputs = ["東京。大阪", "東京。京都"];
        for text in inputs {
            assert!(
                catch_unwind(AssertUnwindSafe(|| analyzer.token_stream(text).advance())).is_err()
            );
        }

        set_options(&json::json!({"on_error": "empty"}).to_string()).unwrap();
        for live in [&mut analyzer, &mut cloned] {
            for text in inputs {
                assert!(!live.token_stream(text).advance());
                let mut clean = live.token_stream("東京");
                assert!(clean.advance());
                assert_eq!(clean.token().text, "東京");
                assert_eq!(clean.token().position, 0);
                assert!(!clean.advance());
            }
        }
    }

    #[test]
    #[ignore = "requires MILVUS_TEST_LINDERA_ROOT with an installed IPADIC dictionary"]
    fn lindera_chunks_preserve_offsets_and_sentence_rules() {
        use super::{chunks, Limit, LinderaSegmenter};
        use lindera::dictionary::load_dictionary_from_path;

        let root = std::path::PathBuf::from(std::env::var_os("MILVUS_TEST_LINDERA_ROOT").unwrap());
        let dictionary = load_dictionary_from_path(&root.join("lindera/lindera-ipadic")).unwrap();
        let mut tokenizer = LinderaTokenizer::from_segmenter(LinderaSegmenter::new(
            lindera::mode::Mode::Normal,
            Arc::new(dictionary),
            None,
            vec![],
        ));
        assert_eq!(tokenizer.token_stream("東京").tokens[0].text, "東京");

        // IPADIC groups an uninterrupted ASCII run into one unknown word.
        // A hard cut must bound that word even with sentence_split_chars=[].
        let run = "q".repeat(tantivy::tokenizer::MAX_TOKEN_LEN + 1);
        let text = format!("東京。{run} 東京");
        let tokens = tokenizer.token_stream(&text).tokens;
        let mut offset = 0;
        for (position, token) in tokens.iter().enumerate() {
            assert_eq!(token.position, position);
            assert_eq!(token.byte_start, offset);
            assert_eq!(token.text, &text[offset..token.byte_end]);
            offset = token.byte_end;
        }
        assert_eq!(offset, text.len());
        let mut boundary = 0;
        for chunk in chunks(&text, Limit::INDEX) {
            boundary += chunk.len();
            assert!(tokens.iter().any(|t| t.byte_end == boundary));
        }

        // A custom sentence boundary takes precedence at any input length.
        tokenizer.segmenter.sentence_split_chars = Arc::from(['東']);
        for input in ["東京", text.as_str()] {
            let tokens = tokenizer.token_stream(input).tokens;
            assert_eq!(tokens[0].text, "東");
            assert_eq!(tokens[1].text, "京");
            assert_eq!(tokens.last().unwrap().text, "京");
        }

        // A whole-input hard cut would split 東京 between its two characters.
        tokenizer.segmenter.sentence_split_chars = Arc::from(['|']);
        let text = "q".repeat(tantivy::tokenizer::MAX_TOKEN_LEN - 4) + "|東京";
        let tokens = tokenizer.token_stream(&text).tokens;
        let last = tokens.last().unwrap();
        assert_eq!(last.text, "東京");
        assert_eq!(last.byte_start, text.len() - "東京".len());
        assert_eq!(last.byte_end, text.len());
    }

    #[test]
    #[cfg(feature = "lindera-ipadic")]
    fn test_independent_lindera_tokenizers_share_dictionary() {
        use tantivy::tokenizer::TokenStream;
        let params = json::json!({"type": "lindera", "dict_kind": "ipadic"});
        let mut tokenizers: Vec<_> = (0..100)
            .map(|_| {
                LinderaTokenizer::from_json(params.as_object().unwrap(), &mut default_helper())
                    .unwrap()
            })
            .collect();
        for tokenizer in &tokenizers {
            assert!(Arc::ptr_eq(
                &tokenizers[0].segmenter.dictionary,
                &tokenizer.segmenter.dictionary
            ));
        }
        let text = "東京スカイツリー";
        let dictionary = lindera::dictionary::load_dictionary_from_kind(
            lindera::dictionary::DictionaryKind::IPADIC,
        )
        .unwrap();
        let mut reference = LinderaTokenizer::from_segmenter(super::LinderaSegmenter::new(
            lindera::mode::Mode::Normal,
            Arc::new(dictionary),
            None,
            DEFAULT_SENTENCE_SPLIT_CHARS.to_vec(),
        ));
        let expected: Vec<_> = reference
            .token_stream(text)
            .tokens
            .into_iter()
            .map(|token| {
                (
                    token.text.into_owned(),
                    token.byte_start,
                    token.byte_end,
                    token.position,
                )
            })
            .collect();
        assert!(!expected.is_empty());
        for tokenizer in &mut tokenizers {
            let actual: Vec<_> = tokenizer
                .token_stream(text)
                .tokens
                .into_iter()
                .map(|token| {
                    (
                        token.text.into_owned(),
                        token.byte_start,
                        token.byte_end,
                        token.position,
                    )
                })
                .collect();
            assert_eq!(expected, actual);
        }
        let nested = json::json!({"tokenizer": {
            "type": "language_identifier",
            "analyzers": {
                "default": {"tokenizer": params},
                "Japanese": {"tokenizer": params}
            }
        }});
        for _ in 0..2 {
            let mut analyzer = crate::analyzer::create_analyzer(&nested.to_string(), "").unwrap();
            let mut actual = Vec::new();
            analyzer.token_stream(text).process(&mut |token| {
                actual.push((
                    token.text.clone(),
                    token.offset_from,
                    token.offset_to,
                    token.position,
                ));
            });
            assert_eq!(expected, actual);
        }
    }

    #[test]
    fn test_lindera_tokenizer() {
        let params = r#"{
            "type": "lindera",
            "dict_kind": "ipadic",
            "filter": [{
                "kind": "japanese_stop_tags",
                "tags": ["接続詞", "助詞", "助詞,格助詞", "助詞,連体化"]
            }]
        }"#;
        let json_param = json::from_str::<json::Map<String, json::Value>>(&params);
        assert!(json_param.is_ok());

        let mut helper = default_helper();
        let tokenizer = LinderaTokenizer::from_json(&json_param.unwrap(), &mut helper);
        assert!(tokenizer.is_ok(), "error: {}", tokenizer.err().unwrap());

        let mut binding = tokenizer.unwrap();
        let stream =
            binding.token_stream("東京スカイツリーの最寄り駅はとうきょうスカイツリー駅です");
        let mut results = Vec::<String>::new();
        for token in stream.tokens {
            results.push(token.text.to_string());
        }

        print!("test tokens :{:?}\n", results)
    }

    #[test]
    fn test_lindera_tokenizer_decompose_mode() {
        let params = r#"{
            "type": "lindera",
            "dict_kind": "ipadic",
            "mode": "decompose"
        }"#;
        let json_param = json::from_str::<json::Map<String, json::Value>>(&params);
        assert!(json_param.is_ok());

        let mut helper = default_helper();
        let tokenizer = LinderaTokenizer::from_json(&json_param.unwrap(), &mut helper);
        assert!(tokenizer.is_ok(), "error: {}", tokenizer.err().unwrap());

        let mut binding = tokenizer.unwrap();
        let stream =
            binding.token_stream("東京スカイツリーの最寄り駅はとうきょうスカイツリー駅です");
        let mut results = Vec::<String>::new();
        for token in stream.tokens {
            results.push(token.text.to_string());
        }

        print!("test decompose mode tokens :{:?}\n", results)
    }

    #[test]
    fn test_lindera_tokenizer_normal_mode_explicit() {
        let params = r#"{
            "type": "lindera",
            "dict_kind": "ipadic",
            "mode": "normal"
        }"#;
        let json_param = json::from_str::<json::Map<String, json::Value>>(&params);
        assert!(json_param.is_ok());

        let mut helper = default_helper();
        let tokenizer = LinderaTokenizer::from_json(&json_param.unwrap(), &mut helper);
        assert!(tokenizer.is_ok(), "error: {}", tokenizer.err().unwrap());

        let mut binding = tokenizer.unwrap();
        let stream =
            binding.token_stream("東京スカイツリーの最寄り駅はとうきょうスカイツリー駅です");
        let mut results = Vec::<String>::new();
        for token in stream.tokens {
            results.push(token.text.to_string());
        }

        print!("test normal mode tokens :{:?}\n", results)
    }

    #[test]
    fn test_lindera_tokenizer_invalid_mode() {
        let params = r#"{
            "type": "lindera",
            "dict_kind": "ipadic",
            "mode": "invalid"
        }"#;
        let json_param = json::from_str::<json::Map<String, json::Value>>(&params);
        assert!(json_param.is_ok());

        let mut helper = default_helper();
        let tokenizer = LinderaTokenizer::from_json(&json_param.unwrap(), &mut helper);
        assert!(tokenizer.is_err());
    }

    #[test]
    fn test_lindera_tokenizer_cc() {
        let params = r#"{
            "type": "lindera",
            "dict_kind": "cc-cedict"
        }"#;
        let json_param = json::from_str::<json::Map<String, json::Value>>(&params);
        assert!(json_param.is_ok());

        let mut helper = default_helper();
        let tokenizer = LinderaTokenizer::from_json(&json_param.unwrap(), &mut helper);
        assert!(tokenizer.is_ok(), "error: {}", tokenizer.err().unwrap());
    }

    #[test]
    fn test_lindera_tokenizer_with_local_user_dict_csv() {
        let dir = std::env::temp_dir().join("milvus_lindera_userdict_test");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("ipadic_simple_userdic.csv");
        {
            let mut f = std::fs::File::create(&path).unwrap();
            f.write_all(
                "東京スカイツリー,カスタム名詞,トウキョウスカイツリー\n\
                 東武スカイツリーライン,カスタム名詞,トウブスカイツリーライン\n\
                 とうきょうスカイツリー駅,カスタム名詞,トウキョウスカイツリーエキ\n"
                    .as_bytes(),
            )
            .unwrap();
        }

        let params = format!(
            r#"{{
                "type": "lindera",
                "dict_kind": "ipadic",
                "user_dict": {{
                    "type": "local",
                    "path": "{}"
                }}
            }}"#,
            path.to_str().unwrap()
        );
        let json_param = json::from_str::<json::Map<String, json::Value>>(&params).unwrap();

        let mut helper = default_helper();
        let tokenizer = LinderaTokenizer::from_json(&json_param, &mut helper);
        assert!(tokenizer.is_ok(), "error: {}", tokenizer.err().unwrap());

        let mut binding = tokenizer.unwrap();
        let stream =
            binding.token_stream("東京スカイツリーの最寄り駅はとうきょうスカイツリー駅です");
        let results: Vec<String> = stream.tokens.iter().map(|t| t.text.to_string()).collect();

        // user dict should merge adjacent morphemes into the custom noun.
        assert!(
            results.iter().any(|t| t == "東京スカイツリー"),
            "user dict entry not applied, tokens: {:?}",
            results
        );
        assert!(
            results.iter().any(|t| t == "とうきょうスカイツリー駅"),
            "user dict entry not applied, tokens: {:?}",
            results
        );
    }

    #[test]
    fn test_lindera_tokenizer_custom_sentence_split_chars() {
        let dir = std::env::temp_dir().join("milvus_lindera_split_chars_test");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("ipadic_userdic.csv");
        std::fs::write(&path, "結巴、分詞器,カスタム名詞,ケッパブンシキ\n").unwrap();

        let default_params = format!(
            r#"{{
                "type": "lindera",
                "dict_kind": "ipadic",
                "user_dict": {{
                    "type": "local",
                    "path": "{}"
                }}
            }}"#,
            path.to_str().unwrap()
        );
        let default_params =
            json::from_str::<json::Map<String, json::Value>>(&default_params).unwrap();
        let mut helper = default_helper();
        let mut default_tokenizer =
            LinderaTokenizer::from_json(&default_params, &mut helper).unwrap();
        let default_stream = default_tokenizer.token_stream("milvus結巴、分詞器中文測試");
        assert!(
            default_stream
                .tokens
                .iter()
                .all(|token| token.text != "結巴、分詞器"),
            "default sentence split chars should preserve existing behavior"
        );

        let custom_params = format!(
            r#"{{
                "type": "lindera",
                "dict_kind": "ipadic",
                "sentence_split_chars": ["\n", "\t"],
                "user_dict": {{
                    "type": "local",
                    "path": "{}"
                }}
            }}"#,
            path.to_str().unwrap()
        );
        let custom_params =
            json::from_str::<json::Map<String, json::Value>>(&custom_params).unwrap();

        let mut helper = default_helper();
        let tokenizer = LinderaTokenizer::from_json(&custom_params, &mut helper).unwrap();
        let mut binding = tokenizer;
        let stream = binding.token_stream("milvus結巴、分詞器中文測試");
        let results: Vec<String> = stream.tokens.iter().map(|t| t.text.to_string()).collect();

        assert!(
            results.iter().any(|t| t == "結巴、分詞器"),
            "custom sentence split chars should allow punctuation in user dict token, tokens: {:?}",
            results
        );
        let token = stream
            .tokens
            .iter()
            .find(|t| t.text == "結巴、分詞器")
            .unwrap();
        assert_eq!(token.byte_start, "milvus".len());
        assert_eq!(token.byte_end, "milvus結巴、分詞器".len());

        let no_split_params = format!(
            r#"{{
                "type": "lindera",
                "dict_kind": "ipadic",
                "sentence_split_chars": [],
                "user_dict": {{
                    "type": "local",
                    "path": "{}"
                }}
            }}"#,
            path.to_str().unwrap()
        );
        let no_split_params =
            json::from_str::<json::Map<String, json::Value>>(&no_split_params).unwrap();
        let mut helper = default_helper();
        let mut no_split_tokenizer =
            LinderaTokenizer::from_json(&no_split_params, &mut helper).unwrap();
        let no_split_stream = no_split_tokenizer.token_stream("milvus結巴、分詞器中文測試");
        assert!(
            no_split_stream
                .tokens
                .iter()
                .any(|token| token.text == "結巴、分詞器"),
            "empty sentence split chars should disable pre-splitting, tokens: {:?}",
            no_split_stream
                .tokens
                .iter()
                .map(|token| token.text.as_ref())
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_lindera_tokenizer_sentence_split_chars_validation() {
        let params = json::from_str::<json::Map<String, json::Value>>(r#"{}"#).unwrap();
        assert_eq!(
            get_sentence_split_chars(&params).unwrap(),
            DEFAULT_SENTENCE_SPLIT_CHARS
        );

        let params =
            json::from_str::<json::Map<String, json::Value>>(r#"{"sentence_split_chars":[]}"#)
                .unwrap();
        assert!(get_sentence_split_chars(&params).unwrap().is_empty());

        for params in [
            r#"{"sentence_split_chars":"。"}"#,
            r#"{"sentence_split_chars":[1]}"#,
            r#"{"sentence_split_chars":[""]}"#,
            r#"{"sentence_split_chars":["。a"]}"#,
        ] {
            let params = json::from_str::<json::Map<String, json::Value>>(params).unwrap();
            assert!(get_sentence_split_chars(&params).is_err());
        }
    }

    #[test]
    fn dictionary_snapshot_lindera_parses_and_redacts_errors() {
        use super::{fetch_lindera_user_dict, DictionaryKind};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("user.csv");
        let params = json::json!({"user_dict":{"type":"local","path":path}});
        let mut helper = default_helper();
        helper.test_root = Some(dir.path().to_path_buf());
        std::fs::write(&path, "Milvus,custom,Milvus").unwrap();
        let dictionary = fetch_lindera_user_dict(
            &DictionaryKind::IPADIC,
            params.as_object().unwrap(),
            &mut helper,
        )
        .unwrap()
        .unwrap();
        helper.enforce_file_access = false;
        let restored = fetch_lindera_user_dict(
            &DictionaryKind::IPADIC,
            params.as_object().unwrap(),
            &mut helper,
        )
        .unwrap()
        .unwrap();
        assert_eq!(restored.word_details(0), dictionary.word_details(0));
        helper.enforce_file_access = true;
        let binary_path = dir.path().join("user.bin");
        let details: Vec<String> = dictionary
            .word_details(0)
            .into_iter()
            .map(str::to_owned)
            .collect();
        lindera_dictionary::dictionary_builder::build_user_dictionary(dictionary, &binary_path)
            .unwrap();
        let binary_params = json::json!({"user_dict":{"type":"local","path":binary_path}});
        let binary = fetch_lindera_user_dict(
            &DictionaryKind::IPADIC,
            binary_params.as_object().unwrap(),
            &mut helper,
        )
        .unwrap()
        .unwrap();
        assert_eq!(binary.word_details(0), details);
        std::fs::write(&binary_path, b"\0").unwrap();
        let error = fetch_lindera_user_dict(
            &DictionaryKind::IPADIC,
            binary_params.as_object().unwrap(),
            &mut helper,
        )
        .err()
        .unwrap()
        .to_string();
        assert!(error.contains("lindera user dictionary is invalid"));
        std::fs::write(&path, "FILE_SECRET_MARKER,0,0,invalid_cost").unwrap();
        let error = match fetch_lindera_user_dict(
            &DictionaryKind::IPADIC,
            params.as_object().unwrap(),
            &mut helper,
        ) {
            Ok(_) => panic!("invalid dictionary was accepted"),
            Err(error) => error.to_string(),
        };
        assert!(error.contains("lindera user dictionary is invalid"));
        assert!(!error.contains("FILE_SECRET_MARKER"));
        helper.enforce_file_access = false;
        let error = fetch_lindera_user_dict(
            &DictionaryKind::IPADIC,
            params.as_object().unwrap(),
            &mut helper,
        )
        .err()
        .unwrap()
        .to_string();
        assert!(error.contains("lindera user dictionary is invalid"));
        assert!(!error.contains("FILE_SECRET_MARKER"));
    }

    #[test]
    fn test_lindera_tokenizer_user_dict_bad_extension() {
        let dir = std::env::temp_dir().join("milvus_lindera_userdict_test");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("user_dict.txt");
        std::fs::write(&path, "ignored").unwrap();

        let params = format!(
            r#"{{
                "type": "lindera",
                "dict_kind": "ipadic",
                "user_dict": {{
                    "type": "local",
                    "path": "{}"
                }}
            }}"#,
            path.to_str().unwrap()
        );
        let json_param = json::from_str::<json::Map<String, json::Value>>(&params).unwrap();

        let mut helper = default_helper();
        let tokenizer = LinderaTokenizer::from_json(&json_param, &mut helper);
        assert!(tokenizer.is_err());
    }

    #[test]
    fn test_lindera_tokenizer_user_dict_missing_file() {
        let params = r#"{
            "type": "lindera",
            "dict_kind": "ipadic",
            "user_dict": {
                "type": "local",
                "path": "/tmp/milvus_lindera_nonexistent_user_dict.csv"
            }
        }"#;
        let json_param = json::from_str::<json::Map<String, json::Value>>(&params).unwrap();

        let mut helper = default_helper();
        let tokenizer = LinderaTokenizer::from_json(&json_param, &mut helper);
        assert!(tokenizer.is_err());
    }
}
