//! Japanese morphology using Sudachi.rs and a pinned SudachiDict Core snapshot.
use std::borrow::Cow;
use std::fs::OpenOptions;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use sudachi::analysis::stateless_tokenizer::StatelessTokenizer;
use sudachi::analysis::{Mode, Tokenize};
use sudachi::config::Config;
use sudachi::dic::dictionary::JapaneseDictionary;
use sudachi::dic::storage::{Storage, SudachiDicData};
use sudachi::error::SudachiError;
use tantivy::tokenizer::Token;
use unicode_normalization::UnicodeNormalization;

use super::morphology::{resource_dir, Morphology};
use crate::error::{Result, TantivyBindingError};

// Works Applications, SudachiDict Core (Apache-2.0). Keep the release and
// digest in sync with scripts/prepare_sudachi.sh. This is a system dictionary,
// never a path, plugin, or JSON configuration supplied in analyzer_params.
const VERSION: &str = "20261015";
const DICT_BYTES: u64 = 202_236_003;
const DICT_SHA256: &str = "e815659f6ad6f6118725103d47d317d660276ff3a15f668f8fc123ec3c4e6646";

fn load_dictionary(dir: &Path) -> Result<JapaneseDictionary> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let read_error = |e: io::Error| {
        TantivyBindingError::InternalError(format!(
            "cannot read SudachiDict Core {VERSION} ({})",
            e.kind()
        ))
    };
    let file = options.open(dir.join("system.dic")).map_err(read_error)?;
    let metadata = file.metadata().map_err(read_error)?;
    if !metadata.is_file() || metadata.len() != DICT_BYTES {
        return Err(TantivyBindingError::InternalError(
            "invalid SudachiDict Core file or size".into(),
        ));
    }
    // Keep the exact verified bytes alive. An in-place update must not change
    // the dictionary under the parser or invalidate a live mmap.
    let mut bytes = Vec::with_capacity(DICT_BYTES as usize + 1);
    file.take(DICT_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(read_error)?;
    if format!("{:x}", Sha256::digest(&bytes)) != DICT_SHA256 {
        return Err(TantivyBindingError::InternalError(
            "SudachiDict Core checksum mismatch".into(),
        ));
    }
    let cfg = Config::new_embedded().map_err(|_| {
        TantivyBindingError::InternalError("invalid embedded Sudachi configuration".into())
    })?;
    JapaneseDictionary::from_cfg_storage(&cfg, SudachiDicData::new(Storage::Owned(bytes))).map_err(
        |_| TantivyBindingError::InternalError("failed to initialize SudachiDict Core".into()),
    )
}

fn dictionary(dir: &Path) -> Result<Arc<JapaneseDictionary>> {
    // Single-flight per process, only on analyzer creation. A failed load
    // never populates the cache, so provisioning can be retried in place.
    static CACHE: Mutex<Option<(PathBuf, Arc<JapaneseDictionary>)>> = Mutex::new(None);
    let mut cache = CACHE.lock().map_err(|_| {
        TantivyBindingError::InternalError("Sudachi dictionary cache lock poisoned".into())
    })?;
    if let Some((path, dict)) = cache.as_ref() {
        if path == dir {
            return Ok(Arc::clone(dict));
        }
    }
    let dict = Arc::new(load_dictionary(dir)?);
    *cache = Some((dir.to_owned(), Arc::clone(&dict)));
    Ok(dict)
}

#[derive(Clone)]
pub(super) struct SudachiTokenizer {
    dict: Arc<JapaneseDictionary>,
    mode: Mode,
    normalized: bool,
    filter_pos: bool,
}

impl SudachiTokenizer {
    pub(super) fn from_json(params: Option<&Map<String, Value>>) -> Result<Self> {
        Self::build(params, || resource_dir("sudachi", VERSION))
    }

    fn build(
        params: Option<&Map<String, Value>>,
        dir: impl FnOnce() -> Result<PathBuf>,
    ) -> Result<Self> {
        let mut mode = Mode::A;
        let mut normalized = true;
        let mut filter_pos = true;
        for (key, value) in params.into_iter().flatten() {
            match key.as_str() {
                "type" if value == "sudachi" => {}
                "mode" => {
                    mode = match value.as_str() {
                        Some("A") => Mode::A,
                        Some("B") => Mode::B,
                        Some("C") => Mode::C,
                        _ => {
                            return Err(TantivyBindingError::InvalidArgument(
                                "sudachi mode must be A, B or C".into(),
                            ))
                        }
                    }
                }
                "form" => {
                    normalized = match value.as_str() {
                        Some("normalized") => true,
                        Some("surface") => false,
                        _ => {
                            return Err(TantivyBindingError::InvalidArgument(
                                "sudachi form must be normalized or surface".into(),
                            ))
                        }
                    }
                }
                "filter_pos" => {
                    filter_pos = value.as_bool().ok_or_else(|| {
                        TantivyBindingError::InvalidArgument(
                            "sudachi filter_pos must be a boolean".into(),
                        )
                    })?
                }
                _ => {
                    return Err(TantivyBindingError::InvalidArgument(
                        "unsupported sudachi tokenizer parameter".into(),
                    ))
                }
            }
        }
        Ok(Self {
            dict: dictionary(&dir()?)?,
            mode,
            normalized,
            filter_pos,
        })
    }
}

// Sudachi.rs 0.7.0 limits the original input to u16::MAX / 4 * 3 bytes.
// The separate character cap bounds the lattice even for all-ASCII input.
const MAX_INPUT_BYTES: usize = 49_149;
const MAX_CHUNK_CHARS: usize = 32_768;

fn chunk_len(text: &str) -> usize {
    if text.len() <= MAX_CHUNK_CHARS {
        return text.len();
    }
    let mut end = text.len().min(MAX_INPUT_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end]
        .char_indices()
        .nth(MAX_CHUNK_CHARS)
        .map_or(end, |(offset, _)| offset)
}

// Sudachi can group these separators with adjacent punctuation or numbers.
// Map them before segmentation to spaces it recognizes, preserving both
// UTF-8 byte offsets and character counts for the original surface.
fn sudachi_input(text: &str) -> Cow<'_, str> {
    let map_space = |c| match c {
        '\u{000c}' => ' ',
        '\u{0085}' => '\u{00a0}',
        '\u{1680}' | '\u{2028}' | '\u{2029}' => '\u{3000}',
        _ => c,
    };
    if text.chars().any(|c| map_space(c) != c) {
        Cow::Owned(text.chars().map(map_space).collect())
    } else {
        Cow::Borrowed(text)
    }
}

// Ordered by precedence when several morphemes share one surface span.
// A retained part wins over a position gap, which wins over punctuation.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum PosAction {
    Skip,
    Gap,
    Emit,
}

fn pos_action(pos: &[String], filter_pos: bool) -> PosAction {
    match pos.first().map(String::as_str) {
        Some("空白") => PosAction::Skip,
        Some("補助記号" | "記号") if filter_pos => PosAction::Skip,
        Some("助詞" | "助動詞" | "接続詞" | "感動詞") if filter_pos => PosAction::Gap,
        _ => PosAction::Emit,
    }
}

impl Morphology for SudachiTokenizer {
    fn analyze(&self, text: &str) -> Result<Vec<Token>> {
        let tokenizer = StatelessTokenizer::new(self.dict.as_ref());
        let mut tokens = Vec::new();
        let mut base = 0;
        let mut position = 0;
        while base < text.len() {
            let remaining = &text[base..];
            let mut len = chunk_len(remaining);
            let input = sudachi_input(&remaining[..len]);
            let morphemes = loop {
                let chunk = &input[..len];
                match tokenizer.tokenize(chunk, self.mode, false) {
                    Ok(list) => break list,
                    // Unicode normalization can expand even a bounded input
                    // beyond u16::MAX. Retry a shorter prefix, then its suffix.
                    Err(SudachiError::InputTooLong(..)) => {
                        len = chunk
                            .char_indices()
                            .nth(chunk.chars().count() / 2)
                            .map(|(idx, _)| idx)
                            .filter(|idx| *idx > 0)
                            .ok_or_else(|| {
                                TantivyBindingError::InternalError(
                                    "Sudachi input exceeds normalization limit".into(),
                                )
                            })?;
                    }
                    Err(_) => {
                        return Err(TantivyBindingError::InternalError(
                            "Sudachi tokenization failed".into(),
                        ))
                    }
                }
            };
            let mut parts = morphemes.iter().peekable();
            while let Some(m) = parts.next() {
                let mut start = m.begin();
                let end = m.end();
                if !self.normalized && start == end {
                    continue;
                }
                let mut action = pos_action(m.part_of_speech(), self.filter_pos);
                if !self.normalized && self.filter_pos && action != PosAction::Emit {
                    // Sudachi assigns the bytes of ⑴ to "(" and gives "1" and
                    // ")" empty spans at its end. Decide once for the whole
                    // surface before filtering away the part owning the bytes.
                    while let Some(part) = parts.next_if(|p| p.end() == end && p.begin() == end) {
                        action = action.max(pos_action(part.part_of_speech(), self.filter_pos));
                    }
                }
                if action == PosAction::Skip {
                    continue;
                }
                let current = position;
                position += 1;
                if action == PosAction::Gap {
                    continue;
                }
                // Normalized terms from one expansion (㍿ → 株式 + 会社)
                // have distinct positions but share the original character.
                if start == end {
                    start = remaining[..end]
                        .char_indices()
                        .next_back()
                        .map(|(idx, _)| idx)
                        .ok_or_else(|| {
                            TantivyBindingError::InternalError(
                                "Sudachi returned an empty source span".into(),
                            )
                        })?;
                }
                let term = if self.normalized {
                    m.normalized_form()
                        .nfkc()
                        .collect::<String>()
                        .to_lowercase()
                } else {
                    remaining[start..end].to_owned()
                };
                if term.is_empty() {
                    return Err(TantivyBindingError::InternalError(
                        "Sudachi returned an empty term".into(),
                    ));
                }
                tokens.push(Token {
                    text: term,
                    offset_from: base + start,
                    offset_to: base + end,
                    position: current,
                    position_length: 1,
                });
            }
            base += len;
        }
        Ok(tokens)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rejects_untrusted_options_before_loading_resources() {
        for params in [
            json!({"mode":"D"}),
            json!({"mode":null}),
            json!({"form":"reading"}),
            json!({"filter_pos":"false"}),
            json!({"config":"sudachi.json"}),
            json!({"path":"other"}),
            json!({"dict":"user.dic"}),
            json!({"inputTextPlugin":[]}),
        ] {
            let err = SudachiTokenizer::build(params.as_object(), || panic!("unexpected I/O"));
            assert!(matches!(err, Err(TantivyBindingError::InvalidArgument(_))));
        }
    }

    #[test]
    fn missing_and_truncated_resources_are_retryable_loads() {
        let root = tempfile::tempdir().unwrap();
        let build = || SudachiTokenizer::build(None, || Ok(root.path().to_owned()));
        let Err(TantivyBindingError::InternalError(message)) = build() else {
            panic!("missing system dictionary must fail")
        };
        assert!(!message.contains(root.path().to_str().unwrap()));
        std::fs::write(root.path().join("system.dic"), b"bad dictionary").unwrap();
        let Err(TantivyBindingError::InternalError(message)) = build() else {
            panic!("unverified system dictionary must fail")
        };
        assert!(message.contains("size"));
    }

    #[test]
    fn whitespace_mapping_preserves_source_boundaries() {
        assert!(matches!(sudachi_input("注文⑴ ㍿\n"), Cow::Borrowed(_)));
        let text = "猫\u{c}\u{85}\u{1680}\u{2028}\u{2029}犬";
        let input = sudachi_input(text);
        assert_eq!(input, "猫 \u{a0}\u{3000}\u{3000}\u{3000}犬");
        assert!(text
            .char_indices()
            .map(|(i, _)| i)
            .eq(input.char_indices().map(|(i, _)| i)));
    }

    #[test]
    fn chunking_preserves_words_until_a_limit_is_reached() {
        for text in [
            "東京 ".repeat(3333) + "大阪",
            "hello ".repeat(1666) + "Milvus",
            "a".repeat(32_768),
            "字".repeat(16_383),
            "あ".repeat(10_000) + &"x".repeat(19_149),
        ] {
            assert_eq!(chunk_len(&text), text.len());
        }
        assert_eq!(chunk_len(&"a".repeat(32_769)), 32_768);
        assert_eq!(chunk_len(&("a".repeat(32_767) + "中Z")), 32_770);
        assert_eq!(chunk_len(&"é".repeat(24_575)), 49_148);
        assert_eq!(chunk_len(&"字".repeat(16_384)), 49_149);
        assert_eq!(chunk_len(&"𠮷".repeat(12_288)), 49_148);
        assert_eq!(chunk_len(&("字".repeat(16_382) + "𠮷")), 49_146);
    }

    #[test]
    fn chunking_ignores_sentence_boundaries_and_whitespace() {
        let text = "a".repeat(20_000) + "。next " + &"b".repeat(20_000);
        assert_eq!(text[..chunk_len(&text)].chars().count(), 32_768);
        let text = "a".repeat(32_764) + " Milvus";
        assert_eq!(chunk_len(&text), 32_768);
        assert_eq!(&text[chunk_len(&text)..], "vus");
        let text = "猫".repeat(16_381) + "　大阪";
        assert_eq!(chunk_len(&text), 49_149);
        assert_eq!(&text[chunk_len(&text)..], "阪");
    }

    #[test]
    fn chunking_always_makes_progress_on_utf8() {
        let input = format!("{}。{}", "𠮷".repeat(9000), "字".repeat(22000));
        let mut text = input.as_str();
        assert_eq!(chunk_len(text), 49_149);
        while !text.is_empty() {
            let n = chunk_len(text);
            assert!(n > 0 && n <= 49_149);
            assert!(text[..n].chars().count() <= 32_768);
            text = &text[n..];
        }
    }

    // SUDACHI_TEST_DICT_DIR=<root>/sudachi/20261015 cargo test sudachi -- --ignored
    #[test]
    #[ignore = "requires the operator-provisioned SudachiDict Core 20261015"]
    fn pinned_dictionary_modes_positions_and_offsets() {
        let dir = PathBuf::from(
            std::env::var_os("SUDACHI_TEST_DICT_DIR").expect("SUDACHI_TEST_DICT_DIR"),
        );
        let build = |params: Value| {
            SudachiTokenizer::build(params.as_object(), || Ok(dir.clone())).unwrap()
        };
        let default = build(json!({}));
        let terms = |t: &SudachiTokenizer, s: &str| {
            t.analyze(s)
                .unwrap()
                .into_iter()
                .map(|tok| tok.text)
                .collect::<Vec<_>>()
        };
        let sample = "選挙管理委員会";
        assert_eq!(terms(&default, sample), ["選挙", "管理", "委員", "会"]);
        assert_eq!(
            terms(&build(json!({"mode":"B"})), sample),
            ["選挙", "管理", "委員会"]
        );
        let c = build(json!({"type":"sudachi","mode":"C"}));
        assert!(Arc::ptr_eq(&default.dict, &c.dict));
        assert_eq!(terms(&c, sample), [sample]);
        assert!(default.analyze("").unwrap().is_empty());
        let words = default.analyze("👋猫 は、犬。ＡＢＣ").unwrap();
        assert_eq!(
            words
                .iter()
                .map(|t| (t.text.as_str(), t.offset_from, t.offset_to, t.position))
                .collect::<Vec<_>>(),
            [("猫", 4, 7, 0), ("犬", 14, 17, 2), ("abc", 20, 29, 3)]
        );
        let expanded = default.analyze("㍿").unwrap();
        assert_eq!(expanded.len(), 2);
        assert!(expanded
            .iter()
            .all(|t| t.offset_from == 0 && t.offset_to == 3));
        let surface = build(json!({"form":"surface","filter_pos":false}));
        assert_eq!(
            terms(&surface, "関西国際空港を歩いた。"),
            ["関西", "国際", "空港", "を", "歩い", "た", "。"]
        );
        assert_eq!(
            terms(&default, "関西国際空港を歩いた。"),
            ["関西", "国際", "空港", "歩く"]
        );
        assert_eq!(terms(&surface, "㍿ ＡＢＣ"), ["㍿", "ＡＢＣ"]);
        let filtered = build(json!({"form":"surface"}));
        let order = "注文⑴明細";
        let numbered = filtered.analyze(order).unwrap();
        assert_eq!(
            numbered
                .iter()
                .map(|t| (t.text.as_str(), t.offset_from, t.offset_to, t.position))
                .collect::<Vec<_>>(),
            [("注文", 0, 6, 0), ("⑴", 6, 9, 1), ("明細", 9, 15, 2)]
        );
        assert_eq!(terms(&default, order), ["注文", "1", "明細"]);
        assert_eq!(terms(&surface, order), ["注文", "⑴", "明細"]);
        let unfiltered = build(json!({"filter_pos":false}));
        for analyzer in [&default, &filtered, &unfiltered, &surface] {
            for separator in [
                " ", "\n", "\u{c}", "\u{85}", "\u{1680}", "\u{2028}", "\u{2029}",
            ] {
                let text = format!("猫{separator}犬");
                let tokens = analyzer.analyze(&text).unwrap();
                assert_eq!(tokens.len(), 2, "{text:?}");
                assert_eq!((tokens[0].text.as_str(), tokens[0].position), ("猫", 0));
                assert_eq!((tokens[1].text.as_str(), tokens[1].position), ("犬", 1));
                assert_eq!(&text[tokens[1].offset_from..tokens[1].offset_to], "犬");
            }
            assert!(analyzer.analyze("\u{2028}\u{2029}").unwrap().is_empty());
            assert_eq!(
                terms(analyzer, "注文\u{2028}⑴\u{2029}明細"),
                terms(analyzer, "注文 ⑴ 明細")
            );
        }
        assert_eq!(terms(&filtered, "⑴⑵、㍿"), ["⑴", "⑵", "㍿"]);
        assert_eq!(terms(&filtered, "℉"), ["℉"]);
        assert_eq!(terms(&filtered, "A㎨B"), ["A㎨", "B"]);
        let adjacent = filtered.analyze("猫は⑴⑵犬").unwrap();
        assert_eq!(
            adjacent
                .iter()
                .map(|t| (t.text.as_str(), t.position))
                .collect::<Vec<_>>(),
            [("猫", 0), ("⑴", 2), ("⑵", 3), ("犬", 4)]
        );
        let text = "猫。".repeat(8200) + "東京";
        let tokens = default.analyze(&text).unwrap();
        assert_eq!(tokens.len(), 8201);
        let last = tokens.last().unwrap();
        assert_eq!(last.position, 8200);
        assert_eq!(last.offset_to, text.len());
        assert_eq!(&text[last.offset_from..last.offset_to], "東京");
        for (text, original, normalized) in [
            ("東京 ".repeat(3333) + "大阪", "大阪", "大阪"),
            ("hello ".repeat(1666) + "Milvus", "Milvus", "milvus"),
        ] {
            let tokens = default.analyze(&text).unwrap();
            let last = tokens.last().unwrap();
            assert_eq!(last.text, normalized);
            assert_eq!(&text[last.offset_from..last.offset_to], original);
        }
    }
}
