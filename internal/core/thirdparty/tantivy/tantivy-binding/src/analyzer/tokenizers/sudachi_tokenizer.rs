//! Japanese morphology using Sudachi.rs and verified dictionary snapshots.
use std::borrow::Cow;
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};

use once_cell::sync::{Lazy, OnceCell};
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
use super::sudachi_plugins::{ConfiguredDictionary, InputNormalization};
use super::sudachi_user_dictionary;
use crate::analyzer::options::FileResourcePathHelper;
use crate::error::{Result, TantivyBindingError};
mod options;
use options::{Form, Options};

// Works Applications, SudachiDict Core (Apache-2.0). Keep the release and
// digest in sync with scripts/prepare_sudachi.sh. This is a system dictionary,
// never a path, plugin, or JSON configuration supplied in analyzer_params.
const VERSION: &str = "20261015";
const DICT_BYTES: u64 = 202_236_003;
const DICT_SHA256: &str = "e815659f6ad6f6118725103d47d317d660276ff3a15f668f8fc123ec3c4e6646";

const MAX_CONFIGURED_BYTES: u64 = 1 << 30;

fn verified_bytes(dir: &Path, configured: bool) -> Result<Vec<u8>> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let read_error = |e: io::Error| {
        TantivyBindingError::InternalError(format!(
            "cannot read Sudachi system dictionary ({})",
            e.kind()
        ))
    };
    let file = options.open(dir.join("system.dic")).map_err(read_error)?;
    let metadata = file.metadata().map_err(read_error)?;
    let size = metadata.len();
    if !metadata.is_file()
        || !(1..=MAX_CONFIGURED_BYTES).contains(&size)
        || (!configured && size != DICT_BYTES)
    {
        return Err(TantivyBindingError::InternalError(
            "invalid Sudachi system dictionary file or size".into(),
        ));
    }
    // Keep the exact verified bytes alive. An in-place update must not change
    // the dictionary under the parser or invalidate a live mmap.
    let mut bytes = Vec::with_capacity(size as usize + 1);
    file.take(size + 1)
        .read_to_end(&mut bytes)
        .map_err(read_error)?;
    if bytes.len() as u64 != size {
        return Err(TantivyBindingError::InternalError(
            "Sudachi system dictionary size changed while reading".into(),
        ));
    }
    if configured {
        super::morphology_assets::verify_configured_file(dir, "system.dic", &bytes)?;
    } else if format!("{:x}", Sha256::digest(&bytes)) != DICT_SHA256 {
        return Err(TantivyBindingError::InternalError(
            "SudachiDict Core checksum mismatch".into(),
        ));
    }
    Ok(bytes)
}

fn verify_installation(dir: &Path, configured: bool) -> Result<()> {
    let bytes = verified_bytes(dir, configured)?;
    if configured {
        // The previous generation shipped a file with the same name but
        // a different binary format. Do not publish an unusable cache.
        std::panic::catch_unwind(|| {
            sudachi::dic::binary_loader::BinaryDictionary::load_system(&bytes).map(drop)
        })
        .ok()
        .and_then(std::result::Result::ok)
        .ok_or_else(|| {
            TantivyBindingError::InternalError(
                "incompatible Sudachi system.dic: Sudachi.rs 0.7 requires a V1 dictionary".into(),
            )
        })?;
    }
    Ok(())
}

fn system_storage(dir: &Path, configured: bool) -> Result<Storage> {
    // A configured dictionary owns its exact verified bytes. Only the pinned
    // release can share a process-lifetime snapshot across user vocabularies.
    if configured {
        return verified_bytes(dir, true).map(Storage::Owned);
    }
    static CORE: OnceCell<(PathBuf, Vec<u8>)> = OnceCell::new();
    let (root, data) =
        CORE.get_or_try_init(|| verified_bytes(dir, false).map(|bytes| (dir.to_owned(), bytes)))?;
    if root != dir {
        verified_bytes(dir, false)?;
    }
    Ok(Storage::Borrowed(data))
}

fn load_dictionary(system: Storage) -> Result<JapaneseDictionary> {
    let cfg = Config::new_embedded().map_err(|_| {
        TantivyBindingError::InternalError("invalid embedded Sudachi configuration".into())
    })?;
    JapaneseDictionary::from_cfg_storage(&cfg, SudachiDicData::new(system)).map_err(|_| {
        TantivyBindingError::InternalError("failed to initialize Sudachi system dictionary".into())
    })
}

#[derive(Hash, PartialEq, Eq)]
struct DictionaryKey {
    dir: PathBuf,
    configured: bool,
    user_digest: Option<[u8; 32]>,
}

#[derive(Default)]
pub(super) struct DictionaryCache {
    // Preserve one warm pinned dictionary. Other versions only stay alive
    // while an analyzer still owns them, even if their files are evicted.
    recent: Option<Arc<JapaneseDictionary>>,
    live: HashMap<DictionaryKey, Weak<JapaneseDictionary>>,
}

impl DictionaryCache {
    pub(super) fn get_or_build(
        &mut self,
        dir: &Path,
        configured: bool,
        user_digest: Option<[u8; 32]>,
        build: impl FnOnce(Storage) -> Result<JapaneseDictionary>,
    ) -> Result<Arc<JapaneseDictionary>> {
        let key = DictionaryKey {
            dir: dir.to_owned(),
            configured,
            user_digest,
        };
        let dictionary = match self.live.get(&key).and_then(Weak::upgrade) {
            Some(dict) => dict,
            None => {
                let system = system_storage(dir, configured)?;
                // Incompatible dictionary data must fail construction without
                // poisoning the cache or unwinding through the C interface.
                let dict = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| build(system)))
                    .map_err(|_| {
                        TantivyBindingError::InternalError(
                            "Sudachi dictionary initialization failed".into(),
                        )
                    })??;
                let dict = Arc::new(dict);
                self.live.insert(key, Arc::downgrade(&dict));
                dict
            }
        };
        if !configured {
            self.recent = Some(dictionary.clone());
        }
        self.live.retain(|_, entry| entry.strong_count() > 0);
        Ok(dictionary)
    }
}

fn dictionary(dir: &Path, configured: bool) -> Result<Arc<JapaneseDictionary>> {
    static CACHE: Lazy<Mutex<DictionaryCache>> = Lazy::new(Default::default);
    let mut cache = CACHE.lock().map_err(|_| {
        TantivyBindingError::InternalError("Sudachi dictionary cache lock poisoned".into())
    })?;
    cache.get_or_build(dir, configured, None, load_dictionary)
}

#[derive(Clone)]
pub(super) struct SudachiTokenizer {
    dict: Arc<ConfiguredDictionary>,
    mode: Mode,
    form: Form,
    pos_actions: Arc<[PosAction]>,
}

impl SudachiTokenizer {
    #[cfg(test)]
    pub(super) fn lexicon_size(&self) -> u32 {
        self.dict.inner.lexicon().size()
    }

    pub(super) fn from_json(
        params: Option<&Map<String, Value>>,
        helper: &mut FileResourcePathHelper,
    ) -> Result<Self> {
        Self::build_with_helper(params, || resource_dir("sudachi", VERSION), helper)
    }

    #[cfg(test)]
    fn build(
        params: Option<&Map<String, Value>>,
        dir: impl FnOnce() -> Result<PathBuf>,
    ) -> Result<Self> {
        let mut helper =
            FileResourcePathHelper::new(Arc::new(crate::analyzer::options::ResourceInfo::new()));
        Self::build_with_helper(params, dir, &mut helper)
    }

    fn build_with_helper(
        params: Option<&Map<String, Value>>,
        dir: impl FnOnce() -> Result<PathBuf>,
        helper: &mut FileResourcePathHelper,
    ) -> Result<Self> {
        let opts = Options::parse(params)?;
        let (dir, configured) = super::morphology_assets::SUDACHI.resolve(
            params,
            helper,
            dir,
            super::morphology_assets::extract_sudachi,
            verify_installation,
        )?;
        let inner = match opts.user_dictionary {
            Some(value) => sudachi_user_dictionary::load(&dir, configured, value, helper)?,
            None => dictionary(&dir, configured)?,
        };
        let pos_actions = pos_actions(&inner, opts.filter_pos, &opts.stop_tags)?;
        let dict = ConfiguredDictionary::new(
            inner,
            opts.input_normalization,
            opts.nfkc_exclude,
            opts.join_numeric,
            opts.normalize_numeric,
            opts.join_katakana,
        )?;
        Ok(Self {
            dict: Arc::new(dict),
            mode: opts.mode,
            form: opts.form,
            pos_actions,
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

// Keep diagnostics independent of the input and the backend's error payload.
#[derive(Debug)]
pub(super) enum ChunkError {
    InputTooLong,
    Tokenization,
    EmptySpan,
    EmptyTerm,
}

// Keep all tokens private until every chunk has succeeded. An error drops
// the entire buffer and lets MorphTokenizer apply the policy for this value.
pub(super) fn analyze_chunks(
    text: &str,
    mut analyze: impl FnMut(
        &str,
        usize,
        &mut Vec<Token>,
        usize,
    ) -> std::result::Result<usize, ChunkError>,
) -> Result<Vec<Token>> {
    let mut tokens = Vec::new();
    let mut base = 0;
    let mut position = 0;
    while base < text.len() {
        let remaining = &text[base..];
        let mut len = chunk_len(remaining);
        let checkpoint = tokens.len();
        loop {
            let chunk = &remaining[..len];
            let error = match analyze(chunk, base, &mut tokens, position) {
                Ok(next) => {
                    position = next;
                    break;
                }
                Err(error) => error,
            };
            tokens.truncate(checkpoint);
            // Normalization can expand a bounded input beyond u16::MAX.
            // Retry half the characters and leave the suffix for the next pass.
            if matches!(error, ChunkError::InputTooLong) {
                let half = chunk.chars().count() / 2;
                if half > 0 {
                    len = chunk.char_indices().nth(half).unwrap().0;
                    continue;
                }
            }
            return Err(TantivyBindingError::InternalError(format!(
                "Sudachi failed at byte {base} ({len} bytes): {error:?}"
            )));
        }
        base += len;
    }
    Ok(tokens)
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
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum PosAction {
    Skip,
    Gap,
    Emit,
}

// Resolve tag prefixes against the actual grammar once, including any user POS.
// Filtering in the indexing loop is then one lookup per morpheme.
fn pos_actions(
    dict: &JapaneseDictionary,
    filter_pos: bool,
    stop_tags: &[Vec<&str>],
) -> Result<Arc<[PosAction]>> {
    let tags = &dict.grammar().pos_list;
    let mut actions: Vec<_> = tags
        .iter()
        .map(|pos| match pos.first().map(String::as_str) {
            Some("空白") => PosAction::Skip,
            Some("補助記号" | "記号") if filter_pos => PosAction::Skip,
            Some("助詞" | "助動詞" | "接続詞" | "感動詞") if filter_pos => {
                PosAction::Gap
            }
            _ => PosAction::Emit,
        })
        .collect();
    for prefix in stop_tags {
        let mut found = false;
        for (pos, action) in tags.iter().zip(&mut actions) {
            if pos.len() >= prefix.len() && pos[..prefix.len()] == prefix[..] {
                found = true;
                if *action == PosAction::Emit {
                    *action = PosAction::Gap;
                }
            }
        }
        if !found {
            return Err(TantivyBindingError::InvalidArgument(
                "unknown sudachi stop_tags prefix".into(),
            ));
        }
    }
    Ok(actions.into())
}

impl Morphology for SudachiTokenizer {
    fn analyze(&self, text: &str) -> Result<Vec<Token>> {
        let tokenizer = StatelessTokenizer::new(self.dict.as_ref());
        analyze_chunks(text, |chunk, base, tokens, mut position| {
            let input = sudachi_input(chunk);
            let morphemes =
                tokenizer
                    .tokenize(&input, self.mode, false)
                    .map_err(|err| match err {
                        SudachiError::InputTooLong(..) => ChunkError::InputTooLong,
                        _ => ChunkError::Tokenization,
                    })?;
            let mut parts = morphemes.iter().peekable();
            while let Some(m) = parts.next() {
                let mut start = m.begin();
                let end = m.end();
                if self.form == Form::Surface && start == end {
                    continue;
                }
                let mut action = self.pos_actions[m.part_of_speech_id() as usize];
                if self.form == Form::Surface && action != PosAction::Emit {
                    // Sudachi assigns the bytes of ⑴ to "(" and gives "1" and
                    // ")" empty spans at its end. Decide once for the whole
                    // surface before filtering away the part owning the bytes.
                    while let Some(part) = parts.next_if(|p| p.end() == end && p.begin() == end) {
                        action = action.max(self.pos_actions[part.part_of_speech_id() as usize]);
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
                    start = chunk[..end]
                        .char_indices()
                        .next_back()
                        .map(|(idx, _)| idx)
                        .ok_or(ChunkError::EmptySpan)?;
                }
                let term = match self.form {
                    Form::Normalized => m
                        .normalized_form()
                        .nfkc()
                        .collect::<String>()
                        .to_lowercase(),
                    Form::Surface => chunk[start..end].to_owned(),
                    Form::Dictionary => m.dictionary_form().to_owned(),
                    Form::Reading => {
                        let reading = m.reading_form();
                        // Unknown words may not have a phonetic reading.
                        if reading.is_empty() {
                            m.dictionary_form().to_owned()
                        } else {
                            reading.to_owned()
                        }
                    }
                };
                if term.is_empty() {
                    return Err(ChunkError::EmptyTerm);
                }
                tokens.push(Token {
                    text: term,
                    offset_from: base + start,
                    offset_to: base + end,
                    position: current,
                    position_length: 1,
                });
            }
            Ok(position)
        })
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
            json!({"form":"unknown"}),
            json!({"input_normalization":"NFKD"}),
            json!({"input_normalization":"none","nfkc_exclude":["㎡"]}),
            json!({"nfkc_exclude":"㎡"}),
            json!({"nfkc_exclude":["㎡","ab"]}),
            json!({"nfkc_exclude":[null]}),
            json!({"stop_tags":"助詞"}),
            json!({"stop_tags":["名詞,"]}),
            json!({"stop_tags":[{}]}),
            json!({"join_numeric":1}),
            json!({"join_numeric":false,"normalize_numeric":true}),
            json!({"normalize_numeric":"false"}),
            json!({"join_katakana":null}),
            json!({"user_dictionary":{"type":"local","path":"word.csv"}}),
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
    fn configured_storage_owns_the_verified_snapshot() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        let file = dir.join("system.dic");
        let original = b"configured snapshot";
        std::fs::write(&file, original).unwrap();
        assert!(system_storage(dir, true).is_err());
        std::fs::write(dir.join(".system.dic.sha256"), Sha256::digest(original)).unwrap();
        assert!(verify_installation(dir, true)
            .unwrap_err()
            .to_string()
            .contains("V1 dictionary"));
        let Storage::Owned(bytes) = system_storage(dir, true).unwrap() else {
            panic!("configured dictionaries must own their bytes")
        };
        // The marker does not authorize this file as the shipped default.
        assert!(system_storage(dir, false).is_err());
        std::fs::write(&file, b"configured snapsh0t").unwrap();
        assert!(system_storage(dir, true).is_err());
        assert_eq!(bytes.as_slice(), original);

        #[cfg(unix)]
        {
            std::fs::remove_file(&file).unwrap();
            let target = dir.join("target");
            std::fs::write(&target, original).unwrap();
            std::os::unix::fs::symlink(target, &file).unwrap();
            assert!(system_storage(dir, true).is_err());
        }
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

    #[test]
    fn chunk_retry_stops_at_irreducible_input() {
        let mut attempts = Vec::new();
        let tokens = analyze_chunks("猫𠮷㍿犬", |chunk, base, tokens, position| {
            attempts.push(chunk.to_owned());
            if chunk.contains('㍿') {
                return Err(ChunkError::InputTooLong);
            }
            tokens.push(Token {
                text: chunk.to_owned(),
                offset_from: base,
                offset_to: base + chunk.len(),
                position,
                position_length: 1,
            });
            Ok(position + 1)
        });
        assert_eq!(attempts, ["猫𠮷㍿犬", "猫𠮷", "㍿犬", "㍿"]);
        let err = tokens.unwrap_err();
        assert!(err.to_string().contains("byte 7 (3 bytes)"));
        assert!(!err.to_string().contains('㍿'));
    }

    // SUDACHI_TEST_DICT_DIR=<root>/sudachi/20261015 cargo test sudachi -- --ignored
    #[test]
    #[ignore = "requires the operator-provisioned SudachiDict Core 20261015"]
    fn custom_options_share_only_dictionary_data() {
        let dir = PathBuf::from(std::env::var_os("SUDACHI_TEST_DICT_DIR").unwrap());
        let build = |params: Value| SudachiTokenizer::build(params.as_object(), || Ok(dir.clone()));
        let terms = |t: &SudachiTokenizer, s: &str| {
            t.analyze(s)
                .unwrap()
                .into_iter()
                .map(|tok| tok.text)
                .collect::<Vec<_>>()
        };

        let default = build(json!({})).unwrap();
        let units = build(json!({"nfkc_exclude":["㎡", "℃", "℉"]})).unwrap();
        assert!(Arc::ptr_eq(&default.dict.inner, &units.dict.inner));
        let text = "30㎡10万円";
        let original = terms(&default, text);
        assert_eq!(terms(&units, text), ["30", "m2", "100000", "円"]);
        assert_eq!(terms(&units, "１０万円"), terms(&units, "10万円"));
        let amount = &units.analyze(text).unwrap()[2];
        assert_eq!(&text[amount.offset_from..amount.offset_to], "10万");
        assert_eq!(terms(&units.clone(), text), terms(&units, text));
        assert_eq!(terms(&default, text), original);

        let width = build(json!({"input_normalization":"width_only"})).unwrap();
        let none = build(json!({"input_normalization":"none"})).unwrap();
        assert_eq!(
            terms(&width, "３０㎡１０万円"),
            ["30", "m2", "100000", "円"]
        );
        assert_eq!(terms(&width, "ｱｲｽｸﾘｰﾑ"), terms(&width, "アイスクリーム"));
        assert_ne!(terms(&none, "１０万円"), terms(&none, "10万円"));
        let reading = build(json!({"form":"reading"})).unwrap();
        assert_eq!(terms(&reading, "東京"), ["トウキョウ"]);
        let lemma = build(json!({"form":"dictionary"})).unwrap();
        assert_eq!(terms(&lemma, "食べた"), ["食べる"]);
        assert_eq!(terms(&lemma, "カタカナ"), ["カタカナ"]);
        assert_eq!(terms(&default, "カタカナ"), ["片仮名"]);

        let joined = build(json!({"normalize_numeric":false})).unwrap();
        let separate = build(json!({"join_numeric":false})).unwrap();
        assert_eq!(terms(&joined, "10万円"), ["10万", "円"]);
        assert_eq!(terms(&separate, "10万円"), ["1", "0", "万", "円"]);
        let katakana = build(json!({"join_katakana":false})).unwrap();
        assert_eq!(terms(&katakana, "ミルバス"), ["ミル", "バス"]);
        assert_eq!(terms(&default, "ミルバス"), ["ミルバス"]);

        let tagged = build(json!({"stop_tags":["名詞,数詞"]})).unwrap();
        assert_eq!(terms(&tagged, "10万円"), ["円"]);
        let custom = build(json!({"filter_pos":false, "stop_tags":["助詞"]})).unwrap();
        let words = custom.analyze("猫は犬。").unwrap();
        assert_eq!(
            words
                .iter()
                .map(|t| (t.text.as_str(), t.position))
                .collect::<Vec<_>>(),
            [("猫", 0), ("犬", 2), ("。", 3)]
        );
        assert!(matches!(
            build(json!({"stop_tags":["unknown"]})),
            Err(TantivyBindingError::InvalidArgument(_))
        ));
    }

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
        assert!(Arc::ptr_eq(&default.dict.inner, &c.dict.inner));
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
        // ㍿ expands to 株式会社. The rewritten text exceeds u16::MAX bytes
        // even though the original fits both hard limits.
        let text = "㍿ ".repeat(5100) + "東京";
        let tokens = default.analyze(&text).unwrap();
        assert_eq!(tokens.len(), 10_201);
        let last = tokens.last().unwrap();
        assert_eq!(last.position, 10_200);
        assert_eq!(&text[last.offset_from..last.offset_to], "東京");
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
