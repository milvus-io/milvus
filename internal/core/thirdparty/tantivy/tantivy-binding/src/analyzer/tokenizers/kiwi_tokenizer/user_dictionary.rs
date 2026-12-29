//! Private Kiwi builders for registered UTF-8 word lists and inline terms.
use std::collections::HashSet;
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::ptr::{self, NonNull};
use std::sync::{Arc, Mutex, Weak};

use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{verify_model, Api, Handle, Model};
use crate::analyzer::options::FileResourcePathHelper;
use crate::error::{
    Result,
    TantivyBindingError::{InternalError, InvalidArgument},
};

// The builder copies terms into the native model. Bound both the input
// snapshot and the number of native entries independently of the file policy.
const MAX_BYTES: usize = 4 * 1024 * 1024;
const MAX_WORDS: usize = 65_536;
const MAX_WORD_BYTES: usize = 255;

struct Word {
    text: CString,
    pos: &'static CStr,
    score: f32,
}

fn parse<'a>(lines: impl Iterator<Item = &'a str>) -> Result<Vec<Word>> {
    let mut seen = HashSet::new();
    let mut words = Vec::new();
    let mut bytes = 0;
    for (index, line) in lines.enumerate() {
        let invalid =
            || InvalidArgument(format!("invalid Kiwi user_dictionary entry {}", index + 1));
        bytes += line.len();
        if index >= MAX_WORDS || bytes > MAX_BYTES {
            return Err(InvalidArgument(
                "Kiwi user_dictionary exceeds 4 MiB or 65536 entries".into(),
            ));
        }
        let mut columns = line.split('\t');
        let text = columns.next().ok_or_else(invalid)?;
        let pos = match columns.next() {
            None | Some("NNP") => c"NNP",
            Some("NNG") => c"NNG",
            _ => return Err(invalid()),
        };
        let score = match columns.next() {
            Some(raw) => raw.parse::<f32>().map_err(|_| invalid())?,
            None => 0.0,
        };
        if columns.next().is_some()
            || text.is_empty()
            || text.trim() != text
            || text.len() > MAX_WORD_BYTES
            || text.chars().any(char::is_control)
            || !score.is_finite()
            || !seen.insert((text, pos))
        {
            return Err(invalid());
        }
        words.push(Word {
            text: CString::new(text).map_err(|_| invalid())?,
            pos,
            score,
        });
    }
    if words.is_empty() {
        return Err(InvalidArgument(
            "Kiwi user_dictionary must contain at least one word".into(),
        ));
    }
    Ok(words)
}

fn inline(values: &[Value]) -> Result<Vec<Word>> {
    // Non-strings and multi-column rows are not inline terms.
    parse(
        values
            .iter()
            .map(|v| v.as_str().filter(|s| !s.contains('\t')).unwrap_or("")),
    )
}

pub(super) fn validate(value: &Value) -> Result<()> {
    if let Some(words) = value.as_array() {
        return inline(words).map(drop);
    }
    let invalid = || {
        InvalidArgument(
            "Kiwi user_dictionary requires an array of words or a remote .txt/.tsv file resource"
                .into(),
        )
    };
    let params = value.as_object().ok_or_else(invalid)?;
    if params.len() != 3 || params.get("type").and_then(Value::as_str) != Some("remote") {
        return Err(invalid());
    }
    for key in ["resource_name", "file_name"] {
        let name = params
            .get(key)
            .and_then(Value::as_str)
            .ok_or_else(invalid)?;
        if name.trim().is_empty()
            || name.contains(['/', '\\', ':'])
            || matches!(name, "." | "..")
            || name.chars().any(char::is_control)
            || (key == "file_name"
                && !matches!(
                    Path::new(name).extension().and_then(|s| s.to_str()),
                    Some("txt" | "tsv")
                ))
        {
            return Err(invalid());
        }
    }
    Ok(())
}

fn read(value: &Value, helper: &mut FileResourcePathHelper) -> Result<Vec<Word>> {
    if let Some(words) = value.as_array() {
        return inline(words);
    }
    validate(value)?;
    helper.with_resource_file(value, "kiwi user_dictionary", |reader| {
        let mut text = Vec::new();
        reader.take(MAX_BYTES as u64 + 1).read_to_end(&mut text)?;
        if text.len() > MAX_BYTES {
            return Err(InvalidArgument("Kiwi user_dictionary exceeds 4 MiB".into()));
        }
        let text = std::str::from_utf8(&text)
            .map_err(|_| InvalidArgument("Kiwi user_dictionary must be UTF-8".into()))?;
        parse(text.strip_prefix('\u{feff}').unwrap_or(text).lines())
    })
}

type Init = unsafe extern "C" fn(*const c_char, c_int, c_int, c_int) -> Handle;
type Add = unsafe extern "C" fn(Handle, *const c_char, *const c_char, f32) -> c_int;
type Build = unsafe extern "C" fn(Handle, Handle, f32) -> Handle;
type Close = unsafe extern "C" fn(Handle) -> c_int;

struct Builder<'a> {
    handle: NonNull<c_void>,
    close: libloading::Symbol<'a, Close>,
}

impl Drop for Builder<'_> {
    fn drop(&mut self) {
        // SAFETY: the builder has a unique owner. build() creates an independent
        // Kiwi handle and the borrowed symbol keeps the library live here.
        unsafe { (self.close)(self.handle.as_ptr()) };
    }
}

fn build(library: &Path, dir: &Path, configured: bool, words: &[Word]) -> Result<Model> {
    let api = Api::load(library)?;
    verify_model(dir, configured)?;
    let path = CString::new(dir.as_os_str().as_encoded_bytes())
        .map_err(|_| InternalError("Kiwi model path contains NUL".into()))?;
    // SAFETY: Api::load verified the 0.26.0 ABI. Resolve all symbols before
    // allocating the builder. Each string is valid through the synchronous
    // call. The resulting Model owns the library and the built handle.
    let handle = unsafe {
        let missing = |_| InternalError("missing Kiwi user dictionary builder API".into());
        let init = api
            ._library
            .get::<Init>(b"kiwi_builder_init\0")
            .map_err(missing)?;
        let add = api
            ._library
            .get::<Add>(b"kiwi_builder_add_word\0")
            .map_err(missing)?;
        let build = api
            ._library
            .get::<Build>(b"kiwi_builder_build\0")
            .map_err(missing)?;
        let close = api
            ._library
            .get::<Close>(b"kiwi_builder_close\0")
            .map_err(missing)?;
        let error = api
            ._library
            .get::<unsafe extern "C" fn() -> *const c_char>(b"kiwi_error\0")
            .map_err(missing)?;
        const BUILD_DEFAULT: c_int = 15;
        let raw = init(path.as_ptr(), 0, BUILD_DEFAULT, 0);
        let builder = Builder {
            handle: NonNull::new(raw).ok_or_else(|| api.failure("builder initialization"))?,
            close,
        };
        (api.clear_error)();
        for (i, word) in words.iter().enumerate() {
            if add(
                builder.handle.as_ptr(),
                word.text.as_ptr(),
                word.pos.as_ptr(),
                word.score,
            ) != 0
            {
                // Native duplicates return KIWIERR_FAIL without an exception.
                if error().is_null() {
                    return Err(InvalidArgument(format!(
                        "Kiwi rejected user_dictionary entry {}",
                        i + 1
                    )));
                }
                return Err(api.failure("user dictionary registration"));
            }
        }
        NonNull::new(build(builder.handle.as_ptr(), ptr::null_mut(), 2.5))
            .ok_or_else(|| api.failure("user dictionary model build"))?
    };
    Ok(Model { api, handle })
}

struct Entry {
    library: PathBuf,
    dir: PathBuf,
    digest: [u8; 32],
    model: Weak<Model>,
}

pub(super) fn load(
    library: &Path,
    dir: &Path,
    configured: bool,
    value: &Value,
    helper: &mut FileResourcePathHelper,
) -> Result<Arc<Model>> {
    // Always check the caller's file policy and bind its ID before reuse.
    let words = read(value, helper)?;
    let mut hash = Sha256::new();
    for word in &words {
        hash.update(word.text.as_bytes_with_nul());
        hash.update(word.pos.to_bytes_with_nul());
        hash.update(word.score.to_le_bytes());
    }
    let digest: [u8; 32] = hash.finalize().into();
    // Serialize expensive native builds. Retain only one idle model, and
    // reuse any other model still owned by live analyzers. Never mutate the
    // default model or put a failed/partial build into this cache.
    static CACHE: Mutex<(Vec<Entry>, Option<Arc<Model>>)> = Mutex::new((Vec::new(), None));
    let mut cache = CACHE
        .lock()
        .map_err(|_| InternalError("Kiwi user dictionary cache unavailable".into()))?;
    let (entries, recent) = &mut *cache;
    entries.retain(|entry| entry.model.strong_count() != 0);
    let hit = entries
        .iter()
        .find(|e| e.library == library && e.dir == dir && e.digest == digest)
        .and_then(|e| e.model.upgrade());
    let model = match hit {
        Some(model) => model,
        None => {
            let model = Arc::new(build(library, dir, configured, &words)?);
            entries.push(Entry {
                library: library.to_owned(),
                dir: dir.to_owned(),
                digest,
                model: Arc::downgrade(&model),
            });
            model
        }
    };
    *recent = Some(model.clone());
    Ok(model)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analyzer::tokenizers::morphology_tests::check_index_with_resources;
    use crate::analyzer::{create_analyzer, set_options, validate_analyzer};
    use serde_json::json;
    use tantivy::tokenizer::{TextAnalyzer, TokenStream};

    #[test]
    fn strictly_checks_terms_and_resource_names() {
        validate(&json!(["밀버스", "벡터 검색"])).unwrap();
        for value in [
            json!([]),
            json!("terms.txt"),
            json!([""]),
            json!([1]),
            json!(["bad\0word"]),
            json!(["abc\tNNP"]),
            json!(["same", "same"]),
            json!(["a".repeat(MAX_WORD_BYTES + 1)]),
            json!({"type":"local","path":"user.txt"}),
            json!({"type":"remote","resource_name":"ko","file_name":"../user.tsv"}),
            json!({"type":"remote","resource_name":"ko","file_name":"user.bin"}),
            json!({"type":"remote","resource_name":"ko","file_name":"user.txt","url":"x"}),
        ] {
            assert!(matches!(validate(&value), Err(InvalidArgument(_))));
        }
        for name in ["terms.tsv", "terms.txt"] {
            validate(&json!({"type":"remote","resource_name":"ko","file_name":name})).unwrap();
        }
    }

    #[test]
    fn parses_nouns_and_rejects_partial_or_ambiguous_rows() {
        let words = parse("가나다\r\n라바\tNNG\t1.25\r\n사아\tNNP".lines()).unwrap();
        assert_eq!(words[0].pos, c"NNP");
        assert_eq!(words[0].score, 0.0);
        assert_eq!(words[1].pos, c"NNG");
        assert_eq!(words[1].score, 1.25);
        for row in [
            "",
            " ",
            "a\n\nb",
            "a\0b",
            "a\t",
            "a\tZZ",
            "a\tNNP\t",
            "a\tNNP\tinf",
            "a\tNNP\tNaN",
            "a\tNNP\t1\textra",
            "a\na\tNNP",
        ] {
            assert!(matches!(parse(row.lines()), Err(InvalidArgument(_))));
        }
        let too_many = (0..=MAX_WORDS).map(|n| n.to_string()).collect::<Vec<_>>();
        assert!(matches!(
            parse(too_many.iter().map(String::as_str)),
            Err(InvalidArgument(message)) if message.contains("65536")
        ));
    }

    // This changes the same process-wide paths as morphology_native_pipeline.
    #[test]
    #[ignore = "requires MILVUS_KIWI_LIBRARY and MILVUS_KIWI_TEST_MODEL, run serially"]
    fn native_terms_are_isolated_and_the_registered_id_survives_a_cache_hit() {
        let dir = PathBuf::from(std::env::var_os("MILVUS_KIWI_TEST_MODEL").unwrap());
        let root = dir.parent().unwrap().parent().unwrap();
        let cache = tempfile::tempdir_in("/tmp").unwrap();
        set_options(&json!({"default_dict_path":root, "resource_path":"/tmp"}).to_string())
            .unwrap();
        let info = json!({
            "storage_name":cache.path().file_name().unwrap().to_str().unwrap(),
            "resource_map":{"products":73},
            "resource_file_names":{"products":"terms.tsv"},
            "validate_resource_names":true
        })
        .to_string();
        let file = cache.path().join("73/terms.tsv");
        std::fs::create_dir(file.parent().unwrap()).unwrap();
        let original = "벡터검색엔진";
        let terms = |a: &mut TextAnalyzer| {
            let mut stream = a.token_stream(original);
            let mut result = Vec::new();
            while stream.advance() {
                result.push(stream.token().text.clone());
            }
            result
        };
        let mut plain = create_analyzer(r#"{"tokenizer":"kiwi"}"#, "").unwrap();
        assert_eq!(terms(&mut plain), ["벡터", "검색", "엔진"]);
        let params =
            |v: Value| json!({"tokenizer":{"type":"kiwi","user_dictionary":v}}).to_string();
        let mut custom = create_analyzer(&params(json!([original])), "").unwrap();
        assert_eq!(terms(&mut custom), [original]);
        let resource = json!({"type":"remote","resource_name":"products","file_name":"terms.tsv"});
        let remote = params(resource.clone());
        std::fs::write(&file, format!("\u{feff}{original}\tNNP\t0\r\n")).unwrap();
        assert_eq!(validate_analyzer(&remote, &info).unwrap(), [73]);
        let lib = PathBuf::from(std::env::var_os(super::super::LIB_ENV).unwrap());
        let mut helper = FileResourcePathHelper::from_json(&info, true).unwrap();
        let from_file = load(&lib, &dir, false, &resource, &mut helper).unwrap();
        let from_list = load(&lib, &dir, false, &json!([original]), &mut helper).unwrap();
        assert!(Arc::ptr_eq(&from_file, &from_list));
        check_index_with_resources(&remote, &info, original, original);
        let mut registered = create_analyzer(&remote, &info).unwrap().clone();
        std::fs::write(&file, [0xff]).unwrap();
        assert!(matches!(
            validate_analyzer(&remote, &info),
            Err(InvalidArgument(_))
        ));
        std::fs::remove_file(&file).unwrap();
        assert_eq!(terms(&mut registered), [original]);
        assert_eq!(terms(&mut plain), ["벡터", "검색", "엔진"]);
    }
}
