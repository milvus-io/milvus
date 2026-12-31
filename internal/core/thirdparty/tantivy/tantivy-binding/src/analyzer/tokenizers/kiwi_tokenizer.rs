//! In-process Kiwi 0.26.0. The native library always comes from the deployment.
//! The C interface is pinned to bab2min/Kiwi v0.26.0, include/kiwi/capi.h.
use std::ffi::{c_char, c_int, c_void, CStr, CString, OsString};
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::ptr::{self, NonNull};
use std::sync::Arc;

use libloading::Library;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tantivy::tokenizer::Token;

use super::chunks::{chunks, Limit};
use super::morphology::{resource_dir, Morphology};
use crate::analyzer::dictionary_cache::DictionaryCache;
use crate::analyzer::options::FileResourcePathHelper;
use crate::error::{Result, TantivyBindingError::InternalError};

mod options;
mod user_dictionary;
use options::Options;

const VERSION: &str = "0.26.0";
const LIB_ENV: &str = "MILVUS_KIWI_LIBRARY";

fn library_path(configured: Option<OsString>) -> PathBuf {
    match configured {
        Some(path) => path.into(),
        None => format!("/milvus/lib/libkiwi.so.{VERSION}").into(),
    }
}

// Pinned contents of the v0.26.0 CoNGram base model. Validate before calling
// the native model reader, which expects trusted, complete binary files.
pub(super) const MODEL_FILES: &[(&str, u64, &str)] = &[
    (
        "combiningRule.txt",
        3732,
        "1112352ac78802681e28b5598ad632ee499ea699f6b054132133b716bf029040",
    ),
    (
        "cong.mdl",
        92814558,
        "0e70b8a3b89d57a4322d5242b474010ec6e5885f0e4358d3a4dfa94f90c68da2",
    ),
    (
        "contraction.dict",
        521,
        "12e0e65c682d78e3aeb319b2fa1984a4c4ae9c0b2dadfd427a247ba6f2c99d14",
    ),
    (
        "default.dict",
        3090551,
        "a9dddf06a6e45cdea7b76839ca3d7ecfe25682da6240bd17e586cc3cc85129b6",
    ),
    (
        "dialect.dict",
        644,
        "bb6f0ab37dbfcc0fd33dc679121218d24725ae438f31bb362f9b24703e93cda2",
    ),
    (
        "extract.mdl",
        17370,
        "a0c92ffc051e43ae497845cdb8d4c8b9e2f359893cb55c67279c76d1d531ee17",
    ),
    (
        "multi.dict",
        12064440,
        "e9eff7712d163b214c750333a5d388ab77b50ec386ae55b360babcd24c0c3195",
    ),
    (
        "nounchr.mdl",
        9734234,
        "4b687e36836dd60dcb7addcfcf369ac082b339bab76549574ac1ce2b7ccd6836",
    ),
    (
        "sj.morph",
        8682238,
        "88c52a41fccdd2a14734f4d24cada7eea9ca9e2b940acfc37a28635c67bf7ae6",
    ),
    (
        "typo.dict",
        395,
        "aa15e48fcd32886441fc1ff9719a3109d3192e91d4b67efbd64260610d68322d",
    ),
];

fn verify_model(dir: &Path, configured: bool) -> Result<()> {
    for &(name, size, expected) in MODEL_FILES {
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let unavailable =
            |_| InternalError(format!("cannot read Kiwi {VERSION} model file {name}"));
        let mut file = options.open(dir.join(name)).map_err(unavailable)?;
        let metadata = file.metadata().map_err(unavailable)?;
        if !metadata.is_file()
            || metadata.len() == 0
            || metadata.len() > 1 << 30
            || (!configured && metadata.len() != size)
        {
            return Err(InternalError(format!(
                "invalid Kiwi {VERSION} model file {name}"
            )));
        }
        if configured {
            continue;
        }
        let mut digest = Sha256::new();
        std::io::copy(&mut file, &mut digest).map_err(unavailable)?;
        if format!("{:x}", digest.finalize()) != expected {
            return Err(InternalError(format!(
                "Kiwi {VERSION} model checksum mismatch for {name}"
            )));
        }
    }
    Ok(())
}

// kiwi_analyze_option_t is passed by value. Never invoke it until the
// loaded library has reported the expected version.
#[repr(C)]
struct AnalyzeOptions {
    match_options: c_int,
    blocklist: *mut c_void,
    open_ending: c_int,
    allowed_dialects: c_int,
    dialect_cost: f32,
    typo_transformer: *mut c_void,
    typo_threshold: f32,
}

impl Default for AnalyzeOptions {
    fn default() -> Self {
        // KIWI_MATCH_ALL includes the six web/emoji flags and Z_CODA.
        const MATCH_ALL: c_int = 0x3f | (1 << 23);
        const OOV_CHR_MODEL: c_int = 1 << 8;
        Self {
            match_options: MATCH_ALL | OOV_CHR_MODEL,
            blocklist: ptr::null_mut(),
            open_ending: 0,
            allowed_dialects: 0,
            dialect_cost: 3.0,
            typo_transformer: ptr::null_mut(),
            typo_threshold: 2.5,
        }
    }
}

type Handle = *mut c_void;
type TextFn = unsafe extern "C" fn(Handle, c_int, c_int) -> *const c_char;
type OffsetFn = unsafe extern "C" fn(Handle, c_int, c_int) -> c_int;

struct Api {
    init: unsafe extern "C" fn(*const c_char, c_int, c_int, c_int) -> Handle,
    close: unsafe extern "C" fn(Handle) -> c_int,
    analyze: unsafe extern "C" fn(Handle, *const u16, c_int, AnalyzeOptions, Handle) -> Handle,
    count: unsafe extern "C" fn(Handle, c_int) -> c_int,
    form: TextFn,
    tag: TextFn,
    position: OffsetFn,
    length: OffsetFn,
    free: unsafe extern "C" fn(Handle) -> c_int,
    clear_error: unsafe extern "C" fn(),
    _library: Library,
}

impl Api {
    fn load(path: &Path) -> Result<Self> {
        if !path.is_absolute() {
            return Err(InternalError(format!("{LIB_ENV} must be an absolute path")));
        }
        // SAFETY: trusted local installation, independent of schema input.
        // The exact C signatures above correspond to capi.h at VERSION.
        // Copied function pointers cannot outlive _library.
        unsafe {
            let lib = Library::new(path).map_err(|_| {
                InternalError(format!(
                    "cannot load Kiwi {VERSION} library, check the installation or set {LIB_ENV}"
                ))
            })?;
            macro_rules! symbol {
                ($name:literal) => {
                    *lib.get(concat!($name, "\0").as_bytes())
                        .map_err(|_| InternalError(concat!("missing Kiwi symbol ", $name).into()))?
                };
            }
            let version: unsafe extern "C" fn() -> *const c_char = symbol!("kiwi_version");
            let reported = version();
            if reported.is_null() || CStr::from_ptr(reported).to_bytes() != VERSION.as_bytes() {
                return Err(InternalError(format!(
                    "Kiwi library version must be {VERSION}"
                )));
            }
            Ok(Self {
                init: symbol!("kiwi_init"),
                close: symbol!("kiwi_close"),
                analyze: symbol!("kiwi_analyze_w"),
                count: symbol!("kiwi_res_word_num"),
                form: symbol!("kiwi_res_form"),
                tag: symbol!("kiwi_res_tag"),
                position: symbol!("kiwi_res_position"),
                length: symbol!("kiwi_res_length"),
                free: symbol!("kiwi_res_close"),
                clear_error: symbol!("kiwi_clear_error"),
                _library: lib,
            })
        }
    }

    fn failure(&self, op: &str) -> crate::error::TantivyBindingError {
        // Discard the native thread-local exception, which may contain input text.
        unsafe { (self.clear_error)() };
        InternalError(format!("Kiwi {op} failed"))
    }
}

struct Model {
    api: Api,
    handle: NonNull<c_void>,
}

// Only inputs to the native model belong here. Token filters are per analyzer.
#[derive(PartialEq, Eq)]
struct ModelKey {
    library: PathBuf,
    dir: PathBuf,
    configured: bool,
    user_digest: Option<[u8; 32]>,
}

// SAFETY: only immutable, synchronous Kiwi::analyze is exposed. Kiwi 0.26.0
// uses this same const method concurrently in Kiwi::_asyncAnalyze; scratch
// buffers and errors are thread-local. Each call owns its own kiwi_res_h.
// The handle is never reconfigured and is closed only after the last Arc.
unsafe impl Send for Model {}
unsafe impl Sync for Model {}

impl Drop for Model {
    fn drop(&mut self) {
        // SAFETY: this is the unique owner and the library is still loaded.
        unsafe { (self.api.close)(self.handle.as_ptr()) };
    }
}

struct Analysis<'a> {
    model: &'a Model,
    handle: NonNull<c_void>,
}

impl Drop for Analysis<'_> {
    fn drop(&mut self) {
        // SAFETY: every successful analyze_w returns a unique owned result.
        unsafe { (self.model.api.free)(self.handle.as_ptr()) };
    }
}

impl Analysis<'_> {
    // Borrow mutably so a subsequent call cannot invalidate this C string
    // (kiwi_res_form grows a vector of strings owned by the result).
    fn string(&mut self, get: TextFn, index: c_int) -> Result<&str> {
        // SAFETY: the handle is live, get is a result accessor from the same
        // library, and only the best analysis (index 0) is requested.
        let value = unsafe { get(self.handle.as_ptr(), 0, index) };
        if value.is_null() {
            return Err(self.model.api.failure("token access"));
        }
        // SAFETY: Kiwi returns a NUL-terminated UTF-8 string owned by this result.
        unsafe { CStr::from_ptr(value) }
            .to_str()
            .map_err(|_| InternalError("Kiwi returned invalid UTF-8".into()))
    }
}

impl Model {
    fn cached(
        library: &Path,
        dir: &Path,
        configured: bool,
        user_digest: Option<[u8; 32]>,
        load: impl FnOnce() -> Result<Self>,
    ) -> Result<Arc<Self>> {
        static CACHE: DictionaryCache<ModelKey, Model> = DictionaryCache::new();
        let key = ModelKey {
            library: library.to_owned(),
            dir: dir.to_owned(),
            configured,
            user_digest,
        };
        CACHE.get_or_load(key, load)
    }

    fn open(library: &Path, model: &Path, configured: bool) -> Result<Self> {
        let api = Api::load(library)?;
        verify_model(model, configured)?;
        let dir = CString::new(model.as_os_str().as_encoded_bytes())
            .map_err(|_| InternalError("Kiwi model path contains NUL".into()))?;
        const BUILD_DEFAULT: c_int = 15;
        // SAFETY: dir is live through init. No async workers or dialects.
        let raw = unsafe { (api.init)(dir.as_ptr(), 0, BUILD_DEFAULT, 0) };
        let handle = NonNull::new(raw).ok_or_else(|| api.failure("model initialization"))?;
        Ok(Self { api, handle })
    }
}

#[derive(Clone)]
pub(crate) struct KiwiTokenizer {
    model: Arc<Model>,
    options: Arc<Options>,
}

impl KiwiTokenizer {
    pub(crate) fn from_json(
        params: Option<&Map<String, Value>>,
        helper: &mut FileResourcePathHelper,
    ) -> Result<Self> {
        let options = Options::parse(params)?;
        let library = library_path(std::env::var_os(LIB_ENV));
        let (dir, configured) = super::morphology_assets::KIWI.resolve(
            params,
            helper,
            || resource_dir("kiwi", VERSION),
            super::morphology_assets::extract_kiwi,
        )?;
        let model = match params.and_then(|p| p.get("user_dictionary")) {
            Some(value) => user_dictionary::load(&library, &dir, configured, value, helper)?,
            None => Self::shared_model(&library, &dir, configured)?,
        };
        Ok(Self {
            model,
            options: Arc::new(options),
        })
    }

    fn shared_model(library: &Path, dir: &Path, configured: bool) -> Result<Arc<Model>> {
        Model::cached(library, dir, configured, None, || {
            Model::open(library, dir, configured)
        })
    }

    fn chunk(&self, text: &str, base: usize, pos: &mut usize, out: &mut Vec<Token>) -> Result<()> {
        // UTF-16 offsets are relative to the input, not to the emitted forms.
        // Contracted morphemes may overlap, and elided copulas can be zero-width.
        let mut units = Vec::with_capacity(text.len() + 1);
        let mut offsets = Vec::with_capacity(text.len() + 1);
        for (byte, ch) in text.char_indices() {
            offsets.push(base + byte);
            if ch.len_utf16() == 2 {
                offsets.push(usize::MAX); // no UTF-8 boundary inside a surrogate pair
            }
            // Kiwi's wide C API terminates at NUL. Preserve the suffix and
            // the coordinate system by replacing it with one separator unit.
            let ch = if ch == '\0' { ' ' } else { ch };
            units.extend_from_slice(ch.encode_utf16(&mut [0; 2]));
        }
        offsets.push(base + text.len());
        units.push(0);
        let api = &self.model.api;
        // SAFETY: units is NUL-terminated and lives through synchronous analysis.
        let raw = unsafe {
            (api.analyze)(
                self.model.handle.as_ptr(),
                units.as_ptr(),
                1,
                AnalyzeOptions {
                    match_options: self.options.match_options,
                    open_ending: self.options.open_ending.into(),
                    ..AnalyzeOptions::default()
                },
                ptr::null_mut(),
            )
        };
        let mut result = Analysis {
            model: &self.model,
            handle: NonNull::new(raw).ok_or_else(|| api.failure("analysis"))?,
        };
        // SAFETY: result owns raw and remains alive through the loop.
        let count = unsafe { (api.count)(raw, 0) };
        if count < 0 {
            return Err(api.failure("token count"));
        }
        for i in 0..count {
            if self.options.needs_tag() {
                let tag = result.string(api.tag, i)?;
                if !self.options.emit(tag) {
                    if !options::punctuation(tag) {
                        *pos += 1;
                    }
                    continue;
                }
            }
            // SAFETY: the result owns both offsets through this iteration.
            let (start, length) = unsafe { ((api.position)(raw, 0, i), (api.length)(raw, 0, i)) };
            let Some(end) = start.checked_add(length) else {
                return Err(api.failure("token offset"));
            };
            let byte = |p: c_int| {
                offsets
                    .get(p as usize)
                    .copied()
                    .filter(|b| *b != usize::MAX)
                    .ok_or_else(|| api.failure("token offset"))
            };
            if length < 0 {
                return Err(api.failure("token length"));
            }
            let offset_from = byte(start)?;
            let offset_to = byte(end)?;
            let form = if self.options.surface {
                // Kiwi can emit several morphemes for one contracted syllable.
                // Emit its surface once, and omit inferred zero-length copulas.
                if offset_from == offset_to
                    || out
                        .last()
                        .is_some_and(|t| t.offset_from == offset_from && t.offset_to == offset_to)
                {
                    continue;
                }
                &text[offset_from - base..offset_to - base]
            } else {
                result.string(api.form, i)?
            };
            if form.trim().is_empty() {
                continue;
            }
            out.push(Token {
                offset_from,
                offset_to,
                position: *pos,
                position_length: 1,
                text: form.to_owned(),
            });
            *pos += 1;
        }
        Ok(())
    }
}

impl Morphology for KiwiTokenizer {
    fn analyze(&self, text: &str) -> Result<Vec<Token>> {
        let mut out = Vec::new();
        let mut position = 0;
        let mut base = 0;
        for chunk in chunks(text, Limit::INDEX) {
            self.chunk(chunk, base, &mut position, &mut out)?;
            base += chunk.len();
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::TantivyBindingError::InvalidArgument;
    use serde_json::json;

    #[test]
    fn kiwi_parameters_are_closed() {
        assert!(Options::parse(None).unwrap().filter_pos);
        assert!(
            Options::parse(json!({"type":"kiwi"}).as_object())
                .unwrap()
                .filter_pos
        );
        assert!(
            !Options::parse(json!({"filter_pos": false}).as_object())
                .unwrap()
                .filter_pos
        );
        for parameters in [
            json!({"type":"kiwi","filter_pos":"true"}),
            json!({"type":"kiwi","model_path":"forbidden"}),
            json!({"type":"kiwi","library":"forbidden"}),
            json!({"type":"kiwi","filter_pos":null}),
            json!({"form":"dictionary"}),
            json!({"keep_tags":[]}),
            json!({"stop_tags":["NNP"],"keep_tags":["NNP"]}),
            json!({"stop_tags":[1]}),
            json!({"keep_tags":["nn"]}),
            json!({"keep_tags":["UNKNOWN"]}),
            json!({"match":["unsupported"]}),
            json!({"match":null}),
            json!({"join_affix":["prefix"]}),
            json!({"saisiot":"always"}),
            json!({"split_complex":1}),
            json!({"open_ending":"true"}),
            json!({"normalize_coda":null}),
            json!({"user_dictionary":{"type":"local","path":"/tmp/term.txt"}}),
        ] {
            assert!(matches!(
                Options::parse(parameters.as_object()),
                Err(InvalidArgument(_))
            ));
        }
    }

    #[test]
    fn kiwi_options_map_to_the_pinned_c_api() {
        let opts = Options::parse(
            json!({
                "match":["url","mention"], "join_affix":["noun_prefix","verb_suffix"],
                "split_complex":true,"z_coda":false,"normalize_coda":true,
                "compatible_jamo":true,"join_particle_yo":true,"open_ending":true,
                "saisiot":"merge"
            })
            .as_object(),
        )
        .unwrap();
        assert_eq!(
            opts.match_options,
            1 | 1 << 3
                | 1 << 8
                | 1 << 16
                | 1 << 17
                | 1 << 19
                | 1 << 22
                | 1 << 24
                | 1 << 26
                | 1 << 27
        );
        assert!(opts.open_ending);
        assert_eq!(
            Options::default().match_options,
            0x3f | (1 << 8) | (1 << 23)
        );
    }

    #[test]
    fn kiwi_library_path_defaults_to_image_location() {
        assert_eq!(
            library_path(None),
            Path::new("/milvus/lib/libkiwi.so.0.26.0")
        );
        let custom = Path::new("/opt/kiwi/libkiwi.so");
        assert_eq!(library_path(Some(custom.into())), custom);
    }

    #[test]
    fn kiwi_deployment_errors_are_internal() {
        for path in ["relative", "/missing-kiwi-installation-test/kiwi.so"] {
            assert!(
                matches!(Api::load(Path::new(path)), Err(InternalError(ref msg)) if !msg.contains(path))
            );
        }
        assert!(
            matches!(verify_model(Path::new("/missing-kiwi-installation-test"), false), Err(InternalError(ref msg)) if !msg.contains("/missing-kiwi-installation-test"))
        );
    }

    #[test]
    #[ignore = "requires MILVUS_KIWI_LIBRARY and MILVUS_KIWI_TEST_MODEL at version 0.26.0"]
    fn kiwi_native() {
        let lib = PathBuf::from(std::env::var_os(LIB_ENV).unwrap());
        let dir = PathBuf::from(std::env::var_os("MILVUS_KIWI_TEST_MODEL").unwrap());
        let make = |params: Value| KiwiTokenizer {
            model: KiwiTokenizer::shared_model(&lib, &dir, false).unwrap(),
            options: Arc::new(Options::parse(params.as_object()).unwrap()),
        };
        let filtered = make(json!({}));
        // Two FileResource IDs can point to the same release in different directories.
        // Opening B between two uses of A must not rebuild A.
        let other = tempfile::tempdir().unwrap();
        for &(name, _, _) in MODEL_FILES {
            let src = dir.join(name);
            let dst = other.path().join(name);
            std::fs::hard_link(&src, &dst)
                .or_else(|_| std::fs::copy(src, dst).map(drop))
                .unwrap();
        }
        let second = KiwiTokenizer::shared_model(&lib, other.path(), false).unwrap();
        assert!(!Arc::ptr_eq(&filtered.model, &second));
        let all = make(json!({"filter_pos":false}));
        assert!(Arc::ptr_eq(&filtered.model, &all.model));
        let terms = |params: Value, text: &str| {
            let analyzer = make(params);
            assert!(Arc::ptr_eq(&analyzer.model, &filtered.model));
            analyzer
                .analyze(text)
                .unwrap()
                .into_iter()
                .map(|token| token.text)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            terms(json!({"join_affix":["noun_prefix"]}), "비급여"),
            ["비급여"]
        );
        assert_eq!(terms(json!({"join_affix":true}), "사랑하다"), ["사랑하"]);
        assert_eq!(
            terms(json!({"split_complex":true}), "도와줬다"),
            ["돕", "주"]
        );
        assert_eq!(
            terms(json!({"saisiot":"split"}), "나뭇잎"),
            ["나무", "ᆺ", "잎"]
        );
        assert_eq!(
            terms(
                json!({"compatible_jamo":true,"filter_pos":false}),
                "기다린다"
            ),
            ["기다리", "ㄴ다"]
        );
        assert_eq!(
            terms(json!({"normalize_coda":true}), "안녕하세욬ㅋㅋ"),
            ["안녕", "하"]
        );
        assert_eq!(
            terms(json!({"match":["hashtag"]}), "@milvusdev #데이터"),
            ["milvusdev", "#데이터"]
        );
        assert_eq!(
            terms(json!({"form":"surface","filter_pos":false}), "했어요"),
            ["했", "어요"]
        );
        assert_eq!(terms(json!({"form":"surface"}), "가수다"), ["가수"]);
        let noun = make(json!({"keep_tags":["NNG","NNP"]}));
        let noun_tokens = noun.analyze("서울에서 사과를 먹었다.").unwrap();
        assert_eq!(
            noun_tokens
                .iter()
                .map(|t| (t.text.as_str(), t.position))
                .collect::<Vec<_>>(),
            [("서울", 0), ("사과", 2)]
        );
        assert_eq!(
            terms(json!({"stop_tags":["NNP"]}), "서울에서 사과를 먹었다."),
            ["사과", "먹"]
        );
        assert!(all.analyze("").unwrap().is_empty());
        assert!(all.analyze(" \n\t").unwrap().is_empty());
        let text = "😀 서울에서, 사과를 먹었다.";
        let tokens = filtered.analyze(text).unwrap();
        let actual = tokens
            .iter()
            .map(|t| {
                assert_eq!(t.position_length, 1);
                assert_eq!(t.text, &text[t.offset_from..t.offset_to]);
                (t.text.as_str(), t.position)
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, [("😀", 0), ("서울", 1), ("사과", 3), ("먹", 5)]);
        let tokens = all.analyze(text).unwrap();
        assert_eq!(tokens[3].text, ",");
        assert_eq!(tokens[4].position, 4);
        assert_eq!(tokens.last().unwrap().offset_to, text.len());
        assert_eq!(tokens.last().unwrap().text, ".");
        let elided = filtered.analyze("가수다").unwrap();
        assert_eq!(elided[1].text, "이");
        assert_eq!((elided[1].offset_from, elided[1].offset_to), (6, 6));
        let long = format!("{}😀서울\0부산", "x".repeat(65534));
        let tokens = filtered.analyze(&long).unwrap();
        assert!(tokens
            .iter()
            .all(|t| long.get(t.offset_from..t.offset_to).is_some()));
        let last = tokens.last().unwrap();
        assert_eq!(last.text, "부산");
        assert_eq!(last.offset_to, long.len());
        let digits = "7".repeat(u16::MAX as usize);
        let tokens = filtered.analyze(&digits).unwrap();
        assert!(tokens
            .iter()
            .all(|t| t.text.len() <= tantivy::tokenizer::MAX_TOKEN_LEN));
        assert_eq!(
            tokens.iter().map(|t| t.text.as_str()).collect::<String>(),
            digits
        );
        let threads = (0..4)
            .map(|_| {
                let clone = filtered.clone();
                std::thread::spawn(move || {
                    for _ in 0..32 {
                        let toks = clone.analyze("비급여 123 ABC").unwrap();
                        assert_eq!(
                            toks.iter().map(|t| t.text.as_str()).collect::<Vec<_>>(),
                            ["비", "급여", "123", "ABC"]
                        );
                    }
                })
            })
            .collect::<Vec<_>>();
        for worker in threads {
            worker.join().unwrap();
        }
    }
}
