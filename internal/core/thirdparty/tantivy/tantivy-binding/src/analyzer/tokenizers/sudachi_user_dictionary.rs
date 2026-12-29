//! Compile a registered Sudachi CSV against the same verified Core snapshot
//! used by the analyzer. No caller-supplied dictionary binaries or plugins.
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, Weak};

use once_cell::sync::Lazy;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sudachi::config::Config;
use sudachi::dic::binary_loader::{BinaryDictionary, LoadedDictionary};
use sudachi::dic::build::DictBuilder;
use sudachi::dic::dictionary::JapaneseDictionary;
use sudachi::dic::storage::{Storage, SudachiDicData};
use sudachi::dic::subset::InfoSubset;
use sudachi::dic::word_id::{DictId, WordId};
use sudachi::dic::{DictionaryAccess, LexiconAccess};

use super::sudachi_tokenizer::load_system_bytes;
use crate::analyzer::options::FileResourcePathHelper;
use crate::error::{Result, TantivyBindingError};

pub(super) fn validate(value: &Value) -> Result<()> {
    let error = || {
        TantivyBindingError::InvalidArgument(
            "sudachi user_dictionary requires a remote resource_name and a .csv file_name".into(),
        )
    };
    let params = value.as_object().ok_or_else(error)?;
    if params.len() != 3 || params.get("type").and_then(Value::as_str) != Some("remote") {
        return Err(error());
    }
    let name = |key| {
        params
            .get(key)
            .and_then(Value::as_str)
            .filter(|s| {
                !s.trim().is_empty()
                    && !matches!(*s, "." | "..")
                    && !s.contains(['/', '\\', ':'])
                    && !s.chars().any(char::is_control)
            })
            .ok_or_else(error)
    };
    name("resource_name")?;
    if Path::new(name("file_name")?)
        .extension()
        .and_then(|s| s.to_str())
        != Some("csv")
    {
        return Err(error());
    }
    Ok(())
}

fn invalid_csv() -> TantivyBindingError {
    TantivyBindingError::InvalidArgument("invalid Sudachi user dictionary CSV".into())
}

// Validate the compiler's resolved entries, so headers, escaped text and
// references to either dictionary all go through the same checks.
fn validate_entries<'a>(system: LoadedDictionary<'a>, bytes: &'a [u8]) -> Result<()> {
    let user = BinaryDictionary::load_user(bytes).map_err(|_| invalid_csv())?;
    // Sudachi appends non-indexed, reference-only rows after the trie entries.
    let count = user.description.num_indexed_entries() as usize;
    if count == 0 {
        return Err(invalid_csv());
    }
    let entries: Vec<_> = user
        .lexicon
        .word_id_table
        .all_entries()
        .take(count)
        .collect();
    let dict = system.merge_dictionary(user).map_err(|_| invalid_csv())?;
    let matrix = dict.grammar().conn_matrix();
    let lexicon = dict.lexicon();
    for entry in entries {
        let id = WordId::from_parts(DictId::new(1), entry);
        let (left, right, _) = lexicon
            .get_word_param_checked(id)
            .map_err(|_| invalid_csv())?;
        // The lattice looks up cost(previous.right_id, next.left_id).
        if left < 0
            || right < 0
            || right as usize >= matrix.num_left()
            || left as usize >= matrix.num_right()
        {
            return Err(TantivyBindingError::InvalidArgument(
                "invalid Sudachi user dictionary connection ID".into(),
            ));
        }
        let info = lexicon
            .get_word_info_subset(
                id,
                InfoSubset::HEADWORD | InfoSubset::SPLIT_A | InfoSubset::SPLIT_B,
            )
            .map_err(|_| invalid_csv())?;
        for split in [info.a_unit_split(), info.b_unit_split()] {
            if split.len() <= 1 {
                continue;
            }
            // The splitter advances by each component's index-form byte
            // length. Only use a headword as the source if it really is the
            // trie key for this entry, not a different spelling of it.
            let surface = lexicon
                .get_string(id, info.headword_strptr())
                .map_err(|_| invalid_csv())?;
            if !lexicon
                .lookup(surface.as_bytes(), 0)
                .any(|hit| hit.word_id == id && hit.end == surface.len())
            {
                return Err(TantivyBindingError::InvalidArgument(
                    "Sudachi split entries require identical headword and index form".into(),
                ));
            }
            let bad_split = || {
                TantivyBindingError::InvalidArgument(
                    "Sudachi user dictionary splits must cover the index form at UTF-8 boundaries"
                        .into(),
                )
            };
            let mut remaining = surface.as_str();
            for &part in split {
                let len = lexicon
                    .get_word_info_subset(part, InfoSubset::INDEX_FORM_LENGTH)
                    .map_err(|_| bad_split())?
                    .index_form_length();
                remaining = remaining
                    .get(len..)
                    .filter(|_| len > 0)
                    .ok_or_else(bad_split)?;
            }
            if !remaining.is_empty() {
                return Err(bad_split());
            }
        }
    }
    Ok(())
}

fn compile(system: &[u8], csv: Vec<u8>) -> Result<Vec<u8>> {
    let dictionary = LoadedDictionary::load_system(system).map_err(|_| {
        TantivyBindingError::InternalError("failed to initialize SudachiDict Core".into())
    })?;
    let mut builder = DictBuilder::new_user(&dictionary);
    // Upstream errors can contain original rows. Keep dictionary contents out
    // of the error returned to the caller, including unresolved references.
    if builder
        .read_lexicon(csv.as_slice())
        .map_err(|_| invalid_csv())?
        == 0
    {
        return Err(invalid_csv());
    }
    drop(csv);
    builder.resolve().map_err(|_| invalid_csv())?;
    let mut bytes = Vec::new();
    builder.compile(&mut bytes).map_err(|_| invalid_csv())?;
    drop(builder);
    validate_entries(dictionary, &bytes)?;
    Ok(bytes)
}

fn build(system: &'static [u8], csv: Vec<u8>) -> Result<Arc<JapaneseDictionary>> {
    let config = Config::new_embedded().map_err(|_| {
        TantivyBindingError::InternalError("invalid embedded Sudachi configuration".into())
    })?;
    let mut storage = SudachiDicData::new(Storage::Borrowed(system));
    // from_cfg_storage checks the system signature embedded by new_user.
    // Cloned analyzers retain the compiled data even after the file lease ends.
    storage.add_user(Storage::Owned(compile(system, csv)?));
    JapaneseDictionary::from_cfg_storage(&config, storage)
        .map(Arc::new)
        .map_err(|_| invalid_csv())
}

#[derive(Default)]
struct DictionaryCache {
    recent: Option<Arc<JapaneseDictionary>>,
    live: HashMap<[u8; 32], Weak<JapaneseDictionary>>,
}

pub(super) fn load(
    dir: &Path,
    value: &Value,
    helper: &mut FileResourcePathHelper,
) -> Result<Arc<JapaneseDictionary>> {
    validate(value)?;
    // Serialize CSV reads as well as compilation. Waiting requests should
    // not each hold a full CSV while Sudachi indexes the Core lexicon.
    static CACHE: Lazy<Mutex<DictionaryCache>> = Lazy::new(Default::default);
    let mut cache = CACHE.lock().map_err(|_| {
        TantivyBindingError::InternalError("Sudachi user dictionary cache unavailable".into())
    })?;
    // Resolve the name through the caller's schema snapshot on every build.
    // This records the ID for DDL and keeps same-name replacements isolated.
    let csv = helper.read_resource_file(value, "sudachi user_dictionary")?;
    if csv.is_empty() || csv.contains(&0) {
        return Err(invalid_csv());
    }
    let system = load_system_bytes(dir)?;
    // load_system_bytes pins the Core digest. Keep one warm dictionary and
    // reuse other live analyzers' dictionaries without extending their lives.
    let csv_digest: [u8; 32] = Sha256::digest(&csv).into();
    let dictionary = match cache.live.get(&csv_digest).and_then(Weak::upgrade) {
        Some(dict) => dict,
        None => {
            let dict = std::panic::catch_unwind(|| build(system, csv)).map_err(|_| {
                TantivyBindingError::InternalError(
                    "Sudachi user dictionary compilation failed".into(),
                )
            })??;
            cache.live.insert(csv_digest, Arc::downgrade(&dict));
            dict
        }
    };
    cache.recent = Some(dictionary.clone());
    cache.live.retain(|_, entry| entry.strong_count() > 0);
    Ok(dictionary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analyzer::tokenizers::morphology_tests::check_index_with_resources;
    use crate::analyzer::{create_analyzer, set_options, validate_analyzer};
    use serde_json::json;
    use std::path::PathBuf;
    use tantivy::tokenizer::TokenStream;

    fn reference() -> Value {
        json!({"type":"remote", "resource_name":"products", "file_name":"products.csv"})
    }

    #[test]
    fn only_registered_csv_references_are_accepted() {
        validate(&reference()).unwrap();
        for value in [
            Value::Null,
            json!("products"),
            json!({"type":"local", "path":"products.csv"}),
            json!({"type":"remote","resource_name":"products"}),
            json!({"type":"remote","resource_name":"","file_name":"products.csv"}),
            json!({"type":"remote","resource_name":"products","file_name":"products.csv","url":"https://example.org"}),
        ] {
            assert!(matches!(
                validate(&value),
                Err(TantivyBindingError::InvalidArgument(_))
            ));
        }
        for filename in [
            "", "../a.csv", "/a.csv", "a\\b.csv", "a\0.csv", "a.dic", "a.bin",
        ] {
            let mut value = reference();
            value["file_name"] = json!(filename);
            assert!(validate(&value).is_err());
        }
    }

    #[test]
    fn admission_uses_the_resource_snapshot_before_opening_files() {
        let mut helper = FileResourcePathHelper::from_json(
            r#"{"resource_map":{"products":42},"resource_file_names":{"products":"other.csv"},"validate_resource_names":true}"#,
            true,
        ).unwrap();
        let result = load(Path::new("unused"), &reference(), &mut helper);
        assert!(matches!(
            result,
            Err(TantivyBindingError::InvalidArgument(_))
        ));
        assert!(helper.get_resource_ids().is_empty());
    }

    const CSV: &str = "ミルバス東京,0,0,-20000,ミルバス東京,名詞,普通名詞,一般,*,*,*,ミルバストウキョウ,検索製品,*,A,*,*,*,*\n";

    fn tiny_system() -> Vec<u8> {
        let mut builder = DictBuilder::new_system();
        builder.read_conn(b"1 1\n0 0 0\n").unwrap();
        builder
            .read_lexicon(
                "東京,0,0,100,東京,名詞,普通名詞,一般,*,*,*,トウキョウ,東京,*,A,*,*,*,*\n"
                    .as_bytes(),
            )
            .unwrap();
        builder.resolve().unwrap();
        let mut system = Vec::new();
        builder.compile(&mut system).unwrap();
        system
    }

    #[test]
    fn compiled_user_dictionary_is_bound_to_the_system_dictionary() {
        let system = tiny_system();
        let bytes = compile(&system, CSV.as_bytes().to_vec()).unwrap();
        let user = BinaryDictionary::load_user(&bytes).unwrap();
        let core = BinaryDictionary::load_system(&system).unwrap();
        assert_eq!(user.description.reference(), core.description.signature());
        for csv in [b"".as_slice(), b"private-term,bad row", &[0xff, 0xfe]] {
            let err = compile(&system, csv.to_vec()).unwrap_err();
            assert!(matches!(err, TantivyBindingError::InvalidArgument(_)));
            assert!(!err.to_string().contains("private-term"));
        }
    }

    #[test]
    fn checks_indexed_connection_ids_and_split_boundaries() {
        let system = tiny_system();
        let check = |csv: &str| compile(&system, csv.as_bytes().to_vec());
        let row = |key: &str, word: &str, left: i16, right: i16, a: &str, b: &str| {
            format!("{key},{left},{right},100,{word},名詞,普通名詞,一般,*,*,*,ヨミ,{word},*,C,{a},{b},*,*\n")
        };
        for (left, right) in [(0, -1), (0, 1), (1, 0)] {
            assert!(matches!(
                check(&row("語", "語", left, right, "*", "*")),
                Err(TantivyBindingError::InvalidArgument(_))
            ));
        }
        // System entry 0 is 東京. The two six-byte units match exactly.
        check(&row("東京東京", "東京東京", 0, 0, "0/0", "0/0")).unwrap();
        for (key, word, a, b) in [
            ("東京", "東京", "0/0", "*"),
            ("東京東京駅", "東京東京駅", "*", "0/0"),
            ("東京大阪", "東京東京", "0/0", "*"),
        ] {
            assert!(matches!(
                check(&row(key, word, 0, 0, a, b)),
                Err(TantivyBindingError::InvalidArgument(_))
            ));
        }
        // Reference-only rows may use negative IDs. Even when the total
        // length matches, a one-byte split inside 京 must be rejected.
        let parts = row("a", "a", -1, -1, "*", "*") + &row("京", "京", -1, -1, "*", "*");
        check(&(parts.clone() + &row("a京", "a京", 0, 0, "U0/U1", "*"))).unwrap();
        let err = check(&(parts + &row("京a", "京a", 0, 0, "U0/U1", "*"))).unwrap_err();
        assert!(err.to_string().contains("UTF-8 boundaries"));
    }

    // Run serially, like morphology_native_pipeline, because the file resource
    // roots are process-global. Validation and replay use different snapshots.
    #[test]
    #[ignore = "requires SUDACHI_TEST_DICT_DIR and isolated analyzer options"]
    fn registered_dictionary_survives_resource_release_and_isolation() {
        let dict_dir = PathBuf::from(std::env::var_os("SUDACHI_TEST_DICT_DIR").unwrap());
        let root = dict_dir.parent().unwrap().parent().unwrap();
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        set_options(&json!({"default_dict_path":root,"resource_path":"/tmp"}).to_string()).unwrap();
        let namespace = dir.path().file_name().unwrap().to_str().unwrap();
        let mut info = json!({
            "resource_map":{"products":42},
            "resource_file_names":{"products":"products.csv"},
            "storage_name":namespace,
            "validate_resource_names":true
        });
        let params =
            json!({"tokenizer":{"type":"sudachi","user_dictionary":reference()}}).to_string();
        let file = dir.path().join("42/products.csv");
        std::fs::create_dir(file.parent().unwrap()).unwrap();
        std::fs::write(&file, CSV).unwrap();
        assert_eq!(
            validate_analyzer(&params, &info.to_string()).unwrap(),
            vec![42]
        );
        // Even a hit in the compiled dictionary cache must register the
        // resource ID from this validation, not the previous one.
        let replacement = dir.path().join("43/products.csv");
        std::fs::create_dir(replacement.parent().unwrap()).unwrap();
        std::fs::write(&replacement, CSV).unwrap();
        info["resource_map"]["products"] = json!(43);
        assert_eq!(
            validate_analyzer(&params, &info.to_string()).unwrap(),
            vec![43]
        );
        let acquire = |info: &Value| {
            let mut helper = FileResourcePathHelper::from_json(&info.to_string(), true).unwrap();
            load(&dict_dir, &reference(), &mut helper).unwrap()
        };
        let a = acquire(&info);
        std::fs::write(&replacement, CSV.replace("検索製品", "別名")).unwrap();
        let b = acquire(&info);
        assert!(!Arc::ptr_eq(&a, &b));
        let weak_b = Arc::downgrade(&b);
        drop(b);
        info["resource_map"]["products"] = json!(42);
        assert!(Arc::ptr_eq(&a, &acquire(&info)));
        assert!(weak_b.upgrade().is_none());
        info["resource_map"]["products"] = json!(43);
        std::fs::write(&replacement, b"").unwrap();
        assert!(matches!(
            validate_analyzer(&params, &info.to_string()),
            Err(TantivyBindingError::InvalidArgument(_))
        ));
        info["resource_map"]["products"] = json!(42);
        info.as_object_mut().unwrap().remove("resource_file_names");
        info.as_object_mut()
            .unwrap()
            .remove("validate_resource_names");
        check_index_with_resources(&params, &info.to_string(), "ミルバス東京", "ミルバス東京");
        let mut analyzer = create_analyzer(&params, &info.to_string()).unwrap().clone();
        std::fs::remove_file(&file).unwrap();
        assert!(matches!(
            create_analyzer(&params, &info.to_string()),
            Err(TantivyBindingError::IOError(_))
        ));
        let mut stream = analyzer.token_stream("ミルバス東京");
        assert!(stream.advance());
        assert_eq!(stream.token().text, "検索製品");
        assert_eq!(stream.token().offset_from, 0);
        assert_eq!(stream.token().offset_to, "ミルバス東京".len());
        assert!(!stream.advance());
        let mut plain = create_analyzer(r#"{"tokenizer":"sudachi"}"#, "").unwrap();
        let mut stream = plain.token_stream("ミルバス東京");
        assert!(stream.advance());
        assert_ne!(stream.token().text, "検索製品");
    }
}
