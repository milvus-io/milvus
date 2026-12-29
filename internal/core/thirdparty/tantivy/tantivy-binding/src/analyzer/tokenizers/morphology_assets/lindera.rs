//! Build from the FileResource held by this analyzer. Explicit bindings
//! never enter the legacy HTTP or embedded-dictionary loaders.
use std::fs::{self, File};
use std::io::{self, BufReader};
use std::path::Path;
use std::sync::Arc;

use ::lindera::dictionary::{
    load_dictionary_from_path, resolve_builder, Dictionary, DictionaryKind,
};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{load_or_install, Asset};
use crate::analyzer::dict::lindera::{cached_dictionary, common};
use crate::analyzer::options::FileResourcePathHelper;
use crate::error::{Result, TantivyBindingError::InternalError};

fn archive(kind: &DictionaryKind) -> Asset {
    // Include the builder version in the cache key. The ID-scoped parent
    // distinguishes separate resources with the same original filename.
    match kind {
        DictionaryKind::CcCedict => Asset {
            kind: "lindera:cc-cedict",
            file_name: "CC-CEDICT-MeCab-0.1.0-20200409.tar.gz",
            cache_name: ".lindera-cc-cedict-0.42.4",
            bytes: 8_229_477,
            sha256: "ed3cf9e3ec8a80647f0ec783dc09dad43b8ccad2e994f5eab6ff13a41d0916c8",
        },
        DictionaryKind::IPADIC => Asset {
            kind: "lindera:ipadic",
            file_name: "mecab-ipadic-2.7.0-20070801.tar.gz",
            cache_name: ".lindera-ipadic-0.42.4",
            bytes: 12_240_922,
            sha256: "099e46e80d55e7c0d6906783aff713748e1ae90f46c5ef96ec153bbf09bf5550",
        },
        DictionaryKind::IPADICNEologd => Asset {
            kind: "lindera:ipadic-neologd",
            file_name: "mecab-ipadic-neologd-0.0.7-20200820.tar.gz",
            cache_name: ".lindera-ipadic-neologd-0.42.4",
            bytes: 83_748_006,
            sha256: "d55c02c204932858b179050554276a33364a9deffe15380ce7ac53edeb6a8ea2",
        },
        DictionaryKind::KoDic => Asset {
            kind: "lindera:ko-dic",
            file_name: "mecab-ko-dic-2.1.1-20180720.tar.gz",
            cache_name: ".lindera-ko-dic-0.42.4",
            bytes: 49_767_335,
            sha256: "702ced21c6167e9d9aebc674ab5ee54af58d4443975f2940d37d0567c020591a",
        },
        DictionaryKind::UniDic => Asset {
            kind: "lindera:unidic",
            file_name: "unidic-mecab-2.1.2.tar.gz",
            cache_name: ".lindera-unidic-0.42.4",
            bytes: 140_515_741,
            sha256: "24ac75fe4e44d973b55e65847c35fa4aec2db7a41a07b49ca125146db9fc1189",
        },
    }
}

pub(in crate::analyzer::tokenizers) fn load_lindera(
    kind: &DictionaryKind,
    reference: &Value,
    helper: &mut FileResourcePathHelper,
) -> Result<Arc<Dictionary>> {
    let asset = archive(kind);
    // Bind before looking in the cache so validation always records the ID.
    let bound = asset.bind(reference, helper)?;
    let key = (kind.as_str().to_owned(), Some(bound.dir.clone()));
    cached_dictionary(key, || {
        load_or_install(&bound.dir, load_built, |stage| {
            let input = tempfile::tempdir_in(stage)?;
            let file = bound.snapshot(stage)?;
            let root = bound
                .source
                .file_name()
                .and_then(|s| s.to_str())
                .and_then(|s| s.strip_suffix(".tar.gz"))
                .ok_or_else(|| InternalError("invalid Lindera archive name".into()))?;
            unpack_sources(file, root, input.path())?;
            // An administrator-supplied version can still be incompatible
            // with the builder, which indexes some definition fields directly.
            std::panic::catch_unwind(|| {
                resolve_builder(kind.clone())
                    .and_then(|builder| builder.build_dictionary(input.path(), stage))
            })
            .ok()
            .and_then(std::result::Result::ok)
            .ok_or_else(|| {
                InternalError(format!("cannot build Lindera {} dictionary", kind.as_str()))
            })?;
            fs::write(stage.join("built.sha256"), built_digest(stage)?)?;
            Ok(())
        })
    })
}

// The parser defers reads of some binary tables until tokenization. Detect
// truncated or damaged files before they can reach the first query.
fn built_digest(dir: &Path) -> io::Result<[u8; 32]> {
    let mut digest = Sha256::new();
    for name in [
        common::CHAR_DEFINITION_DATA,
        common::CONNECTION_DATA,
        common::DA_DATA,
        common::VALS_DATA,
        common::UNKNOWN_DATA,
        common::WORDS_IDX_DATA,
        common::WORDS_DATA,
    ] {
        let path = dir.join(name);
        let metadata = path.symlink_metadata()?;
        if !metadata.is_file() || metadata.len() == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid Lindera table",
            ));
        }
        digest.update(metadata.len().to_le_bytes());
        io::copy(&mut File::open(path)?, &mut digest)?;
    }
    Ok(digest.finalize().into())
}

fn load_built(dir: &Path) -> Result<Dictionary> {
    if fs::read(dir.join("built.sha256"))? != built_digest(dir)? {
        return Err(InternalError(
            "corrupt built Lindera system_resource".into(),
        ));
    }
    // Some binary parsers assume complete input. A damaged cache must
    // fail construction without unwinding across the native boundary.
    std::panic::catch_unwind(|| load_dictionary_from_path(dir))
        .ok()
        .and_then(std::result::Result::ok)
        .ok_or_else(|| InternalError("cannot load built Lindera system_resource".into()))
}

// The verified tarballs contain a single top-level directory. Select only
// builder inputs directly under it. In particular, KO-DIC includes separate
// user dictionary examples that must never join the system vocabulary.
fn unpack_sources(file: File, root: &str, dir: &Path) -> io::Result<()> {
    let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(BufReader::new(file)));
    for entry in archive.entries()? {
        let mut entry = entry?;
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let path = entry.path()?;
        if path.parent() != Some(Path::new(root)) {
            continue;
        }
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if name.ends_with(".csv") || matches!(name, "char.def" | "unk.def" | "matrix.def") {
            let mut out = File::create_new(dir.join(name))?;
            io::copy(&mut entry, &mut out)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analyzer::tokenizers::morphology_tests::check_index_with_resources;
    use crate::analyzer::{create_analyzer, set_options, validate_analyzer};
    use serde_json::json;
    use std::io::Seek;
    use std::path::PathBuf;

    #[test]
    fn lindera_system_resource_is_specific_to_dictionary_kind() {
        for kind in DictionaryKind::variants() {
            let asset = archive(&kind);
            let params = |reference: Value| {
                json!({"tokenizer":{
                    "type":"lindera","dict_kind":kind.as_str(),"system_resource":reference
                }})
                .to_string()
            };
            let extra = json!({"resource_map":{"base":7},
                "resource_file_names":{"base":"wrong.tar.gz"},"validate_resource_names":true})
            .to_string();
            for value in [
                json!(null),
                json!({"type":"local","path":asset.file_name}),
                json!({"type":"remote","resource_name":"base","file_name":"other.tar.gz"}),
                json!({"type":"remote","resource_name":"base"}),
                json!({"type":"remote","resource_name":"missing"}),
            ] {
                let err = validate_analyzer(&params(value), &extra).unwrap_err();
                assert!(matches!(
                    err,
                    crate::error::TantivyBindingError::InvalidArgument(_)
                ));
            }
        }
    }

    #[test]
    fn lindera_extraction_only_uses_the_expected_builder_inputs() {
        use flate2::{write::GzEncoder, Compression};
        let mut tar = tar::Builder::new(GzEncoder::new(
            tempfile::tempfile().unwrap(),
            Compression::fast(),
        ));
        for member in [
            "dic/char.def",
            "dic/matrix.def",
            "dic/unk.def",
            "dic/main.csv",
            "dic/extra.csv",
            "dic/user-dic/main.csv",
            "other/words.csv",
            "dic/README",
        ] {
            let mut header = tar::Header::new_gnu();
            header.set_size(1);
            header.set_mode(0o644);
            header.set_cksum();
            tar.append_data(&mut header, member, &b"x"[..]).unwrap();
        }
        let mut file = tar.into_inner().unwrap().finish().unwrap();
        file.rewind().unwrap();
        let dst = tempfile::tempdir().unwrap();
        unpack_sources(file, "dic", dst.path()).unwrap();
        let mut names: Vec<_> = fs::read_dir(dst.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        names.sort();
        assert_eq!(
            names,
            ["char.def", "extra.csv", "main.csv", "matrix.def", "unk.def"]
        );
    }

    // These tests change the process-wide resource path. Run serially with
    // original source archives and networking disabled.
    fn exercise(kind: DictionaryKind, text: &str) {
        let archives = PathBuf::from(std::env::var_os("MILVUS_TEST_ASSET_ARCHIVES").unwrap());
        let asset = archive(&kind);
        let cache = tempfile::tempdir().unwrap();
        let root = cache.path().canonicalize().unwrap();
        let parent = root.join("analyzer-demand");
        let dir = parent.join("21");
        fs::create_dir_all(&dir).unwrap();
        set_options(
            &json!({"resource_path":root,"default_dict_path":root.join("unused")}).to_string(),
        )
        .unwrap();
        let params = json!({"tokenizer":{"type":"lindera", "dict_kind":kind.as_str(),
            "mode":"decompose","system_resource":{"type":"remote","resource_name":"base"}
        }});
        let binding = |id| {
            json!({"storage_name":"analyzer-demand",
            "resource_map":{"base":id,"custom":22},
            "resource_file_names":{"base":asset.file_name,"custom":"terms.csv"},
            "validate_resource_names":true})
            .to_string()
        };
        let info = binding(21);
        let cfg = params.to_string();
        let archive = dir.join(asset.file_name);
        let built = dir.join(asset.cache_name);
        fs::write(&archive, b"invalid").unwrap();
        assert!(validate_analyzer(&cfg, &info).is_err());
        assert!(!built.exists());
        fs::remove_file(&archive).unwrap();
        let source = archives.join(asset.file_name);
        fs::hard_link(&source, &archive)
            .or_else(|_| fs::copy(&source, &archive).map(drop))
            .unwrap();
        let mut analyzer = create_analyzer(&cfg, &info).unwrap();
        assert!(built.join("dict.da").is_file());
        assert!(!root.join("unused").exists());
        let mut terms = vec![];
        analyzer
            .token_stream(text)
            .process(&mut |t| terms.push(t.text.clone()));
        assert!(!terms.is_empty());
        assert_eq!(validate_analyzer(&cfg, &info).unwrap(), vec![21]);
        assert!(validate_analyzer(&cfg, &binding(99)).is_err());
        if matches!(kind, DictionaryKind::IPADIC) {
            // Live consumers share a dictionary. Admission must still check
            // that a new consumer can recover from the registered source.
            let load = || {
                let mut helper = FileResourcePathHelper::from_json(&info, false).unwrap();
                let dict =
                    load_lindera(&kind, &params["tokenizer"]["system_resource"], &mut helper)
                        .unwrap();
                assert_eq!(helper.get_resource_ids(), vec![21]);
                dict
            };
            assert!(Arc::ptr_eq(&load(), &load()));
            let moved = parent.join("evicted");
            fs::rename(&dir, &moved).unwrap();
            assert!(validate_analyzer(&cfg, &info).is_err());
            fs::rename(&moved, &dir).unwrap();
            let mut custom = params;
            custom["tokenizer"]["user_dict"] =
                json!({"type":"remote","resource_name":"custom","file_name":"terms.csv"});
            fs::create_dir_all(parent.join("22")).unwrap();
            fs::write(
                parent.join("22/terms.csv"),
                "東京スカイツリー,カスタム名詞,トウキョウスカイツリー\n",
            )
            .unwrap();
            let mut ids = validate_analyzer(&custom.to_string(), &info).unwrap();
            ids.sort_unstable();
            assert_eq!(ids, vec![21, 22]);
        }
        drop(analyzer);
        check_index_with_resources(&cfg, &info, text, text);

        // A matrix with only its header can pass Lindera's parser and
        // fail on the first token. Loading must reject the entire cache.
        File::options()
            .write(true)
            .open(built.join(common::CONNECTION_DATA))
            .unwrap()
            .set_len(4)
            .unwrap();
        assert!(matches!(
            create_analyzer(&cfg, &info),
            Err(InternalError(_))
        ));
    }

    #[test]
    #[ignore = "requires MILVUS_TEST_ASSET_ARCHIVES"]
    fn registered_ipadic() {
        exercise(DictionaryKind::IPADIC, "東京大学");
    }
    #[test]
    #[ignore = "requires MILVUS_TEST_ASSET_ARCHIVES"]
    fn registered_neologd() {
        exercise(DictionaryKind::IPADICNEologd, "東京大学");
    }
    #[test]
    #[ignore = "requires MILVUS_TEST_ASSET_ARCHIVES"]
    fn registered_unidic() {
        exercise(DictionaryKind::UniDic, "東京大学");
    }
    #[test]
    #[ignore = "requires MILVUS_TEST_ASSET_ARCHIVES"]
    fn registered_ko_dic() {
        exercise(DictionaryKind::KoDic, "서울대학교");
    }
    #[test]
    #[ignore = "requires MILVUS_TEST_ASSET_ARCHIVES"]
    fn registered_cc_cedict() {
        exercise(DictionaryKind::CcCedict, "北京大学");
    }
}
