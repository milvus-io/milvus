//! Open a pinned archive prepared by Milvus FileResource. Native analyzers
//! never fetch system data from the Internet or load code from the archive.
use std::fs::{self, File};
use std::io::{self, BufReader, Read, Seek, Write};
use std::path::{Path, PathBuf};

use fs2::FileExt;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

mod lindera;
pub(super) use self::lindera::load_lindera;

use super::kiwi_tokenizer::MODEL_FILES;
use crate::analyzer::options::{get_options, FileResourcePathHelper, RESOURCE_PATH_KEY};
use crate::error::{
    Result,
    TantivyBindingError::{InternalError, InvalidArgument},
};
use crate::util::with_file_in_root;

// Both the registration service and the native consumer verify the exact
// upstream bytes. An ordinary, pre-staged FileResource is also supported.
pub(super) const SUDACHI: Asset = Asset {
    kind: "sudachi",
    file_name: "sudachidict_core-20261015-py3-none-any.whl",
    cache_name: ".sudachi-20261015",
    bytes: 76_937_301,
    sha256: "6d7774b518e64c88a0578975d569590b3dae3b3c834f166486aa611879ee9d98",
};

pub(super) const KIWI: Asset = Asset {
    kind: "kiwi",
    file_name: "kiwi_model_v0.26.0_base.tgz",
    cache_name: ".kiwi-0.26.0",
    bytes: 98_444_456,
    sha256: "544210d3570ab29d7de1bc9b0f386a7bc1858c795a7ae0db7b0000671aabe198",
};

pub(super) struct Asset {
    kind: &'static str,
    file_name: &'static str,
    cache_name: &'static str,
    bytes: u64,
    sha256: &'static str,
}

impl Asset {
    pub(super) fn resolve(
        &self,
        params: Option<&Map<String, Value>>,
        helper: &mut FileResourcePathHelper,
        local: impl FnOnce() -> Result<PathBuf>,
        extract: fn(File, &Path, bool) -> io::Result<()>,
        verify: fn(&Path, bool) -> Result<()>,
    ) -> Result<(PathBuf, bool)> {
        let Some(resource) = params.and_then(|p| p.get("system_resource")) else {
            return Ok((local()?, false));
        };
        let bound = self.bind(resource, helper)?;
        if !has_installation(&bound.dir)? {
            load_or_install(
                &bound.dir,
                |stage| verify(stage, bound.configured),
                |stage| {
                    extract(bound.snapshot(stage)?, stage, bound.configured)
                        .map_err(|_| InternalError("cannot extract system_resource".into()))
                },
            )?;
        }
        Ok((bound.dir, bound.configured))
    }

    fn bind(&self, resource: &Value, helper: &mut FileResourcePathHelper) -> Result<BoundArchive> {
        let resource = resource
            .as_object()
            .ok_or_else(|| InvalidArgument("system_resource must be an object".into()))?;
        let name = resource
            .get("resource_name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| InvalidArgument("system_resource requires a resource_name".into()))?;
        if resource.get("type").and_then(Value::as_str) != Some("remote")
            || resource.get("file_name").is_some_and(|v| !v.is_string())
            || resource
                .keys()
                .any(|k| !matches!(k.as_str(), "type" | "resource_name" | "file_name"))
        {
            return Err(InvalidArgument(
                "system_resource must reference a remote FileResource".into(),
            ));
        }

        // Only server runtime options can authorize an additional archive.
        // User JSON can identify a registered file but cannot change its pins.
        let catalog = get_options("dictionary_versions").unwrap_or_default();
        let candidates = || {
            catalog
                .as_object()
                .into_iter()
                .flatten()
                .filter(|(file, info)| {
                    info["kind"].as_str() == Some(self.kind)
                        && !file.starts_with('.')
                        && !file.contains(['/', '\\', '\0'])
                        && !file.is_empty()
                })
        };
        let requested = resource
            .get("file_name")
            .and_then(Value::as_str)
            .or_else(|| helper.registered_file_name(name));
        let selected = match requested {
            Some(file) if file == self.file_name => None,
            Some(file) => Some(
                candidates()
                    .find(|(key, _)| key.as_str() == file)
                    .ok_or_else(|| {
                        InvalidArgument(format!(
                            "unconfigured {} system_resource filename",
                            self.kind
                        ))
                    })?,
            ),
            None => {
                // Older persisted bindings provide only the ID. Look only for
                // operator-approved names in that ID's cache, never the latest
                // version, another resource or an arbitrary directory entry.
                let base = helper.get_resource_file_path(name, self.file_name)?;
                let mut selected = None;
                for (file, info) in candidates() {
                    if has_installation(&base.with_file_name(file))? {
                        if selected.is_some() || has_installation(&base)? {
                            return Err(InternalError("ambiguous system_resource files".into()));
                        }
                        selected = Some((file, info));
                    }
                }
                selected
            }
        };
        let (file_name, bytes, sha256, cache_name) = match selected {
            None => (
                self.file_name,
                self.bytes,
                self.sha256,
                self.cache_name.to_owned(),
            ),
            Some((file, info)) => {
                let invalid = || InternalError("invalid dictionary_versions metadata".into());
                let bytes = info["size"]
                    .as_u64()
                    .filter(|&n| n > 0)
                    .ok_or_else(invalid)?;
                let digest = info["sha256"]
                    .as_str()
                    .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
                    .ok_or_else(invalid)?;
                (
                    file.as_str(),
                    bytes,
                    digest,
                    format!("{}-{digest}", self.cache_name),
                )
            }
        };
        let source = helper.get_resource_file_path(name, file_name)?;
        let bound = BoundArchive {
            dir: source.with_file_name(cache_name),
            source,
            bytes,
            sha256: sha256.to_owned(),
            configured: selected.is_some(),
        };
        if helper.enforce_file_access {
            // A live dictionary can outlast the files on disk. Even a memory
            // hit must validate the registered archive on schema admission.
            bound.check_archive(&mut io::sink())?;
        }
        Ok(bound)
    }
}

struct BoundArchive {
    source: PathBuf,
    dir: PathBuf,
    bytes: u64,
    sha256: String,
    configured: bool,
}

impl BoundArchive {
    fn snapshot(&self, stage: &Path) -> Result<File> {
        let mut snapshot = tempfile::tempfile_in(stage)?;
        self.check_archive(&mut snapshot)?;
        snapshot.rewind()?;
        Ok(snapshot)
    }

    fn check_archive(&self, dest: &mut dyn Write) -> Result<()> {
        let root = get_options(RESOURCE_PATH_KEY)
            .and_then(|v| v.as_str().map(PathBuf::from))
            .ok_or_else(|| InternalError("file resource directory is not configured".into()))?;
        let root = std::env::current_dir()?.join(root);
        // System archives have their own fixed length, independent of the
        // smaller limit for user-supplied vocabularies.
        with_file_in_root(&root, &self.source, self.bytes, |reader| {
            self.copy_verified(reader, dest)
        })
    }

    fn copy_verified(&self, mut reader: impl Read, dest: &mut dyn Write) -> Result<()> {
        let mut digest = Sha256::new();
        let mut buffer = [0; 32 * 1024];
        let mut total = 0u64;
        loop {
            let n = reader.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            total += n as u64;
            if total > self.bytes {
                return Err(InvalidArgument("system_resource size mismatch".into()));
            }
            dest.write_all(&buffer[..n])?;
            digest.update(&buffer[..n]);
        }
        if total != self.bytes || format!("{:x}", digest.finalize()) != self.sha256 {
            return Err(InvalidArgument(
                "system_resource size or SHA-256 mismatch".into(),
            ));
        }
        Ok(())
    }
}

// Treat a broken symlink as an invalid preinstallation, not a cache miss.
fn has_installation(dir: &Path) -> io::Result<bool> {
    match dir.symlink_metadata() {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

fn load_or_install<T>(
    dir: &Path,
    verify: impl Fn(&Path) -> Result<T>,
    install: impl FnOnce(&Path) -> Result<()>,
) -> Result<T> {
    // Allow read-only preinstallations. Never replace an invalid local model.
    if has_installation(dir)? {
        return verify(dir);
    }
    let parent = dir
        .parent()
        .ok_or_else(|| InternalError("invalid model directory".into()))?;
    fs::create_dir_all(parent)?;
    // Keep the lock inode stable across waiters, including other processes.
    let lock = File::options()
        .create(true)
        .write(true)
        .truncate(false)
        .open(parent.join(".install.lock"))?;
    lock.lock_exclusive()?;
    if has_installation(dir)? {
        return verify(dir);
    }
    let stage = tempfile::tempdir_in(parent)?;
    install(stage.path())?;
    let verified = verify(stage.path())?;
    fs::rename(stage.path(), dir)?;
    Ok(verified)
}

// A configured release pins the original archive. Record its extracted members'
// hashes in the private staging directory, before publishing it. Recheck each
// member before passing a cached dictionary or model to its native parser.
fn extract_member(
    mut src: impl Read,
    dir: &Path,
    name: &str,
    configured: bool,
    remaining: &mut u64,
) -> io::Result<()> {
    let mut file = File::create_new(dir.join(name))?;
    let mut digest = Sha256::new();
    let mut buffer = [0u8; 32 * 1024];
    loop {
        let n = src.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        *remaining = remaining
            .checked_sub(n as u64)
            .ok_or_else(|| io::Error::other("system_resource exceeds expanded size limit"))?;
        if configured {
            digest.update(&buffer[..n]);
        }
        file.write_all(&buffer[..n])?;
    }
    if configured {
        File::create_new(dir.join(format!(".{name}.sha256")))?.write_all(&digest.finalize())?;
    }
    Ok(())
}

pub(super) fn verify_configured_digest(dir: &Path, name: &str, actual: &[u8]) -> Result<()> {
    with_file_in_root(dir, Path::new(&format!(".{name}.sha256")), 32, |reader| {
        let mut expected = [0; 32];
        reader.read_exact(&mut expected)?;
        if expected != actual {
            return Err(InternalError(
                "cached system_resource checksum mismatch".into(),
            ));
        }
        Ok(())
    })
}

pub(super) fn verify_configured_file(dir: &Path, name: &str, data: &[u8]) -> Result<()> {
    verify_configured_digest(dir, name, &Sha256::digest(data))
}

pub(super) fn extract_sudachi(file: File, dir: &Path, configured: bool) -> io::Result<()> {
    let mut archive = zip::ZipArchive::new(BufReader::new(file))?;
    let mut names = ["sudachidict_core", "sudachidict_small", "sudachidict_full"]
        .into_iter()
        .filter(|package| {
            archive
                .file_names()
                .any(|s| s == format!("{package}/resources/system.dic"))
        });
    let package = names
        .next()
        .ok_or_else(|| io::Error::other("missing SudachiDict system.dic"))?;
    if names.next().is_some() {
        return Err(io::Error::other("ambiguous SudachiDict archive"));
    }
    let prefix = format!("{package}-");
    let license = archive
        .file_names()
        .find(|s| s.starts_with(&prefix) && s.ends_with(".dist-info/licenses/LICENSE-2.0.txt"))
        .ok_or_else(|| io::Error::other("missing SudachiDict license"))?
        .to_owned();
    let mut remaining = 1 << 30;
    extract_member(
        archive.by_name(&format!("{package}/resources/system.dic"))?,
        dir,
        "system.dic",
        configured,
        &mut remaining,
    )?;
    extract_member(
        archive.by_name(&license)?,
        dir,
        "LICENSE-2.0.txt",
        false,
        &mut remaining,
    )?;
    Ok(())
}

pub(super) fn extract_kiwi(file: File, dir: &Path, configured: bool) -> io::Result<()> {
    let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(BufReader::new(file)));
    let mut remaining = 1 << 30;
    for entry in archive.entries()? {
        let entry = entry?;
        let path = entry.path()?;
        if let Some(&(name, _, _)) = MODEL_FILES.iter().find(|(name, _, _)| {
            path.strip_prefix("models/cong/base").ok() == Some(Path::new(name))
        }) {
            if !entry.header().entry_type().is_file() {
                return Err(io::Error::other("invalid Kiwi model entry"));
            }
            extract_member(entry, dir, name, configured, &mut remaining)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Barrier;

    #[test]
    fn checks_archive_length_and_digest_before_extraction() {
        let asset = BoundArchive {
            bytes: 3,
            sha256: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad".into(),
            source: PathBuf::new(),
            dir: PathBuf::new(),
            configured: true,
        };
        for body in ["ab", "abcd", "bad", "abc"] {
            let mut file = tempfile::tempfile().unwrap();
            let result = asset.copy_verified(body.as_bytes(), &mut file);
            assert_eq!(result.is_ok(), body == "abc");
            assert!(file.metadata().unwrap().len() <= asset.bytes);
        }
    }

    #[test]
    fn system_resource_only_accepts_a_pinned_remote_reference() {
        use serde_json::json;
        for resource in [
            json!(null),
            json!("https://example.org/untrusted"),
            json!({"type":"local","path":"model"}),
            json!({"type":"remote","resource_name":"core","file_name":"../system.dic"}),
            json!({"type":"remote","resource_name":"core","url":"https://example.org"}),
            json!({"type":"remote","resource_name":""}),
        ] {
            let mut helper =
                FileResourcePathHelper::from_json(r#"{"resource_map":{}}"#, false).unwrap();
            let params = json!({"system_resource":resource});
            let result = SUDACHI.bind(&params["system_resource"], &mut helper);
            assert!(matches!(result, Err(InvalidArgument(_))));
            assert!(helper.get_resource_ids().is_empty());
        }
    }

    // An ordinary file and a version selector both produce an ID and a
    // local archive. Exercise admission and ID-only replay in the same process.
    #[test]
    #[ignore = "requires the 20261015 SudachiDict Core and Small wheels"]
    fn configured_sudachi_versions_coexist() {
        use super::super::morphology_tests::check_index_with_resources;
        use super::super::sudachi_tokenizer::SudachiTokenizer;
        use crate::analyzer::{set_options, validate_analyzer};
        use serde_json::json;

        let archives = PathBuf::from(std::env::var_os("MILVUS_TEST_ASSET_ARCHIVES").unwrap());
        let cache = tempfile::tempdir().unwrap();
        let root = cache.path().canonicalize().unwrap();
        let other = "sudachidict_small-20261015-py3-none-any.whl";
        let digest = "37e4b4c15e483d84dcdfe8fb05545c9dd8fcab806fd2146eaa8c2e804b31d403";
        for (id, file) in [("11", SUDACHI.file_name), ("12", other)] {
            let dir = root.join(id);
            fs::create_dir(&dir).unwrap();
            fs::hard_link(archives.join(file), dir.join(file))
                .or_else(|_| fs::copy(archives.join(file), dir.join(file)).map(drop))
                .unwrap();
        }
        fs::create_dir(root.join("13")).unwrap();
        fs::write(root.join("13/terms.csv"),
            "ミルバス東京,0,0,-20000,ミルバス東京,名詞,普通名詞,一般,*,*,*,ミルバストウキョウ,検索製品,*,A,*,*,*,*\n"
        ).unwrap();
        let set_catalog = |sha: &str| {
            set_options(
                &json!({"resource_path":root,"dictionary_versions":{
                    (other):{"kind":"sudachi","size":42_482_871,"sha256":sha}
                }})
                .to_string(),
            )
            .unwrap();
        };
        set_catalog(digest);
        let mut t =
            json!({"type":"sudachi","system_resource":{"type":"remote","resource_name":"dict"}});
        let params = json!({"tokenizer":t}).to_string();
        let info = json!({"resource_map":{"dict":12},"resource_file_names":{"dict":other},
            "validate_resource_names":true})
        .to_string();
        assert_eq!(validate_analyzer(&params, &info).unwrap(), vec![12]);
        let replay = |id| json!({"resource_map":{"dict":id,"terms":13}}).to_string();
        let load = |t: &Value, id: i64| {
            let mut helper = FileResourcePathHelper::from_json(&replay(id), false).unwrap();
            SudachiTokenizer::from_json(t.as_object(), &mut helper).unwrap()
        };
        let current = load(&t, 11);
        let small = load(&t, 12);
        assert_ne!(current.lexicon_size(), small.lexicon_size());
        t["user_dictionary"] =
            json!({"type":"remote","resource_name":"terms","file_name":"terms.csv"});
        let current_custom = load(&t, 11);
        let small_custom = load(&t, 12);
        assert_eq!(small_custom.lexicon_size(), small.lexicon_size() + 1);
        assert_eq!(current_custom.lexicon_size(), current.lexicon_size() + 1);
        check_index_with_resources(&params, &replay(12), "東京大学", "東京大学");

        // A name in the catalog must not make a different digest acceptable.
        set_catalog(SUDACHI.sha256);
        assert!(validate_analyzer(&params, &info).is_err());
        set_options(&json!({"dictionary_versions":{}}).to_string()).unwrap();
        assert!(validate_analyzer(&params, &info).is_err());
    }

    #[test]
    fn configured_members_reject_corruption_and_oversize() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().canonicalize().unwrap();
        let mut remaining = 4;
        extract_member(&b"abc"[..], &dir, "system.dic", true, &mut remaining).unwrap();
        assert_eq!(remaining, 1);
        verify_configured_file(&dir, "system.dic", b"abc").unwrap();
        assert!(verify_configured_file(&dir, "system.dic", b"abd").is_err());
        assert!(extract_member(&b"ab"[..], &dir, "extra", true, &mut remaining).is_err());
    }

    // Run separately, since the file resource cache root is process-wide.
    #[test]
    #[ignore = "requires MILVUS_TEST_ASSET_ARCHIVES and MILVUS_KIWI_LIBRARY"]
    fn system_resource_native_pipeline() {
        use super::super::morphology_tests::check_index_with_resources;
        use crate::analyzer::{create_analyzer, set_options, validate_analyzer};
        use serde_json::json;

        let archives = PathBuf::from(std::env::var_os("MILVUS_TEST_ASSET_ARCHIVES").unwrap());
        let cache = tempfile::tempdir().unwrap();
        let root = cache.path().canonicalize().unwrap();
        set_options(
            &json!({"resource_path":root,"default_dict_path":root.join("unused")}).to_string(),
        )
        .unwrap();
        for (id, kind, asset, text, expected) in [
            (
                73,
                "sudachi",
                SUDACHI,
                "関西国際空港を歩いた。",
                vec!["関西", "国際", "空港", "歩く"],
            ),
            (
                74,
                "kiwi",
                KIWI,
                "서울에서 사과를 먹었다.",
                vec!["서울", "사과", "먹"],
            ),
        ] {
            let dir = root.join("analyzer-demand").join(id.to_string());
            fs::create_dir_all(&dir).unwrap();
            let archive = dir.join(asset.file_name);
            let params = json!({"tokenizer":{"type":kind, "system_resource":{
                "type":"remote","resource_name":"base"
            }}})
            .to_string();
            let binding = |id: i64| {
                json!({"storage_name":"analyzer-demand",
                "resource_map":{"base":id},"resource_file_names":{"base":asset.file_name},
                "validate_resource_names":true})
                .to_string()
            };
            let info = binding(id);
            assert!(validate_analyzer(&params, &info).is_err());
            fs::write(&archive, b"bad archive").unwrap();
            assert!(validate_analyzer(&params, &info).is_err());
            assert!(!dir.join(asset.cache_name).exists());
            fs::remove_file(&archive).unwrap();
            fs::hard_link(archives.join(asset.file_name), &archive)
                .or_else(|_| fs::copy(archives.join(asset.file_name), &archive).map(drop))
                .unwrap();
            assert_eq!(validate_analyzer(&params, &info).unwrap(), vec![id]);
            let mut analyzer = create_analyzer(&params, &info).unwrap();
            let mut terms = vec![];
            analyzer
                .token_stream(text)
                .process(&mut |t| terms.push(t.text.clone()));
            assert_eq!(terms, expected);
            assert_eq!(validate_analyzer(&params, &info).unwrap(), vec![id]);
            check_index_with_resources(&params, &info, text, text);
            if kind == "kiwi" {
                // An operator-defined release can reuse the compatible installed ABI.
                let folder = root.join("analyzer-demand/75");
                fs::create_dir(&folder).unwrap();
                fs::hard_link(&archive, folder.join("ko-base.tgz")).unwrap();
                set_options(
                    &json!({"dictionary_versions":{
                        "ko-base.tgz":{"kind":"kiwi","size":KIWI.bytes,"sha256":KIWI.sha256}
                    }})
                    .to_string(),
                )
                .unwrap();
                let extra = json!({"storage_name":"analyzer-demand","resource_map":{"base":75}})
                    .to_string();
                assert_eq!(validate_analyzer(&params, &extra).unwrap(), vec![75]);
                let mut customized: Value = serde_json::from_str(&params).unwrap();
                customized["tokenizer"]["user_dictionary"] = json!(["밀버스"]);
                let mut custom = create_analyzer(&customized.to_string(), &extra).unwrap();
                let mut words = vec![];
                custom
                    .token_stream("밀버스")
                    .process(&mut |t| words.push(t.text.clone()));
                assert_eq!(words, ["밀버스"]);
                set_options(&json!({"dictionary_versions":{}}).to_string()).unwrap();
            }
            // Neither a warm model nor a re-created name may satisfy another ID.
            assert!(validate_analyzer(&params, &binding(99)).is_err());
            assert!(validate_analyzer(&params, r#"{"resource_map":{}}"#).is_err());
            assert!(!root.join("unused").exists());
            drop(analyzer);
            fs::remove_dir_all(dir).unwrap();
        }
    }

    fn verify(dir: &Path) -> Result<Vec<u8>> {
        let bytes = fs::read(dir.join("data"))?;
        if bytes != b"ready" {
            return Err(InternalError("bad model".into()));
        }
        Ok(bytes)
    }

    #[test]
    fn concurrent_loads_publish_one_verified_directory() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("tokenizer/version");
        let start = Barrier::new(8);
        let calls = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    start.wait();
                    let model = load_or_install(&dir, verify, |stage| {
                        calls.fetch_add(1, Ordering::SeqCst);
                        fs::write(stage.join("data"), b"ready")?;
                        assert!(!dir.exists());
                        Ok(())
                    });
                    assert_eq!(model.unwrap(), b"ready");
                });
            }
        });
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            load_or_install(&dir, verify, |_| panic!("cache miss")).unwrap(),
            b"ready"
        );
    }

    #[cfg(unix)]
    #[test]
    fn dangling_preinstallation_never_triggers_a_download() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("version");
        std::os::unix::fs::symlink(root.path().join("absent"), &dir).unwrap();
        assert!(load_or_install(&dir, verify, |_| panic!("unexpected download")).is_err());
        assert!(dir.is_symlink());
    }

    #[test]
    fn failed_installs_are_retryable_but_existing_files_are_never_replaced() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("version");
        for interrupted in [true, false] {
            let result = load_or_install(&dir, verify, |stage| {
                fs::write(stage.join("data"), b"incomplete")?;
                if interrupted {
                    return Err(InternalError("download interrupted".into()));
                }
                Ok(())
            });
            assert!(result.is_err());
            assert!(!dir.exists());
            assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1); // lock only
        }
        load_or_install(&dir, verify, |stage| {
            fs::write(stage.join("data"), b"ready")?;
            Ok(())
        })
        .unwrap();
        fs::write(dir.join("data"), b"invalid").unwrap();
        assert!(load_or_install(&dir, verify, |_| panic!("unexpected download")).is_err());
    }
}
