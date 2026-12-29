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
    file_name: "sudachidict_core-20261015-py3-none-any.whl",
    cache_name: ".sudachi-20261015",
    bytes: 76_937_301,
    sha256: "6d7774b518e64c88a0578975d569590b3dae3b3c834f166486aa611879ee9d98",
};

pub(super) const KIWI: Asset = Asset {
    file_name: "kiwi_model_v0.26.0_base.tgz",
    cache_name: ".kiwi-0.26.0",
    bytes: 98_444_456,
    sha256: "544210d3570ab29d7de1bc9b0f386a7bc1858c795a7ae0db7b0000671aabe198",
};

pub(super) struct Asset {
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
        extract: fn(File, &Path) -> io::Result<()>,
        verify: fn(&Path) -> Result<()>,
    ) -> Result<PathBuf> {
        let Some(resource) = params.and_then(|p| p.get("system_resource")) else {
            return local();
        };
        let (path, dir) = self.bind(resource, helper)?;
        if !has_installation(&dir)? {
            load_or_install(&dir, verify, |stage| {
                extract(self.snapshot(&path, stage)?, stage)
                    .map_err(|_| InternalError("cannot extract system_resource".into()))
            })?;
        }
        Ok(dir)
    }

    fn bind(
        &self,
        resource: &Value,
        helper: &mut FileResourcePathHelper,
    ) -> Result<(PathBuf, PathBuf)> {
        let resource = resource
            .as_object()
            .ok_or_else(|| InvalidArgument("system_resource must be an object".into()))?;
        let name = resource
            .get("resource_name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| InvalidArgument("system_resource requires a resource_name".into()))?;
        if resource.get("type").and_then(Value::as_str) != Some("remote")
            || resource
                .get("file_name")
                .is_some_and(|v| v.as_str() != Some(self.file_name))
            || resource
                .keys()
                .any(|k| !matches!(k.as_str(), "type" | "resource_name" | "file_name"))
        {
            return Err(InvalidArgument(format!(
                "system_resource must reference a remote FileResource containing {}",
                self.file_name
            )));
        }
        // Register the dependency even for a warm model or a custom vocabulary.
        // Keep extracted data in the same ID-scoped directory as its archive,
        // so the existing resource lease and cleanup cover both.
        let path = helper.get_resource_file_path(name, self.file_name)?;
        let dir = path.with_file_name(self.cache_name);
        if helper.enforce_file_access {
            // A live dictionary can outlast the files on disk. Even a memory
            // hit must validate the registered archive on schema admission.
            self.check_archive(&path, &mut io::sink())?;
        }
        Ok((path, dir))
    }

    fn snapshot(&self, path: &Path, stage: &Path) -> Result<File> {
        let mut snapshot = tempfile::tempfile_in(stage)?;
        self.check_archive(path, &mut snapshot)?;
        snapshot.rewind()?;
        Ok(snapshot)
    }

    fn check_archive(&self, path: &Path, dest: &mut dyn Write) -> Result<()> {
        let root = get_options(RESOURCE_PATH_KEY)
            .and_then(|v| v.as_str().map(PathBuf::from))
            .ok_or_else(|| InternalError("file resource directory is not configured".into()))?;
        let root = std::env::current_dir()?.join(root);
        // System archives have their own fixed length, independent of the
        // smaller limit for user-supplied vocabularies.
        with_file_in_root(&root, path, self.bytes, |reader| {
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
    verify: fn(&Path) -> Result<T>,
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

pub(super) fn extract_sudachi(file: File, dir: &Path) -> io::Result<()> {
    let mut archive = zip::ZipArchive::new(BufReader::new(file))?;
    for (member, name) in [
        ("sudachidict_core/resources/system.dic", "system.dic"),
        (
            "sudachidict_core-20261015.dist-info/licenses/LICENSE-2.0.txt",
            "LICENSE-2.0.txt",
        ),
    ] {
        io::copy(
            &mut archive.by_name(member)?,
            &mut File::create_new(dir.join(name))?,
        )?;
    }
    Ok(())
}

pub(super) fn extract_kiwi(file: File, dir: &Path) -> io::Result<()> {
    let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(BufReader::new(file)));
    for entry in archive.entries()? {
        let mut entry = entry?;
        let path = entry.path()?;
        if let Some(&(name, _, _)) = MODEL_FILES.iter().find(|(name, _, _)| {
            path.strip_prefix("models/cong/base").ok() == Some(Path::new(name))
        }) {
            if !entry.header().entry_type().is_file() {
                return Err(io::Error::other("invalid Kiwi model entry"));
            }
            io::copy(&mut entry, &mut File::create_new(dir.join(name))?)?;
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
        let asset = Asset {
            bytes: 3,
            sha256: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            ..SUDACHI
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
