//! First-use installation of pinned data files. The native Kiwi library
//! always comes from the installation, never from a remote archive.
use std::fs::{self, File};
use std::io::{self, BufReader, Seek, Write};
use std::path::Path;
use std::time::Duration;

use fs2::FileExt;
use reqwest::Client;
use sha2::{Digest, Sha256};

use super::kiwi_tokenizer::MODEL_FILES;
use crate::analyzer::options::{get_options, KIWI_DOWNLOAD_KEY, SUDACHI_DOWNLOAD_KEY};
use crate::error::{Result, TantivyBindingError::InternalError};

// Keep the archive pins in sync with scripts/prepare_{sudachi,kiwi}.sh.
pub(super) const SUDACHI: Asset = Asset {
    name: "SudachiDict Core",
    key: SUDACHI_DOWNLOAD_KEY,
    url: concat!(
        "https://files.pythonhosted.org/packages/3d/6a/9dddc36e33ff7f86e394315a77b90d0f41bfd161e011d77a8397662d53e0/",
        "sudachidict_core-20261015-py3-none-any.whl"
    ),
    bytes: 76_937_301,
    sha256: "6d7774b518e64c88a0578975d569590b3dae3b3c834f166486aa611879ee9d98",
    extract: extract_sudachi,
};

pub(super) const KIWI: Asset = Asset {
    name: "Kiwi CoNGram",
    key: KIWI_DOWNLOAD_KEY,
    url: "https://github.com/bab2min/Kiwi/releases/download/v0.26.0/kiwi_model_v0.26.0_base.tgz",
    bytes: 98_444_456,
    sha256: "544210d3570ab29d7de1bc9b0f386a7bc1858c795a7ae0db7b0000671aabe198",
    extract: extract_kiwi,
};

pub(super) struct Asset {
    name: &'static str,
    key: &'static str,
    url: &'static str,
    bytes: u64,
    sha256: &'static str,
    extract: fn(File, &Path) -> io::Result<()>,
}

impl Asset {
    pub(super) fn load<T>(&'static self, dir: &Path, verify: fn(&Path) -> Result<T>) -> Result<T> {
        load_or_install(dir, verify, |stage| {
            let mut urls: Vec<String> = get_options(self.key)
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default();
            if urls.is_empty() {
                urls.push(self.url.to_owned());
            }
            let file = tempfile::tempfile_in(stage)?;
            // Analyzer construction is synchronous and may already run inside
            // Tokio. Only the cold path needs a separate runtime.
            let archive = std::thread::Builder::new()
                .spawn(move || self.download(&urls, file))?
                .join()
                .map_err(|_| InternalError(format!("{} download interrupted", self.name)))??;
            (self.extract)(archive, stage)
                .map_err(|_| InternalError(format!("cannot extract {} archive", self.name)))
        })
    }

    fn download(&self, urls: &[String], mut file: File) -> Result<File> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let client = Client::builder()
            .https_only(true)
            .referer(false)
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(180))
            .build()
            .map_err(|_| InternalError("cannot initialize analyzer download client".into()))?;
        let mut failure = "download failed";
        for url in urls {
            file.rewind()?;
            file.set_len(0)?;
            // Never expose a mirror URL (it may include a signed query).
            match rt.block_on(self.fetch(&client, url, &mut file)) {
                Ok(()) => {
                    file.rewind()?;
                    return Ok(file);
                }
                Err(reason) => failure = reason,
            }
        }
        Err(InternalError(format!("{} archive {failure}", self.name)))
    }

    async fn fetch(
        &self,
        client: &Client,
        url: &str,
        file: &mut File,
    ) -> std::result::Result<(), &'static str> {
        let response = client
            .get(url)
            .send()
            .await
            .and_then(|r| r.error_for_status())
            .map_err(|_| "download failed")?;
        self.write_archive(response, file).await
    }

    async fn write_archive(
        &self,
        mut response: reqwest::Response,
        file: &mut File,
    ) -> std::result::Result<(), &'static str> {
        let mut remaining = self.bytes;
        let mut digest = Sha256::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| "download interrupted")? {
            remaining = remaining
                .checked_sub(chunk.len() as u64)
                .ok_or("size mismatch")?;
            file.write_all(&chunk).map_err(|_| "write failed")?;
            digest.update(&chunk);
        }
        if remaining != 0 || format!("{:x}", digest.finalize()) != self.sha256 {
            return Err("checksum mismatch");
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

fn extract_sudachi(file: File, dir: &Path) -> io::Result<()> {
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

fn extract_kiwi(file: File, dir: &Path) -> io::Result<()> {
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

    #[tokio::test]
    async fn checks_archive_length_and_digest_before_extraction() {
        use tonic::codegen::http::Response;

        let asset = Asset {
            bytes: 3,
            sha256: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            ..SUDACHI
        };
        for body in ["ab", "abcd", "bad", "abc"] {
            let mut file = tempfile::tempfile().unwrap();
            let response = Response::new(body).into();
            let result = asset.write_archive(response, &mut file).await;
            assert_eq!(result.is_ok(), body == "abc");
            assert!(file.metadata().unwrap().len() <= asset.bytes);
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
