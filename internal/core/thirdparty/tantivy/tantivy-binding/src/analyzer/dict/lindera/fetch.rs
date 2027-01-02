use std::fs;
use std::path::PathBuf;

#[cfg(feature = "analyzer-remote-tls")]
use std::env;
#[cfg(feature = "analyzer-remote-tls")]
use std::error::Error;
#[cfg(feature = "analyzer-remote-tls")]
use std::io::{self, Cursor, Read, Write};
#[cfg(feature = "analyzer-remote-tls")]
use std::path::Path;
#[cfg(feature = "analyzer-remote-tls")]
use std::time::Instant;

#[cfg(feature = "analyzer-remote-tls")]
use flate2::read::GzDecoder;
#[cfg(feature = "analyzer-remote-tls")]
use fs2::FileExt;
#[cfg(feature = "analyzer-remote-tls")]
use tar::Archive;

use lindera::dictionary::Dictionary;
use lindera_dictionary::dictionary::character_definition::CharacterDefinition;
use lindera_dictionary::dictionary::connection_cost_matrix::ConnectionCostMatrix;
use lindera_dictionary::dictionary::prefix_dictionary::PrefixDictionary;
use lindera_dictionary::dictionary::unknown_dictionary::UnknownDictionary;
#[cfg(feature = "analyzer-remote-tls")]
use lindera_dictionary::dictionary_builder::DictionaryBuilder;
#[cfg(feature = "analyzer-remote-tls")]
use log::{error, info, warn};
#[cfg(feature = "analyzer-remote-tls")]
use md5::Context;
#[cfg(feature = "analyzer-remote-tls")]
use rand::{rngs::SmallRng, seq::SliceRandom, SeedableRng};
#[cfg(feature = "analyzer-remote-tls")]
use reqwest::Client;
#[cfg(feature = "analyzer-remote-tls")]
use tokio::runtime::Runtime;
#[cfg(feature = "analyzer-remote-tls")]
use tokio::time::sleep;
#[cfg(feature = "analyzer-remote-tls")]
use tokio::time::Duration;

use super::common;
use crate::error::TantivyBindingError;

#[cfg(feature = "analyzer-remote-tls")]
const MAX_ROUND: usize = 3;

#[cfg(feature = "analyzer-remote-tls")]
pub struct FileMutexGuard {
    file: Option<fs::File>,
    path: PathBuf,
}

#[cfg(feature = "analyzer-remote-tls")]
impl FileMutexGuard {
    fn build(path: PathBuf) -> io::Result<FileMutexGuard> {
        let flock = fs::File::create(&path)?;
        flock.lock_exclusive()?;
        Ok(FileMutexGuard {
            file: Some(flock),
            path: path,
        })
    }
}

#[cfg(feature = "analyzer-remote-tls")]
impl Drop for FileMutexGuard {
    fn drop(&mut self) {
        if let Some(file) = self.file.take() {
            let _ = file.unlock();
            drop(file); // drop file before remove file
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

// Only lindera_dir/output_dir are read when online download is compiled out.
#[cfg_attr(not(feature = "analyzer-remote-tls"), allow(dead_code))]
pub struct FetchParams {
    pub lindera_dir: String,

    /// Dictionary file name
    pub file_name: String,

    /// MeCab directory
    pub input_dir: String,

    /// Lindera directory
    pub output_dir: String,

    /// Dummy input for docs.rs
    pub dummy_input: String,

    /// URLs from which to fetch the asset
    pub download_urls: Vec<String>,

    /// MD5 hash of the file
    pub md5_hash: String,
}

#[cfg(all(feature = "analyzer-remote-tls", not(target_os = "windows")))]
fn empty_directory(dir: &Path) -> Result<(), Box<dyn Error>> {
    if dir.is_dir() {
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_dir() {
                std::fs::remove_dir_all(&path)?;
            } else {
                std::fs::remove_file(&path)?;
            }
        }
    }
    Ok(())
}

#[cfg(all(feature = "analyzer-remote-tls", target_os = "windows"))]
fn copy_dir_all(src: &Path, dst: &Path) -> Result<(), Box<dyn Error>> {
    if !dst.exists() {
        std::fs::create_dir(dst)?;
    }

    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let entry_path = entry.path();
        let dst_path = dst.join(entry.file_name());

        if entry_path.is_dir() {
            copy_dir_all(&entry_path, &dst_path)?;
        } else {
            std::fs::copy(&entry_path, &dst_path)?;
        }
    }
    Ok(())
}

#[cfg(feature = "analyzer-remote-tls")]
async fn download_with_retry(
    client: &Client,
    download_urls: Vec<&str>,
    max_rounds: usize,
    expected_md5: &str,
) -> Result<Vec<u8>, Box<dyn Error>> {
    if download_urls.is_empty() {
        return Err("No download URLs provided".into());
    }

    for _ in 0..max_rounds {
        let mut urls = download_urls.clone();

        let mut rng = SmallRng::seed_from_u64(0);
        urls.shuffle(&mut rng);

        for url in urls {
            match client.get(url).send().await {
                Ok(resp) if resp.status().is_success() => {
                    let content = match resp.bytes().await {
                        Ok(c) => c,
                        Err(e) => {
                            warn!("Failed to read body from {}: {}", url, e);
                            continue;
                        }
                    };

                    // Calculate MD5 hash
                    let mut context = Context::new();
                    context.consume(&content);
                    let actual_md5 = format!("{:x}", context.compute());

                    if actual_md5 == expected_md5 {
                        return Ok(content.to_vec());
                    } else {
                        warn!(
                            "MD5 mismatch from {}! Expected {}, got {}",
                            url, expected_md5, actual_md5
                        );
                        // continue to next url
                    }
                }
                Ok(resp) => {
                    warn!("HTTP download failed from {}: HTTP {}", url, resp.status());
                    // continue to next url
                }
                Err(e) => {
                    warn!("Request error from {}: {}", url, e);
                    // continue to next url
                }
            }
        }

        sleep(Duration::from_secs(1)).await;
    }

    error!("All {} attempts failed", max_rounds);
    Err("Failed to download a valid file from all sources".into())
}

#[cfg(feature = "analyzer-remote-tls")]
pub fn build(
    params: &FetchParams,
    builder: impl DictionaryBuilder,
    build_dir: &PathBuf,
    input_dir: &PathBuf,
    output_dir: &PathBuf,
    tmp_dir: &PathBuf,
) -> Result<(), Box<dyn Error>> {
    let start = Instant::now();
    info!(
        "start donwload and build lindera dictionary. name: {} to {:?}\n",
        params.file_name.as_str(),
        output_dir,
    );

    // Source file path for build package
    let source_path_for_build = &build_dir.join(params.file_name.as_str());

    // Download source file to build directory
    let tmp_path = Path::new(&build_dir).join(params.file_name.to_owned() + ".download");

    // Download a tarball
    let client = Client::builder()
        .user_agent(format!("Lindera/{}", env!("CARGO_PKG_VERSION")))
        .build()?;

    let mut dest = fs::File::create(tmp_path.as_path())?;

    let rt = Runtime::new().unwrap();
    let content = rt.block_on(download_with_retry(
        &client,
        params.download_urls.iter().map(|s| s.as_str()).collect(),
        MAX_ROUND,
        params.md5_hash.as_str(),
    ))?;

    io::copy(&mut Cursor::new(content.as_slice()), &mut dest)?;
    dest.flush()?;

    fs::rename(tmp_path.clone(), source_path_for_build)?;

    let tmp_extracted_path = tmp_dir.join(params.input_dir.as_str());
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir)?;

    let mut tar_gz = fs::File::open(source_path_for_build)?;
    let mut buffer = Vec::new();
    tar_gz.read_to_end(&mut buffer)?;
    let cursor = Cursor::new(buffer);
    let decoder = GzDecoder::new(cursor);
    let mut archive = Archive::new(decoder);
    archive.unpack(&tmp_dir)?;

    #[cfg(target_os = "windows")]
    {
        // Recreate input_dir to avoid conflicts when copying the directory on Windows systems (which do not support overwriting directories).
        // Check if output_dir exists
        if input_dir.exists() {
            // Remove input_dir
            std::fs::remove_dir_all(&input_dir)?;

            // Make input_dir
            std::fs::create_dir_all(&input_dir)?;
        }

        // Copy tmp_path to input_dir
        copy_dir_all(&tmp_extracted_path, &input_dir)?;

        // remove tmp_path
        std::fs::remove_dir_all(&tmp_extracted_path)?;
    }
    #[cfg(not(target_os = "windows"))]
    {
        // Empty the input directory first to avoid conflicts when renaming the directory later on Linux and macOS systems (which do not support overwriting directories).
        empty_directory(&input_dir)?;
        fs::rename(tmp_extracted_path, &input_dir)?;
    }

    drop(dest);
    let _ = std::fs::remove_file(source_path_for_build);

    let tmp_path = build_dir.join(format!("tmp-output-{}", params.output_dir));
    let _ = std::fs::remove_dir_all(&tmp_path);

    builder.build_dictionary(&input_dir, &tmp_path)?;

    #[cfg(target_os = "windows")]
    {
        // Check if output_dir exists
        if output_dir.exists() {
            // Remove output_dir
            std::fs::remove_dir_all(&output_dir)?;

            // Make output_dir
            std::fs::create_dir_all(&output_dir)?;
        }

        // Copy tmp_path to output_dir
        copy_dir_all(&tmp_path, &output_dir)?;

        // remove tmp_path
        std::fs::remove_dir_all(&tmp_path)?;
    }

    #[cfg(not(target_os = "windows"))]
    {
        // Empty the output directory
        empty_directory(&output_dir)?;

        // Rename tmp_path to output_dir
        fs::rename(tmp_path, &output_dir)?;
    }
    info!(
        "finish donwload and build lindera dictionary. name: {} duration: {} ms\n",
        params.file_name.as_str(),
        start.elapsed().as_millis()
    );
    Ok(())
}

/// Fetch the necessary assets and then build the dictionary using `builder`
#[cfg(feature = "analyzer-remote-tls")]
pub fn fetch(params: &FetchParams, builder: impl DictionaryBuilder) -> Result<(), Box<dyn Error>> {
    let build_dir = PathBuf::from(params.lindera_dir.as_str());
    std::fs::create_dir_all(&build_dir)?;

    let input_dir = build_dir.join(params.input_dir.as_str());
    let output_dir = build_dir.join(params.output_dir.as_str());
    let lock_path = build_dir.join(format!("lindera-{}.lock", params.file_name.as_str()));

    // Skip create fs lock if already in cache
    if output_dir.is_dir() {
        return Ok(());
    }

    let _flock_guard = FileMutexGuard::build(lock_path)?;

    // Fast path where the data is already in cache
    if output_dir.is_dir() {
        return Ok(());
    }

    // The policy may change while waiting for another builder.
    if crate::analyzer::options::get_options("enable_dictionary_download") == Some(false.into()) {
        return Err(
            "dictionary download disabled by function.analyzer.enable_dictionary_download".into(),
        );
    }

    // Decompress a tar.gz file
    let tmp_dir = Path::new(&build_dir).join(format!("tmp-archive-{}", params.input_dir));

    let build_result = build(
        params,
        builder,
        &build_dir,
        &input_dir,
        &output_dir,
        &tmp_dir,
    );
    let _ = std::fs::remove_dir_all(&tmp_dir);
    let _ = std::fs::remove_dir_all(&input_dir);

    build_result
}

/// Used when online download is compiled out: succeed only if the dictionary
/// was already built under `lindera_dir` (e.g. baked into the image).
#[cfg(not(feature = "analyzer-remote-tls"))]
pub fn ensure_prebuilt(params: &FetchParams, dict: &str) -> Result<(), TantivyBindingError> {
    let dict_dir = PathBuf::from(&params.lindera_dir).join(&params.output_dir);
    if dict_dir.is_dir() {
        Ok(())
    } else {
        Err(common::download_disabled_error(dict))
    }
}

pub fn load(params: &FetchParams) -> Result<lindera::dictionary::Dictionary, TantivyBindingError> {
    let dict_dir = PathBuf::from(params.lindera_dir.clone()).join(params.output_dir.clone());
    let da_data = fs::read(dict_dir.join(common::DA_DATA))?;
    let vals_data = fs::read(dict_dir.join(common::VALS_DATA))?;
    let words_idx_data = fs::read(dict_dir.join(common::WORDS_IDX_DATA))?;
    let words_data = fs::read(dict_dir.join(common::WORDS_DATA))?;
    let connection_data = fs::read(dict_dir.join(common::CONNECTION_DATA))?;
    let char_definition_data = fs::read(dict_dir.join(common::CHAR_DEFINITION_DATA))?;
    let unknown_data = fs::read(dict_dir.join(common::UNKNOWN_DATA))?;

    let dict = Dictionary {
        prefix_dictionary: PrefixDictionary::load(
            da_data,
            vals_data,
            words_idx_data,
            words_data,
            true,
        ),
        connection_cost_matrix: ConnectionCostMatrix::load(connection_data),
        character_definition: CharacterDefinition::load(char_definition_data.as_slice()).map_err(
            |e| {
                TantivyBindingError::InternalError(format!(
                    "lindera load character definition failed, err:{}",
                    e
                ))
            },
        )?,
        unknown_dictionary: UnknownDictionary::load(unknown_data.as_slice()).map_err(|e| {
            TantivyBindingError::InternalError(format!(
                "lindera load unknown dictionary failed, err:{}",
                e
            ))
        })?,
    };
    Ok(dict)
}
