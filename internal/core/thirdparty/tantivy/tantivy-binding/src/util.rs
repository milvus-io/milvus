use crate::error::{Result, TantivyBindingError};
use crate::log::init_log;
use core::slice;
use log::info;
use std::collections::HashSet;
use std::ffi::CStr;
use std::ffi::CString;
use std::ffi::{c_char, c_void};
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::ops::Bound;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path};
use tantivy::{directory::MmapDirectory, Index};

/// All NaNs use the greatest sortable Tantivy key (u64::MAX); zeros share +0.
/// Keep the same representation at document and query construction boundaries.
#[inline]
pub fn canonical_f64(value: f64) -> f64 {
    if value.is_nan() {
        f64::from_bits(0x7fff_ffff_ffff_ffff)
    } else if value == 0.0 {
        0.0
    } else {
        value
    }
}

#[inline]
pub fn c_ptr_to_str(ptr: *const c_char) -> Result<&'static str> {
    Ok(unsafe { CStr::from_ptr(ptr) }.to_str()?)
}

/// Convert a (pointer, length) pair to a `&str`, supporting embedded NUL bytes.
/// Unlike `c_ptr_to_str` which stops at null terminators, this function uses
/// explicit length to handle strings containing NUL (`\x00`) bytes.
#[inline]
pub fn ptr_len_to_str<'a>(ptr: *const u8, len: usize) -> Result<&'a str> {
    let bytes = unsafe { slice::from_raw_parts(ptr, len) };
    Ok(std::str::from_utf8(bytes)?)
}

/// # Safety
/// A non-null `ptr` must point to `len` bytes that stay immutable for the returned borrow.
pub(crate) unsafe fn input_text<'a>(ptr: *const c_char, len: usize) -> Result<&'a str> {
    if len == 0 {
        return Ok("");
    }
    if ptr.is_null() {
        return Err(TantivyBindingError::InvalidArgument(
            "null text pointer with nonzero length".into(),
        ));
    }
    std::str::from_utf8(std::slice::from_raw_parts(ptr.cast(), len))
        .map_err(|error| TantivyBindingError::InvalidArgument(error.to_string()))
}

pub fn index_exist(path: &str) -> bool {
    let Ok(dir) = MmapDirectory::open(path) else {
        init_log();
        info!(
            "tantivy index_exist: failed to open directory: {}, (used for debug now)",
            path
        );
        return false;
    };
    let exists = Index::exists(&dir).unwrap_or(false);
    if !exists {
        init_log();
        let files: Vec<_> = std::fs::read_dir(path)
            .map(|entries| {
                entries
                    .filter_map(|e| e.ok())
                    .map(|e| e.file_name().to_string_lossy().to_string())
                    .collect()
            })
            .unwrap_or_default();
        info!(
            "tantivy index_exist: meta.json not found at {}, files: {:?}, (used for debug now)",
            path, files
        );
    }
    exists
}

pub fn make_bounds<T>(bound: T, inclusive: bool) -> Bound<T> {
    if inclusive {
        Bound::Included(bound)
    } else {
        Bound::Excluded(bound)
    }
}

pub fn create_binding<T>(wrapper: T) -> *mut c_void {
    let bp = Box::new(wrapper);
    let p_heap: *mut T = Box::into_raw(bp);
    p_heap as *mut c_void
}

pub fn free_binding<T>(ptr: *mut c_void) {
    let real = ptr as *mut T;
    unsafe {
        drop(Box::from_raw(real));
    }
}

#[cfg(test)]
pub extern "C" fn set_bitset(bitset: *mut c_void, doc_id: *const u32, len: usize) {
    let bitset = unsafe { &mut *(bitset as *mut HashSet<u32>) };
    let docs = unsafe { crate::convert_to_rust_slice!(doc_id, len) };
    for doc in docs {
        bitset.insert(*doc);
    }
}

// Walk directory descriptors instead of checking a canonical path and reopening
// it: a concurrent symlink replacement must never redirect a file read.
pub(crate) fn with_file_in_root<T>(
    root: &Path,
    path: &Path,
    limit: u64,
    parse: impl FnOnce(&mut dyn BufRead) -> Result<T>,
) -> Result<T> {
    let denied = || {
        TantivyBindingError::InvalidArgument(
            "file path is outside the configured directory or contains a symbolic link".into(),
        )
    };
    if !root.is_absolute() || limit == 0 || limit == u64::MAX {
        return Err(TantivyBindingError::InternalError(
            "invalid file directory or read limit configuration".into(),
        ));
    }
    // components() drops directory-only endings that a later File::open would reject.
    let raw = path.as_os_str().as_bytes();
    if raw.ends_with(b"/") || raw.ends_with(b"/.") {
        return Err(denied());
    }
    let relative = if path.is_absolute() {
        path.strip_prefix(root).map_err(|_| denied())?
    } else {
        path
    };
    let parts: Vec<_> = relative.components().collect();
    if parts.is_empty()
        || parts
            .iter()
            .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err(denied());
    }
    let mut file = File::open(root)?;
    for (index, part) in parts.iter().enumerate() {
        let name = CString::new(part.as_os_str().as_bytes()).map_err(|_| denied())?;
        let flags = libc::O_RDONLY
            | libc::O_CLOEXEC
            | libc::O_NOFOLLOW
            | libc::O_NONBLOCK
            | if index + 1 < parts.len() {
                libc::O_DIRECTORY
            } else {
                0
            };
        let fd = unsafe { libc::openat(file.as_raw_fd(), name.as_ptr(), flags) };
        if fd < 0 {
            let err = std::io::Error::last_os_error();
            if matches!(err.raw_os_error(), Some(libc::ELOOP) | Some(libc::ENOTDIR)) {
                return Err(denied());
            }
            return Err(err.into());
        }
        file = unsafe { File::from_raw_fd(fd) };
    }
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(TantivyBindingError::InvalidArgument(
            "file must be a regular file".into(),
        ));
    }
    let too_large =
        || TantivyBindingError::InvalidArgument("file exceeds the configured read limit".into());
    if metadata.len() > limit {
        return Err(too_large());
    }
    let mut reader = BufReader::new(file.take(limit + 1));
    let result = parse(&mut reader);
    if result.is_ok() {
        // Parsers may stop early; still enforce the limit if the file grew after stat.
        std::io::copy(&mut reader, &mut std::io::sink())?;
    }
    if reader.get_ref().limit() == 0 {
        return Err(too_large());
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn test_index_exist_directory_not_exist() {
        let result = index_exist("/nonexistent/path/to/index");
        assert!(!result);
    }

    #[test]
    fn test_index_exist_empty_directory() {
        let dir = tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let result = index_exist(path);
        assert!(!result);
    }

    #[test]
    fn test_index_exist_directory_without_meta_json() {
        let dir = tempdir().unwrap();
        let path = dir.path();
        // Create some dummy files but no meta.json
        fs::write(path.join("dummy.txt"), "test").unwrap();
        let result = index_exist(path.to_str().unwrap());
        assert!(!result);
    }

    use std::io::Write;
    #[test]
    fn streaming_reads_detect_growth_and_early_parser_return() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dict");
        for consume in [false, true] {
            std::fs::write(&path, b"word\n").unwrap();
            let err = with_file_in_root(dir.path(), Path::new("dict"), 5, |reader| {
                File::options()
                    .append(true)
                    .open(&path)?
                    .write_all(b"extra")?;
                if consume {
                    let mut bytes = Vec::new();
                    reader.read_to_end(&mut bytes)?;
                    assert_eq!(bytes.len(), 6);
                }
                Ok(())
            })
            .unwrap_err();
            assert!(matches!(err, TantivyBindingError::InvalidArgument(_)));
            assert!(err.to_string().contains("read limit"));
        }
    }

    #[test]
    fn streaming_reads_handle_exact_limit_long_lines_and_invalid_utf8() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dict");
        let text = "a".repeat(20000) + "\nlast";
        std::fs::write(&path, &text).unwrap();
        let lines = with_file_in_root(dir.path(), Path::new("dict"), text.len() as u64, |reader| {
            Ok(reader.lines().collect::<std::io::Result<Vec<_>>>()?)
        })
        .unwrap();
        assert_eq!(lines, vec!["a".repeat(20000), "last".into()]);
        std::fs::write(&path, b"SECRET_MARKER\xff").unwrap();
        let error = with_file_in_root(dir.path(), Path::new("dict"), 64, |reader| {
            Ok(reader.lines().collect::<std::io::Result<Vec<_>>>()?)
        })
        .unwrap_err()
        .to_string();
        assert!(!error.contains("SECRET_MARKER"));
    }
}
