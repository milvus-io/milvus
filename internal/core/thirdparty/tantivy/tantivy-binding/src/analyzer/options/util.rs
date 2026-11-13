use serde_json as json;
use std::io::BufRead;
use std::path::{Path, PathBuf};

use super::resource_info::FileResourcePathHelper;
use crate::error::{Result, TantivyBindingError};
use crate::util::with_file_in_root;

impl FileResourcePathHelper {
    pub fn read_resource_file(&mut self, params: &json::Value, key: &str) -> Result<Vec<u8>> {
        self.with_resource_file(params, key, |reader| {
            let mut bytes = Vec::new();
            reader.read_to_end(&mut bytes)?;
            Ok(bytes)
        })
    }

    pub(crate) fn with_resource_file<T>(
        &mut self,
        params: &json::Value,
        key: &str,
        parse: impl FnOnce(&mut dyn BufRead) -> Result<T>,
    ) -> Result<T> {
        let path = self.get_resource_path(params, key)?;
        let root_key = if params.get("type").and_then(json::Value::as_str) == Some("local") {
            super::DEFAULT_DICT_PATH_KEY
        } else {
            super::RESOURCE_PATH_KEY
        };
        let limit = super::get_options("max_dict_size")
            .and_then(|v| v.as_u64())
            .unwrap_or(64 * 1024 * 1024);
        self.with_file(root_key, &path, limit, parse)
    }

    pub fn get_resource_path(&mut self, v: &json::Value, resource_key: &str) -> Result<PathBuf> {
        if !v.is_object() {
            return Err(TantivyBindingError::InvalidArgument(format!(
                "file config of {} must be object",
                resource_key
            )));
        }

        let params = v.as_object().unwrap();

        let file_type = params.get("type").ok_or_else(|| {
            TantivyBindingError::InvalidArgument(format!(
                "file type of {} must be set",
                resource_key
            ))
        })?;

        if !file_type.is_string() {
            return Err(TantivyBindingError::InvalidArgument(format!(
                "file type of {} must be string",
                resource_key
            )));
        }

        match file_type.as_str().unwrap() {
            "local" => {
                let path = params.get("path").ok_or_else(|| {
                    TantivyBindingError::InvalidArgument(format!(
                        "file path of local file `{}` must be set",
                        resource_key
                    ))
                })?;

                if !path.is_string() {
                    return Err(TantivyBindingError::InvalidArgument(format!(
                        "file path of local file `{}` must be string",
                        resource_key
                    )));
                }

                let path_str = path.as_str().unwrap();
                Ok(Path::new(path_str).to_path_buf())
            }
            "remote" => {
                let resource_name = params
                    .get("resource_name")
                    .ok_or_else(|| {
                        TantivyBindingError::InvalidArgument(format!(
                            "resource name of remote file `{}` must be set",
                            resource_key
                        ))
                    })?
                    .as_str()
                    .ok_or(TantivyBindingError::InvalidArgument(format!(
                        "remote file resource name of remote file `{}` must be string",
                        resource_key
                    )))?;

                let file_name = params
                    .get("file_name")
                    .ok_or_else(|| {
                        TantivyBindingError::InvalidArgument(format!(
                            "file name of remote file `{}` must be set",
                            resource_key
                        ))
                    })?
                    .as_str()
                    .ok_or(TantivyBindingError::InvalidArgument(format!(
                        "remote file resource name of {} must be string",
                        resource_key
                    )))?;

                if self.enforce_file_access
                    && (file_name.is_empty()
                        || file_name.contains(['/', '\\'])
                        || matches!(file_name, "." | ".."))
                {
                    return Err(TantivyBindingError::InvalidArgument(
                        "file resource name must be a single filename".into(),
                    ));
                }
                self.get_resource_file_path(resource_name, file_name)
            }
            other => Err(TantivyBindingError::InvalidArgument(format!(
                "unsupported file type {} of {}",
                other, resource_key
            ))),
        }
    }

    fn with_file<T>(
        &self,
        root_key: &str,
        path: &Path,
        limit: u64,
        parse: impl FnOnce(&mut dyn BufRead) -> Result<T>,
    ) -> Result<T> {
        if !self.enforce_file_access {
            return parse(&mut std::io::BufReader::new(std::fs::File::open(path)?));
        }
        let root = super::get_options(root_key)
            .and_then(|v| v.as_str().map(PathBuf::from))
            .unwrap_or_default();
        let root = if root_key == super::RESOURCE_PATH_KEY && root.is_relative() {
            std::env::current_dir()?.join(root)
        } else {
            root
        };
        #[cfg(test)]
        let root = self.test_root.clone().unwrap_or(root);
        with_file_in_root(&root, path, limit, parse)
    }

    #[cfg(any(
        feature = "analyzer-remote-tls",
        feature = "analyzer-remote-tls-openssl"
    ))]
    pub(crate) fn read_tls_file(&self, path: &str) -> Result<Vec<u8>> {
        self.with_file("tls_allowed_path", Path::new(path), 1024 * 1024, |reader| {
            let mut bytes = Vec::new();
            reader.read_to_end(&mut bytes)?;
            Ok(bytes)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn remote_filename_cannot_select_another_resource() {
        let mut helper =
            FileResourcePathHelper::new(std::sync::Arc::new(super::super::ResourceInfo::new()));
        for name in [
            "../secret",
            "/secret",
            "..",
            "",
            "nested/file",
            "nested\\file",
        ] {
            let params =
                json::json!({"type":"remote", "resource_name":"dictionary", "file_name":name});
            let err = helper
                .get_resource_path(&params, "test")
                .unwrap_err()
                .to_string();
            assert!(err.contains("single filename"), "{}", err);
        }
    }
}
