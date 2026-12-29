use super::common::*;
use super::resource_info::ResourceInfo;
use crate::error::{Result, TantivyBindingError};
use once_cell::sync::Lazy;
use serde_json as json;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

static GLOBAL_OPTIONS: Lazy<RuntimeOption> = Lazy::new(RuntimeOption::new);

pub fn set_options(params: &String) -> Result<()> {
    GLOBAL_OPTIONS.set_json(params)
}

pub fn get_options(key: &str) -> Option<json::Value> {
    GLOBAL_OPTIONS.get(key)
}

pub(crate) fn empty_on_error() -> bool {
    GLOBAL_OPTIONS.empty_on_error.load(Ordering::Relaxed)
}

pub fn get_lindera_download_url(kind: &str) -> Option<Vec<String>> {
    GLOBAL_OPTIONS.get_lindera_download_urls(kind)
}

pub(super) fn get_global_resource_info() -> Arc<ResourceInfo> {
    GLOBAL_OPTIONS.inner.read().unwrap().resource_info.clone()
}

// analyzer options
struct RuntimeOption {
    inner: RwLock<RuntimeOptionInner>,
    // Read once per input, including on existing indexing workers. The flag
    // is independent of the dictionary and resource maps.
    empty_on_error: AtomicBool,
}

impl RuntimeOption {
    fn new() -> Self {
        return RuntimeOption {
            inner: RwLock::new(RuntimeOptionInner::new()),
            empty_on_error: AtomicBool::new(false),
        };
    }

    fn set_json(&self, json_params: &String) -> Result<()> {
        let mut w = self.inner.write().unwrap();
        if let Some(empty) = w.set_json(json_params)? {
            self.empty_on_error.store(empty, Ordering::Relaxed);
        }
        Ok(())
    }

    fn get(&self, key: &str) -> Option<json::Value> {
        let r = self.inner.read().unwrap();
        r.params.get(key).map(|v| v.clone())
    }

    fn get_lindera_download_urls(&self, kind: &str) -> Option<Vec<String>> {
        let r = self.inner.read().unwrap();
        r.lindera_download_urls.get(kind).map(|v| v.clone())
    }
}

struct RuntimeOptionInner {
    params: HashMap<String, json::Value>,
    resource_info: Arc<ResourceInfo>, // resource name -> resource id
    lindera_download_urls: HashMap<String, Vec<String>>, // dict name -> url
}

impl RuntimeOptionInner {
    fn new() -> Self {
        RuntimeOptionInner {
            params: HashMap::new(),
            resource_info: Arc::new(ResourceInfo::new()),
            lindera_download_urls: HashMap::new(),
        }
    }

    fn set_json(&mut self, json_params: &str) -> Result<Option<bool>> {
        let v = json::from_str::<json::Value>(json_params)
            .map_err(|e| TantivyBindingError::JsonError(e))?;

        let m = v.as_object().ok_or(TantivyBindingError::InternalError(
            "analyzer params should be json map".to_string(),
        ))?;

        // Resource updates omit on_error. Publish a new policy only after
        // validating the complete update, keeping the last good value on error.
        let empty = match m.get("on_error") {
            None => None,
            Some(value) => match value.as_str() {
                Some("panic") => Some(false),
                Some("empty") => Some(true),
                _ => {
                    return Err(TantivyBindingError::InvalidArgument(
                        "function.analyzer.on_error must be panic or empty".into(),
                    ))
                }
            },
        };
        // Validate both lists before publishing any part of a mirror update.
        for key in [SUDACHI_DOWNLOAD_KEY, KIWI_DOWNLOAD_KEY] {
            if let Some(value) = m.get(key) {
                let valid = value.as_array().is_some_and(|items| {
                    items.iter().all(|item| {
                        item.as_str()
                            .and_then(|s| url::Url::parse(s).ok())
                            .is_some_and(|url| url.scheme() == "https" && url.has_host())
                    })
                });
                if !valid {
                    return Err(TantivyBindingError::InvalidArgument(format!(
                        "{key} must be a list of HTTPS URLs"
                    )));
                }
            }
        }
        for (key, value) in m.to_owned() {
            if key != "on_error" {
                self.set(key, value)?;
            }
        }

        Ok(empty)
    }

    fn set(&mut self, key: String, value: json::Value) -> Result<()> {
        // cache linera download map
        if key == LINDERA_DOWNLOAD_KEY {
            self.lindera_download_urls = HashMap::new();

            let m = value.as_object().ok_or(TantivyBindingError::InternalError(
                "lindera download urls should be a json map".to_string(),
            ))?;

            for (key, value) in m {
                let array = value.as_array().ok_or(TantivyBindingError::InternalError(
                    "lindera download urls should be list".to_string(),
                ))?;

                if !array.iter().all(|v| v.is_string()) {
                    return Err(TantivyBindingError::InternalError(
                        "all elements in lindera download urls must be string".to_string(),
                    ));
                }

                let urls = array
                    .iter()
                    .filter_map(|v| v.as_str().map(|s| s.to_string()))
                    .collect();
                self.lindera_download_urls.insert(key.to_string(), urls);
            }
            return Ok(());
        }

        if key == RESOURCE_MAP_KEY {
            self.resource_info = Arc::new(ResourceInfo::from_global_json(&value)?);
            return Ok(());
        }

        self.params.insert(key, value);
        return Ok(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_mirrors_are_operator_https_lists() {
        let runtime = RuntimeOption::new();
        let update = |params: json::Value| runtime.set_json(&params.to_string());
        let urls = json::json!(["https://mirror.example/core.whl"]);
        update(json::json!({"sudachi_download_urls": urls, "kiwi_download_urls": []})).unwrap();
        for bad in [
            json::json!(null),
            json::json!("url"),
            json::json!([1]),
            json::json!(["file:///tmp/model"]),
            json::json!(["http://mirror.example"]),
        ] {
            assert!(
                update(json::json!({"sudachi_download_urls": [], "kiwi_download_urls": bad}))
                    .is_err()
            );
            assert_eq!(runtime.get(SUDACHI_DOWNLOAD_KEY).as_ref(), Some(&urls));
        }
    }

    #[test]
    fn analyzer_on_error_defaults_to_panic_and_survives_resource_updates() {
        let runtime = RuntimeOption::new();
        let empty = || runtime.empty_on_error.load(Ordering::Relaxed);
        let update = |params: json::Value| runtime.set_json(&params.to_string());
        assert!(!empty());
        update(json::json!({"on_error":"empty"})).unwrap();
        assert!(empty());
        update(json::json!({"resource_map":{"terms":42}})).unwrap();
        assert!(empty());
        assert!(update(json::json!({"on_error":"panic","resource_map":null})).is_err());
        assert!(empty());
        update(json::json!({"on_error":"panic"})).unwrap();
        assert!(!empty());
    }
}
