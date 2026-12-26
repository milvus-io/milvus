// resource options
use super::common::*;
use super::runtime_option::get_options;
use crate::error::{Result, TantivyBindingError};
use serde_json as json;
use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, OnceLock};

pub struct ResourceInfo {
    storage_name: Option<String>,
    resource_map: HashMap<String, i64>,
    resource_file_names: Option<HashMap<String, String>>,
    validate_resource_names: bool,
}

impl ResourceInfo {
    pub fn new() -> Self {
        Self {
            storage_name: None,
            resource_map: HashMap::new(),
            resource_file_names: None,
            validate_resource_names: false,
        }
    }

    pub fn debug(&self) -> String {
        format!(
            "storage_name: {:?}, resource_map: {:?}",
            self.storage_name, self.resource_map
        )
    }

    pub fn from_global_json(value: &json::Value) -> Result<Self> {
        let mut resource_map = HashMap::new();
        let kv = value
            .as_object()
            .ok_or(TantivyBindingError::InternalError(format!(
                "file resource map should be a json map, but got: {}",
                json::to_string(value).unwrap()
            )))?;
        for (key, value) in kv {
            let url = value
                .as_i64()
                .ok_or(TantivyBindingError::InternalError(format!(
                    "file resource id should be integer, but got: {}",
                    json::to_string(value).unwrap()
                )))?;
            resource_map.insert(key.to_string(), url);
        }
        Ok(Self {
            storage_name: None,
            resource_map,
            resource_file_names: None,
            validate_resource_names: false,
        })
    }

    pub fn from_json(value: &json::Value) -> Result<Self> {
        let mut resource_map = HashMap::new();
        let m = value
            .as_object()
            .ok_or(TantivyBindingError::InternalError(format!(
                "extra info should be a json map, but got: {}",
                json::to_string(value).unwrap()
            )))?;

        if let Some(v) = m.get(RESOURCE_MAP_KEY) {
            let kv = v
                .as_object()
                .ok_or(TantivyBindingError::InternalError(format!(
                    "file resource map should be a json map, but got: {}",
                    json::to_string(v).unwrap()
                )))?;
            for (key, value) in kv {
                let url = value
                    .as_i64()
                    .ok_or(TantivyBindingError::InternalError(format!(
                        "file resource id should be integer, but got: {}",
                        json::to_string(value).unwrap()
                    )))?;
                resource_map.insert(key.to_string(), url);
            }
        }

        let mut storage_name = None;
        if let Some(v) = m.get(RESOURCE_STORAGE_NAME_KEY) {
            let name = v
                .as_str()
                .ok_or(TantivyBindingError::InternalError(format!(
                    "storage_name must set as string, but got: {}",
                    json::to_string(v).unwrap()
                )))?
                .to_string();
            storage_name = Some(name)
        }

        // Optional for compatibility with existing runtime/extra-info callers.
        // Validation supplies names and filenames from the same applied snapshot.
        let resource_file_names = m
            .get("resource_file_names")
            .map(|value| {
                json::from_value::<HashMap<String, String>>(value.clone()).map_err(|_| {
                    TantivyBindingError::InternalError(
                        "resource_file_names must map resource names to filenames".to_string(),
                    )
                })
            })
            .transpose()?;

        Ok(Self {
            storage_name,
            resource_map,
            resource_file_names,
            // Set only by the streaming validation boundary after preparation.
            // Global/runtime and per-collection lookups keep system semantics.
            validate_resource_names: m
                .get("validate_resource_names")
                .and_then(json::Value::as_bool)
                .unwrap_or(false),
        })
    }

    fn get_resource_file_path(
        &self,
        resource_name: &str,
        file_name: &str,
    ) -> Result<(i64, PathBuf)> {
        let resource_id = self.resource_map.get(resource_name).ok_or_else(|| {
            let message = format!(
                "file resource: {} not found in local resource list",
                resource_name
            );
            if self.validate_resource_names {
                TantivyBindingError::InvalidArgument(message)
            } else {
                TantivyBindingError::InternalError(message)
            }
        })?;

        if self.validate_resource_names {
            if let Some(file_names) = &self.resource_file_names {
                let expected = file_names.get(resource_name).ok_or_else(|| {
                    TantivyBindingError::InternalError(format!(
                        "file resource {} is missing its filename in the validation snapshot",
                        resource_name
                    ))
                })?;
                if file_name != expected {
                    return Err(TantivyBindingError::InvalidArgument(format!(
                        "file_name {:?} does not match registered filename {:?} for resource {:?}",
                        file_name, expected, resource_name
                    )));
                }
            }
        }

        // Match Go path.Join: an absolute storage root is a cache namespace,
        // not a replacement for the node's cache root.
        let namespace = self
            .storage_name
            .as_deref()
            .unwrap_or("")
            .trim_start_matches('/');
        if *resource_id <= 0
            || Path::new(namespace)
                .components()
                .any(|part| !matches!(part, Component::Normal(_) | Component::CurDir))
        {
            return Err(TantivyBindingError::InternalError(
                "invalid file resource namespace".into(),
            ));
        }

        let base_value =
            get_options(RESOURCE_PATH_KEY).ok_or(TantivyBindingError::InternalError(
                "local_resource_path config not init success".to_string(),
            ))?;

        let base = base_value
            .as_str()
            .ok_or(TantivyBindingError::InternalError(
                "local_resource_path must set as string".to_string(),
            ))?;

        let base = PathBuf::from(base);
        let base = if base.is_absolute() {
            base
        } else {
            std::env::current_dir()?.join(base)
        };
        Ok((
            *resource_id,
            base.join(namespace)
                .join(resource_id.to_string())
                .join(file_name),
        ))
    }
}

pub struct FileResourcePathHelper {
    resources: Arc<ResourceInfo>,
    ids: HashSet<i64>,
    pub(crate) enforce_file_access: bool,
    // All language branches of an index field share one failure record.
    pub(crate) analysis_errors: OnceLock<crate::analyzer::AnalysisErrors>,
    #[cfg(test)]
    pub test_root: Option<PathBuf>,
}

impl FileResourcePathHelper {
    pub fn new(resources: Arc<ResourceInfo>) -> Self {
        Self {
            resources,
            ids: HashSet::new(),
            enforce_file_access: true,
            analysis_errors: OnceLock::new(),
            #[cfg(test)]
            test_root: None,
        }
    }

    // Runtime options belong to this helper, never to the shared resource provider.
    pub fn from_json(extra_info: &str, check_by_default: bool) -> Result<Self> {
        let extra: json::Map<String, json::Value> = if extra_info.is_empty() {
            json::Map::new()
        } else {
            json::from_str(extra_info).map_err(TantivyBindingError::JsonError)?
        };
        let check_file_access = extra
            .get("check_file_access")
            .and_then(json::Value::as_bool)
            .unwrap_or(check_by_default);
        let resources = if extra.contains_key(RESOURCE_MAP_KEY) {
            Arc::new(ResourceInfo::from_json(&json::Value::Object(extra))?)
        } else {
            super::runtime_option::get_global_resource_info()
        };
        let mut helper = Self::new(resources);
        helper.enforce_file_access = check_file_access;
        Ok(helper)
    }

    pub(crate) fn analysis_errors(&self) -> crate::analyzer::AnalysisErrors {
        self.analysis_errors.get_or_init(Default::default).clone()
    }

    pub fn get_resource_file_path(
        &mut self,
        resource_name: &str,
        file_name: &str,
    ) -> Result<PathBuf> {
        let (resource_id, path) = self
            .resources
            .get_resource_file_path(resource_name, file_name)?;
        self.ids.insert(resource_id);
        Ok(path)
    }

    pub fn get_resource_ids(self) -> Vec<i64> {
        self.ids.into_iter().collect()
    }
}
