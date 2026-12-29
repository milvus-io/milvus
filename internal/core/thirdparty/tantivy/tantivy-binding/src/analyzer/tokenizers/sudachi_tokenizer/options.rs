//! Accept only documented analyzer options, never a native plugin configuration.
use std::collections::HashSet;

use serde_json::{Map, Value};
use sudachi::analysis::Mode;

use super::{sudachi_user_dictionary, InputNormalization};
use crate::error::{Result, TantivyBindingError::InvalidArgument};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Form {
    Normalized,
    Surface,
    Dictionary,
    Reading,
}

pub(super) struct Options<'a> {
    pub mode: Mode,
    pub form: Form,
    pub filter_pos: bool,
    pub stop_tags: Vec<Vec<&'a str>>,
    pub input_normalization: InputNormalization,
    pub nfkc_exclude: HashSet<char>,
    pub join_numeric: bool,
    pub normalize_numeric: bool,
    pub join_katakana: bool,
    pub user_dictionary: Option<&'a Value>,
}

impl<'a> Options<'a> {
    pub fn parse(params: Option<&'a Map<String, Value>>) -> Result<Self> {
        let mut options = Self {
            mode: Mode::A,
            form: Form::Normalized,
            filter_pos: true,
            stop_tags: Vec::new(),
            input_normalization: InputNormalization::Default,
            nfkc_exclude: HashSet::new(),
            join_numeric: true,
            normalize_numeric: true,
            join_katakana: true,
            user_dictionary: None,
        };
        for (key, value) in params.into_iter().flatten() {
            let boolean = || {
                value
                    .as_bool()
                    .ok_or_else(|| InvalidArgument(format!("sudachi {key} must be a boolean")))
            };
            let array = || {
                value
                    .as_array()
                    .ok_or_else(|| InvalidArgument(format!("sudachi {key} must be an array")))
            };
            match key.as_str() {
                "type" if value == "sudachi" => {}
                "mode" => {
                    options.mode = match value.as_str() {
                        Some("A") => Mode::A,
                        Some("B") => Mode::B,
                        Some("C") => Mode::C,
                        _ => return Err(InvalidArgument("sudachi mode must be A, B or C".into())),
                    }
                }
                "form" => {
                    options.form =
                        match value.as_str() {
                            Some("normalized") => Form::Normalized,
                            Some("surface") => Form::Surface,
                            Some("dictionary") => Form::Dictionary,
                            Some("reading") => Form::Reading,
                            _ => return Err(InvalidArgument(
                                "sudachi form must be normalized, surface, dictionary or reading"
                                    .into(),
                            )),
                        }
                }
                "input_normalization" => {
                    options.input_normalization =
                        match value.as_str() {
                            Some("default") => InputNormalization::Default,
                            Some("width_only") => InputNormalization::WidthOnly,
                            Some("none") => InputNormalization::None,
                            _ => return Err(InvalidArgument(
                                "sudachi input_normalization must be default, width_only or none"
                                    .into(),
                            )),
                        }
                }
                "nfkc_exclude" => {
                    for item in array()? {
                        let mut chars = item.as_str().unwrap_or_default().chars();
                        match (chars.next(), chars.next()) {
                            (Some(c), None) if c != '\0' => {
                                options.nfkc_exclude.insert(c);
                            }
                            _ => {
                                return Err(InvalidArgument(
                                    "sudachi nfkc_exclude requires one character per entry".into(),
                                ))
                            }
                        }
                    }
                }
                "filter_pos" => options.filter_pos = boolean()?,
                "stop_tags" => {
                    for item in array()? {
                        let tag: Vec<_> = item
                            .as_str()
                            .unwrap_or_default()
                            .split(',')
                            .map(str::trim)
                            .collect();
                        if tag.len() > 6 || tag.iter().any(|component| component.is_empty()) {
                            return Err(InvalidArgument("sudachi stop_tags requires nonempty POS names or comma-separated POS prefixes".into()));
                        }
                        options.stop_tags.push(tag);
                    }
                }
                "join_numeric" => options.join_numeric = boolean()?,
                "normalize_numeric" => options.normalize_numeric = boolean()?,
                "join_katakana" => options.join_katakana = boolean()?,
                // Resolved through FileResourcePathHelper before opening the model.
                "system_resource" => {}
                "user_dictionary" => {
                    sudachi_user_dictionary::validate(value)?;
                    options.user_dictionary = Some(value);
                }
                _ => {
                    return Err(InvalidArgument(
                        "unsupported sudachi tokenizer parameter".into(),
                    ))
                }
            }
        }
        if options.input_normalization == InputNormalization::None
            && !options.nfkc_exclude.is_empty()
        {
            return Err(InvalidArgument(
                "sudachi nfkc_exclude requires input normalization".into(),
            ));
        }
        // Numeric normalization is performed by JoinNumericPlugin itself.
        if !options.join_numeric {
            if params.is_some_and(|p| p.contains_key("normalize_numeric"))
                && options.normalize_numeric
            {
                return Err(InvalidArgument(
                    "sudachi normalize_numeric requires join_numeric".into(),
                ));
            }
            options.normalize_numeric = false;
        }
        Ok(options)
    }
}
