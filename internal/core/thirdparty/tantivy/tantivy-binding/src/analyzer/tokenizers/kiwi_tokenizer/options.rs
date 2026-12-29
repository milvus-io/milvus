//! Per-call controls for the pinned Kiwi C ABI. Do not mutate the shared model.
use std::collections::HashSet;
use std::ffi::c_int;

use serde_json::{Map, Value};

use super::{user_dictionary, AnalyzeOptions};
use crate::error::{Result, TantivyBindingError::InvalidArgument};

// In bit order from include/kiwi/capi.h v0.26.0.
const PATTERNS: &[&str] = &["url", "email", "hashtag", "mention", "serial", "emoji"];
const AFFIXES: &[&str] = &[
    "noun_prefix",
    "noun_suffix",
    "verb_suffix",
    "adj_suffix",
    "adv_suffix",
];

fn mask(key: &str, value: &Value, names: &[&str]) -> Result<c_int> {
    let items = value
        .as_array()
        .ok_or_else(|| InvalidArgument(format!("Kiwi {key} must be an array")))?;
    let mut flags = 0;
    for item in items {
        let bit = names
            .iter()
            .position(|name| item.as_str() == Some(name))
            .ok_or_else(|| InvalidArgument(format!("unknown Kiwi {key} value")))?;
        flags |= 1 << bit;
    }
    Ok(flags)
}

// Kiwi 0.26.0 tagRToString adds -R and -I to some verb/adjective tags.
// Reject typos at creation time, especially an allowlist that would drop all tokens.
const POS_TAGS: &[&str] = &[
    "UN",
    "NNG",
    "NNP",
    "NNB",
    "VV",
    "VA",
    "MAG",
    "NR",
    "NP",
    "VX",
    "MM",
    "MAJ",
    "IC",
    "XPN",
    "XSN",
    "XSV",
    "XSA",
    "XSM",
    "XR",
    "VCP",
    "VCN",
    "SF",
    "SP",
    "SS",
    "SSO",
    "SSC",
    "SE",
    "SO",
    "SW",
    "SB",
    "SL",
    "SH",
    "SN",
    "W_URL",
    "W_EMAIL",
    "W_MENTION",
    "W_HASHTAG",
    "W_SERIAL",
    "W_EMOJI",
    "JKS",
    "JKC",
    "JKG",
    "JKO",
    "JKB",
    "JKV",
    "JKQ",
    "JX",
    "JC",
    "EP",
    "EF",
    "EC",
    "ETN",
    "ETM",
    "Z_CODA",
    "Z_SIOT",
    "USER0",
    "USER1",
    "USER2",
    "USER3",
    "USER4",
    "P",
    "VV-I",
    "VA-I",
    "VX-I",
    "XSA-I",
    "VV-R",
    "VA-R",
    "VX-R",
    "XSA-R",
];

fn tags(key: &str, value: &Value) -> Result<HashSet<String>> {
    let invalid = || InvalidArgument(format!("Kiwi {key} requires an array of POS tags"));
    let items = value.as_array().ok_or_else(invalid)?;
    items
        .iter()
        .map(|item| {
            let tag = item.as_str().ok_or_else(invalid)?;
            if !POS_TAGS.contains(&tag) {
                return Err(invalid());
            }
            Ok(tag.to_owned())
        })
        .collect()
}

pub(super) struct Options {
    pub filter_pos: bool,
    pub surface: bool,
    pub match_options: c_int,
    pub open_ending: bool,
    stop: HashSet<String>,
    keep: Option<HashSet<String>>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            filter_pos: true,
            surface: false,
            match_options: AnalyzeOptions::default().match_options,
            open_ending: false,
            stop: HashSet::new(),
            keep: None,
        }
    }
}

impl Options {
    pub fn parse(params: Option<&Map<String, Value>>) -> Result<Self> {
        let mut opts = Self::default();
        for (key, val) in params.into_iter().flatten() {
            let boolean = || {
                val.as_bool()
                    .ok_or_else(|| InvalidArgument(format!("Kiwi {key} must be a boolean")))
            };
            match key.as_str() {
                "type" if val == "kiwi" => {}
                "filter_pos" => opts.filter_pos = boolean()?,
                "stop_tags" => opts.stop = tags(key, val)?,
                "keep_tags" => {
                    let keep = tags(key, val)?;
                    if keep.is_empty() {
                        return Err(InvalidArgument("Kiwi keep_tags cannot be empty".into()));
                    }
                    opts.keep = Some(keep);
                }
                "form" => {
                    opts.surface = match val.as_str() {
                        Some("morpheme") => false,
                        Some("surface") => true,
                        _ => {
                            return Err(InvalidArgument(
                                "Kiwi form must be morpheme or surface".into(),
                            ))
                        }
                    }
                }
                "match" => {
                    opts.match_options = (opts.match_options & !0x3f) | mask(key, val, PATTERNS)?
                }
                "join_affix" => {
                    let bits = if val.is_array() {
                        mask(key, val, AFFIXES)?
                    } else if boolean()? {
                        0x1f
                    } else {
                        0
                    };
                    opts.match_options |= bits << 17;
                }
                "saisiot" => {
                    opts.match_options |= match val.as_str() {
                        Some("default") => 0,
                        Some("split") => 1 << 25,
                        Some("merge") => 1 << 26,
                        _ => {
                            return Err(InvalidArgument(
                                "Kiwi saisiot must be default, split or merge".into(),
                            ))
                        }
                    }
                }
                "open_ending" => opts.open_ending = boolean()?,
                // Resolved through FileResourcePathHelper before opening the model.
                "system_resource" => {}
                "user_dictionary" => user_dictionary::validate(val)?,
                _ => {
                    let bit = match key.as_str() {
                        "normalize_coda" => 16,
                        "split_complex" => 22,
                        "z_coda" => 23,
                        "compatible_jamo" => 24,
                        "join_particle_yo" => 27,
                        _ => {
                            return Err(InvalidArgument(
                                "unsupported Kiwi tokenizer parameter".into(),
                            ))
                        }
                    };
                    if boolean()? {
                        opts.match_options |= 1 << bit;
                    } else {
                        opts.match_options &= !(1 << bit);
                    }
                }
            }
        }
        if opts
            .keep
            .as_ref()
            .is_some_and(|keep| !keep.is_disjoint(&opts.stop))
        {
            return Err(InvalidArgument(
                "Kiwi stop_tags and keep_tags must not overlap".into(),
            ));
        }
        Ok(opts)
    }

    pub fn needs_tag(&self) -> bool {
        self.filter_pos || self.keep.is_some() || !self.stop.is_empty()
    }

    // A retain list is an explicit replacement for the default POS policy.
    pub fn emit(&self, tag: &str) -> bool {
        if let Some(keep) = &self.keep {
            return keep.contains(tag);
        }
        if self.stop.contains(tag) {
            return false;
        }
        !self.filter_pos || !(punctuation(tag) || tag.starts_with(['J', 'E']))
    }
}

pub(super) fn punctuation(tag: &str) -> bool {
    tag.starts_with('S') && !matches!(tag, "SL" | "SH" | "SN")
}
