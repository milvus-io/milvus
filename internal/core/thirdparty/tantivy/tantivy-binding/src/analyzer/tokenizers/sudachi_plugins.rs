//! Analyzer-local Sudachi plugins. The verified lexicon, grammar and OOV
//! providers stay on the shared dictionary, including for custom analyzers.
use std::collections::HashSet;
use std::sync::Arc;

use serde_json::Value;
use sudachi::config::Config;
use sudachi::dic::dictionary::JapaneseDictionary;
use sudachi::dic::grammar::Grammar;
use sudachi::dic::lexicon_set::LexiconSet;
use sudachi::dic::{DictionaryAccess, LexiconAccess};
use sudachi::error::SudachiResult;
use sudachi::input_text::{InputBuffer, InputEditor};
use sudachi::plugin::input_text::InputTextPlugin;
use sudachi::plugin::oov::OovProviderPlugin;
use sudachi::plugin::path_rewrite::PathRewritePlugin;
use sudachi::plugin::PluginCategory;
use unicode_normalization::{char::compose, UnicodeNormalization};

use crate::error::{Result, TantivyBindingError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum InputNormalization {
    Default,
    WidthOnly,
    None,
}

type InputPlugin = Box<dyn InputTextPlugin + Sync + Send>;
type PathPlugin = Box<dyn PathRewritePlugin + Sync + Send>;

pub(super) struct ConfiguredDictionary {
    pub(super) inner: Arc<JapaneseDictionary>,
    // None delegates to the dictionary. An empty override disables the chain.
    input: Option<Vec<InputPlugin>>,
    path: Option<Vec<PathPlugin>>,
}

impl ConfiguredDictionary {
    pub(super) fn new(
        inner: Arc<JapaneseDictionary>,
        normalization: InputNormalization,
        exclude: HashSet<char>,
        join_numeric: bool,
        normalize_numeric: bool,
        join_katakana: bool,
    ) -> Result<Self> {
        let input = match normalization {
            InputNormalization::Default if exclude.is_empty() => None,
            InputNormalization::Default => Some(input_with_exclusions(inner.grammar(), exclude)?),
            InputNormalization::WidthOnly => {
                let width: InputPlugin = Box::new(Normalizer::WidthOnly(exclude));
                Some(vec![width])
            }
            InputNormalization::None => Some(Vec::new()),
        };
        let path = if join_numeric && normalize_numeric && join_katakana {
            None
        } else {
            Some(path_plugins(
                inner.grammar(),
                join_numeric,
                normalize_numeric,
                join_katakana,
            )?)
        };
        Ok(Self { inner, input, path })
    }
}

impl LexiconAccess for ConfiguredDictionary {
    fn lexicon(&self) -> &LexiconSet<'_> {
        self.inner.lexicon()
    }
}

impl DictionaryAccess for ConfiguredDictionary {
    fn grammar(&self) -> &Grammar<'_> {
        self.inner.grammar()
    }

    fn input_text_plugins(&self) -> &[InputPlugin] {
        self.input
            .as_deref()
            .unwrap_or_else(|| self.inner.input_text_plugins())
    }

    fn oov_provider_plugins(&self) -> &[Box<dyn OovProviderPlugin + Sync + Send>] {
        self.inner.oov_provider_plugins()
    }

    fn path_rewrite_plugins(&self) -> &[PathPlugin] {
        self.path
            .as_deref()
            .unwrap_or_else(|| self.inner.path_rewrite_plugins())
    }
}

fn plugin_error() -> TantivyBindingError {
    TantivyBindingError::InternalError("failed to initialize embedded Sudachi plugins".into())
}

// Only inspect the pinned embedded configuration. Never pass analyzer parameters
// to the Sudachi plugin loader, which also accepts external libraries.
fn plugin_name(settings: &Value) -> Result<&str> {
    settings["class"]
        .as_str()
        .and_then(|name| name.rsplit('.').next())
        .ok_or_else(plugin_error)
}

fn input_with_exclusions(
    grammar: &Grammar,
    mut exclude: HashSet<char>,
) -> Result<Vec<InputPlugin>> {
    let cfg = Config::new_embedded().map_err(|_| plugin_error())?;
    let mut plugins = Vec::new();
    for settings in &cfg.input_text_plugins {
        let name = plugin_name(settings)?;
        let mut plugin =
            <dyn InputTextPlugin as PluginCategory>::bundled_impl(name).ok_or_else(plugin_error)?;
        plugin
            .set_up(settings, &cfg, grammar)
            .map_err(|_| plugin_error())?;
        if name == "DefaultInputTextPlugin" {
            plugin = Box::new(Normalizer::Except(plugin, std::mem::take(&mut exclude)));
        }
        plugins.push(plugin);
    }
    if !exclude.is_empty() {
        return Err(plugin_error());
    }
    Ok(plugins)
}

fn path_plugins(
    grammar: &Grammar,
    join_numeric: bool,
    normalize_numeric: bool,
    join_katakana: bool,
) -> Result<Vec<PathPlugin>> {
    let cfg = Config::new_embedded().map_err(|_| plugin_error())?;
    let mut plugins = Vec::new();
    for settings in &cfg.path_rewrite_plugins {
        let name = plugin_name(settings)?;
        let mut options = settings.clone();
        match name {
            "JoinNumericPlugin" if !join_numeric => continue,
            "JoinNumericPlugin" => options["enableNormalize"] = Value::Bool(normalize_numeric),
            "JoinKatakanaOovPlugin" if !join_katakana => continue,
            _ => {}
        }
        let mut plugin = <dyn PathRewritePlugin as PluginCategory>::bundled_impl(name)
            .ok_or_else(plugin_error)?;
        plugin
            .set_up(&options, &cfg, grammar)
            .map_err(|_| plugin_error())?;
        plugins.push(plugin);
    }
    Ok(plugins)
}

enum Normalizer {
    WidthOnly(HashSet<char>),
    Except(InputPlugin, HashSet<char>),
}

impl InputTextPlugin for Normalizer {
    fn set_up(&mut self, _: &Value, _: &Config, _: &Grammar) -> SudachiResult<()> {
        // The wrapped plugin is already configured from the embedded settings.
        Ok(())
    }

    fn rewrite(&self, input: &mut InputBuffer) -> SudachiResult<()> {
        if let Self::Except(plugin, exclude) = self {
            if !input.current().chars().any(|ch| exclude.contains(&ch)) {
                return plugin.rewrite(input);
            }
        }
        // As in InputTextPlugin::rewrite, only call the edit hook inside the
        // buffer transaction. Both variants work on UTF-8 byte boundaries.
        #[allow(deprecated)]
        input.with_editor(|buffer, edit| self.rewrite_impl(buffer, edit))
    }

    fn rewrite_impl<'a>(
        &'a self,
        input: &InputBuffer,
        mut edit: InputEditor<'a>,
    ) -> SudachiResult<InputEditor<'a>> {
        match self {
            Self::WidthOnly(exclude) => fold_width(input.current(), exclude, &mut edit),
            Self::Except(plugin, exclude) => {
                normalize_runs(input.current(), plugin.as_ref(), exclude, &mut edit)?;
            }
        }
        Ok(edit)
    }
}

fn fold_width(text: &str, exclude: &HashSet<char>, edit: &mut InputEditor<'_>) {
    let mut chars = text.char_indices().peekable();
    while let Some((start, ch)) = chars.next() {
        if exclude.contains(&ch) {
            continue;
        }
        let mut end = start + ch.len_utf8();
        let replacement = match ch {
            '！'..='～' => char::from(b'!' + (ch as u32 - '！' as u32) as u8),
            '　' => ' ',
            '｡'..='ﾟ' => {
                // Halfwidth kana have a single width equivalent. Only consume a
                // following voice mark when it actually composes with this kana.
                let base = std::iter::once(ch).nfkc().next().unwrap_or(ch);
                let mark = chars.peek().and_then(|&(_, next)| {
                    if exclude.contains(&next) {
                        return None;
                    }
                    let combining = match next {
                        'ﾞ' => '\u{3099}',
                        'ﾟ' => '\u{309a}',
                        _ => return None,
                    };
                    compose(base, combining).map(|combined| (combined, next.len_utf8()))
                });
                if let Some((combined, size)) = mark {
                    chars.next();
                    end += size;
                    combined
                } else {
                    base
                }
            }
            _ => continue,
        };
        edit.replace_char(start..end, replacement);
    }
}

fn normalize_runs(
    text: &str,
    plugin: &dyn InputTextPlugin,
    exclude: &HashSet<char>,
    edit: &mut InputEditor<'_>,
) -> SudachiResult<()> {
    // Excluded characters also interrupt multi-character rewrite.def matches.
    // Reuse one scratch buffer for all uninterrupted runs in this input.
    let mut scratch = InputBuffer::new();
    let mut start = 0;
    let boundaries = text
        .char_indices()
        .filter(|(_, ch)| exclude.contains(ch))
        .map(|(i, ch)| (i, ch.len_utf8()))
        .chain(std::iter::once((text.len(), 0)));
    for (end, skip) in boundaries {
        if start < end {
            let run = &text[start..end];
            scratch.reset().push_str(run);
            scratch.start_build()?;
            plugin.rewrite(&mut scratch)?;
            // Replay each scalar's source range. For an expansion Sudachi maps
            // the first scalar to the source and the rest to empty ranges at
            // its end. Replacing a whole run would lose every inner boundary.
            for (i, ch) in scratch.current().char_indices() {
                let from = scratch.get_original_index(i);
                let to = scratch.get_original_index(i + ch.len_utf8());
                if &run[from..to] != ch.encode_utf8(&mut [0; 4]) {
                    edit.replace_char(start + from..start + to, ch);
                }
            }
        }
        start = end + skip;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn offsets(input: &InputBuffer) -> Vec<usize> {
        input
            .current()
            .char_indices()
            .map(|(i, _)| i)
            .chain(std::iter::once(input.current().len()))
            .map(|i| input.get_original_index(i))
            .collect()
    }

    #[test]
    fn width_only_preserves_case_units_and_original_offsets() {
        let mut input = InputBuffer::from("ＡＢ　ｶﾞﾊﾟﾙ!㎡A²℃｡｢｣､");
        Normalizer::WidthOnly(HashSet::new())
            .rewrite(&mut input)
            .unwrap();
        assert_eq!(input.current(), "AB ガパル!㎡A²℃。「」、");
        assert_eq!(
            offsets(&input),
            [0, 3, 6, 9, 15, 21, 24, 25, 28, 29, 31, 34, 37, 40, 43, 46]
        );
    }

    #[test]
    fn width_exclusions_break_kana_composition() {
        let mut input = InputBuffer::from("Ａｶﾞ！　");
        Normalizer::WidthOnly(HashSet::from(['Ａ', 'ﾞ']))
            .rewrite(&mut input)
            .unwrap();
        assert_eq!(input.current(), "Ａカﾞ! ");
        assert_eq!(offsets(&input), [0, 3, 6, 9, 12, 15]);
    }

    #[test]
    fn default_replays_expansions_contractions_and_exclusions() {
        use sudachi::plugin::input_text::default_input_text::DefaultInputTextPlugin;
        let cfg = Config::new_embedded().unwrap();
        let mut native = DefaultInputTextPlugin::default();
        native
            .set_up(&cfg.input_text_plugins[0], &cfg, &Grammar::empty())
            .unwrap();
        let plugin = Normalizer::Except(Box::new(native), HashSet::from(['㎡', '℃']));
        let mut input = InputBuffer::from("㍿ｶﾞ㎡Ａ⑴");
        plugin.rewrite(&mut input).unwrap();
        assert_eq!(input.current(), "株式会社ガ㎡a(1)");
        assert_eq!(offsets(&input), [0, 3, 3, 3, 3, 9, 12, 15, 18, 18, 18]);

        let mut input = InputBuffer::from("30㎡10万円／30℃MAX");
        plugin.rewrite(&mut input).unwrap();
        assert_eq!(input.current(), "30㎡10万円/30℃max");
    }
}
