use icu_properties::props::{EmojiPresentation, ExtendedPictographic, RegionalIndicator};
use icu_properties::{CodePointSetData, CodePointSetDataBorrowed};
use tantivy::tokenizer::{Token, TokenStream, Tokenizer};
use unicode_segmentation::{UWordBoundIndices, UnicodeSegmentation};

const EXTENDED_PICTOGRAPHIC: CodePointSetDataBorrowed<'static> =
    CodePointSetData::new::<ExtendedPictographic>();
const EMOJI_PRESENTATION: CodePointSetDataBorrowed<'static> =
    CodePointSetData::new::<EmojiPresentation>();
const REGIONAL_INDICATOR: CodePointSetDataBorrowed<'static> =
    CodePointSetData::new::<RegionalIndicator>();

/// UAX #29 tokenizer, selected only when the standard tokenizer opts in.
#[derive(Clone, Default)]
pub struct StandardTokenizer {
    token: Token,
}

impl Tokenizer for StandardTokenizer {
    type TokenStream<'a> = StandardTokenStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> StandardTokenStream<'a> {
        self.token.reset();
        StandardTokenStream {
            boundaries: text.split_word_bound_indices(),
            token: &mut self.token,
        }
    }
}

pub struct StandardTokenStream<'a> {
    boundaries: UWordBoundIndices<'a>,
    token: &'a mut Token,
}

impl TokenStream for StandardTokenStream<'_> {
    fn advance(&mut self) -> bool {
        let Some((offset, text)) = self
            .boundaries
            .by_ref()
            .find(|(_, segment)| is_word_or_emoji(segment))
        else {
            return false;
        };

        self.token.text.clear();
        self.token.text.push_str(text);
        self.token.offset_from = offset;
        self.token.offset_to = offset + text.len();
        self.token.position = self.token.position.wrapping_add(1);
        self.token.position_length = 1;
        true
    }

    fn token(&self) -> &Token {
        self.token
    }

    fn token_mut(&mut self) -> &mut Token {
        self.token
    }
}

pub(super) fn is_word_or_emoji(segment: &str) -> bool {
    segment
        .chars()
        .any(|ch| ch.is_alphanumeric() || is_emoji_character(ch))
}

fn is_emoji_character(ch: char) -> bool {
    EXTENDED_PICTOGRAPHIC.contains(ch)
        || EMOJI_PRESENTATION.contains(ch)
        || REGIONAL_INDICATOR.contains(ch)
        || ch == '\u{20e3}'
}

#[cfg(test)]
mod tests {
    use serde_json as json;
    use tantivy::tokenizer::{SimpleTokenizer, Token, TokenStream, Tokenizer};

    use super::StandardTokenizer;
    use crate::analyzer::tokenizers::{standard_builder, standard_builder_with_params};

    fn collect(tokenizer: &mut StandardTokenizer, text: &str) -> Vec<Token> {
        let mut stream = tokenizer.token_stream(text);
        let mut tokens = Vec::new();
        while stream.advance() {
            tokens.push(stream.token().clone());
        }
        tokens
    }

    #[test]
    fn test_standard_tokenizer_default_matches_tantivy_simple_tokenizer() {
        let texts = [
            "",
            "The 2 QUICK Brown-Foxes dog's 32.3 中文 👩‍🔬",
            "---abc123---DEF_456---",
            "éclair Straße Ελληνικά русский 日本語",
        ];

        for text in texts {
            let mut simple = SimpleTokenizer::default();
            let mut simple_stream = simple.token_stream(text);
            let mut simple_tokens = Vec::new();
            while simple_stream.advance() {
                simple_tokens.push(simple_stream.token().clone());
            }

            let omitted = json::json!({});
            let disabled = json::json!({"uax29": false});
            for builder in [
                standard_builder(),
                standard_builder_with_params(None).unwrap(),
                standard_builder_with_params(omitted.as_object()).unwrap(),
                standard_builder_with_params(disabled.as_object()).unwrap(),
            ] {
                let mut analyzer = builder.build();
                let mut stream = analyzer.token_stream(text);
                let mut tokens = Vec::new();
                while stream.advance() {
                    tokens.push(stream.token().clone());
                }
                assert_eq!(tokens, simple_tokens);
            }
        }
    }

    #[test]
    fn test_standard_tokenizer_uses_uax29_word_boundaries() {
        let text = "O'Reilly can't jump 32.3 feet from 216.239.63.104";
        let tokens = collect(&mut StandardTokenizer::default(), text);

        assert_eq!(
            tokens
                .iter()
                .map(|token| token.text.as_str())
                .collect::<Vec<_>>(),
            vec![
                "O'Reilly",
                "can't",
                "jump",
                "32.3",
                "feet",
                "from",
                "216.239.63.104"
            ]
        );
        assert_eq!(
            tokens
                .iter()
                .map(|token| token.position)
                .collect::<Vec<_>>(),
            (0..tokens.len()).collect::<Vec<_>>()
        );
        for token in tokens {
            assert_eq!(&text[token.offset_from..token.offset_to], token.text);
            assert_eq!(token.position_length, 1);
        }
    }

    #[test]
    fn test_standard_tokenizer_handles_cjk_and_emoji() {
        let tokens = collect(
            &mut StandardTokenizer::default(),
            "中文 仮名遣い カタカナ 한국어 👩‍🔬 🇨🇳 1️⃣",
        );

        assert_eq!(
            tokens
                .iter()
                .map(|token| token.text.as_str())
                .collect::<Vec<_>>(),
            vec![
                "中",
                "文",
                "仮",
                "名",
                "遣",
                "い",
                "カタカナ",
                "한국어",
                "👩‍🔬",
                "🇨🇳",
                "1️⃣"
            ]
        );
    }

    #[test]
    fn test_standard_tokenizer_preserves_legacy_long_token_behavior() -> tantivy::Result<()> {
        use tantivy::collector::Count;
        use tantivy::query::TermQuery;
        use tantivy::schema::{IndexRecordOption, Schema, TEXT};
        use tantivy::tokenizer::MAX_TOKEN_LEN;
        use tantivy::{doc, Index, TantivyDocument, Term};

        let words = [
            "a".repeat(MAX_TOKEN_LEN),
            "a".repeat(MAX_TOKEN_LEN + 1),
            "é".repeat(MAX_TOKEN_LEN / 2),
            "é".repeat(MAX_TOKEN_LEN / 2 + 1),
        ];
        for uax29 in [false, true] {
            let params = json::json!({"uax29": uax29});
            let mut analyzer = standard_builder_with_params(params.as_object())
                .unwrap()
                .build();
            let mut schema = Schema::builder();
            let field = schema.add_text_field("text", TEXT);
            let index = Index::create_in_ram(schema.build());
            index.tokenizers().register("default", analyzer.clone());
            let mut writer = index.writer_with_num_threads::<TantivyDocument>(1, 15_000_000)?;
            for word in &words {
                let text = format!("{word} marker");
                {
                    let mut stream = analyzer.token_stream(&text);
                    assert!(stream.advance());
                    assert_eq!(stream.token().text, *word);
                    assert_eq!(stream.token().offset_from, 0);
                    assert_eq!(stream.token().offset_to, word.len());
                    assert_eq!(stream.token().position, 0);
                    assert!(stream.advance());
                    assert_eq!(stream.token().text, "marker");
                    assert_eq!(stream.token().position, 1);
                    assert!(!stream.advance());
                }
                writer.add_document(doc!(field => text))?;
            }
            writer.commit()?;
            let reader = index.reader()?;
            let searcher = reader.searcher();
            for word in &words {
                let query =
                    TermQuery::new(Term::from_field_text(field, word), IndexRecordOption::Basic);
                let expected = if word.len() <= MAX_TOKEN_LEN { 1 } else { 0 };
                assert_eq!(searcher.search(&query, &Count)?, expected, "uax29={uax29}");
            }
            let marker = TermQuery::new(
                Term::from_field_text(field, "marker"),
                IndexRecordOption::Basic,
            );
            assert_eq!(searcher.search(&marker, &Count)?, words.len());
        }
        Ok(())
    }

    #[test]
    fn test_standard_tokenizer_rejects_invalid_uax29_options() {
        for params in [
            json::json!({"uax29": "true"}),
            json::json!({"uax29": 1}),
            json::json!({"uax29": null}),
        ] {
            assert!(standard_builder_with_params(params.as_object()).is_err());
        }
    }
}
