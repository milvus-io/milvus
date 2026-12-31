//! Borrow consecutive input slices. Keep delimiters so the sum of chunk
//! lengths is always the byte offset of the next chunk in the original text.

#[derive(Clone, Copy)]
pub(super) struct Limit {
    bytes: usize,
    chars: usize,
}

impl Limit {
    // Sudachi.rs bounds raw input in bytes. Also bound the lattice for ASCII.
    pub(super) const SUDACHI: Self = Self {
        bytes: 49_149,
        chars: 32_768,
    };

    // A single number can span an entire chunk. This budget fits both
    // Kiwi's u16 token length and the text index's maximum term length.
    pub(super) const INDEX: Self = Self {
        bytes: tantivy::tokenizer::MAX_TOKEN_LEN,
        chars: usize::MAX,
    };

    pub(super) fn chunk_len(self, text: &str) -> usize {
        if text.len() <= self.bytes.min(self.chars) {
            return text.len();
        }
        let mut end = text.len().min(self.bytes);
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        if end > self.chars {
            if let Some((offset, _)) = text[..end].char_indices().nth(self.chars) {
                end = offset;
            }
        }
        packed_len(text, end)
    }
}

// Taking the last complete unit that fits is equivalent to split_inclusive
// followed by greedy packing. Only an oversized first unit needs a hard cut.
// Never search past the bounded prefix, even for delimiter-free input.
pub(super) fn packed_len(text: &str, end: usize) -> usize {
    if end == text.len() {
        return end;
    }
    text[..end]
        .char_indices()
        .rev()
        .find(|&(_, ch)| ch.is_whitespace() || matches!(ch, '。' | '、' | '！' | '？'))
        .map_or(end, |(offset, ch)| offset + ch.len_utf8())
}

pub(super) fn chunks(mut text: &str, limit: Limit) -> impl Iterator<Item = &str> {
    std::iter::from_fn(move || {
        if text.is_empty() {
            return None;
        }
        let (chunk, rest) = text.split_at(limit.chunk_len(text));
        text = rest;
        Some(chunk)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packs_whole_units_and_only_hard_cuts_oversized_units() {
        let limit = Limit {
            bytes: 10,
            chars: usize::MAX,
        };
        let split = |text: &'static str| chunks(text, limit).collect::<Vec<_>>();
        assert!(split("").is_empty());
        assert_eq!(split("a。b、c "), ["a。b、c "]);
        assert_eq!(
            split("a。b、c 123456789012 z"),
            ["a。b、c ", "1234567890", "12 z"]
        );
        // Even a short leading unit is preserved when the next one is too long.
        assert_eq!(split("a 123456789012 z"), ["a ", "1234567890", "12 z"]);
        assert_eq!(split("a！b？c　d"), ["a！b？", "c　d"]);
        assert_eq!(split("a\n\tb\r\n12345"), ["a\n\tb\r\n", "12345"]);
        assert_eq!(split("𠮷𠮷𠮷 猫"), ["𠮷𠮷", "𠮷 猫"]);
    }

    #[test]
    fn chunking_preserves_words_until_a_limit_is_reached() {
        for text in [
            "東京 ".repeat(3333) + "大阪",
            "hello ".repeat(1666) + "Milvus",
            "a".repeat(32_768),
            "字".repeat(16_383),
            "あ".repeat(10_000) + &"x".repeat(19_149),
        ] {
            assert_eq!(Limit::SUDACHI.chunk_len(&text), text.len());
        }
        assert_eq!(Limit::SUDACHI.chunk_len(&"a".repeat(32_769)), 32_768);
        assert_eq!(
            Limit::SUDACHI.chunk_len(&("a".repeat(32_767) + "中Z")),
            32_770
        );
        assert_eq!(Limit::SUDACHI.chunk_len(&"é".repeat(24_575)), 49_148);
        assert_eq!(Limit::SUDACHI.chunk_len(&"字".repeat(16_384)), 49_149);
        assert_eq!(Limit::SUDACHI.chunk_len(&"𠮷".repeat(12_288)), 49_148);
        assert_eq!(
            Limit::SUDACHI.chunk_len(&("字".repeat(16_382) + "𠮷")),
            49_146
        );
    }

    #[test]
    fn moves_partial_words_to_the_next_chunk() {
        let text = "a".repeat(20_000) + "。next " + &"b".repeat(20_000);
        assert_eq!(&text[Limit::SUDACHI.chunk_len(&text)..], "b".repeat(20_000));
        let text = "a".repeat(32_764) + " Milvus";
        assert_eq!(&text[Limit::SUDACHI.chunk_len(&text)..], "Milvus");
        let text = "猫".repeat(16_381) + "　大阪";
        assert_eq!(&text[Limit::SUDACHI.chunk_len(&text)..], "大阪");

        for limit in [Limit::INDEX, Limit::SUDACHI] {
            let text = "猫".repeat(limit.bytes / 3 - 1) + "。大阪";
            assert_eq!(&text[limit.chunk_len(&text)..], "大阪");
            // Without a delimiter the byte cap still applies.
            let text = "猫".repeat(limit.bytes / 3 - 1) + "大阪";
            assert_eq!(&text[limit.chunk_len(&text)..], "阪");
        }
    }

    #[test]
    fn chunking_preserves_every_byte_and_makes_progress() {
        let input = format!(
            "{}。{}\t！  {}",
            "𠮷".repeat(9000),
            "字".repeat(22000),
            "a".repeat(100_000)
        );
        assert_eq!(Limit::SUDACHI.chunk_len(&input), 36_003);
        for limit in [Limit::SUDACHI, Limit::INDEX] {
            let mut offset = 0;
            for chunk in chunks(&input, limit) {
                assert!(!chunk.is_empty() && chunk.len() <= limit.bytes);
                assert!(chunk.chars().count() <= limit.chars);
                assert_eq!(chunk, &input[offset..offset + chunk.len()]);
                offset += chunk.len();
            }
            assert_eq!(offset, input.len());
        }
    }
}
