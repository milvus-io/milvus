/// A content-relative byte interval [start, end). Endpoints may lie inside
/// a UTF-8 code point; the returned content remains valid UTF-8.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Span {
    pub start: u64,
    pub end: u64,
}

/// A full line including its original terminal LF, or an individual occurrence.
#[derive(Debug, Eq, PartialEq)]
pub struct Line {
    /// One-based logical line number within the original field.
    pub line_number: u64,
    /// Zero-based UTF-8 byte offset of this item in the original field.
    pub line_start_offset: u64,
    pub content: Box<str>,
    /// Set by line selection, independently of span enumeration.
    pub is_match: bool,
    /// Empty for context and omitted items. Zero-width matches retain a span.
    pub spans: Box<[Span]>,
}

#[derive(Debug, Default, Eq, PartialEq)]
pub struct TextResult {
    pub matched: bool,
    /// Summary count in matching lines, or occurrences for Count with only_matching.
    pub count: u64,
    pub complete: bool,
    pub lines: Box<[Line]>,
}

/// Owns all data independently of the input, session and plan. One entry per
/// input, including unselected fields. There are no partial successful results.
#[derive(Debug, Default, Eq, PartialEq)]
pub struct BatchResult {
    pub texts: Box<[TextResult]>,
}
