use std::{
    mem::size_of,
    sync::{Arc, Barrier},
};

use crate::{
    session::ResultOverhead, BatchResult, Boundary, CaseMode, CompileLimits, Error, InputKind,
    LimitKind, Line, MatchOptions, PatternKind, Plan, Session, Span, TextResult,
};

fn compile_limits() -> CompileLimits {
    CompileLimits {
        max_regex_bytes: 8 * 1024 * 1024,
        max_dfa_cache_bytes: 1024 * 1024,
    }
}

fn execution_limits() -> u64 {
    32 * 1024 * 1024
}

fn plan(patterns: &[&str], options: MatchOptions) -> Plan {
    Plan::compile(
        &patterns.iter().map(|s| s.as_bytes()).collect::<Vec<_>>(),
        options,
        compile_limits(),
    )
    .unwrap()
}

fn search(patterns: &[&str], options: MatchOptions, inputs: &[&str]) -> BatchResult {
    Session::new(&plan(patterns, options))
        .execute_accounted(
            &inputs.iter().map(|s| s.as_bytes()).collect::<Vec<_>>(),
            execution_limits(),
            ResultOverhead::default(),
        )
        .unwrap()
}

// Compare logical-line spans independently of retained output terminators.
fn rows(result: &TextResult) -> Vec<(&str, Vec<(u64, u64)>)> {
    result
        .lines
        .iter()
        .map(|line| {
            (
                line.content.strip_suffix('\n').unwrap_or(&line.content),
                line.spans.iter().map(|s| (s.start, s.end)).collect(),
            )
        })
        .collect()
}

#[test]
fn matching_lines_and_spans_remain_aligned_with_all_inputs() {
    let r = search(
        &["error"],
        MatchOptions::default(),
        &["done", "error: error\nnext", "错误：error", ""],
    );
    assert_eq!(r.texts.len(), 4);
    assert!(r.texts[0].lines.is_empty());
    assert_eq!(rows(&r.texts[1]), [("error: error", vec![(0, 5), (7, 12)])]);
    assert_eq!(rows(&r.texts[2]), [("错误：error", vec![(9, 14)])]);
    assert!(r.texts[3].lines.is_empty());
}

#[test]
fn combined_patterns_use_order_and_do_not_duplicate_occurrences() {
    let a = search(&["a", "ab", "a"], MatchOptions::default(), &["ab ab"]);
    assert_eq!(rows(&a.texts[0]), [("ab ab", vec![(0, 1), (3, 4)])]);
    let b = search(&["ab", "a"], MatchOptions::default(), &["ab ab"]);
    assert_eq!(rows(&b.texts[0]), [("ab ab", vec![(0, 2), (3, 5)])]);
    let c = search(&["aba"], MatchOptions::default(), &["ababa"]);
    assert_eq!(rows(&c.texts[0]), [("ababa", vec![(0, 3)])]);
}

#[test]
fn literals_case_and_inline_flags() {
    let opts = MatchOptions {
        pattern_kind: PatternKind::Literal,
        case_mode: CaseMode::Insensitive,
        ..Default::default()
    };
    let r = search(&["a.b", "(?-u)"], opts, &["A.B axb (?-u)", "a\nb"]);
    assert_eq!(
        rows(&r.texts[0]),
        [("A.B axb (?-u)", vec![(0, 3), (8, 13)])]
    );
    assert!(r.texts[1].lines.is_empty());
    let r = search(&["(?i:a)b"], MatchOptions::default(), &["Ab AB ab"]);
    assert_eq!(rows(&r.texts[0]), [("Ab AB ab", vec![(0, 2), (6, 8)])]);
    let r = search(
        &["é"],
        MatchOptions {
            case_mode: CaseMode::Insensitive,
            ..Default::default()
        },
        &["É é"],
    );
    assert_eq!(rows(&r.texts[0]), [("É é", vec![(0, 2), (3, 5)])]);
}

#[test]
fn word_and_line_boundaries_follow_the_builder() {
    let word = MatchOptions {
        boundary: Boundary::Word,
        ..Default::default()
    };
    let r = search(&["-2"], word, &["foo -2 bar x-2 -2x"]);
    assert_eq!(rows(&r.texts[0]), [("foo -2 bar x-2 -2x", vec![(4, 6)])]);
    let r = search(
        &["error"],
        MatchOptions {
            boundary: Boundary::Line,
            ..Default::default()
        },
        &["error\nerror extra\n error\nerror"],
    );
    assert_eq!(
        rows(&r.texts[0]),
        [("error", vec![(0, 5)]), ("error", vec![(0, 5)])]
    );
}

#[test]
fn lf_policy_preserves_cr_whitespace_nul_and_bom() {
    let r = search(
        &["error"],
        MatchOptions::default(),
        &["  error\t\r\n\0error\n\u{feff}error\nerror"],
    );
    assert_eq!(
        rows(&r.texts[0]),
        [
            ("  error\t\r", vec![(2, 7)]),
            ("\0error", vec![(1, 6)]),
            ("\u{feff}error", vec![(3, 8)]),
            ("error", vec![(0, 5)])
        ]
    );
    let r = search(&[r"\x00"], MatchOptions::default(), &["a\0b"]);
    assert_eq!(rows(&r.texts[0]), [("a\0b", vec![(1, 2)])]);
}

#[test]
fn byte_mode_preserves_partial_character_spans_and_context() {
    let mut session = Session::new(&plan(&[r"(?-u:.)"], MatchOptions::default()));
    assert!(matches!(
        session.execute_accounted(&[b"\xff"], execution_limits(), ResultOverhead::default()),
        Err(Error::InvalidUtf8 {
            kind: InputKind::Text,
            ..
        })
    ));
    for context in [0, 1] {
        let options = MatchOptions {
            before_context: context,
            after_context: context,
            ..Default::default()
        };
        let all_bytes = search(&[r"(?-u:.)"], options, &["é中a"]);
        assert_eq!(
            rows(&all_bytes.texts[0]),
            [("é中a", (0..6).map(|i| (i, i + 1)).collect())]
        );
        let unicode = search(&["."], options, &["é中a"]);
        assert_eq!(
            rows(&unicode.texts[0]),
            [("é中a", vec![(0, 2), (2, 5), (5, 6)])]
        );
        let partial = search(&[r"(?-u:\xA9)"], options, &["before\né中a\nafter"]);
        let lines = &partial.texts[0].lines;
        let hit = &lines[context as usize];
        assert_eq!(hit.content.as_ref(), "é中a\n");
        assert_eq!((hit.line_number, hit.line_start_offset), (2, 7));
        assert_eq!(hit.spans.as_ref(), &[Span { start: 1, end: 2 }]);
        assert_eq!(lines.len(), 1 + 2 * context as usize);
        if context != 0 {
            assert!(lines[0].spans.is_empty() && lines[2].spans.is_empty());
        }
    }
    let capped = search(
        &[r"(?-u:\xA9)"],
        MatchOptions {
            max_count: Some(1),
            after_context: 1,
            ..Default::default()
        },
        &["é\né\né"],
    );
    assert_eq!(
        rows(&capped.texts[0]),
        [("é", vec![(1, 2)]), ("é", vec![(1, 2)])]
    );
}

#[test]
fn rg_json_printer_agrees_for_common_patterns() {
    use grep::{
        printer::JSONBuilder,
        searcher::{BinaryDetection, SearcherBuilder},
    };
    fn check(pattern: &str, options: MatchOptions, inputs: &[&str]) {
        let plan = plan(&[pattern], options);
        let matcher = plan.matcher();
        let mut session = Session::new(&plan);
        let bytes: Vec<_> = inputs.iter().map(|s| s.as_bytes()).collect();
        let actual = session
            .execute_accounted(&bytes, execution_limits(), ResultOverhead::default())
            .unwrap();
        let mut searcher = SearcherBuilder::new()
            .before_context(options.before_context as usize)
            .after_context(options.after_context as usize)
            .max_matches(options.max_count)
            .line_number(true)
            .binary_detection(BinaryDetection::none())
            .encoding(None)
            .bom_sniffing(false)
            .build();
        for (text, actual) in inputs.iter().zip(&actual.texts) {
            let mut printer = JSONBuilder::new().build(Vec::new());
            searcher
                .search_reader(&matcher, text.as_bytes(), printer.sink(&matcher))
                .unwrap();
            let json = printer.into_inner();
            let mut expected = Vec::new();
            for record in json.split(|&b| b == b'\n').filter(|b| !b.is_empty()) {
                let record: serde_json::Value = serde_json::from_slice(record).unwrap();
                if record["type"] != "match" && record["type"] != "context" {
                    continue;
                }
                let d = &record["data"];
                let text = d["lines"]["text"].as_str().unwrap();
                expected.push(Line {
                    is_match: record["type"] == "match",
                    content: text.into(),
                    line_number: d["line_number"].as_u64().unwrap(),
                    line_start_offset: d["absolute_offset"].as_u64().unwrap(),
                    spans: d["submatches"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|m| Span {
                            start: m["start"].as_u64().unwrap(),
                            end: m["end"].as_u64().unwrap(),
                        })
                        .collect(),
                });
            }
            assert_eq!(
                actual.lines.as_ref(),
                expected,
                "{pattern:?}, {options:?}, input bytes={}",
                text.len()
            );
        }
    }
    let inputs = [
        "",
        "\n",
        "ab",
        "ab\n",
        "é中",
        "aé",
        "error",
        "error\n",
        "error\r\n",
        "\u{feff}é中🙂\0",
        "prefix\nerror\nlast\n",
        "prefix\nerror\nerror x\nerror\r\nerror",
        "é\n中🙂\r\nerror\n\n",
        "error\0error",
    ];
    for pattern in ["error", r"^error$", r"\berror\b", r"(?-u:.)", r"(?-u:\xA9)"] {
        for (before, after) in [(0, 0), (1, 0), (0, 1), (2, 2)] {
            for max_count in [None, Some(0), Some(1), Some(2)] {
                check(
                    pattern,
                    MatchOptions {
                        before_context: before,
                        after_context: after,
                        max_count,
                        ..Default::default()
                    },
                    &inputs,
                );
            }
        }
    }
    let large = format!(
        "{}error\n{}error",
        "miss\n".repeat(20000),
        "miss\n".repeat(20000)
    );
    for pattern in ["error", r"^error$"] {
        for context in [0, 2] {
            check(
                pattern,
                MatchOptions {
                    before_context: context,
                    after_context: context,
                    ..Default::default()
                },
                &[&large],
            );
        }
    }
    let long_line = format!("{}error", "é".repeat(50000));
    let long_line_lf = format!("{long_line}\n");
    for pattern in [r"error$", r"^.*error$"] {
        for max_count in [None, Some(0), Some(1)] {
            check(
                pattern,
                MatchOptions {
                    max_count,
                    ..Default::default()
                },
                &[
                    &long_line,
                    "prefix\nerror\nlast\n",
                    &long_line_lf,
                    "",
                    "error",
                ],
            );
        }
    }
    let result = search(&["$"], MatchOptions::default(), &["ab"]);
    assert_eq!(rows(&result.texts[0]), [("ab", vec![(2, 2)])]);
}

#[test]
fn empty_patterns_include_line_end_byte_positions() {
    let r = search(
        &[""],
        MatchOptions::default(),
        &["", "\n", "é中", "a\n", "\n\n"],
    );
    assert!(r.texts[0].lines.is_empty());
    assert_eq!(rows(&r.texts[1]), [("", vec![(0, 0)])]);
    assert_eq!(
        rows(&r.texts[2]),
        [("é中", (0..=5).map(|i| (i, i)).collect())]
    );
    assert_eq!(rows(&r.texts[3]), [("a", vec![(0, 0), (1, 1)])]);
    assert_eq!(rows(&r.texts[4]), [("", vec![(0, 0)]), ("", vec![(0, 0)])]);
}

#[test]
fn empty_after_nonempty_matches_follow_upstream_suppression() {
    let r = search(&["a*"], MatchOptions::default(), &["aé", "aa"]);
    assert_eq!(rows(&r.texts[0]), [("aé", vec![(0, 1), (2, 2), (3, 3)])]);
    assert_eq!(rows(&r.texts[1]), [("aa", vec![(0, 2)])]);
}

#[test]
fn anchors_follow_pinned_rg_non_multiline_line_selection() {
    // rg 15.2.0 selects these same lines in its default non-multiline mode.
    // Absolute anchors do not imply field-wide matching in that mode.
    // Span extraction uses the same independent logical line.
    for regex in [r"\Aerror\z", r"^error$", r"(?-m:^error$)"] {
        let r = search(
            &[regex],
            MatchOptions::default(),
            &["prefix\nerror\nerror x\nerror\r\nerror"],
        );
        assert_eq!(
            rows(&r.texts[0]),
            [("error", vec![(0, 5)]), ("error", vec![(0, 5)])],
            "{regex}"
        );
    }
    let r = search(
        &[r"\berror\b"],
        MatchOptions::default(),
        &["xerror error errory"],
    );
    assert_eq!(rows(&r.texts[0]), [("xerror error errory", vec![(7, 12)])]);
}

#[test]
fn patterns_never_cross_fields_or_lines() {
    for regex in [r"a.*b", r"(?s)a.*b", r"a\sb"] {
        let r = search(&[regex], MatchOptions::default(), &["a\nb", "a", "b"]);
        assert!(r.texts.iter().all(|t| t.lines.is_empty()));
    }
    assert!(matches!(
        Plan::compile(&[br"a\nb"], MatchOptions::default(), compile_limits()),
        Err(Error::PatternPolicy(_))
    ));
}

#[test]
fn syntax_is_checked_before_engine_build() {
    for regex in ["[", r"(?=a)", r"(a)\1", r"\p{NotAProperty}"] {
        assert!(
            matches!(
                Plan::compile(
                    &[regex.as_bytes()],
                    MatchOptions::default(),
                    compile_limits()
                ),
                Err(Error::Syntax(_))
            ),
            "{regex}"
        );
    }
    for regex in ["(?-u)a", "(?i-u:a)", "(?-u:(?u:a))"] {
        plan(&[regex], MatchOptions::default());
    }
    for regex in [r"\(\?-u\)", "[(?-u)]", "(?u:a)"] {
        plan(&[regex], MatchOptions::default());
    }
    assert!(matches!(
        Plan::compile(
            &[b"(?P<x>a)", b"(?P<x>b)"],
            MatchOptions::default(),
            compile_limits()
        ),
        Err(Error::Syntax(_))
    ));
}

#[test]
fn normalized_pattern_utf8_and_control_bytes() {
    assert!(matches!(
        Plan::compile(&[&[0xff]], MatchOptions::default(), compile_limits()),
        Err(Error::InvalidUtf8 {
            kind: InputKind::Pattern,
            index: 0,
            ..
        })
    ));
    for kind in [PatternKind::Regex, PatternKind::Literal] {
        for bytes in [b"a\nb".as_slice(), b"a\0b"] {
            assert!(matches!(
                Plan::compile(
                    &[bytes],
                    MatchOptions {
                        pattern_kind: kind,
                        ..Default::default()
                    },
                    compile_limits()
                ),
                Err(Error::PatternPolicy(_))
            ));
        }
    }
}

#[test]
fn compile_limits_fail_without_guessing_upstream_error_text() {
    let mut limits = compile_limits();
    limits.max_regex_bytes = 1;
    let err = Plan::compile(&[b"[a-z]+"], MatchOptions::default(), limits).unwrap_err();
    assert!(matches!(err, Error::EngineBuild(_)));
    assert!(std::error::Error::source(&err).is_some());
}

#[test]
fn invalid_limits_and_missing_patterns_are_rejected() {
    assert!(matches!(
        Plan::compile(&[], MatchOptions::default(), compile_limits()),
        Err(Error::InvalidConfiguration(_))
    ));
    for i in 0..2 {
        let mut l = compile_limits();
        match i {
            0 => l.max_regex_bytes = 0,
            _ => l.max_dfa_cache_bytes = 0,
        }
        assert!(matches!(
            Plan::compile(&[b"a"], MatchOptions::default(), l),
            Err(Error::InvalidConfiguration(_))
        ));
    }
    let mut session = Session::new(&plan(&["a"], MatchOptions::default()));
    let limits = 0;
    assert!(matches!(
        session.execute_accounted(&[], limits, ResultOverhead::default()),
        Err(Error::InvalidConfiguration(_))
    ));
}

#[test]
fn details_validate_only_retained_lines_and_preserve_batch_errors() {
    let mut session = Session::new(&plan(&["hit"], MatchOptions::default()));
    let run = |s: &mut Session, inputs: &[&[u8]]| {
        s.execute_accounted(inputs, execution_limits(), ResultOverhead::default())
    };
    let ok = run(&mut session, &[b"\xff", b"hit\nmiss\xff"]).unwrap();
    assert!(!ok.texts[0].matched);
    assert_eq!(ok.texts[1].lines[0].content.as_ref(), "hit\n");
    assert!(matches!(
        run(&mut session, &[b"hit", b"hit\xff"]),
        Err(Error::InvalidUtf8 {
            kind: InputKind::Text,
            index: 1,
            ..
        })
    ));
    assert!(run(&mut session, &[b"hit"]).is_ok());
}

#[test]
fn output_budget_charges_metadata_content_and_every_span() {
    let mut session = Session::new(&plan(&["a"], MatchOptions::default()));
    let required = size_of::<BatchResult>()
        + size_of::<TextResult>()
        + size_of::<Line>()
        + 3
        + 2 * size_of::<Span>();
    let mut limits = required as u64;
    assert_eq!(
        rows(
            &session
                .execute_accounted(&[b"a a"], limits, ResultOverhead::default())
                .unwrap()
                .texts[0]
        ),
        [("a a", vec![(0, 1), (2, 3)])]
    );
    limits -= 1;
    assert!(matches!(
        session.execute_accounted(&[b"a a"], limits, ResultOverhead::default()),
        Err(Error::ResourceLimit(LimitKind::ResultBytes))
    ));
    assert!(session
        .execute_accounted(&[b"a"], execution_limits(), ResultOverhead::default())
        .is_ok());
}

#[test]
fn metadata_only_result_exhaustion() {
    let mut session = Session::new(&plan(&["a"], MatchOptions::default()));
    let limits = size_of::<BatchResult>() as u64;
    assert!(session
        .execute_accounted(&[], limits, ResultOverhead::default())
        .unwrap()
        .texts
        .is_empty());
    assert!(matches!(
        session.execute_accounted(&[b""], limits, ResultOverhead::default()),
        Err(Error::ResourceLimit(LimitKind::ResultBytes))
    ));
}

#[test]
fn ownership_and_sticky_cancellation_between_batches() {
    let plan = plan(&["a"], MatchOptions::default());
    let mut session = Session::new(&plan);
    drop(plan);
    let token = session.cancellation_token();
    let result = {
        let text = String::from("a");
        session
            .execute_accounted(
                &[text.as_bytes()],
                execution_limits(),
                ResultOverhead::default(),
            )
            .unwrap()
    };
    token.cancel();
    token.cancel();
    assert!(matches!(
        session.execute_accounted(&[], execution_limits(), ResultOverhead::default()),
        Err(Error::Cancelled)
    ));
    drop(session);
    drop(token);
    assert_eq!(rows(&result.texts[0]), [("a", vec![(0, 1)])]);
}

#[test]
fn independent_sessions_can_share_a_plan_across_threads() {
    let plan = plan(&["error"], MatchOptions::default());
    let jobs: Vec<_> = (0..4)
        .map(|i| {
            let plan = plan.clone();
            std::thread::spawn(move || {
                let mut session = Session::new(&plan);
                for _ in 0..10 {
                    let text = format!("{i} error");
                    let r = session
                        .execute_accounted(
                            &[text.as_bytes()],
                            execution_limits(),
                            ResultOverhead::default(),
                        )
                        .unwrap();
                    assert_eq!(rows(&r.texts[0]), [(text.as_str(), vec![(2, 7)])]);
                }
            })
        })
        .collect();
    drop(plan);
    for job in jobs {
        job.join().unwrap();
    }
}

#[test]
fn cancellation_can_be_requested_from_another_thread() {
    let mut session = Session::new(&plan(&["a"], MatchOptions::default()));
    let token = session.cancellation_token();
    let barrier = Arc::new(Barrier::new(2));
    let other = barrier.clone();
    let job = std::thread::spawn(move || {
        let text = "a\n".repeat(2_000_000);
        other.wait();
        session.execute_accounted(
            &[text.as_bytes()],
            execution_limits(),
            ResultOverhead::default(),
        )
    });
    barrier.wait();
    token.cancel();
    assert!(matches!(job.join().unwrap(), Err(Error::Cancelled)));
}

#[test]
fn large_input_preserves_cancellation() {
    let mut session = Session::new(&plan(&["needle"], MatchOptions::default()));
    let limits = 65536;
    let large = vec![b'x'; 9 << 20];
    assert!(session
        .execute_accounted(&[&large], limits, ResultOverhead::default())
        .is_ok());
    session.cancellation_token().cancel();
    assert!(matches!(
        session.execute_accounted(&[&large], limits, ResultOverhead::default()),
        Err(Error::Cancelled)
    ));
}

#[test]
fn many_patterns_have_no_separate_count_limit() {
    let patterns = vec![b"needle".as_slice(); 600];
    let plan = Plan::compile(&patterns, MatchOptions::default(), compile_limits()).unwrap();
    let mut session = Session::new(&plan);
    let result = session
        .execute_accounted(&[b"needle"], execution_limits(), ResultOverhead::default())
        .unwrap();
    assert!(!result.texts[0].lines.is_empty());
}

#[test]
fn original_line_coordinates_include_unmatched_lines_and_utf8_bytes() {
    let r = search(
        &["foo"],
        MatchOptions::default(),
        &["中文\r\n\nfoo\nskip\nfoo", "foo\n"],
    );
    let lines = &r.texts[0].lines;
    assert_eq!(lines.len(), 2);
    assert_eq!((lines[0].line_number, lines[0].line_start_offset), (3, 9));
    assert_eq!((lines[1].line_number, lines[1].line_start_offset), (5, 18));
    assert_eq!(
        rows(&r.texts[0]),
        [("foo", vec![(0, 3)]), ("foo", vec![(0, 3)])]
    );
    assert_eq!(r.texts[1].lines.len(), 1);
    assert_eq!(
        (
            r.texts[1].lines[0].line_number,
            r.texts[1].lines[0].line_start_offset
        ),
        (1, 0)
    );
}

#[test]
fn original_line_coordinates_for_empty_lines_and_terminal_lf() {
    let r = search(&[""], MatchOptions::default(), &["\n中\r\n\n", ""]);
    let coordinates: Vec<_> = r.texts[0]
        .lines
        .iter()
        .map(|line| {
            (
                line.line_number,
                line.line_start_offset,
                line.content.as_ref(),
            )
        })
        .collect();
    assert_eq!(coordinates, [(1, 0, "\n"), (2, 1, "中\r\n"), (3, 6, "\n")]);
    assert!(r.texts[1].lines.is_empty());
}

#[test]
fn max_count_caps_matching_lines_per_input_and_resets_between_batches() {
    let plan = plan(
        &["error", "timeout"],
        MatchOptions {
            max_count: Some(1),
            ..Default::default()
        },
    );
    let mut session = Session::new(&plan);
    for _ in 0..2 {
        let result = session
            .execute_accounted(
                &[
                    "skip\n错误 error error\nerror".as_bytes(),
                    b"none",
                    b"timeout\r\nerror",
                    b"",
                ],
                execution_limits(),
                ResultOverhead::default(),
            )
            .unwrap();
        assert_eq!(
            rows(&result.texts[0]),
            [("错误 error error", vec![(7, 12), (13, 18)])]
        );
        assert_eq!(result.texts[0].lines[0].line_number, 2);
        assert_eq!(result.texts[0].lines[0].line_start_offset, 5);
        assert!(result.texts[1].lines.is_empty());
        assert_eq!(rows(&result.texts[2]), [("timeout\r", vec![(0, 7)])]);
        assert!(result.texts[3].lines.is_empty());
    }
}

#[test]
fn max_count_zero_unlimited_and_empty_pattern() {
    for (max_count, expected) in [
        (None, 3),
        (Some(0), 0),
        (Some(1), 1),
        (Some(2), 2),
        (Some(u64::MAX), 3),
    ] {
        let result = search(
            &[""],
            MatchOptions {
                max_count,
                ..Default::default()
            },
            &["\n中\nlast\n", ""],
        );
        assert_eq!(result.texts[0].lines.len(), expected);
        assert!(result.texts[1].lines.is_empty());
        if expected > 1 {
            assert_eq!(
                rows(&result.texts[0])[1],
                ("中", vec![(0, 0), (1, 1), (2, 2), (3, 3)])
            );
        }
    }
}

#[test]
fn max_count_stops_before_later_matching_lines_consume_result_budget() {
    let input = format!("error\nerror{}", "x".repeat(16 * 1024));
    for (max_count, limited) in [(Some(1), true), (None, false)] {
        let mut session = Session::new(&plan(
            &["error"],
            MatchOptions {
                max_count,
                ..Default::default()
            },
        ));
        let result =
            session.execute_accounted(&[input.as_bytes()], 1024, ResultOverhead::default());
        if limited {
            assert_eq!(rows(&result.unwrap().texts[0]), [("error", vec![(0, 5)])]);
        } else {
            assert!(matches!(
                result,
                Err(Error::ResourceLimit(LimitKind::ResultBytes))
            ));
        }
    }
}

#[test]
fn max_count_does_not_bypass_validation_or_cancellation() {
    for max_count in [Some(0), Some(1)] {
        let options = MatchOptions {
            max_count,
            ..Default::default()
        };
        assert!(Plan::compile(&[b"["], options, compile_limits()).is_err());
        let mut session = Session::new(&plan(&["error"], options));
        let result = session
            .execute_accounted(
                &[b"error\nerror\xff"],
                execution_limits(),
                ResultOverhead::default(),
            )
            .unwrap();
        assert_eq!(result.texts[0].lines.len(), max_count.unwrap() as usize);
        session.cancellation_token().cancel();
        assert!(matches!(
            session.execute_accounted(&[b"error"], execution_limits(), ResultOverhead::default()),
            Err(Error::Cancelled)
        ));
    }
}

#[test]
fn context_windows_match_a_line_union_oracle() {
    // Independently form the union of windows around the first -m hits.
    // Repeated content, CR, Unicode, NUL, blank lines and terminal LF all
    // retain their original byte coordinates. Each input is independent.
    let inputs = [
        "",
        "\n",
        "前\r\nhit\n\n中\0\nhit hit\n尾\n",
        "hit\nhit\nx\nx\nx\nhit",
        "no hit here",
        "miss\nmiss",
    ];
    for before in [0, 1, 2, u64::MAX] {
        for after in [0, 1, 2, u64::MAX] {
            for max_count in [None, Some(0), Some(1), Some(2)] {
                for pattern in ["hit", ""] {
                    let options = MatchOptions {
                        before_context: before,
                        after_context: after,
                        max_count,
                        ..Default::default()
                    };
                    let result = search(&[pattern], options, &inputs);
                    for (text, actual) in inputs.iter().zip(&result.texts) {
                        let lines: Vec<_> = text.split_inclusive('\n').collect();
                        let hits: Vec<_> = lines
                            .iter()
                            .enumerate()
                            .filter(|(_, line)| line.contains(pattern))
                            .take(max_count.unwrap_or(u64::MAX).min(usize::MAX as u64) as usize)
                            .map(|(i, _)| i)
                            .collect();
                        let mut expected = Vec::new();
                        let mut offset = 0;
                        for (i, line) in lines.iter().enumerate() {
                            if hits.iter().any(|&hit| {
                                if i <= hit {
                                    (hit - i) as u64 <= before
                                } else {
                                    (i - hit) as u64 <= after
                                }
                            }) {
                                expected.push((
                                    i as u64 + 1,
                                    offset,
                                    *line,
                                    line.contains(pattern),
                                ));
                            }
                            offset += line.len() as u64;
                        }
                        let actual: Vec<_> = actual
                            .lines
                            .iter()
                            .map(|line| {
                                (
                                    line.line_number,
                                    line.line_start_offset,
                                    line.content.as_ref(),
                                    !line.spans.is_empty(),
                                )
                            })
                            .collect();
                        assert_eq!(
                            actual, expected,
                            "{options:?}, pattern={pattern:?}, text={text:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn context_budget_validation_and_session_reuse() {
    let text = format!("{}\nhit\n{}", "前".repeat(1000), "后".repeat(1000));
    let overhead = ResultOverhead::default();
    let mut plain = Session::new(&plan(&["hit"], MatchOptions::default()));
    assert!(plain
        .execute_accounted(&[text.as_bytes()], 1024, overhead)
        .is_ok());
    for (before_context, after_context) in [(1, 0), (0, 1), (u64::MAX, u64::MAX)] {
        let options = MatchOptions {
            before_context,
            after_context,
            max_count: Some(1),
            ..Default::default()
        };
        let p = plan(&["hit"], options);
        // Context never changes the necessary NGRAM condition.
        assert_eq!(
            p.condition_payload(),
            plan(&["hit"], MatchOptions::default()).condition_payload()
        );
        let mut session = Session::new(&p);
        assert!(matches!(
            session.execute_accounted(&[text.as_bytes()], 1024, overhead),
            Err(Error::ResourceLimit(LimitKind::ResultBytes))
        ));
        let result = session
            .execute_accounted(&[b"a\nhit\nb", b"miss"], execution_limits(), overhead)
            .unwrap();
        assert_eq!(
            result.texts[0].lines.len(),
            1 + usize::from(before_context > 0) + usize::from(after_context > 0)
        );
        assert!(result.texts[1].lines.is_empty());
        let result = session.execute_accounted(&[b"hit\n\xff"], execution_limits(), overhead);
        if after_context > 0 {
            assert!(matches!(
                result,
                Err(Error::InvalidUtf8 {
                    kind: InputKind::Text,
                    ..
                })
            ));
        } else {
            assert!(result.is_ok());
        }
        session.cancellation_token().cancel();
        assert!(matches!(
            session.execute_accounted(&[text.as_bytes()], execution_limits(), overhead),
            Err(Error::Cancelled)
        ));
    }
}

#[test]
fn line_local_spans_ignore_buffer_position_and_terminal_lf() {
    let large_prefix = "miss\n".repeat(20000);
    for (pattern, line, spans) in [
        (r"\Aerror", "error", vec![(0, 5)]),
        (r"error\z", "error", vec![(0, 5)]),
        (r"\Aerror\z", "error", vec![(0, 5)]),
        (r"(?-m:^error$)", "error", vec![(0, 5)]),
        ("$", "ab", vec![(2, 2)]),
        ("", "ab", vec![(0, 0), (1, 1), (2, 2)]),
        (r"(?-u:\xA9)", "é", vec![(1, 2)]),
    ] {
        for before_context in [0, 1, 2] {
            for after_context in [0, 1, 2] {
                for prefix in ["", "prefix\n", large_prefix.as_str()] {
                    for suffix in ["", "\n", "\nlast\n"] {
                        let input = format!("{prefix}{line}{suffix}");
                        let result = search(
                            &[pattern],
                            MatchOptions {
                                before_context,
                                after_context,
                                ..Default::default()
                            },
                            &[&input],
                        );
                        let hit = result.texts[0]
                            .lines
                            .iter()
                            .find(|hit| hit.line_start_offset == prefix.len() as u64)
                            .unwrap();
                        assert!(hit.is_match, "{pattern:?}");
                        assert_eq!(
                            hit.content.as_ref(),
                            format!("{line}{}", if suffix.is_empty() { "" } else { "\n" })
                        );
                        assert_eq!(hit.spans.iter().map(|s| (s.start, s.end)).collect::<Vec<_>>(), spans,
                            "{pattern:?}, {before_context}/{after_context}, prefix bytes={}, suffix={suffix:?}", prefix.len());
                    }
                }
            }
        }
    }
}

#[test]
fn summaries_count_lines_without_allocating_details_and_reset_per_input() {
    for mode in [crate::ResultMode::Count, crate::ResultMode::Exists] {
        for cap in [None, Some(0), Some(1), Some(2), Some(8)] {
            let p = plan(
                &["hit", "hit"],
                MatchOptions {
                    result_mode: mode,
                    max_count: cap,
                    before_context: u64::MAX,
                    after_context: u64::MAX,
                    ..Default::default()
                },
            );
            let mut session = Session::new(&p);
            for _ in 0..2 {
                let got = session
                    .execute_accounted(
                        &[b"before\nhit hit\nmiss\nhit\nhit\n", b"", b"miss", b"hit"],
                        4096,
                        ResultOverhead::default(),
                    )
                    .unwrap();
                for (actual, total) in got.texts.iter().zip([3, 0, 0, 1]) {
                    let limit = if cap == Some(0) {
                        0
                    } else if mode == crate::ResultMode::Exists {
                        1
                    } else {
                        cap.unwrap_or(u64::MAX)
                    };
                    assert_eq!(actual.count, total.min(limit));
                    assert_eq!(actual.matched, total.min(limit) > 0);
                    assert!(actual.lines.is_empty());
                    if total > 0 && limit > 0 {
                        assert_eq!(actual.complete, total < limit);
                    }
                }
            }
        }
    }
    // Empty/zero-width patterns count matching lines, not their many spans.
    let got = search(
        &[""],
        MatchOptions {
            result_mode: crate::ResultMode::Count,
            ..Default::default()
        },
        &["\né中\nx\r\n"],
    );
    assert_eq!(got.texts[0].count, 3);
    assert!(got.texts[0].complete && got.texts[0].lines.is_empty());
}

#[test]
fn summaries_avoid_detail_budgets_but_preserve_failures() {
    let text = "hit ".repeat(20000);
    for mode in [crate::ResultMode::Count, crate::ResultMode::Exists] {
        let p = plan(
            &["hit"],
            MatchOptions {
                result_mode: mode,
                ..Default::default()
            },
        );
        let mut session = Session::new(&p);
        let got = session
            .execute_accounted(&[text.as_bytes()], 1024, ResultOverhead::default())
            .unwrap();
        assert!(got.texts[0].matched && got.texts[0].lines.is_empty());
        assert_eq!(got.texts[0].count, 1);
        let binary = session
            .execute_accounted(&[b"hit\xff\nhit"], 1024, ResultOverhead::default())
            .unwrap();
        assert!(binary.texts[0].matched && binary.texts[0].lines.is_empty());
        assert_eq!(
            binary.texts[0].count,
            if mode == crate::ResultMode::Count {
                2
            } else {
                1
            }
        );
        assert!(matches!(
            session.execute_accounted(&[b"hit"], 1, ResultOverhead::default()),
            Err(Error::ResourceLimit(LimitKind::ResultBytes))
        ));
        session.cancellation_token().cancel();
        assert!(matches!(
            session.execute_accounted(&[b"hit"], 1024, ResultOverhead::default()),
            Err(Error::Cancelled)
        ));
    }
    let mut details = Session::new(&plan(&["hit"], MatchOptions::default()));
    assert!(matches!(
        details.execute_accounted(&[text.as_bytes()], 1024, ResultOverhead::default()),
        Err(Error::ResourceLimit(LimitKind::ResultBytes))
    ));
}

#[test]
fn occurrence_offsets_context_and_matching_line_limit() {
    let mut opts = MatchOptions {
        only_matching: true,
        ..Default::default()
    };
    for (before, after, limit, expected) in [
        (0, 0, Some(1), vec![2, 3]),
        (1, 0, None, vec![0, 2, 3, 5, 7, 8]),
        (0, 2, Some(1), vec![2, 3, 5, 7, 8]),
        (1, 1, None, vec![0, 2, 3, 5, 7, 8, 10]),
    ] {
        opts.before_context = before;
        opts.after_context = after;
        opts.max_count = limit;
        let r = search(&["a"], opts, &["b\naa\nc\naa\nd\n"]);
        let lines = &r.texts[0].lines;
        assert_eq!(
            lines
                .iter()
                .map(|l| l.line_start_offset)
                .collect::<Vec<_>>(),
            expected
        );
        for line in lines {
            if matches!(line.line_number, 2 | 4) {
                assert!(line.is_match);
                assert_eq!(&*line.content, "a");
                assert_eq!(&*line.spans, &[Span { start: 0, end: 1 }]);
            } else {
                assert!(!line.is_match && line.content.ends_with('\n') && line.spans.is_empty());
            }
        }
    }
}

#[test]
fn occurrence_utf8_expansion_and_omission() {
    for cap in [0, 3, 4] {
        let opts = MatchOptions {
            only_matching: true,
            max_columns: cap,
            ..Default::default()
        };
        let r = search(&[r"(?-u:.)"], opts, &["🙂"]);
        assert_eq!(r.texts[0].lines.len(), 4);
        for (i, line) in (0..4).zip(&r.texts[0].lines) {
            assert_eq!(line.line_start_offset, 0);
            if cap == 3 {
                assert!(line.content.is_empty() && line.spans.is_empty());
            } else {
                assert_eq!(&*line.content, "🙂");
                assert_eq!(
                    &*line.spans,
                    &[Span {
                        start: i,
                        end: i + 1
                    }]
                );
            }
        }
    }
    let only = MatchOptions {
        only_matching: true,
        ..Default::default()
    };
    let cross = search(&[r"(?-u:\xA9\xE4)"], only, &["xé中"]);
    let line = &cross.texts[0].lines[0];
    assert_eq!(line.line_start_offset, 1);
    assert_eq!(&*line.content, "é中");
    assert_eq!(&*line.spans, &[Span { start: 1, end: 3 }]);

    let orphan = Session::new(&plan(&["é"], only))
        .execute_accounted(&[b"\xC3\xA9\x80"], 1024, ResultOverhead::default())
        .unwrap();
    let line = &orphan.texts[0].lines[0];
    assert_eq!(line.line_start_offset, 0);
    assert_eq!(&*line.content, "é");
    assert_eq!(&*line.spans, &[Span { start: 0, end: 2 }]);

    for (pattern, text) in [
        (r"(?-u:\xE4)", b"\xE4\xB8".as_slice()),
        (r"(?-u:\xC0)", b"\xC0\x80"),
    ] {
        let err = Session::new(&plan(&[pattern], only)).execute_accounted(
            &[text],
            1024,
            ResultOverhead::default(),
        );
        assert!(matches!(err, Err(Error::InvalidUtf8 { .. })));
    }
}

#[test]
fn columns_measure_raw_bytes_per_item() {
    let mut opts = MatchOptions {
        max_columns: 5,
        ..Default::default()
    };
    for raw in [
        "12345", "1234\n", "123\r\n", "123456", "12345\n", "1234\r\n",
    ] {
        let r = search(&["123"], opts, &[raw]);
        let line = &r.texts[0].lines[0];
        assert_eq!(&*line.content, if raw.len() <= 5 { raw } else { "" });
        assert_eq!(line.spans.is_empty(), raw.len() > 5);
    }
    opts.only_matching = true;
    opts.before_context = 1;
    let r = search(&["[0-9]+"], opts, &["before\n12345 123456\n"]);
    assert_eq!(
        rows(&r.texts[0]),
        [("", vec![]), ("12345", vec![(0, 5)]), ("", vec![])]
    );
    let lines = &r.texts[0].lines;
    assert!(!lines[0].is_match && lines[2].is_match);
    assert_eq!(lines[2].line_start_offset, 13);

    opts.before_context = 0;
    for (cap, expected) in [(5, ""), (6, "12345\r")] {
        opts.max_columns = cap;
        let r = search(&[r"12345\r"], opts, &["12345\r\n"]);
        let line = &r.texts[0].lines[0];
        assert_eq!(&*line.content, expected);
        assert_eq!(line.spans.is_empty(), expected.is_empty());
    }
}

#[test]
fn discarded_bytes_skip_validation_and_dense_lines_skip_spans() {
    let run = |pattern: &str, only_matching, max_columns, text: &[u8]| {
        let opts = MatchOptions {
            only_matching,
            max_columns,
            ..Default::default()
        };
        Session::new(&plan(&[pattern], opts)).execute_accounted(
            &[text],
            1024,
            ResultOverhead::default(),
        )
    };
    assert!(run("a", true, 0, b"\xffa\x80").is_ok());
    for only in [false, true] {
        assert!(run(r"(?-u:..)", only, 1, b"a\xff").unwrap().texts[0].matched);
        assert!(matches!(
            run(r"(?-u:..)", only, 2, b"a\xff"),
            Err(Error::InvalidUtf8 { .. })
        ));
    }
    let dense = vec![b'a'; 4096];
    assert!(run("aa", false, 1, &dense).is_ok());
    assert!(matches!(
        run("aa", true, 1, &dense),
        Err(Error::ResourceLimit(LimitKind::ResultBytes))
    ));
}

#[test]
fn occurrence_counts_and_zero_width_details() {
    use crate::ResultMode::{Count, Exists};
    let mut opts = MatchOptions {
        only_matching: true,
        ..Default::default()
    };
    for pattern in ["", "^", "$"] {
        let input = ["\né"];
        let full = search(&[pattern], MatchOptions::default(), &input);
        let expected: Vec<_> = full.texts[0]
            .lines
            .iter()
            .flat_map(|l| l.spans.iter().map(|s| l.line_start_offset + s.start))
            .collect();
        let r = search(&[pattern], opts, &input);
        assert!(r.texts[0].matched);
        assert_eq!(
            r.texts[0]
                .lines
                .iter()
                .map(|l| l.line_start_offset)
                .collect::<Vec<_>>(),
            expected
        );
        for line in &r.texts[0].lines {
            assert!(line.content.is_empty());
            assert_eq!(&*line.spans, &[Span { start: 0, end: 0 }]);
        }
        let count = search(
            &[pattern],
            MatchOptions {
                result_mode: Count,
                ..opts
            },
            &input,
        );
        assert_eq!(count.texts[0].count, expected.len() as u64);
    }
    opts.max_columns = 1;
    for (mode, limit, count, complete) in [
        (Count, None, 3, true),
        (Count, Some(1), 2, false),
        (Count, Some(2), 3, false),
        (Exists, None, 1, false),
    ] {
        opts.result_mode = mode;
        opts.max_count = limit;
        let r = search(&["error"], opts, &["error error\nerror\n"]);
        let t = &r.texts[0];
        assert_eq!((t.count, t.complete), (count, complete));
        assert!(t.matched && t.lines.is_empty());
    }
}
