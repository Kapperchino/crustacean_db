use crustacean_options::line::{Dialect, Ending, Line, MalformedKey, unescaped_key};

fn words(dialect: Dialect, text: &str) -> (Vec<Vec<String>>, Ending) {
    let line = Line::parse(dialect, text.as_bytes());
    let statements = line.statements.iter().map(|words| {
        let words = words.iter().map(|word| word.escape_ascii().to_string());
        words.collect()
    });
    (statements.collect(), line.ending)
}

#[test]
fn splits_statements_and_words() {
    let expected = vec![
        vec!["a".to_string(), "b c".into()],
        vec!["d".into()],
        vec![],
    ];
    for dialect in [Dialect::Backup, Dialect::Shell] {
        assert_eq!(
            words(dialect, "  a \"b c\"; d ;"),
            (expected.clone(), Ending::Whole)
        );
        assert_eq!(words(dialect, ""), (vec![vec![]], Ending::Whole));
    }
}

#[test]
fn unescapes_bytes() {
    let expected = vec![vec!["\\xff\\x02;".to_string(), "\\\"\\\\".into()]];
    assert_eq!(
        words(Dialect::Backup, r#"\xff\x02\; \"\\"#),
        (expected, Ending::Whole)
    );
    assert_eq!(
        words(Dialect::Shell, r"\u0041"),
        (vec![vec!["A".to_string()]], Ending::Whole)
    );
}

#[test]
fn tells_of_bad_escapes_and_open_quotes() {
    for text in [r"a \q", r"a \x1", r"a \xzz", r"a \u0041", r"a \"] {
        let expected = (vec![vec!["a".to_string()]], Ending::Malformed);
        assert_eq!(words(Dialect::Backup, text), expected);
    }
    assert_eq!(words(Dialect::Shell, r"\u0141").1, Ending::Malformed);
    assert_eq!(
        words(Dialect::Shell, "\"a b"),
        (vec![vec!["a b".to_string()]], Ending::Unclosed)
    );
}

#[test]
fn treats_quoted_nothing_as_a_word_where_upstream_does() {
    let empty = |count: usize| vec![vec![String::new(); count], vec![]];
    assert_eq!(words(Dialect::Shell, "\"\";").0, empty(1));
    assert_eq!(words(Dialect::Backup, "\"\";").0, empty(0));
    assert_eq!(words(Dialect::Backup, "\"\"").0, [[String::new()]]);
}

#[test]
fn unescapes_a_key() {
    let key = unescaped_key(br"a\x00\; b").unwrap();
    assert_eq!(key.as_ref(), b"a\0; b");
    assert_eq!(unescaped_key(br"ab\q"), Err(MalformedKey { position: 2 }));
}
