use crustacean_console::{
    completion::completions, hints::hint, manual::Manual, switches::Catalogue, text::wrapped,
};

fn completed(text: &str) -> Vec<String> {
    let completions = completions(&Manual::default(), &Catalogue::default(), text.as_bytes());
    let texts = completions.into_iter().map(String::from_utf8);
    texts.map(|text| text.expect("a word is text")).collect()
}

fn hinted(text: &str) -> Option<String> {
    hint(&Manual::default(), text.as_bytes())
}

#[test]
fn completes_commands_and_their_arguments() {
    assert_eq!(completed("clearr"), ["clearrange "]);
    assert_eq!(completed("help esc"), ["help escaping "]);
    assert_eq!(completed("option o"), ["option on ", "option off "]);
    assert_eq!(completed("option on TIMEO"), ["option on TIMEOUT "]);
    assert_eq!(completed("tenant get a "), ["tenant get a JSON "]);
}

#[test]
fn a_later_statement_is_completed_on_its_own() {
    assert_eq!(completed("get a; clearr"), ["clearrange "]);
}

#[test]
fn completes_nothing_inside_a_quote() {
    assert!(completed("\"clearr").is_empty());
}

#[test]
fn hints_at_what_is_still_missing() {
    assert_eq!(hinted("set a ").as_deref(), Some("<VALUE> "));
    assert_eq!(hinted("set").as_deref(), Some(" <KEY> <VALUE> "));
    assert_eq!(
        hinted("throttle on tag a ").as_deref(),
        Some("[RATE] [DURATION] [default|immediate|batch] ")
    );
    assert_eq!(hinted("throttle off nonsense "), None);
    assert_eq!(hinted("nonsense "), None);
}

#[test]
fn keeps_the_hint_while_an_escape_is_being_typed() {
    assert_eq!(hinted("set \\").as_deref(), Some(" <VALUE> "));
    assert_eq!(
        hinted("set \\q").as_deref(),
        Some(" {malformed escape sequence}")
    );
}

#[test]
fn wraps_at_the_last_space_that_fits() {
    let line = format!("{} {}", "a".repeat(70), "b".repeat(20));
    let expected = format!("{}\n{}\n", "a".repeat(70), "b".repeat(20));
    assert_eq!(wrapped(&line), expected);
    assert_eq!(wrapped("a\n"), "a\n\n");
}
