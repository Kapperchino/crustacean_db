use crustacean_options::{Argument, Complaint, Found, Matching, Options, Spelling, Strangers};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Choice {
    Cluster,
    Deep,
    Knob,
    LogDirectory,
    LogGroup,
}

const fn spelled(choice: Choice, text: &'static str, argument: Argument) -> Spelling<Choice> {
    Spelling {
        choice,
        text,
        argument,
    }
}

const TABLE: &[Spelling<Choice>] = &[
    spelled(Choice::Cluster, "-C", Argument::Separate),
    spelled(Choice::Cluster, "--cluster-file", Argument::Separate),
    spelled(Choice::Deep, "--deep", Argument::None),
    spelled(Choice::Knob, "--knob-", Argument::Separate),
    spelled(Choice::LogDirectory, "--logdir", Argument::Separate),
    spelled(Choice::LogGroup, "--loggroup", Argument::Separate),
];

fn parse(matching: Matching, strangers: Strangers, words: &[&str]) -> Options<Choice> {
    let words = words.iter().map(|word| word.to_string());
    Options::new(TABLE.iter().copied(), matching, strangers, words)
}

fn exact(words: &[&str]) -> Vec<Found<Choice>> {
    parse(Matching::Exact, Strangers::Refused, words).collect()
}

fn found(text: &str, choice: Choice, argument: Option<&str>) -> Found<Choice> {
    Found {
        written: text.into(),
        text: text.into(),
        choice: Some(choice),
        given: Ok(argument.map(Into::into)),
    }
}

#[test]
fn takes_separate_and_combined_arguments() {
    let expected = [
        found("-C", Choice::Cluster, Some("one")),
        Found {
            written: "--cluster_file".into(),
            ..found("--cluster-file", Choice::Cluster, Some("a=b"))
        },
        found("--deep", Choice::Deep, None),
    ];
    assert_eq!(
        exact(&["-C", "one", "--cluster_file=a=b", "--deep"]),
        expected
    );
}

#[test]
fn a_trailing_hyphen_matches_every_ending() {
    let expected = [Found {
        written: "--knob_log_bytes".into(),
        ..found("--knob-", Choice::Knob, Some("5"))
    }];
    assert_eq!(exact(&["--knob_log_bytes", "5"]), expected);
}

#[test]
fn complains_about_wrong_words() {
    let complaints = |words: &[&str]| -> Vec<_> {
        exact(words)
            .into_iter()
            .map(|found| found.given.err())
            .collect()
    };
    assert_eq!(complaints(&["--dee"]), [Some(Complaint::UnknownOption)]);
    assert_eq!(complaints(&["file"]), [Some(Complaint::UnknownOption)]);
    assert_eq!(complaints(&["-C"]), [Some(Complaint::MissingArgument)]);
    assert_eq!(
        complaints(&["-C", "--deep"]),
        [Some(Complaint::InvalidArgument), None]
    );
    assert_eq!(
        complaints(&["--deep=1"]),
        [Some(Complaint::UnwantedArgument)]
    );
}

#[test]
fn accepts_clear_beginnings_when_allowed() {
    let shortened = |words: &[&str]| -> Vec<_> {
        parse(Matching::Shortened, Strangers::Refused, words)
            .map(|found| (found.choice, found.given.err()))
            .collect()
    };
    assert_eq!(shortened(&["--de"]), [(Some(Choice::Deep), None)]);
    assert_eq!(
        shortened(&["--log"]),
        [(None, Some(Complaint::AmbiguousOption))]
    );
    assert_eq!(
        shortened(&["--logd", "x"]),
        [(Some(Choice::LogDirectory), None)]
    );
}

#[test]
fn keeps_strangers_for_the_caller() {
    let mut options = parse(
        Matching::Shortened,
        Strangers::Kept,
        &["one", "--deep", "--other=2", "two"],
    );
    let choices: Vec<_> = options.by_ref().filter_map(|found| found.choice).collect();
    assert_eq!(choices, [Choice::Deep]);
    assert_eq!(options.into_rest(), ["one", "--other=2", "two"]);
}
